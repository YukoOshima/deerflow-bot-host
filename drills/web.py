"""Gate 2: submit IM, close a Chromium tab at Web submit, then restart before dispatch."""
import argparse
import json
import os
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from bot_host.edge.host import BACKENDS, Host, Pump
from drills.cuts import answer, keep, runs, serve
from drills.demo import DrillPump


class Paused(Pump):
    def loop(self):
        self.shutdown.wait()


class Ordered(DrillPump):
    def before_send(self, child, event):
        self.attempts.append((event['seq'], event['source'], self.store.catalog()[0]['ack']))


class Ingress(BaseHTTPRequestHandler):
    """Loopback fixture for one route. The browser can only submit to this Bot."""

    timeout = 5

    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-Type', 'text/html')
        self.end_headers()
        self.wfile.write(b'<!doctype html><title>Heron</title>')

    def do_POST(self):
        if (self.path != '/messages' or self.headers.get('Origin') != self.server.origin
                or self.headers.get('Host') != self.server.origin.removeprefix('http://')):
            return self.send_error(403)
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= 4096:
                return self.send_error(413)
            payload = self.rfile.read(size)
            if len(payload) != size:
                return self.send_error(400)
            event = json.loads(payload)
            if not isinstance(event, dict) or not all(isinstance(event.get(key), str) for key in ('id', 'text')):
                return self.send_error(400)
            receipt = self.server.service.execute('web', 'chat', event['id'], event['text'])
        except ValueError:
            return self.send_error(400)
        self.server.accepted.set()
        self.send_response(202)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(json.dumps(receipt).encode())


def submit(service):
    with HTTPServer(('127.0.0.1', 0), Ingress) as server:
        server.origin = f'http://127.0.0.1:{server.server_port}'
        server.service = service
        server.accepted = threading.Event()
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            subprocess.run(['node', 'drills/web.mjs', server.origin], check=True, timeout=45)
            assert server.accepted.wait(5), 'Web submission did not reach the ledger'
        finally:
            server.shutdown()
            thread.join()


def drill(root, backend):
    service = Host(root, backend, pump=Paused)
    try:
        service.execute('register', 'heron', 'chat')
        assert service.execute('send', 'chat', '1', 'first')['seq'] == 1
        submit(service)
        row, = service.store.catalog()
        assert (row['tail'], row['imported'], row['ack']) == (2, 0, 0)
    finally:
        service.close()

    service = serve(root, backend, Ordered)
    try:
        keep(service)
        assert service.execute('web', 'chat', '1', 'second')['seq'] == 2
        first, second = answer(service, 1), answer(service, 2)
        assert service.pumps['heron'].attempts == [(1, 'im', 0), (2, 'web', 1)]
        assert (first['source'], first['reply']) == ('im', 'Heron: first')
        assert (second['source'], second['reply']) == ('web', 'Heron: second')
        native = runs(service)
        assert len(native) == 2 and all(run['status'] == 'success' for run in native)
        assert {run['run_id'] for run in native} == {first['run_id'], second['run_id']}
        row, = service.store.catalog()
        assert (row['tail'], row['imported'], row['ack']) == (2, 2, 2)
        print('PASS', backend.__name__, 'IM then Web, tab closed, host restarted, Web retried: 2 Runs, 2 replies')
    finally:
        service.pumps['heron'].release.set()
        service.close()


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('backend', choices=BACKENDS)
    backend = BACKENDS[parser.parse_args().backend]
    drill(Path(tempfile.mkdtemp(prefix='.state-web-', dir='.')).resolve(), backend)
