"""Two fresh authenticated Gateways, one production Next build and one Chromium tab."""
import json
import os
import socket
import subprocess
import tempfile
from contextlib import ExitStack
from pathlib import Path

from bot_host.ledger.control import Control
from bot_host.units.runtime import ROOT, checked
from drills.fixtures import ProbeRuntime, turn, until


def ready(port):
    with socket.socket() as sock:
        return sock.connect_ex(('127.0.0.1', port)) == 0


def browser(root):
    with ExitStack() as stack:
        targets = {}
        for name in ('classic', 'unit'):
            unit = ProbeRuntime(root / name)
            stack.callback(unit.pause)
            unit.provision()
            unit.attach_volume()
            unit.resume()
            targets[name] = {'api': unit.url, 'cookies': dict(unit.client.cookies), 'root': str(unit.root),
                             'owner': checked(unit.client.get('/api/v1/auth/me'))['id']}
            checked(unit.client.post('/api/threads', headers=unit.headers, json={'thread_id': 'same'}))
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        server = stack.enter_context(subprocess.Popen(
            ['node', 'node_modules/next/dist/bin/next', 'start', '-H', '127.0.0.1', '-p', str(port)],
            cwd=ROOT / '.runtime/frontend', stdout=stack.enter_context((root / 'next.log').open('w')),
            stderr=subprocess.STDOUT, env={**os.environ, 'NEXT_TELEMETRY_DISABLED': '1'}))
        stack.callback(server.terminate)
        until(lambda: ready(port))
        store = Control(root)
        stack.callback(store.close)
        store.register('heron', 'web')
        event = store.accept('web', 'first', 'hold-hosted')
        thread = 'bot-' + event['bot']
        checked(unit.client.post('/api/threads', headers=unit.headers, json={'thread_id': thread}))
        body = dict(turn(store.pending('heron')['text']), stream_mode=['messages-tuple'], on_disconnect='continue')
        path = f'/api/threads/{thread}/runs'
        run = checked(unit.client.post(path, headers={**unit.headers, 'Idempotency-Key': 'web/first'}, json=body))
        store.record_import('heron', event['seq'], run['run_id'])
        receipt = {'thread_id': thread, 'run_id': store.receipt('heron', event['seq'])['run_id']}
        try:
            subprocess.run(['node', 'drills/browser.mjs'], check=True, text=True, timeout=150,
                           input=json.dumps({'port': port, 'targets': targets, 'receipt': receipt}))
        finally:
            for target in targets.values():
                (Path(target['root']) / 'release').touch()
        result, = checked(unit.client.get(path))
        assert result['run_id'] == receipt['run_id'] and result['status'] == 'success'
        print('hosted: one native Run, success')


if __name__ == '__main__':
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix='.state-browser-', dir='.'))
    print(root)
    browser(root)
