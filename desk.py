"""Trusted single-user loopback UI for a running Bot Host."""
import argparse
import json
import secrets
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from host import request_host


class Desk(BaseHTTPRequestHandler):
    timeout = 5

    def respond(self, body, content_type):
        self.send_response(200)
        self.send_header('Content-Type', content_type + '; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Frame-Options', 'DENY')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path != '/' or self.headers['Host'] != self.server.address:
            return self.send_error(404)
        self.respond(Path(__file__).with_name('desk.html').read_bytes(), 'text/html')

    def do_POST(self):
        if (self.headers['Host'] != self.server.address or self.headers['Origin'] != 'http://' + self.server.address
                or self.headers.get_content_type() != 'application/json'):
            return self.send_error(403)
        try:
            size = int(self.headers['Content-Length'] or '0')
            if not 0 < size <= 8192:
                return self.send_error(413)
            data = json.loads(self.rfile.read(size))
            if not isinstance(data, dict) or not all(isinstance(value, str) for value in data.values()):
                return self.send_error(400)
            match self.path:
                case '/bots':
                    command = ['status']
                case '/create':
                    command = ['register', data['name'], 'desk-' + secrets.token_hex(16)]
                case '/history':
                    command = ['history', data['route']]
                case '/send':
                    command = ['web', data['route'], data['id'], data['text']]
                case _:
                    return self.send_error(404)
            result = request_host(self.server.control, command)
        except (KeyError, ValueError):
            return self.send_error(400)
        except OSError:
            return self.send_error(503)
        if isinstance(result, dict) and 'error' in result:
            return self.send_error(409)
        if self.path == '/bots':
            result = [{key: row[key] for key in ('bot', 'route', 'phase')} for row in result if not row['deleting']]
        self.respond(json.dumps(result).encode(), 'application/json')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, default=Path('.state'))
    parser.add_argument('--port', type=int, default=8787)
    args = parser.parse_args()
    with HTTPServer(('127.0.0.1', args.port), Desk) as server:
        server.control = str(args.root / 'control.sock')
        server.address = f'127.0.0.1:{server.server_port}'
        print('http://' + server.address, flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
