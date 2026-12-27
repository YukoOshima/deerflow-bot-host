"""Trusted single-user loopback UI for a running Bot Host."""
import argparse
import json
import re
import secrets
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from host import request_host


def workspace_origin(value):
    match = re.fullmatch(r'http://(?:localhost|127.0.0.1):([1-9][0-9]{0,4})', value)
    if not match or int(match[1]) > 65535:
        raise argparse.ArgumentTypeError('expected http://localhost:PORT or http://127.0.0.1:PORT')
    return value


class Desk(BaseHTTPRequestHandler):
    timeout = 5
    cors_origin = None

    def allow_api(self):
        if self.headers.get_all('Host') != [self.server.address]:
            return False
        origins = self.headers.get_all('Origin')
        if origins == ['http://' + self.server.address]:
            return True
        if self.server.workspace_origin and origins == [self.server.workspace_origin]:
            self.cors_origin = self.server.workspace_origin
            return True
        return False

    def end_headers(self):
        if self.cors_origin:
            self.send_header('Access-Control-Allow-Origin', self.cors_origin)
            self.send_header('Vary', 'Origin')
        super().end_headers()

    def do_OPTIONS(self):
        if (self.path not in ('/bots', '/create', '/history', '/send') or not self.allow_api()
                or self.headers['Access-Control-Request-Method'] != 'POST'
                or self.headers.get('Access-Control-Request-Headers', '').lower() != 'content-type'):
            return self.send_error(403)
        self.send_response(204)
        self.send_header('Access-Control-Allow-Methods', 'POST')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()

    def respond(self, body, content_type):
        self.send_response(200)
        self.send_header('Content-Type', content_type + '; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Frame-Options', 'DENY')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path != '/' or self.headers.get_all('Host') != [self.server.address]:
            return self.send_error(404)
        self.respond(Path(__file__).with_name('desk.html').read_bytes(), 'text/html')

    def do_POST(self):
        if not self.allow_api() or self.headers.get_content_type() != 'application/json':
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
                    route = 'desk-' + secrets.token_hex(16)
                    if data.keys() == {'name'}:
                        command = ['register', data['name'], route]
                    else:
                        name = data['display_name'].strip()
                        instructions = data.get('instructions', '').strip()
                        if not name or len(name) > 64 or len(instructions) > 1500 or data.keys() - {'display_name', 'instructions'}:
                            return self.send_error(400)
                        command = ['register', 'bot-' + secrets.token_hex(16), route, name, instructions]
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
            result = [{'bot': row['bot'], 'route': row['route'], 'phase': row['phase'],
                       'display_name': row.get('display_name', ''), 'instructions': row.get('instructions', '')}
                      for row in result if not row['deleting']]
        self.respond(json.dumps(result).encode(), 'application/json')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, default=Path('.state'))
    parser.add_argument('--port', type=int, default=8787)
    parser.add_argument('--workspace-origin', type=workspace_origin)
    args = parser.parse_args()
    with HTTPServer(('127.0.0.1', args.port), Desk) as server:
        server.control = str(args.root / 'control.sock')
        server.address = f'127.0.0.1:{server.server_port}'
        server.workspace_origin = args.workspace_origin
        print('http://' + server.address, flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
