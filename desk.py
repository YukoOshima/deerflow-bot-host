"""Trusted single-user loopback UI for a running Bot Host."""
import argparse
import json
import re
import secrets
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from control import validate_policy
from host import request_host


def profile(data):
    name = data['display_name'].strip()
    instructions = data.get('instructions', '').strip()
    if not name or len(name) > 64 or len(instructions) > 1500:
        raise ValueError('invalid profile')
    if 'policy' not in data:
        return [name, instructions]
    policy = data['policy']
    validate_policy(policy)
    return [name, instructions, policy]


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
        if (self.path not in ('/bots', '/options', '/create', '/update', '/delete', '/history', '/send', '/handoff', '/retry', '/stream') or not self.allow_api()
                or self.headers['Access-Control-Request-Method'] != 'POST'
                or self.headers.get('Access-Control-Request-Headers', '').lower() != 'content-type'):
            return self.send_error(403)
        self.send_response(204)
        self.send_header('Access-Control-Allow-Methods', 'POST')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()

    def respond(self, body, content_type):
        self.send_response(202 if self.path in ('/send', '/handoff') else 200)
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

    def stream(self, data):
        if (data.keys() != {'bot', 'route', 'seq', 'run_id'} or type(data['seq']) is not int or data['seq'] <= 0
                or not all(isinstance(data[key], str) and data[key] for key in ('bot', 'route', 'run_id'))):
            return self.send_error(400)
        command = ['stream', data['bot'], data['route'], data['seq'], data['run_id']]
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(5)
            client.connect(self.server.control)
            client.sendall(json.dumps(command).encode() + b'\n')
            with client.makefile('rb') as source:
                if json.loads(source.readline(4096)) != {'stream': True}:
                    return self.send_error(409)
                client.settimeout(50)
                self.send_response(200)
                self.send_header('Content-Type', 'text/event-stream; charset=utf-8')
                self.send_header('Cache-Control', 'no-store')
                self.send_header('Connection', 'close')
                self.end_headers()
                try:
                    while chunk := source.read1(16384):
                        self.wfile.write(chunk)
                except OSError:
                    return

    def do_POST(self):
        if not self.allow_api() or self.headers.get_content_type() != 'application/json':
            return self.send_error(403)
        try:
            size = int(self.headers['Content-Length'] or '0')
            limit = 32768 if self.path in ('/create', '/update') else 8192
            if not 0 < size <= limit:
                return self.send_error(413)
            data = json.loads(self.rfile.read(size))
            if self.path == '/stream' and isinstance(data, dict):
                return self.stream(data)
            if not isinstance(data, dict) or not all(isinstance(value, str) for key, value in data.items() if key != 'policy'):
                return self.send_error(400)
            if 'policy' in data and self.path not in ('/create', '/update'):
                return self.send_error(400)
            match self.path:
                case '/bots':
                    command = ['status']
                case '/options':
                    if data:
                        return self.send_error(400)
                    command = ['options']
                case '/create':
                    route = 'desk-' + secrets.token_hex(16)
                    if data.keys() == {'name'}:
                        command = ['register', data['name'], route]
                    elif data.keys() <= {'display_name', 'instructions', 'policy'}:
                        command = ['register', 'bot-' + secrets.token_hex(16), route, *profile(data)]
                    else:
                        return self.send_error(400)
                case '/update' | '/delete':
                    fields = {'bot', 'route'}
                    if self.path == '/update':
                        fields.update(('display_name', 'instructions', 'policy'))
                    if data.keys() != fields or not data['bot'] or not data['route']:
                        return self.send_error(400)
                    command = [self.path[1:], data['bot'], data['route']]
                    if self.path == '/update':
                        command.extend(profile(data))
                case '/history':
                    command = ['history', data['route']]
                case '/retry':
                    command = ['retry', data['bot'], data['route'], data['retry_token']]
                case '/handoff':
                    command = ['handoff', data['route'], data['id'], data['text'], data['bot'], data['display_name']]
                case '/send':
                    command = ['web', data['route'], data['id'], data['text']]
                case _:
                    return self.send_error(404)
            if self.path in ('/history', '/send') and 'bot' in data:
                command.append(data['bot'])
            result = request_host(self.server.control, command)
        except (KeyError, ValueError):
            return self.send_error(400)
        except OSError:
            return self.send_error(503)
        if isinstance(result, dict) and 'error' in result:
            return self.send_error(409)
        if self.path == '/bots':
            catalog = []
            for row in result:
                if row['phase'] == 'deleted':
                    continue
                deleting = bool(row['deleting']) or row['phase'] == 'deleting'
                if deleting and not self.cors_origin:
                    continue
                details = {} if deleting else row
                catalog.append({'bot': row['bot'], 'route': row['route'], 'phase': row['phase'], 'deleting': deleting,
                                **({'editable_blocked': True, 'retry_token': details['retry_token']}
                                   if details.get('editable_blocked') else {}),
                                'policy': details.get('policy'), 'display_name': details.get('display_name', ''),
                                'instructions': details.get('instructions', '')})
            result = catalog
        self.respond(json.dumps(result).encode(), 'application/json')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, default=Path('.state'))
    parser.add_argument('--port', type=int, default=8787)
    parser.add_argument('--workspace-origin', type=workspace_origin)
    args = parser.parse_args()
    with ThreadingHTTPServer(('127.0.0.1', args.port), Desk) as server:
        server.control = str(args.root / 'control.sock')
        server.address = f'127.0.0.1:{server.server_port}'
        server.workspace_origin = args.workspace_origin
        print('http://' + server.address, flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
