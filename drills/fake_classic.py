"""A local stand-in for GET /api/v1/auth/me of the classic Gateway. tests/test_owner.py compares it with the real one."""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ALICE = '11111111-1111-4111-8111-111111111111'
BOB = '22222222-2222-4222-8222-222222222222'


def token(name):
    return 'dfp_' + name.ljust(43, '0')


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        classic = self.server.classic
        authorization, cookie = self.headers['Authorization'], self.headers['Cookie']
        classic.seen.append((self.path, authorization, cookie))
        if classic.fault == 'hang':
            classic.released.wait(20)
            return
        if classic.fault == 'trickle':
            self.wfile.write(b'HTTP/1.0 200 OK\r\nX-Slow: ')
            while not classic.released.wait(.05):
                try:
                    self.wfile.write(b'x')
                except OSError:
                    return
            return
        if classic.fault == 'redirect':
            self.send_response(302)
            self.send_header('Location', '/api/v1/auth/me?again')
            self.end_headers()
            return
        if isinstance(classic.fault, int):
            return self.send_error(classic.fault)
        if classic.fault == 'text':
            return self.answer(200, b'<html>login</html>')
        user = (classic.tokens.get(authorization.removeprefix('Bearer ')) if authorization
                else classic.sessions.get((cookie or '').removeprefix('access_token=')))
        if classic.fault == 'auth-disabled':
            user = 'default'
        if user is None or user in classic.disabled:
            return self.answer(401, b'{"detail": "Invalid token"}')
        self.answer(200, json.dumps({'id': user, 'email': 'user@example.com', 'system_role': 'user', 'disabled': False,
                                     'needs_setup': user in classic.resetting, 'permissions': []}).encode())

    def answer(self, status, body):
        self.send_response(status)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class FakeClassic:
    def __init__(self):
        self.tokens = {token('alice'): ALICE, token('bob'): BOB}
        self.sessions = {'alice.session': ALICE, 'bob.session': BOB}
        self.disabled, self.resetting, self.seen = set(), set(), []
        self.fault, self.released = None, threading.Event()
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.server.classic = self
        self.url = f'http://127.0.0.1:{self.server.server_port}'
        threading.Thread(target=self.server.serve_forever, args=(.01,), daemon=True).start()

    def close(self):
        self.released.set()
        time.sleep(.05)
        self.server.shutdown()
        self.server.server_close()


def write_token(folder, name):
    path = folder / f'{name}.token'
    path.write_text(token(name) + '\n')
    path.chmod(0o600)
    return str(path)
