"""Host-side model proxy. The provider key stays here; a unit gets a key that is new for every boot."""
import json
import os
import secrets
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import httpx

LIMIT = 8 * 1024 * 1024
CONCURRENT = 8  # requests per unit


def restrict(body, model):
    """The request with exactly the configured model, or None.

    JSON decoders disagree on duplicate keys and on their case. The provider gets a body that was written here.
    """
    request = json.loads(body)
    if [key for key in request if key.casefold() == 'model'] != ['model'] or request['model'] != model:
        return None
    return json.dumps(request).encode()


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    timeout = 60  # for each read from and write to the unit

    def log_message(self, *args):
        pass

    def reply(self, status, message):
        data = json.dumps({'error': {'message': message, 'type': 'model_proxy'}}).encode()
        self.close_connection = True
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Connection', 'close')
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.reply(404, 'not found')

    def do_POST(self):
        proxy = self.server.proxy
        scheme, _, key = self.headers.get('Authorization', '').partition(' ')
        unit = proxy.unit(key) if scheme == 'Bearer' else None
        if unit is None:
            return self.reply(401, 'unknown unit key')
        if self.path != '/v1/chat/completions':
            return self.reply(404, 'not found')
        if not unit.enter(self.connection):
            return self.reply(429, 'too many requests in progress')
        try:
            self.complete(proxy)
        except OSError:
            self.close_connection = True  # the unit stopped sending or reading, or its key ended
        finally:
            unit.leave(self.connection)

    def complete(self, proxy):
        try:
            length = int(self.headers.get('Content-Length', ''))
            if not 0 < length <= LIMIT:
                return self.reply(413, 'unsupported request size')
            body = restrict(self.rfile.read(length), proxy.model)
        except (AttributeError, RecursionError, TypeError, ValueError):
            return self.reply(400, 'bad request')
        if body is None:
            return self.reply(403, 'model not allowed')
        self.forward(proxy, body)

    def forward(self, proxy, body):
        started = False
        try:
            with proxy.client.stream('POST', proxy.upstream, content=body) as response:
                if not response.is_success:
                    # An upstream error can quote the key or account details. The status is enough to retry.
                    return self.reply(response.status_code if response.status_code >= 400 else 502, 'model provider error')
                started = self.close_connection = True
                self.send_response(200)
                self.send_header('Content-Type', response.headers.get('Content-Type', 'application/json'))
                self.send_header('Transfer-Encoding', 'chunked')
                self.send_header('Connection', 'close')
                self.end_headers()
                for chunk in response.iter_bytes():
                    if chunk:
                        self.wfile.write(b'%x\r\n%b\r\n' % (len(chunk), chunk))
                        self.wfile.flush()
            self.wfile.write(b'0\r\n\r\n')
        except httpx.HTTPError as error:
            print('model proxy:', type(error).__name__, flush=True)
            if not started:
                self.reply(502, 'model provider unreachable')
            # Otherwise close without the last chunk: the client must see a broken reply, not a short one.


class Unit:
    """The live connections of one boot."""

    def __init__(self, root):
        self.root, self.lock, self.connections, self.live = root, threading.Lock(), set(), True

    def enter(self, connection):
        with self.lock:
            if not self.live or len(self.connections) >= CONCURRENT:
                return False
            self.connections.add(connection)
            return True

    def leave(self, connection):
        with self.lock:
            self.connections.discard(connection)

    def end(self):
        with self.lock:
            self.live = False
            for connection in self.connections:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass  # already closed by the unit


class ModelProxy:
    def __init__(self, base_url, model, api_key):
        url = urlsplit(base_url)
        local = url.hostname in ('127.0.0.1', 'localhost')
        if url.scheme != 'https' and not local:
            raise ValueError('BOT_MODEL_BASE_URL must use https')
        if not model or not api_key:
            raise ValueError('BOT_MODEL and BOT_MODEL_API_KEY must not be empty')
        self.model, self.upstream, self.units = model, base_url.rstrip('/') + '/chat/completions', {}
        self.client = httpx.Client(headers={'Authorization': f'Bearer {api_key}', 'Content-Type': 'application/json',
                                            'Accept-Encoding': 'identity'},
                                   timeout=httpx.Timeout(600, connect=15), trust_env=not local, follow_redirects=False,
                                   limits=httpx.Limits(max_connections=None, max_keepalive_connections=20))
        self.lock = threading.Lock()
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.server.proxy = self
        self.port = self.server.server_port
        threading.Thread(target=self.server.serve_forever, name='model-proxy', daemon=True).start()

    def unit(self, key):
        with self.lock:
            return next((unit for known, unit in self.units.items() if secrets.compare_digest(known.encode(), key.encode())), None)

    def admit(self, root):
        self.revoke(root)
        key = secrets.token_hex(32)
        with self.lock:
            self.units[key] = Unit(root)
        return key

    def revoke(self, root):
        with self.lock:
            ended = [unit for unit in self.units.values() if unit.root == root]
            self.units = {known: unit for known, unit in self.units.items() if unit.root != root}
        for unit in ended:
            unit.end()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.client.close()


_shared = None
_shared_lock = threading.Lock()


def shared():
    """The proxy for this host, or None without BOT_MODEL_API_KEY: the unit then uses the offline fixture model.

    Bad settings raise on every call, so a unit never falls back to the fixture by accident.
    """
    global _shared
    with _shared_lock:
        if key := os.environ.get('BOT_MODEL_API_KEY', '').strip():
            _shared = ModelProxy(os.environ.get('BOT_MODEL_BASE_URL', ''), os.environ.get('BOT_MODEL', ''), key)
            del os.environ['BOT_MODEL_API_KEY']  # no child process inherits it
        return _shared
