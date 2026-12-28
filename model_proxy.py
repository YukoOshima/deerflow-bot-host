"""Host-side model proxy. The provider key stays here; a unit gets a key that is new for every boot."""
import json
import os
import secrets
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import httpx

LIMIT = 32 * 1024 * 1024


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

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
        if scheme != 'Bearer' or not proxy.known(key):
            return self.reply(401, 'unknown unit key')
        if self.path != '/v1/chat/completions':
            return self.reply(404, 'not found')
        try:
            length = int(self.headers.get('Content-Length', ''))
            if not 0 < length <= LIMIT:
                return self.reply(413, 'unsupported request size')
            body = self.rfile.read(length)
            if json.loads(body)['model'] != proxy.model:
                return self.reply(403, 'model not allowed')
        except (KeyError, TypeError, ValueError):
            return self.reply(400, 'bad request')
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
        except (BrokenPipeError, ConnectionResetError):
            pass  # the unit went away; leaving the block closed the provider stream


class ModelProxy:
    def __init__(self, base_url, model, api_key):
        url = urlsplit(base_url)
        local = url.hostname in ('127.0.0.1', 'localhost')
        if url.scheme != 'https' and not local:
            raise ValueError('BOT_MODEL_BASE_URL must use https')
        self.model, self.upstream, self.units = model, base_url.rstrip('/') + '/chat/completions', {}
        self.client = httpx.Client(headers={'Authorization': f'Bearer {api_key}', 'Content-Type': 'application/json',
                                            'Accept-Encoding': 'identity'},
                                   timeout=httpx.Timeout(600, connect=15), trust_env=not local, follow_redirects=False)
        self.lock = threading.Lock()
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.server.proxy = self
        self.port = self.server.server_port
        threading.Thread(target=self.server.serve_forever, name='model-proxy', daemon=True).start()

    def known(self, key):
        with self.lock:
            return any(secrets.compare_digest(known.encode(), key.encode()) for known in self.units)

    def admit(self, root):
        key = secrets.token_hex(32)
        with self.lock:
            self.units = {known: unit for known, unit in self.units.items() if unit != root} | {key: root}
        return key

    def revoke(self, root):
        with self.lock:
            self.units = {known: unit for known, unit in self.units.items() if unit != root}

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.client.close()


_shared = None


def shared():
    """The proxy for this host, or None without BOT_MODEL_API_KEY: the unit then uses the offline fixture model."""
    global _shared
    # Removed from the environment, so that no child process inherits it.
    if key := os.environ.pop('BOT_MODEL_API_KEY', '').strip():
        _shared = ModelProxy(os.environ['BOT_MODEL_BASE_URL'], os.environ['BOT_MODEL'], key)
    return _shared
