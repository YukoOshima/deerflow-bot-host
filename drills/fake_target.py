"""A local tracker that takes the external writes of a Bot. It can refuse a write, or hold it without an answer."""
import http.server
import json
import threading

TOKEN = 'token-rmqd-8830217745'


class Target(http.server.ThreadingHTTPServer):
    """Records each request. `script` holds the outcome of the next ones; the default is success."""
    daemon_threads = True

    def __init__(self):
        super().__init__(('127.0.0.1', 0), Request)
        self.seen, self.script, self.arrived, self.release = [], [], threading.Event(), threading.Event()
        self.patience = 10  # seconds that a `hold` lasts without a release
        threading.Thread(target=self.serve_forever, args=(.02,), daemon=True).start()

    @property
    def url(self):
        return f'http://127.0.0.1:{self.server_port}/hook'


class Request(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        target = self.server
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        target.seen.append({**body, 'authorization': self.headers.get('Authorization'), 'key': self.headers['Idempotency-Key']})
        outcome = target.script.pop(0) if target.script else 200
        target.arrived.set()
        if outcome == 'hold':
            target.release.wait(target.patience)
            return self.connection.close()
        data = json.dumps({'id': f'c-{len(target.seen)}', 'echo': self.headers.get('Authorization')}).encode()
        self.send_response(outcome)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)
