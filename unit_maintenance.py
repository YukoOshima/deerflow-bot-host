"""Archive the mounted volume of a stopped cloud unit and offer it on loopback. This runs in the maintenance Pod. See SNAPSHOTS.md.

It knows no bucket and no cluster. Only the holder of the token in the job can read the archive, and the host uploads it.
"""
import hashlib
import hmac
import json
import os
import shutil
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from unit_snapshot import archived_unit

PORT = 8001
DEADLINE = 3600


class Offer(ThreadingHTTPServer):
    """Answers from the start, because a port-forward ends at the first refused connection."""

    def __init__(self, port, token):
        super().__init__(('127.0.0.1', port), Request)
        self.authorization = f'Bearer {token}'.encode()
        self.archive = None
        self.report = {'state': 'building'}

    def present(self, archive):
        with archive.open('rb') as source:
            digest = hashlib.file_digest(source, 'sha256').hexdigest()
        self.archive = archive
        self.report = {'state': 'ready', 'size': archive.stat().st_size, 'sha256': digest}


class Request(BaseHTTPRequestHandler):
    timeout = 60

    def log_message(self, *arguments):
        pass

    def do_GET(self):
        if not hmac.compare_digest(self.headers.get('Authorization', '').encode(), self.server.authorization):
            return self.send_error(401)
        if self.path == '/status':
            return self._answer(json.dumps(self.server.report).encode())
        if self.path == '/archive' and self.server.archive:
            with self.server.archive.open('rb') as source:
                self._head(os.fstat(source.fileno()).st_size)
                return shutil.copyfileobj(source, self.wfile, 1024 ** 2)
        self.send_error(404)

    def _answer(self, content):
        self._head(len(content))
        self.wfile.write(content)

    def _head(self, size):
        self.send_response(200)
        self.send_header('Content-Length', str(size))
        self.end_headers()


def main():
    root, scratch, permit, port = sys.argv[1:]
    for ending in (signal.SIGTERM, signal.SIGINT):
        signal.signal(ending, lambda number, frame: sys.exit(128 + number))
    limit = threading.Timer(DEADLINE, os._exit, (1,))
    limit.daemon = True
    limit.start()
    job = json.loads(Path(permit).read_text())
    offer = Offer(int(port), job['token'])
    threading.Thread(target=offer.serve_forever, daemon=True).start()
    try:
        with archived_unit(root, job['unit'], job['epoch'], scratch) as archive:
            offer.present(archive)
            threading.Event().wait()
    except (OSError, ValueError, RuntimeError) as error:
        offer.report = {'state': 'refused', 'error': f'{type(error).__name__}: {error}'[:500]}
        threading.Event().wait()


if __name__ == '__main__':
    main()
