"""Work on the mounted volume of a stopped cloud unit, over loopback. This runs in the maintenance Pod. See SNAPSHOTS.md.

By default it archives the volume and offers the archive. With `restore` as its first argument it takes one archive and
installs it in a fresh, empty volume. It knows no bucket and no cluster, and serves only the holder of the token in the job.
"""
import hashlib
import hmac
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from bot_host.snapshots.object_store import CHUNK, MAX_ARCHIVE, MAX_EPOCH
from bot_host.snapshots.unit_archive import SnapshotRefused
from bot_host.snapshots.unit_snapshot import (
    UNIT,
    archived_unit,
    fresh_volume,
    restored_unit,
)

PORT = 8001
DEADLINE = 3600
TRANSFERS = 3
RESTORE = {'mode': str, 'unit': str, 'epoch': int, 'size': int, 'sha256': str, 'token': str}


class Offer(ThreadingHTTPServer):
    """Answers from the start, because a port-forward ends at the first refused connection."""

    def __init__(self, port, token, handler=None):
        super().__init__(('127.0.0.1', port), handler or Request)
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

    def _authorized(self):
        return hmac.compare_digest(self.headers.get('Authorization', '').encode(), self.server.authorization)

    def do_GET(self):
        if not self._authorized():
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


class Intake(Offer):
    """Takes one archive of the announced size and SHA-256. A broken transfer may be repeated within a bound."""

    def __init__(self, port, token):
        super().__init__(port, token, Upload)
        self.report = {'state': 'checking'}
        self.transfer = threading.Lock()
        self.ended = threading.Event()
        self.failures = 0

    def collect(self, spool, size, digest):
        """Open the intake and wait until the whole archive is in `spool`."""
        spool.touch(mode=0o600, exist_ok=False)
        self.spool, self.size, self.digest = spool, size, digest
        self.report = {'state': 'waiting', 'failures': 0}
        self.ended.wait()
        if self.failures == TRANSFERS:
            raise SnapshotRefused(f'the archive did not arrive intact in {TRANSFERS} transfers')

    def receive(self, source):
        """Store the body of one request and return whether it is the archive. Never reads past the announced size."""
        self.report = {'state': 'receiving', 'failures': self.failures}
        intact = False
        try:
            intact = self._store(source)
        except OSError:
            pass
        finally:
            self.failures += not intact
            if intact or self.failures == TRANSFERS:
                self.report = {'state': 'installing'}
                self.ended.set()
            else:
                self.report = {'state': 'waiting', 'failures': self.failures}
        return intact

    def _store(self, source):
        digest, left = hashlib.sha256(), self.size
        with self.spool.open('r+b') as target:
            target.truncate(0)
            while left and (chunk := source.read(min(CHUNK, left))):
                left -= len(chunk)
                digest.update(chunk)
                target.write(chunk)
        return not left and digest.hexdigest() == self.digest


class Upload(Request):
    def do_PUT(self):
        if not self._authorized():
            return self.send_error(401)
        if self.path != '/archive':
            return self.send_error(404)
        if not self.server.transfer.acquire(blocking=False):
            return self.send_error(409)
        try:
            if self.server.report['state'] != 'waiting':
                return self.send_error(409)
            if self.headers.get_all('Content-Length') != [str(self.server.size)] or 'Transfer-Encoding' in self.headers:
                return self.send_error(400)
            intact = self.server.receive(self.rfile)
        finally:
            self.server.transfer.release()
        self.send_error(422) if not intact else self._answer(b'{}')


def check_restore(job):
    if job.keys() != RESTORE.keys() or any(type(job[name]) is not kind for name, kind in RESTORE.items()) or job['mode'] != 'restore':
        raise SnapshotRefused('the job is not a restore')
    if (not UNIT.fullmatch(job['unit']) or not 0 < job['epoch'] <= MAX_EPOCH or not 0 < job['size'] <= MAX_ARCHIVE
            or not re.fullmatch('[0-9a-f]{64}', job['sha256'])):
        raise SnapshotRefused('the job has an invalid unit, epoch, size or SHA-256')


def snapshot(root, scratch, job, offer):
    if 'mode' in job:
        raise SnapshotRefused('the job is not a snapshot')
    with archived_unit(root, job['unit'], job['epoch'], scratch) as archive:
        offer.present(archive)
        threading.Event().wait()


def restore(root, scratch, job, intake):
    """The volume does not change before the whole archive arrived and passed every check."""
    check_restore(job)
    if Path(scratch).resolve(strict=True).is_relative_to(Path(root).resolve(strict=True)):
        raise SnapshotRefused('the scratch directory must be outside the volume')
    with fresh_volume(root) as directory, tempfile.TemporaryDirectory(prefix='.unit-restore-', dir=scratch) as work:
        archive = Path(work) / 'snapshot.tar'
        intake.collect(archive, job['size'], job['sha256'])
        with restored_unit(root, directory, archive, job['unit'], job['epoch'], work):
            intake.report = {'state': 'restored', **{name: job[name] for name in ('unit', 'epoch', 'size', 'sha256')}}
            threading.Event().wait()


def main():
    *mode, root, scratch, permit, port = sys.argv[1:]
    if mode not in ([], ['restore']):
        sys.exit('unit_maintenance: unknown mode')
    for ending in (signal.SIGTERM, signal.SIGINT):
        signal.signal(ending, lambda number, frame: sys.exit(128 + number))
    limit = threading.Timer(DEADLINE, os._exit, (1,))
    limit.daemon = True
    limit.start()
    job = json.loads(Path(permit).read_text())
    work, service = (restore, Intake) if mode else (snapshot, Offer)
    server = service(int(port), job['token'])
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        work(root, scratch, job, server)
    except (OSError, ValueError, RuntimeError) as error:
        server.report = {'state': 'refused', 'error': f'{type(error).__name__}: {error}'[:500]}
        threading.Event().wait()
