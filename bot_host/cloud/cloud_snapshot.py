"""Snapshot the volume of a stopped cloud unit through a maintenance Pod, for `cloud_recovery.py snapshot` and idle stops. See SNAPSHOTS.md.

The Pod is a recorded boot with the name of the Gateway Pod. So every fence against a second writer covers it too, also
after this process was killed. It gets no storage credential: this host fetches the archive and uploads it.
"""
import hashlib
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from functools import partial

import httpx

from bot_host.cloud import cloud
from bot_host.cloud.cloud_journal import WriterFence
from bot_host.snapshots.idle_snapshot import ARCHIVE, IdleSnapshots
from bot_host.snapshots.object_store import CHUNK, MAX_ARCHIVE
from bot_host.snapshots.unit_maintenance import PORT
from bot_host.snapshots.unit_snapshot import SnapshotRefused, check_archive
from bot_host.units.runtime import checked

PYTHON = '/srv/backend/.venv/bin/python'
PROGRAM = '/maintenance/unit_maintenance.py'
SCRATCH = '12Gi'
BUILD = 1800
SILENCE = 120
TRANSFERS = 3
POLL = .5
IDLE_PATIENCE = 10


class Interrupted(RuntimeError):
    """The Bot has work or is being stopped, so nobody waits for this archive any more."""


class Tunnel:
    """Requests to the maintenance Pod. A port-forward that ended is replaced for as long as the Pod runs."""

    def __init__(self, unit, token, cancelled=lambda: False, timeout=60):
        self.unit, self.child, self.cancelled = unit, None, cancelled
        self.client = httpx.Client(headers={'Authorization': f'Bearer {token}'}, timeout=timeout, trust_env=False)

    def _proceed(self):
        if self.cancelled():
            raise Interrupted('the snapshot was interrupted')

    def _url(self, path):
        if not self.child or self.child.poll() is not None:
            self.unit._running()
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
                self.unit.forward_port = probe.getsockname()[1]
            with self.unit.log.open('a') as log:
                self.child = self.unit._forward(log)
        return f'http://127.0.0.1:{self.unit.forward_port}{path}'

    def _built(self):
        """Wait for the archive. Returns its size and SHA-256."""
        heard = time.monotonic()
        deadline = heard + BUILD
        while time.monotonic() < deadline:
            self._proceed()
            try:
                answer = checked(self.client.get(self._url('/status')))
                heard = time.monotonic()
            except httpx.TransportError:
                self.unit._running()
                if time.monotonic() - heard > SILENCE:
                    raise cloud.Unconfirmed(f'no answer over the port-forward for {SILENCE} seconds; see {self.unit.log}') from None
                answer = {'state': 'building'}
            match answer:
                case {'state': 'building'}:
                    time.sleep(POLL)
                case {'state': 'refused', 'error': str() as reason}:
                    raise SnapshotRefused(f'the maintenance Pod refused the volume: {reason[:500]!r}')
                case {'state': 'ready', 'size': int() as size, 'sha256': str() as digest} if 0 < size <= MAX_ARCHIVE:
                    return size, digest
                case _:
                    raise RuntimeError('unexpected answer of the maintenance Pod')
        raise cloud.Unconfirmed(f'the maintenance Pod did not finish the archive in {BUILD} seconds')

    def _receive(self, target, size):
        """Write exactly `size` bytes to a new private file and return their SHA-256, or None if fewer arrived."""
        digest = hashlib.sha256()
        target.unlink(missing_ok=True)
        with (self.client.stream('GET', self._url('/archive')) as response,
              os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), 'wb') as output):
            if response.status_code != 200:
                raise RuntimeError(f'the maintenance Pod answered {response.status_code} for the archive')
            for chunk in response.iter_raw(CHUNK):
                self._proceed()
                size -= len(chunk)
                if size < 0:
                    raise RuntimeError('the maintenance Pod sent more than it announced')
                digest.update(chunk)
                output.write(chunk)
        return None if size else digest.hexdigest()

    def fetch(self, target):
        """Every transfer first waits for an answer, because a new port-forward needs a moment before it listens."""
        for _ in range(TRANSFERS):
            size, expected = self._built()
            try:
                if self._receive(target, size) == expected:
                    return
            except httpx.TransportError:
                self.unit._running()
        raise RuntimeError(f'the archive did not arrive intact in {TRANSFERS} transfers')

    def close(self):
        self.client.close()
        if self.child and self.child.poll() is None:
            self.child.terminate()
            try:
                self.child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.child.kill()


def _create_maintenance(unit, boot, *mode):
    """`-E` and `-s` keep the module paths of the Gateway image and of the volume out of this program."""
    return unit._create_pod(boot, 'JOB', SCRATCH, {
        'name': 'maintenance', 'workingDir': '/',
        'command': [PYTHON, '-E', '-s', PROGRAM, *mode, '/unit', '/tmp', '/boot/JOB', str(PORT)],
    })


@contextmanager
def maintenance_pod(unit, job, consequence, *mode, tunnel=Tunnel):
    """Run the Pod for one archive. It ends with the evidence that a Gateway needs, or its record keeps the unit fenced."""
    token = secrets.token_hex(32)
    try:
        unit._open_boot({'JOB': json.dumps({**job, 'token': token})},
                        lambda boot: _create_maintenance(unit, boot, *mode), 'maintenance-' + secrets.token_hex(8))
        cloud.wait_for(unit._running)
        with closing(tunnel(unit, token)) as connected:
            yield connected
    finally:
        failure = sys.exception()
        try:
            unit._evict()
        except (OSError, RuntimeError) as error:
            earlier = f'. Before that, the work failed: {failure}' if failure else ''
            raise WriterFence(f'the maintenance Pod is not proven stopped, so {consequence} and the Bot can neither wake '
                              f'nor be deleted. Run `cloud_recovery.py stop` for it: {error}{earlier}') from error


def _verify_stopped(unit, identity, epoch):
    """Everything that must hold before a Pod is requested. Nothing here creates, binds or releases a resource."""
    unit.refuse_restoration()
    generation = unit.store.generation(unit.root.name)
    if not unit.snapshots:
        raise SnapshotRefused('the unit was registered without BOT_SNAPSHOT_BUCKET, so there is no recorded bucket')
    if not generation or not unit.volume:
        raise SnapshotRefused('the Bot has no volume with a boot yet')
    if generation['unit'] != unit.unit or (identity, epoch) != (unit.unit, generation['issued']):
        raise SnapshotRefused('that unit and epoch are not the recorded ones; inspect again')
    unit.cluster.verify_namespace()
    unit._require_stopped()
    if not unit._bound():
        raise SnapshotRefused('the claim is not bound to the recorded volume')
    unit._verify_exclusive()


def snapshot(unit, identity, epoch):
    """Publish the volume of a stopped, idle unit under its recorded epoch. The caller holds the lock of the ledger throughout."""
    _verify_stopped(unit, identity, epoch)
    bot, store, storage = unit.root.name, unit.store, unit.snapshots
    storage.published(epoch)
    plan = store.plan_snapshot(bot, storage.bucket, storage.endpoint)
    if not plan:
        raise SnapshotRefused('the Bot has unanswered messages, a due alarm, an unconfirmed last boot or a boot that the host did not end, '
                              'or it is being deleted; start the host, let the Bot go idle and stop the host first')
    unit.clear_scratch()
    unit.scratch.mkdir(mode=0o700)
    try:
        archive = unit.scratch / ARCHIVE
        with maintenance_pod(unit, {'unit': unit.unit, 'epoch': epoch}, 'nothing was uploaded') as tunnel:
            unit.require_bound()
            tunnel.fetch(archive)
        check_archive(archive, identity, epoch, unit.scratch)
        manifest = storage.publish(epoch, archive)
    finally:
        unit.clear_scratch()
    return {'bot': bot, 'unit': identity, 'epoch': epoch, 'manifest': manifest,
            'recorded': store.record_snapshot(bot, plan, manifest)}


class CloudIdleSnapshots(IdleSnapshots):
    """The same line, plan and record as for a local unit. Only the archive comes from a maintenance Pod.

    An error can leave the boot of that Pod open. The pump then has to confirm its stop before the Bot goes on.
    """

    def _publish(self, unit, plan, cancelled):
        _verify_stopped(unit, plan['unit'], plan['epoch'])
        unit.clear_scratch()
        unit.scratch.mkdir(mode=0o700)
        try:
            if not self._work('probe', unit, plan, cancelled) or not self._fetch(unit, plan, cancelled):
                return None
            return self._work('archive', unit, plan, cancelled)
        finally:
            unit.clear_scratch()

    @staticmethod
    def _fetch(unit, plan, cancelled):
        """Fetch the archive and prove that the Pod stopped. False: the snapshot was cancelled.

        A requested Pod is never ended before it runs, because a container that never started may leave no proof of its end.
        """
        if cancelled():
            return False
        tunnel = partial(Tunnel, cancelled=cancelled, timeout=IDLE_PATIENCE)
        try:
            with maintenance_pod(unit, {'unit': plan['unit'], 'epoch': plan['epoch']}, 'nothing was uploaded', tunnel=tunnel) as connected:
                unit.require_bound()
                connected.fetch(unit.scratch / ARCHIVE)
        except Interrupted:
            return False
        return True
