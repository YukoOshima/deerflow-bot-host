"""Snapshot the volume of a stopped cloud unit through a maintenance Pod, for `cloud_recovery.py snapshot` and idle stops. See SNAPSHOTS.md."""
import hashlib
import os
import time
from functools import partial

import httpx

from bot_host.cloud import cloud_maintenance
from bot_host.cloud.cloud_api import Unconfirmed
from bot_host.cloud.cloud_maintenance import Connection, Interrupted, maintenance_pod
from bot_host.snapshots.idle_snapshot import ARCHIVE, IdleSnapshots
from bot_host.snapshots.object_store import CHUNK, MAX_ARCHIVE
from bot_host.snapshots.unit_snapshot import SnapshotRefused, check_archive

IDLE_PATIENCE = 10


class Tunnel(Connection):
    """Fetches the archive from the Pod."""

    def _built(self):
        """Wait for the archive. Returns its size and SHA-256."""
        for answer in self.reports('building'):
            match answer:
                case {'state': 'building'}:
                    time.sleep(cloud_maintenance.POLL)
                case {'state': 'refused', 'error': str() as reason}:
                    raise SnapshotRefused(f'the maintenance Pod refused the volume: {reason[:500]!r}')
                case {'state': 'ready', 'size': int() as size, 'sha256': str() as digest} if 0 < size <= MAX_ARCHIVE:
                    return size, digest
                case _:
                    raise RuntimeError('unexpected answer of the maintenance Pod')
        raise Unconfirmed(f'the maintenance Pod did not finish the archive in {cloud_maintenance.BUILD} seconds')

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
        for _ in range(cloud_maintenance.TRANSFERS):
            size, expected = self._built()
            try:
                if self._receive(target, size) == expected:
                    return
            except httpx.TransportError:
                self.unit._running()
        raise RuntimeError(f'the archive did not arrive intact in {cloud_maintenance.TRANSFERS} transfers')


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
        with maintenance_pod(unit, {'unit': unit.unit, 'epoch': epoch}, 'nothing was uploaded', tunnel=Tunnel) as tunnel:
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
