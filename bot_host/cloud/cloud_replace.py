"""Install the recorded snapshot of a lost cloud volume in a new one, for `cloud_recovery.py restore`. See SNAPSHOTS.md.

A record in control.db opens before the first change of the cluster. It ends in the transaction that registers the new volume, or
when the operator discards the restore. Until then the Bot can neither wake nor be deleted. Nothing here continues an earlier
restore, takes over a claim or volume that it did not create, deletes one, or starts the Bot.
"""
import json
import secrets
import sqlite3
import sys
import time
from contextlib import closing, contextmanager

import httpx

from bot_host.cloud import cloud, cloud_snapshot
from bot_host.cloud.cloud_journal import WriterFence, is_name
from bot_host.cloud.cloud_restore import (
    attached_nodes,
    cluster_blockers,
    identity_blockers,
    lost_registration,
    open_restore,
    read_registration,
    refuse,
    registered_unit,
    verified_archive,
)
from bot_host.ledger.control import RESTORES, VOLUME_IDENTITY, add_volume_identity
from bot_host.snapshots.unit_recovery import (
    host_file_blockers,
    locked_unit,
    read_ledger,
    storage_blockers,
)
from bot_host.snapshots.unit_snapshot import SnapshotRefused
from bot_host.units.runtime import checked

RESTORE = 'deerflow.io/restore'
PROVISIONER = 'pv.kubernetes.io/provisioned-by'


@contextmanager
def writing(state):
    """One durable transaction. The caller holds the lock of the ledger, so `Control` cannot be open."""
    address = f'{(state / "control.db").as_uri()}?mode=rw'
    with closing(sqlite3.connect(address, uri=True, isolation_level=None)) as connection:
        connection.execute('PRAGMA synchronous=FULL')
        with connection:
            connection.execute('BEGIN IMMEDIATE')
            yield connection


def change_one(connection, statement, values):
    if connection.execute(statement, values).rowcount != 1:
        raise WriterFence('the record of the restore or the registration changed')


def open_record(loss, operation):
    with writing(loss.state) as connection:
        connection.execute(RESTORES)
        add_volume_identity(connection)
        connection.execute('INSERT INTO restores(bot,operation,unit,epoch,lost_volume) VALUES(?,?,?,?,?)',
                           (loss.bot, operation, loss.row['unit'], loss.row['epoch'], loss.registration['volume']))


def drop_record(state, bot, operation):
    with writing(state) as connection:
        change_one(connection, 'DELETE FROM restores WHERE bot=? AND operation=?', (bot, operation))


@contextmanager
def guided(loss, operation):
    """Tell the operator how to go on after every end that leaves the record open."""
    try:
        yield
    except BaseException as failure:
        pending = open_restore(loss.state, loss.bot)
        if not pending:
            raise
        guidance = (f'The restore {operation} is unfinished, so the Bot can neither wake nor be deleted. Its claim is '
                    f'{loss.unit.cluster.namespace}/{loss.unit.name}, its volume {pending["volume"] or "not known"}. '
                    'Follow "If the restore fails" in SNAPSHOTS.md')
        if isinstance(failure, Exception):
            raise WriterFence(f'{failure}. {guidance}') from failure
        print(guidance, file=sys.stderr)
        raise


def inventory(unit):
    """The name, UID and disk of the lost volume and of every one that exists before the claim, so none of them can pass for a new one."""
    known = {unit.volume, unit.identity.volume_uid, unit.identity.disk}
    for item in unit.cluster.listing('/api/v1/persistentvolumes'):
        metadata = cloud.section(item, 'metadata', 'listed volume')
        cloud.section(item, 'spec', 'listed volume')
        if not all(is_name(metadata.get(key)) for key in ('name', 'uid')):
            raise RuntimeError('a listed volume has a missing or malformed name or uid')
        known |= {metadata['name'], metadata['uid'], cloud.disk(item)}
    return known - {None}


class Replacement:
    """The claim and the volume of one restore. Both are pinned by UID, so another object under the same name is refused."""

    def __init__(self, loss, operation):
        self.loss, self.unit, self.operation = loss, loss.unit, operation
        self.known = self.claim = self.volume = self.identity = None

    def _note(self, **values):
        columns = ','.join(f'{name}=?' for name in values)
        with writing(self.loss.state) as connection:
            change_one(connection, f'UPDATE restores SET {columns} WHERE bot=? AND operation=?',
                       (*values.values(), self.loss.bot, self.operation))

    def provision(self):
        self.known = inventory(self.unit)
        open_record(self.loss, self.operation)
        try:
            claim = self.unit._create_claim({**self.unit.metadata, 'annotations': {RESTORE: self.operation}})
        except cloud.Rejected as error:
            if error.status != 409:
                drop_record(self.loss.state, self.loss.bot, self.operation)
            raise
        self.claim = cloud.section(claim, 'metadata', 'new claim').get('uid')
        if not is_name(self.claim):
            raise RuntimeError('the new claim has a missing or malformed uid')
        self._note(claim=self.claim)
        cloud.wait_for(self._bound)
        self._note(volume=self.volume, volume_uid=self.identity.volume_uid)
        if self._attached():
            raise WriterFence('the new volume is attached before its first Pod')

    def _attached(self):
        """Nodes that have the lost or the new volume, by name or by disk."""
        return attached_nodes(self.unit, self.volume, self.identity.disk)

    def _bound(self):
        """Whether the claim of this restore has its new volume. Every later call must find the same identity."""
        claim = self.unit._get('persistentvolumeclaims')
        if (not claim or claim['metadata']['uid'] != self.claim
                or cloud.section(claim['metadata'], 'annotations', 'annotations of the new claim').get(RESTORE) != self.operation):
            raise WriterFence('the claim of the restore is gone or was replaced')
        matched = self.unit._match(claim)
        if not matched:
            return False
        name, identity, volume, bound = matched
        if not bound:
            return False
        self._check_new(name, identity, volume)
        if self.volume and (name, identity) != (self.volume, self.identity):
            raise WriterFence('the volume of the restore was replaced')
        self.volume, self.identity = name, identity
        return True

    def _check_new(self, name, identity, volume):
        metadata, spec = volume['metadata'], volume['spec']
        if {name, identity.volume_uid, identity.disk} & self.known:
            raise WriterFence('the claim was bound to a volume that existed before; an existing volume is never used')
        if cloud.section(metadata, 'annotations', 'annotations of the new volume').get(PROVISIONER) != identity.driver:
            raise WriterFence('the new volume was not provisioned by its CSI driver for this claim')
        if metadata.get('deletionTimestamp') or spec.get('accessModes') != ['ReadWriteOncePod']:
            raise RuntimeError('the new volume is being deleted or is not ReadWriteOncePod')
        self.unit.cluster.verify_driver(identity.driver)
        if self.unit._claimed_volumes() != [name]:
            raise WriterFence('the new volume is not the only one of the claim')

    def fill(self, archive, manifest):
        job = {'mode': 'restore', 'unit': self.unit.unit, **{name: manifest[name] for name in ('epoch', 'size', 'sha256')}}
        with cloud_snapshot.maintenance_pod(self.unit, job, 'the new volume was not registered', 'restore', tunnel=Delivery) as delivery:
            if not self._bound():
                raise WriterFence('the claim of the restore is not bound any more')
            delivery.deliver(archive, job)

    def _blockers(self):
        unit = self.unit
        unit.cluster.verify_namespace()
        checks = {
            'the claim of the restore is not bound any more': not self._bound(),
            'a Pod or Secret of the unit is left': unit._get('pods') or unit._get('secrets'),
            'a cloud boot is still recorded': unit.journal.read(),
            'the lost volume is back': unit._volume(),
            'the lost or the new volume is still attached to a node': self._attached(),
        }
        return [message for message, blocked in checks.items() if blocked]

    def register(self):
        """Compare and set: the volume is registered only for the ledger, the bucket and the cluster that the restore was made for."""
        loss, unit = self.loss, self.unit
        cloud.wait_for(lambda: not self._attached())
        refuse(host_file_blockers(unit.root) + storage_blockers(unit.snapshots, loss.row))
        refuse(self._blockers())
        with writing(loss.state) as connection:
            if (read_ledger(loss.state, loss.bot), read_registration(loss.state, loss.bot)) != (loss.row, loss.registration):
                raise WriterFence('the ledger entry of the Bot changed during the restore')
            change_one(connection, '''DELETE FROM restores WHERE bot=? AND operation=? AND unit=? AND epoch=? AND lost_volume=?
                                      AND claim=? AND volume=? AND volume_uid=?''',
                       (loss.bot, self.operation, unit.unit, loss.row['epoch'], unit.volume, self.claim, self.volume,
                        self.identity.volume_uid))
            columns = 'volume', *VOLUME_IDENTITY
            change_one(connection, f'''UPDATE cloud_units SET {",".join(f"{column}=?" for column in columns)}
                                       WHERE bot=? AND unit=? AND target=? AND {" AND ".join(f"{column} IS ?" for column in columns)}''',
                       (self.volume, *self.identity, loss.bot, unit.unit, unit.cluster.target, unit.volume, *unit.identity))


class Delivery(cloud_snapshot.Tunnel):
    """Hands the archive to the Pod. Only its status counts, because the answer to an upload can be lost and proves no restore."""

    def _send(self, archive, size):
        try:
            with archive.open('rb') as source:
                answer = self.client.put(self._url('/archive'), content=source, headers={'Content-Length': str(size)})
        except httpx.TransportError:
            return
        if answer.status_code not in (200, 409, 422):
            raise RuntimeError(f'the maintenance Pod answered {answer.status_code} to the archive')

    def deliver(self, archive, job):
        expected = {'state': 'restored', **{name: job[name] for name in ('unit', 'epoch', 'size', 'sha256')}}
        heard, sent = time.monotonic(), 0
        deadline = heard + cloud_snapshot.BUILD
        while time.monotonic() < deadline:
            try:
                report = checked(self.client.get(self._url('/status')))
                heard = time.monotonic()
            except httpx.TransportError:
                self.unit._running()
                if time.monotonic() - heard > cloud_snapshot.SILENCE:
                    raise cloud.Unconfirmed(f'no answer over the port-forward for {cloud_snapshot.SILENCE} seconds; see {self.unit.log}') from None
                report = {'state': 'checking'}
            match report:
                case {'state': 'checking' | 'receiving' | 'installing'}:
                    time.sleep(cloud_snapshot.POLL)
                case {'state': 'waiting'}:
                    if sent == cloud_snapshot.TRANSFERS:
                        raise RuntimeError(f'the archive did not arrive intact in {sent} transfers')
                    sent += 1
                    self._send(archive, job['size'])
                case {'state': 'refused', 'error': str() as reason}:
                    raise SnapshotRefused(f'the maintenance Pod refused the restore: {reason[:500]!r}')
                case {'state': 'restored'} if sent and json.dumps(report, sort_keys=True) == json.dumps(expected, sort_keys=True):
                    return
                case _:
                    raise RuntimeError('unexpected answer of the maintenance Pod')
        raise cloud.Unconfirmed(f'the maintenance Pod did not finish the restore in {cloud_snapshot.BUILD} seconds')


def restore(root, bot, identity, epoch, lost_volume, *, writer_fenced, ledger_current, owner_mode=False):
    """Fill a new volume from the recorded snapshot and register it in place of the lost one. The next wake of the host does the rest."""
    if not writer_fenced:
        raise SnapshotRefused('restore needs --writer-fenced: confirm that nothing can write the lost volume or its disk any more')
    if not ledger_current:
        raise SnapshotRefused('restore needs --ledger-current: confirm that this state is the original of the last host, not a backup or a copy')
    with lost_registration(root, bot, identity, epoch, owner_mode) as loss:
        if lost_volume != loss.registration['volume']:
            raise SnapshotRefused('that lost volume is not the registered one; inspect again')
        operation = secrets.token_hex(8)
        replacement = Replacement(loss, operation)
        with guided(loss, operation):
            with verified_archive(loss) as (archive, manifest):
                replacement.provision()
                replacement.fill(archive, manifest)
            replacement.register()
        return {'bot': bot, 'unit': identity, 'epoch': epoch, 'operation': operation, 'lost_volume': lost_volume,
                'volume': replacement.volume, 'manifest': manifest, 'waiting': loss.row['waiting'], 'restored': True}


def discard(root, bot, operation, owner_mode=False):
    """Forget a failed restore once the cluster shows nothing of it. The operator removes the claim; this deletes only the record."""
    with locked_unit(root, bot) as (state, _, path):
        pending = open_restore(state, bot)
        if not pending or pending['operation'] != operation:
            raise SnapshotRefused('that is not the unfinished restore of the Bot; inspect again')
        with registered_unit(state, bot, path) as (registration, unit):
            if (registration['account'] is not None) != owner_mode:
                raise SnapshotRefused('the Bot belongs to the other mode; check --owner-mode')
            if (pending['unit'], pending['lost_volume']) != (registration['unit'], registration['volume']):
                raise WriterFence('the unfinished restore does not match the registration')
            refuse(identity_blockers(registration))
            refuse(cluster_blockers(unit, *([pending['volume']] if pending['volume'] else [])))
        drop_record(state, bot, operation)
    return {'bot': bot, 'discarded': operation, 'volume': pending['volume'], 'registered_volume': registration['volume']}
