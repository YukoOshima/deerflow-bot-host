"""Check whether the last recorded snapshot could stand in for the lost volume of a cloud Bot, for `cloud_recovery.py verify-restore`.

This only reads: it creates no volume, changes no record of the Bot and clears no fence. `Control` would migrate the ledger, so
it is not used here. See SNAPSHOTS.md.
"""
import json
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

from bot_host.cloud import cloud_volumes
from bot_host.cloud.cloud import Cluster, KubernetesRuntime
from bot_host.cloud.cloud_api import is_name
from bot_host.cloud.cloud_volumes import VolumeIdentity
from bot_host.ledger.schema import VOLUME_IDENTITY, volume_identity_columns
from bot_host.snapshots.unit_archive import SnapshotRefused, check_archive
from bot_host.snapshots.unit_recovery import (
    continuity_blockers,
    host_file_blockers,
    locked_unit,
    open_ledger,
    private_work,
    storage_blockers,
)
from bot_host.snapshots.unit_snapshot import UNIT

NUMBERS = ('deleting', 'tail', 'imported', 'ack', 'issued', 'confirmed', 'epoch', 'stored_tail', 'waiting')
MEANING = ('These checks held while this command ran, and nothing records that. They do not authorize a new claim or volume, a boot '
           'marker, a change of control.db, the release of a fence or a start of the Bot.')


def refuse(blockers):
    if blockers:
        raise SnapshotRefused('; '.join(blockers))


def read_registration(root, bot):
    """The cloud registration of the Bot, its owner, and whether its queue is numbered and answered without a gap.

    A ledger that no newer host opened has no columns for the identity of the volume. It reads like an empty identity.
    """
    with open_ledger(root) as connection:
        present = volume_identity_columns(connection)
        identity = ', '.join(column if column in present else f'NULL AS {column}' for column in VOLUME_IDENTITY)
        return dict(connection.execute(f'''
            SELECT account, target, cloud_units.unit, volume, {identity},
                EXISTS(SELECT 1 FROM owners WHERE owners.account=bots.account AND token_file!='') AS enrolled,
                tail=(SELECT count(*) FROM mail WHERE mail.bot=bots.bot)
                    AND tail=(SELECT count(*) FROM mail WHERE mail.bot=bots.bot AND seq BETWEEN 1 AND tail)
                    AND NOT EXISTS(SELECT 1 FROM mail WHERE mail.bot=bots.bot AND seq<=ack AND reply IS NULL) AS continuous
            FROM bots LEFT JOIN cloud_units USING(bot) WHERE bots.bot=?''', (bot,)).fetchone())


def recorded_identity(registration):
    return VolumeIdentity(*(registration[column] for column in VOLUME_IDENTITY))


def identity_blockers(registration):
    """A lost volume without any recorded identity can still be replaced, because nothing of it is used again."""
    identity = recorded_identity(registration)
    return [] if identity.valid or identity.unknown else ['the registration has an incomplete or malformed volume identity']


def registration_blockers(row, registration, owner_mode):
    """Everything that the ledger alone can show, before the cluster or the bucket is asked."""
    if not row['cloud']:
        return ['the Bot does not belong to a cloud host']
    if row['epoch'] is None:
        return ['no snapshot is recorded for the Bot']
    if any(type(row[name]) is not int for name in NUMBERS) or not isinstance(row['manifest'], str):
        return ['the ledger entry of the Bot is malformed']
    if not isinstance(registration['unit'], str) or not UNIT.fullmatch(registration['unit']) or not is_name(registration['volume']):
        return ['the registration has no valid unit or no recorded volume']
    checks = {
        'the boots belong to another registration': row['unit'] != registration['unit'],
        'the Bot belongs to the other mode; check --owner-mode': (registration['account'] is not None) != owner_mode,
        'the owner of the Bot is not enrolled': owner_mode and not registration['enrolled'],
        'the stored messages do not match the queue': not registration['continuous'],
    }
    return [message for message, blocked in checks.items() if blocked] + identity_blockers(registration) + continuity_blockers(row)


def open_restore(root, bot):
    """The unfinished restore of the Bot, or None. A ledger that no newer host opened has no table for it."""
    with open_ledger(root) as connection:
        if not connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='restores'").fetchone():
            return None
        row = connection.execute('SELECT * FROM restores WHERE bot=?', (bot,)).fetchone()
        return dict(row) if row else None


def attached_nodes(unit, *others):
    """Nodes that still have the lost volume or one of the others, by one listing: another one could differ from the validated answer."""
    return cloud_volumes.attached_nodes(unit.cluster, {unit.volume, unit.identity.disk, *others} - {None})


def cluster_blockers(unit, *others):
    """What is left of the lost volume or of a writer. A denied, partial or malformed answer raises: it shows no absence."""
    unit.cluster.verify_namespace()
    present = [kind for kind in ('pods', 'secrets', 'persistentvolumeclaims') if unit._get(kind)]
    volumes = {*unit._claimed_volumes(), *(name for name in (unit.volume, *others) if unit._volume(name))}
    checks = {
        'a cloud boot is still recorded; settle it with `cloud_recovery.py stop` or `release`': unit.journal.read(),
        f'the cluster still has {present} of the unit': present,
        f'the cluster still has the volumes {sorted(volumes)} of the unit': volumes,
        'the lost volume is still attached to a node': attached_nodes(unit, *others),
    }
    return [message for message, blocked in checks.items() if blocked]


@dataclass(frozen=True)
class Loss:
    """A Bot whose volume is gone, with the ledger entries that were read under the locks."""
    state: Path
    bot: str
    row: dict
    registration: dict
    unit: KubernetesRuntime

    def refuse_remains(self):
        refuse(cluster_blockers(self.unit) + storage_blockers(self.unit.snapshots, self.row))


@contextmanager
def registered_unit(state, bot, volume):
    """The registration, and its unit on the cluster that it names. Nothing here can register another volume."""
    registration = read_registration(state, bot)
    with closing(Cluster()) as cluster:
        if registration['target'] != cluster.target:
            raise SnapshotRefused('the cloud target differs from the registration or its snapshot')
        registered, identity = (registration['unit'], registration['volume']), recorded_identity(registration)
        yield registration, cluster.runtime(volume, SimpleNamespace(cloud_unit=lambda name: registered,
                                                                    volume_identity=lambda name: identity))


@contextmanager
def lost_registration(root, bot, identity, epoch, owner_mode=False):
    """Hold the locks of the ledger and the unit, and yield the loss once the ledger alone shows nothing against a restore."""
    with locked_unit(root, bot) as (state, row, volume):
        if pending := open_restore(state, bot):
            raise SnapshotRefused(f'the restore {pending["operation"]} is unfinished; see SNAPSHOTS.md, "If the restore fails"')
        refuse(registration_blockers(row, read_registration(state, bot), owner_mode) + host_file_blockers(volume))
        if (identity, epoch) != (row['unit'], row['epoch']):
            raise SnapshotRefused('that unit and epoch are not the recorded ones; inspect again')
        with registered_unit(state, bot, volume) as (registration, unit):
            if (row['bucket'], row['endpoint']) != (unit.cluster.bucket, unit.cluster.endpoint):
                raise SnapshotRefused('the cloud target differs from the registration or its snapshot')
            yield Loss(state, bot, row, registration, unit)


@contextmanager
def verified_archive(loss):
    """Yield the downloaded snapshot after it passed the checks of a restore, with nothing left of the volume before and after that."""
    loss.refuse_remains()
    with private_work(loss.unit.root) as work:
        archive = work / 'snapshot.tar'
        manifest = loss.unit.snapshots.restore(loss.row['epoch'], archive)
        if manifest != json.loads(loss.row['manifest']):
            raise SnapshotRefused('the published manifest is not the recorded one')
        check_archive(archive, loss.row['unit'], loss.row['epoch'], work)
        loss.refuse_remains()
        yield archive, manifest


def verify_restore(root, bot, identity, epoch, owner_mode=False):
    """Verify the recorded snapshot down to its database, and that nothing of the lost volume is left before and after that."""
    with lost_registration(root, bot, identity, epoch, owner_mode) as loss, verified_archive(loss) as (_, manifest):
        return {'bot': bot, 'unit': identity, 'epoch': epoch, 'lost_volume': loss.registration['volume'], 'manifest': manifest,
                'waiting': loss.row['waiting'], 'verified': True, 'meaning': MEANING}
