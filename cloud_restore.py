"""Check whether the last recorded snapshot could stand in for the lost volume of a cloud Bot, for `cloud_recovery.py verify-restore`.

This only reads: it creates no volume, changes no record of the Bot and clears no fence. `Control` would migrate the ledger, so
it is not used here. See SNAPSHOTS.md.
"""
import json
from contextlib import closing
from types import SimpleNamespace

from cloud import STORAGE_API, Cluster, section
from cloud_journal import is_name
from unit_recovery import (
    continuity_blockers,
    host_file_blockers,
    locked_unit,
    open_ledger,
    private_work,
    storage_blockers,
)
from unit_snapshot import UNIT, SnapshotRefused, check_archive

NUMBERS = ('deleting', 'tail', 'imported', 'ack', 'issued', 'confirmed', 'epoch', 'stored_tail', 'waiting')
MEANING = ('These checks held while this command ran, and nothing records that. They do not authorize a new claim or volume, a boot '
           'marker, a change of control.db, the release of a fence or a start of the Bot.')


def refuse(blockers):
    if blockers:
        raise SnapshotRefused('; '.join(blockers))


def read_registration(root, bot):
    """The cloud registration of the Bot, its owner, and whether its queue is numbered and answered without a gap."""
    with open_ledger(root) as connection:
        return dict(connection.execute('''
            SELECT account, target, cloud_units.unit, volume,
                EXISTS(SELECT 1 FROM owners WHERE owners.account=bots.account AND token_file!='') AS enrolled,
                tail=(SELECT count(*) FROM mail WHERE mail.bot=bots.bot)
                    AND tail=(SELECT count(*) FROM mail WHERE mail.bot=bots.bot AND seq BETWEEN 1 AND tail)
                    AND NOT EXISTS(SELECT 1 FROM mail WHERE mail.bot=bots.bot AND seq<=ack AND reply IS NULL) AS continuous
            FROM bots LEFT JOIN cloud_units USING(bot) WHERE bots.bot=?''', (bot,)).fetchone())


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
    return [message for message, blocked in checks.items() if blocked] + continuity_blockers(row)


def is_inline_csi(volume):
    """Whether this is the complete CSI source of a volume that a Pod defines inline, so that no PersistentVolume belongs to it."""
    source = volume.get('csi') if isinstance(volume, dict) else None
    return (isinstance(source, dict) and is_name(source.get('driver'))
            and isinstance(source.get('volumeHandle'), str) and source['volumeHandle'] != '')


def attached_nodes(unit):
    """Nodes that still have the lost volume, by one listing: another one could differ from the answer that was validated.

    Every attachment must have exactly one valid source, because an unclear one could be the one of the lost volume.
    """
    nodes = []
    for item in unit.cluster.listing(STORAGE_API + '/volumeattachments'):
        spec = section(item, 'spec', 'volume attachment')
        source = section(spec, 'source', 'source of a volume attachment')
        name, node = source.get('persistentVolumeName'), spec.get('nodeName')
        valid = is_inline_csi(source.get('inlineVolumeSpec')) if 'inlineVolumeSpec' in source else is_name(name)
        if len(source) != 1 or not valid or (name == unit.volume and not is_name(node)):
            raise RuntimeError('malformed volume attachment; cannot show that the volume is detached')
        if name == unit.volume:
            nodes.append(node)
    return nodes


def cluster_blockers(unit):
    """What is left of the lost volume or of a writer. A denied, partial or malformed answer raises: it shows no absence."""
    unit.cluster.verify_namespace()
    present = [kind for kind in ('pods', 'secrets', 'persistentvolumeclaims') if unit._get(kind)]
    volumes = {*unit._claimed_volumes(), *([unit.volume] if unit._volume() else [])}
    checks = {
        'a cloud boot is still recorded; settle it with `cloud_recovery.py stop` or `release`': unit.journal.read(),
        f'the cluster still has {present} of the unit': present,
        f'the cluster still has the volumes {sorted(volumes)} of the unit': volumes,
        'the lost volume is still attached to a node': attached_nodes(unit),
    }
    return [message for message, blocked in checks.items() if blocked]


def verify_restore(root, bot, identity, epoch, owner_mode=False):
    """Verify the recorded snapshot down to its database, and that nothing of the lost volume is left before and after that."""
    with locked_unit(root, bot) as (state, row, volume):
        registration = read_registration(state, bot)
        refuse(registration_blockers(row, registration, owner_mode) + host_file_blockers(volume))
        if (identity, epoch) != (row['unit'], row['epoch']):
            raise SnapshotRefused('that unit and epoch are not the recorded ones; inspect again')
        with closing(Cluster()) as cluster:
            if registration['target'] != cluster.target or (row['bucket'], row['endpoint']) != (cluster.bucket, cluster.endpoint):
                raise SnapshotRefused('the cloud target differs from the registration or its snapshot')
            registered = registration['unit'], registration['volume']
            unit = cluster.runtime(volume, SimpleNamespace(cloud_unit=lambda name: registered))
            refuse(cluster_blockers(unit) + storage_blockers(unit.snapshots, row))
            with private_work(volume) as work:
                archive = work / 'snapshot.tar'
                manifest = unit.snapshots.restore(epoch, archive)
                if manifest != json.loads(row['manifest']):
                    raise SnapshotRefused('the published manifest is not the recorded one')
                check_archive(archive, identity, epoch, work)
            refuse(cluster_blockers(unit) + storage_blockers(unit.snapshots, row))
    return {'bot': bot, 'unit': identity, 'epoch': epoch, 'lost_volume': registration['volume'], 'manifest': manifest,
            'waiting': row['waiting'], 'verified': True, 'meaning': MEANING}
