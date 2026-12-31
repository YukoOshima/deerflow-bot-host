"""Inspect, stop or release one fenced cloud boot, or snapshot a stopped unit, by hand and while the host is stopped.

`stop` asks the cluster for a graceful end and accepts only kubelet evidence. `release` records the operator's word
that a named node cannot write any more. `reconcile-volume` records the identity of a volume that an earlier release registered
by name only, exactly as the operator confirmed it; see CLOUD.md. `snapshot` uploads the volume through a maintenance Pod.
`verify-restore` checks, without a change, whether the recorded snapshot could stand in for a lost volume. `restore` installs it in a new volume and
registers that one; `discard-restore` forgets a failed restore after you removed what it left. See SNAPSHOTS.md.
None of them forces a delete, taints a node or touches a CSI finalizer.
"""
import argparse
import json
import os
import signal
import sqlite3
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

from bot_host.cloud.cloud import BOOT_LABEL, Cluster
from bot_host.cloud.cloud_api import is_name
from bot_host.cloud.cloud_journal import (
    UNSCHEDULED,
    WriterFence,
    attestation,
    stop_evidence,
)
from bot_host.cloud.cloud_replace import discard, restore
from bot_host.cloud.cloud_restore import verify_restore
from bot_host.cloud.cloud_snapshot import snapshot
from bot_host.cloud.cloud_volumes import VolumeIdentity
from bot_host.ledger.control import Control


@contextmanager
def stopped_host(root, bot, owner_mode=False):
    """The control ledger has one owner, so a running host makes this fail. Open boots and writes stay for the next host."""
    if not (root / 'control.db').is_file():
        raise ValueError(f'no control ledger in {root}')
    cluster = Cluster()
    try:
        store = Control(root, cloud=cluster.target, owned=owner_mode, recover=False)
        try:
            if not store.cloud_unit(bot):
                raise ValueError('unknown cloud Bot')
            yield cluster.runtime(root / 'units' / bot, store)
        finally:
            store.close()
    finally:
        cluster.close()


def claimed_volume(unit):
    """The volume that the claim names now. A writer of this unit can hold it even if it is not the registered one."""
    claim = unit._get('persistentvolumeclaims')
    name = claim['spec'].get('volumeName') if claim else None
    if name not in (None, '') and not is_name(name):
        raise RuntimeError('the claim names a malformed volume')
    return name or None


def observe(unit):
    """What the cluster shows for the claim now, to compare by hand. It is no proof that this is the volume of the Bot."""
    try:
        matched = unit._match()
    except RuntimeError as error:
        return {'error': str(error)}
    if not matched:
        return {'error': 'the claim names no volume yet'}
    name, identity, _, bound = matched
    return {'volume': name, **identity._asdict(), 'bound': bound}


def inspect(unit):
    unit.cluster.verify_namespace()
    pod, pending = unit._get('pods'), unit.store.restoration(unit.root.name)
    seen = pod and {'uid': pod['metadata']['uid'], 'boot': pod['metadata']['labels'].get(BOOT_LABEL),
                    'node': pod['spec'].get('nodeName'), 'phase': pod.get('status', {}).get('phase'),
                    'deleting': bool(pod['metadata'].get('deletionTimestamp')), 'evidence': stop_evidence(pod)}
    return {'unit': unit.unit, 'record': unit.journal.read(), 'pod': seen, 'secret': bool(unit._get('secrets')),
            'volume': unit.volume, 'identity': unit.identity._asdict(),
            'attached': unit.attachments(pending and pending['volume'], claimed_volume(unit)), 'restore': pending,
            'generation': unit.store.generation(unit.root.name)}


def reconcile(unit, volume, identity, volume_verified):
    """Record the identity of a volume that an earlier release registered by name only. It changes nothing in the cluster."""
    if not volume_verified:
        raise WriterFence('reconcile-volume needs --volume-verified: confirm that this claim and this disk are the ones the Bot has '
                          'always used, not others under the same names')
    seen = inspect(unit)
    checks = {
        'a restore is unfinished': seen['restore'],
        'a boot, Pod or Secret of the unit is left; settle it first': seen['record'] or seen['pod'] or seen['secret'],
        'no volume is registered, so there is nothing to reconcile': not unit.volume,
        'the registration already has an identity, and none is ever replaced': not unit.identity.unknown,
        'that volume is not the registered one': volume != unit.volume,
        f'the volume is still attached to {seen["attached"]}': seen['attached'],
    }
    if refusals := [message for message, refused in checks.items() if refused]:
        raise WriterFence('; '.join(refusals))
    matched = unit._match()
    if not matched or not matched[3] or matched[:2] != (volume, identity):
        raise WriterFence('the bound claim and its volume do not have the confirmed identity; there is no override')
    if matched[2]['metadata'].get('deletionTimestamp'):
        raise WriterFence('the volume is being deleted')
    if unit._claimed_volumes(identity.disk) != [volume] or unit.attachments(identity.disk):
        raise WriterFence('another volume or an attachment leads to the same claim or disk')
    unit.store.reconcile_volume(unit.unit, volume, identity)
    unit.identity = identity
    return inspect(unit)


def stop(unit):
    unit._evict()
    return inspect(unit)


def release(unit, boot, node, writer_stopped):
    if not writer_stopped:
        raise WriterFence('release needs --writer-stopped: confirm that the node is powered off or cut from the volume')
    seen = inspect(unit)
    record, pod = seen['record'], seen['pod']
    if not record:
        raise WriterFence('no recorded boot to release')
    if record['boot'] != boot:
        raise WriterFence('that boot is not the recorded one; inspect again')
    if pod and ((pod['boot'] or pod['uid']) != boot or record['pod'] not in (None, pod['uid'])):
        raise WriterFence('the Gateway Pod does not belong to the recorded boot')
    if pod and not pod['deleting']:
        raise WriterFence('the Gateway Pod is not being deleted; run stop first')
    if node != ((pod and pod['node']) or record['node'] or UNSCHEDULED):
        raise WriterFence('that node is not the one of the recorded boot; inspect again')
    if seen['attached']:
        raise WriterFence(f'the volume is still attached to {seen["attached"]}; have the cluster detach it first')
    known = {'pod': pod['uid'], 'node': pod['node'] or record['node']} if pod else {}
    if pod or record['requested']:
        proven = record['stopped'] and all(record[key] == value for key, value in known.items())
        if not proven:
            stopped = attestation(known.get('node', record['node']))
            unit.journal.update(requested=True, stopped=stopped, **known)
    unit._evict()
    return inspect(unit)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--owner-mode', action='store_true', help='the state belongs to a host in owner mode')
    commands = parser.add_subparsers(dest='command', required=True)
    parsers = {name: commands.add_parser(name)
               for name in ('inspect', 'stop', 'release', 'reconcile-volume', 'snapshot', 'verify-restore', 'restore', 'discard-restore')}
    for command in parsers.values():
        command.add_argument('bot')
    parsers['release'].add_argument('--boot', required=True)
    parsers['release'].add_argument('--node', required=True, help=f'the node that inspect shows, or {UNSCHEDULED}')
    parsers['release'].add_argument('--writer-stopped', action='store_true')
    for name in ('volume', *VolumeIdentity._fields):
        parsers['reconcile-volume'].add_argument('--' + name.replace('_', '-'), required=True, help=f'observed.{name} that inspect shows')
    parsers['reconcile-volume'].add_argument('--volume-verified', action='store_true',
                                             help='your statement that the Bot has always used exactly this claim and this disk')
    for name in ('snapshot', 'verify-restore', 'restore'):
        parsers[name].add_argument('--unit', required=True, help='generation.unit that inspect shows')
        parsers[name].add_argument('--epoch', type=int, required=True, help='generation.issued that inspect shows')
    parsers['restore'].add_argument('--lost-volume', required=True, help='volume that inspect shows')
    parsers['restore'].add_argument('--writer-fenced', action='store_true',
                                    help='your statement that nothing can write the lost volume or its disk any more')
    parsers['restore'].add_argument('--ledger-current', action='store_true',
                                    help='your statement that this state is the original of the last host, not a restored backup or a copy')
    parsers['discard-restore'].add_argument('--operation', required=True, help='restore.operation that inspect shows')
    args = parser.parse_args()
    if args.command in ('snapshot', 'verify-restore', 'restore', 'discard-restore'):
        for ending in (signal.SIGTERM, signal.SIGHUP):
            signal.signal(ending, lambda number, frame: sys.exit(128 + number))
    try:
        if args.command == 'verify-restore':
            result = verify_restore(args.root, args.bot, args.unit, args.epoch, args.owner_mode)
        elif args.command == 'restore':
            result = restore(args.root, args.bot, args.unit, args.epoch, args.lost_volume, writer_fenced=args.writer_fenced,
                             ledger_current=args.ledger_current, owner_mode=args.owner_mode)
        elif args.command == 'discard-restore':
            result = discard(args.root, args.bot, args.operation, args.owner_mode)
        else:
            with stopped_host(args.root, args.bot, args.owner_mode) as unit:
                match args.command:
                    case 'inspect':
                        result = {**inspect(unit), 'observed': observe(unit)}
                    case 'reconcile-volume':
                        identity = VolumeIdentity(*(getattr(args, name) for name in VolumeIdentity._fields))
                        result = reconcile(unit, args.volume, identity, args.volume_verified)
                    case 'stop':
                        result = stop(unit)
                    case 'release':
                        result = release(unit, args.boot, args.node, args.writer_stopped)
                    case 'snapshot':
                        result = snapshot(unit, args.unit, args.epoch)
    except (OSError, RuntimeError, ValueError, sqlite3.Error, subprocess.SubprocessError) as error:
        sys.exit(f'cloud recovery: {error}')
    print(json.dumps(result, indent=2))
