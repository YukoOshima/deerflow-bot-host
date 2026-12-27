"""Inspect, stop or release one fenced cloud boot by hand, while its host is stopped.

`stop` asks the cluster for a graceful end and accepts only kubelet evidence. `release` records the operator's word
that a named node cannot write any more. Neither forces a delete, taints a node or touches a CSI finalizer.
"""
import argparse
import json
import os
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

from cloud import BOOT_LABEL, Cluster
from cloud_journal import UNSCHEDULED, WriterFence, attestation, stop_evidence
from control import Control


@contextmanager
def stopped_host(root, bot, owner_mode=False):
    """The control ledger has one owner, so a running host makes this fail."""
    if not (root / 'control.db').is_file():
        raise ValueError(f'no control ledger in {root}')
    cluster = Cluster()
    try:
        store = Control(root, cloud=cluster.target, owned=owner_mode)
        try:
            if not store.cloud_unit(bot):
                raise ValueError('unknown cloud Bot')
            yield cluster.runtime(root / 'units' / bot, store)
        finally:
            store.close()
    finally:
        cluster.close()


def inspect(unit):
    unit.cluster.verify_namespace()
    pod = unit._get('pods')
    seen = pod and {'uid': pod['metadata']['uid'], 'boot': pod['metadata']['labels'].get(BOOT_LABEL),
                    'node': pod['spec'].get('nodeName'), 'phase': pod.get('status', {}).get('phase'),
                    'deleting': bool(pod['metadata'].get('deletionTimestamp')), 'evidence': stop_evidence(pod)}
    return {'unit': unit.unit, 'record': unit.journal.read(), 'pod': seen, 'secret': bool(unit._get('secrets')),
            'volume': unit.volume, 'attached': unit.attachments()}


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
    for name in ('inspect', 'stop', 'release'):
        command = commands.add_parser(name)
        command.add_argument('bot')
    command.add_argument('--boot', required=True)
    command.add_argument('--node', required=True, help=f'the node that inspect shows, or {UNSCHEDULED}')
    command.add_argument('--writer-stopped', action='store_true')
    args = parser.parse_args()
    try:
        with stopped_host(args.root, args.bot, args.owner_mode) as unit:
            match args.command:
                case 'inspect':
                    result = inspect(unit)
                case 'stop':
                    result = stop(unit)
                case 'release':
                    result = release(unit, args.boot, args.node, args.writer_stopped)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f'cloud recovery: {error}')
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
