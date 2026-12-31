"""Opt-in acceptance run against a real disposable namespace, CSI class and snapshot bucket.

Without --execute it prints the plan and contacts nothing. It creates and deletes real resources, so it refuses every
target that is not named, marked and empty. A failed run keeps its resources and its state for inspection.
"""
import argparse
import json
import os
import re
import secrets
import subprocess
import sys
import time
from pathlib import Path

from bot_host.cloud.cloud import Cluster
from bot_host.cloud.cloud_api import STORAGE_API
from bot_host.edge.host import Host
from bot_host.edge.pump import Pump
from bot_host.snapshots.object_store import Snapshots

MARK = 'deerflow.io/disposable'
BOT, ROUTE = 'acceptance', 'acceptance-chat'
IDLE = 45
HOLD = 10
PLAN = ('refuse any namespace or bucket that is not marked, dedicated and empty',
        'finish a Run in a real Gateway Pod on a new CSI volume',
        'keep a second Pod off the volume, and refuse a second boot',
        'pause to zero with kubelet stop evidence and a detached volume',
        'wake on the same volume and recall the file',
        'delete the Pod, Secret, claim, volume and object versions, and spare a neighbour prefix')


class Refused(RuntimeError):
    """The target is not proven disposable, or a check failed."""


def require(condition, message):
    if not condition:
        raise Refused(message)


def eventually(read, seconds, message):
    deadline = time.monotonic() + seconds
    while not (result := read()):
        require(time.monotonic() < deadline, 'timed out: ' + message)
        time.sleep(.2)
    return result


def check_request(confirm, root):
    """Checks that need no network. They run before a client exists."""
    context, namespace = os.environ.get('BOT_KUBE_CONTEXT', ''), os.environ.get('BOT_KUBE_NAMESPACE', '')
    require(re.fullmatch('bot-accept-[a-z0-9-]*[a-z0-9]', namespace), 'BOT_KUBE_NAMESPACE must start with bot-accept-')
    require(context and confirm == f'{context}/{namespace}', '--confirm must repeat BOT_KUBE_CONTEXT/BOT_KUBE_NAMESPACE')
    require(not root.exists(), '--root must be a new directory')
    bucket = os.environ.get('BOT_SNAPSHOT_BUCKET', '')
    require(not bucket or bucket.startswith('bot-accept-'), 'BOT_SNAPSHOT_BUCKET must start with bot-accept-')
    require(not os.environ.get('BOT_MODEL_API_KEY'), 'unset BOT_MODEL_API_KEY: this run uses the offline model')


def check_cluster(cluster):
    namespace = cluster.request(f'/api/v1/namespaces/{cluster.namespace}')['metadata']
    require(namespace['uid'] == cluster.namespace_uid and not namespace.get('deletionTimestamp'), 'namespace is changing')
    require(namespace.get('labels', {}).get(MARK) == 'true', f'namespace lacks the label {MARK}=true')
    for resource in ('pods', 'persistentvolumeclaims', 'secrets'):
        require(not cluster.listing(f'/api/v1/namespaces/{cluster.namespace}/{resource}'), f'namespace already has {resource}')
    storage = cluster.request(f'{STORAGE_API}/storageclasses/{cluster.storage}')
    require(storage.get('reclaimPolicy', 'Delete') == 'Delete', 'storage class must reclaim with Delete')
    require(storage.get('volumeBindingMode', 'Immediate') == 'Immediate', 'storage class must bind with Immediate')
    cluster.verify_driver(storage['provisioner'])


def check_bucket(cluster):
    """The whole `bots/` tree must be empty, so nothing that this run deletes can be someone else's."""
    snapshots = Snapshots(cluster.bucket, 'bots/', cluster.endpoint)
    try:
        tags = snapshots.client.get_bucket_tagging(Bucket=cluster.bucket)['TagSet']
    except Exception as error:
        raise Refused('cannot read the bucket tags') from error
    require({'Key': MARK, 'Value': 'true'} in tags, f'bucket lacks the tag {MARK}=true')
    require(not snapshots.residue(), 'the bucket already has data under bots/')


def answered(host, seq):
    worker = host.pumps[BOT]

    def read():
        require(not worker.error, f'host blocked: {worker.error}')
        return host.store.receipt(BOT, seq)['reply']

    return eventually(read, 300, f'reply {seq}')


def stopped(host):
    worker = host.pumps[BOT]

    def read():
        require(not worker.error, f'host blocked: {worker.error}')
        return worker.phase == 'stopped'

    eventually(read, IDLE + 300, 'idle stop')


def check_exclusive(cluster, unit, hold):
    """A second Pod asks for the claim. It must stay unscheduled because of it."""
    pods = f'/api/v1/namespaces/{cluster.namespace}/pods'
    name = 'bot-rival-' + secrets.token_hex(4)
    writer = unit._get('pods')['metadata']['uid']
    template = unit._get('pods')['spec']
    rival = cluster.request(pods, 'POST', {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name}, 'spec': {
        'restartPolicy': 'Never', 'automountServiceAccountToken': False, 'securityContext': template['securityContext'],
        'containers': [{'name': 'rival', 'image': cluster.image, 'command': ['/bin/true'],
                        'securityContext': template['containers'][0]['securityContext'],
                        'volumeMounts': [{'name': 'data', 'mountPath': '/unit'}]}],
        'volumes': [{'name': 'data', 'persistentVolumeClaim': {'claimName': unit.name}}]}})
    try:
        def refusal():
            pod = cluster.request(f'{pods}/{name}')
            require(not pod['spec'].get('nodeName'), 'a second Pod was scheduled onto the exclusive volume')
            return next((condition for condition in pod.get('status', {}).get('conditions', [])
                         if condition['type'] == 'PodScheduled' and condition['status'] == 'False'), None)

        condition = eventually(refusal, 60, 'scheduler verdict on the second Pod')
        require('ReadWriteOncePod' in condition.get('message', ''), 'the second Pod waits for another reason than the volume')
        deadline = time.monotonic() + hold
        while time.monotonic() < deadline:
            refusal()
            time.sleep(1)
    finally:
        cluster.request(f'{pods}/{name}', 'DELETE', {'apiVersion': 'v1', 'kind': 'DeleteOptions',
                                                     'preconditions': {'uid': rival['metadata']['uid']}}, missing=True)
        eventually(lambda: cluster.request(f'{pods}/{name}', missing=True) is None, 90, 'removal of the second Pod')
    current = unit._get('pods')
    require(current and current['metadata']['uid'] == writer and not current['metadata'].get('deletionTimestamp'),
            'the writer ended during the exclusivity check, so it proved nothing')


def check_fence(cluster, host):
    second = cluster.runtime(host.root / 'units' / BOT, host.store)
    try:
        second.provision()
    except RuntimeError as error:
        require('earlier cloud boot' in str(error), f'a second boot failed for another reason: {error}')
    else:
        raise Refused('a second boot was admitted next to a live writer')


def seed(snapshots):
    """Two versions, a delete marker and an unfinished upload."""
    client, key = snapshots.client, snapshots.prefix + 'epoch-1/snapshot'
    for body in (b'first', b'second'):
        client.put_object(Bucket=snapshots.bucket, Key=key, Body=body)
    client.delete_object(Bucket=snapshots.bucket, Key=key)
    client.create_multipart_upload(Bucket=snapshots.bucket, Key=key)
    client.put_object(Bucket=snapshots.bucket, Key=snapshots.prefix + 'epoch-2/snapshot', Body=b'current')


def drill(host, report, hold=HOLD):
    cluster = host.cloud
    host.execute('register', BOT, ROUTE)
    host.execute('send', ROUTE, '1', 'remember cedar')
    answered(host, 1)
    unit = host.pumps[BOT].runtime
    volume = unit.volume, unit.identity
    require(unit.identity.valid, 'the first boot recorded no volume identity')
    report('run')
    check_exclusive(cluster, unit, hold)
    check_fence(cluster, host)
    report('exclusive')
    stopped(host)
    unit._verify_exclusive()
    require(unit.journal.read() is None and unit._get('pods') is None and unit._get('secrets') is None,
            'idle stop left a boot behind')
    report('pause')
    host.execute('send', ROUTE, '2', 'recall')
    require('cedar' in answered(host, 2) and (unit.volume, unit.identity) == volume, 'the second boot lost the data of the first')
    report('wake')
    neighbour = None
    if unit.snapshots:
        neighbour = Snapshots(cluster.bucket, f'bots/neighbour-{secrets.token_hex(8)}/', cluster.endpoint)
        seed(unit.snapshots)
        seed(neighbour)
        untouched = neighbour.residue()
        require(len(unit.snapshots.residue()) >= 4 and len(untouched) >= 4, 'the bucket must be versioned')
    worker = host.pumps[BOT]
    host.execute('delete', BOT)

    def deleted():
        current = host.pumps.get(BOT, worker)
        require(current.phase != 'blocked', f'delete blocked: {current.error}')
        return not host.store.catalog()

    eventually(deleted, 600, 'delete')
    require(not unit.residue(), 'delete left residue')
    report('delete')
    if neighbour:
        require(neighbour.residue() == untouched, 'delete changed a neighbour prefix')
        neighbour.purge()
        report('objects')


def run(confirm, root, pump=Pump, hold=HOLD, idle=IDLE):
    check_request(confirm, root)
    cluster = Cluster()
    try:
        check_cluster(cluster)
        if cluster.bucket:
            check_bucket(cluster)
        target = cluster.target
    finally:
        cluster.close()
    passed = []

    def report(step):
        passed.append(step)
        print(json.dumps({'passed': step}), flush=True)

    host = Host(root, 'kubernetes', idle=idle, pump=pump)
    try:
        require(host.cloud.target == target, 'the cloud target changed after the checks')
        drill(host, report, hold)
    finally:
        host.close()
    return {'passed': passed, 'not_run': [] if 'objects' in passed else ['objects: BOT_SNAPSHOT_BUCKET is unset']}


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true', help='create and delete real cloud resources')
    parser.add_argument('--confirm', default='', help='BOT_KUBE_CONTEXT/BOT_KUBE_NAMESPACE, typed again')
    parser.add_argument('--root', type=Path, help='a new directory for the state of this run')
    args = parser.parse_args()
    if not args.execute:
        print('\n'.join(('Plan only; nothing was contacted.', *PLAN)))
        return
    if not args.root:
        parser.error('--execute needs --root')
    try:
        print(json.dumps(run(args.confirm, args.root)))
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
        sys.exit(f'cloud acceptance stopped: {error}\nResources may remain; see the cleanup steps in CLOUD.md.')
