"""Exercise the host and Kubernetes SDK with a local API endpoint and an isolated S3 store."""
import fcntl
import hashlib
import importlib.util
import json
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from test_idle_snapshot import Bridge

from bot_host import cloud_acceptance
from bot_host.cloud import (
    cloud,
    cloud_api,
    cloud_maintenance,
    cloud_recovery,
    cloud_replace,
    cloud_restore,
    cloud_snapshot,
)
from bot_host.cloud.cloud_journal import (
    NEVER_SCHEDULED,
    TERMINATED,
    WriterFence,
    attestation,
    stop_evidence,
)
from bot_host.cloud.cloud_volumes import VolumeIdentity
from bot_host.edge.host import Host, Pump
from bot_host.ledger.control import Control
from bot_host.ledger.schema import VOLUME_IDENTITY
from bot_host.snapshots import unit_archive, unit_maintenance, unit_snapshot
from bot_host.snapshots.object_store import SnapshotConflict, Snapshots
from bot_host.snapshots.unit_snapshot import SnapshotRefused, restore_unit
from bot_host.units.runtime import (
    PLUGIN,
    ROOT,
    SOURCE,
    ProcessRuntime,
    checked,
    exclusive,
)
from drills import fake_classic
from drills.fixtures import until
from unit.launch import advance


class Api(BaseHTTPRequestHandler):
    def reply(self, data, status=200):
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    def body(self):
        return json.loads(self.rfile.read(int(self.headers['Content-Length'])))

    def do_GET(self):
        if self.path.startswith('/api/threads/'):
            self.server.reads.append(self.path)
            if self.server.disconnects:
                self.server.disconnects -= 1
                self.close_connection = True
                return
        if self.path.startswith('/port-forward/'):
            unit = SimpleNamespace(base='/api/v1/namespaces/sandbox', name=self.path.rsplit('/', 1)[1])
            self.server.node.forward(unit, None)
            return self.reply({'port': unit.forward_port})
        if self.path in self.server.resources:
            return self.reply(self.server.resources[self.path])
        if self.path.endswith(COLLECTIONS):
            if self.path in self.server.forbidden:
                return self.reply({'reason': 'Forbidden'}, 403)
            return self.reply({'metadata': {}, 'items': [item for path, item in self.server.resources.items()
                                                         if path.startswith(self.path + '/')]})
        self.reply({'reason': 'NotFound'}, 404)

    def do_POST(self):
        self.server.posts.append(self.path)
        data = self.body()
        if data['kind'] in self.server.rejects:
            return self.reply({'reason': 'Forbidden'}, 403)
        name = data['metadata']['name']
        path = self.path + '/' + name
        if path in self.server.resources:
            return self.reply({'reason': 'AlreadyExists'}, 409)
        self.server.created += self.server.renewed
        suffix = f'-{self.server.created}' if self.server.renewed else ''
        uid = data['metadata']['uid'] = 'uid-' + name + suffix
        data['metadata']['resourceVersion'] = '1'
        if data['kind'] == 'Pod':
            self.schedule(data)
        if data['kind'] == 'PersistentVolumeClaim':
            volume = data['spec']['volumeName'] = 'pv-' + name + suffix
            data['status'] = {'phase': 'Bound'}
            self.server.resources['/api/v1/persistentvolumes/' + volume] = {
                'metadata': {'name': volume, 'uid': 'uid-' + volume, 'annotations': {'pv.kubernetes.io/provisioned-by': 'test'},
                             'finalizers': ['external-provisioner.volume.kubernetes.io/finalizer']},
                'spec': {'claimRef': {'namespace': self.path.split('/')[4], 'name': name, 'uid': uid},
                         'persistentVolumeReclaimPolicy': 'Delete', 'csi': {'driver': 'test', 'volumeHandle': 'disk-' + volume},
                         'accessModes': data['spec']['accessModes']}}
        self.server.resources[path] = data
        if data['kind'] in self.server.unanswered:
            self.close_connection = True
            return
        self.reply(data, 201)

    def schedule(self, pod):
        claim = pod['spec']['volumes'][0]['persistentVolumeClaim']['claimName']
        attachment = f'{cloud_api.STORAGE_API}/volumeattachments/{claim}'
        if attachment in self.server.resources:
            pod['status'] = {'phase': 'Pending', 'conditions': [{
                'type': 'PodScheduled', 'status': 'False', 'reason': 'Unschedulable',
                'message': 'node has pod using PersistentVolumeClaim with the same name and ReadWriteOncePod access mode'}]}
            return
        pod['spec']['nodeName'] = 'node-a'
        pod['status'] = {'phase': 'Running', 'containerStatuses': container_statuses(pod, {'running': {}})}
        self.server.resources[attachment] = {
            'spec': {'nodeName': 'node-a', 'source': {'persistentVolumeName': self.claimed_volume(claim)}}}

    def claimed_volume(self, claim):
        found = self.server.resources.get(self.path.replace('/pods', '/persistentvolumeclaims/') + claim)
        return found['spec']['volumeName'] if found else 'pv-' + claim

    def do_DELETE(self):
        current = self.server.resources[self.path]
        if self.body()['preconditions']['uid'] != current['metadata']['uid']:
            return self.reply({'reason': 'Conflict'}, 409)
        if current['kind'] == 'Pod':
            current['metadata']['deletionTimestamp'] = 'now'
            if self.server.kubelet and current['spec'].get('nodeName'):
                ended = {'terminated': {'exitCode': self.server.end_containers(current)}}
                current['status'] = {'phase': 'Succeeded', 'containerStatuses': container_statuses(current, ended)}
                detach(self.server, current)
            self.collect(current)
            return self.reply(current)
        self.server.resources.pop(self.path)
        if current['kind'] == 'PersistentVolumeClaim' and self.server.reclaim:
            self.server.resources.pop('/api/v1/persistentvolumes/' + current['spec']['volumeName'])
        self.reply(current)

    def do_PATCH(self):
        current = self.server.resources[self.path]
        change = self.body()['metadata']
        self.server.patches.append(change)
        if self.server.conflicts:
            self.server.conflicts -= 1
            return self.reply({'reason': 'Conflict'}, 409)
        if any(change[key] != current['metadata'][key] for key in ('uid', 'resourceVersion')):
            return self.reply({'reason': 'Conflict'}, 409)
        current['metadata']['finalizers'] = change['finalizers']
        self.collect(current)
        self.reply(current)

    def collect(self, pod):
        """The API server drops a deleted Pod once nothing pins it and its node answered or it was forced."""
        settled = self.server.kubelet or self.server.forced or not pod['spec'].get('nodeName')
        if settled and pod['metadata'].get('deletionTimestamp') and not pod['metadata'].get('finalizers'):
            self.server.resources.pop(self.path, None)


COLLECTIONS = ('/pods', '/secrets', '/persistentvolumeclaims', '/volumeattachments', '/persistentvolumes')


def container_statuses(pod, state):
    return [{'name': container['name'], 'containerID': 'containerd://1', 'state': state} for container in pod['spec']['containers']]


def detach(server, pod):
    claim = pod['spec']['volumes'][0]['persistentVolumeClaim']['claimName']
    server.resources.pop(f'{cloud_api.STORAGE_API}/volumeattachments/{claim}', None)


def loopback_client(port):
    from kubernetes import client

    configuration = client.Configuration()
    configuration.host = f'http://127.0.0.1:{port}'
    configuration.proxy = None
    return client.ApiClient(configuration)


@pytest.fixture
def cluster(monkeypatch):
    kubernetes = pytest.importorskip('kubernetes')
    for key in ('BOT_MODEL_API_KEY', 'BOT_SNAPSHOT_ENDPOINT', 'BOT_SNAPSHOT_BUCKET', 'BOT_SNAPSHOT_ON_IDLE', 'BOT_SNAPSHOT_PUBLISHERS'):
        monkeypatch.delenv(key, raising=False)
    for key, value in [('CONTEXT', 'local-test'), ('NAMESPACE', 'sandbox'), ('IMAGE', 'test:1'), ('STORAGE_CLASS', 'csi')]:
        monkeypatch.setenv('BOT_KUBE_' + key, value)
    with HTTPServer(('127.0.0.1', 0), Api) as server:
        server.reclaim, server.posts = True, []
        server.kubelet, server.forced, server.conflicts = True, False, 0
        server.end_containers = lambda pod: 0
        server.patches, server.rejects, server.forbidden = [], set(), set()
        server.renewed, server.created, server.unanswered = False, 0, set()
        server.resources = {'/api/v1/namespaces/sandbox': {'metadata': {'uid': 'cluster-a'}},
                            cloud_api.STORAGE_API + '/csidrivers/test': {'spec': {'attachRequired': True}}}
        monkeypatch.setattr(kubernetes.config, 'new_client_from_config', lambda context: loopback_client(server.server_port))
        thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def register(host):
    host.execute('register', 'heron', 'chat')
    unit = host.pumps['heron'].runtime
    unit.provision()
    return unit


def test_exclusive_boot_pause_and_orphan_cleanup(cluster, tmp_path, monkeypatch):
    host = Host(tmp_path, 'kubernetes')
    try:
        unit = register(host)
        unit.attach_volume()
        forward = Mock()
        monkeypatch.setattr(cloud.subprocess, 'Popen', forward)
        env = {'BOOT_PERMIT': 'permit', 'BOT_SESSION': 'session', 'DEER_FLOW_INTERNAL_AUTH_TOKEN': 'internal',
               'BOT_DISPLAY_NAME': 'Notebook', 'BOT_INSTRUCTIONS': 'Keep notes',
               'AWS_SECRET_ACCESS_KEY': 'host', 'BOT_MODEL_API_KEY': 'provider-key', 'MODEL_KEY': 'provider-key'}
        assert host.execute('status')[0]['cloud_unit'] == unit.unit
        unit._launch(env, 8080, None)
        assert '8080:8001' in forward.call_args.args[0]
        assert unit._get('persistentvolumeclaims')['spec']['accessModes'] == ['ReadWriteOncePod']
        pod = unit._get('pods')['spec']
        assert not pod['automountServiceAccountToken'] and pod['volumes'][0]['persistentVolumeClaim']['claimName'] == unit.name
        values = unit._get('secrets')['stringData']
        assert set(values) == {'BOOT_PERMIT', 'BOT_SESSION', 'DEER_FLOW_INTERNAL_AUTH_TOKEN', 'BOT_DISPLAY_NAME', 'BOT_INSTRUCTIONS'}
        assert 'provider-key' not in json.dumps(cluster.resources)
        assert values['BOT_DISPLAY_NAME'] == 'Notebook' and values['BOT_INSTRUCTIONS'] == 'Keep notes'
        unit.pause()
        assert unit.residue()[-2:] == ['persistentvolumeclaims', unit.volume]
        unit.provision()
        unit.attach_volume()
        unit._launch(env, 8081, None)
        unit.owns_boot = False
    finally:
        host.close()
    with pytest.raises(ValueError, match='cloud target'):
        Host(tmp_path, 'process')
    resumed = Host(tmp_path, 'kubernetes')
    try:
        orphan = resumed.pumps['heron'].runtime
        with pytest.raises(RuntimeError, match='earlier cloud boot'):
            orphan.provision()
        resumed.execute('delete', 'heron')
        until(lambda: not resumed.store.catalog())
        assert not orphan.residue()
        assert register(resumed).name != unit.name
    finally:
        resumed.close()


@contextmanager
def imported_run(cluster, root, monkeypatch, disconnects):
    api = cloud.Cluster()
    store = Control(root, cloud=api.target)
    store.register('heron', 'chat')
    store.accept('chat', '1', 'hello')
    store.record_import('heron', 1, 'run-1')
    unit = api.runtime(root / 'units' / 'heron', store)
    forward = Mock(side_effect=lambda log: Mock(poll=Mock(return_value=None)))
    monkeypatch.setattr(unit, '_forward', forward)
    path = '/api/threads/bot-heron/runs/run-1'
    cluster.resources[path] = {'run_id': 'run-1', 'status': 'success'}
    cluster.resources[path + '/messages'] = {'data': [{'content': {'type': 'ai', 'content': 'done'}}]}
    cluster.resources['/health/ready'] = {'ready': True}
    cluster.disconnects, cluster.reads = disconnects, []
    try:
        unit.provision()
        unit.attach_volume()
        env = {'BOOT_PERMIT': 'permit', 'BOT_SESSION': 'session', 'DEER_FLOW_INTERNAL_AUTH_TOKEN': 'internal'}
        unit.child = unit._launch(env, cluster.server_port, None)
        unit.url, unit.headers = f'http://127.0.0.1:{cluster.server_port}', {}
        unit.client = httpx.Client(base_url=unit.url, trust_env=False)
        yield store, unit, Pump(store, 'heron', unit, 0), forward, path
    finally:
        unit.pause()
        store.close()
        api.close()


@pytest.mark.parametrize('disconnects,shutdown', [(1, None), (2, None), (2, 'running'), (2, 'unreachable'),
                                                 (2, 'before_failure'), (0, 'before_consumer')])
def test_known_run_recovers_without_readmission(cluster, tmp_path, monkeypatch, disconnects, shutdown):
    with imported_run(cluster, tmp_path, monkeypatch, disconnects) as (store, unit, pump, forward, path):
        if shutdown == 'before_consumer':
            cluster.resources[path]['status'] = 'running'

            def interrupt_before_start(event):
                pump.shutdown.set()
                pump.interrupt_turn()
                return Pump.attempt(pump, event)

            monkeypatch.setattr(pump, 'attempt', interrupt_before_start)
            pump.phase = 'busy'
            pump.run()
            assert pump.phase == 'stopped' and not pump.error
            assert store.pending('heron')['shutdown_run'] == 'run-1'
            assert cluster.reads == [path]
            return
        if shutdown:
            reconnect = unit.reconnect
            if shutdown == 'before_failure':
                monkeypatch.setattr(pump, 'before_send', lambda child, event: pump.shutdown.set())

            def stop_during_reconnect(run_id):
                pump.shutdown.set()
                cluster.resources[path]['status'] = 'running'
                if shutdown == 'unreachable':
                    cluster.disconnects = 2
                return reconnect(run_id)

            monkeypatch.setattr(unit, 'reconnect', stop_during_reconnect)
            pump.phase = 'busy'
            pump.run()
            assert pump.phase == 'stopped' and not pump.error
            pending = store.pending('heron')
            assert pending['shutdown_run'] == (None if shutdown == 'unreachable' else 'run-1')
            assert pending['attempt'] == 1 and pending['reply'] is None
            assert cluster.reads == [path] * (4 if shutdown == 'unreachable' else 3)
            return
        if disconnects == 2:
            assert not pump.attempt(store.pending('heron'))
            assert not unit.reconnect('run-1')
            deadline = pump.deadline
            tell = Mock(wraps=pump._tell)
            monkeypatch.setattr(pump, '_tell', tell)
        assert pump.attempt(store.pending('heron'))
        if disconnects == 2:
            assert pump.deadline == deadline
            assert json.loads(tell.call_args_list[0].args[1])['deadline'] == deadline
        receipt = store.receipt('heron', 1)
        assert (receipt['run_id'], receipt['attempt'], receipt['reply']) == ('run-1', 1, 'done')
        assert cluster.reads == [path] * (disconnects + 1) + [path + '/messages']
        assert forward.call_count == disconnects
        pod = cluster.resources[f'{unit.base}/pods/{unit.name}']
        pod['metadata']['uid'] = 'replacement'
        try:
            with pytest.raises(RuntimeError, match='Pod replaced'):
                unit.reconnect('run-2')
            with pytest.raises(RuntimeError, match='Pod replaced'):
                unit._evict()
            assert forward.call_count == disconnects
        finally:
            pod['metadata']['uid'] = unit.pod_uid


@pytest.mark.parametrize('crashes,disconnects,shutdown,passes,error', [
    ({1}, 2, False, 3, None),
    ({2}, 2, False, 3, None),
    ({1}, 2, True, 2, None),
    ({1, 3}, 2, False, 3, 'repeated delivery crash'),
    ({1}, 4, False, 3, 'Gateway Pod still exists'),
    ({1, 2}, 2, False, 2, 'repeated delivery crash'),
])
def test_consumer_crash_and_reconnect_have_separate_bounds(cluster, tmp_path, monkeypatch, crashes, disconnects,
                                                          shutdown, passes, error):
    with imported_run(cluster, tmp_path, monkeypatch, disconnects) as (store, unit, pump, forward, path):
        pod = f'{unit.base}/pods/{unit.name}'
        uid = cluster.resources[pod]['metadata']['uid']
        cluster.posts.clear()
        sent, pods = [], []
        attempt, reconnect = pump.attempt, unit.reconnect

        def before_send(child, event):
            sent.append((event['run_id'], event['attempt']))
            if len(sent) in crashes:
                child.kill()
                child.wait()

        def observe(event):
            delivered = attempt(event)
            pods.append(cluster.resources[pod]['metadata']['uid'])
            if delivered:
                pump.shutdown.set()
            return delivered

        def stop_during_reconnect(run_id):
            pump.shutdown.set()
            cluster.resources[path]['status'] = 'running'
            return reconnect(run_id)

        monkeypatch.setattr(pump, 'before_send', before_send)
        monkeypatch.setattr(pump, 'attempt', observe)
        if shutdown:
            monkeypatch.setattr(unit, 'reconnect', stop_during_reconnect)
        pump.phase = 'busy'
        pump.run()
        assert sent == [('run-1', 1)] * passes and cluster.posts == []
        assert pods and set(pods) == {uid}
        assert forward.call_count == (1 if crashes == {1, 2} else 2)
        assert error in pump.error if error else pump.error is None
        receipt = store.receipt('heron', 1)
        assert (receipt['run_id'], receipt['attempt']) == ('run-1', 1)
        assert receipt['reply'] == (None if error or shutdown else 'done')
        if shutdown:
            assert store.pending('heron')['shutdown_run'] == 'run-1'
            assert cluster.reads == [path] * 3
        elif error:
            assert store.pending('heron')['shutdown_run'] is None
        else:
            assert cluster.reads == [path] * 3 + [path + '/messages']


def test_pump_bounds_reconnects_without_trusting_the_runtime(cluster, tmp_path, monkeypatch):
    with imported_run(cluster, tmp_path, monkeypatch, 100) as (_store, unit, pump, _forward, path):
        reconnect = Mock(side_effect=[True] * 3)
        monkeypatch.setattr(unit, 'reconnect', reconnect)
        pump.phase = 'busy'
        with pytest.raises(RuntimeError, match='repeated delivery crash'):
            pump.loop()
        assert reconnect.call_count == 3 and cluster.reads == [path] * 6


@pytest.fixture
def booted(cluster, tmp_path, monkeypatch):
    """A unit with a live Pod, and checks that give up at once."""
    wait_for = cloud_api.wait_for
    monkeypatch.setattr(cloud_api, 'wait_for', lambda read: wait_for(read, timeout=0))
    monkeypatch.setattr(cloud.subprocess, 'Popen', Mock())
    api = cloud.Cluster()
    store = Control(tmp_path, cloud=api.target)
    store.register('heron', 'chat')
    unit = api.runtime(tmp_path / 'units' / 'heron', store)
    unit.provision()
    try:
        unit._launch(BOOT, 8080, None)
        yield unit
    finally:
        store.close()
        api.close()


BOOT = {'BOOT_PERMIT': 'permit', 'BOT_SESSION': 'session', 'DEER_FLOW_INTERNAL_AUTH_TOKEN': 'internal'}


def pod_path(unit):
    return f'{unit.base}/pods/{unit.name}'


def restarted(unit):
    return unit.cluster.runtime(unit.root, unit.store)


def test_a_stopped_boot_leaves_evidence_until_the_record_is_cleared(cluster, booted):
    record = booted.journal.read()
    assert (record['pod'], record['node'], record['stopped']) == (booted.pod_uid, 'node-a', None)
    assert booted.journal.path.stat().st_mode & 0o777 == 0o600
    cluster.conflicts = 1
    with pytest.raises(RuntimeError, match='unconfirmed'):
        booted.pause()
    assert booted.journal.read()['stopped'].startswith('kubelet')
    booted.pause()
    assert booted.journal.read() is None and pod_path(booted) not in cluster.resources
    booted.provision()


def test_a_cloud_unit_needs_no_local_root_after_a_confirmed_boot(cluster, booted):
    booted.store.confirm_generation('heron', booted.store.issue_generation('heron'))
    booted.pause()
    shutil.rmtree(booted.root)
    unit = restarted(booted)
    unit.generations = unit.store
    unit.provision()
    assert (unit.root / 'db').is_dir()


def test_an_unreachable_node_blocks_boot_and_delete(cluster, booted):
    cluster.kubelet = False
    for unit in (booted, restarted(booted)):
        for action in (unit._evict, unit.destroy):
            with pytest.raises(RuntimeError, match='unconfirmed'):
                action()
        with pytest.raises(WriterFence, match='earlier cloud boot'):
            unit.provision()
    assert cluster.patches == [] and cluster.resources[pod_path(booted)]['metadata']['finalizers'] == [cloud.STOP_FINALIZER]
    assert booted.volume in booted.residue() and str(booted.journal.path) in booted.residue()
    cluster.kubelet = True
    unit = restarted(booted)
    cluster.resources[pod_path(booted)]['status']['containerStatuses'][0]['state'] = {'terminated': {'exitCode': 0}}
    detach(cluster, cluster.resources[pod_path(booted)])
    unit.destroy()
    assert not unit.residue()


def test_a_missing_pod_is_no_proof_of_a_stopped_writer(cluster, booted):
    pod = cluster.resources.pop(pod_path(booted))
    cluster.resources.pop(f'{booted.base}/secrets/{booted.name}')
    detach(cluster, pod)
    for unit in (booted, restarted(booted)):
        for action in (unit.provision, unit._evict, unit.destroy):
            with pytest.raises(WriterFence):
                action()
    assert f'{booted.base}/persistentvolumeclaims/{booted.name}' in cluster.resources


def test_a_pod_that_vanishes_during_the_stop_stays_fenced(cluster, booted):
    cluster.resources[pod_path(booted)]['metadata']['finalizers'] = []
    with pytest.raises(WriterFence, match='vanished'):
        booted.pause()
    assert pod_path(booted) not in cluster.resources and booted.journal.read()['stopped'] is None
    with pytest.raises(WriterFence):
        restarted(booted).provision()


@pytest.mark.parametrize('change,evidence', [
    ({}, True),
    ({'deleted': False}, False),
    ({'node': None, 'statuses': []}, True),
    ({'statuses': []}, False),
    ({'state': {'running': {}}, 'phase': 'Failed'}, False),
    ({'state': {'waiting': {}}}, False),
    ({'state': {'terminated': {'exitCode': 137, 'reason': 'OOMKilled', 'containerID': 'one'}}}, True),
    ({'state': {'terminated': {'exitCode': 137, 'reason': 'ContainerStatusUnknown'}}}, False),
    ({'state': {'terminated': {'exitCode': 137, 'reason': 'ContainerStatusUnknown'}}, 'container': ''}, False),
    ({'state': {'terminated': {'exitCode': 137, 'reason': 'ContainerStatusUnknown'}}, 'container': None}, False),
    ({'state': {'terminated': {'exitCode': 255, 'reason': 'Unknown'}}}, False),
    ({'state': {'terminated': {'exitCode': 0, 'reason': 5}}}, False),
    ({'state': {'terminated': {'exitCode': 0, 'containerID': 'two'}}}, False),
    ({'state': {'terminated': {'reason': 'Completed'}}}, False),
    ({'state': {'terminated': {'exitCode': '0'}}}, False),
    ({'state': {'terminated': {'exitCode': False}}}, False),
    ({'state': {'terminated': {}}}, False),
    ({'state': {'terminated': True}}, False),
    ({'state': {'terminated': {'exitCode': 0}, 'running': {}}}, False),
    ({'state': None}, False),
    ({'container': ''}, False),
    ({'container': None}, False),
    ({'statuses': None}, False),
    ({'statuses': {'gateway': {}}}, False),
    ({'statuses': ['gateway']}, False),
    ({'statuses': [{'containerID': 'one', 'state': {'terminated': {'exitCode': 0}}}]}, False),
    ({'statuses': [{'name': 'gateway', 'containerID': 'one', 'state': {'terminated': {'exitCode': 0}}}] * 2}, False),
    ({'statuses': [{'name': 'gateway', 'containerID': 'one', 'state': {'running': {}}},
                   {'name': 'gateway', 'containerID': 'one', 'state': {'terminated': {'exitCode': 0}}}]}, False),
    ({'containers': [{'name': 'gateway'}] * 2}, False),
    ({'containers': [{'name': 'gateway'}, {'name': 'sidecar'}]}, False),
    ({'containers': []}, False),
    ({'containers': None}, False),
    ({'spec': {'initContainers': [{'name': 'proxy'}]}}, False),
    ({'spec': {'ephemeralContainers': [{'name': 'debug'}]}}, False),
    ({'node': 5}, False),
    ({'node': None}, False),
])
def test_only_the_kubelet_proves_a_stop(change, evidence):
    state = change.get('state', {'terminated': {'exitCode': 0}})
    statuses = change.get('statuses', [{'name': 'gateway', 'containerID': change.get('container', 'one'), 'state': state}])
    pod = {'metadata': {'deletionTimestamp': 'now'} if change.get('deleted', True) else {},
           'spec': {'nodeName': change.get('node', 'node-a'), 'containers': change.get('containers', [{'name': 'gateway'}]),
                    **change.get('spec', {})},
           'status': {'phase': change.get('phase', 'Failed'), 'containerStatuses': statuses}}
    assert bool(stop_evidence(pod)) is evidence


@pytest.mark.parametrize('pod', [{}, {'metadata': None}, {'metadata': {'deletionTimestamp': 'now'}},
                                 {'metadata': {'deletionTimestamp': 'now'}, 'spec': None},
                                 {'metadata': {'deletionTimestamp': 'now'}, 'spec': {}},
                                 {'metadata': {'deletionTimestamp': 'now'}, 'status': None,
                                  'spec': {'nodeName': 'node-a', 'containers': [{'name': 'gateway'}]}}])
def test_a_malformed_pod_proves_nothing(pod):
    assert stop_evidence(pod) is None


def test_an_unknown_end_stays_fenced_until_the_release(cluster, booted):
    cluster.kubelet = False
    with pytest.raises(RuntimeError, match='unconfirmed'):
        booted.pause()
    status = cluster.resources[pod_path(booted)]['status']['containerStatuses'][0]
    status.update(containerID='', state={'terminated': {'exitCode': 137, 'reason': 'ContainerStatusUnknown'}})
    for action in (booted.pause, restarted(booted).destroy):
        with pytest.raises(RuntimeError, match='unconfirmed'):
            action()
    assert booted.journal.read()['stopped'] is None and cluster.patches == []
    detach(cluster, cluster.resources[pod_path(booted)])
    cluster.forced = True
    unit = restarted(booted)
    cloud_recovery.release(unit, unit.journal.read()['boot'], 'node-a', True)
    unit.provision()


@pytest.mark.parametrize('kind,requested', [('Secret', False), ('Pod', False)])
def test_a_rejected_launch_needs_no_operator(cluster, booted, kind, requested):
    booted.pause()
    cluster.rejects = {kind}
    booted.provision()
    with pytest.raises(cloud_api.Rejected):
        booted._launch(BOOT, 8080, None)
    assert booted.journal.read()['requested'] is requested
    cluster.rejects = set()
    booted.pause()
    booted.provision()


def test_an_ambiguous_pod_request_stays_fenced(cluster, booted, monkeypatch):
    booted.pause()
    booted.provision()
    monkeypatch.setattr(booted, '_create_gateway', Mock(side_effect=RuntimeError('request failed')))
    with pytest.raises(RuntimeError, match='request failed'):
        booted._launch(BOOT, 8080, None)
    with pytest.raises(WriterFence, match='without stop evidence'):
        booted.pause()


@pytest.mark.parametrize('content', ['', '[]', '{"unit": "other"}'])
def test_a_damaged_boot_record_blocks(booted, content):
    booted.journal.path.write_text(content)
    for action in (booted.provision, booted._evict):
        with pytest.raises(WriterFence):
            action()


@pytest.mark.parametrize('change', [
    {'boot': 5}, {'boot': ''}, {'boot': 'two words'}, {'boot': None},
    {'volume': None}, {'volume': ''}, {'volume': 5}, {'volume': 'pv-of-another-bot'},
    {'requested': 0}, {'requested': 1}, {'requested': None}, {'requested': 'false'}, {'requested': []},
    {'requested': False}, {'pod': None}, {'pod': 5}, {'pod': ''}, {'node': 5}, {'node': ''},
    {'stopped': True}, {'stopped': 1}, {'stopped': 'yes'}, {'stopped': ''}, {'stopped': False}, {'stopped': ['kubelet']},
    {'stopped': NEVER_SCHEDULED}, {'stopped': TERMINATED + '.'},
    {'stopped': 'operator attested node-b at 1'}, {'stopped': 'operator attested unscheduled at 1'},
    {'stopped': 'operator attested node-a'}, {'stopped': 'operator attested node-a at 1\n'},
    {'stopped': TERMINATED, 'node': None}, {'stopped': TERMINATED, 'requested': False, 'pod': None, 'node': None},
    {'stopped': 'operator attested unscheduled at 1', 'requested': False, 'pod': None, 'node': None},
    {'unit': 'other'}, {'extra': None},
])
def test_a_record_that_contradicts_itself_blocks(cluster, booted, change):
    record = booted.journal.read()
    content = json.dumps({**record, **change})
    booted.journal.path.write_text(content)
    detach(cluster, cluster.resources.pop(pod_path(booted)))
    cluster.resources.pop(f'{booted.base}/secrets/{booted.name}')
    cluster.posts.clear()
    unit = restarted(booted)
    for action in (unit.provision, unit._evict, unit.destroy, lambda: cloud_recovery.inspect(unit),
                   lambda: cloud_recovery.release(unit, record['boot'], 'node-a', True)):
        with pytest.raises(WriterFence, match='boot record'):
            action()
    assert cluster.posts == [] and unit.journal.path.read_text() == content
    assert f'{unit.base}/persistentvolumeclaims/{unit.name}' in cluster.resources


@pytest.mark.parametrize('change', [
    {'requested': False, 'pod': None, 'node': None},
    {'stopped': TERMINATED},
    {'stopped': NEVER_SCHEDULED, 'node': None},
    {'stopped': attestation('node-a')},
    {'stopped': attestation(None), 'node': None},
    {'stopped': attestation(None), 'pod': None, 'node': None},
    {'boot': '0b7c4c9e-6f0a-4d3e-9a51-2f7f5f0f7a11', 'stopped': TERMINATED},
])
def test_a_settled_record_lets_the_next_boot_start(cluster, booted, change):
    booted.journal.path.write_text(json.dumps({**booted.journal.read(), **change}))
    detach(cluster, cluster.resources.pop(pod_path(booted)))
    cluster.resources.pop(f'{booted.base}/secrets/{booted.name}')
    unit = restarted(booted)
    unit.provision()
    assert unit.journal.read() is None


def test_the_journal_never_writes_what_it_would_refuse(booted):
    before = booted.journal.path.read_text()
    for change in ({'stopped': 'yes'}, {'requested': False}, {'volume': 'pv-other'}, {'node': ''}):
        with pytest.raises(WriterFence):
            booted.journal.update(**change)
    booted.journal.clear()
    booted.volume = None
    with pytest.raises(WriterFence):
        booted.journal.open()
    assert before and not booted.journal.path.exists()


def test_a_pod_from_before_the_upgrade_stops_without_an_operator(cluster, booted):
    booted.journal.clear()
    pod = cluster.resources[pod_path(booted)]
    pod['metadata']['labels'].pop(cloud.BOOT_LABEL)
    cluster.kubelet = False
    unit = restarted(booted)
    with pytest.raises(WriterFence, match='earlier cloud boot'):
        unit.provision()
    with pytest.raises(RuntimeError, match='unconfirmed'):
        unit._evict()
    record = unit.journal.read()
    assert record['boot'] == record['pod'] == pod['metadata']['uid'] and record['volume'] == unit.volume
    cluster.kubelet = True
    pod['status']['containerStatuses'][0]['state'] = {'terminated': {'exitCode': 0}}
    detach(cluster, pod)
    unit = restarted(booted)
    unit._evict()
    unit.provision()
    assert unit.journal.read() is None


def test_a_pod_that_lands_after_the_release_needs_its_own_evidence(cluster, booted):
    record = booted.journal.read()
    early = {**record, 'pod': None, 'node': None, 'stopped': attestation(None)}
    booted.journal.path.write_text(json.dumps(early))
    cluster.kubelet = False
    unit = restarted(booted)
    with pytest.raises(RuntimeError, match='unconfirmed'):
        cloud_recovery.stop(unit)
    assert cluster.patches == [] and unit.journal.read() == record
    detach(cluster, cluster.resources[pod_path(unit)])
    cluster.forced = True
    booted.journal.path.write_text(json.dumps(early))
    with pytest.raises(WriterFence, match='not the one'):
        cloud_recovery.release(unit, record['boot'], cloud_recovery.UNSCHEDULED, True)
    assert cloud_recovery.release(unit, record['boot'], 'node-a', True)['record'] is None


def test_release_refuses_a_pod_other_than_the_recorded_one(cluster, booted):
    record = booted.journal.read()
    pod = cluster.resources[pod_path(booted)]
    pod['metadata'].update(uid='replacement', deletionTimestamp='now')
    detach(cluster, pod)
    with pytest.raises(WriterFence, match='does not belong'):
        cloud_recovery.release(restarted(booted), record['boot'], 'node-a', True)
    assert booted.journal.read() == record and cluster.patches == []


@pytest.mark.parametrize('change,reason', [
    (None, 'missing or malformed'), ({'spec': None}, 'missing or malformed'), ({'spec': []}, 'missing or malformed'),
    ({'metadata': {}}, 'missing or malformed'),
    ({'spec': {}}, 'itself must be'), ({'spec': {'accessModes': None}}, 'itself must be'),
    ({'spec': {'accessModes': ['ReadWriteOncePod']}}, 'no CSI driver'),
    ({'spec': {'accessModes': ['ReadWriteOncePod'], 'csi': 'test'}}, 'no CSI driver'),
    ({'spec': {'accessModes': ['ReadWriteOncePod'], 'csi': {}}}, 'no CSI driver'),
    ({'spec': {'accessModes': ['ReadWriteOncePod'], 'csi': {'driver': 5}}}, 'no CSI driver'),
])
def test_a_volume_that_changes_after_the_binding_check_blocks(cluster, booted, monkeypatch, change, reason):
    booted.pause()
    path = '/api/v1/persistentvolumes/' + booted.volume
    bound = booted._bound

    def bound_then_changed():
        ready = bound()
        cluster.resources.pop(path)
        if change is not None:
            cluster.resources[path] = change
        return ready

    monkeypatch.setattr(booted, '_bound', bound_then_changed)
    with pytest.raises(RuntimeError, match=reason):
        booted.provision()


def test_malformed_exclusivity_answers_block(cluster, booted):
    booted.pause()
    driver = cluster.resources[cloud_api.STORAGE_API + '/csidrivers/test']
    for spec in (None, {}, {'attachRequired': None}, {'attachRequired': 'false'}):
        driver['spec'] = spec
        with pytest.raises(RuntimeError, match='require attachment'):
            booted.provision()
    driver['spec'] = {'attachRequired': True}
    attachment = f'{cloud_api.STORAGE_API}/volumeattachments/odd'
    for item in ({}, {'spec': None}, {'spec': {'source': None}}, {'spec': {'source': {'persistentVolumeName': booted.volume}}}):
        cluster.resources[attachment] = item
        with pytest.raises(RuntimeError, match='malformed.*attachment|attachment is missing or malformed'):
            booted.provision()


def test_the_volume_must_be_exclusive_and_detached(cluster, booted):
    booted.pause()
    attachment = f'{cloud_api.STORAGE_API}/volumeattachments/old'
    cluster.resources[attachment] = {'spec': {'nodeName': 'node-b', 'source': {'persistentVolumeName': booted.volume}}}
    with pytest.raises(RuntimeError, match='unconfirmed'):
        booted.provision()
    cluster.resources.pop(attachment)
    cluster.forbidden = {cloud_api.STORAGE_API + '/volumeattachments'}
    with pytest.raises(RuntimeError, match='403'):
        booted.provision()
    cluster.forbidden = set()
    driver = cluster.resources[cloud_api.STORAGE_API + '/csidrivers/test']['spec']
    driver['attachRequired'] = False
    with pytest.raises(RuntimeError, match='require attachment'):
        booted.provision()
    driver['attachRequired'] = True
    volume = cluster.resources['/api/v1/persistentvolumes/' + booted.volume]['spec']
    volume['accessModes'] = ['ReadWriteOnce']
    with pytest.raises(RuntimeError, match='itself must be'):
        booted.provision()


def test_release_needs_the_exact_boot_and_a_detached_volume(cluster, booted):
    boot = booted.journal.read()['boot']
    unit = restarted(booted)
    with pytest.raises(WriterFence, match='run stop first'):
        cloud_recovery.release(unit, boot, 'node-a', True)
    cluster.kubelet = False
    with pytest.raises(RuntimeError, match='unconfirmed'):
        cloud_recovery.stop(unit)
    for arguments, reason in ((('other', 'node-a', True), 'not the recorded'), ((boot, 'node-b', True), 'not the one'),
                              ((boot, 'node-a', False), '--writer-stopped'), ((boot, 'node-a', True), 'still attached')):
        with pytest.raises(WriterFence, match=reason):
            cloud_recovery.release(unit, *arguments)
    assert cluster.patches == [] and unit.journal.read()['stopped'] is None
    detach(cluster, cluster.resources[pod_path(unit)])
    with pytest.raises(RuntimeError, match='unconfirmed'):
        cloud_recovery.release(unit, boot, 'node-a', True)
    assert pod_path(unit) in cluster.resources
    cluster.forced = True
    cluster.resources.pop(pod_path(unit))
    result = cloud_recovery.release(unit, boot, 'node-a', True)
    assert result['record'] is result['pod'] is None and not result['secret']
    unit.provision()


def test_release_after_the_pod_object_was_lost(cluster, booted):
    detach(cluster, cluster.resources.pop(pod_path(booted)))
    unit = restarted(booted)
    seen = cloud_recovery.inspect(unit)
    assert seen['pod'] is None and seen['record']['node'] == 'node-a'
    with pytest.raises(WriterFence, match='not the one'):
        cloud_recovery.release(unit, seen['record']['boot'], cloud_recovery.UNSCHEDULED, True)
    cloud_recovery.release(unit, seen['record']['boot'], 'node-a', True)
    unit.destroy()
    assert not unit.residue()


def test_recovery_refuses_a_running_host(cluster, tmp_path):
    with pytest.raises(ValueError, match='no control ledger'), cloud_recovery.stopped_host(tmp_path, 'heron'):
        pass
    host = Host(tmp_path, 'kubernetes')
    try:
        host.execute('register', 'heron', 'chat')
        with pytest.raises(BlockingIOError), cloud_recovery.stopped_host(tmp_path, 'heron'):
            pass
    finally:
        host.close()
    with cloud_recovery.stopped_host(tmp_path, 'heron') as unit:
        assert cloud_recovery.inspect(unit)['record'] is None
    with pytest.raises(ValueError, match='unknown cloud Bot'), cloud_recovery.stopped_host(tmp_path, 'crane'):
        pass


class RehearsedPump(Pump):
    """The queue, the runtime and the ledger are real. Only the Gateway conversation is left out."""

    def attempt(self, event):
        run_id = f'run-{self.bot}-{event["seq"]}'
        self.store.record_import(self.bot, event['seq'], run_id, event['attempt'])
        self.store.send_once(self.bot, event['seq'], event['route'], 'cedar', run_id=run_id, status='success')
        return True


@pytest.fixture
def disposable(cluster, monkeypatch):
    moto = pytest.importorskip('moto')
    for key, value in (('BOT_KUBE_NAMESPACE', 'bot-accept-1'), ('BOT_SNAPSHOT_BUCKET', 'bot-accept-snapshots'),
                       ('AWS_DEFAULT_REGION', 'us-east-1'), ('AWS_IGNORE_CONFIGURED_ENDPOINT_URLS', 'true')):
        monkeypatch.setenv(key, value)
    cluster.resources['/api/v1/namespaces/bot-accept-1'] = {
        'metadata': {'uid': 'cluster-b', 'labels': {cloud_acceptance.MARK: 'true'}}}
    cluster.resources[cloud_api.STORAGE_API + '/storageclasses/csi'] = {
        'provisioner': 'test', 'reclaimPolicy': 'Delete', 'volumeBindingMode': 'Immediate'}
    with moto.mock_aws():
        client = Snapshots('bot-accept-snapshots', 'bots/').client
        client.create_bucket(Bucket='bot-accept-snapshots')
        client.put_bucket_versioning(Bucket='bot-accept-snapshots', VersioningConfiguration={'Status': 'Enabled'})
        client.put_bucket_tagging(Bucket='bot-accept-snapshots',
                                  Tagging={'TagSet': [{'Key': cloud_acceptance.MARK, 'Value': 'true'}]})
        yield cluster, client


CONFIRM = 'local-test/bot-accept-1'


@pytest.fixture
def rehearsed(monkeypatch):
    def resume(unit):
        with unit.log.open('a') as log:
            unit.child = unit._launch(BOOT, 8080, log)
        unit.client = Mock()

    ended = Mock(poll=Mock(return_value=None), wait=Mock(return_value=0))
    monkeypatch.setattr(cloud.KubernetesRuntime, 'resume', resume)
    monkeypatch.setattr(cloud.KubernetesRuntime, 'drain', lambda unit: None)
    monkeypatch.setattr(cloud.KubernetesRuntime, '_forward', lambda unit, log: ended)


def test_host_loss_buffers_mail_until_the_operator_releases(cluster, rehearsed, tmp_path, monkeypatch):
    wait_for = cloud_api.wait_for
    monkeypatch.setattr(cloud_api, 'wait_for', lambda read: wait_for(read, timeout=0))
    bots = ('heron', 'crane')
    host = Host(tmp_path, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        for bot in bots:
            host.execute('register', bot, bot + '-chat')
            host.execute('send', bot + '-chat', '1', 'hello')
            until(lambda bot=bot: host.store.receipt(bot, 1)['reply'])
        cluster.kubelet = False
        for bot in bots:
            host.pumps[bot].runtime.owns_boot = False
    finally:
        host.close()
    pods = [path for path in cluster.resources if '/pods/' in path]
    cluster.posts.clear()
    lost = Host(tmp_path, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        for bot in bots:
            lost.execute('send', bot + '-chat', '2', 'second')
            until(lambda bot=bot: lost.pumps[bot].phase == 'blocked')
            assert lost.execute('send', bot + '-chat', '3', 'third')['seq'] == 3
            assert lost.store.pending(bot)['seq'] == 2
        for row in lost.execute('status'):
            assert 'cloud_recovery.py' in row['error'] and 'retry_token' not in row
        lost.execute('delete', 'crane')
        until(lambda: 'delete incomplete' in (lost.pumps['crane'].error or ''))
        assert lost.store.deleting('crane') and lost.pumps['crane'].runtime.residue()
        with pytest.raises(ValueError, match='unknown route'):
            lost.execute('send', 'crane-chat', '4', 'late')
    finally:
        lost.close()
    assert cluster.posts == [] and [path for path in cluster.resources if '/pods/' in path] == pods
    cluster.forced = True
    for bot in bots:
        with cloud_recovery.stopped_host(tmp_path, bot) as unit:
            pod = cluster.resources[pod_path(unit)]
            if not pod['metadata'].get('deletionTimestamp'):
                with pytest.raises(RuntimeError, match='unconfirmed'):
                    cloud_recovery.stop(unit)
            detach(cluster, pod)
            cloud_recovery.release(unit, unit.journal.read()['boot'], 'node-a', True)
    cluster.kubelet = True
    resumed = Host(tmp_path, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        until(lambda: resumed.store.receipt('heron', 3)['reply'])
        assert [resumed.store.receipt('heron', seq)['attempt'] for seq in (1, 2, 3)] == [1, 1, 1]
        until(lambda: [row['bot'] for row in resumed.store.catalog()] == ['heron'])
    finally:
        resumed.close()


ATTACHMENTS = cloud_api.STORAGE_API + '/volumeattachments'


@pytest.fixture
def awake(cluster, rehearsed, tmp_path, monkeypatch):
    """A host whose Bot answered one message and still has its Pod. Checks give up at once."""
    wait_for = cloud_api.wait_for
    monkeypatch.setattr(cloud_api, 'wait_for', lambda read: wait_for(read, timeout=0))
    host = Host(tmp_path, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        host.execute('register', 'heron', 'chat')
        host.execute('send', 'chat', '1', 'hello')
        until(lambda: host.pumps['heron'].phase == 'idle')
        yield host
    finally:
        host.close()


@pytest.fixture
def fenced(cluster, awake, tmp_path):
    """The next host after a host loss: the node is silent, and a second message found the fence."""
    cluster.kubelet = False
    awake.pumps['heron'].runtime.owns_boot = False
    awake.close()
    cluster.posts.clear()
    host = Host(tmp_path, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        host.execute('send', 'chat', '2', 'second')
        blocked(host)
        yield host
    finally:
        host.close()


def blocked(host):
    """The status row once the current worker has ended."""
    until(lambda: not host.pumps['heron'].is_alive())
    row, = host.execute('status')
    assert row['phase'] == 'blocked'
    return row


def refused_provision(host, token):
    worker = host.pumps['heron']
    with pytest.raises(ValueError, match='no matching refused cloud provisioning'):
        host.execute('cloud-retry', 'heron', token)
    assert host.pumps['heron'] is worker


def test_status_names_the_fenced_boot_for_the_operator_only(cluster, fenced):
    unit = fenced.pumps['heron'].runtime
    record = unit.journal.read()
    row = blocked(fenced)
    assert row['cloud_boot'] == {'state': 'writer may run', 'boot': record['boot'], 'pod': record['pod'],
                                 'node': 'node-a', 'stopped': None}
    assert row['cloud_retry_token'] and 'retry_token' not in row and 'editable_blocked' not in row
    shown, = fenced.as_desk(None, ['status'])
    assert not {'cloud_boot', 'cloud_retry_token'} & set(shown) and shown['phase'] == 'blocked'
    assert row['cloud_retry_token'] not in json.dumps(shown)
    with pytest.raises(ValueError, match='not a desk command'):
        fenced.as_desk(None, ['cloud-retry', 'heron', row['cloud_retry_token']])
    for change, state in (({'stopped': TERMINATED}, 'stopped'),
                          ({'requested': False, 'pod': None, 'node': None}, 'not requested')):
        unit.journal.path.write_text(json.dumps({**record, **change}))
        assert fenced.execute('status')[0]['cloud_boot']['state'] == state
    unit.journal.clear()
    assert fenced.execute('status')[0]['cloud_boot'] is None


@pytest.mark.parametrize('content', [
    '', '[]', '[' * 200000, '{"token": "private-value"}', {'token': 'private-value'}, {'node': '../../private-value'},
    {'node': 'node-a\nprivate-value'}, {'stopped': 'private-value'}, {'volume': 'private-value'}, None])
def test_status_repeats_nothing_of_an_untrusted_record(fenced, tmp_path, content):
    path = fenced.pumps['heron'].runtime.journal.path
    record = json.loads(path.read_text())
    if content is None:
        (tmp_path / 'private-value').write_text(json.dumps(record))
        path.unlink()
        path.symlink_to(tmp_path / 'private-value')
    else:
        path.write_text(content if isinstance(content, str) else json.dumps({**record, **content}))
    row, = fenced.execute('status')
    assert row['cloud_boot'] == {'state': 'invalid'} and 'private-value' not in json.dumps(row)


def test_a_retry_leaves_a_fence_closed(cluster, fenced):
    unit = fenced.pumps['heron'].runtime
    record = unit.journal.path.read_text()
    resources = json.dumps(cluster.resources)
    token = blocked(fenced)['cloud_retry_token']
    assert fenced.execute('cloud-retry', 'heron', token) == {'retrying_provision': 'heron'}
    row = blocked(fenced)
    assert 'earlier cloud boot' in row['error'] and row['cloud_retry_token'] != token
    refused_provision(fenced, token)
    assert unit.journal.path.read_text() == record and json.dumps(cluster.resources) == resources
    assert cluster.posts == cluster.patches == [] and fenced.store.receipt('heron', 2)['attempt'] == 1


def test_a_retry_after_the_release_continues_the_queue(cluster, fenced):
    fenced.execute('send', 'chat', '3', 'third')
    unit = fenced.pumps['heron'].runtime
    pod = cluster.resources[pod_path(unit)]
    with pytest.raises(RuntimeError, match='unconfirmed'):
        cloud_recovery.stop(unit)
    detach(cluster, pod)
    cluster.forced = True
    cloud_recovery.release(unit, unit.journal.read()['boot'], 'node-a', True)
    cluster.kubelet = True
    row = blocked(fenced)
    assert row['cloud_boot'] is None
    fenced.execute('cloud-retry', 'heron', row['cloud_retry_token'])
    until(lambda: fenced.store.receipt('heron', 3)['reply'])
    assert [fenced.store.receipt('heron', seq)['attempt'] for seq in (1, 2, 3)] == [1, 1, 1]
    assert fenced.pumps['heron'].is_alive() and 'cloud_retry_token' not in fenced.execute('status')[0]


@pytest.fixture
def denied(cluster, awake):
    """The unit stopped cleanly, and the cluster then refused a read that the next boot needs."""
    host = awake
    host.pumps['heron'].idle = 0
    until(lambda: host.pumps['heron'].phase == 'stopped')
    host.pumps['heron'].idle = 60
    cluster.forbidden = {ATTACHMENTS}
    host.execute('send', 'chat', '2', 'second')
    assert '403' in blocked(host)['error']
    return host


def test_a_retry_runs_one_worker_and_its_token_works_once(cluster, denied, monkeypatch):
    unit = denied.pumps['heron'].runtime
    token = blocked(denied)['cloud_retry_token']
    for wrong in ('stale', '', None):
        refused_provision(denied, wrong)
    with pytest.raises(ValueError, match='no matching'):
        denied.execute('cloud-retry', 'crane', token)
    entered, proceed = threading.Event(), threading.Event()
    provision = unit.provision

    def slow():
        entered.set()
        assert proceed.wait(10)
        provision()

    monkeypatch.setattr(unit, 'provision', slow)
    cluster.forbidden = set()
    try:
        denied.execute('cloud-retry', 'heron', token)
        assert entered.wait(5)
        refused_provision(denied, token)
        denied.pumps['heron'].provision_token = token
        refused_provision(denied, token)
        denied.tick()
        assert [thread.name for thread in threading.enumerate()].count('heron') == 1
    finally:
        proceed.set()
    until(lambda: denied.store.receipt('heron', 2)['reply'])
    assert denied.store.receipt('heron', 2)['attempt'] == 1


def test_a_retry_verifies_the_owner_before_it_provisions(cluster, denied, monkeypatch):
    unit = denied.pumps['heron'].runtime
    provision = Mock(wraps=unit.provision)
    monkeypatch.setattr(unit, 'provision', provision)
    monkeypatch.setattr('bot_host.edge.pump.HELD_RETRY', .05)
    owners = Mock(check=Mock(return_value='suspended'))
    monkeypatch.setattr(denied, 'owners', owners)
    cluster.forbidden = set()
    denied.execute('cloud-retry', 'heron', blocked(denied)['cloud_retry_token'])
    until(lambda: owners.check.call_count > 2)
    assert denied.pumps['heron'].held == 'suspended' and not provision.called
    owners.check.return_value = None
    until(lambda: denied.store.receipt('heron', 2)['reply'])
    assert provision.call_count == 1


def test_a_deleting_bot_gets_no_provisioning_retry(cluster, denied):
    token = blocked(denied)['cloud_retry_token']
    cluster.forbidden = {VOLUMES}
    denied.execute('delete', 'heron')
    row = blocked(denied)
    assert 'delete incomplete' in row['error'] and 'cloud_retry_token' not in row
    denied.pumps['heron'].provision_token = token
    refused_provision(denied, token)
    assert 'cloud_retry_token' not in denied.execute('status')[0]
    cluster.forbidden = set()
    denied.execute('delete', 'heron')
    until(lambda: not denied.store.catalog())


def test_an_unconfirmed_stop_gets_no_provisioning_retry(cluster, awake):
    cluster.kubelet = False
    awake.pumps['heron'].idle = 0
    row = blocked(awake)
    assert row['stop_token'] and 'cloud_retry_token' not in row
    assert row['cloud_boot']['state'] == 'writer may run' and row['cloud_boot']['node'] == 'node-a'
    awake.pumps['heron'].provision_token = 'forged'
    refused_provision(awake, 'forged')


@pytest.mark.parametrize('step', ['attach_volume', 'resume', 'pause'])
def test_only_a_refused_provisioning_with_a_confirmed_stop_gets_the_token(cluster, denied, monkeypatch, step):
    unit = denied.pumps['heron'].runtime
    monkeypatch.setattr(unit, step, Mock(side_effect=RuntimeError('broken')))
    if step != 'pause':
        cluster.forbidden = set()
    denied.execute('cloud-retry', 'heron', blocked(denied)['cloud_retry_token'])
    row = blocked(denied)
    assert 'broken' in row['error'] and 'cloud_retry_token' not in row
    assert ('retry_token' in row) is (step == 'resume')


def test_recovery_opens_an_owner_mode_ledger_only_when_told(cluster, tmp_path):
    api = cloud.Cluster()
    store = Control(tmp_path, cloud=api.target, owned=True)
    store.enroll('alice', '/token')
    store.register('heron', 'chat', account='alice')
    store.close()
    api.close()
    with pytest.raises(ValueError, match='other mode'), cloud_recovery.stopped_host(tmp_path, 'heron'):
        pass
    with cloud_recovery.stopped_host(tmp_path, 'heron', owner_mode=True) as unit:
        assert cloud_recovery.inspect(unit)['record'] is None


def test_acceptance_rehearsal(disposable, rehearsed, tmp_path):
    cluster, _client = disposable
    result = cloud_acceptance.run(CONFIRM, tmp_path / 'run', RehearsedPump, hold=0, idle=3)
    assert result == {'passed': ['run', 'exclusive', 'pause', 'wake', 'delete', 'objects'], 'not_run': []}
    assert not [path for path in cluster.resources if 'bot-' in path.removeprefix('/api/v1/namespaces/bot-accept-1')]
    assert not Snapshots('bot-accept-snapshots', 'bots/').residue()


@pytest.mark.parametrize('settings,confirm,reason', [
    ({}, '', '--confirm'),
    ({}, 'other/bot-accept-1', '--confirm'),
    ({'BOT_KUBE_NAMESPACE': 'default'}, 'local-test/default', 'must start with bot-accept-'),
    ({'BOT_KUBE_NAMESPACE': 'kube-system'}, 'local-test/kube-system', 'must start with bot-accept-'),
    ({'BOT_SNAPSHOT_BUCKET': 'production'}, CONFIRM, 'BOT_SNAPSHOT_BUCKET'),
    ({'BOT_MODEL_API_KEY': 'provider-key'}, CONFIRM, 'BOT_MODEL_API_KEY'),
])
def test_acceptance_refuses_before_any_client_exists(cluster, tmp_path, monkeypatch, settings, confirm, reason):
    monkeypatch.setenv('BOT_KUBE_NAMESPACE', 'bot-accept-1')
    for key, value in settings.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(cloud_acceptance, 'Cluster', Mock(side_effect=AssertionError('contacted')))
    with pytest.raises(cloud_acceptance.Refused, match=reason):
        cloud_acceptance.run(confirm, tmp_path / 'run')
    with pytest.raises(cloud_acceptance.Refused):
        cloud_acceptance.run(CONFIRM, tmp_path)


def test_acceptance_refuses_unmarked_or_used_targets(disposable, tmp_path):
    cluster, client = disposable
    namespace = cluster.resources['/api/v1/namespaces/bot-accept-1']['metadata']
    storage = cluster.resources[cloud_api.STORAGE_API + '/storageclasses/csi']

    def refused(reason):
        with pytest.raises(cloud_acceptance.Refused, match=reason):
            cloud_acceptance.run(CONFIRM, tmp_path / 'run')

    labels = namespace.pop('labels')
    refused('lacks the label')
    namespace['labels'] = labels
    claim = '/api/v1/namespaces/bot-accept-1/persistentvolumeclaims/kept'
    cluster.resources[claim] = {'metadata': {'name': 'kept'}}
    refused('already has persistentvolumeclaims')
    cluster.resources.pop(claim)
    storage['reclaimPolicy'] = 'Retain'
    refused('reclaim with Delete')
    storage['reclaimPolicy'] = 'Delete'
    client.put_object(Bucket='bot-accept-snapshots', Key='bots/kept/file', Body=b'kept')
    refused('already has data')
    client.delete_bucket_tagging(Bucket='bot-accept-snapshots')
    refused('bucket tags')
    assert not cluster.posts and not (tmp_path / 'run').exists()


def test_acceptance_plan_contacts_nothing(cluster, monkeypatch, capsys):
    monkeypatch.setattr(cloud_acceptance, 'Cluster', Mock(side_effect=AssertionError('contacted')))
    monkeypatch.setattr('sys.argv', ['cloud_acceptance.py'])
    cloud_acceptance.main()
    assert 'nothing was contacted' in capsys.readouterr().out


def test_foreign_resource_and_failed_reclaim_block_delete(cluster, tmp_path, monkeypatch):
    host = Host(tmp_path, 'kubernetes')
    try:
        unit = register(host)
        claim = cluster.resources[f'{unit.base}/persistentvolumeclaims/{unit.name}']
        claim['metadata']['labels']['deerflow.io/unit'] = 'another'
        with pytest.raises(RuntimeError, match='foreign'):
            unit.destroy()
        claim['metadata']['labels']['deerflow.io/unit'] = unit.unit
        cluster.reclaim = False
        wait_for = cloud_api.wait_for
        monkeypatch.setattr(cloud_api, 'wait_for', lambda read: wait_for(read, timeout=0))
        with pytest.raises(RuntimeError, match='unconfirmed'):
            unit.destroy()
        assert unit.residue() == [unit.volume]
        cluster.resources['/api/v1/namespaces/sandbox']['metadata']['uid'] = 'another'
        with pytest.raises(RuntimeError, match='namespace replaced'):
            unit.destroy()
    finally:
        host.close()


@pytest.fixture
def unread(cluster, tmp_path):
    """A registered Bot with a bound claim in the cluster that this host has never read."""
    host = Host(tmp_path, 'kubernetes')
    try:
        host.execute('register', 'heron', 'chat')
        unit = host.pumps['heron'].runtime
        unit._create('persistentvolumeclaims', 'PersistentVolumeClaim',
                     spec={'accessModes': ['ReadWriteOncePod'], 'storageClassName': 'csi'})
        paths = {'claim': f'{unit.base}/persistentvolumeclaims/{unit.name}',
                 'volume': f'/api/v1/persistentvolumes/pv-{unit.name}'}
        yield host, unit, paths
    finally:
        host.close()


ABSENT = object()


def damage(resource, path, value):
    """Replace or remove one field of a stored resource."""
    *parents, last = path.split('.')
    for key in parents:
        resource = resource[key]
    if value is ABSENT:
        del resource[last]
    else:
        resource[last] = value


MALFORMED = [
    *(('claim', path, value) for path in ('metadata', 'spec') for value in (ABSENT, None, [], 'text')),
    *(('claim', 'status', value) for value in (ABSENT, None, [], 'text', {}, {'phase': None}, {'phase': ['Bound']})),
    *(('claim', 'metadata.labels', value) for value in (ABSENT, None, [], 'text')),
    *(('claim', 'metadata.uid', value) for value in (ABSENT, None, '', 5)),
    *(('claim', 'metadata.finalizers', value) for value in (None, 'text')),
    *(('claim', path, value) for path in ('spec.accessModes', 'spec.storageClassName') for value in (ABSENT, None)),
    *(('claim', 'spec.volumeName', value) for value in (5, 0, False, [], {}, ['pv'], '../secrets/other')),
    *(('volume', path, value) for path in ('metadata', 'spec', 'spec.claimRef') for value in (ABSENT, None, [], 'text')),
    *(('volume', 'spec.claimRef.uid', value) for value in (ABSENT, None, 'another')),
    *(('volume', 'spec.csi', value) for value in (ABSENT, None, 'test', {}, {'driver': 5})),
    ('volume', 'spec.persistentVolumeReclaimPolicy', ABSENT),
    *(('volume', 'metadata.finalizers', value)
      for value in (ABSENT, None, 5, 'external-provisioner.volume.kubernetes.io/finalizer')),
]


def test_a_malformed_first_read_neither_binds_nor_deletes(cluster, unread):
    _host, unit, paths = unread
    healthy = {kind: json.dumps(cluster.resources[path]) for kind, path in paths.items()}
    for kind, path, value in MALFORMED:
        damaged = json.loads(healthy[kind])
        damage(damaged, path, value)
        cluster.resources[paths[kind]] = damaged
        for action in (unit._bound, unit.destroy):
            with pytest.raises(RuntimeError):
                action()
            assert unit.volume is unit.store.cloud_unit('heron')['volume'] is None, (kind, path, value)
            assert set(paths.values()) <= set(cluster.resources), (kind, path, value)
        cluster.resources[paths[kind]] = json.loads(healthy[kind])
    assert unit._bound() and unit.store.cloud_unit('heron')['volume'] == unit.volume == 'pv-' + unit.name


def test_a_missing_volume_is_not_bound(cluster, unread):
    _host, unit, paths = unread
    cluster.resources.pop(paths['volume'])
    with pytest.raises(RuntimeError, match='missing or malformed'):
        unit.destroy()
    assert unit.volume is unit.store.cloud_unit('heron')['volume'] is None and paths['claim'] in cluster.resources


def test_a_claim_that_names_another_volume_keeps_the_registered_one(cluster, unread):
    _host, unit, paths = unread
    assert unit._bound()
    registered = unit.volume
    other = json.loads(json.dumps(cluster.resources[paths['volume']]))
    other['metadata']['name'] = 'pv-other'
    cluster.resources['/api/v1/persistentvolumes/pv-other'] = other
    cluster.resources[paths['claim']]['spec']['volumeName'] = 'pv-other'
    with pytest.raises(RuntimeError, match='volume identity changed'):
        unit.destroy()
    assert unit.volume == unit.store.cloud_unit('heron')['volume'] == registered and paths['claim'] in cluster.resources


@pytest.mark.parametrize('kind,path', [('claim', 'metadata'), ('claim', 'spec'), ('claim', 'status'),
                                       ('volume', 'spec.claimRef'), ('volume', 'metadata.finalizers')])
def test_a_delete_blocked_by_a_malformed_answer_can_be_retried(cluster, unread, kind, path):
    host, unit, paths = unread
    healthy = json.dumps(cluster.resources[paths[kind]])
    damage(cluster.resources[paths[kind]], path, None)
    host.execute('delete', 'heron')
    until(lambda: 'delete incomplete' in (host.pumps['heron'].error or ''))
    assert host.pumps['heron'].phase == 'blocked' and host.store.deleting('heron')
    assert host.store.cloud_unit('heron')['volume'] is None and set(paths.values()) <= set(cluster.resources)
    cluster.resources[paths[kind]] = json.loads(healthy)
    host.execute('delete', 'heron')
    until(lambda: not host.store.catalog())
    assert not unit.residue() and not set(paths.values()) & set(cluster.resources)


VOLUMES = '/api/v1/persistentvolumes'


@pytest.fixture
def orphaned(cluster, unread, monkeypatch):
    """The first read was malformed, then the claim vanished. Its volume is left and no name is registered."""
    host, unit, paths = unread
    wait_for = cloud_api.wait_for
    monkeypatch.setattr(cloud_api, 'wait_for', lambda read: wait_for(read, timeout=0))
    healthy = json.dumps(cluster.resources[paths['volume']])
    damage(cluster.resources[paths['volume']], 'spec.csi', None)
    with pytest.raises(RuntimeError, match='CSI volume'):
        unit.destroy()
    cluster.resources[paths['volume']] = json.loads(healthy)
    cluster.resources.pop(paths['claim'])
    assert unit.volume is unit.store.cloud_unit('heron')['volume'] is None
    return host, unit, paths['volume']


def delete_blocks(host, reason):
    """A retry runs in a new worker, so the worker is read after the command."""
    host.execute('delete', 'heron')
    pump = host.pumps['heron']
    until(lambda: pump.phase == 'blocked' and pump.error)
    assert 'delete incomplete' in pump.error and reason in pump.error, pump.error
    assert host.store.deleting('heron') and host.store.cloud_unit('heron')['volume'] is None


def test_an_orphaned_volume_blocks_every_delete_until_it_is_reclaimed(cluster, orphaned):
    host, unit, volume = orphaned
    name = 'pv-' + unit.name
    assert unit.residue() == [name]
    for _attempt in range(2):
        delete_blocks(host, name)
        assert volume in cluster.resources
    cluster.resources.pop(volume)
    host.execute('delete', 'heron')
    until(lambda: not host.store.catalog())
    assert unit.residue() == []


def test_an_orphaned_volume_blocks_the_delete_after_a_restart(cluster, orphaned, tmp_path):
    host, unit, volume = orphaned
    delete_blocks(host, 'pv-' + unit.name)
    host.close()
    resumed = Host(tmp_path, 'kubernetes')
    try:
        until(lambda: 'pv-' + unit.name in (resumed.pumps['heron'].error or ''))
        assert resumed.store.deleting('heron') and volume in cluster.resources
        cluster.resources.pop(volume)
        resumed.execute('delete', 'heron')
        until(lambda: not resumed.store.catalog())
    finally:
        resumed.close()


@pytest.mark.parametrize('answer', [
    {'items': []}, {'metadata': None, 'items': []}, {'metadata': [], 'items': []}, {'metadata': {}},
    {'metadata': {}, 'items': None}, {'metadata': {}, 'items': {}},
    {'metadata': {'continue': 'next'}, 'items': []}, {'metadata': {'continue': False}, 'items': []},
    {'metadata': {'remainingItemCount': 1}, 'items': []},
    *({'metadata': {}, 'items': [item]} for item in (
        None, 'pv', {}, {'metadata': None, 'spec': {}}, {'metadata': {}, 'spec': {}}, {'metadata': {'name': 5}, 'spec': {}},
        {'metadata': {'name': 'pv'}}, {'metadata': {'name': 'pv'}, 'spec': None},
        *({'metadata': {'name': 'pv'}, 'spec': {'claimRef': owner}} for owner in (
            None, [], {}, 'claim', {'uid': 'one'}, {'name': 'claim'}, {'namespace': 'sandbox'},
            {'namespace': 'sandbox', 'name': None}, {'namespace': 5, 'name': 'claim'})))),
])
def test_an_unusable_volume_listing_proves_no_absence(cluster, orphaned, answer):
    _host, unit, volume = orphaned
    cluster.resources.pop(volume)
    cluster.resources[VOLUMES] = answer
    for action in (unit.destroy, unit.residue):
        with pytest.raises(RuntimeError, match='malformed|incomplete'):
            action()


@pytest.mark.parametrize('answer,reason', [(None, '403'), ({'metadata': None, 'items': []}, 'malformed')])
def test_a_refused_volume_listing_blocks_the_host_delete(cluster, orphaned, answer, reason):
    host, unit, volume = orphaned
    cluster.resources.pop(volume)
    if answer:
        cluster.resources[VOLUMES] = answer
    cluster.forbidden = {VOLUMES}
    delete_blocks(host, reason)
    with pytest.raises(RuntimeError, match=reason):
        unit.residue()
    cluster.resources.pop(VOLUMES, None)
    cluster.forbidden = set()
    host.execute('delete', 'heron')
    until(lambda: not host.store.catalog())


def test_foreign_volumes_neither_block_a_delete_nor_change(cluster, orphaned):
    host, unit, volume = orphaned
    cluster.resources.pop(volume)
    foreign = {f'{VOLUMES}/{name}': {'metadata': {'name': name}, 'spec': spec} for name, spec in (
        ('free', {}), ('neighbour', {'claimRef': {'namespace': 'sandbox', 'name': unit.name + '0', 'uid': 'one'}}),
        ('elsewhere', {'claimRef': {'namespace': 'other', 'name': unit.name, 'uid': 'two'}}))}
    cluster.resources.update(json.loads(json.dumps(foreign)))
    host.execute('delete', 'heron')
    until(lambda: not host.store.catalog())
    assert unit.residue() == []
    assert {path: item for path, item in cluster.resources.items() if path.startswith(VOLUMES)} == foreign


def test_a_volume_registered_later_does_not_hide_the_orphan(cluster, orphaned):
    _host, unit, volume = orphaned
    orphan = cluster.resources.pop(volume)
    unit.provision()
    assert unit.volume == 'pv-' + unit.name
    orphan['metadata']['name'] = 'pv-orphan'
    cluster.resources[VOLUMES + '/pv-orphan'] = orphan
    with pytest.raises(RuntimeError, match='pv-orphan'):
        unit.destroy()
    assert unit.residue() == ['pv-orphan'] and VOLUMES + '/pv-orphan' in cluster.resources
    cluster.resources.pop(VOLUMES + '/pv-orphan')
    unit.destroy()
    assert unit.residue() == []


def test_a_claim_that_already_terminates_needs_the_same_proof(cluster, unread, monkeypatch):
    _host, unit, paths = unread
    claim = cluster.resources[paths['claim']]
    claim['metadata']['deletionTimestamp'] = 'now'
    waits = []

    def finish_claim(read):
        waits.append(read())
        cluster.resources.pop(paths['claim'], None)
        if not read():
            raise cloud_api.Unconfirmed('unconfirmed')

    monkeypatch.setattr(cloud_api, 'wait_for', finish_claim)
    with pytest.raises(RuntimeError, match='pv-' + unit.name):
        unit.destroy()
    assert waits == [False, False] and unit.volume is None and paths['volume'] in cluster.resources


def test_a_bot_that_never_booted_deletes_only_with_the_listing(cluster, tmp_path):
    host = Host(tmp_path, 'kubernetes')
    try:
        host.execute('register', 'heron', 'chat')
        cluster.forbidden = {VOLUMES}
        delete_blocks(host, '403')
        cluster.forbidden = set()
        host.execute('delete', 'heron')
        until(lambda: not host.store.catalog())
    finally:
        host.close()


@pytest.mark.parametrize('answer', [{'kind': 'Namespace'}, {'metadata': None}, {'metadata': []}, {'metadata': {}},
                                    {'metadata': {'uid': None}}, {'metadata': {'uid': ''}}, {'metadata': {'uid': 5}}])
def test_a_namespace_without_an_identity_blocks(cluster, unread, answer):
    host, unit, paths = unread
    path = '/api/v1/namespaces/sandbox'
    healthy = cluster.resources[path]
    cluster.resources[path] = answer
    with pytest.raises(RuntimeError, match='malformed'):
        cloud.Cluster()
    for action in (unit.cluster.verify_namespace, unit.residue):
        with pytest.raises(RuntimeError, match='malformed'):
            action()
    delete_blocks(host, 'malformed')
    assert set(paths.values()) <= set(cluster.resources)
    cluster.resources[path] = healthy
    host.execute('delete', 'heron')
    until(lambda: not host.store.catalog())


@pytest.mark.parametrize('path,value', [('spec', None), ('status', None), ('metadata.finalizers', None),
                                        ('metadata.resourceVersion', ABSENT), ('metadata.uid', ABSENT)])
def test_a_malformed_pod_blocks_the_stop(cluster, booted, path, value):
    pod = cluster.resources[pod_path(booted)]
    healthy = json.dumps(pod)
    damage(pod, path, value)
    with pytest.raises(RuntimeError, match='malformed'):
        restarted(booted).destroy()
    assert cluster.patches == [] and not pod.get('metadata', {}).get('deletionTimestamp')
    cluster.resources[pod_path(booted)] = json.loads(healthy)
    unit = restarted(booted)
    unit.destroy()
    assert not unit.residue()


def test_cloud_delete_retries_storage_across_restart(cluster, tmp_path, monkeypatch):
    moto = pytest.importorskip('moto')
    monkeypatch.setenv('AWS_DEFAULT_REGION', 'us-east-1')
    monkeypatch.setenv('AWS_IGNORE_CONFIGURED_ENDPOINT_URLS', 'true')
    monkeypatch.setenv('BOT_SNAPSHOT_BUCKET', 'bot-snapshots')
    with moto.mock_aws():
        host = Host(tmp_path, 'kubernetes')
        try:
            unit = register(host)
            storage = unit.snapshots
            client = storage.client
            client.create_bucket(Bucket=storage.bucket)
            client.put_bucket_versioning(Bucket=storage.bucket, VersioningConfiguration={'Status': 'Enabled'})
            key = storage.prefix + 'boot-1/data'
            client.put_object(Bucket=storage.bucket, Key=key, Body=b'private')
            client.delete_object(Bucket=storage.bucket, Key=key)
            client.create_multipart_upload(Bucket=storage.bucket, Key=key)
            client.put_object(Bucket=storage.bucket, Key='bots/other/data', Body=b'neighbor')
            monkeypatch.setattr(client, 'delete_objects', Mock(return_value={'Errors': [{'Code': 'AccessDenied'}]}))
            host.execute('delete', 'heron')
            until(lambda: host.pumps['heron'].phase == 'blocked')
            assert host.store.deleting('heron') and storage.residue()
            with pytest.raises(ValueError, match='unknown route'):
                host.execute('send', 'chat', 'late', 'hello')
        finally:
            host.close()
        monkeypatch.delenv('BOT_SNAPSHOT_BUCKET')
        with pytest.raises(ValueError, match='cloud target'):
            Host(tmp_path, 'kubernetes')
        monkeypatch.setenv('BOT_SNAPSHOT_BUCKET', storage.bucket)
        resumed = Host(tmp_path, 'kubernetes')
        try:
            until(lambda: not resumed.store.catalog())
            assert not storage.residue()
            assert client.get_object(Bucket=storage.bucket, Key='bots/other/data')['Body'].read() == b'neighbor'
        finally:
            resumed.close()


class MaintenanceNode:
    """The node of the maintenance Pod: runs the real program of the Pod on a local directory in place of the volume."""

    def __init__(self, cluster, root):
        self.cluster, self.volume, self.scratch = cluster, root / 'volume', root / 'node-scratch'
        self.permit, self.log = root / 'JOB', root / 'node.log'
        self.spare = root / 'spare'
        self.scratch.mkdir()
        self.process = None
        self.forwards = []
        self.exits = []
        cluster.end_containers, cluster.node = lambda pod: self.end(), self

    def fill(self, unit, epoch):
        (self.volume / 'db').mkdir(parents=True)
        with closing(sqlite3.connect(self.volume / 'db/deerflow.db')) as connection:
            connection.execute('CREATE TABLE runs(run_id TEXT)')
            connection.execute("INSERT INTO runs VALUES('first')")
            connection.commit()
        files = {'.writer': '', '.generation': json.dumps({'unit': unit, 'issued': epoch, 'confirmed': epoch - 1}),
                 'home/.jwt_secret': 'signing-value', 'home/users/owner/memory.json': '{"note": "cedar"}'}
        for name, content in files.items():
            path = self.volume / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)

    def forward(self, unit, log):
        """In place of `kubectl port-forward`: start the maintenance container once, then lead to its port."""
        secret = self.cluster.resources[f'{unit.base}/secrets/{unit.name}']['stringData']
        if 'JOB' not in secret:
            return Mock(poll=Mock(return_value=None), wait=Mock(return_value=0))
        if not self.process:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
                self.port = probe.getsockname()[1]
            pod = self.cluster.resources[pod_path(unit)]['spec']
            self.permit.write_text(secret['JOB'])
            command = pod['containers'][0]['command']
            assert command[:4] == [cloud_maintenance.PYTHON, '-E', '-s', cloud_maintenance.PROGRAM]
            *mode, volume, scratch, permit, port = command[4:]
            assert mode in ([], ['restore']) and [volume, scratch, permit, port] == ['/unit', '/tmp', '/boot/JOB', '8001']
            if mode:
                self.volume = self.spare / str(len(self.forwards))
                (self.volume / 'lost+found').mkdir(parents=True)
            program = ROOT / Path(cloud_maintenance.PROGRAM).name
            with self.log.open('a') as output:
                self.process = subprocess.Popen(
                    [sys.executable, '-E', '-s', program, *mode, self.volume, self.scratch, self.permit, str(self.port)],
                    env={'PATH': os.environ['PATH']}, stdout=output, stderr=output)
        unit.forward_port = self.port
        child = Mock(poll=Mock(return_value=None))
        self.forwards.append(child)
        return child

    def end(self):
        if not self.process:
            return 0
        if self.process.poll() is None:
            self.process.terminate()
        code = self.process.wait(timeout=20)
        self.exits.append(code)
        self.process = None
        return code


BUCKET = 'bot-snapshots'
CREDENTIALS = {'AWS_ACCESS_KEY_ID': 'storage-key-id', 'AWS_SECRET_ACCESS_KEY': 'storage-key-value'}


@pytest.fixture
def classic(request, monkeypatch):
    """None for a local host. A test that sets this parameter gets the classic Gateway of a host in owner mode."""
    if not hasattr(request, 'param'):
        yield None
        return
    monkeypatch.delenv('BOT_DEERFLOW_ROOT', raising=False)
    monkeypatch.setattr('bot_host.edge.pump.HELD_RETRY', .05)
    with closing(fake_classic.FakeClassic()) as gateway:
        yield gateway


@pytest.fixture
def slept(cluster, rehearsed, classic, tmp_path, monkeypatch):
    """A stopped host whose Bot answered one message, slept, and left its volume in the cluster."""
    moto = pytest.importorskip('moto')
    for key, value in {'AWS_DEFAULT_REGION': 'us-east-1', 'AWS_IGNORE_CONFIGURED_ENDPOINT_URLS': 'true',
                       'BOT_SNAPSHOT_BUCKET': BUCKET}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr('bot_host.snapshots.retired.SETTLE', 0)
    monkeypatch.setattr(cloud_maintenance, 'POLL', .02)
    wait_for = cloud_api.wait_for
    monkeypatch.setattr(cloud_api, 'wait_for', lambda read: wait_for(read, timeout=0))
    state = tmp_path / 'state'
    with moto.mock_aws():
        for key, value in CREDENTIALS.items():
            monkeypatch.setenv(key, value)
        Snapshots(BUCKET, 'bots/').client.create_bucket(Bucket=BUCKET)
        host = Host(state, 'kubernetes', idle=0, pump=RehearsedPump, owner_gateway=classic and classic.url)
        try:
            if classic:
                host.ingress(['enroll-owner', fake_classic.write_token(tmp_path, 'alice')])
                host.execute('register-for', fake_classic.ALICE, 'heron', 'chat')
            else:
                host.execute('register', 'heron', 'chat')
            host.execute('send', 'chat', '1', 'hello')
            until(lambda: host.store.receipt('heron', 1)['reply'] and host.pumps['heron'].phase == 'stopped')
            host.store.confirm_generation('heron', host.store.issue_generation('heron'))
            unit = host.pumps['heron'].runtime.unit
        finally:
            host.close()
        node = MaintenanceNode(cluster, tmp_path)
        node.fill(unit, 1)
        monkeypatch.setattr(cloud.KubernetesRuntime, '_forward', lambda runtime, log: node.forward(runtime, log))
        cluster.posts.clear()
        cluster.patches.clear()
        try:
            yield state, unit, node
        finally:
            node.end()


def take(state, unit, epoch=1, owner_mode=False):
    with cloud_recovery.stopped_host(state, 'heron', owner_mode) as runtime:
        return cloud_snapshot.snapshot(runtime, unit, epoch)


def stored():
    return Snapshots(BUCKET, 'bots/').residue()


def kinds(cluster):
    return {path.split('/')[-2] for path in cluster.resources if 'bot-' in path}


def test_a_maintenance_pod_snapshots_a_stopped_volume(cluster, slept, tmp_path, monkeypatch, capsys):
    state, unit, node = slept
    created = []
    create_pod = cloud.KubernetesRuntime._create_pod

    def observe(runtime, *arguments):
        pod = create_pod(runtime, *arguments)
        created.append(json.dumps(cluster.resources))
        assert runtime.journal.read()['requested'] and runtime.boot_summary()['boot'].startswith('maintenance-')
        with pytest.raises(BlockingIOError):
            Host(state, 'kubernetes')
        return pod

    neighbour = Snapshots(BUCKET, 'bots/neighbour/')
    neighbour.client.put_object(Bucket=BUCKET, Key=neighbour.prefix + 'kept', Body=b'kept')
    monkeypatch.setattr(cloud_recovery.signal, 'signal', Mock())
    monkeypatch.setattr('sys.argv', ['cloud_recovery.py', '--root', str(state), 'inspect', 'heron'])
    cloud_recovery.main()
    seen = json.loads(capsys.readouterr().out)['generation']
    monkeypatch.setattr('sys.argv', ['cloud_recovery.py', '--root', str(state), 'snapshot', 'heron',
                                     '--unit', seen['unit'], '--epoch', str(seen['issued'])])
    with monkeypatch.context() as patch:
        patch.setattr(cloud.KubernetesRuntime, '_create_pod', observe)
        cloud_recovery.main()
    output = capsys.readouterr().out
    result = json.loads(output)
    assert (result['unit'], result['epoch'], result['recorded']) == (unit, 1, True)
    assert node.exits == [128 + signal.SIGTERM] and kinds(cluster) == {'persistentvolumeclaims', 'persistentvolumes'}
    assert not (state / 'units/heron.boot').exists() and not (state / 'units/heron.snapshot').exists()
    assert not list(node.scratch.iterdir()) and (node.volume / '.writer').read_text() == ''

    resources, = created
    token = json.loads(node.permit.read_text())['token']
    assert token in resources and token not in output + (state / 'units/heron.log').read_text() + node.log.read_text()
    for value in (*CREDENTIALS.values(), BUCKET, 'AWS_'):
        assert value not in resources and value not in output
    pod = next(item for path, item in json.loads(resources).items() if '/pods/' in path)
    assert pod['metadata']['finalizers'] == [cloud.STOP_FINALIZER] and not pod['spec']['automountServiceAccountToken']
    assert not {'env', 'envFrom'} & set(pod['spec']['containers'][0])

    storage = Snapshots(BUCKET, f'bots/{unit}/')
    assert restore_unit(storage, unit, 1, tmp_path / 'restored') == result['manifest'] == storage.published(1)
    assert (tmp_path / 'restored/unit/home/users/owner/memory.json').read_text() == '{"note": "cedar"}'
    assert not (tmp_path / 'restored/unit/home/.jwt_secret').exists()
    assert {entry.split('/')[1] for entry in stored()} == {unit, 'neighbour'}
    assert take(state, unit)['manifest'] == result['manifest']
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        assert host.execute('status')[0]['snapshot'] == {'state': None, 'epoch': 1}
        host.execute('send', 'chat', '2', 'second')
        until(lambda: host.store.receipt('heron', 2)['reply'])
        host.execute('delete', 'heron')
        until(lambda: not host.store.catalog())
    finally:
        host.close()
    assert stored() == ['object:bots/neighbour/kept']


def edit(state, *statements):
    with closing(sqlite3.connect(state / 'control.db')) as connection:
        for statement in statements:
            connection.execute(statement)
        connection.commit()


@pytest.mark.parametrize('case,reason', [
    ('unit', 'not the recorded ones'), ('epoch', 'not the recorded ones'), ('never booted', 'no volume with a boot'),
    ('no volume', 'no volume with a boot'), ('waiting mail', 'unanswered messages'), ('failed boot', 'unconfirmed last boot'),
    ('deleting', 'being deleted'), ('due alarm', 'due alarm'), ('namespace', 'namespace replaced|cloud target differs'),
    ('other volume', 'volume identity changed'), ('no claim', 'claim unavailable'), ('attached', 'unconfirmed'),
    ('driver', 'require attachment'), ('open record', 'not proven stopped'), ('foreign pod', 'still present'),
    ('left secret', 'still present'), ('no bucket', 'cannot read the snapshot manifest'), ('stale boot', 'host did not end'),
])
def test_a_snapshot_is_refused_before_any_pod_is_requested(cluster, slept, case, reason):
    state, unit, node = slept
    base, name, volume = '/api/v1/namespaces/sandbox', 'bot-' + unit, 'pv-bot-' + unit
    given, epoch = ('b2' * 16 if case == 'unit' else unit), (2 if case in ('epoch', 'failed boot') else 1)
    statement = {
        'never booted': 'DELETE FROM generations', 'no volume': 'UPDATE cloud_units SET volume=NULL',
        'waiting mail': 'UPDATE bots SET tail=tail+1', 'failed boot': 'UPDATE generations SET issued=issued+1',
        'deleting': 'UPDATE bots SET deleting=1', 'due alarm': "INSERT INTO alarms(bot,event_id,due,text) VALUES('heron','one',1,'wake')",
        'other volume': "UPDATE cloud_units SET volume='pv-other'", 'stale boot': "UPDATE bots SET boot='stale'",
    }.get(case)
    if statement:
        edit(state, statement)
    record = {'unit': unit, 'boot': 'one', 'volume': volume, 'requested': True, 'pod': None, 'node': None, 'stopped': None}
    match case:
        case 'namespace':
            cluster.resources[base]['metadata']['uid'] = 'another'
        case 'no claim':
            cluster.resources.pop(f'{base}/persistentvolumeclaims/{name}')
        case 'attached':
            cluster.resources[ATTACHMENTS + '/other'] = {
                'spec': {'nodeName': 'node-b', 'source': {'persistentVolumeName': volume}}}
        case 'driver':
            cluster.resources[cloud_api.STORAGE_API + '/csidrivers/test']['spec']['attachRequired'] = False
        case 'open record':
            (state / 'units/heron.boot').write_text(json.dumps(record))
        case 'foreign pod' | 'left secret':
            kind = 'pods' if case == 'foreign pod' else 'secrets'
            cluster.resources[f'{base}/{kind}/{name}'] = {
                'metadata': {'name': name, 'uid': 'one', 'resourceVersion': '1', 'labels': {'deerflow.io/unit': unit}}, 'spec': {}}
        case 'no bucket':
            Snapshots(BUCKET, 'bots/').client.delete_bucket(Bucket=BUCKET)
    before = json.dumps(cluster.resources)
    with pytest.raises((RuntimeError, ValueError), match=reason):
        take(state, given, epoch)
    assert cluster.posts == cluster.patches == [] and json.dumps(cluster.resources) == before and not node.forwards
    assert (state / 'units/heron.boot').exists() is (case == 'open record')
    assert case == 'no bucket' or stored() == []


def host_state(state):
    """What only the start of a host may settle: the open boots and the external writes in progress."""
    with closing(sqlite3.connect(state / 'control.db')) as connection:
        return (connection.execute('SELECT bot,boot FROM bots ORDER BY bot').fetchall(),
                connection.execute('SELECT bot,state,detail FROM intents ORDER BY bot').fetchall())


def test_operator_commands_leave_the_recovery_of_the_ledger_to_the_host(cluster, slept, monkeypatch, capsys):
    state, unit, node = slept
    api = cloud.Cluster()
    store = Control(state, cloud=api.target)
    store.register('crane', 'other')
    store.close()
    api.close()
    edit(state, "UPDATE bots SET boot='boot-' || bot",
         "INSERT INTO intents(bot,intent,seq,resource,content,state,detail) SELECT bot,'one',1,'tracker/issue-7','text','sending',NULL FROM bots")
    crashed = host_state(state)
    assert crashed == ([('crane', 'boot-crane'), ('heron', 'boot-heron')], [('crane', 'sending', None), ('heron', 'sending', None)])
    record = state / 'units/heron.boot'
    record.write_text(json.dumps({'unit': unit, 'boot': 'one', 'volume': 'pv-bot-' + unit, 'requested': True,
                                  'pod': None, 'node': None, 'stopped': None}))
    monkeypatch.setattr(cloud_recovery.signal, 'signal', Mock())

    def operate(*arguments):
        monkeypatch.setattr('sys.argv', ['cloud_recovery.py', '--root', str(state), *arguments])
        try:
            cloud_recovery.main()
            return json.loads(capsys.readouterr().out)
        finally:
            assert host_state(state) == crashed

    snapshot = 'snapshot', 'heron', '--unit', unit, '--epoch', '1'
    assert operate('inspect', 'heron')['record']['boot'] == 'one'
    with pytest.raises(SystemExit, match='gone without stop evidence'):
        operate('stop', 'heron')
    with pytest.raises(SystemExit, match='not proven stopped'):
        operate(*snapshot)
    released = operate('release', 'heron', '--boot', 'one', '--node', 'unscheduled', '--writer-stopped')
    assert released['record'] is None and not record.exists()
    assert operate('stop', 'heron')['record'] is None
    with pytest.raises(SystemExit, match='a boot that the host did not end'):
        operate(*snapshot)
    assert cluster.posts == [] and not node.forwards and stored() == []

    Host(state, 'kubernetes', pump=RehearsedPump).close()
    detail = 'the host stopped during the request'
    assert host_state(state) == ([('crane', None), ('heron', None)], [('crane', 'unknown', detail), ('heron', 'unknown', detail)])
    assert take(state, unit)['recorded']


def test_a_unit_without_a_recorded_bucket_is_refused(cluster, booted):
    booted.store.confirm_generation('heron', booted.store.issue_generation('heron'))
    booted.pause()
    cluster.posts.clear()
    with pytest.raises(SnapshotRefused, match='no recorded bucket'):
        cloud_snapshot.snapshot(booted, booted.unit, 1)
    assert cluster.posts == []


def test_a_running_host_refuses_the_snapshot(cluster, slept):
    state, unit, _node = slept
    host = Host(state, 'kubernetes')
    try:
        with pytest.raises(BlockingIOError):
            take(state, unit)
    finally:
        host.close()
    assert cluster.posts == []


@pytest.mark.parametrize('case,reason', [('epoch', 'another unit or epoch'), ('writer', 'in use'), ('file', 'notes.txt')])
def test_a_refusal_in_the_pod_reaches_the_operator_and_ends_the_pod(cluster, slept, case, reason):
    state, unit, node = slept
    held = (node.volume / '.writer').open('a')
    if case == 'epoch':
        (node.volume / '.generation').write_text(json.dumps({'unit': unit, 'issued': 3, 'confirmed': 2}))
    elif case == 'file':
        (node.volume / 'notes.txt').write_text('unsupported')
    else:
        fcntl.flock(held, fcntl.LOCK_EX)
    with held, pytest.raises(SnapshotRefused, match=reason):
        take(state, unit)
    assert node.exits and stored() == [] and 'pods' not in kinds(cluster) and not (state / 'units/heron.boot').exists()


def abandon(state, unit, monkeypatch):
    """End as `kill -9` would: nothing after the archive arrived runs, so the Pod and its record stay."""
    with monkeypatch.context() as patch:
        patch.setattr(cloud.KubernetesRuntime, '_evict', Mock(side_effect=RuntimeError('killed')))
        with pytest.raises(WriterFence, match='not proven stopped'):
            take(state, unit)


@pytest.mark.parametrize('action', ['wake', 'delete', 'stop'])
def test_an_abandoned_maintenance_pod_fences_the_unit(cluster, slept, monkeypatch, action):
    state, unit, node = slept
    abandon(state, unit, monkeypatch)
    assert node.process.poll() is None and stored() == []
    record = json.loads((state / 'units/heron.boot').read_text())
    cluster.posts.clear()
    if action == 'stop':
        with pytest.raises(WriterFence, match='not proven stopped'):
            take(state, unit)
        with cloud_recovery.stopped_host(state, 'heron') as runtime:
            assert cloud_recovery.stop(runtime)['record'] is None
        assert node.exits and take(state, unit)['recorded']
        return
    cluster.kubelet = False
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        if action == 'wake':
            host.execute('send', 'chat', '2', 'second')
            row = blocked(host)
            assert 'cloud_recovery.py' in row['error'] and row['cloud_boot']['boot'] == record['boot']
        else:
            host.execute('delete', 'heron')
            until(lambda: 'delete incomplete' in (host.pumps['heron'].error or ''))
            assert 'persistentvolumeclaims' in kinds(cluster) and node.process.poll() is None
            pod = cluster.resources[next(path for path in cluster.resources if '/pods/' in path)]
            pod['status']['containerStatuses'] = container_statuses(pod, {'terminated': {'exitCode': node.end()}})
            detach(cluster, pod)
            cluster.kubelet = True
            host.execute('delete', 'heron')
            until(lambda: not host.store.catalog())
            assert kinds(cluster) == set()
        assert cluster.posts == []
    finally:
        host.close()


def test_a_silent_node_keeps_the_fence_and_uploads_nothing(cluster, slept):
    state, unit, _node = slept
    cluster.kubelet = False
    with pytest.raises(WriterFence, match='nothing was uploaded.*unconfirmed'):
        take(state, unit)
    record = json.loads((state / 'units/heron.boot').read_text())
    assert record['requested'] and record['node'] == 'node-a' and record['stopped'] is None
    assert cluster.patches == [] and stored() == [] and not (state / 'units/heron.snapshot').exists()


@pytest.mark.parametrize('kind,fenced', [('Secret', False), ('Pod', False), ('lost answer', True)])
def test_a_refused_pod_leaves_no_fence_and_a_lost_answer_does(cluster, slept, monkeypatch, kind, fenced):
    state, unit, _node = slept
    if fenced:
        monkeypatch.setattr(cloud_maintenance, '_create_maintenance', Mock(side_effect=RuntimeError('request failed')))
    cluster.rejects = {kind}
    with pytest.raises(RuntimeError, match='request failed' if fenced else '403'):
        take(state, unit)
    assert (state / 'units/heron.boot').exists() is fenced and stored() == []


def test_a_signal_during_the_transfer_ends_the_pod(cluster, slept, monkeypatch):
    state, unit, node = slept
    monkeypatch.setattr(cloud_snapshot.Tunnel, '_receive', Mock(side_effect=SystemExit(143)))
    with pytest.raises(SystemExit):
        take(state, unit)
    assert node.exits and 'pods' not in kinds(cluster) and stored() == []
    assert not (state / 'units/heron.boot').exists() and not (state / 'units/heron.snapshot').exists()


def test_a_lost_port_forward_and_a_damaged_transfer_are_repeated(cluster, slept, monkeypatch):
    state, unit, node = slept
    receive, outcomes = cloud_snapshot.Tunnel._receive, ['lost', 'damaged', 'intact']
    refusals = [httpx.ConnectError('not listening yet')] * 5

    def slow_start(get):
        def answer(url):
            if refusals:
                raise refusals.pop()
            return get(url)
        return answer

    def unreliable(tunnel, target, size):
        outcome = outcomes.pop(0)
        if outcome == 'lost':
            tunnel.child.poll.return_value = 1
            tunnel.client.get = slow_start(tunnel.client.get)
            raise httpx.ReadError('lost')
        digest = receive(tunnel, target, size)
        return digest if outcome == 'intact' else 'damaged'

    monkeypatch.setattr(cloud_snapshot.Tunnel, '_receive', unreliable)
    assert take(state, unit)['recorded'] and outcomes == refusals == [] and len(node.forwards) == 2


@pytest.mark.parametrize('overstated', [1, cloud_maintenance.TRANSFERS])
def test_a_transfer_shorter_than_announced_is_repeated_then_refused(cluster, slept, monkeypatch, overstated):
    """The archive is valid and has the announced digest, so only its length shows that something is wrong."""
    state, unit, node = slept
    built, announced = cloud_snapshot.Tunnel._built, []

    def announce(tunnel):
        size, digest = built(tunnel)
        announced.append(size + (len(announced) < overstated))
        return announced[-1], digest

    monkeypatch.setattr(cloud_snapshot.Tunnel, '_built', announce)
    if overstated < cloud_maintenance.TRANSFERS:
        assert take(state, unit)['recorded'] and len(announced) == overstated + 1
    else:
        with pytest.raises(RuntimeError, match='did not arrive intact in 3 transfers'):
            take(state, unit)
        assert len(announced) == cloud_maintenance.TRANSFERS and stored() == []
    assert node.exits and 'pods' not in kinds(cluster)
    assert not (state / 'units/heron.boot').exists() and not (state / 'units/heron.snapshot').exists()


def test_a_port_forward_that_never_works_ends_the_pod(cluster, slept, monkeypatch):
    state, unit, _ = slept
    broken = Mock(poll=Mock(return_value=1))
    monkeypatch.setattr(cloud_maintenance, 'SILENCE', .2)
    monkeypatch.setattr(cloud.KubernetesRuntime, '_forward', lambda runtime, log: broken)
    with pytest.raises(cloud_api.Unconfirmed, match='no answer over the port-forward'):
        take(state, unit)
    assert 'pods' not in kinds(cluster) and not (state / 'units/heron.boot').exists() and stored() == []


def test_the_pod_answers_only_the_holder_of_the_token(cluster, slept, monkeypatch):
    state, unit, node = slept
    receive, codes = cloud_snapshot.Tunnel._receive, []

    def probe(tunnel, target, size):
        for headers in ({}, {'Authorization': 'Bearer wrong'}):
            for path in ('/status', '/archive'):
                codes.append(httpx.get(f'http://127.0.0.1:{node.port}{path}', headers=headers, trust_env=False).status_code)
        return receive(tunnel, target, size)

    monkeypatch.setattr(cloud_snapshot.Tunnel, '_receive', probe)
    take(state, unit)
    assert codes == [401] * 4


@pytest.mark.parametrize('damage', ['other epoch', 'text', 'padding'])
def test_an_archive_that_would_not_restore_is_never_uploaded(cluster, slept, monkeypatch, damage):
    state, unit, node = slept
    fetch = cloud_snapshot.Tunnel.fetch

    def replaced(tunnel, target):
        fetch(tunnel, target)
        raw = target.read_bytes()
        target.write_bytes({'other epoch': raw.replace(b'"epoch":1', b'"epoch":2'), 'text': b'not an archive' * 100,
                            'padding': raw[:-1] + b'x'}[damage])

    monkeypatch.setattr(cloud_snapshot.Tunnel, 'fetch', replaced)
    with pytest.raises(SnapshotRefused, match='invalid unit archive'):
        take(state, unit)
    assert stored() == [] and node.exits and not (state / 'units/heron.snapshot').exists()


def test_a_failed_upload_can_be_repeated_and_a_changed_volume_conflicts(cluster, slept, monkeypatch):
    state, unit, node = slept
    with monkeypatch.context() as patch:
        patch.setattr(Snapshots, '_commit', Mock(side_effect=RuntimeError('cannot confirm the snapshot manifest')))
        with pytest.raises(RuntimeError, match='cannot confirm'):
            take(state, unit)
    assert not (state / 'units/heron.boot').exists() and 'pods' not in kinds(cluster)
    assert take(state, unit)['recorded']
    (node.volume / 'home/users/owner/memory.json').write_text('{"note": "changed"}')
    with pytest.raises(SnapshotConflict):
        take(state, unit)


def test_an_alarm_that_comes_due_meanwhile_leaves_the_snapshot_unrecorded(cluster, slept, monkeypatch):
    state, unit, _node = slept
    check = cloud_snapshot.check_archive

    def late(*arguments):
        check(*arguments)
        edit(state, "INSERT INTO alarms(bot,event_id,due,text) VALUES('heron','one',1,'wake')")

    monkeypatch.setattr(cloud_snapshot, 'check_archive', late)
    result = take(state, unit)
    assert result['recorded'] is False and Snapshots(BUCKET, f'bots/{unit}/').published(1) == result['manifest']


def test_the_archive_check_unpacks_nothing_but_the_database(tmp_path, monkeypatch):
    node = MaintenanceNode(Mock(), tmp_path)
    unit = 'a1' * 16
    node.fill(unit, 1)
    created = Mock(wraps=unit_archive.create)
    with unit_snapshot.archived_unit(node.volume, unit, 1, node.scratch) as archive:
        monkeypatch.setattr(unit_archive, 'create', created)
        unit_snapshot.check_archive(archive, unit, 1, tmp_path)
    assert [call.args[0].name for call in created.call_args_list] == ['deerflow.db']


class RestorePod:
    """The restore mode of the maintenance program as a local process, with only the files that Dockerfile.cloud copies."""

    TOKEN, UNIT, EPOCH = 'restore-token', 'a1' * 16, 3

    def __init__(self, root):
        self.program = root / 'maintenance'
        for sources, target in re.findall('^COPY (.+) /(maintenance/.*)$', (ROOT / 'Dockerfile.cloud').read_text(), re.MULTILINE):
            (root / target).mkdir()
            for name in sources.split():
                shutil.copy(ROOT / name, root / target)
        origin = MaintenanceNode(Mock(), root)
        origin.fill(self.UNIT, self.EPOCH)
        with unit_snapshot.archived_unit(origin.volume, self.UNIT, self.EPOCH, origin.scratch) as archive:
            self.archive = archive.read_bytes()
        self.volume, self.scratch, self.permit, self.log = root / 'replacement', root / 'restore-scratch', root / 'RESTORE', root / 'restore.log'
        (self.volume / 'lost+found').mkdir(parents=True)
        self.scratch.mkdir()
        self.job = {'mode': 'restore', 'unit': self.UNIT, 'epoch': self.EPOCH, 'token': self.TOKEN,
                    'size': len(self.archive), 'sha256': hashlib.sha256(self.archive).hexdigest()}
        self.process = None

    def start(self, *mode, **changes):
        self.permit.write_text(json.dumps({name: value for name, value in {**self.job, **changes}.items() if value is not None}))
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
            self.port = probe.getsockname()[1]
        with self.log.open('a') as output:
            self.process = subprocess.Popen([sys.executable, '-E', '-s', self.program / 'unit_maintenance.py', *(mode or ('restore',)),
                                             self.volume, self.scratch, self.permit, str(self.port)],
                                            env={'PATH': os.environ['PATH']}, stdout=output, stderr=output)

    def request(self, method, path, token=TOKEN, **options):
        headers = {'Authorization': f'Bearer {token}', **options.pop('headers', {})}
        return httpx.request(method, f'http://127.0.0.1:{self.port}{path}', headers=headers, trust_env=False, timeout=10, **options)

    def reaches(self, *states):
        seen = {}

        def reached():
            assert self.process.poll() is None, self.log.read_text()
            try:
                seen.update(self.request('GET', '/status').json())
            except httpx.TransportError:
                return False
            return seen['state'] in states

        until(reached)
        return seen

    def upload(self, content=None):
        return self.request('PUT', '/archive', content=self.archive if content is None else content).status_code

    def partial(self, size):
        """An upload that announces the whole archive and stops after `size` bytes, with the connection still open."""
        connection = socket.create_connection(('127.0.0.1', self.port), timeout=10)
        connection.sendall(f'PUT /archive HTTP/1.1\r\nHost: pod\r\nAuthorization: Bearer {self.TOKEN}\r\n'
                           f'Content-Length: {len(self.archive)}\r\n\r\n'.encode() + self.archive[:size])
        return connection

    def end(self, number=signal.SIGTERM):
        if self.process.poll() is None:
            self.process.send_signal(number)
        return self.process.wait(timeout=20)

    def files(self):
        return {path.relative_to(self.volume).as_posix(): path.read_bytes() if path.is_file() else None for path in self.volume.rglob('*')}


@pytest.fixture
def pod(tmp_path):
    pod = RestorePod(tmp_path)
    try:
        yield pod
    finally:
        if pod.process:
            pod.end(signal.SIGKILL)


def test_a_restore_pod_installs_one_archive_and_reports_it_only_when_it_is_complete(pod):
    pod.start()
    assert pod.reaches('waiting') == {'state': 'waiting', 'failures': 0} and pod.files() == {'lost+found': None}
    assert pod.upload() == 200
    result = {name: pod.job[name] for name in ('unit', 'epoch', 'size', 'sha256')}
    assert pod.reaches('restored', 'refused') == {'state': 'restored', **result}
    assert json.loads((pod.volume / '.generation').read_text()) == {'unit': pod.UNIT, 'issued': pod.EPOCH}
    assert pod.upload() == 409 and pod.request('GET', '/archive').status_code == 404
    with (pod.volume / '.writer').open('a') as writer, pytest.raises(BlockingIOError):
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
    assert pod.end() == 128 + signal.SIGTERM and not list(pod.scratch.iterdir())
    assert (pod.volume / 'home/users/owner/memory.json').read_text() == '{"note": "cedar"}'
    assert not (pod.volume / 'home/.jwt_secret').exists() and pod.TOKEN not in pod.log.read_text()
    with unit_snapshot.archived_unit(pod.volume, pod.UNIT, pod.EPOCH, pod.scratch) as again:
        assert again.read_bytes() == pod.archive
    before = pod.files()
    pod.start()
    assert 'not fresh' in pod.reaches('refused', 'waiting')['error'] and pod.upload() == 409 and pod.files() == before


def test_an_upload_needs_the_token_and_the_exact_length(pod):
    pod.start()
    pod.reaches('waiting')
    assert pod.request('GET', '/status', token='wrong').status_code == 401
    assert pod.request('PUT', '/archive', token='wrong', content=pod.archive).status_code == 401
    assert pod.request('PUT', '/other', content=pod.archive).status_code == 404
    assert pod.upload(pod.archive[:-1]) == pod.upload(pod.archive + b'x') == pod.upload(b'') == 400
    assert pod.request('PUT', '/archive', content=iter([pod.archive])).status_code == 400
    assert pod.reaches('waiting')['failures'] == 0 and pod.files() == {'lost+found': None}


def test_interrupted_and_damaged_uploads_are_repeated_without_a_trace(pod):
    pod.start()
    pod.reaches('waiting')
    with pod.partial(len(pod.archive) // 2):
        pod.reaches('receiving')
        assert pod.upload() == 409
    until(lambda: pod.reaches('waiting')['failures'] == 1)
    assert pod.upload(pod.archive[:-1] + b'x') == 422
    assert pod.reaches('waiting')['failures'] == 2 and pod.files() == {'lost+found': None}
    assert pod.upload() == 200 and pod.reaches('restored', 'refused')['state'] == 'restored'


def test_uploads_that_never_arrive_intact_end_the_job(pod):
    pod.start()
    pod.reaches('waiting')
    assert [pod.upload(bytes(len(pod.archive))) for _ in range(3)] == [422] * 3
    assert 'did not arrive intact in 3 transfers' in pod.reaches('refused')['error']
    assert pod.upload() == 409 and pod.files() == {'lost+found': None} and not list(pod.scratch.iterdir())


def test_the_snapshot_mode_takes_no_upload(pod):
    with unit_maintenance.Offer(0, pod.TOKEN) as offer:
        pod.port = offer.server_address[1]
        threading.Thread(target=offer.serve_forever).start()
        try:
            assert pod.upload() == 501 and pod.request('GET', '/status').json() == {'state': 'building'}
        finally:
            offer.shutdown()


def test_an_upload_that_stalls_makes_room_for_the_next_one(pod, monkeypatch):
    monkeypatch.setattr(unit_maintenance.Upload, 'timeout', .3)
    spool = pod.scratch / 'snapshot.tar'
    with unit_maintenance.Intake(0, pod.TOKEN) as intake:
        pod.port = intake.server_address[1]
        serving = threading.Thread(target=intake.serve_forever)
        collecting = threading.Thread(target=intake.collect, args=(spool, len(pod.archive), pod.job['sha256']))
        serving.start()
        collecting.start()
        try:
            until(lambda: intake.report['state'] == 'waiting')
            with pod.partial(100):
                until(lambda: intake.report == {'state': 'waiting', 'failures': 1})
                assert collecting.is_alive() and pod.upload() == 200
            collecting.join(timeout=10)
            assert not collecting.is_alive() and spool.read_bytes() == pod.archive and spool.stat().st_mode & 0o777 == 0o600
        finally:
            intake.ended.set()
            intake.shutdown()


@pytest.mark.parametrize('number', [signal.SIGTERM, signal.SIGKILL])
def test_a_pod_that_ends_during_the_upload_leaves_the_volume_fresh(pod, number):
    pod.start()
    pod.reaches('waiting')
    with pod.partial(len(pod.archive) - 1):
        pod.reaches('receiving')
        pod.end(number)
    assert pod.files() == {'lost+found': None}
    assert number == signal.SIGKILL or not list(pod.scratch.iterdir())
    pod.start()
    pod.reaches('waiting')
    assert pod.upload() == 200 and pod.reaches('restored', 'refused')['state'] == 'restored'


@pytest.mark.parametrize('changes', [
    {'mode': None}, {'mode': 'snapshot'}, {'extra': 1}, {'unit': 'heron'}, {'epoch': 0}, {'epoch': True}, {'epoch': 2 ** 63},
    {'size': 0}, {'size': '10'}, {'size': 5 * 1024 ** 3 + 1}, {'sha256': 'A' * 64}, {'sha256': None}])
def test_an_unclear_restore_job_is_refused(pod, changes):
    pod.start(**changes)
    assert 'the job' in pod.reaches('refused', 'waiting')['error'] and pod.upload() == 409 and pod.files() == {'lost+found': None}


@pytest.mark.parametrize('changes', [{'epoch': 4}, {'unit': 'b2' * 16}])
def test_an_archive_of_another_identity_leaves_the_volume_fresh(pod, changes):
    pod.start(**changes)
    pod.reaches('waiting')
    assert pod.upload() == 200
    assert 'another unit or epoch' in pod.reaches('refused', 'restored')['error'] and pod.files() == {'lost+found': None}


def test_the_two_modes_never_take_the_job_of_the_other(pod):
    with pytest.raises(SnapshotRefused, match='not a snapshot'):
        unit_maintenance.snapshot(pod.volume, pod.scratch, pod.job, Mock())
    with pytest.raises(SnapshotRefused, match='not a restore'):
        unit_maintenance.restore(pod.volume, pod.scratch, {'unit': pod.UNIT, 'epoch': pod.EPOCH, 'token': pod.TOKEN}, Mock())
    pod.start('unknown')
    assert pod.process.wait(timeout=20) == 1 and pod.files() == {'lost+found': None}


@pytest.fixture
def vanished(cluster, slept, classic):
    """The claim and the volume of a stopped Bot are gone, and its last epoch is a recorded snapshot."""
    state, unit, _node = slept
    manifest = take(state, unit, owner_mode=bool(classic))['manifest']
    (state / 'units/heron.login').write_text(json.dumps({'email': 'unit@example.com', 'password': 'one'}))
    for path in [path for path in cluster.resources if 'bot-' in path]:
        cluster.resources.pop(path)
    cluster.posts.clear()
    cluster.patches.clear()
    return state, unit, manifest


def footprint(cluster, state):
    """Everything that a check may not change: the cluster, the bucket, the ledger and the host files."""
    client = Snapshots(BUCKET, 'bots/').client
    objects = [(item['Key'], item['ETag'], item['LastModified'])
               for item in client.list_objects_v2(Bucket=BUCKET).get('Contents', [])]
    with closing(sqlite3.connect(state / 'control.db')) as connection:
        ledger = list(connection.iterdump())
    files = {path.name: path.read_bytes() if path.is_file() else None for path in (state / 'units').rglob('*')}
    return json.dumps(cluster.resources), list(cluster.posts), list(cluster.patches), objects, stored(), ledger, files


def assert_refused(cluster, state, unit, reason, epoch=1, **options):
    before = footprint(cluster, state)
    with pytest.raises((RuntimeError, ValueError), match=reason):
        cloud_restore.verify_restore(state, 'heron', unit, epoch, **options)
    assert footprint(cluster, state) == before


def test_a_preflight_verifies_the_snapshot_of_a_lost_volume_and_changes_nothing(cluster, vanished, monkeypatch, capsys):
    state, unit, manifest = vanished
    api = cloud.Cluster()
    store = Control(state, cloud=api.target)
    store.accept('chat', '2', 'waits')
    store.register('crane', 'other')
    store.close()
    api.close()
    edit(state, "UPDATE bots SET boot='boot-crane' WHERE bot='crane'",
         "INSERT INTO intents(bot,intent,seq,resource,content,state,detail) VALUES('crane','one',1,'tracker/issue-7','text','sending',NULL)",
         'ALTER TABLE bots DROP COLUMN alarm_rev')
    before = footprint(cluster, state)
    handlers = Mock()
    monkeypatch.setattr(cloud_recovery.signal, 'signal', handlers)
    monkeypatch.setattr(cloud_recovery, 'Control', Mock(side_effect=AssertionError('the ledger was opened for writing')))
    monkeypatch.chdir(state.parent)
    monkeypatch.setattr('sys.argv', ['cloud_recovery.py', '--root', state.name, 'verify-restore', 'heron',
                                     '--unit', unit, '--epoch', '1'])
    cloud_recovery.main()
    output = capsys.readouterr().out
    assert json.loads(output) == {'bot': 'heron', 'unit': unit, 'epoch': 1, 'lost_volume': 'pv-bot-' + unit, 'manifest': manifest,
                                  'waiting': 1, 'verified': True, 'meaning': cloud_restore.MEANING}
    assert {call.args[0] for call in handlers.call_args_list} == {signal.SIGTERM, signal.SIGHUP}
    assert not any(value in output for value in CREDENTIALS.values())
    monkeypatch.setattr('sys.argv', [*sys.argv[:-1], '2'])
    with pytest.raises(SystemExit, match='^cloud recovery: that unit and epoch are not the recorded ones'):
        cloud_recovery.main()
    assert capsys.readouterr().out == ''
    assert footprint(cluster, state) == before


def test_a_wake_after_the_loss_leaves_the_preflight_open(cluster, vanished):
    state, unit, manifest = vanished
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        host.execute('send', 'chat', '2', 'waits')
        assert 'registered cloud volume missing' in blocked(host)['error']
    finally:
        host.close()
    before = footprint(cluster, state)
    result = cloud_restore.verify_restore(state, 'heron', unit, 1)
    assert (result['waiting'], result['manifest']) == (1, manifest)
    assert footprint(cluster, state) == before and cluster.posts == []
    assert host_state(state)[0] == [('heron', None)] and not (state / 'units/heron.boot').exists()


@pytest.mark.parametrize('statement,reason', [
    ("UPDATE bots SET boot='stale'", 'did not end'), ('UPDATE bots SET deleting=1', 'being deleted'),
    ('UPDATE generations SET issued=issued+1', 'last boot is epoch 2'),
    ('UPDATE generations SET issued=2,confirmed=2', 'last boot is epoch 2'),
    ("UPDATE generations SET unit='b2'", 'boots belong to another registration'),
    ("UPDATE snapshots SET unit='b2'", 'snapshot belongs to another registration'),
    ('DELETE FROM generations', 'malformed'), ("UPDATE generations SET issued='one'", 'malformed'),
    ('UPDATE snapshots SET manifest=NULL', 'malformed'), ('UPDATE snapshots SET manifest=5', 'missing or is not the recorded one'),
    ("UPDATE snapshots SET manifest='{'", 'Expecting'), ('UPDATE snapshots SET epoch=NULL', 'no snapshot is recorded'),
    ('DELETE FROM snapshots', 'no snapshot is recorded'), ('DELETE FROM cloud_units', 'does not belong to a cloud host'),
    ('UPDATE cloud_units SET volume=NULL', 'no recorded volume'), ("UPDATE cloud_units SET volume='../pods'", 'no recorded volume'),
    ("UPDATE cloud_units SET target='[]'", 'cloud target differs'), ("UPDATE snapshots SET bucket='other'", 'cloud target differs'),
    ("UPDATE snapshots SET endpoint='https://s3.example.com'", 'cloud target differs'),
    ('UPDATE bots SET tail=tail+1', 'queue is not intact'), ('UPDATE mail SET seq=7', 'do not match the queue'),
    ('UPDATE mail SET reply=NULL', 'do not match the queue'), ('UPDATE snapshots SET tail=0', 'worked on messages after'),
    ("INSERT INTO mail(bot,seq,source,event_id,text) VALUES('heron',9,'im','9','late')", 'do not match the queue'),
    ("UPDATE bots SET account='alice'", 'other mode'),
])
def test_a_preflight_refuses_a_ledger_that_the_snapshot_does_not_cover(cluster, vanished, statement, reason):
    state, unit, _manifest = vanished
    edit(state, statement)
    assert_refused(cluster, state, unit, reason)


def test_a_preflight_checks_the_operator_input_the_owner_and_the_lock(cluster, vanished):
    state, unit, manifest = vanished
    assert_refused(cluster, state, 'b2' * 16, 'not the recorded ones')
    assert_refused(cluster, state, unit, 'not the recorded ones', epoch=2)
    assert_refused(cluster, state, unit, 'other mode', owner_mode=True)
    host = Host(state, 'kubernetes', pump=RehearsedPump)
    try:
        with pytest.raises(SnapshotRefused, match='the host is running'):
            cloud_restore.verify_restore(state, 'heron', unit, 1)
    finally:
        host.close()
    edit(state, "UPDATE bots SET account='alice'")
    assert_refused(cluster, state, unit, 'not enrolled', owner_mode=True)
    edit(state, "INSERT INTO owners VALUES('alice','/token')")
    assert cloud_restore.verify_restore(state, 'heron', unit, 1, owner_mode=True)['manifest'] == manifest


@pytest.mark.parametrize('case,reason', [
    ('claim', 'persistentvolumeclaims'), ('volume', 'still has the volumes'), ('renamed volume', 'pv-orphan'),
    ('attachment', 'still attached'), ('pod', 'pods'), ('secret', 'secrets'), ('foreign claim', 'refusing foreign'),
    ('malformed pod', 'malformed'), ('malformed attachment', 'malformed'), ('unnamed attachment', 'malformed'),
    ('partial volumes', 'incomplete'), ('denied volumes', '403'), ('denied attachments', '403'), ('namespace', 'cloud target differs'),
])
def test_a_preflight_refuses_what_is_left_or_unclear_in_the_cluster(cluster, vanished, case, reason):
    state, unit, _manifest = vanished
    base, name = '/api/v1/namespaces/sandbox', 'bot-' + unit
    resource = {'metadata': {'name': name, 'uid': 'one', 'resourceVersion': '1', 'labels': {'deerflow.io/unit': unit}}, 'spec': {}}
    owner = {'claimRef': {'namespace': 'sandbox', 'name': name}}
    match case:
        case 'claim' | 'foreign claim' | 'pod' | 'malformed pod' | 'secret':
            if case == 'foreign claim':
                resource['metadata']['labels']['deerflow.io/unit'] = 'b2' * 16
            if case == 'malformed pod':
                resource['spec'] = None
            kind = {'claim': 'persistentvolumeclaims', 'pod': 'pods', 'secret': 'secrets'}[case.split()[-1]]
            cluster.resources[f'{base}/{kind}/{name}'] = resource
        case 'volume':
            cluster.resources[f'{VOLUMES}/pv-{name}'] = {'metadata': {'name': 'pv-' + name}, 'spec': {}}
        case 'renamed volume':
            cluster.resources[f'{VOLUMES}/pv-orphan'] = {'metadata': {'name': 'pv-orphan'}, 'spec': owner}
        case 'attachment' | 'malformed attachment' | 'unnamed attachment':
            source = {'attachment': {'persistentVolumeName': 'pv-' + name}, 'malformed attachment': None, 'unnamed attachment': {}}[case]
            cluster.resources[ATTACHMENTS + '/one'] = {'spec': {'nodeName': 'node-a', 'source': source}}
        case 'partial volumes':
            cluster.resources[VOLUMES] = {'metadata': {'continue': 'next'}, 'items': []}
        case 'denied volumes' | 'denied attachments':
            cluster.forbidden = {VOLUMES if case == 'denied volumes' else ATTACHMENTS}
        case 'namespace':
            cluster.resources[base]['metadata']['uid'] = 'another'
    assert_refused(cluster, state, unit, reason)


INLINE_CSI = {'csi': {'driver': 'disk.csi.example.com', 'volumeHandle': 'projects/one/disks/two'}}


def lost_unit(*answers):
    unit = Mock(volume='pv-heron')
    unit.cluster.listing.side_effect = answers
    unit.attachments.side_effect = AssertionError('the attachments were listed again')
    return unit


def test_each_check_validates_and_decides_from_one_listing_of_attachments():
    attached = [{'spec': {'source': {'persistentVolumeName': 'pv-heron'}, 'nodeName': 'node-a'}}]
    unnamed = [{'spec': {'source': {}}}]
    unit = lost_unit(attached, unnamed, [])
    assert cloud_restore.attached_nodes(unit) == ['node-a']
    unit.cluster.listing.assert_called_once_with(ATTACHMENTS)
    with pytest.raises(RuntimeError, match='malformed volume attachment'):
        cloud_restore.attached_nodes(unit)
    assert cloud_restore.attached_nodes(unit) == [] and unit.cluster.listing.call_count == 3


@pytest.mark.parametrize('spec', [
    None, [], {}, *({'nodeName': 'node-a', 'source': source} for source in (
        None, [], {}, {'unknown': 'pv-heron'}, {'persistentVolumeName': 'pv-other', 'unknown': 'pv-heron'},
        {'persistentVolumeName': None}, {'persistentVolumeName': ''}, {'persistentVolumeName': 7},
        {'persistentVolumeName': ['pv-heron']}, {'persistentVolumeName': '../pv-heron'},
        {'persistentVolumeName': 'pv-heron', 'inlineVolumeSpec': INLINE_CSI},
        {'persistentVolumeName': 'pv-other', 'inlineVolumeSpec': INLINE_CSI},
        {'persistentVolumeName': None, 'inlineVolumeSpec': INLINE_CSI},
        {'persistentVolumeName': 'pv-other', 'inlineVolumeSpec': None},
        {'inlineVolumeSpec': None}, {'inlineVolumeSpec': 'pv-heron'}, {'inlineVolumeSpec': {}},
        {'inlineVolumeSpec': {'csi': None}}, {'inlineVolumeSpec': {'csi': {'driver': 'disk.csi.example.com'}}},
        {'inlineVolumeSpec': {'csi': {'driver': '', 'volumeHandle': 'two'}}},
        {'inlineVolumeSpec': {'csi': {'driver': 'disk.csi.example.com', 'volumeHandle': ''}}},
    )),
    {'source': {'persistentVolumeName': 'pv-heron'}},
    *({'source': {'persistentVolumeName': 'pv-heron'}, 'nodeName': node} for node in (None, '', 7, ['node-a'], '../node-a')),
])
def test_an_unclear_attachment_is_no_evidence_of_a_detached_volume(spec):
    unrelated = {'spec': {'source': {'persistentVolumeName': 'pv-other'}, 'nodeName': 'node-b'}}
    with pytest.raises(RuntimeError, match='malformed'):
        cloud_restore.attached_nodes(lost_unit([unrelated, {'spec': spec}]))


def test_a_preflight_tolerates_attachments_of_other_volumes(cluster, vanished):
    state, unit, manifest = vanished
    for name, source in {'inline': {'inlineVolumeSpec': INLINE_CSI}, 'other': {'persistentVolumeName': 'pv-other'}}.items():
        cluster.resources[f'{ATTACHMENTS}/{name}'] = {'spec': {'nodeName': 'node-a', 'source': source}}
    assert cloud_restore.verify_restore(state, 'heron', unit, 1)['manifest'] == manifest


@pytest.mark.parametrize('position', [0, 1])
def test_a_preflight_refuses_when_the_next_listing_would_hide_the_attachment(cluster, vanished, monkeypatch, position):
    state, unit, _manifest = vanished
    attached = [{'spec': {'nodeName': 'node-a', 'source': {'persistentVolumeName': 'pv-bot-' + unit}}}]
    answers = [[], []]
    answers.insert(position, attached)
    listing, check, events = cloud.Cluster.listing, cloud_restore.check_archive, []

    def changing(api, path):
        if path != ATTACHMENTS:
            return listing(api, path)
        events.append('attachments')
        return answers.pop(0)

    def checked(*arguments):
        events.append('download')
        check(*arguments)

    monkeypatch.setattr(cloud.Cluster, 'listing', changing)
    monkeypatch.setattr(cloud_restore, 'check_archive', checked)
    assert_refused(cluster, state, unit, 'still attached')
    assert events == ['attachments', 'download', 'attachments'][:1 + 2 * position]


@pytest.mark.parametrize('changes,reason', [
    ({}, 'still recorded'), ({'requested': True}, 'still recorded'),
    ({'requested': True, 'pod': 'one', 'stopped': NEVER_SCHEDULED}, 'still recorded'),
    ({'volume': 'pv-other'}, 'another volume'), ({'node': 'node-a'}, 'contradicts itself'), (None, 'unreadable'),
])
def test_a_preflight_refuses_and_keeps_every_boot_record(cluster, vanished, changes, reason):
    state, unit, _manifest = vanished
    record = {'unit': unit, 'boot': 'one', 'volume': 'pv-bot-' + unit, 'requested': False, 'pod': None, 'node': None, 'stopped': None}
    (state / 'units/heron.boot').write_text('{' if changes is None else json.dumps(record | changes))
    assert_refused(cluster, state, unit, reason)


@pytest.mark.parametrize('case,reason', [('login', 'no usable login'), ('scratch', 'not a directory'), ('units', 'units is missing')])
def test_a_preflight_needs_the_host_files_of_the_unit(cluster, vanished, tmp_path, case, reason):
    state, unit, _manifest = vanished
    if case == 'login':
        (state / 'units/heron.login').unlink()
    elif case == 'scratch':
        (state / 'units/heron.snapshot').symlink_to(tmp_path)
    else:
        (state / 'units').rename(tmp_path / 'aside')
    assert_refused(cluster, state, unit, reason)


def republish(state, unit, manifest, content):
    """Store other bytes with a manifest that fits them, in the bucket and in the ledger."""
    changed = {**manifest, 'size': len(content), 'sha256': hashlib.sha256(content).hexdigest()}
    storage = Snapshots(BUCKET, f'bots/{unit}/')
    storage.client.put_object(Bucket=BUCKET, Key=storage._payload_key(changed), Body=content)
    storage.client.put_object(Bucket=BUCKET, Key=f'{storage.prefix}epochs/1/MANIFEST',
                              Body=json.dumps(changed, sort_keys=True, separators=(',', ':')).encode())
    edit(state, f"UPDATE snapshots SET manifest='{json.dumps(changed)}'")


@pytest.mark.parametrize('case,reason', [
    ('no manifest', 'missing or is not the recorded one'), ('other manifest', 'missing or is not the recorded one'),
    ('malformed manifest', 'invalid snapshot manifest'), ('later epoch', 'later epochs, such as 4'), ('foreign object', 'unexpected object'),
    ('no bucket', 'cannot read the snapshot manifest'), ('no payload', 'cannot read the snapshot payload'),
    ('damaged payload', 'does not match its size and SHA-256'), ('no archive', 'invalid unit archive'),
    ('other archived epoch', 'names another unit or epoch'), ('damaged database', 'restored database cannot be read'),
])
def test_a_preflight_refuses_storage_that_would_not_restore(cluster, vanished, case, reason):
    state, unit, manifest = vanished
    storage = Snapshots(BUCKET, f'bots/{unit}/')
    client, marker, payload = storage.client, f'{storage.prefix}epochs/1/MANIFEST', storage._payload_key(manifest)
    content = client.get_object(Bucket=BUCKET, Key=payload)['Body'].read()
    match case:
        case 'no manifest':
            client.delete_object(Bucket=BUCKET, Key=marker)
        case 'other manifest':
            other = {**manifest, 'payload': 'd' * 32}
            client.put_object(Bucket=BUCKET, Key=marker, Body=json.dumps(other, sort_keys=True, separators=(',', ':')).encode())
        case 'malformed manifest':
            client.put_object(Bucket=BUCKET, Key=marker, Body=b'{}')
        case 'later epoch' | 'foreign object':
            client.put_object(Bucket=BUCKET, Key=storage.prefix + ('epochs/4/payload-one' if case == 'later epoch' else 'notes'), Body=b'one')
        case 'no bucket':
            for key in (marker, payload):
                client.delete_object(Bucket=BUCKET, Key=key)
            client.delete_bucket(Bucket=BUCKET)
            with pytest.raises(RuntimeError, match=reason):
                cloud_restore.verify_restore(state, 'heron', unit, 1)
            return
        case 'no payload':
            client.delete_object(Bucket=BUCKET, Key=payload)
        case 'damaged payload':
            client.put_object(Bucket=BUCKET, Key=payload, Body=content[:-1] + b'x')
        case 'no archive':
            republish(state, unit, manifest, b'not an archive' * 100)
        case 'other archived epoch':
            republish(state, unit, manifest, content.replace(b'"epoch":1', b'"epoch":2'))
        case 'damaged database':
            republish(state, unit, manifest, content.replace(b'SQLite format 3', b'SQLite format 9'))
    assert_refused(cluster, state, unit, reason)


@pytest.mark.parametrize('change,reason', [('claim', 'persistentvolumeclaims'), ('later epoch', 'later epochs')])
def test_a_preflight_repeats_its_checks_after_the_download(cluster, vanished, monkeypatch, change, reason):
    state, unit, _manifest = vanished
    check = cloud_restore.check_archive

    def late(*arguments):
        check(*arguments)
        if change == 'claim':
            cluster.resources[f'/api/v1/namespaces/sandbox/persistentvolumeclaims/bot-{unit}'] = {
                'metadata': {'uid': 'one', 'resourceVersion': '1', 'labels': {'deerflow.io/unit': unit}}, 'spec': {}}
        else:
            storage = Snapshots(BUCKET, f'bots/{unit}/')
            storage.client.put_object(Bucket=BUCKET, Key=storage.prefix + 'epochs/4/payload-one', Body=b'one')

    monkeypatch.setattr(cloud_restore, 'check_archive', late)
    with pytest.raises(SnapshotRefused, match=reason):
        cloud_restore.verify_restore(state, 'heron', unit, 1)
    assert cluster.posts == cluster.patches == [] and not (state / 'units/heron.snapshot').exists()


@pytest.mark.parametrize('ending', [SystemExit(143), KeyboardInterrupt()])
def test_an_interrupted_preflight_leaves_no_private_copy(cluster, vanished, monkeypatch, ending):
    state, unit, _manifest = vanished
    before, scratch, seen = footprint(cluster, state), state / 'units/heron.snapshot', []

    def interrupted(archive, *arguments):
        seen.extend((scratch.stat().st_mode & 0o777, archive.parent.stat().st_mode & 0o777, archive.stat().st_mode & 0o777))
        raise ending

    monkeypatch.setattr(cloud_restore, 'check_archive', interrupted)
    with pytest.raises(type(ending)):
        cloud_restore.verify_restore(state, 'heron', unit, 1)
    assert seen == [0o700, 0o700, 0o600] and footprint(cluster, state) == before


@pytest.fixture
def lost(cluster, slept, vanished):
    """The same loss, on a cluster that gives every later object an identity of its own."""
    cluster.renewed = True
    return *vanished, slept[2]


def reinstate(state, unit, epoch=1, lost_volume=None, **options):
    confirmed = {'writer_fenced': True, 'ledger_current': True, **options}
    return cloud_replace.restore(state, 'heron', unit, epoch, lost_volume or 'pv-bot-' + unit, **confirmed)


def ledger(state, query):
    with closing(sqlite3.connect(state / 'control.db')) as connection:
        return connection.execute(query).fetchall()


def registered(state):
    (volume,), = ledger(state, 'SELECT volume FROM cloud_units')
    return volume


def record(state):
    found = cloud_restore.open_restore(state, 'heron')
    return found and {key: found[key] for key in ('claim', 'volume', 'volume_uid')}


def remove_claim(cluster):
    """What the operator and the CSI driver do with a failed restore."""
    for path in [path for path in cluster.resources if path.startswith(VOLUMES + '/') or '/persistentvolumeclaims/' in path]:
        cluster.resources.pop(path)


def command(monkeypatch, state, *arguments):
    monkeypatch.setattr(cloud_recovery.signal, 'signal', Mock())
    monkeypatch.setattr('sys.argv', ['cloud_recovery.py', '--root', str(state), *arguments])
    cloud_recovery.main()


def confirmed_restore(unit):
    return ('restore', 'heron', '--unit', unit, '--epoch', '1', '--lost-volume', 'pv-bot-' + unit, '--writer-fenced', '--ledger-current')


def test_a_restore_registers_a_new_volume_and_the_next_wake_uses_it(cluster, lost, monkeypatch, capsys):
    state, unit, manifest, node = lost
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        host.execute('send', 'chat', '2', 'waits')
        blocked(host)
    finally:
        host.close()
    edit(state, 'DROP TABLE restores')
    before = ledger(state, 'SELECT * FROM bots'), ledger(state, 'SELECT * FROM generations'), ledger(state, 'SELECT * FROM snapshots')
    create_claim, create_pod, seen = cloud.KubernetesRuntime._create_claim, cloud.KubernetesRuntime._create_pod, []

    def locked(step):
        seen.append((step, record(state), registered(state)))
        for lock in ('.control.lock', 'units/heron.lock'):
            with pytest.raises(BlockingIOError):
                exclusive(state / lock)

    def claiming(runtime, metadata=None):
        locked('claim')
        return create_claim(runtime, metadata)

    def starting(runtime, *arguments):
        locked('pod')
        return create_pod(runtime, *arguments)

    with monkeypatch.context() as patch:
        patch.setattr(cloud.KubernetesRuntime, '_create_claim', claiming)
        patch.setattr(cloud.KubernetesRuntime, '_create_pod', starting)
        command(patch, state, *confirmed_restore(unit))
    output = capsys.readouterr().out
    result, old = json.loads(output), 'pv-bot-' + unit
    volume = result['volume']
    claim = cluster.resources[f'/api/v1/namespaces/sandbox/persistentvolumeclaims/bot-{unit}']
    assert volume != old and claim['metadata']['annotations'] == {cloud_replace.RESTORE: result['operation']}
    assert seen == [('claim', {'claim': None, 'volume': None, 'volume_uid': None}, old),
                    ('pod', {'claim': claim['metadata']['uid'], 'volume': volume, 'volume_uid': 'uid-' + volume}, old)]
    assert (result['restored'], result['epoch'], result['lost_volume'], result['manifest'], result['waiting']) == (True, 1, old, manifest, 1)
    assert registered(state) == volume and record(state) is None
    assert (ledger(state, 'SELECT * FROM bots'), ledger(state, 'SELECT * FROM generations'), ledger(state, 'SELECT * FROM snapshots')) == before
    assert [path.rsplit('/', 1)[1] for path in cluster.posts] == ['persistentvolumeclaims', 'secrets', 'pods']
    assert kinds(cluster) == {'persistentvolumeclaims', 'persistentvolumes'} and node.exits[-1] == 128 + signal.SIGTERM
    assert not (state / 'units/heron.boot').exists() and not (state / 'units/heron.snapshot').exists()
    token = json.loads(node.permit.read_text())['token']
    assert not any(value in output + (state / 'units/heron.log').read_text() for value in (token, *CREDENTIALS.values()))
    assert (node.volume / 'home/users/owner/memory.json').read_text() == '{"note": "cedar"}'
    with pytest.raises(SnapshotRefused, match='still has'):
        reinstate(state, unit, lost_volume=volume)

    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        until(lambda: host.store.receipt('heron', 2)['reply'])
        assert host.store.receipt('heron', 2)['attempt'] == 1 and host.pumps['heron'].runtime.volume == volume
        generation = host.store.issue_generation('heron')
        assert generation == {'unit': unit, 'issued': 2, 'confirmed': 1}
        source = importlib.util.spec_from_file_location('unit_launch', PLUGIN / 'launch.py')
        launch = importlib.util.module_from_spec(source)
        source.loader.exec_module(launch)
        assert launch.advance(node.volume, generation) == generation
        host.execute('delete', 'heron')
        until(lambda: not host.store.catalog())
    finally:
        host.close()
    assert kinds(cluster) == set() and stored() == []


class GatewayApi(Api):
    """What the host and its consumer ask of a Gateway. Every accepted Run has succeeded at once."""

    def end_headers(self):
        self.send_header('Set-Cookie', 'csrf_token=csrf; Path=/')
        super().end_headers()

    def refused(self):
        foreign = self.path.startswith('/api/bot-unit/') and self.headers['x-boot'] != self.server.pod.session
        if foreign:
            self.reply({}, 403)
        return foreign

    def do_GET(self):
        if self.refused():
            return
        pod = self.server.pod
        answers = {'/health/ready': {}, '/api/bot-unit/generation': pod.generations[-1],
                   '/api/bot-unit/sqlite': dict.fromkeys(('application', 'checkpointer', 'store', 'sync-0'), 'wal/full')}
        for event in pod.admitted:
            path, run_id = f'/api/threads/{event["thread"]}/runs/run-{event["seq"]}', f'run-{event["seq"]}'
            answers[path] = {'run_id': run_id, 'status': 'success'}
            answers[path + '/messages'] = {'data': [{'content': {'type': 'ai', 'content': 'cedar ' + event['text']}}]}
        self.reply(answers.get(self.path, {}), 200 if self.path in answers else 404)

    def do_POST(self):
        content = self.rfile.read(int(self.headers['Content-Length']))
        if self.refused():
            return
        if self.path == '/api/bot-unit/admit':
            event = json.loads(content)
            self.server.pod.admitted.append(event)
            return self.reply({'run_id': f'run-{event["seq"]}'})
        self.reply({}, 200 if self.path == '/api/v1/auth/login/local' else 404)


class GatewayPod:
    """The container of each Gateway Pod: it passes the real boot guard on the volume, then listens at the end of the port-forward."""

    def __init__(self, cluster, volume):
        self.cluster, self.volume = cluster, volume
        self.generations, self.admitted, self.session = [], [], None

    def forward(self, unit, log):
        secret = self.cluster.resources[f'{unit.base}/secrets/{unit.name}']['stringData']
        self.session = secret['BOT_SESSION']
        self.generations.append(advance(self.volume, json.loads(secret['BOOT_PERMIT'])))
        server = HTTPServer(('127.0.0.1', unit.forward_port), GatewayApi)
        server.pod = self
        threading.Thread(target=server.serve_forever, args=(.02,), daemon=True).start()

        def end():
            server.shutdown()
            server.server_close()

        return Mock(poll=Mock(return_value=None), wait=Mock(return_value=0), terminate=end)


@pytest.mark.parametrize('classic', ['owner mode'], indirect=True)
def test_a_restored_bot_of_a_revoked_owner_sleeps_until_the_owner_is_verified_again(cluster, lost, classic, tmp_path, monkeypatch, capsys):
    state, unit, _manifest, node = lost
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump, owner_gateway=classic.url)
    try:
        binding = host.ingress(['im-binding', 'heron', 'chat'])['registration_id']
        assert host.ingress(['im-send', 'heron', 'chat', binding, '2', 'waits'])['seq'] == 2
        assert 'registered cloud volume missing' in blocked(host)['error']
    finally:
        host.close()
    checks = len(classic.seen)
    command(monkeypatch, state, '--owner-mode', *confirmed_restore(unit))
    assert len(classic.seen) == checks
    result = json.loads(capsys.readouterr().out)
    volume = result['volume']
    assert result['waiting'] == 1 and registered(state) == volume != 'pv-bot-' + unit and record(state) is None

    gateway = GatewayPod(cluster, node.volume)
    monkeypatch.setattr(cloud.KubernetesRuntime, 'resume', ProcessRuntime.resume)
    monkeypatch.setattr(cloud.KubernetesRuntime, '_forward', lambda runtime, log: gateway.forward(runtime, log))
    queries = [f'SELECT * FROM {table}' for table in ('bots', 'generations', 'mail', 'cloud_units', 'snapshots')]
    before, left = [ledger(state, query) for query in queries], json.dumps(cluster.resources)
    marker = (node.volume / '.generation').read_text()
    classic.tokens.pop(fake_classic.token('alice'))
    cluster.posts.clear()
    checks = len(classic.seen)
    host = Host(state, 'kubernetes', idle=60, owner_gateway=classic.url)
    try:
        worker = host.pumps['heron']
        until(lambda: worker.held and len(classic.seen) >= checks + 8)
        assert worker.held == 'the Gateway answered 401' and worker.is_alive()
        assert (worker.phase, worker.error, worker.runtime.boots) == ('stopped', None, 0)
        assert cluster.posts == [] and json.dumps(cluster.resources) == left and not (state / 'units/heron.boot').exists()
        assert gateway.generations == gateway.admitted == [] and (node.volume / '.generation').read_text() == marker
        assert [ledger(state, query) for query in queries] == before
        assert host.store.generation('heron') == {'unit': unit, 'issued': 1, 'confirmed': 1}

        renewed = fake_classic.token('renewed')
        classic.tokens[renewed] = fake_classic.ALICE
        (tmp_path / 'alice.token').write_text(renewed)
        until(lambda: host.store.receipt('heron', 2)['reply'])
        receipt = host.store.receipt('heron', 2)
        assert (receipt['attempt'], receipt['run_id'], receipt['reply'], len(receipt['run_personas'])) == (1, 'run-2', 'cedar waits', 1)
        assert [(event['seq'], event['attempt'], event['text']) for event in gateway.admitted] == [(2, 1, 'waits')]
        assert host.store.generation('heron') == {'unit': unit, 'issued': 2, 'confirmed': 2}
        assert [path.rsplit('/', 1)[1] for path in cluster.posts] == ['secrets', 'pods'] and worker.runtime.boots == 1
        assert worker.runtime.volume == volume and worker.held is None
        attached, = [item for path, item in cluster.resources.items() if path.startswith(ATTACHMENTS + '/')]
        assert attached['spec']['source'] == {'persistentVolumeName': volume}
    finally:
        host.close()

    host = Host(state, 'kubernetes', idle=60, owner_gateway=classic.url)
    try:
        host.ingress(['im-send', 'heron', 'chat', binding, '3', 'later'])
        until(lambda: host.store.receipt('heron', 3)['reply'])
        assert [event['seq'] for event in gateway.admitted] == [2, 3]
        assert [generation['issued'] for generation in gateway.generations] == [2, 3]
    finally:
        host.close()


@pytest.mark.parametrize('options,reason', [
    ({'writer_fenced': False}, '--writer-fenced'), ({'ledger_current': False}, '--ledger-current'),
    ({'epoch': 2}, 'not the recorded ones'), ({'unit': 'b2' * 16, 'lost_volume': 'pv-other'}, 'not the recorded ones'),
    ({'lost_volume': 'pv-other'}, 'not the registered one'), ({'owner_mode': True}, 'other mode'),
])
def test_a_restore_needs_every_confirmation_and_the_exact_identity(cluster, lost, options, reason):
    state, unit, _manifest, _node = lost
    before = footprint(cluster, state)
    with pytest.raises(SnapshotRefused, match=reason):
        reinstate(state, **{'unit': unit, **options})
    assert footprint(cluster, state) == before


def test_a_restore_repeats_the_whole_preflight_before_the_first_change(cluster, lost, monkeypatch):
    state, unit, _manifest, _node = lost
    check = cloud_restore.check_archive

    def late(*arguments):
        check(*arguments)
        cluster.resources[ATTACHMENTS + '/one'] = {'spec': {'nodeName': 'node-a', 'source': {'persistentVolumeName': 'pv-bot-' + unit}}}

    monkeypatch.setattr(cloud_restore, 'check_archive', late)
    with pytest.raises(SnapshotRefused, match='still attached'):
        reinstate(state, unit)
    assert cluster.posts == [] and record(state) is None


class Killed(BaseException):
    pass


def operator():
    """`cloud_recovery.py` in a process of its own, with a copy of the bucket. It stops for good before its last commit."""
    import kubernetes
    import moto

    bucket, port, *arguments = sys.argv[1:]
    signal.alarm(60)
    change = cloud_replace.change_one

    def stop_before_commit(connection, statement, values):
        change(connection, statement, values)
        if 'cloud_units' in statement:
            (volume,), = connection.execute('SELECT volume FROM cloud_units')
            print(json.dumps([volume, connection.execute('SELECT * FROM restores').fetchall()]), flush=True)
            signal.pause()

    def forward(runtime, log):
        runtime.forward_port = runtime.cluster.request('/port-forward/' + runtime.name)['port']
        return Mock(poll=Mock(return_value=None))

    kubernetes.config.new_client_from_config = lambda context: loopback_client(port)
    cloud.KubernetesRuntime._forward = forward
    cloud_replace.change_one = stop_before_commit
    with moto.mock_aws():
        client = Snapshots(BUCKET, 'bots/').client
        client.create_bucket(Bucket=BUCKET)
        for path in Path(bucket).rglob('*'):
            if path.is_file():
                client.put_object(Bucket=BUCKET, Key=str(path.relative_to(bucket)), Body=path.read_bytes())
        sys.argv = ['cloud_recovery.py', *arguments]
        cloud_recovery.main()


def kill_before_commit(cluster, state, unit):
    """SIGKILL the operator command while its last transaction holds every change and is not committed."""
    bucket, client = state.parent / 'bucket', Snapshots(BUCKET, 'bots/').client
    for item in client.list_objects_v2(Bucket=BUCKET)['Contents']:
        path = bucket / item['Key']
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(client.get_object(Bucket=BUCKET, Key=item['Key'])['Body'].read())
    queries = [f'SELECT * FROM {table}' for table in ('bots', 'generations', 'mail', 'cloud_units', 'snapshots')]
    before = [ledger(state, query) for query in queries]
    settings = {name: value for name, value in os.environ.items()
                if name.startswith('BOT_KUBE_') or name in ('PATH', 'BOT_SNAPSHOT_BUCKET', 'AWS_DEFAULT_REGION', *CREDENTIALS)}
    program = 'import sys; sys.path[:0] = [sys.argv.pop(1), sys.argv.pop(1)]; import test_cloud; test_cloud.operator()'
    with subprocess.Popen([sys.executable, '-I', '-c', program, str(ROOT), str(ROOT / 'tests'), str(bucket), str(cluster.server_port),
                           '--root', str(state), *confirmed_restore(unit)],
                          env={**settings, 'HOME': str(state.parent)}, stdout=subprocess.PIPE, text=True) as child:
        try:
            uncommitted, records = json.loads(child.stdout.readline())
            assert records == [] and uncommitted == record(state)['volume'] != registered(state)
            for lock in ('.control.lock', 'units/heron.lock'):
                with pytest.raises(BlockingIOError):
                    exclusive(state / lock)
        finally:
            child.kill()
    assert child.returncode == -signal.SIGKILL
    assert [ledger(state, query) for query in queries] == before and record(state)['volume'] == uncommitted
    assert 'pods' not in kinds(cluster) and not (state / 'units/heron.boot').exists()


def interrupt(cluster, state, unit, monkeypatch, step):
    """End a restore at one step, as `kill -9` would: no Pod is stopped afterwards."""
    if step == 'killed before the commit':
        return kill_before_commit(cluster, state, unit)
    dies = Mock(side_effect=Killed)
    with monkeypatch.context() as patch:
        match step:
            case 'before the claim':
                patch.setattr(cloud.KubernetesRuntime, '_create_claim', dies)
            case 'claim without an answer':
                cluster.unanswered = {'PersistentVolumeClaim'}
            case 'claim without a volume':
                patch.setattr(cloud_replace.Replacement, '_bound', dies)
            case 'before the pod':
                patch.setattr(cloud_replace.Replacement, 'fill', dies)
            case 'pod without an answer':
                cluster.unanswered = {'Pod'}
                patch.setattr(cloud.KubernetesRuntime, '_evict', dies)
            case 'transfer':
                patch.setattr(cloud_replace.Delivery, '_send', dies)
                patch.setattr(cloud.KubernetesRuntime, '_evict', dies)
            case 'restored':
                patch.setattr(cloud.KubernetesRuntime, '_evict', dies)
            case 'stopped':
                patch.setattr(cloud_replace.Replacement, 'register', dies)
            case 'inside the commit':
                change = cloud_replace.change_one

                def last(connection, statement, values):
                    change(connection, statement, values)
                    if 'cloud_units' in statement:
                        raise Killed

                patch.setattr(cloud_replace, 'change_one', last)
        with pytest.raises((Killed, WriterFence)):
            reinstate(state, unit)
    cluster.unanswered = set()


STEPS = ('before the claim', 'claim without an answer', 'claim without a volume', 'before the pod', 'pod without an answer',
         'transfer', 'restored', 'stopped', 'inside the commit', 'killed before the commit')


@pytest.mark.parametrize('step', STEPS)
def test_an_interrupted_restore_blocks_everything_until_it_is_discarded(cluster, lost, monkeypatch, capsys, step):
    state, unit, _manifest, node = lost
    interrupt(cluster, state, unit, monkeypatch, step)
    assert 'If the restore fails' in capsys.readouterr().err or step in ('claim without an answer', 'killed before the commit')
    pending, old = cloud_restore.open_restore(state, 'heron'), 'pv-bot-' + unit
    assert registered(state) == old and pending['lost_volume'] == old
    assert bool(pending['claim']) is (step not in STEPS[:2]) and bool(pending['volume']) is (step not in STEPS[:3])
    left = json.dumps(cluster.resources)
    cluster.posts.clear()
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        host.execute('send', 'chat', '2', 'waits')
        assert f'restore {pending["operation"]} of the lost volume is unfinished' in blocked(host)['error']
        with pytest.raises(RuntimeError, match='unfinished'):
            host.store.issue_generation('heron')
    finally:
        host.close()
    for attempt in (lambda: reinstate(state, unit), lambda: take(state, unit), lambda: cloud_restore.verify_restore(state, 'heron', unit, 1)):
        with pytest.raises(RuntimeError, match='unfinished'):
            attempt()
    if step != 'before the claim':
        with pytest.raises(SnapshotRefused, match='the cluster still has'):
            cloud_replace.discard(state, 'heron', pending['operation'])
    assert json.dumps(cluster.resources) == left and cluster.posts == [] and registered(state) == old
    assert cloud_restore.open_restore(state, 'heron') == pending

    with cloud_recovery.stopped_host(state, 'heron') as runtime:
        seen = cloud_recovery.stop(runtime)
        assert seen['record'] is None and seen['restore']['operation'] == pending['operation']
    remove_claim(cluster)
    assert cloud_replace.discard(state, 'heron', pending['operation'])['discarded'] == pending['operation']
    result = reinstate(state, unit)
    assert result['waiting'] == 1 and registered(state) == result['volume'] != pending['volume']
    assert (node.volume / 'home/users/owner/memory.json').read_text() == '{"note": "cedar"}'


@pytest.mark.parametrize('step', ['claim without an answer', 'transfer'])
def test_a_delete_waits_for_the_discard_of_an_unfinished_restore(cluster, lost, monkeypatch, step):
    state, unit, _manifest, _node = lost
    interrupt(cluster, state, unit, monkeypatch, step)
    left, objects = json.dumps(cluster.resources), stored()
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        host.execute('delete', 'heron')
        until(lambda: 'delete incomplete' in (host.pumps['heron'].error or ''))
        assert 'unfinished' in host.pumps['heron'].error
        with pytest.raises(RuntimeError, match='unfinished'):
            host.store.finish_delete('heron')
    finally:
        host.close()
    assert json.dumps(cluster.resources) == left and stored() == objects
    with cloud_recovery.stopped_host(state, 'heron') as runtime:
        operation = cloud_recovery.stop(runtime)['restore']['operation']
    remove_claim(cluster)
    cloud_replace.discard(state, 'heron', operation)
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        until(lambda: not host.store.catalog())
    finally:
        host.close()
    assert stored() == [] and kinds(cluster) == set()


@pytest.mark.parametrize('status,fenced', [(403, False), (409, True)])
def test_only_a_definite_refusal_of_the_claim_leaves_no_record(cluster, lost, monkeypatch, status, fenced):
    state, unit, _manifest, _node = lost
    create_claim = cloud.KubernetesRuntime._create_claim
    if fenced:
        def twice(runtime, metadata=None):
            create_claim(runtime, metadata)
            return create_claim(runtime, metadata)
        monkeypatch.setattr(cloud.KubernetesRuntime, '_create_claim', twice)
    else:
        cluster.rejects = {'PersistentVolumeClaim'}
    with pytest.raises(RuntimeError, match=str(status)):
        reinstate(state, unit)
    assert bool(record(state)) is fenced and registered(state) == 'pv-bot-' + unit and 'pods' not in kinds(cluster)


@pytest.mark.parametrize('case,reason', [
    ('name', 'existed before'), ('uid', 'existed before'), ('disk', 'existed before'), ('lost name', 'existed before'),
    ('static', 'not provisioned'), ('second volume', 'not the only one'), ('shared', 'not ReadWriteOncePod'), ('driver', 'require attachment'),
    ('attached', 'attached before its first Pod'), ('handle', 'malformed CSI driver or handle'),
])
def test_a_restore_never_uses_a_volume_that_may_not_be_new(cluster, lost, monkeypatch, case, reason):
    state, unit, _manifest, _node = lost
    create_claim = cloud.KubernetesRuntime._create_claim
    old = {'metadata': {'name': 'pv-old', 'uid': 'uid-old'}, 'spec': {'csi': {'driver': 'test', 'volumeHandle': 'disk-old'}}}
    if case in ('name', 'uid', 'disk'):
        cluster.resources[VOLUMES + '/pv-old'] = old

    def bound_elsewhere(runtime, metadata=None):
        claim = create_claim(runtime, metadata)
        name = claim['spec']['volumeName']
        volume = cluster.resources[f'{VOLUMES}/{name}']
        match case:
            case 'name' | 'lost name':
                chosen = 'pv-old' if case == 'name' else runtime.volume
                volume['metadata']['name'] = chosen
                cluster.resources[f'{VOLUMES}/{chosen}'] = cluster.resources.pop(f'{VOLUMES}/{name}')
                path = f'{runtime.base}/persistentvolumeclaims/{runtime.name}'
                cluster.resources[path]['spec']['volumeName'] = chosen
            case 'uid':
                volume['metadata']['uid'] = 'uid-old'
            case 'disk':
                volume['spec']['csi']['volumeHandle'] = 'disk-old'
            case 'handle':
                volume['spec']['csi'].pop('volumeHandle')
            case 'static':
                volume['metadata']['annotations'] = {}
            case 'shared':
                volume['spec']['accessModes'] = ['ReadWriteOnce']
            case 'driver':
                cluster.resources[cloud_api.STORAGE_API + '/csidrivers/test']['spec']['attachRequired'] = False
            case 'second volume':
                cluster.resources[VOLUMES + '/pv-second'] = {'metadata': {'name': 'pv-second'}, 'spec': {'claimRef': volume['spec']['claimRef']}}
            case 'attached':
                cluster.resources[ATTACHMENTS + '/one'] = {'spec': {'nodeName': 'node-b', 'source': {'persistentVolumeName': name}}}
        return claim

    monkeypatch.setattr(cloud.KubernetesRuntime, '_create_claim', bound_elsewhere)
    with pytest.raises(WriterFence, match=reason):
        reinstate(state, unit)
    assert [path.rsplit('/', 1)[1] for path in cluster.posts] == ['persistentvolumeclaims']
    assert record(state) and registered(state) == 'pv-bot-' + unit


@pytest.mark.parametrize('case,reason', [
    ('claim uid', 'gone or was replaced'), ('claim annotation', 'gone or was replaced'), ('no claim', 'gone or was replaced'),
    ('volume uid', 'volume of the restore was replaced'), ('claim released', 'exclusive claim unavailable'),
    ('lost volume', 'lost volume is back'), ('lost attachment', 'unconfirmed'), ('new attachment', 'unconfirmed'),
    ('unclear attachment', 'malformed volume attachment'), ('pod', 'Pod or Secret'), ('boot', 'still recorded'),
    ('namespace', 'namespace replaced'), ('manifest', 'not the recorded one'), ('later epoch', 'later epochs'), ('login', 'no usable login'),
    ('mail', 'ledger entry of the Bot changed'), ('generation', 'ledger entry of the Bot changed'), ('deleting', 'ledger entry of the Bot changed'),
    ('registration', 'ledger entry of the Bot changed'), ('record', 'record of the restore'),
])
def test_a_restore_checks_all_evidence_again_before_it_registers(cluster, lost, monkeypatch, case, reason):
    state, unit, _manifest, _node = lost
    register_volume = cloud_replace.Replacement.register
    base, name = '/api/v1/namespaces/sandbox', 'bot-' + unit

    def changed(replacement):
        assert (state / 'units/heron.boot').exists() is False and 'pods' not in kinds(cluster)
        claim = cluster.resources[f'{base}/persistentvolumeclaims/{name}']
        resource = {'metadata': {'name': name, 'uid': 'one', 'resourceVersion': '1', 'labels': {'deerflow.io/unit': unit}}, 'spec': {}}
        attached = {'lost attachment': {'persistentVolumeName': replacement.unit.volume}, 'unclear attachment': {},
                    'new attachment': {'persistentVolumeName': replacement.volume}}
        statement = {'mail': 'UPDATE bots SET tail=tail+1', 'generation': 'UPDATE generations SET issued=issued+1',
                     'deleting': 'UPDATE bots SET deleting=1', 'registration': "UPDATE cloud_units SET volume='pv-other'",
                     'record': "UPDATE restores SET volume_uid='other'"}.get(case)
        if statement:
            edit(state, statement)
        match case:
            case 'claim uid':
                claim['metadata']['uid'] = 'other'
            case 'claim annotation':
                claim['metadata']['annotations'] = {}
            case 'claim released':
                claim['metadata']['deletionTimestamp'] = 'now'
            case 'no claim':
                cluster.resources.pop(f'{base}/persistentvolumeclaims/{name}')
            case 'volume uid':
                cluster.resources[f'{VOLUMES}/{replacement.volume}']['metadata']['uid'] = 'other'
            case 'lost volume':
                cluster.resources[f'{VOLUMES}/{replacement.unit.volume}'] = {'metadata': {'name': replacement.unit.volume}, 'spec': {}}
            case 'lost attachment' | 'new attachment' | 'unclear attachment':
                cluster.resources[ATTACHMENTS + '/one'] = {'spec': {'nodeName': 'node-b', 'source': attached[case]}}
            case 'pod':
                cluster.resources[f'{base}/pods/{name}'] = resource
                replacement.unit.pod_uid = None
            case 'boot':
                replacement.unit.journal.open()
            case 'namespace':
                cluster.resources[base]['metadata']['uid'] = 'another'
            case 'manifest' | 'later epoch':
                storage = replacement.unit.snapshots
                if case == 'manifest':
                    storage.client.delete_object(Bucket=BUCKET, Key=storage.prefix + 'epochs/1/MANIFEST')
                else:
                    storage.client.put_object(Bucket=BUCKET, Key=storage.prefix + 'epochs/4/payload-one', Body=b'one')
            case 'login':
                (state / 'units/heron.login').unlink()
        register_volume(replacement)

    monkeypatch.setattr(cloud_replace.Replacement, 'register', changed)
    with pytest.raises(WriterFence, match=reason):
        reinstate(state, unit)
    assert record(state) and registered(state) == ('pv-other' if case == 'registration' else 'pv-bot-' + unit)


@pytest.mark.parametrize('volume', [
    {'metadata': {'name': 'pv-old'}, 'spec': {}}, {'metadata': {'name': 'pv-old', 'uid': ['one']}, 'spec': {}},
    *({'metadata': {'name': 'pv-old', 'uid': 'one'}, 'spec': {'csi': source}} for source in (
        None, [], {'driver': 'test'}, {'driver': 'test', 'volumeHandle': ['one']}, {'driver': {}, 'volumeHandle': 'one'})),
])
def test_an_unclear_volume_ends_the_restore_before_its_record(cluster, lost, volume):
    state, unit, _manifest, _node = lost
    cluster.resources[VOLUMES + '/pv-old'] = volume
    with pytest.raises(RuntimeError, match='malformed'):
        reinstate(state, unit)
    assert cluster.posts == [] and record(state) is None


def test_the_bind_guard_refuses_another_volume_after_a_restore(cluster, lost):
    state, unit, _manifest, _node = lost
    volume = reinstate(state, unit)['volume']
    claim = cluster.resources[f'/api/v1/namespaces/sandbox/persistentvolumeclaims/bot-{unit}']
    other = json.loads(json.dumps(cluster.resources[f'{VOLUMES}/{volume}']))
    other['metadata'].update(name='pv-other', uid='uid-other')
    cluster.resources[VOLUMES + '/pv-other'] = other
    claim['spec']['volumeName'] = 'pv-other'
    cluster.posts.clear()
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        host.execute('send', 'chat', '2', 'waits')
        assert 'cloud volume identity changed' in blocked(host)['error']
    finally:
        host.close()
    assert cluster.posts == [] and registered(state) == volume


def test_a_claim_that_was_replaced_before_the_pod_gets_no_archive(cluster, lost, monkeypatch):
    state, unit, _manifest, node = lost
    create_pod = cloud.KubernetesRuntime._create_pod

    def replaced(runtime, *arguments):
        cluster.resources[f'{runtime.base}/persistentvolumeclaims/{runtime.name}']['metadata']['uid'] = 'other'
        return create_pod(runtime, *arguments)

    monkeypatch.setattr(cloud.KubernetesRuntime, '_create_pod', replaced)
    with pytest.raises(WriterFence, match='gone or was replaced'):
        reinstate(state, unit)
    assert not node.exits[1:] and node.volume.name == 'volume' and not node.spare.exists()
    assert 'pods' not in kinds(cluster) and record(state) and registered(state) == 'pv-bot-' + unit


def test_a_silent_node_keeps_both_fences_and_release_sees_the_new_volume(cluster, lost):
    state, unit, _manifest, node = lost
    cluster.kubelet = False
    with pytest.raises(WriterFence, match='new volume was not registered.*unfinished'):
        reinstate(state, unit)
    pending = cloud_restore.open_restore(state, 'heron')
    boot = json.loads((state / 'units/heron.boot').read_text())
    assert boot['requested'] and boot['stopped'] is None and boot['volume'] == registered(state) == 'pv-bot-' + unit
    with cloud_recovery.stopped_host(state, 'heron') as runtime:
        assert cloud_recovery.inspect(runtime)['attached'] == ['node-a']
        with pytest.raises(WriterFence, match='still attached'):
            cloud_recovery.release(runtime, boot['boot'], 'node-a', True)
        node.end()
        detach(cluster, cluster.resources[pod_path(runtime)])
        cluster.forced = True
        assert cloud_recovery.release(runtime, boot['boot'], 'node-a', True)['restore']['volume'] == pending['volume']
    with pytest.raises(SnapshotRefused, match='still has'):
        cloud_replace.discard(state, 'heron', pending['operation'])
    assert record(state) and registered(state) == 'pv-bot-' + unit


@pytest.mark.parametrize('damaged', [1, 3])
def test_a_restore_repeats_a_damaged_upload_within_its_bound(cluster, lost, monkeypatch, damaged):
    state, unit, _manifest, node = lost
    send, sizes = cloud_replace.Delivery._send, []

    def unreliable(delivery, archive, size):
        sizes.append(size)
        if len(sizes) <= damaged:
            broken = archive.with_name('broken')
            broken.write_bytes(bytes(size))
            archive = broken
        send(delivery, archive, size)

    monkeypatch.setattr(cloud_replace.Delivery, '_send', unreliable)
    if damaged == 1:
        assert reinstate(state, unit)['restored'] and len(sizes) == 2
        return
    with pytest.raises(WriterFence, match='did not arrive intact in 3 transfers'):
        reinstate(state, unit)
    assert len(sizes) == 3 and [path.name for path in node.volume.iterdir()] == ['lost+found']
    assert registered(state) == 'pv-bot-' + unit and record(state) and 'pods' not in kinds(cluster)


def test_the_status_decides_when_the_answer_to_an_upload_is_lost(cluster, lost, monkeypatch):
    state, unit, _manifest, _node = lost
    send, sent = cloud_replace.Delivery._send, []

    def unanswered(delivery, archive, size):
        sent.append(size)
        send(delivery, archive, size)
        delivery.child.poll.return_value = 1
        delivery.client.put = Mock(side_effect=httpx.ReadError('lost'))
        send(delivery, archive, size)

    monkeypatch.setattr(cloud_replace.Delivery, '_send', unanswered)
    assert reinstate(state, unit)['restored'] and len(sent) == 1


JOB = {'unit': 'a1' * 16, 'epoch': 1, 'size': 7, 'sha256': 'c3' * 32}


@pytest.mark.parametrize('reports,reason', [
    ([{'state': 'restored', **JOB}], 'unexpected answer'),
    *([[{'state': 'waiting', 'failures': 0}, {'state': 'restored', **JOB, **change}], 'unexpected answer'] for change in (
        {'epoch': 2}, {'epoch': True}, {'epoch': 1.0}, {'unit': 'b2' * 16}, {'size': 8}, {'sha256': 'd4' * 32}, {'extra': 1})),
    ([{'state': 'waiting', 'failures': 0}, {'state': 'restored'}], 'unexpected answer'),
    ([{'state': 'ready'}], 'unexpected answer'), ([['restored']], 'unexpected answer'),
    ([{'state': 'refused', 'error': 'the volume is not fresh'}], 'refused the restore.*not fresh'),
    ([{'state': 'waiting', 'failures': 0}, {'state': 'installing'}, {'state': 'restored', **JOB}], None),
])
def test_only_the_exact_restored_status_after_an_upload_counts(monkeypatch, reports, reason):
    monkeypatch.setattr(cloud_maintenance, 'POLL', 0)
    delivery = cloud_replace.Delivery(Mock(), 'token')
    delivery._url, delivery._send, delivery.client = Mock(), Mock(), Mock()
    delivery.client.get.side_effect = [Mock(is_success=True, json=Mock(return_value=report)) for report in reports]
    if reason:
        with pytest.raises(RuntimeError, match=reason):
            delivery.deliver(Path('archive'), JOB)
    else:
        delivery.deliver(Path('archive'), JOB)
        delivery._send.assert_called_once_with(Path('archive'), 7)


class IdleNodes:
    """A volume for each unit, with the real boot guard for its Gateway Pods and the real program for its maintenance Pods."""

    def __init__(self, cluster, root):
        self.cluster, self.root = cluster, root
        self.units, self.events, self.overlaps = {}, [], []
        self.drained, self.exit, self.before_stop, self.patience = 'drained', 0, lambda: None, 0
        cluster.end_containers = self.end

    def unit(self, runtime):
        if runtime.name not in self.units:
            root = self.root / runtime.name
            root.mkdir()
            node = MaintenanceNode(self.cluster, root)
            self.cluster.end_containers = self.end
            node.fill(runtime.unit, 1)
            (node.volume / '.generation').unlink()
            self.units[runtime.name] = node, GatewayPod(self.cluster, node.volume)
        return self.units[runtime.name]

    def forward(self, runtime, log):
        node, gateway = self.unit(runtime)
        secret = self.cluster.resources[f'{runtime.base}/secrets/{runtime.name}']['stringData']
        kind = 'maintenance' if 'JOB' in secret else 'gateway'
        self.events.append((runtime.root.name, kind))
        if kind == 'gateway' and node.process:
            self.overlaps.append(runtime.root.name)
        return (node if kind == 'maintenance' else gateway).forward(runtime, log)

    def drain(self, runtime):
        self.before_stop()
        return self.drained

    def end(self, pod):
        if pod['spec']['containers'][0]['name'] == 'maintenance' and pod['metadata']['name'] in self.units:
            return self.units[pod['metadata']['name']][0].end()
        return self.exit

    def maintained(self):
        return [bot for bot, kind in self.events if kind == 'maintenance']


@pytest.fixture
def publishing(cluster, monkeypatch):
    """The settings of a host with snapshots at idle and one publisher, whose real child process reaches S3 over loopback."""
    moto = pytest.importorskip('moto')
    monkeypatch.delenv('BOT_DEERFLOW_ROOT', raising=False)
    with moto.mock_aws():
        for key, value in {**CREDENTIALS, 'AWS_DEFAULT_REGION': 'us-east-1'}.items():
            monkeypatch.setenv(key, value)
        Snapshots(BUCKET, 'bots/').client.create_bucket(Bucket=BUCKET)
        bridge = Bridge()
        for key, value in {'ON_IDLE': '1', 'BUCKET': BUCKET, 'ENDPOINT': bridge.url, 'PUBLISHERS': '1'}.items():
            monkeypatch.setenv('BOT_SNAPSHOT_' + key, value)
        try:
            yield bridge
        finally:
            bridge.close()


@pytest.fixture
def idling(cluster, publishing, tmp_path, monkeypatch):
    """A host with snapshots at idle, whose Gateway conversation, drain and exit code are chosen by the test."""
    for name, value in {'bot_host.snapshots.retired.SETTLE': 0, 'bot_host.snapshots.retired.SWEEP_POLL': .02, 'bot_host.snapshots.retired.SWEEP_FIRST': .1,
                        'bot_host.snapshots.retired.SWEEP_LAST': .4, 'bot_host.owner.INTERVAL': .1, 'bot_host.edge.pump.HELD_RETRY': .05, 'bot_host.edge.pump.REVOKE_GRACE': .1}.items():
        monkeypatch.setattr(name, value)
    monkeypatch.setattr(cloud_maintenance, 'POLL', .02)
    wait_for, nodes = cloud_api.wait_for, IdleNodes(cluster, tmp_path / 'nodes')
    nodes.root.mkdir()
    monkeypatch.setattr(cloud_api, 'wait_for', lambda read: wait_for(read, timeout=nodes.patience))
    monkeypatch.setattr(cloud.KubernetesRuntime, '_forward', lambda runtime, log: nodes.forward(runtime, log))
    monkeypatch.setattr(cloud.KubernetesRuntime, 'drain', lambda runtime: nodes.drain(runtime))
    host = Host(tmp_path / 'state', 'kubernetes', idle=0, pump=RehearsedPump)
    try:
        host.execute('register', 'heron', 'chat')
        yield SimpleNamespace(host=host, nodes=nodes, bridge=publishing, state=tmp_path / 'state', pump=host.pumps['heron'])
    finally:
        publishing.gate = lambda method, path: None
        for release in publishing.releases:
            release.set()
        host.close()
        for node, _ in nodes.units.values():
            node.end()
    assert nodes.overlaps == []


def ask(idling, seq, route='chat'):
    idling.host.execute('send', route, str(seq), 'hello')


def snapshot_of(idling, bot='heron'):
    return next(row['snapshot'] for row in idling.host.execute('status') if row['bot'] == bot)


def reaches(idling, state, epoch, bot='heron'):
    return until(lambda: snapshot_of(idling, bot) == {'state': state, 'epoch': epoch}, timeout=20)


def hold_transfer(monkeypatch):
    """Hold the first transfer from a maintenance Pod until it is released or cancelled."""
    receive, arrived, release = cloud_snapshot.Tunnel._receive, threading.Event(), threading.Event()

    def held(tunnel, target, size):
        if not arrived.is_set():
            arrived.set()
            until(lambda: release.is_set() or tunnel.cancelled())
        return receive(tunnel, target, size)

    monkeypatch.setattr(cloud_snapshot.Tunnel, '_receive', held)
    return arrived, release


def hold_at(idling, monkeypatch, stage):
    """Hold the first snapshot at the check of the bucket, at the transfer from the Pod or at the upload."""
    if stage == 'transfer':
        return hold_transfer(monkeypatch)
    return idling.bridge.hold(*(('GET', '/MANIFEST') if stage == 'probe' else ('PUT', '/payload-')))


def assert_no_boot(cluster, idling, bot='heron'):
    assert not {'pods', 'secrets'} & kinds(cluster) and not (idling.state / f'units/{bot}.boot').exists()
    assert not (idling.state / f'units/{bot}.snapshot').exists()


def test_every_idle_stop_of_a_cloud_unit_stores_its_epoch_through_the_maintenance_pod(cluster, idling, tmp_path, monkeypatch):
    created, create_pod = [], cloud.KubernetesRuntime._create_pod

    def observe(runtime, *arguments):
        if runtime.journal.read()['boot'].startswith('maintenance-'):
            created.append((json.dumps(cluster.resources), runtime.gateway_exit, runtime.status(), runtime.lease, stored()))
        return create_pod(runtime, *arguments)

    monkeypatch.setattr(cloud.KubernetesRuntime, '_create_pod', observe)
    for seq in (1, 2):
        ask(idling, seq)
        reaches(idling, 'stored', seq)
    assert idling.nodes.events == [('heron', 'gateway'), ('heron', 'maintenance')] * 2
    resources, *stopped = created[0]
    assert '/pods/' not in resources and stopped == [None, 'stopped', None, []]
    assert not any(value in resources for value in (*CREDENTIALS.values(), BUCKET, 'AWS_'))
    assert_no_boot(cluster, idling)
    unit = idling.pump.runtime.unit
    (row,) = ledger(idling.state, 'SELECT unit,bucket,endpoint,epoch,tail FROM snapshots')
    assert row == (unit, BUCKET, idling.bridge.url, 2, 2) and 'snapshot' not in idling.host.as_desk(None, ['status'])[0]
    storage = Snapshots(BUCKET, f'bots/{unit}/')
    for epoch in (1, 2):
        restore_unit(storage, unit, epoch, tmp_path / f'restored-{epoch}')
    idling.host.close()
    assert take(idling.state, unit, 2)['manifest'] == storage.published(2)


def test_a_bucket_alone_starts_no_maintenance_pod(idling, tmp_path, monkeypatch):
    monkeypatch.delenv('BOT_SNAPSHOT_ON_IDLE')
    host = Host(tmp_path / 'other', 'kubernetes', idle=0, pump=RehearsedPump)
    try:
        host.execute('register', 'crane', 'other')
        host.execute('send', 'other', '1', 'hello')
        until(lambda: host.store.receipt('crane', 1)['reply'] and host.pumps['crane'].phase == 'stopped')
        assert host.snapshots is None and 'snapshot' not in host.execute('status')[0]
    finally:
        host.close()
    assert idling.nodes.maintained() == stored() == idling.bridge.seen == []


@pytest.mark.parametrize('drained,code,reason', [
    (None, 0, 'no drain API'), ('timed_out', 0, 'drain ended with timed_out'), ('failed: ConnectError', 0, 'drain ended with failed'),
    ('drained', 137, 'ended with 137'), ('drained', 1, 'ended with 1 ')])
def test_a_cloud_stop_without_a_proven_quiet_end_is_not_backed_up(idling, capfd, drained, code, reason):
    idling.nodes.drained, idling.nodes.exit = drained, code
    ask(idling, 1)
    reaches(idling, 'skipped', None)
    assert reason in capfd.readouterr().out and idling.nodes.maintained() == idling.bridge.seen == []
    assert idling.host.store.snapshot('heron') is None and idling.pump.error is None
    idling.nodes.drained, idling.nodes.exit = 'drained', 128 + signal.SIGTERM
    ask(idling, 2)
    reaches(idling, 'stored', 2)


def test_only_the_kubelet_report_on_the_gateway_shows_a_quiet_stop(cluster, booted):
    assert booted.unquiesced() == 'no confirmed stop'
    cluster.conflicts = 1
    with pytest.raises(RuntimeError, match='unconfirmed'):
        booted.pause()
    assert booted.unquiesced() == 'no confirmed stop'
    booted.pause()
    assert booted.unquiesced() is None
    booted.provision()
    booted._launch(BOOT, 8080, None)
    pod = cluster.resources[pod_path(booted)]
    detach(cluster, pod)
    pod['spec'].pop('nodeName')
    pod['status'] = {'phase': 'Pending'}
    booted.journal.path.write_text(json.dumps({**booted.journal.read(), 'node': None}))
    booted.pause()
    assert booted.journal.read() is None and 'did not report' in booted.unquiesced()


@pytest.mark.parametrize('stage', ['probe', 'transfer', 'upload'])
def test_mail_ends_a_cloud_snapshot_and_is_answered_after_the_pod_stopped(cluster, idling, monkeypatch, stage):
    arrived, release = hold_at(idling, monkeypatch, stage)
    ask(idling, 1)
    assert arrived.wait(15) and snapshot_of(idling) == {'state': 'publishing', 'epoch': None}
    ask(idling, 2)
    until(lambda: idling.host.store.receipt('heron', 2)['reply'])
    release.set()
    reaches(idling, 'stored', 2)
    pods = ['gateway', *(['maintenance'] if stage != 'probe' else []), 'gateway', 'maintenance']
    assert [kind for _, kind in idling.nodes.events] == pods
    assert not any('/epochs/1/MANIFEST' in key for key in stored())
    assert_no_boot(cluster, idling)


@pytest.mark.parametrize('stage', ['probe', 'transfer', 'upload'])
def test_a_delete_during_a_cloud_snapshot_leaves_no_resource_and_no_late_object(cluster, idling, monkeypatch, stage):
    arrived, release = hold_at(idling, monkeypatch, stage)
    ask(idling, 1)
    assert arrived.wait(15)
    unit = idling.pump.runtime.unit
    idling.host.execute('delete', 'heron')
    until(lambda: not idling.host.store.catalog())
    assert stored() == [] and kinds(cluster) == set() and not list((idling.state / 'units').iterdir())
    retired, = idling.host.execute('retired-snapshots')
    assert (retired['unit'], retired['bucket'], retired['endpoint']) == (unit, BUCKET, idling.bridge.url)
    if stage == 'upload':
        idling.bridge.gate = lambda method, path: 403
        release.set()
        until(stored)
        idling.bridge.gate = lambda method, path: None
        until(lambda: not stored())
    assert ledger(idling.state, 'SELECT * FROM snapshots') == []


@pytest.mark.parametrize('stage', ['probe', 'transfer', 'upload'])
def test_a_host_stop_ends_a_cloud_snapshot_and_the_next_host_continues(cluster, idling, monkeypatch, stage):
    arrived, release = hold_at(idling, monkeypatch, stage)
    ask(idling, 1)
    assert arrived.wait(15)
    idling.host.close()
    release.set()
    assert idling.pump.snapshot == 'interrupted' and idling.pump.error is None
    assert ledger(idling.state, 'SELECT epoch FROM snapshots') == [(None,)]
    assert_no_boot(cluster, idling)
    idling.host = Host(idling.state, 'kubernetes', idle=0, pump=RehearsedPump)
    try:
        ask(idling, 2)
        reaches(idling, 'stored', 2)
    finally:
        idling.host.close()


@pytest.mark.parametrize('stage', ['admission', 'transfer', 'upload'])
def test_a_refused_owner_gets_no_cloud_snapshot(cluster, idling, monkeypatch, stage):
    refusals = []
    idling.pump.refusal = lambda: refusals[0] if refusals else None
    if stage == 'admission':
        monkeypatch.setattr('bot_host.owner.INTERVAL', 60)
        idling.nodes.before_stop = lambda: refusals.append('revoked')
        ask(idling, 1)
        reaches(idling, 'skipped', None)
        assert idling.nodes.maintained() == idling.bridge.seen == []
    else:
        arrived, release = hold_at(idling, monkeypatch, stage)
        ask(idling, 1)
        assert arrived.wait(15)
        refusals.append('revoked')
        reaches(idling, 'interrupted', None)
        until(lambda: idling.pump.watch is None and not idling.pump.revoked.is_set())
        assert idling.pump.held == 'revoked'
        release.set()
    assert_no_boot(cluster, idling)
    idling.nodes.before_stop = lambda: None
    refusals.clear()
    ask(idling, 2)
    reaches(idling, 'stored', 2)


def test_mail_never_ends_a_maintenance_pod_that_does_not_run_yet(cluster, idling, monkeypatch):
    """The kubelet may never report how a container ended that did not start, and that would fence the Bot."""
    idling.nodes.patience = 15
    running, asked, started = cloud.KubernetesRuntime._running, threading.Event(), threading.Event()

    def starting(runtime, **options):
        if runtime.journal.read()['boot'].startswith('maintenance-') and not started.is_set():
            asked.set()
            return False
        return running(runtime, **options)

    monkeypatch.setattr(cloud.KubernetesRuntime, '_running', starting)
    ask(idling, 1)
    assert asked.wait(15)
    ask(idling, 2)
    asked.clear()
    assert asked.wait(5)
    pod = cluster.resources[pod_path(idling.pump.runtime)]
    assert 'deletionTimestamp' not in pod['metadata'] and not idling.host.store.receipt('heron', 2)['reply']
    started.set()
    until(lambda: idling.host.store.receipt('heron', 2)['reply'])
    reaches(idling, 'stored', 2)
    assert idling.pump.error is None


def test_a_maintenance_pod_without_a_proven_stop_blocks_only_its_bot(cluster, idling, monkeypatch):
    host = idling.host
    host.execute('register', 'crane', 'other')
    host.pumps['crane'].idle = 60
    arrived, release = hold_transfer(monkeypatch)
    ask(idling, 1)
    assert arrived.wait(15)
    cluster.kubelet = False
    release.set()
    until(lambda: not idling.pump.is_alive())
    ask(idling, 2)
    ask(idling, 1, 'other')
    until(lambda: host.store.receipt('crane', 1)['reply'])
    row = next(row for row in host.execute('status') if row['bot'] == 'heron')
    assert (row['phase'], row['snapshot']) == ('blocked', {'state': 'failed', 'epoch': None}) and 'stop not confirmed' in row['error']
    assert row['cloud_boot']['state'] == 'writer may run' and row['cloud_boot']['boot'].startswith('maintenance-')
    assert stored() == [] and host.store.receipt('heron', 2)['reply'] is None and cluster.patches[1:] == []
    unit = idling.pump.runtime
    node, _ = idling.nodes.units[unit.name]
    pod = cluster.resources[pod_path(unit)]
    pod['status']['containerStatuses'] = container_statuses(pod, {'terminated': {'exitCode': node.end()}})
    detach(cluster, pod)
    cluster.kubelet = True
    host.execute('confirm-stop', 'heron', row['stop_token'])
    until(lambda: host.store.receipt('heron', 2)['reply'])
    reaches(idling, 'stored', 2)


@pytest.mark.parametrize('case,pods', [('rejected pod', 0), ('open restore', 0), ('no bucket', 0), ('foreign file', 1), ('damaged archive', 1)])
def test_a_failed_cloud_snapshot_leaves_no_fence_and_the_bot_keeps_working(cluster, idling, monkeypatch, case, pods):
    store, fetch = idling.host.store, cloud_snapshot.Tunnel.fetch

    def damaged(tunnel, target):
        fetch(tunnel, target)
        target.write_bytes(target.read_bytes()[:-1] + b'x')

    def before_stop():
        match case:
            case 'rejected pod':
                cluster.rejects = {'Pod'}
            case 'open restore':
                store.db.execute("INSERT INTO restores(bot,operation,unit,epoch,lost_volume) VALUES('heron','one','one',1,'pv')")
            case 'no bucket':
                idling.bridge.gate = lambda method, path: 403
            case 'foreign file':
                (idling.nodes.unit(idling.pump.runtime)[0].volume / 'notes.txt').write_text('unsupported')
            case 'damaged archive':
                monkeypatch.setattr(cloud_snapshot.Tunnel, 'fetch', damaged)

    idling.nodes.before_stop = before_stop
    ask(idling, 1)
    reaches(idling, 'failed', None)
    assert len(idling.nodes.maintained()) == pods and stored() == [] and idling.pump.is_alive() and idling.pump.error is None
    assert_no_boot(cluster, idling)
    idling.nodes.before_stop, cluster.rejects = lambda: None, set()
    idling.bridge.gate = lambda method, path: None
    store.db.execute('DELETE FROM restores')
    (idling.nodes.unit(idling.pump.runtime)[0].volume / 'notes.txt').unlink(missing_ok=True)
    monkeypatch.setattr(cloud_snapshot.Tunnel, 'fetch', fetch)
    ask(idling, 2)
    reaches(idling, 'stored', 2)


def test_one_publisher_runs_one_maintenance_pod_and_holds_up_no_other_bot(cluster, idling, monkeypatch):
    arrived, release = hold_transfer(monkeypatch)
    ask(idling, 1)
    assert arrived.wait(15)
    idling.host.execute('register', 'crane', 'other')
    ask(idling, 1, 'other')
    reaches(idling, 'queued', None, 'crane')
    assert not (idling.state / 'units/crane.boot').exists() and idling.host.store.snapshot('crane') is None
    ask(idling, 2, 'other')
    until(lambda: idling.host.store.receipt('crane', 2)['reply'])
    reaches(idling, 'queued', None, 'crane')
    assert snapshot_of(idling) == {'state': 'publishing', 'epoch': None} and idling.nodes.maintained() == ['heron']
    release.set()
    reaches(idling, 'stored', 1)
    reaches(idling, 'stored', 2, 'crane')
    assert idling.nodes.maintained() == ['heron', 'crane']


class NativeNode(MaintenanceNode):
    """The node of both kinds of Pod: the native Gateway or the maintenance program runs on a local directory in place of the volume."""

    def __init__(self, cluster, root):
        super().__init__(cluster, root)
        (self.volume / 'lost+found').mkdir(parents=True)
        self.root, self.passive = root, False
        self.gateway, self.started, self.ended = None, [], []
        cluster.end_containers = self.stop

    def configure(self):
        """The config of the image, with local token counting. A passive Gateway extracts memory long after the turn, or in a drain."""
        config = (PLUGIN / 'config.yaml').read_text()
        memory = 'mode: tool, backend_config: {token_counting: char}'
        if self.passive:
            memory = 'mode: middleware, backend_config: {token_counting: char, debounce_seconds: 300}'
            config = config.replace('bot:OfflineModel', 'fixture:ProbeModel')
        assert config.count('mode: tool') == 1
        path = self.root / 'config.yaml'
        path.write_text(config.replace('mode: tool', memory))
        return str(path)

    def forward(self, unit, log):
        secret = self.cluster.resources[f'{unit.base}/secrets/{unit.name}']['stringData']
        container, = self.cluster.resources[pod_path(unit)]['spec']['containers']
        assert not any(value in json.dumps(self.cluster.resources) for value in (*CREDENTIALS.values(), BUCKET, 'AWS_'))
        assert self.gateway is None
        if container['name'] == 'maintenance':
            if not self.process:
                self.started.append('maintenance')
            return super().forward(unit, log)
        assert self.process is None and container['args'] == ['127.0.0.1', '8001']
        assert container['env'] == [{'name': 'BOT_PERMIT_FILE', 'value': '/boot/BOOT_PERMIT'}]
        permit = self.root / 'BOOT_PERMIT'
        permit.write_text(secret['BOOT_PERMIT'])
        refused = 'http://127.0.0.1:9'
        env = {**secret, 'PATH': os.environ['PATH'], 'BOT_PERMIT_FILE': str(permit), 'DEER_FLOW_CONFIG_PATH': self.configure(),
               'HTTP_PROXY': refused, 'HTTPS_PROXY': refused, 'NO_PROXY': '127.0.0.1,localhost'}
        self.started.append('gateway')
        with self.log.open('a') as output:
            self.gateway = ProcessRuntime(self.volume)._launch(env, unit.forward_port, output)
        return Mock(poll=self.gateway.poll, wait=Mock(return_value=0))

    def stop(self, pod):
        """What the kubelet does with a deleted Pod: SIGTERM, then a report of how the container really ended."""
        if pod['spec']['containers'][0]['name'] == 'maintenance':
            return self.end()
        gateway, self.gateway = self.gateway, None
        gateway.terminate()
        try:
            code = gateway.wait(timeout=25)
        finally:
            self.clear(gateway)
        self.ended.append(code if code >= 0 else 128 - code)
        return self.ended[-1]

    @staticmethod
    def clear(gateway):
        """The end of a container takes every process in it."""
        try:
            os.killpg(gateway.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        gateway.wait(timeout=10)

    def close(self):
        if self.gateway:
            self.clear(self.gateway)
        self.end()


@pytest.fixture
def native(cluster, publishing, tmp_path, monkeypatch):
    """The parts around a cloud host that sleeps with real Gateways: its node, and what every drain found and left."""
    cluster.renewed = True
    node, drains, drain = NativeNode(cluster, tmp_path), [], cloud.KubernetesRuntime.drain

    def facts(runtime):
        return sorted(fact['content'] for fact in checked(runtime.client.get('/api/memory'))['facts'])

    def observed(runtime):
        before, outcome = facts(runtime), drain(runtime)
        gate = checked(runtime.client.get('/api/lifecycle/drain', headers=runtime.control))
        late = {'bot': 'heron', 'thread': 'bot-heron', 'seq': 99, 'text': 'late', 'attempt': 1}
        refused = runtime.client.post('/api/bot-unit/admit', json=late, headers=runtime.headers)
        drains.append({'before': before, 'outcome': outcome, 'after': facts(runtime), 'accepting': gate['accepting'],
                       'late': refused.status_code, 'uploads': stored()})
        return outcome

    monkeypatch.setattr(cloud.KubernetesRuntime, 'drain', observed)
    monkeypatch.setattr(cloud.KubernetesRuntime, '_forward', lambda runtime, log: node.forward(runtime, log))
    try:
        yield SimpleNamespace(node=node, drains=drains, state=tmp_path / 'state')
    finally:
        node.close()


@contextmanager
def sleeper(native):
    host = Host(native.state, 'kubernetes', idle=.2)
    try:
        yield host
    finally:
        host.close()


def slept_after(host, seq):
    """The receipt of a turn, once the idle stop after it has stored its epoch."""
    worker = host.pumps['heron']
    until(lambda: host.store.receipt('heron', seq)['reply'] or worker.error, timeout=90)
    until(lambda: worker.error or worker.snapshot in ('failed', 'skipped')
          or snapshot_of(SimpleNamespace(host=host)) == {'state': 'stored', 'epoch': seq}, timeout=60)
    assert snapshot_of(SimpleNamespace(host=host)) == {'state': 'stored', 'epoch': seq}, host.execute('status')
    until(lambda: worker.phase == 'stopped')
    return host.store.receipt('heron', seq)


@pytest.mark.skipif('DEERFLOW_RUNTIME' not in os.environ or not (SOURCE / 'app/gateway/routers/lifecycle.py').is_file(),
                    reason='needs DEERFLOW_RUNTIME with a DeerFlow that has /api/lifecycle, see SNAPSHOTS.md')
def test_a_native_cloud_bot_keeps_its_memory_and_files_through_drain_snapshot_loss_and_restore(cluster, native, monkeypatch, capsys):
    node, drains, state = native.node, native.drains, native.state
    texts = {1: 'I prefer cedar notebooks', 2: 'remember birch', 3: 'recall'}
    extracted, noted = 'User prefers cedar notebooks', 'Notebook preference: birch'
    expected_facts = sorted([extracted, noted])
    with sleeper(native) as host:
        host.execute('register', 'heron', 'chat')
        node.passive = True
        host.execute('send', 'chat', '1', texts[1])
        receipts = [slept_after(host, 1)]
        node.passive = False
        host.execute('send', 'chat', '2', texts[2])
        receipts.append(slept_after(host, 2))
        assert 'write_file: OK' in receipts[1]['reply']
        assert [(drain['before'], drain['after']) for drain in drains] == [([], [extracted]), (expected_facts,) * 2]
        assert drains[0]['uploads'] == [] and node.started == ['gateway', 'maintenance'] * 2
        assert_no_boot(cluster, native)

        unit, lost = host.pumps['heron'].runtime.unit, registered(state)
        remove_claim(cluster)
        shutil.rmtree(node.volume)
        assert kinds(cluster) == set()
        host.execute('send', 'chat', '3', texts[3])
        assert 'registered cloud volume missing' in blocked(host)['error']
        assert len(node.started) == 4 and host.store.generation('heron') == {'unit': unit, 'issued': 2, 'confirmed': 2}

    capsys.readouterr()
    command(monkeypatch, state, 'restore', 'heron', '--unit', unit, '--epoch', '2', '--lost-volume', lost,
            '--writer-fenced', '--ledger-current')
    result = json.loads(capsys.readouterr().out)
    assert (result['restored'], result['epoch'], result['waiting']) == (True, 2, 1)
    assert registered(state) == result['volume'] != lost and record(state) is None
    assert not (node.volume / 'home/.jwt_secret').exists() and node.started[4:] == ['maintenance']

    with sleeper(native) as host:
        receipts.append(slept_after(host, 3))
        assert noted in receipts[2]['reply'] and 'File entry: birch' in receipts[2]['reply']
        assert host.store.generation('heron') == {'unit': unit, 'issued': 3, 'confirmed': 3}
        assert host.pumps['heron'].runtime.volume == result['volume']
        assert [host.execute('send', 'chat', str(seq), text)['seq'] for seq, text in texts.items()] == [1, 2, 3]
        row, = host.execute('status')
        assert (row['tail'], row['imported'], row['ack']) == (3, 3, 3) and host.pumps['heron'].runtime.boots == 1
        assert [host.store.receipt('heron', seq) for seq in texts] == receipts
    assert [receipt['attempt'] for receipt in receipts] == [1, 1, 1]
    assert (drains[2]['before'], drains[2]['after']) == (expected_facts,) * 2
    assert [(drain['outcome'], drain['accepting'], drain['late']) for drain in drains] == [('drained', False, 503)] * 3
    assert node.started[5:] == ['gateway', 'maintenance'] and set(node.ended) <= {0, 128 + signal.SIGTERM} and len(node.ended) == 3
    with closing(sqlite3.connect(node.volume / 'db/deerflow.db')) as connection:
        runs = connection.execute('SELECT run_id,status FROM runs ORDER BY created_at').fetchall()
    assert runs == [(receipt['run_id'], 'success') for receipt in receipts]
    assert_no_boot(cluster, native)


def test_a_discard_needs_the_exact_operation_and_an_empty_cluster(cluster, lost, monkeypatch, capsys):
    state, unit, _manifest, _node = lost
    with pytest.raises(SnapshotRefused, match='not the unfinished restore'):
        cloud_replace.discard(state, 'heron', 'one')
    interrupt(cluster, state, unit, monkeypatch, 'before the pod')
    pending = cloud_restore.open_restore(state, 'heron')
    remove_claim(cluster)
    for operation, options, reason in (('one', {}, 'not the unfinished restore'), (pending['operation'], {'owner_mode': True}, 'other mode')):
        with pytest.raises(SnapshotRefused, match=reason):
            cloud_replace.discard(state, 'heron', operation, **options)
    cluster.resources[ATTACHMENTS + '/one'] = {'spec': {'nodeName': 'node-b', 'source': {'persistentVolumeName': pending['volume']}}}
    with pytest.raises(SnapshotRefused, match='still attached'):
        cloud_replace.discard(state, 'heron', pending['operation'])
    cluster.resources.pop(ATTACHMENTS + '/one')
    cluster.resources[f'{VOLUMES}/{pending["volume"]}'] = {'metadata': {'name': pending['volume']}, 'spec': {}}
    with pytest.raises(SnapshotRefused, match=pending['volume']):
        cloud_replace.discard(state, 'heron', pending['operation'])
    remove_claim(cluster)
    capsys.readouterr()
    command(monkeypatch, state, 'discard-restore', 'heron', '--operation', pending['operation'])
    assert json.loads(capsys.readouterr().out)['registered_volume'] == registered(state) == 'pv-bot-' + unit
    assert record(state) is None


def recorded(state):
    (row,) = ledger(state, 'SELECT volume,claim_uid,volume_uid,csi_driver,csi_handle FROM cloud_units')
    return row


FORGOTTEN = 'UPDATE cloud_units SET claim_uid=NULL,volume_uid=NULL,csi_driver=NULL,csi_handle=NULL'
REPLACEMENTS = ('claim', 'volume', 'driver', 'handle')


def drop_identity(state, columns=VOLUME_IDENTITY):
    """The ledger as an earlier release left it."""
    edit(state, *(f'ALTER TABLE cloud_units DROP COLUMN {column}' for column in columns))


def swap(cluster, unit, part):
    """Put a consistent claim and volume with the same names in the cluster that differ in one part of their identity."""
    claim = cluster.resources[f'/api/v1/namespaces/sandbox/persistentvolumeclaims/bot-{unit}']
    volume = cluster.resources[f'{VOLUMES}/{claim["spec"]["volumeName"]}']
    match part:
        case 'claim':
            claim['metadata']['uid'] = volume['spec']['claimRef']['uid'] = 'uid-replacement'
        case 'volume':
            volume['metadata']['uid'] = 'uid-replacement'
        case 'driver':
            volume['spec']['csi']['driver'] = 'other'
            cluster.resources[cloud_api.STORAGE_API + '/csidrivers/other'] = {'spec': {'attachRequired': True}}
        case 'handle':
            volume['spec']['csi']['volumeHandle'] = 'disk-replacement'


def untouched(cluster, state):
    return json.dumps(cluster.resources), list(cluster.posts), list(cluster.patches), ledger(state, 'SELECT * FROM cloud_units')


def test_the_first_boot_records_the_whole_identity(booted, tmp_path):
    name = 'bot-' + booted.unit
    assert recorded(tmp_path) == ('pv-' + name, 'uid-' + name, 'uid-pv-' + name, 'test', 'disk-pv-' + name)
    assert (restarted(booted).volume, *restarted(booted).identity) == recorded(tmp_path)


@pytest.mark.parametrize('part', REPLACEMENTS)
def test_a_replacement_under_the_same_name_is_refused_before_any_change(cluster, booted, tmp_path, part):
    booted.pause()
    swap(cluster, booted.unit, part)
    cluster.posts.clear()
    cluster.patches.clear()
    before = untouched(cluster, tmp_path)
    for unit in (booted, restarted(booted)):
        for action in (unit.provision, lambda unit=unit: unit._launch(BOOT, 8080, None), unit.destroy):
            with pytest.raises(RuntimeError, match='cloud volume identity changed'):
                action()
            assert untouched(cluster, tmp_path) == before and unit.journal.read() is None


@pytest.mark.parametrize('part', REPLACEMENTS)
def test_a_replacement_during_the_wait_for_the_detach_is_refused(cluster, booted, monkeypatch, part):
    booted.pause()
    cluster.posts.clear()
    attachments = booted.attachments

    def replaced(*others):
        swap(cluster, booted.unit, part)
        return attachments(*others)

    monkeypatch.setattr(booted, 'attachments', replaced)
    with pytest.raises(RuntimeError, match='cloud volume identity changed'):
        booted.provision()
    assert cluster.posts == []


@pytest.mark.parametrize('part', REPLACEMENTS)
def test_a_replacement_while_the_pod_starts_gets_no_traffic(cluster, booted, monkeypatch, part):
    booted.pause()
    booted.provision()
    running, forward = booted._running, Mock()

    def replaced():
        swap(cluster, booted.unit, part)
        return running()

    monkeypatch.setattr(booted, '_running', replaced)
    monkeypatch.setattr(booted, '_forward', forward)
    with pytest.raises(RuntimeError, match='cloud volume identity changed'):
        booted._launch(BOOT, 8080, None)
    assert not forward.called
    booted.pause()
    assert booted.journal.read() is None


@pytest.mark.parametrize('part', REPLACEMENTS)
def test_no_snapshot_is_taken_of_a_replacement(cluster, slept, monkeypatch, part):
    state, unit, node = slept
    healthy = json.dumps(cluster.resources)
    swap(cluster, unit, part)
    before = untouched(cluster, state)
    with pytest.raises(RuntimeError, match='cloud volume identity changed'):
        take(state, unit)
    assert untouched(cluster, state) == before and not node.forwards and stored() == []

    cluster.resources = json.loads(healthy)
    create_pod = cloud.KubernetesRuntime._create_pod

    def replaced(runtime, *arguments):
        pod = create_pod(runtime, *arguments)
        swap(cluster, unit, part)
        return pod

    monkeypatch.setattr(cloud.KubernetesRuntime, '_create_pod', replaced)
    with pytest.raises(RuntimeError, match='cloud volume identity changed'):
        take(state, unit)
    assert not node.forwards and stored() == [] and not (state / 'units/heron.boot').exists()


@pytest.mark.parametrize('present', [(), VOLUME_IDENTITY[:2], VOLUME_IDENTITY])
def test_an_older_ledger_is_migrated_without_trusting_its_volume(cluster, slept, present):
    state, unit, _node = slept
    edit(state, FORGOTTEN)
    drop_identity(state, [column for column in VOLUME_IDENTITY if column not in present])
    resources, volume = json.dumps(cluster.resources), 'pv-bot-' + unit
    for _start in range(2):
        host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
        try:
            host.execute('send', 'chat', '2', 'waits')
            assert f'{volume} has no recorded identity' in blocked(host)['error']
        finally:
            host.close()
        assert recorded(state) == (volume, None, None, None, None)
    with pytest.raises(RuntimeError, match='no recorded identity'):
        take(state, unit)
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        host.execute('delete', 'heron')
        until(lambda: 'no recorded identity' in (host.pumps['heron'].error or ''))
    finally:
        host.close()
    assert json.dumps(cluster.resources) == resources and cluster.posts == cluster.patches == []


@pytest.mark.parametrize('change', [
    'claim_uid=NULL', 'volume_uid=NULL', 'csi_driver=NULL', 'csi_handle=NULL', "claim_uid=''", "volume_uid='../other'",
    "csi_handle=''", 'csi_handle=5', "csi_driver='two words'", 'volume=NULL'])
@pytest.mark.parametrize('lost', [(), ('claim',), ('claim', 'volume')])
def test_an_invalid_identity_blocks_every_use(cluster, booted, tmp_path, change, lost):
    booted.pause()
    edit(tmp_path, f'UPDATE cloud_units SET {change}')
    if change == 'csi_handle=5':
        edit(tmp_path, "UPDATE cloud_units SET csi_handle=x'35'")
    paths = {'claim': f'{booted.base}/persistentvolumeclaims/{booted.name}', 'volume': f'{VOLUMES}/{booted.volume}'}
    for kind in lost:
        cluster.resources.pop(paths[kind])
    cluster.posts.clear()
    cluster.patches.clear()
    before, unit = untouched(cluster, tmp_path), restarted(booted)
    missing = lost and change != 'volume=NULL'
    with pytest.raises(RuntimeError, match='registered cloud volume missing' if missing else 'incomplete or malformed volume identity'):
        unit.provision()
    with pytest.raises(RuntimeError, match='incomplete or malformed volume identity'):
        unit.destroy()
    assert untouched(cluster, tmp_path) == before


def test_the_ledger_takes_an_identity_once_and_only_as_a_whole(booted, tmp_path):
    booted.pause()
    volume, *identity = recorded(tmp_path)
    store, unit = booted.store, booted.unit
    for values in ((*identity[:3], None), (*identity[:3], ''), identity[:3], (*identity, 'more'), (*identity[:3], 5)):
        for write in (store.bind_volume, store.reconcile_volume):
            with pytest.raises(RuntimeError, match='incomplete'):
                write(unit, volume, values)
    store.bind_volume(unit, volume, identity)
    for other_unit, name, values in ((unit, 'pv-other', identity), (unit, volume, (*identity[:3], 'other')), ('other', volume, identity)):
        with pytest.raises(RuntimeError, match='identity changed'):
            store.bind_volume(other_unit, name, values)
    with pytest.raises(RuntimeError, match='volume name alone'):
        store.reconcile_volume(unit, volume, (*identity[:3], 'other'))
    assert recorded(tmp_path) == (volume, *identity)
    edit(tmp_path, FORGOTTEN)
    with pytest.raises(RuntimeError, match='identity changed'):
        store.bind_volume(unit, volume, identity)
    with pytest.raises(RuntimeError, match='volume name alone'):
        store.reconcile_volume(unit, 'pv-other', identity)
    edit(tmp_path, f"INSERT INTO restores(bot,operation,unit,epoch,lost_volume) VALUES('heron','one','{unit}',1,'{volume}')")
    with pytest.raises(RuntimeError, match='volume name alone'):
        store.reconcile_volume(unit, volume, identity)
    assert recorded(tmp_path) == (volume, None, None, None, None)


def reconciling(observed, *flags):
    return ('reconcile-volume', 'heron', *(item for name in ('volume', *VolumeIdentity._fields)
                                           for item in ('--' + name.replace('_', '-'), observed[name])), *flags)


def test_an_operator_reconciles_exactly_the_observed_identity(cluster, slept, monkeypatch, capsys):
    state, unit, _node = slept
    identity = recorded(state)
    drop_identity(state)
    resources = json.dumps(cluster.resources)
    command(monkeypatch, state, 'inspect', 'heron')
    seen = json.loads(capsys.readouterr().out)
    observed = seen['observed']
    assert set(seen['identity'].values()) == {None} and tuple(observed.values()) == (*identity, True)
    with pytest.raises(SystemExit, match='--volume-verified'):
        command(monkeypatch, state, *reconciling(observed))
    for name in ('volume', *VolumeIdentity._fields):
        with pytest.raises(SystemExit, match='not the registered one|do not have the confirmed identity'):
            command(monkeypatch, state, *reconciling({**observed, name: 'other'}, '--volume-verified'))
    assert recorded(state) == (identity[0], None, None, None, None)
    capsys.readouterr()
    command(monkeypatch, state, *reconciling(observed, '--volume-verified'))
    assert tuple(json.loads(capsys.readouterr().out)['identity'].values()) == identity[1:]
    assert recorded(state) == identity and json.dumps(cluster.resources) == resources and cluster.posts == cluster.patches == []
    with pytest.raises(SystemExit, match='already has an identity'):
        command(monkeypatch, state, *reconciling(observed, '--volume-verified'))
    assert take(state, unit)['recorded']


@pytest.mark.parametrize('case,reason', [
    ('attached', 'still attached'), ('inline', 'attachment leads to the same'), ('unclear', 'malformed'), ('second volume', 'another volume'),
    ('second name', 'another volume'), ('pod', 'is left'), ('secret', 'is left'), ('boot', 'is left'), ('restore', 'restore is unfinished'),
    ('no volume', 'nothing to reconcile'), ('no claim', 'claim unavailable'), ('deleting', 'being deleted'), ('pending', 'do not have'),
    ('namespace', 'namespace replaced')])
def test_a_reconciliation_is_refused_while_anything_is_unclear(cluster, booted, tmp_path, case, reason):
    booted.pause()
    volume, identity = booted.volume, booted.identity
    edit(tmp_path, FORGOTTEN)
    base, name = booted.base, booted.name
    claim, stored_volume = cluster.resources[f'{base}/persistentvolumeclaims/{name}'], cluster.resources[f'{VOLUMES}/{volume}']
    resource = {'metadata': {'name': name, 'uid': 'one', 'resourceVersion': '1', 'labels': {'deerflow.io/unit': booted.unit}}, 'spec': {}}
    inline = {'csi': {'driver': identity.driver, 'volumeHandle': identity.handle}}
    match case:
        case 'attached' | 'inline' | 'unclear':
            source = {'attached': {'persistentVolumeName': volume}, 'inline': {'inlineVolumeSpec': inline}, 'unclear': {}}[case]
            cluster.resources[ATTACHMENTS + '/one'] = {'spec': {'nodeName': 'node-b', 'source': source}}
        case 'second volume':
            cluster.resources[VOLUMES + '/pv-second'] = {'metadata': {'name': 'pv-second'}, 'spec': {'claimRef': stored_volume['spec']['claimRef']}}
        case 'second name':
            cluster.resources[VOLUMES + '/pv-second'] = {'metadata': {'name': 'pv-second'}, 'spec': inline}
        case 'pod' | 'secret':
            cluster.resources[f'{base}/{case}s/{name}'] = resource
            booted.pod_uid = None
        case 'boot':
            booted.journal.open()
        case 'restore':
            edit(tmp_path, f"INSERT INTO restores(bot,operation,unit,epoch,lost_volume) VALUES('heron','one','one',1,'{volume}')")
        case 'no volume':
            edit(tmp_path, 'UPDATE cloud_units SET volume=NULL')
        case 'no claim':
            cluster.resources.pop(f'{base}/persistentvolumeclaims/{name}')
        case 'deleting':
            stored_volume['metadata']['deletionTimestamp'] = 'now'
        case 'pending':
            claim['status']['phase'] = 'Pending'
        case 'namespace':
            cluster.resources[base]['metadata']['uid'] = 'another'
    cluster.posts.clear()
    cluster.patches.clear()
    before = untouched(cluster, tmp_path)
    with pytest.raises(RuntimeError, match=reason):
        cloud_recovery.reconcile(restarted(booted), volume, identity, True)
    assert untouched(cluster, tmp_path) == before


@pytest.mark.parametrize('source', [{}, None, {'persistentVolumeName': None}, {'unknown': 'one'}, {'inlineVolumeSpec': {}},
                                    {'inlineVolumeSpec': {'csi': {'driver': 'test'}}}])
def test_an_unclear_attachment_blocks_the_boot_the_recovery_and_the_delete(cluster, booted, source):
    boot = booted.journal.read()['boot']
    detach(cluster, cluster.resources.pop(pod_path(booted)))
    cluster.resources[ATTACHMENTS + '/odd'] = {'spec': {'nodeName': 'node-b', 'source': source}}
    unit = restarted(booted)
    for action in (lambda: cloud_recovery.inspect(unit), lambda: cloud_recovery.release(unit, boot, 'node-a', True), unit.residue):
        with pytest.raises(RuntimeError, match='malformed'):
            action()
    assert unit.journal.read()['stopped'] is None
    cluster.resources.pop(ATTACHMENTS + '/odd')
    cloud_recovery.release(unit, boot, 'node-a', True)
    cluster.resources[ATTACHMENTS + '/odd'] = {'spec': {'nodeName': 'node-b', 'source': source}}
    with pytest.raises(RuntimeError, match='malformed'):
        unit.provision()


@pytest.mark.parametrize('source', ['inline', 'claimed'])
def test_a_release_sees_an_attachment_of_the_disk_and_of_the_claimed_volume(cluster, booted, source):
    boot = booted.journal.read()['boot']
    detach(cluster, cluster.resources.pop(pod_path(booted)))
    inline = {'csi': {'driver': booted.identity.driver, 'volumeHandle': booted.identity.handle}}
    cluster.resources[f'{booted.base}/persistentvolumeclaims/{booted.name}']['spec']['volumeName'] = 'pv-other'
    cluster.resources[ATTACHMENTS + '/one'] = {'spec': {'nodeName': 'node-b', 'source': {
        'inline': {'inlineVolumeSpec': inline}, 'claimed': {'persistentVolumeName': 'pv-other'}}[source]}}
    unit = restarted(booted)
    with pytest.raises(WriterFence, match="still attached to .'node-b'."):
        cloud_recovery.release(unit, boot, 'node-a', True)
    assert unit.journal.read()['stopped'] is None


@pytest.mark.parametrize('case', ['same name', 'same disk'])
def test_a_delete_waits_for_what_took_the_name_or_kept_the_disk(cluster, booted, case):
    booted.pause()
    volume = cluster.resources.pop(f'{VOLUMES}/{booted.volume}')
    cluster.resources.pop(f'{booted.base}/persistentvolumeclaims/{booted.name}')
    name = booted.volume if case == 'same name' else 'pv-imported'
    volume['metadata'].update(name=name, uid='uid-replacement')
    volume['spec'].pop('claimRef')
    if case == 'same name':
        volume['spec']['csi']['volumeHandle'] = 'disk-replacement'
    cluster.resources[f'{VOLUMES}/{name}'] = volume
    with pytest.raises(RuntimeError, match=f'{name}.*not reclaimed'):
        booted.destroy()
    assert booted.residue() == [name] and f'{VOLUMES}/{name}' in cluster.resources
    cluster.resources.pop(f'{VOLUMES}/{name}')
    booted.destroy()
    assert booted.residue() == []


def test_a_lost_volume_without_an_identity_can_still_be_deleted(cluster, vanished):
    state, _unit, _manifest = vanished
    drop_identity(state)
    host = Host(state, 'kubernetes', idle=60, pump=RehearsedPump)
    try:
        host.execute('send', 'chat', '2', 'waits')
        assert 'registered cloud volume missing' in blocked(host)['error'] and cluster.posts == []
        host.execute('delete', 'heron')
        until(lambda: not host.store.catalog())
    finally:
        host.close()
    assert stored() == [] and kinds(cluster) == set()


@pytest.mark.parametrize('older', [False, True])
def test_a_restore_registers_the_whole_identity_also_for_an_older_ledger(cluster, lost, older):
    state, unit, manifest, _node = lost
    if older:
        drop_identity(state)
    before = footprint(cluster, state)
    assert cloud_restore.verify_restore(state, 'heron', unit, 1)['manifest'] == manifest
    assert footprint(cluster, state) == before
    volume = reinstate(state, unit)['volume']
    claim = cluster.resources[f'/api/v1/namespaces/sandbox/persistentvolumeclaims/bot-{unit}']
    assert recorded(state) == (volume, claim['metadata']['uid'], 'uid-' + volume, 'test', 'disk-' + volume)
    with cloud_recovery.stopped_host(state, 'heron') as runtime:
        runtime.provision()


def test_an_unfinished_restore_of_an_older_ledger_can_be_discarded(cluster, lost, monkeypatch):
    state, unit, _manifest, _node = lost
    interrupt(cluster, state, unit, monkeypatch, 'before the pod')
    pending = cloud_restore.open_restore(state, 'heron')
    drop_identity(state)
    with pytest.raises(SnapshotRefused, match='the cluster still has'):
        cloud_replace.discard(state, 'heron', pending['operation'])
    remove_claim(cluster)
    cloud_replace.discard(state, 'heron', pending['operation'])
    assert reinstate(state, unit)['restored']


@pytest.mark.parametrize('statement', ['UPDATE cloud_units SET volume_uid=NULL', "UPDATE cloud_units SET csi_handle=''"])
def test_a_restore_refuses_an_invalid_identity(cluster, lost, monkeypatch, statement):
    state, unit, _manifest, _node = lost
    edit(state, statement)
    assert_refused(cluster, state, unit, 'incomplete or malformed volume identity')
    with pytest.raises(SnapshotRefused, match='incomplete or malformed volume identity'):
        reinstate(state, unit)
    edit(state, f"INSERT INTO restores(bot,operation,unit,epoch,lost_volume) VALUES('heron','one','{unit}',1,'pv-bot-{unit}')")
    with pytest.raises(SnapshotRefused, match='incomplete or malformed volume identity'):
        cloud_replace.discard(state, 'heron', 'one')
    assert cluster.posts == [] and record(state)


def test_a_preflight_finds_the_lost_disk_under_another_name(cluster, vanished):
    state, unit, _manifest = vanished
    _volume, _claim_uid, _volume_uid, driver, handle = recorded(state)
    csi = {'driver': driver, 'volumeHandle': handle}
    cluster.resources[VOLUMES + '/pv-imported'] = {'metadata': {'name': 'pv-imported'}, 'spec': {'csi': csi}}
    assert_refused(cluster, state, unit, 'pv-imported')
    cluster.resources.pop(VOLUMES + '/pv-imported')
    cluster.resources[ATTACHMENTS + '/one'] = {'spec': {'nodeName': 'node-b', 'source': {'inlineVolumeSpec': {'csi': csi}}}}
    assert_refused(cluster, state, unit, 'still attached')


@pytest.mark.parametrize('part', ['uid', 'disk'])
def test_a_restore_never_takes_the_uid_or_the_disk_of_the_lost_volume(cluster, lost, monkeypatch, part):
    state, unit, _manifest, _node = lost
    old, create_claim = recorded(state), cloud.KubernetesRuntime._create_claim

    def recycled(runtime, metadata=None):
        claim = create_claim(runtime, metadata)
        volume = cluster.resources[f'{VOLUMES}/{claim["spec"]["volumeName"]}']
        if part == 'uid':
            volume['metadata']['uid'] = old[2]
        else:
            volume['spec']['csi']['volumeHandle'] = old[4]
        return claim

    monkeypatch.setattr(cloud.KubernetesRuntime, '_create_claim', recycled)
    with pytest.raises(WriterFence, match='existed before'):
        reinstate(state, unit)
    assert recorded(state) == old and record(state) and 'pods' not in kinds(cluster)


@pytest.mark.parametrize('part', REPLACEMENTS)
def test_a_restore_registers_no_replacement_of_its_own_volume(cluster, lost, monkeypatch, part):
    state, unit, _manifest, _node = lost
    old, register_volume = recorded(state), cloud_replace.Replacement.register

    def replaced(replacement):
        swap(cluster, unit, part)
        cluster.resources[f'{VOLUMES}/{replacement.volume}']['metadata']['annotations'] = {
            cloud_replace.PROVISIONER: cluster.resources[f'{VOLUMES}/{replacement.volume}']['spec']['csi']['driver']}
        register_volume(replacement)

    monkeypatch.setattr(cloud_replace.Replacement, 'register', replaced)
    with pytest.raises(WriterFence, match='was replaced'):
        reinstate(state, unit)
    assert recorded(state) == old and record(state)
