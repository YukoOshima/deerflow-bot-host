"""Exercise the host and Kubernetes SDK with a local API endpoint and an isolated S3 store."""
import json
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import Mock

import httpx
import pytest

import cloud
from control import Control
from fixtures import until
from host import Host, Pump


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
        if self.path in self.server.resources:
            return self.reply(self.server.resources[self.path])
        self.reply({'reason': 'NotFound'}, 404)

    def do_POST(self):
        self.server.posts.append(self.path)
        data = self.body()
        name = data['metadata']['name']
        path = self.path + '/' + name
        if path in self.server.resources:
            return self.reply({'reason': 'AlreadyExists'}, 409)
        uid = data['metadata']['uid'] = 'uid-' + name
        if data['kind'] == 'Pod':
            data['status'] = {'phase': 'Running'}
        if data['kind'] == 'PersistentVolumeClaim':
            data['spec']['volumeName'] = 'pv-' + name
            data['status'] = {'phase': 'Bound'}
            self.server.resources['/api/v1/persistentvolumes/pv-' + name] = {
                'metadata': {'finalizers': ['external-provisioner.volume.kubernetes.io/finalizer']},
                'spec': {'claimRef': {'uid': uid}, 'persistentVolumeReclaimPolicy': 'Delete', 'csi': {'driver': 'test'}}}
        self.server.resources[path] = data
        self.reply(data, 201)

    def do_DELETE(self):
        current = self.server.resources[self.path]
        if self.body()['preconditions']['uid'] != current['metadata']['uid']:
            return self.reply({'reason': 'Conflict'}, 409)
        self.server.resources.pop(self.path)
        if current['kind'] == 'PersistentVolumeClaim' and self.server.reclaim:
            self.server.resources.pop('/api/v1/persistentvolumes/' + current['spec']['volumeName'])
        self.reply(current)


@pytest.fixture
def cluster(monkeypatch):
    kubernetes = pytest.importorskip('kubernetes')
    for key in ('BOT_MODEL_API_KEY', 'BOT_SNAPSHOT_ENDPOINT', 'BOT_SNAPSHOT_BUCKET'):
        monkeypatch.delenv(key, raising=False)
    for key, value in [('CONTEXT', 'local-test'), ('NAMESPACE', 'sandbox'), ('IMAGE', 'test:1'), ('STORAGE_CLASS', 'csi')]:
        monkeypatch.setenv('BOT_KUBE_' + key, value)
    with HTTPServer(('127.0.0.1', 0), Api) as server:
        server.reclaim, server.posts = True, []
        server.resources = {'/api/v1/namespaces/sandbox': {'metadata': {'uid': 'cluster-a'}}}
        configuration = kubernetes.client.Configuration()
        configuration.host = f'http://127.0.0.1:{server.server_port}'
        configuration.proxy = None
        monkeypatch.setattr(kubernetes.config, 'new_client_from_config', lambda context: kubernetes.client.ApiClient(configuration))
        thread = threading.Thread(target=server.serve_forever)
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
               'AWS_SECRET_ACCESS_KEY': 'host'}
        assert host.execute('status')[0]['cloud_unit'] == unit.unit
        unit._launch(env, 8080, None)
        assert '8080:8001' in forward.call_args.args[0]
        assert unit._get('persistentvolumeclaims')['spec']['accessModes'] == ['ReadWriteOncePod']
        pod = unit._get('pods')['spec']
        assert not pod['automountServiceAccountToken'] and pod['volumes'][0]['persistentVolumeClaim']['claimName'] == unit.name
        values = unit._get('secrets')['stringData']
        assert 'AWS_SECRET_ACCESS_KEY' not in values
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
        wait_for = cloud.wait_for
        monkeypatch.setattr(cloud, 'wait_for', lambda read: wait_for(read, timeout=0))
        with pytest.raises(RuntimeError, match='unconfirmed'):
            unit.destroy()
        assert unit.residue() == [unit.volume]
        cluster.resources['/api/v1/namespaces/sandbox']['metadata']['uid'] = 'another'
        with pytest.raises(RuntimeError, match='namespace replaced'):
            unit.destroy()
    finally:
        host.close()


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
