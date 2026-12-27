"""Exercise the host and Kubernetes SDK with a local API endpoint and an isolated S3 store."""
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import Mock

import pytest

import cloud
from fixtures import until
from host import Host


class Api(BaseHTTPRequestHandler):
    def reply(self, data, status=200):
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    def body(self):
        return json.loads(self.rfile.read(int(self.headers['Content-Length'])))

    def do_GET(self):
        if self.path in self.server.resources:
            return self.reply(self.server.resources[self.path])
        self.reply({'reason': 'NotFound'}, 404)

    def do_POST(self):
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
        server.reclaim = True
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
