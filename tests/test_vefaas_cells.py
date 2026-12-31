"""Offline tests for the Cloud S5 veFaaS Host Broker (`vefaas_cells.py`) and `VeFaaSCellRuntime`."""

from __future__ import annotations

import http.server
import io
import json
import os
import subprocess
import sys
import tarfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import httpx
import pytest

from bot_host.edge import host as host_mod
from bot_host.edge import pump as pump_mod
from bot_host.ledger.control import Control
from bot_host.units import model_proxy, vefaas_cells
from bot_host.units import runtime as runtime_mod
from bot_host.units import sentinel as sentinel_mod
from deerflow.community.vefaas_sandbox import VeFaaSClient
from deerflow.community.vefaas_sandbox import provider as provider_mod
from deerflow.community.vefaas_sandbox.provider import (
    META_KEY_PROVIDER,
    META_KEY_SANDBOX_ID,
    META_VAL_PROVIDER,
    _VeFaaSShutdownIncompleteError,
)
from deerflow.utils.provider_credentials import REDACTION_MARKER

pytestmark = pytest.mark.skipif(
    not vefaas_cells.HAS_VEFAAS_S5_CONTRACT,
    reason='needs DeerFlow PR #10139 (veFaaS S5 contract)',
)


class FakeAioSandbox:
    """In-memory stand-in for AioSandbox recording data-plane calls and workspace/outputs trees."""

    def __init__(
        self,
        id: str,
        base_url: str,
        request_headers: dict[str, str] | None = None,
        default_command_timeout: float | None = None,
        lark_cli_broker: bool | None = None,
    ) -> None:
        self.id = id
        self.base_url = base_url
        self.request_headers = dict(request_headers or {})
        self.default_command_timeout = default_command_timeout
        self.lark_cli_broker = lark_cli_broker
        self.commands: list[str] = []
        self.uploaded_files: dict[str, bytes] = {}
        self.remote_workspace: dict[str, bytes] = {}
        self.remote_outputs: dict[str, bytes] = {}
        self.downloads: list[str] = []
        self.closed = False

    def execute_command(self, command: str) -> str:
        self.commands.append(command)
        if command == provider_mod._BOOTSTRAP_COMMAND:
            return f'{provider_mod._BOOTSTRAP_OK_MARKER}\n'
        if 'INIT_MARKER:' in command:
            marker = self.uploaded_files.get(provider_mod._INIT_MARKER_PATH)
            if marker is not None:
                return f"INIT_MARKER:{marker.decode('utf-8').strip()}\n"
            return 'INIT_MARKER:MISSING\n'
        if 'UPLOAD_OK' in command:
            return 'UPLOAD_OK\n'
        if 'find /mnt/user-data/workspace' in command:
            return '\n'.join(self.remote_workspace)
        if 'find /mnt/user-data/outputs' in command:
            return '\n'.join(self.remote_outputs)
        return ''

    def update_file(self, path: str, content: bytes) -> None:
        self.uploaded_files[path] = content

    def download_file(self, path: str, *, max_bytes: int | None = None) -> bytes:
        self.downloads.append(path)
        if path in self.remote_workspace:
            data = self.remote_workspace[path]
        else:
            data = self.remote_outputs[path]
        if max_bytes is not None and len(data) > max_bytes:
            raise ValueError('download exceeded max_bytes')
        return data

    def release_command_scope(self, scope_id: str) -> None:
        del scope_id

    def close(self) -> None:
        self.closed = True


class FakeVeFaaSServer:
    """In-memory BytePlus/Volcengine veFaaS OpenAPI simulator for httpx.MockTransport."""

    def __init__(self) -> None:
        self.sandboxes: dict[str, dict[str, Any]] = {}
        self.snapshots: dict[str, dict[str, Any]] = {}
        self.requests: list[tuple[str, dict[str, Any]]] = []
        self.events: list[str] = []
        self.next_seq = 1
        self.create_timeout = False
        self.kill_error: tuple[int, str, str] | None = None
        self.describe_after_kill_keeps_running = False
        self.describe_error: tuple[int, str, str] | None = None
        self.fail_snapshot_ids: set[str] = set()

    def handler(self, request: httpx.Request) -> httpx.Response:
        action = request.url.params.get('Action', '')
        assert request.url.params.get('Version') == '2024-06-06'
        assert request.headers.get('Authorization', '').startswith('HMAC-SHA256 Credential=')
        payload = json.loads(request.content.decode('utf-8'))
        self.requests.append((action, payload))

        if action == 'CreateSandbox':
            self.events.append('CreateSandbox')
            if self.create_timeout:
                raise httpx.ReadTimeout('CreateSandbox timed out', request=request)
            remote_id = f'vefaas-sb-{self.next_seq}'
            self.next_seq += 1
            self.sandboxes[remote_id] = {
                'Id': remote_id,
                'FunctionId': payload['FunctionId'],
                'Status': 'Running',
                'Pending': False,
                'Metadata': dict(payload.get('Metadata') or {}),
                'InstanceTosMountConfig': payload.get('InstanceTosMountConfig'),
            }
            return httpx.Response(
                200,
                json={'ResponseMetadata': {'RequestId': 'req-create'}, 'Result': {'SandboxId': remote_id}},
            )

        if action == 'DescribeSandbox':
            remote_id = payload['SandboxId']
            self.events.append(f'DescribeSandbox:{remote_id}')
            if self.describe_error is not None:
                code, err_code, err_msg = self.describe_error
                return httpx.Response(
                    code,
                    json={'ResponseMetadata': {'RequestId': 'req-desc-err', 'Error': {'Code': err_code, 'Message': err_msg}}},
                )
            record = self.sandboxes.get(remote_id)
            if record is None:
                return httpx.Response(
                    404,
                    json={'ResponseMetadata': {'RequestId': 'req-404', 'Error': {'Code': 'SandboxNotFound', 'Message': 'not found'}}},
                )
            return httpx.Response(
                200,
                json={
                    'ResponseMetadata': {'RequestId': 'req-desc'},
                    'Result': {
                        'Id': record['Id'],
                        'FunctionId': record['FunctionId'],
                        'Status': record['Status'],
                        'Pending': record['Pending'],
                        'MetadataList': [{'MetaKey': k, 'MetaValue': v} for k, v in record['Metadata'].items()],
                    },
                },
            )

        if action == 'ListSandboxes':
            self.events.append('ListSandboxes')
            wanted = payload.get('Metadata') or {}
            items = [
                {
                    'Id': rec['Id'],
                    'FunctionId': rec['FunctionId'],
                    'Status': rec['Status'],
                    'Pending': rec['Pending'],
                    'Metadata': dict(rec['Metadata']),
                }
                for rec in self.sandboxes.values()
                if rec['FunctionId'] == payload['FunctionId']
                and all(rec['Metadata'].get(k) == v for k, v in wanted.items())
            ]
            return httpx.Response(
                200,
                json={'ResponseMetadata': {'RequestId': 'req-list'}, 'Result': {'Sandboxes': items, 'Total': len(items)}},
            )

        if action == 'KillSandbox':
            remote_id = payload['SandboxId']
            self.events.append(f'KillSandbox:{remote_id}')
            if self.kill_error is not None:
                code, err_code, err_msg = self.kill_error
                return httpx.Response(
                    code,
                    json={'ResponseMetadata': {'RequestId': 'req-kill-err', 'Error': {'Code': err_code, 'Message': err_msg}}},
                )
            if not self.describe_after_kill_keeps_running:
                self.sandboxes.pop(remote_id, None)
            return httpx.Response(200, json={'ResponseMetadata': {'RequestId': 'req-kill'}, 'Result': {}})

        if action == 'ListSandboxSnapshots':
            self.events.append('ListSandboxSnapshots')
            filters = payload.get('Filters') or []
            items = []
            for snap in self.snapshots.values():
                if snap['FunctionId'] != payload['FunctionId']:
                    continue
                matched = True
                for item in filters:
                    name = str(item.get('Name') or '')
                    values = [str(v) for v in (item.get('Values') or [])]
                    if name == 'Status' and values and str(snap.get('Status') or '') not in values:
                        matched = False
                        break
                    if name.startswith('Metadata.') and values:
                        mkey = name.removeprefix('Metadata.')
                        if str((snap.get('Metadata') or {}).get(mkey, '')) not in values:
                            matched = False
                            break
                if matched:
                    items.append(dict(snap))
            return httpx.Response(
                200,
                json={'ResponseMetadata': {'RequestId': 'req-snap-list'}, 'Result': {'Snapshots': items, 'Total': len(items)}},
            )

        if action == 'DeleteSandboxSnapshot':
            snap_id = payload['SnapshotId']
            self.events.append(f'DeleteSandboxSnapshot:{snap_id}')
            if snap_id in self.fail_snapshot_ids:
                return httpx.Response(
                    500,
                    json={'ResponseMetadata': {'RequestId': 'req-snap-err', 'Error': {'Code': 'InternalError', 'Message': 'snapshot delete boom'}}},
                )
            if snap_id not in self.snapshots:
                return httpx.Response(
                    404,
                    json={'ResponseMetadata': {'RequestId': 'req-snap-404', 'Error': {'Code': 'SnapshotNotFound', 'Message': 'not found'}}},
                )
            self.snapshots.pop(snap_id, None)
            return httpx.Response(
                200,
                json={'ResponseMetadata': {'RequestId': 'req-snap-del'}, 'Result': {'SnapshotId': snap_id}},
            )

        return httpx.Response(400, json={'ResponseMetadata': {'Error': {'Code': 'InvalidAction', 'Message': action}}})


def prepare_unit_thread(unit_root: Path, user_id: str = 'owner', thread_id: str = 'one') -> Path:
    base = unit_root / 'home/users' / user_id / 'threads' / thread_id / 'user-data'
    for sub in ('workspace', 'uploads', 'outputs'):
        (base / sub).mkdir(parents=True, exist_ok=True)
    return base


def make_offline_broker(
    monkeypatch: pytest.MonkeyPatch,
    state_dir: Path,
    *,
    server: FakeVeFaaSServer | None = None,
    aio_list: list[FakeAioSandbox] | None = None,
    admin_key: str = 'host-admin-secret-key-001',
    vefaas_overrides: dict[str, Any] | None = None,
    purge_storage: Any = None,
    max_cells: int = 4,
) -> tuple[vefaas_cells.Broker, FakeVeFaaSServer, list[FakeAioSandbox]]:
    fake_server = server or FakeVeFaaSServer()
    created_aio = aio_list if aio_list is not None else []

    def fake_aio_ctor(**kwargs: Any) -> FakeAioSandbox:
        inst = FakeAioSandbox(**kwargs)
        created_aio.append(inst)
        return inst

    monkeypatch.setattr(provider_mod, 'AioSandbox', fake_aio_ctor)
    monkeypatch.setattr(provider_mod, '_poll_sandbox_ready_backoff', lambda url, timeout=30, headers=None: True)
    monkeypatch.setattr(provider_mod, 'wait_for_sandbox_ready', lambda url, timeout=30, headers=None: True)

    access_key = 'AK-HOST-SECRET-111'
    secret_key = 'SK-HOST-SECRET-222'
    session_token = 'STS-HOST-SECRET-333'
    sandbox_token = 'SB-ACCESS-SECRET-444'
    overrides: dict[str, Any] = {
        'region': 'cn-beijing',
        'endpoint': 'https://open.volcengineapi.com',
        'function_id': 'fn-bots-s5',
        'sandbox_base_url': 'https://{sandbox_id}.sandbox.cn-beijing.volces.example',
        'access_key': access_key,
        'secret_key': secret_key,
        'session_token': session_token,
        'sandbox_access_token': sandbox_token,
        'ready_timeout': 5,
    }
    if vefaas_overrides:
        overrides.update(vefaas_overrides)

    client = VeFaaSClient(
        endpoint=str(overrides['endpoint']),
        region=str(overrides['region']),
        access_key=access_key,
        secret_key=secret_key,
        session_token=session_token,
        httpx_client=httpx.Client(transport=httpx.MockTransport(fake_server.handler)),
    )
    broker = vefaas_cells.Broker(
        state_dir=state_dir,
        quarantine_state_path=state_dir / 'vefaas_quarantine.json',
        admin_key=admin_key,
        client=client,
        vefaas_overrides=overrides,
        purge_storage=purge_storage,
        max_cells=max_cells,
    )
    return broker, fake_server, created_aio


def test_health_per_unit_scope_auth_isolation_and_secret_redaction(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, _ = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        heron_root = (tmp_path / 'units/heron').resolve()
        crane_root = (tmp_path / 'units/crane').resolve()
        prepare_unit_thread(heron_root, 'owner', 'one')
        prepare_unit_thread(crane_root, 'owner', 'one')

        heron_key = broker.admit(heron_root, owner_id='owner')
        crane_key = broker.admit(crane_root, owner_id='owner')

        unauth = httpx.Client(base_url=broker.url, trust_env=False)
        heron_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': heron_key}, trust_env=False)
        crane_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': crane_key}, trust_env=False)
        admin_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': broker.admin_key}, trust_env=False)

        assert unauth.get('/health').json() == {'status': 'ok'}
        assert unauth.get('/api/sandboxes').status_code == 401
        assert httpx.get(f'{broker.url}/api/sandboxes', headers={'X-API-Key': 'wrong'}, trust_env=False).status_code == 401

        created = heron_api.post(
            '/api/sandboxes',
            json={'sandbox_id': 'probe', 'user_id': 'owner', 'thread_id': 'one', 'max_bash_sessions': 16},
        )
        assert created.status_code == 200
        info = created.json()
        assert info['sandbox_id'] == 'probe'
        assert info['container_id'] == 'vefaas-sb-1'
        assert info['status'] == 'Running'
        assert info['max_bash_sessions'] == 16
        assert info['sandbox_url'] == 'https://vefaas-sb-1.sandbox.cn-beijing.volces.example'

        # Idempotent acquire on active scope returns the same remote container_id.
        again = heron_api.post('/api/sandboxes', json={'sandbox_id': 'probe', 'user_id': 'owner', 'thread_id': 'one'})
        assert again.status_code == 200
        assert again.json()['container_id'] == 'vefaas-sb-1'
        assert heron_api.get('/api/sandboxes').json()['count'] == 1
        assert heron_api.get('/api/sandboxes/probe').json()['container_id'] == 'vefaas-sb-1'
        assert heron_api.get('/api/sandboxes/probe/presence').json() == {
            'sandbox_id': 'probe',
            'exists': True,
            'container_id': 'vefaas-sb-1',
        }

        # Neighbour unit crane is strictly isolated despite identical user_id, thread_id, and sandbox_id.
        assert crane_api.get('/api/sandboxes').json() == {'sandboxes': [], 'count': 0}
        assert crane_api.get('/api/sandboxes/probe').status_code == 404
        assert crane_api.get('/api/sandboxes/probe').json() == {'detail': 'absent'}
        assert crane_api.get('/api/sandboxes/probe/presence').json() == {
            'sandbox_id': 'probe',
            'exists': False,
            'container_id': None,
        }
        assert crane_api.delete('/api/sandboxes/probe').status_code == 200
        assert heron_api.get('/api/sandboxes/probe/presence').json()['exists'] is True

        # Privilege boundary: unit CELL_KEY and unauthenticated callers NEVER authorize admin endpoints.
        heron_scope = vefaas_cells.scope(heron_root)
        assert unauth.delete(f'/api/units/{heron_scope}').status_code == 401
        assert heron_api.delete(f'/api/units/{heron_scope}').status_code == 403
        assert crane_api.delete(f'/api/units/{heron_scope}').status_code == 403
        assert heron_api.post(f'/api/units/{heron_scope}/drain').status_code == 403
        assert unauth.delete('/api/sandboxes/probe/recovery', params={'pod_uid': 'vefaas-sb-1'}).status_code == 401
        assert heron_api.delete('/api/sandboxes/probe/recovery', params={'pod_uid': 'vefaas-sb-1'}).status_code == 403

        # Secret redaction: upstream error echoing cloud SK, AK, session token, or admin key is scrubbed.
        leaked_msg = f'boom SK-HOST-SECRET-222 AK-HOST-SECRET-111 {broker.admin_key} {heron_key}'
        server.describe_error = (503, 'ServiceUnavailable', leaked_msg)
        err_resp = heron_api.get('/api/sandboxes/probe/presence')
        assert err_resp.status_code == 502
        assert err_resp.json()['detail'] == 'upstream_unavailable'
        raw_err = err_resp.text
        for secret in ('SK-HOST-SECRET-222', 'AK-HOST-SECRET-111', 'STS-HOST-SECRET-333', 'SB-ACCESS-SECRET-444', broker.admin_key, heron_key):
            assert secret not in raw_err
        assert REDACTION_MARKER in raw_err
        server.describe_error = None

        # Unit environment isolation: VeFaaSCellRuntime passes ONLY CELL_KEY and CELL_URL, never cloud AK/SK or ADMIN_KEY.
        unit_rt = runtime_mod.VeFaaSCellRuntime(heron_root)
        unit_rt.broker_override = broker
        unit_env: dict[str, str] = {}
        edits = unit_rt._brokered(unit_env)
        assert set(unit_env) >= {'CELL_KEY', 'CELL_URL'}
        assert unit_env['CELL_KEY'] != broker.admin_key
        assert all(s not in json.dumps(unit_env) for s in ('AK-HOST-SECRET-111', 'SK-HOST-SECRET-222', broker.admin_key))
        assert any('provisioner_url: $CELL_URL' in new for _, new in edits)

        # scrub_cloud_env removes cloud credentials from os.environ.
        monkeypatch.setenv('VOLC_ACCESSKEY', 'temp-ak')
        monkeypatch.setenv('BYTEPLUS_SECRET_ACCESS_KEY', 'temp-sk')
        monkeypatch.setenv('BOT_VEFAAS_ADMIN_KEY', 'temp-admin')
        vefaas_cells.scrub_cloud_env()
        assert 'VOLC_ACCESSKEY' not in os.environ
        assert 'BYTEPLUS_SECRET_ACCESS_KEY' not in os.environ
        assert 'BOT_VEFAAS_ADMIN_KEY' not in os.environ

        # Admin recovery with wrong generation fails 409 without killing active vefaas-sb-1.
        wrong_rec = admin_api.delete(
            '/api/sandboxes/probe/recovery',
            params={'pod_uid': 'vefaas-sb-999', 'unit_scope': heron_scope},
        )
        assert wrong_rec.status_code == 409
        assert 'vefaas-sb-1' in server.sandboxes
    finally:
        broker.close()


def test_hostile_extra_mounts_ignored_and_path_traversal_symlinks_rejected_422(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, _, created_aio = make_offline_broker(monkeypatch, tmp_path / 'state', max_cells=2)
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        (unit_root / 'db').mkdir(parents=True)
        (unit_root / 'db/deerflow.db').write_text('SENSITIVE-HOST-DB', encoding='utf-8')
        (user_data / 'workspace/hello.txt').write_text('safe-workspace', encoding='utf-8')

        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)
        base_req = {'sandbox_id': 'probe', 'user_id': 'owner', 'thread_id': 'one'}

        for bad in (
            {'thread_id': '../one'},
            {'thread_id': 'a/b'},
            {'thread_id': None},
            {'user_id': '../owner'},
            {'user_id': 'someone-else'},
            {'sandbox_id': '../escape'},
            {'sandbox_id': 'a/b'},
            {'sandbox_id': ''},
            {'max_bash_sessions': 0},
            {'max_bash_sessions': 201},
            {'max_shell_sessions': True},
        ):
            resp = api.post('/api/sandboxes', json={**base_req, **bad})
            assert resp.status_code == 422, (bad, resp.text)

        # Foreign user directory even if planted inside home/users/attacker is rejected when owner_id is pinned.
        prepare_unit_thread(unit_root, 'attacker', 'one')
        assert api.post('/api/sandboxes', json={**base_req, 'user_id': 'attacker'}).status_code == 422

        # Symlinked workspace directory is rejected with 422.
        sym_base = unit_root / 'home/users/owner/threads/sym/user-data'
        for name in ('uploads', 'outputs'):
            (sym_base / name).mkdir(parents=True)
        (sym_base / 'workspace').symlink_to(unit_root / 'db')
        assert api.post('/api/sandboxes', json={**base_req, 'thread_id': 'sym'}).status_code == 422

        # Hostile extra_mounts attempting to smuggle unit.root/db are completely ignored.
        hostile_req = {
            **base_req,
            'extra_mounts': [
                {'host_path': str(unit_root / 'db'), 'container_path': '/mnt/user-data/workspace', 'read_only': False},
                {'host_path': '/etc', 'container_path': '/mnt/skills/public', 'read_only': True},
            ],
        }
        ok = api.post('/api/sandboxes', json=hostile_req)
        assert ok.status_code == 200
        aio = created_aio[0]
        tar_bytes = next(data for path, data in aio.uploaded_files.items() if path.endswith('.tar.gz'))
        with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode='r:gz') as archive:
            names = set(archive.getnames())
            extracted_bytes = b''.join(
                archive.extractfile(m).read()  # type: ignore[union-attr]
                for m in archive.getmembers()
                if m.isfile()
            )
        assert names == {'workspace/hello.txt'}
        assert b'SENSITIVE-HOST-DB' not in extracted_bytes

        # Rebinding an active sandbox_id to a different thread is rejected with 422.
        prepare_unit_thread(unit_root, 'owner', 'two')
        assert api.post('/api/sandboxes', json={'sandbox_id': 'probe', 'user_id': 'owner', 'thread_id': 'two'}).status_code == 422

        # MAX_CELLS cap returns 429 once limit (2) is reached.
        assert api.post('/api/sandboxes', json={'sandbox_id': 'probe-2', 'user_id': 'owner', 'thread_id': 'two'}).status_code == 200
        prepare_unit_thread(unit_root, 'owner', 'three')
        assert api.post('/api/sandboxes', json={'sandbox_id': 'probe-3', 'user_id': 'owner', 'thread_id': 'three'}).status_code == 429
    finally:
        broker.close()


def test_workspace_outputs_round_trip_sync_and_503_drain_incomplete_while_mirroring(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, created_aio = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        (user_data / 'uploads/input.csv').write_bytes(b'id,val\n1,42\n')
        (user_data / 'workspace/seed.py').write_bytes(b'SEED = 1\n')

        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)
        admin_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': broker.admin_key}, trust_env=False)
        u_scope = vefaas_cells.scope(unit_root)

        assert broker.provider._config['lifecycle'] == 'request'
        assert broker.provider._config['sync_workspace_on_release'] is True

        resp = api.post('/api/sandboxes', json={'sandbox_id': 'run1', 'user_id': 'owner', 'thread_id': 'one'})
        assert resp.status_code == 200
        assert not any(action == 'ListSandboxes' for action, _ in server.requests)

        aio_1 = created_aio[0]
        aio_1.remote_workspace['/mnt/user-data/workspace/app/main.py'] = b"print('synced')\n"
        aio_1.remote_workspace['/mnt/user-data/workspace/Collide/a.txt'] = b'upper'
        aio_1.remote_workspace['/mnt/user-data/workspace/collide/a.txt'] = b'lower'
        aio_1.remote_outputs['/mnt/user-data/outputs/report.md'] = b'# Final Report\n'

        started = threading.Event()
        release_gate = threading.Event()
        orig_download = aio_1.download_file

        def gated_download(path: str, *, max_bytes: int | None = None) -> bytes:
            started.set()
            assert release_gate.wait(timeout=5)
            return orig_download(path, max_bytes=max_bytes)

        monkeypatch.setattr(aio_1, 'download_file', gated_download)

        with ThreadPoolExecutor(max_workers=1) as pool:
            delete_future = pool.submit(api.delete, '/api/sandboxes/run1')
            try:
                assert started.wait(timeout=5)
                # While mirroring is in progress, drain returns 503 drain_incomplete and unit delete fences with 409.
                drain_resp = admin_api.post(f'/api/units/{u_scope}/drain')
                assert drain_resp.status_code == 503
                assert drain_resp.json()['detail'] == 'drain_incomplete'

                with pytest.raises(_VeFaaSShutdownIncompleteError):
                    broker.revoke_and_drain(unit_root)

                fenced_del = admin_api.delete(f'/api/units/{u_scope}')
                assert fenced_del.status_code == 409
                assert fenced_del.json()['detail'] == 'writer_fenced'
                assert len(server.sandboxes) == 1
            finally:
                release_gate.set()
            del_resp = delete_future.result(timeout=5)

        assert del_resp.status_code == 200
        assert server.sandboxes == {}
        assert (user_data / 'workspace/app/main.py').read_bytes() == b"print('synced')\n"
        assert (user_data / 'outputs/report.md').read_bytes() == b'# Final Report\n'
        assert not (user_data / 'workspace/Collide').exists()
        assert not (user_data / 'workspace/collide').exists()

        # Re-admit unit for next boot and confirm round-trip upload tar includes mirrored workspace + outputs + uploads.
        key_2 = broker.admit(unit_root, owner_id='owner')
        api_2 = httpx.Client(base_url=broker.url, headers={'X-API-Key': key_2}, trust_env=False)
        resp_2 = api_2.post('/api/sandboxes', json={'sandbox_id': 'run1', 'user_id': 'owner', 'thread_id': 'one'})
        assert resp_2.status_code == 200
        aio_2 = created_aio[1]
        tar_bytes = next(data for path, data in aio_2.uploaded_files.items() if path.endswith('.tar.gz'))
        with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode='r:gz') as archive:
            restored_names = set(archive.getnames())
        assert {'uploads/input.csv', 'workspace/seed.py', 'workspace/app/main.py', 'outputs/report.md'} <= restored_names
        assert api_2.delete('/api/sandboxes/run1').status_code == 200
    finally:
        broker.close()


def test_create_and_kill_timeouts_persist_quarantine_across_restart_and_recovery_clears(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / 'state'
    qpath = state_dir / 'vefaas_quarantine.json'
    unit_root = (tmp_path / 'units/heron').resolve()
    prepare_unit_thread(unit_root, 'owner', 'one')
    u_scope = vefaas_cells.scope(unit_root)
    expected_scoped_id = vefaas_cells.scoped_sandbox_id(u_scope, 'probe')
    req_payload = {'sandbox_id': 'probe', 'user_id': 'owner', 'thread_id': 'one'}

    # ── Part 1: CreateSandbox timeout -> 502 + persisted scope fence across Broker restart ──
    server = FakeVeFaaSServer()
    server.create_timeout = True
    broker_1, _, _ = make_offline_broker(monkeypatch, state_dir, server=server)
    try:
        key_1 = broker_1.admit(unit_root, owner_id='owner')
        api_1 = httpx.Client(base_url=broker_1.url, headers={'X-API-Key': key_1}, trust_env=False)
        r_to = api_1.post('/api/sandboxes', json=req_payload)
        assert r_to.status_code == 502
        assert r_to.json()['detail'] == 'upstream_unavailable'
        assert qpath.exists() and (qpath.stat().st_mode & 0o777) == 0o600
        assert json.loads(qpath.read_text())['scopes'] == [expected_scoped_id]
    finally:
        broker_1.close()

    # Restart a brand-new Broker reading persisted quarantine_state_path + .scopes.json.
    server.create_timeout = False
    server.requests.clear()
    broker_2, _, _ = make_offline_broker(monkeypatch, state_dir, server=server)
    try:
        key_2 = broker_2.admit(unit_root, owner_id='owner')
        api_2 = httpx.Client(base_url=broker_2.url, headers={'X-API-Key': key_2}, trust_env=False)
        admin_2 = httpx.Client(base_url=broker_2.url, headers={'X-API-Key': broker_2.admin_key}, trust_env=False)

        # Both acquire and unit deletion fail closed with 409 writer_fenced across restart (no duplicate CreateSandbox).
        fenced_acq = api_2.post('/api/sandboxes', json=req_payload)
        assert fenced_acq.status_code == 409
        assert fenced_acq.json()['detail'] == 'writer_fenced'
        assert fenced_acq.json()['sandbox_id'] == expected_scoped_id
        assert not any(a == 'CreateSandbox' for a, _ in server.requests)

        fenced_unit_del = admin_2.delete(f'/api/units/{u_scope}')
        assert fenced_unit_del.status_code == 409
        assert fenced_unit_del.json()['detail'] == 'writer_fenced'

        # Delayed orphan materializes remotely; wrong pod_uid is rejected with 409 without killing the orphan.
        server.sandboxes['vefaas-orphan-1'] = {
            'Id': 'vefaas-orphan-1',
            'FunctionId': 'fn-bots-s5',
            'Status': 'Running',
            'Pending': False,
            'Metadata': {
                META_KEY_PROVIDER: META_VAL_PROVIDER,
                META_KEY_SANDBOX_ID: expected_scoped_id,
                vefaas_cells.META_KEY_UNIT_SCOPE: u_scope,
                vefaas_cells.META_KEY_REQUEST_SANDBOX_ID: 'probe',
            },
        }
        assert admin_2.delete(f'/api/sandboxes/{expected_scoped_id}/recovery').status_code == 409
        mismatch = admin_2.delete(f'/api/sandboxes/{expected_scoped_id}/recovery', params={'pod_uid': 'wrong-uid'})
        assert mismatch.status_code == 409
        assert 'vefaas-orphan-1' in server.sandboxes

        # Matching pod_uid kills orphan, confirms DescribeSandbox absent, and clears persisted quarantine.
        cleared = admin_2.delete(f'/api/sandboxes/{expected_scoped_id}/recovery', params={'pod_uid': 'vefaas-orphan-1'})
        assert cleared.status_code == 200
        assert cleared.json() == {'sandbox_id': expected_scoped_id, 'generation': 'vefaas-orphan-1', 'cleared': True}
        assert json.loads(qpath.read_text()) == {'remote_ids': {}, 'scopes': [], 'version': 1}

        # Step 1 of the earlier `DELETE /api/units/{u_scope}` permanently revoked `key_2`; re-admit for a new boot.
        assert api_2.post('/api/sandboxes', json=req_payload).status_code == 401
        key_2b = broker_2.admit(unit_root, owner_id='owner')
        api_2 = httpx.Client(base_url=broker_2.url, headers={'X-API-Key': key_2b}, trust_env=False)

        # ── Part 2: KillSandbox timeout -> 409 writer_fenced + persisted remote_ids across restart ──
        created = api_2.post('/api/sandboxes', json=req_payload)
        assert created.status_code == 200
        remote_id = created.json()['container_id']

        server.kill_error = (504, 'GatewayTimeout', 'KillSandbox timed out')
        del_fenced = api_2.delete('/api/sandboxes/probe')
        assert del_fenced.status_code == 409
        assert del_fenced.json()['detail'] == 'writer_fenced'
        assert del_fenced.json()['remote_ids'] == [remote_id]
        assert json.loads(qpath.read_text())['remote_ids'] == {expected_scoped_id: [remote_id]}
    finally:
        broker_2.close()

    # Restart Broker 3: verify persisted remote_id fence still blocks acquire until recovery confirms absence.
    broker_3, _, _ = make_offline_broker(monkeypatch, state_dir, server=server)
    try:
        key_3 = broker_3.admit(unit_root, owner_id='owner')
        api_3 = httpx.Client(base_url=broker_3.url, headers={'X-API-Key': key_3}, trust_env=False)
        admin_3 = httpx.Client(base_url=broker_3.url, headers={'X-API-Key': broker_3.admin_key}, trust_env=False)

        still_fenced = api_3.post('/api/sandboxes', json=req_payload)
        assert still_fenced.status_code == 409
        assert still_fenced.json()['remote_ids'] == [remote_id]

        # Recovery while KillSandbox still times out returns 409 and retains fence.
        rec_fail = admin_3.delete('/api/sandboxes/probe/recovery', params={'pod_uid': remote_id})
        assert rec_fail.status_code == 409

        # Once KillSandbox succeeds and DescribeSandbox confirms absence, recovery returns 200 and unfences.
        server.kill_error = None
        rec_ok = admin_3.delete('/api/sandboxes/probe/recovery', params={'pod_uid': remote_id})
        assert rec_ok.status_code == 200
        assert rec_ok.json() == {'sandbox_id': 'probe', 'generation': remote_id, 'cleared': True}
        assert json.loads(qpath.read_text())['remote_ids'] == {}

        fresh = api_3.post('/api/sandboxes', json=req_payload)
        assert fresh.status_code == 200
        assert fresh.json()['container_id'] != remote_id
        assert api_3.delete('/api/sandboxes/probe').status_code == 200
    finally:
        broker_3.close()


def test_delete_unit_endpoint_strict_6_step_order_and_partial_failure_retry(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    server = FakeVeFaaSServer()
    purged_prefixes: list[str | None] = []

    def record_purge(prefix: str | None) -> None:
        server.events.append(f'PurgeStorage:{prefix}')
        purged_prefixes.append(prefix)

    broker, _, _ = make_offline_broker(
        monkeypatch,
        tmp_path / 'state',
        server=server,
        vefaas_overrides={'tos_mount': {'enabled': True, 'bucket': 'bot-bucket', 'prefix': 'units'}},
        purge_storage=record_purge,
    )
    try:
        heron_root = (tmp_path / 'units/heron').resolve()
        crane_root = (tmp_path / 'units/crane').resolve()
        prepare_unit_thread(heron_root, 'owner', 'one')
        prepare_unit_thread(crane_root, 'owner', 'one')

        heron_key = broker.admit(heron_root, owner_id='owner')
        crane_key = broker.admit(crane_root, owner_id='owner')
        heron_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': heron_key}, trust_env=False)
        crane_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': crane_key}, trust_env=False)
        admin_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': broker.admin_key}, trust_env=False)

        heron_sb = heron_api.post('/api/sandboxes', json={'sandbox_id': 'probe', 'user_id': 'owner', 'thread_id': 'one'}).json()
        crane_sb = crane_api.post('/api/sandboxes', json={'sandbox_id': 'probe', 'user_id': 'owner', 'thread_id': 'one'}).json()

        heron_u_scope = vefaas_cells.scope(heron_root)
        crane_u_scope = vefaas_cells.scope(crane_root)
        heron_s_id = heron_sb['scoped_sandbox_id']
        crane_s_id = crane_sb['scoped_sandbox_id']

        server.snapshots['snap-heron-1'] = {
            'SnapshotId': 'snap-heron-1',
            'SandboxId': heron_sb['container_id'],
            'FunctionId': 'fn-bots-s5',
            'Status': 'Ready',
            'CreatedAt': '2026-12-30T01:00:00Z',
            'Metadata': {
                META_KEY_PROVIDER: META_VAL_PROVIDER,
                META_KEY_SANDBOX_ID: heron_s_id,
                vefaas_cells.META_KEY_UNIT_SCOPE: heron_u_scope,
            },
        }
        server.snapshots['snap-heron-2'] = {
            'SnapshotId': 'snap-heron-2',
            'SandboxId': heron_sb['container_id'],
            'FunctionId': 'fn-bots-s5',
            'Status': 'Ready',
            'CreatedAt': '2026-12-30T02:00:00Z',
            'Metadata': {
                META_KEY_PROVIDER: META_VAL_PROVIDER,
                META_KEY_SANDBOX_ID: heron_u_scope,
            },
        }
        server.snapshots['snap-crane-1'] = {
            'SnapshotId': 'snap-crane-1',
            'SandboxId': crane_sb['container_id'],
            'FunctionId': 'fn-bots-s5',
            'Status': 'Ready',
            'CreatedAt': '2026-12-30T03:00:00Z',
            'Metadata': {
                META_KEY_PROVIDER: META_VAL_PROVIDER,
                META_KEY_SANDBOX_ID: crane_s_id,
                vefaas_cells.META_KEY_UNIT_SCOPE: crane_u_scope,
            },
        }

        # Partial failure 1: DescribeSandbox after KillSandbox reports still Running -> 409 writer_fenced.
        # Step 1 (CELL_KEY revocation) already ran, while snapshots and storage remain untouched.
        server.events.clear()
        server.describe_after_kill_keeps_running = True
        attempt_1 = admin_api.delete(f'/api/units/{heron_u_scope}')
        assert attempt_1.status_code == 409
        assert attempt_1.json()['detail'] == 'writer_fenced'
        assert heron_api.get('/api/sandboxes').status_code == 401  # Step 1 revoked CELL_KEY immediately!
        assert 'snap-heron-1' in server.snapshots and 'snap-heron-2' in server.snapshots
        assert purged_prefixes == []

        # Partial failure 2: Sandbox confirmed absent, snap-heron-1 deleted, snap-heron-2 fails 500 -> 502, no purge.
        server.describe_after_kill_keeps_running = False
        server.fail_snapshot_ids.add('snap-heron-2')
        attempt_2 = admin_api.delete(f'/api/units/{heron_u_scope}')
        assert attempt_2.status_code == 502
        assert attempt_2.json()['detail'] == 'upstream_unavailable'
        assert heron_sb['container_id'] not in server.sandboxes
        assert 'snap-heron-1' not in server.snapshots
        assert 'snap-heron-2' in server.snapshots
        assert 'snap-crane-1' in server.snapshots
        assert purged_prefixes == []

        # Retry 3: Remaining snapshot deleted -> Step 6 purges scoped storage prefix -> 200 structured receipt.
        server.fail_snapshot_ids.clear()
        server.events.clear()
        attempt_3 = admin_api.delete(f'/api/units/{heron_u_scope}')
        assert attempt_3.status_code == 200
        receipt = attempt_3.json()
        assert receipt == {
            'sandbox_id': heron_u_scope,
            'killed_remote_ids': [],
            'deleted_snapshot_ids': ['snap-heron-2'],
            'storage_prefix': f's3://bot-bucket/units/{heron_u_scope}/',
            'storage_purged': True,
        }
        # Verify DeleteSandboxSnapshot completed BEFORE PurgeStorage in event trace.
        del_idx = server.events.index('DeleteSandboxSnapshot:snap-heron-2')
        purge_idx = server.events.index(f'PurgeStorage:s3://bot-bucket/units/{heron_u_scope}/')
        assert del_idx < purge_idx
        assert broker.residue(heron_root) == []

        # Neighbour crane's sandbox, key, and snapshot remain completely untouched.
        assert crane_sb['container_id'] in server.sandboxes
        assert 'snap-crane-1' in server.snapshots
        assert crane_api.get('/api/sandboxes/probe/presence').json()['exists'] is True
    finally:
        broker.close()


def test_vefaas_cell_runtime_drain_order_and_keeps_bot_blocked_on_fenced_stop_and_delete(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    server = FakeVeFaaSServer()
    purged: list[str | None] = []
    broker, _, created_aio = make_offline_broker(
        monkeypatch,
        tmp_path / 'state',
        server=server,
        vefaas_overrides={'tos_mount': {'enabled': False, 'bucket': 'unused'}},
        purge_storage=lambda prefix: purged.append(prefix),
    )
    vefaas_cells.use_shared(broker)
    trace: list[str] = []

    class FakeUnitGateway(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            pass

        def do_POST(self) -> None:
            if self.path == '/api/lifecycle/drain':
                trace.append('begin_drain')
                body = b'{"status":"draining"}'
            elif self.path == '/api/lifecycle/wait-drained':
                trace.append('wait_drained')
                body = b'{"outcome":"drained"}'
            else:
                body = b'{}'
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    gw = http.server.ThreadingHTTPServer(('127.0.0.1', 0), FakeUnitGateway)
    gw.daemon_threads = True
    threading.Thread(target=gw.serve_forever, daemon=True).start()

    store = Control(tmp_path / 'control-root')
    sentinel = sentinel_mod.Sentinel(store)
    orig_sentinel_revoke = sentinel.revoke

    def traced_sentinel_revoke(root: Path) -> None:
        trace.append('revoke_WRITE_KEY')
        orig_sentinel_revoke(root)

    monkeypatch.setattr(sentinel, 'revoke', traced_sentinel_revoke)

    orig_revoke_key_scope = broker.revoke_key_for_scope

    def traced_revoke_cell_key(u_scope: str, *, close_sockets: bool = False) -> None:
        trace.append('revoke_CELL_KEY')
        orig_revoke_key_scope(u_scope, close_sockets=close_sockets)

    monkeypatch.setattr(broker, 'revoke_key_for_scope', traced_revoke_cell_key)
    monkeypatch.setattr(
        model_proxy,
        'shared',
        lambda: type(
            'FakeModelProxy',
            (),
            {
                'model': 'fake-model',
                'port': 59999,
                'admit': lambda _self, _root: 'fake-model-key',
                'revoke': lambda _self, _root: trace.append('revoke_MODEL_KEY'),
            },
        )(),
    )

    try:
        # ── Part A: Verify exact S3 drain -> pause key revocation & lease release ordering ──
        store.register('heron', 'chat')
        heron_root = (tmp_path / 'control-root/units/heron').resolve()
        user_data = prepare_unit_thread(heron_root, 'owner', 'bot-heron')
        unit = runtime_mod.VeFaaSCellRuntime(heron_root)
        unit.sentinel = sentinel
        unit.provision()
        unit.attach_volume()

        env: dict[str, str] = {}
        unit._brokered(env)
        unit.child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])
        unit.client = httpx.Client(base_url=f'http://127.0.0.1:{gw.server_port}', trust_env=False)
        unit.control = {}

        unit_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': env['CELL_KEY']}, trust_env=False)
        created = unit_api.post(
            '/api/sandboxes',
            json={'sandbox_id': 'turn1', 'user_id': 'owner', 'thread_id': 'bot-heron'},
        )
        assert created.status_code == 200
        created_aio[-1].remote_workspace['/mnt/user-data/workspace/note.txt'] = b'drained-ok'

        trace.clear()
        assert unit.drain() == 'drained'
        assert (user_data / 'workspace/note.txt').read_bytes() == b'drained-ok'
        assert server.sandboxes == {}
        assert unit.lease is not None  # .lock still held until pause() finishes child exit & key revocations!

        unit.pause()
        assert unit.lease is None
        assert trace.index('begin_drain') < trace.index('revoke_WRITE_KEY') < trace.index('wait_drained')
        assert trace.index('wait_drained') < trace.index('revoke_CELL_KEY') < trace.index('revoke_MODEL_KEY')

        # ── Part B: Fenced idle stop keeps Pump `blocked` with `.lock` writer lease HELD ──
        unit.attach_volume()
        cell_key_2 = broker.admit(heron_root, owner_id='owner')
        unit.child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])
        unit.client = httpx.Client()
        unit_api_2 = httpx.Client(base_url=broker.url, headers={'X-API-Key': cell_key_2}, trust_env=False)
        sb_2 = unit_api_2.post(
            '/api/sandboxes',
            json={'sandbox_id': 'turn2', 'user_id': 'owner', 'thread_id': 'bot-heron'},
        ).json()

        pump = pump_mod.Pump(store, 'heron', unit, idle=10)
        server.kill_error = (504, 'GatewayTimeout', 'kill timed out during stop')
        assert pump.stop_unit() is False
        assert pump.phase == 'blocked'
        assert pump.stop_token is not None
        assert 'stop not confirmed' in (pump.error or '')
        assert unit.lease is not None
        with pytest.raises(BlockingIOError):
            runtime_mod.exclusive(heron_root.with_suffix('.lock'))

        # Recovery clears fence -> confirm_stop succeeds and releases `.lock`.
        server.kill_error = None
        admin_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': broker.admin_key}, trust_env=False)
        rec = admin_api.delete('/api/sandboxes/turn2/recovery', params={'pod_uid': sb_2['container_id']})
        assert rec.status_code == 200
        assert pump.finish_idle_stop() is True
        assert pump.phase == 'stopped'
        assert unit.lease is None
        lock_probe = runtime_mod.exclusive(heron_root.with_suffix('.lock'))
        lock_probe.close()

        # ── Part C: Fenced Bot deletion keeps Bot `blocked`, `deleting=1`, and `.lock` held until recovery + retry ──
        store.register('crane', 'other')
        crane_root = (tmp_path / 'control-root/units/crane').resolve()
        prepare_unit_thread(crane_root, 'owner', 'bot-crane')
        crane_key = broker.admit(crane_root, owner_id='owner')
        crane_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': crane_key}, trust_env=False)
        crane_sb = crane_api.post(
            '/api/sandboxes',
            json={'sandbox_id': 'crane1', 'user_id': 'owner', 'thread_id': 'bot-crane'},
        ).json()

        heron_key_3 = broker.admit(heron_root, owner_id='owner')
        heron_api_3 = httpx.Client(base_url=broker.url, headers={'X-API-Key': heron_key_3}, trust_env=False)
        sb_3 = heron_api_3.post(
            '/api/sandboxes',
            json={'sandbox_id': 'turn3', 'user_id': 'owner', 'thread_id': 'bot-heron'},
        ).json()
        unit.purge_storage = lambda prefix: purged.append(prefix)

        store.begin_delete('heron')
        del_pump = pump_mod.Pump(store, 'heron', unit, idle=10)
        server.kill_error = (504, 'GatewayTimeout', 'kill timed out during delete')
        del_pump.delete()

        assert del_pump.phase == 'blocked'
        assert 'delete incomplete' in (del_pump.error or '')
        assert store.deleting('heron') is True
        assert any(row['bot'] == 'heron' for row in store.catalog())
        assert heron_root.exists()
        assert unit.lease is not None
        with pytest.raises(BlockingIOError):
            runtime_mod.exclusive(heron_root.with_suffix('.lock'))
        assert purged == []
        assert crane_sb['container_id'] in server.sandboxes

        # Operator clears fence via recovery -> retry delete succeeds cleanly with residue() == [].
        server.kill_error = None
        assert admin_api.delete('/api/sandboxes/turn3/recovery', params={'pod_uid': sb_3['container_id']}).status_code == 200
        del_pump.delete()

        assert del_pump.phase == 'deleted'
        assert del_pump.error is None
        assert not any(row['bot'] == 'heron' for row in store.catalog())
        assert not heron_root.exists()
        assert unit.lease is None
        assert unit.residue() == []
        assert len(purged) == 1
        # Neighbour crane remains untouched.
        assert crane_sb['container_id'] in server.sandboxes
        assert crane_api.get('/api/sandboxes/crane1/presence').json()['exists'] is True
    finally:
        gw.shutdown()
        gw.server_close()
        sentinel.close()
        store.close()
        vefaas_cells.reset_shared()


def test_host_delete_retry_reuses_held_lease_and_owner_revoke_invalidates_cell_key_immediately(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    server = FakeVeFaaSServer()
    broker, _, _ = make_offline_broker(monkeypatch, tmp_path / 'broker-state', server=server)
    vefaas_cells.use_shared(broker)
    monkeypatch.setattr(model_proxy, 'shared', lambda: None)

    service = host_mod.Host(tmp_path / 'host-state', backend='vefaas_cells', idle=60)
    try:
        assert 'bash' in service.available_tools()
        service.execute('register', 'heron', 'chat')
        worker = service.pumps['heron']
        heron_root = worker.runtime.root
        worker.runtime.provision()
        prepare_unit_thread(heron_root, 'owner', 'bot-heron')

        # Owner revocation immediately invalidates CELL_KEY without waiting for child stop.
        key_rev = broker.admit(heron_root, owner_id='owner')
        rev_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key_rev}, trust_env=False)
        assert rev_api.get('/api/sandboxes').status_code == 200
        worker.halted.clear()
        t = threading.Thread(target=worker.revoke, args=('subscription expired', worker.halted), daemon=True)
        t.start()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline and rev_api.get('/api/sandboxes').status_code != 401:
            time.sleep(0.02)
        assert rev_api.get('/api/sandboxes').status_code == 401
        worker.end_watch()
        t.join(timeout=2)
        worker.revoked.clear()
        worker.interrupted.clear()

        # Active remote sandbox experiences KillSandbox timeout when Host executes `delete`.
        key_del = broker.admit(heron_root, owner_id='owner')
        del_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key_del}, trust_env=False)
        sb = del_api.post('/api/sandboxes', json={'sandbox_id': 's1', 'user_id': 'owner', 'thread_id': 'bot-heron'}).json()
        server.kill_error = (504, 'GatewayTimeout', 'kill timed out')

        service.execute('delete', 'heron')
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and (service.pumps['heron'].is_alive() or service.pumps['heron'].phase != 'blocked'):
            time.sleep(0.02)

        blocked_worker = service.pumps['heron']
        assert blocked_worker.phase == 'blocked'
        assert blocked_worker.runtime.lease is not None
        assert del_api.get('/api/sandboxes').status_code == 401  # CELL_KEY already revoked at Step 1

        # Clear fence via admin recovery and retry `service.execute('delete', 'heron')` (reusing held lease without BlockingIOError).
        server.kill_error = None
        admin_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': broker.admin_key}, trust_env=False)
        assert admin_api.delete('/api/sandboxes/s1/recovery', params={'pod_uid': sb['container_id']}).status_code == 200

        service.execute('delete', 'heron')
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and any(r['bot'] == 'heron' for r in service.store.catalog()):
            time.sleep(0.02)
        service.tick()
        assert not any(r['bot'] == 'heron' for r in service.store.catalog())
        assert not heron_root.exists()
    finally:
        service.close()
        vefaas_cells.reset_shared()


def test_tos_mount_skips_host_mirroring_and_passes_scoped_bucket_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, created_aio = make_offline_broker(
        monkeypatch,
        tmp_path / 'state',
        vefaas_overrides={'tos_mount': {'enabled': True, 'bucket': 'bots-tos', 'prefix': 'prod'}},
    )
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        prepare_unit_thread(unit_root, 'owner', 'one')
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)

        created = api.post('/api/sandboxes', json={'sandbox_id': 'tos1', 'user_id': 'owner', 'thread_id': 'one'})
        assert created.status_code == 200
        s_id = created.json()['scoped_sandbox_id']
        remote_id = created.json()['container_id']
        tos_cfg = server.sandboxes[remote_id]['InstanceTosMountConfig']
        assert tos_cfg['Enable'] is True
        assert tos_cfg['TosMountPoints'][0]['BucketPath'] == f'/prod/{s_id}'

        created_aio[0].remote_workspace['/mnt/user-data/workspace/skip.txt'] = b'on-tos'
        created_aio[0].remote_outputs['/mnt/user-data/outputs/skip.out'] = b'on-tos'
        assert api.delete('/api/sandboxes/tos1').status_code == 200
        assert not any('find /mnt/user-data/' in cmd for cmd in created_aio[0].commands)
    finally:
        broker.close()


def test_corrupt_quarantine_or_scope_index_fails_closed_on_broker_startup(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    bad_q = tmp_path / 'bad-q-state'
    bad_q.mkdir(parents=True)
    (bad_q / 'vefaas_quarantine.json').write_text('{corrupt-json', encoding='utf-8')
    with pytest.raises(RuntimeError, match='Failed to load veFaaS quarantine state'):
        make_offline_broker(monkeypatch, bad_q)

    bad_idx = tmp_path / 'bad-idx-state'
    bad_idx.mkdir(parents=True)
    (bad_idx / 'vefaas_quarantine.json.scopes.json').write_text('{corrupt-scopes', encoding='utf-8')
    with pytest.raises(RuntimeError, match='Failed to load veFaaS unit scope index'):
        make_offline_broker(monkeypatch, bad_idx)


def test_deerflow_remote_sandbox_backend_wire_compatibility_with_vefaas_broker(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from deerflow.community.aio_sandbox import remote_backend as rb_mod

    monkeypatch.setattr(rb_mod, 'user_should_see_legacy_skills', lambda _uid: False)
    broker, server, _ = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        prepare_unit_thread(unit_root, 'owner', 'thread-1')
        cell_key = broker.admit(unit_root, owner_id='owner')

        backend = rb_mod.RemoteSandboxBackend(
            provisioner_url=broker.url,
            api_key=cell_key,
            max_bash_sessions=12,
            max_shell_sessions=8,
        )
        info = backend.create('thread-1', 'dfscope01', user_id='owner')
        assert info.sandbox_id == 'dfscope01'
        assert info.container_id == 'vefaas-sb-1'
        assert info.sandbox_url == 'https://vefaas-sb-1.sandbox.cn-beijing.volces.example'

        listed = backend.list_running()
        assert len(listed) == 1 and listed[0].sandbox_id == 'dfscope01'
        runtime_info = backend.inspect_runtime('dfscope01')
        assert runtime_info is not None and runtime_info.container_id == 'vefaas-sb-1'
        discovered = backend.discover('dfscope01')
        assert discovered is not None and discovered.container_id == 'vefaas-sb-1'

        backend.destroy(info)
        assert server.sandboxes == {}
        assert backend.is_absent('dfscope01') is True
    finally:
        broker.close()
