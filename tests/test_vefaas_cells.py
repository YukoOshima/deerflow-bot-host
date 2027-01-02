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
from deerflow.community.vefaas_sandbox import VeFaaSClient
from deerflow.community.vefaas_sandbox import provider as provider_mod
from deerflow.community.vefaas_sandbox.provider import (
    META_KEY_PROVIDER,
    META_KEY_SANDBOX_ID,
    META_VAL_PROVIDER,
    _VeFaaSShutdownIncompleteError,
)
from deerflow.utils.provider_credentials import REDACTION_MARKER

from bot_host.edge import host as host_mod
from bot_host.edge import pump as pump_mod
from bot_host.ledger.control import Control
from bot_host.units import model_proxy, vefaas_cells
from bot_host.units import runtime as runtime_mod
from bot_host.units import sentinel as sentinel_mod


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
        self.remote_modes: dict[str, int] = {}
        self.workspace_dir_exists: bool = True
        self.outputs_dir_exists: bool = True
        self.unpack_uploads: bool = False
        self.downloads: list[str] = []
        self.rescue_archives: dict[str, bytes] = {}
        self.listing_override: str | None = None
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
            if self.unpack_uploads:
                for path, content in list(self.uploaded_files.items()):
                    if path.endswith('.tar.gz'):
                        with tarfile.open(fileobj=io.BytesIO(content), mode='r:gz') as archive:
                            for member in archive.getmembers():
                                if not member.isfile():
                                    continue
                                data = archive.extractfile(member)
                                if data is None:
                                    continue
                                if member.name.startswith('workspace/'):
                                    self.remote_workspace[f'/mnt/user-data/{member.name}'] = data.read()
                                    self.remote_modes[f'/mnt/user-data/{member.name}'] = member.mode
                                elif member.name.startswith('outputs/'):
                                    self.remote_outputs[f'/mnt/user-data/{member.name}'] = data.read()
                                    self.remote_modes[f'/mnt/user-data/{member.name}'] = member.mode
            return 'UPLOAD_OK\n'
        if 'SYNC_LIST_BEGIN' in command:
            if self.listing_override is not None:
                return self.listing_override
            if '/mnt/user-data/workspace' in command:
                if 'if [ ! -d' in command and not self.workspace_dir_exists:
                    return ''
                items = self.remote_workspace if self.workspace_dir_exists else {}
            elif '/mnt/user-data/outputs' in command:
                if 'if [ ! -d' in command and not self.outputs_dir_exists:
                    return ''
                items = self.remote_outputs if self.outputs_dir_exists else {}
            else:
                items = {}
            body = '\n'.join(items)
            exec_body = '\n'.join(p for p in items if self.remote_modes.get(p, 0o644) & 0o100)
            return (
                f'DEERFLOW_VEFAAS_SYNC_LIST_BEGIN\n{body}\nDEERFLOW_VEFAAS_SYNC_LIST_OK\n'
                f'DEERFLOW_VEFAAS_SYNC_EXEC_BEGIN\n{exec_body}\nDEERFLOW_VEFAAS_SYNC_EXEC_OK\n'
            )
        if 'RESCUE_BEGIN' in command:
            import re

            match = re.search(r'rm -f ([^;\s]+)', command)
            tar_path = match.group(1).strip("'\"") if match else '/tmp/rescue.tar.gz'
            buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode='w:gz') as archive:
                for full_path, data in sorted({**self.remote_workspace, **self.remote_outputs}.items()):
                    rel = full_path.removeprefix('/mnt/user-data/')
                    info = tarfile.TarInfo(name=rel)
                    info.size = len(data)
                    archive.addfile(info, io.BytesIO(data))
            self.rescue_archives[tar_path] = buf.getvalue()
            return f'DEERFLOW_VEFAAS_RESCUE_BEGIN\n{tar_path}\nDEERFLOW_VEFAAS_RESCUE_OK\n'
        if 'find /mnt/user-data/workspace' in command:
            return '\n'.join(self.remote_workspace)
        if 'find /mnt/user-data/outputs' in command:
            return '\n'.join(self.remote_outputs)
        return ''

    def update_file(self, path: str, content: bytes) -> None:
        self.uploaded_files[path] = content

    def download_file(self, path: str, *, max_bytes: int | None = None) -> bytes:
        self.downloads.append(path)
        if path in self.rescue_archives:
            data = self.rescue_archives[path]
        elif path in self.remote_workspace:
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
    monkeypatch.setattr(provider_mod, '_poll_sandbox_ready_backoff', lambda url, timeout=30, headers=None: True, raising=False)
    monkeypatch.setattr(provider_mod, 'wait_for_sandbox_ready', lambda url, timeout=30, headers=None: True)
    monkeypatch.setattr(vefaas_cells, 'wait_for_sandbox_ready', lambda url, timeout=30, headers=None: True)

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
        assert info['sandbox_url'].startswith(f'{broker.url}/proxy/')
        assert 'SB-ACCESS-SECRET-444' not in json.dumps(info)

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
        aio_1.remote_workspace['/mnt/user-data/workspace/seed.py'] = b'SEED = 1\n'
        aio_1.remote_workspace['/mnt/user-data/workspace/app/main.py'] = b"print('synced')\n"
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
            'storage_prefixes': [
                f's3://bot-bucket/units/{heron_s_id}/',
                f's3://bot-bucket/units/{heron_u_scope}/',
            ],
            'storage_purged': True,
        }
        # Verify DeleteSandboxSnapshot completed BEFORE PurgeStorage of both sandbox and unit prefixes.
        del_idx = server.events.index('DeleteSandboxSnapshot:snap-heron-2')
        sbx_purge_idx = server.events.index(f'PurgeStorage:s3://bot-bucket/units/{heron_s_id}/')
        purge_idx = server.events.index(f'PurgeStorage:s3://bot-bucket/units/{heron_u_scope}/')
        assert del_idx < sbx_purge_idx < purge_idx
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
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline and (worker.revoked.is_set() or worker.phase != 'stopped'):
            time.sleep(0.02)
        assert not worker.revoked.is_set() and worker.phase == 'stopped'

        # Active remote sandbox experiences KillSandbox timeout when Host executes `delete`.
        key_del = broker.admit(heron_root, owner_id='owner')
        del_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key_del}, trust_env=False)
        sb_resp = del_api.post('/api/sandboxes', json={'sandbox_id': 's1', 'user_id': 'owner', 'thread_id': 'bot-heron'})
        assert sb_resp.status_code in (200, 201), sb_resp.text
        sb = sb_resp.json()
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
        assert info.sandbox_url.startswith(f'{broker.url}/proxy/')

        listed = backend.list_running()
        assert len(listed) == 1 and listed[0].sandbox_id == 'dfscope01'
        runtime_info = backend.inspect_runtime('dfscope01')
        assert runtime_info is not None and runtime_info.container_id == 'vefaas-sb-1'
        discovered = backend.discover('dfscope01')
        assert discovered is not None and discovered.container_id == 'vefaas-sb-1'
        assert discovered.sandbox_url == info.sandbox_url

        backend.destroy(info)
        assert server.sandboxes == {}
        assert backend.is_absent('dfscope01') is True
    finally:
        broker.close()


def test_lazy_backend_loading_and_pinned_86e04276_import_compatibility(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[1]
    script = """
import importlib.abc
import sys
from pathlib import Path

class BlockVeFaaSImport(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if fullname == "bot_host.units.vefaas_cells" or fullname.startswith("deerflow.community.vefaas_sandbox"):
            raise ImportError(f"blocked {fullname}")
        return None

blocker = BlockVeFaaSImport()
sys.meta_path.insert(0, blocker)
try:
    import bot_host.edge.host as host_mod
    assert "bot_host.units.vefaas_cells" not in sys.modules
    h = host_mod.Host(Path(sys.argv[1]), backend="process", idle=60)
    h.close()
    assert "bot_host.units.vefaas_cells" not in sys.modules
finally:
    sys.meta_path.remove(blocker)

import deerflow.community.vefaas_sandbox.provider as prov
assert hasattr(prov, "OUTPUTS_ROOT")
import bot_host.units.vefaas_cells as vc
assert vc.WORKSPACE_ROOT == "/mnt/user-data/workspace"
"""
    done = subprocess.run(
        [sys.executable, '-c', script, str(tmp_path / 'host-state')],
        cwd=repo_root,
        env={**os.environ, 'PYTHONPATH': str(repo_root)},
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert done.returncode == 0, f'stdout={done.stdout}\nstderr={done.stderr}'


def test_data_plane_proxy_forwards_instance_routing_and_access_token_headers(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    received: list[dict[str, Any]] = []

    class FakeSandboxDataPlaneHandler(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, *args: object) -> None:
            pass

        def _handle(self) -> None:
            length = int(self.headers.get('Content-Length') or 0)
            raw_body = self.rfile.read(length) if length > 0 else b''
            received.append(
                {
                    'method': self.command,
                    'path': self.path,
                    'instance': self.headers.get('X-Faas-Instance-Name'),
                    'auth': self.headers.get('Authorization'),
                    'custom_hdr': self.headers.get('X-Unit-Trace'),
                    'body': raw_body.decode('utf-8', errors='replace'),
                }
            )
            payload = json.dumps({'success': True, 'data': {'stdout': 'ok\n', 'stderr': '', 'exit_code': 0}}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = do_PUT = do_DELETE = _handle

    dp_server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), FakeSandboxDataPlaneHandler)
    dp_server.daemon_threads = True
    threading.Thread(target=dp_server.serve_forever, daemon=True).start()

    # Unified access domain (NO `{sandbox_id}` placeholder) requires `X-Faas-Instance-Name` + `Authorization` headers.
    broker, _, _ = make_offline_broker(
        monkeypatch,
        tmp_path / 'state',
        vefaas_overrides={
            'allow_insecure_http': True,
            'sandbox_base_url': f'http://127.0.0.1:{dp_server.server_port}',
            'sandbox_access_token': 'SB-DP-TOKEN-999',
        },
    )
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        prepare_unit_thread(unit_root, 'owner', 'one')
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)

        created = api.post('/api/sandboxes', json={'sandbox_id': 'dp1', 'user_id': 'owner', 'thread_id': 'one'})
        assert created.status_code == 200
        info = created.json()
        remote_id = info['container_id']
        sandbox_url = info['sandbox_url']
        assert sandbox_url.startswith(f'{broker.url}/proxy/')
        assert 'SB-DP-TOKEN-999' not in json.dumps(info)

        # Repeated GET returns the same stable proxy URL for probe_instance compatibility.
        assert api.get('/api/sandboxes/dp1').json()['sandbox_url'] == sandbox_url

        # Forward GET and POST requests (even with spoofed auth/instance headers from the unit).
        r_ready = httpx.get(
            f'{sandbox_url}/v1/sandbox',
            headers={
                'Authorization': 'Bearer SPOOFED-BY-UNIT',
                'X-Faas-Instance-Name': 'vefaas-sb-spoofed',
                'X-Unit-Trace': 'turn-42',
            },
            trust_env=False,
        )
        assert r_ready.status_code == 200

        r_exec = httpx.post(
            f'{sandbox_url}/v1/shell/exec?async_mode=false',
            json={'command': 'echo ok'},
            trust_env=False,
        )
        assert r_exec.status_code == 200
        assert len(received) == 2
        assert received[0] == {
            'method': 'GET',
            'path': '/v1/sandbox',
            'instance': remote_id,
            'auth': 'Bearer SB-DP-TOKEN-999',
            'custom_hdr': 'turn-42',
            'body': '',
        }
        assert received[1]['method'] == 'POST'
        assert received[1]['path'] == '/v1/shell/exec?async_mode=false'
        assert received[1]['instance'] == remote_id
        assert received[1]['auth'] == 'Bearer SB-DP-TOKEN-999'
        assert json.loads(received[1]['body']) == {'command': 'echo ok'}

        # Revoking the unit's CELL_KEY immediately cuts off the data-plane proxy URL too.
        broker.revoke_key(unit_root, close_sockets=True)
        assert httpx.get(f'{sandbox_url}/v1/sandbox', trust_env=False).status_code == 401
    finally:
        broker.close()
        dp_server.shutdown()
        dp_server.server_close()


def test_sync_failure_or_limit_preserves_remote_sandbox_until_sync_completes(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, created_aio = make_offline_broker(
        monkeypatch,
        tmp_path / 'state',
        vefaas_overrides={
            'max_sync_files': 2,
            'max_sync_total_bytes': 32,
            'max_sync_listing_bytes': 256,
        },
    )
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        u_scope = vefaas_cells.scope(unit_root)
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)
        admin_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': broker.admin_key}, trust_env=False)

        created = api.post('/api/sandboxes', json={'sandbox_id': 'sync1', 'user_id': 'owner', 'thread_id': 'one'})
        assert created.status_code == 200
        remote_id = created.json()['container_id']
        aio = created_aio[-1]
        aio.remote_workspace['/mnt/user-data/workspace/a.txt'] = b'alpha-10b\n'
        aio.remote_workspace['/mnt/user-data/workspace/b.txt'] = b'bravo-10b\n'
        aio.remote_workspace['/mnt/user-data/workspace/c.txt'] = b'charlie-10b'

        # 1. File-count limit (3 files > max_sync_files=2): release stops at limit and KEEPS remote sandbox!
        del_limit_files = api.delete('/api/sandboxes/sync1')
        assert del_limit_files.status_code == 503
        assert del_limit_files.json()['detail'] == 'drain_incomplete'
        assert remote_id in server.sandboxes
        assert not any(action == 'KillSandbox' for action, _ in server.requests)

        # 2. Byte-size limit (raise max_sync_files=10, but 31 bytes + 10 bytes output > max_sync_total_bytes=32 in workspace):
        broker.provider._config['max_sync_files'] = 10
        aio.remote_workspace['/mnt/user-data/workspace/c.txt'] = b'charlie-exceeds-32-byte-cap!!'
        del_limit_bytes = api.delete('/api/sandboxes/sync1')
        assert del_limit_bytes.status_code == 503
        assert del_limit_bytes.json()['detail'] == 'drain_incomplete'
        assert remote_id in server.sandboxes
        assert not any(action == 'KillSandbox' for action, _ in server.requests)

        # 3. Listing byte limit exceeded: still preserves remote sandbox!
        broker.provider._config['max_sync_listing_bytes'] = 20
        del_limit_listing = api.delete('/api/sandboxes/sync1')
        assert del_limit_listing.status_code == 503
        assert remote_id in server.sandboxes
        assert not any(action == 'KillSandbox' for action, _ in server.requests)

        # 4. Transient download I/O failure during Host drain: still preserves remote sandbox!
        broker.provider._config['max_sync_listing_bytes'] = 4096
        broker.provider._config['max_sync_total_bytes'] = 4096
        orig_download = aio.download_file

        def failing_download(path: str, *, max_bytes: int | None = None) -> bytes:
            if path.endswith('c.txt'):
                raise OSError('transient data-plane read reset')
            return orig_download(path, max_bytes=max_bytes)

        monkeypatch.setattr(aio, 'download_file', failing_download)
        drain_fail = admin_api.post(f'/api/units/{u_scope}/drain')
        assert drain_fail.status_code == 503
        assert drain_fail.json()['detail'] == 'drain_incomplete'
        assert remote_id in server.sandboxes
        assert not any(action == 'KillSandbox' for action, _ in server.requests)

        # 5. Transient error clears -> retry drain syncs ALL 3 files to Host and THEN destroys the remote sandbox!
        monkeypatch.setattr(aio, 'download_file', orig_download)
        drain_ok = admin_api.post(f'/api/units/{u_scope}/drain')
        assert drain_ok.status_code == 200
        assert server.sandboxes == {}
        assert any(action == 'KillSandbox' for action, _ in server.requests)
        assert (user_data / 'workspace/a.txt').read_bytes() == b'alpha-10b\n'
        assert (user_data / 'workspace/b.txt').read_bytes() == b'bravo-10b\n'
        assert (user_data / 'workspace/c.txt').read_bytes() == b'charlie-exceeds-32-byte-cap!!'
    finally:
        broker.close()


def test_default_tos_s3_purge_cleans_all_per_sandbox_and_unit_prefixes(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import xml.etree.ElementTree as ET
    from urllib.parse import parse_qs, urlsplit

    objects: dict[tuple[str, str], bytes] = {}
    tos_state = {'fail_prefix': ''}
    tos_calls: list[tuple[str, str]] = []

    class FakeTosS3Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, *args: object) -> None:
            pass

        def _reply_xml(self, code: int, xml_text: str) -> None:
            raw = xml_text.encode('utf-8')
            self.send_response(code)
            self.send_header('Content-Type', 'application/xml')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _check_sigv4(self) -> bool:
            auth = self.headers.get('Authorization', '')
            return auth.startswith('AWS4-HMAC-SHA256 Credential=AK-HOST-SECRET-111/') and bool(
                self.headers.get('x-amz-date') and self.headers.get('x-amz-content-sha256')
            )

        def do_GET(self) -> None:
            if not self._check_sigv4():
                return self._reply_xml(403, '<Error><Code>AccessDenied</Code></Error>')
            parsed = urlsplit(self.path)
            bucket = parsed.path.strip('/')
            q = parse_qs(parsed.query)
            assert q.get('list-type') == ['2']
            prefix = q.get('prefix', [''])[0]
            token = int(q.get('continuation-token', ['0'])[0])
            tos_calls.append(('LIST', f'{bucket}/{prefix}'))
            if tos_state['fail_prefix'] and prefix.startswith(tos_state['fail_prefix']):
                return self._reply_xml(500, '<Error><Code>InternalError</Code></Error>')

            matching = sorted(k for (b, k) in objects if b == bucket and k.startswith(prefix))
            page = matching[token : token + 2]
            next_idx = token + 2
            truncated = next_idx < len(matching)
            parts = [
                '<?xml version="1.0" encoding="UTF-8"?>',
                '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">',
                f'<Name>{bucket}</Name><Prefix>{prefix}</Prefix>',
                f'<IsTruncated>{"true" if truncated else "false"}</IsTruncated>',
            ]
            if truncated:
                parts.append(f'<NextContinuationToken>{next_idx}</NextContinuationToken>')
            for k in page:
                parts.append(f'<Contents><Key>{k}</Key><Size>{len(objects[(bucket, k)])}</Size></Contents>')
            parts.append('</ListBucketResult>')
            self._reply_xml(200, ''.join(parts))

        def do_POST(self) -> None:
            if not self._check_sigv4() or not self.headers.get('Content-MD5'):
                return self._reply_xml(403, '<Error><Code>AccessDenied</Code></Error>')
            parsed = urlsplit(self.path)
            bucket = parsed.path.strip('/')
            assert 'delete' in parse_qs(parsed.query, keep_blank_values=True)
            length = int(self.headers.get('Content-Length') or 0)
            body = self.rfile.read(length)
            root = ET.fromstring(body.decode('utf-8'))
            for obj_el in root.findall('.//Object'):
                key = obj_el.findtext('Key') or ''
                tos_calls.append(('DELETE', f'{bucket}/{key}'))
                objects.pop((bucket, key), None)
            self._reply_xml(200, '<?xml version="1.0" encoding="UTF-8"?><DeleteResult/>')

    tos_httpd = http.server.ThreadingHTTPServer(('127.0.0.1', 0), FakeTosS3Handler)
    tos_httpd.daemon_threads = True
    threading.Thread(target=tos_httpd.serve_forever, daemon=True).start()
    tos_url = f'http://127.0.0.1:{tos_httpd.server_port}'

    # Pass `purge_storage=None` so Broker uses its built-in default TOS/S3v4 purge implementation!
    broker, server, _ = make_offline_broker(
        monkeypatch,
        tmp_path / 'state',
        vefaas_overrides={
            'allow_insecure_http': True,
            'tos_mount': {
                'enabled': True,
                'bucket': 'bots-tos',
                'prefix': 'prod',
                'endpoint': tos_url,
            },
        },
        purge_storage=None,
    )
    try:
        heron_root = (tmp_path / 'units/heron').resolve()
        crane_root = (tmp_path / 'units/crane').resolve()
        prepare_unit_thread(heron_root, 'owner', 't1')
        prepare_unit_thread(heron_root, 'owner', 't2')
        prepare_unit_thread(crane_root, 'owner', 't1')

        heron_key = broker.admit(heron_root, owner_id='owner')
        crane_key = broker.admit(crane_root, owner_id='owner')
        heron_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': heron_key}, trust_env=False)
        crane_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': crane_key}, trust_env=False)
        admin_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': broker.admin_key}, trust_env=False)

        sb1 = heron_api.post('/api/sandboxes', json={'sandbox_id': 'sbx-1', 'user_id': 'owner', 'thread_id': 't1'}).json()
        sb2 = heron_api.post('/api/sandboxes', json={'sandbox_id': 'sbx-2', 'user_id': 'owner', 'thread_id': 't2'}).json()
        crane_sb = crane_api.post('/api/sandboxes', json={'sandbox_id': 'sbx-1', 'user_id': 'owner', 'thread_id': 't1'}).json()

        # Release sbx-1 before unit delete: its scoped_id must remain tracked so its TOS objects are still purged!
        assert heron_api.delete('/api/sandboxes/sbx-1').status_code == 200

        heron_u_scope = vefaas_cells.scope(heron_root)
        s1_scope = sb1['scoped_sandbox_id']
        s2_scope = sb2['scoped_sandbox_id']
        crane_s_scope = crane_sb['scoped_sandbox_id']

        # Seed >= 3 objects under s1_scope to exercise ListObjectsV2 pagination (page size 2 in FakeTosS3Handler).
        for idx in range(3):
            objects[('bots-tos', f'prod/{s1_scope}/workspace/file-{idx}.txt')] = f's1-{idx}'.encode()
        objects[('bots-tos', f'prod/{s2_scope}/outputs/report.md')] = b's2-report'
        objects[('bots-tos', f'prod/{heron_u_scope}/meta.json')] = b'unit-meta'
        objects[('bots-tos', f'prod/{crane_s_scope}/workspace/keep.txt')] = b'crane-keep'

        # Fail-closed check: if TOS fails partway (on s2_scope), unit delete returns 500 and retains s2_scope for retry!
        tos_state['fail_prefix'] = f'prod/{s2_scope}/'
        partial = admin_api.delete(f'/api/units/{heron_u_scope}')
        assert partial.status_code == 500
        assert ('bots-tos', f'prod/{s2_scope}/outputs/report.md') in objects

        # TOS recovers -> retry purges remaining sbx-2 and unit prefixes cleanly!
        tos_state['fail_prefix'] = ''
        ok_del = admin_api.delete(f'/api/units/{heron_u_scope}')
        assert ok_del.status_code == 200
        del_json = ok_del.json()
        assert del_json['storage_purged'] is True
        assert f's3://bots-tos/prod/{heron_u_scope}/' in del_json['storage_prefixes']

        # Every object under sbx-1, sbx-2, and unit_scope is purged; neighbour crane's TOS object is untouched!
        assert list(objects) == [('bots-tos', f'prod/{crane_s_scope}/workspace/keep.txt')]
        assert broker.residue(heron_root) == []
        assert sb2['container_id'] not in server.sandboxes
    finally:
        broker.close()
        tos_httpd.shutdown()
        tos_httpd.server_close()


def test_sync_listing_plain_text_error_and_empty_output_preserve_sandbox(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, created_aio = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)

        created = api.post('/api/sandboxes', json={'sandbox_id': 'lst1', 'user_id': 'owner', 'thread_id': 'one'})
        assert created.status_code == 200
        remote_id = created.json()['container_id']
        aio = created_aio[-1]
        aio.remote_workspace['/mnt/user-data/workspace/precious.txt'] = b'do-not-lose-me'

        for bad_output in (
            '',
            'Error: Connection timed out while executing command',
            'DEERFLOW_VEFAAS_SYNC_LIST_BEGIN\n/mnt/user-data/workspace/precious.txt\n',
            'DEERFLOW_VEFAAS_SYNC_LIST_BEGIN\n/etc/passwd\nDEERFLOW_VEFAAS_SYNC_LIST_OK\n',
        ):
            aio.listing_override = bad_output
            resp = api.delete('/api/sandboxes/lst1')
            assert resp.status_code == 503
            body = resp.json()
            assert body['detail'] == 'drain_incomplete'
            assert body['reason_code'] == 'listing_incomplete'
            assert remote_id in server.sandboxes
            assert not any(action == 'KillSandbox' for action, _ in server.requests)

        # Once listing completes with markers, sync finishes and destroys the sandbox.
        aio.listing_override = None
        ok = api.delete('/api/sandboxes/lst1')
        assert ok.status_code == 200
        assert remote_id not in server.sandboxes
        assert (user_data / 'workspace/precious.txt').read_bytes() == b'do-not-lose-me'
    finally:
        broker.close()


def test_sync_case_collision_preserves_sandbox_and_lossless_rescue_unblocks(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, created_aio = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        u_scope = vefaas_cells.scope(unit_root)
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)
        admin_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': broker.admin_key}, trust_env=False)

        created = api.post('/api/sandboxes', json={'sandbox_id': 'case1', 'user_id': 'owner', 'thread_id': 'one'})
        assert created.status_code == 200
        remote_id = created.json()['container_id']
        aio = created_aio[-1]
        aio.remote_workspace['/mnt/user-data/workspace/README.md'] = b'UPPERCASE'
        aio.remote_workspace['/mnt/user-data/workspace/readme.md'] = b'lowercase'

        # Normal release must fail closed instead of dropping both files and destroying the sandbox.
        blocked = api.delete('/api/sandboxes/case1')
        assert blocked.status_code == 503
        body = blocked.json()
        assert body['reason_code'] == 'case_collision'
        assert '/mnt/user-data/workspace/README.md' in body['blocking_paths']
        assert '/mnt/user-data/workspace/readme.md' in body['blocking_paths']
        assert remote_id in server.sandboxes
        assert not any(action == 'KillSandbox' for action, _ in server.requests)

        # Unit CELL_KEY cannot invoke admin rescue endpoint.
        assert api.post(f'/api/units/{u_scope}/rescue').status_code == 403

        # Admin rescue archives both colliding files into a verified tarball and destroys the sandbox.
        rescued = admin_api.post(f'/api/units/{u_scope}/rescue')
        assert rescued.status_code == 200
        receipt = rescued.json()
        assert receipt['rescued'] is True
        assert receipt['killed_remote_ids'] == [remote_id]
        assert remote_id not in server.sandboxes
        assert broker.sync_blocks(u_scope) == {}

        archive_info = receipt['archives'][0]
        archive_path = Path(archive_info['archive_path'])
        assert archive_path.is_file()
        assert archive_path.is_relative_to(user_data / 'sync-rescues')
        assert archive_path.with_suffix('.tar.gz.sha256').is_file()
        with tarfile.open(archive_path, mode='r:gz') as tar:
            members = {m.name: tar.extractfile(m).read() for m in tar.getmembers() if m.isfile()}  # type: ignore[union-attr]
        assert members == {
            'workspace/README.md': b'UPPERCASE',
            'workspace/readme.md': b'lowercase',
        }
    finally:
        broker.close()


def test_sync_workspace_propagates_deletions_and_renames_while_outputs_additive(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, _, created_aio = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)

        # Request 1: create keep.txt, old.txt, sub/gone.txt in workspace and report1.txt in outputs.
        assert api.post('/api/sandboxes', json={'sandbox_id': 'del1', 'user_id': 'owner', 'thread_id': 'one'}).status_code == 200
        aio1 = created_aio[-1]
        aio1.remote_workspace = {
            '/mnt/user-data/workspace/keep.txt': b'keep',
            '/mnt/user-data/workspace/old.txt': b'old-data',
            '/mnt/user-data/workspace/sub/gone.txt': b'nested',
        }
        aio1.remote_outputs = {'/mnt/user-data/outputs/report1.txt': b'r1'}
        assert api.delete('/api/sandboxes/del1').status_code == 200
        assert (user_data / 'workspace/keep.txt').read_bytes() == b'keep'
        assert (user_data / 'workspace/old.txt').read_bytes() == b'old-data'
        assert (user_data / 'workspace/sub/gone.txt').read_bytes() == b'nested'
        assert (user_data / 'outputs/report1.txt').read_bytes() == b'r1'

        # Request 2: delete old.txt and sub/gone.txt, rename keep.txt -> kept.txt; outputs stays additive.
        assert api.post('/api/sandboxes', json={'sandbox_id': 'del1', 'user_id': 'owner', 'thread_id': 'one'}).status_code == 200
        aio2 = created_aio[-1]
        aio2.remote_workspace = {'/mnt/user-data/workspace/kept.txt': b'keep-renamed'}
        aio2.remote_outputs = {'/mnt/user-data/outputs/report2.txt': b'r2'}
        assert api.delete('/api/sandboxes/del1').status_code == 200

        assert (user_data / 'workspace/kept.txt').read_bytes() == b'keep-renamed'
        assert not (user_data / 'workspace/keep.txt').exists()
        assert not (user_data / 'workspace/old.txt').exists()
        assert not (user_data / 'workspace/sub').exists()
        assert (user_data / 'outputs/report1.txt').read_bytes() == b'r1'
        assert (user_data / 'outputs/report2.txt').read_bytes() == b'r2'

        # Request 3: restored workspace tarball must NOT resurrect deleted files!
        assert api.post('/api/sandboxes', json={'sandbox_id': 'del1', 'user_id': 'owner', 'thread_id': 'one'}).status_code == 200
        aio3 = created_aio[-1]
        tar_bytes = next(data for p, data in aio3.uploaded_files.items() if p.endswith('.tar.gz'))
        with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode='r:gz') as tar:
            names = set(tar.getnames())
        assert 'workspace/kept.txt' in names
        assert 'workspace/old.txt' not in names
        assert 'workspace/keep.txt' not in names
    finally:
        broker.close()


def test_sync_posix_colon_filename_and_over_limit_escape_hatches(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, created_aio = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        u_scope = vefaas_cells.scope(unit_root)
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)
        admin_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': broker.admin_key}, trust_env=False)

        # 1. POSIX-valid colon filename `a:b.txt` syncs cleanly without getting stuck on POSIX hosts.
        assert api.post('/api/sandboxes', json={'sandbox_id': 'posix1', 'user_id': 'owner', 'thread_id': 'one'}).status_code == 200
        aio1 = created_aio[-1]
        aio1.remote_workspace['/mnt/user-data/workspace/a:b.txt'] = b'colon-ok'
        assert api.delete('/api/sandboxes/posix1').status_code == 200
        if os.name == 'posix':
            assert (user_data / 'workspace/a:b.txt').read_bytes() == b'colon-ok'

        # 2. >2000 files (e.g. node_modules) fails closed on normal release, then unblocks cleanly via lossless rescue.
        created2 = api.post('/api/sandboxes', json={'sandbox_id': 'nm1', 'user_id': 'owner', 'thread_id': 'one'})
        assert created2.status_code == 200
        rid2 = created2.json()['container_id']
        aio2 = created_aio[-1]
        for i in range(2005):
            aio2.remote_workspace[f'/mnt/user-data/workspace/node_modules/pkg/f{i}.js'] = b'x'
        blocked_nm = api.delete('/api/sandboxes/nm1')
        assert blocked_nm.status_code == 503
        assert blocked_nm.json()['reason_code'] == 'file_limit'
        assert rid2 in server.sandboxes

        rescued = admin_api.post(f'/api/units/{u_scope}/rescue')
        assert rescued.status_code == 200
        assert rescued.json()['archives'][0]['member_count'] == 2005
        assert rid2 not in server.sandboxes

        # 3. Unreachable data plane: re-admit after rescue revoked the prior boot key; explicit admin
        # force-discard requires ADMIN_KEY + confirm_discard=true.
        key2 = broker.admit(unit_root, owner_id='owner')
        api2 = httpx.Client(base_url=broker.url, headers={'X-API-Key': key2}, trust_env=False)
        created3 = api2.post('/api/sandboxes', json={'sandbox_id': 'dead1', 'user_id': 'owner', 'thread_id': 'one'})
        assert created3.status_code == 200
        rid3 = created3.json()['container_id']
        aio3 = created_aio[-1]
        aio3.listing_override = 'connection refused'
        assert api2.delete('/api/sandboxes/dead1').status_code == 503
        assert rid3 in server.sandboxes

        assert api2.post(f'/api/units/{u_scope}/discard-unsynced', json={'confirm_discard': True}).status_code == 403
        assert admin_api.post(f'/api/units/{u_scope}/discard-unsynced', json={}).status_code == 422
        assert admin_api.post(f'/api/units/{u_scope}/discard-unsynced', json={'confirm_discard': False}).status_code == 422
        assert rid3 in server.sandboxes

        discarded = admin_api.post(f'/api/units/{u_scope}/discard-unsynced', json={'confirm_discard': True})
        assert discarded.status_code == 200
        assert discarded.json()['discarded_unsynced'] is True
        assert discarded.json()['killed_remote_ids'] == [rid3]
        assert rid3 not in server.sandboxes
        assert broker.sync_blocks(u_scope) == {}
    finally:
        broker.close()


def test_sync_incomplete_upload_does_not_prune_host_workspace(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, created_aio = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)

        # Configure provider to unpack uploaded tarballs into the fake sandbox just like a real cell.
        orig_build = broker.provider._build_aio_sandbox

        def unpacking_build(*args: Any, **kwargs: Any) -> Any:
            aio = orig_build(*args, **kwargs)
            aio.unpack_uploads = True
            return aio

        monkeypatch.setattr(broker.provider, '_build_aio_sandbox', unpacking_build)

        # Case 1: A 66 MB file in uploads/ exceeds the 64 MB upload budget before workspace/ is reached.
        # On stop, the empty remote workspace must NOT prune Host workspace/ files.
        (user_data / 'uploads/big.bin').write_bytes(b'u' * (66 * 1024 * 1024))
        (user_data / 'workspace/precious.txt').write_bytes(b'keep-me')
        resp1 = api.post('/api/sandboxes', json={'sandbox_id': 'inc1', 'user_id': 'owner', 'thread_id': 'one'})
        assert resp1.status_code == 200
        aio1 = created_aio[-1]
        assert aio1.remote_workspace == {}
        assert api.delete('/api/sandboxes/inc1').status_code == 200
        assert (user_data / 'workspace/precious.txt').read_bytes() == b'keep-me'
        assert server.sandboxes == {}

        # Case 2: Three 30 MB files in workspace/ exceed 64 MB; the skipped file must NOT be pruned.
        (user_data / 'uploads/big.bin').unlink()
        (user_data / 'workspace/precious.txt').unlink()
        payload = b'w' * (30 * 1024 * 1024)
        for name in ('a.bin', 'b.bin', 'c.bin'):
            (user_data / 'workspace' / name).write_bytes(payload)
        resp2 = api.post('/api/sandboxes', json={'sandbox_id': 'inc2', 'user_id': 'owner', 'thread_id': 'one'})
        assert resp2.status_code == 200
        aio2 = created_aio[-1]
        assert len(aio2.remote_workspace) < 3
        assert api.delete('/api/sandboxes/inc2').status_code == 200
        for name in ('a.bin', 'b.bin', 'c.bin'):
            assert (user_data / 'workspace' / name).stat().st_size == len(payload)
        assert server.sandboxes == {}
    finally:
        broker.close()


def test_sync_missing_remote_workspace_dir_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, created_aio = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        (user_data / 'workspace/keep.txt').write_bytes(b'safe-on-host')
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)

        resp = api.post('/api/sandboxes', json={'sandbox_id': 'nodir1', 'user_id': 'owner', 'thread_id': 'one'})
        assert resp.status_code == 200
        remote_id = resp.json()['container_id']
        aio = created_aio[-1]
        aio.workspace_dir_exists = False

        blocked = api.delete('/api/sandboxes/nodir1')
        assert blocked.status_code == 503
        assert blocked.json()['reason_code'] == 'listing_incomplete'
        assert remote_id in server.sandboxes
        assert (user_data / 'workspace/keep.txt').read_bytes() == b'safe-on-host'

        # Restoring workspace dir allows clean sync and stop.
        aio.workspace_dir_exists = True
        aio.remote_workspace['/mnt/user-data/workspace/keep.txt'] = b'safe-on-host'
        assert api.delete('/api/sandboxes/nodir1').status_code == 200
        assert server.sandboxes == {}
        assert (user_data / 'workspace/keep.txt').read_bytes() == b'safe-on-host'
    finally:
        broker.close()


def test_sync_preserves_trailing_space_and_executable_bit(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    broker, server, created_aio = make_offline_broker(monkeypatch, tmp_path / 'state')
    try:
        unit_root = (tmp_path / 'units/heron').resolve()
        user_data = prepare_unit_thread(unit_root, 'owner', 'one')
        key = broker.admit(unit_root, owner_id='owner')
        api = httpx.Client(base_url=broker.url, headers={'X-API-Key': key}, trust_env=False)

        resp = api.post('/api/sandboxes', json={'sandbox_id': 'sp1', 'user_id': 'owner', 'thread_id': 'one'})
        assert resp.status_code == 200
        aio = created_aio[-1]
        aio.remote_workspace = {
            '/mnt/user-data/workspace/x': b'no-space',
            '/mnt/user-data/workspace/x ': b'trailing-space',
            '/mnt/user-data/workspace/ x': b'leading-space',
            '/mnt/user-data/workspace/run.sh': b'#!/bin/sh\necho ok\n',
        }
        aio.remote_modes['/mnt/user-data/workspace/run.sh'] = 0o755
        aio.remote_outputs = {
            '/mnt/user-data/outputs/tool.sh': b'#!/bin/sh\necho out\n',
            '/mnt/user-data/outputs/plain.txt': b'plain',
        }
        aio.remote_modes['/mnt/user-data/outputs/tool.sh'] = 0o755

        assert api.delete('/api/sandboxes/sp1').status_code == 200
        assert server.sandboxes == {}
        assert (user_data / 'workspace/x').read_bytes() == b'no-space'
        assert (user_data / 'workspace/x ').read_bytes() == b'trailing-space'
        assert (user_data / 'workspace/ x').read_bytes() == b'leading-space'
        assert (user_data / 'workspace/run.sh').stat().st_mode & 0o777 == 0o755
        assert (user_data / 'workspace/x').stat().st_mode & 0o777 == 0o644
        assert (user_data / 'outputs/tool.sh').stat().st_mode & 0o777 == 0o755
        assert (user_data / 'outputs/plain.txt').stat().st_mode & 0o777 == 0o644
    finally:
        broker.close()


def test_host_and_botctl_rescue_and_discard_sync_unblock_vefaas_bot(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import importlib.util

    botctl_path = Path(__file__).resolve().parents[1] / 'deploy/botctl.py'
    spec = importlib.util.spec_from_file_location('botctl_test_mod', botctl_path)
    assert spec is not None and spec.loader is not None
    botctl_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(botctl_mod)

    server = FakeVeFaaSServer()
    broker, _, created_aio = make_offline_broker(monkeypatch, tmp_path / 'broker-state', server=server)
    vefaas_cells.use_shared(broker)
    host = host_mod.Host(tmp_path / 'host-root', backend='vefaas_cells', idle=10)
    try:
        # botctl CLI subcommands parse cleanly.
        parsed_rescue = botctl_mod.command_line().parse_args(['--instance', str(tmp_path), 'rescue-sync', 'heron'])
        assert parsed_rescue.command == 'rescue-sync' and parsed_rescue.bot == 'heron'
        parsed_discard = botctl_mod.command_line().parse_args(
            ['--instance', str(tmp_path), 'discard-sync', 'heron', '--confirm']
        )
        assert parsed_discard.command == 'discard-sync' and parsed_discard.bot == 'heron' and parsed_discard.confirm is True
        with pytest.raises(SystemExit):
            botctl_mod.command_line().parse_args(['--instance', str(tmp_path), 'discard-sync', 'heron'])

        # Register heron and simulate a blocked idle stop caused by case collision.
        host.execute('register', 'heron', 'chat-1')
        heron_worker = host.pumps['heron']
        heron_worker.shutdown.set()
        heron_worker.join(timeout=5)
        heron_unit = heron_worker.runtime
        user_data = prepare_unit_thread(heron_unit.root, 'owner', 'bot-heron')
        heron_unit.attach_volume()
        cell_key = broker.admit(heron_unit.root, owner_id='owner')
        unit_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': cell_key}, trust_env=False)
        sb1 = unit_api.post(
            '/api/sandboxes',
            json={'sandbox_id': 'stuck1', 'user_id': 'owner', 'thread_id': 'bot-heron'},
        ).json()
        aio1 = created_aio[-1]
        aio1.remote_workspace = {
            '/mnt/user-data/workspace/README.md': b'UPPER',
            '/mnt/user-data/workspace/readme.md': b'lower',
        }

        blocked_pump = host.worker('heron', heron_unit)
        host.pumps['heron'] = blocked_pump
        assert blocked_pump.stop_unit() is False
        assert blocked_pump.phase == 'blocked'
        assert heron_unit.lease is not None

        # Operator invokes rescue-sync via Host (no broker port or admin key needed).
        rescue_receipt = host.execute('rescue-sync', 'heron')
        assert rescue_receipt == {'rescuing_sync': 'heron', 'rescued_files_location': 'archive_only'}
        deadline = time.monotonic() + 5.0
        while host.pumps['heron'].phase != 'stopped' and time.monotonic() < deadline:
            time.sleep(0.02)
        assert host.pumps['heron'].phase == 'stopped'
        assert host.pumps['heron'].error is None
        assert sb1['container_id'] not in server.sandboxes
        assert heron_unit.lease is None
        archives = list((user_data / 'sync-rescues').glob('*.tar.gz'))
        assert len(archives) == 1
        assert archives[0].with_suffix('.tar.gz.sha256').is_file()
        assert not (user_data / 'workspace/README.md').exists()
        assert not (user_data / 'workspace/readme.md').exists()

        # Now simulate an unreachable data plane and unblock via discard-sync --confirm.
        old_worker = host.pumps['heron']
        old_worker.shutdown.set()
        old_worker.join(timeout=5)
        heron_unit.attach_volume()
        cell_key2 = broker.admit(heron_unit.root, owner_id='owner')
        unit_api2 = httpx.Client(base_url=broker.url, headers={'X-API-Key': cell_key2}, trust_env=False)
        sb2 = unit_api2.post(
            '/api/sandboxes',
            json={'sandbox_id': 'stuck2', 'user_id': 'owner', 'thread_id': 'bot-heron'},
        ).json()
        aio2 = created_aio[-1]
        aio2.listing_override = 'connection refused'

        blocked_pump2 = host.worker('heron', heron_unit)
        host.pumps['heron'] = blocked_pump2
        assert blocked_pump2.stop_unit() is False
        assert blocked_pump2.phase == 'blocked'
        assert heron_unit.lease is not None

        with pytest.raises(ValueError, match='--confirm'):
            host.execute('discard-sync', 'heron')
        assert sb2['container_id'] in server.sandboxes

        discard_receipt = host.execute('discard-sync', 'heron', '--confirm')
        assert discard_receipt == {'discarding_sync': 'heron'}
        deadline = time.monotonic() + 5.0
        while host.pumps['heron'].phase != 'stopped' and time.monotonic() < deadline:
            time.sleep(0.02)
        assert host.pumps['heron'].phase == 'stopped'
        assert host.pumps['heron'].error is None
        assert sb2['container_id'] not in server.sandboxes
        assert heron_unit.lease is None
    finally:
        host.close()
        vefaas_cells.reset_shared()


def test_rescue_sync_does_not_block_host_command_lock(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import tempfile

    from bot_host.edge.server import Handler, Server, request_host

    server = FakeVeFaaSServer()
    broker, _, created_aio = make_offline_broker(monkeypatch, tmp_path / 'broker-state', server=server)
    vefaas_cells.use_shared(broker)
    host = host_mod.Host(tmp_path / 'host-root', backend='vefaas_cells', idle=10)
    with tempfile.TemporaryDirectory(prefix='bh-s5-') as sock_dir:
        sock_path = str(Path(sock_dir) / 'control.sock')
        ctl_server = Server(sock_path, Handler)
        ctl_server.host = host
        ctl_thread = threading.Thread(target=ctl_server.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
        ctl_thread.start()
        try:
            host.execute('register', 'heron', 'chat-1')
            heron_worker = host.pumps['heron']
            heron_worker.shutdown.set()
            heron_worker.join(timeout=5)
            heron_unit = heron_worker.runtime
            user_data = prepare_unit_thread(heron_unit.root, 'owner', 'bot-heron')
            heron_unit.attach_volume()
            cell_key = broker.admit(heron_unit.root, owner_id='owner')
            unit_api = httpx.Client(base_url=broker.url, headers={'X-API-Key': cell_key}, trust_env=False)
            sb = unit_api.post(
                '/api/sandboxes',
                json={'sandbox_id': 'stuck-lock', 'user_id': 'owner', 'thread_id': 'bot-heron'},
            ).json()
            aio = created_aio[-1]
            aio.remote_workspace = {
                '/mnt/user-data/workspace/README.md': b'UPPER',
                '/mnt/user-data/workspace/readme.md': b'lower',
            }

            blocked_pump = host.worker('heron', heron_unit)
            host.pumps['heron'] = blocked_pump
            assert blocked_pump.stop_unit() is False
            assert blocked_pump.phase == 'blocked'

            entered = threading.Event()
            release = threading.Event()
            orig_rescue = broker.rescue_unit_sandboxes

            def held_rescue(unit_scope: str) -> dict[str, Any]:
                entered.set()
                assert release.wait(timeout=10)
                return orig_rescue(unit_scope)

            monkeypatch.setattr(broker, 'rescue_unit_sandboxes', held_rescue)
            try:
                start_rescue = time.monotonic()
                resp = request_host(sock_path, ['rescue-sync', 'heron'])
                assert resp == {'rescuing_sync': 'heron', 'rescued_files_location': 'archive_only'}
                assert time.monotonic() - start_rescue < 1.0
                assert entered.wait(timeout=5)

                # While rescue is still blocked on the Event, status over the real socket answers immediately.
                start_status = time.monotonic()
                status_rows = request_host(sock_path, ['status'])
                elapsed_status = time.monotonic() - start_status
                assert elapsed_status < 1.0
                assert isinstance(status_rows, list) and len(status_rows) == 1
                assert status_rows[0]['bot'] == 'heron'
                assert status_rows[0]['phase'] == 'draining'
            finally:
                release.set()

            # Releasing the Event lets the worker finish archiving, stop cleanly, and clear the lease.
            deadline = time.monotonic() + 5.0
            while host.pumps['heron'].phase != 'stopped' and time.monotonic() < deadline:
                time.sleep(0.02)
            assert host.pumps['heron'].phase == 'stopped'
            assert host.pumps['heron'].error is None
            assert sb['container_id'] not in server.sandboxes
            assert heron_unit.lease is None
            archives = list((user_data / 'sync-rescues').glob('*.tar.gz'))
            assert len(archives) == 1
            assert archives[0].with_suffix('.tar.gz.sha256').is_file()
        finally:
            ctl_server.shutdown()
            ctl_server.server_close()
            ctl_thread.join(timeout=5)
            host.close()
            vefaas_cells.reset_shared()


def test_rescue_sync_failure_preserves_sandbox_without_confirm_stop(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    server = FakeVeFaaSServer()
    broker, _, _ = make_offline_broker(monkeypatch, tmp_path / 'broker-state', server=server)
    vefaas_cells.use_shared(broker)
    host = host_mod.Host(tmp_path / 'host-root', backend='vefaas_cells', idle=10)
    try:
        host.execute('register', 'heron', 'chat-1')
        heron_worker = host.pumps['heron']
        heron_worker.shutdown.set()
        heron_worker.join(timeout=5)
        heron_unit = heron_worker.runtime
        pause_calls = 0

        def fail_rescue() -> dict[str, Any]:
            raise RuntimeError('transient archive error')

        def count_pause() -> None:
            nonlocal pause_calls
            pause_calls += 1

        monkeypatch.setattr(heron_unit, 'rescue_and_pause', fail_rescue)
        monkeypatch.setattr(heron_unit, 'pause', count_pause)

        blocked_pump = host.worker('heron', heron_unit)
        blocked_pump.phase = 'blocked'
        host.pumps['heron'] = blocked_pump

        assert host.execute('rescue-sync', 'heron') == {'rescuing_sync': 'heron', 'rescued_files_location': 'archive_only'}
        worker = host.pumps['heron']
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert worker.phase == 'blocked'
        assert worker.error == 'rescue-sync failed: transient archive error'
        assert pause_calls == 0
    finally:
        host.close()
        vefaas_cells.reset_shared()


def test_host_cli_parser_preserves_options_after_command_and_confirm_flag(tmp_path: Path) -> None:
    serve_args = host_mod.parse_args(['serve', '--root', str(tmp_path), '--backend', 'docker'])
    assert serve_args.command == ['serve']
    assert serve_args.root == tmp_path
    assert serve_args.backend == 'docker'
    assert serve_args.confirm is False

    discard_args = host_mod.parse_args(['discard-sync', 'heron', '--confirm'])
    assert discard_args.command == ['discard-sync', 'heron']
    assert discard_args.confirm is True
