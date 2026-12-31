"""Host-side cloud S5 cell broker: DeerFlow's provisioner API backed by BytePlus/Volcengine veFaaS.

Each Bot unit receives only a loopback ``CELL_URL`` and a per-boot ``CELL_KEY`` (``X-API-Key``).
Cloud AK/SK, session tokens, sandbox access tokens, ``quarantine_state_path``, and Host ``ADMIN_KEY``
remain strictly on the Host/Broker side and are scrubbed from every error response and log line.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import socket
import tempfile
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, urlsplit

from deerflow.community.vefaas_sandbox import (
    VeFaaSApiError,
    VeFaaSClient,
    VeFaaSSandboxProvider,
    VeFaaSSandboxRecord,
)

try:
    from deerflow.community.vefaas_sandbox import VeFaaSWriterFencedError
except ImportError:  # pre-bytedance/deer-flow#10139 runtime snapshot

    class VeFaaSWriterFencedError(RuntimeError):  # type: ignore[no-redef]
        def __init__(self, sandbox_id: str, remote_ids: tuple[str, ...] = (), message: str = '') -> None:
            super().__init__(message or f'veFaaS writer fenced for {sandbox_id}')
            self.sandbox_id = sandbox_id
            self.remote_ids = remote_ids

from deerflow.community.vefaas_sandbox import provider as provider_mod
from deerflow.community.vefaas_sandbox.provider import (
    META_KEY_PROVIDER,
    META_KEY_SANDBOX_ID,
    META_VAL_PROVIDER,
    OUTPUTS_ROOT,
    USER_DATA_ROOT,
    WORKSPACE_ROOT,
    _VeFaaSShutdownIncompleteError,
)
from deerflow.config.paths import Paths
from deerflow.config.sandbox_config import SandboxConfig
from deerflow.sandbox.identity import derive_sandbox_scope_token
from deerflow.sandbox.sandbox_provider import hold_sandbox_shutdown_ownership
from deerflow.utils.provider_credentials import REDACTION_MARKER, redact_secret

HAS_VEFAAS_S5_CONTRACT = hasattr(VeFaaSSandboxProvider, 'delete_scoped_unit')

NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{0,127}')
SHARED = ('workspace', 'uploads', 'outputs')
MAX_CELLS = 4
MAX_BODY = 65536
CONCURRENT = 8
CAPACITY = {'max_bash_sessions': 'AIO_BASH_MAX_SESSIONS', 'max_shell_sessions': 'MAX_SHELL_SESSIONS'}
META_KEY_UNIT_SCOPE = 'deer_flow_unit_scope'
META_KEY_REQUEST_SANDBOX_ID = 'deer_flow_request_sandbox_id'
_SCOPE_INDEX_VERSION = 1
_APP_CONFIG_INIT_LOCK = threading.Lock()

_CLOUD_SECRET_ENV_VARS = (
    'BYTEPLUS_ACCESS_KEY_ID',
    'BYTEPLUS_SECRET_ACCESS_KEY',
    'BYTEPLUS_SESSION_TOKEN',
    'BYTEPLUS_VEFAAS_SANDBOX_ACCESS_TOKEN',
    'VOLC_ACCESSKEY',
    'VOLC_SECRETKEY',
    'VOLC_SESSION_TOKEN',
    'VOLCENGINE_ACCESS_KEY',
    'VOLCENGINE_SECRET_KEY',
    'VOLCENGINE_SESSION_TOKEN',
    'VOLC_VEFAAS_SANDBOX_ACCESS_TOKEN',
    'VEFAAS_SANDBOX_ACCESS_TOKEN',
    'BOT_VEFAAS_ADMIN_KEY',
)


class Full(Exception):
    """Raised when a single unit exceeds ``MAX_CELLS`` concurrent active sandboxes."""


def scope(root: Path | str) -> str:
    """Return the deterministic 20-hex unit scope for ``root``."""
    resolved = Path(root).resolve()
    return hashlib.sha256(os.fsencode(resolved)).hexdigest()[:20]


def scoped_sandbox_id(unit_scope: str, request_sandbox_id: str) -> str:
    """Derive the durable 16-hex provider sandbox scope token for ``(unit_scope, request_sandbox_id)``."""
    return derive_sandbox_scope_token(user_id=unit_scope, thread_id=request_sandbox_id)


def validate_thread_dirs(root: Path, user_id: object, thread_id: object, *, expected_owner: str | None = None) -> Path:
    """Validate unit-local ``user-data/{workspace,uploads,outputs}`` without symlinks or traversal."""
    if not all(isinstance(name, str) and NAME.fullmatch(name) for name in (user_id, thread_id)):
        raise ValueError('unsafe thread identity')
    assert isinstance(user_id, str) and isinstance(thread_id, str)
    if expected_owner is not None and user_id != expected_owner:
        raise ValueError('foreign user identity')

    resolved_root = Path(root).resolve()
    if Path(root).is_symlink() or not resolved_root.is_dir():
        raise ValueError('expected an existing unit root without symlinks')

    current = resolved_root
    for segment in ('home', 'users', user_id, 'threads', thread_id, 'user-data'):
        current = current / segment
        if current.is_symlink() or not current.is_dir() or current.resolve() != current:
            raise ValueError('expected an existing thread directory without symlinks')

    for name in SHARED:
        path = current / name
        if ',' in str(path) or path.is_symlink() or path.resolve() != path or not path.is_dir():
            raise ValueError('expected an existing thread directory without symlinks')
        if not path.resolve().is_relative_to(resolved_root):
            raise ValueError('thread directory escapes unit root')
    return current


@dataclass
class _ScopeBinding:
    """Host-only mapping from a derived ``scoped_id`` back to its unit root and local thread tree."""

    unit_root: Path
    unit_scope: str
    request_sandbox_id: str
    scoped_id: str
    owner_user_id: str
    owner_thread_id: str
    capacity: dict[str, int] = field(default_factory=dict)
    last_remote_id: str | None = None

    @property
    def paths(self) -> Paths:
        return Paths(self.unit_root / 'home')


def build_host_app_config(
    *,
    state_dir: Path | None = None,
    quarantine_state_path: Path | str | None = None,
    vefaas_overrides: Mapping[str, Any] | None = None,
    sandbox_overrides: Mapping[str, Any] | None = None,
    skills_container_path: str = '/mnt/skills',
) -> Any:
    """Construct a minimal DeerFlow app config for host-side ``VeFaaSSandboxProvider``."""
    vefaas_cfg: dict[str, Any] = {
        'lifecycle': os.environ.get('BOT_VEFAAS_LIFECYCLE', 'request').strip() or 'request',
    }
    resolved_qpath = quarantine_state_path or os.environ.get('BOT_VEFAAS_QUARANTINE_PATH')
    if resolved_qpath is None and state_dir is not None:
        resolved_qpath = Path(state_dir) / 'vefaas_quarantine.json'
    if resolved_qpath is not None:
        vefaas_cfg['quarantine_state_path'] = str(resolved_qpath)

    tos_bucket = os.environ.get('BOT_VEFAAS_TOS_BUCKET', '').strip()
    if tos_bucket and (not vefaas_overrides or 'tos_mount' not in vefaas_overrides):
        tos_mount: dict[str, Any] = {
            'enabled': True,
            'bucket': tos_bucket,
            'prefix': os.environ.get('BOT_VEFAAS_TOS_PREFIX', '').strip(),
        }
        tos_endpoint = os.environ.get('BOT_VEFAAS_TOS_ENDPOINT', '').strip()
        if tos_endpoint:
            tos_mount['endpoint'] = tos_endpoint
        vefaas_cfg['tos_mount'] = tos_mount

    if vefaas_overrides:
        vefaas_cfg.update(vefaas_overrides)

    raw_sandbox: dict[str, Any] = {
        'use': 'deerflow.community.vefaas_sandbox:VeFaaSSandboxProvider',
        'idle_timeout': 0,
        'vefaas': vefaas_cfg,
    }
    if sandbox_overrides:
        for key, val in sandbox_overrides.items():
            if key == 'vefaas' and isinstance(val, Mapping):
                raw_sandbox['vefaas'] = {**vefaas_cfg, **dict(val)}
            else:
                raw_sandbox[key] = val

    base_dir = Path(state_dir) if state_dir is not None else Path(tempfile.gettempdir())
    skills_dir = base_dir / 'vefaas_host_skills'
    skills_dir.mkdir(parents=True, exist_ok=True)
    return SimpleNamespace(
        sandbox=SandboxConfig(**raw_sandbox),
        skills=SimpleNamespace(
            container_path=skills_container_path,
            path=str(skills_dir),
            get_skills_path=lambda: skills_dir,
        ),
        stream_bridge=None,
    )


class _HostScopedVeFaaSProvider(VeFaaSSandboxProvider):
    """``VeFaaSSandboxProvider`` routing per-unit thread files strictly to each unit's ``root / 'home'``."""

    def __init__(
        self,
        *,
        app_config: Any,
        client: VeFaaSClient | None = None,
    ) -> None:
        self._host_app_config = app_config
        self._bindings_lock = threading.Lock()
        self._scope_bindings: dict[str, _ScopeBinding] = {}
        self._extra_secrets_fn: Callable[[], tuple[str, ...]] | None = None
        with _APP_CONFIG_INIT_LOCK, hold_sandbox_shutdown_ownership():
            previous = provider_mod.get_app_config
            provider_mod.get_app_config = lambda: self._host_app_config
            try:
                super().__init__(client=client)
            finally:
                provider_mod.get_app_config = previous

    def _redact(self, value: object) -> str:
        text = super()._redact(value)
        if self._extra_secrets_fn is not None:
            for secret in self._extra_secrets_fn():
                if secret:
                    text = redact_secret(text, secret)
                    if secret in text:
                        text = text.replace(secret, REDACTION_MARKER)
        return text

    def bind_scope(self, binding: _ScopeBinding) -> None:
        with self._bindings_lock:
            self._scope_bindings[binding.scoped_id] = binding

    def get_binding(self, scoped_id: str) -> _ScopeBinding | None:
        with self._bindings_lock:
            return self._scope_bindings.get(scoped_id)

    def remove_binding(self, scoped_id: str) -> None:
        with self._bindings_lock:
            self._scope_bindings.pop(scoped_id, None)

    def bindings_for_unit(self, unit_scope: str) -> list[_ScopeBinding]:
        with self._bindings_lock:
            return [b for b in self._scope_bindings.values() if b.unit_scope == unit_scope]

    def bindings_matching_request_id(self, request_sandbox_id: str) -> list[_ScopeBinding]:
        with self._bindings_lock:
            return [b for b in self._scope_bindings.values() if b.request_sandbox_id == request_sandbox_id]

    def _require_binding(self, sandbox_id: str, *, user_id: str, thread_id: str) -> _ScopeBinding:
        with self._bindings_lock:
            binding = self._scope_bindings.get(sandbox_id)
        if binding is None or binding.unit_scope != user_id or binding.request_sandbox_id != thread_id:
            raise ValueError(f'unbound veFaaS scope {sandbox_id}')
        validate_thread_dirs(binding.unit_root, binding.owner_user_id, binding.owner_thread_id)
        return binding

    def _scoped_metadata(self, sandbox_id: str) -> dict[str, str]:
        metadata = super()._scoped_metadata(sandbox_id)
        binding = self.get_binding(sandbox_id)
        if binding is not None:
            metadata[META_KEY_UNIT_SCOPE] = binding.unit_scope
            metadata[META_KEY_REQUEST_SANDBOX_ID] = binding.request_sandbox_id
        return metadata

    def _restore_thread_files(self, sandbox: Any, *, thread_id: str, user_id: str) -> None:
        binding = self._require_binding(sandbox.id, user_id=user_id, thread_id=thread_id)
        paths = binding.paths
        sources = [
            (paths.sandbox_uploads_dir(binding.owner_thread_id, user_id=binding.owner_user_id), 'uploads'),
            (paths.sandbox_work_dir(binding.owner_thread_id, user_id=binding.owner_user_id), 'workspace'),
            (paths.sandbox_outputs_dir(binding.owner_thread_id, user_id=binding.owner_user_id), 'outputs'),
        ]
        self._upload_trees(sandbox, sources, dest_root=USER_DATA_ROOT)

    def _restore_thread_uploads(self, sandbox: Any, *, thread_id: str, user_id: str) -> None:
        binding = self._require_binding(sandbox.id, user_id=user_id, thread_id=thread_id)
        sources = [
            (binding.paths.sandbox_uploads_dir(binding.owner_thread_id, user_id=binding.owner_user_id), 'uploads'),
        ]
        self._upload_trees(sandbox, sources, dest_root=USER_DATA_ROOT)

    def _upload_shared_skills(self, sandbox: Any, *, thread_id: str, user_id: str) -> None:
        # Unit policies supply skill instructions through BOT_SKILL_TEXT / unit catalog;
        # never project host-global DEER_FLOW_HOME skills across isolated Bot units.
        return

    def _sync_outputs_to_host(self, sandbox: Any, *, thread_id: str, user_id: str) -> None:
        binding = self._require_binding(sandbox.id, user_id=user_id, thread_id=thread_id)
        host_root = binding.paths.sandbox_outputs_dir(binding.owner_thread_id, user_id=binding.owner_user_id)
        self._sync_directory_to_host(sandbox, remote_root=OUTPUTS_ROOT, host_root=host_root, label='output')

    def _sync_workspace_to_host(self, sandbox: Any, *, thread_id: str, user_id: str) -> None:
        binding = self._require_binding(sandbox.id, user_id=user_id, thread_id=thread_id)
        host_root = binding.paths.sandbox_work_dir(binding.owner_thread_id, user_id=binding.owner_user_id)
        self._sync_directory_to_host(sandbox, remote_root=WORKSPACE_ROOT, host_root=host_root, label='workspace')


class Unit:
    """Per-boot unit admission record and live HTTP connection tracker."""

    def __init__(self, root: Path, *, owner_id: str | None = None) -> None:
        self.root = Path(root).resolve()
        self.unit_scope = scope(self.root)
        self.owner_id = owner_id
        self.lock = threading.Lock()
        self.connections: set[socket.socket] = set()
        self.live = True

    def enter(self, connection: socket.socket) -> bool:
        with self.lock:
            if not self.live or len(self.connections) >= CONCURRENT:
                return False
            self.connections.add(connection)
            return True

    def leave(self, connection: socket.socket) -> None:
        with self.lock:
            self.connections.discard(connection)

    def end(self, *, close_sockets: bool = False) -> None:
        with self.lock:
            self.live = False
            sockets = list(self.connections) if close_sockets else []
        for conn in sockets:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    timeout = 30

    def log_message(self, *args: object) -> None:
        pass

    def reply(self, status: int, body: Mapping[str, Any]) -> None:
        data = json.dumps(body).encode()
        self.close_connection = True
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Connection', 'close')
        self.end_headers()
        self.wfile.write(data)

    def _extract_key(self) -> str:
        api_key = self.headers.get('X-API-Key', '')
        if api_key:
            return api_key
        scheme, _, token = self.headers.get('Authorization', '').partition(' ')
        return token if scheme == 'Bearer' else ''

    def _read_body(self) -> bytes:
        length = int(self.headers.get('Content-Length') or 0)
        if not 0 <= length <= MAX_BODY:
            raise OverflowError('unsupported request size')
        data = self.rfile.read(length)
        if len(data) != length:
            raise ValueError('incomplete request body')
        return data

    def handle_api(self) -> tuple[int, Mapping[str, Any]]:
        broker: Broker = self.server.broker  # type: ignore[attr-defined]
        url = urlsplit(self.path)
        if (self.command, url.path) == ('GET', '/health'):
            return 200, {'status': 'ok'}

        parts = [part for part in url.path.strip('/').split('/') if part]
        query = parse_qs(url.query)
        key = self._extract_key()

        # Host-admin-only endpoints:
        #   DELETE /api/units/{unit_scope}
        #   POST   /api/units/{unit_scope}/drain
        #   DELETE /api/sandboxes/{sandbox_id}/recovery?pod_uid=<generation>
        is_unit_admin = len(parts) in (3, 4) and parts[:2] == ['api', 'units']
        is_recovery_admin = (
            self.command == 'DELETE'
            and len(parts) == 4
            and parts[:2] == ['api', 'sandboxes']
            and parts[3] == 'recovery'
        )
        if is_unit_admin or is_recovery_admin:
            if not key:
                return 401, {'detail': 'admin key required'}
            if not broker.is_admin_key(key):
                if broker.unit(key) is not None:
                    return 403, {'detail': 'unit key cannot access admin endpoint'}
                return 401, {'detail': 'invalid admin key'}
            self._read_body()
            if is_unit_admin:
                if not all(NAME.fullmatch(p) for p in parts[2:]):
                    return 422, {'detail': 'invalid unit scope'}
                if self.command == 'DELETE' and len(parts) == 3:
                    return 200, broker.delete_unit_by_scope(parts[2])
                if self.command == 'POST' and len(parts) == 4 and parts[3] == 'drain':
                    broker.drain_unit_by_scope(parts[2])
                    return 200, {'unit_scope': parts[2], 'status': 'drained'}
                return 404, {'detail': 'not found'}
            # Recovery endpoint
            if not NAME.fullmatch(parts[2]):
                return 422, {'detail': 'unsafe sandbox id'}
            pod_uid = query.get('pod_uid', [''])[0]
            unit_scope_hint = query.get('unit_scope', [''])[0] or None
            return broker.recover_sandbox(parts[2], pod_uid, unit_scope=unit_scope_hint)

        # Unit-scoped endpoints (X-API-Key: <CELL_KEY>)
        unit = broker.unit(key)
        if unit is None:
            return 401, {'detail': 'unknown unit key'}
        if parts[:2] != ['api', 'sandboxes'] or len(parts) > 4 or not all(NAME.fullmatch(part) for part in parts[2:]):
            return 404, {'detail': 'not found'}
        body = self._read_body()
        if not unit.enter(self.connection):
            if not unit.live:
                return 401, {'detail': 'unknown unit key'}
            return 429, {'detail': 'too many requests in progress'}
        try:
            if not unit.live:
                return 401, {'detail': 'unknown unit key'}
            return self.operate_unit(broker, unit, parts[2:], body)
        finally:
            unit.leave(self.connection)

    def operate_unit(
        self,
        broker: Broker,
        unit: Unit,
        parts: list[str],
        body: bytes,
    ) -> tuple[int, Mapping[str, Any]]:
        match self.command, parts:
            case 'POST', []:
                if not body:
                    raise ValueError('missing JSON request body')
                payload = json.loads(body)
                if not isinstance(payload, dict):
                    raise ValueError('expected JSON object')
                return 200, broker.create_sandbox(unit, payload)
            case 'GET', []:
                cells = broker.list_sandboxes(unit)
                return 200, {'sandboxes': cells, 'count': len(cells)}
            case 'GET', [sandbox_id]:
                info = broker.get_sandbox(unit, sandbox_id)
                return (200, info) if info is not None else (404, {'detail': 'absent'})
            case 'GET', [sandbox_id, 'presence']:
                return 200, broker.sandbox_presence(unit, sandbox_id)
            case 'DELETE', [sandbox_id]:
                return 200, broker.delete_sandbox(unit, sandbox_id)
        return 404, {'detail': 'not found'}

    def do_GET(self) -> None:
        self.close_connection = True
        broker: Broker = self.server.broker  # type: ignore[attr-defined]
        try:
            status, body = self.handle_api()
        except OverflowError:
            status, body = 413, {'detail': 'unsupported request size'}
        except Full:
            status, body = 429, {'detail': f'at most {broker.max_cells} cells per unit'}
        except VeFaaSWriterFencedError as error:
            status, body = 409, {
                'detail': 'writer_fenced',
                'sandbox_id': error.sandbox_id,
                'remote_ids': list(error.remote_ids),
                'message': broker.redact(error)[:300],
            }
        except _VeFaaSShutdownIncompleteError as error:
            status, body = 503, {
                'detail': 'drain_incomplete',
                'message': broker.redact(error)[:300],
            }
        except (VeFaaSApiError, TimeoutError) as error:
            status, body = 502, {
                'detail': 'upstream_unavailable',
                'message': broker.redact(error)[:300],
            }
        except (KeyError, TypeError, ValueError) as error:
            status, body = 422, {'detail': broker.redact(error)[:200]}
        except (OSError, RuntimeError) as error:
            msg = broker.redact(error)
            print('vefaas cell broker:', msg[:300], flush=True)
            if 'Failed to delete metadata-verified snapshots' in msg:
                status, body = 502, {'detail': 'upstream_unavailable', 'message': msg[:300]}
            else:
                status, body = 500, {'detail': 'cell operation failed'}
        try:
            self.reply(status, body)
        except OSError:
            pass

    do_POST = do_DELETE = do_GET


class Broker:
    """Host-side loopback broker mapping per-unit provisioner calls onto ``VeFaaSSandboxProvider``."""

    def __init__(
        self,
        *,
        address: str = '127.0.0.1',
        state_dir: Path | None = None,
        quarantine_state_path: Path | str | None = None,
        admin_key: str | None = None,
        provider: _HostScopedVeFaaSProvider | None = None,
        client: VeFaaSClient | None = None,
        vefaas_overrides: Mapping[str, Any] | None = None,
        sandbox_overrides: Mapping[str, Any] | None = None,
        purge_storage: Callable[[str | None], None] | None = None,
        max_cells: int = MAX_CELLS,
    ) -> None:
        self.lock = threading.Lock()
        self._scope_file_lock = threading.Lock()
        self.units: dict[str, Unit] = {}
        self.max_cells = max_cells
        self.purge_storage = purge_storage
        configured_admin = admin_key or os.environ.get('BOT_VEFAAS_ADMIN_KEY', '').strip()
        self.admin_key = configured_admin or secrets.token_hex(32)

        if provider is not None:
            self.provider = provider
        else:
            if not HAS_VEFAAS_S5_CONTRACT:
                raise RuntimeError(
                    'vefaas_cells requires DeerFlow PR #10139 (VeFaaSSandboxProvider.delete_scoped_unit)'
                )
            app_cfg = build_host_app_config(
                state_dir=state_dir,
                quarantine_state_path=quarantine_state_path,
                vefaas_overrides=vefaas_overrides,
                sandbox_overrides=sandbox_overrides,
            )
            self.provider = _HostScopedVeFaaSProvider(app_config=app_cfg, client=client)
        self.provider._extra_secrets_fn = self._active_broker_secrets

        qpath: Path | None = self.provider._config.get('quarantine_state_path')
        self.scope_index_path: Path | None = (
            qpath.with_name(qpath.name + '.scopes.json') if qpath is not None else None
        )
        # unit_scope -> {request_sandbox_id: scoped_id}
        self._unit_scopes: dict[str, dict[str, str]] = {}
        self._load_scope_index()

        self.server = ThreadingHTTPServer((address, 0), Handler)
        self.server.daemon_threads = True
        self.server.broker = self  # type: ignore[attr-defined]
        self.port = self.server.server_port
        self.url = f'http://{address}:{self.port}'
        threading.Thread(target=self.server.serve_forever, name='vefaas-cell-broker', daemon=True).start()

    # ── Persistence & Secret Redaction ───────────────────────────────────

    def _load_scope_index(self) -> None:
        if self.scope_index_path is None or not self.scope_index_path.exists():
            return
        try:
            raw = json.loads(self.scope_index_path.read_text(encoding='utf-8'))
        except (OSError, ValueError) as exc:
            raise RuntimeError(f'Failed to load veFaaS unit scope index from {self.scope_index_path}: {exc}') from exc
        if not isinstance(raw, Mapping) or raw.get('version') != _SCOPE_INDEX_VERSION:
            raise RuntimeError(f'Invalid veFaaS unit scope index in {self.scope_index_path}')
        units = raw.get('units') or {}
        if not isinstance(units, Mapping):
            raise RuntimeError(f'Invalid veFaaS unit scope entries in {self.scope_index_path}')
        loaded: dict[str, dict[str, str]] = {}
        for u_scope, mapping in units.items():
            if not isinstance(u_scope, str) or not isinstance(mapping, Mapping):
                raise RuntimeError(f'Invalid veFaaS unit scope entry in {self.scope_index_path}')
            clean = {
                str(req_id): str(s_id)
                for req_id, s_id in mapping.items()
                if isinstance(req_id, str) and req_id and isinstance(s_id, str) and s_id
            }
            if clean:
                loaded[u_scope] = clean
        with self.lock:
            self._unit_scopes = loaded

    def _persist_scope_index(self) -> None:
        if self.scope_index_path is None:
            return
        with self._scope_file_lock:
            with self.lock:
                snapshot = {
                    u_scope: dict(sorted(mapping.items()))
                    for u_scope, mapping in sorted(self._unit_scopes.items())
                    if mapping
                }
            self.scope_index_path.parent.mkdir(parents=True, exist_ok=True)
            payload = json.dumps({'version': _SCOPE_INDEX_VERSION, 'units': snapshot}, sort_keys=True, indent=2)
            tmp_path: Path | None = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode='w',
                    encoding='utf-8',
                    prefix='.vefaas-scopes-',
                    dir=self.scope_index_path.parent,
                    delete=False,
                ) as tmp:
                    tmp_path = Path(tmp.name)
                    os.chmod(tmp_path, 0o600)
                    tmp.write(payload)
                    tmp.flush()
                    os.fsync(tmp.fileno())
                tmp_path.replace(self.scope_index_path)
            finally:
                if tmp_path is not None:
                    tmp_path.unlink(missing_ok=True)

    def _active_broker_secrets(self) -> tuple[str, ...]:
        with self.lock:
            return (self.admin_key, *self.units.keys())

    def redact(self, value: object) -> str:
        return self.provider._redact(value)

    # ── Authentication & Key Lifecycle ───────────────────────────────────

    def is_admin_key(self, key: str) -> bool:
        return bool(key) and secrets.compare_digest(self.admin_key.encode(), key.encode())

    def unit(self, key: str) -> Unit | None:
        if not key:
            return None
        encoded = key.encode()
        with self.lock:
            return next(
                (unit for known, unit in self.units.items() if secrets.compare_digest(known.encode(), encoded)),
                None,
            )

    def admit(self, root: Path, *, owner_id: str | None = None) -> str:
        """Issue a fresh per-boot ``CELL_KEY`` for ``root`` after revoking any earlier key."""
        resolved = Path(root).resolve()
        self.revoke_key(resolved, close_sockets=True)
        key = secrets.token_hex(32)
        with self.lock:
            self.units[key] = Unit(resolved, owner_id=owner_id)
        return key

    def revoke_key(self, root: Path, *, close_sockets: bool = False) -> None:
        """Invalidate ``root``'s per-boot ``CELL_KEY`` immediately without blocking on cloud I/O."""
        self.revoke_key_for_scope(scope(root), close_sockets=close_sockets)

    def revoke_key_for_scope(self, unit_scope: str, *, close_sockets: bool = False) -> None:
        with self.lock:
            ended = [unit for unit in self.units.values() if unit.unit_scope == unit_scope]
            self.units = {known: unit for known, unit in self.units.items() if unit.unit_scope != unit_scope}
        for unit in ended:
            unit.end(close_sockets=close_sockets)

    # ── Unit-Scoped Sandbox Operations ───────────────────────────────────

    def _describe_sandbox_payload(
        self,
        request_sandbox_id: str,
        scoped_id: str,
        remote_id: str,
        status: str,
        binding: _ScopeBinding | None,
    ) -> dict[str, Any]:
        url, _ = self.provider._resolve_data_plane(remote_id)
        normalized_status = 'Running' if status.strip().lower() in {'running', 'ready'} else status
        capacity = dict(binding.capacity) if binding is not None else {}
        return {
            'sandbox_id': request_sandbox_id,
            'scoped_sandbox_id': scoped_id,
            'sandbox_url': url,
            'status': normalized_status,
            'container_id': remote_id,
            'pod_ready': normalized_status == 'Running',
            'service_pod_uid': remote_id,
            'sandbox_crash_looping': False,
            **capacity,
        }

    def create_sandbox(self, unit: Unit, request: Mapping[str, Any]) -> dict[str, Any]:
        request_sandbox_id = request.get('sandbox_id')
        if not isinstance(request_sandbox_id, str) or not NAME.fullmatch(request_sandbox_id):
            raise ValueError('unsafe sandbox id')
        user_id = request.get('user_id')
        thread_id = request.get('thread_id')
        # Hostile extra_mounts in request are intentionally ignored; only validated unit thread dirs are synced.
        validate_thread_dirs(unit.root, user_id, thread_id, expected_owner=unit.owner_id)
        assert isinstance(user_id, str) and isinstance(thread_id, str)

        capacity: dict[str, int] = {}
        for option in CAPACITY:
            if (value := request.get(option)) is not None:
                if type(value) is not int or not 0 < value <= 200:
                    raise ValueError('unsupported capacity')
                capacity[option] = value

        u_scope = unit.unit_scope
        s_id = scoped_sandbox_id(u_scope, request_sandbox_id)

        with self.provider._lock:
            existing_active = self.provider._sandboxes.get(s_id)
            active_for_unit = sum(
                1 for entry in self.provider._sandboxes.values() if entry.user_id == u_scope and entry.sandbox_id != s_id
            )
        if existing_active is not None:
            prior = self.provider.get_binding(s_id)
            if prior is not None and (prior.owner_user_id, prior.owner_thread_id) != (user_id, thread_id):
                raise ValueError('sandbox id is already active for another thread')
        elif active_for_unit >= self.max_cells:
            raise Full

        existing_binding = self.provider.get_binding(s_id)
        binding = _ScopeBinding(
            unit_root=unit.root,
            unit_scope=u_scope,
            request_sandbox_id=request_sandbox_id,
            scoped_id=s_id,
            owner_user_id=user_id,
            owner_thread_id=thread_id,
            capacity=capacity or (dict(existing_binding.capacity) if existing_binding else {}),
            last_remote_id=existing_binding.last_remote_id if existing_binding else None,
        )
        self.provider.bind_scope(binding)
        with self.lock:
            self._unit_scopes.setdefault(u_scope, {})[request_sandbox_id] = s_id
        self._persist_scope_index()

        acquired_id = self.provider.acquire(request_sandbox_id, user_id=u_scope)
        with self.provider._lock:
            tracked = self.provider._sandboxes.get(acquired_id)
        if tracked is None:
            raise RuntimeError(f'veFaaS sandbox {acquired_id} vanished immediately after acquire')
        binding.last_remote_id = tracked.remote_sandbox_id
        return self._describe_sandbox_payload(
            request_sandbox_id,
            acquired_id,
            tracked.remote_sandbox_id,
            'Running',
            binding,
        )

    def _candidate_remote_ids_for_scope(self, scoped_id: str) -> list[str]:
        seen: list[str] = []
        with self.provider._lock:
            active = self.provider._sandboxes.get(scoped_id)
            if active is not None:
                seen.append(active.remote_sandbox_id)
            warm = self.provider._warm_pool.get(scoped_id)
            if warm is not None and warm[0].remote_sandbox_id not in seen:
                seen.append(warm[0].remote_sandbox_id)
            for entry in self.provider._pending_destroys.values():
                if entry.sandbox_id == scoped_id and entry.remote_sandbox_id not in seen:
                    seen.append(entry.remote_sandbox_id)
            for rid, rb in self.provider._pending_rollbacks.items():
                if rb.sandbox_id == scoped_id and rid not in seen:
                    seen.append(rid)
            for rid in sorted(self.provider._quarantined_remote_ids.get(scoped_id, set())):
                if rid not in seen:
                    seen.append(rid)
        return seen

    def _authoritative_record_for_scope(self, scoped_id: str) -> VeFaaSSandboxRecord | None:
        function_id, _ = self.provider._require_provisioning_settings()
        client = self.provider._get_client()
        candidates = self._candidate_remote_ids_for_scope(scoped_id)
        binding = self.provider.get_binding(scoped_id)
        if binding is not None and binding.last_remote_id and binding.last_remote_id not in candidates:
            candidates.append(binding.last_remote_id)

        for remote_id in candidates:
            record = client.describe_sandbox(function_id, remote_id)
            if record is None or record.is_terminal_failure:
                continue
            if (
                record.metadata.get(META_KEY_PROVIDER) == META_VAL_PROVIDER
                and record.metadata.get(META_KEY_SANDBOX_ID) == scoped_id
            ):
                return record

        with self.provider._lock:
            scope_fenced = scoped_id in self.provider._quarantined_scopes
        if scope_fenced or not candidates:
            expected_meta = {META_KEY_PROVIDER: META_VAL_PROVIDER, META_KEY_SANDBOX_ID: scoped_id}
            for listed in client.list_sandboxes(function_id, metadata=expected_meta):
                if listed.is_terminal_failure:
                    continue
                if any(listed.metadata.get(k) != v for k, v in expected_meta.items()):
                    continue
                verified = client.describe_sandbox(function_id, listed.id)
                if verified is not None and not verified.is_terminal_failure:
                    return verified
        return None

    def list_sandboxes(self, unit: Unit) -> list[dict[str, Any]]:
        u_scope = unit.unit_scope
        function_id, _ = self.provider._require_provisioning_settings()
        client = self.provider._get_client()
        with self.lock:
            known_map = dict(self._unit_scopes.get(u_scope, {}))

        results: dict[str, dict[str, Any]] = {}
        for req_id, s_id in sorted(known_map.items()):
            record = self._authoritative_record_for_scope(s_id)
            if record is not None:
                results[req_id] = self._describe_sandbox_payload(
                    req_id,
                    s_id,
                    record.id,
                    record.status,
                    self.provider.get_binding(s_id),
                )

        # Also check remote metadata discovery for this unit_scope in case of cold broker restart.
        unit_meta = {META_KEY_PROVIDER: META_VAL_PROVIDER, META_KEY_UNIT_SCOPE: u_scope}
        for record in client.list_sandboxes(function_id, metadata=unit_meta):
            if record.is_terminal_failure:
                continue
            if record.metadata.get(META_KEY_PROVIDER) != META_VAL_PROVIDER:
                continue
            if record.metadata.get(META_KEY_UNIT_SCOPE) != u_scope:
                continue
            req_id = record.metadata.get(META_KEY_REQUEST_SANDBOX_ID, '')
            s_id = record.metadata.get(META_KEY_SANDBOX_ID, '')
            if not req_id or not NAME.fullmatch(req_id) or s_id != scoped_sandbox_id(u_scope, req_id):
                continue
            if req_id not in results:
                verified = client.describe_sandbox(function_id, record.id)
                if verified is not None and not verified.is_terminal_failure:
                    results[req_id] = self._describe_sandbox_payload(
                        req_id,
                        s_id,
                        verified.id,
                        verified.status,
                        self.provider.get_binding(s_id),
                    )
        return [results[k] for k in sorted(results)]

    def get_sandbox(self, unit: Unit, request_sandbox_id: str) -> dict[str, Any] | None:
        s_id = scoped_sandbox_id(unit.unit_scope, request_sandbox_id)
        record = self._authoritative_record_for_scope(s_id)
        if record is None:
            return None
        return self._describe_sandbox_payload(
            request_sandbox_id,
            s_id,
            record.id,
            record.status,
            self.provider.get_binding(s_id),
        )

    def sandbox_presence(self, unit: Unit, request_sandbox_id: str) -> dict[str, Any]:
        s_id = scoped_sandbox_id(unit.unit_scope, request_sandbox_id)
        record = self._authoritative_record_for_scope(s_id)
        if record is None:
            return {'sandbox_id': request_sandbox_id, 'exists': False, 'container_id': None}
        return {'sandbox_id': request_sandbox_id, 'exists': True, 'container_id': record.id}

    def _destroy_warm_if_present(self, scoped_id: str) -> None:
        with self.provider._lock:
            warm = self.provider._warm_pool.get(scoped_id)
        if warm is not None:
            self.provider._destroy_tracked(warm[0], reason='broker_delete', pop_warm=True)

    def _raise_if_scope_fenced(self, scoped_id: str) -> None:
        with self.provider._lock:
            quarantined = sorted(self.provider._quarantined_remote_ids.get(scoped_id, set()))
            pending_destroys = sorted(
                rid for rid, entry in self.provider._pending_destroys.items() if entry.sandbox_id == scoped_id
            )
            pending_rollbacks = sorted(
                rid for rid, rb in self.provider._pending_rollbacks.items() if rb.sandbox_id == scoped_id
            )
            scope_fenced = scoped_id in self.provider._quarantined_scopes
        fenced_ids = sorted(set(quarantined) | set(pending_destroys) | set(pending_rollbacks))
        if fenced_ids or scope_fenced:
            raise VeFaaSWriterFencedError(
                f'veFaaS sandbox {scoped_id} remains writer-fenced pending absence confirmation',
                sandbox_id=scoped_id,
                remote_ids=tuple(fenced_ids),
            )

    def delete_sandbox(self, unit: Unit, request_sandbox_id: str) -> dict[str, Any]:
        s_id = scoped_sandbox_id(unit.unit_scope, request_sandbox_id)
        with self.provider._lock:
            tracked = self.provider._sandboxes.get(s_id)
            if tracked is not None and tracked.remote_sandbox_id in self.provider._mirroring_output_ids:
                raise _VeFaaSShutdownIncompleteError(
                    f'veFaaS sandbox {s_id} is currently mirroring workspace/outputs'
                )
        self.provider.release(s_id)
        self._destroy_warm_if_present(s_id)
        # If previously quarantined, attempt one authoritative quarantine drain; raises 409 if still active.
        self.provider._drain_quarantine_for_scope(s_id)
        self._raise_if_scope_fenced(s_id)
        return {'sandbox_id': request_sandbox_id}

    # ── Host-Admin Recovery & Scoped Drain / Unit Deletion ───────────────

    def _resolve_recovery_scope(self, sandbox_id: str, pod_uid: str, unit_scope: str | None) -> str | None:
        if unit_scope is not None:
            return scoped_sandbox_id(unit_scope, sandbox_id)
        with self.provider._lock:
            directly_known = (
                sandbox_id in self.provider._sandboxes
                or sandbox_id in self.provider._warm_pool
                or sandbox_id in self.provider._quarantined_remote_ids
                or sandbox_id in self.provider._quarantined_scopes
                or any(e.sandbox_id == sandbox_id for e in self.provider._pending_destroys.values())
                or any(rb.sandbox_id == sandbox_id for rb in self.provider._pending_rollbacks.values())
            )
        if directly_known or self.provider.get_binding(sandbox_id) is not None:
            return sandbox_id

        # Check persisted unit scope mappings for either a direct scoped_id or a matching request_sandbox_id.
        with self.lock:
            matching_scoped: list[str] = []
            for req_map in self._unit_scopes.values():
                for req_id, s_id in req_map.items():
                    if sandbox_id in (req_id, s_id) and s_id not in matching_scoped:
                        matching_scoped.append(s_id)
        if len(matching_scoped) == 1:
            return matching_scoped[0]
        if len(matching_scoped) > 1:
            for s_id in matching_scoped:
                if pod_uid in self._candidate_remote_ids_for_scope(s_id):
                    return s_id
            return None
        return sandbox_id

    def recover_sandbox(
        self,
        sandbox_id: str,
        pod_uid: str,
        *,
        unit_scope: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """Generation-checked operator recovery for a quarantined or active remote ``SandboxId``."""
        if not pod_uid or not NAME.fullmatch(pod_uid):
            return 409, {
                'detail': 'writer_fenced',
                'sandbox_id': sandbox_id,
                'remote_ids': [],
                'message': 'pod_uid generation is required for recovery',
            }

        target_scope = self._resolve_recovery_scope(sandbox_id, pod_uid, unit_scope)
        if target_scope is None:
            return 409, {
                'detail': 'writer_fenced',
                'sandbox_id': sandbox_id,
                'remote_ids': [],
                'message': 'ambiguous sandbox_id across multiple units; pass unit_scope or scoped_sandbox_id',
            }

        with self.provider._acquire_serializer.hold(target_scope):
            function_id, _ = self.provider._require_provisioning_settings()
            client = self.provider._get_client()
            known_rids = self._candidate_remote_ids_for_scope(target_scope)
            with self.provider._lock:
                scope_fenced = target_scope in self.provider._quarantined_scopes
                in_flight = (
                    pod_uid in self.provider._mirroring_output_ids
                    or pod_uid in self.provider._snapshotting_remote_ids
                )
            if in_flight or self.provider._is_remote_snapshot_fenced(pod_uid):
                raise _VeFaaSShutdownIncompleteError(
                    f'veFaaS sandbox {target_scope} (remote={pod_uid}) has an active mirror or snapshot'
                )

            if known_rids and pod_uid not in known_rids:
                # Never kill a replacement or unrelated generation when pod_uid mismatches.
                return 409, {
                    'detail': 'writer_fenced',
                    'sandbox_id': target_scope,
                    'remote_ids': known_rids,
                    'message': f'generation {pod_uid} does not match active/quarantined generation(s)',
                }

            if not known_rids:
                # Verify against control plane before issuing KillSandbox so a wrong pod_uid cannot kill a foreign sandbox.
                expected_meta = {META_KEY_PROVIDER: META_VAL_PROVIDER, META_KEY_SANDBOX_ID: target_scope}
                if scope_fenced:
                    discovered = [
                        r.id
                        for r in client.list_sandboxes(function_id, metadata=expected_meta)
                        if not r.is_terminal_failure and all(r.metadata.get(k) == v for k, v in expected_meta.items())
                    ]
                    if discovered and pod_uid not in discovered:
                        with self.provider._lock:
                            self.provider._quarantined_remote_ids.setdefault(target_scope, set()).update(discovered)
                        self.provider._persist_quarantine_state()
                        return 409, {
                            'detail': 'writer_fenced',
                            'sandbox_id': target_scope,
                            'remote_ids': sorted(discovered),
                            'message': f'generation {pod_uid} does not match discovered orphan(s)',
                        }
                existing = client.describe_sandbox(function_id, pod_uid)
                if existing is not None and (
                    existing.metadata.get(META_KEY_PROVIDER) != META_VAL_PROVIDER
                    or existing.metadata.get(META_KEY_SANDBOX_ID) != target_scope
                ):
                    return 409, {
                        'detail': 'writer_fenced',
                        'sandbox_id': target_scope,
                        'remote_ids': [],
                        'message': f'generation {pod_uid} does not belong to scope {target_scope}',
                    }

            try:
                client.kill_sandbox(function_id, pod_uid)
                absent = self.provider._confirm_remote_absent(function_id, pod_uid)
            except VeFaaSApiError as exc:
                with self.provider._lock:
                    self.provider._quarantined_remote_ids.setdefault(target_scope, set()).add(pod_uid)
                self.provider._persist_quarantine_state()
                return 409, {
                    'detail': 'writer_fenced',
                    'sandbox_id': target_scope,
                    'remote_ids': [pod_uid],
                    'message': self.redact(exc)[:300],
                }

            if not absent:
                with self.provider._lock:
                    self.provider._quarantined_remote_ids.setdefault(target_scope, set()).add(pod_uid)
                self.provider._persist_quarantine_state()
                return 409, {
                    'detail': 'writer_fenced',
                    'sandbox_id': target_scope,
                    'remote_ids': [pod_uid],
                    'message': f'remote generation {pod_uid} is still active',
                }

            closed_handles: list[Any] = []
            with self.provider._lock:
                active = self.provider._sandboxes.get(target_scope)
                if active is not None and active.remote_sandbox_id == pod_uid:
                    self.provider._sandboxes.pop(target_scope, None)
                    closed_handles.append(active.sandbox)
                    for t_key in [k for k, v in self.provider._thread_sandboxes.items() if v == target_scope]:
                        self.provider._thread_sandboxes.pop(t_key, None)
                warm = self.provider._warm_pool.get(target_scope)
                if warm is not None and warm[0].remote_sandbox_id == pod_uid:
                    self.provider._warm_pool.pop(target_scope, None)
                    closed_handles.append(warm[0].sandbox)
                pending = self.provider._pending_destroys.pop(pod_uid, None)
                if pending is not None:
                    closed_handles.append(pending.sandbox)
                self.provider._pending_rollbacks.pop(pod_uid, None)
                bucket = self.provider._quarantined_remote_ids.get(target_scope)
                if bucket is not None:
                    bucket.discard(pod_uid)
                    if not bucket:
                        self.provider._quarantined_remote_ids.pop(target_scope, None)
                remaining_for_scope = bool(self.provider._quarantined_remote_ids.get(target_scope))
            for handle in closed_handles:
                handle.close()
            if not remaining_for_scope:
                self.provider._release_ownership_best_effort(target_scope, context='recovery confirmed absent')
                self.provider.release_quarantine(target_scope, confirm_absent=True)
                return 200, {'sandbox_id': sandbox_id, 'generation': pod_uid, 'cleared': True}

            self.provider._persist_quarantine_state()
            with self.provider._lock:
                still_quarantined = sorted(self.provider._quarantined_remote_ids.get(target_scope, set()))
            return 409, {
                'detail': 'writer_fenced',
                'sandbox_id': target_scope,
                'remote_ids': still_quarantined,
                'message': 'additional quarantined generation(s) remain for this scope',
            }

    def _collect_unit_child_scopes(self, unit_scope: str) -> list[str]:
        with self.lock:
            scopes = set(self._unit_scopes.get(unit_scope, {}).values())
        for binding in self.provider.bindings_for_unit(unit_scope):
            scopes.add(binding.scoped_id)
        with self.provider._lock:
            for entry in (
                list(self.provider._sandboxes.values())
                + [w[0] for w in self.provider._warm_pool.values()]
                + list(self.provider._pending_destroys.values())
            ):
                if entry.user_id == unit_scope:
                    scopes.add(entry.sandbox_id)
        scopes.discard(unit_scope)
        return sorted(scopes)

    def _check_scopes_not_in_flight(self, scopes: list[str], *, as_shutdown_incomplete: bool) -> None:
        in_flight_rids: list[str] = []
        fenced_scope: str | None = None
        with self.provider._lock:
            for s_id in scopes:
                entries: list[Any] = []
                if (active := self.provider._sandboxes.get(s_id)) is not None:
                    entries.append(active)
                if (warm := self.provider._warm_pool.get(s_id)) is not None:
                    entries.append(warm[0])
                entries.extend(e for e in self.provider._pending_destroys.values() if e.sandbox_id == s_id)
                for entry in entries:
                    rid = entry.remote_sandbox_id
                    if rid in self.provider._mirroring_output_ids or rid in self.provider._snapshotting_remote_ids:
                        in_flight_rids.append(rid)
                        fenced_scope = fenced_scope or s_id
        if not in_flight_rids:
            for s_id in scopes:
                for rid in self._candidate_remote_ids_for_scope(s_id):
                    if self.provider._is_remote_snapshot_fenced(rid):
                        in_flight_rids.append(rid)
                        fenced_scope = fenced_scope or s_id
        if in_flight_rids:
            msg = f"veFaaS unit has in-flight mirror or snapshot for {', '.join(sorted(set(in_flight_rids)))}"
            if as_shutdown_incomplete:
                raise _VeFaaSShutdownIncompleteError(msg)
            raise VeFaaSWriterFencedError(
                msg,
                sandbox_id=fenced_scope or scopes[0],
                remote_ids=tuple(sorted(set(in_flight_rids))),
            )

    def revoke_and_drain(self, root: Path) -> None:
        """Mirror user-data, revoke ``CELL_KEY``, kill unit sandboxes, and verify absence.

        Raises ``_VeFaaSShutdownIncompleteError`` while a mirror/snapshot is still running,
        or ``VeFaaSWriterFencedError`` if any generation enters/remains in quarantine.
        """
        self.drain_unit_by_scope(scope(root))

    def drain_unit_by_scope(self, unit_scope: str) -> None:
        # Stop admitting new requests from this unit immediately while letting any in-flight mirror finish.
        self.revoke_key_for_scope(unit_scope, close_sockets=False)
        scopes = [*self._collect_unit_child_scopes(unit_scope), unit_scope]
        self._check_scopes_not_in_flight(scopes, as_shutdown_incomplete=True)

        for s_id in scopes:
            self.provider.release(s_id)
            self._destroy_warm_if_present(s_id)
            self.provider._drain_quarantine_for_scope(s_id)
            self._raise_if_scope_fenced(s_id)

    def revoke(self, root: Path) -> None:
        """Alias matching ``cells.Broker.revoke``, enforcing fail-closed veFaaS absence proof."""
        self.revoke_and_drain(root)

    def delete_unit(
        self,
        root: Path,
        *,
        purge_storage: Callable[[str | None], None] | None = None,
    ) -> dict[str, Any]:
        return self.delete_unit_by_scope(scope(root), purge_storage=purge_storage)

    def delete_unit_by_scope(
        self,
        unit_scope: str,
        *,
        purge_storage: Callable[[str | None], None] | None = None,
    ) -> dict[str, Any]:
        """Run strict 6-step verifiable unit cleanup across ``unit_scope`` and all its child sandboxes."""
        if not isinstance(unit_scope, str) or not NAME.fullmatch(unit_scope):
            raise ValueError('invalid unit scope')

        # Step 1: Revoke per-boot CELL_KEY first so no late unit request can start a replacement sandbox.
        self.revoke_key_for_scope(unit_scope, close_sockets=True)

        function_id, _ = self.provider._require_provisioning_settings()
        client = self.provider._get_client()
        child_scopes = set(self._collect_unit_child_scopes(unit_scope))

        # Discover any remote sandboxes or snapshots tagged with deer_flow_unit_scope across cold restarts.
        unit_meta = {META_KEY_PROVIDER: META_VAL_PROVIDER, META_KEY_UNIT_SCOPE: unit_scope}
        for record in client.list_sandboxes(function_id, metadata=unit_meta):
            if (
                not record.is_terminal_failure
                and record.metadata.get(META_KEY_PROVIDER) == META_VAL_PROVIDER
                and record.metadata.get(META_KEY_UNIT_SCOPE) == unit_scope
            ):
                s_id = record.metadata.get(META_KEY_SANDBOX_ID, '')
                if s_id and s_id != unit_scope:
                    child_scopes.add(s_id)

        for snap in self.provider._list_scoped_snapshots(function_id):
            if snap.metadata.get(META_KEY_UNIT_SCOPE) == unit_scope:
                s_id = snap.metadata.get(META_KEY_SANDBOX_ID, '')
                if s_id and s_id != unit_scope:
                    child_scopes.add(s_id)

        ordered_children = sorted(child_scopes)
        all_scopes = [*ordered_children, unit_scope]

        # Step 2: Fail-closed precheck across all scopes of this unit before mutating snapshots or storage.
        self._check_scopes_not_in_flight(all_scopes, as_shutdown_incomplete=False)

        killed_remote_ids: list[str] = []
        deleted_snapshot_ids: list[str] = []
        effective_purge = purge_storage if purge_storage is not None else self.purge_storage

        for child_id in ordered_children:
            receipt = self.provider.delete_scoped_unit(child_id, revoke_key=None, purge_storage=None)
            killed_remote_ids.extend(receipt['killed_remote_ids'])
            deleted_snapshot_ids.extend(receipt['deleted_snapshot_ids'])
            self.provider.remove_binding(child_id)
            with self.lock:
                mapping = self._unit_scopes.get(unit_scope)
                if mapping:
                    for req_id in [k for k, v in mapping.items() if v == child_id]:
                        mapping.pop(req_id, None)
                    if not mapping:
                        self._unit_scopes.pop(unit_scope, None)
            self._persist_scope_index()

        # Final scope pass runs revoke_key hook and executes Step 6 (purge_storage) ONLY after all steps 1-5 succeed.
        final_receipt = self.provider.delete_scoped_unit(
            unit_scope,
            revoke_key=lambda: self.revoke_key_for_scope(unit_scope, close_sockets=True),
            purge_storage=effective_purge,
        )
        killed_remote_ids.extend(rid for rid in final_receipt['killed_remote_ids'] if rid not in killed_remote_ids)
        deleted_snapshot_ids.extend(
            sid for sid in final_receipt['deleted_snapshot_ids'] if sid not in deleted_snapshot_ids
        )
        self.provider.remove_binding(unit_scope)
        with self.lock:
            self._unit_scopes.pop(unit_scope, None)
        self._persist_scope_index()

        return {
            'sandbox_id': unit_scope,
            'killed_remote_ids': killed_remote_ids,
            'deleted_snapshot_ids': deleted_snapshot_ids,
            'storage_prefix': final_receipt['storage_prefix'],
            'storage_purged': final_receipt['storage_purged'],
        }

    def residue(self, root: Path) -> list[str]:
        """Return any uncleaned broker/provider state remaining for ``root``."""
        u_scope = scope(root)
        left: list[str] = []
        with self.lock:
            if any(u.unit_scope == u_scope for u in self.units.values()):
                left.append(f'vefaas-key:{u_scope}')
            child_scopes = set(self._unit_scopes.get(u_scope, {}).values())
        for s_id in sorted(child_scopes | {u_scope}):
            candidates = self._candidate_remote_ids_for_scope(s_id)
            for rid in candidates:
                left.append(f'vefaas-sandbox:{s_id}:{rid}')
            with self.provider._lock:
                if s_id in self.provider._quarantined_scopes:
                    left.append(f'vefaas-fenced-scope:{s_id}')
        return left

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        try:
            self.provider.shutdown()
        except _VeFaaSShutdownIncompleteError:
            pass


_shared: Broker | None = None
_shared_lock = threading.Lock()


def scrub_cloud_env() -> None:
    """Remove cloud credentials from ``os.environ`` once captured by the Host broker."""
    for name in _CLOUD_SECRET_ENV_VARS:
        os.environ.pop(name, None)


def shared(state_dir: Path | None = None) -> Broker:
    """Return the process-wide veFaaS cell broker, initializing it from Host settings if needed."""
    global _shared
    with _shared_lock:
        if _shared is None:
            _shared = Broker(state_dir=state_dir)
            scrub_cloud_env()
        return _shared


def use_shared(broker: Broker | None) -> Broker | None:
    """Install or clear the process-wide broker instance (used by Host drills and offline tests)."""
    global _shared
    with _shared_lock:
        previous, _shared = _shared, broker
        return previous


def reset_shared() -> None:
    """Shut down and clear any active shared veFaaS broker."""
    old = use_shared(None)
    if old is not None:
        old.close()
