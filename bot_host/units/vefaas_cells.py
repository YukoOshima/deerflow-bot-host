"""Host-side cloud S5 cell broker: DeerFlow's provisioner API backed by BytePlus/Volcengine veFaaS.

Each Bot unit receives only a loopback ``CELL_URL`` and a per-boot ``CELL_KEY`` (``X-API-Key``),
plus per-boot loopback ``/proxy/<token>`` URLs for sandbox data-plane traffic. Cloud AK/SK, session
tokens, sandbox access tokens, instance-routing headers, ``quarantine_state_path``, and Host
``ADMIN_KEY`` remain strictly on the Host/Broker side and are scrubbed from every error response
and log line.
"""

from __future__ import annotations

import base64
import datetime
import hashlib
import hmac
import json
import logging
import math
import os
import re
import secrets
import shlex
import socket
import stat
import tempfile
import threading
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import batched
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, quote, urlsplit

import httpx
from deerflow.community.aio_sandbox.backend import wait_for_sandbox_ready
from deerflow.community.vefaas_sandbox import (
    VeFaaSApiError,
    VeFaaSClient,
    VeFaaSSandboxProvider,
    VeFaaSSandboxRecord,
    VeFaaSSnapshotNotFoundError,
)
from deerflow.community.vefaas_sandbox import provider as provider_mod
from deerflow.community.vefaas_sandbox.client import validate_endpoint_url
from deerflow.community.vefaas_sandbox.provider import (
    _MAX_SYNC_FILES,
    _MAX_SYNC_LISTING_BYTES,
    _MAX_SYNC_TOTAL_BYTES,
    _SYNC_DEADLINE_SECONDS,
    META_KEY_PROVIDER,
    META_KEY_SANDBOX_ID,
    META_VAL_PROVIDER,
    OUTPUTS_ROOT,
    USER_DATA_ROOT,
    _TrackedVeFaaSSandbox,
    _VeFaaSShutdownIncompleteError,
)
from deerflow.config.paths import Paths
from deerflow.config.sandbox_config import SandboxConfig
from deerflow.sandbox.acquire_serialization import AcquireSerializerClosed
from deerflow.sandbox.download import DEFAULT_DOWNLOAD_LIMIT
from deerflow.sandbox.identity import derive_sandbox_scope_token
from deerflow.sandbox.sandbox_provider import hold_sandbox_shutdown_ownership
from deerflow.utils.provider_credentials import (
    REDACTION_MARKER,
    redact_secret,
    resolve_api_key,
)

logger = logging.getLogger(__name__)

WORKSPACE_ROOT: str = getattr(provider_mod, 'WORKSPACE_ROOT', f'{USER_DATA_ROOT}/workspace')

if hasattr(provider_mod, 'VeFaaSWriterFencedError'):
    VeFaaSWriterFencedError = provider_mod.VeFaaSWriterFencedError
else:

    class VeFaaSWriterFencedError(RuntimeError):  # type: ignore[no-redef]
        """Raised when a sandbox scope is fenced pending authoritative absence proof."""

        def __init__(
            self,
            message: str,
            *,
            sandbox_id: str,
            remote_ids: tuple[str, ...] = (),
        ) -> None:
            super().__init__(message)
            self.sandbox_id = sandbox_id
            self.remote_ids = remote_ids


class VeFaaSSyncIncompleteError(_VeFaaSShutdownIncompleteError):
    """Raised when syncing remote workspace/outputs to the Host fails or stops at a limit."""

    def __init__(
        self,
        message: str,
        *,
        reason_code: str = 'sync_incomplete',
        blocking_paths: tuple[str, ...] = (),
        sandbox_id: str | None = None,
        remote_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.reason_code = reason_code
        self.blocking_paths = blocking_paths
        self.sandbox_id = sandbox_id
        self.remote_id = remote_id


_SYNC_LIST_BEGIN_MARKER = 'DEERFLOW_VEFAAS_SYNC_LIST_BEGIN'
_SYNC_LIST_OK_MARKER = 'DEERFLOW_VEFAAS_SYNC_LIST_OK'
_SYNC_EXEC_BEGIN_MARKER = 'DEERFLOW_VEFAAS_SYNC_EXEC_BEGIN'
_SYNC_EXEC_OK_MARKER = 'DEERFLOW_VEFAAS_SYNC_EXEC_OK'
_RESCUE_BEGIN_MARKER = 'DEERFLOW_VEFAAS_RESCUE_BEGIN'
_RESCUE_OK_MARKER = 'DEERFLOW_VEFAAS_RESCUE_OK'
_DEFAULT_MAX_RESCUE_BYTES = 256 * 1024 * 1024


HAS_VEFAAS_S5_CONTRACT = True

NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{0,127}')
PROXY_TOKEN_RE = re.compile(r'[0-9a-f]{32,64}')
SHARED = ('workspace', 'uploads', 'outputs')
MAX_CELLS = 4
MAX_BODY = 65536
MAX_PROXY_BODY = 64 * 1024 * 1024
CONCURRENT = 8
CAPACITY = {'max_bash_sessions': 'AIO_BASH_MAX_SESSIONS', 'max_shell_sessions': 'MAX_SHELL_SESSIONS'}
META_KEY_UNIT_SCOPE = 'deer_flow_unit_scope'
META_KEY_REQUEST_SANDBOX_ID = 'deer_flow_request_sandbox_id'
_SCOPE_INDEX_VERSION = 1
_QUARANTINE_STATE_VERSION = 1
_VALID_LIFECYCLES = frozenset({'thread', 'request'})
_FAST_READY_BACKOFF_SECONDS = (0.08, 0.15, 0.3, 0.5)
_APP_CONFIG_INIT_LOCK = threading.Lock()
_S3_NS_RE = re.compile(r'\{[^}]*\}')
_HOP_BY_HOP_HEADERS = frozenset(
    {
        'connection',
        'keep-alive',
        'proxy-authenticate',
        'proxy-authorization',
        'te',
        'trailers',
        'transfer-encoding',
        'upgrade',
    }
)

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
    'BOT_VEFAAS_TOS_ACCESS_KEY',
    'BOT_VEFAAS_TOS_SECRET_KEY',
    'BOT_VEFAAS_TOS_SESSION_TOKEN',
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


def _is_uncertain_create_error(exc: BaseException) -> bool:
    """Return True when a CreateSandbox failure left remote state unknown."""
    if isinstance(exc, (TimeoutError, OSError, httpx.TimeoutException, httpx.TransportError)):
        return True
    if isinstance(exc, VeFaaSApiError):
        status = exc.status_code
        if status is None or status == 408 or status >= 500:
            return True
    return False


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


# ── Built-in AWS SigV4 / Volcengine & BytePlus TOS S3-Compatible Purge ──────


def _aws_sigv4_headers(
    *,
    method: str,
    path: str,
    query: Mapping[str, str],
    host: str,
    body: bytes,
    access_key: str,
    secret_key: str,
    region: str,
    session_token: str | None = None,
    extra_headers: Mapping[str, str] | None = None,
    now: datetime.datetime | None = None,
) -> dict[str, str]:
    """Compute standard AWS SigV4 headers (service ``s3``) for Volcengine/BytePlus TOS & S3."""
    utc_now = (now or datetime.datetime.now(datetime.UTC)).astimezone(datetime.UTC)
    amz_date = utc_now.strftime('%Y%m%dT%H%M%SZ')
    short_date = amz_date[:8]
    payload_hash = hashlib.sha256(body).hexdigest()

    headers: dict[str, str] = {
        'Host': host,
        'x-amz-date': amz_date,
        'x-amz-content-sha256': payload_hash,
    }
    if session_token:
        headers['x-amz-security-token'] = session_token
    if extra_headers:
        headers.update(extra_headers)

    canonical_uri = quote(path or '/', safe='/-_.~')
    canonical_query = '&'.join(
        f"{quote(str(k), safe='-_.~')}={quote(str(v), safe='-_.~')}"
        for k, v in sorted(query.items())
    )
    lower_map = {k.lower(): ' '.join(v.strip().split()) for k, v in headers.items()}
    signed_names = sorted(lower_map)
    canonical_headers = ''.join(f'{name}:{lower_map[name]}\n' for name in signed_names)
    signed_headers = ';'.join(signed_names)

    canonical_request = f'{method.upper()}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}'
    credential_scope = f'{short_date}/{region}/s3/aws4_request'
    request_digest = hashlib.sha256(canonical_request.encode()).hexdigest()
    string_to_sign = f'AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{request_digest}'

    def _sign(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k_date = _sign(f'AWS4{secret_key}'.encode(), short_date)
    k_region = _sign(k_date, region)
    k_service = _sign(k_region, 's3')
    k_signing = _sign(k_service, 'aws4_request')
    signature = hmac.new(k_signing, string_to_sign.encode(), hashlib.sha256).hexdigest()

    headers['Authorization'] = (
        f'AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, '
        f'SignedHeaders={signed_headers}, Signature={signature}'
    )
    return headers


def _strip_xml_ns(elem: ET.Element) -> ET.Element:
    for node in elem.iter():
        if isinstance(node.tag, str):
            node.tag = _S3_NS_RE.sub('', node.tag)
    return elem


def _parse_s3_prefix_uri(storage_prefix: str) -> tuple[str, str]:
    if not isinstance(storage_prefix, str) or not storage_prefix.startswith('s3://'):
        raise ValueError(f'expected s3://bucket/prefix/ storage URI, got {storage_prefix!r}')
    remainder = storage_prefix[len('s3://') :]
    bucket, sep, key_prefix = remainder.partition('/')
    if not sep or not bucket.strip() or '/' in bucket:
        raise ValueError(f'missing bucket or prefix in storage URI {storage_prefix!r}')
    if (
        not key_prefix
        or not key_prefix.endswith('/')
        or '\\' in key_prefix
        or any(part.strip() in ('', '.', '..') for part in key_prefix[:-1].split('/'))
    ):
        raise ValueError(f'unsafe TOS purge prefix {storage_prefix!r}')
    return bucket, key_prefix


def _validate_tos_endpoint(endpoint: str, *, allow_insecure_http: bool = False) -> str:
    normalized = endpoint.strip().rstrip('/')
    if not normalized:
        raise ValueError('TOS endpoint must not be empty')
    parsed = urlsplit(normalized)
    is_loopback = parsed.scheme == 'http' and parsed.hostname in ('127.0.0.1', 'localhost', '::1')
    if not parsed.hostname or parsed.username is not None or parsed.password is not None:
        raise ValueError('invalid TOS endpoint URL')
    if parsed.scheme != 'https' and not (is_loopback or (allow_insecure_http and parsed.scheme == 'http')):
        raise ValueError('TOS endpoint must use HTTPS or loopback HTTP')
    return normalized


def purge_tos_prefix(
    storage_prefix: str,
    *,
    endpoint: str,
    region: str,
    access_key: str,
    secret_key: str,
    session_token: str | None = None,
    allow_insecure_http: bool = False,
    httpx_client: httpx.Client | None = None,
) -> int:
    """Purge all objects under ``s3://{bucket}/{prefix}/`` via S3v4 ``ListObjectsV2`` + ``DeleteObjects``."""
    bucket, key_prefix = _parse_s3_prefix_uri(storage_prefix)
    if not access_key or not secret_key:
        raise RuntimeError('TOS storage purge requires access_key and secret_key')
    if not region:
        raise RuntimeError('TOS storage purge requires region')
    base_url = _validate_tos_endpoint(endpoint, allow_insecure_http=allow_insecure_http)
    parsed_base = urlsplit(base_url)
    host_header = parsed_base.netloc
    base_path = parsed_base.path.rstrip('/')
    bucket_path = f'{base_path}/{bucket}' if base_path else f'/{bucket}'
    local = parsed_base.hostname in ('127.0.0.1', 'localhost', '::1')

    owns_client = httpx_client is None
    client = httpx_client or httpx.Client(timeout=30.0, follow_redirects=False, trust_env=not local)
    deleted_total = 0

    def _list_keys() -> list[str]:
        keys: list[str] = []
        continuation: str | None = None
        while True:
            query: dict[str, str] = {'list-type': '2', 'prefix': key_prefix}
            if continuation:
                query['continuation-token'] = continuation
            headers = _aws_sigv4_headers(
                method='GET',
                path=bucket_path,
                query=query,
                host=host_header,
                body=b'',
                access_key=access_key,
                secret_key=secret_key,
                region=region,
                session_token=session_token,
            )
            resp = client.get(f'{base_url}/{bucket}', params=query, headers=headers)
            if resp.status_code != 200:
                raise RuntimeError(f'TOS ListObjectsV2 failed for s3://{bucket}/{key_prefix}: HTTP {resp.status_code}')
            root = _strip_xml_ns(ET.fromstring(resp.text))
            for contents in root.findall('Contents'):
                key_text = contents.findtext('Key')
                if key_text is None or not key_text.startswith(key_prefix):
                    raise RuntimeError('TOS ListObjectsV2 returned a key outside the target prefix')
                keys.append(key_text)
            truncated = (root.findtext('IsTruncated') or 'false').strip().lower()
            if truncated == 'true':
                next_token = root.findtext('NextContinuationToken')
                if not next_token:
                    raise RuntimeError('TOS ListObjectsV2 reported IsTruncated without NextContinuationToken')
                continuation = next_token
            elif truncated == 'false':
                break
            else:
                raise RuntimeError('TOS ListObjectsV2 returned invalid IsTruncated state')
        return keys

    def _delete_batch(keys: list[str]) -> None:
        xml_root = ET.Element('Delete')
        quiet_el = ET.SubElement(xml_root, 'Quiet')
        quiet_el.text = 'true'
        for key in keys:
            obj_el = ET.SubElement(xml_root, 'Object')
            key_el = ET.SubElement(obj_el, 'Key')
            key_el.text = key
        xml_bytes = ET.tostring(xml_root, encoding='utf-8', xml_declaration=True)
        md5_b64 = base64.b64encode(hashlib.md5(xml_bytes).digest()).decode('ascii')
        query = {'delete': ''}
        headers = _aws_sigv4_headers(
            method='POST',
            path=bucket_path,
            query=query,
            host=host_header,
            body=xml_bytes,
            access_key=access_key,
            secret_key=secret_key,
            region=region,
            session_token=session_token,
            extra_headers={
                'Content-Type': 'application/xml',
                'Content-MD5': md5_b64,
            },
        )
        resp = client.post(f'{base_url}/{bucket}', params=query, content=xml_bytes, headers=headers)
        if resp.status_code in (405, 501):
            for key in keys:
                key_path = f'{bucket_path}/{key.lstrip("/")}'
                del_headers = _aws_sigv4_headers(
                    method='DELETE',
                    path=key_path,
                    query={},
                    host=host_header,
                    body=b'',
                    access_key=access_key,
                    secret_key=secret_key,
                    region=region,
                    session_token=session_token,
                )
                del_resp = client.delete(f'{base_url}/{bucket}/{quote(key, safe="/-_.~")}', headers=del_headers)
                if del_resp.status_code not in (200, 204, 404):
                    raise RuntimeError(f'TOS DELETE failed for {key!r}: HTTP {del_resp.status_code}')
            return
        if resp.status_code != 200:
            raise RuntimeError(f'TOS DeleteObjects failed for s3://{bucket}/{key_prefix}: HTTP {resp.status_code}')
        if resp.text.strip():
            result_root = _strip_xml_ns(ET.fromstring(resp.text))
            if result_root.findall('Error'):
                raise RuntimeError(f'TOS DeleteObjects reported object deletion errors under s3://{bucket}/{key_prefix}')

    try:
        for attempt in range(3):
            found_keys = _list_keys()
            if not found_keys:
                return deleted_total
            try:
                for batch in batched(found_keys, 1000):
                    batch_list = list(batch)
                    _delete_batch(batch_list)
                    deleted_total += len(batch_list)
            except Exception as exc:
                if attempt == 2:
                    raise RuntimeError(f'TOS storage purge failed for {storage_prefix}: {exc}') from exc
        if _list_keys():
            raise RuntimeError(f'TOS storage purge left residue under {storage_prefix}')
        return deleted_total
    finally:
        if owns_client:
            client.close()


# ── Host-Scoped Provider & Data-Plane Types ─────────────────────────────────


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


@dataclass(frozen=True)
class _ProxyRoute:
    """Per-boot capability route mapping a loopback proxy URL onto one remote sandbox data plane."""

    token: str
    unit_scope: str
    scoped_id: str
    remote_id: str


def build_host_app_config(
    *,
    state_dir: Path | None = None,
    quarantine_state_path: Path | str | None = None,
    vefaas_overrides: Mapping[str, Any] | None = None,
    sandbox_overrides: Mapping[str, Any] | None = None,
    skills_container_path: str = '/mnt/skills',
) -> Any:
    """Construct a minimal DeerFlow app config for host-side ``VeFaaSSandboxProvider``."""
    lifecycle = os.environ.get('BOT_VEFAAS_LIFECYCLE', 'request').strip() or 'request'
    vefaas_cfg: dict[str, Any] = {
        'lifecycle': lifecycle,
        'sync_workspace_on_release': True,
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
    """``VeFaaSSandboxProvider`` routing per-unit thread files strictly to each unit's ``root / 'home'``.

    Implements the full Cloud S5 fencing, fail-closed host sync, and 6-step verifiable
    deletion contract directly so it runs identically on pinned DeerFlow ``86e04276``
    as well as newer DeerFlow revisions.
    """

    def __init__(
        self,
        *,
        app_config: Any,
        client: VeFaaSClient | None = None,
    ) -> None:
        self._host_app_config = app_config
        self._bindings_lock = threading.Lock()
        self._quarantine_file_lock = threading.Lock()
        self._quarantined_scopes: set[str] = set()
        self._scope_bindings: dict[str, _ScopeBinding] = {}
        self._workspace_restore_complete: dict[str, bool] = {}
        self._extra_secrets_fn: Callable[[], tuple[str, ...]] | None = None
        with _APP_CONFIG_INIT_LOCK, hold_sandbox_shutdown_ownership():
            previous = provider_mod.get_app_config
            provider_mod.get_app_config = lambda: self._host_app_config
            try:
                super().__init__(client=client)
            finally:
                provider_mod.get_app_config = previous
        self._augment_s5_config()
        self._load_quarantine_state()

    def _augment_s5_config(self) -> None:
        """Normalize S5 lifecycle, sync limits, Volcengine env fallbacks, and quarantine settings."""
        sandbox_cfg = self._host_app_config.sandbox
        model_extra = dict(getattr(sandbox_cfg, 'model_extra', None) or {})
        nested = dict(model_extra.get('vefaas') or {}) if isinstance(model_extra.get('vefaas'), Mapping) else {}

        def opt(name: str, default: Any = None) -> Any:
            if name in nested and nested[name] is not None:
                return nested[name]
            if name in model_extra and model_extra[name] is not None:
                return model_extra[name]
            val = getattr(sandbox_cfg, name, None)
            return default if val is None else val

        allow_insecure_http = bool(self._config.get('allow_insecure_http', False))
        raw_region = opt('region') or os.environ.get('BYTEPLUS_REGION') or os.environ.get('VOLC_REGION') or os.environ.get('VOLCENGINE_REGION')
        if raw_region and str(raw_region).strip():
            self._config['region'] = str(raw_region).strip()

        if not self._config.get('access_key'):
            self._config['access_key'] = (
                resolve_api_key(os.environ.get('VOLC_ACCESSKEY'))
                or resolve_api_key(os.environ.get('VOLCENGINE_ACCESS_KEY'))
            )
        if not self._config.get('secret_key'):
            self._config['secret_key'] = (
                resolve_api_key(os.environ.get('VOLC_SECRETKEY'))
                or resolve_api_key(os.environ.get('VOLCENGINE_SECRET_KEY'))
            )
        if not self._config.get('session_token'):
            self._config['session_token'] = (
                resolve_api_key(os.environ.get('VOLC_SESSION_TOKEN'))
                or resolve_api_key(os.environ.get('VOLCENGINE_SESSION_TOKEN'))
            )
        if not self._config.get('sandbox_access_token'):
            self._config['sandbox_access_token'] = (
                resolve_api_key(os.environ.get('VOLC_VEFAAS_SANDBOX_ACCESS_TOKEN'))
                or resolve_api_key(os.environ.get('VEFAAS_SANDBOX_ACCESS_TOKEN'))
            )
        if not self._config.get('function_id'):
            self._config['function_id'] = str(
                os.environ.get('VOLC_VEFAAS_SANDBOX_APP_ID') or os.environ.get('VEFAAS_FUNCTION_ID') or ''
            ).strip()
        if not self._config.get('sandbox_base_url'):
            raw_sb_url = str(
                os.environ.get('VOLC_VEFAAS_SANDBOX_BASE_URL') or os.environ.get('VEFAAS_SANDBOX_BASE_URL') or ''
            ).strip()
            if raw_sb_url:
                self._config['sandbox_base_url'] = provider_mod._validate_sandbox_url_template(
                    raw_sb_url, allow_insecure_http=allow_insecure_http
                )
        raw_ep = opt('endpoint') or os.environ.get('BYTEPLUS_VEFAAS_ENDPOINT') or os.environ.get('VOLC_VEFAAS_ENDPOINT') or os.environ.get('VOLCENGINE_VEFAAS_ENDPOINT')
        if raw_ep:
            self._config['endpoint'] = validate_endpoint_url(str(raw_ep), allow_insecure_http=allow_insecure_http)
        elif str(self._config.get('region', '')).lower().startswith('cn-'):
            self._config['endpoint'] = 'https://open.volcengineapi.com'

        raw_lifecycle = opt('lifecycle', self._config.get('lifecycle', 'thread'))
        if not isinstance(raw_lifecycle, str) or raw_lifecycle.strip().lower() not in _VALID_LIFECYCLES:
            raise ValueError(f"sandbox.lifecycle must be one of: {', '.join(sorted(_VALID_LIFECYCLES))}")
        lifecycle = raw_lifecycle.strip().lower()
        self._config['lifecycle'] = lifecycle

        raw_sync_ws = opt('sync_workspace_on_release', self._config.get('sync_workspace_on_release'))
        self._config['sync_workspace_on_release'] = (
            (lifecycle == 'request') if raw_sync_ws is None else self._bool_option('sync_workspace_on_release', raw_sync_ws)
        )

        raw_qpath = opt('quarantine_state_path', self._config.get('quarantine_state_path'))
        if raw_qpath is None:
            self._config['quarantine_state_path'] = None
        elif isinstance(raw_qpath, Path):
            self._config['quarantine_state_path'] = raw_qpath
        elif isinstance(raw_qpath, str) and raw_qpath.strip():
            self._config['quarantine_state_path'] = Path(raw_qpath.strip())
        else:
            raise ValueError('sandbox.quarantine_state_path must be a non-empty path string')

        self._config['max_sync_files'] = int(opt('max_sync_files', _MAX_SYNC_FILES))
        self._config['max_sync_total_bytes'] = int(opt('max_sync_total_bytes', _MAX_SYNC_TOTAL_BYTES))
        self._config['max_sync_file_bytes'] = int(opt('max_sync_file_bytes', DEFAULT_DOWNLOAD_LIMIT))
        self._config['max_sync_listing_bytes'] = int(opt('max_sync_listing_bytes', _MAX_SYNC_LISTING_BYTES))
        self._config['sync_deadline_seconds'] = float(opt('sync_deadline_seconds', _SYNC_DEADLINE_SECONDS))

        self._config['tos_access_key'] = (
            resolve_api_key(opt('tos_access_key'))
            or resolve_api_key(os.environ.get('BOT_VEFAAS_TOS_ACCESS_KEY'))
            or self._config.get('access_key')
        )
        self._config['tos_secret_key'] = (
            resolve_api_key(opt('tos_secret_key'))
            or resolve_api_key(os.environ.get('BOT_VEFAAS_TOS_SECRET_KEY'))
            or self._config.get('secret_key')
        )
        self._config['tos_session_token'] = (
            resolve_api_key(opt('tos_session_token'))
            or resolve_api_key(os.environ.get('BOT_VEFAAS_TOS_SESSION_TOKEN'))
            or self._config.get('session_token')
        )
        tos_cfg = self._config.get('tos_mount')
        raw_tos_ep = (
            (tos_cfg.get('endpoint') if isinstance(tos_cfg, Mapping) else None)
            or opt('tos_endpoint')
            or os.environ.get('BOT_VEFAAS_TOS_ENDPOINT', '').strip()
        )
        self._config['tos_endpoint'] = str(raw_tos_ep).strip() if raw_tos_ep else ''

    def _redact(self, value: object) -> str:
        text = super()._redact(value)
        for key_name in ('tos_access_key', 'tos_secret_key', 'tos_session_token'):
            secret = self._config.get(key_name)
            if isinstance(secret, str) and secret:
                text = redact_secret(text, secret)
                if secret in text:
                    text = text.replace(secret, REDACTION_MARKER)
        if self._extra_secrets_fn is not None:
            for secret in self._extra_secrets_fn():
                if secret:
                    text = redact_secret(text, secret)
                    if secret in text:
                        text = text.replace(secret, REDACTION_MARKER)
        return text

    # ── Persisted Quarantine State & Scope Fencing ───────────────────────

    def _load_quarantine_state(self) -> None:
        state_path: Path | None = self._config.get('quarantine_state_path')
        if state_path is None or not state_path.exists():
            return
        try:
            raw = json.loads(state_path.read_text(encoding='utf-8'))
        except (OSError, ValueError) as exc:
            raise RuntimeError(f'Failed to load veFaaS quarantine state from {state_path}: {exc}') from exc
        if not isinstance(raw, Mapping) or raw.get('version') != _QUARANTINE_STATE_VERSION:
            raise RuntimeError(f'Invalid veFaaS quarantine state format in {state_path}')
        raw_remotes = raw.get('remote_ids') or {}
        raw_scopes = raw.get('scopes') or []
        bad_entries = not isinstance(raw_remotes, Mapping) or not isinstance(raw_scopes, list)
        if bad_entries:
            raise RuntimeError(f'Invalid veFaaS quarantine state entries in {state_path}')
        loaded_remotes: dict[str, set[str]] = {}
        for sid, rids in raw_remotes.items():
            if not isinstance(sid, str) or not isinstance(rids, list) or not all(isinstance(r, str) and r for r in rids):
                raise RuntimeError(f'Invalid veFaaS quarantine remote_ids entry in {state_path}')
            if rids:
                loaded_remotes[sid] = set(rids)
        if not all(isinstance(sid, str) and sid for sid in raw_scopes):
            raise RuntimeError(f'Invalid veFaaS quarantine scopes entry in {state_path}')
        with self._lock:
            self._quarantined_remote_ids = loaded_remotes
            self._quarantined_scopes = set(raw_scopes)

    def _persist_quarantine_state(self) -> None:
        state_path: Path | None = self._config.get('quarantine_state_path')
        if state_path is None:
            return
        with self._quarantine_file_lock:
            with self._lock:
                remote_ids = {sid: sorted(rids) for sid, rids in sorted(self._quarantined_remote_ids.items()) if rids}
                scopes = sorted(self._quarantined_scopes)
            state_path.parent.mkdir(parents=True, exist_ok=True)
            payload = json.dumps(
                {
                    'version': _QUARANTINE_STATE_VERSION,
                    'remote_ids': remote_ids,
                    'scopes': scopes,
                },
                sort_keys=True,
                indent=2,
            )
            tmp_path: Path | None = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode='w',
                    encoding='utf-8',
                    prefix='.vefaas-quarantine-',
                    dir=state_path.parent,
                    delete=False,
                ) as tmp:
                    tmp_path = Path(tmp.name)
                    os.chmod(tmp_path, 0o600)
                    tmp.write(payload)
                    tmp.flush()
                    os.fsync(tmp.fileno())
                tmp_path.replace(state_path)
            finally:
                if tmp_path is not None:
                    tmp_path.unlink(missing_ok=True)

    def _fence_unknown_create(self, sandbox_id: str) -> None:
        with self._lock:
            self._quarantined_scopes.add(sandbox_id)
        logger.warning('Fencing veFaaS scope %s after CreateSandbox returned an unknown outcome', sandbox_id)
        self._persist_quarantine_state()

    def release_quarantine(self, sandbox_id: str, *, confirm_absent: bool = False) -> None:
        if not confirm_absent:
            raise ValueError('release_quarantine requires confirm_absent=True')
        with self._lock:
            quarantined = sorted(self._quarantined_remote_ids.get(sandbox_id, set()))
        if quarantined:
            function_id, _ = self._require_provisioning_settings()
            for remote_id in quarantined:
                if not self._confirm_remote_absent(function_id, remote_id):
                    raise VeFaaSWriterFencedError(
                        f'Cannot release quarantine for veFaaS sandbox {sandbox_id}: remote {remote_id} is still active',
                        sandbox_id=sandbox_id,
                        remote_ids=(remote_id,),
                    )
        with self._lock:
            self._quarantined_remote_ids.pop(sandbox_id, None)
            self._quarantined_scopes.discard(sandbox_id)
        self._persist_quarantine_state()

    def _cleanup_rollback(self, *args: Any, **kwargs: Any) -> bool:
        confirmed = super()._cleanup_rollback(*args, **kwargs)
        self._persist_quarantine_state()
        return confirmed

    def _destroy_tracked(self, *args: Any, **kwargs: Any) -> bool:
        result = super()._destroy_tracked(*args, **kwargs)
        tracked = args[0] if args else kwargs.get('tracked')
        sandbox_id = getattr(tracked, 'sandbox_id', None)
        if result and sandbox_id:
            with self._lock:
                self._workspace_restore_complete.pop(sandbox_id, None)
        self._persist_quarantine_state()
        return result

    def _drain_quarantine_for_scope(self, sandbox_id: str) -> None:
        with self._lock:
            quarantined = sorted(self._quarantined_remote_ids.get(sandbox_id, set()))
            scope_fenced = sandbox_id in self._quarantined_scopes
        if not quarantined and not scope_fenced:
            return
        function_id, _ = self._require_provisioning_settings()
        client = self._get_client()
        discovered_any = False
        if scope_fenced:
            expected_metadata = {
                META_KEY_PROVIDER: META_VAL_PROVIDER,
                META_KEY_SANDBOX_ID: sandbox_id,
            }
            try:
                records = client.list_sandboxes(function_id, metadata=expected_metadata)
            except Exception as exc:
                raise VeFaaSWriterFencedError(
                    f'Cannot reconcile quarantined veFaaS scope {sandbox_id}: {self._redact(exc)}',
                    sandbox_id=sandbox_id,
                    remote_ids=tuple(quarantined),
                ) from exc
            discovered_ids = [
                record.id
                for record in records
                if not record.is_terminal_failure
                and all(record.metadata.get(k) == v for k, v in expected_metadata.items())
            ]
            if discovered_ids:
                discovered_any = True
                with self._lock:
                    bucket = self._quarantined_remote_ids.setdefault(sandbox_id, set())
                    bucket.update(discovered_ids)
                    quarantined = sorted(bucket)
                self._persist_quarantine_state()
            elif not quarantined:
                raise VeFaaSWriterFencedError(
                    f'veFaaS scope {sandbox_id} is writer-fenced after an unknown-outcome CreateSandbox; '
                    'confirm absence before calling release_quarantine()',
                    sandbox_id=sandbox_id,
                )

        still_present: list[str] = []
        for remote_id in quarantined:
            with self._lock:
                pending_rollback = self._pending_rollbacks.get(remote_id)
                pending_destroy = self._pending_destroys.get(remote_id)
            if pending_rollback is not None:
                if not self._cleanup_rollback(pending_rollback, reason='drain_quarantine', require_pending=True):
                    with self._lock:
                        if remote_id in self._quarantined_remote_ids.get(sandbox_id, set()):
                            still_present.append(remote_id)
                continue
            if pending_destroy is not None:
                self._destroy_tracked(pending_destroy, reason='drain_quarantine', require_pending=True)
                with self._lock:
                    if remote_id in self._quarantined_remote_ids.get(sandbox_id, set()):
                        still_present.append(remote_id)
                continue
            try:
                client.kill_sandbox(function_id, remote_id)
                if self._confirm_remote_absent(function_id, remote_id):
                    with self._lock:
                        bucket = self._quarantined_remote_ids.get(sandbox_id)
                        if bucket is not None:
                            bucket.discard(remote_id)
                            if not bucket:
                                self._quarantined_remote_ids.pop(sandbox_id, None)
                    self._persist_quarantine_state()
                else:
                    still_present.append(remote_id)
            except Exception as exc:
                raise VeFaaSWriterFencedError(
                    f'Cannot replace quarantined veFaaS sandbox {sandbox_id} (remote={remote_id}): {self._redact(exc)}',
                    sandbox_id=sandbox_id,
                    remote_ids=(remote_id,),
                ) from exc
        if still_present:
            raise VeFaaSWriterFencedError(
                f"Quarantined veFaaS sandbox generation(s) still active for {sandbox_id}: {', '.join(still_present)}",
                sandbox_id=sandbox_id,
                remote_ids=tuple(still_present),
            )
        if scope_fenced:
            if not discovered_any:
                raise VeFaaSWriterFencedError(
                    f'veFaaS scope {sandbox_id} remains writer-fenced after an unknown-outcome CreateSandbox; '
                    'confirm absence before calling release_quarantine()',
                    sandbox_id=sandbox_id,
                )
            with self._lock:
                self._quarantined_scopes.discard(sandbox_id)
            self._persist_quarantine_state()

    # ── Request-Lifecycle Acquire & Unknown-Create Fencing ───────────────

    def _acquire_scope_locked(
        self,
        key: tuple[str, str],
        sandbox_id: str,
        *,
        thread_id: str,
        user_id: str | None,
    ) -> str:
        if self._config.get('lifecycle') != 'request':
            return super()._acquire_scope_locked(key, sandbox_id, thread_id=thread_id, user_id=user_id)
        with self._lock:
            if not self._accepting or self._shutdown_called:
                raise RuntimeError('VeFaaSSandboxProvider has been shut down')
            if sandbox_id in self._local_teardown:
                raise RuntimeError(f'veFaaS sandbox {sandbox_id} is currently being torn down')
            existing_id = self._thread_sandboxes.get(key)
            active = self._sandboxes.get(existing_id) if existing_id is not None else None
            if active is not None:
                return active.sandbox_id
            active_direct = self._sandboxes.get(sandbox_id)
            if active_direct is not None:
                self._thread_sandboxes[key] = sandbox_id
                return sandbox_id
            self._acquire_inflight[sandbox_id] = self._acquire_inflight.get(sandbox_id, 0) + 1

        try:
            self._drain_quarantine_for_scope(sandbox_id)
            tracked = self._create_new_sandbox(sandbox_id, thread_id=thread_id, user_id=user_id)
            with self._lock:
                if not self._accepting or self._shutdown_called or sandbox_id in self._local_teardown:
                    rollback = True
                else:
                    self._sandboxes[sandbox_id] = tracked
                    self._thread_sandboxes[key] = sandbox_id
                    self._bump_acquire_epoch_locked(sandbox_id)
                    rollback = False
            if rollback:
                self._destroy_tracked(tracked, reason='acquire_aborted_during_shutdown')
                raise RuntimeError('VeFaaSSandboxProvider shut down during acquire')
            return sandbox_id
        finally:
            with self._lock:
                left = self._acquire_inflight.get(sandbox_id, 1) - 1
                if left <= 0:
                    self._acquire_inflight.pop(sandbox_id, None)
                else:
                    self._acquire_inflight[sandbox_id] = left

    def _create_new_sandbox(
        self,
        sandbox_id: str,
        *,
        thread_id: str | None,
        user_id: str | None,
    ) -> _TrackedVeFaaSSandbox:
        function_id, _ = self._require_provisioning_settings()
        is_request_lifecycle = self._config.get('lifecycle') == 'request'
        if not is_request_lifecycle:
            replicas, total = self._replica_count()
            if total >= replicas:
                evicted = self._evict_oldest_warm()
                self._log_replicas_soft_cap(replicas, sandbox_id, evicted)

        client = self._get_client()
        metadata = self._scoped_metadata(sandbox_id)
        image_info: dict[str, Any] | None = None
        if self._config['image'] or self._config['port'] or self._config['command']:
            image_info = {}
            if self._config['image']:
                image_info['Image'] = self._config['image']
            if self._config['port']:
                image_info['Port'] = self._config['port']
            if self._config['command']:
                image_info['Command'] = self._config['command']

        tos_mount_config = self._build_tos_mount_config(sandbox_id)
        auto_pause_config: dict[str, Any] | None = None
        if self._config['auto_pause']:
            auto_pause_config = {
                'Enable': True,
                'SnapshotType': self._config['snapshot_type'],
            }

        resolved_snapshot_id: str | None = None
        using_thread_snapshot = False
        if thread_id is not None and self._config['snapshot_on_idle']:
            resolved_snapshot_id = self._find_latest_ready_snapshot(function_id, sandbox_id)
            using_thread_snapshot = resolved_snapshot_id is not None
        if resolved_snapshot_id is None:
            resolved_snapshot_id = self._config['snapshot_id']

        create_kwargs: dict[str, Any] = {
            'cpu_milli': self._config['cpu_milli'],
            'memory_mb': self._config['memory_mb'],
            'timeout_minutes': self._config['timeout_minutes'],
            'metadata': metadata,
            'envs': self._config['environment'] or None,
            'instance_image_info': image_info,
            'instance_tos_mount_config': tos_mount_config,
            'session_id': sandbox_id,
            'auto_pause_config': auto_pause_config,
        }
        booted_from_snapshot = resolved_snapshot_id is not None
        try:
            remote_sandbox_id = client.create_sandbox(
                function_id,
                snapshot_id=resolved_snapshot_id,
                **create_kwargs,
            )
        except VeFaaSSnapshotNotFoundError:
            if not using_thread_snapshot:
                raise
            fallback_snapshot_id = self._config['snapshot_id']
            booted_from_snapshot = fallback_snapshot_id is not None
            try:
                remote_sandbox_id = client.create_sandbox(
                    function_id,
                    snapshot_id=fallback_snapshot_id,
                    **create_kwargs,
                )
            except Exception as fallback_exc:
                if thread_id is not None and _is_uncertain_create_error(fallback_exc):
                    self._fence_unknown_create(sandbox_id)
                raise
        except Exception as exc:
            if thread_id is not None and _is_uncertain_create_error(exc):
                self._fence_unknown_create(sandbox_id)
            raise

        sandbox: Any = None
        ownership_taken = False
        try:
            if not self._ownership.take(sandbox_id):
                raise RuntimeError(f'Refused to hand out veFaaS sandbox {sandbox_id}: peer holds teardown lease')
            ownership_taken = True

            deadline = time.monotonic() + self._config['ready_timeout']
            self._wait_for_remote_running_compat(function_id, remote_sandbox_id, deadline=deadline)

            url, headers = self._resolve_data_plane(remote_sandbox_id)
            remaining = max(1, math.ceil(deadline - time.monotonic()))
            poll_backoff = getattr(provider_mod, '_poll_sandbox_ready_backoff', None)
            wait_ready = getattr(provider_mod, 'wait_for_sandbox_ready', wait_for_sandbox_ready)
            ready = (
                poll_backoff(url, timeout=remaining, headers=headers)
                if (is_request_lifecycle and callable(poll_backoff))
                else wait_ready(url, timeout=remaining, headers=headers)
            )
            if not ready:
                raise TimeoutError(
                    f"veFaaS sandbox {remote_sandbox_id} did not become HTTP-ready within {self._config['ready_timeout']}s"
                )

            with self._remote_init_lock(remote_sandbox_id):
                sandbox = self._build_aio_sandbox(sandbox_id, remote_sandbox_id)
                init_state = self._probe_init_marker(sandbox, sandbox_id)
                if init_state == 'invalid':
                    raise RuntimeError(f'Refused to hand out veFaaS sandbox {sandbox_id}: invalid initialization marker')
                if init_state == 'missing':
                    self._initialize_remote_sandbox(
                        sandbox,
                        sandbox_id=sandbox_id,
                        thread_id=thread_id,
                        user_id=user_id,
                    )
                elif booted_from_snapshot and thread_id is not None and user_id:
                    if not self._uses_tos_for_user_data():
                        self._restore_thread_uploads(sandbox, thread_id=thread_id, user_id=user_id)
                    self._upload_shared_skills(sandbox, thread_id=thread_id, user_id=user_id)

            return _TrackedVeFaaSSandbox(
                sandbox_id=sandbox_id,
                remote_sandbox_id=remote_sandbox_id,
                sandbox=sandbox,
                thread_id=thread_id,
                user_id=user_id,
            )
        except Exception:
            if sandbox is not None:
                sandbox.close()
            self._rollback_remote_sandbox(sandbox_id, remote_sandbox_id, release_ownership=ownership_taken)
            raise

    def _wait_for_remote_running_compat(self, function_id: str, remote_sandbox_id: str, *, deadline: float) -> None:
        client = self._get_client()
        attempt = 0
        while True:
            record = client.describe_sandbox(function_id, remote_sandbox_id)
            if record is None:
                raise RuntimeError(f'veFaaS sandbox {remote_sandbox_id} disappeared during startup')
            if record.is_running:
                return
            if record.is_terminal_failure:
                raise RuntimeError(f'veFaaS sandbox {remote_sandbox_id} entered terminal failure state {record.status!r}')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f'Timed out waiting for veFaaS sandbox {remote_sandbox_id} to reach Running state')
            delay = _FAST_READY_BACKOFF_SECONDS[min(attempt, len(_FAST_READY_BACKOFF_SECONDS) - 1)]
            attempt += 1
            time.sleep(min(delay, remaining))

    # ── Scope Bindings & Fail-Closed Host Mirroring ──────────────────────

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
        with self._lock:
            self._workspace_restore_complete[sandbox.id] = False
        complete = bool(self._upload_trees(sandbox, sources, dest_root=USER_DATA_ROOT))
        with self._lock:
            self._workspace_restore_complete[sandbox.id] = complete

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

    @staticmethod
    def _host_tree_parts(remote_path: str, *, remote_root: str) -> tuple[str, ...]:
        prefix = f'{remote_root}/'
        if not remote_path.startswith(prefix) or '\\' in remote_path or '\x00' in remote_path:
            raise ValueError(f'Path is outside {remote_root}')
        parts = remote_path[len(prefix) :].split('/')
        is_windows = os.name == 'nt'
        windows_reserved = getattr(provider_mod, '_WINDOWS_RESERVED_NAMES', frozenset()) if is_windows else frozenset()
        for part in parts:
            if part in {'', '.', '..'}:
                raise ValueError('Unsafe remote path')
            if is_windows and (
                ':' in part
                or part.partition('.')[0].rstrip(' ').upper() in windows_reserved
                or part.endswith((' ', '.'))
            ):
                raise ValueError('Unsafe remote path')
        return tuple(parts)

    @classmethod
    def _host_ambiguous_tree_paths(cls, remote_paths: list[str], *, remote_root: str) -> set[str]:
        components: dict[tuple[int, str], tuple[str, int]] = {}
        ambiguous: set[int] = set()
        path_nodes: dict[str, list[int]] = {}
        for remote_path in remote_paths:
            try:
                parts = cls._host_tree_parts(remote_path, remote_root=remote_root)
            except ValueError:
                continue
            parent = 0
            nodes = path_nodes.setdefault(remote_path, [])
            for part in parts:
                key = (parent, cls._output_name_key(part))
                spelling, node = components.setdefault(key, (part, len(components) + 1))
                if spelling != part:
                    ambiguous.add(node)
                nodes.append(node)
                parent = node
        return {path for path, nodes in path_nodes.items() if ambiguous.intersection(nodes)}

    @classmethod
    def _host_tree_destination(cls, root: Path, remote_path: str, *, remote_root: str) -> Path:
        parts = cls._host_tree_parts(remote_path, remote_root=remote_root)
        target = root.joinpath(*PurePosixPath(*parts).parts)
        for component in reversed((target, *target.parents)):
            if component.is_symlink() or getattr(component, 'is_junction', lambda: False)():
                raise ValueError('Symlinked mirror destination')
        parent = root
        for part in parts:
            if parent.is_dir():
                key = cls._output_name_key(part)
                with os.scandir(parent) as entries:
                    if any(entry.name != part and cls._output_name_key(entry.name) == key for entry in entries):
                        raise ValueError('Mirror destination aliases an existing path')
            parent = parent / part
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists() and not stat.S_ISREG(target.stat().st_mode):
            raise ValueError('Mirror destination is not a regular file')
        return target

    def _list_remote_files(
        self,
        sandbox: Any,
        *,
        remote_root: str,
        max_listing_bytes: int,
        require_dir: bool = False,
    ) -> tuple[bool, list[str], set[str], str]:
        """List regular files and executable bits under ``remote_root`` with completion and truncation verification."""
        quoted_root = shlex.quote(remote_root)
        require_dir_check = f'if [ ! -d {quoted_root} ]; then exit 4; fi; ' if require_dir else ''
        script = (
            'set +e; ( '
            f'if [ -L {quoted_root} ]; then exit 2; fi; '
            f'{require_dir_check}'
            "printf 'DEERFLOW_VEFAAS_%s\\n' 'SYNC_LIST_BEGIN'; "
            f'if [ -d {quoted_root} ]; then '
            f'{{ rc=$( {{ {{ find {quoted_root} -type f 2>/dev/null; printf "%s" "$?" >&3; }} '
            f'| {{ head -c {max_listing_bytes + 2} >&4; cat >/dev/null; }}; }} 3>&1 ); }} 4>&1; '
            '[ "$rc" = "0" ] || exit 3; '
            'fi; '
            "printf '\\nDEERFLOW_VEFAAS_%s\\n' 'SYNC_LIST_OK'; "
            "printf 'DEERFLOW_VEFAAS_%s\\n' 'SYNC_EXEC_BEGIN'; "
            f'if [ -d {quoted_root} ]; then '
            f'{{ rc=$( {{ {{ find {quoted_root} -type f -perm -0100 2>/dev/null; printf "%s" "$?" >&3; }} '
            f'| {{ head -c {max_listing_bytes + 2} >&4; cat >/dev/null; }}; }} 3>&1 ); }} 4>&1; '
            '[ "$rc" = "0" ] || exit 3; '
            'fi; '
            "printf '\\nDEERFLOW_VEFAAS_%s\\n' 'SYNC_EXEC_OK' )"
        )
        raw_output = sandbox.execute_command(script)
        if not isinstance(raw_output, str) or not raw_output:
            return False, [], set(), 'empty listing output'
        lines = [line.rstrip('\r') for line in raw_output.split('\n')]
        try:
            begin_idx = next(i for i, line in enumerate(lines) if line == _SYNC_LIST_BEGIN_MARKER)
        except StopIteration:
            return False, [], set(), 'missing listing begin marker'
        end_idx: int | None = None
        for i in range(begin_idx + 1, len(lines)):
            if lines[i] == _SYNC_LIST_OK_MARKER:
                end_idx = i
                break
        if end_idx is None:
            return False, [], set(), 'missing listing end marker'
        body_lines = lines[begin_idx + 1 : end_idx]
        body_bytes = '\n'.join(body_lines).encode('utf-8', errors='ignore')
        if len(body_bytes) > max_listing_bytes:
            return False, [], set(), f'listing exceeded {max_listing_bytes} bytes'
        prefix = f'{remote_root}/'
        remote_paths: list[str] = []
        for raw_line in body_lines:
            if raw_line == '':
                continue
            if not raw_line.startswith(prefix):
                return False, [], set(), f'unexpected listing line outside {remote_root}'
            remote_paths.append(raw_line)

        exec_begin_idx: int | None = None
        for i in range(end_idx + 1, len(lines)):
            if lines[i] == _SYNC_EXEC_BEGIN_MARKER:
                exec_begin_idx = i
                break
        if exec_begin_idx is None:
            return False, [], set(), 'missing executable listing begin marker'
        exec_end_idx: int | None = None
        for i in range(exec_begin_idx + 1, len(lines)):
            if lines[i] == _SYNC_EXEC_OK_MARKER:
                exec_end_idx = i
                break
        if exec_end_idx is None:
            return False, [], set(), 'missing executable listing end marker'
        exec_body_lines = lines[exec_begin_idx + 1 : exec_end_idx]
        exec_body_bytes = '\n'.join(exec_body_lines).encode('utf-8', errors='ignore')
        if len(exec_body_bytes) > max_listing_bytes:
            return False, [], set(), f'executable listing exceeded {max_listing_bytes} bytes'
        exec_paths: set[str] = set()
        for raw_line in exec_body_lines:
            if raw_line == '':
                continue
            if not raw_line.startswith(prefix):
                return False, [], set(), f'unexpected executable listing line outside {remote_root}'
            exec_paths.add(raw_line)

        return True, remote_paths, exec_paths, ''

    def _sync_directory_to_host(
        self,
        sandbox: Any,
        *,
        remote_root: str,
        host_root: Path,
        label: str,
        prune_deleted: bool = False,
        require_dir: bool = False,
    ) -> None:
        """Fail-closed sync of ``remote_root`` to ``host_root``.

        Raises ``VeFaaSSyncIncompleteError`` on any command/download/filesystem error,
        unverified listing (including connection errors/timeouts returned as text),
        case-colliding filenames, or any listing/file-count/byte-size/deadline limit.
        When ``prune_deleted=True``, stages every file first and prunes deleted Host
        files only after the full verified transfer succeeds.
        """
        max_listing_bytes = int(self._config.get('max_sync_listing_bytes', _MAX_SYNC_LISTING_BYTES))
        max_files = int(self._config.get('max_sync_files', _MAX_SYNC_FILES))
        max_total_bytes = int(self._config.get('max_sync_total_bytes', _MAX_SYNC_TOTAL_BYTES))
        max_file_bytes = int(self._config.get('max_sync_file_bytes', DEFAULT_DOWNLOAD_LIMIT))
        deadline = time.monotonic() + float(self._config.get('sync_deadline_seconds', _SYNC_DEADLINE_SECONDS))

        try:
            listing_ok, remote_paths, exec_paths, reason = self._list_remote_files(
                sandbox,
                remote_root=remote_root,
                max_listing_bytes=max_listing_bytes,
                require_dir=require_dir,
            )
        except Exception as exc:
            raise VeFaaSSyncIncompleteError(
                f'veFaaS {label} sync listing failed: {self._redact(exc)}',
                reason_code='listing_incomplete',
                sandbox_id=getattr(sandbox, 'id', None),
            ) from exc

        if not listing_ok:
            raise VeFaaSSyncIncompleteError(
                f'veFaaS {label} sync listing incomplete ({reason}); keeping sandbox until sync completes',
                reason_code='listing_incomplete',
                sandbox_id=getattr(sandbox, 'id', None),
            )

        unsafe_paths: list[str] = []
        for remote_path in remote_paths:
            try:
                self._host_tree_parts(remote_path, remote_root=remote_root)
            except ValueError:
                unsafe_paths.append(remote_path)
        if unsafe_paths:
            raise VeFaaSSyncIncompleteError(
                f'veFaaS {label} sync found unsupported path(s): {", ".join(unsafe_paths[:5])}; keeping sandbox until rescued',
                reason_code='unsafe_path',
                blocking_paths=tuple(unsafe_paths[:20]),
                sandbox_id=getattr(sandbox, 'id', None),
            )

        ambiguous_paths = sorted(self._host_ambiguous_tree_paths(remote_paths, remote_root=remote_root))
        if ambiguous_paths:
            raise VeFaaSSyncIncompleteError(
                f'veFaaS {label} sync found case-colliding path(s): {", ".join(ambiguous_paths[:5])}; keeping sandbox until rescued',
                reason_code='case_collision',
                blocking_paths=tuple(ambiguous_paths[:20]),
                sandbox_id=getattr(sandbox, 'id', None),
            )

        if len(remote_paths) > max_files:
            raise VeFaaSSyncIncompleteError(
                f'veFaaS {label} sync stopped at file limit ({len(remote_paths)} > {max_files}); keeping sandbox until rescued',
                reason_code='file_limit',
                sandbox_id=getattr(sandbox, 'id', None),
            )

        if not prune_deleted:
            total = 0
            for remote_path in remote_paths:
                if total >= max_total_bytes:
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} sync stopped at byte limit ({max_total_bytes}); keeping sandbox until rescued',
                        reason_code='byte_limit',
                        blocking_paths=(remote_path,),
                        sandbox_id=getattr(sandbox, 'id', None),
                    )
                if time.monotonic() >= deadline:
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} sync exceeded deadline; keeping sandbox until sync completes',
                        reason_code='deadline_exceeded',
                        sandbox_id=getattr(sandbox, 'id', None),
                    )

                staged: Path | None = None
                try:
                    target = self._host_tree_destination(host_root, remote_path, remote_root=remote_root)
                    remaining_budget = min(max_file_bytes, max_total_bytes - total)
                    data = sandbox.download_file(remote_path, max_bytes=remaining_budget)
                    if len(data) > remaining_budget:
                        raise VeFaaSSyncIncompleteError(
                            f'veFaaS {label} sync exceeded byte limit ({remaining_budget}) on {remote_path}',
                            reason_code='byte_limit',
                            blocking_paths=(remote_path,),
                            sandbox_id=getattr(sandbox, 'id', None),
                        )
                    total += len(data)
                    with tempfile.NamedTemporaryFile(prefix='.vefaas-sync-', dir=target.parent, delete=False) as tmp:
                        staged = Path(tmp.name)
                        tmp.write(data)
                    os.chmod(staged, 0o755 if remote_path in exec_paths else 0o644)
                    self._host_tree_destination(host_root, remote_path, remote_root=remote_root)
                    staged.replace(target)
                except VeFaaSSyncIncompleteError:
                    raise
                except ValueError as exc:
                    msg = str(exc)
                    is_alias = 'aliases an existing path' in msg
                    is_size = 'max_bytes' in msg or 'exceeded' in msg
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} sync failed for {remote_path}: {self._redact(exc)}',
                        reason_code='case_collision' if is_alias else ('byte_limit' if is_size else 'sync_incomplete'),
                        blocking_paths=(remote_path,),
                        sandbox_id=getattr(sandbox, 'id', None),
                    ) from exc
                except Exception as exc:
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} sync failed for {remote_path}: {self._redact(exc)}',
                        reason_code='download_failed',
                        blocking_paths=(remote_path,),
                        sandbox_id=getattr(sandbox, 'id', None),
                    ) from exc
                finally:
                    if staged is not None:
                        staged.unlink(missing_ok=True)
            return

        # Pruned workspace reconciliation: stage ALL files before mutating host_root.
        for component in reversed((host_root, *host_root.parents)):
            if component.is_symlink() or getattr(component, 'is_junction', lambda: False)():
                raise VeFaaSSyncIncompleteError(
                    f'Refusing symlinked veFaaS {label} destination',
                    reason_code='unsafe_path',
                    sandbox_id=getattr(sandbox, 'id', None),
                )
        if not remote_paths and not host_root.exists():
            return

        total = 0
        host_root.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix='.vefaas-ws-sync-', dir=host_root.parent) as stage_dir_str:
            stage_root = Path(stage_dir_str)
            staged_files: dict[tuple[str, ...], Path] = {}
            for remote_path in remote_paths:
                if total >= max_total_bytes:
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} sync stopped at byte limit ({max_total_bytes}); keeping sandbox until rescued',
                        reason_code='byte_limit',
                        blocking_paths=(remote_path,),
                        sandbox_id=getattr(sandbox, 'id', None),
                    )
                if time.monotonic() >= deadline:
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} sync exceeded deadline; keeping sandbox until sync completes',
                        reason_code='deadline_exceeded',
                        sandbox_id=getattr(sandbox, 'id', None),
                    )
                parts = self._host_tree_parts(remote_path, remote_root=remote_root)
                try:
                    remaining_budget = min(max_file_bytes, max_total_bytes - total)
                    data = sandbox.download_file(remote_path, max_bytes=remaining_budget)
                    if len(data) > remaining_budget:
                        raise VeFaaSSyncIncompleteError(
                            f'veFaaS {label} sync exceeded byte limit ({remaining_budget}) on {remote_path}',
                            reason_code='byte_limit',
                            blocking_paths=(remote_path,),
                            sandbox_id=getattr(sandbox, 'id', None),
                        )
                    total += len(data)
                    stage_target = stage_root.joinpath(*PurePosixPath(*parts).parts)
                    stage_target.parent.mkdir(parents=True, exist_ok=True)
                    stage_target.write_bytes(data)
                    os.chmod(stage_target, 0o755 if remote_path in exec_paths else 0o644)
                    staged_files[parts] = stage_target
                except VeFaaSSyncIncompleteError:
                    raise
                except ValueError as exc:
                    msg = str(exc)
                    is_size = 'max_bytes' in msg or 'exceeded' in msg
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} sync failed for {remote_path}: {self._redact(exc)}',
                        reason_code='byte_limit' if is_size else 'sync_incomplete',
                        blocking_paths=(remote_path,),
                        sandbox_id=getattr(sandbox, 'id', None),
                    ) from exc
                except Exception as exc:
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} sync failed for {remote_path}: {self._redact(exc)}',
                        reason_code='download_failed',
                        blocking_paths=(remote_path,),
                        sandbox_id=getattr(sandbox, 'id', None),
                    ) from exc

            # Validate target tree contains no symlinks before any deletion or replacement.
            for parts in staged_files:
                probe = host_root
                for part in parts:
                    probe = probe / part
                    if probe.is_symlink() or getattr(probe, 'is_junction', lambda: False)():
                        raise VeFaaSSyncIncompleteError(
                            f'Refusing symlinked veFaaS {label} destination',
                            reason_code='unsafe_path',
                            sandbox_id=getattr(sandbox, 'id', None),
                        )

            needed_dirs: set[tuple[str, ...]] = {
                parts[:idx] for parts in staged_files for idx in range(1, len(parts))
            }
            if host_root.exists():
                if not host_root.is_dir():
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} mirror destination is not a directory',
                        reason_code='unsafe_path',
                        sandbox_id=getattr(sandbox, 'id', None),
                    )
                for dirpath, dirnames, filenames in os.walk(host_root, topdown=False, followlinks=False):
                    cur_dir = Path(dirpath)
                    for fname in filenames:
                        fpath = cur_dir / fname
                        if fpath.is_symlink() or getattr(fpath, 'is_junction', lambda: False)():
                            continue
                        rel_parts = fpath.relative_to(host_root).parts
                        if rel_parts not in staged_files and stat.S_ISREG(fpath.lstat().st_mode):
                            fpath.unlink()
                    for dname in dirnames:
                        dpath = cur_dir / dname
                        if dpath.is_symlink() or getattr(dpath, 'is_junction', lambda: False)():
                            continue
                        rel_dir_parts = dpath.relative_to(host_root).parts
                        if rel_dir_parts not in needed_dirs:
                            try:
                                dpath.rmdir()
                            except OSError:
                                # Keep non-empty directories containing protected or non-regular entries.
                                logger.debug('Keeping non-empty workspace directory %s during prune', dpath)

            for parts, staged_path in staged_files.items():
                target = host_root.joinpath(*PurePosixPath(*parts).parts)
                for component in reversed((target, *target.parents)):
                    if component.is_symlink() or getattr(component, 'is_junction', lambda: False)():
                        raise VeFaaSSyncIncompleteError(
                            f'Refusing symlinked veFaaS {label} destination',
                            reason_code='unsafe_path',
                            sandbox_id=getattr(sandbox, 'id', None),
                        )
                target.parent.mkdir(parents=True, exist_ok=True)
                if target.exists() and not stat.S_ISREG(target.lstat().st_mode):
                    raise VeFaaSSyncIncompleteError(
                        f'veFaaS {label} mirror destination is not a regular file',
                        reason_code='unsafe_path',
                        sandbox_id=getattr(sandbox, 'id', None),
                    )
                staged_path.replace(target)

    def _sync_outputs_to_host(self, sandbox: Any, *, thread_id: str, user_id: str) -> None:
        binding = self._require_binding(sandbox.id, user_id=user_id, thread_id=thread_id)
        host_root = binding.paths.sandbox_outputs_dir(binding.owner_thread_id, user_id=binding.owner_user_id)
        self._sync_directory_to_host(
            sandbox,
            remote_root=OUTPUTS_ROOT,
            host_root=host_root,
            label='output',
            prune_deleted=False,
        )

    def _sync_workspace_to_host(self, sandbox: Any, *, thread_id: str, user_id: str) -> None:
        binding = self._require_binding(sandbox.id, user_id=user_id, thread_id=thread_id)
        host_root = binding.paths.sandbox_work_dir(binding.owner_thread_id, user_id=binding.owner_user_id)
        with self._lock:
            prune_deleted = bool(self._workspace_restore_complete.get(sandbox.id, False))
        self._sync_directory_to_host(
            sandbox,
            remote_root=WORKSPACE_ROOT,
            host_root=host_root,
            label='workspace',
            prune_deleted=prune_deleted,
            require_dir=True,
        )

    def release(self, sandbox_id: str) -> None:
        """Sync outputs and workspace to Host before destroying or parking the remote sandbox.

        If any sync operation fails or stops at a limit, ``VeFaaSSyncIncompleteError`` is
        raised BEFORE popping ``self._sandboxes[sandbox_id]`` or calling ``KillSandbox``.
        """
        with self._lock:
            if sandbox_id not in self._sandboxes:
                return
        try:
            with self._acquire_serializer.hold(sandbox_id):
                self._release_scope_preserve_on_sync_failure(sandbox_id)
        except AcquireSerializerClosed:
            with self._lock:
                untracked = sandbox_id not in self._sandboxes
            if not untracked:
                raise

    def _release_scope_preserve_on_sync_failure(self, sandbox_id: str) -> None:
        with self._lock:
            tracked = self._sandboxes.get(sandbox_id)
        if tracked is None:
            return
        if not self._uses_tos_for_user_data() and tracked.thread_id and tracked.user_id:
            remote_id = tracked.remote_sandbox_id
            with self._lock:
                if self._shutdown_called or self._sandboxes.get(sandbox_id) is not tracked:
                    return
                self._mirroring_output_ids.add(remote_id)
            try:
                self._sync_outputs_to_host(tracked.sandbox, thread_id=tracked.thread_id, user_id=tracked.user_id)
                if self._config.get('sync_workspace_on_release', True):
                    self._sync_workspace_to_host(tracked.sandbox, thread_id=tracked.thread_id, user_id=tracked.user_id)
            except VeFaaSSyncIncompleteError:
                raise
            except Exception as exc:
                raise VeFaaSSyncIncompleteError(
                    f'Failed to synchronize veFaaS user data for {sandbox_id}: {self._redact(exc)}'
                ) from exc
            finally:
                with self._lock:
                    self._mirroring_output_ids.discard(remote_id)

        needs_recycle = self._is_sandbox_dirty(tracked.sandbox)
        is_request_lifecycle = self._config.get('lifecycle') == 'request'
        with self._lock:
            if self._sandboxes.get(sandbox_id) is not tracked:
                return
            self._sandboxes.pop(sandbox_id)
            for key in [k for k, v in self._thread_sandboxes.items() if v == sandbox_id]:
                self._thread_sandboxes.pop(key, None)
            destroy_now = needs_recycle or is_request_lifecycle or self._shutdown_called or not self._accepting
            if destroy_now:
                self._pending_destroys[tracked.remote_sandbox_id] = tracked
            else:
                self._warm_pool[sandbox_id] = (tracked, time.monotonic())
        if destroy_now:
            if needs_recycle:
                reason = 'recycle_corrupted'
            elif is_request_lifecycle:
                reason = 'request_lifecycle_complete'
            else:
                reason = 'released_during_shutdown'
            self._destroy_tracked(tracked, reason=reason, require_pending=True)

    # ── Verifiable Scoped Unit Teardown ──────────────────────────────────

    def _storage_prefix_for_scope(self, sandbox_id: str) -> str | None:
        tos_cfg = self._config.get('tos_mount')
        if not tos_cfg:
            return None
        prefix = tos_cfg['prefix']
        return f"s3://{tos_cfg['bucket']}/{prefix}/{sandbox_id}/" if prefix else f"s3://{tos_cfg['bucket']}/{sandbox_id}/"

    def delete_scoped_unit(
        self,
        sandbox_id: str,
        *,
        revoke_key: Callable[[], None] | None = None,
        purge_storage: Callable[[str | None], None] | None = None,
    ) -> dict[str, Any]:
        """Run strict verifiable teardown for ``sandbox_id`` and return a structured deletion receipt."""
        if not isinstance(sandbox_id, str) or not sandbox_id.strip():
            raise ValueError('sandbox_id must be a non-empty string')
        target = sandbox_id.strip()

        if revoke_key is not None:
            revoke_key()

        with self._acquire_serializer.hold(target):
            function_id, _ = self._require_provisioning_settings()
            client = self._get_client()

            with self._lock:
                tracked_entries: list[_TrackedVeFaaSSandbox] = []
                active = self._sandboxes.get(target)
                if active is not None:
                    tracked_entries.append(active)
                warm_entry = self._warm_pool.get(target)
                if warm_entry is not None and warm_entry[0] not in tracked_entries:
                    tracked_entries.append(warm_entry[0])
                for entry in self._pending_destroys.values():
                    if entry.sandbox_id == target and entry not in tracked_entries:
                        tracked_entries.append(entry)

                in_flight_remote_ids = {
                    entry.remote_sandbox_id
                    for entry in tracked_entries
                    if entry.remote_sandbox_id in self._mirroring_output_ids
                    or entry.remote_sandbox_id in self._snapshotting_remote_ids
                }
                if in_flight_remote_ids:
                    raise VeFaaSWriterFencedError(
                        f"Cannot delete veFaaS unit {target}: mirror or snapshot in progress for {', '.join(sorted(in_flight_remote_ids))}",
                        sandbox_id=target,
                        remote_ids=tuple(sorted(in_flight_remote_ids)),
                    )

                remote_ids: set[str] = {entry.remote_sandbox_id for entry in tracked_entries}
                remote_ids.update(rid for rid, rb in self._pending_rollbacks.items() if rb.sandbox_id == target)
                remote_ids.update(self._quarantined_remote_ids.get(target, set()))
                scope_fenced = target in self._quarantined_scopes

            fenced_remotes = sorted(rid for rid in remote_ids if self._is_remote_snapshot_fenced(rid))
            if fenced_remotes:
                raise VeFaaSWriterFencedError(
                    f"Cannot delete veFaaS unit {target}: snapshot fence active for {', '.join(fenced_remotes)}",
                    sandbox_id=target,
                    remote_ids=tuple(fenced_remotes),
                )

            if not self._ownership.claim(target, for_destroy=True):
                raise VeFaaSWriterFencedError(
                    f'Cannot delete veFaaS unit {target}: owned by a live peer',
                    sandbox_id=target,
                    remote_ids=tuple(sorted(remote_ids)),
                )

            expected_metadata = {
                META_KEY_PROVIDER: META_VAL_PROVIDER,
                META_KEY_SANDBOX_ID: target,
            }
            try:
                discovered = client.list_sandboxes(function_id, metadata=expected_metadata)
                discovered_non_terminal: set[str] = set()
                for record in discovered:
                    if record.is_terminal_failure:
                        continue
                    if any(record.metadata.get(k) != v for k, v in expected_metadata.items()):
                        continue
                    discovered_non_terminal.add(record.id)
                    remote_ids.add(record.id)

                if scope_fenced and not remote_ids:
                    raise VeFaaSWriterFencedError(
                        f'Cannot delete veFaaS unit {target}: writer-fenced after an unknown-outcome CreateSandbox',
                        sandbox_id=target,
                    )
            except Exception:
                self._release_ownership_best_effort(target, context='aborted delete before teardown')
                raise

            if remote_ids:
                with self._lock:
                    self._local_teardown[target] = self._local_teardown.get(target, 0) + 1
                    self._quarantined_remote_ids.setdefault(target, set()).update(remote_ids)
                self._persist_quarantine_state()

            killed_remote_ids: list[str] = []
            still_present: list[str] = []
            try:
                for entry in tracked_entries:
                    entry.sandbox.close()
                for remote_id in sorted(remote_ids):
                    try:
                        client.kill_sandbox(function_id, remote_id)
                        if self._confirm_remote_absent(function_id, remote_id):
                            killed_remote_ids.append(remote_id)
                            with self._lock:
                                self._pending_destroys.pop(remote_id, None)
                                self._pending_rollbacks.pop(remote_id, None)
                                bucket = self._quarantined_remote_ids.get(target)
                                if bucket is not None:
                                    bucket.discard(remote_id)
                                    if not bucket:
                                        self._quarantined_remote_ids.pop(target, None)
                            self._persist_quarantine_state()
                        else:
                            still_present.append(remote_id)
                    except Exception as exc:
                        raise VeFaaSWriterFencedError(
                            f'Failed to confirm veFaaS sandbox {remote_id} absent during delete of {target}: {self._redact(exc)}',
                            sandbox_id=target,
                            remote_ids=(remote_id,),
                        ) from exc
                if still_present:
                    raise VeFaaSWriterFencedError(
                        f"Cannot finish deleting veFaaS unit {target}: remote generation(s) still active: {', '.join(still_present)}",
                        sandbox_id=target,
                        remote_ids=tuple(still_present),
                    )
                with self._lock:
                    self._sandboxes.pop(target, None)
                    self._warm_pool.pop(target, None)
                    self._workspace_restore_complete.pop(target, None)
                    for key in [k for k, v in self._thread_sandboxes.items() if v == target]:
                        self._thread_sandboxes.pop(key, None)
                    if scope_fenced and discovered_non_terminal:
                        self._quarantined_scopes.discard(target)
                self._persist_quarantine_state()
            finally:
                if remote_ids:
                    with self._lock:
                        remaining_teardowns = self._local_teardown.get(target, 1) - 1
                        if remaining_teardowns <= 0:
                            self._local_teardown.pop(target, None)
                        else:
                            self._local_teardown[target] = remaining_teardowns

            self._ownership.release(target)

            snapshots = self._list_scoped_snapshots(function_id, target)
            deleted_snapshot_ids: list[str] = []
            snapshot_errors: list[str] = []
            for snap in snapshots:
                try:
                    client.delete_sandbox_snapshot(function_id, snap.id)
                    deleted_snapshot_ids.append(snap.id)
                except (VeFaaSApiError, httpx.HTTPError, OSError, RuntimeError, ValueError) as exc:
                    snapshot_errors.append(f'{snap.id}: {self._redact(exc)}')
            if snapshot_errors:
                raise RuntimeError(
                    f"Failed to delete metadata-verified snapshots for veFaaS unit {target}: {'; '.join(snapshot_errors)}"
                )

            storage_prefix = self._storage_prefix_for_scope(target)
            storage_purged = False
            if purge_storage is not None:
                purge_storage(storage_prefix)
                storage_purged = True

            return {
                'sandbox_id': target,
                'killed_remote_ids': killed_remote_ids,
                'deleted_snapshot_ids': deleted_snapshot_ids,
                'storage_prefix': storage_prefix,
                'storage_purged': storage_purged,
            }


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


class _BrokerHTTPServer(ThreadingHTTPServer):
    request_queue_size = 64
    daemon_threads = True


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    timeout = 60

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
        if self.command != 'HEAD':
            self.wfile.write(data)

    def _extract_key(self) -> str:
        api_key = self.headers.get('X-API-Key', '')
        if api_key:
            return api_key
        scheme, _, token = self.headers.get('Authorization', '').partition(' ')
        return token if scheme == 'Bearer' else ''

    def _read_body(self, *, limit: int = MAX_BODY) -> bytes:
        length = int(self.headers.get('Content-Length') or 0)
        if not 0 <= length <= limit:
            raise OverflowError('unsupported request size')
        data = self.rfile.read(length) if length > 0 else b''
        if len(data) != length:
            raise ValueError('incomplete request body')
        return data

    def handle_proxy(self, broker: Broker, url: Any) -> None:
        """Forward data-plane HTTP calls with ``_resolve_data_plane()`` instance & auth headers intact."""
        raw_segments = url.path.lstrip('/').split('/', 2)
        proxy_token = raw_segments[1] if len(raw_segments) >= 2 else ''
        subpath = raw_segments[2] if len(raw_segments) >= 3 else ''
        if not PROXY_TOKEN_RE.fullmatch(proxy_token):
            self.reply(401, {'detail': 'unknown or revoked sandbox proxy token'})
            return
        if any(seg == '..' for seg in subpath.split('/')):
            self.reply(422, {'detail': 'unsafe sandbox proxy path'})
            return

        resolved = broker.enter_proxy_route(proxy_token, self.connection)
        if resolved is None:
            self.reply(401, {'detail': 'unknown or revoked sandbox proxy token'})
            return
        route, unit = resolved
        try:
            req_body = self._read_body(limit=MAX_PROXY_BODY)
            upstream_base, upstream_headers = broker.provider._resolve_data_plane(route.remote_id)
            target_url = f"{upstream_base.rstrip('/')}/{subpath}" if subpath else upstream_base.rstrip('/')
            if url.query:
                target_url = f'{target_url}?{url.query}'

            reserved_lower = {
                *_HOP_BY_HOP_HEADERS,
                'host',
                'content-length',
                'accept-encoding',
                'x-api-key',
                'authorization',
                'x-faas-instance-name',
                *(k.lower() for k in upstream_headers),
            }
            forward_headers: dict[str, str] = {'Accept-Encoding': 'identity'}
            for hdr_key, hdr_val in self.headers.items():
                if hdr_key.lower() not in reserved_lower:
                    forward_headers[hdr_key] = hdr_val
            forward_headers.update(upstream_headers)

            with broker.proxy_http_client.stream(
                self.command,
                target_url,
                content=req_body if req_body else None,
                headers=forward_headers,
            ) as upstream_resp:
                content_type = upstream_resp.headers.get('content-type', '')
                is_sse = content_type.lower().startswith('text/event-stream')
                if is_sse:
                    self.close_connection = True
                    self.send_response(upstream_resp.status_code)
                    for rk, rv in upstream_resp.headers.items():
                        if rk.lower() not in (*_HOP_BY_HOP_HEADERS, 'content-length', 'content-encoding'):
                            self.send_header(rk, rv)
                    self.send_header('Connection', 'close')
                    self.end_headers()
                    if self.command != 'HEAD':
                        for chunk in upstream_resp.iter_raw():
                            if chunk:
                                self.wfile.write(chunk)
                                self.wfile.flush()
                else:
                    body_bytes = upstream_resp.read()
                    self.close_connection = True
                    self.send_response(upstream_resp.status_code)
                    for rk, rv in upstream_resp.headers.items():
                        if rk.lower() not in (*_HOP_BY_HOP_HEADERS, 'content-length', 'content-encoding'):
                            self.send_header(rk, rv)
                    self.send_header('Content-Length', str(len(body_bytes)))
                    self.send_header('Connection', 'close')
                    self.end_headers()
                    if self.command != 'HEAD':
                        self.wfile.write(body_bytes)
        except OverflowError:
            self.reply(413, {'detail': 'unsupported request size'})
        except httpx.HTTPError as exc:
            self.reply(502, {'detail': 'sandbox_data_plane_unavailable', 'message': broker.redact(exc)[:300]})
        finally:
            unit.leave(self.connection)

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
        #   POST   /api/units/{unit_scope}/rescue
        #   POST   /api/units/{unit_scope}/discard-unsynced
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
            raw_body = self._read_body()
            if is_unit_admin:
                if not all(NAME.fullmatch(p) for p in parts[2:]):
                    return 422, {'detail': 'invalid unit scope'}
                if self.command == 'DELETE' and len(parts) == 3:
                    return 200, broker.delete_unit_by_scope(parts[2])
                if self.command == 'POST' and len(parts) == 4 and parts[3] == 'drain':
                    broker.drain_unit_by_scope(parts[2])
                    return 200, {'unit_scope': parts[2], 'status': 'drained'}
                if self.command == 'POST' and len(parts) == 4 and parts[3] == 'rescue':
                    return 200, broker.rescue_unit_sandboxes(parts[2])
                if self.command == 'POST' and len(parts) == 4 and parts[3] == 'discard-unsynced':
                    payload = json.loads(raw_body) if raw_body else {}
                    if not isinstance(payload, dict) or payload.get('confirm_discard') is not True:
                        return 422, {'detail': 'confirm_discard: true is required'}
                    return 200, broker.discard_unsynced_unit(parts[2], confirm_discard=True)
                return 404, {'detail': 'not found'}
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
                    raise TypeError('expected JSON object')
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

    def _dispatch(self) -> None:
        self.close_connection = True
        broker: Broker = self.server.broker  # type: ignore[attr-defined]
        url = urlsplit(self.path)
        if url.path == '/proxy' or url.path.startswith('/proxy/'):
            try:
                self.handle_proxy(broker, url)
            except OSError:
                pass
            return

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
        except VeFaaSSyncIncompleteError as error:
            status, body = 503, {
                'detail': 'drain_incomplete',
                'reason_code': error.reason_code,
                'blocking_paths': list(error.blocking_paths),
                'sandbox_id': error.sandbox_id,
                'remote_id': error.remote_id,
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

    do_GET = do_POST = do_DELETE = do_PUT = do_PATCH = do_HEAD = _dispatch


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
        data_plane_client: httpx.Client | None = None,
        tos_http_client: httpx.Client | None = None,
        vefaas_overrides: Mapping[str, Any] | None = None,
        sandbox_overrides: Mapping[str, Any] | None = None,
        purge_storage: Callable[[str | None], None] | None = None,
        max_cells: int = MAX_CELLS,
    ) -> None:
        self.lock = threading.Lock()
        self._scope_file_lock = threading.Lock()
        self.units: dict[str, Unit] = {}
        self._proxy_routes: dict[str, _ProxyRoute] = {}
        self._proxy_tokens_by_target: dict[tuple[str, str, str], str] = {}
        self.max_cells = max_cells
        configured_admin = admin_key or os.environ.get('BOT_VEFAAS_ADMIN_KEY', '').strip()
        self.admin_key = configured_admin or secrets.token_hex(32)

        if provider is not None:
            self.provider = provider
        else:
            app_cfg = build_host_app_config(
                state_dir=state_dir,
                quarantine_state_path=quarantine_state_path,
                vefaas_overrides=vefaas_overrides,
                sandbox_overrides=sandbox_overrides,
            )
            self.provider = _HostScopedVeFaaSProvider(app_config=app_cfg, client=client)
        self.provider._extra_secrets_fn = self._active_broker_secrets

        self._owns_proxy_http_client = data_plane_client is None
        self.proxy_http_client = data_plane_client or httpx.Client(
            timeout=httpx.Timeout(600.0, connect=10.0),
            follow_redirects=False,
            trust_env=False,
            limits=httpx.Limits(max_connections=64, max_keepalive_connections=16),
        )
        self._tos_http_client = tos_http_client
        self.purge_storage: Callable[[str | None], None] | None = (
            purge_storage
            if purge_storage is not None
            else (self._default_purge_tos_prefix if self.provider._config.get('tos_mount') else None)
        )

        qpath: Path | None = self.provider._config.get('quarantine_state_path')
        self.scope_index_path: Path | None = (
            qpath.with_name(qpath.name + '.scopes.json') if qpath is not None else None
        )
        # unit_scope -> {request_sandbox_id: scoped_id}
        self._unit_scopes: dict[str, dict[str, str]] = {}
        self._sync_blocks: dict[str, dict[str, dict[str, Any]]] = {}
        self._load_scope_index()

        self.server = _BrokerHTTPServer((address, 0), Handler)
        self.server.broker = self  # type: ignore[attr-defined]
        self.port = self.server.server_port
        self.url = f'http://{address}:{self.port}'
        threading.Thread(target=self.server.serve_forever, name='vefaas-cell-broker', daemon=True).start()

    # ── Built-in TOS Purge ───────────────────────────────────────────────

    def _resolve_tos_endpoint(self) -> str:
        configured = str(self.provider._config.get('tos_endpoint') or '').strip()
        if configured:
            return configured
        tos_cfg = self.provider._config.get('tos_mount')
        if isinstance(tos_cfg, Mapping) and tos_cfg.get('endpoint'):
            return str(tos_cfg['endpoint']).strip()
        region = str(self.provider._config.get('region') or '').strip()
        if not region:
            raise RuntimeError('TOS storage purge requires region or tos_mount.endpoint')
        if region.lower().startswith('cn-'):
            return f'https://tos-s3-{region}.volces.com'
        return f'https://tos-s3-{region}.bytepluses.com'

    def _default_purge_tos_prefix(self, storage_prefix: str | None) -> None:
        if not storage_prefix:
            return
        access_key = str(self.provider._config.get('tos_access_key') or self.provider._config.get('access_key') or '').strip()
        secret_key = str(self.provider._config.get('tos_secret_key') or self.provider._config.get('secret_key') or '').strip()
        session_token = self.provider._config.get('tos_session_token') or self.provider._config.get('session_token')
        region = str(self.provider._config.get('region') or '').strip()
        allow_insecure = bool(self.provider._config.get('allow_insecure_http', False))
        try:
            purge_tos_prefix(
                storage_prefix,
                endpoint=self._resolve_tos_endpoint(),
                region=region,
                access_key=access_key,
                secret_key=secret_key,
                session_token=str(session_token).strip() if session_token else None,
                allow_insecure_http=allow_insecure,
                httpx_client=self._tos_http_client,
            )
        except (httpx.HTTPError, ET.ParseError, OSError, RuntimeError, ValueError) as exc:
            raise RuntimeError(self.redact(exc)) from None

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
        bad_units = not isinstance(units, Mapping)
        if bad_units:
            raise RuntimeError(f'Invalid veFaaS unit scope entries in {self.scope_index_path}')
        loaded: dict[str, dict[str, str]] = {}
        for u_scope, mapping in units.items():
            bad_entry = not isinstance(u_scope, str) or not isinstance(mapping, Mapping)
            if bad_entry:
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

    def _record_unit_scope_id(self, unit_scope: str, key: str, scoped_id: str) -> None:
        changed = False
        with self.lock:
            mapping = self._unit_scopes.setdefault(unit_scope, {})
            if scoped_id not in mapping.values() or (key not in mapping and not key.startswith('__discovered__:')):
                mapping[key] = scoped_id
                changed = True
        if changed:
            self._persist_scope_index()

    def _active_broker_secrets(self) -> tuple[str, ...]:
        with self.lock:
            return (self.admin_key, *self.units.keys(), *self._proxy_routes.keys())

    def redact(self, value: object) -> str:
        return self.provider._redact(value)

    # ── Authentication, Key Lifecycle & Data-Plane Proxy Tokens ──────────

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

    def _register_proxy_url(self, unit_scope: str, scoped_id: str, remote_id: str) -> str:
        target = (unit_scope, scoped_id, remote_id)
        with self.lock:
            token = self._proxy_tokens_by_target.get(target)
            if token is None:
                token = secrets.token_hex(24)
                self._proxy_tokens_by_target[target] = token
                self._proxy_routes[token] = _ProxyRoute(
                    token=token,
                    unit_scope=unit_scope,
                    scoped_id=scoped_id,
                    remote_id=remote_id,
                )
        return f'{self.url}/proxy/{token}'

    def _revoke_proxy_routes_for_unit(self, unit_scope: str) -> None:
        with self.lock:
            stale_targets = [t for t in self._proxy_tokens_by_target if t[0] == unit_scope]
            for target in stale_targets:
                tok = self._proxy_tokens_by_target.pop(target, None)
                if tok is not None:
                    self._proxy_routes.pop(tok, None)

    def _revoke_proxy_routes_for_scope(self, scoped_id: str, *, remote_id: str | None = None) -> None:
        with self.lock:
            stale_targets = [
                t
                for t in self._proxy_tokens_by_target
                if t[1] == scoped_id and (remote_id is None or t[2] == remote_id)
            ]
            for target in stale_targets:
                tok = self._proxy_tokens_by_target.pop(target, None)
                if tok is not None:
                    self._proxy_routes.pop(tok, None)

    def enter_proxy_route(self, token: str, connection: socket.socket) -> tuple[_ProxyRoute, Unit] | None:
        encoded = token.encode('ascii')
        with self.lock:
            matched: _ProxyRoute | None = None
            for known, route in self._proxy_routes.items():
                if secrets.compare_digest(known.encode('ascii'), encoded):
                    matched = route
            if matched is None:
                return None
            live_unit = next((u for u in self.units.values() if u.unit_scope == matched.unit_scope and u.live), None)
        if live_unit is None or not live_unit.enter(connection):
            return None
        if not live_unit.live:
            live_unit.leave(connection)
            return None
        return matched, live_unit

    def admit(self, root: Path, *, owner_id: str | None = None) -> str:
        """Issue a fresh per-boot ``CELL_KEY`` for ``root`` after revoking any earlier key."""
        resolved = Path(root).resolve()
        self.revoke_key(resolved, close_sockets=True)
        key = secrets.token_hex(32)
        with self.lock:
            self.units[key] = Unit(resolved, owner_id=owner_id)
        return key

    def revoke_key(self, root: Path, *, close_sockets: bool = False) -> None:
        """Invalidate ``root``'s per-boot ``CELL_KEY`` and data-plane proxy tokens immediately."""
        self.revoke_key_for_scope(scope(root), close_sockets=close_sockets)

    def revoke_key_for_scope(self, unit_scope: str, *, close_sockets: bool = False) -> None:
        self._revoke_proxy_routes_for_unit(unit_scope)
        with self.lock:
            ended = [unit for unit in self.units.values() if unit.unit_scope == unit_scope]
            self.units = {known: unit for known, unit in self.units.items() if unit.unit_scope != unit_scope}
        for unit in ended:
            unit.end(close_sockets=close_sockets)

    # ── Unit-Scoped Sandbox Operations ───────────────────────────────────

    def _describe_sandbox_payload(
        self,
        unit_scope: str,
        request_sandbox_id: str,
        scoped_id: str,
        remote_id: str,
        status: str,
        binding: _ScopeBinding | None,
    ) -> dict[str, Any]:
        # Validate data-plane settings and ensure headers (instance routing + access token)
        # stay on the Host behind a per-boot loopback proxy capability URL.
        self.provider._resolve_data_plane(remote_id)
        proxy_url = self._register_proxy_url(unit_scope, scoped_id, remote_id)
        normalized_status = 'Running' if status.strip().lower() in {'running', 'ready'} else status
        capacity = dict(binding.capacity) if binding is not None else {}
        return {
            'sandbox_id': request_sandbox_id,
            'scoped_sandbox_id': scoped_id,
            'sandbox_url': proxy_url,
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
        # Durably persist scoped_id BEFORE CreateSandbox so TOS prefix cleanup can never lose it.
        self._record_unit_scope_id(u_scope, request_sandbox_id, s_id)

        acquired_id = self.provider.acquire(request_sandbox_id, user_id=u_scope)
        with self.provider._lock:
            tracked = self.provider._sandboxes.get(acquired_id)
        if tracked is None:
            raise RuntimeError(f'veFaaS sandbox {acquired_id} vanished immediately after acquire')
        binding.last_remote_id = tracked.remote_sandbox_id
        return self._describe_sandbox_payload(
            u_scope,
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
            if req_id.startswith('__discovered__:'):
                continue
            record = self._authoritative_record_for_scope(s_id)
            if record is not None:
                results[req_id] = self._describe_sandbox_payload(
                    u_scope,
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
            self._record_unit_scope_id(u_scope, req_id, s_id)
            if req_id not in results:
                verified = client.describe_sandbox(function_id, record.id)
                if verified is not None and not verified.is_terminal_failure:
                    results[req_id] = self._describe_sandbox_payload(
                        u_scope,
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
            unit.unit_scope,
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

    def _record_sync_block(self, unit_scope: str, scoped_id: str, remote_id: str | None, err: VeFaaSSyncIncompleteError) -> None:
        # Redact outside `self.lock` because `provider._redact()` calls `_active_broker_secrets()` which acquires `self.lock`.
        message = self.redact(err)[:300]
        with self.lock:
            self._sync_blocks.setdefault(unit_scope, {})[scoped_id] = {
                'sandbox_id': scoped_id,
                'remote_id': remote_id,
                'reason_code': err.reason_code,
                'blocking_paths': list(err.blocking_paths),
                'message': message,
                'recorded_at': time.time(),
            }

    def _clear_sync_block(self, unit_scope: str, scoped_id: str | None = None) -> None:
        with self.lock:
            if scoped_id is None:
                self._sync_blocks.pop(unit_scope, None)
            elif unit_scope in self._sync_blocks:
                self._sync_blocks[unit_scope].pop(scoped_id, None)
                if not self._sync_blocks[unit_scope]:
                    self._sync_blocks.pop(unit_scope, None)

    def sync_blocks(self, unit_scope: str) -> dict[str, dict[str, Any]]:
        with self.lock:
            return {k: dict(v) for k, v in self._sync_blocks.get(unit_scope, {}).items()}

    def delete_sandbox(self, unit: Unit, request_sandbox_id: str) -> dict[str, Any]:
        s_id = scoped_sandbox_id(unit.unit_scope, request_sandbox_id)
        remote_id: str | None = None
        with self.provider._lock:
            tracked = self.provider._sandboxes.get(s_id)
            if tracked is not None:
                remote_id = tracked.remote_sandbox_id
                if remote_id in self.provider._mirroring_output_ids:
                    raise _VeFaaSShutdownIncompleteError(
                        f'veFaaS sandbox {s_id} is currently mirroring workspace/outputs'
                    )
        # If release() raises VeFaaSSyncIncompleteError, proxy routes and remote sandbox remain intact for retry.
        try:
            self.provider.release(s_id)
        except VeFaaSSyncIncompleteError as err:
            err.sandbox_id = err.sandbox_id or s_id
            err.remote_id = err.remote_id or remote_id
            self._record_sync_block(unit.unit_scope, s_id, err.remote_id, err)
            raise
        self._clear_sync_block(unit.unit_scope, s_id)
        self._revoke_proxy_routes_for_scope(s_id)
        self._destroy_warm_if_present(s_id)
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
                return 409, {
                    'detail': 'writer_fenced',
                    'sandbox_id': target_scope,
                    'remote_ids': known_rids,
                    'message': f'generation {pod_uid} does not match active/quarantined generation(s)',
                }

            if not known_rids:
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

            self._revoke_proxy_routes_for_scope(target_scope, remote_id=pod_uid)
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

        Raises ``_VeFaaSShutdownIncompleteError`` (including ``VeFaaSSyncIncompleteError``)
        if a mirror/snapshot is active or fails/stops at a limit, or ``VeFaaSWriterFencedError``
        if any generation enters/remains in quarantine.
        """
        self.drain_unit_by_scope(scope(root))

    def drain_unit_by_scope(self, unit_scope: str) -> None:
        # Stop admitting new requests from this unit immediately while letting any in-flight mirror finish.
        self.revoke_key_for_scope(unit_scope, close_sockets=False)
        scopes = [*self._collect_unit_child_scopes(unit_scope), unit_scope]
        self._check_scopes_not_in_flight(scopes, as_shutdown_incomplete=True)

        for s_id in scopes:
            with self.provider._lock:
                tracked = self.provider._sandboxes.get(s_id)
                remote_id = tracked.remote_sandbox_id if tracked is not None else None
            try:
                self.provider.release(s_id)
            except VeFaaSSyncIncompleteError as err:
                err.sandbox_id = err.sandbox_id or s_id
                err.remote_id = err.remote_id or remote_id
                self._record_sync_block(unit_scope, s_id, err.remote_id, err)
                raise
            self._clear_sync_block(unit_scope, s_id)
            self._destroy_warm_if_present(s_id)
            self.provider._drain_quarantine_for_scope(s_id)
            self._raise_if_scope_fenced(s_id)

    def _rescue_tracked_sandbox(self, tracked: _TrackedVeFaaSSandbox, binding: _ScopeBinding) -> dict[str, Any]:
        """Archive remote workspace/outputs into a verified Host tarball before killing the sandbox."""
        import tarfile

        remote_id = tracked.remote_sandbox_id
        s_id = tracked.sandbox_id
        remote_tar = f'/tmp/.deerflow-rescue-{s_id}-{secrets.token_hex(6)}.tar.gz'
        quoted_tar = shlex.quote(remote_tar)
        script = (
            'set +e; ( '
            f'rm -f {quoted_tar}; '
            "printf 'DEERFLOW_VEFAAS_%s\\n' 'RESCUE_BEGIN'; "
            'dirs=""; '
            f'for d in workspace outputs; do if [ -d {shlex.quote(USER_DATA_ROOT)}/"$d" ] && [ ! -L {shlex.quote(USER_DATA_ROOT)}/"$d" ]; then dirs="$dirs $d"; fi; done; '
            f'if [ -n "$dirs" ]; then tar -czf {quoted_tar} -C {shlex.quote(USER_DATA_ROOT)} $dirs; rc=$?; '
            f'else tar -czf {quoted_tar} -T /dev/null; rc=$?; fi; '
            '[ "$rc" = "0" ] || exit 3; '
            f'printf "%s\\n" {quoted_tar}; '
            "printf 'DEERFLOW_VEFAAS_%s\\n' 'RESCUE_OK' )"
        )
        raw_out = tracked.sandbox.execute_command(script)
        if not isinstance(raw_out, str) or not raw_out:
            raise VeFaaSSyncIncompleteError(
                f'veFaaS rescue archive command returned empty output for {s_id}',
                reason_code='rescue_failed',
                sandbox_id=s_id,
                remote_id=remote_id,
            )
        lines = raw_out.splitlines()
        try:
            begin_idx = next(i for i, line in enumerate(lines) if line.strip() == _RESCUE_BEGIN_MARKER)
            end_idx = next(i for i in range(len(lines) - 1, begin_idx, -1) if lines[i].strip() == _RESCUE_OK_MARKER)
        except StopIteration as exc:
            raise VeFaaSSyncIncompleteError(
                f'veFaaS rescue archive command did not complete for {s_id}',
                reason_code='rescue_failed',
                sandbox_id=s_id,
                remote_id=remote_id,
            ) from exc
        body = [line.strip() for line in lines[begin_idx + 1 : end_idx] if line.strip()]
        if body != [remote_tar]:
            raise VeFaaSSyncIncompleteError(
                f'veFaaS rescue archive returned unexpected path for {s_id}',
                reason_code='rescue_failed',
                sandbox_id=s_id,
                remote_id=remote_id,
            )

        max_rescue_bytes = int(self.provider._config.get('max_rescue_archive_bytes', _DEFAULT_MAX_RESCUE_BYTES))
        data = tracked.sandbox.download_file(remote_tar, max_bytes=max_rescue_bytes)
        if len(data) > max_rescue_bytes:
            raise VeFaaSSyncIncompleteError(
                f'veFaaS rescue archive exceeded {max_rescue_bytes} bytes for {s_id}',
                reason_code='rescue_size_limit',
                sandbox_id=s_id,
                remote_id=remote_id,
            )

        user_data_dir = validate_thread_dirs(binding.unit_root, binding.owner_user_id, binding.owner_thread_id)
        rescue_dir = user_data_dir / 'sync-rescues'
        rescue_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        stamp = datetime.datetime.now(datetime.UTC).strftime('%Y%m%dT%H%M%SZ')
        archive_path = rescue_dir / f'{stamp}-{remote_id}.tar.gz'
        sha_path = archive_path.with_suffix('.tar.gz.sha256')
        digest = hashlib.sha256(data).hexdigest()

        tmp_archive: Path | None = None
        tmp_sha: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(prefix='.rescue-', dir=rescue_dir, delete=False) as tf:
                tmp_archive = Path(tf.name)
                os.chmod(tmp_archive, 0o600)
                tf.write(data)
                tf.flush()
                os.fsync(tf.fileno())
            with tarfile.open(tmp_archive, mode='r:gz') as verified:
                members = verified.getmembers()
                member_count = len(members)
                for member in members:
                    if member.isfile():
                        stream = verified.extractfile(member)
                        if stream is not None:
                            while stream.read(65536):
                                pass
            tmp_archive.replace(archive_path)
            tmp_archive = None

            with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', prefix='.rescue-sha-', dir=rescue_dir, delete=False) as sf:
                tmp_sha = Path(sf.name)
                os.chmod(tmp_sha, 0o600)
                sf.write(f'{digest}  {archive_path.name}\n')
                sf.flush()
                os.fsync(sf.fileno())
            tmp_sha.replace(sha_path)
            tmp_sha = None
        finally:
            if tmp_archive is not None:
                tmp_archive.unlink(missing_ok=True)
            if tmp_sha is not None:
                tmp_sha.unlink(missing_ok=True)

        return {
            'sandbox_id': s_id,
            'remote_id': remote_id,
            'archive_path': str(archive_path),
            'sha256': digest,
            'member_count': member_count,
            'size_bytes': len(data),
        }

    def rescue_unit_sandboxes(self, unit_scope: str) -> dict[str, Any]:
        """Lossless escape hatch: archive stuck remote sandboxes to verified Host tarballs, then kill them."""
        if not isinstance(unit_scope, str) or not NAME.fullmatch(unit_scope):
            raise ValueError('invalid unit scope')
        self.revoke_key_for_scope(unit_scope, close_sockets=True)
        scopes = [*self._collect_unit_child_scopes(unit_scope), unit_scope]
        self._check_scopes_not_in_flight(scopes, as_shutdown_incomplete=True)

        archives: list[dict[str, Any]] = []
        killed_remote_ids: list[str] = []
        for s_id in scopes:
            with self.provider._lock:
                tracked = self.provider._sandboxes.get(s_id)
            if tracked is None:
                continue
            binding = self.provider.get_binding(s_id)
            if binding is None:
                raise VeFaaSSyncIncompleteError(
                    f'Missing scope binding for rescuing veFaaS sandbox {s_id}',
                    reason_code='rescue_failed',
                    sandbox_id=s_id,
                    remote_id=tracked.remote_sandbox_id,
                )
            with self.provider._lock:
                self.provider._mirroring_output_ids.add(tracked.remote_sandbox_id)
            try:
                archive_info = self._rescue_tracked_sandbox(tracked, binding)
            finally:
                with self.provider._lock:
                    self.provider._mirroring_output_ids.discard(tracked.remote_sandbox_id)
            archives.append(archive_info)

            # Only AFTER verified Host tarball is fsynced on disk, detach & destroy remote sandbox.
            with self.provider._lock:
                if self.provider._sandboxes.get(s_id) is tracked:
                    self.provider._sandboxes.pop(s_id, None)
                    for key in [k for k, v in self.provider._thread_sandboxes.items() if v == s_id]:
                        self.provider._thread_sandboxes.pop(key, None)
                    self.provider._pending_destroys[tracked.remote_sandbox_id] = tracked
            self.provider._destroy_tracked(tracked, reason='rescue_archived', require_pending=True)
            self._revoke_proxy_routes_for_scope(s_id, remote_id=tracked.remote_sandbox_id)
            killed_remote_ids.append(tracked.remote_sandbox_id)
            self._clear_sync_block(unit_scope, s_id)

        for s_id in scopes:
            self._destroy_warm_if_present(s_id)
            self.provider._drain_quarantine_for_scope(s_id)
            self._raise_if_scope_fenced(s_id)

        return {
            'unit_scope': unit_scope,
            'rescued': True,
            'archives': archives,
            'killed_remote_ids': killed_remote_ids,
        }

    def discard_unsynced_unit(self, unit_scope: str, *, confirm_discard: bool = False) -> dict[str, Any]:
        """Explicit operator escape hatch: tear down stuck remote sandboxes without syncing."""
        if not confirm_discard:
            raise ValueError('discard_unsynced_unit requires confirm_discard=True')
        if not isinstance(unit_scope, str) or not NAME.fullmatch(unit_scope):
            raise ValueError('invalid unit scope')

        self.revoke_key_for_scope(unit_scope, close_sockets=True)
        scopes = [*self._collect_unit_child_scopes(unit_scope), unit_scope]
        self._check_scopes_not_in_flight(scopes, as_shutdown_incomplete=False)

        killed_remote_ids: list[str] = []
        for s_id in scopes:
            with self.provider._lock:
                has_tracked = (
                    s_id in self.provider._sandboxes
                    or s_id in self.provider._warm_pool
                    or s_id in self.provider._quarantined_remote_ids
                    or s_id in self.provider._quarantined_scopes
                    or any(e.sandbox_id == s_id for e in self.provider._pending_destroys.values())
                )
            if not has_tracked:
                continue
            receipt = self.provider.delete_scoped_unit(s_id, revoke_key=None, purge_storage=None)
            killed_remote_ids.extend(receipt['killed_remote_ids'])
            self._revoke_proxy_routes_for_scope(s_id)
            self._clear_sync_block(unit_scope, s_id)
        self._clear_sync_block(unit_scope)

        return {
            'unit_scope': unit_scope,
            'discarded_unsynced': True,
            'killed_remote_ids': killed_remote_ids,
        }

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

        # Step 1: Revoke per-boot CELL_KEY & proxy URLs first so no late unit request can spawn a replacement.
        self.revoke_key_for_scope(unit_scope, close_sockets=True)

        function_id, _ = self.provider._require_provisioning_settings()
        client = self.provider._get_client()
        child_scopes = set(self._collect_unit_child_scopes(unit_scope))

        # Discover any remote sandboxes or snapshots tagged with deer_flow_unit_scope across cold restarts,
        # persisting discovered scoped IDs to disk BEFORE teardown so per-sandbox TOS prefixes cannot be lost.
        unit_meta = {META_KEY_PROVIDER: META_VAL_PROVIDER, META_KEY_UNIT_SCOPE: unit_scope}
        for record in client.list_sandboxes(function_id, metadata=unit_meta):
            if (
                not record.is_terminal_failure
                and record.metadata.get(META_KEY_PROVIDER) == META_VAL_PROVIDER
                and record.metadata.get(META_KEY_UNIT_SCOPE) == unit_scope
            ):
                s_id = record.metadata.get(META_KEY_SANDBOX_ID, '')
                req_id = record.metadata.get(META_KEY_REQUEST_SANDBOX_ID, '') or f'__discovered__:{s_id}'
                if s_id and s_id != unit_scope:
                    child_scopes.add(s_id)
                    self._record_unit_scope_id(unit_scope, req_id, s_id)

        for snap in self.provider._list_scoped_snapshots(function_id):
            if snap.metadata.get(META_KEY_UNIT_SCOPE) == unit_scope:
                s_id = snap.metadata.get(META_KEY_SANDBOX_ID, '')
                if s_id and s_id != unit_scope:
                    child_scopes.add(s_id)
                    self._record_unit_scope_id(unit_scope, f'__discovered__:{s_id}', s_id)

        ordered_children = sorted(child_scopes)
        all_scopes = [*ordered_children, unit_scope]

        # Step 2: Fail-closed precheck across all scopes of this unit before mutating snapshots or storage.
        self._check_scopes_not_in_flight(all_scopes, as_shutdown_incomplete=False)

        killed_remote_ids: list[str] = []
        deleted_snapshot_ids: list[str] = []
        effective_purge = purge_storage if purge_storage is not None else self.purge_storage

        # Steps 3-5 across every child scope AND unit_scope FIRST (before purging any storage prefix).
        for child_id in ordered_children:
            receipt = self.provider.delete_scoped_unit(child_id, revoke_key=None, purge_storage=None)
            killed_remote_ids.extend(receipt['killed_remote_ids'])
            deleted_snapshot_ids.extend(receipt['deleted_snapshot_ids'])

        final_receipt = self.provider.delete_scoped_unit(
            unit_scope,
            revoke_key=lambda: self.revoke_key_for_scope(unit_scope, close_sockets=True),
            purge_storage=None,
        )
        killed_remote_ids.extend(rid for rid in final_receipt['killed_remote_ids'] if rid not in killed_remote_ids)
        deleted_snapshot_ids.extend(
            sid for sid in final_receipt['deleted_snapshot_ids'] if sid not in deleted_snapshot_ids
        )

        # Step 6: Purge every per-sandbox TOS prefix (`s3://bucket/prefix/{child_id}/`) AND unit prefix
        # (`s3://bucket/prefix/{unit_scope}/`). Remove a child scope from the persisted index ONLY after
        # its TOS prefix has been purged so partial Step 6 failures remain 100% retryable.
        unit_storage_prefix = final_receipt['storage_prefix']
        storage_prefixes: list[str] = []
        storage_purged = False
        if effective_purge is not None:
            if unit_storage_prefix is not None:
                for child_id in ordered_children:
                    child_prefix = self.provider._storage_prefix_for_scope(child_id)
                    effective_purge(child_prefix)
                    if child_prefix is not None:
                        storage_prefixes.append(child_prefix)
                    self.provider.remove_binding(child_id)
                    with self.lock:
                        mapping = self._unit_scopes.get(unit_scope)
                        if mapping:
                            for req_id in [k for k, v in mapping.items() if v == child_id]:
                                mapping.pop(req_id, None)
                    self._persist_scope_index()
                effective_purge(unit_storage_prefix)
                storage_prefixes.append(unit_storage_prefix)
            else:
                effective_purge(None)
            storage_purged = True

        for child_id in ordered_children:
            self.provider.remove_binding(child_id)
        self.provider.remove_binding(unit_scope)
        with self.lock:
            self._unit_scopes.pop(unit_scope, None)
        self._persist_scope_index()

        return {
            'sandbox_id': unit_scope,
            'killed_remote_ids': killed_remote_ids,
            'deleted_snapshot_ids': deleted_snapshot_ids,
            'storage_prefix': unit_storage_prefix,
            'storage_prefixes': storage_prefixes,
            'storage_purged': storage_purged,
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
        if self._owns_proxy_http_client:
            self.proxy_http_client.close()
        try:
            self.provider.shutdown()
        except _VeFaaSShutdownIncompleteError:
            pass
        else:
            with self.provider._lock:
                self.provider._workspace_restore_complete.clear()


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
