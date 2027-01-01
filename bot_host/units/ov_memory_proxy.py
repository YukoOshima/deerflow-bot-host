"""Host-side `_brokered()` OpenViking Memory Proxy mirroring `model_proxy.py` and `sentinel.py`.

Security & durability invariants:
- The OpenViking USER `X-API-Key` (`BOT_OV_API_KEY`) stays strictly in Host memory; `shared()`
  deletes `BOT_OV_API_KEY` from `os.environ` so child unit processes never inherit it.
- Each Bot Unit receives a fresh per-boot random `MEMORY_KEY` (`secrets.token_hex(32)`), checked
  in constant time (`secrets.compare_digest`), with active sockets tracked via `model_proxy.Unit`
  (`CONCURRENT` cap + immediate `socket.SHUT_RDWR` on `revoke()` / `erase_unit()`).
- Host state (`proxy_receipts`, `unit_sessions`, `unit_bindings`, `erasure_tombstones`) lives in
  a Host-locked `wal/full` + `secure_delete=ON` SQLite database (`ov_memory.db` beside `control.db`),
  keeping `control.db` schema 100% untouched.
- Server-side derivation of `(unit_scope, owner_user_id, tenant_id, session_id)` rejects foreign
  scopes/sessions and external conversations (`ext-*` / `external`) with `403`.
- `erase_unit()` is Host-only (never exposed over unit HTTP) and executes the 5-step fail-closed
  verifiable deletion contract, raising `RuntimeError` if `:1933` fails so `Pump.delete()` stays
  `blocked` and retryable.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import secrets
import sqlite3
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx

from bot_host.units.model_proxy import CONCURRENT, Unit
from bot_host.units.ov_session_id import (
    canonical_peer_id,
    is_safe_peer_id,
    message_signature,
    sequence_digest,
    session_id,
)
from unit.ov_outbox import (
    OutboxFlusher,
    UnitOutboxStore,
    is_external_thread,
    purge_unit_outbox_files,
)

LIMIT = 4 * 1024 * 1024
LOCAL = ("127.0.0.1", "localhost")
OV_BATCH_MAX_MESSAGES = 100
DEFAULT_RECALL_MAX_TOKENS = 2000
MIN_RECALL_MAX_TOKENS = 64
MAX_RECALL_MAX_TOKENS = 32000
_UNSET = object()
_ROLE_MAP = {"human": "user", "ai": "assistant"}
_TRANSIENT_OV_STATUSES = frozenset({502, 503, 504})
VECTOR_LOG_NOTE = "OpenViking manages compaction of vectordb/context/store/*.log"


class OpenVikingUnavailableError(RuntimeError):
    """Raised when OpenViking cannot be reached or returns a transient 502/503/504 error."""


def _to_ov_batch_message(message: dict[str, Any], peer_id: str) -> dict[str, Any]:
    """Normalize a transcript/outbox message to OpenViking 0.6.0 `AddMessageRequest` shape."""
    raw_role = str(message.get("role") or message.get("type") or "user").strip().lower()
    role = _ROLE_MAP.get(raw_role, raw_role or "user")
    spec: dict[str, Any] = {
        "role": role,
        "peer_id": str(message.get("peer_id") or peer_id),
    }
    parts = message.get("parts")
    if isinstance(parts, list):
        spec["parts"] = parts
    else:
        content = message.get("content")
        spec["content"] = content if isinstance(content, str) else json.dumps(content if content is not None else "", ensure_ascii=False)
    turn_id = message.get("turn_id")
    if isinstance(turn_id, str) and turn_id.strip():
        spec["turn_id"] = turn_id.strip()
    created_at = message.get("created_at")
    if isinstance(created_at, str) and created_at.strip():
        spec["created_at"] = created_at.strip()
    source_ids = message.get("source_message_ids")
    if isinstance(source_ids, list) and all(isinstance(x, str) and x for x in source_ids):
        spec["source_message_ids"] = list(source_ids)
    elif isinstance(message.get("id"), str) and message["id"]:
        spec["source_message_ids"] = [message["id"]]
    return spec

LEDGER_SCHEMA = """
CREATE TABLE IF NOT EXISTS proxy_receipts (
    unit_scope TEXT NOT NULL,
    session_id TEXT NOT NULL,
    sequence_digest TEXT NOT NULL,
    receipt_id TEXT NOT NULL,
    message_count INTEGER NOT NULL,
    committed_at REAL NOT NULL,
    PRIMARY KEY (session_id, sequence_digest)
);

CREATE TABLE IF NOT EXISTS unit_sessions (
    unit_scope TEXT NOT NULL,
    session_id TEXT NOT NULL,
    PRIMARY KEY (unit_scope, session_id)
);

CREATE TABLE IF NOT EXISTS unit_bindings (
    unit_scope TEXT PRIMARY KEY,
    owner_user_id TEXT NOT NULL,
    tenant_id TEXT,
    default_peer_id TEXT NOT NULL,
    ov_account_id TEXT NOT NULL DEFAULT 'default',
    ov_user_id TEXT NOT NULL DEFAULT '',
    ov_user_key TEXT NOT NULL DEFAULT '',
    provisioned_by_proxy INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS erasure_tombstones (
    receipt_id TEXT PRIMARY KEY,
    unit_scope TEXT NOT NULL,
    owner_user_id TEXT NOT NULL,
    tenant_id TEXT,
    key_revoked INTEGER NOT NULL,
    outbox_rows_deleted INTEGER NOT NULL,
    ledger_rows_deleted INTEGER NOT NULL,
    remote_sessions_deleted INTEGER NOT NULL,
    remote_tombstones_json TEXT NOT NULL,
    erased_at REAL NOT NULL,
    proof_sha256 TEXT NOT NULL
);
"""


def _exclusive_lock(path: Path):
    flags = os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK
    handle = os.fdopen(os.open(path, flags, 0o600), "a")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise
    return handle


def _validate_ov_url(base_url: str) -> tuple[str, bool]:
    normalized = base_url.strip().rstrip("/")
    if not normalized:
        raise ValueError("BOT_OV_BASE_URL must not be empty")
    parsed = urlsplit(normalized)
    local = parsed.hostname in LOCAL
    if parsed.scheme != "https" and not (parsed.scheme == "http" and local):
        raise ValueError("BOT_OV_BASE_URL must use https")
    if parsed.username or parsed.password:
        raise ValueError("BOT_OV_BASE_URL must not embed credentials")
    return normalized, local


def _scope_and_root(unit: Path | str, unit_root: Path | str | None = None) -> tuple[str, Path | None]:
    if isinstance(unit, Path):
        resolved = unit.resolve()
        return resolved.name, (Path(unit_root).resolve() if unit_root is not None else resolved)
    scope = str(unit).strip()
    if not scope:
        raise ValueError("unit_scope must not be empty")
    return scope, (Path(unit_root).resolve() if unit_root is not None else None)


@dataclass(frozen=True, slots=True)
class UnitBinding:
    unit_scope: str
    owner_user_id: str
    tenant_id: str | None
    default_peer_id: str
    ov_api_key: str
    ov_account_id: str = "default"
    ov_user_id: str = ""
    provisioned_by_proxy: bool = False


class _MemoryProxyHTTPServer(ThreadingHTTPServer):
    request_queue_size = 64
    daemon_threads = True


class _MemoryUnit(Unit):
    """Per-boot live connection set paired with its authenticated `UnitBinding`."""

    def __init__(self, root_key: str, binding: UnitBinding) -> None:
        super().__init__(root_key)
        self.binding = binding


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 30

    def log_message(self, *args: Any) -> None:
        pass

    def _reply(self, status: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.close_connection = True
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self) -> tuple[int, dict[str, Any] | None]:
        raw_len = self.headers.get("Content-Length")
        if raw_len is None:
            return 400, None
        try:
            length = int(raw_len)
        except ValueError:
            return 400, None
        if length < 0 or length > LIMIT:
            return 413, None
        if length == 0:
            return 200, {}
        data = self.rfile.read(length)
        if len(data) != length:
            return 400, None
        try:
            parsed = json.loads(data.decode("utf-8"))
        except (ValueError, UnicodeDecodeError, RecursionError):
            return 400, None
        if not isinstance(parsed, dict):
            return 400, None
        return 200, parsed

    def _auth(self, proxy: MemoryProxy) -> _MemoryUnit | None:
        scheme, _, key = self.headers.get("Authorization", "").partition(" ")
        if scheme != "Bearer" or not key:
            return None
        return proxy._resolve_unit(key)

    def do_GET(self) -> None:
        proxy: MemoryProxy = self.server.proxy  # type: ignore[attr-defined]
        unit = self._auth(proxy)
        if unit is None:
            return self._reply(401, {"error": "unknown memory unit key"})
        if self.path != "/v1/memory/health":
            return self._reply(404, {"error": "not found"})
        if not unit.enter(self.connection):
            return self._reply(429, {"error": "too many requests in progress"})
        try:
            ov_ok = proxy._probe_ov_health()
            self._reply(
                200 if ov_ok else 503,
                {
                    "status": "ok" if ov_ok else "degraded",
                    "unit_scope": unit.binding.unit_scope,
                    "draining": proxy.is_draining(unit.binding.unit_scope),
                },
            )
        except OSError:
            self.close_connection = True
        finally:
            unit.leave(self.connection)

    def do_POST(self) -> None:
        proxy: MemoryProxy = self.server.proxy  # type: ignore[attr-defined]
        unit = self._auth(proxy)
        if unit is None:
            return self._reply(401, {"error": "unknown memory unit key"})
        if self.path not in ("/v1/memory/recall", "/v1/memory/outbox/batch"):
            return self._reply(404, {"error": "not found"})
        if not unit.enter(self.connection):
            return self._reply(429, {"error": "too many requests in progress"})
        try:
            code, body = self._read_json()
            if body is None:
                msg = "unsupported request size" if code == 413 else "invalid json"
                return self._reply(code, {"error": msg})
            if self.path == "/v1/memory/recall":
                status, payload = proxy._handle_recall(unit, body)
            else:
                status, payload = proxy._handle_outbox_batch(unit, body)
            if not unit.live:
                self.close_connection = True
                return
            self._reply(status, payload)
        except OSError:
            self.close_connection = True
        finally:
            unit.leave(self.connection)

    def do_DELETE(self) -> None:
        # Unit HTTP surface never exposes `erase_unit` or session deletion.
        self._reply(403, {"error": "unit keys cannot authorize erasure"})


class MemoryProxy:
    """Host-side HTTP Memory Proxy between Bot Units and OpenViking `:1933`."""

    CONCURRENT = CONCURRENT

    def __init__(
        self,
        ov_base_url: str,
        ledger_db_path: Path | str,
        *,
        ov_api_key: str | None = None,
        ov_account_id: str = "default",
        default_owner_user_id: str = "default",
        default_tenant_id: str | None = None,
        default_peer_id: str = "deerflow",
        drain_timeout: float = 15.0,
        erase_task_timeout: float = 30.0,
    ) -> None:
        normalized_url, local = _validate_ov_url(ov_base_url)
        if ov_api_key is not None and not ov_api_key.strip():
            raise ValueError("BOT_OV_API_KEY must not be empty")
        self.ov_base_url = normalized_url
        self._default_ov_api_key = ov_api_key.strip() if ov_api_key is not None else None
        self.ov_account_id = ov_account_id.strip() or "default"
        self.default_owner_user_id = default_owner_user_id.strip() or "default"
        self.default_tenant_id = default_tenant_id.strip() if isinstance(default_tenant_id, str) and default_tenant_id.strip() else None
        self.default_peer_id = default_peer_id.strip() or "deerflow"
        self.drain_timeout = float(drain_timeout)
        self.erase_task_timeout = float(erase_task_timeout)

        self.ledger_db_path = Path(ledger_db_path).resolve()
        self.ledger_db_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.keys_path = self.ledger_db_path.with_name(f"{self.ledger_db_path.stem}.keys.json")
        lock_path = self.ledger_db_path.with_name(f".{self.ledger_db_path.stem}.lock")
        self._owner_lock = _exclusive_lock(lock_path)
        try:
            self._lock = threading.Lock()
            self._write_cond = threading.Condition(self._lock)
            self._db = sqlite3.connect(self.ledger_db_path, isolation_level=None, check_same_thread=False)
            try:
                os.chmod(self.ledger_db_path, 0o600)
            except OSError:
                pass
            self._db.row_factory = sqlite3.Row
            journal = str(self._db.execute("PRAGMA journal_mode = WAL;").fetchone()[0]).lower()
            self._db.execute("PRAGMA synchronous = FULL;")
            sync_val = int(self._db.execute("PRAGMA synchronous;").fetchone()[0])
            if journal != "wal" or sync_val != 2:
                raise RuntimeError("ov_memory.db requires WAL and FULL")
            self._db.execute("PRAGMA secure_delete = ON;")
            self._db.execute("PRAGMA busy_timeout = 5000;")
            self._db.executescript(LEDGER_SCHEMA)
            self._migrate_unit_bindings()
            self._client = httpx.Client(
                timeout=httpx.Timeout(10.0, connect=3.0),
                trust_env=not local,
                follow_redirects=False,
                limits=httpx.Limits(max_connections=64, max_keepalive_connections=16),
            )
            self._units: dict[str, _MemoryUnit] = {}
            self._unit_keys: dict[str, str] = {}
            self._draining: set[str] = set()
            self._erasing: set[str] = set()
            self._active_writes: dict[str, int] = {}
            self.closed = False

            self.server = _MemoryProxyHTTPServer(("127.0.0.1", 0), Handler)
            self.server.proxy = self  # type: ignore[attr-defined]
            self.port = self.server.server_port
            self.url = f"http://127.0.0.1:{self.port}"
            self._thread = threading.Thread(target=self.server.serve_forever, name="ov-memory-proxy", daemon=True)
            self._thread.start()
        except BaseException:
            if hasattr(self, "_client"):
                self._client.close()
            if hasattr(self, "_db"):
                self._db.close()
            self._owner_lock.close()
            raise

    def _load_keys_file(self) -> dict[str, str]:
        """Read per-Bot OpenViking keys from the sibling `0600` JSON credential store (caller holds `_lock`)."""
        try:
            fd = os.open(self.keys_path, os.O_RDONLY | os.O_NOFOLLOW)
        except FileNotFoundError:
            return {}
        with os.fdopen(fd, "r", encoding="utf-8") as handle:
            raw = json.load(handle)
        if not isinstance(raw, dict):
            return {}
        return {
            str(k): str(v)
            for k, v in raw.items()
            if isinstance(k, str) and isinstance(v, str) and v
        }

    def _write_keys_file(self, mapping: dict[str, str]) -> None:
        """Atomically persist per-Bot OpenViking keys with mode `0600` (caller holds `_lock`)."""
        tmp_path = self.keys_path.with_name(f".{self.keys_path.name}.{secrets.token_hex(6)}.tmp")
        payload = json.dumps(mapping, sort_keys=True, indent=2).encode("utf-8") + b"\n"
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(tmp_path, 0o600)
            os.replace(tmp_path, self.keys_path)
        except BaseException:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    def _migrate_unit_bindings(self) -> None:
        cols = {str(r["name"]) for r in self._db.execute("PRAGMA table_info(unit_bindings)").fetchall()}
        migrations = (
            ("ov_account_id", "ALTER TABLE unit_bindings ADD COLUMN ov_account_id TEXT NOT NULL DEFAULT 'default'"),
            ("ov_user_id", "ALTER TABLE unit_bindings ADD COLUMN ov_user_id TEXT NOT NULL DEFAULT ''"),
            ("ov_user_key", "ALTER TABLE unit_bindings ADD COLUMN ov_user_key TEXT NOT NULL DEFAULT ''"),
            ("provisioned_by_proxy", "ALTER TABLE unit_bindings ADD COLUMN provisioned_by_proxy INTEGER NOT NULL DEFAULT 0"),
        )
        for name, sql in migrations:
            if name not in cols:
                self._db.execute(sql)
        # Move any legacy per-Bot keys out of `ov_memory.db` into the backup-excluded keys file.
        with self._lock:
            legacy_rows = self._db.execute(
                "SELECT unit_scope, ov_user_key FROM unit_bindings WHERE ov_user_key != ''"
            ).fetchall()
            if legacy_rows:
                keys = self._load_keys_file()
                changed = False
                for row in legacy_rows:
                    scope = str(row["unit_scope"])
                    legacy_key = str(row["ov_user_key"])
                    if scope not in keys and legacy_key:
                        keys[scope] = legacy_key
                        changed = True
                if changed:
                    self._write_keys_file(keys)
                self._db.execute("UPDATE unit_bindings SET ov_user_key = '' WHERE ov_user_key != ''")
                self._db.execute("PRAGMA wal_checkpoint(TRUNCATE);")

    def _provision_ov_user(self, account_id: str, user_id: str) -> str:
        """Provision a dedicated OpenViking USER identity and return its API key."""
        admin_key = self._default_ov_api_key
        if not admin_key:
            raise RuntimeError("Host OpenViking admin/root API key is required to provision per-Bot identity")

        def _create_user() -> tuple[int, dict[str, Any]]:
            return self._ov_request(
                "POST",
                f"/api/v1/admin/accounts/{account_id}/users",
                admin_key,
                {"user_id": user_id, "role": "user"},
            )

        status, data = _create_user()
        if status in _TRANSIENT_OV_STATUSES:
            raise OpenVikingUnavailableError(
                f"OpenViking unavailable while provisioning {account_id}/{user_id}: HTTP {status}"
            )
        if status == 404:
            acc_status, _ = self._ov_request(
                "POST",
                "/api/v1/admin/accounts",
                admin_key,
                {"account_id": account_id, "admin_user_id": "bot-host-admin"},
            )
            if acc_status in _TRANSIENT_OV_STATUSES:
                raise OpenVikingUnavailableError(
                    f"OpenViking unavailable while creating account {account_id}: HTTP {acc_status}"
                )
            if acc_status not in (200, 201, 409):
                raise RuntimeError(f"OpenViking account creation failed for {account_id}: HTTP {acc_status}")
            status, data = _create_user()
            if status in _TRANSIENT_OV_STATUSES:
                raise OpenVikingUnavailableError(
                    f"OpenViking unavailable while provisioning {account_id}/{user_id}: HTTP {status}"
                )
        if status == 409:
            status, data = self._ov_request(
                "POST",
                f"/api/v1/admin/accounts/{account_id}/users/{user_id}/key",
                admin_key,
                {},
            )
            if status in _TRANSIENT_OV_STATUSES:
                raise OpenVikingUnavailableError(
                    f"OpenViking unavailable while rotating key for {account_id}/{user_id}: HTTP {status}"
                )
        if status not in (200, 201) or not isinstance(data, dict):
            raise RuntimeError(f"OpenViking user provisioning failed for {account_id}/{user_id}: HTTP {status}")
        result = data.get("result")
        user_key = result.get("user_key") if isinstance(result, dict) else None
        if not isinstance(user_key, str) or not user_key.strip():
            raise RuntimeError(f"OpenViking did not return user_key for {account_id}/{user_id}")
        return user_key.strip()

    def admit(
        self,
        unit: Path | str,
        *,
        owner_user_id: str | None = None,
        ov_api_key: str | None = None,
        ov_account_id: str | None = None,
        tenant_id: Any = _UNSET,
        default_peer_id: str | None = None,
    ) -> str:
        """Issue a fresh per-boot `MEMORY_KEY` for *unit* backed by a dedicated OpenViking user identity."""
        unit_scope, _ = _scope_and_root(unit)
        resolved_owner = (owner_user_id or self.default_owner_user_id).strip()
        if not resolved_owner:
            raise ValueError("owner_user_id must not be empty")
        resolved_tenant = self.default_tenant_id if tenant_id is _UNSET else tenant_id
        resolved_peer = (default_peer_id or self.default_peer_id).strip()
        resolved_account = (ov_account_id or self.ov_account_id).strip() or "default"

        with self._lock:
            if unit_scope in self._erasing:
                raise RuntimeError(f"cannot admit {unit_scope}: erasure in progress")
            existing_row = self._db.execute(
                """
                SELECT ov_account_id, ov_user_id, provisioned_by_proxy
                FROM unit_bindings WHERE unit_scope = ?
                """,
                (unit_scope,),
            ).fetchone()
            stored_ov_key = self._load_keys_file().get(unit_scope, "")

        if ov_api_key is not None:
            resolved_key = ov_api_key.strip()
            if not resolved_key:
                raise ValueError("ov_api_key must not be empty")
            ov_user_id = str(existing_row["ov_user_id"]) if existing_row is not None else ""
            provisioned_by_proxy = False
        else:
            if not self._default_ov_api_key:
                raise ValueError("ov_api_key is required to admit a unit")
            provisioned_by_proxy = True
            if (
                existing_row is not None
                and int(existing_row["provisioned_by_proxy"]) == 1
                and str(existing_row["ov_user_id"])
                and stored_ov_key
            ):
                resolved_account = str(existing_row["ov_account_id"]) or resolved_account
                ov_user_id = str(existing_row["ov_user_id"])
                resolved_key = stored_ov_key
            else:
                if (
                    existing_row is not None
                    and int(existing_row["provisioned_by_proxy"]) == 1
                    and str(existing_row["ov_user_id"])
                ):
                    resolved_account = str(existing_row["ov_account_id"]) or resolved_account
                    ov_user_id = str(existing_row["ov_user_id"])
                else:
                    digest = hashlib.sha256(unit_scope.encode("utf-8")).hexdigest()[:12]
                    ov_user_id = f"bot-{digest}-{secrets.token_hex(6)}"
                # Persist the dedicated OpenViking user ID BEFORE contacting :1933 so a crash
                # mid-provision still leaves the remote user tracked and erasable.
                now_pre = time.time()
                with self._lock:
                    if unit_scope in self._erasing:
                        raise RuntimeError(f"cannot admit {unit_scope}: erasure in progress")
                    self._db.execute(
                        """
                        INSERT INTO unit_bindings (
                            unit_scope, owner_user_id, tenant_id, default_peer_id,
                            ov_account_id, ov_user_id, ov_user_key, provisioned_by_proxy, updated_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, '', 1, ?)
                        ON CONFLICT(unit_scope) DO UPDATE SET
                            owner_user_id = excluded.owner_user_id,
                            tenant_id = excluded.tenant_id,
                            default_peer_id = excluded.default_peer_id,
                            ov_account_id = excluded.ov_account_id,
                            ov_user_id = excluded.ov_user_id,
                            ov_user_key = '',
                            provisioned_by_proxy = 1,
                            updated_at = excluded.updated_at
                        """,
                        (unit_scope, resolved_owner, resolved_tenant, resolved_peer, resolved_account, ov_user_id, now_pre),
                    )
                with self._lock:
                    if unit_scope in self._erasing:
                        raise RuntimeError(f"cannot admit {unit_scope}: erasure in progress")
                    self._active_writes[unit_scope] = self._active_writes.get(unit_scope, 0) + 1
                try:
                    resolved_key = self._provision_ov_user(resolved_account, ov_user_id)
                finally:
                    with self._lock:
                        remaining = self._active_writes.get(unit_scope, 1) - 1
                        if remaining <= 0:
                            self._active_writes.pop(unit_scope, None)
                        else:
                            self._active_writes[unit_scope] = remaining
                        self._write_cond.notify_all()

        self.revoke(unit_scope)
        key = secrets.token_hex(32)
        binding = UnitBinding(
            unit_scope=unit_scope,
            owner_user_id=resolved_owner,
            tenant_id=resolved_tenant,
            default_peer_id=resolved_peer,
            ov_api_key=resolved_key,
            ov_account_id=resolved_account,
            ov_user_id=ov_user_id,
            provisioned_by_proxy=provisioned_by_proxy,
        )
        mem_unit = _MemoryUnit(unit_scope, binding)
        now = time.time()
        with self._lock:
            if unit_scope in self._erasing:
                raise RuntimeError(f"cannot admit {unit_scope}: erasure in progress")
            self._db.execute(
                """
                INSERT INTO unit_bindings (
                    unit_scope, owner_user_id, tenant_id, default_peer_id,
                    ov_account_id, ov_user_id, ov_user_key, provisioned_by_proxy, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(unit_scope) DO UPDATE SET
                    owner_user_id = excluded.owner_user_id,
                    tenant_id = excluded.tenant_id,
                    default_peer_id = excluded.default_peer_id,
                    ov_account_id = excluded.ov_account_id,
                    ov_user_id = excluded.ov_user_id,
                    ov_user_key = excluded.ov_user_key,
                    provisioned_by_proxy = excluded.provisioned_by_proxy,
                    updated_at = excluded.updated_at
                """,
                (
                    unit_scope,
                    resolved_owner,
                    resolved_tenant,
                    resolved_peer,
                    resolved_account,
                    ov_user_id,
                    "",
                    int(provisioned_by_proxy),
                    now,
                ),
            )
            if provisioned_by_proxy:
                keys = self._load_keys_file()
                if keys.get(unit_scope) != resolved_key:
                    keys[unit_scope] = resolved_key
                    self._write_keys_file(keys)
            self._units[key] = mem_unit
            self._unit_keys[unit_scope] = key
            self._draining.discard(unit_scope)
        return key

    def revoke(self, unit: Path | str) -> bool:
        """Revoke all active `MEMORY_KEY` tokens for *unit* and shut down open sockets."""
        unit_scope, _ = _scope_and_root(unit)
        with self._lock:
            ended = [u for u in self._units.values() if u.root == unit_scope]
            self._units = {k: u for k, u in self._units.items() if u.root != unit_scope}
            self._unit_keys.pop(unit_scope, None)
            self._draining.discard(unit_scope)
        for u in ended:
            u.end()
        return bool(ended)

    def has_active_key(self, unit: Path | str) -> bool:
        unit_scope, _ = _scope_and_root(unit)
        with self._lock:
            return any(u.root == unit_scope for u in self._units.values())

    def _resolve_unit(self, key: str) -> _MemoryUnit | None:
        encoded = key.encode("utf-8")
        with self._lock:
            matched: _MemoryUnit | None = None
            for known, unit in self._units.items():
                if secrets.compare_digest(known.encode("utf-8"), encoded):
                    matched = unit
            return matched

    def resolve_key(self, key: str) -> UnitBinding | None:
        unit = self._resolve_unit(key)
        return unit.binding if unit is not None else None

    def begin_drain(self, unit: Path | str) -> None:
        unit_scope, _ = _scope_and_root(unit)
        with self._lock:
            self._draining.add(unit_scope)

    def is_draining(self, unit: Path | str) -> bool:
        unit_scope, _ = _scope_and_root(unit)
        with self._lock:
            return unit_scope in self._draining

    def _expected_session_id(
        self,
        binding: UnitBinding,
        *,
        thread_id: str,
        agent_name: str | None = None,
        peer_id: str | None = None,
    ) -> tuple[str, str]:
        if peer_id is not None:
            if not (is_safe_peer_id(peer_id) or peer_id.startswith("df-agent-")):
                raise ValueError("invalid peer_id")
            resolved_peer = peer_id
        else:
            resolved_peer = canonical_peer_id(agent_name, binding.default_peer_id)
        sid = session_id(
            binding.owner_user_id,
            resolved_peer,
            thread_id,
            tenant_id=binding.tenant_id,
        )
        return resolved_peer, sid

    def _record_session(self, unit_scope: str, ov_session_id: str) -> None:
        """Persist `(unit_scope, ov_session_id)` durably BEFORE contacting OpenViking `:1933`."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE;")
            try:
                self._db.execute(
                    "INSERT OR IGNORE INTO unit_sessions (unit_scope, session_id) VALUES (?, ?)",
                    (unit_scope, ov_session_id),
                )
                self._db.execute("COMMIT;")
            except BaseException:
                self._db.execute("ROLLBACK;")
                raise

    def unit_identity(self, unit: Path | str) -> tuple[str, str] | None:
        """Return `(ov_account_id, ov_user_id)` for a proxy-provisioned unit, or `None`."""
        unit_scope, _ = _scope_and_root(unit)
        with self._lock:
            row = self._db.execute(
                """
                SELECT ov_account_id, ov_user_id, provisioned_by_proxy
                FROM unit_bindings WHERE unit_scope = ?
                """,
                (unit_scope,),
            ).fetchone()
        if row is None or int(row["provisioned_by_proxy"]) != 1 or not str(row["ov_user_id"]):
            return None
        return str(row["ov_account_id"]), str(row["ov_user_id"])

    def _handle_recall(self, unit: _MemoryUnit, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        binding = unit.binding
        with self._lock:
            if binding.unit_scope in self._erasing or not unit.live:
                return 401, {"error": "unit key revoked or erasing"}
        requested_scope = body.get("unit_scope")
        if requested_scope is not None and requested_scope != binding.unit_scope:
            return 403, {"error": "unit_scope mismatch"}

        thread_id = body.get("thread_id")
        agent_name = body.get("agent_name")
        if thread_id is not None and not isinstance(thread_id, str):
            return 400, {"error": "invalid thread_id"}
        if agent_name is not None and not isinstance(agent_name, str):
            return 400, {"error": "invalid agent_name"}
        if is_external_thread(thread_id, agent_name):
            return 403, {"error": "external conversation threads cannot access owner memory"}

        sid: str | None = None
        if thread_id:
            try:
                _, sid = self._expected_session_id(binding, thread_id=thread_id, agent_name=agent_name)
            except ValueError:
                return 400, {"error": "invalid peer scope"}
        supplied_sid = body.get("session_id")
        if supplied_sid is not None and (not sid or supplied_sid != sid):
            return 403, {"error": "session_id does not match authenticated unit scope"}

        raw_limit = body.get("limit", body.get("top_k", 8))
        try:
            limit = int(raw_limit)
        except (TypeError, ValueError):
            return 400, {"error": "invalid top_k"}
        if not 1 <= limit <= 100:
            return 400, {"error": "top_k out of range"}

        raw_max_tokens = body.get("max_tokens", DEFAULT_RECALL_MAX_TOKENS)
        try:
            max_tokens = int(raw_max_tokens)
        except (TypeError, ValueError):
            return 400, {"error": "invalid max_tokens"}
        if not MIN_RECALL_MAX_TOKENS <= max_tokens <= MAX_RECALL_MAX_TOKENS:
            return 400, {"error": "max_tokens out of range"}

        # OpenViking 0.6.0 (`4e38a6e`) context assembly endpoint:
        # `POST /api/v1/search/search` (`SearchRequest`, `extra="forbid"`, `mode="context"`).
        ov_payload: dict[str, Any] = {
            "query": str(body.get("query", "")),
            "mode": "context",
            "max_tokens": max_tokens,
            "limit": limit,
        }
        if sid is not None:
            ov_payload["session_id"] = sid

        status, data = self._ov_request("POST", "/api/v1/search/search", binding.ov_api_key, ov_payload)
        if status != 200 or not isinstance(data, dict) or data.get("status") not in (None, "ok"):
            return 502, {"error": "openviking recall error", "upstream_status": status}

        result_obj = data.get("result")
        if not isinstance(result_obj, dict) or not isinstance(result_obj.get("entries"), list):
            return 502, {"error": "openviking recall invalid payload", "upstream_status": 502}

        normalized_entries: list[dict[str, Any]] = []
        compat_results: list[dict[str, Any]] = []
        for entry in result_obj["entries"]:
            if not isinstance(entry, dict):
                continue
            uri = str(entry.get("uri", ""))
            category = str(entry.get("category", "memory"))
            try:
                score = float(entry.get("score", 0.0))
            except (TypeError, ValueError):
                score = 0.0
            detail = str(entry.get("detail", "l2"))
            text = str(entry.get("text", entry.get("content", "")))
            normalized_entries.append(
                {
                    "uri": uri,
                    "category": category,
                    "score": score,
                    "detail": detail,
                    "text": text,
                }
            )
            compat_results.append(
                {
                    "uri": uri,
                    "content": text,
                    "text": text,
                    "category": category,
                    "score": score,
                    "detail": detail,
                }
            )

        rendered = str(result_obj.get("rendered") or "")
        if not rendered and normalized_entries:
            rendered = "\n".join(e["text"] for e in normalized_entries if e["text"])
        digest = str(result_obj.get("digest") or "")

        response_payload: dict[str, Any] = {
            "entries": normalized_entries,
            "rendered": rendered,
            "digest": digest,
            "results": compat_results,
        }
        if sid is not None and body.get("include_session_context"):
            ctx_status, ctx_data = self._ov_request(
                "GET",
                f"/api/v1/sessions/{sid}/context",
                binding.ov_api_key,
                None,
            )
            if ctx_status == 200 and isinstance(ctx_data, dict):
                response_payload["session_context"] = ctx_data.get("result")
        return 200, response_payload

    def _handle_outbox_batch(self, unit: _MemoryUnit, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        binding = unit.binding
        requested_scope = body.get("unit_scope")
        if requested_scope is not None and requested_scope != binding.unit_scope:
            return 403, {"error": "unit_scope mismatch"}

        raw_thread = body.get("thread_id")
        if not isinstance(raw_thread, str) or not raw_thread:
            return 400, {"error": "missing thread_id"}

        raw_peer = body.get("peer_id")
        raw_agent = body.get("agent_name")
        if raw_peer is not None and not isinstance(raw_peer, str):
            return 400, {"error": "invalid peer_id"}
        if raw_agent is not None and not isinstance(raw_agent, str):
            return 400, {"error": "invalid agent_name"}
        if is_external_thread(raw_thread, raw_peer) or is_external_thread(None, raw_agent):
            return 403, {"error": "external conversation threads cannot write memory"}

        messages = body.get("messages")
        if not isinstance(messages, list) or not all(isinstance(m, dict) for m in messages):
            return 400, {"error": "messages must be a list of objects"}

        try:
            resolved_peer, expected_sid = self._expected_session_id(
                binding,
                thread_id=raw_thread,
                agent_name=raw_agent,
                peer_id=raw_peer if raw_peer else None,
            )
        except ValueError:
            return 400, {"error": "invalid peer scope"}

        supplied_sid = body.get("session_id")
        if supplied_sid is not None and supplied_sid != expected_sid:
            return 403, {"error": "session_id does not match authenticated unit scope"}

        if not messages:
            return 400, {"error": "messages must not be empty"}

        computed_digest = sequence_digest([message_signature(m) for m in messages])
        supplied_digest = body.get("sequence_digest")
        if supplied_digest is not None and (not isinstance(supplied_digest, str) or supplied_digest != computed_digest):
            return 400, {"error": "sequence_digest mismatch"}

        # Unit-local write admission + in-flight barrier for `erase_unit()`.
        with self._lock:
            if binding.unit_scope in self._erasing or not unit.live:
                return 401, {"error": "unit key revoked or erasing"}
            self._active_writes[binding.unit_scope] = self._active_writes.get(binding.unit_scope, 0) + 1
        try:
            # Idempotency check BEFORE contacting upstream OpenViking `:1933`.
            with self._lock:
                existing = self._db.execute(
                    """
                    SELECT receipt_id FROM proxy_receipts
                    WHERE session_id = ? AND sequence_digest = ?
                    """,
                    (expected_sid, computed_digest),
                ).fetchone()
                if existing is not None:
                    return 200, {
                        "status": "duplicate_ignored",
                        "session_id": expected_sid,
                        "sequence_digest": computed_digest,
                        "receipt_id": str(existing["receipt_id"]),
                    }

            # Persist `expected_sid` durably BEFORE `/messages/batch` (which `auto_create=True` creates on `:1933`)
            # and `/commit`, so a mid-flight commit error or crash never leaves an untracked remote session.
            self._record_session(binding.unit_scope, expected_sid)

            ov_messages = [_to_ov_batch_message(m, resolved_peer) for m in messages]
            for offset in range(0, len(ov_messages), OV_BATCH_MAX_MESSAGES):
                chunk = ov_messages[offset : offset + OV_BATCH_MAX_MESSAGES]
                idem_key = (
                    f"{expected_sid}:{computed_digest}"
                    if len(ov_messages) <= OV_BATCH_MAX_MESSAGES
                    else f"{expected_sid}:{computed_digest}:{offset}"
                )
                append_status, append_data = self._ov_request(
                    "POST",
                    f"/api/v1/sessions/{expected_sid}/messages/batch",
                    binding.ov_api_key,
                    {"messages": chunk},
                    extra_headers={"Idempotency-Key": idem_key},
                )
                if append_status != 200 or (isinstance(append_data, dict) and append_data.get("status") not in (None, "ok")):
                    return 502, {"error": "openviking append failed", "upstream_status": append_status}

            commit_status, commit_data = self._ov_request(
                "POST",
                f"/api/v1/sessions/{expected_sid}/commit",
                binding.ov_api_key,
                {},
            )
            if commit_status != 200 or (isinstance(commit_data, dict) and commit_data.get("status") not in (None, "ok")):
                return 502, {"error": "openviking commit failed", "upstream_status": commit_status}

            receipt_id = "rcpt_" + hashlib.sha256(
                f"{binding.unit_scope}\x00{expected_sid}\x00{computed_digest}".encode()
            ).hexdigest()[:24]
            now = time.time()
            with self._lock:
                if binding.unit_scope in self._erasing or not unit.live:
                    return 401, {"error": "unit key revoked or erasing"}
                self._db.execute("BEGIN IMMEDIATE;")
                try:
                    self._db.execute(
                        """
                        INSERT OR IGNORE INTO proxy_receipts (
                            unit_scope, session_id, sequence_digest, receipt_id, message_count, committed_at
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (binding.unit_scope, expected_sid, computed_digest, receipt_id, len(messages), now),
                    )
                    self._db.execute(
                        "INSERT OR IGNORE INTO unit_sessions (unit_scope, session_id) VALUES (?, ?)",
                        (binding.unit_scope, expected_sid),
                    )
                    self._db.execute("COMMIT;")
                except BaseException:
                    self._db.execute("ROLLBACK;")
                    raise

            return 200, {
                "status": "committed",
                "session_id": expected_sid,
                "sequence_digest": computed_digest,
                "receipt_id": receipt_id,
            }
        finally:
            with self._lock:
                remaining = self._active_writes.get(binding.unit_scope, 1) - 1
                if remaining <= 0:
                    self._active_writes.pop(binding.unit_scope, None)
                else:
                    self._active_writes[binding.unit_scope] = remaining
                self._write_cond.notify_all()

    def flush_outbox(self, outbox: UnitOutboxStore, unit_key: str, *, limit: int = 50) -> tuple[int, int]:
        """Replay pending Unit SQLite `memory_outbox` rows through the proxy HTTP API."""
        flusher = OutboxFlusher(outbox, self.url, unit_key)
        return flusher.flush_once(limit=limit)

    def _wait_delete_task(self, admin_key: str, task_id: str, timeout: float) -> str:
        deadline = time.monotonic() + timeout
        while True:
            status, payload = self._ov_request("GET", f"/api/v1/tasks/{task_id}", admin_key, None)
            if status == 200 and isinstance(payload, dict):
                result = payload.get("result")
                if isinstance(result, dict):
                    task_status = str(result.get("status") or "").lower()
                    if task_status == "completed":
                        return "completed"
                    if task_status in ("failed", "cancelled", "error"):
                        raise RuntimeError(f"OpenViking user delete task {task_id} ended with status {task_status}")
            elif status not in (200, 202):
                raise RuntimeError(f"OpenViking delete task poll failed for {task_id}: HTTP {status}")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f"OpenViking user delete task {task_id} timed out after {timeout:.1f}s")
            time.sleep(min(0.1, remaining))

    def erase_unit(
        self,
        unit: Path | str,
        unit_root: Path | str | None = None,
        *,
        owner_user_id: str | None = None,
        ov_api_key: str | None = None,
        tenant_id: Any = _UNSET,
        outbox: UnitOutboxStore | None = None,
        drain_timeout: float | None = None,
    ) -> dict[str, Any]:
        """Execute fail-closed verifiable deletion (with write barrier + full OV user erasure).

        Order:
        1. Enter erasure fence (`_erasing`) + revoke per-boot `MEMORY_KEY` (`401` + `SHUT_RDWR`).
        2. Wait for every in-flight write for *unit* to finish (`_active_writes == 0`).
        3. Delete the Bot's dedicated OpenViking user identity via Admin API (`DELETE .../users/{id}`
           + poll `GET /api/v1/tasks/{task_id}` to `completed`), wiping BOTH session transcripts
           AND extracted long-term memories. (Legacy pre-provisioned user-key mode falls back to
           per-session `DELETE /api/v1/sessions/{sid}`.) Fail-closed on any error/timeout.
        4. Purge Host `proxy_receipts`, `unit_sessions`, and `unit_bindings` in one transaction,
           and remove the per-Bot key from `ov_memory.keys.json`.
        5. Purge Unit SQLite `memory_outbox` rows and persist the SHA-256 tombstone receipt.

        Note: OpenViking manages compaction of its vector store write-ahead logs
        (`vectordb/context/store/*.log`) asynchronously on its side. The receipt confirms
        user/session deletion through the OpenViking API, not immediate WAL compaction.
        """
        unit_scope, resolved_root = _scope_and_root(unit, unit_root)
        wait_limit = self.drain_timeout if drain_timeout is None else float(drain_timeout)

        # Step 1: Enter erasure fence before revoking so no new admit or write can sneak in.
        with self._lock:
            self._erasing.add(unit_scope)
        try:
            self.revoke(unit_scope)
            key_revoked = not self.has_active_key(unit_scope)

            # Step 2: Wait for all in-flight `/messages/batch` + `/commit` writes to drain completely.
            deadline = time.monotonic() + wait_limit
            with self._lock:
                while self._active_writes.get(unit_scope, 0) > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise RuntimeError(
                            f"erase_unit timed out waiting for {self._active_writes[unit_scope]} in-flight write(s) on {unit_scope}"
                        )
                    self._write_cond.wait(timeout=remaining)

                stored_binding = self._db.execute(
                    """
                    SELECT owner_user_id, tenant_id, ov_account_id, ov_user_id, provisioned_by_proxy
                    FROM unit_bindings WHERE unit_scope = ?
                    """,
                    (unit_scope,),
                ).fetchone()
                session_rows = self._db.execute(
                    "SELECT session_id FROM unit_sessions WHERE unit_scope = ? ORDER BY session_id ASC",
                    (unit_scope,),
                ).fetchall()
                session_ids = [str(r["session_id"]) for r in session_rows]

            resolved_owner = (
                owner_user_id
                or (str(stored_binding["owner_user_id"]) if stored_binding is not None else None)
                or self.default_owner_user_id
            )
            if tenant_id is _UNSET:
                resolved_tenant = (
                    stored_binding["tenant_id"]
                    if stored_binding is not None
                    else self.default_tenant_id
                )
            else:
                resolved_tenant = tenant_id
            resolved_ov_key = ov_api_key.strip() if ov_api_key is not None else self._default_ov_api_key
            if not resolved_ov_key:
                raise RuntimeError("OpenViking API key unavailable for erase_unit")

            # Step 3: Fail-closed remote `:1933` erasure.
            remote_tombstones: list[dict[str, Any]] = []
            ov_account = str(stored_binding["ov_account_id"]) if stored_binding is not None else self.ov_account_id
            ov_user_id = str(stored_binding["ov_user_id"]) if stored_binding is not None else ""
            is_proxy_user = (
                stored_binding is not None
                and int(stored_binding["provisioned_by_proxy"]) == 1
                and bool(ov_user_id)
            )
            if is_proxy_user:
                status, payload = self._ov_request(
                    "DELETE",
                    f"/api/v1/admin/accounts/{ov_account}/users/{ov_user_id}",
                    resolved_ov_key,
                    None,
                )
                if status not in (200, 202, 204, 404):
                    raise RuntimeError(
                        f"OpenViking delete failed for user {ov_account}/{ov_user_id}: HTTP {status}"
                    )
                task_id: str | None = None
                if status in (200, 202) and isinstance(payload, dict):
                    res = payload.get("result")
                    if isinstance(res, dict) and isinstance(res.get("task_id"), str) and res["task_id"]:
                        task_id = res["task_id"]
                if task_id is not None:
                    self._wait_delete_task(resolved_ov_key, task_id, self.erase_task_timeout)
                user_tombstone: dict[str, Any] = {
                    "account_id": ov_account,
                    "user_id": ov_user_id,
                    "user_deleted": True,
                    "deleted_at": int(time.time()),
                    **({"task_id": task_id} if task_id else {}),
                    **({"status": "already_absent"} if status == 404 else {}),
                }
                remote_tombstones.append(user_tombstone)
            else:
                for sid in session_ids:
                    status, payload = self._ov_request("DELETE", f"/api/v1/sessions/{sid}", resolved_ov_key, None)
                    if status not in (200, 204, 404):
                        raise RuntimeError(f"OpenViking delete failed for session {sid}: HTTP {status}")
                    tombstone = payload.get("tombstone") if status == 200 and isinstance(payload, dict) else None
                    if not isinstance(tombstone, dict):
                        tombstone = {
                            "session_id": sid,
                            "deleted_at": int(time.time()),
                            **({"status": "already_absent"} if status == 404 else {}),
                        }
                    remote_tombstones.append(tombstone)

            # Step 4: Purge Host idempotency ledger & tracked unit sessions/bindings in one transaction.
            with self._lock:
                self._db.execute("BEGIN IMMEDIATE;")
                try:
                    cur_receipts = self._db.execute(
                        "DELETE FROM proxy_receipts WHERE unit_scope = ?",
                        (unit_scope,),
                    )
                    self._db.execute(
                        "DELETE FROM unit_sessions WHERE unit_scope = ?",
                        (unit_scope,),
                    )
                    self._db.execute(
                        "DELETE FROM unit_bindings WHERE unit_scope = ?",
                        (unit_scope,),
                    )
                    self._db.execute("COMMIT;")
                    ledger_deleted = int(cur_receipts.rowcount)
                except BaseException:
                    self._db.execute("ROLLBACK;")
                    raise
                self._db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                keys = self._load_keys_file()
                if unit_scope in keys:
                    keys.pop(unit_scope, None)
                    self._write_keys_file(keys)

            # Step 5: Purge Unit SQLite `memory_outbox` rows.
            if outbox is not None:
                outbox_deleted = outbox.erase_unit(unit_scope)
            elif resolved_root is not None:
                outbox_deleted = purge_unit_outbox_files(resolved_root, unit_scope)
            else:
                outbox_deleted = 0

            # Step 6: Persist and return verifiable SHA-256 tombstone receipt.
            erased_at = time.time()
            remote_json = json.dumps(remote_tombstones, sort_keys=True, separators=(",", ":"))
            proof_input = (
                f"{unit_scope}\x00{resolved_owner}\x00{resolved_tenant or ''}\x00"
                f"{int(key_revoked)}\x00{outbox_deleted}\x00{ledger_deleted}\x00"
                f"{remote_json}\x00{erased_at:.6f}"
            ).encode()
            proof_sha256 = hashlib.sha256(proof_input).hexdigest()
            receipt_id = f"tomb_{proof_sha256[:24]}"

            with self._lock:
                self._db.execute(
                    """
                    INSERT INTO erasure_tombstones (
                        receipt_id, unit_scope, owner_user_id, tenant_id,
                        key_revoked, outbox_rows_deleted, ledger_rows_deleted,
                        remote_sessions_deleted, remote_tombstones_json,
                        erased_at, proof_sha256
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        receipt_id,
                        unit_scope,
                        resolved_owner,
                        resolved_tenant,
                        int(key_revoked),
                        outbox_deleted,
                        ledger_deleted,
                        len(remote_tombstones),
                        remote_json,
                        erased_at,
                        proof_sha256,
                    ),
                )

            return {
                "receipt_id": receipt_id,
                "unit_scope": unit_scope,
                "owner_user_id": resolved_owner,
                "tenant_id": resolved_tenant,
                "key_revoked": key_revoked,
                "outbox_rows_deleted": outbox_deleted,
                "ledger_rows_deleted": ledger_deleted,
                "remote_sessions_deleted": len(remote_tombstones),
                "remote_tombstones": remote_tombstones,
                "user_deleted": is_proxy_user,
                **({"ov_account_id": ov_account, "ov_user_id": ov_user_id} if is_proxy_user else {}),
                "erased_at": erased_at,
                "proof_sha256": proof_sha256,
                "vector_log_note": VECTOR_LOG_NOTE,
            }
        finally:
            with self._lock:
                self._erasing.discard(unit_scope)
                self._write_cond.notify_all()

    def residue(self, unit: Path | str) -> list[str]:
        """Return any unrevoked key, active write, or unpurged Host ledger rows remaining for *unit*."""
        if getattr(self, "closed", True):
            return []
        unit_scope, _ = _scope_and_root(unit)
        left: list[str] = []
        with self._lock:
            if any(u.root == unit_scope for u in self._units.values()):
                left.append(f"ov-key:{unit_scope}")
            if self._active_writes.get(unit_scope, 0) > 0:
                left.append(f"ov-active-write:{unit_scope}:{self._active_writes[unit_scope]}")
            for row in self._db.execute(
                "SELECT session_id FROM unit_sessions WHERE unit_scope = ? ORDER BY session_id ASC",
                (unit_scope,),
            ):
                left.append(f"ov-session:{unit_scope}:{row['session_id']}")
            for row in self._db.execute(
                "SELECT receipt_id FROM proxy_receipts WHERE unit_scope = ? ORDER BY receipt_id ASC",
                (unit_scope,),
            ):
                left.append(f"ov-receipt:{unit_scope}:{row['receipt_id']}")
            binding_row = self._db.execute(
                "SELECT ov_user_id, provisioned_by_proxy FROM unit_bindings WHERE unit_scope = ?",
                (unit_scope,),
            ).fetchone()
            if binding_row is not None:
                left.append(f"ov-binding:{unit_scope}")
                if int(binding_row["provisioned_by_proxy"]) == 1 and binding_row["ov_user_id"]:
                    left.append(f"ov-user:{unit_scope}:{binding_row['ov_user_id']}")
        return left

    def tombstones(self, unit_scope: str | None = None) -> list[dict[str, Any]]:
        """Read persisted erasure tombstones from `ov_memory.db` (Host diagnostic/test helper)."""
        with self._lock:
            if unit_scope is None:
                rows = self._db.execute("SELECT * FROM erasure_tombstones ORDER BY erased_at ASC").fetchall()
            else:
                rows = self._db.execute(
                    "SELECT * FROM erasure_tombstones WHERE unit_scope = ? ORDER BY erased_at ASC",
                    (unit_scope,),
                ).fetchall()
        return [
            {
                "receipt_id": str(row["receipt_id"]),
                "unit_scope": str(row["unit_scope"]),
                "owner_user_id": str(row["owner_user_id"]),
                "tenant_id": row["tenant_id"],
                "key_revoked": bool(row["key_revoked"]),
                "outbox_rows_deleted": int(row["outbox_rows_deleted"]),
                "ledger_rows_deleted": int(row["ledger_rows_deleted"]),
                "remote_sessions_deleted": int(row["remote_sessions_deleted"]),
                "remote_tombstones": json.loads(str(row["remote_tombstones_json"])),
                "erased_at": float(row["erased_at"]),
                "proof_sha256": str(row["proof_sha256"]),
            }
            for row in rows
        ]

    def _probe_ov_health(self) -> bool:
        try:
            resp = self._client.get(f"{self.ov_base_url}/health", timeout=2.0)
            if resp.status_code != 200:
                return False
            payload = resp.json()
            return isinstance(payload, dict) and payload.get("status") == "ok"
        except (httpx.HTTPError, ValueError):
            return False

    def _ov_request(
        self,
        method: str,
        path: str,
        ov_api_key: str,
        body: dict[str, Any] | None,
        *,
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        headers = {"X-API-Key": ov_api_key, "Accept-Encoding": "identity"}
        if extra_headers:
            headers.update(extra_headers)
        try:
            resp = self._client.request(
                method,
                f"{self.ov_base_url}{path}",
                json=body if body is not None else None,
                headers=headers,
            )
        except httpx.HTTPError as exc:
            print("ov memory proxy:", type(exc).__name__, flush=True)
            return 502, {"error": "upstream unreachable"}
        if not resp.is_success:
            # Never echo upstream error bodies; they may quote X-API-Key or account metadata.
            return resp.status_code, {"error": "upstream error"}
        try:
            parsed = resp.json()
        except ValueError:
            return 502, {"error": "invalid upstream json"}
        return resp.status_code, parsed if isinstance(parsed, dict) else {}

    def close(self) -> None:
        if getattr(self, "closed", True):
            return
        self.closed = True
        with self._lock:
            units = list(self._units.values())
            self._units.clear()
            self._unit_keys.clear()
            self._draining.clear()
        for u in units:
            u.end()
        self.server.shutdown()
        self.server.server_close()
        self._client.close()
        self._db.close()
        self._owner_lock.close()


_shared: MemoryProxy | None = None
_shared_lock = threading.Lock()


def shared(root: Path | str | None = None) -> MemoryProxy | None:
    """Return the Host's shared `MemoryProxy`, or `None` when `BOT_OV_API_KEY` is unset.

    Invalid `BOT_OV_*` settings raise `ValueError` on every call before removing
    `BOT_OV_API_KEY` from `os.environ` or creating `ov_memory.db`, matching `model_proxy.shared()`.
    """
    global _shared
    with _shared_lock:
        if _shared is not None and _shared.closed:
            _shared = None
        key = os.environ.get("BOT_OV_API_KEY", "").strip()
        base_env = os.environ.get("BOT_OV_BASE_URL", "").strip()
        if not key and base_env and _shared is None:
            raise ValueError("BOT_OV_API_KEY must not be empty when BOT_OV_BASE_URL is set")
        if key:
            _validate_ov_url(base_env)
            db_root = Path(root).resolve() if root is not None else Path(os.environ.get("BOT_STATE_ROOT", ".state")).resolve()
            if _shared is not None:
                _shared.close()
                _shared = None
            _shared = MemoryProxy(
                base_env,
                db_root / "ov_memory.db",
                ov_api_key=key,
                ov_account_id=os.environ.get("BOT_OV_ACCOUNT_ID", "default"),
                default_owner_user_id=os.environ.get("BOT_OV_OWNER_USER_ID", "default"),
                default_tenant_id=os.environ.get("BOT_OV_TENANT_ID", "") or None,
                default_peer_id=os.environ.get("BOT_OV_DEFAULT_PEER_ID", "deerflow"),
            )
            del os.environ["BOT_OV_API_KEY"]  # no child unit process inherits it
        return _shared
