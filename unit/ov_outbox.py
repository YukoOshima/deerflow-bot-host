"""Unit-local SQLite `memory_outbox` with strict WAL + synchronous=FULL durability.

Owned strictly by the Bot Unit's local database (NOT Host control.db) so turns and
outbox rows commit atomically in one `BEGIN IMMEDIATE ... COMMIT` transaction.
External conversation threads (`ext-*`) are rejected fail-closed.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

try:
    from bot_host.units.ov_session_id import (
        canonical_peer_id,
        is_safe_peer_id,
        message_signature,
        sequence_digest,
        session_id,
    )
except ImportError:  # Docker/container unit mounts `unit/` at `/plugin` without the host root directory.
    _SAFE_PEER_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
    _GENERATED_PEER_PREFIX = "df-agent-"
    _SESSION_NAMESPACE = "deerflow-openviking-adapter-v1"
    _TENANT_SESSION_NAMESPACE = "deerflow-openviking-adapter-v2"
    _DEFAULT_AGENT_SCOPE = "__default__"

    def is_safe_peer_id(value: str) -> bool:
        return _SAFE_PEER_RE.fullmatch(value) is not None

    def canonical_peer_id(agent_name: str | None, default_peer_id: str = "deerflow") -> str:
        if agent_name is None:
            return default_peer_id
        value = str(agent_name).strip().lower()
        if not value or value == _DEFAULT_AGENT_SCOPE:
            raise ValueError(f"Invalid OpenViking peer scope: {agent_name!r}")
        if is_safe_peer_id(value) and value != default_peer_id and not value.startswith(_GENERATED_PEER_PREFIX):
            return value
        digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:32]
        return f"{_GENERATED_PEER_PREFIX}{digest}"

    def session_id(
        owner_user_id: str,
        peer_id: str,
        thread_id: str,
        *,
        tenant_id: str | None = None,
    ) -> str:
        if tenant_id is None:
            raw = f"{_SESSION_NAMESPACE}\x00{owner_user_id}\x00{peer_id}\x00{thread_id}"
        else:
            raw = f"{_TENANT_SESSION_NAMESPACE}\x00{tenant_id}\x00{owner_user_id}\x00{peer_id}\x00{thread_id}"
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        return f"df_{digest[:48]}"

    def _message_value(message: Any, key: str, default: Any) -> Any:
        if isinstance(message, Mapping):
            return message.get(key, default)
        return getattr(message, key, default)

    def message_signature(message: Any) -> str:
        additional_kwargs = _message_value(message, "additional_kwargs", {})
        if not isinstance(additional_kwargs, Mapping):
            additional_kwargs = {}
        tool_calls = _message_value(message, "tool_calls", None)
        if not tool_calls:
            tool_calls = additional_kwargs.get("tool_calls") or []
        value = {
            "id": _message_value(message, "id", None),
            "role": _message_value(message, "type", None) or _message_value(message, "role", None),
            "content": _message_value(message, "content", ""),
            "tool_calls": tool_calls,
            "tool_call_id": _message_value(message, "tool_call_id", None) or _message_value(message, "tool_id", None),
            "tool_name": _message_value(message, "name", None) or _message_value(message, "tool_name", None),
            "tool_status": _message_value(message, "status", None) or _message_value(message, "tool_status", None),
        }
        encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def sequence_digest(signatures: list[str]) -> str:
        digest = hashlib.sha256()
        for signature in signatures:
            encoded = signature.encode("utf-8")
            digest.update(len(encoded).to_bytes(8, "big"))
            digest.update(encoded)
        return digest.hexdigest()


__all__ = [
    "SCHEMA_SQL",
    "OutboxFlusher",
    "OutboxMetrics",
    "OutboxRow",
    "UnitOutboxStore",
    "batch_endpoint",
    "canonical_peer_id",
    "is_external_thread",
    "is_safe_peer_id",
    "message_signature",
    "purge_unit_outbox_files",
    "recall_endpoint",
    "sequence_digest",
    "session_id",
]

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS turns (
    turn_id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    request_id TEXT NOT NULL UNIQUE,
    reply_text TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS memory_outbox (
    outbox_id INTEGER PRIMARY KEY AUTOINCREMENT,
    unit_scope TEXT NOT NULL,
    session_id TEXT NOT NULL,
    peer_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    sequence_digest TEXT NOT NULL,
    message_count INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'inflight', 'flushed', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    remote_receipt_id TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    flushed_at REAL,
    UNIQUE (session_id, sequence_digest)
);

CREATE INDEX IF NOT EXISTS idx_memory_outbox_state_created
    ON memory_outbox (state, outbox_id);
"""


def is_external_thread(thread_id: str | None, peer_id: str | None = None) -> bool:
    """Return True when *thread_id* or *peer_id* belongs to an external conversation."""
    if isinstance(thread_id, str) and thread_id.startswith("ext-"):
        return True
    return bool(isinstance(peer_id, str) and peer_id.strip().lower() == "external")


def batch_endpoint(memory_url: str) -> str:
    """Normalize either `http://host:port/v1/memory` or `http://host:port` to the batch route."""
    base = memory_url.rstrip("/")
    if base.endswith("/v1/memory"):
        return f"{base}/outbox/batch"
    return f"{base}/v1/memory/outbox/batch"


def recall_endpoint(memory_url: str) -> str:
    """Normalize either `http://host:port/v1/memory` or `http://host:port` to the recall route."""
    base = memory_url.rstrip("/")
    if base.endswith("/v1/memory"):
        return f"{base}/recall"
    return f"{base}/v1/memory/recall"


@dataclass(frozen=True, slots=True)
class OutboxRow:
    outbox_id: int
    unit_scope: str
    session_id: str
    peer_id: str
    thread_id: str
    turn_id: str
    sequence_digest: str
    message_count: int
    payload: list[dict[str, Any]]
    state: str
    attempts: int
    last_error: str | None
    remote_receipt_id: str | None


@dataclass(frozen=True, slots=True)
class OutboxMetrics:
    outbox_committed: int
    ov_flushed: int
    pending: int
    inflight: int
    failed: int


class UnitOutboxStore:
    """Single-writer Unit SQLite store holding both `turns` and `memory_outbox`."""

    def __init__(self, db_path: Path | str = Path("db/deerflow.db")) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._configure_durability()
        self._conn.executescript(SCHEMA_SQL)

    def _configure_durability(self) -> None:
        journal = self._conn.execute("PRAGMA journal_mode = WAL;").fetchone()[0]
        if str(journal).lower() != "wal":
            raise RuntimeError(f"Expected WAL journal_mode, got {journal!r}")
        self._conn.execute("PRAGMA synchronous = FULL;")
        sync_val = int(self._conn.execute("PRAGMA synchronous;").fetchone()[0])
        if sync_val != 2:
            raise RuntimeError(f"Expected FULL synchronous (2), got {sync_val!r}")
        self._conn.execute("PRAGMA busy_timeout = 5000;")
        self._conn.execute("PRAGMA secure_delete = ON;")
        self._conn.execute("PRAGMA foreign_keys = ON;")

    def durability_mode(self) -> str:
        """Report `<journal>/<synchronous>` matching DeerFlow's `/api/bot-unit/sqlite` contract."""
        with self._lock:
            journal = str(self._conn.execute("PRAGMA journal_mode;").fetchone()[0]).lower()
            sync_val = int(self._conn.execute("PRAGMA synchronous;").fetchone()[0])
        sync_map = {0: "off", 1: "normal", 2: "full", 3: "extra"}
        return f"{journal}/{sync_map.get(sync_val, str(sync_val))}"

    def commit_turn_and_outbox(
        self,
        *,
        unit_scope: str,
        session_id: str,
        peer_id: str,
        thread_id: str,
        turn_id: str,
        request_id: str,
        reply_text: str,
        messages: list[dict[str, Any]],
        fail_before_commit: bool = False,
        before_commit_hook: Callable[[], None] | None = None,
    ) -> tuple[str, bool]:
        """Atomically persist a completed turn and enqueue its memory batch.

        Rejects external conversations (`ext-*` / `external`) fail-closed before
        opening a write transaction.
        """
        if not thread_id or is_external_thread(thread_id, peer_id):
            raise PermissionError("External conversation threads cannot write to memory_outbox")

        sigs = [message_signature(m) for m in messages]
        digest = sequence_digest(sigs)
        payload = json.dumps(messages, ensure_ascii=False, separators=(",", ":"))
        now = time.time()

        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.execute(
                    """
                    INSERT INTO turns (turn_id, thread_id, request_id, reply_text, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (turn_id, thread_id, request_id, reply_text, now),
                )
                cursor = self._conn.execute(
                    """
                    INSERT OR IGNORE INTO memory_outbox (
                        unit_scope, session_id, peer_id, thread_id, turn_id,
                        sequence_digest, message_count, payload_json,
                        state, attempts, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?)
                    """,
                    (
                        unit_scope,
                        session_id,
                        peer_id,
                        thread_id,
                        turn_id,
                        digest,
                        len(messages),
                        payload,
                        now,
                        now,
                    ),
                )
                if before_commit_hook is not None:
                    before_commit_hook()
                if fail_before_commit:
                    raise RuntimeError("Simulated crash before SQLite COMMIT")
                self._conn.execute("COMMIT;")
                return digest, cursor.rowcount == 1
            except BaseException:
                self._conn.execute("ROLLBACK;")
                raise

    def pending_rows(self, *, limit: int = 50, include_inflight: bool = True) -> list[OutboxRow]:
        states = ("pending", "inflight", "failed") if include_inflight else ("pending",)
        placeholders = ",".join("?" for _ in states)
        with self._lock:
            rows = self._conn.execute(
                f"""
                SELECT * FROM memory_outbox
                WHERE state IN ({placeholders})
                ORDER BY outbox_id ASC
                LIMIT ?
                """,
                (*states, limit),
            ).fetchall()
        return [self._to_row(row) for row in rows]

    def mark_inflight(self, outbox_id: int) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                UPDATE memory_outbox
                SET state = 'inflight', attempts = attempts + 1, updated_at = ?
                WHERE outbox_id = ? AND state != 'flushed'
                """,
                (now, outbox_id),
            )

    def mark_flushed(self, outbox_id: int, receipt_id: str) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                UPDATE memory_outbox
                SET state = 'flushed', remote_receipt_id = ?, last_error = NULL,
                    updated_at = ?, flushed_at = ?
                WHERE outbox_id = ?
                """,
                (receipt_id, now, now, outbox_id),
            )

    def mark_failed(self, outbox_id: int, error: str) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                UPDATE memory_outbox
                SET state = 'failed', last_error = ?, updated_at = ?
                WHERE outbox_id = ? AND state != 'flushed'
                """,
                (error[:500], now, outbox_id),
            )

    def erase_unit(self, unit_scope: str) -> int:
        """Delete all local outbox rows for *unit_scope*; returns row count removed."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                cursor = self._conn.execute(
                    "DELETE FROM memory_outbox WHERE unit_scope = ?",
                    (unit_scope,),
                )
                self._conn.execute("COMMIT;")
                deleted = int(cursor.rowcount)
            except BaseException:
                self._conn.execute("ROLLBACK;")
                raise
            self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            return deleted

    def turn_count(self) -> int:
        with self._lock:
            return int(self._conn.execute("SELECT COUNT(*) FROM turns;").fetchone()[0])

    def metrics(self) -> OutboxMetrics:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT state,
                       COUNT(*) AS cnt,
                       SUM(CASE WHEN state = 'flushed' AND remote_receipt_id IS NOT NULL THEN 1 ELSE 0 END) AS verified_flushed
                FROM memory_outbox
                GROUP BY state;
                """
            ).fetchall()
        counts = {str(row["state"]): int(row["cnt"]) for row in rows}
        verified_flushed = sum(int(row["verified_flushed"] or 0) for row in rows)
        pending = counts.get("pending", 0)
        inflight = counts.get("inflight", 0)
        flushed = counts.get("flushed", 0)
        failed = counts.get("failed", 0)
        return OutboxMetrics(
            outbox_committed=pending + inflight + flushed + failed,
            ov_flushed=verified_flushed,
            pending=pending,
            inflight=inflight,
            failed=failed,
        )

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @staticmethod
    def _to_row(row: sqlite3.Row) -> OutboxRow:
        return OutboxRow(
            outbox_id=int(row["outbox_id"]),
            unit_scope=str(row["unit_scope"]),
            session_id=str(row["session_id"]),
            peer_id=str(row["peer_id"]),
            thread_id=str(row["thread_id"]),
            turn_id=str(row["turn_id"]),
            sequence_digest=str(row["sequence_digest"]),
            message_count=int(row["message_count"]),
            payload=json.loads(str(row["payload_json"])),
            state=str(row["state"]),
            attempts=int(row["attempts"]),
            last_error=row["last_error"],
            remote_receipt_id=row["remote_receipt_id"],
        )


class OutboxFlusher:
    """Background & S3-drain flush worker posting `memory_outbox` batches to `$MEMORY_URL/outbox/batch`."""

    def __init__(
        self,
        store: UnitOutboxStore,
        memory_url: str,
        memory_key: str,
        *,
        poll_interval: float = 0.5,
        request_timeout: float = 5.0,
    ) -> None:
        self.store = store
        self.endpoint = batch_endpoint(memory_url)
        self._memory_key = memory_key
        self._poll_interval = poll_interval
        self._request_timeout = request_timeout
        self._flush_lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="ov-outbox-flusher", daemon=True)
        self._thread.start()
        self._wake.set()

    def notify(self) -> None:
        self._wake.set()

    def stop(self, *, drain_timeout: float = 5.0) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=max(1.0, drain_timeout))
            self._thread = None
        if drain_timeout > 0:
            self.drain(timeout=drain_timeout)

    def _run(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(self._poll_interval)
            self._wake.clear()
            if self._stop.is_set():
                break
            with suppress(sqlite3.Error, OSError, ValueError):
                self.flush_once()

    def flush_once(
        self,
        *,
        limit: int = 50,
        after_http_before_mark_hook: Callable[[OutboxRow, dict[str, Any]], None] | None = None,
    ) -> tuple[int, int]:
        """Flush up to *limit* pending/inflight/failed rows once. Returns `(flushed, failed)`."""
        with self._flush_lock:
            rows = self.store.pending_rows(limit=limit, include_inflight=True)
            flushed = 0
            failed = 0
            for row in rows:
                if is_external_thread(row.thread_id, row.peer_id):
                    self.store.mark_failed(row.outbox_id, "external thread excluded")
                    failed += 1
                    continue
                self.store.mark_inflight(row.outbox_id)
                req = urllib.request.Request(
                    self.endpoint,
                    data=json.dumps({
                        "unit_scope": row.unit_scope,
                        "session_id": row.session_id,
                        "peer_id": row.peer_id,
                        "thread_id": row.thread_id,
                        "sequence_digest": row.sequence_digest,
                        "messages": row.payload,
                    }).encode("utf-8"),
                    headers={
                        "Authorization": f"Bearer {self._memory_key}",
                        "Content-Type": "application/json",
                    },
                    method="POST",
                )
                try:
                    with urllib.request.urlopen(req, timeout=self._request_timeout) as resp:
                        data = json.loads(resp.read().decode("utf-8"))
                    if after_http_before_mark_hook is not None:
                        after_http_before_mark_hook(row, data)
                    self.store.mark_flushed(row.outbox_id, str(data["receipt_id"]))
                    flushed += 1
                except urllib.error.HTTPError as exc:
                    self.store.mark_failed(row.outbox_id, f"HTTP {exc.code}")
                    failed += 1
                except (OSError, ValueError, KeyError) as exc:
                    self.store.mark_failed(row.outbox_id, type(exc).__name__)
                    failed += 1
            return flushed, failed

    def drain(self, timeout: float = 10.0) -> bool:
        """Flush until all committed outbox rows reach `flushed` or *timeout* expires."""
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            self.flush_once()
            m = self.store.metrics()
            if m.pending == 0 and m.inflight == 0 and m.failed == 0:
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(0.1, remaining))


def purge_unit_outbox_files(unit_root: Path, unit_scope: str) -> int:
    """Purge `memory_outbox` rows from existing SQLite DBs under *unit_root* without creating new DBs."""
    if not unit_root.is_dir() or unit_root.is_symlink():
        return 0
    total_deleted = 0
    candidates = [unit_root / "db" / "deerflow.db", unit_root / "db" / "ov_outbox.db"]
    for db_file in candidates:
        if not db_file.is_file() or db_file.is_symlink():
            continue
        conn = sqlite3.connect(db_file, isolation_level=None)
        try:
            conn.execute("PRAGMA busy_timeout = 5000;")
            conn.execute("PRAGMA secure_delete = ON;")
            has_table = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memory_outbox'"
            ).fetchone()
            if not has_table:
                continue
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute("DELETE FROM memory_outbox WHERE unit_scope = ?", (unit_scope,))
                conn.execute("COMMIT;")
                total_deleted += int(cur.rowcount)
            except BaseException:
                conn.execute("ROLLBACK;")
                raise
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        finally:
            conn.close()
    return total_deleted
