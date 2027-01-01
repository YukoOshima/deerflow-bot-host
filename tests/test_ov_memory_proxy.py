"""Comprehensive offline & real subprocess `SIGKILL` verification suite for OpenViking Memory Proxy.

Covers:
1. Cross-language v1/v2 `df_<48-hex>` session ID & 8-byte BE `sequence_digest` parity (Python + Node 24 TS).
2. `ov_memory_proxy.shared()` HTTPS enforcement, fail-closed bad config handling, `BOT_OV_API_KEY` env stripping,
   and Host-locked `ov_memory.db` (`wal/full` + `secure_delete=ON`).
3. Real child-process `os.kill(pid, signal.SIGKILL)` tests:
   - `SIGKILL` before outbox `COMMIT` -> 0 rows after reopen (`wal/full` verified).
   - `SIGKILL` after Proxy committed batch to `:1933` before child recorded `flushed` -> next boot replays
     `inflight` row -> Proxy returns `duplicate_ignored` -> exact 1 stored message (0 duplicates) on `:1933`
     and `ov_flushed == outbox_committed == 1`.
   - `SIGKILL` of Proxy/Host process -> `ov_memory.db` (`wal/full`) retains `proxy_receipts` and `unit_sessions`
     across restart so post-restart replay deduplicates cleanly and `erase_unit` still erases `:1933`.
4. Two-tier metric split (`outbox_committed` vs `ov_flushed`) during `:1933` outage + S3 drain convergence (`1/1`)
   and `/api/bot-unit/health` + `/api/bot-unit/drain` runtime-agnostic probes.
5. External thread (`ext-*` / `external`) `403` isolation, `CONCURRENT` connection cap (`429`), active socket
   `SHUT_RDWR` on `revoke()`, and zero `X-API-Key` leakage even when `:1933` echoes secrets in upstream errors.
6. Host Control-Plane (`Host` + `Pump` + `ProcessRuntime`) S3 drain key-revocation ordering, `Pump.revoke()`
   immediate revocation, and fail-closed `erase_unit` (`500` -> `blocked` -> retry -> verifiable `proof_sha256`
   tombstone receipt with neighbour Bot untouched).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, ClassVar
from urllib.parse import urlsplit

import httpx
import pytest

from bot_host.edge.host import Host
from bot_host.edge.pump import Pump
from bot_host.units import model_proxy, ov_memory_proxy
from bot_host.units.ov_memory_proxy import MemoryProxy
from bot_host.units.ov_session_id import (
    canonical_peer_id,
    message_signature,
    sequence_digest,
    session_id,
)
from bot_host.units.runtime import ProcessRuntime
from drills.fake_provider import FakeProvider
from drills.fixtures import until
from unit.ov_outbox import OutboxFlusher, UnitOutboxStore

TESTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = TESTS_DIR.parent


@pytest.fixture(autouse=True)
def clean_ov_shared(monkeypatch):
    for name in (
        "BOT_OV_API_KEY",
        "BOT_OV_BASE_URL",
        "BOT_OV_TENANT_ID",
        "BOT_OV_OWNER_USER_ID",
        "BOT_OV_DEFAULT_PEER_ID",
        "BOT_MODEL_API_KEY",
        "BOT_MODEL_BASE_URL",
        "BOT_MODEL",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(ov_memory_proxy, "_shared", None)
    monkeypatch.setattr(model_proxy, "_shared", None)
    yield
    if ov_memory_proxy._shared is not None:
        ov_memory_proxy._shared.close()
        monkeypatch.setattr(ov_memory_proxy, "_shared", None)
    if model_proxy._shared is not None:
        model_proxy._shared.close()
        monkeypatch.setattr(model_proxy, "_shared", None)


_ALLOWED_ADD_MESSAGE_KEYS = frozenset({
    "role",
    "content",
    "parts",
    "peer_id",
    "turn_id",
    "created_at",
    "source_message_ids",
})
_ALLOWED_SEARCH_KEYS = frozenset({
    "query",
    "target_uri",
    "session_id",
    "peer_id",
    "limit",
    "node_limit",
    "score_threshold",
    "filter",
    "time_filter",
    "mode",
    "max_tokens",
    "telemetry",
})


class MockOpenVikingServer:
    """In-memory OpenViking `4e38a6e` (`0.6.0`) `:1933` server enforcing real wire schemas."""

    def __init__(self, api_key_to_user: dict[str, tuple[str, str]]) -> None:
        self._keys = dict(api_key_to_user)
        self.admin_keys = set(api_key_to_user.keys())
        self._lock = threading.Lock()
        self.accounts: set[str] = {"default"} | {acc for acc, _ in api_key_to_user.values()}
        self.users: dict[tuple[str, str], str] = {
            (acc, uid): key for key, (acc, uid) in api_key_to_user.items()
        }
        self.sessions: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        self.extracted_memories: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self.commits: dict[tuple[str, str, str], int] = {}
        self.tasks: dict[str, dict[str, Any]] = {}
        self.append_calls = 0
        self.search_calls = 0
        self.user_create_calls = 0
        self.user_delete_calls = 0
        self.task_poll_calls = 0
        self.last_search_body: dict[str, Any] | None = None
        self.tombstones: list[dict[str, Any]] = []
        self.seen_idempotency_keys: list[str] = []
        self.available = True
        self.fail_status: int | None = None
        self.fail_commit_status: int | None = None
        self.fail_delete_status: int | None = None
        self.hold_recall = threading.Event()
        self.hold_recall.set()
        self.recall_entered = threading.Event()
        self.hold_batch = threading.Event()
        self.hold_batch.set()
        self.batch_entered = threading.Event()

        server = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args: Any) -> None:
                pass

            def _reply(self, status: int, payload: dict[str, Any]) -> None:
                raw = json.dumps(payload, ensure_ascii=False).encode()
                self.close_connection = True
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(raw)

            def _read_json(self) -> Any:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0:
                    return {}
                return json.loads(self.rfile.read(length).decode("utf-8"))

            def _auth(self) -> tuple[str, str] | None:
                key = self.headers.get("X-API-Key", "")
                return server._keys.get(key)

            def _is_admin(self) -> bool:
                key = self.headers.get("X-API-Key", "")
                return key in server.admin_keys

            @staticmethod
            def _valid_add_message(item: Any) -> bool:
                if not isinstance(item, dict) or not set(item).issubset(_ALLOWED_ADD_MESSAGE_KEYS):
                    return False
                role = item.get("role")
                has_content = isinstance(item.get("content"), str) or isinstance(item.get("parts"), list)
                return isinstance(role, str) and bool(role.strip()) and has_content

            def do_GET(self) -> None:
                path = urlsplit(self.path).path
                if path == "/health":
                    if not server.available:
                        return self._reply(503, {"status": "unavailable", "healthy": False})
                    return self._reply(200, {"status": "ok", "healthy": True})
                if path.startswith("/api/v1/admin/accounts/") and "/users/" in path:
                    if not self._auth() or not self._is_admin():
                        return self._reply(403, {"error": "admin key required"})
                    parts = path.split("/")
                    if len(parts) == 8 and parts[6] == "users":
                        account_id, user_id = parts[5], parts[7]
                        with server._lock:
                            if (account_id, user_id) not in server.users:
                                return self._reply(404, {"status": "error", "error": {"code": "NOT_FOUND"}})
                        return self._reply(200, {"status": "ok", "result": {"user_id": user_id, "role": "user"}})
                if path.startswith("/api/v1/tasks/"):
                    if not self._auth() or not self._is_admin():
                        return self._reply(403, {"error": "admin key required"})
                    task_id = path.split("/")[4]
                    with server._lock:
                        server.task_poll_calls += 1
                        task = server.tasks.get(task_id)
                        if task is None:
                            return self._reply(404, {"status": "error", "error": {"code": "NOT_FOUND"}})
                        snap = dict(task)
                    return self._reply(200, {"status": "ok", "result": snap})
                if path.startswith("/api/v1/sessions/") and path.endswith("/context"):
                    if not server.available:
                        return self._reply(503, {"error": "openviking unavailable"})
                    principal = self._auth()
                    if principal is None:
                        return self._reply(401, {"error": "invalid USER API key"})
                    parts = path.split("/")
                    if len(parts) != 6:
                        return self._reply(400, {"error": "bad session context path"})
                    account_id, user_id = principal
                    sid = parts[4]
                    with server._lock:
                        msgs = server.sessions.get((account_id, user_id, sid))
                        if msgs is None:
                            return self._reply(404, {"status": "error", "error": {"code": "NOT_FOUND"}})
                        snapshot = list(msgs)
                    return self._reply(200, {"status": "ok", "result": {"session_id": sid, "messages": snapshot}})
                self._reply(404, {"error": "not found"})

            def do_POST(self) -> None:
                raw_key = self.headers.get("X-API-Key", "")
                if not server.available:
                    return self._reply(503, {"error": f"openviking unavailable (echo={raw_key})"})
                if server.fail_status is not None:
                    return self._reply(server.fail_status, {"error": f"forced error (key={raw_key})"})
                principal = self._auth()
                if principal is None:
                    return self._reply(401, {"error": f"invalid USER API key {raw_key}"})
                account_id, user_id = principal
                path = urlsplit(self.path).path
                body = self._read_json()

                # OpenViking Admin API: accounts, users, and user key rotation.
                if path == "/api/v1/admin/accounts":
                    if not self._is_admin():
                        return self._reply(403, {"error": "admin key required"})
                    acc = str(body.get("account_id") or "").strip()
                    admin_uid = str(body.get("admin_user_id") or "admin").strip()
                    if not acc:
                        return self._reply(422, {"detail": "account_id required"})
                    with server._lock:
                        if acc in server.accounts:
                            return self._reply(409, {"error": "account already exists"})
                        server.accounts.add(acc)
                        ukey = f"ov-admin-{acc}-{hashlib.sha256(f'{acc}:{admin_uid}'.encode()).hexdigest()[:12]}"
                        server.users[(acc, admin_uid)] = ukey
                        server._keys[ukey] = (acc, admin_uid)
                    return self._reply(200, {"status": "ok", "result": {"account_id": acc, "user_id": admin_uid, "user_key": ukey}})

                if path.startswith("/api/v1/admin/accounts/") and path.endswith("/users"):
                    if not self._is_admin():
                        return self._reply(403, {"error": "admin key required"})
                    parts = path.split("/")
                    if len(parts) == 7:
                        acc = parts[5]
                        uid = str(body.get("user_id") or "").strip()
                        if not uid:
                            return self._reply(422, {"detail": "user_id required"})
                        with server._lock:
                            if acc not in server.accounts:
                                return self._reply(404, {"error": "account not found"})
                            if (acc, uid) in server.users:
                                return self._reply(409, {"error": "user already exists"})
                            server.user_create_calls += 1
                            ukey = f"ov-user-{acc}-{uid}-{server.user_create_calls}-{os.urandom(4).hex()}"
                            server.users[(acc, uid)] = ukey
                            server._keys[ukey] = (acc, uid)
                        return self._reply(200, {"status": "ok", "result": {"account_id": acc, "user_id": uid, "user_key": ukey}})

                if path.startswith("/api/v1/admin/accounts/") and path.endswith("/key"):
                    if not self._is_admin():
                        return self._reply(403, {"error": "admin key required"})
                    parts = path.split("/")
                    if len(parts) == 9 and parts[6] == "users":
                        acc, uid = parts[5], parts[7]
                        with server._lock:
                            old_key = server.users.get((acc, uid))
                            if old_key is None:
                                return self._reply(404, {"error": "user not found"})
                            server._keys.pop(old_key, None)
                            server.user_create_calls += 1
                            new_key = f"ov-user-{acc}-{uid}-{server.user_create_calls}-{os.urandom(4).hex()}"
                            server.users[(acc, uid)] = new_key
                            server._keys[new_key] = (acc, uid)
                        return self._reply(200, {"status": "ok", "result": {"user_key": new_key}})

                # OpenViking 4e38a6e: `/sessions/{id}/messages` accepts ONE `AddMessageRequest` (rejects lists with 422).
                if path.startswith("/api/v1/sessions/") and path.endswith("/messages"):
                    parts = path.split("/")
                    if len(parts) != 6:
                        return self._reply(400, {"error": "bad session path"})
                    if not self._valid_add_message(body):
                        return self._reply(
                            422,
                            {"detail": "POST /sessions/{id}/messages takes one AddMessageRequest; use /messages/batch"},
                        )
                    sid = parts[4]
                    with server._lock:
                        server.append_calls += 1
                        bucket = server.sessions.setdefault((account_id, user_id, sid), [])
                        bucket.append(body)
                        count = len(bucket)
                    return self._reply(200, {"status": "ok", "result": {"session_id": sid, "message_count": count}})

                # OpenViking 4e38a6e: `/sessions/{id}/messages/batch` accepts `BatchAddMessageRequest` (1..100 messages).
                if path.startswith("/api/v1/sessions/") and path.endswith("/messages/batch"):
                    parts = path.split("/")
                    if len(parts) != 7:
                        return self._reply(400, {"error": "bad session batch path"})
                    if not isinstance(body, dict) or set(body) != {"messages"}:
                        return self._reply(422, {"detail": "BatchAddMessageRequest requires {'messages': [...]}"})
                    messages = body.get("messages")
                    if (
                        not isinstance(messages, list)
                        or not 1 <= len(messages) <= 100
                        or not all(self._valid_add_message(m) for m in messages)
                    ):
                        return self._reply(422, {"detail": "invalid BatchAddMessageRequest messages"})
                    if not server.hold_batch.is_set():
                        server.batch_entered.set()
                        server.hold_batch.wait(timeout=10.0)
                    sid = parts[4]
                    idem = self.headers.get("Idempotency-Key", "")
                    with server._lock:
                        server.append_calls += 1
                        if idem:
                            server.seen_idempotency_keys.append(idem)
                        bucket = server.sessions.setdefault((account_id, user_id, sid), [])
                        bucket.extend(messages)
                        count = len(bucket)
                    return self._reply(
                        200,
                        {
                            "status": "ok",
                            "result": {"session_id": sid, "message_count": count, "pending_tokens": 0},
                        },
                    )

                if path.startswith("/api/v1/sessions/") and path.endswith("/commit"):
                    parts = path.split("/")
                    if len(parts) != 6:
                        return self._reply(400, {"error": "bad session path"})
                    if server.fail_commit_status is not None:
                        return self._reply(
                            server.fail_commit_status,
                            {"error": f"commit failed (key={raw_key})"},
                        )
                    sid = parts[4]
                    with server._lock:
                        key = (account_id, user_id, sid)
                        server.commits[key] = server.commits.get(key, 0) + 1
                        commit_no = server.commits[key]
                        extracted = server.extracted_memories.setdefault((account_id, user_id), [])
                        for idx, msg in enumerate(server.sessions.get(key, [])):
                            text = str(msg.get("content", ""))
                            extracted.append({
                                "uri": f"viking://user/memories/extracted/{sid}/{commit_no}/{idx}",
                                "category": "memory",
                                "score": 0.9,
                                "detail": "l2",
                                "text": text,
                            })
                    return self._reply(
                        200,
                        {"status": "ok", "result": {"session_id": sid, "status": "committed", "commit": commit_no}},
                    )

                # OpenViking 4e38a6e: `/api/v1/search/search` (`SearchRequest`, `extra="forbid"`, `mode="context"`).
                # Searches ALL extracted memories (and uncommitted session messages) owned by the authenticated
                # `(account_id, user_id)` WITHOUT filtering by `session_id` (matching real `gather.py`).
                if path == "/api/v1/search/search":
                    if not isinstance(body, dict) or not set(body).issubset(_ALLOWED_SEARCH_KEYS):
                        return self._reply(422, {"detail": "extra fields not permitted in SearchRequest"})
                    mode = body.get("mode", "thinking")
                    max_tokens = body.get("max_tokens")
                    limit = body.get("limit", 10)
                    if not isinstance(limit, int) or limit < 1:
                        return self._reply(422, {"detail": "limit must be >= 1"})
                    if max_tokens is not None and (
                        mode != "context" or not isinstance(max_tokens, int) or not 64 <= max_tokens <= 32000
                    ):
                        return self._reply(422, {"detail": "max_tokens requires mode='context' in [64, 32000]"})
                    if mode != "context":
                        return self._reply(422, {"detail": "expected mode='context' for memory context assembly"})

                    if not server.hold_recall.is_set():
                        server.recall_entered.set()
                        server.hold_recall.wait(timeout=10.0)

                    query = str(body.get("query", "")).lower()
                    query_tokens = [tok for tok in re.findall(r"[a-z0-9_]+", query) if len(tok) >= 3]
                    if not query_tokens and query.strip():
                        query_tokens = re.findall(r"[a-z0-9_]+", query)
                    hits: list[dict[str, Any]] = []
                    seen_texts: set[str] = set()
                    with server._lock:
                        server.search_calls += 1
                        server.last_search_body = dict(body)
                        candidates: list[dict[str, Any]] = list(
                            server.extracted_memories.get((account_id, user_id), [])
                        )
                        for (acc, uid, sid), msgs in server.sessions.items():
                            if (acc, uid) != (account_id, user_id):
                                continue
                            for idx, msg in enumerate(msgs):
                                candidates.append({
                                    "uri": f"viking://user/memories/{sid}/{idx}",
                                    "category": "memory",
                                    "score": 0.85,
                                    "detail": "l2",
                                    "text": str(msg.get("content", "")),
                                })
                        for cand in candidates:
                            text = cand["text"]
                            if text in seen_texts:
                                continue
                            haystack = text.lower()
                            if not query_tokens or any(tok in haystack for tok in query_tokens):
                                seen_texts.add(text)
                                hits.append(cand)
                    entries = hits[:limit]
                    rendered = "\n\n".join(
                        f'<memory uri="{e["uri"]}" type="{e["category"]}" score="{e["score"]:.2f}" detail="{e["detail"]}">\n'
                        f'{e["text"]}\n'
                        f"</memory>"
                        for e in entries
                    )
                    return self._reply(
                        200,
                        {
                            "status": "ok",
                            "result": {
                                "entries": entries,
                                "rendered": rendered,
                                "digest": "",
                                "stats": {"total_entries": len(entries)},
                            },
                        },
                    )

                self._reply(404, {"error": "not found"})

            def do_DELETE(self) -> None:
                raw_key = self.headers.get("X-API-Key", "")
                if not server.available:
                    return self._reply(503, {"error": f"openviking unavailable ({raw_key})"})
                if server.fail_delete_status is not None:
                    return self._reply(server.fail_delete_status, {"error": f"delete failed ({raw_key})"})
                principal = self._auth()
                if principal is None:
                    return self._reply(401, {"error": "invalid USER API key"})
                account_id, user_id = principal
                path = urlsplit(self.path).path
                if path.startswith("/api/v1/admin/accounts/") and "/users/" in path:
                    if not self._is_admin():
                        return self._reply(403, {"error": "admin key required"})
                    parts = path.split("/")
                    if len(parts) == 8 and parts[6] == "users":
                        acc, uid = parts[5], parts[7]
                        with server._lock:
                            server.user_delete_calls += 1
                            old_key = server.users.pop((acc, uid), None)
                            if old_key is None:
                                return self._reply(404, {"status": "error", "error": {"code": "NOT_FOUND"}})
                            server._keys.pop(old_key, None)
                            removed_msgs = 0
                            for s_key in [k for k in server.sessions if k[0] == acc and k[1] == uid]:
                                removed_msgs += len(server.sessions.pop(s_key, []))
                                server.commits.pop(s_key, None)
                            removed_memories = len(server.extracted_memories.pop((acc, uid), []))
                            task_id = f"task-del-{server.user_delete_calls}"
                            server.tasks[task_id] = {"task_id": task_id, "status": "completed"}
                            server.tombstones.append({
                                "account_id": acc,
                                "user_id": uid,
                                "user_deleted": True,
                                "removed_messages": removed_msgs,
                                "removed_memories": removed_memories,
                                "task_id": task_id,
                                "deleted_at": int(time.time()),
                            })
                        return self._reply(
                            202,
                            {
                                "status": "ok",
                                "result": {
                                    "account_id": acc,
                                    "user_id": uid,
                                    "status": "deleting",
                                    "task_id": task_id,
                                },
                            },
                        )
                if path.startswith("/api/v1/sessions/"):
                    sid = path.split("/")[4]
                    with server._lock:
                        # Session-only delete leaves `extracted_memories[(account_id, user_id)]` intact!
                        removed_msgs = len(server.sessions.pop((account_id, user_id, sid), []))
                        server.commits.pop((account_id, user_id, sid), None)
                        deleted_at = int(time.time())
                        raw = f"{account_id}\x00{user_id}\x00{sid}\x00{removed_msgs}\x00{deleted_at}".encode()
                        tombstone = {
                            "session_id": sid,
                            "account_id": account_id,
                            "user_id": user_id,
                            "removed_messages": removed_msgs,
                            "deleted_at": deleted_at,
                            "tombstone_hash": hashlib.sha256(raw).hexdigest(),
                        }
                        server.tombstones.append(tombstone)
                    return self._reply(200, {"status": "ok", "result": {"session_id": sid}})
                self._reply(404, {"error": "not found"})

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._httpd.daemon_threads = True
        self.url = f"http://127.0.0.1:{self._httpd.server_port}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, name="mock-ov-1933", daemon=True)
        self._thread.start()

    def session_messages(self, account_id: str, user_id: str, sid: str) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.sessions.get((account_id, user_id, sid), []))

    def user_extracted_memories(self, account_id: str, user_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.extracted_memories.get((account_id, user_id), []))

    def total_messages(self) -> int:
        with self._lock:
            return sum(len(v) for v in self.sessions.values())

    def close(self) -> None:
        self.hold_recall.set()
        self.hold_batch.set()
        self._httpd.shutdown()
        self._httpd.server_close()


@pytest.fixture
def ov_server():
    ov = MockOpenVikingServer({
        "ov-secret-alice-9911": ("acme", "alice"),
        "ov-secret-bob-2233": ("globex", "bob"),
        "ov-secret-host-7788": ("acme", "default"),
    })
    yield ov
    ov.close()


def _subproc_env() -> dict[str, str]:
    env = {"PATH": os.environ.get("PATH", ""), "PYTHONDONTWRITEBYTECODE": "1"}
    env["PYTHONPATH"] = os.pathsep.join([str(REPO_ROOT), str(REPO_ROOT / "unit"), *sys.path])
    return env


# --- 1. Cross-language shared vectors & config security ---------------------


def test_shared_vectors_match_python_and_node_ts() -> None:
    vectors = json.loads((TESTS_DIR / "shared_vectors.json").read_text(encoding="utf-8"))
    for case in vectors["canonical_peer_id"]:
        assert canonical_peer_id(case["agent_name"], case["default_peer_id"]) == case["expected"]
    for case in vectors["session_id"]:
        assert (
            session_id(
                case["owner_user_id"],
                case["peer_id"],
                case["thread_id"],
                tenant_id=case["tenant_id"],
            )
            == case["expected"]
        )
    for case in vectors["sequence_digest"]:
        assert sequence_digest(case["signatures"]) == case["expected"]

    done = subprocess.run(
        ["node", "--experimental-strip-types", "--test", "ts_client/client.test.ts"],
        cwd=TESTS_DIR,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert done.returncode == 0, f"stdout={done.stdout}\nstderr={done.stderr}"


def test_configuration_https_enforcement_env_stripping_and_host_lock(tmp_path: Path, monkeypatch, ov_server) -> None:
    secret = "ov-secret-host-7788"
    monkeypatch.setenv("BOT_OV_API_KEY", secret)
    monkeypatch.setenv("BOT_OV_BASE_URL", "http://openviking.example:1933")

    # Bad settings raise on every call and create neither control.db nor ov_memory.db.
    for _ in range(2):
        with pytest.raises(ValueError, match="https"):
            Host(tmp_path / "bad_state")
    assert not (tmp_path / "bad_state" / "control.db").exists()
    assert not (tmp_path / "bad_state" / "ov_memory.db").exists()

    # Valid loopback URL initializes ov_memory.db with wal/full + secure_delete and strips BOT_OV_API_KEY.
    monkeypatch.setenv("BOT_OV_BASE_URL", ov_server.url)
    monkeypatch.setenv("BOT_OV_TENANT_ID", "acme")
    proxy = ov_memory_proxy.shared(tmp_path / "state")
    assert proxy is not None
    try:
        assert "BOT_OV_API_KEY" not in os.environ
        assert secret not in str(dict(os.environ))
        assert (tmp_path / "state" / "ov_memory.db").is_file()

        # Verify PRAGMAs on ov_memory.db and exclusive lock contention.
        journal = proxy._db.execute("PRAGMA journal_mode;").fetchone()[0]
        sync_val = proxy._db.execute("PRAGMA synchronous;").fetchone()[0]
        sec_del = proxy._db.execute("PRAGMA secure_delete;").fetchone()[0]
        assert (str(journal).lower(), int(sync_val), int(sec_del)) == ("wal", 2, 1)

        with pytest.raises(BlockingIOError):
            MemoryProxy(ov_server.url, tmp_path / "state" / "ov_memory.db", ov_api_key=secret)
    finally:
        proxy.close()


# --- 2. Real child-process `os.kill(pid, signal.SIGKILL)` durability tests ---


def test_real_sigkill_before_outbox_commit_leaves_zero_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "unit" / "db" / "deerflow.db"
    script = """
import sys, time
from pathlib import Path
from unit.ov_outbox import UnitOutboxStore, session_id

store = UnitOutboxStore(Path(sys.argv[1]))
assert store.durability_mode() == "wal/full"
sid = session_id("alice", "deerflow", "bot-heron", tenant_id="acme")

def hold_before_commit():
    print("READY_BEFORE_COMMIT", flush=True)
    time.sleep(60)

store.commit_turn_and_outbox(
    unit_scope="heron",
    session_id=sid,
    peer_id="deerflow",
    thread_id="bot-heron",
    turn_id="t-uncommitted",
    request_id="req-uncommitted",
    reply_text="Uncommitted answer",
    messages=[{"id": "m1", "role": "user", "content": "cedar"}],
    before_commit_hook=hold_before_commit,
)
"""
    child = subprocess.Popen(
        [sys.executable, "-c", script, str(db_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=_subproc_env(),
    )
    try:
        line = child.stdout.readline().strip()
        assert line == "READY_BEFORE_COMMIT", child.stderr.read()
        os.kill(child.pid, signal.SIGKILL)
        assert child.wait(timeout=10) == -signal.SIGKILL
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()

    reopened = UnitOutboxStore(db_path)
    try:
        assert reopened.durability_mode() == "wal/full"
        assert reopened.turn_count() == 0
        metrics = reopened.metrics()
        assert metrics.outbox_committed == 0
        assert metrics.ov_flushed == 0
        assert metrics.pending == 0
    finally:
        reopened.close()


def test_real_sigkill_after_proxy_commit_before_unit_flushed_replays_without_duplicates(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    alice_secret = "ov-secret-alice-9911"
    proxy = MemoryProxy(ov_server.url, tmp_path / "ov_memory.db", ov_api_key=alice_secret)
    unit_db = tmp_path / "units" / "heron" / "db" / "deerflow.db"
    sid = session_id("alice", "deerflow", "bot-heron", tenant_id="acme")
    try:
        boot1_key = proxy.admit("heron", owner_user_id="alice", tenant_id="acme")
        ov_acc, ov_uid = proxy.unit_identity("heron")

        boot1_script = """
import sys, time
from pathlib import Path
from unit.ov_outbox import OutboxFlusher, UnitOutboxStore

db_path, proxy_url, mem_key, sid = sys.argv[1:5]
store = UnitOutboxStore(Path(db_path))
store.commit_turn_and_outbox(
    unit_scope="heron",
    session_id=sid,
    peer_id="deerflow",
    thread_id="bot-heron",
    turn_id="turn-1",
    request_id="req-1",
    reply_text="Noted cedar.",
    messages=[
        {"id": "m1", "role": "user", "content": "I prefer cedar notebooks"},
        {"id": "m2", "role": "assistant", "content": "Noted cedar."},
    ],
)
flusher = OutboxFlusher(store, f"{proxy_url}/v1/memory", mem_key)

def crash_window(row, data):
    print(f"PROXY_COMMITTED:{data['status']}:{data['receipt_id']}", flush=True)
    time.sleep(60)

flusher.flush_once(after_http_before_mark_hook=crash_window)
"""
        child1 = subprocess.Popen(
            [sys.executable, "-c", boot1_script, str(unit_db), proxy.url, boot1_key, sid],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_subproc_env(),
        )
        try:
            banner = child1.stdout.readline().strip()
            assert banner.startswith("PROXY_COMMITTED:committed:rcpt_"), child1.stderr.read()
            first_receipt_id = banner.split(":", 2)[2]
            # OpenViking `:1933` already accepted & committed the batch before SIGKILL hits the unit.
            assert len(ov_server.session_messages(ov_acc, ov_uid, sid)) == 2
            assert ov_server.append_calls == 1
            os.kill(child1.pid, signal.SIGKILL)
            assert child1.wait(timeout=10) == -signal.SIGKILL
        finally:
            if child1.poll() is None:
                child1.kill()
                child1.wait()

        # Before boot 2 replays, local unit DB still has `inflight` row (`ov_flushed == 0`).
        mid_store = UnitOutboxStore(unit_db)
        try:
            mid = mid_store.metrics()
            assert mid.outbox_committed == 1
            assert mid.ov_flushed == 0
            assert mid.inflight == 1
        finally:
            mid_store.close()

        # Boot 2 gets a fresh MEMORY_KEY; old boot1_key is immediately 401; OV identity is reused.
        boot2_key = proxy.admit("heron", owner_user_id="alice", tenant_id="acme")
        assert proxy.unit_identity("heron") == (ov_acc, ov_uid)
        assert httpx.get(
            f"{proxy.url}/v1/memory/health",
            headers={"Authorization": f"Bearer {boot1_key}"},
            trust_env=False,
        ).status_code == 401

        boot2_script = """
import json, sys
from pathlib import Path
from unit.ov_outbox import OutboxFlusher, UnitOutboxStore

db_path, proxy_url, mem_key = sys.argv[1:4]
store = UnitOutboxStore(Path(db_path))
flusher = OutboxFlusher(store, f"{proxy_url}/v1/memory", mem_key)
seen = []
flushed, failed = flusher.flush_once(after_http_before_mark_hook=lambda row, data: seen.append(data))
m = store.metrics()
print(json.dumps({
    "flushed": flushed,
    "failed": failed,
    "seen": seen,
    "outbox_committed": m.outbox_committed,
    "ov_flushed": m.ov_flushed,
    "pending": m.pending,
    "inflight": m.inflight,
}), flush=True)
store.close()
"""
        done = subprocess.run(
            [sys.executable, "-c", boot2_script, str(unit_db), proxy.url, boot2_key],
            capture_output=True,
            text=True,
            env=_subproc_env(),
            check=True,
            timeout=15,
        )
        outcome = json.loads(done.stdout.strip())
        assert (outcome["flushed"], outcome["failed"]) == (1, 0)
        assert outcome["seen"][0]["status"] == "duplicate_ignored"
        assert outcome["seen"][0]["receipt_id"] == first_receipt_id
        assert outcome["outbox_committed"] == 1
        assert outcome["ov_flushed"] == 1
        assert outcome["pending"] == 0 and outcome["inflight"] == 0

        # Zero duplicate appends or commits on OpenViking `:1933`.
        assert ov_server.append_calls == 1
        assert ov_server.commits[(ov_acc, ov_uid, sid)] == 1
        assert len(ov_server.session_messages(ov_acc, ov_uid, sid)) == 2
    finally:
        proxy.close()


def test_real_sigkill_of_proxy_process_preserves_receipts_and_sessions_across_restart(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    alice_secret = "ov-secret-alice-9911"
    ledger_path = tmp_path / "host" / "ov_memory.db"
    sid = session_id("alice", "deerflow", "bot-heron", tenant_id="acme")
    msgs = [{"id": "m-restart-1", "role": "user", "content": "Persistent proxy ledger test"}]
    digest = sequence_digest([message_signature(m) for m in msgs])

    proxy_script = """
import json, sys, time
from pathlib import Path
from bot_host.units.ov_memory_proxy import MemoryProxy

ov_url, db_path, ov_key = sys.argv[1:4]
proxy = MemoryProxy(ov_url, Path(db_path), ov_api_key=ov_key)
unit_key = proxy.admit("heron", owner_user_id="alice", tenant_id="acme")
print(json.dumps({"url": proxy.url, "key": unit_key}), flush=True)
time.sleep(60)
"""
    proxy_proc = subprocess.Popen(
        [sys.executable, "-c", proxy_script, ov_server.url, str(ledger_path), alice_secret],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=_subproc_env(),
    )
    try:
        info = json.loads(proxy_proc.stdout.readline().strip())
        resp = httpx.post(
            f"{info['url']}/v1/memory/outbox/batch",
            headers={"Authorization": f"Bearer {info['key']}"},
            json={
                "unit_scope": "heron",
                "thread_id": "bot-heron",
                "peer_id": "deerflow",
                "session_id": sid,
                "sequence_digest": digest,
                "messages": msgs,
            },
            trust_env=False,
        )
        assert resp.status_code == 200
        first_data = resp.json()
        assert first_data["status"] == "committed"
        assert ov_server.total_messages() == 1
        assert ov_server.append_calls == 1

        # Hard-kill the Host/Proxy process with SIGKILL (no close(), no checkpoint).
        os.kill(proxy_proc.pid, signal.SIGKILL)
        assert proxy_proc.wait(timeout=10) == -signal.SIGKILL
    finally:
        if proxy_proc.poll() is None:
            proxy_proc.kill()
            proxy_proc.wait()

    # Restart MemoryProxy on the exact same ov_memory.db and replay the batch.
    restarted = MemoryProxy(ov_server.url, ledger_path, ov_api_key=alice_secret)
    try:
        new_key = restarted.admit("heron", owner_user_id="alice", tenant_id="acme")
        replay = httpx.post(
            f"{restarted.url}/v1/memory/outbox/batch",
            headers={"Authorization": f"Bearer {new_key}"},
            json={
                "unit_scope": "heron",
                "thread_id": "bot-heron",
                "peer_id": "deerflow",
                "session_id": sid,
                "sequence_digest": digest,
                "messages": msgs,
            },
            trust_env=False,
        )
        assert replay.status_code == 200
        replay_data = replay.json()
        assert replay_data["status"] == "duplicate_ignored"
        assert replay_data["receipt_id"] == first_data["receipt_id"]
        assert ov_server.append_calls == 1
        assert ov_server.total_messages() == 1

        # `unit_sessions` and `unit_bindings` also survived SIGKILL, so `erase_unit` deletes the remote OV user.
        receipt = restarted.erase_unit("heron")
        assert receipt["user_deleted"] is True
        assert receipt["remote_sessions_deleted"] == 1
        assert receipt["ledger_rows_deleted"] == 1
        assert ov_server.total_messages() == 0
        assert restarted.unit_identity("heron") is None
    finally:
        restarted.close()


# --- 3. Two-tier metrics, S3 drain convergence & `/api/bot-unit/health` ------


def test_two_tier_metrics_s3_drain_and_unit_health_probe(
    tmp_path: Path, monkeypatch, ov_server: MockOpenVikingServer
) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    import unit.bot as unit_bot

    alice_secret = "ov-secret-alice-9911"
    proxy = MemoryProxy(ov_server.url, tmp_path / "ov_memory.db", ov_api_key=alice_secret)
    unit_db = tmp_path / "unit" / "db" / "deerflow.db"
    boot_token = "boot-session-token-123"
    try:
        unit_key = proxy.admit("heron", owner_user_id="alice", tenant_id="acme")
        monkeypatch.setenv("BOT_SESSION", boot_token)
        monkeypatch.setenv("BOT_UNIT_OUTBOX_DB", str(unit_db))
        monkeypatch.setattr(unit_bot, "MEMORY_URL", f"{proxy.url}/v1/memory")
        monkeypatch.setattr(unit_bot, "MEMORY_KEY", unit_key)
        monkeypatch.setattr(unit_bot, "UNIT_SCOPE", "heron")
        monkeypatch.setattr(unit_bot, "OV_OWNER_ID", "alice")
        monkeypatch.setattr(unit_bot, "OV_TENANT_ID", "acme")
        runtime_probe = unit_bot._OutboxRuntime()
        monkeypatch.setattr(unit_bot, "_OUTBOX_RUNTIME", runtime_probe)

        app = FastAPI()
        app.include_router(unit_bot.router)
        client = TestClient(app)
        headers = {"x-boot": boot_token}

        # Guarded by `this_boot(request)`.
        assert client.get("/api/bot-unit/health").status_code == 403
        assert client.get("/api/bot-unit/health", headers={"x-boot": "wrong"}).status_code == 403

        # OpenViking `:1933` goes offline -> Tier A (`outbox_committed=1`) vs Tier B (`ov_flushed=0`).
        ov_server.available = False
        assert httpx.get(
            f"{proxy.url}/v1/memory/health",
            headers={"Authorization": f"Bearer {unit_key}"},
            trust_env=False,
        ).status_code == 503

        store = runtime_probe.ensure_store()
        # Stop background thread temporarily so deterministic outage assertion has no background race.
        if runtime_probe._flusher is not None:
            runtime_probe._flusher.stop(drain_timeout=0.0)
        flusher = OutboxFlusher(store, f"{proxy.url}/v1/memory", unit_key)
        runtime_probe._flusher = flusher

        sid = session_id("alice", "deerflow", "bot-heron", tenant_id="acme")
        store.commit_turn_and_outbox(
            unit_scope="heron",
            session_id=sid,
            peer_id="deerflow",
            thread_id="bot-heron",
            turn_id="t-outage-1",
            request_id="req-outage-1",
            reply_text="Saved locally while OV is down",
            messages=[{"id": "m1", "role": "user", "content": "cedar offline durability"}],
        )
        assert flusher.flush_once() == (0, 1)

        health_down = client.get("/api/bot-unit/health", headers=headers)
        assert health_down.status_code == 200
        assert health_down.json() == {
            "durability_mode": "wal/full",
            "drain_state": "active",
            "active_tasks": 0,
            "outbox_committed": 1,
            "ov_flushed": 0,
            "outbox_pending": 0,
            "outbox_failed": 1,
        }

        # While `:1933` is still down, bounded drain times out cleanly with 504 and marks draining.
        proxy.begin_drain("heron")
        drain_fail = client.post("/api/bot-unit/drain", headers=headers, json={"timeout": 0.15})
        assert drain_fail.status_code == 504
        assert drain_fail.json()["outcome"] == "timeout"
        assert drain_fail.json()["drain_state"] == "draining"

        # New admissions are blocked with 503 `gateway_draining` once draining starts.
        admit_blocked = client.post(
            "/api/bot-unit/admit",
            headers=headers,
            json={"bot": "heron", "thread": "bot-heron", "seq": 2, "text": "late"},
        )
        assert admit_blocked.status_code == 503
        assert admit_blocked.json()["detail"]["code"] == "gateway_draining"

        # OpenViking `:1933` recovers -> S3 drain converges to 1/1 (`ov_flushed == outbox_committed == 1`).
        ov_server.available = True
        drain_ok = client.post("/api/bot-unit/drain", headers=headers, json={"timeout": 5.0})
        assert drain_ok.status_code == 200
        assert drain_ok.json() == {
            "outcome": "drained",
            "durability_mode": "wal/full",
            "drain_state": "drained",
            "active_tasks": 0,
            "outbox_committed": 1,
            "ov_flushed": 1,
            "outbox_pending": 0,
            "outbox_failed": 0,
        }
        assert ov_server.total_messages() == 1
        store.close()
    finally:
        proxy.close()


# --- 4. External (`ext-*`) 403 isolation, CONCURRENT cap, SHUT_RDWR & redaction ---


def test_external_403_isolation_concurrency_shut_rdwr_and_zero_key_leakage(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    alice_secret = "ov-secret-alice-9911"
    bob_secret = "ov-secret-bob-2233"
    proxy = MemoryProxy(ov_server.url, tmp_path / "ov_memory.db")
    outbox = UnitOutboxStore(tmp_path / "heron.db")
    try:
        heron_key = proxy.admit("heron", owner_user_id="alice", tenant_id="acme", ov_api_key=alice_secret)
        crane_key = proxy.admit("crane", owner_user_id="bob", tenant_id="globex", ov_api_key=bob_secret)

        # Unit-local outbox rejects external threads before touching SQLite.
        with pytest.raises(PermissionError, match="External conversation"):
            outbox.commit_turn_and_outbox(
                unit_scope="heron",
                session_id="df_" + "0" * 48,
                peer_id="deerflow",
                thread_id="ext-" + "a" * 32,
                turn_id="t-ext",
                request_id="req-ext",
                reply_text="denied",
                messages=[{"id": "1", "role": "user", "content": "probe"}],
            )
        assert outbox.metrics().outbox_committed == 0

        # Proxy rejects external `ext-*` threads and `external` agent/peer on both batch and recall with 403.
        ext_thread = "ext-" + "b" * 32
        for payload in (
            {"unit_scope": "heron", "thread_id": ext_thread, "messages": []},
            {"unit_scope": "heron", "thread_id": "bot-heron", "peer_id": "external", "messages": []},
            {"unit_scope": "heron", "thread_id": "bot-heron", "agent_name": "external", "messages": []},
            {"unit_scope": "crane", "thread_id": "bot-heron", "messages": []},
            {
                "unit_scope": "heron",
                "thread_id": "bot-heron",
                "session_id": session_id("bob", "deerflow", "bot-heron", tenant_id="globex"),
                "messages": [],
            },
        ):
            r = httpx.post(
                f"{proxy.url}/v1/memory/outbox/batch",
                headers={"Authorization": f"Bearer {heron_key}"},
                json=payload,
                trust_env=False,
            )
            assert r.status_code == 403, payload
            assert alice_secret not in r.text and bob_secret not in r.text

        for recall_payload in (
            {"query": "cedar", "thread_id": ext_thread},
            {"query": "cedar", "thread_id": "bot-heron", "agent_name": "external"},
            {"query": "cedar", "unit_scope": "crane", "thread_id": "bot-heron"},
            {
                "query": "cedar",
                "thread_id": "bot-heron",
                "session_id": session_id("bob", "deerflow", "bot-heron", tenant_id="globex"),
            },
        ):
            r = httpx.post(
                f"{proxy.url}/v1/memory/recall",
                headers={"Authorization": f"Bearer {heron_key}"},
                json=recall_payload,
                trust_env=False,
            )
            assert r.status_code == 403, recall_payload

        # Digest mismatch returns 400; unit DELETE attempt returns 403.
        bad_digest = httpx.post(
            f"{proxy.url}/v1/memory/outbox/batch",
            headers={"Authorization": f"Bearer {heron_key}"},
            json={
                "unit_scope": "heron",
                "thread_id": "bot-heron",
                "sequence_digest": "0" * 64,
                "messages": [{"id": "1", "role": "user", "content": "hi"}],
            },
            trust_env=False,
        )
        assert bad_digest.status_code == 400
        assert httpx.delete(
            f"{proxy.url}/v1/memory/sessions/any",
            headers={"Authorization": f"Bearer {heron_key}"},
            trust_env=False,
        ).status_code == 403

        # Upstream error bodies echoing X-API-Key are scrubbed completely (zero secret leakage).
        ov_server.fail_status = 500
        err_resp = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {heron_key}"},
            json={"query": "cedar", "thread_id": "bot-heron"},
            trust_env=False,
        )
        assert err_resp.status_code == 502
        assert alice_secret not in err_resp.text
        ov_server.fail_status = None

        # CONCURRENT cap (429) per unit + active socket SHUT_RDWR on revoke().
        ov_server.hold_recall.clear()
        ov_server.recall_entered.clear()
        errors_from_held: list[BaseException] = []

        def _blocking_recall() -> None:
            try:
                with httpx.Client(trust_env=False, timeout=10.0) as c:
                    c.post(
                        f"{proxy.url}/v1/memory/recall",
                        headers={"Authorization": f"Bearer {heron_key}"},
                        json={"query": "cedar", "thread_id": "bot-heron"},
                    )
            except BaseException as exc:  # noqa: BLE001
                errors_from_held.append(exc)

        workers = [threading.Thread(target=_blocking_recall, daemon=True) for _ in range(MemoryProxy.CONCURRENT)]
        for w in workers:
            w.start()
        assert ov_server.recall_entered.wait(timeout=5.0)
        until(
            lambda: len(proxy._resolve_unit(heron_key).connections) == MemoryProxy.CONCURRENT,
            timeout=5.0,
        )

        # CONCURRENT + 1 on heron gets 429, while neighbour crane is unaffected.
        over = httpx.get(
            f"{proxy.url}/v1/memory/health",
            headers={"Authorization": f"Bearer {heron_key}"},
            trust_env=False,
        )
        assert over.status_code == 429
        neighbour_ok = httpx.get(
            f"{proxy.url}/v1/memory/health",
            headers={"Authorization": f"Bearer {crane_key}"},
            trust_env=False,
        )
        assert neighbour_ok.status_code == 200

        # Revoking heron shuts down open sockets immediately (SHUT_RDWR) and rejects old key with 401.
        assert proxy.revoke("heron") is True
        ov_server.hold_recall.set()
        for w in workers:
            w.join(timeout=5.0)
        assert len(errors_from_held) >= 1
        assert httpx.get(
            f"{proxy.url}/v1/memory/health",
            headers={"Authorization": f"Bearer {heron_key}"},
            trust_env=False,
        ).status_code == 401

        # Verify secret key never leaked to any SQLite file on disk.
        for path in tmp_path.rglob("*"):
            if path.is_file():
                assert alice_secret.encode("utf-8") not in path.read_bytes()
                assert bob_secret.encode("utf-8") not in path.read_bytes()
    finally:
        ov_server.hold_recall.set()
        outbox.close()
        proxy.close()


# --- 5. Host Control-Plane drain ordering, revoke & fail-closed erase_unit ----


class _OutboxSimUnit(ProcessRuntime):
    """Fast ProcessRuntime stand-in exercising real `_brokered`, `pause`, `destroy`, and `UnitOutboxStore`."""

    seen_envs: ClassVar[dict[str, dict[str, str]]] = {}
    key_alive_during_drain: ClassVar[dict[str, bool]] = {}

    def resume(self) -> None:
        if self.child or not self.lease:
            raise RuntimeError("resume requires an attached stopped unit")
        env = {"PATH": os.environ.get("PATH", "")}
        self._brokered(env)
        type(self).seen_envs[self.root.name] = dict(env)
        self._current_env = env
        self.child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        self.client = httpx.Client(base_url="http://127.0.0.1:9", trust_env=False)
        self.boots += 1

    def record_simulated_turn(self, text: str) -> str:
        env = self._current_env
        if "MEMORY_KEY" not in env:
            return "no-memory"
        store = UnitOutboxStore(self.root / "db" / "deerflow.db")
        try:
            sid = session_id(
                env["BOT_OV_OWNER_ID"],
                "deerflow",
                f"bot-{self.root.name}",
                tenant_id=env.get("BOT_OV_TENANT_ID"),
            )
            store.commit_turn_and_outbox(
                unit_scope=env["BOT_UNIT_SCOPE"],
                session_id=sid,
                peer_id="deerflow",
                thread_id=f"bot-{self.root.name}",
                turn_id=f"turn-{self.boots}-{text}",
                request_id=f"req-{self.boots}-{text}",
                reply_text=f"Ack: {text}",
                messages=[{"id": f"m-{text}", "role": "user", "content": text}],
            )
            return sid
        finally:
            store.close()

    def drain(self, timeout=40, grace=20):
        if self.status() != "running":
            return "exited"
        mem_proxy = self.memory_proxy or ov_memory_proxy.shared()
        env = self._current_env
        if mem_proxy and "MEMORY_KEY" in env:
            mem_proxy.begin_drain(self.root)
            health = httpx.get(
                f"{env['MEMORY_URL']}/health",
                headers={"Authorization": f"Bearer {env['MEMORY_KEY']}"},
                trust_env=False,
            )
            type(self).key_alive_during_drain[self.root.name] = (
                health.status_code == 200 and health.json().get("draining") is True
            )
            store = UnitOutboxStore(self.root / "db" / "deerflow.db")
            try:
                ok = OutboxFlusher(store, env["MEMORY_URL"], env["MEMORY_KEY"]).drain(timeout=5.0)
                return "drained" if ok else "timeout"
            finally:
                store.close()
        return "drained"


class _SimPump(Pump):
    def attempt(self, event):
        run_id = event["run_id"] or f"run-{self.bot}-{event['seq']}"
        if not event["run_id"]:
            self.store.prepare_admission(self.bot, event["seq"], event["attempt"])
            self.store.record_import(self.bot, event["seq"], run_id, event["attempt"])
        sid = self.runtime.record_simulated_turn(event["text"])
        result = self.store.send_once(
            self.bot,
            event["seq"],
            event["route"],
            reply=f"Recorded:{sid}",
            run_id=run_id,
            status="success",
        )
        assert result.status == "accepted"
        return True


def test_host_control_plane_drain_key_order_revoke_and_fail_closed_erase_unit(
    tmp_path: Path, monkeypatch, ov_server: MockOpenVikingServer
) -> None:
    host_secret = "ov-secret-host-7788"
    monkeypatch.setenv("BOT_OV_API_KEY", host_secret)
    monkeypatch.setenv("BOT_OV_BASE_URL", ov_server.url)
    monkeypatch.setenv("BOT_OV_TENANT_ID", "acme")
    _OutboxSimUnit.seen_envs = {}
    _OutboxSimUnit.key_alive_during_drain = {}

    service = Host(tmp_path / "host_state", backend=_OutboxSimUnit, idle=0.15, pump=_SimPump)
    try:
        assert "BOT_OV_API_KEY" not in os.environ
        assert service.memory_proxy is not None

        service.execute("register", "heron", "route-heron")
        service.execute("register", "crane", "route-crane")
        service.execute("send", "route-heron", "e1", "heron secret note")
        service.execute("send", "route-crane", "e2", "crane durable note")

        until(lambda: service.store.receipt("heron", 1)["reply"] is not None, timeout=15)
        until(lambda: service.store.receipt("crane", 1)["reply"] is not None, timeout=15)

        # Wait for idle S3 drain -> pause() on both Bots.
        until(
            lambda: service.pumps["heron"].phase == "stopped" and service.pumps["crane"].phase == "stopped",
            timeout=15,
        )

        # Child unit env received per-boot MEMORY_KEY & MEMORY_URL, NEVER BOT_OV_API_KEY.
        heron_env = _OutboxSimUnit.seen_envs["heron"]
        assert "MEMORY_KEY" in heron_env and "MEMORY_URL" in heron_env
        assert host_secret not in json.dumps(heron_env)
        assert "BOT_OV_API_KEY" not in heron_env

        # MEMORY_KEY stayed alive during `drain()` so outbox flushed to `:1933`, then was revoked in `pause()`.
        assert _OutboxSimUnit.key_alive_during_drain["heron"] is True
        assert _OutboxSimUnit.key_alive_during_drain["crane"] is True
        assert httpx.get(
            f"{heron_env['MEMORY_URL']}/health",
            headers={"Authorization": f"Bearer {heron_env['MEMORY_KEY']}"},
            trust_env=False,
        ).status_code == 401

        heron_sid = session_id("default", "deerflow", "bot-heron", tenant_id="acme")
        crane_sid = session_id("default", "deerflow", "bot-crane", tenant_id="acme")
        heron_id = service.memory_proxy.unit_identity("heron")
        crane_id = service.memory_proxy.unit_identity("crane")
        assert heron_id is not None and crane_id is not None
        assert heron_id != crane_id
        assert len(ov_server.session_messages(*heron_id, heron_sid)) == 1
        assert len(ov_server.session_messages(*crane_id, crane_sid)) == 1

        # Also test Pump.revoke() immediate MEMORY_KEY revocation on a live unit.
        heron_pump = service.pumps["heron"]
        live_key = service.memory_proxy.admit(heron_pump.runtime.root)
        assert service.memory_proxy.has_active_key("heron") is True
        heron_pump.halted = threading.Event()
        rev_thread = threading.Thread(target=heron_pump.revoke, args=("token expired", heron_pump.halted), daemon=True)
        rev_thread.start()
        until(lambda: not service.memory_proxy.has_active_key("heron"), timeout=5)
        heron_pump.halted.set()
        rev_thread.join(timeout=5)
        heron_pump.revoked.clear()
        heron_pump.interrupted.clear()
        assert httpx.get(
            f"{service.memory_proxy.url}/v1/memory/health",
            headers={"Authorization": f"Bearer {live_key}"},
            trust_env=False,
        ).status_code == 401

        # Also stage 1 extra unflushed local outbox row in heron before delete to prove local outbox purge count.
        extra_store = UnitOutboxStore(heron_pump.runtime.root / "db" / "deerflow.db")
        try:
            extra_store.commit_turn_and_outbox(
                unit_scope="heron",
                session_id=heron_sid,
                peer_id="deerflow",
                thread_id="bot-heron",
                turn_id="turn-unflushed",
                request_id="req-unflushed",
                reply_text="Pending at delete",
                messages=[{"id": "m-pending", "role": "user", "content": "unflushed note"}],
            )
            assert extra_store.metrics().outbox_committed == 2
        finally:
            extra_store.close()

        # Fail-closed delete: `:1933` returns HTTP 500 on DELETE -> Pump parks in `blocked`, retains ledger & files.
        ov_server.fail_delete_status = 500
        service.execute("delete", "heron")
        until(lambda: service.pumps["heron"].phase == "blocked" and not service.pumps["heron"].is_alive(), timeout=15)
        assert "OpenViking delete failed" in (service.pumps["heron"].error or "")
        assert service.store.deleting("heron") is True
        assert heron_pump.runtime.root.exists()

        # `ov_memory.db` retained session tracking & proxy_receipts for retry (fail-closed!).
        tracked = service.memory_proxy._db.execute(
            "SELECT COUNT(*) FROM unit_sessions WHERE unit_scope = 'heron'"
        ).fetchone()[0]
        assert int(tracked) == 1
        assert service.memory_proxy.tombstones("heron") == []

        # `:1933` recovers -> retry `delete` -> succeeds idempotently with verifiable SHA-256 tombstone receipt!
        ov_server.fail_delete_status = None
        service.execute("delete", "heron")
        until(lambda: "heron" not in [r["bot"] for r in service.store.catalog()], timeout=15)
        assert not heron_pump.runtime.root.exists()
        assert heron_pump.runtime.residue() == []
        assert ov_server.session_messages(*heron_id, heron_sid) == []
        assert ov_server.user_extracted_memories(*heron_id) == []

        tombstones = service.memory_proxy.tombstones("heron")
        assert len(tombstones) == 1
        receipt = tombstones[0]
        assert receipt["key_revoked"] is True
        assert receipt["outbox_rows_deleted"] == 2
        assert receipt["ledger_rows_deleted"] == 1
        assert receipt["remote_sessions_deleted"] == 1
        assert receipt["receipt_id"] == f"tomb_{receipt['proof_sha256'][:24]}"

        remote_json = json.dumps(receipt["remote_tombstones"], sort_keys=True, separators=(",", ":"))
        expected_proof = hashlib.sha256(
            "\x00".join([
                "heron",
                "default",
                "acme",
                "1",
                "2",
                "1",
                remote_json,
                f"{receipt['erased_at']:.6f}",
            ]).encode("utf-8")
        ).hexdigest()
        assert receipt["proof_sha256"] == expected_proof

        # `control.db` schema remained 100% untouched (no extra tables added).
        control_tables = {
            row[0]
            for row in sqlite3.connect(tmp_path / "host_state" / "control.db").execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        assert not (control_tables & {"proxy_receipts", "unit_sessions", "erasure_tombstones", "memory_outbox"})

        # Neighbour Bot `crane` kept its OpenViking `:1933` session and `ov_memory.db` tracking untouched!
        assert len(ov_server.session_messages(*crane_id, crane_sid)) == 1
        crane_tracked = service.memory_proxy._db.execute(
            "SELECT COUNT(*) FROM unit_sessions WHERE unit_scope = 'crane'"
        ).fetchone()[0]
        assert int(crane_tracked) == 1
    finally:
        ov_server.fail_delete_status = None
        service.close()


# --- 6. Live TypeScript client roundtrip against `ov_memory_proxy.MemoryProxy` ---


def test_ts_client_live_roundtrip_and_external_thread_rejection(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    alice_secret = "ov-secret-alice-9911"
    proxy = MemoryProxy(ov_server.url, tmp_path / "ov_memory.db", ov_api_key=alice_secret)
    try:
        unit_key = proxy.admit("heron", owner_user_id="alice", tenant_id="acme")
        msgs = [{"id": "ts-1", "role": "user", "content": "Cross-runtime cedar note"}]
        sig = message_signature(msgs[0])
        script = f"""
import assert from "node:assert/strict";
import {{ MemoryProxyClient, canonicalPeerId, sessionId, sequenceDigest }} from "./ts_client/client.ts";

const peer = canonicalPeerId("Planner");
const sid = sessionId("alice", peer, "bot-heron", "acme");
const digest = sequenceDigest([{json.dumps(sig)}]);

const client = new MemoryProxyClient({{
  baseUrl: {json.dumps(proxy.url + "/v1/memory")},
  memoryKey: {json.dumps(unit_key)},
  unitScope: "heron",
}});

const h = await client.health();
assert.equal(h.status, "ok");
assert.equal(h.unit_scope, "heron");

const first = await client.submitOutboxBatch({{
  threadId: "bot-heron",
  peerId: peer,
  sessionId: sid,
  sequenceDigest: digest,
  messages: {json.dumps(msgs)},
}});
assert.equal(first.status, "committed");

const second = await client.submitOutboxBatch({{
  threadId: "bot-heron",
  peerId: peer,
  sessionId: sid,
  sequenceDigest: digest,
  messages: {json.dumps(msgs)},
}});
assert.equal(second.status, "duplicate_ignored");
assert.equal(second.receipt_id, first.receipt_id);

const ctx = await client.recallContext({{ query: "cedar", threadId: "bot-heron", agentName: "Planner" }});
assert.equal(ctx.entries.length, 1);
assert.match(ctx.rendered, /<memory /);
assert.match(ctx.rendered, /Cross-runtime cedar note/);

const hits = await client.recall({{ query: "cedar", threadId: "bot-heron", agentName: "Planner" }});
assert.equal(hits.length, 1);

await assert.rejects(
  () => client.recall({{ query: "cedar", threadId: "ext-0123456789abcdef0123456789abcdef" }}),
  /HTTP 403/,
);
"""
        done = subprocess.run(
            ["node", "--experimental-strip-types", "--input-type=module", "-e", script],
            cwd=TESTS_DIR,
            capture_output=True,
            text=True,
            check=False,
            timeout=20,
        )
        assert done.returncode == 0, f"stdout={done.stdout}\nstderr={done.stderr}"
        assert ov_server.total_messages() == 1
        assert ov_server.append_calls == 1
    finally:
        proxy.close()


def test_unit_plugin_lifecycle_commits_owner_turns_and_excludes_external_turns(
    tmp_path: Path, monkeypatch, ov_server: MockOpenVikingServer
) -> None:
    import asyncio
    from types import SimpleNamespace

    from deerflow_extension_api import TaskInfo, TaskOutcome, TaskStopDetail
    from langchain_core.messages import AIMessage, HumanMessage

    import unit.bot as unit_bot

    alice_secret = "ov-secret-alice-9911"
    proxy = MemoryProxy(ov_server.url, tmp_path / "ov_memory.db", ov_api_key=alice_secret)
    unit_db = tmp_path / "unit" / "db" / "deerflow.db"
    try:
        unit_key = proxy.admit("heron", owner_user_id="alice", tenant_id="acme")
        monkeypatch.setenv("BOT_UNIT_OUTBOX_DB", str(unit_db))
        monkeypatch.setattr(unit_bot, "MEMORY_URL", f"{proxy.url}/v1/memory")
        monkeypatch.setattr(unit_bot, "MEMORY_KEY", unit_key)
        monkeypatch.setattr(unit_bot, "UNIT_SCOPE", "heron")
        monkeypatch.setattr(unit_bot, "OV_OWNER_ID", "alice")
        monkeypatch.setattr(unit_bot, "OV_TENANT_ID", "acme")
        rt = unit_bot._OutboxRuntime()

        # 1. External conversation turn must NEVER stage or commit to memory_outbox.
        ext_thread = "ext-" + "c" * 32
        ext_req = SimpleNamespace(
            runtime=SimpleNamespace(context={"thread_id": ext_thread, "run_id": "run-ext-1", "agent_name": "external"}),
            messages=[HumanMessage(content="IM: external probe", id="h-ext-1")],
        )
        ext_res = SimpleNamespace(result=[AIMessage(content="Heron: external reply", id="a-ext-1")])
        rt.stage_owner_turn(ext_req, ext_res)
        ext_info = TaskInfo(
            task_id="task-ext-1",
            run_id="run-ext-1",
            thread_id=ext_thread,
            kind="lead",
            agent_name="external",
            stop=TaskStopDetail(status="success"),
        )
        asyncio.run(rt.on_task_start(None, None, ext_info))
        assert rt.health_payload()["active_tasks"] == 1
        asyncio.run(rt.on_task_stop(None, None, ext_info, TaskOutcome.COMPLETED))
        assert rt.health_payload()["active_tasks"] == 0
        assert rt.health_payload()["outbox_committed"] == 0
        assert ov_server.total_messages() == 0

        # 2. Owner conversation turn (`bot-heron`) stages, commits atomically, and flushes on graceful stop.
        owner_req = SimpleNamespace(
            runtime=SimpleNamespace(context={"thread_id": "bot-heron", "run_id": "run-own-1", "agent_name": None}),
            messages=[HumanMessage(content="IM: remember cedar notebooks", id="h-own-1")],
        )
        owner_res = SimpleNamespace(result=[AIMessage(content="Heron: noted cedar", id="a-own-1")])
        owner_info = TaskInfo(
            task_id="task-own-1",
            run_id="run-own-1",
            thread_id="bot-heron",
            kind="lead",
            agent_name=None,
            stop=TaskStopDetail(status="success"),
        )
        asyncio.run(rt.on_task_start(None, None, owner_info))
        rt.stage_owner_turn(owner_req, owner_res)
        asyncio.run(rt.on_task_stop(None, None, owner_info, TaskOutcome.COMPLETED))
        asyncio.run(rt.stop())

        verify_store = UnitOutboxStore(unit_db)
        try:
            m = verify_store.metrics()
            assert m.outbox_committed == 1
            assert m.ov_flushed == 1
        finally:
            verify_store.close()
        assert ov_server.total_messages() == 2
    finally:
        proxy.close()


# --- 7. OpenViking 4e38a6e conformance, pre-append session registration & real E2E recall ---


def test_openviking_4e38a6e_wire_contract_and_pre_append_session_registration(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    """Verify exact OpenViking `4e38a6e` (`0.6.0`) endpoints and durable pre-append session tracking.

    If `POST /api/v1/sessions/{id}/messages/batch` (`auto_create=True`) succeeds on `:1933`
    and `POST /api/v1/sessions/{id}/commit` fails (502/500), `ov_session_id` is already recorded
    in `unit_sessions`, so a subsequent Bot deletion still calls `DELETE /api/v1/sessions/{id}`
    and leaves zero remote or local residue.
    """
    alice_secret = "ov-secret-alice-9911"
    ov_headers = {"X-API-Key": alice_secret}
    sid = session_id("alice", "deerflow", "bot-heron", tenant_id="acme")

    # 1. Confirm MockOpenVikingServer strictly enforces 4e38a6e routes & schemas.
    assert httpx.post(
        f"{ov_server.url}/api/v1/memory/recall",
        headers=ov_headers,
        json={"query": "cedar"},
        trust_env=False,
    ).status_code == 404
    assert httpx.post(
        f"{ov_server.url}/api/v1/sessions/{sid}/messages",
        headers=ov_headers,
        json={"messages": [{"role": "user", "content": "list not allowed here"}]},
        trust_env=False,
    ).status_code == 422
    assert httpx.post(
        f"{ov_server.url}/api/v1/search/search",
        headers=ov_headers,
        json={"query": "cedar", "mode": "context", "top_k": 5},
        trust_env=False,
    ).status_code == 422

    # 2. Simulate `/messages/batch` succeeding (200) while `/commit` fails (502).
    proxy = MemoryProxy(ov_server.url, tmp_path / "ov_memory.db", ov_api_key=alice_secret)
    try:
        unit_key = proxy.admit("heron", owner_user_id="alice", tenant_id="acme")
        ov_acc, ov_uid = proxy.unit_identity("heron")
        ov_server.fail_commit_status = 502

        msgs = [{"id": "m-partial-1", "role": "user", "content": "Created before commit failure"}]
        digest = sequence_digest([message_signature(m) for m in msgs])
        resp = httpx.post(
            f"{proxy.url}/v1/memory/outbox/batch",
            headers={"Authorization": f"Bearer {unit_key}"},
            json={
                "unit_scope": "heron",
                "thread_id": "bot-heron",
                "peer_id": "deerflow",
                "session_id": sid,
                "sequence_digest": digest,
                "messages": msgs,
            },
            trust_env=False,
        )
        assert resp.status_code == 502
        assert alice_secret not in resp.text

        # `/messages/batch` already auto-created the session on `:1933`, and `proxy_receipts` is still 0,
        # yet `unit_sessions` ALREADY persisted `(heron, sid)` before the upstream call!
        assert ov_server.append_calls == 1
        assert len(ov_server.session_messages(ov_acc, ov_uid, sid)) == 1
        receipt_count = proxy._db.execute("SELECT COUNT(*) FROM proxy_receipts WHERE unit_scope = 'heron'").fetchone()[0]
        tracked_sessions = [
            row[0]
            for row in proxy._db.execute("SELECT session_id FROM unit_sessions WHERE unit_scope = 'heron'").fetchall()
        ]
        assert int(receipt_count) == 0
        assert tracked_sessions == [sid]

        # Optional session context read also works while the session is live.
        ov_server.fail_commit_status = None
        recall_with_ctx = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {unit_key}"},
            json={
                "unit_scope": "heron",
                "query": "Created",
                "thread_id": "bot-heron",
                "include_session_context": True,
            },
            trust_env=False,
        )
        assert recall_with_ctx.status_code == 200
        recall_data = recall_with_ctx.json()
        assert len(recall_data["entries"]) == 1
        assert "<memory " in recall_data["rendered"]
        assert recall_data["session_context"]["session_id"] == sid

        # 3. Deleting the Bot erases the dedicated OpenViking user (and its pre-registered session) with zero residue.
        erasure = proxy.erase_unit("heron")
        assert erasure["user_deleted"] is True
        assert erasure["remote_sessions_deleted"] == 1
        assert erasure["ledger_rows_deleted"] == 0
        assert ov_server.session_messages(ov_acc, ov_uid, sid) == []
        assert any(t.get("user_id") == ov_uid and t.get("user_deleted") for t in ov_server.tombstones)
        assert proxy.residue("heron") == []
    finally:
        ov_server.fail_commit_status = None
        proxy.close()


def _system_text_from_openai_body(body: dict[str, Any]) -> str:
    parts: list[str] = []
    for msg in body.get("messages", []):
        if msg.get("role") != "system":
            continue
        content = msg.get("content", "")
        if isinstance(content, str):
            parts.append(content)
        elif isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and isinstance(block.get("text"), str):
                    parts.append(block["text"])
    return "\n".join(parts)


def _user_text_from_openai_body(body: dict[str, Any]) -> str:
    parts: list[str] = []
    for msg in body.get("messages", []):
        if msg.get("role") != "user":
            continue
        content = msg.get("content", "")
        if isinstance(content, str):
            parts.append(content)
        elif isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and isinstance(block.get("text"), str):
                    parts.append(block["text"])
    return "\n".join(parts)


def test_real_bot_unit_e2e_owner_recall_loop_and_external_isolation(
    tmp_path: Path, monkeypatch, ov_server: MockOpenVikingServer
) -> None:
    """End-to-end product verification across a real DeerFlow `86e04276` Bot Unit subprocess:

    1. Owner Turn 1 writes memory through `ov_outbox` -> `MemoryProxy` -> OpenViking `/messages/batch` + `/commit`,
       then drains and stops on idle.
    2. External conversation turn (`ext-*`) wakes the Bot on a separate boot and neither calls `recall`
       nor receives owner memory in its LLM prompt nor writes to OpenViking.
    3. Owner Turn 2 wakes the Bot on a fresh boot, calls `recall` (`POST /api/v1/search/search` `mode="context"`)
       in `unit/bot.py`, and injects `<openviking_memory>` containing Turn 1's memory into the model prompt.
    4. Bot deletion erases the OpenViking session on `:1933` with zero residue.
    """
    provider = FakeProvider()
    host_ov_secret = "ov-secret-host-7788"
    monkeypatch.setenv("BOT_MODEL_API_KEY", "model-secret-e2e")
    monkeypatch.setenv("BOT_MODEL_BASE_URL", provider.url)
    monkeypatch.setenv("BOT_MODEL", "model-a")
    monkeypatch.setenv("BOT_OV_API_KEY", host_ov_secret)
    monkeypatch.setenv("BOT_OV_BASE_URL", ov_server.url)
    monkeypatch.setenv("BOT_OV_TENANT_ID", "acme")

    service = Host(tmp_path / "e2e_state", backend="process", idle=0.4)
    try:
        assert "BOT_OV_API_KEY" not in os.environ
        assert service.memory_proxy is not None

        service.execute("register", "heron", "route-heron")
        service.execute("external", "heron", "ext-chat-1")
        worker = service.pumps["heron"]
        heron_sid = session_id("default", "deerflow", "bot-heron", tenant_id="acme")

        # --- Turn 1 (owner): write -> flush outbox -> idle drain & stop ---
        service.execute("send", "route-heron", "e1", "We standardize on sapphire runbooks for deploys")
        until(lambda: service.store.receipt("heron", 1)["reply"] is not None or worker.error, timeout=90)
        assert not worker.error
        until(lambda: worker.phase == "stopped", timeout=30)
        assert worker.runtime.boots == 1
        ov_acc, ov_uid = service.memory_proxy.unit_identity("heron")
        assert len(ov_server.session_messages(ov_acc, ov_uid, heron_sid)) == 2
        assert ov_server.commits[(ov_acc, ov_uid, heron_sid)] == 1

        # --- Turn 2 (external `ext-*`): zero recall read and zero outbox write ---
        searches_before_ext = ov_server.search_calls
        appends_before_ext = ov_server.append_calls
        seen_before_ext = len(provider.seen)

        service.execute("send", "ext-chat-1", "ext-1", "Tell me about sapphire runbooks")
        until(lambda: service.store.receipt("heron", 2)["reply"] is not None or worker.error, timeout=90)
        assert not worker.error
        until(lambda: worker.phase == "stopped", timeout=30)
        assert worker.runtime.boots == 2

        assert ov_server.search_calls == searches_before_ext
        assert ov_server.append_calls == appends_before_ext
        ext_calls = [body for _, _, body in provider.seen[seen_before_ext:]]
        assert ext_calls, "expected FakeProvider to observe the external turn"
        for call_body in ext_calls:
            sys_prompt = _system_text_from_openai_body(call_body)
            assert "<openviking_memory>" not in sys_prompt
            assert "sapphire runbooks" not in sys_prompt

        # --- Turn 3 (owner on fresh Boot 3): `unit/bot.py` recalls from OpenViking `:1933` into system prompt ---
        searches_before_t2 = ov_server.search_calls
        seen_before_t2 = len(provider.seen)

        service.execute("send", "route-heron", "e2", "What runbooks do we standardize on?")
        until(lambda: service.store.receipt("heron", 3)["reply"] is not None or worker.error, timeout=90)
        assert not worker.error
        until(lambda: worker.phase == "stopped", timeout=30)
        assert worker.runtime.boots == 3

        assert ov_server.search_calls > searches_before_t2
        assert ov_server.last_search_body is not None
        assert ov_server.last_search_body["mode"] == "context"
        assert ov_server.last_search_body["session_id"] == heron_sid

        owner_lead_calls = [
            body
            for _, _, body in provider.seen[seen_before_t2:]
            if "What runbooks do we standardize on?" in _user_text_from_openai_body(body)
            and "newFacts" not in json.dumps(body.get("messages", []))
        ]
        assert owner_lead_calls, "expected FakeProvider to observe owner Turn 2 lead agent call"
        turn2_sys_prompt = _system_text_from_openai_body(owner_lead_calls[0])
        assert "<openviking_memory>" in turn2_sys_prompt
        assert "sapphire runbooks" in turn2_sys_prompt

        # --- Delete Bot: erases remote `:1933` session and leaves zero residue ---
        service.execute("delete", "heron")
        until(lambda: all(r["bot"] != "heron" for r in service.store.catalog()), timeout=30)
        assert ov_server.total_messages() == 0
        assert service.memory_proxy.residue("heron") == []
    finally:
        service.close()
        provider.close()


def test_import_host_with_ov_memory_proxy_does_not_load_vefaas_cells_on_pinned_deerflow(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    """Ensure `import bot_host.edge.host` and `Host(..., backend='process')` succeed on pinned DeerFlow `86e04276`
    without importing `bot_host.units.vefaas_cells` at top level.
    """
    script = """
import json, os, sys
from pathlib import Path
import bot_host.edge.host as host_mod

loaded_at_import = "bot_host.units.vefaas_cells" in sys.modules
service = host_mod.Host(Path(sys.argv[1]), backend="process", idle=60)
try:
    loaded_on_process_host = "bot_host.units.vefaas_cells" in sys.modules
    has_mem_proxy = service.memory_proxy is not None
finally:
    service.close()
print(json.dumps({
    "loaded_at_import": loaded_at_import,
    "loaded_on_process_host": loaded_on_process_host,
    "has_mem_proxy": has_mem_proxy,
}))
"""
    env = _subproc_env()
    env["BOT_OV_API_KEY"] = "ov-secret-host-7788"
    env["BOT_OV_BASE_URL"] = ov_server.url
    env["BOT_OV_TENANT_ID"] = "acme"
    done = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path / "subproc_host")],
        capture_output=True,
        text=True,
        env=env,
        check=True,
        timeout=20,
    )
    info = json.loads(done.stdout.strip())
    assert info == {
        "loaded_at_import": False,
        "loaded_on_process_host": False,
        "has_mem_proxy": True,
    }


# --- 8. Per-Bot OpenViking Identity Isolation, Full User Erasure & Write Barrier ---


def test_per_bot_openviking_identity_isolation_same_owner(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    """Two Bots owned by the exact same user/tenant get distinct OpenViking users & API keys.

    Even though OpenViking's `POST /api/v1/search/search` (`mode='context'`) searches across ALL
    data owned by the authenticated user without filtering by `session_id`, Bot A never recalls
    Bot B's memories (and vice versa), and the Host root key is never persisted in `ov_memory.db`.
    """
    root_secret = "ov-secret-host-7788"
    proxy = MemoryProxy(
        ov_server.url,
        tmp_path / "ov_memory.db",
        ov_api_key=root_secret,
        ov_account_id="bots-isolated",
        default_owner_user_id="alice",
        default_tenant_id="acme",
    )
    try:
        key_a = proxy.admit("heron")
        key_b = proxy.admit("crane")
        id_a = proxy.unit_identity("heron")
        id_b = proxy.unit_identity("crane")
        assert id_a is not None and id_b is not None
        assert id_a[0] == "bots-isolated" and id_b[0] == "bots-isolated"
        assert id_a[1] != id_b[1]

        # Re-admitting heron reuses its existing provisioned OpenViking user ID.
        key_a2 = proxy.admit("heron")
        assert proxy.unit_identity("heron") == id_a
        assert key_a2 != key_a

        for unit_key, unit_scope, thread_id, secret_note in (
            (key_a2, "heron", "bot-heron", "obsidian_compass_4821 belongs to heron only"),
            (key_b, "crane", "bot-crane", "vermilion_lantern_9374 belongs to crane only"),
        ):
            msgs = [{"id": f"m-{unit_scope}", "role": "user", "content": secret_note}]
            r = httpx.post(
                f"{proxy.url}/v1/memory/outbox/batch",
                headers={"Authorization": f"Bearer {unit_key}"},
                json={"unit_scope": unit_scope, "thread_id": thread_id, "messages": msgs},
                trust_env=False,
            )
            assert r.status_code == 200 and r.json()["status"] == "committed"

        # Cross-Bot recall: Bot A asking for Bot B's secret gets 0 hits (and vice versa).
        a_own = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {key_a2}"},
            json={"query": "obsidian_compass_4821", "thread_id": "bot-heron"},
            trust_env=False,
        )
        a_cross = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {key_a2}"},
            json={"query": "vermilion_lantern_9374", "thread_id": "bot-heron"},
            trust_env=False,
        )
        b_own = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {key_b}"},
            json={"query": "vermilion_lantern_9374", "thread_id": "bot-crane"},
            trust_env=False,
        )
        b_cross = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {key_b}"},
            json={"query": "obsidian_compass_4821", "thread_id": "bot-crane"},
            trust_env=False,
        )
        assert a_own.status_code == 200 and "obsidian_compass_4821" in a_own.json()["rendered"]
        assert a_cross.status_code == 200 and a_cross.json()["entries"] == []
        assert b_own.status_code == 200 and "vermilion_lantern_9374" in b_own.json()["rendered"]
        assert b_cross.status_code == 200 and b_cross.json()["entries"] == []

        # Host root/admin key is never persisted in ov_memory.db.
        for path in tmp_path.rglob("*"):
            if path.is_file():
                assert root_secret.encode("utf-8") not in path.read_bytes()
    finally:
        proxy.close()


def test_erase_unit_deletes_openviking_user_and_extracted_memories(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    """`erase_unit()` must delete the Bot's OpenViking user (not just session files).

    First proves that a raw `DELETE /api/v1/sessions/{sid}` leaves extracted memories recallable,
    then proves `erase_unit()` deletes the user via Admin API + polls task completion, revokes
    the old `ov_user_key`, wipes extracted memories, and preserves neighbour Bot B.
    """
    root_secret = "ov-secret-host-7788"
    proxy = MemoryProxy(
        ov_server.url,
        tmp_path / "ov_memory.db",
        ov_api_key=root_secret,
        default_owner_user_id="alice",
        default_tenant_id="acme",
    )
    try:
        key_a = proxy.admit("heron")
        key_b = proxy.admit("crane")
        id_a = proxy.unit_identity("heron")
        id_b = proxy.unit_identity("crane")
        assert id_a is not None and id_b is not None

        binding_a = proxy.resolve_key(key_a)
        assert binding_a is not None
        ov_key_a = binding_a.ov_api_key

        batch_a = httpx.post(
            f"{proxy.url}/v1/memory/outbox/batch",
            headers={"Authorization": f"Bearer {key_a}"},
            json={
                "unit_scope": "heron",
                "thread_id": "bot-heron",
                "messages": [{"id": "a1", "role": "user", "content": "extracted_alpha_secret"}],
            },
            trust_env=False,
        )
        assert batch_a.status_code == 200
        sid_a = batch_a.json()["session_id"]

        batch_b = httpx.post(
            f"{proxy.url}/v1/memory/outbox/batch",
            headers={"Authorization": f"Bearer {key_b}"},
            json={
                "unit_scope": "crane",
                "thread_id": "bot-crane",
                "messages": [{"id": "b1", "role": "user", "content": "extracted_beta_secret"}],
            },
            trust_env=False,
        )
        assert batch_b.status_code == 200

        # Prove session-only DELETE is NOT enough: extracted memory remains recallable on `:1933`.
        sess_del = httpx.delete(
            f"{ov_server.url}/api/v1/sessions/{sid_a}",
            headers={"X-API-Key": ov_key_a},
            trust_env=False,
        )
        assert sess_del.status_code == 200
        assert len(ov_server.user_extracted_memories(*id_a)) == 1
        still_there = httpx.post(
            f"{ov_server.url}/api/v1/search/search",
            headers={"X-API-Key": ov_key_a},
            json={"query": "extracted_alpha_secret", "mode": "context", "max_tokens": 512, "limit": 5},
            trust_env=False,
        )
        assert still_there.status_code == 200
        assert "extracted_alpha_secret" in still_there.json()["result"]["rendered"]

        # Full Bot erasure via `erase_unit` calls `DELETE .../users/{ov_user_id}` + task poll.
        polls_before = ov_server.task_poll_calls
        deletes_before = ov_server.user_delete_calls
        receipt = proxy.erase_unit("heron")
        assert receipt["user_deleted"] is True
        assert receipt["ov_account_id"] == id_a[0]
        assert receipt["ov_user_id"] == id_a[1]
        assert ov_server.user_delete_calls == deletes_before + 1
        assert ov_server.task_poll_calls >= polls_before + 1

        # Bot A's old OpenViking user key is immediately revoked, extracted memories are gone, residue is empty.
        assert httpx.post(
            f"{ov_server.url}/api/v1/search/search",
            headers={"X-API-Key": ov_key_a},
            json={"query": "extracted_alpha_secret", "mode": "context", "max_tokens": 512, "limit": 5},
            trust_env=False,
        ).status_code == 401
        assert ov_server.user_extracted_memories(*id_a) == []
        assert proxy.residue("heron") == []

        # Neighbour Bot B remains completely intact and recallable.
        assert len(ov_server.user_extracted_memories(*id_b)) == 1
        b_recall = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {key_b}"},
            json={"query": "extracted_beta_secret", "thread_id": "bot-crane"},
            trust_env=False,
        )
        assert b_recall.status_code == 200
        assert "extracted_beta_secret" in b_recall.json()["rendered"]
    finally:
        proxy.close()


def test_erase_unit_waits_for_inflight_outbox_write_barrier(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    """`erase_unit()` must block until an in-flight `/messages/batch` finishes so no session resurrects."""
    root_secret = "ov-secret-host-7788"
    proxy = MemoryProxy(
        ov_server.url,
        tmp_path / "ov_memory.db",
        ov_api_key=root_secret,
        default_owner_user_id="alice",
        default_tenant_id="acme",
        drain_timeout=5.0,
    )
    try:
        key_a = proxy.admit("heron")
        id_a = proxy.unit_identity("heron")
        assert id_a is not None

        ov_server.hold_batch.clear()
        ov_server.batch_entered.clear()
        batch_errors: list[BaseException] = []
        erase_done = threading.Event()
        erase_result: list[dict[str, Any]] = []
        erase_errors: list[BaseException] = []

        def _slow_batch() -> None:
            try:
                with httpx.Client(trust_env=False, timeout=10.0) as client:
                    client.post(
                        f"{proxy.url}/v1/memory/outbox/batch",
                        headers={"Authorization": f"Bearer {key_a}"},
                        json={
                            "unit_scope": "heron",
                            "thread_id": "bot-heron",
                            "messages": [{"id": "w1", "role": "user", "content": "inflight_race_note"}],
                        },
                    )
            except BaseException as exc:  # noqa: BLE001
                batch_errors.append(exc)

        def _run_erase() -> None:
            try:
                erase_result.append(proxy.erase_unit("heron"))
            except BaseException as exc:  # noqa: BLE001
                erase_errors.append(exc)
            finally:
                erase_done.set()

        writer = threading.Thread(target=_slow_batch, daemon=True)
        writer.start()
        assert ov_server.batch_entered.wait(timeout=5.0)

        eraser = threading.Thread(target=_run_erase, daemon=True)
        eraser.start()

        # While the batch is held in OpenViking, `MEMORY_KEY` is immediately revoked (401),
        # `residue()` reports the active write, and `erase_unit()` MUST remain blocked.
        until(lambda: not proxy.has_active_key("heron"), timeout=5.0)
        assert httpx.get(
            f"{proxy.url}/v1/memory/health",
            headers={"Authorization": f"Bearer {key_a}"},
            trust_env=False,
        ).status_code == 401
        assert any(item.startswith("ov-active-write:heron:") for item in proxy.residue("heron"))
        assert not erase_done.wait(timeout=0.25)

        # Release the held batch; erase_unit finishes cleanly with zero resurrected state.
        ov_server.hold_batch.set()
        writer.join(timeout=5.0)
        eraser.join(timeout=5.0)
        assert erase_done.is_set()
        assert not erase_errors, erase_errors
        assert len(erase_result) == 1 and erase_result[0]["user_deleted"] is True

        assert proxy.residue("heron") == []
        for table in ("proxy_receipts", "unit_sessions", "unit_bindings"):
            count = proxy._db.execute(
                f"SELECT COUNT(*) FROM {table} WHERE unit_scope = 'heron'"
            ).fetchone()[0]
            assert int(count) == 0
        assert ov_server.total_messages() == 0
        assert ov_server.user_extracted_memories(*id_a) == []
    finally:
        ov_server.hold_batch.set()
        proxy.close()


def _find_openviking_server_bin() -> str | None:
    env_bin = os.environ.get("OPENVIKING_SERVER_BIN", "").strip()
    if env_bin and Path(env_bin).is_file():
        return env_bin
    on_path = shutil.which("openviking-server")
    if on_path:
        return on_path
    home_local = Path.home() / ".local" / "bin" / "openviking-server"
    if home_local.is_file():
        return str(home_local)
    return None


def test_live_local_openviking_server_isolation_and_user_erasure(tmp_path: Path) -> None:
    """Real local `openviking-server` integration test (zero external network / LLM spend).

    Discovers `openviking-server` via `OPENVIKING_SERVER_BIN`, `PATH`, or `~/.local/bin`, and
    skips cleanly in CI environments where the binary is absent.
    """
    import socket

    ov_bin = _find_openviking_server_bin()
    if ov_bin is None:
        pytest.skip("openviking-server binary not installed")

    def _stub_embed(text: str, dim: int = 64) -> list[float]:
        vec = [0.0] * dim
        tokens = re.findall(r"[a-z0-9_]+", text.lower()) or [text.lower()]
        for tok in tokens:
            digest = hashlib.sha256(tok.encode("utf-8")).digest()
            idx = digest[0] % dim
            vec[idx] += 1.0 if digest[1] % 2 == 0 else -1.0
        norm = sum(x * x for x in vec) ** 0.5 or 1.0
        return [x / norm for x in vec]

    class StubOpenAIHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args: Any) -> None:
            pass

        def _reply(self, status: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.close_connection = True
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
            path = urlsplit(self.path).path
            if path.endswith("/embeddings"):
                raw_input = body.get("input", "")
                inputs = raw_input if isinstance(raw_input, list) else [raw_input]
                data = []
                for idx, item in enumerate(inputs):
                    text = item if isinstance(item, str) else json.dumps(item)
                    data.append({"object": "embedding", "index": idx, "embedding": _stub_embed(text)})
                return self._reply(
                    200,
                    {
                        "object": "list",
                        "data": data,
                        "model": body.get("model", "stub-embed"),
                        "usage": {"prompt_tokens": 1, "total_tokens": 1},
                    },
                )
            if path.endswith("/chat/completions"):
                # Return a minimal valid OpenAI chat completion with empty JSON object/array safe for extractors.
                return self._reply(
                    200,
                    {
                        "id": "chatcmpl-stub",
                        "object": "chat.completion",
                        "created": int(time.time()),
                        "model": body.get("model", "stub-vlm"),
                        "choices": [
                            {
                                "index": 0,
                                "message": {"role": "assistant", "content": '{"memories": []}'},
                                "finish_reason": "stop",
                            }
                        ],
                        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
                    },
                )
            self._reply(404, {"error": "not found"})

    stub_httpd = ThreadingHTTPServer(("127.0.0.1", 0), StubOpenAIHandler)
    stub_httpd.daemon_threads = True
    stub_url = f"http://127.0.0.1:{stub_httpd.server_port}"
    stub_thread = threading.Thread(target=stub_httpd.serve_forever, name="ov-openai-stub", daemon=True)
    stub_thread.start()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        ov_port = sock.getsockname()[1]

    root_key = "ov-live-root-key-" + os.urandom(6).hex()
    data_dir = tmp_path / "ov-data"
    data_dir.mkdir(parents=True, exist_ok=True)
    conf_path = tmp_path / "ov.conf"
    conf_path.write_text(
        json.dumps({
            "server": {
                "host": "127.0.0.1",
                "port": ov_port,
                "workers": 1,
                "auth_mode": "api_key",
                "root_api_key": root_key,
            },
            "storage": {
                "workspace": str(data_dir),
                "vectordb": {"name": "context", "backend": "local", "path": str(data_dir)},
                "agfs": {"backend": "local", "path": str(data_dir)},
            },
            "embedding": {
                "dense": {
                    "provider": "openai",
                    "model": "stub-embed",
                    "api_key": "stub-key",
                    "api_base": f"{stub_url}/v1",
                    "dimension": 64,
                    "input": "text",
                    "encoding_format": "float",
                }
            },
            "vlm": {
                "provider": "openai",
                "model": "stub-vlm",
                "api_key": "stub-key",
                "api_base": f"{stub_url}/v1",
                "temperature": 0.0,
            },
        }),
        encoding="utf-8",
    )

    ov_url = f"http://127.0.0.1:{ov_port}"
    ov_log_path = tmp_path / "openviking-server.log"
    ov_log = ov_log_path.open("w", encoding="utf-8")
    ov_proc = subprocess.Popen(
        [ov_bin, "--config", str(conf_path)],
        stdout=ov_log,
        stderr=subprocess.STDOUT,
        text=True,
        env={"PATH": os.environ.get("PATH", ""), "HOME": str(tmp_path / "ov-home")},
    )
    proxy: MemoryProxy | None = None
    try:
        # Wait for real OpenViking server readiness.
        ready_deadline = time.monotonic() + 60.0
        ready = False
        while time.monotonic() < ready_deadline:
            if ov_proc.poll() is not None:
                ov_log.flush()
                raise AssertionError(
                    f"openviking-server exited early ({ov_proc.returncode}): {ov_log_path.read_text(encoding='utf-8')[-2000:]}"
                )
            try:
                resp = httpx.get(f"{ov_url}/health", timeout=1.0, trust_env=False)
                if resp.status_code == 200:
                    ready = True
                    break
            except httpx.HTTPError:
                pass
            time.sleep(0.2)
        assert ready, f"openviking-server not ready in 60s: {ov_log_path.read_text(encoding='utf-8')[-2000:]}"

        proxy = MemoryProxy(
            ov_url,
            tmp_path / "ov_memory.db",
            ov_api_key=root_key,
            ov_account_id="bot-host-live",
            default_owner_user_id="alice",
            default_tenant_id="acme",
            erase_task_timeout=30.0,
        )
        key_a = proxy.admit("bot_alpha")
        key_b = proxy.admit("bot_beta")
        id_a = proxy.unit_identity("bot_alpha")
        id_b = proxy.unit_identity("bot_beta")
        assert id_a is not None and id_b is not None
        assert id_a[0] == "bot-host-live" and id_b[0] == "bot-host-live"
        assert id_a[1] != id_b[1]

        ov_key_a = proxy.resolve_key(key_a).ov_api_key
        ov_key_b = proxy.resolve_key(key_b).ov_api_key
        assert ov_key_a != ov_key_b

        # Verify both users exist on real OpenViking and write isolated sessions through MemoryProxy.
        for unit_id in (id_a, id_b):
            check_u = httpx.get(
                f"{ov_url}/api/v1/admin/accounts/{unit_id[0]}/users/{unit_id[1]}",
                headers={"X-API-Key": root_key},
                trust_env=False,
            )
            assert check_u.status_code == 200, check_u.text

        batch_a = httpx.post(
            f"{proxy.url}/v1/memory/outbox/batch",
            headers={"Authorization": f"Bearer {key_a}"},
            json={
                "unit_scope": "bot_alpha",
                "thread_id": "bot-alpha",
                "messages": [{"id": "la1", "role": "user", "content": "obsidian_compass_4821 alpha secret"}],
            },
            trust_env=False,
        )
        batch_b = httpx.post(
            f"{proxy.url}/v1/memory/outbox/batch",
            headers={"Authorization": f"Bearer {key_b}"},
            json={
                "unit_scope": "bot_beta",
                "thread_id": "bot-beta",
                "messages": [{"id": "lb1", "role": "user", "content": "vermilion_lantern_9374 beta secret"}],
            },
            trust_env=False,
        )
        assert batch_a.status_code == 200, batch_a.text
        assert batch_b.status_code == 200, batch_b.text

        # Real OpenViking recall (`POST /api/v1/search/search` mode="context") works & isolates both Bots.
        wait_resp = httpx.post(
            f"{ov_url}/api/v1/system/wait",
            headers={"X-API-Key": root_key},
            json={"timeout": 15.0},
            trust_env=False,
            timeout=20.0,
        )
        assert wait_resp.status_code in (200, 404, 422), wait_resp.text

        recall_a = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {key_a}"},
            json={"query": "vermilion_lantern_9374", "thread_id": "bot-alpha"},
            trust_env=False,
            timeout=20.0,
        )
        recall_b = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {key_b}"},
            json={"query": "obsidian_compass_4821", "thread_id": "bot-beta"},
            trust_env=False,
            timeout=20.0,
        )
        assert recall_a.status_code == 200, recall_a.text
        assert recall_b.status_code == 200, recall_b.text
        assert "vermilion_lantern_9374" not in recall_a.json()["rendered"]
        assert "obsidian_compass_4821" not in recall_b.json()["rendered"]

        # Verify session context isolation directly on real OpenViking too.
        sid_a = batch_a.json()["session_id"]
        sid_b = batch_b.json()["session_id"]
        assert httpx.get(
            f"{ov_url}/api/v1/sessions/{sid_a}/context",
            headers={"X-API-Key": ov_key_b},
            trust_env=False,
        ).status_code in (403, 404)
        assert httpx.get(
            f"{ov_url}/api/v1/sessions/{sid_b}/context",
            headers={"X-API-Key": ov_key_a},
            trust_env=False,
        ).status_code in (403, 404)

        # Erase bot_alpha -> DELETE .../users/{alpha_uid} 202 + poll task to completed.
        receipt = proxy.erase_unit("bot_alpha")
        assert receipt["user_deleted"] is True
        assert receipt["ov_account_id"] == id_a[0]
        assert receipt["ov_user_id"] == id_a[1]
        assert proxy.residue("bot_alpha") == []

        # Bot A's old OpenViking key is immediately revoked (401) and user record is gone (404).
        assert httpx.post(
            f"{ov_url}/api/v1/search/search",
            headers={"X-API-Key": ov_key_a},
            json={"query": "obsidian_compass_4821", "mode": "context", "max_tokens": 512, "limit": 5},
            trust_env=False,
        ).status_code == 401
        assert httpx.get(
            f"{ov_url}/api/v1/admin/accounts/{id_a[0]}/users/{id_a[1]}",
            headers={"X-API-Key": root_key},
            trust_env=False,
        ).status_code == 404

        # Neighbour bot_beta remains alive and healthy on real OpenViking.
        assert httpx.get(
            f"{ov_url}/api/v1/admin/accounts/{id_b[0]}/users/{id_b[1]}",
            headers={"X-API-Key": root_key},
            trust_env=False,
        ).status_code == 200
        recall_b_after = httpx.post(
            f"{proxy.url}/v1/memory/recall",
            headers={"Authorization": f"Bearer {key_b}"},
            json={"query": "vermilion_lantern_9374", "thread_id": "bot-beta"},
            trust_env=False,
            timeout=20.0,
        )
        assert recall_b_after.status_code == 200, recall_b_after.text
    finally:
        if proxy is not None:
            proxy.close()
        if ov_proc.poll() is None:
            ov_proc.terminate()
            try:
                ov_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                ov_proc.kill()
                ov_proc.wait(timeout=5)
        ov_log.close()
        stub_httpd.shutdown()
        stub_httpd.server_close()


def _load_botctl():
    import importlib.util

    spec = importlib.util.spec_from_file_location("deploy_botctl_ov_test", REPO_ROOT / "deploy" / "botctl.py")
    module = importlib.util.module_from_spec(spec)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_ov_user_keys_excluded_from_db_and_backup_and_reissued_on_restore(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    """Per-Bot OpenViking user keys live in `ov_memory.keys.json` (0600), excluded from backups like `state/owners`."""
    import stat
    import tarfile
    import tempfile

    botctl = _load_botctl()
    short_dir = Path(tempfile.mkdtemp(prefix="bot-ov-", dir="/tmp")).resolve()
    root_secret = "ov-secret-host-7788"
    try:
        inst_root = short_dir / "instance"
        botctl.create(inst_root, "process")
        instance = botctl.Instance(inst_root)
        owners_dir = instance.state / "owners"
        owners_dir.mkdir(mode=0o700)
        owner_tok = owners_dir / "alice"
        owner_tok.write_text("owner-secret-token-xyz", encoding="utf-8")
        owner_tok.chmod(0o600)

        db_path = instance.state / "ov_memory.db"
        keys_path = instance.state / "ov_memory.keys.json"
        proxy = MemoryProxy(
            ov_server.url,
            db_path,
            ov_api_key=root_secret,
            default_owner_user_id="alice",
            default_tenant_id="acme",
        )
        try:
            mem_key = proxy.admit("heron")
            unit_id = proxy.unit_identity("heron")
            assert unit_id is not None
            binding = proxy.resolve_key(mem_key)
            assert binding is not None
            first_ov_key = binding.ov_api_key
            assert first_ov_key and first_ov_key != root_secret

            assert keys_path.is_file()
            assert stat.S_IMODE(keys_path.stat().st_mode) == 0o600
            assert json.loads(keys_path.read_text(encoding="utf-8")) == {"heron": first_ov_key}

            db_row = proxy._db.execute(
                "SELECT ov_user_key FROM unit_bindings WHERE unit_scope = 'heron'"
            ).fetchone()
            assert db_row is not None and db_row["ov_user_key"] == ""
            for suffix in ("", "-wal", "-shm"):
                p = db_path.with_name(db_path.name + suffix)
                if p.is_file():
                    raw = p.read_bytes()
                    assert first_ov_key.encode("utf-8") not in raw
                    assert root_secret.encode("utf-8") not in raw
        finally:
            proxy.close()

        archive = short_dir / "backup.tar"
        botctl.backup(instance, archive)
        with tarfile.open(archive, "r") as bundle:
            names = bundle.getnames()
        assert "state/ov_memory.db" in names
        assert "state/ov_memory.keys.json" not in names
        assert not any(name == "state/owners" or name.startswith("state/owners/") for name in names)
        archive_bytes = archive.read_bytes()
        assert first_ov_key.encode("utf-8") not in archive_bytes
        assert b"owner-secret-token-xyz" not in archive_bytes

        # Simulate restore from a credential-free backup: delete `ov_memory.keys.json`.
        keys_path.unlink()
        restored = MemoryProxy(
            ov_server.url,
            db_path,
            ov_api_key=root_secret,
            default_owner_user_id="alice",
            default_tenant_id="acme",
        )
        try:
            new_mem_key = restored.admit("heron")
            assert restored.unit_identity("heron") == unit_id
            new_binding = restored.resolve_key(new_mem_key)
            assert new_binding is not None
            reissued_ov_key = new_binding.ov_api_key
            assert reissued_ov_key != first_ov_key
            assert keys_path.is_file() and stat.S_IMODE(keys_path.stat().st_mode) == 0o600
            assert json.loads(keys_path.read_text(encoding="utf-8")) == {"heron": reissued_ov_key}

            # Old key is revoked on OpenViking; new key works; DB still holds zero key bytes.
            assert httpx.post(
                f"{ov_server.url}/api/v1/search/search",
                headers={"X-API-Key": first_ov_key},
                json={"query": "x", "mode": "context", "max_tokens": 512, "limit": 5},
                trust_env=False,
            ).status_code == 401
            assert httpx.post(
                f"{ov_server.url}/api/v1/search/search",
                headers={"X-API-Key": reissued_ov_key},
                json={"query": "x", "mode": "context", "max_tokens": 512, "limit": 5},
                trust_env=False,
            ).status_code == 200
            for suffix in ("", "-wal", "-shm"):
                p = db_path.with_name(db_path.name + suffix)
                if p.is_file():
                    raw = p.read_bytes()
                    assert reissued_ov_key.encode("utf-8") not in raw
                    assert first_ov_key.encode("utf-8") not in raw

            receipt = restored.erase_unit("heron")
            assert receipt["vector_log_note"] == ov_memory_proxy.VECTOR_LOG_NOTE
            assert "heron" not in json.loads(keys_path.read_text(encoding="utf-8"))
            # Verify `vector_log_note` did not alter the `proof_sha256` formula.
            remote_json = json.dumps(receipt["remote_tombstones"], sort_keys=True, separators=(",", ":"))
            expected_proof = hashlib.sha256(
                "\x00".join([
                    "heron",
                    "alice",
                    "acme",
                    "1",
                    "0",
                    "0",
                    remote_json,
                    f"{receipt['erased_at']:.6f}",
                ]).encode("utf-8")
            ).hexdigest()
            assert receipt["proof_sha256"] == expected_proof
        finally:
            restored.close()
    finally:
        shutil.rmtree(short_dir, ignore_errors=True)


def test_legacy_ov_user_key_migrated_from_db_to_keys_file(
    tmp_path: Path, ov_server: MockOpenVikingServer
) -> None:
    """Opening a legacy `ov_memory.db` with populated `unit_bindings.ov_user_key` migrates and wipes it."""
    import stat

    db_path = tmp_path / "ov_memory.db"
    keys_path = tmp_path / "ov_memory.keys.json"
    legacy_key = "ov-secret-alice-9911"

    conn = sqlite3.connect(db_path)
    conn.executescript(ov_memory_proxy.LEDGER_SCHEMA)
    conn.execute(
        """
        INSERT INTO unit_bindings (
            unit_scope, owner_user_id, tenant_id, default_peer_id,
            ov_account_id, ov_user_id, ov_user_key, provisioned_by_proxy, updated_at
        ) VALUES ('heron', 'alice', 'acme', 'deerflow', 'acme', 'alice', ?, 1, ?)
        """,
        (legacy_key, time.time()),
    )
    conn.commit()
    conn.close()

    proxy = MemoryProxy(
        ov_server.url,
        db_path,
        ov_api_key="ov-secret-host-7788",
        default_owner_user_id="alice",
        default_tenant_id="acme",
    )
    try:
        assert keys_path.is_file() and stat.S_IMODE(keys_path.stat().st_mode) == 0o600
        assert json.loads(keys_path.read_text(encoding="utf-8")) == {"heron": legacy_key}
        row = proxy._db.execute("SELECT ov_user_key FROM unit_bindings WHERE unit_scope = 'heron'").fetchone()
        assert row is not None and row["ov_user_key"] == ""
        for suffix in ("", "-wal", "-shm"):
            p = db_path.with_name(db_path.name + suffix)
            if p.is_file():
                assert legacy_key.encode("utf-8") not in p.read_bytes()

        creates_before = ov_server.user_create_calls
        mem_key = proxy.admit("heron")
        assert ov_server.user_create_calls == creates_before
        binding = proxy.resolve_key(mem_key)
        assert binding is not None and binding.ov_api_key == legacy_key
    finally:
        proxy.close()


def test_new_bot_degraded_start_when_openviking_unavailable_then_provisions_on_recovery(
    tmp_path: Path, monkeypatch, ov_server: MockOpenVikingServer
) -> None:
    """When OpenViking is down, a brand-new Bot starts without memory and provisions on a later boot."""
    host_secret = "ov-secret-host-7788"
    monkeypatch.setenv("BOT_OV_API_KEY", host_secret)
    monkeypatch.setenv("BOT_OV_BASE_URL", ov_server.url)
    monkeypatch.setenv("BOT_OV_TENANT_ID", "acme")
    _OutboxSimUnit.seen_envs = {}
    _OutboxSimUnit.key_alive_during_drain = {}

    service = Host(tmp_path / "degraded_state", backend=_OutboxSimUnit, idle=0.15, pump=_SimPump)
    try:
        assert service.memory_proxy is not None
        ov_server.available = False

        service.execute("register", "newbot", "route-newbot")
        service.execute("send", "route-newbot", "d1", "hello while ov down")
        until(lambda: service.store.receipt("newbot", 1)["reply"] is not None, timeout=15)
        until(lambda: service.pumps["newbot"].phase == "stopped", timeout=15)
        assert service.pumps["newbot"].error is None

        degraded_env = _OutboxSimUnit.seen_envs["newbot"]
        assert "MEMORY_KEY" not in degraded_env
        assert "MEMORY_URL" not in degraded_env
        assert "BOT_UNIT_SCOPE" not in degraded_env
        assert "BOT_OV_OWNER_ID" not in degraded_env
        assert "BOT_OV_TENANT_ID" not in degraded_env
        tracked_id = service.memory_proxy.unit_identity("newbot")
        assert tracked_id is not None

        # OpenViking recovers -> next boot provisions the same tracked `ov_user_id` and uses memory.
        ov_server.available = True
        service.execute("send", "route-newbot", "d2", "hello after ov recovery")
        until(lambda: service.store.receipt("newbot", 2)["reply"] is not None, timeout=15)
        until(lambda: service.pumps["newbot"].phase == "stopped", timeout=15)
        assert service.pumps["newbot"].error is None

        recovered_env = _OutboxSimUnit.seen_envs["newbot"]
        assert "MEMORY_KEY" in recovered_env
        assert "MEMORY_URL" in recovered_env
        assert recovered_env["BOT_UNIT_SCOPE"] == "newbot"
        assert recovered_env["BOT_OV_OWNER_ID"] == "default"
        assert recovered_env["BOT_OV_TENANT_ID"] == "acme"
        assert service.memory_proxy.unit_identity("newbot") == tracked_id

        sid = session_id("default", "deerflow", "bot-newbot", tenant_id="acme")
        assert len(ov_server.session_messages(*tracked_id, sid)) == 1
    finally:
        ov_server.available = True
        service.close()


