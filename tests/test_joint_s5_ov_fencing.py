"""Adversarial joint E2E audit suite across Cloud S5 (`vefaas_cells.py`) and OpenViking Memory Proxy (`ov_memory_proxy.py`).

Verifies cross-seam fencing, S3 drain barrier ordering, 4-key revocation (`WRITE_KEY`, `CELL_KEY`,
`MEMORY_KEY`, `MODEL_KEY`), partial-failure `Pump.delete()` idempotency, `.lock` writer-lease retention,
privilege boundaries, and zero secret leakage across both Host HTTP brokers.
"""

from __future__ import annotations

import hashlib
import http.server
import json
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from deerflow.utils.provider_credentials import REDACTION_MARKER
from test_ov_memory_proxy import MockOpenVikingServer
from test_vefaas_cells import FakeVeFaaSServer, make_offline_broker, prepare_unit_thread

from bot_host.edge import host as host_mod
from bot_host.edge import pump as pump_mod
from bot_host.ledger.control import Control
from bot_host.units import model_proxy, ov_memory_proxy, vefaas_cells
from bot_host.units import runtime as runtime_mod
from bot_host.units import sentinel as sentinel_mod
from bot_host.units.ov_memory_proxy import MemoryProxy
from bot_host.units.ov_session_id import message_signature, sequence_digest, session_id
from drills.fake_provider import FakeProvider
from drills.fixtures import until
from unit.ov_outbox import OutboxFlusher, UnitOutboxStore


@pytest.fixture(autouse=True)
def reset_all_shared_brokers(monkeypatch: pytest.MonkeyPatch):
    for env_name in (
        'BOT_OV_API_KEY',
        'BOT_OV_BASE_URL',
        'BOT_OV_TENANT_ID',
        'BOT_OV_OWNER_USER_ID',
        'BOT_OV_DEFAULT_PEER_ID',
        'BOT_MODEL_API_KEY',
        'BOT_MODEL_BASE_URL',
        'BOT_MODEL',
        'BOT_VEFAAS_ADMIN_KEY',
        'BOT_VEFAAS_QUARANTINE_PATH',
        'BOT_VEFAAS_LIFECYCLE',
    ):
        monkeypatch.delenv(env_name, raising=False)
    vefaas_cells.reset_shared()
    monkeypatch.setattr(ov_memory_proxy, '_shared', None)
    monkeypatch.setattr(model_proxy, '_shared', None)
    yield
    vefaas_cells.reset_shared()
    if ov_memory_proxy._shared is not None:
        ov_memory_proxy._shared.close()
        monkeypatch.setattr(ov_memory_proxy, '_shared', None)
    if model_proxy._shared is not None:
        model_proxy._shared.close()
        monkeypatch.setattr(model_proxy, '_shared', None)


def _verify_tombstone_proof(receipt: dict[str, Any]) -> None:
    remote_json = json.dumps(receipt['remote_tombstones'], sort_keys=True, separators=(',', ':'))
    expected = hashlib.sha256(
        '\x00'.join([
            str(receipt['unit_scope']),
            str(receipt['owner_user_id']),
            str(receipt['tenant_id'] or ''),
            str(int(bool(receipt['key_revoked']))),
            str(receipt['outbox_rows_deleted']),
            str(receipt['ledger_rows_deleted']),
            remote_json,
            f"{receipt['erased_at']:.6f}",
        ]).encode('utf-8')
    ).hexdigest()
    assert receipt['proof_sha256'] == expected
    assert receipt['receipt_id'] == f'tomb_{expected[:24]}'


# ---------------------------------------------------------------------------
# 1. Timestamped S3 Drain + Pause Ordering Across All 4 Keys, Mirror & Outbox
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('lifecycle_mode', ['thread', 'request'])
def test_joint_s3_drain_and_pause_timestamped_four_key_and_fence_order(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    lifecycle_mode: str,
) -> None:
    ov_secret = 'ov-joint-secret-key-9001'
    model_secret = 'model-joint-secret-key-9002'
    ov_server = MockOpenVikingServer({'ov-joint-secret-key-9001': ('acme', 'default')})
    llm_provider = FakeProvider()
    vefaas_server = FakeVeFaaSServer()

    trace: list[tuple[int, str]] = []
    trace_lock = threading.Lock()

    def record(step: str) -> None:
        with trace_lock:
            trace.append((time.monotonic_ns(), step))

    orig_vefaas_handler = vefaas_server.handler

    def traced_vefaas_handler(request: httpx.Request) -> httpx.Response:
        action = request.url.params.get('Action', '')
        if action == 'KillSandbox':
            record('KillSandbox')
        resp = orig_vefaas_handler(request)
        if action == 'DescribeSandbox' and resp.status_code == 404:
            record('DescribeSandbox_absent')
        return resp

    monkeypatch.setattr(vefaas_server, 'handler', traced_vefaas_handler)

    vefaas_overrides: dict[str, Any] = {
        'lifecycle': lifecycle_mode,
        'sync_workspace_on_release': True,
        'tos_mount': {'enabled': False, 'bucket': 'unused'},
    }
    s5_broker, _, created_aio = make_offline_broker(
        monkeypatch,
        tmp_path / 's5-state',
        server=vefaas_server,
        vefaas_overrides=vefaas_overrides,
    )
    vefaas_cells.use_shared(s5_broker)

    mem_proxy = MemoryProxy(
        ov_server.url,
        tmp_path / 'host-state' / 'ov_memory.db',
        ov_api_key=ov_secret,
        default_owner_user_id='default',
        default_tenant_id='acme',
    )
    monkeypatch.setattr(ov_memory_proxy, '_shared', mem_proxy)

    llm_proxy = model_proxy.ModelProxy(llm_provider.url, 'model-a', model_secret)
    monkeypatch.setattr(model_proxy, '_shared', llm_proxy)

    store = Control(tmp_path / 'host-state')
    sentinel = sentinel_mod.Sentinel(store)

    orig_sync_ws = s5_broker.provider._sync_workspace_to_host

    def traced_sync_ws(sandbox: Any, *, thread_id: str, user_id: str) -> None:
        orig_sync_ws(sandbox, thread_id=thread_id, user_id=user_id)
        record('workspace_mirror')

    monkeypatch.setattr(s5_broker.provider, '_sync_workspace_to_host', traced_sync_ws)

    # Instrument all 4 key revocations.
    orig_sentinel_revoke = sentinel.revoke

    def traced_sentinel_revoke(root: Path) -> None:
        if any(u.root == root for u in sentinel.units.values()):
            record('revoke_WRITE_KEY')
        orig_sentinel_revoke(root)

    monkeypatch.setattr(sentinel, 'revoke', traced_sentinel_revoke)

    orig_cell_revoke = s5_broker.revoke_key_for_scope

    def traced_cell_revoke(u_scope: str, *, close_sockets: bool = False) -> None:
        if any(u.unit_scope == u_scope for u in s5_broker.units.values()):
            record('revoke_CELL_KEY')
        orig_cell_revoke(u_scope, close_sockets=close_sockets)

    monkeypatch.setattr(s5_broker, 'revoke_key_for_scope', traced_cell_revoke)

    orig_mem_revoke = mem_proxy.revoke

    def traced_mem_revoke(unit_arg: Path | str) -> bool:
        was_active = mem_proxy.has_active_key(unit_arg)
        res = orig_mem_revoke(unit_arg)
        if was_active:
            record('revoke_MEMORY_KEY')
        return res

    monkeypatch.setattr(mem_proxy, 'revoke', traced_mem_revoke)

    orig_model_revoke = llm_proxy.revoke

    def traced_model_revoke(root: Path) -> None:
        if any(u.root == root for u in llm_proxy.units.values()):
            record('revoke_MODEL_KEY')
        orig_model_revoke(root)

    monkeypatch.setattr(llm_proxy, 'revoke', traced_model_revoke)

    store.register('heron', 'chat')
    heron_root = (tmp_path / 'host-state' / 'units' / 'heron').resolve()
    user_data = prepare_unit_thread(heron_root, 'owner', 'bot-heron')
    unit = runtime_mod.VeFaaSCellRuntime(heron_root)
    unit.sentinel = sentinel
    unit.memory_proxy = mem_proxy
    unit.provision()
    unit.attach_volume()

    env: dict[str, str] = {}
    unit._brokered(env)
    assert {'WRITE_KEY', 'CELL_KEY', 'MEMORY_KEY', 'MODEL_KEY'} <= set(env)

    # Seed 1 committed pending outbox row inside unit's real `wal/full` SQLite DB.
    heron_sid = session_id('default', 'deerflow', 'bot-heron', tenant_id='acme')
    unit_outbox = UnitOutboxStore(heron_root / 'db' / 'deerflow.db')
    unit_outbox.commit_turn_and_outbox(
        unit_scope='heron',
        session_id=heron_sid,
        peer_id='deerflow',
        thread_id='bot-heron',
        turn_id='turn-drain-1',
        request_id='req-drain-1',
        reply_text='Saved workspace and memory',
        messages=[
            {'id': 'u1', 'role': 'user', 'content': 'remember cedar architecture'},
            {'id': 'a1', 'role': 'assistant', 'content': 'Saved workspace and memory'},
        ],
    )
    unit_outbox.close()

    unit_api = httpx.Client(base_url=s5_broker.url, headers={'X-API-Key': env['CELL_KEY']}, trust_env=False)
    created = unit_api.post(
        '/api/sandboxes',
        json={'sandbox_id': 'turn1', 'user_id': 'owner', 'thread_id': 'bot-heron'},
    )
    assert created.status_code == 200
    scoped_id = created.json()['scoped_sandbox_id']
    created_aio[-1].remote_workspace['/mnt/user-data/workspace/result.txt'] = f'synced-{lifecycle_mode}'.encode()
    created_aio[-1].remote_outputs['/mnt/user-data/outputs/summary.md'] = b'# Done\n'

    boot_session = 'boot-token-joint-drain'
    key_states_at_outbox_flush: dict[str, Any] = {}

    class JointUnitGateway(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            pass

        def _send(self, code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload).encode('utf-8')
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            if self.path == '/api/lifecycle/drain':
                record('begin_drain')
                return self._send(200, {'status': 'draining'})
            if self.path == '/api/lifecycle/wait-drained':
                record('active_tool_finish')
                if lifecycle_mode == 'thread':
                    # In warm-pool thread mode, tool completion releases sandbox to warm pool (mirroring workspace+outputs)
                    # while keeping remote cell alive until broker.revoke_and_drain kills it.
                    s5_broker.provider.release(scoped_id)
                return self._send(200, {'outcome': 'drained'})
            if self.path == '/api/bot-unit/drain':
                assert self.headers.get('x-boot') == boot_session
                # At outbox-flush time, WRITE_KEY & CELL_KEY MUST already be 401, remote sandbox MUST be absent,
                # .lock MUST still be held, and MEMORY_KEY MUST still be 200!
                w_code = httpx.post(
                    env['WRITE_URL'],
                    headers={'Authorization': f"Bearer {env['WRITE_KEY']}"},
                    json={'resource': 'tracker/x', 'content': 'late'},
                    trust_env=False,
                ).status_code
                c_code = httpx.get(
                    f'{s5_broker.url}/api/sandboxes',
                    headers={'X-API-Key': env['CELL_KEY']},
                    trust_env=False,
                ).status_code
                m_health = httpx.get(
                    f"{env['MEMORY_URL']}/health",
                    headers={'Authorization': f"Bearer {env['MEMORY_KEY']}"},
                    trust_env=False,
                )
                lock_held = False
                try:
                    runtime_mod.exclusive(heron_root.with_suffix('.lock')).close()
                except BlockingIOError:
                    lock_held = True

                key_states_at_outbox_flush.update(
                    write_status=w_code,
                    cell_status=c_code,
                    memory_status=m_health.status_code,
                    memory_draining=m_health.json().get('draining'),
                    remote_sandboxes=dict(vefaas_server.sandboxes),
                    lock_held=lock_held,
                )
                ob = UnitOutboxStore(heron_root / 'db' / 'deerflow.db')
                try:
                    ok = OutboxFlusher(ob, env['MEMORY_URL'], env['MEMORY_KEY']).drain(timeout=5.0)
                    record('memory_outbox_flush_1933')
                    return self._send(200 if ok else 504, {'outcome': 'drained' if ok else 'timeout'})
                finally:
                    ob.close()
            self._send(404, {'detail': 'not found'})

    gw = http.server.ThreadingHTTPServer(('127.0.0.1', 0), JointUnitGateway)
    gw.daemon_threads = True
    threading.Thread(target=gw.serve_forever, daemon=True).start()

    try:
        unit.child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])
        unit.client = httpx.Client(base_url=f'http://127.0.0.1:{gw.server_port}', trust_env=False)
        unit.headers = {'x-boot': boot_session}
        unit.control = {}

        orig_stop = unit._stop

        def traced_stop() -> None:
            orig_stop()
            assert unit.child is not None
            unit.child.wait(timeout=10)
            record('unit_process_exit')

        monkeypatch.setattr(unit, '_stop', traced_stop)

        raw_lease = unit.lease
        assert raw_lease is not None

        class TracedLease:
            def close(self) -> None:
                record('release_lock_lease')
                raw_lease.close()

        unit.lease = TracedLease()  # type: ignore[assignment]

        trace.clear()
        assert unit.drain() == 'drained'
        assert unit.lease is not None
        unit.pause()
        assert unit.lease is None

        # Verify state captured right inside `_drain_outbox` flush barrier.
        assert key_states_at_outbox_flush == {
            'write_status': 401,
            'cell_status': 401,
            'memory_status': 200,
            'memory_draining': True,
            'remote_sandboxes': {},
            'lock_held': True,
        }

        # Verify mirrored files landed on host and `:1933` received exact 1 batch (`ov_flushed == outbox_committed == 1`).
        assert (user_data / 'workspace/result.txt').read_bytes() == f'synced-{lifecycle_mode}'.encode()
        assert (user_data / 'outputs/summary.md').read_bytes() == b'# Done\n'
        heron_id = mem_proxy.unit_identity('heron')
        assert heron_id is not None
        assert len(ov_server.session_messages(*heron_id, heron_sid)) == 2
        assert ov_server.append_calls == 1
        check_ob = UnitOutboxStore(heron_root / 'db' / 'deerflow.db')
        try:
            m = check_ob.metrics()
            assert m.outbox_committed == 1 and m.ov_flushed == 1
        finally:
            check_ob.close()

        # Verify all 4 keys are 401 after `pause()` and `.lock` is free.
        assert httpx.post(
            env['WRITE_URL'],
            headers={'Authorization': f"Bearer {env['WRITE_KEY']}"},
            json={'resource': 'tracker/x', 'content': 'x'},
            trust_env=False,
        ).status_code == 401
        assert unit_api.get('/api/sandboxes').status_code == 401
        assert httpx.get(
            f"{env['MEMORY_URL']}/health",
            headers={'Authorization': f"Bearer {env['MEMORY_KEY']}"},
            trust_env=False,
        ).status_code == 401
        assert httpx.post(
            f'http://127.0.0.1:{llm_proxy.port}/v1/chat/completions',
            headers={'Authorization': f"Bearer {env['MODEL_KEY']}"},
            json={'model': 'model-a', 'messages': []},
            trust_env=False,
        ).status_code == 401
        probe_lock = runtime_mod.exclusive(heron_root.with_suffix('.lock'))
        probe_lock.close()

        # Verify monotonic timestamp & sequence ordering across all seams.
        timestamps = [ts for ts, _ in trace]
        assert timestamps == sorted(timestamps)
        names = [name for _, name in trace]

        def idx(event_name: str) -> int:
            return names.index(event_name)

        assert idx('begin_drain') < idx('revoke_WRITE_KEY') < idx('active_tool_finish')
        if lifecycle_mode == 'thread':
            assert (
                idx('active_tool_finish')
                < idx('workspace_mirror')
                < idx('revoke_CELL_KEY')
                < idx('KillSandbox')
                < idx('DescribeSandbox_absent')
            )
        else:
            assert (
                idx('active_tool_finish')
                < idx('revoke_CELL_KEY')
                < idx('workspace_mirror')
                < idx('KillSandbox')
                < idx('DescribeSandbox_absent')
            )
        assert idx('DescribeSandbox_absent') < idx('memory_outbox_flush_1933') < idx('unit_process_exit')
        assert idx('unit_process_exit') < idx('revoke_MEMORY_KEY') < idx('release_lock_lease')
        assert idx('unit_process_exit') < idx('revoke_MODEL_KEY') < idx('release_lock_lease')
    finally:
        unit_api.close()
        gw.shutdown()
        gw.server_close()
        sentinel.close()
        store.close()
        llm_proxy.close()
        llm_provider.close()
        mem_proxy.close()
        ov_server.close()


# ---------------------------------------------------------------------------
# 2. Owner Revocation (`Pump.revoke`) + Fenced Stop `.lock` Retention
# ---------------------------------------------------------------------------


def test_owner_revoke_cuts_three_keys_with_shut_rdwr_and_holds_lease_on_kill_timeout(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    ov_secret = 'ov-revoke-secret-7001'
    ov_server = MockOpenVikingServer({'ov-revoke-secret-7001': ('acme', 'alice')})
    vefaas_server = FakeVeFaaSServer()
    s5_broker, _, _ = make_offline_broker(monkeypatch, tmp_path / 's5-state', server=vefaas_server)
    vefaas_cells.use_shared(s5_broker)

    mem_proxy = MemoryProxy(
        ov_server.url,
        tmp_path / 'host-state' / 'ov_memory.db',
        ov_api_key=ov_secret,
        default_owner_user_id='alice',
        default_tenant_id='acme',
    )
    monkeypatch.setattr(ov_memory_proxy, '_shared', mem_proxy)

    store = Control(tmp_path / 'host-state')
    sentinel = sentinel_mod.Sentinel(store)
    try:
        store.register('heron', 'chat')
        heron_root = (tmp_path / 'host-state' / 'units' / 'heron').resolve()
        prepare_unit_thread(heron_root, 'owner', 'bot-heron')

        unit = runtime_mod.VeFaaSCellRuntime(heron_root)
        unit.sentinel = sentinel
        unit.memory_proxy = mem_proxy
        unit.owner_account = 'alice'
        unit.provision()
        unit.attach_volume()

        env: dict[str, str] = {}
        unit._brokered(env)
        unit.child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])
        unit.client = httpx.Client()

        cell_api = httpx.Client(base_url=s5_broker.url, headers={'X-API-Key': env['CELL_KEY']}, trust_env=False)
        sb = cell_api.post(
            '/api/sandboxes',
            json={'sandbox_id': 'live1', 'user_id': 'owner', 'thread_id': 'bot-heron'},
        ).json()

        # Hold an open recall request on MemoryProxy so we can observe immediate `socket.SHUT_RDWR` on `Pump.revoke()`.
        ov_server.hold_recall.clear()
        ov_server.recall_entered.clear()
        held_errors: list[BaseException] = []

        def held_recall() -> None:
            try:
                with httpx.Client(trust_env=False, timeout=10.0) as client:
                    client.post(
                        f"{env['MEMORY_URL']}/recall",
                        headers={'Authorization': f"Bearer {env['MEMORY_KEY']}"},
                        json={'query': 'cedar', 'thread_id': 'bot-heron'},
                    )
            except BaseException as exc:  # noqa: BLE001
                held_errors.append(exc)

        recall_thread = threading.Thread(target=held_recall, daemon=True)
        recall_thread.start()
        assert ov_server.recall_entered.wait(timeout=5.0)
        until(lambda: len(mem_proxy._resolve_unit(env['MEMORY_KEY']).connections) == 1, timeout=5.0)

        # Make remote KillSandbox time out when `Pump.hold()` later attempts to confirm stop.
        vefaas_server.kill_error = (504, 'GatewayTimeout', 'KillSandbox timed out after owner revoke')

        pump = pump_mod.Pump(store, 'heron', unit, idle=10)
        pump.halted = threading.Event()
        rev_thread = threading.Thread(target=pump.revoke, args=('owner token revoked', pump.halted), daemon=True)
        rev_thread.start()

        # All 3 runtime write/cell/memory keys MUST be 401 immediately even before `hold()` finishes!
        until(
            lambda: (
                httpx.get(
                    f"{env['MEMORY_URL']}/health",
                    headers={'Authorization': f"Bearer {env['MEMORY_KEY']}"},
                    trust_env=False,
                ).status_code
                == 401
                and cell_api.get('/api/sandboxes').status_code == 401
            ),
            timeout=5.0,
        )
        assert httpx.post(
            env['WRITE_URL'],
            headers={'Authorization': f"Bearer {env['WRITE_KEY']}"},
            json={'resource': 'tracker/x', 'content': 'x'},
            trust_env=False,
        ).status_code == 401

        ov_server.hold_recall.set()
        recall_thread.join(timeout=5.0)
        assert len(held_errors) == 1  # Active socket cut via `SHUT_RDWR`

        # Now Pump runs `hold()` -> `stop_unit()` -> `pause()`: child was killed, `KillSandbox` times out -> fenced!
        assert pump.hold() is False
        pump.end_watch()
        rev_thread.join(timeout=5.0)

        assert pump.phase == 'blocked'
        assert pump.stop_token is not None
        assert unit.lease is not None
        with pytest.raises(BlockingIOError):
            runtime_mod.exclusive(heron_root.with_suffix('.lock'))

        # Re-waking or acquiring a replacement sandbox is blocked by `.lock` AND persisted `409 writer_fenced`.
        second_unit = runtime_mod.VeFaaSCellRuntime(heron_root)
        with pytest.raises(BlockingIOError):
            second_unit.attach_volume()

        probe_key = s5_broker.admit(heron_root, owner_id='owner')
        probe_api = httpx.Client(base_url=s5_broker.url, headers={'X-API-Key': probe_key}, trust_env=False)
        fenced_resp = probe_api.post(
            '/api/sandboxes',
            json={'sandbox_id': 'live1', 'user_id': 'owner', 'thread_id': 'bot-heron'},
        )
        assert fenced_resp.status_code == 409
        assert fenced_resp.json()['detail'] == 'writer_fenced'

        # Clear fence via admin recovery -> `finish_idle_stop()` confirms stop and releases `.lock`.
        vefaas_server.kill_error = None
        admin_api = httpx.Client(base_url=s5_broker.url, headers={'X-API-Key': s5_broker.admin_key}, trust_env=False)
        rec = admin_api.delete('/api/sandboxes/live1/recovery', params={'pod_uid': sb['container_id']})
        assert rec.status_code == 200 and rec.json()['cleared'] is True

        assert pump.finish_idle_stop() is True
        assert pump.phase == 'stopped'
        assert unit.lease is None
        free_lock = runtime_mod.exclusive(heron_root.with_suffix('.lock'))
        free_lock.close()
    finally:
        ov_server.hold_recall.set()
        sentinel.close()
        store.close()
        mem_proxy.close()
        ov_server.close()


# ---------------------------------------------------------------------------
# 3. Partial-Failure Delete Matrix (a) & (b) Across Real `Host` Control Plane
# ---------------------------------------------------------------------------


def _seed_bot_s5_and_ov_state(
    service: host_mod.Host,
    s5_broker: vefaas_cells.Broker,
    vefaas_server: FakeVeFaaSServer,
    bot: str,
    *,
    extra_session_thread: str | None = None,
) -> dict[str, Any]:
    worker = service.pumps[bot]
    unit_root = worker.runtime.root
    worker.runtime.provision()
    prepare_unit_thread(unit_root, 'owner', f'bot-{bot}')

    cell_key = s5_broker.admit(unit_root, owner_id='owner')
    cell_api = httpx.Client(base_url=s5_broker.url, headers={'X-API-Key': cell_key}, trust_env=False)
    sb = cell_api.post(
        '/api/sandboxes',
        json={'sandbox_id': 'main', 'user_id': 'owner', 'thread_id': f'bot-{bot}'},
    ).json()

    u_scope = vefaas_cells.scope(unit_root)
    snap_id = f'snap-{bot}-1'
    vefaas_server.snapshots[snap_id] = {
        'SnapshotId': snap_id,
        'SandboxId': sb['container_id'],
        'FunctionId': 'fn-bots-s5',
        'Status': 'Ready',
        'CreatedAt': '2026-12-30T10:00:00Z',
        'Metadata': {
            'deer_flow_provider': 'vefaas_sandbox',
            'deer_flow_sandbox_id': sb['scoped_sandbox_id'],
            vefaas_cells.META_KEY_UNIT_SCOPE: u_scope,
        },
    }

    assert service.memory_proxy is not None
    mem_key = service.memory_proxy.admit(unit_root, owner_user_id='default', tenant_id='acme')
    outbox = UnitOutboxStore(unit_root / 'db' / 'deerflow.db')
    try:
        sid_1 = session_id('default', 'deerflow', f'bot-{bot}', tenant_id='acme')
        outbox.commit_turn_and_outbox(
            unit_scope=bot,
            session_id=sid_1,
            peer_id='deerflow',
            thread_id=f'bot-{bot}',
            turn_id=f'{bot}-t1',
            request_id=f'{bot}-r1',
            reply_text=f'{bot} flushed memory',
            messages=[{'id': f'{bot}-m1', 'role': 'user', 'content': f'{bot} primary note'}],
        )
        session_ids = [sid_1]
        if extra_session_thread is not None:
            sid_2 = session_id('default', 'deerflow', extra_session_thread, tenant_id='acme')
            outbox.commit_turn_and_outbox(
                unit_scope=bot,
                session_id=sid_2,
                peer_id='deerflow',
                thread_id=extra_session_thread,
                turn_id=f'{bot}-t2',
                request_id=f'{bot}-r2',
                reply_text=f'{bot} second session memory',
                messages=[{'id': f'{bot}-m2', 'role': 'user', 'content': f'{bot} secondary note'}],
            )
            session_ids.append(sid_2)

        flushed, failed = OutboxFlusher(outbox, f'{service.memory_proxy.url}/v1/memory', mem_key).flush_once()
        assert (flushed, failed) == (len(session_ids), 0)

        # Also commit 1 unflushed local outbox row to prove `erase_unit` purges pending rows on final delete.
        outbox.commit_turn_and_outbox(
            unit_scope=bot,
            session_id=sid_1,
            peer_id='deerflow',
            thread_id=f'bot-{bot}',
            turn_id=f'{bot}-t-pending',
            request_id=f'{bot}-r-pending',
            reply_text=f'{bot} pending local note',
            messages=[{'id': f'{bot}-m-pending', 'role': 'user', 'content': f'{bot} unflushed'}],
        )
        expected_outbox_rows = len(session_ids) + 1
        assert outbox.metrics().outbox_committed == expected_outbox_rows
    finally:
        outbox.close()

    return {
        'unit_root': unit_root,
        'unit_scope': u_scope,
        'cell_key': cell_key,
        'cell_api': cell_api,
        'mem_key': mem_key,
        'sandbox': sb,
        'snapshot_id': snap_id,
        'session_ids': session_ids,
        'expected_outbox_rows': expected_outbox_rows,
    }


def test_partial_failure_delete_matrix_a_s5_succeeds_ov_502_blocks_then_idempotent_retry(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Case (a): S5 unit teardown succeeds, then `:1933` DELETE fails 502 (even partway across 2 sessions where
    session 1 already deleted and later returns 404 on retry) -> Bot stays `blocked` with `deleting=1`, local
    `memory_outbox` and `ov_memory.db` intact -> retry succeeds idempotently without re-failing on deleted S5 unit.
    """
    ov_secret = 'ov-matrix-a-secret-8111'
    ov_server = MockOpenVikingServer({'ov-matrix-a-secret-8111': ('acme', 'default')})
    vefaas_server = FakeVeFaaSServer()
    purged_prefixes: list[str | None] = []

    s5_broker, _, _ = make_offline_broker(
        monkeypatch,
        tmp_path / 's5-state',
        server=vefaas_server,
        vefaas_overrides={'tos_mount': {'enabled': True, 'bucket': 'bots-s5-bucket', 'prefix': 'units'}},
        purge_storage=lambda prefix: purged_prefixes.append(prefix),
    )
    vefaas_cells.use_shared(s5_broker)

    monkeypatch.setenv('BOT_OV_API_KEY', ov_secret)
    monkeypatch.setenv('BOT_OV_BASE_URL', ov_server.url)
    monkeypatch.setenv('BOT_OV_TENANT_ID', 'acme')

    service = host_mod.Host(tmp_path / 'host-state', backend='vefaas_cells', idle=60)
    try:
        service.execute('register', 'heron', 'route-heron')
        service.execute('register', 'crane', 'route-crane')

        heron = _seed_bot_s5_and_ov_state(
            service,
            s5_broker,
            vefaas_server,
            'heron',
            extra_session_thread='bot-heron-topic-2',
        )
        crane = _seed_bot_s5_and_ov_state(service, s5_broker, vefaas_server, 'crane')
        heron_ov_id = service.memory_proxy.unit_identity('heron')
        crane_ov_id = service.memory_proxy.unit_identity('crane')
        assert heron_ov_id is not None and crane_ov_id is not None
        assert heron_ov_id != crane_ov_id

        # Intercept `:1933` DELETE so `DELETE /api/v1/admin/accounts/{acc}/users/{uid}` fails 502 on Attempt 1,
        # and succeeds (`202` + async task poll) on Attempt 2.
        heron_del_path = f'/api/v1/admin/accounts/{heron_ov_id[0]}/users/{heron_ov_id[1]}'
        attempt_counter = {'delete_calls': 0, 'fail_user_delete': True}
        orig_do_delete = ov_server._httpd.RequestHandlerClass.do_DELETE

        def scripted_do_delete(handler_self: Any) -> None:
            path = urlsplit(handler_self.path).path
            if path == heron_del_path:
                attempt_counter['delete_calls'] += 1
                if attempt_counter['fail_user_delete']:
                    return handler_self._reply(502, {'error': f'upstream gateway bad ({ov_secret})'})
            return orig_do_delete(handler_self)

        monkeypatch.setattr(ov_server._httpd.RequestHandlerClass, 'do_DELETE', scripted_do_delete)

        # Attempt 1: S5 teardown succeeds, OV `:1933` fails 502 on user delete -> blocked!
        service.execute('delete', 'heron')
        until(
            lambda: not service.pumps['heron'].is_alive() and service.pumps['heron'].phase == 'blocked',
            timeout=10.0,
        )
        blocked_pump = service.pumps['heron']
        assert 'OpenViking delete failed' in (blocked_pump.error or '')
        assert 'HTTP 502' in (blocked_pump.error or '')
        assert ov_secret not in (blocked_pump.error or '')
        assert service.store.deleting('heron') is True
        assert any(r['bot'] == 'heron' for r in service.store.catalog())

        # Both unit keys were revoked immediately, S5 sandbox & snapshot are already gone,
        # while local `memory_outbox` DB and `ov_memory.db` ledger remain intact for retry!
        assert heron['cell_api'].get('/api/sandboxes').status_code == 401
        assert httpx.get(
            f'{service.memory_proxy.url}/v1/memory/health',
            headers={'Authorization': f"Bearer {heron['mem_key']}"},
            trust_env=False,
        ).status_code == 401
        assert heron['sandbox']['container_id'] not in vefaas_server.sandboxes
        assert heron['snapshot_id'] not in vefaas_server.snapshots
        assert purged_prefixes == [
            f"s3://bots-s5-bucket/units/{heron['sandbox']['scoped_sandbox_id']}/",
            f"s3://bots-s5-bucket/units/{heron['unit_scope']}/",
        ]
        assert heron['unit_root'].exists()
        assert service.memory_proxy.tombstones('heron') == []
        res_items = blocked_pump.runtime.residue()
        assert any(item.startswith('ov-session:heron:') for item in res_items)
        assert f'ov-user:heron:{heron_ov_id[1]}' in res_items

        # Attempt 2: `:1933` recovers (`202` + async task poll).
        attempt_counter['fail_user_delete'] = False
        service.execute('delete', 'heron')
        until(lambda: all(r['bot'] != 'heron' for r in service.store.catalog()), timeout=10.0)
        deleted_runtime = service.pumps['heron'].runtime
        service.tick()

        assert not heron['unit_root'].exists()
        assert deleted_runtime.lease is None
        assert deleted_runtime.residue() == []
        assert deleted_runtime.last_s5_delete_receipt is not None
        assert deleted_runtime.last_s5_delete_receipt['storage_purged'] is True

        tombstones = service.memory_proxy.tombstones('heron')
        assert len(tombstones) == 1
        receipt = tombstones[0]
        _verify_tombstone_proof(receipt)
        assert receipt['key_revoked'] is True
        assert receipt['outbox_rows_deleted'] == heron['expected_outbox_rows']  # 3 rows (2 flushed + 1 pending)
        assert receipt['ledger_rows_deleted'] == 2
        assert receipt['remote_sessions_deleted'] == 1
        assert receipt['remote_tombstones'][0]['user_deleted'] is True
        for sid in heron['session_ids']:
            assert ov_server.session_messages(*heron_ov_id, sid) == []
        assert ov_server.user_extracted_memories(*heron_ov_id) == []

        # Neighbour `crane` kept its sandbox, snapshot, keys, and OpenViking `:1933` memory untouched!
        assert crane['sandbox']['container_id'] in vefaas_server.sandboxes
        assert crane['snapshot_id'] in vefaas_server.snapshots
        assert crane['cell_api'].get('/api/sandboxes/main/presence').json()['exists'] is True
        assert len(ov_server.session_messages(*crane_ov_id, crane['session_ids'][0])) == 1
    finally:
        service.close()
        ov_server.close()


def test_partial_failure_delete_matrix_b_s5_409_writer_fenced_preserves_ov_until_recovery_and_retry(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Case (b): S5 raises `409 writer_fenced` (`KillSandbox` timeout) during Bot delete -> revokes all unit keys
    immediately, keeps `.lock` and quarantine fence active, does NOT prematurely erase `:1933` sessions ->
    recovery clears fence -> retry produces both S5 receipt and verifiable OV `proof_sha256` tombstone with
    `residue() == []`, while neighbour Bot `crane` stays completely untouched.
    """
    ov_secret = 'ov-matrix-b-secret-8222'
    ov_server = MockOpenVikingServer({'ov-matrix-b-secret-8222': ('acme', 'default')})
    vefaas_server = FakeVeFaaSServer()
    purged_prefixes: list[str | None] = []

    s5_broker, _, _ = make_offline_broker(
        monkeypatch,
        tmp_path / 's5-state',
        server=vefaas_server,
        vefaas_overrides={'tos_mount': {'enabled': True, 'bucket': 'bots-s5-bucket', 'prefix': 'units'}},
        purge_storage=lambda prefix: purged_prefixes.append(prefix),
    )
    vefaas_cells.use_shared(s5_broker)

    monkeypatch.setenv('BOT_OV_API_KEY', ov_secret)
    monkeypatch.setenv('BOT_OV_BASE_URL', ov_server.url)
    monkeypatch.setenv('BOT_OV_TENANT_ID', 'acme')

    service = host_mod.Host(tmp_path / 'host-state', backend='vefaas_cells', idle=60)
    try:
        service.execute('register', 'heron', 'route-heron')
        service.execute('register', 'crane', 'route-crane')

        heron = _seed_bot_s5_and_ov_state(service, s5_broker, vefaas_server, 'heron')
        crane = _seed_bot_s5_and_ov_state(service, s5_broker, vefaas_server, 'crane')
        heron_sid = heron['session_ids'][0]
        crane_sid = crane['session_ids'][0]
        heron_ov_id = service.memory_proxy.unit_identity('heron')
        crane_ov_id = service.memory_proxy.unit_identity('crane')
        assert heron_ov_id is not None and crane_ov_id is not None
        assert heron_ov_id != crane_ov_id

        # Attempt 1: `KillSandbox` times out -> S5 `VeFaaSWriterFencedError` blocks deletion before OV `erase_unit`!
        vefaas_server.kill_error = (504, 'GatewayTimeout', 'KillSandbox timed out during delete')
        service.execute('delete', 'heron')
        until(
            lambda: not service.pumps['heron'].is_alive() and service.pumps['heron'].phase == 'blocked',
            timeout=10.0,
        )

        fenced_pump = service.pumps['heron']
        assert fenced_pump.phase == 'blocked'
        assert service.store.deleting('heron') is True
        assert any(r['bot'] == 'heron' for r in service.store.catalog())

        # Unit keys are ALREADY 401 (no new writes/cells/memory allowed while fenced!).
        assert heron['cell_api'].get('/api/sandboxes').status_code == 401
        assert httpx.get(
            f'{service.memory_proxy.url}/v1/memory/health',
            headers={'Authorization': f"Bearer {heron['mem_key']}"},
            trust_env=False,
        ).status_code == 401

        # `.lock` writer lease is HELD, snapshot & storage are unpurged, and OV `:1933` session is STILL INTACT!
        assert fenced_pump.runtime.lease is not None
        with pytest.raises(BlockingIOError):
            runtime_mod.exclusive(heron['unit_root'].with_suffix('.lock'))
        assert heron['snapshot_id'] in vefaas_server.snapshots
        assert purged_prefixes == []
        assert len(ov_server.session_messages(*heron_ov_id, heron_sid)) == 1
        assert service.memory_proxy.tombstones('heron') == []

        # Wrong generation `pod_uid` on admin recovery is rejected with 409 and does NOT clear the fence.
        admin_api = httpx.Client(base_url=s5_broker.url, headers={'X-API-Key': s5_broker.admin_key}, trust_env=False)
        bad_rec = admin_api.delete(
            '/api/sandboxes/main/recovery',
            params={'pod_uid': 'vefaas-sb-wrong', 'unit_scope': heron['unit_scope']},
        )
        assert bad_rec.status_code == 409

        # Blind retry of `delete` while still fenced remains blocked with `.lock` held and OV sessions intact.
        service.execute('delete', 'heron')
        until(
            lambda: not service.pumps['heron'].is_alive() and service.pumps['heron'].phase == 'blocked',
            timeout=10.0,
        )
        assert service.pumps['heron'].runtime.lease is not None
        assert len(ov_server.session_messages(*heron_ov_id, heron_sid)) == 1

        # Operator reconciles remote sandbox via admin `recovery?pod_uid=...`, then retries `delete`.
        vefaas_server.kill_error = None
        ok_rec = admin_api.delete(
            '/api/sandboxes/main/recovery',
            params={'pod_uid': heron['sandbox']['container_id'], 'unit_scope': heron['unit_scope']},
        )
        assert ok_rec.status_code == 200 and ok_rec.json()['cleared'] is True

        service.execute('delete', 'heron')
        until(lambda: all(r['bot'] != 'heron' for r in service.store.catalog()), timeout=10.0)
        final_runtime = service.pumps['heron'].runtime
        service.tick()

        # Verify BOTH S5 structured receipt AND OV verifiable SHA-256 tombstone receipt with zero residue!
        expected_prefixes = [
            f"s3://bots-s5-bucket/units/{heron['sandbox']['scoped_sandbox_id']}/",
            f"s3://bots-s5-bucket/units/{heron['unit_scope']}/",
        ]
        assert final_runtime.last_s5_delete_receipt == {
            'sandbox_id': heron['unit_scope'],
            'killed_remote_ids': [],
            'deleted_snapshot_ids': [heron['snapshot_id']],
            'storage_prefix': f"s3://bots-s5-bucket/units/{heron['unit_scope']}/",
            'storage_prefixes': expected_prefixes,
            'storage_purged': True,
        }
        assert purged_prefixes == expected_prefixes
        assert final_runtime.last_erasure_receipt is not None
        _verify_tombstone_proof(final_runtime.last_erasure_receipt)
        assert final_runtime.last_erasure_receipt['outbox_rows_deleted'] == heron['expected_outbox_rows']
        assert final_runtime.last_erasure_receipt['ledger_rows_deleted'] == 1
        assert final_runtime.last_erasure_receipt['remote_sessions_deleted'] == 1
        assert final_runtime.last_erasure_receipt['user_deleted'] is True
        assert ov_server.session_messages(*heron_ov_id, heron_sid) == []
        assert ov_server.user_extracted_memories(*heron_ov_id) == []

        assert not heron['unit_root'].exists()
        assert final_runtime.lease is None
        assert final_runtime.residue() == []

        # Neighbour `crane` kept its sandbox, snapshot, and OV `:1933` session untouched!
        assert crane['sandbox']['container_id'] in vefaas_server.sandboxes
        assert crane['snapshot_id'] in vefaas_server.snapshots
        assert crane['cell_api'].get('/api/sandboxes/main/presence').json()['exists'] is True
        assert len(ov_server.session_messages(*crane_ov_id, crane_sid)) == 1
        assert service.memory_proxy.residue('crane') != []
    finally:
        service.close()
        ov_server.close()


# ---------------------------------------------------------------------------
# 4. Cross-Broker Privilege Escalation & Secret Redaction Audit
# ---------------------------------------------------------------------------


def test_cross_broker_privilege_escalation_and_secret_redaction_audit(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    ov_secret = 'OV-MASTER-API-KEY-998877'
    admin_secret = 'VEFAAS-HOST-ADMIN-KEY-665544'
    ov_server = MockOpenVikingServer({ov_secret: ('acme', 'alice')})
    vefaas_server = FakeVeFaaSServer()

    s5_broker, _, _ = make_offline_broker(
        monkeypatch,
        tmp_path / 's5-state',
        server=vefaas_server,
        admin_key=admin_secret,
    )
    mem_proxy = MemoryProxy(
        ov_server.url,
        tmp_path / 'ov-state' / 'ov_memory.db',
        ov_api_key=ov_secret,
        default_owner_user_id='alice',
        default_tenant_id='acme',
    )
    try:
        heron_root = (tmp_path / 'units/heron').resolve()
        crane_root = (tmp_path / 'units/crane').resolve()
        prepare_unit_thread(heron_root, 'owner', 'bot-heron')
        prepare_unit_thread(crane_root, 'owner', 'bot-crane')

        heron_cell_key = s5_broker.admit(heron_root, owner_id='owner')
        crane_cell_key = s5_broker.admit(crane_root, owner_id='owner')
        heron_mem_key = mem_proxy.admit(heron_root, owner_user_id='alice', tenant_id='acme')
        crane_mem_key = mem_proxy.admit(crane_root, owner_user_id='alice', tenant_id='acme')
        heron_u_scope = vefaas_cells.scope(heron_root)

        # 1. Cross-broker key confusion is strictly rejected (`401`).
        assert httpx.get(
            f'{s5_broker.url}/api/sandboxes',
            headers={'X-API-Key': heron_mem_key},
            trust_env=False,
        ).status_code == 401
        assert httpx.get(
            f'{mem_proxy.url}/v1/memory/health',
            headers={'Authorization': f'Bearer {heron_cell_key}'},
            trust_env=False,
        ).status_code == 401
        assert httpx.get(
            f'{mem_proxy.url}/v1/memory/health',
            headers={'Authorization': f'Bearer {admin_secret}'},
            trust_env=False,
        ).status_code == 401

        # 2. Privilege escalation attempts with valid unit `CELL_KEY` or `MEMORY_KEY` fail closed (`403`).
        for token in (heron_cell_key, crane_cell_key):
            assert httpx.delete(
                f'{s5_broker.url}/api/units/{heron_u_scope}',
                headers={'X-API-Key': token},
                trust_env=False,
            ).status_code == 403
            assert httpx.post(
                f'{s5_broker.url}/api/units/{heron_u_scope}/drain',
                headers={'X-API-Key': token},
                trust_env=False,
            ).status_code == 403
            assert httpx.delete(
                f'{s5_broker.url}/api/sandboxes/main/recovery',
                params={'pod_uid': 'vefaas-sb-1'},
                headers={'X-API-Key': token},
                trust_env=False,
            ).status_code == 403

        for token in (heron_mem_key, crane_mem_key):
            assert httpx.delete(
                f'{mem_proxy.url}/v1/memory/units/heron',
                headers={'Authorization': f'Bearer {token}'},
                trust_env=False,
            ).status_code == 403

        # 3. Cross-unit session forgery & external conversation (`ext-*`) memory access fail closed (`403`).
        crane_sid = session_id('alice', 'deerflow', 'bot-crane', tenant_id='acme')
        msgs = [{'id': 'm1', 'role': 'user', 'content': 'forged'}]
        dig = sequence_digest([message_signature(m) for m in msgs])
        forged_batch = httpx.post(
            f'{mem_proxy.url}/v1/memory/outbox/batch',
            headers={'Authorization': f'Bearer {heron_mem_key}'},
            json={
                'unit_scope': 'heron',
                'thread_id': 'bot-heron',
                'session_id': crane_sid,
                'sequence_digest': dig,
                'messages': msgs,
            },
            trust_env=False,
        )
        assert forged_batch.status_code == 403

        ext_recall = httpx.post(
            f'{mem_proxy.url}/v1/memory/recall',
            headers={'Authorization': f'Bearer {heron_mem_key}'},
            json={'query': 'secret', 'thread_id': 'ext-' + 'f' * 32},
            trust_env=False,
        )
        assert ext_recall.status_code == 403

        # 4. Upstream secret-echo redaction across BOTH HTTP brokers + zero disk leakage.
        assert httpx.post(
            f'{s5_broker.url}/api/sandboxes',
            headers={'X-API-Key': heron_cell_key},
            json={'sandbox_id': 'main', 'user_id': 'owner', 'thread_id': 'bot-heron'},
            trust_env=False,
        ).status_code == 200
        all_secrets = (
            'AK-HOST-SECRET-111',
            'SK-HOST-SECRET-222',
            'STS-HOST-SECRET-333',
            'SB-ACCESS-SECRET-444',
            admin_secret,
            ov_secret,
            heron_cell_key,
            heron_mem_key,
        )
        vefaas_server.describe_error = (502, 'UpstreamEcho', ' '.join(all_secrets))
        s5_err = httpx.get(
            f'{s5_broker.url}/api/sandboxes/main/presence',
            headers={'X-API-Key': heron_cell_key},
            trust_env=False,
        )
        assert s5_err.status_code == 502
        assert REDACTION_MARKER in s5_err.text
        provider_log_text = s5_broker.provider._redact(' '.join(all_secrets))
        for secret in ('AK-HOST-SECRET-111', 'SK-HOST-SECRET-222', 'STS-HOST-SECRET-333', 'SB-ACCESS-SECRET-444', admin_secret, heron_cell_key):
            assert secret not in s5_err.text
            assert secret not in provider_log_text
        vefaas_server.describe_error = None

        ov_server.fail_status = 500
        ov_err = httpx.post(
            f'{mem_proxy.url}/v1/memory/recall',
            headers={'Authorization': f'Bearer {heron_mem_key}'},
            json={'query': 'probe', 'thread_id': 'bot-heron'},
            trust_env=False,
        )
        assert ov_err.status_code == 502
        assert ov_secret not in ov_err.text

        # Ensure child runtime `_brokered` env never contains any host/cloud/OV master credentials.
        rt = runtime_mod.VeFaaSCellRuntime(heron_root)
        rt.broker_override = s5_broker
        rt.memory_proxy = mem_proxy
        child_env: dict[str, str] = {}
        rt._brokered(child_env)
        dumped_env = json.dumps(child_env)
        for master_secret in (
            'AK-HOST-SECRET-111',
            'SK-HOST-SECRET-222',
            'STS-HOST-SECRET-333',
            'SB-ACCESS-SECRET-444',
            admin_secret,
            ov_secret,
        ):
            assert master_secret not in dumped_env

        for path in tmp_path.rglob('*'):
            if path.is_file():
                blob = path.read_bytes()
                assert ov_secret.encode('utf-8') not in blob
                assert admin_secret.encode('utf-8') not in blob
                assert b'SK-HOST-SECRET-222' not in blob
    finally:
        mem_proxy.close()
        s5_broker.close()
        ov_server.close()
