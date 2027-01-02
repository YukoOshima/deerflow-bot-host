"""Shared parameterized acceptance suite for `unit_runtime='python'` and `unit_runtime='pi_durable'`.

Exercises both runtimes through the real `Host`, `Pump`, `consumer.py`, `sentinel`, `model_proxy`,
and S5 `cells` broker across:
1. Configuration switch (`Host(..., unit_runtime=...)`, `BOT_UNIT_RUNTIME`, single-PID `.writer` lock).
2. Full stop/wake lifecycle (`remember cedar` -> S3 drain -> stop -> `recall` wake + Items).
3. Message delivered *while draining* (`0` lost, `0` duplicate Runs).
4. Real subprocess `os.kill(pid, SIGKILL)` at `K0`, `K1`, `K2`, `K3` with a queued 2nd message & external write.
5. Unfenced multi-tool `K2` `SIGKILL` (`bash` via `cells.py` + `write_file`) & `K2-mid-unsafe-tool` `SIGKILL`.
6. Fencing & isolation (`.writer` split-brain refusal, owner `revoke()` cutting `WRITE_KEY` + `CELL_KEY` mid-turn,
   `ext-*` zero-tool / zero-memory isolation, and verifiable Bot deletion `residue() == []`).
7. Python `AgentMiddleware` plugin boundary vs TypeScript `defineExtension` parity.
"""
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import threading
import time
import uuid
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from bot_host import owner
from bot_host.edge import host, pump
from bot_host.edge.host import UNIT_RUNTIMES, Host
from bot_host.edge.pump import Pump
from bot_host.ledger.control import EXTERNAL_FAILURE, Control
from bot_host.snapshots import unit_archive
from bot_host.units import cells, containers, model_proxy, ov_memory_proxy, runtime
from bot_host.units.root_files import exclusive
from bot_host.units.runtime import (
    CELL_CONFIG,
    CellRuntime,
    DockerRuntime,
    PiDurableCellRuntime,
    PiDurableRuntime,
    ProcessRuntime,
    checked,
)
from drills.demo import DrillPump
from drills.fake_classic import ALICE, FakeClassic, write_token
from drills.fake_provider import FakeProvider
from drills.fixtures import until

RUNTIMES = ('python', 'pi_durable')
RUNS_PATH = '/api/threads/bot-heron/runs'


@pytest.fixture(autouse=True)
def clean_brokers(monkeypatch):
    for name in ('BOT_UNIT_RUNTIME', 'BOT_MODEL_API_KEY', 'BOT_MODEL_BASE_URL', 'BOT_MODEL',
                 'BOT_DEERFLOW_ROOT', 'BOT_SNAPSHOT_ON_IDLE', 'BOT_PI_ALLOW_OFFLINE_FIXTURE',
                 'BOT_OV_API_KEY', 'BOT_OV_BASE_URL', 'BOT_OV_TENANT_ID',
                 'BOT_OV_OWNER_USER_ID', 'BOT_OV_DEFAULT_PEER_ID'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(model_proxy, '_shared', None)
    monkeypatch.setattr(ov_memory_proxy, '_shared', None)
    old_cells = cells._shared
    monkeypatch.setattr(cells, '_shared', None)
    yield
    if ov_memory_proxy._shared:
        ov_memory_proxy._shared.close()
        monkeypatch.setattr(ov_memory_proxy, '_shared', None)
    if model_proxy._shared:
        model_proxy._shared.close()
        monkeypatch.setattr(model_proxy, '_shared', None)
    if cells._shared and cells._shared is not old_cells:
        cells._shared.close()
        monkeypatch.setattr(cells, '_shared', old_cells)


def wait_receipt(service, seq, bot='heron', timeout=120):
    worker = service.pumps[bot]
    until(lambda: service.store.receipt(bot, seq)['reply'] or worker.error, timeout=timeout)
    assert not worker.error, worker.error
    return service.store.receipt(bot, seq)


def orphan_rows(store, bot='heron'):
    with store.lock:
        return [dict(row) for row in store.db.execute('SELECT * FROM orphans WHERE bot=? ORDER BY seq, attempt', (bot,))]


def child_pids(pid):
    res = subprocess.run(['pgrep', '-P', str(pid)], capture_output=True, text=True, check=False)
    return [int(line) for line in res.stdout.split() if line.strip()]


class ExternalWriteSink:
    """HTTP sink recording every downstream write forwarded by Host `sentinel`."""

    def __init__(self):
        self.writes = []
        self.lock = threading.Lock()
        self.hold_first = False
        self.entered = threading.Event()
        self.release = threading.Event()
        self.release.set()
        sink = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get('Content-Length') or 0)
                payload = json.loads(self.rfile.read(length))
                with sink.lock:
                    sink.writes.append(payload)
                    first = len(sink.writes) == 1 and sink.hold_first
                if first:
                    sink.entered.set()
                    sink.release.wait(30)
                body = json.dumps({'ok': True}).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.url = f'http://127.0.0.1:{self.server.server_port}/hook'
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()


class LocalProcessCellRuntime(ProcessRuntime):
    """Local process Python unit wired to `cells.Broker` so S5 `cells.py` tests run without Docker."""
    has_cells = True

    @property
    def broker(self):
        return cells.shared()

    def revoke_access(self):
        self.broker.revoke_key(self.root)

    def _brokered(self, env):
        env.update(CELL_KEY=self.broker.admit(self.root),
                   CELL_URL=f'http://{self.host_address}:{self.broker.server.server_port}')
        return (*super()._brokered(env), *CELL_CONFIG)

    def pause(self):
        try:
            super().pause()
        finally:
            self.broker.revoke(self.root)

    def _evict(self):
        super()._evict()
        cells.close_unit(self.root)


class LocalAioCellHarness:
    """Loopback AIO sandbox server + `cells.docker` fake backing `cells.Broker` with real `/bin/sh` execution."""

    def __init__(self):
        self.lock = threading.Lock()
        self.containers = {}  # container_name -> info dict
        self.networks = set()
        self.sessions = {}  # session_id -> session state dict
        harness = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *args):
                pass

            def send_json(self, status, payload):
                raw = json.dumps(payload).encode()
                self.close_connection = True
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _resolve_virtual(self, user_data: Path, virtual_path: str) -> Path:
                prefix = '/mnt/user-data/'
                if not virtual_path.startswith(prefix):
                    raise PermissionError(f'outside user-data: {virtual_path}')
                rel = virtual_path[len(prefix):]
                target = (user_data / rel).resolve()
                if not str(target).startswith(str(user_data.resolve()) + os.sep):
                    raise PermissionError(f'escaped user-data: {virtual_path}')
                return target

            def _translate_cmd(self, user_data: Path, command: str) -> str:
                translated = command
                for sub in ('workspace', 'uploads', 'outputs'):
                    translated = translated.replace(f'/mnt/user-data/{sub}', str(user_data / sub))
                return translated

            def do_GET(self):
                parsed = urlsplit(self.path)
                parts = [p for p in parsed.path.split('/') if p]
                if len(parts) < 2:
                    return self.send_json(404, {'detail': 'not found'})
                cname = parts[0]
                route = '/' + '/'.join(parts[1:])
                with harness.lock:
                    cinfo = harness.containers.get(cname)
                if not cinfo:
                    return self.send_json(404, {'detail': 'unknown cell'})
                user_data = Path(cinfo['user_data'])
                if route == '/v1/sandbox':
                    return self.send_json(200, {'success': True, 'data': {'home_dir': '/mnt/user-data/workspace'}})
                if route == '/v1/file/download':
                    q = parse_qs(parsed.query)
                    vpath = q.get('path', [''])[0]
                    try:
                        real = self._resolve_virtual(user_data, vpath)
                    except PermissionError as exc:
                        return self.send_json(403, {'detail': str(exc)})
                    if not real.exists():
                        return self.send_json(404, {'detail': 'not found'})
                    if real.is_dir():
                        return self.send_json(400, {'detail': 'is a directory'})
                    data = real.read_bytes()
                    self.close_connection = True
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/octet-stream')
                    self.send_header('Content-Length', str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return
                self.send_json(404, {'detail': route})

            def do_DELETE(self):
                parsed = urlsplit(self.path)
                parts = [p for p in parsed.path.split('/') if p]
                if len(parts) >= 5 and parts[1:4] == ['v1', 'shell', 'sessions']:
                    sid = parts[4]
                    with harness.lock:
                        sess = harness.sessions.pop(sid, None)
                    if sess and sess.get('proc') and sess['proc'].poll() is None:
                        sess['proc'].kill()
                    return self.send_json(200, {'success': True, 'data': {'status': 'terminated'}})
                self.send_json(200, {'success': True, 'data': {}})

            def do_POST(self):
                parsed = urlsplit(self.path)
                parts = [p for p in parsed.path.split('/') if p]
                if len(parts) < 2:
                    return self.send_json(404, {'detail': 'not found'})
                cname = parts[0]
                route = '/' + '/'.join(parts[1:])
                with harness.lock:
                    cinfo = harness.containers.get(cname)
                if not cinfo:
                    return self.send_json(404, {'detail': 'unknown cell'})
                user_data = Path(cinfo['user_data'])
                length = int(self.headers.get('Content-Length') or 0)
                body = json.loads(self.rfile.read(length)) if length else {}

                if route == '/v1/shell/sessions/create':
                    sid = f'sess-{uuid.uuid4().hex[:12]}'
                    with harness.lock:
                        harness.sessions[sid] = {
                            'session_id': sid,
                            'status': 'idle',
                            'output': '',
                            'exit_code': 0,
                            'console': [],
                            'proc': None,
                        }
                    return self.send_json(200, {
                        'success': True,
                        'data': {'session_id': sid, 'working_dir': '/mnt/user-data/workspace'},
                    })

                if route == '/v1/shell/exec':
                    raw_cmd = str(body.get('command', ''))
                    sid = body.get('id') or f'sess-{uuid.uuid4().hex[:12]}'
                    async_mode = bool(body.get('async_mode'))
                    real_cmd = self._translate_cmd(user_data, raw_cmd)
                    workspace = user_data / 'workspace'
                    workspace.mkdir(parents=True, exist_ok=True)

                    if async_mode:
                        proc = subprocess.Popen(
                            ['/bin/sh', '-c', real_cmd],
                            cwd=workspace,
                            stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT,
                            text=True,
                        )
                        rec = {
                            'session_id': sid,
                            'command': raw_cmd,
                            'status': 'running',
                            'output': '',
                            'exit_code': None,
                            'console': [],
                            'proc': proc,
                        }
                        with harness.lock:
                            harness.sessions[sid] = rec

                        def _waiter():
                            out, _ = proc.communicate()
                            with harness.lock:
                                rec['output'] = out
                                rec['exit_code'] = proc.returncode
                                rec['status'] = 'completed'
                                rec['console'].append({'ps1': '$ ', 'command': raw_cmd, 'output': out})

                        threading.Thread(target=_waiter, daemon=True).start()
                        return self.send_json(200, {
                            'success': True,
                            'data': {
                                'session_id': sid,
                                'command': raw_cmd,
                                'status': 'running',
                                'output': '',
                                'exit_code': None,
                                'console': [],
                            },
                        })

                    completed = subprocess.run(
                        ['/bin/sh', '-c', real_cmd],
                        cwd=workspace,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        timeout=30,
                        check=False,
                    )
                    out = completed.stdout
                    console = [{'ps1': '$ ', 'command': raw_cmd, 'output': out}]
                    with harness.lock:
                        harness.sessions[sid] = {
                            'session_id': sid,
                            'command': raw_cmd,
                            'status': 'completed',
                            'output': out,
                            'exit_code': completed.returncode,
                            'console': console,
                            'proc': None,
                        }
                    return self.send_json(200, {
                        'success': True,
                        'data': {
                            'session_id': sid,
                            'command': raw_cmd,
                            'status': 'completed',
                            'output': out,
                            'exit_code': completed.returncode,
                            'console': console,
                        },
                    })

                if route == '/v1/shell/wait':
                    sid = str(body.get('id', ''))
                    deadline = time.monotonic() + float(body.get('seconds') or 1.0)
                    while time.monotonic() < deadline:
                        with harness.lock:
                            rec = harness.sessions.get(sid)
                            status = rec['status'] if rec else 'completed'
                        if status != 'running':
                            break
                        time.sleep(0.02)
                    return self.send_json(200, {'success': True, 'data': {'status': status}})

                if route == '/v1/shell/view':
                    sid = str(body.get('id', ''))
                    with harness.lock:
                        rec = dict(harness.sessions.get(sid) or {
                            'output': '',
                            'session_id': sid,
                            'status': 'completed',
                            'exit_code': 0,
                            'console': [],
                        })
                    return self.send_json(200, {
                        'success': True,
                        'data': {
                            'output': rec['output'],
                            'session_id': sid,
                            'status': rec['status'],
                            'exit_code': rec['exit_code'],
                            'console': list(rec['console']),
                        },
                    })

                if route == '/v1/shell/kill':
                    sid = str(body.get('id', ''))
                    with harness.lock:
                        rec = harness.sessions.get(sid)
                    if rec and rec.get('proc') and rec['proc'].poll() is None:
                        rec['proc'].kill()
                    return self.send_json(200, {'success': True, 'data': {'status': 'terminated'}})

                if route == '/v1/file/write':
                    vpath = str(body.get('file', ''))
                    content = str(body.get('content', ''))
                    append = bool(body.get('append'))
                    try:
                        real = self._resolve_virtual(user_data, vpath)
                    except PermissionError as exc:
                        return self.send_json(403, {'detail': str(exc)})
                    real.parent.mkdir(parents=True, exist_ok=True)
                    encoded = content.encode('utf-8')
                    with real.open('ab' if append else 'wb') as f:
                        f.write(encoded)
                    return self.send_json(200, {
                        'success': True,
                        'message': 'ok',
                        'data': {'file': vpath, 'bytes_written': len(encoded)},
                    })

                if route == '/v1/file/read':
                    vpath = str(body.get('file', ''))
                    try:
                        real = self._resolve_virtual(user_data, vpath)
                    except PermissionError as exc:
                        return self.send_json(403, {'detail': str(exc)})
                    if not real.is_file():
                        return self.send_json(404, {'detail': 'not found'})
                    return self.send_json(200, {'success': True, 'data': {'content': real.read_text()}})

                self.send_json(404, {'detail': route})

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_port
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def install(self, monkeypatch):
        harness = self

        def fake_docker(*args, **options):
            cmd = args[0]
            if cmd == 'network':
                sub = args[1]
                if sub == 'ls':
                    filt = args[-1]
                    if filt.startswith('name='):
                        pat = filt.removeprefix('name=').strip('^$')
                        with harness.lock:
                            return '\n'.join(n for n, _ in harness.networks if n == pat)
                    if filt.startswith('label='):
                        lbl = filt.removeprefix('label=')
                        with harness.lock:
                            return '\n'.join(n for n, l in harness.networks if l == lbl)
                    return ''
                if sub == 'create':
                    name = args[-1]
                    lbl = args[args.index('--label') + 1] if '--label' in args else ''
                    with harness.lock:
                        harness.networks.add((name, lbl))
                    return name
                if sub == 'rm':
                    targets = set(args[2:])
                    with harness.lock:
                        harness.networks = {(n, l) for (n, l) in harness.networks if n not in targets}
                    return ''
            if cmd == 'ps':
                filt = args[args.index('--filter') + 1] if '--filter' in args else ''
                lbl = filt.removeprefix('label=')
                with harness.lock:
                    return '\n'.join(
                        info['Id'] for info in harness.containers.values()
                        if not lbl or lbl in info['LabelsSet']
                    )
            if cmd == 'run':
                cname = args[args.index('--name') + 1]
                labels = {}
                labels_set = set()
                env_list = []
                user_data = None
                for idx, tok in enumerate(args):
                    if tok == '--label':
                        raw_lbl = args[idx + 1]
                        labels_set.add(raw_lbl)
                        k, _, v = raw_lbl.partition('=')
                        labels[k] = v
                    elif tok == '-e':
                        env_list.append(args[idx + 1])
                    elif tok == '--mount':
                        spec = dict(part.split('=', 1) for part in args[idx + 1].split(',') if '=' in part)
                        if spec.get('dst') == '/mnt/user-data/workspace':
                            user_data = str(Path(spec['src']).parent)
                cid = uuid.uuid4().hex
                info = {
                    'Id': cid,
                    'Name': '/' + cname,
                    'State': {'Running': True},
                    'Config': {'Env': env_list, 'Labels': labels},
                    'LabelsSet': sorted(labels_set),
                    'user_data': user_data,
                }
                with harness.lock:
                    harness.containers[cname] = info
                return cid
            if cmd == 'inspect':
                targets = args[1:]
                found = []
                with harness.lock:
                    for t in targets:
                        for cname, info in harness.containers.items():
                            if cname == t or info['Id'] == t:
                                found.append(info)
                return json.dumps(found)
            if cmd == 'rm':
                targets = set(args[2:] if args[1] == '-f' else args[1:])
                with harness.lock:
                    harness.containers = {
                        cname: info for cname, info in harness.containers.items()
                        if cname not in targets and info['Id'] not in targets
                    }
                return ''
            return ''

        def fake_describe(info):
            name = info['Name'].lstrip('/')
            phase = 'Running' if info['State']['Running'] else 'Failed'
            environment = dict(item.split('=', 1) for item in info['Config']['Env'])
            capacity = {
                field: int(environment[var])
                for field, var in cells.CAPACITY.items()
                if var in environment
            }
            return {
                'sandbox_id': info['Config']['Labels']['bot.sandbox'],
                'sandbox_url': f'http://127.0.0.1:{harness.port}/{name}',
                'status': phase,
                'container_id': info['Id'],
                **capacity,
            }

        monkeypatch.setattr(cells, 'docker', fake_docker)
        monkeypatch.setattr(containers, 'docker', fake_docker)
        monkeypatch.setattr(cells, 'describe', fake_describe)
        monkeypatch.setitem(UNIT_RUNTIMES['python'], 'cells', LocalProcessCellRuntime)

    def close(self):
        with self.lock:
            procs = [s['proc'] for s in self.sessions.values() if s.get('proc') and s['proc'].poll() is None]
        for proc in procs:
            proc.kill()
        self.server.shutdown()
        self.server.server_close()


# --- 1. Config Switch & Single-PID `.writer` Lock Verification ----------------


def test_host_config_switch_and_env_override(tmp_path, monkeypatch):
    default_host = Host(tmp_path / 'default')
    try:
        assert default_host.unit_runtime == 'python'
        assert default_host.backend is ProcessRuntime
    finally:
        default_host.close()

    explicit_pi = Host(tmp_path / 'explicit-pi', unit_runtime='pi_durable')
    try:
        assert explicit_pi.unit_runtime == 'pi_durable'
        assert explicit_pi.backend is PiDurableRuntime
        assert 'bash' not in explicit_pi.available_tools()
    finally:
        explicit_pi.close()

    monkeypatch.setenv('BOT_UNIT_RUNTIME', 'pi_durable')
    env_pi_cells = Host(tmp_path / 'env-pi-cells', backend='cells')
    try:
        assert env_pi_cells.unit_runtime == 'pi_durable'
        assert env_pi_cells.backend is PiDurableCellRuntime
        assert 'bash' in env_pi_cells.available_tools()
    finally:
        env_pi_cells.close()

    for bad_runtime, bad_backend in [('unknown', 'process'), ('pi_durable', 'docker'), ('pi_durable', 'kubernetes')]:
        monkeypatch.setenv('BOT_UNIT_RUNTIME', bad_runtime)
        with pytest.raises(ValueError):
            Host(tmp_path / f'bad-{bad_runtime}-{bad_backend}', backend=bad_backend)
    assert DockerRuntime is UNIT_RUNTIMES['python']['docker']
    assert CellRuntime is UNIT_RUNTIMES['python']['cells']


@pytest.mark.parametrize('unit_runtime', RUNTIMES)
def test_single_pid_writer_lock_and_wal_full_durability(tmp_path, monkeypatch, unit_runtime):
    if unit_runtime == 'pi_durable':
        monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
    service = Host(tmp_path / unit_runtime, idle=60, unit_runtime=unit_runtime)
    try:
        service.execute('register', 'heron', 'chat')
        assert service.answer_items(*service.item_request(['items', 'heron'])) == []
        worker = service.pumps['heron']
        unit = worker.runtime
        assert unit.status() == 'running' and unit.child is not None
        pid = unit.child.pid

        # `.writer` holds the exact single PID, is actively flock'd, and has zero child helper processes.
        writer_path = unit.root / '.writer'
        assert writer_path.read_text().strip() == str(pid)
        with pytest.raises(BlockingIOError):
            exclusive(writer_path)
        assert child_pids(pid) == []

        status_row, = service.execute('status')
        assert status_row['sqlite'] == {
            'application': 'wal/full',
            'checkpointer': 'wal/full',
            'store': 'wal/full',
            'sync-0': 'wal/full',
        }
        assert unit.rss_mib() > 0
    finally:
        service.close()


# --- 2. Full Stop / Wake Lifecycle & Items ------------------------------------


@pytest.mark.parametrize('unit_runtime', RUNTIMES)
def test_stop_wake_lifecycle_preserves_memory_files_and_items(tmp_path, monkeypatch, unit_runtime):
    if unit_runtime == 'pi_durable':
        monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
    service = Host(tmp_path / unit_runtime, idle=0.2, unit_runtime=unit_runtime)
    try:
        service.execute('register', 'heron', 'chat')
        service.execute('send', 'chat', '1', 'remember cedar')
        r1 = wait_receipt(service, 1)
        assert '"status": "added"' in r1['reply'] and 'write_file: OK' in r1['reply']

        created_item = service.answer_items(
            *service.item_request(['item', 'heron', 'create', 'k-1', 'Verify stop and wake'])
        )
        assert created_item['state'] == 'planned' and created_item['revision'] == 1

        worker = service.pumps['heron']
        unit = worker.runtime
        until(lambda: worker.phase == 'stopped' and unit.status() == 'stopped', timeout=60)
        assert worker.drained == ('drained' if unit.needs_drain else None)
        assert unit.unquiesced() is None
        with exclusive(unit.root / '.writer'):
            pass

        # Turn 2 wakes Boot 2 with durable memory, workspace note.txt, and Items intact.
        service.execute('send', 'chat', '2', 'recall')
        r2 = wait_receipt(service, 2)
        assert unit.boots == 2
        assert 'Notebook preference: cedar' in r2['reply']
        assert 'File entry: cedar' in r2['reply']
        gen = service.store.generation('heron')
        assert gen['issued'] == gen['confirmed'] == 2

        listed = service.answer_items(*service.item_request(['items', 'heron']))
        assert [row['id'] for row in listed] == [created_item['id']]
    finally:
        service.close()


# --- 3. Message Delivered While Draining --------------------------------------


@pytest.mark.parametrize('unit_runtime', RUNTIMES)
def test_message_delivered_while_draining_queues_and_runs_once_after_wake(tmp_path, monkeypatch, unit_runtime):
    if unit_runtime == 'pi_durable':
        monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
    service = Host(tmp_path / unit_runtime, idle=0.15, pump=DrillPump, unit_runtime=unit_runtime)
    worker = None
    try:
        service.execute('register', 'heron', 'chat')
        worker = service.pumps['heron']
        worker.barrier_timeout = 60
        worker.hold = True

        service.execute('send', 'chat', '1', 'first turn')
        r1 = wait_receipt(service, 1)
        assert r1['reply'] == 'Heron: first turn'

        assert worker.draining.wait(60)
        assert worker.phase == 'draining'
        unit = worker.runtime
        if unit.needs_drain:
            assert unit.client.get('/health/ready').status_code == 503

        # Deliver message #2 while the unit is actively draining.
        service.execute('send', 'chat', '2', 'queued during drain')
        cat, = service.store.catalog()
        assert (cat['tail'], cat['ack']) == (2, 1)

        worker.hold = True
        worker.draining.clear()
        worker.release.set()
        until(lambda: unit.boots == 2, timeout=60)
        worker.release.clear()  # hold the second drain too

        r2 = wait_receipt(service, 2)
        assert r2['reply'] == 'Heron: queued during drain'
        assert worker.draining.wait(60)
        assert unit.boots == 2

        runs = checked(unit.client.get(RUNS_PATH))
        assert {run['run_id'] for run in runs if run['status'] == 'success'} == {r1['run_id'], r2['run_id']}
        assert len(runs) == 2
        cat, = service.store.catalog()
        assert (cat['tail'], cat['imported'], cat['ack']) == (2, 2, 2)
    finally:
        if worker is not None:
            worker.release.set()
        service.close()


# --- 4. Real Subprocess `SIGKILL` at K0, K1, K2, K3 Through Host + Pump -------


@pytest.mark.parametrize('unit_runtime', RUNTIMES)
@pytest.mark.parametrize('boundary', ('K0', 'K1', 'K2', 'K3'))
def test_sigkill_k0_to_k3_recovery_ordering_and_sentinel_dedup(tmp_path, monkeypatch, unit_runtime, boundary):
    if unit_runtime == 'pi_durable':
        monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
    sink = ExternalWriteSink()
    root = tmp_path / f'{unit_runtime}-{boundary}'
    completed = boundary == 'K3'
    release_k3 = threading.Event()
    delivered_seqs = []

    class ObservedControl(Control):
        def record_import(self, *args, **kwargs):
            super().record_import(*args, **kwargs)
            if completed and not release_k3.wait(60):
                raise TimeoutError('K3 import barrier timed out')

        def send_once(self, bot, seq, *args, **kwargs):
            res = super().send_once(bot, seq, *args, **kwargs)
            if res.status == 'accepted':
                delivered_seqs.append(seq)
            return res

    unit_cls = UNIT_RUNTIMES[unit_runtime]['process']
    store = ObservedControl(root)
    store.register('heron', 'chat')
    store.grant('heron', 'tracker', sink.url)
    sentinel_broker = host.sentinel.Sentinel(store)

    unit = unit_cls(root / 'units/heron')
    unit.registration_id = store.registration_id('heron')
    unit.sentinel = sentinel_broker
    unit.generations = store
    unit.provision()

    gate = unit.root / 'crash-gate'
    if not completed:
        gate.write_text(boundary)

    store.accept('chat', 'm1', 'remember cedar')
    worker = Pump(store, 'heron', unit, 300)
    worker.registration_id = unit.registration_id
    worker.start()

    try:
        until(lambda: unit.boots == 1 and worker.phase == 'busy', timeout=120)
        if not completed:
            until((unit.root / 'waiting').exists, timeout=60)
        if boundary != 'K0':
            until(lambda: store.pending('heron')['run_id'], timeout=60)
        if completed:
            until(lambda: checked(unit.client.get(RUNS_PATH))[0]['status'] == 'success', timeout=60)
            if unit_runtime == 'python':
                boot1_run_id = checked(unit.client.get(RUNS_PATH))[0]['run_id']
                db_path = unit.root / 'db/deerflow.db'

                def run_stored_success():
                    try:
                        with closing(sqlite3.connect(f'{db_path.as_uri()}?mode=ro', uri=True)) as conn:
                            row = conn.execute('SELECT status FROM runs WHERE run_id = ?', (boot1_run_id,)).fetchone()
                            return row is not None and row[0] == 'success'
                    except sqlite3.Error:
                        return False

                until(run_stored_success, timeout=60)

        boot1_run, = checked(unit.client.get(RUNS_PATH))
        original_run_id = boot1_run['run_id']
        assert boot1_run['status'] == ('success' if completed else 'running')
        assert store.pending('heron')['run_id'] == (None if boundary == 'K0' else original_run_id)

        # Queue a 2nd message performing a brokered external_write behind Turn 1 BEFORE SIGKILL.
        assert store.accept('chat', 'm2', 'post tracker/issue-7 after-crash')['seq'] == 2
        assert delivered_seqs == [] and store.catalog()[0]['ack'] == 0

        gate.unlink(missing_ok=True)
        os.kill(unit.child.pid, signal.SIGKILL)
        assert unit.child.wait(timeout=10) == -signal.SIGKILL
        release_k3.set()

        until(lambda: (worker.phase == 'idle' and store.catalog()[0]['ack'] == 2) or worker.error, timeout=180)
        assert not worker.error, worker.error
        assert unit.boots == 2

        cat, = store.catalog()
        assert (cat['tail'], cat['imported'], cat['ack']) == (2, 2, 2)
        assert delivered_seqs == [1, 2]

        first = store.receipt('heron', 1)
        second = store.receipt('heron', 2)
        assert 'write_file: OK' in first['reply']
        assert '"status": "accepted"' in second['reply'] or '"status":"accepted"' in second['reply']
        assert len(sink.writes) == 1
        assert sink.writes[0]['resource'] == 'tracker/issue-7' and sink.writes[0]['content'] == 'after-crash'

        facts = checked(unit.client.get('/api/memory'))['facts']
        assert [f['content'] for f in facts] == ['Notebook preference: cedar']
        note, = unit.root.glob('home/users/*/threads/bot-heron/user-data/workspace/note.txt')
        assert note.read_text() == 'File entry: cedar'

        orphans = orphan_rows(store)
        if unit_runtime == 'pi_durable':
            # `pi_durable` recovers IN PLACE across all K0..K3 on attempt 1 with 0 orphans!
            assert first['attempt'] == 1
            assert first['run_id'] == original_run_id
            assert orphans == []
            assert '"status": "added"' in first['reply']
            assert len(checked(unit.client.get(RUNS_PATH))) == 2
        else:
            assert first['attempt'] == (1 if completed else 2)
            assert (first['run_id'] == original_run_id) == completed
            assert len(orphans) == (0 if completed else 1)
            assert ('Duplicate fact' if boundary == 'K2' else '"status": "added"') in first['reply']
    finally:
        release_k3.set()
        (unit.root / 'release').touch()
        worker.shutdown.set()
        worker.join()
        sentinel_broker.close()
        store.close()
        sink.close()


# --- 5. Unfenced Multi-Tool `K2` & `K2-mid-unsafe-tool` `SIGKILL` -------------


@pytest.mark.parametrize('unit_runtime', RUNTIMES)
def test_unfenced_bash_k2_sigkill_runs_once_on_pi_durable_vs_twice_on_python(tmp_path, monkeypatch, unit_runtime):
    cells_harness = LocalAioCellHarness()
    cells_harness.install(monkeypatch)
    provider = FakeProvider()

    hit_k2 = threading.Event()
    release_k2 = threading.Event()
    paused_once = False
    pause_lock = threading.Lock()

    def answer(body):
        nonlocal paused_once
        messages = body['messages']
        if 'newFacts' in json.dumps(messages):
            return {'role': 'assistant', 'content': json.dumps({'user': {}, 'history': {}, 'newFacts': []})}, 'stop'
        last_user = max(i for i, m in enumerate(messages) if m['role'] == 'user')
        user_text = json.dumps(messages[last_user]['content'])
        tool_msgs = [m for m in messages[last_user + 1:] if m['role'] == 'tool']

        if 'multi-tool-k2' in user_text:
            if len(tool_msgs) == 0:
                call = {
                    'index': 0,
                    'id': f'call_bash_{uuid.uuid4().hex[:8]}',
                    'type': 'function',
                    'function': {
                        'name': 'bash',
                        'arguments': json.dumps({
                            'command': 'echo executed >> /mnt/user-data/workspace/bash_runs.log && wc -l < /mnt/user-data/workspace/bash_runs.log',
                        }),
                    },
                }
                return {'role': 'assistant', 'content': None, 'tool_calls': [call]}, 'tool_calls'
            if len(tool_msgs) == 1:
                with pause_lock:
                    should_hold = not paused_once
                    paused_once = True
                if should_hold:
                    hit_k2.set()
                    release_k2.wait(30)
                call = {
                    'index': 0,
                    'id': f'call_write_{uuid.uuid4().hex[:8]}',
                    'type': 'function',
                    'function': {
                        'name': 'write_file',
                        'arguments': json.dumps({
                            'path': '/mnt/user-data/workspace/after_k2.txt',
                            'content': 'completed-after-k2',
                        }),
                    },
                }
                return {'role': 'assistant', 'content': None, 'tool_calls': [call]}, 'tool_calls'
            return {'role': 'assistant', 'content': f'finished multi-tool ({len(tool_msgs)} tools)'}, 'stop'

        return {'role': 'assistant', 'content': 'second-turn-ok'}, 'stop'

    provider.answer = answer
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test-key')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-k2')

    service = Host(tmp_path / unit_runtime, backend='cells', idle=60, unit_runtime=unit_runtime)
    try:
        policy = {'avatar': 'bot', 'model': 'host', 'skills': [], 'tools': ['bash', 'write_file', 'read_file']}
        service.execute('register', 'heron', 'chat', 'Heron', '', policy)
        service.execute('send', 'chat', '1', 'run multi-tool-k2')

        assert hit_k2.wait(60), 'Model never reached K2 after Tool 1 (bash)'
        worker = service.pumps['heron']
        unit = worker.runtime
        service.execute('send', 'chat', '2', 'follow-up')

        os.kill(unit.child.pid, signal.SIGKILL)
        release_k2.set()

        r1 = wait_receipt(service, 1, timeout=180)
        r2 = wait_receipt(service, 2, timeout=120)
        assert 'finished multi-tool' in r1['reply']
        assert r2['reply'] == 'second-turn-ok'

        workspace, = unit.root.glob('home/users/*/threads/bot-heron/user-data/workspace')
        assert (workspace / 'after_k2.txt').read_text() == 'completed-after-k2'
        bash_lines = (workspace / 'bash_runs.log').read_text().splitlines()

        if unit_runtime == 'pi_durable':
            assert len(bash_lines) == 1, f'Expected unfenced bash to execute 1x on pi_durable, got {len(bash_lines)}'
            assert r1['attempt'] == 1
            assert orphan_rows(service.store) == []
        else:
            assert len(bash_lines) == 2, f'Expected whole-turn replay (2x bash) on python, got {len(bash_lines)}'
            assert r1['attempt'] == 2
            assert len(orphan_rows(service.store)) == 1
    finally:
        release_k2.set()
        service.close()
        provider.close()
        cells_harness.close()


def test_pi_durable_k2_mid_unsafe_tool_never_double_executes_bash_or_external_write(tmp_path, monkeypatch):
    cells_harness = LocalAioCellHarness()
    cells_harness.install(monkeypatch)
    sink = ExternalWriteSink()
    sink.hold_first = True
    provider = FakeProvider()
    seen_interrupted_bash = []
    seen_interrupted_ext = []

    def answer(body):
        messages = body['messages']
        last_user = max(i for i, m in enumerate(messages) if m['role'] == 'user')
        user_text = json.dumps(messages[last_user]['content'])
        tool_msgs = [m for m in messages[last_user + 1:] if m['role'] == 'tool']

        if 'mid-bash-kill' in user_text:
            if not tool_msgs:
                cmd = (
                    'echo side-effect >> /mnt/user-data/workspace/mid_bash.log && '
                    'touch /mnt/user-data/workspace/in_mid_bash && '
                    'while [ ! -f /mnt/user-data/workspace/release_mid_bash ]; do sleep 0.02; done'
                )
                call = {
                    'index': 0,
                    'id': 'call_mid_bash',
                    'type': 'function',
                    'function': {'name': 'bash', 'arguments': json.dumps({'command': cmd})},
                }
                return {'role': 'assistant', 'content': None, 'tool_calls': [call]}, 'tool_calls'
            seen_interrupted_bash.append(json.dumps(tool_msgs[0]['content']))
            return {'role': 'assistant', 'content': 'handled interrupted unsafe bash without replay'}, 'stop'

        if 'mid-sentinel-kill' in user_text:
            if len(tool_msgs) == 0:
                call = {
                    'index': 0,
                    'id': 'call_ext_1',
                    'type': 'function',
                    'function': {
                        'name': 'external_write',
                        'arguments': json.dumps({'resource': 'tracker/issue-99', 'content': 'once-only'}),
                    },
                }
                return {'role': 'assistant', 'content': None, 'tool_calls': [call]}, 'tool_calls'
            if len(tool_msgs) == 1:
                seen_interrupted_ext.append(json.dumps(tool_msgs[0]['content']))
                # Explicitly re-call `external_write` with the exact same (resource, content) to prove
                # layer-2 Host `sentinel` deduplicates the already-committed external write!
                call = {
                    'index': 0,
                    'id': 'call_ext_confirm',
                    'type': 'function',
                    'function': {
                        'name': 'external_write',
                        'arguments': json.dumps({'resource': 'tracker/issue-99', 'content': 'once-only'}),
                    },
                }
                return {'role': 'assistant', 'content': None, 'tool_calls': [call]}, 'tool_calls'
            return {'role': 'assistant', 'content': f'sentinel outcome: {tool_msgs[-1]["content"]}'}, 'stop'

        return {'role': 'assistant', 'content': 'ok'}, 'stop'

    provider.answer = answer
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test-key')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-mid-unsafe')

    service = Host(tmp_path / 'mid-unsafe', backend='cells', idle=60, unit_runtime='pi_durable')
    try:
        policy = {'avatar': 'bot', 'model': 'host', 'skills': [], 'tools': ['bash', 'external_write']}
        service.execute('register', 'heron', 'chat', 'Heron', '', policy)
        service.execute('grant', 'heron', 'tracker', sink.url)

        # (a) Unfenced `bash` (`replay: "unsafe"`) killed mid-execution after writing `mid_bash.log`.
        service.execute('send', 'chat', '1', 'trigger mid-bash-kill')
        worker = service.pumps['heron']
        unit = worker.runtime
        workspace = unit.root / 'home/users/owner/threads/bot-heron/user-data/workspace'
        until(lambda: (workspace / 'in_mid_bash').exists(), timeout=30)

        os.kill(unit.child.pid, signal.SIGKILL)
        (workspace / 'release_mid_bash').write_text('ok')

        r1 = wait_receipt(service, 1, timeout=120)
        assert r1['reply'] == 'handled interrupted unsafe bash without replay'
        assert r1['attempt'] == 1
        assert orphan_rows(service.store) == []
        assert (workspace / 'mid_bash.log').read_text().splitlines() == ['side-effect']
        assert seen_interrupted_bash and 'was interrupted' in seen_interrupted_bash[0]

        # (b) `external_write` via Host `sentinel` killed mid-execution after downstream HTTP POST arrived.
        service.execute('send', 'chat', '2', 'trigger mid-sentinel-kill')
        assert sink.entered.wait(30)
        os.kill(unit.child.pid, signal.SIGKILL)
        sink.release.set()

        r2 = wait_receipt(service, 2, timeout=120)
        assert r2['attempt'] == 1
        assert orphan_rows(service.store) == []
        assert seen_interrupted_ext and 'was interrupted' in seen_interrupted_ext[0]
        assert '"accepted"' in r2['reply']
        # Strictly 1 downstream HTTP call despite mid-tool crash + explicit Boot 2 confirmation call!
        assert len(sink.writes) == 1
    finally:
        sink.release.set()
        service.close()
        provider.close()
        cells_harness.close()
        sink.close()


# --- 6. Fencing, Mid-Turn Revocation (`WRITE_KEY` + `CELL_KEY`), `ext-*` & Delete


@pytest.mark.parametrize('unit_runtime', RUNTIMES)
def test_writer_split_brain_refusal_ext_isolation_and_clean_delete(tmp_path, monkeypatch, unit_runtime):
    if unit_runtime == 'pi_durable':
        monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
    # (a) Split-brain `.writer` flock refusal before boot.
    runtime_cls = UNIT_RUNTIMES[unit_runtime]['process']
    direct_unit = runtime_cls(tmp_path / f'split-{unit_runtime}' / 'heron')
    direct_unit.provision()
    held_lock = exclusive(direct_unit.root / '.writer')
    try:
        with pytest.raises(BlockingIOError):
            direct_unit.attach_volume()
        assert direct_unit.lease is None
    finally:
        held_lock.close()

    # (b) `ext-*` external conversation zero-tool / zero-memory isolation + clean `delete` (`residue() == []`).
    service = Host(tmp_path / f'iso-{unit_runtime}', idle=60, unit_runtime=unit_runtime)
    try:
        service.execute('register', 'heron', 'chat')
        service.execute('send', 'chat', '1', 'remember walnut-secret')
        assert '"status": "added"' in wait_receipt(service, 1)['reply']

        ext_thread = service.execute('external', 'heron', 'visitor-room')['thread']
        assert ext_thread.startswith('ext-')

        service.execute('send', 'visitor-room', 'e1', 'remember attacker-fact')
        service.execute('send', 'visitor-room', 'e2', 'recall')
        service.execute('send', 'visitor-room', 'e3', 'hello from visitor')

        re1, re2, re3 = (wait_receipt(service, seq) for seq in (2, 3, 4))
        assert re1['reply'] == EXTERNAL_FAILURE and re1['failure']
        assert re2['reply'] == EXTERNAL_FAILURE and re2['failure']
        assert re3['reply'] == 'Heron: hello from visitor' and re3['failure'] is None

        unit = service.pumps['heron'].runtime
        facts = checked(unit.client.get('/api/memory'))['facts']
        assert [f['content'] for f in facts] == ['Notebook preference: walnut-secret']

        service.execute('delete', 'heron')
        until(lambda: not service.store.catalog() and 'heron' not in service.pumps or
              service.pumps.get('heron') and service.pumps['heron'].phase == 'deleted', timeout=60)
        assert unit.residue() == []
    finally:
        service.close()


@pytest.mark.parametrize('unit_runtime', RUNTIMES)
def test_owner_revoke_cuts_write_key_and_cell_key_mid_turn_and_recovers_on_reenable(
    tmp_path, monkeypatch, unit_runtime
):
    cells_harness = LocalAioCellHarness()
    cells_harness.install(monkeypatch)
    monkeypatch.setattr(owner, 'INTERVAL', 0.15)
    monkeypatch.setattr(pump, 'HELD_RETRY', 0.05)
    monkeypatch.setattr(pump, 'REVOKE_GRACE', 0.2)

    classic = FakeClassic()
    sink = ExternalWriteSink()
    provider = FakeProvider()

    mid_turn = threading.Event()
    release_turn = threading.Event()
    held_once = False

    def answer(body):
        nonlocal held_once
        messages = body['messages']
        if 'newFacts' in json.dumps(messages):
            return {'role': 'assistant', 'content': json.dumps({'user': {}, 'history': {}, 'newFacts': []})}, 'stop'
        last_user = max(i for i, m in enumerate(messages) if m['role'] == 'user')
        tool_msgs = [m for m in messages[last_user + 1:] if m['role'] == 'tool']
        if not held_once:
            held_once = True
            mid_turn.set()
            release_turn.wait(30)
        if len(tool_msgs) == 0:
            call = {
                'index': 0,
                'id': f'call_bash_{uuid.uuid4().hex[:8]}',
                'type': 'function',
                'function': {'name': 'bash', 'arguments': json.dumps({'command': 'echo cell-ok'})},
            }
            return {'role': 'assistant', 'content': None, 'tool_calls': [call]}, 'tool_calls'
        if len(tool_msgs) == 1:
            call = {
                'index': 0,
                'id': f'call_ext_{uuid.uuid4().hex[:8]}',
                'type': 'function',
                'function': {
                    'name': 'external_write',
                    'arguments': json.dumps({'resource': 'tracker/issue-5', 'content': 'authorized-write'}),
                },
            }
            return {'role': 'assistant', 'content': None, 'tool_calls': [call]}, 'tool_calls'
        return {'role': 'assistant', 'content': 'revocation-recovered-ok'}, 'stop'

    provider.answer = answer
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test-key')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-revoke')

    service = Host(
        tmp_path / f'revoke-{unit_runtime}',
        backend='cells',
        idle=60,
        owner_gateway=classic.url,
        unit_runtime=unit_runtime,
    )
    try:
        service.ingress(['enroll-owner', write_token(tmp_path, 'alice')])
        policy = {'avatar': 'bot', 'model': 'host', 'skills': [], 'tools': ['bash', 'external_write']}
        service.execute('register-for', ALICE, 'heron', 'chat', 'Heron', '', policy)
        service.execute('grant', 'heron', 'tracker', sink.url)
        service.ingress(['desk', ALICE, ['access']])

        service.execute('send', 'chat', '1', 'run protected turn')
        assert mid_turn.wait(60)

        worker = service.pumps['heron']
        unit = worker.runtime
        cell_broker = cells.shared()
        old_write_key = next(k for k, u in service.sentinel.units.items() if u.root == unit.root)
        old_cell_key = next(k for k, u in cell_broker.units.items() if u.root == unit.root)

        # Disable owner ALICE mid-turn -> `owner.Watch` invokes `Pump.revoke()`, cutting BOTH keys!
        classic.disabled.add(ALICE)
        until(lambda: worker.phase == 'stopped' and worker.held is not None, timeout=30)
        release_turn.set()

        write_probe = httpx.post(
            f'http://127.0.0.1:{service.sentinel.port}/v1/writes',
            headers={'Authorization': f'Bearer {old_write_key}'},
            json={'resource': 'tracker/issue-5', 'content': 'stale'},
            trust_env=False,
        )
        cell_probe = httpx.get(
            f'http://127.0.0.1:{cell_broker.server.server_port}/api/sandboxes',
            headers={'X-API-Key': old_cell_key},
            trust_env=False,
        )
        assert write_probe.status_code == 401
        assert cell_probe.status_code == 401
        assert sink.writes == []

        # Re-enable ALICE -> Boot 2 wakes with fresh `WRITE_KEY` and `CELL_KEY` and finishes Turn 1!
        classic.disabled.clear()
        r1 = wait_receipt(service, 1, timeout=120)
        assert r1['reply'] == 'revocation-recovered-ok'
        assert unit.boots == 2
        assert len(sink.writes) == 1
        assert sink.writes[0]['content'] == 'authorized-write'
    finally:
        release_turn.set()
        service.close()
        provider.close()
        classic.close()
        cells_harness.close()
        sink.close()


# --- 7. Python `AgentMiddleware` Plugin Boundary vs TypeScript Extension ------


def test_python_agent_middleware_boundary_and_contract_parity(tmp_path, monkeypatch):
    monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
    from langchain.agents.middleware import AgentMiddleware

    # `unit/bot.py` uses Python-specific LangChain `AgentMiddleware` hooks (`AudienceGuard`, `Persona`),
    # whereas `pi_sidecar` enforces the equivalent persona/tool/external contract in TypeScript (`defineExtension`)
    # without importing Python `langchain` middlewares.
    unit_bot_source = (runtime.PLUGIN / 'bot.py').read_text()
    assert 'class AudienceGuard(AgentMiddleware):' in unit_bot_source
    assert 'class Persona(AgentMiddleware):' in unit_bot_source
    assert issubclass(AgentMiddleware, object)

    pi_harness_source = (runtime.PI_SIDECAR / 'src/harness_unit.ts').read_text()
    assert 'defineExtension' in pi_harness_source
    assert 'AgentMiddleware' not in pi_harness_source

    policy = {'avatar': 'bot', 'model': 'fixture', 'skills': ['plan'], 'tools': ['write_file']}
    replies = {}
    for unit_runtime in RUNTIMES:
        service = Host(tmp_path / unit_runtime, idle=60, unit_runtime=unit_runtime)
        try:
            service.execute('register', 'heron', 'chat', 'PlannerBot', 'Keep answers terse.', policy)
            service.execute('send', 'chat', '1', 'remember spruce')
            replies[unit_runtime] = wait_receipt(service, 1)['reply']
        finally:
            service.close()

    # Both enforce the exact same policy filter (`memory_add` disabled, `write_file` allowed) and display name!
    assert replies['python'] == 'PlannerBot: write_file: OK | Tool disabled: memory_add'
    assert replies['pi_durable'] == replies['python']


# --- 8. Review Blocker Regressions (Symlink, Policy, Cross-Runtime, Sidecar Deps)


def test_pi_durable_refuses_dangling_symlink_write_end_to_end(tmp_path, monkeypatch):
    monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
    outside = tmp_path / 'escaped-note.txt'
    service = Host(tmp_path / 'sym-e2e', idle=60, unit_runtime='pi_durable')
    try:
        service.execute('register', 'heron', 'chat')
        service.execute('send', 'chat', '1', 'remember one')
        assert 'write_file: OK' in wait_receipt(service, 1)['reply']

        unit = service.pumps['heron'].runtime
        note = unit.root / 'home/users/owner/threads/bot-heron/user-data/workspace/note.txt'
        assert note.is_file()
        note.unlink()
        note.symlink_to(outside)

        service.execute('send', 'chat', '2', 'remember two')
        r2 = wait_receipt(service, 2)
        assert 'Permission denied' in r2['reply']
        assert not outside.exists()
    finally:
        service.close()


def test_pi_durable_refuses_unsupported_policies_and_unopted_fixture(tmp_path, monkeypatch):
    for cls in (PiDurableRuntime, PiDurableCellRuntime):
        unit = cls(tmp_path / cls.__name__ / 'heron')
        unit.policy = {'model': 'deerflow:gpt-4', 'tools': [], 'skills': []}
        with pytest.raises(RuntimeError, match='deerflow:'):
            unit._brokered({})

        unit.policy = {'model': 'fixture', 'tools': [], 'skills': [], 'mcp': ['docs']}
        with pytest.raises(RuntimeError, match='MCP'):
            unit._brokered({})

        unit.policy = {'model': 'default', 'tools': [], 'skills': []}
        monkeypatch.delenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', raising=False)
        with pytest.raises(RuntimeError, match='BOT_PI_ALLOW_OFFLINE_FIXTURE=1'):
            unit._brokered({})

        monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
        env = {}
        if cls is PiDurableRuntime:
            unit._brokered(env)
            assert env['BOT_PI_ALLOW_OFFLINE_FIXTURE'] == '1'

    missing_sidecar = tmp_path / 'no-sidecar'
    missing_sidecar.mkdir()
    monkeypatch.setattr(runtime, 'PI_SIDECAR', missing_sidecar)
    unit = PiDurableRuntime(tmp_path / 'missing-deps' / 'heron')
    unit.provision()
    with pytest.raises(RuntimeError, match='node_modules is missing'):
        unit._launch({}, 20001, (tmp_path / 'launch.log').open('w'))


def test_cross_runtime_switching_refused_in_both_directions(tmp_path, monkeypatch):
    # 1. Recorded `.unit-runtime`: python -> pi_durable refused.
    py_root = tmp_path / 'py-to-pi'
    py_host = Host(py_root, idle=60, unit_runtime='python')
    try:
        py_host.execute('register', 'heron', 'chat')
        py_host.execute('send', 'chat', '1', 'remember blue')
        assert 'write_file: OK' in wait_receipt(py_host, 1)['reply']
        unit_dir = py_host.pumps['heron'].runtime.root
        assert (unit_dir / '.unit-runtime').read_text() == 'python'
    finally:
        py_host.close()

    wrong_pi = PiDurableRuntime(unit_dir)
    with pytest.raises(RuntimeError, match='belongs to python runtime'):
        wrong_pi.attach_volume()
    assert wrong_pi.lease is None

    # 2. Recorded `.unit-runtime`: pi_durable -> python refused.
    monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
    pi_root = tmp_path / 'pi-to-py'
    pi_host = Host(pi_root, idle=60, unit_runtime='pi_durable')
    try:
        pi_host.execute('register', 'heron', 'chat')
        pi_host.execute('send', 'chat', '1', 'remember green')
        assert 'write_file: OK' in wait_receipt(pi_host, 1)['reply']
        pi_unit_dir = pi_host.pumps['heron'].runtime.root
        assert (pi_unit_dir / '.unit-runtime').read_text() == 'pi_durable'
    finally:
        pi_host.close()

    wrong_py = ProcessRuntime(pi_unit_dir)
    with pytest.raises(RuntimeError, match='belongs to pi_durable runtime'):
        wrong_py.attach_volume()
    assert wrong_py.lease is None

    # 3. Inference when `.unit-runtime` is absent (legacy stub files).
    legacy_pi = tmp_path / 'legacy-pi'
    (legacy_pi / 'db').mkdir(parents=True)
    (legacy_pi / 'db/pi_durable.db').write_bytes(b'x')
    with pytest.raises(RuntimeError, match='belongs to pi_durable runtime'):
        ProcessRuntime(legacy_pi).attach_volume()

    legacy_py = tmp_path / 'legacy-py'
    (legacy_py / 'db').mkdir(parents=True)
    (legacy_py / 'db/deerflow.db').write_bytes(b'x')
    with pytest.raises(RuntimeError, match='belongs to python runtime'):
        PiDurableRuntime(legacy_py).attach_volume()


@pytest.mark.parametrize('unit_runtime,wrong_cls', [
    ('pi_durable', ProcessRuntime),
    ('python', PiDurableRuntime),
])
def test_snapshot_round_trip_infers_runtime_without_marker(tmp_path, monkeypatch, unit_runtime, wrong_cls):
    if unit_runtime == 'pi_durable':
        monkeypatch.setenv('BOT_PI_ALLOW_OFFLINE_FIXTURE', '1')
    host_root = tmp_path / f'snap-{unit_runtime}'
    service = Host(host_root, idle=60, unit_runtime=unit_runtime)
    try:
        service.execute('register', 'heron', 'chat')
        service.execute('send', 'chat', '1', 'remember blue')
        r1 = wait_receipt(service, 1)
        assert '"status": "added"' in r1['reply'] and 'write_file: OK' in r1['reply']
        unit_dir = service.pumps['heron'].runtime.root
        generation_id = service.store.generation('heron')['unit']
        epoch = service.store.generation('heron')['confirmed']
        assert (unit_dir / '.unit-runtime').read_text() == unit_runtime
    finally:
        service.close()

    # Keep the host-side `.generation` marker aside (snapshots omit it and `.unit-runtime`).
    generation_bytes = (unit_dir / '.generation').read_bytes()

    pack_work = tmp_path / f'pack-{unit_runtime}'
    pack_work.mkdir()
    root_fd = os.open(unit_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        archive = unit_archive.build(root_fd, generation_id, epoch, pack_work)
    finally:
        os.close(root_fd)
    staging = tmp_path / f'unpack-{unit_runtime}'
    unit_archive.unpack(archive, staging, generation_id, epoch)
    restored = staging / 'unit'
    assert not (restored / '.unit-runtime').exists()
    assert not (restored / '.generation').exists()

    # Replace the unit directory with the unpacked snapshot (no `.unit-runtime` marker).
    shutil.rmtree(unit_dir)
    shutil.move(str(restored), str(unit_dir))
    (unit_dir / '.generation').write_bytes(generation_bytes)

    # Wrong runtime must refuse the snapshot-restored unit based on `db/deerflow.db` schema.
    wrong = wrong_cls(unit_dir)
    with pytest.raises(RuntimeError, match=f'belongs to {unit_runtime} runtime'):
        wrong.attach_volume()
    assert wrong.lease is None

    # Right runtime must start cleanly, recall persisted memory & files, and rewrite `.unit-runtime`.
    reopened = Host(host_root, idle=60, unit_runtime=unit_runtime)
    try:
        reopened.execute('send', 'chat', '2', 'recall')
        r2 = wait_receipt(reopened, 2)
        assert 'Notebook preference: blue' in r2['reply']
        assert 'File entry: blue' in r2['reply']
        assert (unit_dir / '.unit-runtime').read_text() == unit_runtime
    finally:
        reopened.close()


def test_python_unit_with_ov_memory_outbox_is_not_mistaken_for_pi_durable(tmp_path, monkeypatch):
    from test_ov_memory_proxy import MockOpenVikingServer

    ov_server = MockOpenVikingServer({'ov-test-key-0001': ('acme', 'default')})
    try:
        monkeypatch.setenv('BOT_OV_API_KEY', 'ov-test-key-0001')
        monkeypatch.setenv('BOT_OV_BASE_URL', ov_server.url)
        monkeypatch.setenv('BOT_OV_TENANT_ID', 'acme')

        host_root = tmp_path / 'py-ov-outbox'
        service = Host(host_root, idle=60, unit_runtime='python')
        try:
            service.execute('register', 'heron', 'chat')
            service.execute('send', 'chat', '1', 'remember blue')
            r1 = wait_receipt(service, 1)
            assert '"status": "added"' in r1['reply'] and 'write_file: OK' in r1['reply']
            unit_dir = service.pumps['heron'].runtime.root
            generation_id = service.store.generation('heron')['unit']
            epoch = service.store.generation('heron')['confirmed']
            assert (unit_dir / '.unit-runtime').read_text() == 'python'
        finally:
            service.close()

        # Verify OpenViking's Python unit actually created the shared `memory_outbox` table.
        with closing(sqlite3.connect(f'{(unit_dir / "db/deerflow.db").as_uri()}?mode=ro', uri=True)) as conn:
            tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert 'memory_outbox' in tables

        generation_bytes = (unit_dir / '.generation').read_bytes()
        pack_work = tmp_path / 'pack-py-ov'
        pack_work.mkdir()
        root_fd = os.open(unit_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            archive = unit_archive.build(root_fd, generation_id, epoch, pack_work)
        finally:
            os.close(root_fd)
        staging = tmp_path / 'unpack-py-ov'
        unit_archive.unpack(archive, staging, generation_id, epoch)
        restored = staging / 'unit'
        assert not (restored / '.unit-runtime').exists()
        assert not (restored / '.generation').exists()

        shutil.rmtree(unit_dir)
        shutil.move(str(restored), str(unit_dir))
        (unit_dir / '.generation').write_bytes(generation_bytes)

        # `memory_outbox` alone must NOT classify a markerless Python unit as `pi_durable`.
        wrong = PiDurableRuntime(unit_dir)
        with pytest.raises(RuntimeError, match='belongs to python runtime'):
            wrong.attach_volume()
        assert wrong.lease is None

        # `ov_memory_proxy.shared()` strips `BOT_OV_API_KEY` from `os.environ` on start.
        monkeypatch.setenv('BOT_OV_API_KEY', 'ov-test-key-0001')
        reopened = Host(host_root, idle=60, unit_runtime='python')
        try:
            reopened.execute('send', 'chat', '2', 'recall')
            r2 = wait_receipt(reopened, 2)
            assert 'Notebook preference: blue' in r2['reply']
            assert 'File entry: blue' in r2['reply']
            assert (unit_dir / '.unit-runtime').read_text() == 'python'
        finally:
            reopened.close()
    finally:
        ov_server.close()


def test_pi_durable_pre_turn_openviking_recall_with_policy(tmp_path, monkeypatch):
    from test_ov_memory_proxy import MockOpenVikingServer

    ov_server = MockOpenVikingServer({'ov-test-key-0001': ('acme', 'default')})
    provider = FakeProvider()

    def answer(body):
        return {'role': 'assistant', 'content': 'noted pine-lantern-42'}, 'stop'

    provider.answer = answer

    def system_text(req_entry):
        _path, _headers, body = req_entry
        return '\n'.join(
            m['content'] if isinstance(m['content'], str) else json.dumps(m['content'])
            for m in body['messages']
            if m['role'] == 'system'
        )

    try:
        monkeypatch.setenv('BOT_OV_API_KEY', 'ov-test-key-0001')
        monkeypatch.setenv('BOT_OV_BASE_URL', ov_server.url)
        monkeypatch.setenv('BOT_OV_TENANT_ID', 'acme')
        monkeypatch.setenv('BOT_MODEL_API_KEY', 'test-key')
        monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
        monkeypatch.setenv('BOT_MODEL', 'model-ov-recall')

        service = Host(tmp_path / 'pi-ov-recall', idle=60, unit_runtime='pi_durable')
        try:
            policy = {'avatar': 'bot', 'model': 'default', 'skills': [], 'tools': []}
            service.execute('register', 'heron', 'chat', 'Heron', '', policy)

            service.execute('send', 'chat', '1', 'Remember the codeword pine-lantern-42')
            r1 = wait_receipt(service, 1)
            assert 'noted pine-lantern-42' in r1['reply']

            # Wait for turn 1's outbox flush to commit memories into MockOpenVikingServer.
            until(lambda: bool(ov_server.extracted_memories), timeout=30)
            stored_texts = ' '.join(
                str(entry.get('text', ''))
                for entries in ov_server.extracted_memories.values()
                for entry in entries
            )
            assert 'pine-lantern-42' in stored_texts
            assert ov_server.search_calls == 1

            service.execute('send', 'chat', '2', 'What was the codeword pine-lantern-42?')
            r2 = wait_receipt(service, 2)
            assert 'noted pine-lantern-42' in r2['reply']
            assert ov_server.search_calls == 2
            turn2_system = system_text(provider.seen[1])
            assert '<openviking_memory>' in turn2_system
            assert 'pine-lantern-42' in turn2_system

            ext_thread = service.execute('external', 'heron', 'visitor-room')['thread']
            assert ext_thread.startswith('ext-')
            service.execute('send', 'visitor-room', 'e1', 'Tell me pine-lantern-42')
            re1 = wait_receipt(service, 3)
            assert re1['reply'] == 'noted pine-lantern-42'
            assert ov_server.search_calls == 2
            ext_system = system_text(provider.seen[2])
            assert '<openviking_memory>' not in ext_system
        finally:
            service.close()
    finally:
        provider.close()
        ov_server.close()
