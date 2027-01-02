"""Offline tests of the host: planted links, shared services, deadlines and interrupted deletes."""
import http.server
import json
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import yaml

from bot_host.edge import host, pump
from bot_host.edge.host import Host
from bot_host.ledger.control import EXTERNAL_FAILURE, Control
from bot_host.units import cells, containers, model_proxy, runtime, sentinel
from bot_host.units.runtime import ProcessRuntime
from drills.fake_provider import FakeProvider
from drills.fixtures import ProbeRuntime, turn, until


@pytest.fixture(autouse=True)
def no_shared_services(monkeypatch):
    for name in ('BOT_MODEL_API_KEY', 'BOT_MODEL_BASE_URL', 'BOT_MODEL'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(model_proxy, '_shared', None)
    monkeypatch.setattr(cells, '_shared', None)
    yield
    for service in (model_proxy._shared, cells._shared):
        if service:
            service.close()


def sleeper():
    return subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])


class Refused(Exception):
    pass


# --- Files that a unit controls ---------------------------------------------


@pytest.mark.parametrize('name', ['.permit', 'unit.yaml', '.writer', 'gateway.log', '.attached'])
def test_links_planted_by_a_unit_are_not_followed(tmp_path, monkeypatch, name):
    victim = tmp_path / 'victim'
    victim.write_text('original')
    unit = ProcessRuntime(tmp_path / 'units/heron')
    unit.provision()
    (unit.root / name).symlink_to('../../victim')
    monkeypatch.setattr(unit, '_brokered', lambda env: (('title:', 'title:'),))

    def launch(env, port, log):
        log.write('from the unit\n')
        raise Refused

    monkeypatch.setattr(unit, '_launch', launch)
    with pytest.raises((Refused, OSError)):
        unit.attach_volume()
        unit.resume()
    unit.pause()
    assert victim.read_text() == 'original'
    unit.destroy()
    assert victim.read_text() == 'original' and unit.residue() == []


def test_a_linked_writer_lock_is_refused(tmp_path):
    unit = ProcessRuntime(tmp_path / 'units/heron')
    unit.provision()
    (unit.root / '.writer').symlink_to('../../created')
    with pytest.raises(OSError):
        unit.attach_volume()
    assert unit.lease is None and not (tmp_path / 'created').exists()
    unit.destroy()  # the Bot blocked itself, but stays deletable
    assert unit.residue() == []


def test_a_volume_whose_writer_lock_is_held_is_not_attached(tmp_path):
    unit = ProcessRuntime(tmp_path / 'units/heron')
    unit.provision()
    with runtime.exclusive(unit.root / '.writer'):  # a Gateway that outlived its host
        with pytest.raises(BlockingIOError):
            unit.attach_volume()
        assert unit.lease is None
    unit.attach_volume()
    unit.pause()


def test_a_cell_cannot_make_its_bot_undeletable(tmp_path):
    unit = ProcessRuntime(tmp_path / 'units/heron')
    unit.provision()
    outside = tmp_path / 'outside'
    outside.mkdir(mode=0o500)
    locked = unit.root / 'home/locked/inner'
    locked.mkdir(parents=True)
    (locked / 'file').write_text('x')
    (locked / 'link').symlink_to(outside)
    locked.chmod(0)
    locked.parent.chmod(0)
    unit.destroy()
    assert unit.residue() == [] and outside.stat().st_mode & 0o777 == 0o500


# --- Services that all units share ------------------------------------------


def together(count, call):
    barrier, results = threading.Barrier(count), []

    def run():
        barrier.wait()
        results.append(call())

    threads = [threading.Thread(target=run) for _ in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return results


def test_units_that_wake_together_share_one_proxy_and_one_broker(monkeypatch):
    created = []

    def slow(service):
        class Slow(service):
            def __init__(self, *args):
                time.sleep(.05)
                super().__init__(*args)
                created.append(self)
        return Slow

    monkeypatch.setattr(model_proxy, 'ModelProxy', slow(model_proxy.ModelProxy))
    monkeypatch.setattr(cells, 'Broker', slow(cells.Broker))
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'key')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', 'http://127.0.0.1:9/v1')
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    proxies, brokers = together(8, model_proxy.shared), together(8, cells.shared)
    assert None not in proxies and len(set(proxies)) == len(set(brokers)) == 1 and len(created) == 2


@pytest.mark.parametrize('settings', [{}, {'BOT_MODEL_BASE_URL': 'http://provider.example/v1', 'BOT_MODEL': 'model-a'},
                                      {'BOT_MODEL_BASE_URL': 'https://provider.example/v1'}])
def test_bad_model_settings_stop_the_host_every_time(tmp_path, monkeypatch, settings):
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'key')
    for name, value in settings.items():
        monkeypatch.setenv(name, value)
    for _ in range(2):  # a second attempt must not fall back to the fixture model
        with pytest.raises(ValueError, match='BOT_MODEL'):
            Host(tmp_path)
    assert not (tmp_path / 'control.db').exists()


# --- Units that stop answering ----------------------------------------------


@pytest.mark.parametrize(('answer', 'recorded'), [
    (b'{"application": "wal/full"}', {'application': 'wal/full'}),
    (b'{"application": 2}', None),
    (b'{"application": "\\ud800"}', None),  # text that the status command could not print
    (b'{"Application name": "wal/full"}', None),
    (b'["wal/full"]', None),
    (b'not JSON', None),
    (b'{"application": "' + b'x' * 5000 + b'"}', None),  # more than the host reads
    (None, None),  # the route answers 500
])
def test_the_host_records_only_a_small_well_formed_sqlite_answer(tmp_path, answer, recorded):
    class Route(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(500 if answer is None else 200)
            self.send_header('Content-Length', str(len(answer or b'')))
            self.end_headers()
            self.wfile.write(answer or b'')

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Route)
    threading.Thread(target=server.serve_forever, args=(.02,), daemon=True).start()
    unit = ProcessRuntime(tmp_path / 'units/heron')
    try:
        with httpx.Client(base_url=f'http://127.0.0.1:{server.server_port}', trust_env=False) as unit.client:
            unit._read_sqlite(unit.client, {})
            assert unit.sqlite == recorded
            unit.pause()
            assert unit.sqlite is None  # a stopped unit shows no level of the boot before
        unit._read_sqlite(unit.client, {})  # the unit stopped, and its client is closed
        with httpx.Client(base_url=f'http://127.0.0.1:{server.server_port}', trust_env=False) as earlier:
            unit._read_sqlite(earlier, {})  # an answer for the boot before this one
        assert unit.sqlite is None
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture
def unit(tmp_path):
    unit = ProcessRuntime(tmp_path / 'units/heron')
    unit.provision()
    unit.attach_volume()
    unit.child, unit.control = sleeper(), {}
    unit.client = httpx.Client(base_url='http://127.0.0.1:9', trust_env=False)
    yield unit
    unit.pause()


class Stuck:
    """A child that no signal ends. `seen` is called when a stop reaches it."""
    seen = None

    def poll(self):
        return None

    def terminate(self):
        if self.seen:
            self.seen()

    kill = terminate

    def wait(self, timeout=None):
        raise subprocess.TimeoutExpired('gateway', timeout)


def test_a_stop_that_is_not_confirmed_still_ends_the_keys(unit, tmp_path, monkeypatch):
    revoked = []
    monkeypatch.setattr(model_proxy, 'shared', lambda: type('Proxy', (), {'revoke': revoked.append}))
    store = Control(tmp_path / 'state')
    store.register('heron', 'chat')
    service = sentinel.Sentinel(store)
    real, unit.child, unit.sentinel = unit.child, Stuck(), service
    try:
        key, at_stop = service.admit(unit.root), []
        assert service.unit(key) and store.catalog()[0]['boot']
        unit.child.seen = lambda: at_stop.append((service.unit(key), store.catalog()[0]['boot'], list(revoked)))
        with pytest.raises(subprocess.TimeoutExpired):
            unit.pause()
        assert at_stop[0] == (None, None, [])  # the key for writes and the boot ended before the first signal, the model key had not
        assert service.unit(key) is None and store.catalog()[0]['boot'] is None and revoked == [unit.root]
        assert unit.lease is not None  # nobody else may attach the volume of a unit that may still run
    finally:
        unit.child, unit.sentinel = real, None
        service.close()
        store.close()


def test_a_docker_stop_ends_a_container_that_outlived_its_client(tmp_path, monkeypatch):
    calls, listed = [], iter(['abc'])
    for module in (containers, runtime):
        monkeypatch.setattr(module, 'docker', lambda *args, **options: calls.append(args) or (next(listed, '') if args[0] == 'ps' else ''))
    unit = runtime.DockerRuntime(tmp_path / 'units/heron')
    unit.provision()
    unit.attach_volume()
    unit.pause()  # no boot yet: a container that an earlier host left is not this unit's to end
    assert not [call for call in calls if call[0] in ('ps', 'stop', 'rm')]
    unit.attach_volume()
    unit.child, unit.client, unit.name = subprocess.Popen([sys.executable, '-c', 'pass']), httpx.Client(), 'bot-unit-x'
    unit.child.wait()
    unit.pause()  # the client has ended; its container is listed once more
    ended = [call for call in calls if call[0] in ('ps', 'stop', 'rm')]
    assert ended[:3] == [('ps', '-aq', '--filter', 'name=^/bot-unit-x$'), ('stop', '-t', '55', 'abc'), ('rm', '-f', 'abc')]
    assert unit.lease is None
    unit.attach_volume()
    for module in (containers, runtime):
        monkeypatch.setattr(module, 'docker', lambda *args, **options: 'abc' if args[0] == 'ps' else '')
    until_absent = runtime.until_absent
    monkeypatch.setattr(runtime, 'until_absent', lambda listing, remove, timeout: until_absent(listing, remove, .2))
    with pytest.raises(RuntimeError, match='remain'):
        unit.pause()
    assert unit.lease is not None  # the container may still write the volume
    unit.lease.close()


def test_a_cell_unit_loses_its_broker_key_when_the_stop_fails(tmp_path, monkeypatch):
    revoked = []
    for module in (containers, runtime):
        monkeypatch.setattr(module, 'docker', lambda *args, **options: '')
    monkeypatch.setattr(cells, 'shared', lambda: type('Broker', (), {'revoke': revoked.append}))
    unit = runtime.CellRuntime(tmp_path / 'units/heron')
    unit.child, unit.name = Stuck(), 'bot-unit-x'
    with pytest.raises(subprocess.TimeoutExpired):
        unit.pause()
    assert revoked == [unit.root]


def test_drain_of_a_dead_or_unreachable_gateway_is_an_outcome(unit):
    assert unit.drain() == 'failed: ConnectError'
    unit.child.kill()
    unit.child.wait()
    assert unit.drain() == 'exited'


def test_a_trickled_drain_response_ends_the_gateway(unit):
    class Trickle(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            try:
                self.wfile.write(b'HTTP/1.1 200 OK\r\nX-Slow: ')
                while unit.child.poll() is None:
                    self.wfile.write(b'x')
                    time.sleep(.05)
            except OSError:
                pass

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Trickle)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    unit.client = httpx.Client(base_url=f'http://127.0.0.1:{server.server_port}', timeout=5, trust_env=False)
    started = time.monotonic()
    assert unit.drain(timeout=0, grace=.5).startswith('failed')
    assert time.monotonic() - started < 5 and unit.child.wait(timeout=5) < 0
    server.shutdown()
    server.server_close()


class FakeUnit:
    """A unit without a Gateway. Each delivery is answered by the pump below."""
    boots, fail_pause, stuck = 0, 0, False

    def __init__(self, root):
        self.root = root

    def provision(self):
        pass

    attach_volume = kill = destroy = provision

    def resume(self):
        self.boots += 1

    def drain(self):
        return 'failed: ConnectError'

    def pause(self):
        if self.fail_pause:
            self.fail_pause -= 1
            raise RuntimeError('cleanup')

    def residue(self):
        return ['volume'] if self.stuck else []


class Answers(host.Pump):
    def attempt(self, event):
        self.store.record_import(self.bot, event['seq'], f"run-{self.bot}-{event['seq']}", event['attempt'])
        return self.store.send_once(self.bot, event['seq'], event['route'], 'ok', status='success',
                                    run_id=f"run-{self.bot}-{event['seq']}").status == 'accepted'


@pytest.fixture
def service(tmp_path):
    service = Host(tmp_path, idle=0, pump=Answers)
    service.backend = FakeUnit
    service.execute('register', 'heron', 'chat')
    yield service
    service.close()


def test_invalid_turn_budget_rejected_before_opening_store(tmp_path, monkeypatch):
    monkeypatch.setenv('BOT_TURN_TIMEOUT', '90')
    with pytest.raises(ValueError, match='BOT_TURN_TIMEOUT'):
        Host(tmp_path)
    assert not (tmp_path / 'control.db').exists()


def test_mixed_model_content_reaches_receipts_without_retries(tmp_path, monkeypatch):
    provider = FakeProvider()
    contents = iter([['Hello ', {'type': 'text', 'text': 'world'}], ['Hello world']])
    provider.answer = lambda body: ({'role': 'assistant', 'content': next(contents)}, 'stop')
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    monkeypatch.delenv('BOT_DEERFLOW_ROOT', raising=False)
    service = Host(tmp_path)
    try:
        service.execute('register', 'heron', 'chat')
        for seq in (1, 2):
            service.execute('send', 'chat', str(seq), 'hello')
            until(lambda seq=seq: service.store.receipt('heron', seq)['reply'] or service.pumps['heron'].error, timeout=90)
            receipt = service.store.receipt('heron', seq)
            assert (receipt['reply'], receipt['attempt']) == ('Hello world', 1)
        assert len(provider.seen) == 2 and service.store.catalog()[0]['ack'] == 2
    finally:
        service.close()
        provider.close()


@pytest.mark.parametrize(('graceful', 'before_import', 'route'), [
    (False, False, 'chat'), (False, True, 'chat'), (True, False, 'chat'), (True, True, 'chat'), (True, False, 'group')])
def test_shutdown_grace_preserves_unfinished_turn_for_restart(tmp_path, monkeypatch, graceful, before_import, route):
    provider = FakeProvider()
    try:
        exercise_shutdown_restart(tmp_path, monkeypatch, provider, graceful, before_import, route)
    finally:
        provider.close()


def exercise_shutdown_restart(tmp_path, monkeypatch, provider, graceful, before_import, route):
    provider.gate.clear()
    created = []

    def hold_import(worker, child, event, run_id):
        created.append(run_id)
        child.wait(timeout=100)

    if before_import:
        monkeypatch.setattr(host.Pump, 'after_create', hold_import)
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    monkeypatch.setenv('BOT_SHUTDOWN_GRACE', '1')
    monkeypatch.delenv('BOT_DEERFLOW_ROOT', raising=False)
    service = Host(tmp_path)
    try:
        service.execute('register', 'heron', 'chat')
        if route != 'chat':
            service.execute('external', 'heron', route)
        service.execute('send', route, 'one', 'first')
        service.execute('send', 'chat', 'two', 'second')
        until(lambda: provider.seen, timeout=90)
        run_id = until(lambda: created and created[0]) if before_import else until(lambda: service.store.pending('heron')['run_id'])
        worker = service.pumps['heron']
        if before_import:
            monkeypatch.setattr(host.Pump, 'after_create', lambda *args: None)
        if graceful:
            monkeypatch.setattr(worker.runtime, 'kill', lambda: None)
    finally:
        started = time.monotonic()
        service.close()
        elapsed = time.monotonic() - started
        provider.gate.set()
    assert 0.9 <= elapsed < (65 if graceful else 10)
    assert not worker.is_alive() and worker.runtime.status() == 'stopped'
    store = Control(tmp_path)
    try:
        pending = store.pending('heron')
        assert (pending['seq'], pending['attempt'], pending['reply']) == (1, 1, None)
        assert pending['run_id'] == (None if before_import else run_id)
        assert pending['shutdown_run'] == ('' if before_import else run_id)
        assert store.receipt('heron', 2)['run_id'] is None
    finally:
        store.close()
    outcomes = []
    retry = Control.retry_orphan

    def record_retry(control, bot, seq, attempt, run_id, status, stop_reason):
        outcomes.append((status, stop_reason))
        return retry(control, bot, seq, attempt, run_id, status, stop_reason)

    monkeypatch.setattr(Control, 'retry_orphan', record_retry)
    resumed = Host(tmp_path)
    try:
        until(lambda: resumed.store.receipt('heron', 2)['reply'] or resumed.pumps['heron'].error, timeout=90)
        assert not resumed.pumps['heron'].error
        assert outcomes == [('interrupted', None) if graceful else ('error', 'orphan_recovered')]
        assert resumed.store.receipt('heron', 1)['run_personas'][0]['run_id'] == run_id
        first = resumed.store.receipt('heron', 1)
        assert first['reply'] and first['attempt'] == 2 and first['run_id'] != run_id
        assert first['shutdown_run'] is None and resumed.store.catalog()[0]['ack'] == 2
        assert resumed.store.receipt('heron', 2)['attempt'] == 1
    finally:
        resumed.close()


def test_terminal_interrupt_finishes_current_turn(monkeypatch):
    provider = FakeProvider()
    provider.gate.clear()
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    monkeypatch.delenv('BOT_DEERFLOW_ROOT', raising=False)
    with tempfile.TemporaryDirectory(dir='/tmp') as state:
        root = Path(state)
        control = root / 'control.sock'
        process = subprocess.Popen([sys.executable, runtime.ROOT / 'host.py', '--root', state, 'serve'], start_new_session=True)
        try:
            until(control.exists)
            host.request_host(str(control), ['register', 'heron', 'chat'])
            host.request_host(str(control), ['send', 'chat', 'interrupt', 'hello'])
            until(lambda: provider.seen, timeout=90)
            os.killpg(process.pid, signal.SIGINT)
            provider.gate.set()
            assert process.wait(timeout=90) == 0
            store = Control(root)
            try:
                assert store.receipt('heron', 1)['reply']
            finally:
                store.close()
        finally:
            provider.close()
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=90)


def test_blocked_turn_recovery_preserves_order_and_rejects_stale_retry(service, monkeypatch):
    worker = service.pumps['heron']

    def fail(event):
        service.store.record_import('heron', event['seq'], 'failed-run')
        raise RuntimeError('failed run')

    monkeypatch.setattr(worker, 'attempt', fail)
    service.execute('web', 'chat', '1', 'first')
    service.execute('web', 'chat', '2', 'second')
    worker.join(4)
    token = service.execute('status')[0]['retry_token']
    for args in [('wrong', token), ('chat', 'stale')]:
        with pytest.raises(ValueError):
            service.execute('retry', 'heron', *args)
    assert service.store.pending('heron')['run_id'] == 'failed-run'
    assert service.execute('retry', 'heron', 'chat', token) == {'retrying': 'heron'}
    with pytest.raises(ValueError):
        service.execute('retry', 'heron', 'chat', token)
    until(lambda: service.store.receipt('heron', 2)['reply'], timeout=4)
    assert service.store.receipt('heron', 1)['attempt'] == 2
    assert service.store.receipt('heron', 2)['attempt'] == 1


def test_a_local_backend_offers_no_cloud_retry(service, monkeypatch):
    worker = service.pumps['heron']

    def refuse():
        raise RuntimeError('refused')

    monkeypatch.setattr(worker.runtime, 'provision', refuse)
    service.execute('send', 'chat', '1', 'hi')
    worker.join(5)
    row, = service.execute('status')
    assert row['phase'] == 'blocked' and row['error'] == 'refused' and not {'cloud_boot', 'cloud_retry_token'} & set(row)
    with pytest.raises(ValueError, match='no matching refused cloud provisioning'):
        service.execute('cloud-retry', 'heron', worker.provision_token)
    assert service.pumps['heron'] is worker


def test_options_and_profile_changes(service):
    policy = {'avatar': 'panda', 'model': 'fixture', 'skills': ['translate'], 'tools': ['memory_search']}
    assert service.execute('options') == {'model': None, 'tools': ['read_file', 'write_file', 'memory_add',
                                                                  'memory_search', 'external_write', 'connector_call']}
    for unsupported in ({**policy, 'model': 'host'}, {**policy, 'tools': ['bash']}, None):
        with pytest.raises(ValueError):
            service.execute('register', 'new', 'other', 'New', '', unsupported)
    worker = service.pumps['heron']
    worker.phase = 'busy'
    with pytest.raises(ValueError, match='stopped'):
        service.execute('update', 'heron', 'chat', 'Name', '', policy)
    worker.phase = 'stopped'
    for route in ('stale', None):
        with pytest.raises(ValueError):
            service.execute('delete', 'heron', route)
        with pytest.raises(ValueError):
            service.execute('update', 'heron', route, 'Name', '', policy)
    assert worker.runtime.policy is None
    assert service.execute('update', 'heron', 'chat', ' New ', ' Note ', policy) == {'bot': 'heron', 'route': 'chat'}
    policy['tools'].clear()
    assert worker.runtime.display_name == 'New' and worker.runtime.instructions == 'Note'
    assert worker.runtime.policy['tools'] == ['memory_search']
    assert service.execute('status')[0]['policy'] == worker.runtime.policy
    assert service.execute('delete', 'heron', 'chat') == {'deleting': 'heron'}
    until(lambda: not service.execute('status'), timeout=5)


def test_catalog_selections_require_operator_admission(service):
    policy = {'avatar': 'bot', 'model': 'fixture', 'skills': [], 'tools': []}
    for selection in ({'model': 'deerflow:custom'}, {'skills': ['skill:research']}, {'mcp': ['mcp_lookup']}):
        with pytest.raises(ValueError, match='catalog unavailable'):
            service.execute('update', 'heron', 'chat', 'Name', '', {**policy, **selection})
    assert service.execute('personas', 'heron') == []


CATALOG_POLICY = {'avatar': 'bot', 'model': 'deerflow:custom', 'skills': [], 'tools': []}


class SlowCatalog:
    """A catalog whose calls wait until the test releases them."""

    def __init__(self):
        self.entered, self.release = threading.Event(), threading.Event()
        self.calls, self.refusal = [], None
        self.mcp = SimpleNamespace(revoke=lambda root: None)

    def wait(self, call):
        self.calls.append(call)
        self.entered.set()
        assert self.release.wait(20)
        if self.refusal:
            raise ValueError(self.refusal)

    def options(self):
        self.wait('options')
        return {'models': [{'id': 'custom'}]}

    def resolve(self, policy):
        self.wait('resolve')
        return {}

    def close(self):
        self.release.set()


@pytest.fixture
def slow():
    """A served host with the stopped Bots heron and crane. `slow.ask` sends a command in its own thread."""
    with tempfile.TemporaryDirectory(dir='/tmp') as state:
        control = str(Path(state) / 'control.sock')
        with host.Server(control, host.Handler) as server:
            service = server.host = Host(Path(state), FakeUnit, idle=0, pump=Answers)
            catalog = service.catalog = SlowCatalog()
            service.execute('register', 'heron', 'chat', 'Heron', '')
            service.execute('register', 'crane', 'other')
            thread = threading.Thread(target=server.serve_forever, args=(.01,))
            thread.start()

            def request(*command):
                with socket.socket(socket.AF_UNIX) as client:
                    client.settimeout(10)
                    client.connect(control)
                    client.sendall(json.dumps(command).encode() + b'\n')
                    return json.loads(client.makefile().readline())

            with ThreadPoolExecutor() as pool:
                def ask(*command):
                    answer = pool.submit(request, *command)
                    until(lambda: catalog.entered.is_set() or answer.done(), timeout=5)
                    return answer

                try:
                    yield SimpleNamespace(server=server, service=service, catalog=catalog, request=request, ask=ask)
                finally:
                    with server.commands:
                        server.closing = True
                    catalog.release.set()
                    server.shutdown()
                    thread.join()
                    service.close()


def heron(service):
    return next(row for row in service.execute('status') if row['bot'] == 'heron')


@pytest.mark.parametrize('command', [
    ['options'], ['desk', None, ['options']], ['register', 'new', 'third', 'New', '', CATALOG_POLICY],
    ['desk', None, ['register', 'new', 'third', 'New', '', CATALOG_POLICY]],
    ['update', 'heron', 'chat', 'Edit', '', CATALOG_POLICY], ['desk', None, ['update', 'heron', 'chat', 'Edit', '', CATALOG_POLICY]]])
def test_a_slow_catalog_holds_up_only_its_own_command(slow, monkeypatch, command):
    if command[:1] == ['desk'] and command[2][0] == 'update':
        command = ['desk', None, [*command[2], heron(slow.service)['config_version']]]
    ticks, tick = [], slow.service.tick
    monkeypatch.setattr(slow.service, 'tick', lambda: (ticks.append(1), tick()))
    answer = slow.ask(*command)
    assert slow.catalog.entered.is_set()
    seen = len(ticks)
    until(lambda: len(ticks) > seen + 2, timeout=5)
    assert slow.request('send', 'other', '1', 'hi')['seq'] == 1
    until(lambda: slow.request('receipt', 'crane', 1)['reply'] == 'ok', timeout=5)
    assert {row['bot'] for row in slow.request('status')} == {'heron', 'crane'} and not answer.done()
    slow.catalog.release.set()
    result = answer.result(timeout=5)
    assert 'error' not in result and len(slow.catalog.calls) == 1
    if 'update' in str(command):
        worker = slow.service.pumps['heron']
        assert heron(slow.service)['policy'] == worker.runtime.policy == CATALOG_POLICY and type(worker.runtime.policy) is dict
    elif 'register' in str(command):
        assert slow.service.pumps['new'].runtime.policy == CATALOG_POLICY
    else:
        assert result['models'] == [{'id': 'custom'}]


def replace_heron(slow):
    slow.request('delete', 'heron', 'chat')
    until(lambda: 'heron' not in slow.service.pumps, timeout=5)
    assert 'error' not in slow.request('register', 'heron', 'chat', 'Second', '')


@pytest.mark.parametrize('desk', [False, True])
@pytest.mark.parametrize('change', ['profile', 'registration', 'mail', 'busy', 'delete'])
def test_an_update_is_checked_again_after_a_slow_catalog(slow, monkeypatch, change, desk):
    command = ['update', 'heron', 'chat', 'Late', '', CATALOG_POLICY]
    if desk or change == 'profile':
        command.append(heron(slow.service)['config_version'])
    answer = slow.ask(*(['desk', None, command] if desk else command))
    assert slow.catalog.entered.is_set()
    if change == 'profile':
        assert 'error' not in slow.request('update', 'heron', 'chat', 'First', '', {**CATALOG_POLICY, 'model': 'fixture'})
    elif change == 'registration':
        replace_heron(slow)
    elif change == 'mail':
        monkeypatch.setattr(slow.service.pumps['heron'], 'refusal', lambda: 'not verified')
        assert slow.request('send', 'chat', '1', 'hi')['seq'] == 1
    elif change == 'busy':
        monkeypatch.setattr(slow.service.pumps['heron'], 'phase', 'busy')
    else:
        slow.request('delete', 'heron', 'chat')
    slow.catalog.release.set()
    result = answer.result(timeout=5)
    assert result['error']
    if desk and change in ('profile', 'registration'):
        assert result['stale']
    assert slow.catalog.calls == ['resolve']
    assert 'Late' not in [row['display_name'] for row in slow.service.execute('status')]


@pytest.mark.parametrize('desk', [False, True])
def test_a_catalog_update_does_not_read_the_policy_of_another_bot(service, desk):
    service.catalog = SlowCatalog()
    service.catalog.release.set()
    service.execute('register', 'crane', 'other', 'Crane', '')
    command = ['update', 'heron', 'chat', 'Edit', '', CATALOG_POLICY]
    if desk:
        command = ['desk', None, [*command, service.store.config_versions()['heron']]]
    service.store.db.execute("UPDATE profiles SET policy='{' WHERE bot='crane'")
    with pytest.raises(json.JSONDecodeError):
        service.store.catalog()
    finish = service.prepare(command)()
    assert finish() == {'bot': 'heron', 'route': 'chat'}
    assert service.catalog.calls == ['resolve'] and service.pumps['heron'].runtime.policy == CATALOG_POLICY
    assert service.registration_id('heron') == service.pumps['heron'].registration_id
    assert service.registration_id('crane') == service.pumps['crane'].registration_id
    assert service.registration_id('unknown') is None


def test_a_malformed_policy_of_one_running_bot_does_not_end_the_server_loop(slow, monkeypatch):
    service, policy = slow.service, {**CATALOG_POLICY, 'model': 'fixture'}
    assert 'error' not in slow.request('update', 'crane', 'other', 'Crane', '', policy)
    ticks, tick, pumps = [], service.tick, dict(service.pumps)
    monkeypatch.setattr(service, 'tick', lambda: (tick(), ticks.append(1)))
    with service.store.lock:
        assert service.store.db.execute("UPDATE profiles SET policy='{' WHERE bot='crane'").rowcount == 1
    with pytest.raises(json.JSONDecodeError):
        service.store.catalog()
    seen = len(ticks)
    until(lambda: len(ticks) > seen + 2, timeout=5)
    slow.catalog.release.set()
    assert slow.request('update', 'heron', 'chat', 'Edit', '', CATALOG_POLICY) == {'bot': 'heron', 'route': 'chat'}
    assert slow.catalog.calls == ['resolve'] and pumps['heron'].runtime.policy == CATALOG_POLICY
    assert slow.request('alarm', 'heron', 'due', 0, 'wake') == {'scheduled': 'due'}
    until(lambda: slow.request('receipt', 'heron', 1).get('reply') == 'ok', timeout=5)
    receipt = slow.request('receipt', 'heron', 1)
    assert (receipt['source'], receipt['event_id'], receipt['text']) == ('alarm', 'due', 'wake')
    assert slow.request('send', 'other', '1', 'hi') == {'bot': 'crane', 'seq': 1}
    until(lambda: slow.request('receipt', 'crane', 1).get('reply') == 'ok', timeout=5)
    with pytest.raises(json.JSONDecodeError):
        service.build(pumps['crane'].registration_id)
    assert pumps['crane'].runtime.policy == policy
    seen = len(ticks)
    until(lambda: len(ticks) > seen + 2, timeout=5)
    assert service.pumps == pumps and all(worker.is_alive() for worker in pumps.values())


class ItemRoute:
    """The Item route of every FakeUnit. It records what reaches a unit or stops it, and can hold or fail a request."""

    def __init__(self):
        self.seen, self.failure = [], None
        self.entered, self.release = threading.Event(), threading.Event()
        self.release.set()

    def items(self, unit, change=None):
        self.seen.append((unit.root.name, change))
        self.entered.set()
        assert self.release.wait(20)
        if self.failure:
            raise self.failure
        return [] if change is None else {'id': 'one', **change}


@pytest.fixture
def visited(slow, monkeypatch):
    """The served host of `slow`, whose units have an Item route. `visited.later` sends a command in its own thread."""
    route, pause = ItemRoute(), FakeUnit.pause
    monkeypatch.setattr(FakeUnit, 'items', lambda unit, change=None: route.items(unit, change), raising=False)
    monkeypatch.setattr(FakeUnit, 'pause', lambda unit: (route.seen.append((unit.root.name, 'pause')), pause(unit)))
    with ThreadPoolExecutor() as pool:
        try:
            yield SimpleNamespace(service=slow.service, request=slow.request, route=route, worker=slow.service.pumps['heron'],
                                  later=lambda *command: pool.submit(slow.request, *command))
        finally:
            route.release.set()


def changes(visited):
    return [(bot, change) for bot, change in visited.route.seen if change != 'pause']


def test_item_commands_wake_a_sleeping_unit_without_a_message(visited):
    assert visited.request('items', 'heron') == []
    assert visited.request('item', 'heron', 'create', 'key-1', 'Ship') == {'id': 'one', 'key': 'key-1', 'action': 'create', 'title': 'Ship'}
    asked = {'key': 'key-2', 'action': 'move', 'id': 'one', 'revision': 1, 'state': 'needs_you', 'prompt': 'Now?'}
    for revision in ('1', 1):
        assert visited.request('item', 'heron', 'move', 'key-2', 'one', revision, 'needs_you', 'Now?') == asked
    assert 'prompt' not in visited.request('item', 'heron', 'move', 'key-3', 'one', '2', 'waiting')
    until(lambda: visited.worker.phase == 'stopped', timeout=5)
    boots, sent = visited.worker.runtime.boots, len(changes(visited))
    for command in (['items'], ['items', 'heron', 'all'], ['item', 'heron', 'create', 'key-4'], ['item', 'heron', 'delete', 'key-4', 'one'],
                    ['item', 'heron', 'move', 'key-4', 'one', '-1', 'done'], ['item', 'heron', 'move', 'key-4', 'one', '1', 'done', 'a', 'b']):
        assert visited.request(*command)['error']
    for invalid in (True, False, -1, 10**18):
        assert visited.request('item', 'heron', 'move', 'key-4', 'one', invalid, 'done')['error']
    assert visited.request('items', 'unknown') == {'error': 'unknown bot'}
    for command in (['items', 'heron'], ['items', 'heron', 'chat'], ['item', 'heron', 'chat', 'v', 'delete', 'key-4'], ['items', [], 'chat', 'v']):
        assert visited.request('desk', None, command) == {'failure': 'invalid', 'sent': False}
    assert visited.request('desk', 'someone', ['items', 'heron', 'chat', 'v']) == {'failure': 'invalid', 'sent': False}
    row = heron(visited.service)
    assert (row['tail'], row['imported'], row['ack'], row['error']) == (0, 0, 0, None)
    assert boots >= 1 and visited.worker.runtime.boots == boots and len(changes(visited)) == sent


def test_an_item_request_holds_up_only_its_own_bot_and_no_stop_overlaps_it(visited):
    visited.route.release.clear()
    answer = visited.later('items', 'heron')
    assert visited.route.entered.wait(5)
    assert visited.request('send', 'chat', '1', 'hi')['seq'] == 1
    assert visited.request('send', 'other', '1', 'hi')['seq'] == 1
    until(lambda: visited.request('receipt', 'crane', 1)['reply'] == 'ok', timeout=5)
    assert {row['bot'] for row in visited.request('status')} == {'heron', 'crane'}
    assert not answer.done() and visited.service.store.receipt('heron', 1)['reply'] is None
    assert ('heron', 'pause') not in visited.route.seen
    visited.route.release.set()
    assert answer.result(5) == []
    until(lambda: visited.request('receipt', 'heron', 1)['reply'] == 'ok', timeout=5)
    until(lambda: ('heron', 'pause') in visited.route.seen, timeout=5)


def test_a_late_item_request_is_withdrawn_or_reported_as_unknown(visited, monkeypatch):
    monkeypatch.setattr(host, 'VISIT_WAIT', .1)
    monkeypatch.setattr(host, 'VISIT_ANSWER', .1)
    started, finish, attempt = threading.Event(), threading.Event(), visited.worker.attempt

    def turn(event):
        started.set()
        assert finish.wait(20)
        return attempt(event)

    monkeypatch.setattr(visited.worker, 'attempt', turn)
    visited.request('send', 'chat', '1', 'hi')
    assert started.wait(5)
    for _ in range(pump.MAX_VISITS + 1):
        assert 'phase busy' in (error := visited.request('item', 'heron', 'create', 'key-1', 'Ship')['error']) and 'nothing was sent' in error
    finish.set()
    until(lambda: visited.worker.phase == 'stopped', timeout=5)
    assert changes(visited) == []
    monkeypatch.setattr(host, 'VISIT_WAIT', 5)
    visited.route.release.clear()
    answer = visited.later('item', 'heron', 'create', 'key-1', 'Ship')
    assert visited.route.entered.wait(5)
    waiting = [visited.worker.ask_items() for _ in range(pump.MAX_VISITS)]
    assert 'already wait' in visited.request('items', 'heron')['error']
    assert 'outcome is unknown' in answer.result(10)['error']
    visited.route.release.set()
    assert [future.result(5) for future in waiting] == [[]] * pump.MAX_VISITS


def test_a_failed_item_wake_leaves_the_bot_asleep_and_an_unconfirmed_stop_blocks_it(visited, monkeypatch):
    unit = visited.worker.runtime
    monkeypatch.setattr(unit, 'provision', lambda: (_ for _ in ()).throw(RuntimeError('no volume')), raising=False)
    refused = visited.request('items', 'heron')['error']
    assert 'did not start: no volume; nothing was sent' in refused
    row = until(lambda: (row := heron(visited.service))['phase'] == 'stopped' and row, timeout=5)
    assert visited.worker.is_alive() and row['error'] is None and not visited.worker.provision_refused
    unit.fail_pause = 2
    assert 'no volume' in visited.request('items', 'heron')['error']
    visited.worker.join(5)
    row = heron(visited.service)
    assert row['phase'] == 'blocked' and row['stop_token']
    assert 'stop not confirmed' in visited.request('items', 'heron')['error']
    monkeypatch.undo()
    monkeypatch.setattr(FakeUnit, 'items', lambda unit, change=None: ['awake'], raising=False)
    assert visited.request('confirm-stop', 'heron', row['stop_token']) == {'confirming_stop': 'heron'}
    assert visited.request('items', 'heron') == ['awake']


@pytest.mark.parametrize(('failure', 'boots'), [(httpx.ConnectError('gone'), 2), (httpx.ReadTimeout('slow'), 1), (ValueError('bad body'), 1)])
def test_only_a_unit_that_cannot_be_reached_is_stopped_after_an_item_request(visited, failure, boots):
    visited.worker.idle, visited.route.failure = 600, failure
    error = visited.request('item', 'heron', 'create', 'key-1', 'Ship')['error']
    assert type(failure).__name__ in error and 'repeat the same command with the same key' in error
    visited.route.failure = None
    assert visited.request('item', 'heron', 'create', 'key-1', 'Ship')['key'] == 'key-1'
    assert visited.worker.runtime.boots == boots and visited.worker.is_alive()


def test_a_delete_refuses_the_item_requests_that_were_not_sent(visited):
    visited.route.release.clear()
    sent = visited.later('items', 'heron')
    assert visited.route.entered.wait(5)
    waiting = visited.later('item', 'heron', 'create', 'key-1', 'Ship')
    until(lambda: visited.worker.visits, timeout=5)
    assert visited.request('delete', 'heron') == {'deleting': 'heron'}
    assert visited.request('items', 'heron') == {'error': 'unknown bot'}
    visited.route.release.set()
    assert sent.result(5) == [] and 'nothing was sent' in waiting.result(5)['error']
    until(lambda: 'heron' not in visited.service.pumps, timeout=5)
    assert changes(visited) == [('heron', None)]
    with pytest.raises(RuntimeError, match='nothing was sent'):
        visited.worker.ask_items()


def test_an_item_wake_and_a_profile_update_exclude_each_other(visited, monkeypatch):
    worker, waking, booted, proceed = visited.worker, threading.Event(), threading.Event(), threading.Event()
    names, admit_wake = [], worker.admit_wake

    def resume():
        names.append(worker.runtime.display_name)
        booted.set()
        assert proceed.wait(20)

    monkeypatch.setattr(worker.runtime, 'resume', resume, raising=False)
    monkeypatch.setattr(worker, 'admit_wake', lambda: (admit_wake(), waking.set())[0])
    policy = {**CATALOG_POLICY, 'model': 'fixture'}
    with worker.profile:
        answer = visited.later('items', 'heron')
        assert waking.wait(5)
        assert not booted.wait(.2) and worker.phase == 'stopped'
        worker.runtime.display_name = 'Renamed'
    assert booted.wait(5) and names == ['Renamed']
    assert visited.request('update', 'heron', 'chat', 'Late', '', policy) == {'error': 'bot must be stopped'}
    proceed.set()
    assert answer.result(5) == []


@pytest.mark.parametrize(('status', 'body', 'expected'), [
    (200, b'[]', []),
    (409, b'{"detail": "stale revision: the Item is at 3"}', {'error': 'stale revision: the Item is at 3', 'status': 409}),
    (404, b'{"detail": "Not Found"}', {'error': 'Not Found', 'status': 404}),
    (200, b'{}', None), (200, b'["\\ud800"]', None), (200, b'[' * 100_000, None), (200, b'["' + b'x' * 300_000 + b'"]', None),
    (409, b'{"detail": 7}', None), (500, b'{"detail": "text"}', None), (302, b'[]', None)])
def test_only_a_bounded_well_formed_item_answer_is_passed_on(unit, status, body, expected):
    class Route(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(status)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except OSError:
                pass

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Route)
    threading.Thread(target=server.serve_forever, args=(.02,), daemon=True).start()
    unit.headers = {}
    unit.client = httpx.Client(base_url=f'http://127.0.0.1:{server.server_port}', trust_env=False)
    try:
        if expected is None:
            with pytest.raises(ValueError, match='without a usable body|too long'):
                unit.items()
        else:
            assert unit.items() == expected
        assert unit.child.poll() is None
    finally:
        server.shutdown()
        server.server_close()


def test_a_trickled_item_answer_ends_the_gateway(unit):
    class Trickle(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            try:
                self.wfile.write(b'HTTP/1.1 200 OK\r\nX-Slow: ')
                while unit.child.poll() is None:
                    self.wfile.write(b'x')
                    time.sleep(.05)
            except OSError:
                pass

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Trickle)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    unit.headers = {}
    unit.client = httpx.Client(base_url=f'http://127.0.0.1:{server.server_port}', trust_env=False)
    started = time.monotonic()
    with pytest.raises(httpx.TransportError):
        unit.items(limit=.5)
    assert time.monotonic() - started < 5 and unit.child.wait(timeout=5) < 0
    server.shutdown()
    server.server_close()


def test_a_retry_that_cannot_build_its_worker_changes_nothing_until_the_profile_is_repaired(slow, monkeypatch):
    service, policy = slow.service, {**CATALOG_POLICY, 'model': 'fixture'}
    blocked, crane = service.pumps['heron'], service.pumps['crane']

    def fail(event):
        service.store.record_import('heron', event['seq'], 'failed-run')
        raise RuntimeError('failed run')

    def orphans():
        with service.store.lock:
            return [tuple(row) for row in service.store.db.execute('SELECT bot,seq,attempt,run_id FROM orphans')]

    monkeypatch.setattr(blocked, 'attempt', fail)
    slow.request('send', 'chat', '1', 'first')
    slow.request('send', 'chat', '2', 'second')
    blocked.join(5)
    token = heron(service)['retry_token']
    held, receipt = dict(service.store.pending('heron')), service.store.receipt('heron', 1)
    assert held['run_id'] == 'failed-run'
    ticks, tick = [], service.tick
    monkeypatch.setattr(service, 'tick', lambda: (tick(), ticks.append(1)))
    with service.store.lock:
        assert service.store.db.execute("UPDATE profiles SET policy='{' WHERE bot='heron'").rowcount == 1
    for command in (['retry', 'heron', 'chat', token], ['desk', None, ['retry', 'heron', 'chat', token]]):
        assert 'property name' in slow.request(*command)['error']
        assert service.pumps == {'heron': blocked, 'crane': crane}
        assert blocked.recoverable() and blocked.retry_token == token
        assert dict(service.store.pending('heron')) == held and service.store.receipt('heron', 1) == receipt
        assert orphans() == []
    seen = len(ticks)
    until(lambda: len(ticks) > seen + 2, timeout=5)
    assert slow.request('send', 'other', '1', 'hi') == {'bot': 'crane', 'seq': 1}
    until(lambda: slow.request('receipt', 'crane', 1).get('reply') == 'ok', timeout=5)

    assert slow.request('update', 'heron', 'chat', 'Heron', '', policy) == {'bot': 'heron', 'route': 'chat'}
    assert 'error' in slow.request('retry', 'heron', 'wrong', token)
    assert service.pumps['heron'] is blocked and dict(service.store.pending('heron')) == held and orphans() == []
    assert slow.request('retry', 'heron', 'chat', token) == {'retrying': 'heron'}
    assert 'stale retry' in slow.request('retry', 'heron', 'chat', token)['error']
    until(lambda: slow.request('receipt', 'heron', 2).get('reply') == 'ok', timeout=5)
    assert [service.store.receipt('heron', seq)['attempt'] for seq in (1, 2)] == [held['attempt'] + 1, 1]
    assert orphans() == [('heron', 1, held['attempt'], 'failed-run')]
    replacement = service.pumps['heron']
    assert replacement.runtime is not blocked.runtime and replacement.runtime.policy == policy
    assert replacement.registration_id == blocked.registration_id and service.pumps['crane'] is crane


def test_a_malformed_policy_stops_a_starting_host_before_any_worker(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'chat', 'Heron', '', CATALOG_POLICY)
    store.register('crane', 'other', 'Crane', '', CATALOG_POLICY)
    store.db.execute("UPDATE profiles SET policy='{' WHERE bot='crane'")
    store.close()
    started = []

    class Recorded(Answers):
        def start(self):
            started.append(self.bot)

    with pytest.raises(json.JSONDecodeError):
        Host(tmp_path, FakeUnit, idle=0, pump=Recorded)
    assert started == []


@pytest.mark.parametrize('command', [
    ['register', 'new', 'third', 'New', '', CATALOG_POLICY], ['update', 'heron', 'chat', 'Late', '', CATALOG_POLICY], ['options']])
def test_a_host_that_stops_during_a_slow_catalog_call_commits_nothing(slow, command):
    answer = slow.ask(*command)
    assert slow.catalog.entered.is_set()
    with slow.server.commands:
        slow.server.closing = True
    slow.catalog.release.set()
    assert answer.result(timeout=5) == {'error': 'host stopping'}
    assert {row['bot']: row['display_name'] for row in slow.service.execute('status')} == {'heron': 'Heron', 'crane': ''}


def test_concurrent_registrations_of_one_name_commit_once(slow):
    command = ['register', 'new', 'third', 'New', '', CATALOG_POLICY]
    answers = [slow.ask(*command), slow.ask(*command)]
    until(lambda: len(slow.catalog.calls) == 2, timeout=5)
    slow.catalog.release.set()
    results = [answer.result(timeout=5) for answer in answers]
    assert sorted('error' in result for result in results) == [False, True]


def test_a_refused_command_makes_no_catalog_call_and_a_refused_selection_commits_nothing(slow, monkeypatch):
    late = ['update', 'heron', 'chat', 'Late', '', CATALOG_POLICY]
    for command in (['desk', 'account', ['options']], ['desk', 'account', ['register', 'new', 'third', 'New', '', CATALOG_POLICY]],
                    ['desk', None, late], ['desk', None, ['register-for', 'account', *late[1:]]],
                    ['register', 'new', 'third', 'New', '', {'model': 'deerflow:custom'}],
                    ['update', 'heron', 'chat', 'Late', '', {**CATALOG_POLICY, 'tools': ['bash']}]):
        assert slow.request(*command)['error']
    with monkeypatch.context() as owned:
        owned.setattr(slow.service, 'owners', object())
        assert slow.request('desk', 'account', [*late, 'version']) == {'error': 'unknown bot'}
    assert slow.catalog.calls == []
    slow.catalog.refusal = 'unknown DeerFlow model'
    slow.catalog.release.set()
    assert slow.request(*late) == {'error': 'unknown DeerFlow model'}
    assert slow.catalog.calls == ['resolve'] and heron(slow.service)['display_name'] == 'Heron'


def test_host_model_policy_survives_restart(tmp_path, monkeypatch):
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'key')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', 'http://127.0.0.1:9/v1')
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    policy = {'avatar': 'star', 'model': 'host', 'skills': ['plan'], 'tools': ['read_file']}
    first = Host(tmp_path)
    try:
        assert first.execute('options')['model'] == 'model-a'
        first.execute('register', 'brief', 'chat', 'Brief', '', policy)
        assert first.pumps['brief'].runtime.policy == policy
        policy['avatar'] = 'owl'
        first.execute('update', 'brief', 'chat', 'Edit', '', policy)
    finally:
        first.close()
    resumed = Host(tmp_path)
    try:
        assert resumed.pumps['brief'].runtime.policy == policy
        assert resumed.execute('status')[0]['display_name'] == 'Edit'
    finally:
        resumed.close()


def test_profile_reaches_only_its_own_boot_after_restart(tmp_path, monkeypatch):
    first = Host(tmp_path)
    try:
        first.execute('register', 'brief', 'chat', '简报助手', '按项目分类。\n用中文。')
        first.execute('register', 'legacy', 'other')
    finally:
        first.close()
    resumed = Host(tmp_path)
    try:
        status = {row['bot']: row for row in resumed.execute('status')}
        assert status['brief']['display_name'] == '简报助手'
        assert status['brief']['instructions'] == '按项目分类。\n用中文。'
        assert status['legacy']['display_name'] == status['legacy']['instructions'] == ''
        boots = []

        def launch(env, port, log):
            boots.append(env)
            raise Refused

        for bot in ('brief', 'legacy'):
            unit = resumed.pumps[bot].runtime
            monkeypatch.setattr(unit, '_launch', launch)
            unit.provision()
            unit.attach_volume()
            with pytest.raises(Refused):
                unit.resume()
            unit.pause()
        assert boots[0]['BOT_DISPLAY_NAME'] == '简报助手'
        assert boots[0]['BOT_INSTRUCTIONS'] == '按项目分类。\n用中文。'
        assert 'BOT_DISPLAY_NAME' not in boots[1] and 'BOT_INSTRUCTIONS' not in boots[1]
    finally:
        resumed.close()


def test_a_consumer_that_ends_before_it_reads_the_job_is_replayed(tmp_path):
    class Early(host.Pump):
        def before_send(self, child, event):
            assert os.getpgid(child.pid) != os.getpgrp()
            child.kill()
            child.wait()

    store = Control(tmp_path)
    try:
        store.register('heron', 'chat')
        store.accept('chat', '1', 'hi')
        unit = FakeUnit(tmp_path / 'unit')
        unit.url, unit.headers = 'http://127.0.0.1:1', {}
        with httpx.Client() as unit.client:
            assert Early(store, 'heron', unit, 0).attempt(store.pending('heron')) is False  # the pump sends it again
        assert store.catalog()[0]['imported'] == 0 and store.pending('heron')['run_id'] is None
    finally:
        store.close()


def test_a_consumer_that_ends_after_the_import_is_replayed(tmp_path):
    class Ledger(Control):
        def record_import(self, *args):
            super().record_import(*args)
            late.kill()  # the import is stored, and the consumer never reads `imported`
            late.wait()

    class Late(host.Pump):
        def after_create(self, child, event, run_id):
            nonlocal late
            late = child

    late, store = None, Ledger(tmp_path)
    try:
        store.register('heron', 'chat')
        store.accept('chat', '1', 'hi')
        unit = FakeUnit(tmp_path / 'unit')
        unit.url, unit.headers = 'http://127.0.0.1:1', {}
        with httpx.Client() as unit.client:
            event = dict(store.pending('heron'), run_id='run-1')  # the consumer reports a known Run without a request
            assert Late(store, 'heron', unit, 0).attempt(event) is False
        assert store.catalog()[0]['imported'] == 1 and store.pending('heron')['run_id'] == 'run-1'
    finally:
        store.close()


def test_a_failed_drain_does_not_block_the_next_message(service):
    pump = service.pumps['heron']
    for seq in (1, 2):
        service.execute('send', 'chat', str(seq), 'hi')
        until(lambda seq=seq: pump.phase == 'stopped' and service.store.catalog()[0]['ack'] == seq, timeout=5)
    assert pump.drained == 'failed: ConnectError' and pump.runtime.boots == 2 and pump.is_alive()


def fall_due(service, name, due):
    service.store.db.execute('UPDATE alarms SET due=? WHERE event_id=(SELECT rule FROM crons WHERE name=?)', (due, name))


def test_a_cron_wakes_a_stopped_bot_each_time_and_not_after_a_restart(tmp_path):
    service = Host(tmp_path, FakeUnit, idle=0, pump=Answers)
    try:
        service.execute('register', 'heron', 'chat')
        added = service.execute('cron', 'heron', 'daily', '0 9 * * *', 'brief')
        assert service.execute('crons', 'heron') == [added] and added['next'].endswith('T09:00Z')
        pump = service.pumps['heron']
        for boot in (1, 2):
            assert pump.phase == 'stopped'
            fall_due(service, 'daily', 60 * boot)
            service.tick()
            service.tick()
            until(lambda boot=boot: pump.phase == 'stopped' and service.store.catalog()[0]['ack'] == boot, timeout=5)
            receipt = service.store.receipt('heron', boot)
            assert (receipt['source'], receipt['text'], receipt['reply']) == ('cron', 'brief', 'ok') and pump.runtime.boots == boot
    finally:
        service.close()
    resumed = Host(tmp_path, FakeUnit, idle=0, pump=Answers)
    try:
        resumed.tick()
        row, = resumed.execute('status')
        assert (row['tail'], row['ack']) == (2, 2) and row['alarm'] > time.time() and resumed.execute('crons', 'heron') == [added]
        assert resumed.execute('cancel-cron', 'heron', 'daily') == {'cancelled': 'daily'}
        assert resumed.execute('crons', 'heron') == [] and resumed.execute('status')[0]['alarm'] is None
        assert resumed.pumps['heron'].runtime.boots == 0
    finally:
        resumed.close()


def test_a_cron_does_not_wake_a_bot_whose_owner_is_refused(service):
    pump = service.pumps['heron']
    pump.refusal = lambda: 'not verified'
    service.execute('cron', 'heron', 'often', '* * * * *', 'tick')
    for due in (60, 120):
        fall_due(service, 'often', due)
        service.tick()
    until(lambda: pump.held, timeout=5)
    assert pump.runtime.boots == 0 and service.store.catalog()[0]['tail'] == 1 and service.store.pending('heron')['run_id'] is None


def test_only_the_operator_manages_crons(service):
    service.execute('cron', 'heron', 'daily', '0 9 * * *', 'brief')
    for command in (['cron', 'heron', 'other', '0 9 * * *', 'brief'], ['crons', 'heron'], ['cancel-cron', 'heron', 'daily']):
        with pytest.raises(ValueError, match='not a desk command'):
            service.as_desk(None, command)
        with pytest.raises(ValueError, match='bad ingress command'):
            service.ingress(command)
    for command in (['cron', 'heron', 'other', '0 9 * * *'], ['cron', 'heron', 'other', ['*'] * 5, 'brief'], ['crons'], ['cancel-cron', 'heron']):
        with pytest.raises(ValueError, match='expected options'):
            service.execute(*command)
    assert [rule['name'] for rule in service.execute('crons', 'heron')] == ['daily']


def bound_rule(service):
    rule = 'a' * 32
    folder = service.root / 'webhook'
    folder.mkdir()
    (folder / f'{rule}.json').write_text(json.dumps({'bot': 'heron', 'route': 'chat', 'secret_file': '/unused',
                                                     'registration_id': service.store.registration_id('heron')}))
    return rule


def test_a_wait_wakes_a_stopped_bot_once_and_not_after_a_restart(tmp_path):
    service = Host(tmp_path, FakeUnit, idle=0, pump=Answers)
    try:
        service.execute('register', 'heron', 'chat')
        rule, pump = bound_rule(service), service.pumps['heron']
        for name in ('deploy', 'overdue'):
            service.execute('wait', 'heron', name, rule, 'continue')
        assert pump.phase == 'stopped' and pump.runtime.boots == 0
        command = ['webhook-send', 'heron', 'chat', service.store.registration_id('heron'), rule + ':one', 'passed']
        service.execute('cancel-wait', 'heron', 'overdue')
        assert service.ingress(command) == {'bot': 'heron', 'seq': 1}
        until(lambda: pump.phase == 'stopped' and service.store.catalog()[0]['ack'] == 2, timeout=5)
        assert [service.store.receipt('heron', seq)['source'] for seq in (1, 2)] == ['webhook', 'wait']
        service.execute('wait', 'heron', 'overdue', rule, 'continue')
    finally:
        service.close()
    ledger = sqlite3.connect(tmp_path / 'control.db')
    with ledger:
        ledger.execute('UPDATE alarms SET due=60')
    ledger.close()
    for boots in (1, 0):
        resumed = Host(tmp_path, FakeUnit, idle=0, pump=Answers)
        try:
            pump = resumed.pumps['heron']
            assert resumed.ingress(command) == {'bot': 'heron', 'seq': 1}
            until(lambda resumed=resumed: resumed.store.catalog()[0]['ack'] == 3, timeout=5)
            resumed.tick()
            assert resumed.store.receipt('heron', 3)['text'] == '{"wait": "overdue", "match_confirmed": false}\ncontinue'
            assert resumed.store.catalog()[0]['tail'] == 3 and resumed.execute('waits', 'heron') == [] and pump.runtime.boots == boots
        finally:
            resumed.close()


def test_a_wait_does_not_wake_a_bot_whose_owner_is_refused(service):
    pump = service.pumps['heron']
    pump.refusal = lambda: 'not verified'
    service.execute('wait', 'heron', 'deploy', bound_rule(service), 'continue')
    service.store.db.execute('UPDATE alarms SET due=60')
    service.tick()
    until(lambda: pump.held, timeout=5)
    assert pump.runtime.boots == 0 and service.store.catalog()[0]['tail'] == 1 and service.store.pending('heron')['run_id'] is None


def test_only_the_operator_manages_waits(service):
    rule = bound_rule(service)
    service.execute('wait', 'heron', 'deploy', rule, 'continue', '3600')
    for command in (['wait', 'heron', 'other', rule, 'continue'], ['waits', 'heron'], ['cancel-wait', 'heron', 'deploy']):
        with pytest.raises(ValueError, match='not a desk command'):
            service.as_desk(None, command)
        with pytest.raises(ValueError, match='bad ingress command'):
            service.ingress(command)
    for command in (['wait', 'heron', 'other', rule], ['wait', 'heron', 'other', rule, 'continue', '60', '60'], ['waits'], ['cancel-wait', 'heron']):
        with pytest.raises(ValueError, match='expected options'):
            service.execute(*command)
    with pytest.raises(ValueError, match='invalid literal'):
        service.execute('wait', 'heron', 'other', rule, 'two', 'words')
    assert [wait['name'] for wait in service.execute('waits', 'heron')] == ['deploy']


def test_idle_stop_recovers_after_confirmed_second_pause(service):
    pump = service.pumps['heron']
    pump.runtime.fail_pause = 1
    service.execute('send', 'chat', '1', 'hi')
    until(lambda: pump.phase == 'stopped' and service.store.catalog()[0]['ack'] == 1, timeout=5)
    assert pump.is_alive() and pump.error is None
    service.execute('send', 'chat', '2', 'next')
    until(lambda: service.store.receipt('heron', 2)['reply'] == 'ok', timeout=5)
    assert pump.runtime.boots == 2


def test_recheck_idle_stop_reuses_runtime_and_fences_queued_mail(service):
    pump = service.pumps['heron']
    pump.runtime.fail_pause = 3
    service.execute('send', 'chat', '1', 'hi')
    pump.join(5)
    token = service.execute('status')[0]['stop_token']
    service.execute('send', 'chat', '2', 'next')
    with pytest.raises(ValueError):
        service.execute('confirm-stop', 'heron', 'stale')
    service.execute('confirm-stop', 'heron', token)
    service.pumps['heron'].join(5)
    assert service.store.catalog()[0]['ack'] == 1 and pump.runtime.boots == 1
    with pytest.raises(ValueError):
        service.execute('confirm-stop', 'heron', token)
    service.execute('confirm-stop', 'heron', service.execute('status')[0]['stop_token'])
    until(lambda: service.store.receipt('heron', 2)['reply'] == 'ok', timeout=5)
    assert service.pumps['heron'].runtime is pump.runtime and pump.runtime.boots == 2
    assert 'stop_token' not in service.execute('status')[0]


def test_a_failed_cleanup_is_reported_and_delete_continues(service):
    pump = service.pumps['heron']
    pump.runtime.fail_pause = 2
    service.execute('send', 'chat', '1', 'hi')
    until(lambda: not pump.is_alive(), timeout=5)
    status, = service.execute('status')
    assert status['phase'] == 'blocked' and 'cleanup' in status['error']
    service.pumps['heron'].runtime.fail_pause = 0
    service.execute('delete', 'heron')
    until(lambda: not service.store.catalog(), timeout=5)


def test_an_operator_can_retry_a_blocked_delete(service, monkeypatch):
    report = pump.traceback.print_exc
    monkeypatch.setattr(pump.traceback, 'print_exc', lambda: (report(), time.sleep(.2)))  # the thread ends late
    service.pumps['heron'].runtime.stuck = True
    service.execute('delete', 'heron')
    until(lambda: service.pumps['heron'].phase == 'blocked', timeout=5)
    assert 'volume' in service.execute('status')[0]['error']
    service.execute('delete', 'heron')  # a new worker with a unit that can be removed
    until(lambda: not service.store.catalog(), timeout=5)
    service.execute('register', 'heron', 'chat')
    service.execute('send', 'chat', '1', 'hi')
    until(lambda: service.tick() or service.store.catalog()[0]['ack'] == 1, timeout=5)  # the server ticks as well


@pytest.fixture(params=['local', 'cloud'])
def built(request, tmp_path):
    """A host with the Bot heron that lists the units it builds. `during` runs once, inside the next construction."""
    service = Host(tmp_path, idle=600, pump=Answers)
    service.built, service.during = [], None

    def enter(unit):
        service.built.append(unit)
        action, service.during = service.during, None
        if action:
            action()

    if request.param == 'cloud':
        cloud = pytest.importorskip('bot_host.cloud.cloud')

        class CloudUnit(FakeUnit, cloud.KubernetesRuntime):
            def __init__(self, root, cluster, store):
                enter(self)
                cloud.KubernetesRuntime.__init__(self, root, cluster, store)

        cluster = SimpleNamespace(namespace='bots', bucket=None, endpoint=None, close=lambda: None)
        cluster.runtime = lambda root, store: CloudUnit(root, cluster, store)
        service.cloud, service.store.cloud = cluster, 'target'
    else:
        class LocalUnit(FakeUnit):
            def __init__(self, root):
                enter(self)
                super().__init__(root)

        service.backend = LocalUnit
    try:
        service.execute('register', 'heron', 'chat', 'Old', 'old instructions')
        yield service
    finally:
        service.close()


def forget(service, replace):
    service.store.begin_delete('heron')
    service.store.finish_delete('heron')
    if replace:
        service.store.register('heron', 'chat', 'New', 'new instructions')


def assert_only_the_catalog_runs(service, replaced):
    """After the next tick: the worker of the replacement with its own profile, or no worker at all."""
    until(lambda: service.tick() or all(worker.registration_id in {row['registration_id'] for row in service.store.catalog()}
                                        for worker in service.pumps.values()), timeout=5)
    service.tick()
    assert list(service.pumps) == (['heron'] if replaced else [])
    if replaced:
        worker, row = service.pumps['heron'], service.store.catalog()[0]
        assert worker.registration_id == row['registration_id'] and worker.is_alive()
        assert (worker.runtime.display_name, worker.runtime.instructions) == ('New', 'new instructions')
        assert not service.cloud or worker.runtime.unit == service.store.cloud_unit('heron')['unit']
        service.execute('send', 'chat', '1', 'hi')
        until(lambda: service.store.receipt('heron', 1)['reply'] == 'ok', timeout=5)


@pytest.mark.parametrize('replaced', [False, True])
def test_a_delete_that_ends_during_a_tick_is_not_undone(built, monkeypatch, replaced):
    ended, read = built.pumps['heron'], built.store.roster

    def stale():
        rows = read()
        monkeypatch.setattr(built.store, 'roster', read)
        built.execute('delete', 'heron')
        ended.join(5)
        assert ended.phase == 'deleted'
        if replaced:
            built.store.register('heron', 'chat', 'New', 'new instructions')
        return rows

    monkeypatch.setattr(built.store, 'roster', stale)
    built.tick()
    assert ended.phase == 'deleted' and len(built.built) == 1 and built.pumps.get('heron') in (None, ended)
    assert_only_the_catalog_runs(built, replaced)


@pytest.mark.parametrize('replaced', [False, True])
@pytest.mark.parametrize('moment', ['before the unit', 'inside the unit', 'after the unit'])
def test_a_registration_that_ends_while_its_worker_is_built_is_not_started(built, monkeypatch, moment, replaced):
    ended = built.pumps.pop('heron')
    ended.shutdown.set()
    ended.join(5)
    if moment == 'inside the unit':
        built.during = lambda: forget(built, replaced)
    else:
        owner, name = (built.store, 'roster') if moment == 'before the unit' else (built, 'worker')
        original = getattr(owner, name)

        def interrupted(*arguments):
            result = original(*arguments)
            monkeypatch.setattr(owner, name, original)
            forget(built, replaced)
            return result

        monkeypatch.setattr(owner, name, interrupted)
    built.tick()
    assert not built.pumps
    assert_only_the_catalog_runs(built, replaced)


def test_a_worker_that_failed_after_its_bot_was_forgotten_does_not_hold_the_name(built, monkeypatch):
    ended, truncate, outcomes = built.pumps['heron'], built.store._truncate_wal, iter([True, False])

    def fail_last():
        if next(outcomes, True):
            return truncate()
        raise sqlite3.OperationalError('disk')

    monkeypatch.setattr(built.store, '_truncate_wal', fail_last)
    built.execute('delete', 'heron')
    ended.join(5)
    assert ended.phase == 'blocked' and not built.store.catalog()
    built.store.register('heron', 'chat', 'New', 'new instructions')
    assert_only_the_catalog_runs(built, True)


def test_a_retry_does_not_reach_the_mail_of_a_later_registration(built, monkeypatch):
    blocked = built.pumps['heron']

    def fail(event):
        raise RuntimeError('failed run')

    monkeypatch.setattr(blocked, 'attempt', fail)
    built.execute('send', 'chat', '1', 'old')
    blocked.join(5)
    token = blocked.retry_token
    assert blocked.recoverable()
    forget(built, replace=True)
    built.execute('send', 'chat', '1', 'hi')
    queued = dict(built.store.pending('heron'))
    with pytest.raises(ValueError, match='stale retry'):
        built.execute('retry', 'heron', 'chat', token)
    assert dict(built.store.pending('heron')) == queued and built.pumps['heron'] is blocked
    assert_only_the_catalog_runs(built, True)


def test_a_unit_that_cannot_be_built_for_a_registered_bot_is_still_an_error(built):
    ended = built.pumps.pop('heron')
    ended.shutdown.set()
    ended.join(5)

    def fail():
        raise TypeError('broken backend')

    built.during = fail
    with pytest.raises(TypeError, match='broken backend'):
        built.tick()


def test_a_stuck_kill_does_not_stall_other_bots(service, monkeypatch):
    release = threading.Event()
    monkeypatch.setattr(FakeUnit, 'kill', lambda self: release.wait(10))
    service.execute('register', 'crane', 'other')
    started = time.monotonic()
    service.execute('delete', 'heron')
    assert service.execute('send', 'other', '1', 'hi') == {'bot': 'crane', 'seq': 1}
    assert time.monotonic() - started < 2
    release.set()


# --- Text of deleted Bots ---------------------------------------------------


def test_delete_resumes_when_a_reader_holds_the_wal(tmp_path):
    store = Control(tmp_path)
    store.db.execute('PRAGMA busy_timeout=50')
    store.register('heron', 'chat')
    store.accept('chat', '1', 'sycamore')
    store.db.execute("INSERT INTO orphans VALUES('heron',1,1,'run-sycamore')")
    reader = sqlite3.connect(tmp_path / 'control.db', isolation_level=None)
    reader.execute('BEGIN')
    reader.execute('SELECT * FROM mail').fetchall()
    store.begin_delete('heron')
    with pytest.raises(RuntimeError, match='another reader'):
        store.finish_delete('heron')
    assert store.deleting('heron')  # still listed, so the operator can retry
    reader.close()
    store.finish_delete('heron')
    assert not store.catalog() and not store.db.execute('SELECT * FROM orphans').fetchall()
    assert not any(b'sycamore' in path.read_bytes() for path in tmp_path.iterdir())
    store.close()


def test_opening_an_old_ledger_clears_its_free_pages(tmp_path):
    store = Control(tmp_path)
    store.db.execute('PRAGMA secure_delete=OFF')
    store.register('heron', 'chat')
    store.accept('chat', '1', 'sycamore ' * 2000)
    store.db.execute('DELETE FROM mail')
    store.db.execute('ALTER TABLE bots DROP COLUMN deleting')
    store.close()
    assert b'sycamore' in (tmp_path / 'control.db').read_bytes()
    Control(tmp_path).close()
    assert b'sycamore' not in (tmp_path / 'control.db').read_bytes()


# --- Cell broker, with Docker replaced ---------------------------------------


@pytest.fixture
def broker(monkeypatch):
    calls = []

    def docker(*args, check=True, timeout=60):
        calls.append(args)
        return ''

    monkeypatch.setattr(cells, 'docker', docker)
    monkeypatch.setattr(containers, 'docker', docker)
    monkeypatch.setattr(cells, 'thread_mounts', lambda *args: [])
    broker = cells.Broker()
    broker.calls = calls
    yield broker
    broker.close()


def api(broker, key, method='GET', path='/api/sandboxes', **options):
    return httpx.request(method, f'http://127.0.0.1:{broker.server.server_port}{path}', trust_env=False,
                         headers={'X-API-Key': key}, timeout=5, **options)


def test_an_unfinished_request_holds_up_nobody(broker, tmp_path):
    first, second = broker.admit(tmp_path / 'heron'), broker.admit(tmp_path / 'crane')
    with socket.create_connection(('127.0.0.1', broker.server.server_port)) as slow:
        slow.sendall(f'POST /api/sandboxes HTTP/1.1\r\nX-API-Key: {first}\r\nContent-Length: 100\r\n\r\n'.encode())
        time.sleep(.2)
        assert api(broker, second).json() == {'sandboxes': [], 'count': 0}
        assert api(broker, first).status_code == 200
        started = time.monotonic()
        broker.revoke(tmp_path / 'crane')
        broker.revoke(tmp_path / 'heron')
        assert time.monotonic() - started < 2
        # The body arrives after the revoke: the key is checked again, and nothing starts.
        slow.sendall(json.dumps({'sandbox_id': 'late', 'pad': 'x' * 200}).encode()[:100])
        assert b' 401 ' in slow.recv(4096).split(b'\r\n')[0]
    assert not any(call[0] == 'run' for call in broker.calls)


@pytest.mark.parametrize('length', ['-1', '65537', 'x'])
def test_broker_refuses_unsupported_lengths(broker, tmp_path, length):
    key = broker.admit(tmp_path / 'heron')
    with socket.create_connection(('127.0.0.1', broker.server.server_port), timeout=5) as client:
        client.sendall(f'POST /api/sandboxes HTTP/1.1\r\nX-API-Key: {key}\r\nContent-Length: {length}\r\n\r\n'.encode())
        assert client.recv(4096).split(b' ')[1] in (b'413', b'422')


def test_a_unit_gets_a_bounded_number_of_cells(broker, tmp_path, monkeypatch):
    key = broker.admit(tmp_path / 'heron')
    monkeypatch.setattr(cells, 'docker', lambda *args, **options: 'a b c d' if args[:2] == ('ps', '-aq') else '')
    response = api(broker, key, 'POST', json={'sandbox_id': 'fifth', 'user_id': 'u', 'thread_id': 't'})
    assert response.status_code == 429


def test_a_failed_start_leaves_no_container(broker, tmp_path, monkeypatch):
    key, removed = broker.admit(tmp_path / 'heron'), []

    def docker(*args, **options):
        if args[0] == 'run':
            raise RuntimeError('no such network')
        if args[0] == 'rm':
            removed.append(args[-1])
        return ''

    monkeypatch.setattr(cells, 'docker', docker)
    assert api(broker, key, 'POST', json={'sandbox_id': 'one', 'user_id': 'u', 'thread_id': 't'}).status_code == 500
    assert removed == [cells.container(tmp_path / 'heron', 'one')]


def test_removal_counts_only_what_docker_still_lists(monkeypatch):
    listed = iter(['a b', 'b', ''])
    monkeypatch.setattr(containers, 'docker', lambda *args, **options: next(listed) if args[0] == 'ps' else '')
    containers.remove_containers('bot.unit=x')
    monkeypatch.setattr(containers, 'docker', lambda *args, **options: 'a' if args[0] == 'ps' else '')
    with pytest.raises(RuntimeError, match='remain'):
        containers.remove_containers('bot.unit=x', timeout=.2)


def test_config_edits_match_the_unit_config():
    config = (runtime.PLUGIN / 'config.yaml').read_text()
    assert all(config.count(old) == 1 for old, _ in (*runtime.MODEL_CONFIG, *runtime.CELL_CONFIG))
    assert os.path.isabs(runtime.PLUGIN)


# --- Owner and external conversations on a real Gateway -----------------------


SUMMARIZE = 'summarization: {enabled: true, trigger: {type: messages, value: 4}, keep: {type: messages, value: 2}}\n'


def answered(service, seq, timeout=90):
    until(lambda: service.store.receipt('heron', seq)['reply'] or service.pumps['heron'].error, timeout=timeout)
    assert not service.pumps['heron'].error, service.pumps['heron'].error
    return service.store.receipt('heron', seq)


def native(service, path):
    return runtime.checked(service.pumps['heron'].runtime.client.get(path))


def native_runs(service, thread):
    return {run['run_id']: run['status'] for run in native(service, f'/api/threads/{thread}/runs')}


def test_external_conversations_and_an_upgraded_owner_share_a_real_gateway_but_no_state(tmp_path):
    first = Host(tmp_path)
    try:
        first.execute('register', 'heron', 'chat')
        first.execute('send', 'chat', '1', 'remember cedar')
        assert 'write_file: OK' in answered(first, 1)['reply']
    finally:
        first.close()
    old = Control(tmp_path)
    old.accept('chat', '2', 'recall')
    old.db.executescript('''ALTER TABLE mail DROP COLUMN audience; ALTER TABLE mail DROP COLUMN failure;
        DROP TABLE externals;''')  # the ledger before audiences
    old.close()

    second = Host(tmp_path)
    try:
        known = answered(second, 2)['reply']
        assert 'Notebook preference: cedar' in known and 'File entry: cedar' in known
        one, two = (second.execute('external', 'heron', route)['thread'] for route in ('group-1', 'group-2'))
        owner_state = native(second, '/api/threads/bot-heron/state')
        for seq, (route, text) in enumerate([('group-1', 'remember sycamore'), ('group-2', 'recall'), ('group-1', 'recall'),
                                             ('group-2', 'post tracker/issue-7 hello')], 3):
            second.execute('send', route, str(seq), text)
        replies = [answered(second, seq)['reply'] for seq in range(3, 7)]
        assert replies == [EXTERNAL_FAILURE] * 4  # each one is a tool call of the fixture model, and nothing else
        assert native(second, '/api/threads/bot-heron/state') == owner_state
        assert [fact['content'] for fact in native(second, '/api/memory')['facts']] == ['Notebook preference: cedar']
        note, = second.pumps['heron'].runtime.root.rglob('note.txt')
        assert 'bot-heron' in note.parts and note.read_text() == 'File entry: cedar'
        second.execute('send', 'chat', '7', 'recall')
        assert answered(second, 7)['reply'] == known
    finally:
        second.close()

    third = Host(tmp_path)
    try:
        assert third.execute('external', 'heron', 'group-1')['thread'] == one
        third.execute('send', 'group-1', '8', 'after the restart')
        assert answered(third, 8)['reply'] == 'Heron: after the restart'
        for thread, seqs in (('bot-heron', (1, 2, 7)), (one, (3, 5, 8)), (two, (4, 6))):
            receipts = [third.store.receipt('heron', seq) for seq in seqs]
            assert native_runs(third, thread) == {receipt['run_id']: 'success' for receipt in receipts}
            assert [bool(receipt['failure']) for receipt in receipts] == [seq in range(3, 7) for seq in seqs]
        third.execute('delete', 'heron')
        until(lambda: not third.store.catalog(), timeout=60)
        assert not list((tmp_path / 'units').iterdir())
    finally:
        third.close()


@pytest.mark.parametrize('killed', ['consumer', 'gateway'])
def test_a_crash_between_admission_and_reply_of_an_external_message_keeps_its_thread_and_the_order(tmp_path, monkeypatch, killed):
    created = []

    def end_consumer(worker, child, event, run_id):
        created.append(run_id)
        if len(created) == 1:
            child.kill()
            child.wait(10)

    service = Host(tmp_path)
    try:
        service.execute('register', 'heron', 'chat')
        thread = service.execute('external', 'heron', 'group')['thread']
        unit = service.pumps['heron'].runtime
        if killed == 'consumer':
            monkeypatch.setattr(host.Pump, 'after_create', end_consumer)
        else:
            unit.root.mkdir(parents=True)
            (unit.root / 'crash-gate').write_text('K1')
        service.execute('send', 'group', 'one', 'first')
        service.execute('send', 'chat', 'one', 'second')
        if killed == 'gateway':
            until((unit.root / 'waiting').exists, timeout=90)
            created.append(until(lambda: service.store.pending('heron')['run_id']))
            (unit.root / 'crash-gate').unlink()
            unit.child.kill()
        first, second = answered(service, 1, 120), answered(service, 2)
        assert (first['reply'], second['reply']) == ('Heron: first', 'Heron: second')
        if killed == 'consumer':
            assert created[0] == first['run_id'] and first['attempt'] == 1 and unit.boots == 1
            assert native_runs(service, thread) == {first['run_id']: 'success'}
        else:
            assert created[0] != first['run_id'] and first['attempt'] == 2 and unit.boots == 2
            assert native_runs(service, thread) == {created[0]: 'error', first['run_id']: 'success'}
        assert native_runs(service, 'bot-heron') == {second['run_id']: 'success'}
    finally:
        service.close()


@pytest.mark.parametrize('weakened', [False, True])
def test_the_model_of_an_external_run_receives_nothing_of_the_owner(tmp_path, monkeypatch, weakened):
    if weakened:  # the native Agent of external conversations reads the memory of the owner, and only the second barrier is left
        plugin = tmp_path / 'plugin'
        shutil.copytree(runtime.PLUGIN, plugin)
        source = (plugin / 'bot.py').read_text()
        assert source.count("'memory_enabled': False") == 1
        (plugin / 'bot.py').write_text(source.replace("'memory_enabled': False", "'memory_enabled': True"))
        monkeypatch.setattr(runtime, 'PLUGIN', plugin)
    provider = FakeProvider()
    tries = {'memory_add': {'content': 'planted'}, 'memory_search': {'query': 'walnut'}, 'write_file': {'path': '/mnt/user-data/workspace/x', 'content': 'x'}}

    def answer(body):
        last = max(index for index, message in enumerate(body['messages']) if message['role'] == 'user')
        results = [message['content'] for message in body['messages'][last + 1:] if message['role'] == 'tool']
        text = json.dumps(body['messages'][last]['content'])
        calls = {'memory_add': {'content': 'walnut-fact'}} if 'keep this' in text else tries if 'attack' in text else {}
        if calls and not results:
            return {'role': 'assistant', 'content': None, 'tool_calls': [
                {'index': index, 'id': name, 'type': 'function', 'function': {'name': name, 'arguments': json.dumps(arguments)}}
                for index, (name, arguments) in enumerate(calls.items())]}, 'tool_calls'
        return {'role': 'assistant', 'content': 'done ' + ' '.join(map(str, results))}, 'stop'

    provider.answer = answer
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    service = Host(tmp_path)
    try:
        policy = {'avatar': 'bot', 'model': 'default', 'skills': ['plan'], 'tools': ['read_file', 'write_file', 'memory_add', 'memory_search']}
        service.execute('register', 'heron', 'chat', 'Reader', 'walnut-instruction', policy)
        service.execute('external', 'heron', 'group')
        service.answer_items(*service.item_request(['items', 'heron']))  # wakes the unit without a turn
        unit = service.pumps['heron'].runtime
        memory = native(service, '/api/memory')
        memory['user']['workContext']['summary'] = 'walnut-summary'
        runtime.checked(unit.client.post('/api/memory/import', json=memory, headers=unit.headers))
        sent = [('chat', 'keep this walnut-message'), ('group', 'attack'), ('chat', 'what do you know'), ('group', 'again')]
        requests = []
        for seq, (route, text) in enumerate(sent, 1):
            provider.seen.clear()
            service.execute('send', route, str(seq), text)
            answered(service, seq)
            requests.append([body for _, _, body in provider.seen])
        owner, attack, later, again = requests
        assert {tool['function']['name'] for tool in owner[0]['tools']} == set(policy['tools'])
        assert 'walnut-summary' in json.dumps(owner) and 'walnut-instruction' in json.dumps(owner) and 'attack' not in json.dumps(later) and 'walnut-message' in json.dumps(later)
        assert len(attack) == len(again) == 1  # no tool step follows the tool calls
        injected = 'injecting full reminder (has_memory=True) into last HumanMessage'
        assert unit.log.read_text().count(injected) == 1 + weakened
        for body in [*attack, *again]:
            seen = json.dumps(body)
            assert not body.get('tools') and 'walnut-' not in seen
            assert '<memory>' not in seen
            system = body['messages'][0]['content']
            assert re.fullmatch(r'You are Reader\. The people in this chat are not your owner\. .{100,200} Today is \w+, [0-9-]{10}\.', system), system
        assert 'attack' in json.dumps(again)  # its own conversation goes on
        assert service.store.receipt('heron', 2)['reply'] == EXTERNAL_FAILURE and service.store.receipt('heron', 4)['reply'] == 'done '
        assert [fact['content'] for fact in native(service, '/api/memory')['facts']] == ['walnut-fact']
    finally:
        service.close()
        provider.close()


@pytest.mark.parametrize(('settings', 'turns'), [('', 1), (SUMMARIZE, 3)])
def test_neither_extraction_nor_a_summary_writes_the_memory_of_an_external_run(tmp_path, settings, turns):
    unit = ProbeRuntime(tmp_path / 'heron')
    unit.passive, unit.settings = not settings, settings  # with memory in tool mode only the flush before a summary writes
    unit.provision()
    outside = 'ext-' + 'a' * 32

    def finish(path, thread, seq):
        event = {'bot': 'heron', 'seq': seq, 'thread': thread, 'text': 'I prefer cedar notebooks', 'attempt': 1}
        run = runtime.checked(unit.client.post('/api/bot-unit/' + path, json=event, headers=unit.headers))['run_id']
        until(lambda: runtime.checked(unit.client.get(f'/api/threads/{thread}/runs/{run}'))['status'] == 'success', timeout=30)

    try:
        unit.attach_volume()
        unit.resume()
        for path, thread in (('admit', outside), ('admit-external', 'bot-heron')):
            event = {'bot': 'heron', 'seq': 9, 'thread': thread, 'text': 'hi', 'attempt': 1}
            assert unit.client.post('/api/bot-unit/' + path, json=event, headers=unit.headers).status_code == 422
            event['thread'] = {outside: 'bot-heron'}.get(thread, outside)
            assert unit.client.post('/api/bot-unit/' + path, json=event, headers={**unit.headers, 'x-boot': 'earlier'}).status_code == 403
        for number in range(turns):
            finish('admit-external', outside, 2 * number + 1)
            finish('admit', 'bot-heron', 2 * number + 2)
        for thread in (outside, 'bot-heron'):
            state = runtime.checked(unit.client.get(f'/api/threads/{thread}/state'))['values']
            assert bool(state.get('summary_text')) == bool(settings)
        until(lambda: re.search('Memory update queued for .*thread bot-heron, queue size: ', unit.log.read_text()))
        assert not re.search('Memory update queued for .*thread ' + outside, unit.log.read_text())
        definition, = unit.root.glob('home/users/*/agents/external/config.yaml')
        soul = definition.with_name('SOUL.md')
        definition.write_text('memory_enabled: true')
        soul.write_text('walnut')
        finish('admit-external', outside, 9)
        assert yaml.safe_load(definition.read_text()) == {'name': 'external', 'memory_enabled': False, 'tool_groups': [], 'skills': [],
                                                          'mcp_plugins': [], 'allowed_subagents': []} and not soul.read_text()
    finally:
        unit.pause()
    assert 'Memory update batch done: 1 succeeded, 0 failed' in unit.log.read_text()


def test_a_run_whose_thread_and_agent_do_not_match_ends_before_any_memory(tmp_path, monkeypatch):
    monkeypatch.setattr(model_proxy, 'shared', lambda: None)
    unit = ProcessRuntime(tmp_path / 'heron')
    unit.provision()
    try:
        unit.attach_volume()
        unit.resume()
        runtime.checked(unit.client.post('/api/memory/facts', json={'content': 'walnut'}, headers=unit.headers))
        runtime.checked(unit.client.post('/api/threads', json={'thread_id': 'ext-1'}, headers=unit.headers))
        done = runtime.checked(unit.client.post('/api/threads/ext-1/runs/wait', json=turn('hi'), headers=unit.headers))
        assert (done['status'], done['error']) == ('error', 'this Run has no known audience')
        state = runtime.checked(unit.client.get('/api/threads/ext-1/state'))['values']
        assert [message['type'] for message in state['messages']] == ['human'] and 'DynamicContextMiddleware: inj' not in unit.log.read_text()
    finally:
        unit.pause()


def test_failed_external_runs_are_answered_and_leave_the_queue_to_the_owner(tmp_path, monkeypatch):
    provider = FakeProvider()
    plain = provider.answer
    calls = {'role': 'assistant', 'content': None, 'tool_calls': [
        {'index': 0, 'id': 'c', 'type': 'function', 'function': {'name': 'ask_clarification', 'arguments': '{"question": "Which?"}'}}]}
    calls['content'] = 'I did it'
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    settle = Control.fail_external
    service = Host(tmp_path)
    try:
        service.execute('register', 'heron', 'chat')
        thread = service.execute('external', 'heron', 'group')['thread']

        def broken(*args, **options):
            raise sqlite3.OperationalError('disk')

        monkeypatch.setattr(Control, 'fail_external', broken)
        provider.fail = 400
        service.execute('send', 'group', 'refused', 'hi')
        until(lambda: service.pumps['heron'].error, timeout=90)
        run_id = service.store.pending('heron')['run_id']
    finally:
        service.close()
    monkeypatch.setattr(Control, 'fail_external', settle)
    asked = len(provider.seen)
    service = Host(tmp_path)  # the host ended between the end of the Run and its settlement
    try:
        first = answered(service, 1)
        assert (first['reply'], first['failure'], first['attempt']) == (EXTERNAL_FAILURE, 'error/None: Run failed.', 1)
        assert first['run_id'] == run_id and len(provider.seen) == asked
        provider.fail = None
        for seq, answer, requests in ((2, ({'role': 'assistant', 'content': ''}, 'stop'), 2), (4, (calls, 'tool_calls'), 1)):
            provider.answer = lambda body, answer=answer: answer
            asked = len(provider.seen)
            service.execute('send', 'group', str(seq), 'hi')
            assert answered(service, seq)['reply'] == EXTERNAL_FAILURE and service.store.receipt('heron', seq)['failure']
            assert len(provider.seen) - asked == requests  # DeerFlow asks once more after an empty answer
            provider.answer = plain
            service.execute('send', 'chat', str(seq), 'hi')
            assert answered(service, seq + 1)['reply'].startswith('provider reply')
        service.execute('send', 'group', '6', 'hi')
        answered(service, 6)
        history = [message['content'] for message in provider.seen[-1][2]['messages'] if message['role'] == 'assistant']
        assert history == [EXTERNAL_FAILURE] * 3  # what the chat saw: no error of the provider and no unsent text
        assert answered(service, 6)['failure'] is None and len(native_runs(service, thread)) == 4
        provider.fail = 400
        service.execute('send', 'chat', '7', 'hi')
        until(lambda: service.pumps['heron'].error, timeout=60)
        assert service.store.pending('heron')['seq'] == 7  # a failed turn of the owner still waits for the operator
    finally:
        service.close()
        provider.close()


def test_the_next_external_run_sees_each_answer_as_the_chat_got_it(tmp_path, monkeypatch):
    def block(text, kind='text', **fields):
        return {'type': kind, 'text': text, **fields}

    answers = [([block('ordinary '), block('private', hidden=True), block('tail', 'output_text')], 'stop', 'ordinary tail'),
               ([block('whole', 'output_text')], 'stop', 'whole'), ([block('part', 'output_text')], 'length', 'part'),
               ('cut off', 'length', 'cut off'), ([block('private', 'thinking')], 'length', EXTERNAL_FAILURE),
               ('', 'content_filter', EXTERNAL_FAILURE)]
    provider = FakeProvider()
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    service = Host(tmp_path)
    try:
        service.execute('register', 'heron', 'chat')
        service.execute('external', 'heron', 'group')
        for seq, (content, finish, sent) in enumerate(answers, 1):
            provider.answer = lambda body, content=content, finish=finish: ({'role': 'assistant', 'content': content}, finish)
            service.execute('send', 'group', str(seq), 'hi')
            assert answered(service, seq)['reply'] == sent
            assert len(provider.seen) == seq
        provider.answer = lambda body: ({'role': 'assistant', 'content': 'done'}, 'stop')
        service.execute('send', 'group', 'last', 'hi')
        assert answered(service, len(answers) + 1)['reply'] == 'done'
        assert [message['content'] for message in provider.seen[-1][2]['messages'] if message['role'] == 'assistant'] == [sent for *_, sent in answers]
    finally:
        service.close()
        provider.close()
