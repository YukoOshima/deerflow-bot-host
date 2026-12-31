"""Offline tests of snapshots at an idle stop. The real publisher process reaches Moto through a loopback bridge."""
import http.server
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from pathlib import Path

import httpx
import pytest

from bot_host import owner, process
from bot_host.edge import host
from bot_host.edge.host import Host
from bot_host.ledger.control import EXTERNAL_FAILURE, Control
from bot_host.snapshots import idle_snapshot, unit_recovery
from bot_host.snapshots.object_store import Snapshots
from bot_host.snapshots.unit_snapshot import SnapshotRefused, restore_unit
from bot_host.units import cells, model_proxy
from bot_host.units.runtime import ROOT, SOURCE, ProcessRuntime, exclusive
from drills.fixtures import until
from unit.launch import advance

BUCKET = 'snapshots'
GATEWAY = '''
import fcntl, json, os, signal, sqlite3, subprocess, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from launch import advance
lock = open('.writer', 'a')
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
lock.truncate(0)
print(os.getpid(), file=lock, flush=True)
permit = json.loads(sys.argv[2])
advance(Path.cwd(), permit)
connection = sqlite3.connect('db/deerflow.db', isolation_level=None)
connection.execute('PRAGMA journal_mode=WAL')
connection.execute('CREATE TABLE IF NOT EXISTS boots(epoch INTEGER)')
connection.execute('INSERT INTO boots VALUES(?)', (permit['issued'],))
Path('.permit').write_text('boot-permit-value')
if sys.argv[3] == 'leave-a-child':
    subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], stdout=subprocess.DEVNULL)
signal.signal(signal.SIGTERM, lambda number, frame: sys.exit(3 if sys.argv[3] == 'crashes' else 0))
print('ready', flush=True)
while True:
    time.sleep(1)
'''


class Unit(ProcessRuntime):
    """The real runtime around a small writer that takes the locks and the generation of a Gateway."""
    drained, behavior = 'drained', 'normal'

    def resume(self):
        self.ended = None
        permit = self.generations.issue_generation(self.root.name)
        self.child = subprocess.Popen([sys.executable, '-c', GATEWAY, str(ROOT / 'unit'), json.dumps(permit), self.behavior],
                                      cwd=self.root, stdout=subprocess.PIPE, text=True, start_new_session=True)
        assert self.child.stdout.readline() == 'ready\n'
        self.client = httpx.Client()
        self.generations.confirm_generation(self.root.name, permit)
        self.boots += 1

    def drain(self):
        if self.behavior == 'killed':
            self.child.kill()
        return self.drained


class Answers(host.Pump):
    def attempt(self, event):
        run_id = f"run-{self.bot}-{event['seq']}"
        self.store.record_import(self.bot, event['seq'], run_id, event['attempt'])
        return self.store.send_once(self.bot, event['seq'], event['route'], 'ok', status='success', run_id=run_id).status == 'accepted'


class Bridge:
    """S3 on loopback for the publisher. `gate(method, path)` runs before a request and can hold it or answer with a status."""

    def __init__(self):
        import requests

        bridge = self
        self.gate = lambda method, path: None
        self.seen, self.releases, self.closed = [], [], False

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            timeout = 30

            def log_message(self, *args):
                pass

            def forward(self):
                body = self.rfile.read(int(self.headers.get('Content-Length') or 0))
                if self.headers.get('Expect'):
                    self.headers.replace_header('Expect', '')
                bridge.seen.append((self.command, self.path))
                status = bridge.gate(self.command, self.path) or (503 if bridge.closed else None)
                if status:
                    content, headers = b'', {}
                else:
                    kept = {name: value for name, value in self.headers.items() if name.lower() not in ('host', 'expect')}
                    answer = requests.request(self.command, 'https://s3.amazonaws.com' + self.path, headers=kept, data=body, timeout=10)
                    status, content, headers = answer.status_code, answer.content, answer.headers
                try:
                    self.send_response(status)
                    for name, value in headers.items():
                        if name.lower() not in ('content-length', 'transfer-encoding', 'connection', 'date', 'server'):
                            self.send_header(name, value)
                    self.send_header('Content-Length', str(len(content)))
                    self.send_header('Connection', 'close')
                    self.end_headers()
                    self.wfile.write(content)
                except OSError:
                    self.close_connection = True

            do_GET = do_PUT = do_POST = do_DELETE = forward

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = False
        self.url = f'http://127.0.0.1:{self.server.server_port}'
        threading.Thread(target=self.server.serve_forever, args=(.02,), daemon=True).start()

    def hold(self, method='PUT', part='/payload-'):
        """Hold the first matching request. Returns events for its arrival and its release."""
        arrived, release = threading.Event(), threading.Event()
        self.releases.append(release)

        def gate(command, path):
            if command == method and part in path and not arrived.is_set():
                arrived.set()
                release.wait(20)

        self.gate = gate
        return arrived, release

    def close(self):
        """Join every handler while Moto still intercepts. A held request must never leave for the real service."""
        self.closed = True
        for release in self.releases:
            release.set()
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    for name in ('BOT_MODEL_API_KEY', 'BOT_MODEL_BASE_URL', 'BOT_MODEL', 'BOT_DEERFLOW_ROOT',
                 'BOT_SNAPSHOT_ON_IDLE', 'BOT_SNAPSHOT_BUCKET', 'BOT_SNAPSHOT_ENDPOINT', 'BOT_SNAPSHOT_PUBLISHERS'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(model_proxy, '_shared', None)
    monkeypatch.setattr(cells, '_shared', None)
    monkeypatch.setattr(idle_snapshot, 'SETTLE', .1)
    for name, value in {'SWEEP_POLL': .02, 'SWEEP_FIRST': .1, 'SWEEP_LAST': .4}.items():
        monkeypatch.setattr(idle_snapshot, name, value)


@pytest.fixture
def bridge(monkeypatch):
    moto = pytest.importorskip('moto')
    monkeypatch.setenv('AWS_DEFAULT_REGION', 'us-east-1')
    with moto.mock_aws():
        Snapshots(BUCKET, 'bots/').client.create_bucket(Bucket=BUCKET)
        bridge = Bridge()
        yield bridge
        bridge.close()


@pytest.fixture
def enabled(bridge, monkeypatch):
    monkeypatch.setenv('BOT_SNAPSHOT_ON_IDLE', '1')
    monkeypatch.setenv('BOT_SNAPSHOT_BUCKET', BUCKET)
    monkeypatch.setenv('BOT_SNAPSHOT_ENDPOINT', bridge.url)
    return bridge


@pytest.fixture
def service(tmp_path, enabled):
    service = Host(tmp_path / 'state', Unit, idle=0, pump=Answers)
    service.execute('register', 'heron', 'chat')
    yield service
    enabled.gate = lambda method, path: None
    service.close()


def objects(unit=None):
    """Everything in the bucket, read from Moto and not through the bridge."""
    return Snapshots(BUCKET, f'bots/{unit}/' if unit else 'bots/').residue()


def send(service, seq, text='hi'):
    service.execute('send', 'chat', str(seq), text)


def snapshot(service, bot='heron'):
    return next(row['snapshot'] for row in service.execute('status') if row['bot'] == bot)


def settled(service, state, epoch, bot='heron'):
    return until(lambda: snapshot(service, bot) == {'state': state, 'epoch': epoch}, timeout=15)


def identity(service, bot='heron'):
    return service.store.snapshot(bot)['unit']


def restored_epochs(service, epoch, destination):
    unit = identity(service)
    restore_unit(Snapshots(BUCKET, f'bots/{unit}/'), unit, epoch, destination)
    with closing(sqlite3.connect(destination / 'unit/db/deerflow.db')) as connection:
        return [row[0] for row in connection.execute('SELECT epoch FROM boots ORDER BY epoch')]


# --- Settings ----------------------------------------------------------------


@pytest.mark.parametrize(('backend', 'settings', 'message'), [
    ('docker', {}, 'process and kubernetes backends only'),
    ('cells', {}, 'process and kubernetes backends only'),
    ('kubernetes', {'BOT_SNAPSHOT_BUCKET': ' '}, 'requires BOT_SNAPSHOT_BUCKET'),
    ('kubernetes', {'BOT_SNAPSHOT_ON_IDLE': 'yes'}, 'must be 0 or 1'),
    ('kubernetes', {'BOT_SNAPSHOT_PUBLISHERS': '0'}, 'whole number from 1 to 16'),
    ('process', {'BOT_SNAPSHOT_ON_IDLE': 'yes'}, 'must be 0 or 1'),
    ('process', {'BOT_SNAPSHOT_BUCKET': ' '}, 'requires BOT_SNAPSHOT_BUCKET'),
    ('process', {'BOT_SNAPSHOT_BUCKET': 'one/two'}, 'invalid snapshot bucket'),
    ('process', {'BOT_SNAPSHOT_ENDPOINT': 'http://example.com'}, 'expected HTTPS'),
    *(('process', {'BOT_SNAPSHOT_PUBLISHERS': value}, 'whole number from 1 to 16')
      for value in ('0', '17', '-1', '+2', ' 2', '2\n', '1.5', '1_0', '٢', 'many')),
])
def test_unsupported_settings_stop_the_host_before_it_opens_its_state(tmp_path, monkeypatch, backend, settings, message):
    for name, value in {'BOT_SNAPSHOT_ON_IDLE': '1', 'BOT_SNAPSHOT_BUCKET': BUCKET, **settings}.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match=message):
        Host(tmp_path, backend)
    assert not (tmp_path / 'control.db').exists()


def test_a_missing_client_library_stops_the_host(tmp_path, monkeypatch):
    monkeypatch.setenv('BOT_SNAPSHOT_ON_IDLE', '1')
    monkeypatch.setenv('BOT_SNAPSHOT_BUCKET', BUCKET)
    monkeypatch.setattr(idle_snapshot.importlib.util, 'find_spec', lambda name: None)
    with pytest.raises(ValueError, match='requires boto3'):
        Host(tmp_path)


@pytest.mark.parametrize(('value', 'limit'), [(None, 2), ('', 2), ('1', 1), ('16', 16)])
def test_the_publisher_limit_has_a_default_and_a_range(monkeypatch, value, limit):
    if value is not None:
        monkeypatch.setenv('BOT_SNAPSHOT_PUBLISHERS', value)
    assert idle_snapshot.publisher_limit() == limit


@pytest.mark.parametrize('choice', [None, '', '0'])
def test_a_bucket_alone_changes_nothing(tmp_path, monkeypatch, bridge, choice):
    monkeypatch.setenv('BOT_SNAPSHOT_BUCKET', BUCKET)
    monkeypatch.setenv('BOT_SNAPSHOT_ENDPOINT', bridge.url)
    monkeypatch.setenv('BOT_SNAPSHOT_PUBLISHERS', 'many')
    if choice is not None:
        monkeypatch.setenv('BOT_SNAPSHOT_ON_IDLE', choice)
    service = Host(tmp_path / 'state', Unit, idle=0, pump=Answers)
    try:
        service.execute('register', 'heron', 'chat')
        send(service, 1)
        until(lambda: service.store.catalog()[0]['ack'] == 1 and service.pumps['heron'].phase == 'stopped')
        row, = service.execute('status')
        assert not {'snapshot', 'alarm_rev'} & row.keys() and service.store.snapshot('heron') is None
        service.execute('delete', 'heron')
        until(lambda: not service.store.catalog())
        assert bridge.seen == []
    finally:
        service.close()


def test_a_changed_target_is_refused_but_switching_off_keeps_the_delete_complete(service, monkeypatch, bridge):
    send(service, 1)
    settled(service, 'stored', 1)
    root = service.root
    service.close()
    monkeypatch.setenv('BOT_SNAPSHOT_BUCKET', 'another')
    with pytest.raises(ValueError, match='differs from that of the registered Bots'):
        Host(root, Unit, idle=0, pump=Answers)
    monkeypatch.delenv('BOT_SNAPSHOT_ON_IDLE')
    monkeypatch.delenv('BOT_SNAPSHOT_BUCKET')
    later = Host(root, Unit, idle=0, pump=Answers)
    try:
        send(later, 2)
        until(lambda: later.store.catalog()[0]['ack'] == 2 and later.pumps['heron'].phase == 'stopped')
        assert snapshot(later) == {'state': None, 'epoch': 1} and objects()
        later.execute('delete', 'heron')
        until(lambda: not later.store.catalog())
        assert objects() == []
    finally:
        later.close()


# --- The idle path -----------------------------------------------------------


def test_every_idle_stop_stores_its_own_verified_epoch(service, tmp_path):
    for seq in (1, 2):
        send(service, seq)
        settled(service, 'stored', seq)
    unit = service.pumps['heron'].runtime
    assert unit.boots == 2 and unit.lease is None and not unit.scratch.exists()
    row = dict(service.store.db.execute('SELECT * FROM snapshots').fetchone())
    generation = dict(service.store.db.execute('SELECT * FROM generations').fetchone())
    assert (row['unit'], row['epoch']) == (generation['unit'], generation['issued'])
    assert json.loads(row['manifest'])['epoch'] == 2 and (row['tail'], row['alarm_rev']) == (2, 0)
    assert restored_epochs(service, 1, tmp_path / 'first') == [1]
    assert restored_epochs(service, 2, tmp_path / 'second') == [1, 2]
    assert not list((tmp_path / 'second').rglob('.permit'))
    desk_row, = service.as_desk(None, ['status'])
    assert 'snapshot' not in desk_row


def test_publication_starts_only_after_the_writer_and_the_lease_are_gone(service, monkeypatch):
    unit, seen = service.pumps['heron'].runtime, []
    publish = idle_snapshot.IdleSnapshots._publish

    def observe(self, runtime, plan, cancelled):
        writer = exclusive(runtime.root / '.writer')
        writer.close()
        seen.append((runtime.status(), runtime.lease, runtime.ended.returncode, service.store.catalog()[0]['boot']))
        return publish(self, runtime, plan, cancelled)

    monkeypatch.setattr(idle_snapshot.IdleSnapshots, '_publish', observe)
    send(service, 1)
    settled(service, 'stored', 1)
    assert seen == [('stopped', None, 0, None)] and unit.boots == 1


@pytest.mark.parametrize(('drained', 'behavior'), [
    ('failed: ConnectError', 'normal'), ('timed_out', 'normal'), ('drained', 'killed'), (None, 'crashes'), ('drained', 'leave-a-child')])
def test_a_stop_that_was_not_quiet_is_not_backed_up(service, bridge, drained, behavior):
    unit = service.pumps['heron'].runtime
    unit.drained, unit.behavior = drained, behavior
    send(service, 1)
    settled(service, 'skipped', None)
    assert bridge.seen == [] and service.store.snapshot('heron') is None
    if behavior == 'leave-a-child':
        os.killpg(unit.ended.pid, 9)
    unit.drained, unit.behavior = None, 'normal'
    send(service, 2)
    settled(service, 'stored', 2)


# --- Races -------------------------------------------------------------------


@pytest.mark.parametrize(('method', 'part'), [('PUT', '/payload-'), ('GET', '/payload-'), ('PUT', '/MANIFEST')])
def test_mail_ends_a_publication_and_is_answered_first(service, bridge, method, part):
    arrived, release = bridge.hold(method, part)
    send(service, 1)
    assert arrived.wait(15) and snapshot(service) == {'state': 'publishing', 'epoch': None}
    started = time.monotonic()
    send(service, 2)
    until(lambda: service.store.receipt('heron', 2)['reply'])
    assert time.monotonic() - started < 5
    release.set()
    settled(service, 'stored', 2)
    assert service.pumps['heron'].runtime.boots == 2 and service.pumps['heron'].is_alive()


def test_an_item_request_waits_for_a_publication_and_its_own_epoch_is_stored_next(service, bridge, monkeypatch):
    monkeypatch.setattr(Unit, 'items', lambda unit, change=None: [unit.boots])
    arrived, release = bridge.hold()
    send(service, 1)
    assert arrived.wait(15)
    future = service.pumps['heron'].ask_items()
    time.sleep(.5)
    assert not future.done() and snapshot(service) == {'state': 'publishing', 'epoch': None}
    release.set()
    assert future.result(15) == [2]
    settled(service, 'stored', 2)
    assert service.store.catalog()[0]['tail'] == 1 and service.pumps['heron'].is_alive()


def test_an_alarm_that_comes_due_ends_a_publication(service, bridge):
    arrived, release = bridge.hold()
    send(service, 1)
    assert arrived.wait(15)
    service.execute('alarm', 'heron', 'wake', '0', 'recall')
    until(lambda: service.tick() or service.store.catalog()[0]['ack'] == 2)
    release.set()
    settled(service, 'stored', 2)
    assert service.store.db.execute('SELECT alarm_rev FROM snapshots').fetchone()[0] == 2


def test_a_later_alarm_does_not_lose_a_finished_snapshot(service, bridge):
    arrived, release = bridge.hold()
    send(service, 1)
    assert arrived.wait(15)
    service.execute('alarm', 'heron', 'tomorrow', '86400', 'recall')
    release.set()
    settled(service, 'stored', 1)
    assert service.store.db.execute('SELECT alarm_rev FROM snapshots').fetchone()[0] == 1
    assert service.pumps['heron'].runtime.boots == 1


def test_mail_between_publication_and_record_leaves_the_epoch_unrecorded(service, monkeypatch):
    record, verdicts = service.store.record_snapshot, []

    def late(bot, plan, manifest):
        if plan['epoch'] == 1:
            send(service, 2)
        verdicts.append(record(bot, plan, manifest))
        return verdicts[-1]

    monkeypatch.setattr(service.store, 'record_snapshot', late)
    send(service, 1)
    settled(service, 'stored', 2)
    assert verdicts == [False, True] and service.store.receipt('heron', 2)['reply'] == 'ok'
    assert any('/epochs/1/MANIFEST' in key for key in objects())


def test_the_record_compares_every_part_of_the_plan(tmp_path):
    store = Control(tmp_path)
    manifest = {'epoch': 1, 'payload': 'a' * 32, 'sha256': 'b' * 64, 'size': 1}

    def idle(bot):
        store.register(bot, 'chat-' + bot)
        store.confirm_generation(bot, store.issue_generation(bot))
        return store.plan_snapshot(bot, BUCKET, None)

    def alarm(bot, seconds):
        store.schedule(bot, 'one', time.time() + seconds, 'recall')

    changes = {
        'mail': lambda: store.accept('chat-mail', '1', 'hi'),
        'later': lambda: alarm('later', 900),
        'due': lambda: alarm('due', -1),
        'boot': lambda: store.begin_boot('boot'),
        'epoch': lambda: store.issue_generation('epoch'),
        'gone': lambda: store.begin_delete('gone'),
    }
    try:
        plan = idle('heron')
        assert store.snapshot('heron') == {'unit': plan['unit'], 'bucket': BUCKET, 'endpoint': None, 'epoch': None}
        with pytest.raises(ValueError, match='another epoch'):
            store.record_snapshot('heron', plan, {**manifest, 'epoch': 2})
        with pytest.raises(ValueError, match='target changed'):
            store.plan_snapshot('heron', 'another', None)
        assert store.record_snapshot('heron', plan, manifest) and store.snapshot('heron')['epoch'] == 1
        for bot, change in changes.items():
            plan = idle(bot)
            change()
            assert not store.record_snapshot(bot, plan, manifest), bot
            assert store.snapshot(bot)['epoch'] is None
            assert (store.plan_snapshot(bot, BUCKET, None) is not None) == (bot == 'later')
    finally:
        store.close()


@pytest.fixture
def published(monkeypatch):
    """The Bots that got a place, in order, and the highest number of publications at the same time."""
    publish, guard = idle_snapshot.IdleSnapshots._publish, threading.Lock()
    record = {'order': [], 'running': 0, 'peak': 0}

    def observe(self, runtime, plan, cancelled):
        with guard:
            record['order'].append(runtime.root.name)
            record['running'] += 1
            record['peak'] = max(record['peak'], record['running'])
        try:
            return publish(self, runtime, plan, cancelled)
        finally:
            with guard:
                record['running'] -= 1

    monkeypatch.setattr(idle_snapshot.IdleSnapshots, '_publish', observe)
    return record


@pytest.fixture
def single(enabled, monkeypatch, published, request):
    """A host with one publisher."""
    monkeypatch.setenv('BOT_SNAPSHOT_PUBLISHERS', '1')
    return request.getfixturevalue('service')


def join_line(service, bot):
    service.execute('register', bot, 'to-' + bot)
    service.execute('send', 'to-' + bot, '1', 'hi')
    settled(service, 'queued', None, bot)


def test_idle_bots_share_two_publishers_by_default(service, bridge, published):
    release, held = threading.Event(), []
    bridge.releases.append(release)

    def gate(method, path):
        if method == 'PUT' and '/payload-' in path:
            held.append(path)
            release.wait(20)

    bridge.gate = gate
    bots = ['crane', 'robin', 'stork', 'swift']
    for bot in bots:
        service.execute('register', bot, 'to-' + bot)
        service.execute('send', 'to-' + bot, '1', 'hi')
    until(lambda: len(held) == 2 and sorted(snapshot(service, bot)['state'] or '' for bot in bots)
          == ['publishing', 'publishing', 'queued', 'queued'])
    time.sleep(.5)
    assert len(held) == 2 and published['running'] == 2
    release.set()
    for bot in bots:
        settled(service, 'stored', 1, bot)
    assert published['peak'] == 2 and sorted(published['order']) == bots and not service.snapshots.line.tickets


def test_a_queued_bot_holds_no_lock_and_leaves_no_trace(single, bridge, published):
    arrived, release = bridge.hold()
    send(single, 1)
    assert arrived.wait(15)
    join_line(single, 'crane')
    pump = single.pumps['crane']
    unit = pump.runtime
    exclusive(unit.root / '.writer').close()
    exclusive(unit.root.with_suffix('.lock')).close()
    assert pump.phase == 'stopped' and unit.lease is None and not unit.scratch.exists()
    assert single.store.snapshot('crane') is None and published['order'] == ['heron']
    single.execute('alarm', 'crane', 'tomorrow', '86400', 'recall')
    release.set()
    settled(single, 'stored', 1, 'crane')
    assert single.store.db.execute("SELECT alarm_rev FROM snapshots WHERE bot='crane'").fetchone()[0] == 1
    assert published == {'order': ['heron', 'crane'], 'running': 0, 'peak': 1} and unit.boots == 1


def test_a_plan_is_made_at_admission(single, bridge, published):
    arrived, release = bridge.hold()
    send(single, 1)
    assert arrived.wait(15)
    join_line(single, 'crane')
    single.store.issue_generation('crane')
    release.set()
    settled(single, 'superseded', None, 'crane')
    assert published['order'] == ['heron'] and single.store.snapshot('crane') is None


@pytest.mark.parametrize('reason', ['mail', 'alarm', 'delete', 'owner'])
def test_a_bot_leaves_the_line_at_once_and_the_next_one_moves_up(single, bridge, published, monkeypatch, reason):
    monkeypatch.setattr(owner, 'INTERVAL', .1)
    monkeypatch.setattr('bot_host.edge.pump.HELD_RETRY', .05)
    monkeypatch.setattr('bot_host.edge.pump.REVOKE_GRACE', .1)
    arrived, release = bridge.hold()
    send(single, 1)
    assert arrived.wait(15)
    refusals = []
    single.execute('register', 'crane', 'to-crane')
    pump = single.pumps['crane']
    pump.refusal = lambda: refusals[0] if refusals else None
    single.execute('send', 'to-crane', '1', 'hi')
    settled(single, 'queued', None, 'crane')
    join_line(single, 'robin')
    started = time.monotonic()
    if reason == 'mail':
        single.execute('send', 'to-crane', '2', 'hi')
        until(lambda: single.store.receipt('crane', 2)['reply'])
    elif reason == 'alarm':
        single.execute('alarm', 'crane', 'wake', '0', 'recall')
        until(lambda: single.tick() or single.store.receipt('crane', 2)['reply'])
    elif reason == 'delete':
        single.execute('delete', 'crane')
        until(lambda: 'crane' not in [row['bot'] for row in single.store.catalog()])
        assert single.store.retired_snapshots() == []
    else:
        refusals.append('revoked')
        settled(single, 'interrupted', None, 'crane')
        until(lambda: pump.watch is None and not pump.revoked.is_set())
        assert pump.held == 'revoked' and pump.is_alive()
    assert time.monotonic() - started < 5
    assert snapshot(single)['state'] == 'publishing' and published['order'] == ['heron']
    returns = reason in ('mail', 'alarm')
    if returns:
        settled(single, 'queued', None, 'crane')
    release.set()
    settled(single, 'stored', 1, 'robin')
    if returns:
        settled(single, 'stored', 2, 'crane')
    assert published['order'] == ['heron', 'robin', *(['crane'] if returns else [])] and published['peak'] == 1


def test_a_failed_publication_gives_its_place_to_the_next_bot(single, bridge, published):
    arrived, release = threading.Event(), threading.Event()
    bridge.releases.append(release)

    def gate(method, path):
        if not arrived.is_set():
            arrived.set()
            release.wait(20)
            return 403

    bridge.gate = gate
    send(single, 1)
    assert arrived.wait(15)
    join_line(single, 'crane')
    release.set()
    settled(single, 'failed', None)
    settled(single, 'stored', 1, 'crane')
    assert published['order'] == ['heron', 'crane'] and not single.snapshots.line.tickets


def test_a_host_stop_empties_the_line(single, bridge, published):
    arrived, release = bridge.hold()
    send(single, 1)
    assert arrived.wait(15)
    for bot in ('crane', 'robin'):
        join_line(single, bot)
    started = time.monotonic()
    single.close()
    assert time.monotonic() - started < 8
    release.set()
    assert [single.pumps[bot].snapshot for bot in ('heron', 'crane', 'robin')] == ['interrupted'] * 3
    assert published['order'] == ['heron'] and not list((single.root / 'units').glob('*.snapshot'))


# --- Failure and restart -----------------------------------------------------


def test_a_storage_failure_is_reported_and_the_bot_keeps_working(service, bridge, capfd):
    bridge.gate = lambda method, path: 403
    send(service, 1)
    settled(service, 'failed', None)
    pump = service.pumps['heron']
    assert pump.is_alive() and pump.error is None and pump.phase == 'stopped' and not pump.runtime.scratch.exists()
    assert 'cannot read the snapshot manifest' in capfd.readouterr().out
    bridge.gate = lambda method, path: None
    send(service, 2)
    settled(service, 'stored', 2)


def test_a_file_that_a_snapshot_cannot_hold_is_named_in_the_log_only(service, bridge, capfd):
    unit = service.pumps['heron'].runtime
    unit.provision()
    (unit.root / 'private-name.txt').write_text('x')
    send(service, 1)
    settled(service, 'failed', None)
    assert 'private-name.txt' in capfd.readouterr().out and 'private-name' not in json.dumps(service.execute('status'))
    assert bridge.seen == []


@pytest.mark.parametrize(('operation', 'error'), [
    ('record_snapshot', sqlite3.OperationalError('disk I/O error')), ('plan_snapshot', ValueError('snapshot target changed')),
    ('_follow', TypeError('malformed answer')), ('_end', subprocess.TimeoutExpired('publisher', 10))])
def test_no_error_of_a_snapshot_reaches_the_pump(service, monkeypatch, operation, error):
    def fail(*args):
        raise error

    with monkeypatch.context() as patch:
        if operation.startswith('_'):
            patch.setattr(idle_snapshot.IdleSnapshots, operation, staticmethod(fail))
        else:
            patch.setattr(service.store, operation, fail)
        send(service, 1)
        settled(service, 'failed', None)
    pump = service.pumps['heron']
    assert pump.is_alive() and pump.error is None and not service.snapshots.line.tickets
    send(service, 2)
    settled(service, 'stored', 2)


class HeldClock:
    """The time that `idle_snapshot` alone sees. It stands still until `expired` is set, then a deadline read before is reached."""

    def __init__(self):
        self.sampled, self.expired = threading.Event(), threading.Event()
        self.sleep = time.sleep

    def monotonic(self):
        now = idle_snapshot.TIMEOUT if self.expired.is_set() else 0
        self.sampled.set()
        return now


def test_a_publication_that_hangs_ends_at_its_deadline(service, bridge, monkeypatch, capfd):
    clock = HeldClock()
    monkeypatch.setattr(idle_snapshot, 'time', clock)
    unit = service.pumps['heron'].runtime
    locks = unit.root / '.writer', unit.root.with_suffix('.lock')
    arrived, release = bridge.hold()
    try:
        send(service, 1)
        assert arrived.wait(60), 'the publisher did not reach its upload'
        assert clock.sampled.wait(5), 'the host did not read the deadline'
        assert snapshot(service) == {'state': 'publishing', 'epoch': None} and len(service.snapshots.line.tickets) == 1
        for lock in locks:
            with pytest.raises(BlockingIOError):
                exclusive(lock)
        clock.expired.set()
        until(lambda: snapshot(service) == {'state': 'failed', 'epoch': None}, timeout=30)
        assert f'the publication exceeded {idle_snapshot.TIMEOUT} seconds' in capfd.readouterr().out
        assert not service.snapshots.line.tickets and not unit.scratch.exists()
        for lock in locks:
            exclusive(lock).close()
    finally:
        release.set()


def test_a_host_stop_ends_a_publication_and_the_next_host_continues(service, bridge):
    arrived, release = bridge.hold()
    send(service, 1)
    assert arrived.wait(15)
    started = time.monotonic()
    service.close()
    assert time.monotonic() - started < 8
    release.set()
    later = Host(service.root, Unit, idle=0, pump=Answers)
    try:
        assert snapshot(later) == {'state': None, 'epoch': None}
        send(later, 2)
        settled(later, 'stored', 2)
    finally:
        later.close()


def test_a_publisher_ends_with_its_host_and_the_next_host_waits_for_it(service, bridge):
    send(service, 1)
    settled(service, 'stored', 1)
    unit, root = service.pumps['heron'].runtime, service.root
    service.close()
    arrived, release = bridge.hold('GET', '/payload-')
    unit.scratch.mkdir(mode=0o700)
    job = {'task': 'unit', 'root': str(unit.root), 'scratch': str(unit.scratch), 'unit': identity_of(root), 'epoch': 1,
           'bucket': BUCKET, 'endpoint': bridge.url}
    orphan = subprocess.Popen(process.command('bot_host.snapshots.idle_snapshot'), stdin=subprocess.PIPE, text=True)
    orphan.stdin.write(json.dumps(job) + '\n')
    orphan.stdin.flush()
    assert arrived.wait(15) and list(unit.scratch.iterdir())
    with pytest.raises(BlockingIOError):
        exclusive(unit.root.with_suffix('.lock'))
    later = Host(root, Unit, idle=0, pump=Answers)
    try:
        send(later, 2)
        time.sleep(.3)
        assert later.store.receipt('heron', 2)['reply'] is None
        orphan.stdin.close()
        assert orphan.wait(timeout=10) == 128 + 15
        release.set()
        settled(later, 'stored', 2)
        assert later.pumps['heron'].error is None and not unit.scratch.exists()
    finally:
        release.set()
        later.close()


def identity_of(root):
    with closing(sqlite3.connect(root / 'control.db')) as connection:
        return connection.execute('SELECT unit FROM generations').fetchone()[0]


# --- Owner -------------------------------------------------------------------


def test_a_revoked_owner_ends_a_publication(service, bridge, monkeypatch):
    monkeypatch.setattr(owner, 'INTERVAL', .1)
    monkeypatch.setattr('bot_host.edge.pump.HELD_RETRY', .05)
    monkeypatch.setattr('bot_host.edge.pump.REVOKE_GRACE', .1)
    refusals = []
    pump = service.pumps['heron']
    pump.refusal = lambda: refusals[0] if refusals else None
    arrived, release = bridge.hold()
    send(service, 1)
    assert arrived.wait(15) and pump.watch
    refusals.append('revoked')
    settled(service, 'interrupted', None)
    until(lambda: pump.watch is None and not pump.revoked.is_set())
    assert pump.held == 'revoked' and pump.is_alive() and pump.runtime.boots == 1
    release.set()
    refusals.clear()
    send(service, 2)
    settled(service, 'stored', 2)


# --- Delete ------------------------------------------------------------------


@pytest.mark.parametrize('versioned', [False, True])
def test_delete_removes_every_epoch_and_no_other_bot(service, versioned):
    if versioned:
        Snapshots(BUCKET, 'bots/').client.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={'Status': 'Enabled'})
    service.execute('register', 'crane', 'other')
    service.execute('send', 'other', '1', 'hi')
    settled(service, 'stored', 1, 'crane')
    for seq in (1, 2):
        send(service, seq)
        settled(service, 'stored', seq)
    unit, neighbor = identity(service), identity(service, 'crane')
    kept = objects(neighbor)
    assert len(objects(unit)) == 4 and kept
    service.execute('delete', 'heron')
    until(lambda: [row['bot'] for row in service.store.catalog()] == ['crane'])
    assert objects(unit) == [] and objects(neighbor) == kept and service.store.snapshot('heron') is None
    service.execute('register', 'heron', 'chat')
    until(lambda: service.tick() or service.pumps['heron'].phase == 'stopped')
    send(service, 1)
    settled(service, 'stored', 1)
    assert identity(service) != unit


def test_delete_sweeps_an_upload_that_lands_after_its_publisher_ended(service, bridge, monkeypatch):
    purge, first = Snapshots.purge, []

    def land(self):
        purge(self)
        if not first:
            first.append(self.residue())
            release.set()
            until(objects)

    monkeypatch.setattr(Snapshots, 'purge', land)
    arrived, release = bridge.hold()
    send(service, 1)
    assert arrived.wait(15)
    service.execute('delete', 'heron')
    until(lambda: not service.store.catalog())
    assert first == [[]] and objects() == [] and not list((service.root / 'units').iterdir())


def deleted_with_a_held_upload(service, bridge):
    """Delete a Bot whose payload request is still on its way to S3. Returns the old unit and the release of the request."""
    arrived, release = bridge.hold()
    send(service, 1)
    assert arrived.wait(15)
    unit = identity(service)
    service.execute('delete', 'heron')
    until(lambda: not service.store.catalog())
    assert objects() == []
    return unit, release


def test_an_upload_after_both_sweeps_is_removed_despite_failures_and_a_reused_name(service, bridge):
    unit, release = deleted_with_a_held_upload(service, bridge)
    service.execute('register', 'heron', 'chat')
    until(lambda: service.tick() or service.pumps['heron'].phase == 'stopped')
    send(service, 1)
    settled(service, 'stored', 1)
    successor = identity(service)
    kept = objects(successor)
    assert successor != unit and kept
    bridge.gate = lambda method, path: 403 if unit in path else None
    until(lambda: service.execute('retired-snapshots')[0]['error'])
    release.set()
    until(lambda: objects(unit))
    failed, = service.execute('retired-snapshots')
    assert failed.keys() == {'unit', 'bucket', 'endpoint', 'retired', 'clean', 'error'}
    assert (failed['unit'], failed['bucket'], failed['endpoint']) == (unit, BUCKET, bridge.url)
    assert 'heron' not in json.dumps(failed)
    send(service, 2)
    settled(service, 'stored', 2)
    kept = objects(successor)
    assert objects(unit)
    bridge.gate = lambda method, path: None
    until(lambda: not objects(unit))
    recovered = until(lambda: next((row for row in service.execute('retired-snapshots') if not row['error']), None))
    assert recovered['clean'] > failed['clean'] and objects(successor) == kept


@pytest.mark.parametrize('settings', [{}, {'BOT_SNAPSHOT_ON_IDLE': '1', 'BOT_SNAPSHOT_BUCKET': 'another'}])
def test_the_next_host_sweeps_the_recorded_destination_only(service, bridge, monkeypatch, settings):
    unit, release = deleted_with_a_held_upload(service, bridge)
    service.close()
    release.set()
    until(lambda: objects(unit))
    another = Snapshots('another', f'bots/{unit}/')
    another.client.create_bucket(Bucket='another')
    another.client.put_object(Bucket='another', Key=f'bots/{unit}/kept', Body=b'x')
    for name in ('BOT_SNAPSHOT_ON_IDLE', 'BOT_SNAPSHOT_BUCKET'):
        monkeypatch.delenv(name)
    for name, value in settings.items():
        monkeypatch.setenv(name, value)
    later = Host(service.root, Unit, idle=0, pump=Answers)
    try:
        until(lambda: not objects(unit))
        assert another.residue() == [f'object:bots/{unit}/kept']
        assert [row['unit'] for row in later.execute('retired-snapshots')] == [unit]
    finally:
        later.close()


def test_a_sweep_that_hangs_holds_up_neither_the_bots_nor_the_host_stop(service, bridge):
    send(service, 1)
    settled(service, 'stored', 1)
    unit = identity(service)
    service.execute('delete', 'heron')
    until(lambda: not service.store.catalog())
    arrived, release = bridge.hold('GET', unit)
    assert arrived.wait(15)
    started = time.monotonic()
    service.execute('register', 'crane', 'other')
    service.execute('send', 'other', '1', 'hi')
    settled(service, 'stored', 1, 'crane')
    assert not release.is_set() and service.sweeper.is_alive()
    service.close()
    assert time.monotonic() - started < 10
    release.set()
    service.sweeper.join(15)
    assert not service.sweeper.is_alive()


def test_only_the_operator_ends_the_sweeps_of_a_prefix(service, bridge):
    send(service, 1)
    settled(service, 'stored', 1)
    unit = identity(service)
    assert service.execute('retired-snapshots') == []
    service.execute('delete', 'heron')
    until(lambda: not service.store.catalog())
    until(lambda: service.execute('retired-snapshots')[0]['clean'] > service.execute('retired-snapshots')[0]['retired'])
    for command in (['retired-snapshots'], ['forget-snapshots', unit]):
        with pytest.raises(ValueError, match='not a desk command'):
            service.as_desk(None, command)
    with pytest.raises(ValueError, match='unknown retired'):
        service.execute('forget-snapshots', 'heron')
    assert service.execute('forget-snapshots', unit) == {'forgotten': unit}
    assert service.execute('retired-snapshots') == []
    time.sleep(1)
    bridge.seen.clear()
    time.sleep(.5)
    assert bridge.seen == []


def test_sweeps_become_rarer_and_a_failure_is_retried_soon(tmp_path, monkeypatch):
    store = Control(tmp_path)
    outcomes = iter([None, None, None, None, RuntimeError('offline'), RuntimeError('offline'), None])
    delays = []

    def purge(self):
        if error := next(outcomes):
            raise error

    monkeypatch.setattr(Snapshots, 'purge', purge)
    try:
        store.register('heron', 'chat')
        store.confirm_generation('heron', store.issue_generation('heron'))
        unit = store.plan_snapshot('heron', BUCKET, None)['unit']
        store.begin_delete('heron')
        assert store.retired_snapshots() == []
        store.finish_delete('heron')
        sweeper = idle_snapshot.RetiredSweeper(store)
        for attempt in range(7):
            assert sweeper.step() and not sweeper.step()
            delays.append(sweeper.schedule[unit]['delay'])
            sweeper.schedule[unit]['due'] = 0
        assert delays == [.1, .2, .4, .4, .1, .2, .1]
    finally:
        store.close()


def test_a_delete_that_cannot_reach_the_bucket_stays_listed_until_a_retry(service, bridge):
    send(service, 1)
    settled(service, 'stored', 1)
    bridge.gate = lambda method, path: 403
    service.execute('delete', 'heron')
    until(lambda: service.pumps['heron'].phase == 'blocked')
    row, = service.execute('status')
    assert row['deleting'] and 'snapshot inventory' in row['error'] and objects()
    bridge.gate = lambda method, path: None
    root = service.root
    service.close()
    later = Host(root, Unit, idle=0, pump=Answers)
    try:
        until(lambda: not later.store.catalog())
        assert objects() == []
    finally:
        later.close()


def test_delete_removes_copies_that_a_killed_publisher_left(tmp_path):
    unit = ProcessRuntime(tmp_path / 'units/heron')
    unit.provision()
    copies = unit.scratch / '.unit-snapshot-x'
    copies.mkdir(parents=True)
    (copies / 'deerflow.db').write_text('private')
    assert str(unit.scratch) in unit.residue()
    unit.destroy()
    assert unit.residue() == [] and not list((tmp_path / 'units').iterdir())


# --- Recovery of a missing unit ----------------------------------------------


class Lost:
    """A stopped host whose Bot answered two messages, was backed up after each, and then lost its unit directory."""

    def __init__(self, service, aside):
        for seq in (1, 2):
            send(service, seq)
            settled(service, 'stored', seq)
        self.root, self.volume = service.root, service.pumps['heron'].runtime.root
        self.unit, self.aside = identity(service), aside
        service.close()
        self.login = self.volume.with_suffix('.login')
        self.login.write_text(json.dumps({'email': 'unit@example.com', 'password': 'synthetic'}))
        self.volume.rename(aside)

    def inspect(self):
        return unit_recovery.inspect(self.root, 'heron')

    def recover(self, unit=None, epoch=2, writer_stopped=True):
        return unit_recovery.recover(self.root, 'heron', unit or self.unit, epoch, writer_stopped)

    def edit(self, *statements):
        with closing(sqlite3.connect(self.root / 'control.db')) as connection, connection:
            for statement in statements:
                connection.execute(statement)

    def ledger(self):
        with closing(sqlite3.connect(self.root / 'control.db')) as connection:
            return list(connection.iterdump())

    def files(self):
        return {path.relative_to(self.root).as_posix(): path.read_bytes() if path.is_file() else None
                for path in self.root.rglob('*') if not path.name.startswith('control.db')}

    def command(self, *arguments):
        return [sys.executable, ROOT / 'unit_recovery.py', '--root', self.root, *arguments]


@pytest.fixture
def lost(service, tmp_path):
    return Lost(service, tmp_path / 'aside')


def assert_blocked(lost, message):
    """`inspect` names the reason, and `recover` changes neither the ledger nor any file."""
    ledger, files = lost.ledger(), lost.files()
    report = lost.inspect()
    assert not report['ready'] and any(message in blocker for blocker in report['blockers']), report
    with pytest.raises(SnapshotRefused, match=message):
        lost.recover()
    assert lost.ledger() == ledger and lost.files() == files


def test_a_recovered_unit_wakes_at_the_next_epoch_and_answers_waiting_mail(lost):
    store = Control(lost.root)
    store.accept('chat', '3', 'waits')
    store.close()
    ledger, files = lost.ledger(), lost.files()
    seen = subprocess.run(lost.command('inspect', 'heron'), capture_output=True, text=True, check=True)
    assert json.loads(seen.stdout) == {'bot': 'heron', 'unit': lost.unit, 'epoch': 2, 'waiting': 1, 'ready': True, 'blockers': []}
    assert lost.files() == files
    arguments = ('recover', 'heron', '--unit', lost.unit, '--epoch', '2')
    refused = subprocess.run(lost.command(*arguments), capture_output=True, text=True, check=False)
    assert refused.returncode == 1 and 'needs --writer-stopped' in refused.stderr and lost.files() == files
    done = subprocess.run(lost.command(*arguments, '--writer-stopped'), capture_output=True, text=True, check=True)
    assert json.loads(done.stdout)['recovered'] == str(lost.volume) and lost.ledger() == ledger
    assert {path.relative_to(lost.volume).as_posix() for path in lost.volume.rglob('*')} == {'.generation', 'db', 'db/deerflow.db'}
    assert json.loads((lost.volume / '.generation').read_text()) == {'unit': lost.unit, 'issued': 2}
    assert lost.volume.stat().st_mode & 0o777 == 0o700 and not lost.volume.with_suffix('.snapshot').exists()
    assert_blocked(lost, 'never replaced')

    later = Host(lost.root, Unit, idle=0, pump=Answers)
    try:
        settled(later, 'stored', 3)
        assert later.store.receipt('heron', 3)['reply'] == 'ok' and later.pumps['heron'].error is None
        with closing(sqlite3.connect(lost.volume / 'db/deerflow.db')) as connection:
            assert [row[0] for row in connection.execute('SELECT epoch FROM boots ORDER BY epoch')] == [1, 2, 3]
        assert dict(later.store.db.execute('SELECT issued,confirmed FROM generations').fetchone()) == {'issued': 3, 'confirmed': 3}
    finally:
        later.close()


def assert_wake_refused(service, volume, message='the unit is lost', present=False):
    """The Bot is blocked with its one message as it arrived. Nothing of a boot exists, on the disk or in the ledger."""
    pump = service.pumps['heron']
    boots = pump.runtime.boots
    until(lambda: pump.phase == 'blocked')
    pump.join(5)
    row, = service.execute('status')
    assert message in row['error'] and 'SNAPSHOTS.md' in row['error']
    assert not {'retry_token', 'editable_blocked', 'stop_token'} & row.keys()
    with pytest.raises(ValueError, match='stale retry'):
        service.execute('retry', 'heron', 'chat', None)
    assert (row['tail'], row['imported'], row['ack'], row['boot']) == (3, 2, 2, None)
    assert dict(service.store.db.execute('SELECT issued,confirmed FROM generations').fetchone()) == {'issued': 2, 'confirmed': 2}
    receipt = service.store.receipt('heron', 3)
    assert receipt['attempt'] == 1 and not receipt['run_personas']
    assert {receipt[name] for name in ('run_id', 'reply', 'admission_revision', 'shutdown_run')} == {None}
    assert pump.runtime.boots == boots and pump.runtime.lease is None and os.path.lexists(volume) == present
    assert snapshot(service)['epoch'] == 2


def lose_awake(service, aside):
    """Two answered and stored messages, then the unit directory disappears while the host runs."""
    for seq in (1, 2):
        send(service, seq)
        settled(service, 'stored', seq)
    volume = service.pumps['heron'].runtime.root
    volume.with_suffix('.login').write_text(json.dumps({'email': 'unit@example.com', 'password': 'synthetic'}))
    volume.rename(aside)
    return volume


@pytest.mark.parametrize('wake', ['message', 'alarm', 'restart'])
def test_a_wake_without_the_unit_is_blocked_and_leaves_the_recovery_open(service, tmp_path, wake):
    volume = lose_awake(service, tmp_path / 'aside')
    if wake == 'message':
        send(service, 3)
    elif wake == 'alarm':
        service.execute('alarm', 'heron', 'wake', '0', 'recall')
        until(lambda: service.tick() or service.store.catalog()[0]['tail'] == 3)
    if wake != 'restart':
        assert_wake_refused(service, volume)
    service.close()
    if wake == 'restart':
        store = Control(service.root)
        store.accept('chat', '3', 'waits')
        store.close()
    again = Host(service.root, Unit, idle=0, pump=Answers)
    try:
        assert_wake_refused(again, volume)
    finally:
        again.close()

    report = unit_recovery.inspect(service.root, 'heron')
    assert report['ready'] and (report['epoch'], report['waiting']) == (2, 1), report
    unit_recovery.recover(service.root, 'heron', report['unit'], 2, True)
    later = Host(service.root, Unit, idle=0, pump=Answers)
    try:
        settled(later, 'stored', 3)
        receipt = later.store.receipt('heron', 3)
        assert (receipt['reply'], receipt['attempt'], receipt['run_id']) == ('ok', 1, 'run-heron-3')
        row, = later.execute('status')
        assert (row['tail'], row['ack'], row['error']) == (3, 3, None) and later.pumps['heron'].runtime.boots == 1
        with closing(sqlite3.connect(volume / 'db/deerflow.db')) as connection:
            assert [epoch for epoch, in connection.execute('SELECT epoch FROM boots ORDER BY epoch')] == [1, 2, 3]
    finally:
        later.close()


@pytest.mark.parametrize(('change', 'message'), [
    ('malformed', 'is not valid'), ('stale', 'is at epoch 1'), ('foreign', 'another registration'), ('no database', 'the unit is lost')])
def test_a_wake_on_a_wrong_unit_changes_nothing_and_leaves_the_recovery_open(service, tmp_path, change, message):
    volume = lose_awake(service, tmp_path / 'aside')
    shutil.copytree(tmp_path / 'aside', volume)
    marker = volume / '.generation'
    if change == 'malformed':
        marker.write_text('{')
    elif change == 'no database':
        shutil.rmtree(volume / 'db')
    else:
        marker.write_text(json.dumps({'unit': 'b' * 32, 'issued': 2} if change == 'foreign' else {'unit': identity(service), 'issued': 1}))
    before = {path: path.read_bytes() if path.is_file() else None for path in volume.rglob('*')}
    send(service, 3)
    assert_wake_refused(service, volume, message, present=True)
    assert {path: path.read_bytes() if path.is_file() else None for path in volume.rglob('*')} == before
    service.close()
    assert 'never replaced' in unit_recovery.inspect(service.root, 'heron')['blockers'][0]
    volume.rename(tmp_path / 'wrong')
    report = unit_recovery.inspect(service.root, 'heron')
    assert report['ready'], report
    unit_recovery.recover(service.root, 'heron', report['unit'], 2, True)
    later = Host(service.root, Unit, idle=0, pump=Answers)
    try:
        settled(later, 'stored', 3)
        assert later.store.receipt('heron', 3)['attempt'] == 1 and later.pumps['heron'].error is None
    finally:
        later.close()


def test_a_bot_that_is_blocked_without_its_unit_can_be_deleted(service, tmp_path):
    volume = lose_awake(service, tmp_path / 'aside')
    send(service, 3)
    assert_wake_refused(service, volume)
    assert objects()
    service.execute('delete', 'heron')
    until(lambda: not service.store.catalog())
    assert objects() == [] and not list(volume.parent.iterdir())
    service.execute('register', 'heron', 'chat')
    send(service, 1)
    settled(service, 'stored', 1)


def test_the_boot_guard_checks_the_unit_and_epoch_of_a_recovered_marker(lost):
    lost.recover()
    marker = lost.volume / '.generation'
    recovered = marker.read_text()
    for permit in ({'issued': 2, 'confirmed': 1}, {'issued': 1, 'confirmed': 0}, {'issued': 4, 'confirmed': 3},
                   {'issued': 3, 'confirmed': 2, 'unit': 'b' * 32}):
        with pytest.raises(RuntimeError, match='wrong volume, rolled back generation or replayed permit'):
            advance(lost.volume, {'unit': lost.unit, **permit})
        assert marker.read_text() == recovered
    following = {'unit': lost.unit, 'issued': 3, 'confirmed': 2}
    assert advance(lost.volume, following) == following == json.loads(marker.read_text())


def test_a_recovered_unit_stays_stopped_until_its_owner_is_verified(lost):
    class Refused(Answers):
        def __init__(self, *arguments):
            super().__init__(*arguments)
            self.refusal = lambda: 'revoked'

    lost.recover()
    marker = (lost.volume / '.generation').read_text()
    later = Host(lost.root, Unit, idle=0, pump=Refused)
    try:
        send(later, 3)
        until(lambda: later.pumps['heron'].held == 'revoked')
        assert later.pumps['heron'].runtime.boots == 0 and later.store.pending('heron')['seq'] == 3
        assert later.store.db.execute('SELECT issued FROM generations').fetchone()[0] == 2
        assert (lost.volume / '.generation').read_text() == marker
    finally:
        later.close()


LEDGER_CHANGES = [
    ('UPDATE generations SET issued=3', 'last boot is epoch 3, confirmed 2'),
    ('UPDATE generations SET issued=3,confirmed=3', 'last boot is epoch 3, confirmed 3'),
    ('UPDATE snapshots SET epoch=1', 'but the snapshot is epoch 1'),
    ('DELETE FROM generations', 'another registration'),
    (f"UPDATE generations SET unit='{'b' * 32}'", 'another registration'),
    ('UPDATE bots SET tail=3,imported=3,ack=3', 'worked on messages after the snapshot'),
    ('UPDATE bots SET tail=3,imported=3', 'worked on messages after the snapshot'),
    ('UPDATE bots SET tail=3', 'queue is not intact'),
    ('UPDATE bots SET deleting=1', 'being deleted'),
    ("UPDATE bots SET boot='abc'", 'boot of the Bot did not end'),
    ('UPDATE snapshots SET epoch=NULL,manifest=NULL', 'no snapshot is recorded'),
    ('DELETE FROM snapshots', 'no snapshot is recorded'),
    (f"INSERT INTO cloud_units(bot,target,unit) VALUES('heron','cluster','{'c' * 32}')", 'cloud host'),
    ("INSERT INTO mail(bot,seq,source,event_id,text,admission_revision) VALUES('heron',3,'im','3','hi',0);UPDATE bots SET tail=3",
     'queue is not intact'),
]


def test_recovery_needs_a_snapshot_of_the_exact_current_state(lost, bridge, tmp_path):
    ledger, saved = lost.root / 'control.db', tmp_path / 'control.db'
    assert lost.inspect()['ready']
    shutil.copy(ledger, saved)
    bridge.seen.clear()
    for statements, message in LEDGER_CHANGES:
        lost.edit(*statements.split(';'))
        assert_blocked(lost, message)
        for suffix in ('-wal', '-shm'):
            Path(f'{ledger}{suffix}').unlink(missing_ok=True)
        shutil.copy(saved, ledger)
    assert bridge.seen == [] and lost.inspect()['ready']


@pytest.mark.parametrize('present', ['copy', 'empty', 'file', 'link'])
def test_recovery_never_replaces_anything_at_the_place_of_the_unit(lost, bridge, present):
    if present == 'copy':
        shutil.copytree(lost.aside, lost.volume)
    elif present == 'empty':
        lost.volume.mkdir()
    elif present == 'file':
        lost.volume.write_text('kept')
    else:
        lost.volume.symlink_to(lost.aside / 'nothing')
    bridge.seen.clear()
    assert_blocked(lost, 'never replaced')
    assert bridge.seen == []


def test_recovery_needs_a_usable_login(lost, tmp_path):
    kept = tmp_path / 'login'
    lost.login.rename(kept)
    assert_blocked(lost, 'no usable login')
    lost.login.symlink_to(kept)
    assert_blocked(lost, 'no usable login')
    lost.login.unlink()
    for content in ('', '[]', '{"email": "unit@example.com"}', '{' + ' ' * 5000 + '}'):
        lost.login.write_text(content)
        assert_blocked(lost, 'no usable login')


def test_a_running_host_a_publisher_or_a_wrong_operator_input_ends_a_recovery(lost, tmp_path):
    before = lost.files()
    for path, message in ((lost.root / '.control.lock', 'host is running'), (lost.volume.with_suffix('.lock'), 'holds the unit')):
        with exclusive(path):
            for attempt in (lost.inspect, lost.recover):
                with pytest.raises(SnapshotRefused, match=message):
                    attempt()
    for arguments, message in (({'writer_stopped': False}, 'needs --writer-stopped'), ({'epoch': 1}, 'not the recorded ones'),
                               ({'unit': 'b' * 32}, 'not the recorded ones')):
        with pytest.raises(SnapshotRefused, match=message):
            lost.recover(**arguments)
    with pytest.raises(SnapshotRefused, match='unknown Bot'):
        unit_recovery.inspect(lost.root, '../heron')
    (tmp_path / 'empty').mkdir()
    with pytest.raises(SnapshotRefused, match='no control ledger'):
        unit_recovery.inspect(tmp_path / 'empty', 'heron')
    assert lost.files() == before and not list((tmp_path / 'empty').iterdir())


@pytest.mark.parametrize('change', ['no manifest', 'other manifest', 'later payload', 'foreign object', 'offline'])
def test_recovery_needs_the_recorded_manifest_and_no_later_epoch(lost, bridge, change):
    storage = Snapshots(BUCKET, f'bots/{lost.unit}/')
    prefix = f'bots/{lost.unit}/epochs'
    if change == 'no manifest':
        storage.client.delete_object(Bucket=BUCKET, Key=f'{prefix}/2/MANIFEST')
        message = 'missing or is not the recorded one'
    elif change == 'other manifest':
        manifest = json.dumps({**storage.published(2), 'payload': 'd' * 32}, sort_keys=True, separators=(',', ':'))
        storage.client.put_object(Bucket=BUCKET, Key=f'{prefix}/2/MANIFEST', Body=manifest.encode())
        message = 'missing or is not the recorded one'
    elif change == 'later payload':
        storage.client.put_object(Bucket=BUCKET, Key=f'{prefix}/10/payload-{"d" * 32}', Body=b'x')
        message = 'later epochs, such as 10'
    elif change == 'foreign object':
        storage.client.put_object(Bucket=BUCKET, Key=f'bots/{lost.unit}/notes', Body=b'x')
        message = 'unexpected object'
    else:
        bridge.gate = lambda method, path: 403
        message = 'cannot read the snapshot manifest'
    assert_blocked(lost, message)


def test_a_damaged_payload_or_a_manifest_that_changes_after_the_check_leaves_nothing(lost, monkeypatch):
    before = lost.files()
    with monkeypatch.context() as patch:
        patch.setattr(unit_recovery, 'storage_blockers', lambda snapshots, row: [])
        lost.edit("UPDATE snapshots SET manifest=replace(manifest,'\"size\": ','\"size\": 1')")
        with pytest.raises(SnapshotRefused, match='not the expected one'):
            lost.recover()
        lost.edit("UPDATE snapshots SET manifest=replace(manifest,'\"size\": 1','\"size\": ')")
    storage = Snapshots(BUCKET, f'bots/{lost.unit}/')
    storage.client.put_object(Bucket=BUCKET, Key=storage._payload_key(storage.published(2)), Body=b'damaged')
    assert lost.inspect()['ready']
    with pytest.raises(RuntimeError, match='does not match its size and SHA-256'):
        lost.recover()
    assert lost.files() == before


def occupy(place, kind):
    if kind == 'file':
        place.write_text('kept')
    elif kind == 'link':
        place.symlink_to('nothing')
    else:
        place.mkdir()
        if kind == 'full':
            (place / 'kept').write_text('kept')


@pytest.mark.parametrize('kind', ['empty', 'full', 'file', 'link'])
def test_what_appears_during_a_recovery_is_never_replaced(lost, monkeypatch, kind):
    before, mark, seen = lost.files(), unit_recovery.mark_generation, []

    def late(staged, unit, epoch):
        mark(staged, unit, epoch)
        occupy(lost.volume, kind)
        seen.append(lost.volume.lstat())

    monkeypatch.setattr(unit_recovery, 'mark_generation', late)
    with pytest.raises(SnapshotRefused, match='appeared during the recovery'):
        lost.recover()
    after = lost.volume.lstat()
    assert (after.st_ino, after.st_mtime_ns) == (seen[0].st_ino, seen[0].st_mtime_ns)
    if kind == 'full':
        assert (lost.volume / 'kept').read_text() == 'kept'
        shutil.rmtree(lost.volume)
    elif kind == 'empty':
        lost.volume.rmdir()
    else:
        lost.volume.unlink()
    assert lost.files() == before


def test_files_that_reach_the_claimed_place_are_kept(lost, monkeypatch):
    rename = Path.rename

    def race(source, target):
        (target / 'kept').write_text('kept')
        return rename(source, target)

    monkeypatch.setattr(Path, 'rename', race)
    with pytest.raises(OSError, match='not empty'):
        lost.recover()
    assert [path.name for path in lost.volume.iterdir()] == ['kept'] and not lost.volume.with_suffix('.snapshot').exists()


@pytest.mark.parametrize(('target', 'name'), [(unit_recovery, 'mark_generation'), (Path, 'rename')])
@pytest.mark.parametrize('failure', [OSError('No space left on device'), SystemExit(143)])
def test_a_recovery_that_fails_before_the_move_leaves_nothing(lost, monkeypatch, target, name, failure):
    before = lost.files()

    def fail(*arguments):
        raise failure

    with monkeypatch.context() as patch:
        patch.setattr(target, name, fail)
        with pytest.raises(type(failure)):
            lost.recover()
    assert lost.files() == before
    lost.recover()


@pytest.mark.parametrize('ending', [signal.SIGTERM, signal.SIGHUP, signal.SIGKILL])
def test_an_interrupted_recovery_can_be_repeated(lost, bridge, ending):
    before, scratch = lost.files(), lost.volume.with_suffix('.snapshot')
    arrived, release = bridge.hold('GET', '/payload-')
    command = lost.command('recover', 'heron', '--unit', lost.unit, '--epoch', '2', '--writer-stopped')
    with subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as running:
        assert arrived.wait(15) and list(scratch.iterdir()) and not lost.volume.exists()
        with pytest.raises(BlockingIOError):
            Control(lost.root)
        running.send_signal(ending)
        assert running.wait(timeout=10) == (-ending if ending == signal.SIGKILL else 128 + ending)
    release.set()
    if ending != signal.SIGKILL:
        assert lost.files() == before
    lost.recover()
    assert (lost.volume / '.generation').is_file() and scratch.exists() == (ending == signal.SIGKILL)
    later = Host(lost.root, Unit, idle=0, pump=Answers)
    try:
        send(later, 3)
        settled(later, 'stored', 3)
        assert not scratch.exists()
    finally:
        later.close()


def test_the_ledger_of_a_killed_host_is_read_with_its_write_ahead_log(lost, tmp_path):
    copy = tmp_path / 'killed'
    with closing(sqlite3.connect(lost.root / 'control.db', isolation_level=None)) as connection:
        connection.execute('PRAGMA wal_autocheckpoint=0')
        connection.execute('UPDATE generations SET issued=3')
        copy.mkdir()
        for name in ('control.db', 'control.db-wal'):
            shutil.copy(lost.root / name, copy / name)
    shutil.copytree(lost.root / 'units', copy / 'units')
    assert 'last boot is epoch 3' in unit_recovery.inspect(copy, 'heron')['blockers'][0]


# --- The native Gateway ------------------------------------------------------


@pytest.mark.skipif(not (SOURCE.parent / 'revision').is_file(), reason='needs the snapshot of setup.sh')
def test_a_real_unit_is_backed_up_without_host_credentials_and_wakes_again(tmp_path, enabled, monkeypatch):
    environments = []

    class Recorded(ProcessRuntime):
        def _launch(self, env, port, log):
            child = super()._launch(env, port, log)
            environments.append(dict(env))
            return child

    service = Host(tmp_path / 'state', Recorded, idle=.2)
    try:
        service.execute('register', 'heron', 'chat')
        for seq, text in enumerate(('remember cedar', 'recall'), 1):
            send(service, seq, text)
            until(lambda seq=seq: service.store.receipt('heron', seq)['reply'] or service.pumps['heron'].error, timeout=90)
            until(lambda seq=seq: snapshot(service)['state'] in ('failed', 'skipped') or snapshot(service)['epoch'] == seq, timeout=60)
            assert snapshot(service) == {'state': 'stored', 'epoch': seq}, service.execute('status')
        assert 'cedar' in service.store.receipt('heron', 2)['reply']
        unit = identity(service)
        restore_unit(Snapshots(BUCKET, f'bots/{unit}/'), unit, 2, tmp_path / 'restored')
        note, = (tmp_path / 'restored').rglob('note.txt')
        assert 'cedar' in note.read_text()
        assert not [name for env in environments for name in env if name.startswith(('AWS_', 'BOT_SNAPSHOT'))]
        service.execute('delete', 'heron')
        until(lambda: not service.store.catalog(), timeout=30)
        assert objects() == [] and not list(Path(service.root / 'units').iterdir())
    finally:
        service.close()


@pytest.mark.skipif(not (SOURCE.parent / 'revision').is_file(), reason='needs the snapshot of setup.sh')
def test_a_real_gateway_wakes_on_a_recovered_unit_with_its_memory_files_and_external_thread(tmp_path, enabled):
    def answered(service, seq):
        until(lambda: service.store.receipt('heron', seq)['reply'] or service.pumps['heron'].error, timeout=90)
        until(lambda: snapshot(service)['state'] in ('failed', 'skipped') or snapshot(service)['epoch'] == seq, timeout=60)
        assert snapshot(service) == {'state': 'stored', 'epoch': seq}, service.execute('status')
        return service.store.receipt('heron', seq)['reply']

    service = Host(tmp_path / 'state', ProcessRuntime, idle=.2)
    try:
        service.execute('register', 'heron', 'chat')
        send(service, 1, 'remember cedar')
        assert 'write_file: OK' in answered(service, 1)
        thread = service.execute('external', 'heron', 'group')['thread']
        service.execute('send', 'group', 'a', 'hello')
        assert answered(service, 2) == 'Heron: hello'
        unit, root = identity(service), service.pumps['heron'].runtime.root
        until(lambda: service.pumps['heron'].phase == 'stopped')
        root.rename(tmp_path / 'aside')
        send(service, 3, 'recall')
        service.execute('send', 'group', 'b', 'recall')
        until(lambda: service.pumps['heron'].phase == 'blocked')
        assert 'the unit is lost' in service.pumps['heron'].error and not root.exists()
        row, = service.execute('status')
        assert (row['tail'], row['imported'], row['ack'], row['boot']) == (4, 2, 2, None)
    finally:
        service.close()
    report = unit_recovery.inspect(service.root, 'heron')
    assert report['ready'] and (report['epoch'], report['waiting']) == (2, 2), report
    unit_recovery.recover(service.root, 'heron', unit, 2, True)
    assert not [name for name in ('.permit', 'unit.yaml', 'home/.jwt_secret', 'home/.credentials_key') if (root / name).exists()]
    later = Host(service.root, ProcessRuntime, idle=.2)
    try:
        outside = until(lambda: later.store.receipt('heron', 4)['reply'] or later.pumps['heron'].error, timeout=90)
        reply = later.store.receipt('heron', 3)['reply']
        assert 'Notebook preference: cedar' in reply and 'File entry: cedar' in reply, reply
        assert outside == EXTERNAL_FAILURE  # it asked for a tool, and there is none
        until(lambda: later.pumps['heron'].phase == 'stopped', timeout=60)
        assert dict(later.store.db.execute('SELECT unit,issued,confirmed FROM generations').fetchone()) == {
            'unit': unit, 'issued': 3, 'confirmed': 3}
        receipts = [later.store.receipt('heron', seq) for seq in (1, 2, 3, 4)]
        assert [receipt['attempt'] for receipt in receipts] == [1] * 4
        with closing(sqlite3.connect(f'{(root / "db/deerflow.db").as_uri()}?mode=ro', uri=True)) as connection:
            runs = dict(connection.execute('SELECT run_id,thread_id FROM runs').fetchall())
        assert runs == dict(zip([receipt['run_id'] for receipt in receipts], ['bot-heron', thread, 'bot-heron', thread], strict=True))
    finally:
        later.close()
