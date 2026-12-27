"""Offline tests of snapshots at an idle stop. The real publisher process reaches Moto through a loopback bridge."""
import http.server
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from pathlib import Path

import httpx
import pytest

import cells
import host
import idle_snapshot
import model_proxy
import owner
from control import Control
from fixtures import until
from host import Host
from object_store import Snapshots
from runtime import SOURCE, ProcessRuntime, exclusive
from unit_snapshot import restore_unit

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
        self.child = subprocess.Popen([sys.executable, '-c', GATEWAY, str(host.ROOT / 'unit'), json.dumps(permit), self.behavior],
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
    ('docker', {}, 'process backend only'),
    ('cells', {}, 'process backend only'),
    ('kubernetes', {}, 'process backend only'),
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
    monkeypatch.setattr(host, 'HELD_RETRY', .05)
    monkeypatch.setattr(host, 'REVOKE_GRACE', .1)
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


def test_a_publication_that_hangs_ends_at_its_deadline(service, bridge, monkeypatch):
    monkeypatch.setattr(idle_snapshot, 'TIMEOUT', 2)
    arrived, release = bridge.hold()
    send(service, 1)
    assert arrived.wait(15)
    settled(service, 'failed', None)
    assert not service.snapshots.line.tickets
    exclusive(service.pumps['heron'].runtime.root / '.writer').close()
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
    job = {'root': str(unit.root), 'scratch': str(unit.scratch), 'unit': identity_of(root), 'epoch': 1,
           'bucket': BUCKET, 'endpoint': bridge.url}
    orphan = subprocess.Popen([sys.executable, host.ROOT / 'idle_snapshot.py'], stdin=subprocess.PIPE, text=True)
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
    monkeypatch.setattr(host, 'HELD_RETRY', .05)
    monkeypatch.setattr(host, 'REVOKE_GRACE', .1)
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
