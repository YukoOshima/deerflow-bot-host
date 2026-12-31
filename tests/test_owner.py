"""Owner authorization: the classic Gateway verdict, every wake source, revocation while awake and the IM contract."""
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import httpx
import jwt
import pytest

from bot_host import owner
from bot_host.edge import host, pump
from bot_host.edge.host import Host
from bot_host.ledger.control import Control
from bot_host.units import model_proxy
from bot_host.units.runtime import SOURCE
from drills.fake_classic import ALICE, BOB, FakeClassic, token, write_token
from drills.fake_provider import FakeProvider
from drills.fixtures import until


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    for name in ('BOT_MODEL_API_KEY', 'BOT_MODEL_BASE_URL', 'BOT_MODEL', 'BOT_DEERFLOW_ROOT'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(model_proxy, '_shared', None)
    monkeypatch.setattr(owner, 'INTERVAL', .2)
    monkeypatch.setattr(pump, 'HELD_RETRY', .05)
    monkeypatch.setattr(pump, 'REVOKE_GRACE', .2)
    yield
    if model_proxy._shared:
        model_proxy._shared.close()


@pytest.fixture
def classic():
    classic = FakeClassic()
    yield classic
    classic.close()


class FakeUnit:
    sentinel = None

    def __init__(self, root):
        self.root, self.boots, self.running, self.stubborn = root, 0, False, 0

    def provision(self):
        pass

    attach_volume = destroy = provision

    def resume(self):
        self.boots += 1
        self.running = True

    def kill(self):
        self.running = False

    def drain(self):
        return 'drained'

    def pause(self):
        if self.stubborn:
            self.stubborn -= 1
            raise RuntimeError('stop not confirmed')
        if self.sentinel:
            self.sentinel.revoke(self.root)
        self.running = False

    def residue(self):
        return []


class Answers(host.Pump):
    def attempt(self, event):
        run_id = f"run-{self.bot}-{event['seq']}"
        self.store.record_import(self.bot, event['seq'], run_id, event['attempt'])
        return self.store.send_once(self.bot, event['seq'], event['route'], 'ok', status='success', run_id=run_id).status == 'accepted'


@pytest.fixture
def service(tmp_path, classic):
    service = Host(tmp_path / 'state', FakeUnit, idle=600, pump=Answers, owner_gateway=classic.url)
    for name in ('alice', 'bob'):
        service.ingress(['enroll-owner', write_token(tmp_path, name)])
    service.execute('register-for', ALICE, 'heron', 'chat')
    yield service
    service.close()


def reply(service, seq, bot='heron'):
    return until(lambda: service.store.receipt(bot, seq)['reply'], timeout=5)


@pytest.mark.parametrize('value', ['http://gateway.example', 'https://user:pass@gateway.example', 'https://gateway.example/', 'ftp://localhost',
                                   'https://gateway.example/path', 'gateway.example', '', 'https://', 'https://gateway.example?x', 'http://localhost:0'])
def test_credentials_only_travel_to_an_exact_safe_origin(value, tmp_path):
    with pytest.raises(ValueError):
        owner.origin(value)
    with pytest.raises(ValueError):
        Host(tmp_path / 'state', FakeUnit, owner_gateway=value)
    assert not (tmp_path / 'state').exists()


NO_AUTHENTICATION = 'the Gateway does not require authentication'
CHECK_FAILED = 'the Gateway check failed: '


@pytest.mark.parametrize(('fault', 'reason'), [
    ('hang', CHECK_FAILED + '(deadline|ReadTimeout)'), ('trickle', CHECK_FAILED + 'deadline'), ('offline', CHECK_FAILED + 'ConnectError'),
    ('redirect', CHECK_FAILED + '302'), ('text', CHECK_FAILED + 'JSONDecodeError'), ('auth-disabled', NO_AUTHENTICATION),
    (500, CHECK_FAILED + '500'), (503, CHECK_FAILED + '503'), (404, CHECK_FAILED + '404'), (403, CHECK_FAILED + '403')])
def test_every_unusable_answer_is_a_refusal_within_the_deadline(classic, tmp_path, monkeypatch, fault, reason):
    gateway = owner.Gateway(classic.url)
    path = write_token(tmp_path, 'alice')
    assert gateway.token(path) == ALICE and gateway.session('alice.session') == ALICE
    if fault == 'offline':
        classic.close()
    else:
        classic.fault = fault
    if fault in ('hang', 'trickle'):  # the others answer, and a busy machine may need its time for that
        monkeypatch.setattr(owner, 'DEADLINE', .5)
    seen = len(classic.seen)
    started = time.monotonic()
    with pytest.raises(owner.Unverified) as refusal:
        gateway.token(path)
    assert re.fullmatch(reason, str(refusal.value)) and not refusal.value.denied
    assert all(authorization is None for _, authorization, _ in classic.seen[seen:])
    with pytest.raises(owner.Unverified):
        gateway.session('alice.session')
    assert time.monotonic() - started < 3


def test_revoked_reset_and_unreadable_credentials_are_refused(classic, tmp_path):
    gateway = owner.Gateway(classic.url)
    path = write_token(tmp_path, 'alice')
    classic.resetting.add(ALICE)
    with pytest.raises(owner.Unverified):
        gateway.token(path)
    classic.resetting.clear()
    classic.disabled.add(ALICE)
    with pytest.raises(owner.Unverified) as refusal:
        gateway.session('alice.session')
    assert refusal.value.denied
    classic.disabled.clear()
    seen = len(classic.seen)
    for session in ('', 'a b', 'a;access_token=b', 'a\r\nX: y'):
        with pytest.raises(owner.Unverified):
            gateway.session(session)
    Path(path).write_text('not a token')
    for missing in (path, str(tmp_path / 'absent'), str(tmp_path)):
        with pytest.raises(owner.Unverified):
            gateway.token(missing)
    assert len(classic.seen) == seen


def test_enrollment_needs_a_private_live_token(classic, tmp_path):
    store = Control(tmp_path / 'state', owned=True)
    owners = owner.Owners(owner.Gateway(classic.url), store)
    path = write_token(tmp_path, 'alice')
    os.chmod(path, 0o644)
    for bad in (path, 'relative.token'):
        with pytest.raises(ValueError):
            owners.enroll(bad)
    os.chmod(path, 0o600)
    classic.disabled.add(ALICE)
    with pytest.raises(owner.Unverified):
        owners.enroll(path)
    classic.disabled.clear()
    with pytest.raises(PermissionError):
        store.register('heron', 'chat', account=ALICE)
    assert owners.enroll(path) == ALICE and owners.check(ALICE) is None
    assert owners.check(BOB) and owners.check(None)
    Path(path).write_text(token('bob'))
    assert 'another account' in owners.check(ALICE)
    store.close()
    assert token('alice').encode() not in (tmp_path / 'state/control.db').read_bytes()


def within(seconds, call):
    """The error of a call that must not hang."""
    errors = []

    def run():
        try:
            call()
        except (OSError, ValueError, owner.Unverified) as error:
            errors.append(error)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(seconds)
    assert not thread.is_alive()
    return errors[0] if errors else None


@pytest.mark.parametrize(('kind', 'reason'), [('fifo', 'regular file'), ('directory', 'regular file'), ('link to a FIFO', 'regular file'),
                                              (0o640, 'private'), (0o604, 'private'), (0o620, 'private'), ('link to a public file', 'private')])
def test_a_rotated_token_file_is_checked_on_every_read(classic, tmp_path, kind, reason):
    store = Control(tmp_path / 'state', owned=True)
    owners = owner.Owners(owner.Gateway(classic.url), store)
    path = Path(write_token(tmp_path, 'alice'))
    assert owners.enroll(str(path)) == ALICE and owners.check(ALICE) is None
    path.unlink()
    target = tmp_path / 'target' if str(kind).startswith('link') else path
    if 'fifo' in str(kind).lower():
        os.mkfifo(target, 0o600)
    elif kind == 'directory':
        target.mkdir(0o700)
    else:
        target.write_text(token('alice'))
        target.chmod(kind if isinstance(kind, int) else 0o644)
    if target != path:
        path.symlink_to(target)
    seen, verdicts = len(classic.seen), []
    assert within(3, lambda: verdicts.append(owners.check(ALICE))) is None and reason in verdicts[0]
    assert isinstance(within(3, lambda: owners.enroll(str(path))), ValueError)
    assert len(classic.seen) == seen
    path.rmdir() if kind == 'directory' else path.unlink()
    write_token(tmp_path, 'alice')
    assert owners.check(ALICE) is None
    store.close()


def test_the_checked_token_file_is_the_one_that_is_read(tmp_path, monkeypatch):
    path = Path(write_token(tmp_path, 'alice'))
    inspect = os.fstat

    def swap(handle):
        status = inspect(handle)
        path.unlink()
        path.write_text(token('bob'))
        path.chmod(0o644)
        return status

    with monkeypatch.context() as patched:
        patched.setattr(owner.os, 'fstat', swap)
        assert owner.private_text(path).strip() == token('alice')
    with pytest.raises(ValueError, match='private'):
        owner.private_text(path)


def test_modes_never_share_a_state_directory(tmp_path, monkeypatch, classic):
    for owned in (True, False):
        root = tmp_path / str(owned)
        store = Control(root, owned=owned)
        with pytest.raises(ValueError):
            store.register('heron', 'chat', account=None if owned else ALICE)
        if owned:
            store.enroll(ALICE, '/token')
        store.register('heron', 'chat', account=ALICE if owned else None)
        store.close()
        with pytest.raises(ValueError, match='other mode'):
            Control(root, owned=not owned)
        Control(root, owned=owned).close()
    monkeypatch.setenv('BOT_DEERFLOW_ROOT', str(tmp_path))
    with pytest.raises(ValueError, match='single-user catalog'):
        Host(tmp_path / 'other', FakeUnit, owner_gateway=classic.url)


def test_no_ingress_wakes_a_bot_of_an_unverified_owner(service, classic):
    classic.disabled.add(ALICE)
    worker = service.pumps['heron']
    service.execute('send', 'chat', '1', 'from IM')
    service.execute('web', 'chat', '2', 'from web')
    service.execute('alarm', 'heron', 'alarm', '0', 'from alarm')
    service.tick()
    until(lambda: worker.held)
    time.sleep(.3)
    assert worker.runtime.boots == 0 and worker.phase == 'stopped' and worker.is_alive() and not worker.error
    assert service.store.catalog()[0]['tail'] == 3
    classic.disabled.clear()
    for seq in (1, 2, 3):
        assert reply(service, seq) == 'ok'
    assert worker.runtime.boots == 1 and worker.held is None


def test_no_item_request_reaches_a_unit_of_an_unverified_owner(service, classic, monkeypatch):
    monkeypatch.setattr(owner, 'INTERVAL', 60)
    seen, worker = [], service.pumps['heron']
    monkeypatch.setattr(FakeUnit, 'items', lambda unit, change=None: seen.append(change) or [], raising=False)

    def ask():
        return service.answer_items(*service.item_request(['items', 'heron']))

    classic.disabled.add(ALICE)
    with pytest.raises(PermissionError, match='owner not verified'):
        ask()
    with pytest.raises(PermissionError, match='owner not verified'):
        worker.ask_items().result(5)
    assert worker.runtime.boots == 0 and seen == [] and worker.is_alive() and worker.phase == 'stopped'
    classic.disabled.clear()
    assert ask() == [] and seen == [None] and worker.runtime.boots == 1 and worker.phase == 'idle'
    classic.disabled.add(ALICE)
    with pytest.raises(PermissionError, match='owner not verified'):
        ask()
    assert seen == [None] and service.store.catalog()[0]['tail'] == 0
    with pytest.raises(ValueError, match='not a desk command'):
        service.as_desk(ALICE, ['items', 'heron'])


@pytest.mark.parametrize('moment', ['boot', 'request'])
def test_a_revocation_ends_an_item_request(service, classic, monkeypatch, moment):
    entered, worker = threading.Event(), service.pumps['heron']

    def held(unit, change=None):
        entered.set()
        assert worker.revoked.wait(5)
        raise httpx.RemoteProtocolError('killed')

    monkeypatch.setattr(FakeUnit, 'resume' if moment == 'boot' else 'items', held, raising=False)
    future = worker.ask_items()
    assert entered.wait(5)
    classic.disabled.add(ALICE)
    error = future.exception(5)
    assert isinstance(error, PermissionError) if moment == 'boot' else 'outcome is unknown' in str(error)
    until(lambda: worker.phase == 'stopped' and not worker.revoked.is_set(), timeout=5)
    assert worker.is_alive() and not worker.error and not worker.runtime.running


@pytest.mark.parametrize(('fault', 'reason'), [
    ('hang', CHECK_FAILED + '(deadline|ReadTimeout)'), (503, CHECK_FAILED + '503'), ('auth-disabled', NO_AUTHENTICATION)])
def test_restart_with_pending_mail_stays_asleep_until_the_owner_is_verified(tmp_path, classic, monkeypatch, fault, reason):
    if fault == 'hang':
        monkeypatch.setattr(owner, 'DEADLINE', 2)
    store = Control(tmp_path / 'state', owned=True)
    store.enroll(ALICE, write_token(tmp_path, 'alice'))
    store.register('heron', 'chat', account=ALICE)
    store.accept('chat', '1', 'before the crash')
    store.close()
    classic.fault = fault
    service = Host(tmp_path / 'state', FakeUnit, idle=600, pump=Answers, owner_gateway=classic.url)
    try:
        worker = service.pumps['heron']
        assert re.fullmatch(reason, until(lambda: worker.held))
        assert worker.runtime.boots == 0
        classic.fault = None
        classic.released.set()
        assert reply(service, 1) == 'ok'
    finally:
        service.close()


@pytest.mark.parametrize('change', ['disabled', 'outage', 'token file', 'public token file'])
def test_an_idle_awake_unit_is_paused_after_revocation_and_wakes_again(service, classic, tmp_path, change):
    worker = service.pumps['heron']
    service.execute('send', 'chat', '1', 'hello')
    reply(service, 1)
    time.sleep(.5)
    assert worker.phase == 'idle' and worker.runtime.running
    worker.runtime.stubborn = 1
    if change == 'disabled':
        classic.disabled.add(ALICE)
    elif change == 'outage':
        classic.fault = 503
    elif change == 'public token file':
        (tmp_path / 'alice.token').chmod(0o644)
    else:
        (tmp_path / 'alice.token').rename(tmp_path / 'moved')
    until(lambda: worker.phase == 'stopped' and not worker.revoked.is_set(), timeout=3)
    assert not worker.runtime.running and worker.is_alive() and service.execute('status')[0]['held']
    service.execute('send', 'chat', '2', 'later')
    time.sleep(.3)
    assert worker.runtime.boots == 1
    classic.disabled.clear()
    classic.fault = None
    if change == 'token file':
        (tmp_path / 'moved').rename(tmp_path / 'alice.token')
    (tmp_path / 'alice.token').chmod(0o600)
    assert reply(service, 2) == 'ok' and worker.runtime.boots == 2


def test_an_unconfirmed_stop_blocks_and_the_replacement_verifies_again(service, classic):
    worker = service.pumps['heron']
    service.execute('send', 'chat', '1', 'hello')
    reply(service, 1)
    worker.runtime.stubborn = 2
    classic.disabled.add(ALICE)
    until(lambda: not worker.is_alive(), timeout=3)
    row = service.execute('status')[0]
    assert row['phase'] == 'blocked' and row['stop_token']
    service.execute('send', 'chat', '2', 'later')
    service.execute('confirm-stop', 'heron', row['stop_token'])
    replacement = service.pumps['heron']
    until(lambda: replacement.held)
    assert replacement.runtime.boots == 1
    classic.disabled.clear()
    assert reply(service, 2) == 'ok'


@pytest.mark.parametrize('failures', [1, 2])
def test_the_interrupted_run_survives_until_its_stop_is_confirmed(service, classic, monkeypatch, failures):
    worker = service.pumps['heron']
    unit, run_id = worker.runtime, 'run-heron-1'
    imported = threading.Event()

    def interrupted_turn(event):
        service.store.record_import('heron', event['seq'], run_id, event['attempt'])
        imported.set()
        worker.interrupted.wait(5)
        worker.shutdown_run = (event['seq'], event['attempt'], run_id)
        return False

    monkeypatch.setattr(worker, 'attempt', interrupted_turn)
    service.execute('send', 'chat', '1', 'hello')
    assert imported.wait(5)
    unit.stubborn = 1 + failures
    classic.disabled.add(ALICE)
    for failure in range(failures):
        until(lambda: not service.pumps['heron'].is_alive(), timeout=5)
        row = service.execute('status')[0]
        assert row['phase'] == 'blocked' and service.store.pending('heron')['shutdown_run'] is None, failure
        service.execute('confirm-stop', 'heron', row['stop_token'])
    replacement = service.pumps['heron']
    until(lambda: replacement.held, timeout=5)
    pending = service.store.pending('heron')
    assert (pending['run_id'], pending['attempt'], pending['shutdown_run']) == (run_id, 1, run_id)
    classic.disabled.clear()
    assert reply(service, 1) == 'ok' and unit.boots == 2
    assert not replacement.error and replacement.shutdown_run is None


class SlowSentinel:
    """Holds a revocation between its flags and its kills, until the test lets it go on."""

    def __init__(self, unit):
        self.unit, self.roots = unit, []
        self.entered, self.release = threading.Event(), threading.Event()
        unit.pause = self.pause
        unit.sentinel = self

    def pause(self):
        if self.unit.stubborn:
            self.unit.stubborn -= 1
            raise RuntimeError('stop not confirmed')
        self.unit.running = False

    def revoke(self, root):
        self.roots.append(root)
        self.entered.set()
        assert self.release.wait(10)
        self.unit.running = False


def test_a_hold_that_overtakes_the_revocation_leaves_no_interrupt(service):
    worker = service.pumps['heron']
    unit = worker.runtime
    service.execute('send', 'chat', '1', 'hello')
    reply(service, 1)
    stale = worker.watch.revoke
    slow = SlowSentinel(unit)
    revocation = threading.Thread(target=stale, args=('drill',))
    revocation.start()
    try:
        assert slow.entered.wait(5)
        until(lambda: worker.phase == 'stopped' and not worker.revoked.is_set(), timeout=3)
        assert not worker.interrupted.is_set()
        service.execute('send', 'chat', '2', 'later')
        time.sleep(.5)
        assert unit.boots == 1 and revocation.is_alive() and worker.is_alive()
    finally:
        slow.release.set()
    assert reply(service, 2) == 'ok'
    revocation.join(5)
    assert not revocation.is_alive() and unit.boots == 2 and unit.running
    kills = []
    worker.consumer = type('Consumer', (), {'kill': lambda self: kills.append(self)})()
    stale('late')
    assert unit.running and slow.roots == [unit.root] and not kills
    assert worker.held is None and not worker.revoked.is_set() and not worker.interrupted.is_set()


def test_a_blocked_worker_is_not_replaced_while_its_revocation_runs(service):
    worker = service.pumps['heron']
    unit = worker.runtime
    service.execute('send', 'chat', '1', 'hello')
    reply(service, 1)
    slow = SlowSentinel(unit)
    unit.stubborn = 2
    revocation = threading.Thread(target=worker.watch.revoke, args=('drill',))
    revocation.start()
    try:
        until(lambda: worker.phase == 'blocked', timeout=5)
        time.sleep(.3)
        assert worker.is_alive() and 'stop_token' not in service.execute('status')[0]
        with pytest.raises(ValueError, match='no matching'):
            service.execute('confirm-stop', 'heron', worker.stop_token)
    finally:
        slow.release.set()
    worker.join(5)
    revocation.join(5)
    assert not worker.is_alive() and not revocation.is_alive()
    service.execute('send', 'chat', '2', 'later')
    service.execute('confirm-stop', 'heron', service.execute('status')[0]['stop_token'])
    assert reply(service, 2) == 'ok' and unit.boots == 2 and unit.running


@pytest.mark.filterwarnings('ignore::pytest.PytestUnhandledThreadExceptionWarning')
def test_a_check_that_breaks_revokes():
    refusals = []

    def broken():
        raise MemoryError

    watch = owner.Watch(broken, refusals.append)
    watch.start()
    watch.join(5)
    assert refusals == ['the owner check broke'] and not watch.is_alive()


def test_revocation_during_a_boot_never_dispatches(service, classic, monkeypatch):
    worker = service.pumps['heron']
    unit = worker.runtime
    started = threading.Event()

    def resume():
        unit.boots += 1
        unit.running = True
        started.set()
        while unit.running:
            time.sleep(.01)
        raise RuntimeError('Gateway failed')

    real = unit.resume
    monkeypatch.setattr(unit, 'resume', resume)
    service.execute('send', 'chat', '1', 'hello')
    assert started.wait(5)
    classic.disabled.add(ALICE)
    until(lambda: worker.phase == 'stopped' and not worker.revoked.is_set(), timeout=5)
    assert not worker.error and service.store.pending('heron')['run_id'] is None
    monkeypatch.setattr(unit, 'resume', real)  # `undo` would also restore the long waits of the Host
    classic.disabled.clear()
    assert reply(service, 1) == 'ok'


def test_owners_only_reach_their_own_bots(service):
    service.execute('register-for', BOB, 'crane', 'other')
    service.execute('web', 'other', '1', 'private')
    assert [row['bot'] for row in service.as_desk(ALICE, ['status'])] == ['heron']
    assert [row['bot'] for row in service.as_desk(BOB, ['status'])] == ['crane']
    assert service.as_desk(BOB, ['history', 'other', 'crane'])[0]['text'] == 'private'
    for command in (['history', 'other', 'crane'], ['history', 'other'], ['web', 'other', '2', 'x', 'crane'], ['web', 'other', '2', 'x'],
                    ['web', 'other', '2', 'x', 'heron'], ['handoff', 'other', '2', 'x', 'crane', ''], ['handoff', 'other', '2', 'x', 'heron', ''],
                    ['delete', 'crane', 'other'], ['delete', 'crane'], ['delete', 'heron'], ['delete', 'heron', 'other'],
                    ['retry', 'crane', 'other', 'token'], ['update', 'crane', 'other', 'Name', '', {}], ['stream', 'crane', 'other', 1, 'run'],
                    ['receipt', 'crane', '1'], ['send', 'other', '2', 'x'], ['grant', 'heron', 'name', 'https://example.com'],
                    ['register-for', BOB, 'new', 'new'], ['alarm', 'heron', 'x', '0', 'x'], ['status', 'all'], []):
        with pytest.raises((ValueError, PermissionError)):
            assert service.as_desk(ALICE, command) == 'refused'
    with pytest.raises(ValueError, match='different modes'):
        service.as_desk(None, ['status'])
    with pytest.raises(PermissionError):
        service.as_desk('33333333-3333-4333-8333-333333333333', ['register', 'new', 'new'])
    assert service.store.catalog()[1]['tail'] == 1 and not service.store.deleting('crane')


def test_im_contract_binds_one_registration_and_one_live_owner(service, classic):
    binding = service.ingress(['im-binding', 'heron', 'chat'])
    assert binding.keys() == {'registration_id'} and len(binding['registration_id']) == 64
    address = ['heron', 'chat', binding['registration_id']]
    sent = service.ingress(['im-send', *address, 'event', 'hello'])
    assert sent == {'bot': 'heron', 'seq': 1} == service.ingress(['im-send', *address, 'event', 'hello'])
    reply(service, 1)
    assert service.ingress(['im-receipt', *address, 1]) == service.execute('receipt', 'heron', 1) == service.ingress(['im-receipt', *address, '1'])
    service.execute('register-for', ALICE, 'crane', 'other')
    other = service.ingress(['im-binding', 'crane', 'other'])['registration_id']
    for wrong in (['heron', 'other', address[2]], ['crane', 'chat', address[2]], ['heron', 'chat', other], ['heron', 'chat', ''],
                  ['unknown', 'chat', address[2]]):
        for command in (['im-send', *wrong, 'new', 'text'], ['im-receipt', *wrong, 1]):
            with pytest.raises(ValueError, match='unknown binding'):
                service.ingress(command)
    with pytest.raises(ValueError, match='bad ingress command'):
        service.ingress(['im-send', 'heron', 'chat', None, 'new', 'text'])
    for command in (['im-binding', 'heron', 'other'], ['im-send', *address, 'event', 'changed'], ['im-send', *address, 'new', ' '], ['im-receipt', *address, 9]):
        with pytest.raises(ValueError):
            service.ingress(command)
    classic.disabled.add(ALICE)
    for command in (['im-binding', 'heron', 'chat'], ['im-send', *address, 'late', 'text'], ['im-receipt', *address, 1]):
        with pytest.raises(PermissionError):
            service.ingress(command)
    assert service.store.catalog()[0]['tail'] == 1
    classic.disabled.clear()
    service.execute('delete', 'heron', 'chat')
    until(lambda: service.tick() or 'heron' not in service.pumps)
    for command in (['im-binding', 'heron', 'chat'], ['im-send', *address, 'late', 'text'], ['im-receipt', *address, 1]):
        with pytest.raises(ValueError, match='unknown binding'):
            service.ingress(command)
    service.execute('register-for', ALICE, 'heron', 'chat')
    for command in (['im-send', *address, 'late', 'text'], ['im-receipt', *address, 1]):
        with pytest.raises(ValueError, match='unknown binding'):
            service.ingress(command)
    assert service.ingress(['im-binding', 'heron', 'chat'])['registration_id'] != address[2]


def test_a_worker_receipt_needs_the_live_owner_of_its_own_bot(service, classic):
    service.execute('register-for', BOB, 'crane', 'other')
    address = ['heron', 'chat', service.store.registration_id('heron')]
    receipt = 'c' * 32, 'completed', 'built'
    classic.disabled.update((ALICE, BOB))
    for wrong in (['crane', 'other', address[2]], ['heron', 'chat', service.store.registration_id('crane')]):
        with pytest.raises(ValueError, match='unknown binding'):
            service.ingress(['worker-receipt', *wrong, *receipt])
    with pytest.raises(PermissionError, match='owner not verified'):
        service.ingress(['worker-receipt', *address, *receipt])
    assert [row['tail'] for row in service.store.catalog()] == [0, 0] and service.pumps['heron'].runtime.boots == 0
    classic.disabled.clear()
    assert service.ingress(['worker-receipt', *address, *receipt]) == {'bot': 'heron', 'seq': 1}
    assert reply(service, 1) == 'ok' and service.store.receipt('heron', 1)['source'] == 'worker'
    for account in (ALICE, BOB):
        with pytest.raises(ValueError, match='not a desk command'):
            service.as_desk(account, ['worker-receipt', *address, *receipt])


def test_a_hung_gateway_does_not_stall_other_host_commands(classic, monkeypatch):
    monkeypatch.setattr(owner, 'DEADLINE', 3)
    with tempfile.TemporaryDirectory(dir='/tmp') as state:
        root = Path(state)
        control = str(root / 'control.sock')
        with host.Server(control, host.Handler) as server:
            service = server.host = Host(root, FakeUnit, idle=600, pump=Answers, owner_gateway=classic.url)
            thread = threading.Thread(target=server.serve_forever, args=(.01,))
            thread.start()
            try:
                assert host.request_host(control, ['enroll-owner', write_token(root, 'alice')]) == {'account': ALICE}
                host.request_host(control, ['register-for', ALICE, 'heron', 'chat'])
                binding = host.request_host(control, ['im-binding', 'heron', 'chat'])
                classic.fault = 'hang'
                answers = []
                command = ['im-send', 'heron', 'chat', binding['registration_id'], 'event', 'text']
                waiting = threading.Thread(target=lambda: answers.append(host.request_host(control, command)))
                waiting.start()
                time.sleep(.2)
                started = time.monotonic()
                assert host.request_host(control, ['status'])[0]['bot'] == 'heron'
                assert time.monotonic() - started < 1
                waiting.join(8)
                assert answers[0]['denied'] and 'owner not verified' in answers[0]['error']
                assert service.store.catalog()[0]['tail'] == 0
            finally:
                classic.released.set()
                server.shutdown()
                thread.join()
                service.close()


def test_revocation_stops_a_real_turn_and_its_stream_then_replays_it(tmp_path, classic, monkeypatch):
    monkeypatch.setattr(owner, 'INTERVAL', 1)
    monkeypatch.setattr(pump, 'REVOKE_GRACE', 3)
    provider = FakeProvider()
    provider.gate.clear()
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    with tempfile.TemporaryDirectory(dir='/tmp') as state:
        root = Path(state)
        control = str(root / 'control.sock')
        with host.Server(control, host.Handler) as server:
            service = server.host = Host(root, owner_gateway=classic.url)
            thread = threading.Thread(target=server.serve_forever, args=(.01,))
            thread.start()
            try:
                service.ingress(['enroll-owner', write_token(tmp_path, 'alice')])
                host.request_host(control, ['register-for', ALICE, 'heron', 'chat'])  # with the command lock: the server loop starts workers too
                service.execute('send', 'chat', '1', 'hello')
                worker = service.pumps['heron']
                until(lambda: provider.seen or worker.error, timeout=90)
                run_id = until(lambda: service.store.pending('heron')['run_id'])
                child = worker.runtime.child
                with socket.socket(socket.AF_UNIX) as client:
                    client.settimeout(20)
                    client.connect(control)
                    client.sendall(json.dumps(['desk', ALICE, ['stream', 'heron', 'chat', 1, run_id]]).encode() + b'\n')
                    with client.makefile('rb') as stream:
                        assert json.loads(stream.readline()) == {'stream': True}
                        until(lambda: b'provider reply' in stream.readline())
                        classic.disabled.add(ALICE)
                        started = time.monotonic()
                        while stream.readline():
                            pass
                        assert time.monotonic() - started < 10
                until(lambda: worker.phase == 'stopped' and not worker.revoked.is_set(), timeout=20)
                assert child.poll() is not None and worker.is_alive() and not worker.error
                pending = service.store.pending('heron')
                assert pending['reply'] is None and pending['attempt'] == 1 and service.store.catalog()[0]['boot'] is None
                assert host.request_host(control, ['desk', ALICE, ['stream', 'heron', 'chat', 1, run_id]]) == {'error': 'no active turn'}
                provider.gate.set()
                classic.disabled.clear()
                until(lambda: service.store.receipt('heron', 1)['reply'] or worker.error, timeout=90)
                receipt = service.store.receipt('heron', 1)
                assert not worker.error and receipt['reply'] and receipt['attempt'] == 2 and receipt['run_id'] != run_id
            finally:
                provider.gate.set()
                server.shutdown()
                thread.join()
                service.close()
                provider.close()


CONFIG = """config_version: 70
database: {backend: sqlite, sqlite_dir: db}
sandbox: {use: 'deerflow.sandbox.local:LocalSandboxProvider'}
models:
  - {name: fixture, model: fixture, use: 'langchain_openai:ChatOpenAI', api_key: unused}
"""


def launch_classic(root, **extra):
    root.mkdir()
    (root / 'config.yaml').write_text(CONFIG)
    (root / 'extensions.json').write_text('{"mcpServers": {}, "skills": {}}')
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    env = {'PATH': os.environ['PATH'], 'HOME': str(root), 'DEER_FLOW_HOME': str(root / 'home'), 'PYTHONDONTWRITEBYTECODE': '1',
           'DEER_FLOW_CONFIG_PATH': str(root / 'config.yaml'), 'DEER_FLOW_EXTENSIONS_CONFIG_PATH': str(root / 'extensions.json'),
           'PYTHONPATH': os.pathsep.join(str(SOURCE / part) for part in ('', 'packages/harness', 'packages/extension-api')), **extra}
    with (root / 'gateway.log').open('w') as log:
        child = subprocess.Popen([sys.executable, '-m', 'uvicorn', 'app.gateway.app:app', '--host', '127.0.0.1', '--port', str(port)],
                                 cwd=root, env=env, stdout=log, stderr=log)
    url = f'http://127.0.0.1:{port}'

    def ready():
        if child.poll() is not None:
            raise RuntimeError((root / 'gateway.log').read_text()[-2000:])
        try:
            return httpx.get(url + '/health/ready', trust_env=False).is_success
        except httpx.TransportError:
            return False

    until(ready, timeout=90)
    return child, url


def test_the_real_classic_gateway_gives_these_verdicts(tmp_path, monkeypatch):
    monkeypatch.setattr(owner, 'DEADLINE', 5)
    signing = 's' * 48
    child, url = launch_classic(tmp_path / 'classic', AUTH_JWT_SECRET=signing)
    try:
        gateway = owner.Gateway(url)
        with httpx.Client(base_url=url, trust_env=False) as admin, httpx.Client(base_url=url, trust_env=False) as member:
            secret = 'Synthetic-pass-9332!'
            first = admin.post('/api/v1/auth/' + 'initialize', json={'email': 'admin@example.com', 'pass' + 'word': secret})
            second = member.post('/api/v1/auth/register', json={'email': 'member@example.com', 'pass' + 'word': secret})
            assert first.is_success and second.is_success, (first.text, second.text)
            account = second.json()['id']
            assert gateway.session(member.cookies['access_token']) == account != gateway.session(admin.cookies['access_token'])
            headers = {'X-CSRF-Token': member.cookies['csrf_token']}
            created = member.post('/api/v1/auth/pats', headers=headers, json={'name': 'Bot Host', 'scopes': ['subagents:read'], 'expires_in_days': 30})
            assert created.status_code == 201, created.text
            path = tmp_path / 'member.token'
            path.touch(0o600)
            path.write_text(created.json()['token'])
            assert gateway.token(str(path)) == account

            def suspend(state):
                changed = admin.patch(f'/api/v1/admin/users/{account}', headers={'X-CSRF-Token': admin.cookies['csrf_token']}, json={'disabled': state})
                assert changed.is_success, changed.text

            suspend(True)
            for check in (lambda: gateway.token(str(path)), lambda: gateway.session(member.cookies['access_token'])):
                with pytest.raises(owner.Unverified) as refusal:
                    check()
                assert refusal.value.denied
            suspend(False)
            assert gateway.token(str(path)) == account
            assert member.delete('/api/v1/auth/pats/' + created.json()['id'], headers=headers).is_success
            with pytest.raises(owner.Unverified) as refusal:
                gateway.token(str(path))
            assert refusal.value.denied
            with pytest.raises(owner.Unverified):
                gateway.session('garbage')

            def signed(key=signing, **changes):
                claims = jwt.decode(session, signing, algorithms=['HS256'])
                return jwt.encode({**claims, **changes}, key, algorithm='HS256')

            session = member.cookies['access_token']
            assert gateway.session(signed()) == account
            for ended in (signed(exp=int(time.time()) - 60), signed('x' * 48)):
                with pytest.raises(owner.Unverified) as refusal:
                    gateway.session(ended)
                assert refusal.value.denied
            renewed = member.post('/api/v1/auth/change-' + 'pass' + 'word', headers=headers,
                                  json={'current_' + 'pass' + 'word': secret, 'new_' + 'pass' + 'word': secret + '-2'})
            assert renewed.is_success, renewed.text
            with pytest.raises(owner.Unverified) as refusal:
                gateway.session(session)  # the browser that still has the old cookie
            assert refusal.value.denied and gateway.session(member.cookies['access_token']) == account
    finally:
        child.terminate()
        child.wait(30)


def test_a_real_auth_disabled_gateway_authorizes_nobody(tmp_path, monkeypatch):
    monkeypatch.setattr(owner, 'DEADLINE', 5)
    child, url = launch_classic(tmp_path / 'classic', DEER_FLOW_AUTH_DISABLED='1')
    try:
        assert httpx.get(url + '/api/v1/auth/me', trust_env=False).status_code == 200
        gateway = owner.Gateway(url)
        with pytest.raises(owner.Unverified, match='does not require authentication'):
            gateway.token(write_token(tmp_path, 'alice'))
        with pytest.raises(owner.Unverified):
            gateway.session('garbage')
    finally:
        child.terminate()
        child.wait(30)
