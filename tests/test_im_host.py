"""The IM bridge against the real Host socket and control.db. Only the unit and the IM network are stand-ins."""
import json
import threading
import time
from unittest.mock import Mock

import pytest
from test_im_core import Recorder, ledger, state

from bot_host.edge.host import Handler, Host, Server, request_host
from bot_host.im import im_bridge
from bot_host.im.im_core import Courier, HostError, Ledger, ask, retire_deleted
from drills.fixtures import until

SHARED = ledger, state


class Idle(threading.Thread):
    """A pump that starts no unit. The test records the Run and the reply itself."""

    def __init__(self, store, bot, runtime, idle):
        super().__init__(name=bot)
        self.store, self.bot, self.runtime = store, bot, runtime
        self.shutdown = threading.Event()
        self.phase, self.error, self.drained = 'stopped', None, None

    def run(self):
        self.shutdown.wait()
        if self.store.deleting(self.bot):
            self.store.finish_delete(self.bot)
            self.phase = 'deleted'

    def abort(self):
        self.shutdown.set()

    def interrupt_turn(self):
        return None


@pytest.fixture
def service(state, monkeypatch):
    for name in ('BOT_MODEL_API_KEY', 'BOT_MODEL_BASE_URL', 'BOT_MODEL', 'BOT_DEERFLOW_ROOT'):
        monkeypatch.delenv(name, raising=False)
    host = Host(state, pump=Idle)
    with Server(str(state / 'control.sock'), Handler) as server:
        server.host, host.commands = host, server.commands
        thread = threading.Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        execute(host, 'register', 'heron', 'chat')
        yield host
        server.shutdown()
        thread.join()
    host.close()


def execute(host, *command):
    """Run a command as the server does. Without the lock, its loop can start a second pump for the same Bot, and one is lost."""
    with host.commands:
        return host.execute(*command)


def answer(host, seq, reply):
    host.store.prepare_admission('heron', seq, 1)
    host.store.record_import('heron', seq, f'run-{seq}')
    assert host.store.send_once('heron', seq, 'chat', reply, run_id=f'run-{seq}', status='success').status == 'accepted'


@pytest.fixture
def config(tmp_path):
    token = tmp_path / 'token'
    token.write_text('10001:' + 'k' * 35)
    token.chmod(0o600)
    return {'telegram': {'token_file': str(token)}}


def delete_bot(host):
    execute(host, 'delete', 'heron')
    until(lambda: not host.store.catalog() and 'heron' not in host.pumps)


def test_one_turn_through_the_real_host_and_a_registration_that_changes(service, state, ledger, config):
    control = state / 'control.sock'
    bound = im_bridge.bind(ledger, control, config, 'telegram', '42', 'heron', 'chat')
    channel = Recorder(ledger)
    courier = Courier(ledger, channel, ledger.active()[0], control, threading.Event())
    channel.receive('42', 'telegram:10001:42:1', 'hello', time.time() + 1)
    assert courier.turn() == 1
    receipt = service.store.receipt('heron', 1)
    assert (receipt['source'], receipt['event_id'], receipt['text']) == ('im', 'telegram:10001:42:1', 'hello')
    answer(service, 1, 'hi there')
    courier.turn()
    assert [sent[:2] for sent in channel.sent] == [('42', 'hi there')]

    channel.receive('42', 'telegram:10001:42:2', 'for the old Bot', time.time() + 1)
    delete_bot(service)
    execute(service, 'register', 'heron', 'chat')
    assert courier.turn() is None
    assert not ledger.status()['bindings'] and ledger.status()['ended'][0]['dropped'] == 1
    with pytest.raises(HostError):
        ask(control, ['im-send', 'heron', 'chat', bound['registration_id'], 'late', 'late'])

    again = im_bridge.bind(ledger, control, config, 'telegram', '42', 'heron', 'chat')
    assert again['registration_id'] != bound['registration_id']
    replacement = Courier(ledger, channel, ledger.active()[0], control, threading.Event())
    assert channel.receive('42', 'telegram:10001:42:2', 'for the old Bot', time.time() + 1) == 'duplicate'
    replacement.turn()
    assert service.store.catalog()[0]['tail'] == 0 and len(channel.sent) == 1
    channel.receive('42', 'telegram:10001:42:3', 'for the new Bot', time.time() + 1)
    replacement.turn()
    assert service.store.receipt('heron', 1)['text'] == 'for the new Bot'


def test_a_bot_that_is_deleted_between_two_parts_sends_no_more(service, state, ledger, monkeypatch):
    control = state / 'control.sock'
    pinned = ask(control, ['im-binding', 'heron', 'chat'])['registration_id']
    ledger.bind('telegram', '10001', '42', 'heron', 'chat', pinned)
    channel = Recorder(ledger)
    courier = Courier(ledger, channel, ledger.active()[0], control, threading.Event())
    channel.receive('42', 'telegram:10001:42:1', 'hello', time.time() + 1)
    assert courier.turn() == 1
    answer(service, 1, 'first part, second part')
    send = channel.send

    def send_and_delete(*request):
        execute(service, 'delete', 'heron')
        return send(*request)

    monkeypatch.setattr(channel, 'send', send_and_delete)
    assert courier.turn() is None
    assert len(channel.sent) == 1 and ledger.rows('SELECT state,started FROM events') == [{'state': 'dropped', 'started': None}]


class Interrupted(Idle):
    """A pump whose host stops before the delete is complete."""

    def run(self):
        self.shutdown.wait()


def test_a_deletion_is_visible_from_its_fence_on_and_survives_an_interrupted_delete_and_restarts(state):
    first = Host(state, pump=Interrupted)
    first.execute('register', 'heron', 'chat')
    pinned = first.store.binding('heron', 'chat')['registration_id']
    question = ['im-registrations', pinned, 'never-issued']
    assert first.ingress(question) == {'registrations': {pinned: 'live', 'never-issued': 'unknown'}}
    first.execute('delete', 'heron')
    assert first.ingress(question) == {'registrations': {pinned: 'deleted', 'never-issued': 'unknown'}}
    first.close()

    second = Host(state, pump=Idle)
    assert second.store.deleting('heron') and second.ingress(question)['registrations'][pinned] == 'deleted'
    second.pumps['heron'].abort()
    until(lambda: second.pumps['heron'].phase == 'deleted')
    second.execute('register', 'heron', 'chat')
    current = second.store.binding('heron', 'chat')['registration_id']
    second.close()

    third = Host(state, pump=Idle)
    assert third.ingress(['im-registrations', pinned, current])['registrations'] == {pinned: 'deleted', current: 'live'}
    records = [dict(row) for row in third.store.db.execute('SELECT * FROM retired_registrations')]
    assert [record['registration_id'] for record in records] == [pinned] and records[0].keys() == {'registration_id', 'retired'}
    third.close()


@pytest.mark.parametrize('command', [['im-registrations'], ['im-registrations', None], ['im-registrations', *['id'] * 101]])
def test_a_malformed_review_is_refused(service, state, command):
    with pytest.raises(HostError, match='bad ingress command'):
        ask(state / 'control.sock', command)


def test_an_offline_bridge_ends_the_binding_at_its_next_start(service, state, config):
    control = state / 'control.sock'
    first = Ledger(state / 'im')
    im_bridge.bind(first, control, config, 'telegram', '42', 'heron', 'chat')
    Recorder(first).receive('42', 'telegram:10001:42:1', 'for the old Bot', time.time() + 1)
    first.close()
    delete_bot(service)
    execute(service, 'register', 'heron', 'chat')
    second = Ledger(state / 'im')
    channel = Recorder(second)
    channel.listen = lambda stop: stop.wait()
    bridge = im_bridge.Bridge(second, control, {'telegram': channel})
    bridge.start()
    assert not bridge.couriers and not second.kept() and second.rows('SELECT state,text FROM events') == [{'state': 'dropped', 'text': None}]
    bridge.close()
    second.close()
    assert service.store.catalog()[0]['tail'] == 0 and not channel.sent


def test_binding_without_a_running_bridge_frees_the_sender_and_the_name_first(service, state, ledger, config):
    control = state / 'control.sock'
    execute(service, 'register', 'crane', 'other')
    im_bridge.bind(ledger, control, config, 'telegram', '42', 'heron', 'chat')
    with pytest.raises(ValueError, match='already has a binding'):
        im_bridge.bind(ledger, control, config, 'telegram', '42', 'crane', 'other')
    execute(service, 'delete', 'heron')
    im_bridge.bind(ledger, control, config, 'telegram', '42', 'crane', 'other')
    until(lambda: 'heron' not in service.pumps)
    execute(service, 'register', 'heron', 'chat')
    im_bridge.bind(ledger, control, config, 'telegram', '43', 'heron', 'chat')
    assert [(row['sender'], row['bot']) for row in ledger.kept()] == [('42', 'crane'), ('43', 'heron')]


def test_an_owner_who_cannot_be_verified_keeps_the_messages_and_hides_no_deletion(service, state, ledger, config):
    control = state / 'control.sock'
    im_bridge.bind(ledger, control, config, 'telegram', '42', 'heron', 'chat')
    channel = Recorder(ledger)
    courier = Courier(ledger, channel, ledger.active()[0], control, threading.Event())
    channel.receive('42', 'telegram:10001:42:1', 'hello', time.time() + 1)
    service.owners = Mock(check=lambda account: 'the Gateway check failed: ConnectError')
    assert courier.turn() == 2 and not retire_deleted(ledger, control)
    assert ledger.rows('SELECT state,text FROM events') == [{'state': 'received', 'text': 'hello'}]
    service.owners = None
    courier.turn()
    assert service.store.receipt('heron', 1)['text'] == 'hello'
    service.owners = Mock(check=lambda account: 'the Gateway check failed: ConnectError')
    execute(service, 'delete', 'heron')
    assert courier.turn() is None and not ledger.kept()
    service.owners = None


def test_the_largest_message_fits_a_host_command(service, state, ledger):
    pinned = ask(state / 'control.sock', ['im-binding', 'heron', 'chat'])['registration_id']
    ledger.bind('telegram', '10001', '42', 'heron', 'chat', pinned)
    channel = Recorder(ledger)
    text = '"' * 29_990
    assert len(json.dumps(text)) < 60_000
    assert channel.receive('42', 'telegram:10001:42:1', text, time.time() + 1) == 'stored'
    Courier(ledger, channel, ledger.active()[0], state / 'control.sock', threading.Event()).turn()
    assert service.store.receipt('heron', 1)['text'] == text


def test_an_external_route_serves_the_same_adapter_commands_and_reveals_no_other_conversation(service, state):
    control = state / 'control.sock'
    for command in (['external', 'heron', 'group-1'], ['external', 'heron', 'group-2']):
        assert ask(control, command)['route'] == command[2]
    pinned = ask(control, ['im-binding', 'heron', 'group-1'])['registration_id']
    routes = ('chat', 'group-1', 'group-2')
    for seq, route in enumerate(routes, 1):
        for _ in range(2):
            assert ask(control, ['im-send', 'heron', route, pinned, 'event-1', 'hello']) == {'bot': 'heron', 'seq': seq}
    for seq, route in enumerate(routes, 1):
        service.store.record_import('heron', seq, f'run-{seq}')
        assert bool(service.current_turn('heron', route, seq, f'run-{seq}')) == (route == 'chat')  # a desk streams the owner's turn only
        assert service.store.send_once('heron', seq, route, f'to {route}', run_id=f'run-{seq}', status='success').status == 'accepted'
        assert ask(control, ['im-receipt', 'heron', route, pinned, seq])['reply'] == f'to {route}'
        for other in routes:
            if other != route:
                with pytest.raises(HostError, match='unknown receipt'):
                    ask(control, ['im-receipt', 'heron', other, pinned, seq])
    for command, reason in ((['webhook-send', 'heron', 'group-1', pinned, 'rule:1', 'x'], 'unknown route'),
                            (['worker-receipt', 'heron', 'group-1', pinned, 'ab' * 16, 'completed', 'x'], 'unknown binding'),
                            (['web', 'group-1', 'w', 'x'], 'unknown route'), (['desk', None, ['web', 'group-1', 'w', 'x']], 'unknown route'),
                            (['desk', None, ['external', 'heron', 'group-3']], 'not a desk command'),
                            (['desk', None, ['externals', 'heron']], 'not a desk command'),
                            (['delete', 'heron', 'group-1'], 'unknown bot'), (['external', 'heron', 'chat'], 'route in use')):
        with pytest.raises(HostError, match=reason):
            ask(control, command)
    for route, replies in (('chat', ['to chat']), ('group-1', [])):
        assert [turn['reply'] for turn in request_host(str(control), ['desk', None, ['history', route, 'heron']])] == replies
    assert service.store.catalog()[0]['tail'] == 3


def test_the_bridge_serves_a_person_other_than_the_owner_through_an_external_route(service, state, ledger, config):
    control = state / 'control.sock'
    execute(service, 'external', 'heron', 'guest')
    im_bridge.bind(ledger, control, config, 'telegram', '43', 'heron', 'guest')
    with pytest.raises(ValueError, match='already has a binding'):
        im_bridge.bind(ledger, control, config, 'telegram', '42', 'heron', 'chat')  # one IM sender per Bot, the owner included
    channel = Recorder(ledger)
    courier = Courier(ledger, channel, ledger.active()[0], control, threading.Event())
    channel.receive('43', 'telegram:10001:43:1', 'hello', time.time() + 1)
    assert courier.turn() == 1
    event = service.store.pending('heron')
    assert event['thread'].startswith('ext-') and event['route'] == 'guest'
    service.store.record_import('heron', 1, 'run-1')
    assert service.store.send_once('heron', 1, 'guest', 'hi', run_id='run-1', status='success').status == 'accepted'
    courier.turn()
    assert [sent[:2] for sent in channel.sent] == [('43', 'hi')] and service.store.history('chat') == []
