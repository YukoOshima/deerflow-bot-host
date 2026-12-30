"""Offline tests of the IM ledger and the delivery rules, against a stand-in for the Host socket."""
import itertools
import json
import shutil
import socketserver
import sqlite3
import tempfile
import threading
import time
from pathlib import Path
from unittest.mock import Mock

import pytest

from bot_host.im import im_bridge
from bot_host.im.im_core import (
    Channel,
    Courier,
    Full,
    HostError,
    Ledger,
    Outcome,
    ask,
    cut,
    read_secret,
    retire_deleted,
)
from drills.fixtures import until


class HostStandIn(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    """The four commands of the Host contract. Every Bot answers with the text it got, in upper case."""
    daemon_threads = True

    def __init__(self, path):
        super().__init__(str(path), Answer)
        self.registrations, self.mail, self.commands = {('heron', 'chat'): 'reg-1'}, [], []
        self.deleted, self.states = set(), None
        self.error = self.silent = None
        self.cut_after_commit = False
        self.reply = str.upper
        threading.Thread(target=self.serve_forever, args=(.01,), daemon=True).start()

    def state(self, registration_id):
        if registration_id in self.deleted:
            return 'deleted'
        return 'live' if registration_id in self.registrations.values() else 'unknown'

    def execute(self, command):
        self.commands.append(command)
        if command[0] == 'im-registrations' and self.states is not None:
            return self.states
        if self.error:
            raise ValueError(self.error)
        if command[0] == 'im-registrations':
            return {'registrations': {item: self.state(item) for item in command[1:]}}
        name, bot, route, *values = command
        if (bot, route) not in self.registrations:
            raise ValueError('unknown binding')
        if name == 'im-binding':
            return {'registration_id': self.registrations[bot, route]}
        if values[0] != self.registrations[bot, route]:
            raise ValueError('unknown binding')
        if name == 'im-send':
            for seq, (event_id, text) in enumerate(self.mail, 1):
                if event_id == values[1]:
                    assert text == values[2]
                    return {'bot': bot, 'seq': seq}
            self.mail.append((values[1], values[2]))
            return {'bot': bot, 'seq': len(self.mail)}
        event_id, text = self.mail[values[1] - 1]
        return {'bot': bot, 'seq': values[1], 'event_id': event_id, 'reply': None if self.silent else self.reply(text)}


class Answer(socketserver.StreamRequestHandler):
    def handle(self):
        try:
            result = self.server.execute(json.loads(self.rfile.readline(65536)))
        except ValueError as error:
            result = {'error': str(error)}
        if self.server.cut_after_commit:
            self.server.cut_after_commit = False
            return
        self.wfile.write(json.dumps(result).encode() + b'\n')


class Recorder(Channel):
    """An adapter whose provider follows a script. The default outcome is sent."""
    name = 'telegram'
    account = '10001'
    limit = 10

    def __init__(self, ledger, window=0):
        super().__init__(ledger)
        self.window, self.script, self.sent = window, [], []

    def weigh(self, character):
        return 1

    def send(self, sender, text, key):
        self.sent.append((sender, text, key))
        outcome = self.script.pop(0) if self.script else 'sent'
        return outcome if isinstance(outcome, Outcome) else Outcome(outcome, 'scripted')


@pytest.fixture
def state():
    """A Unix socket path must be short, so the directory is relative to the repository."""
    root = Path(tempfile.mkdtemp(prefix='.state-im-', dir='.'))
    yield root
    shutil.rmtree(root)


@pytest.fixture
def bot_host(state):
    with HostStandIn(state / 'control.sock') as server:
        yield server
        server.shutdown()


@pytest.fixture
def ledger(state):
    ledger = Ledger(state / 'im')
    yield ledger
    ledger.close()


class Setup:
    def __init__(self, state, ledger, window=0):
        self.control, self.ledger = state / 'control.sock', ledger
        self.channel = Recorder(ledger, window)
        self.now = time.time()
        self.numbers = itertools.count(1)
        self.number = ledger.bind('telegram', '10001', '42', 'heron', 'chat', 'reg-1')
        self.restart()

    def restart(self):
        """A new process knows only what the ledger holds."""
        self.courier = Courier(self.ledger, self.channel, self.ledger.active()[0], self.control, threading.Event(), lambda: self.now)

    def receive(self, text='hi'):
        return self.channel.receive('42', f'event-{next(self.numbers)}', text, time.time() + 1)

    def event(self, number=1):
        found, = self.ledger.rows('SELECT * FROM events WHERE id=?', number)
        return found


@pytest.fixture
def chat(state, bot_host, ledger):
    return Setup(state, ledger)


@pytest.fixture
def repeatable(state, bot_host, ledger):
    return Setup(state, ledger, window=3000)


def test_only_a_fresh_text_of_the_bound_sender_is_stored(chat, capsys):
    later = time.time() + 1
    assert chat.channel.receive('43', 'one', 'secret words', later) == 'unbound'
    assert chat.channel.receive('43', 'two', 'secret words', later) == 'unbound'
    assert chat.channel.receive('42', 'old', 'secret words', later - 3600) == 'older than the binding'
    assert chat.channel.receive('42', 'blank', ' ', later) == 'no text, or too much of it'
    assert chat.channel.receive('42', 'huge', 'x' * 60_000, later) == 'no text, or too much of it'
    chat.channel.account = '10002'
    assert chat.channel.receive('42', 'other-app', 'secret words', later) == 'unbound'
    chat.channel.account = '10001'
    assert not chat.ledger.rows('SELECT * FROM events')
    assert chat.channel.receive('42', 'good', 'hello \ud800', later) == 'stored'
    assert chat.channel.receive('42', 'good', 'hello', later) == 'duplicate'
    assert chat.event()['text'] == 'hello \ufffd'
    output = capsys.readouterr().out
    assert output.count('ignored sender 43') == 1 and 'secret words' not in output


def test_the_ledger_refuses_an_ack_when_it_cannot_commit(chat):
    chat.ledger.db.execute("CREATE TRIGGER full BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT, 'disk'); END")
    with pytest.raises(sqlite3.Error):
        chat.receive()
    chat.ledger.db.execute('DROP TRIGGER full')
    assert chat.receive() == 'stored'


def test_a_full_queue_refuses_the_ack_until_a_place_is_free(chat, monkeypatch, capsys):
    monkeypatch.setattr('bot_host.im.im_core.MAX_WAITING', 2)
    later = time.time() + 1
    assert [chat.receive('secret words') for turn in range(2)] == ['stored', 'stored']
    for turn in range(2):
        with pytest.raises(Full):
            chat.channel.receive('42', 'held', 'secret words', later)
    assert len(chat.ledger.rows('SELECT * FROM events')) == 2
    assert chat.channel.receive('42', 'event-1', 'secret words', later) == 'duplicate'
    assert chat.channel.receive('42', 'old', 'secret words', later - 3600) == 'older than the binding'
    assert chat.channel.receive('42', 'blank', ' ', later) == 'no text, or too much of it'
    assert chat.channel.receive('43', 'stranger', 'secret words', later) == 'unbound'
    chat.courier.turn()
    assert chat.channel.receive('42', 'held', 'secret words', later) == 'stored'
    output = capsys.readouterr().out
    assert output.count('holds back messages of 42') == 1 and 'secret words' not in output


def test_a_message_sent_before_a_rebinding_in_the_same_second_is_refused(chat):
    second = int(time.time())
    chat.ledger.unbind(chat.number)
    number = chat.ledger.bind('telegram', '10001', '42', 'crane', 'other', 'reg-9')
    chat.ledger.db.execute('UPDATE bindings SET bound_at=? WHERE id=?', (second + .5, number))
    outcomes = [chat.channel.receive('42', f'at-{sent_at}', 'private', second + sent_at) for sent_at in (0, .499, .5, 1)]
    assert outcomes == ['older than the binding', 'older than the binding', 'stored', 'stored']


def test_a_message_reaches_the_host_and_its_reply_the_sender(chat, bot_host, state):
    chat.receive('first words')
    chat.receive('second')
    bot_host.silent = True
    assert [chat.courier.turn() for turn in range(6)] == [1, 2, 3, 4, 5, 5]
    assert bot_host.mail == [('event-1', 'first words'), ('event-2', 'second')] and not chat.channel.sent
    assert chat.event()['text'] is None and b'first words' not in (state / 'im/im.db').read_bytes()
    bot_host.silent = None
    for turn in range(2):
        chat.courier.turn()
    assert [(sender, text) for sender, text, key in chat.channel.sent] == [('42', 'FIRST WORD'), ('42', 'S'), ('42', 'SECOND')]
    assert [chat.event(number)['state'] for number in (1, 2)] == ['delivered', 'delivered']


def test_a_host_outage_or_a_lost_receipt_keeps_the_message(chat, bot_host):
    chat.receive('hello')
    chat.courier.control = chat.control.with_name('missing.sock')
    assert chat.courier.turn() == 2 and chat.courier.turn() == 4
    assert 'no usable answer' in chat.ledger.status()['bindings'][0]['problem']
    chat.courier.control = chat.control
    bot_host.cut_after_commit = True
    chat.courier.turn()
    assert bot_host.mail == [('event-1', 'hello')] and chat.event()['state'] == 'received'
    chat.restart()
    chat.courier.turn()
    assert bot_host.mail == [('event-1', 'hello')] and chat.channel.sent[0][:2] == ('42', 'HELLO')
    assert chat.ledger.status()['bindings'][0]['problem'] is None


def test_a_bot_that_was_registered_again_gets_nothing(chat, bot_host):
    chat.receive('for the first registration')
    bot_host.registrations['heron', 'chat'] = 'reg-2'
    assert chat.courier.turn() is None
    assert not bot_host.mail and chat.event()['state'] == 'dropped' and chat.event()['text'] is None
    binding, = chat.ledger.status()['bindings']
    assert (binding['state'], binding['registration_id']) == ('stale', 'reg-1')
    assert chat.receive('later') == 'unbound'


def test_a_reply_of_a_replaced_bot_is_not_delivered(chat, bot_host):
    bot_host.silent = True
    chat.receive()
    chat.courier.turn()
    bot_host.silent = None
    bot_host.registrations['heron', 'chat'] = 'reg-2'
    assert chat.courier.turn() is None and not chat.channel.sent


@pytest.mark.parametrize('error', ['host stopping', 'owner not verified: revoked', 'unknown binding'])
def test_a_refusal_that_proves_no_new_registration_only_holds(chat, bot_host, error):
    chat.receive()
    bot_host.error = error
    chat.courier.turn()
    assert not bot_host.mail and error in chat.ledger.status()['bindings'][0]['problem']
    bot_host.error = None
    chat.courier.turn()
    assert chat.event()['state'] == 'delivered'


def test_bindings_are_exclusive_and_a_new_one_inherits_nothing(chat):
    with pytest.raises(ValueError, match='already has a binding'):
        chat.ledger.bind('telegram', '10001', '42', 'crane', 'other', 'reg-9')
    with pytest.raises(ValueError, match='already has a binding'):
        chat.ledger.bind('feishu', 'cli_test', 'ou_other', 'heron', 'chat', 'reg-1')
    chat.receive('private')
    chat.ledger.unbind(chat.number)
    assert chat.courier.turn() is None
    chat.ledger.bind('telegram', '10001', '42', 'crane', 'other', 'reg-9')
    assert chat.channel.receive('42', 'event-1', 'private', time.time() + 1) == 'duplicate'
    assert chat.event()['state'] == 'dropped' and chat.event()['text'] is None
    with pytest.raises(ValueError, match='unknown binding'):
        chat.ledger.unbind(chat.number)


def test_a_reply_without_a_known_outcome_is_not_sent_again(chat):
    chat.receive('one')
    chat.receive('two')
    chat.channel.script = ['unknown']
    for turn in range(4):
        chat.courier.turn()
    assert [text for sender, text, key in chat.channel.sent] == ['ONE', 'TWO']
    attention, = chat.ledger.status()['attention']
    assert (attention['id'], attention['state'], attention['seq']) == (1, 'unknown', 1)
    chat.ledger.settle(1, 'retry')
    chat.courier.turn()
    assert [text for sender, text, key in chat.channel.sent] == ['ONE', 'TWO', 'ONE']
    with pytest.raises(ValueError, match='waits for this decision'):
        chat.ledger.settle(1, 'retry')


def test_an_operator_who_saw_the_part_continues_after_it(chat):
    chat.receive('0123456789abcde')
    chat.channel.script = ['unknown']
    chat.courier.turn()
    chat.ledger.settle(1, 'arrived')
    chat.courier.turn()
    assert [text for sender, text, key in chat.channel.sent] == ['0123456789', 'ABCDE']
    assert chat.event()['state'] == 'delivered'


def test_a_crash_during_a_request_makes_the_outcome_unknown(chat, monkeypatch):
    chat.receive('hello')
    monkeypatch.setattr(chat.channel, 'send', Mock(side_effect=KeyboardInterrupt))
    with pytest.raises(KeyboardInterrupt):
        chat.courier.turn()
    monkeypatch.undo()
    chat.restart()
    chat.courier.turn()
    assert not chat.channel.sent and chat.event()['state'] == 'unknown'


def test_a_reply_that_was_not_sent_is_repeated_and_a_refused_one_is_not(chat):
    chat.receive('one')
    chat.receive('two')
    chat.channel.script = [Outcome('later', 'rate', 30), 'later', 'sent', 'refused']
    assert chat.courier.turn() == 30
    assert chat.event()['started'] is None
    chat.restart()
    for turn in range(3):
        chat.courier.turn()
    assert [text for sender, text, key in chat.channel.sent] == ['ONE', 'ONE', 'ONE', 'TWO']
    assert [chat.event(number)['state'] for number in (1, 2)] == ['delivered', 'rejected']


def test_long_replies_resume_after_the_part_that_arrived(chat):
    chat.receive('0123456789abcdefghijXYZ')
    chat.channel.script = ['sent', 'later']
    chat.courier.turn()
    chat.restart()
    chat.courier.turn()
    assert [text for sender, text, key in chat.channel.sent] == ['0123456789', 'ABCDEFGHIJ', 'ABCDEFGHIJ', 'XYZ']


def refuse_after_a_part(chat, monkeypatch, refuse):
    """Change the Host while the first part of a reply is on its way."""
    send = chat.channel.send

    def send_and_refuse(*request):
        outcome = send(*request)
        monkeypatch.setattr(chat.channel, 'send', send)
        refuse()
        return outcome

    monkeypatch.setattr(chat.channel, 'send', send_and_refuse)


@pytest.mark.parametrize('error', ['owner not verified: revoked', 'unknown binding'])
def test_a_refusal_between_two_parts_holds_the_rest(chat, bot_host, monkeypatch, error):
    chat.receive('0123456789abcdefghijXYZ')
    refuse_after_a_part(chat, monkeypatch, lambda: setattr(bot_host, 'error', error))
    for turn in range(2):
        assert chat.courier.turn() > 0
    assert [text for sender, text, key in chat.channel.sent] == ['0123456789']
    held = chat.event()
    assert (held['state'], held['position'], held['started']) == ('accepted', 10, None)
    assert error in chat.ledger.status()['bindings'][0]['problem']
    bot_host.error = None
    chat.restart()
    chat.courier.turn()
    assert [text for sender, text, key in chat.channel.sent] == ['0123456789', 'ABCDEFGHIJ', 'XYZ']
    assert chat.event()['state'] == 'delivered'


def test_a_new_registration_between_two_parts_ends_the_binding(chat, bot_host, monkeypatch):
    chat.receive('0123456789abcde')
    refuse_after_a_part(chat, monkeypatch, lambda: bot_host.registrations.update({('heron', 'chat'): 'reg-2'}))
    assert chat.courier.turn() is None
    assert [text for sender, text, key in chat.channel.sent] == ['0123456789']
    assert chat.event()['state'] == 'dropped' and chat.ledger.status()['bindings'][0]['state'] == 'stale'


def test_a_refusal_after_an_unanswered_part_keeps_its_outcome_unknown(chat, bot_host, monkeypatch):
    chat.receive('0123456789abcdefghijXYZ')
    send = chat.channel.send

    def crash_in_the_second_part(sender, text, key):
        if len(chat.channel.sent) == 1:
            raise KeyboardInterrupt
        return send(sender, text, key)

    monkeypatch.setattr(chat.channel, 'send', crash_in_the_second_part)
    with pytest.raises(KeyboardInterrupt):
        chat.courier.turn()
    monkeypatch.setattr(chat.channel, 'send', send)
    bot_host.error = 'owner not verified: revoked'
    chat.restart()
    chat.courier.turn()
    assert chat.event()['state'] == 'accepted' and chat.event()['started'] is not None
    bot_host.error = None
    chat.courier.turn()
    assert len(chat.channel.sent) == 1 and chat.event()['state'] == 'unknown'


def test_an_idempotent_provider_gets_the_same_key_within_its_window(repeatable):
    chat = repeatable
    chat.receive('hello')
    chat.channel.script = ['unknown', 'unknown']
    chat.courier.turn()
    chat.now += 1000
    chat.restart()
    chat.courier.turn()
    chat.now += 1000
    chat.courier.turn()
    assert len(chat.channel.sent) == 3 and len(set(chat.channel.sent)) == 1
    assert chat.event()['state'] == 'delivered'


@pytest.mark.parametrize('step', [3001, -10])
def test_an_idempotent_provider_gets_no_repeat_outside_its_window(repeatable, step):
    chat = repeatable
    chat.receive('hello')
    chat.channel.script = ['unknown', 'later']
    chat.courier.turn()
    chat.courier.turn()
    chat.now += step
    chat.courier.turn()
    assert len(chat.channel.sent) == 2 and chat.event()['state'] == 'unknown'


def test_a_refusal_after_an_unanswered_request_stays_unknown(repeatable):
    repeatable.receive('hello')
    repeatable.channel.script = ['unknown', 'refused']
    repeatable.courier.turn()
    repeatable.courier.turn()
    assert repeatable.event()['state'] == 'unknown'


def test_parts_cover_the_text_and_respect_the_limit():
    text = 'line one\nline two\n' + 'x' * 25 + '😀' * 7
    position, parts = 0, []
    while position < len(text):
        end = cut(text, position, 12, lambda character: len(character.encode('utf-16-le')) // 2)
        parts.append(text[position:end])
        position = end
    assert ''.join(parts) == text and parts[0] == 'line one\n'
    assert all(len(part.encode('utf-16-le')) // 2 <= 12 for part in parts)


def test_a_credential_file_must_be_private(tmp_path):
    path = tmp_path / 'token'
    path.write_text('value\n')
    path.chmod(0o644)
    with pytest.raises(ValueError, match='0600'):
        read_secret(str(path))
    path.chmod(0o600)
    assert read_secret(str(path)) == 'value'
    (tmp_path / 'link').symlink_to(path)
    with pytest.raises(OSError):
        read_secret(str(tmp_path / 'link'))
    with pytest.raises(ValueError, match='absolute'):
        read_secret('token')
    path.write_text('two values')
    with pytest.raises(ValueError, match='one value'):
        read_secret(str(path))


def test_old_event_ids_are_forgotten_but_open_replies_are_not(chat):
    chat.receive()
    chat.receive()
    chat.channel.script = ['sent', 'unknown']
    for turn in range(2):
        chat.courier.turn()
    chat.ledger.forget(time.time() + 40 * 86400)
    assert [row['state'] for row in chat.ledger.rows('SELECT * FROM events')] == ['unknown']


def test_a_poll_that_ends_after_the_stop_does_not_change_the_status(chat):
    chat.channel.note('connected')
    chat.channel.note('stopped')
    chat.channel.note('connected')
    assert chat.ledger.status()['listeners'][0]['detail'] == 'stopped'


def test_the_host_client_reports_errors(bot_host, state):
    with pytest.raises(HostError, match='unknown binding'):
        ask(state / 'control.sock', ['im-binding', 'crane', 'chat'])


def delete_bot(bot_host, registration_id='reg-1', replacement=None):
    """Delete the Bot on the stand-in, and register it again under the same names if there is a replacement."""
    bot_host.deleted.add(registration_id)
    del bot_host.registrations['heron', 'chat']
    if replacement:
        bot_host.registrations['heron', 'chat'] = replacement


@pytest.mark.parametrize('replacement', [None, 'reg-2'])
def test_a_deleted_registration_ends_its_binding_and_frees_the_names(chat, bot_host, capsys, replacement):
    chat.receive('secret words')
    delete_bot(bot_host, replacement=replacement)
    assert chat.courier.turn() is None
    assert not bot_host.mail and not chat.channel.sent
    assert (chat.event()['state'], chat.event()['text'], chat.event()['detail']) == ('dropped', None, 'the Bot was deleted')
    status = chat.ledger.status()
    assert not status['bindings'] and not status['attention']
    assert [(row['id'], row['bot'], row['dropped']) for row in status['ended']] == [(chat.number, 'heron', 1)]
    assert chat.receive('later') == 'unbound'
    number = chat.ledger.bind('telegram', '10001', '42', 'heron', 'chat', 'reg-2')
    assert chat.channel.receive('42', 'event-1', 'secret words', time.time() + 1) == 'duplicate'
    assert not retire_deleted(chat.ledger, chat.control)
    assert [row['id'] for row in chat.ledger.kept()] == [number]
    chat.ledger.unbind(chat.number)
    assert [row['id'] for row in chat.ledger.kept()] == [number]
    output = capsys.readouterr().out
    assert output.count('ended: Bot heron was deleted; dropped 1 open') == 1 and 'secret words' not in output


def test_a_deletion_drops_every_open_state_and_keeps_what_was_delivered(chat, bot_host):
    for text in ('one', 'two', 'three', 'four'):
        chat.receive(text)
    chat.channel.script = ['sent', 'unknown', 'refused']
    for turn in range(3):
        chat.courier.turn()
    chat.receive('five')
    assert [row['state'] for row in chat.ledger.rows('SELECT state FROM events ORDER BY id')] == [
        'delivered', 'unknown', 'rejected', 'accepted', 'received']
    delete_bot(bot_host)
    assert retire_deleted(chat.ledger, chat.control) == [chat.number]
    assert [row['state'] for row in chat.ledger.rows('SELECT state FROM events ORDER BY id')] == ['delivered'] + ['dropped'] * 4
    assert chat.ledger.claim(4, 0, 4, chat.now) is None
    with pytest.raises(ValueError, match='waits for this decision'):
        chat.ledger.settle(2, 'retry')


def test_a_deletion_during_a_request_sends_no_further_part(chat, bot_host, monkeypatch):
    chat.receive('0123456789abcde')
    refuse_after_a_part(chat, monkeypatch, lambda: (delete_bot(bot_host, replacement='reg-2'),
                                                    retire_deleted(chat.ledger, chat.control)))
    chat.courier.turn()
    assert chat.courier.turn() is None
    assert [text for sender, text, key in chat.channel.sent] == ['0123456789']
    assert chat.event()['state'] == 'dropped'


def test_a_deletion_frees_a_full_queue(chat, bot_host, monkeypatch):
    monkeypatch.setattr('bot_host.im.im_core.MAX_WAITING', 1)
    chat.receive()
    with pytest.raises(Full):
        chat.receive()
    delete_bot(bot_host)
    retire_deleted(chat.ledger, chat.control)
    assert chat.receive() == 'unbound'


def test_a_deletion_ends_a_stale_binding(chat, bot_host):
    chat.ledger.mark_stale(chat.number)
    delete_bot(bot_host, replacement='reg-2')
    assert retire_deleted(chat.ledger, chat.control) == [chat.number]
    chat.ledger.bind('telegram', '10001', '42', 'heron', 'chat', 'reg-2')


@pytest.mark.parametrize('answer', [{'error': 'expected options, register'}, {'error': 'host stopping'}, {}, {'registrations': []},
                                    {'registrations': {}}, {'registrations': {'reg-1': 'gone'}},
                                    {'registrations': {'reg-2': 'deleted'}}, {'registrations': {'reg-1': 'unknown'}}])
def test_only_an_explicit_deletion_of_this_registration_ends_a_binding(chat, bot_host, answer):
    chat.receive('hello')
    bot_host.states, bot_host.error = answer, 'owner not verified: revoked'
    assert chat.courier.turn() == 2
    assert chat.event()['state'] == 'received' and chat.ledger.kept()[0]['state'] == 'active'
    bot_host.error = None
    chat.courier.turn()
    assert chat.event()['state'] == 'delivered' and chat.channel.sent[0][:2] == ('42', 'HELLO')


def test_a_registration_without_a_record_is_shown_and_kept(chat, bot_host):
    bot_host.states = {'registrations': {'reg-1': 'unknown'}}
    for turn in range(2):
        assert not retire_deleted(chat.ledger, chat.control)
        chat.restart()
        chat.courier.turn()
        assert chat.ledger.status()['bindings'][0]['problem'] == 'the Host has no record of this registration'
    assert chat.receive() == 'stored'
    bot_host.states = None
    assert not retire_deleted(chat.ledger, chat.control)
    assert chat.ledger.status()['bindings'][0]['problem'] is None


def test_a_review_asks_for_many_bindings_in_batches(chat, bot_host, monkeypatch):
    monkeypatch.setattr('bot_host.im.im_core.REVIEW_BATCH', 2)
    for number in range(4):
        chat.ledger.bind('telegram', '10001', f'7{number}', f'bot-{number}', 'chat', f'other-{number}')
    bot_host.deleted.update({'other-0', 'other-3'})
    assert len(retire_deleted(chat.ledger, chat.control)) == 2
    assert [len(command) - 1 for command in bot_host.commands] == [2, 2, 1]
    assert [row['registration_id'] for row in chat.ledger.kept()] == ['reg-1', 'other-1', 'other-2']


def test_the_bridge_reviews_before_it_listens_and_reports_a_host_that_cannot_answer_once(state, bot_host, ledger, monkeypatch, capsys):
    """An idle binding of another account has no courier, and it still ends while the bridge runs."""
    first = ledger.bind('telegram', '10001', '42', 'heron', 'chat', 'reg-1')
    idle = ledger.bind('telegram', '999', '7', 'crane', 'other', 'reg-9')
    delete_bot(bot_host)
    found = []
    channel = Recorder(ledger)

    def listen(stop):
        found.append([row['id'] for row in ledger.kept()])
        stop.wait()

    channel.listen = listen
    monkeypatch.setattr(im_bridge, 'REVIEW_SECONDS', 0)
    bridge = im_bridge.Bridge(ledger, state / 'control.sock', {'telegram': channel})
    bridge.start()
    until(lambda: found)
    assert found == [[idle]] and first not in bridge.couriers
    bot_host.states = {'error': 'expected options, register'}
    for turn in range(3):
        bridge.tick()
    assert [row['id'] for row in ledger.kept()] == [idle]
    bot_host.states = None
    bot_host.deleted.add('reg-9')
    bridge.tick()
    assert not ledger.kept()
    bridge.close()
    output = capsys.readouterr().out
    assert output.count('deleted Bots are not detected') == output.count('detected again') == 1


def test_the_bridge_follows_bindings_and_a_dead_thread_ends_it(state, bot_host, ledger, monkeypatch, capsys):
    channel = Recorder(ledger)
    channel.listen = lambda stop: stop.wait()
    bridge = im_bridge.Bridge(ledger, state / 'control.sock', {'telegram': channel})
    server = threading.Thread(target=bridge.serve)
    server.start()
    ledger.bind('telegram', '999', '7', 'crane', 'other', 'reg-9')
    number = ledger.bind('telegram', '10001', '42', 'heron', 'chat', 'reg-1')
    channel.receive('42', 'event-1', 'hello', time.time() + 1)
    until(lambda: channel.sent)
    ledger.unbind(number)
    until(lambda: not bridge.couriers)
    bridge.close()
    server.join()
    assert 'belongs to another account' in capsys.readouterr().out
    monkeypatch.setattr(threading, 'excepthook', lambda details: None)
    channel.listen = lambda stop: None
    broken = im_bridge.Bridge(ledger, state / 'control.sock', {'telegram': channel})
    with pytest.raises(RuntimeError, match='listener ended'):
        broken.serve()
    broken.close()
