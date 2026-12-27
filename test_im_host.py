"""The IM bridge against the real Host socket and control.db. Only the unit and the IM network are stand-ins."""
import json
import threading
import time

import pytest

import im_bridge
from fixtures import until
from host import Handler, Host, Server
from im_core import Courier, HostError, ask
from test_im_core import Recorder, ledger, state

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
        server.host = host
        thread = threading.Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        host.execute('register', 'heron', 'chat')
        yield host
        server.shutdown()
        thread.join()
    host.close()


def answer(host, seq, reply):
    host.store.prepare_admission('heron', seq, 1)
    host.store.record_import('heron', seq, f'run-{seq}')
    assert host.store.send_once('heron', seq, 'chat', reply, run_id=f'run-{seq}', status='success').status == 'accepted'


def test_one_turn_through_the_real_host_and_a_registration_that_changes(service, state, ledger, tmp_path):
    token = tmp_path / 'token'
    token.write_text('10001:' + 'k' * 35)
    token.chmod(0o600)
    config = {'telegram': {'token_file': str(token)}}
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
    service.execute('delete', 'heron')
    until(lambda: not service.store.catalog())
    assert courier.turn() == 2
    until(lambda: 'heron' not in service.pumps)
    service.execute('register', 'heron', 'chat')
    assert courier.turn() is None
    assert ledger.status()['bindings'][0]['state'] == 'stale' and service.store.catalog()[0]['tail'] == 0
    with pytest.raises(HostError):
        ask(control, ['im-send', 'heron', 'chat', bound['registration_id'], 'late', 'late'])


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
        service.execute('delete', 'heron')
        return send(*request)

    monkeypatch.setattr(channel, 'send', send_and_delete)
    assert courier.turn() == 2
    assert len(channel.sent) == 1 and ledger.rows('SELECT state,started FROM events') == [{'state': 'accepted', 'started': None}]
    assert 'unknown binding' in ledger.status()['bindings'][0]['problem']


def test_the_largest_message_fits_a_host_command(service, state, ledger):
    pinned = ask(state / 'control.sock', ['im-binding', 'heron', 'chat'])['registration_id']
    ledger.bind('telegram', '10001', '42', 'heron', 'chat', pinned)
    channel = Recorder(ledger)
    text = '"' * 29_990
    assert len(json.dumps(text)) < 60_000
    assert channel.receive('42', 'telegram:10001:42:1', text, time.time() + 1) == 'stored'
    Courier(ledger, channel, ledger.active()[0], state / 'control.sock', threading.Event()).turn()
    assert service.store.receipt('heron', 1)['text'] == text
