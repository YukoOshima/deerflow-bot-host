"""Offline tests of the Feishu adapter: the real SDK client on a loopback WebSocket, and a stand-in for the API."""
import http.server
import json
import logging
import sqlite3
import threading
import time

import pytest
from lark_oapi.ws.pb.pbbp2_pb2 import Frame
from test_im_core import ledger, state
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve

from bot_host.im import im_feishu
from bot_host.im.im_core import quiet
from drills.fixtures import until

SHARED = ledger, state
SECRET = 'feishu-private-value-4471'
TICKET = 'connection-ticket-9913'


class Platform(http.server.ThreadingHTTPServer):
    """The endpoint, token and message requests. Feishu keeps one message per uuid."""
    daemon_threads = True

    def __init__(self):
        super().__init__(('127.0.0.1', 0), PlatformRequest)
        self.sends, self.tokens, self.endpoints, self.script, self.refusals = [], [], [], [], []
        self.messages, self.sockets, self.answers = {}, [], {}
        self.socket_server = serve(self.talk, '127.0.0.1', 0)
        threading.Thread(target=self.socket_server.serve_forever, daemon=True).start()
        threading.Thread(target=self.serve_forever, args=(.02,), daemon=True).start()

    @property
    def url(self):
        return f'http://127.0.0.1:{self.server_port}'

    @property
    def socket_url(self):
        port = self.socket_server.socket.getsockname()[1]
        return f'ws://127.0.0.1:{port}/?device_id=d1&service_id=7&ticket={TICKET}'

    def talk(self, socket):
        self.sockets.append(socket)
        try:
            for data in socket:
                frame = Frame()
                frame.ParseFromString(data)
                if frame.method == 1:
                    names = {header.key: header.value for header in frame.headers}
                    self.answers.setdefault(names['message_id'], []).append(json.loads(frame.payload)['code'])
        except ConnectionClosed:
            return

    def push(self, number, body):
        """Deliver one event and return the code of the SDK's answer to it."""
        name = f'frame-{number}-{len(self.answers)}'
        frame = Frame()
        frame.SeqID = frame.LogID = 1
        frame.service, frame.method = 7, 1
        for key, value in {'type': 'event', 'message_id': name, 'trace_id': 't', 'sum': '1', 'seq': '0'}.items():
            header = frame.headers.add()
            header.key, header.value = key, value
        frame.payload = json.dumps(body).encode()
        self.sockets[-1].send(frame.SerializeToString())
        until(lambda: name in self.answers)
        return self.answers[name][0]


class PlatformRequest(http.server.BaseHTTPRequestHandler):
    def log_message(self, *details):
        pass

    def answer(self, status, body):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        platform = self.server
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if self.path == '/callback/ws/endpoint':
            platform.endpoints.append(body)
            if platform.refusals:
                return self.answer(200, {'code': platform.refusals.pop(0), 'msg': 'refused ' + SECRET})
            return self.answer(200, {'code': 0, 'data': {'URL': platform.socket_url, 'ClientConfig': {
                'ReconnectCount': -1, 'ReconnectInterval': 120, 'ReconnectNonce': 30, 'PingInterval': 120}}})
        if self.path.endswith('/tenant_access_token/internal'):
            platform.tokens.append(body)
            return self.answer(200, {'code': 0, 'tenant_access_token': f't-{len(platform.tokens)}', 'expire': 7200})
        platform.sends.append({**body, 'path': self.path, 'authorization': self.headers['Authorization']})
        outcome = platform.script.pop(0) if platform.script else 'sent'
        if outcome in ('sent', 'lost'):
            platform.messages.setdefault(body['uuid'], json.loads(body['content'])['text'])
        if outcome == 'lost':
            self.close_connection = True
            return None
        return self.answer(*(outcome if outcome != 'sent' else (200, {'code': 0, 'data': {'message_id': 'om_reply'}})))


@pytest.fixture
def platform():
    with Platform() as server:
        yield server
        server.socket_server.shutdown()
        server.shutdown()


@pytest.fixture
def feishu(platform, ledger):
    adapter = im_feishu.Feishu(ledger, 'cli_test', SECRET, platform.url)
    ledger.bind('feishu', 'cli_test', 'ou_heron', 'heron', 'chat', 'reg-1')
    yield adapter
    adapter.close()


@pytest.fixture
def connected(feishu, platform, monkeypatch):
    stop = threading.Event()
    pause = stop.wait
    monkeypatch.setattr(stop, 'wait', lambda seconds=None: pause(.05))
    listener = threading.Thread(target=feishu.listen, args=(stop,), daemon=True)
    listener.start()
    until(lambda: platform.sockets and feishu.state == 'connected')
    yield feishu
    stop.set()
    listener.join(10)
    assert not listener.is_alive()


def event(number, text='hello', app='cli_test', sender='ou_heron', sender_type='user', **changes):
    message = {'message_id': f'om_{number}', 'create_time': str(int(time.time() * 1000) + 1000), 'chat_id': 'oc_1',
               'chat_type': 'p2p', 'message_type': 'text', 'content': json.dumps({'text': text}), **changes}
    return {'schema': '2.0', 'header': {'event_id': f'e{number}', 'event_type': 'im.message.receive_v1', 'app_id': app,
                                        'token': '', 'tenant_key': 'tenant', 'create_time': '1'},
            'event': {'sender': {'sender_id': {'open_id': sender}, 'sender_type': sender_type, 'tenant_key': 'tenant'},
                      'message': message}}


def stored(ledger):
    return [(row['event_id'], row['text']) for row in ledger.rows('SELECT * FROM events ORDER BY id')]


def test_the_sdk_acknowledges_an_event_only_after_its_commit(connected, platform, ledger):
    ledger.db.execute("CREATE TRIGGER full BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT, 'disk'); END")
    assert platform.push(1, event(1)) == 500 and stored(ledger) == []
    ledger.db.execute('DROP TRIGGER full')
    assert platform.push(1, event(1)) == 200
    assert platform.push(1, event(1)) == 200
    assert stored(ledger) == [('feishu:om_1', 'hello')]
    assert platform.endpoints[0] == {'AppID': 'cli_test', 'AppSecret': SECRET}


def test_a_full_queue_is_no_success_until_a_place_is_free(connected, platform, ledger, monkeypatch):
    monkeypatch.setattr('bot_host.im.im_core.MAX_WAITING', 1)
    assert platform.push(1, event(1)) == 200
    assert [platform.push(2, event(2, 'second')) for turn in range(2)] == [500, 500]
    assert platform.push(1, event(1)) == 200 and platform.push(3, event(3, sender='ou_stranger')) == 200
    assert stored(ledger) == [('feishu:om_1', 'hello')]
    with ledger.transaction() as db:
        db.execute("UPDATE events SET state='delivered'")
    assert platform.push(2, event(2, 'second')) == 200
    assert stored(ledger) == [('feishu:om_1', 'hello'), ('feishu:om_2', 'second')]


def test_a_rebinding_is_compared_with_the_milliseconds_of_a_message(connected, platform, ledger):
    second = int(time.time())
    ledger.unbind(1)
    number = ledger.bind('feishu', 'cli_test', 'ou_heron', 'crane', 'other', 'reg-2')
    with ledger.transaction() as db:
        db.execute('UPDATE bindings SET bound_at=? WHERE id=?', (second + .5, number))
    for message, milliseconds in enumerate((499, 501), 1):
        assert platform.push(message, event(message, create_time=str(second * 1000 + milliseconds))) == 200
    assert [event_id for event_id, text in stored(ledger)] == ['feishu:om_2']


def test_other_events_store_nothing(connected, platform, ledger, capsys):
    ignored = [event(1, sender='ou_stranger'), event(2, chat_type='group'), event(3, sender_type='bot'),
               event(4, message_type='image', content='{"image_key": "k"}'), event(5, create_time='1000'),
               event(6, content='{"text": 5}'), event(7, content='["hello"]')]
    assert [platform.push(number, body) for number, body in enumerate(ignored)] == [200] * len(ignored)
    assert platform.push(8, event(8, app='cli_other')) == 500
    assert platform.push(9, event(9, sender=None)) == 500
    assert stored(ledger) == []
    output = capsys.readouterr().out
    assert 'ignored sender ou_stranger' in output and 'hello' not in output


def test_a_lost_or_refused_connection_is_opened_again(connected, platform, ledger, state, capsys, caplog):
    caplog.set_level(logging.DEBUG)
    platform.refusals = [1000040350]
    platform.sockets[0].close()
    until(lambda: len(platform.sockets) == 2 and connected.state == 'connected')
    assert len(platform.endpoints) == 3
    assert platform.push(1, event(1)) == 200 and stored(ledger)
    output = capsys.readouterr().out + caplog.text
    assert 'connection lost' in output and 'connection failed: error 1000040350' in output
    assert SECRET not in output and TICKET not in output and 'hello' not in output
    assert not [path for path in state.rglob('*') if path.is_file() and SECRET.encode() in path.read_bytes()]


def test_a_reply_goes_to_the_bound_open_id(feishu, platform):
    assert feishu.send('ou_heron', 'line "one"\n长', 'key').status == 'sent'
    sent, = platform.sends
    assert sent['path'] == '/open-apis/im/v1/messages?receive_id_type=open_id' and sent['receive_id'] == 'ou_heron'
    assert json.loads(sent['content']) == {'text': 'line "one"\n长'} and sent['authorization'] == 'Bearer t-1'
    assert len(sent['uuid']) == 40


def test_a_repeated_key_is_one_message(feishu, platform):
    platform.script = ['lost']
    assert feishu.send('ou_heron', 'reply', 'key').status == 'unknown'
    assert feishu.send('ou_heron', 'reply', 'key').status == 'sent'
    assert feishu.send('ou_heron', 'next', 'other').status == 'sent'
    assert list(platform.messages.values()) == ['reply', 'next'] and len(platform.sends) == 3


@pytest.mark.parametrize(('answer', 'status'), [
    ((400, {'code': 230013}), 'refused'),
    ((400, {'code': 230020}), 'later'),
    ((429, {'code': 1}), 'later'),
    ((400, {'code': 230049}), 'unknown'),
    ((500, {'code': 230013}), 'unknown'),
    ((502, b'<html>'), 'unknown'),
    ((400, b'<html>'), 'unknown'),
    ((302, {'code': 0}), 'unknown'),
])
def test_each_answer_has_one_meaning(feishu, platform, answer, status):
    platform.script = [answer]
    assert feishu.send('ou_heron', 'reply', 'key').status == status


def test_a_stale_token_is_replaced_and_an_outage_sends_nothing(feishu, platform, ledger):
    platform.script = [(400, {'code': 99991663})]
    assert feishu.send('ou_heron', 'reply', 'key').status == 'later'
    assert feishu.send('ou_heron', 'reply', 'key').status == 'sent'
    assert [sent['authorization'] for sent in platform.sends] == ['Bearer t-1', 'Bearer t-2']
    offline = im_feishu.Feishu(ledger, 'cli_test', SECRET, 'http://127.0.0.1:1')
    assert offline.send('ou_heron', 'reply', 'key').status == 'later'
    offline.close()


def test_the_largest_part_fits_a_request(feishu, platform):
    assert feishu.send('ou_heron', '\x01' * feishu.limit, 'key').status == 'sent'
    assert len(json.dumps(platform.sends[0]).encode()) < 150_000


def test_the_ledger_errors_that_reach_the_sdk_are_database_errors(feishu, ledger):
    ledger.close()
    with pytest.raises(sqlite3.Error):
        feishu.receive('ou_heron', 'feishu:om_1', 'hello', time.time() + 1)


def test_library_logs_are_off(caplog):
    caplog.set_level(logging.DEBUG)
    quiet()
    im_feishu.lark_oapi.ws.Client('cli_test', SECRET, log_level=im_feishu.lark_oapi.LogLevel.DEBUG)
    quiet()
    assert not logging.getLogger('Lark').isEnabledFor(logging.ERROR)
    assert not logging.getLogger('httpcore.connection').isEnabledFor(logging.ERROR)
