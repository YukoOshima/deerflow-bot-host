"""Offline tests of the Feishu channel against a local stand-in for the Feishu API."""
import http.server
import json
import threading

import pytest

import feishu
from fixtures import until
from host import Host
from test_host import Answers, FakeUnit, no_shared_services  # noqa: F401 - the fixture applies here as well

SECRET = 'app-secret-0123456789'


class Platform(http.server.ThreadingHTTPServer):
    """Answers token and send requests. `script` holds the outcome of the next sends; the default is success."""
    daemon_threads = True

    def __init__(self):
        super().__init__(('127.0.0.1', 0), Request)
        self.sends, self.tokens, self.script, self.delivered = [], [], [], {}
        threading.Thread(target=self.serve_forever, args=(.02,), daemon=True).start()

    @property
    def url(self):
        return f'http://127.0.0.1:{self.server_port}'


class Request(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def answer(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        platform, body = self.server, json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if 'tenant_access_token' in self.path:
            platform.tokens.append(body)
            return self.answer(200, {'code': 0, 'tenant_access_token': f't-{len(platform.tokens)}', 'expire': 7200})
        if '/im/v1/messages' not in self.path:
            return self.answer(404, {'code': 404, 'msg': 'not part of the stand-in'})
        platform.sends.append({**body, 'token': self.headers['Authorization'], 'path': self.path})
        outcome = platform.script.pop(0) if platform.script else 'ok'
        if outcome in ('ok', 'lost'):  # Feishu keeps one message per send ID
            message = platform.delivered.setdefault(body['uuid'], f'om_{len(platform.delivered)+1}')
        if outcome == 'ok':
            return self.answer(200, {'code': 0, 'data': {'message_id': message}})
        if outcome in ('lost', 'error'):
            return self.answer(502, {})
        return self.answer(400, {'code': outcome, 'msg': 'refused'})


@pytest.fixture
def platform():
    server = Platform()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture
def service(tmp_path, platform, monkeypatch):
    """A host whose channel is driven by the test: no listener, and `flush` runs on request."""
    monkeypatch.setenv('FEISHU_APP_ID', 'cli_test')
    monkeypatch.setenv('FEISHU_APP_SECRET', SECRET)
    monkeypatch.setenv('FEISHU_DOMAIN', platform.url)
    monkeypatch.setattr(feishu.Feishu, '__init__', lambda self, *args, init=feishu.Feishu.__init__: init(self, *args, start=False))
    service = Host(tmp_path, idle=0, pump=Answers, channel=feishu.credentials())
    service.backend = FakeUnit
    service.execute('register', 'heron', 'feishu:oc_heron')
    yield service
    service.close()


def text(message_id, value, chat='oc_heron', **changes):
    event = {'message_id': message_id, 'chat_id': chat, 'chat_type': 'p2p', 'message_type': 'text',
             'content': json.dumps({'text': value}), 'sender_type': 'user', **changes}
    return event


def answered(service, seq, bot='heron'):
    until(lambda: service.store.catalog()[0]['ack'] >= seq if bot == 'heron' else service.store.receipt(bot, seq)['reply'], timeout=5)


def flush(service):
    service.channel.retry.clear()
    service.channel.flush()


def test_a_private_text_becomes_one_envelope_and_one_reply(service, platform):
    channel = service.channel
    assert channel.receive(**text('om_a', 'hello')) == {'bot': 'heron', 'seq': 1}
    assert channel.receive(**text('om_a', 'hello')) == {'bot': 'heron', 'seq': 1}  # Feishu sent the event again
    answered(service, 1)
    assert service.store.receipt('heron', 1)['source'] == 'feishu' and not platform.sends  # the reply is committed first
    flush(service)
    flush(service)
    sent, = platform.sends
    assert sent['receive_id'] == 'oc_heron' and sent['path'].endswith('receive_id_type=chat_id')
    assert json.loads(sent['content']) == {'text': 'ok'} and sent['token'] == 'Bearer t-1'
    assert service.store.receipt('heron', 1)['sent'] == 'om_1'
    assert service.execute('status')[0]['outbound'] is None


@pytest.mark.parametrize('event', [
    text('om_b', 'hi', chat='oc_stranger'), text('om_b', 'hi', chat_type='group'), text('om_b', 'hi', sender_type='app'),
    text('om_b', 'hi', message_type='image'), text('om_b', 'hi', content='{"image_key": "k"}'), text('om_b', ' '),
])
def test_other_events_are_dropped_without_an_envelope(service, event, capsys):
    assert service.channel.receive(**event) is None
    assert service.store.catalog()[0]['tail'] == 0 and 'hi' not in capsys.readouterr().out


def test_a_new_conversation_shows_its_route_to_the_operator(service, capsys):
    service.channel.receive(**text('om_c', 'hi', chat='oc_crane'))
    assert 'feishu:oc_crane: unknown route' in capsys.readouterr().out
    service.execute('register', 'crane', 'feishu:oc_crane')
    assert service.channel.receive(**text('om_d', 'hi', chat='oc_crane')) == {'bot': 'crane', 'seq': 1}


def test_the_sdk_event_reaches_the_ledger_and_a_failure_reaches_the_sdk(service):
    event = {'schema': '2.0', 'header': {'event_id': 'e1', 'event_type': 'im.message.receive_v1', 'app_id': 'cli_test'},
             'event': {'sender': {'sender_id': {'open_id': 'ou_1'}, 'sender_type': 'user'},
                       'message': {key: value for key, value in text('om_sdk', 'from the SDK').items() if key != 'sender_type'}}}
    dispatch = service.channel.handler()._do_without_validation
    dispatch(json.dumps(event).encode())
    assert service.store.receipt('heron', 1)['text'] == 'from the SDK'
    service.channel.closed.set()
    event['event']['message']['message_id'] = 'om_late'
    with pytest.raises(RuntimeError, match='stopping'):  # the SDK answers 500 and Feishu sends the event again
        dispatch(json.dumps(event).encode())


def test_an_event_is_not_acknowledged_when_it_cannot_be_stored(service):
    service.store.db.execute("CREATE TRIGGER fail BEFORE INSERT ON mail BEGIN SELECT RAISE(ABORT, 'disk'); END")
    with pytest.raises(Exception, match='disk'):
        service.channel.receive(**text('om_e', 'hi'))
    service.store.db.execute('DROP TRIGGER fail')
    service.channel.closed.set()
    with pytest.raises(RuntimeError, match='stopping'):
        service.channel.receive(**text('om_e', 'hi'))
    service.channel.closed.clear()
    assert service.channel.receive(**text('om_e', 'hi'))['seq'] == 1


def test_a_lost_response_is_repeated_with_the_same_send_id_and_in_order(service, platform):
    for number in (1, 2):
        service.channel.receive(**text(f'om_{number}', 'hi'))
    answered(service, 2)
    platform.script += ['lost', 'error']
    flush(service)
    assert 'sequence 1: HTTP 502, outcome unknown' == service.execute('status')[0]['outbound']
    flush(service)
    flush(service)
    flush(service)
    first, second, third, fourth = platform.sends
    assert first['uuid'] == second['uuid'] == third['uuid'] != fourth['uuid'] and len(platform.delivered) == 2
    assert [service.store.receipt('heron', seq)['sent'] for seq in (1, 2)] == ['om_1', 'om_2']


def test_a_send_that_may_have_arrived_is_held_after_the_deduplication_window(service, platform):
    service.channel.receive(**text('om_1', 'hi'))
    answered(service, 1)
    platform.script += ['lost']
    flush(service)
    start = service.channel.clock()
    service.channel.clock = lambda: start + feishu.WINDOW + 1
    flush(service)
    assert len(platform.sends) == 1 and 'held' in service.execute('status')[0]['outbound']
    with pytest.raises(ValueError):
        service.execute('outbound', 'heron', '1', 'again')
    service.execute('outbound', 'heron', '1', 'sent')
    flush(service)
    assert len(platform.sends) == 1 and service.execute('status')[0]['outbound'] is None
    assert service.store.receipt('heron', 1)['sent'] == 'operator'
    with pytest.raises(ValueError, match='no reply waits'):
        service.execute('outbound', 'heron', '1', 'retry')


def test_an_operator_can_send_a_held_reply_again(service, platform):
    service.channel.receive(**text('om_1', 'hi'))
    answered(service, 1)
    platform.script += ['error']
    flush(service)
    start = service.channel.clock()
    service.channel.clock = lambda: start + feishu.WINDOW + 1
    flush(service)
    assert len(platform.sends) == 1
    service.execute('outbound', 'heron', '1', 'retry')
    service.channel.flush()  # the command also ended the wait
    assert len(platform.sends) == 2 and service.store.receipt('heron', 1)['sent'] == 'om_1'


def test_a_refusal_or_an_outage_never_holds_a_reply(service, platform):
    service.channel.receive(**text('om_1', 'hi'))
    answered(service, 1)
    channel, start = service.channel, service.channel.clock()
    working = channel.client.base_url
    platform.script += [230002, 99991663]
    reasons = ['refused: 230002 refused', 'ConnectError', 'refused: 99991663 refused', 'no tenant token: ConnectError', None]
    for step, reason in enumerate(reasons):  # each step is a full window after the one before
        channel.clock = lambda step=step: start + 2*step*feishu.WINDOW
        channel.client.base_url = 'http://127.0.0.1:1' if reason and 'Connect' in reason else working
        flush(service)
        outbound = service.execute('status')[0]['outbound']
        assert outbound is reason is None or outbound.startswith('sequence 1: ' + reason)
    assert [send['token'] for send in platform.sends] == ['Bearer t-1', 'Bearer t-1', 'Bearer t-2']
    assert service.store.receipt('heron', 1)['sent'] == 'om_1'


def test_a_deleted_bot_gets_no_reply(service, platform, monkeypatch):
    monkeypatch.setattr(FakeUnit, 'stuck', True)  # the delete stays unfinished, so the reply is still stored
    service.channel.receive(**text('om_1', 'hi'))
    answered(service, 1)
    row, = service.store.outbox(feishu.PREFIX)
    service.execute('delete', 'heron')
    assert service.channel.send(row) is None and service.store.outbox(feishu.PREFIX) == []
    flush(service)
    assert not platform.sends and not platform.tokens
    assert service.channel.receive(**text('om_2', 'hi')) is None and service.store.catalog()[0]['tail'] == 1


def test_one_slow_bot_does_not_reorder_or_block_another(service, platform):
    service.execute('register', 'crane', 'feishu:oc_crane')
    service.channel.receive(**text('om_1', 'hi'))
    service.channel.receive(**text('om_2', 'hi', chat='oc_crane'))
    answered(service, 1)
    answered(service, 1, 'crane')
    platform.script += ['error' if row['bot'] == 'heron' else 'ok' for row in service.store.outbox(feishu.PREFIX)]
    service.channel.flush()
    service.channel.flush()  # heron waits out its delay, crane is done
    assert sorted(send['receive_id'] for send in platform.sends) == ['oc_crane', 'oc_heron']
    assert service.store.receipt('crane', 1)['sent'] and not service.store.receipt('heron', 1)['sent']


def test_a_long_reply_is_cut_to_the_size_feishu_accepts(service, platform, monkeypatch):
    monkeypatch.setattr(Answers, 'attempt', lambda self, event: self.store.record_import(self.bot, 1, 'run', 1) or self.store.send_once(
        self.bot, 1, event['route'], '长' * 60_000, status='success', run_id='run').status == 'accepted')
    service.channel.receive(**text('om_1', 'hi'))
    answered(service, 1)
    flush(service)
    assert json.loads(platform.sends[0]['content'])['text'] == '长' * 33_333


def test_the_app_secret_stays_in_the_host_process(service, tmp_path, monkeypatch):
    assert 'FEISHU_APP_SECRET' not in feishu.os.environ
    service.channel.receive(**text('om_1', 'hi'))
    answered(service, 1)
    flush(service)
    assert not [path for path in tmp_path.rglob('*') if path.is_file() and SECRET.encode() in path.read_bytes()]
    monkeypatch.setenv('FEISHU_APP_SECRET', SECRET)
    monkeypatch.delenv('FEISHU_APP_ID')
    with pytest.raises(RuntimeError, match='both'):
        feishu.credentials()
    assert 'FEISHU_APP_SECRET' not in feishu.os.environ and feishu.credentials() is None


def test_local_routes_and_old_ledgers_are_untouched(service, platform):
    service.execute('register', 'crane', 'chat')
    service.execute('send', 'chat', '1', 'hi')
    answered(service, 1, 'crane')
    flush(service)
    assert not platform.sends and service.store.receipt('crane', 1)['sent'] is None


def test_only_serve_reads_the_app_settings(tmp_path, monkeypatch):
    monkeypatch.setenv('FEISHU_APP_ID', 'cli_test')
    monkeypatch.setenv('FEISHU_APP_SECRET', SECRET)
    monkeypatch.setattr(feishu.Feishu, '__init__', lambda *args, **options: pytest.fail('a drill reached Feishu'))
    drill = Host(tmp_path, idle=0, pump=Answers)  # tests and drills must not connect with settings of the shell
    drill.close()
    assert drill.channel is None
