"""Offline tests of the broker for external writes, against a local stand-in for a target."""
import http.server
import json
import threading

import httpx
import pytest

import sentinel
from control import Control
from host import Host
from test_host import Answers, FakeUnit, no_shared_services  # noqa: F401 - the fixture applies here as well

TOKEN = 'token-rmqd-8830217745'


class Target(http.server.ThreadingHTTPServer):
    """Records each request. `script` holds the outcome of the next ones; the default is success."""
    daemon_threads = True

    def __init__(self):
        super().__init__(('127.0.0.1', 0), Request)
        self.seen, self.script, self.arrived, self.release = [], [], threading.Event(), threading.Event()
        threading.Thread(target=self.serve_forever, args=(.02,), daemon=True).start()

    @property
    def url(self):
        return f'http://127.0.0.1:{self.server_port}/hook'


class Request(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        target = self.server
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        target.seen.append({**body, 'authorization': self.headers.get('Authorization'), 'key': self.headers['Idempotency-Key']})
        outcome = target.script.pop(0) if target.script else 200
        target.arrived.set()
        if outcome == 'hold':
            target.release.wait(10)
            return self.connection.close()
        data = json.dumps({'id': f'c-{len(target.seen)}', 'echo': self.headers.get('Authorization')}).encode()
        self.send_response(outcome)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@pytest.fixture
def target():
    server = Target()
    yield server
    server.release.set()
    server.shutdown()
    server.server_close()


def in_turn(store, bot, seq=1):
    """Bring the Bot into the turn of envelope `seq`, as the pump does after the Gateway created the Run."""
    store.accept(store.db.execute('SELECT route FROM bots WHERE bot=?', (bot,)).fetchone()[0], f'm{seq}', 'hi')
    store.record_import(bot, seq, f'run-{bot}-{seq}')


def finish(store, bot, seq=1):
    assert store.send_once(bot, seq, store.catalog()[0]['route'], 'ok', run_id=f'run-{bot}-{seq}', status='success').status == 'accepted'


@pytest.fixture
def broker(tmp_path, target):
    token = tmp_path / 'token'
    token.write_text(TOKEN + '\n')
    store = Control(tmp_path / 'state')
    store.register('heron', 'chat')
    store.grant('heron', 'tracker', *sentinel.target(target.url, str(token)))
    in_turn(store, 'heron')
    service = sentinel.Sentinel(store)
    yield service
    service.close()
    store.close()


def states(broker, bot='heron'):
    return [(item['resource'], item['state']) for item in broker.store.intents(bot)]


def test_a_granted_write_is_sent_once_with_the_token_of_the_host(broker, target, tmp_path):
    first = broker.propose('heron', 'tracker/issue-7', 'done')
    assert first == {'status': 'accepted', 'intent': first['intent'], 'detail': 'c-1'}
    assert broker.propose('heron', 'tracker/issue-7', 'done') == first  # a replayed turn proposes it again
    request, = target.seen
    assert request == {'intent': first['intent'], 'resource': 'tracker/issue-7', 'content': 'done',
                       'authorization': 'Bearer ' + TOKEN, 'key': first['intent']}
    assert TOKEN not in json.dumps([first, broker.store.intents('heron')])
    assert not [path for path in (tmp_path / 'state').iterdir() if TOKEN.encode() in path.read_bytes()]


def test_the_same_text_in_a_later_turn_is_a_new_write(broker, target):
    first = broker.propose('heron', 'tracker/issue-7', 'done')
    finish(broker.store, 'heron')
    assert broker.propose('heron', 'tracker/issue-7', 'done') == {'status': 'rejected', 'detail': 'no turn in progress'}
    in_turn(broker.store, 'heron', 2)
    second = broker.propose('heron', 'tracker/issue-7', 'done')
    assert second['status'] == 'accepted' and second['intent'] != first['intent'] and len(target.seen) == 2


def test_a_write_without_a_grant_or_from_a_fenced_bot_is_not_sent(broker, target):
    assert broker.propose('heron', 'wiki/page', 'x') == {'status': 'rejected', 'detail': 'no grant for this resource'}
    assert broker.propose('crane', 'tracker/issue-7', 'x')['detail'] == 'no turn in progress'
    broker.store.register('crane', 'other')
    in_turn(broker.store, 'crane')
    assert broker.propose('crane', 'tracker/issue-7', 'x')['detail'] == 'no grant for this resource'  # a grant is per Bot
    broker.store.begin_delete('heron')
    assert broker.propose('heron', 'tracker/issue-7', 'x') == {'status': 'rejected', 'detail': 'no turn in progress'}
    assert not target.seen and states(broker) == []
    with pytest.raises(ValueError, match='unknown bot'):
        broker.store.grant('heron', 'tracker', target.url)


@pytest.mark.parametrize(('outcome', 'detail'), [(502, 'HTTP 502'), (302, 'HTTP 302'), ('hold', 'RemoteProtocolError')])
def test_an_unknown_outcome_fences_only_its_resource(broker, target, outcome, detail):
    broker.store.register('crane', 'other')
    broker.store.grant('crane', 'tracker', target.url)
    in_turn(broker.store, 'crane')
    target.script.append(outcome)
    target.release.set()
    lost = broker.propose('heron', 'tracker/issue-7', 'first')
    assert lost == {'status': 'unknown', 'intent': lost['intent'], 'detail': detail}
    assert broker.propose('heron', 'tracker/issue-7', 'first') == lost  # the replay learns the state and sends nothing
    fenced = broker.propose('heron', 'tracker/issue-7', 'second')
    assert fenced['status'] == 'fenced' and lost['intent'] in fenced['detail']
    assert broker.propose('heron', 'tracker/issue-8', 'other')['status'] == 'accepted'
    assert broker.propose('crane', 'tracker/issue-7', 'theirs')['status'] == 'accepted'
    assert [request['content'] for request in target.seen] == ['first', 'other', 'theirs']
    finish(broker.store, 'heron')  # chat goes on
    in_turn(broker.store, 'heron', 2)
    assert broker.propose('heron', 'tracker/issue-7', 'third')['status'] == 'fenced'
    assert states(broker) == [('tracker/issue-7', 'unknown'), ('tracker/issue-8', 'accepted')]


def test_a_host_that_stops_during_a_request_leaves_the_write_unknown(tmp_path, target):
    store = Control(tmp_path)
    store.register('heron', 'chat')
    store.grant('heron', 'tracker', target.url)
    in_turn(store, 'heron')
    verdict, row = store.prepare('heron', 'tracker/issue-7', 'first')
    assert verdict == 'send' and store.prepare('heron', 'tracker/issue-7', 'first')[0] == 'sending'
    assert store.prepare('heron', 'tracker/issue-7', 'second')[0] == 'fenced'
    store.close()  # the request left, and the host ended before an outcome was stored
    store = Control(tmp_path)
    try:
        assert store.intents('heron') == [{'intent': row['intent'], 'seq': 1, 'resource': 'tracker/issue-7', 'state': 'unknown',
                                           'detail': 'the host stopped during the request'}]
        assert store.prepare('heron', 'tracker/issue-7', 'first')[0] == 'unknown'
        assert store.prepare('heron', 'tracker/issue-7', 'second')[0] == 'fenced'
        assert store.prepare('heron', 'tracker/issue-8', 'other')[0] == 'send' and not target.seen
    finally:
        store.close()


@pytest.mark.parametrize(('decision', 'requests'), [('accepted', 1), ('rejected', 2)])
def test_an_operator_settles_an_unknown_write(tmp_path, target, decision, requests):
    service = Host(tmp_path, idle=0, pump=Answers)
    service.backend = FakeUnit
    try:
        service.execute('register', 'heron', 'chat')
        service.pumps['heron'].shutdown.set()  # the test drives the turn
        service.pumps['heron'].join()
        service.execute('grant', 'heron', 'tracker', target.url)
        in_turn(service.store, 'heron')
        target.script.append(500)
        lost = service.sentinel.propose('heron', 'tracker/issue-7', 'first')
        assert service.execute('status')[0]['fenced'] == ['tracker/issue-7']
        with pytest.raises(ValueError):
            service.execute('intent', 'heron', lost['intent'], 'unknown')
        assert service.execute('intent', 'heron', lost['intent'], decision)['state'] == decision
        with pytest.raises(ValueError, match='no unknown write'):
            service.execute('intent', 'heron', lost['intent'], 'rejected')
        assert service.execute('status')[0]['fenced'] == []
        again = service.sentinel.propose('heron', 'tracker/issue-7', 'first')  # sent again only after "rejected"
        assert again['status'] == 'accepted' and len(target.seen) == requests
        assert service.sentinel.propose('heron', 'tracker/issue-7', 'second')['status'] == 'accepted'
        assert [item['state'] for item in service.execute('intents', 'heron')] == ['accepted', 'accepted']
    finally:
        service.close()


def test_a_refused_or_unsent_write_holds_nothing(broker, target, tmp_path):
    target.script += [403, 200]
    refused = broker.propose('heron', 'tracker/issue-7', 'first')
    assert refused == {'status': 'rejected', 'intent': refused['intent'], 'detail': 'HTTP 403'}  # the body stays on the host
    assert broker.propose('heron', 'tracker/issue-7', 'first')['status'] == 'accepted'
    broker.store.grant('heron', 'wiki', 'http://127.0.0.1:1/hook')
    assert broker.propose('heron', 'wiki/page', 'x')['detail'] == 'not sent: ConnectError'
    broker.store.grant('heron', 'wiki', target.url, str(tmp_path / 'missing'))
    assert broker.propose('heron', 'wiki/page', 'x')['detail'] == 'not sent: token file: FileNotFoundError'
    broker.store.grant('heron', 'wiki', target.url)
    assert broker.propose('heron', 'wiki/page', 'x')['status'] == 'accepted' and target.seen[-1]['authorization'] is None
    assert len(target.seen) == 3


def test_a_failure_to_record_the_outcome_keeps_the_resource_fenced(broker, target, capsys):
    broker.store.db.execute("CREATE TRIGGER fail BEFORE UPDATE ON intents BEGIN SELECT RAISE(ABORT, 'disk'); END")
    assert broker.propose('heron', 'tracker/issue-7', 'first') == {'status': 'unknown', 'detail': 'the host could not record the outcome'}
    broker.store.db.execute('DROP TRIGGER fail')
    assert broker.propose('heron', 'tracker/issue-7', 'second')['status'] == 'fenced'
    assert states(broker) == [('tracker/issue-7', 'sending')] and len(target.seen) == 1 and 'disk' in capsys.readouterr().out


def test_only_the_unit_of_this_boot_can_propose(broker, target, tmp_path):
    url, root = f'http://127.0.0.1:{broker.port}/v1/writes', tmp_path / 'units/heron'
    key = broker.admit(root)

    def post(body, key=key, path=''):
        return httpx.post(url + path, json=body, headers={'Authorization': 'Bearer ' + key}, trust_env=False)

    good = {'resource': 'tracker/issue-7', 'content': 'done'}
    assert post(good, key='wrong').status_code == 401 and post(good, path='/other').status_code == 404
    for bad in ({'resource': 'tracker'}, {'resource': 'Tracker/x', 'content': 'y'}, {'resource': 'tracker/a b', 'content': 'y'},
                {'resource': 'tracker/x', 'content': ' '}, {'resource': 'tracker/x', 'content': 5}, [], 'text',
                {'resource': 'tracker/x', 'content': 'y' * sentinel.LIMIT}):
        assert post(bad).status_code in (400, 413), bad
    assert not target.seen
    answer = post(good)
    assert answer.status_code == 200 and answer.json()['status'] == 'accepted' and TOKEN not in answer.text
    second = broker.admit(root)  # the next boot
    assert post(good).status_code == 401 and post(good, key=second).json()['status'] == 'accepted'
    broker.revoke(root)
    assert post(good, key=second).status_code == 401 and len(target.seen) == 1


def test_deleting_a_bot_removes_its_grants_and_writes(broker, target, tmp_path):
    broker.propose('heron', 'tracker/issue-7', 'private text')
    broker.store.begin_delete('heron')
    assert broker.store.db.execute('SELECT count(*) FROM grants').fetchone()[0] == 0
    broker.store.finish_delete('heron')
    assert broker.store.db.execute('SELECT count(*) FROM intents').fetchone()[0] == 0
    assert not [path for path in (tmp_path / 'state').iterdir() if b'private text' in path.read_bytes()]


@pytest.mark.parametrize('arguments', [('http://example.com/hook',), ('ftp://127.0.0.1/hook',), ('https://user:pw@example.com/hook',),
                                       ('https://example.com/hook', 'relative/token'), ('https://example.com/hook', '/a', '/b')])
def test_a_grant_needs_a_safe_target(tmp_path, arguments):
    service = Host(tmp_path, idle=0, pump=Answers)
    service.backend = FakeUnit
    try:
        service.execute('register', 'heron', 'chat')
        with pytest.raises(ValueError):
            service.execute('grant', 'heron', 'tracker', *arguments)
        with pytest.raises(ValueError, match='bad grant name'):
            service.execute('grant', 'heron', 'Tracker/x', 'https://example.com/hook')
        assert service.execute('grant', 'heron', 'tracker', 'https://example.com/hook', '/abs/token') == {'bot': 'heron', 'grant': 'tracker'}
    finally:
        service.close()
