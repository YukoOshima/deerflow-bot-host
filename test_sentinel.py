"""Offline tests of the broker for external writes, against a local stand-in for a target."""
import hashlib
import http.server
import json
import socket
import threading

import httpx
import pytest

from bot_host.edge.host import Host
from bot_host.ledger.control import Control
from bot_host.units import sentinel
from fixtures import until
from test_host import Answers, FakeUnit, no_shared_services  # noqa: F401 - the fixture applies here as well

TOKEN = 'token-rmqd-8830217745'


class Target(http.server.ThreadingHTTPServer):
    """Records each request. `script` holds the outcome of the next ones; the default is success."""
    daemon_threads = True

    def __init__(self):
        super().__init__(('127.0.0.1', 0), Request)
        self.seen, self.script, self.arrived, self.release = [], [], threading.Event(), threading.Event()
        self.patience = 10  # seconds that a `hold` lasts without a release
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
            target.release.wait(target.patience)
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
    """Bring the Bot into the turn of envelope `seq`, as the pump does: its unit is up and the Gateway created the Run."""
    if seq == 1:
        store.begin_boot(bot)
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


def propose(broker, bot, resource, content):
    """A request of the unit that is admitted for a Bot now, as the handler passes it on after the key check."""
    boot = next((row['boot'] for row in broker.store.catalog() if row['bot'] == bot), None)
    return broker.propose(bot, boot, resource, content)


def states(broker, bot='heron'):
    return [(item['resource'], item['state']) for item in broker.store.intents(bot)]


def test_a_granted_write_is_sent_once_with_the_token_of_the_host(broker, target, tmp_path):
    first = propose(broker, 'heron', 'tracker/issue-7', 'done')
    assert first == {'status': 'accepted', 'intent': first['intent'], 'detail': 'c-1'}
    assert propose(broker, 'heron', 'tracker/issue-7', 'done') == first  # a replayed turn proposes it again
    request, = target.seen
    assert request == {'intent': first['intent'], 'resource': 'tracker/issue-7', 'content': 'done',
                       'authorization': 'Bearer ' + TOKEN, 'key': first['intent']}
    assert TOKEN not in json.dumps([first, broker.store.intents('heron')])
    assert not [path for path in (tmp_path / 'state').iterdir() if TOKEN.encode() in path.read_bytes()]


def test_the_same_text_in_a_later_turn_is_a_new_write(broker, target):
    first = propose(broker, 'heron', 'tracker/issue-7', 'done')
    finish(broker.store, 'heron')
    assert propose(broker, 'heron', 'tracker/issue-7', 'done') == {'status': 'rejected', 'detail': 'no turn in progress'}
    in_turn(broker.store, 'heron', 2)
    second = propose(broker, 'heron', 'tracker/issue-7', 'done')
    assert second['status'] == 'accepted' and second['intent'] != first['intent'] and len(target.seen) == 2


def test_a_write_without_a_grant_or_from_a_fenced_bot_is_not_sent(broker, target):
    assert propose(broker, 'heron', 'wiki/page', 'x') == {'status': 'rejected', 'detail': 'no grant for this resource'}
    assert propose(broker, 'crane', 'tracker/issue-7', 'x')['detail'] == 'not the current boot'  # no such Bot
    broker.store.register('crane', 'other')
    assert propose(broker, 'crane', 'tracker/issue-7', 'x')['detail'] == 'not the current boot'  # no unit was started
    broker.store.begin_boot('crane')
    assert propose(broker, 'crane', 'tracker/issue-7', 'x')['detail'] == 'no turn in progress'
    in_turn(broker.store, 'crane')
    assert propose(broker, 'crane', 'tracker/issue-7', 'x')['detail'] == 'no grant for this resource'  # a grant is per Bot
    broker.store.begin_delete('heron')
    assert propose(broker, 'heron', 'tracker/issue-7', 'x') == {'status': 'rejected', 'detail': 'no turn in progress'}
    assert not target.seen and states(broker) == []
    with pytest.raises(ValueError, match='unknown bot'):
        broker.store.grant('heron', 'tracker', target.url)


def test_a_turn_of_an_external_conversation_uses_no_grant_of_the_owner(broker, target):
    store = broker.store
    finish(store, 'heron')
    store.add_external('heron', 'group')
    store.accept('group', 'm2', 'post tracker/issue-7 done')
    store.record_import('heron', 2, 'run-heron-2')
    assert propose(broker, 'heron', 'tracker/issue-7', 'done') == {'status': 'rejected', 'detail': 'an external conversation has no grant'}
    assert not target.seen and states(broker) == []
    assert store.send_once('heron', 2, 'group', 'ok', run_id='run-heron-2', status='success').status == 'accepted'
    in_turn(store, 'heron', 3)
    assert propose(broker, 'heron', 'tracker/issue-7', 'done')['status'] == 'accepted' and len(target.seen) == 1


@pytest.mark.parametrize(('outcome', 'detail'), [(502, 'HTTP 502'), (302, 'HTTP 302'), ('hold', 'RemoteProtocolError')])
def test_an_unknown_outcome_fences_only_its_resource(broker, target, outcome, detail):
    broker.store.register('crane', 'other')
    broker.store.grant('crane', 'tracker', target.url)
    in_turn(broker.store, 'crane')
    target.script.append(outcome)
    target.release.set()
    lost = propose(broker, 'heron', 'tracker/issue-7', 'first')
    assert lost == {'status': 'unknown', 'intent': lost['intent'], 'detail': detail}
    assert propose(broker, 'heron', 'tracker/issue-7', 'first') == lost  # the replay learns the state and sends nothing
    fenced = propose(broker, 'heron', 'tracker/issue-7', 'second')
    assert fenced['status'] == 'fenced' and lost['intent'] in fenced['detail']
    assert propose(broker, 'heron', 'tracker/issue-8', 'other')['status'] == 'accepted'
    assert propose(broker, 'crane', 'tracker/issue-7', 'theirs')['status'] == 'accepted'
    assert [request['content'] for request in target.seen] == ['first', 'other', 'theirs']
    finish(broker.store, 'heron')  # chat goes on
    in_turn(broker.store, 'heron', 2)
    assert propose(broker, 'heron', 'tracker/issue-7', 'third')['status'] == 'fenced'
    assert states(broker) == [('tracker/issue-7', 'unknown'), ('tracker/issue-8', 'accepted')]


def test_a_host_that_stops_during_a_request_leaves_the_write_unknown(tmp_path, target):
    store = Control(tmp_path)
    store.register('heron', 'chat')
    store.grant('heron', 'tracker', target.url)
    in_turn(store, 'heron')
    boot = store.catalog()[0]['boot']
    verdict, row = store.prepare('heron', boot, 'tracker/issue-7', 'first')
    assert verdict == 'send' and store.prepare('heron', boot, 'tracker/issue-7', 'first')[0] == 'sending'
    assert store.prepare('heron', boot, 'tracker/issue-7', 'second')[0] == 'fenced'
    store.close()  # the request left, and the host ended before an outcome was stored
    store = Control(tmp_path)
    try:
        assert store.intents('heron') == [{'intent': row['intent'], 'seq': 1, 'resource': 'tracker/issue-7', 'state': 'unknown',
                                           'detail': 'the host stopped during the request'}]
        assert store.catalog()[0]['boot'] is None  # the unit of the earlier host is not admitted any more
        assert store.prepare('heron', boot, 'tracker/issue-8', 'other') == ('rejected', {'detail': 'not the current boot'})
        boot = store.begin_boot('heron')
        assert store.prepare('heron', boot, 'tracker/issue-7', 'first')[0] == 'unknown'
        assert store.prepare('heron', boot, 'tracker/issue-7', 'second')[0] == 'fenced'
        assert store.prepare('heron', boot, 'tracker/issue-8', 'other')[0] == 'send' and not target.seen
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
        lost = propose(service.sentinel, 'heron', 'tracker/issue-7', 'first')
        assert service.execute('status')[0]['fenced'] == ['tracker/issue-7']
        with pytest.raises(ValueError):
            service.execute('intent', 'heron', lost['intent'], 'unknown')
        assert service.execute('intent', 'heron', lost['intent'], decision)['state'] == decision
        with pytest.raises(ValueError, match='no unknown write'):
            service.execute('intent', 'heron', lost['intent'], 'rejected')
        assert service.execute('status')[0]['fenced'] == []
        again = propose(service.sentinel, 'heron', 'tracker/issue-7', 'first')  # sent again only after "rejected"
        assert again['status'] == 'accepted' and len(target.seen) == requests
        assert propose(service.sentinel, 'heron', 'tracker/issue-7', 'second')['status'] == 'accepted'
        assert [item['state'] for item in service.execute('intents', 'heron')] == ['accepted', 'accepted']
    finally:
        service.close()


def test_a_refused_or_unsent_write_holds_nothing(broker, target, tmp_path):
    target.script += [403, 200]
    refused = propose(broker, 'heron', 'tracker/issue-7', 'first')
    assert refused == {'status': 'rejected', 'intent': refused['intent'], 'detail': 'HTTP 403'}  # the body stays on the host
    assert propose(broker, 'heron', 'tracker/issue-7', 'first')['status'] == 'accepted'
    broker.store.grant('heron', 'wiki', 'http://127.0.0.1:1/hook')
    assert propose(broker, 'heron', 'wiki/page', 'x')['detail'] == 'not sent: ConnectError'
    broker.store.grant('heron', 'wiki', target.url, str(tmp_path / 'missing'))
    assert propose(broker, 'heron', 'wiki/page', 'x')['detail'] == 'not sent: token file: FileNotFoundError'
    broker.store.grant('heron', 'wiki', target.url)
    assert propose(broker, 'heron', 'wiki/page', 'x')['status'] == 'accepted' and target.seen[-1]['authorization'] is None
    assert len(target.seen) == 3


def test_a_failure_to_record_the_outcome_keeps_the_resource_fenced(broker, target, capsys):
    broker.store.db.execute("CREATE TRIGGER fail BEFORE UPDATE ON intents BEGIN SELECT RAISE(ABORT, 'disk'); END")
    assert propose(broker, 'heron', 'tracker/issue-7', 'first') == {'status': 'unknown', 'detail': 'the host could not record the outcome'}
    broker.store.db.execute('DROP TRIGGER fail')
    assert propose(broker, 'heron', 'tracker/issue-7', 'second')['status'] == 'fenced'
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
    with pytest.raises(ValueError, match='unknown bot'):
        broker.admit(tmp_path / 'units/crane')


def test_a_request_of_an_earlier_boot_is_refused_with_the_turn_still_open(broker, target, tmp_path):
    root, fixture = tmp_path / 'units/heron', broker.store.catalog()[0]['boot']
    first = broker.unit(broker.admit(root))
    assert first.boot == broker.store.catalog()[0]['boot'] != fixture
    assert broker.propose('heron', first.boot, 'tracker/issue-7', 'one')['status'] == 'accepted'
    broker.revoke(root)  # the Gateway ended in the turn; control.db still has imported = ack + 1
    stale = {'status': 'rejected', 'detail': 'not the current boot'}
    assert broker.store.catalog()[0]['boot'] is None and broker.propose('heron', first.boot, 'tracker/issue-7', 'two') == stale
    second = broker.unit(broker.admit(root))  # the next boot replays the turn
    assert second.boot != first.boot and broker.propose('heron', first.boot, 'tracker/issue-7', 'two') == stale
    assert broker.propose('heron', first.boot, 'tracker/issue-7', 'one') == stale  # also for a write that it sent itself
    assert broker.propose('heron', second.boot, 'tracker/issue-7', 'one')['status'] == 'accepted'  # the recorded outcome
    assert broker.propose('heron', second.boot, 'tracker/issue-7', 'two')['status'] == 'accepted'
    assert [request['content'] for request in target.seen] == ['one', 'two']
    assert states(broker) == [('tracker/issue-7', 'accepted')] * 2
    broker.store.begin_delete('heron')  # a Bot with this name that is registered later has another boot ID
    broker.store.finish_delete('heron')
    broker.store.register('heron', 'chat')
    broker.store.grant('heron', 'tracker', target.url)
    in_turn(broker.store, 'heron')
    for earlier in (fixture, first.boot, second.boot):
        assert broker.propose('heron', earlier, 'tracker/issue-7', 'three') == stale
    assert len(target.seen) == 2


def test_a_request_that_passed_the_key_check_before_the_stop_sends_nothing(broker, target, tmp_path, monkeypatch):
    root, inside, stopped = tmp_path / 'units/heron', threading.Event(), threading.Event()
    key, prepare, verdicts = broker.admit(root), broker.store.prepare, []

    def held(*args):
        inside.set()  # the handler has the unit of the old key and is about to open the transaction
        assert stopped.wait(10)
        verdicts.append(prepare(*args))
        return verdicts[-1]

    monkeypatch.setattr(broker.store, 'prepare', held)
    answers = []

    def post():
        try:
            answers.append(httpx.post(f'http://127.0.0.1:{broker.port}/v1/writes', trust_env=False, headers={'Authorization': 'Bearer ' + key},
                                      json={'resource': 'tracker/issue-7', 'content': 'late'}).json())
        except httpx.HTTPError as error:
            answers.append(type(error).__name__)  # the stop also closes the connections of the unit

    client = threading.Thread(target=post)
    client.start()
    try:
        assert inside.wait(10)
        broker.revoke(root)
        again = broker.admit(root)  # the next boot is up and in the same turn
    finally:
        stopped.set()
        client.join(10)
    until(lambda: verdicts)  # the client ended with the stop; the handler runs on
    assert verdicts == [('rejected', {'detail': 'not the current boot'})]
    assert len(answers) == 1 and answers[0] in ('ReadError', 'RemoteProtocolError', {'status': 'rejected', 'detail': 'not the current boot'})
    assert not target.seen and states(broker) == []
    monkeypatch.undo()
    late = httpx.post(f'http://127.0.0.1:{broker.port}/v1/writes', trust_env=False, headers={'Authorization': 'Bearer ' + again},
                      json={'resource': 'tracker/issue-7', 'content': 'of the next boot'})
    assert late.json()['status'] == 'accepted' and [request['content'] for request in target.seen] == ['of the next boot']


def test_a_stop_goes_on_when_the_boot_cannot_be_ended(broker, tmp_path, capsys):
    root = tmp_path / 'units/heron'
    key = broker.admit(root)
    broker.store.db.execute("CREATE TRIGGER fail BEFORE UPDATE ON bots BEGIN SELECT RAISE(ABORT, 'disk'); END")
    broker.revoke(root)  # no exception: the pump must still stop the unit
    assert broker.unit(key) is None and 'boot not ended' in capsys.readouterr().out
    answer = httpx.post(f'http://127.0.0.1:{broker.port}/v1/writes', trust_env=False, headers={'Authorization': 'Bearer ' + key},
                        json={'resource': 'tracker/issue-7', 'content': 'x'})
    assert answer.status_code == 401  # the key is gone, although control.db still names the boot
    broker.store.db.execute('DROP TRIGGER fail')


@pytest.mark.parametrize('ending', ['the unit ends', 'the host stops the unit'])
def test_a_request_that_ends_before_its_last_byte_sends_nothing(broker, target, tmp_path, ending, monkeypatch):
    root, proposed = tmp_path / 'units/heron', []
    monkeypatch.setattr(broker, 'propose', lambda *request: proposed.append(request) or {'status': 'rejected'})
    key, body = broker.admit(root), json.dumps({'resource': 'tracker/issue-7', 'content': 'late'})
    with socket.create_connection(('127.0.0.1', broker.port)) as unit:
        # One byte is missing, and what arrived is complete JSON.
        unit.sendall(f'POST /v1/writes HTTP/1.1\r\nAuthorization: Bearer {key}\r\nContent-Length: {len(body) + 1}\r\n\r\n{body}'.encode())
        old = broker.unit(key)
        until(lambda: old.connections)
        if ending == 'the unit ends':
            unit.shutdown(socket.SHUT_WR)
            assert unit.recv(65536).startswith(b'HTTP/1.1 400')
        else:
            broker.revoke(root)
            unit.settimeout(5)
            assert unit.recv(65536) == b''
        until(lambda: not old.connections)  # the handler has left
    assert not proposed and not target.seen and states(broker) == []


def test_deleting_a_bot_removes_its_grants_and_writes(broker, target, tmp_path):
    propose(broker, 'heron', 'tracker/issue-7', 'private text')
    broker.store.begin_delete('heron')
    assert broker.store.db.execute('SELECT count(*) FROM grants').fetchone()[0] == 0
    broker.store.finish_delete('heron')
    assert broker.store.db.execute('SELECT count(*) FROM intents').fetchone()[0] == 0
    assert not [path for path in (tmp_path / 'state').iterdir() if b'private text' in path.read_bytes()]


def replace(broker, target):
    """Delete heron and register the name again, in the same turn as before. Returns the ID of the new registration."""
    broker.store.begin_delete('heron')
    broker.store.finish_delete('heron')
    broker.store.register('heron', 'chat')
    broker.store.grant('heron', 'tracker', target.url)
    in_turn(broker.store, 'heron')
    return broker.store.binding('heron', 'chat')['registration_id']


def test_the_same_write_of_a_bot_registered_again_is_a_new_write(broker, target):
    target.script += [500, 200]
    first = propose(broker, 'heron', 'tracker/issue-7', 'done')
    registration = replace(broker, target)
    second = propose(broker, 'heron', 'tracker/issue-7', 'done')
    assert (first['status'], second['status']) == ('unknown', 'accepted') and first['intent'] != second['intent']
    assert [request['key'] for request in target.seen] == [first['intent'], second['intent']]
    assert registration not in json.dumps([second, target.seen, broker.store.intents('heron')])
    with pytest.raises(ValueError, match='no unknown write'):
        broker.store.settle('heron', first['intent'], 'rejected', 'a stale command', held='unknown')
    assert propose(broker, 'heron', 'tracker/issue-7', 'done') == second and len(target.seen) == 2


@pytest.mark.parametrize('late', ['accepted', 'rejected', 'unknown'])
def test_a_late_answer_for_a_deleted_bot_does_not_settle_its_replacement(broker, target, late):
    class Exchange(threading.Thread):
        """One proposal, held at the target until the test gives the answer."""

        def __init__(self):
            super().__init__(daemon=True)
            self.sent, self.answered, self.outcome, self.result = threading.Event(), threading.Event(), None, None
            broker.transport = self.transport
            self.start()
            assert self.sent.wait(10)

        def run(self):
            self.result = propose(broker, 'heron', 'tracker/issue-7', 'done')

        def transport(self, row, resource, content):
            self.key = row['intent']
            self.sent.set()
            assert self.answered.wait(10)
            return self.outcome

        def answer(self, *outcome):
            self.outcome = outcome
            self.answered.set()
            self.join(10)
            return self.result

    old = Exchange()
    replace(broker, target)
    new = Exchange()
    assert old.key != new.key
    assert old.answer(late, 'late') == {'status': 'unknown', 'detail': 'the host could not record the outcome'}
    row, = broker.store.intents('heron')
    assert (row['intent'], row['state'], row['detail']) == (new.key, 'sending', None)
    assert propose(broker, 'heron', 'tracker/issue-7', 'other')['status'] == 'fenced'
    assert new.answer('accepted', 'c-2') == {'status': 'accepted', 'intent': new.key, 'detail': 'c-2'}
    assert states(broker) == [('tracker/issue-7', 'accepted')]


@pytest.mark.parametrize('state', ['accepted', 'unknown', 'sending', 'rejected'])
def test_a_replayed_turn_finds_a_write_stored_before_ids_named_the_registration(broker, target, state):
    legacy = hashlib.sha256(b'heron\x001\x00tracker/issue-7\x00done').hexdigest()[:16]
    broker.store.db.execute("INSERT INTO intents VALUES('heron',?,1,'tracker/issue-7','done',?,'before')", (legacy, state))
    answer = propose(broker, 'heron', 'tracker/issue-7', 'done')
    if state == 'rejected':
        assert answer['status'] == 'accepted' and answer['intent'] != legacy
        assert propose(broker, 'heron', 'tracker/issue-7', 'done') == answer
        assert [request['key'] for request in target.seen] == [answer['intent']]
        return
    assert answer == {'status': state, 'intent': legacy, 'detail': 'before'} and not target.seen
    follower = propose(broker, 'heron', 'tracker/issue-7', 'next')
    assert follower['status'] == ('accepted' if state == 'accepted' else 'fenced')
    replace(broker, target)
    assert propose(broker, 'heron', 'tracker/issue-7', 'done')['status'] == 'accepted'
    assert legacy not in [request['key'] for request in target.seen]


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
