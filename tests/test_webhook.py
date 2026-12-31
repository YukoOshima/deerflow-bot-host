"""The webhook adapter over loopback HTTP, against the real Host socket and control.db. Only the unit is a stand-in."""
import hashlib
import hmac
import http.client
import json
import os
import re
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from test_host import Answers, FakeUnit
from test_im_core import state
from test_im_host import Idle

from bot_host import webhook
from bot_host.edge.host import Handler, Host
from bot_host.edge.host import Server as HostServer
from bot_host.im.im_core import HostError, ask
from bot_host.units.runtime import ROOT
from drills.fixtures import until

SHARED = state
SECRET = 'synthetic-secret-' + 's' * 32


@pytest.fixture
def service(state, monkeypatch):
    """A Host that is changed through its socket only. A direct call would race with the tick of the server loop."""
    for name in ('BOT_MODEL_API_KEY', 'BOT_MODEL_BASE_URL', 'BOT_MODEL', 'BOT_DEERFLOW_ROOT'):
        monkeypatch.delenv(name, raising=False)
    host = Host(state, pump=Idle)
    with HostServer(str(state / 'control.sock'), Handler) as server:
        server.host = host
        thread = threading.Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        ask(state / 'control.sock', ['register', 'heron', 'chat'])
        yield host
        server.shutdown()
        thread.join()
    host.close()


def replace_bot(service):
    control = service.root / 'control.sock'
    ask(control, ['delete', 'heron'])
    until(lambda: service.store.registration_id('heron') is None and 'heron' not in service.pumps)
    ask(control, ['register', 'heron', 'chat'])


@pytest.fixture
def secret_file(tmp_path):
    path = tmp_path / 'secret'
    path.write_text(SECRET + '\n')
    path.chmod(0o600)
    return path


@pytest.fixture
def adapter(state):
    with webhook.Server(state, 0) as server:
        thread = threading.Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        yield server
        server.shutdown()
        thread.join()


@pytest.fixture
def hook(service, adapter, state, secret_file):
    rule = webhook.bind(state, 'heron', 'chat', str(secret_file))['rule']
    return SimpleNamespace(service=service, adapter=adapter, state=state, rule=rule, secret_file=secret_file,
                           tail=lambda: service.store.catalog()[0]['tail'])


def encoded(event_id='one', text='hello'):
    return json.dumps({'id': event_id, 'text': text}).encode()


def exchange(adapter, path, body, headers):
    connection = http.client.HTTPConnection('127.0.0.1', adapter.server_port, timeout=20)
    try:
        connection.request('POST', path, body, headers)
        response = connection.getresponse()
        return response.status, json.loads(response.read())
    finally:
        connection.close()


def signed(rule, body, secret=SECRET, shift=0):
    timestamp = str(int(time.time()) + shift)
    return {'X-Webhook-Timestamp': timestamp, 'X-Webhook-Signature': webhook.signature(secret, rule, timestamp, body)}


def post(adapter, rule, body, **options):
    return exchange(adapter, f'/webhooks/{rule}', body, signed(rule, body, **options))


def test_the_ack_follows_the_commit_and_a_retry_gets_the_same_number(hook):
    assert post(hook.adapter, hook.rule, encoded()) == (202, {'seq': 1})
    with sqlite3.connect(hook.state / 'control.db') as ledger:
        assert ledger.execute('SELECT seq,source,event_id,text FROM mail').fetchall() == [(1, 'webhook', hook.rule + ':one', 'hello')]
    ledger.close()
    assert post(hook.adapter, hook.rule, encoded('two')) == (202, {'seq': 2})
    assert post(hook.adapter, hook.rule, encoded(), shift=-60) == (202, {'seq': 1})
    status, answer = post(hook.adapter, hook.rule, encoded(text='changed'))
    assert status == 409 and 'another text' in answer['error']
    assert hook.tail() == 2 and hook.service.store.receipt('heron', 1)['text'] == 'hello'


def test_event_ids_belong_to_one_rule_and_one_source(hook):
    other = webhook.bind(hook.state, 'heron', 'chat', str(hook.secret_file))['rule']
    assert post(hook.adapter, hook.rule, encoded())[1] == {'seq': 1}
    assert post(hook.adapter, other, encoded(text='from the other rule')) == (202, {'seq': 2})
    for command in ('send', 'web'):
        ask(hook.state / 'control.sock', [command, 'chat', hook.rule + ':one', 'from ' + command])
    assert post(hook.adapter, hook.rule, encoded())[1] == {'seq': 1}
    assert [turn['source'] for turn in hook.service.store.history('chat')] == ['webhook', 'webhook', 'im', 'web']


def test_concurrent_retries_get_one_number(hook):
    results = []
    threads = [threading.Thread(target=lambda: results.append(post(hook.adapter, hook.rule, encoded()))) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert results == [(202, {'seq': 1})] * 6 and hook.tail() == 1


def test_only_a_fresh_signature_of_this_endpoint_and_body_reaches_the_host(hook, monkeypatch):
    other = webhook.bind(hook.state, 'heron', 'chat', str(hook.secret_file))['rule']
    asked = []
    monkeypatch.setattr(webhook, 'ask', lambda *command, **options: asked.append(command))
    body = encoded()
    valid = signed(hook.rule, body)
    timestamp, offered = valid.values()
    attempts = [
        (hook.rule, body, {}), (hook.rule, body + b' ', valid), (other, body, valid), ('0' * 32, body, signed('0' * 32, body)),
        (hook.rule, body, signed(hook.rule, body, secret='x' * 40)),
        (hook.rule, body, signed(hook.rule, body, shift=-webhook.FRESH_SECONDS - 5)),
        (hook.rule, body, signed(hook.rule, body, shift=webhook.FRESH_SECONDS + 5)),
        (hook.rule, body, {**valid, 'X-Webhook-Timestamp': str(int(timestamp) - 1)}),
        (hook.rule, body, {**valid, 'X-Webhook-Timestamp': 'now'}),
        (hook.rule, body, {**valid, 'X-Webhook-Signature': offered.removeprefix('sha256=')}),
        (hook.rule, body, {**valid, 'X-Webhook-Signature': 'sha256=\xe9'}),
    ]
    answers = [exchange(hook.adapter, f'/webhooks/{rule}', content, headers) for rule, content, headers in attempts]
    assert answers == [(401, {'error': 'not authorized'})] * len(attempts) and not asked
    known = hmac.new(b'k' * 32, b'v1\n' + b'0' * 32 + b'\n1700000000\n{}', hashlib.sha256).hexdigest()
    assert webhook.signature('k' * 32, '0' * 32, '1700000000', b'{}') == 'sha256=' + known


def test_a_replacement_gets_nothing_of_an_old_rule(hook):
    assert post(hook.adapter, hook.rule, encoded())[0] == 202
    captured = encoded('captured'), signed(hook.rule, encoded('captured'))
    ask(hook.state / 'control.sock', ['delete', 'heron'])
    assert post(hook.adapter, hook.rule, encoded('late')) == (410, {'error': 'the Bot was deleted'})
    until(lambda: not hook.service.store.catalog() and 'heron' not in hook.service.pumps)
    ask(hook.state / 'control.sock', ['register', 'heron', 'chat'])
    assert post(hook.adapter, hook.rule, encoded())[0] == 410
    with webhook.Server(hook.state, 0) as restarted:
        thread = threading.Thread(target=restarted.serve_forever, args=(.02,))
        thread.start()
        try:
            assert post(restarted, hook.rule, encoded('late'))[0] == 410
        finally:
            restarted.shutdown()
            thread.join()
    assert webhook.describe(hook.state)[0]['registration'] == 'deleted'
    current = webhook.bind(hook.state, 'heron', 'chat', str(hook.secret_file))['rule']
    assert exchange(hook.adapter, f'/webhooks/{current}', *captured)[0] == 401
    assert hook.tail() == 0
    assert post(hook.adapter, current, encoded()) == (202, {'seq': 1})


def test_a_replacement_between_the_checks_and_the_commit_gets_nothing(hook, monkeypatch):
    pinned = hook.service.store.binding('heron', 'chat')['registration_id']
    monkeypatch.setattr(hook.service, 'require_owner', lambda bot: replace_bot(hook.service))
    with pytest.raises(HostError, match='unknown binding'):
        ask(hook.state / 'control.sock', ['webhook-send', 'heron', 'chat', pinned, 'rule:one', 'hello'])
    assert hook.tail() == 0


def test_without_a_verified_owner_or_a_host_there_is_no_ack(hook):
    hook.service.owners = Mock(check=lambda account: 'the Gateway answered 401')
    assert post(hook.adapter, hook.rule, encoded())[0] == 503
    with pytest.raises(HostError, match='owner not verified'):
        webhook.bind(hook.state, 'heron', 'chat', str(hook.secret_file))
    hook.service.owners = None
    assert hook.tail() == 0 and len(webhook.describe(hook.state)) == 1
    control, hook.adapter.control = hook.adapter.control, hook.state / 'stopped.sock'
    assert post(hook.adapter, hook.rule, encoded()) == (503, {'error': 'try again later'})
    hook.adapter.control = control
    assert post(hook.adapter, hook.rule, encoded()) == (202, {'seq': 1})


@pytest.mark.parametrize('answer', [
    {}, {'bot': 'crane', 'seq': 1}, {'bot': 'heron', 'seq': None}, {'bot': 'heron', 'seq': 0}, {'bot': 'heron', 'seq': True},
    {'bot': 'heron', 'seq': 1.0}, {'seq': 1}, {'bot': 'heron', 'seq': 1, 'conflict': 'used'}, {'bot': 'heron', 'seq': 1, 'extra': None},
    {'seq': 1, 'conflict': 'used'}, {'conflict': None},
])
def test_an_unclear_answer_of_the_host_is_no_ack(hook, monkeypatch, answer):
    monkeypatch.setattr(webhook, 'ask', lambda *command, **options: answer)
    assert post(hook.adapter, hook.rule, encoded())[0] == 503


def test_an_answer_lost_after_the_commit_is_repaired_by_a_retry(hook, monkeypatch):
    def lose(*command, **options):
        ask(*command, **options)
        raise TimeoutError

    monkeypatch.setattr(webhook, 'ask', lose)
    assert post(hook.adapter, hook.rule, encoded())[0] == 503 and hook.tail() == 1
    monkeypatch.setattr(webhook, 'ask', ask)
    assert post(hook.adapter, hook.rule, encoded()) == (202, {'seq': 1})


def test_a_number_survives_a_restart_of_the_host(state):
    first = Host(state, pump=Idle)
    first.execute('register', 'heron', 'chat')
    pinned = first.store.binding('heron', 'chat')['registration_id']
    command = ['webhook-send', 'heron', 'chat', pinned, 'rule:one', 'hello']
    assert first.ingress(command) == {'bot': 'heron', 'seq': 1}
    first.close()
    second = Host(state, pump=Idle)
    try:
        assert second.ingress(command) == {'bot': 'heron', 'seq': 1}
        assert second.ingress([*command[:-1], 'changed']).keys() == {'conflict'}
    finally:
        second.close()


@pytest.mark.parametrize('body', [
    b'{', b'[]', b'[' * 5000, b'\xff\xfe', b'{"id":"one"}', b'{"id":"one","text":"hello","bot":"crane"}', b'{"id":1,"text":"hello"}',
    encoded(''), encoded('two words'), encoded('line\n'), encoded('i' * 129), encoded(text=' \n'), b'{"id":"one","text":["hello"]}',
    b'{"id":"one","text":"\\ud800"}',
])
def test_a_signed_but_malformed_event_is_refused(hook, body):
    assert post(hook.adapter, hook.rule, body)[0] == 400 and hook.tail() == 0


def test_input_is_bounded(hook, monkeypatch):
    path, body = f'/webhooks/{hook.rule}', encoded()
    valid = signed(hook.rule, body)
    assert exchange(hook.adapter, path, None, {'Content-Length': str(webhook.MAX_BODY + 1)})[0] == 413
    for length in ('0', '-1', 'x', '1_0'):
        assert exchange(hook.adapter, path, None, {**valid, 'Content-Length': length})[0] == 411
    assert exchange(hook.adapter, path, iter([body]), valid)[0] == 411
    assert exchange(hook.adapter, '/webhooks/heron', body, valid)[0] == 404
    assert post(hook.adapter, hook.rule, json.dumps({'id': 'one', 'text': '界' * 15_000}, ensure_ascii=False).encode())[0] == 413
    assert hook.tail() == 0
    assert post(hook.adapter, hook.rule, encoded(text='h' * 59_000)) == (202, {'seq': 1})

    monkeypatch.setattr(webhook, 'REQUEST_SECONDS', .3)
    started = time.monotonic()
    with socket.create_connection(('127.0.0.1', hook.adapter.server_port), timeout=4) as client:
        client.sendall(f'POST {path} HTTP/1.0\r\nContent-Length: 50\r\n\r\npartial'.encode())
        assert b' 400 ' in client.makefile('rb').readline()
    assert time.monotonic() - started < 4


def test_connections_beyond_the_limit_are_closed(hook):
    for _ in range(webhook.MAX_REQUESTS):
        assert hook.adapter.places.acquire(blocking=False)
    with socket.create_connection(('127.0.0.1', hook.adapter.server_port), timeout=5) as client:
        assert client.recv(1) == b''
    hook.adapter.places.release(webhook.MAX_REQUESTS)
    assert post(hook.adapter, hook.rule, encoded())[0] == 202


def test_an_unusable_secret_or_rule_fails_closed(hook, tmp_path):
    hook.secret_file.chmod(0o640)
    assert post(hook.adapter, hook.rule, encoded())[0] == 503
    hook.secret_file.chmod(0o600)
    hook.secret_file.write_text('short')
    assert post(hook.adapter, hook.rule, encoded(), secret='short')[0] == 503
    hook.secret_file.unlink()
    assert post(hook.adapter, hook.rule, encoded())[0] == 503
    moved = tmp_path / 'moved'
    moved.write_text(SECRET)
    moved.chmod(0o600)
    hook.secret_file.symlink_to(moved)
    assert post(hook.adapter, hook.rule, encoded())[0] == 503
    hook.secret_file.unlink()
    rotated = 'r' * 40
    moved.write_text(rotated)
    moved.rename(hook.secret_file)
    assert post(hook.adapter, hook.rule, encoded())[0] == 401
    assert hook.tail() == 0
    assert post(hook.adapter, hook.rule, encoded(), secret=rotated)[0] == 202
    (hook.state / f'webhook/{hook.rule}.json').write_text('{}')
    assert post(hook.adapter, hook.rule, encoded(), secret=rotated)[0] == 503
    assert webhook.describe(hook.state) == [{'rule': hook.rule, 'problem': 'ValueError'}]


def test_binding_is_explicit_private_and_never_refreshed(hook, monkeypatch, capsys):
    path = hook.state / f'webhook/{hook.rule}.json'
    before = path.read_bytes()
    assert path.stat().st_mode & 0o777 == 0o600 and path.parent.stat().st_mode & 0o777 == 0o700
    asked = []
    monkeypatch.setattr(webhook, 'ask', lambda control, command, **options: asked.append(command[0]) or ask(control, command, **options))
    assert post(hook.adapter, hook.rule, encoded())[0] == 202
    replace_bot(hook.service)
    assert post(hook.adapter, hook.rule, encoded())[0] == 410
    assert asked == ['webhook-send', 'webhook-send', 'im-registrations'] and path.read_bytes() == before
    webhook.main(['--root', str(hook.state), 'list'])
    assert json.loads(before)['registration_id'] not in capsys.readouterr().out
    webhook.main(['--root', str(hook.state), 'unbind', hook.rule])
    assert post(hook.adapter, hook.rule, encoded())[0] == 401
    for rule in ('../../control', hook.rule):
        with pytest.raises(SystemExit):
            webhook.main(['--root', str(hook.state), 'unbind', rule])


def test_a_secret_in_the_state_directory_is_refused(service, state):
    inside = state / 'secret'
    inside.write_text(SECRET)
    inside.chmod(0o600)
    with pytest.raises(ValueError, match='outside the state directory'):
        webhook.bind(state, 'heron', 'chat', str(inside.resolve()))
    assert not (state / 'webhook').exists()


def test_the_secret_stays_in_the_adapter_and_a_message_grants_nothing(hook, monkeypatch, capsys):
    commands = []
    monkeypatch.setattr(webhook, 'ask', lambda control, command, **options: commands.append(command) or ask(control, command, **options))
    assert post(hook.adapter, hook.rule, encoded('private-id', 'private-text'))[0] == 202
    assert post(hook.adapter, hook.rule, encoded(), secret='x' * 40)[0] == 401
    output = ''.join(capsys.readouterr())
    assert f'rule {hook.rule}: 202' in output and 'unverified request: 401' in output
    for private in (SECRET, 'private-id', 'private-text', 'sha256='):
        assert private not in output
    assert SECRET not in json.dumps(commands) and str(hook.secret_file) not in json.dumps(commands)
    for path in hook.state.rglob('*'):
        assert not path.is_file() or SECRET.encode() not in path.read_bytes(), path
    for table in ('grants', 'intents', 'owners', 'alarms', 'crons', 'waits'):
        assert hook.service.store.db.execute(f'SELECT count(*) FROM {table}').fetchone()[0] == 0


def wait_for(hook, name='deploy', *seconds, rule=None):
    return ask(hook.state / 'control.sock', ['wait', 'heron', name, rule or hook.rule, 'continue', *seconds])


def endings(hook):
    return [turn['text'] for turn in hook.service.store.history('chat') if turn['source'] == 'wait']


def test_a_signed_event_ends_a_wait_once(hook):
    waiting = wait_for(hook)
    assert waiting['webhook'] == hook.rule and wait_for(hook) == waiting
    assert post(hook.adapter, hook.rule, encoded(), secret='x' * 40)[0] == 401 and endings(hook) == []
    results = []
    threads = [threading.Thread(target=lambda: results.append(post(hook.adapter, hook.rule, encoded()))) for request in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert results == [(202, {'seq': 1})] * 6
    assert post(hook.adapter, hook.rule, encoded('two')) == (202, {'seq': 3})
    assert endings(hook) == ['{"wait": "deploy", "match_confirmed": true, "event_seq": 1}\ncontinue']
    assert hook.service.store.waits('heron') == []
    with pytest.raises(HostError, match='already ended with message 2'):
        wait_for(hook)


def test_the_host_fires_a_wait_deadline_on_its_own(hook):
    assert wait_for(hook, 'deploy', '1')['deadline'].endswith('Z')
    until(lambda: hook.tail() == 1)
    assert endings(hook) == ['{"wait": "deploy", "match_confirmed": false}\ncontinue']
    assert post(hook.adapter, hook.rule, encoded()) == (202, {'seq': 2}) and len(endings(hook)) == 1


def test_a_wait_needs_a_rule_of_the_same_live_registration(hook):
    ask(hook.state / 'control.sock', ['register', 'crane', 'other'])
    foreign = webhook.bind(hook.state, 'crane', 'other', str(hook.secret_file))['rule']
    for rule, reason in ((foreign, 'no such webhook rule'), ('0' * 32, 'no such webhook rule'), ('../../control', 'hexadecimal')):
        with pytest.raises(HostError, match=reason):
            wait_for(hook, rule=rule)
    wait_for(hook)
    replace_bot(hook.service)
    with pytest.raises(HostError, match='unknown binding'):
        wait_for(hook)
    current = webhook.bind(hook.state, 'heron', 'chat', str(hook.secret_file))['rule']
    wait_for(hook, rule=current)
    assert post(hook.adapter, hook.rule, encoded())[0] == 410 and post(hook.adapter, foreign, encoded())[0] == 202
    assert [wait['webhook'] for wait in hook.service.store.waits('heron')] == [current] and endings(hook) == []
    assert post(hook.adapter, current, encoded()) == (202, {'seq': 1}) and len(endings(hook)) == 1


def test_an_event_without_a_verified_owner_ends_no_wait(hook):
    wait_for(hook)
    hook.service.owners = Mock(check=lambda account: 'the Gateway answered 401')
    assert post(hook.adapter, hook.rule, encoded())[0] == 503
    hook.service.owners = None
    assert hook.tail() == 0 and len(hook.service.store.waits('heron')) == 1
    assert post(hook.adapter, hook.rule, encoded()) == (202, {'seq': 1}) and len(endings(hook)) == 1


ITEM = 'c' * 32


def worker_rule(hook, item=ITEM, bot='heron', route='chat', secret_file=None):
    return webhook.bind(hook.state, bot, route, str(secret_file or hook.secret_file), item)['rule']


def report(outcome='completed', text='built', item=ITEM, **extra):
    return json.dumps({'item': item, 'outcome': outcome, 'text': text, **extra}).encode()


def test_a_worker_reports_the_end_of_its_item_once(hook, tmp_path):
    other = 'o' * 40
    (tmp_path / 'other').write_text(other)
    (tmp_path / 'other').chmod(0o600)
    rule, second = worker_rule(hook), worker_rule(hook, secret_file=tmp_path / 'other')
    assert post(hook.adapter, hook.rule, encoded()) == (202, {'seq': 1})
    assert post(hook.adapter, rule, report()) == (202, {'seq': 2})
    assert post(hook.adapter, rule, report(), shift=-60) == post(hook.adapter, second, report(), secret=other) == (202, {'seq': 2})
    for sender, secret in ((rule, SECRET), (second, other)):
        for changed in (report('failed'), report(text='built twice')):
            assert post(hook.adapter, sender, changed, secret=secret) == (409, {'error': 'this Item already has another receipt'})
    receipt = hook.service.store.receipt('heron', 2)
    assert (receipt['source'], receipt['event_id']) == ('worker', ITEM) and hook.tail() == 2
    assert json.loads(receipt['text']) == {'worker_receipt': {'item': ITEM, 'outcome': 'completed', 'text': 'built'}}


def test_a_rule_takes_either_events_or_the_receipt_of_one_item(hook):
    rule = worker_rule(hook)
    assert post(hook.adapter, rule, encoded())[0] == 400 and post(hook.adapter, hook.rule, report())[0] == 400
    assert post(hook.adapter, rule, report(item='d' * 32)) == (400, {'error': 'this rule belongs to another Item'})
    with pytest.raises(HostError, match='no such webhook rule'):
        wait_for(hook, rule=rule)
    wait_for(hook)
    namesake = worker_rule(hook, hook.rule)
    assert hook.tail() == 0 and post(hook.adapter, namesake, report(item=hook.rule)) == (202, {'seq': 1})
    assert endings(hook) == [] and len(hook.service.store.waits('heron')) == 1
    for item in ('heron', ITEM.upper(), ''):
        with pytest.raises(ValueError, match='Item id'):
            worker_rule(hook, item)
    webhook.main(['--root', str(hook.state), 'bind', 'heron', 'chat', '--secret-file', str(hook.secret_file), '--item', 'd' * 32])
    assert sorted(listed.get('item', '') for listed in webhook.describe(hook.state)) == sorted(['', ITEM, 'd' * 32, hook.rule])


@pytest.mark.parametrize('body', [
    b'[]', b'[["item","x"],["outcome","completed"],["text","built"]]', b'[' * 5000, b'{"outcome":"completed","text":"built"}', report(bot='crane'),
    report(revision=1), report(outcome=True), report(outcome=1), report(outcome=None), report(text=True), report(text=['built']), report(item=True),
    report()[:-1] + b',"outcome":"failed"}',
])
def test_a_malformed_receipt_does_not_reach_the_host(hook, monkeypatch, body):
    rule = worker_rule(hook)
    monkeypatch.setattr(webhook, 'ask', Mock(side_effect=AssertionError))
    assert post(hook.adapter, rule, body) == (400, {'error': 'expected a JSON object with an item, an outcome and a text'})


def test_the_host_refuses_bad_values_of_a_receipt_and_takes_the_longest_text(hook):
    rule = worker_rule(hook)
    for body in (report('done'), report(text=' '), report(text='nul\0'), report(text='\ud800'), report(text='x' * 4001)):
        status, answer = post(hook.adapter, rule, body)
        assert status == 400 and re.match('outcome|text', answer['error'])
    assert hook.tail() == 0
    assert post(hook.adapter, rule, report(text='😀' * 4000)) == (202, {'seq': 1})


def test_a_receipt_reaches_only_the_bot_of_its_rule(hook):
    ask(hook.state / 'control.sock', ['register', 'crane', 'other'])
    rule, foreign = worker_rule(hook), worker_rule(hook, bot='crane', route='other')
    body = report()
    assert exchange(hook.adapter, f'/webhooks/{foreign}', body, signed(rule, body))[0] == 401
    replace_bot(hook.service)
    assert post(hook.adapter, rule, body) == (410, {'error': 'the Bot was deleted'})
    tails = {row['bot']: row['tail'] for row in hook.service.store.catalog()}
    assert tails == {'heron': 0, 'crane': 0}
    assert post(hook.adapter, foreign, body) == post(hook.adapter, worker_rule(hook), report('failed')) == (202, {'seq': 1})


def test_a_replacement_between_the_checks_and_the_commit_gets_no_receipt(hook, monkeypatch):
    pinned = hook.service.store.registration_id('heron')
    monkeypatch.setattr(hook.service, 'require_owner', lambda bot: replace_bot(hook.service))
    with pytest.raises(HostError, match='unknown binding'):
        ask(hook.state / 'control.sock', ['worker-receipt', 'heron', 'chat', pinned, ITEM, 'completed', 'built'])
    assert hook.tail() == 0


def test_a_receipt_leaves_no_secret_and_grants_nothing(hook, capsys):
    rule = worker_rule(hook)
    hook.service.owners = Mock(check=lambda account: 'the Gateway answered 401')
    assert post(hook.adapter, rule, report())[0] == 503 and hook.tail() == 0
    hook.service.owners = None
    assert post(hook.adapter, rule, report(text='private-text'))[0] == 202
    output = ''.join(capsys.readouterr())
    assert f'rule {rule}: 202' in output
    for private in (SECRET, 'private-text', 'sha256=', ITEM):
        assert private not in output
    for path in hook.state.rglob('*'):
        assert not path.is_file() or SECRET.encode() not in path.read_bytes(), path
    for table in ('grants', 'intents', 'owners', 'alarms', 'crons', 'waits'):
        assert hook.service.store.db.execute(f'SELECT count(*) FROM {table}').fetchone()[0] == 0


def test_a_receipt_that_a_killed_host_accepted_is_delivered_once(state, adapter, secret_file):
    """The first Host never delivers, so SIGKILL surely falls between the 202 and the delivery."""
    program = '''
import sys
from pathlib import Path
sys.path.append('tests')
from bot_host.edge.host import Handler, Host, Server
from test_im_host import Idle
root = Path(sys.argv[1])
with Server(str(root / 'control.sock'), Handler) as server:
    server.host = Host(root, pump=Idle)
    print('ready', flush=True)
    server.serve_forever(.02)
'''
    environment = {name: value for name, value in os.environ.items() if not name.startswith('BOT_')}
    with subprocess.Popen([sys.executable, '-c', program, state], cwd=ROOT, env=environment,
                          stdout=subprocess.PIPE, text=True) as first:
        try:
            assert first.stdout.readline() == 'ready\n'
            ask(state / 'control.sock', ['register', 'heron', 'chat'])
            rule = webhook.bind(state, 'heron', 'chat', str(secret_file), ITEM)['rule']
            assert post(adapter, rule, report()) == (202, {'seq': 1})
        finally:
            first.kill()
        assert first.wait(10) == -signal.SIGKILL
    assert post(adapter, rule, report())[0] == 503
    pinned = webhook.load(state / 'webhook', rule)['registration_id']
    for boots in (1, 0):
        later = Host(state, FakeUnit, idle=0, pump=Answers)
        try:
            until(lambda later=later: later.store.catalog()[0]['ack'] == 1)
            assert later.ingress(['worker-receipt', 'heron', 'chat', pinned, ITEM, 'completed', 'built']) == {'bot': 'heron', 'seq': 1}
            assert later.ingress(['worker-receipt', 'heron', 'chat', pinned, ITEM, 'failed', 'built']).keys() == {'conflict'}
            assert later.ingress(['worker-receipt', 'heron', 'chat', pinned, 'd' * 32, 'done', 'built']).keys() == {'invalid'}
            later.tick()
            receipt = later.store.receipt('heron', 1)
            assert (receipt['run_id'], receipt['attempt'], receipt['reply']) == ('run-heron-1', 1, 'ok')
            assert later.store.catalog()[0]['tail'] == 1 and later.pumps['heron'].runtime.boots == boots
        finally:
            later.close()


def test_the_example_sender_works_and_the_program_listens_on_loopback_only(hook, tmp_path):
    program = ROOT / 'webhook.py'
    example, = re.findall(r'^```python\n(.*?)^```', program.with_name('WEBHOOK.md').read_text(), re.MULTILINE | re.DOTALL)
    sender = tmp_path / 'send.py'
    sender.write_text(example)
    serving = subprocess.Popen([sys.executable, program, '--root', hook.state, 'serve', '--port', '0'], stdout=subprocess.PIPE, text=True)
    try:
        port = re.fullmatch(r'webhook: listening on http://127\.0\.0\.1:(\d+)\n', serving.stdout.readline())[1]
        command = [sys.executable, '-I', sender, port, hook.rule, hook.secret_file, 'build-1']
        for _ in range(2):
            done = subprocess.run(command, input='Build failed', capture_output=True, text=True, timeout=30, check=True)
            assert done.stdout == '202 {"seq": 1}\n'
    finally:
        serving.terminate()
        assert serving.wait(10) == 0
        serving.stdout.close()
    assert hook.adapter.server_address[0] == '127.0.0.1' and hook.service.store.receipt('heron', 1)['text'] == 'Build failed'
    with pytest.raises(SystemExit):
        webhook.main(['--root', str(hook.state), 'serve', '--host', '0.0.0.0'])


@pytest.mark.parametrize('answer', [{}, {'registration_id': None}, {'registration_id': ''}, {'registration_id': 5}])
def test_a_rule_needs_a_registration_in_the_answer_of_the_host(monkeypatch, tmp_path, secret_file, answer):
    monkeypatch.setattr(webhook, 'ask', lambda *command, **options: answer)
    with pytest.raises(ValueError, match='no registration ID'):
        webhook.bind(tmp_path / 'root', 'heron', 'chat', str(secret_file))
    assert not (tmp_path / 'root').exists()


def test_a_rule_cannot_be_bound_to_an_external_conversation(service, state, secret_file):
    service.execute('external', 'heron', 'group')
    with pytest.raises(ValueError, match='takes no webhook'):
        webhook.bind(state, 'heron', 'group', str(secret_file))
    assert not (state / 'webhook').exists()
