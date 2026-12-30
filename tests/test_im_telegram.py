"""Offline tests of the Telegram adapter against a loopback stand-in for the Bot API."""
import http.server
import json
import logging
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time

import httpx
import pytest
from test_im_core import HostStandIn, bot_host, ledger, state

from bot_host.im import im_bridge, im_telegram
from bot_host.im.im_core import Full, quiet
from drills.fixtures import until

SHARED = HostStandIn, bot_host, ledger, state
SECRET = 'AAF' + 'k' * 32
TOKEN = '10001:' + SECRET


class BotApi(http.server.ThreadingHTTPServer):
    """Keeps an update until a poll confirms it with a higher offset, as Telegram does."""
    daemon_threads = True

    def __init__(self):
        super().__init__(('127.0.0.1', 0), BotApiRequest)
        self.updates, self.sent, self.polls, self.script, self.paths = [], [], [], [], []
        self.release = threading.Event()
        threading.Thread(target=self.serve_forever, args=(.02,), daemon=True).start()

    @property
    def url(self):
        return f'http://127.0.0.1:{self.server_port}'

    def put(self, number, text='hello', **changes):
        message = {'message_id': number, 'date': int(time.time()) + 1, 'text': text,
                   'from': {'id': 42, 'is_bot': False, 'first_name': 'Private Name'}, 'chat': {'id': 42, 'type': 'private'}}
        message.update(changes)
        self.updates.append({'update_id': 500 + number, 'message': {key: value for key, value in message.items() if value is not None}})


class BotApiRequest(http.server.BaseHTTPRequestHandler):
    def log_message(self, *details):
        pass

    def answer(self, status, body):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        api = self.server
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        api.paths.append(self.path)
        if self.path.endswith('/getUpdates'):
            api.polls.append(body)
            api.updates = [update for update in api.updates if update['update_id'] >= body.get('offset', 0)]
            if not api.updates:
                time.sleep(.05)
            return self.answer(200, {'ok': True, 'result': api.updates})
        api.sent.append(body)
        outcome = api.script.pop(0) if api.script else (200, {'ok': True, 'result': {'message_id': 1}})
        if outcome == 'hold':
            api.release.wait(20)
            return None
        if outcome == 'cut':
            self.close_connection = True
            return None
        return self.answer(*outcome)


@pytest.fixture
def api():
    with BotApi() as server:
        yield server
        server.release.set()
        server.shutdown()


@pytest.fixture
def telegram(api, ledger):
    adapter = im_telegram.Telegram(ledger, TOKEN, api.url)
    ledger.bind('telegram', '10001', '42', 'heron', 'chat', 'reg-1')
    yield adapter
    adapter.close()


def stored(ledger):
    return [(row['event_id'], row['text']) for row in ledger.rows('SELECT * FROM events ORDER BY id')]


def test_an_update_is_confirmed_only_after_its_commit(api, telegram, ledger):
    api.put(1)
    api.put(2, 'second')
    ledger.db.execute("""CREATE TRIGGER full BEFORE INSERT ON events WHEN NEW.text='second'
                         BEGIN SELECT RAISE(ABORT, 'disk'); END""")
    with pytest.raises(sqlite3.Error):
        telegram.take(telegram.poll())
    ledger.db.execute('DROP TRIGGER full')
    assert telegram.offset == 502 and 'offset' not in api.polls[0]
    telegram.take(telegram.poll())
    assert api.polls[1]['offset'] == 502 and api.polls[1]['allowed_updates'] == ['message']
    telegram.poll()
    assert not api.updates
    assert stored(ledger) == [('telegram:10001:42:1', 'hello'), ('telegram:10001:42:2', 'second')]


def test_a_full_queue_holds_the_offset_until_a_place_is_free(api, telegram, ledger, monkeypatch):
    monkeypatch.setattr('bot_host.im.im_core.MAX_WAITING', 1)
    ledger.bind('telegram', '10001', '43', 'crane', 'other', 'reg-2')
    api.put(1)
    api.put(2, 'second')
    api.put(3, 'other sender', **{'from': {'id': 43, 'is_bot': False}, 'chat': {'id': 43, 'type': 'private'}})
    for turn in range(2):
        with pytest.raises(Full):
            telegram.take(telegram.poll())
        assert telegram.offset == 502 and stored(ledger) == [('telegram:10001:42:1', 'hello')]
    assert [update['update_id'] for update in api.updates] == [502, 503]
    ledger.db.execute("UPDATE events SET state='delivered'")
    telegram.take(telegram.poll())
    assert telegram.offset == 504 and [text for event_id, text in stored(ledger)] == ['hello', 'second', 'other sender']


def test_the_listener_survives_a_full_queue(api, telegram, ledger, monkeypatch):
    monkeypatch.setattr('bot_host.im.im_core.MAX_WAITING', 1)
    monkeypatch.setattr(im_telegram, 'FULL_SECONDS', .02)
    stop = threading.Event()
    api.put(1)
    api.put(2, 'second')
    listener = threading.Thread(target=telegram.listen, args=(stop,))
    listener.start()
    try:
        until(lambda: 'held back' in (telegram.state or ''))
        assert len(stored(ledger)) == 1 and 'held back' in ledger.status()['listeners'][0]['detail']
        with ledger.transaction() as db:
            db.execute("UPDATE events SET state='delivered'")
        until(lambda: len(stored(ledger)) == 2 and telegram.state == 'connected')
    finally:
        stop.set()
        listener.join()


def test_a_message_of_the_second_of_a_rebinding_is_refused(api, telegram, ledger):
    second = int(time.time())
    ledger.unbind(1)
    number = ledger.bind('telegram', '10001', '42', 'crane', 'other', 'reg-2')
    ledger.db.execute('UPDATE bindings SET bound_at=? WHERE id=?', (second + .5, number))
    api.put(1, 'for the old Bot', date=second)
    api.put(2, 'for the new Bot', date=second + 1)
    telegram.take(telegram.poll())
    assert telegram.offset == 503 and stored(ledger) == [('telegram:10001:42:2', 'for the new Bot')]


def test_a_restart_recognises_an_unconfirmed_update(api, telegram, ledger):
    api.put(1)
    telegram.take(telegram.poll())
    restarted = im_telegram.Telegram(ledger, TOKEN, api.url)
    restarted.take(restarted.poll())
    restarted.close()
    assert len(stored(ledger)) == 1


@pytest.mark.parametrize('changes', [
    {'chat': {'id': -5, 'type': 'group'}},
    {'chat': {'id': 43, 'type': 'private'}},
    {'from': {'id': 43, 'is_bot': False}, 'chat': {'id': 43, 'type': 'private'}},
    {'from': {'id': 42, 'is_bot': True}},
    {'from': None},
    {'from': {'id': '42', 'is_bot': False}},
    {'sender_chat': {'id': 42}},
    {'via_bot': {'id': 7}},
    {'text': None, 'photo': []},
    {'date': 1000},
    {'chat': None},
])
def test_other_updates_are_confirmed_without_a_message(api, telegram, ledger, changes, capsys):
    api.put(1, **changes)
    api.updates.append({'update_id': 502, 'edited_message': {}})
    telegram.take(telegram.poll())
    assert telegram.offset == 503 and stored(ledger) == []
    output = capsys.readouterr().out
    assert 'hello' not in output and 'Private Name' not in output


@pytest.mark.parametrize(('answer', 'status', 'wait'), [
    ((200, {'ok': True, 'result': {}}), 'sent', 0),
    ((429, {'ok': False, 'error_code': 429, 'parameters': {'retry_after': 17}}), 'later', 17),
    ((401, {'ok': False, 'error_code': 401}), 'later', 60),
    ((403, {'ok': False, 'error_code': 403, 'description': 'blocked'}), 'refused', 0),
    ((500, {'ok': False, 'error_code': 500}), 'unknown', 0),
    ((502, b'<html>'), 'unknown', 0),
    ((403, b'<html>a proxy</html>'), 'unknown', 0),
    ((302, {}), 'unknown', 0),
    ((200, []), 'unknown', 0),
    ('cut', 'unknown', 0),
])
def test_each_answer_has_one_meaning(api, telegram, answer, status, wait):
    api.script = [answer]
    outcome = telegram.send('42', 'reply', 'key')
    assert (outcome.status, outcome.wait) == (status, wait)
    assert api.sent == [{'chat_id': 42, 'text': 'reply', 'link_preview_options': {'is_disabled': True}}]


def test_a_slow_answer_is_unknown_and_a_closed_port_is_not_sent(api, telegram, ledger):
    api.script = ['hold']
    telegram.client.timeout = httpx.Timeout(.2)
    assert telegram.send('42', 'reply', 'key').status == 'unknown'
    api.release.set()
    offline = im_telegram.Telegram(ledger, TOKEN, 'http://127.0.0.1:1')
    assert offline.send('42', 'reply', 'key').status == 'later'
    offline.close()


def test_the_listener_reports_a_conflict_and_never_logs_the_token(api, telegram, ledger, state, monkeypatch, capsys, caplog):
    caplog.set_level(logging.DEBUG)
    quiet()
    refusals = [im_telegram.Refused(409, 0), httpx.ConnectError(f'{api.url}/bot{TOKEN}/getUpdates')]
    poll = telegram.poll

    def scripted():
        if refusals:
            raise refusals.pop(0)
        return poll()

    monkeypatch.setattr(telegram, 'poll', scripted)
    stop = threading.Event()
    waits = []
    monkeypatch.setattr(stop, 'wait', lambda seconds: waits.append(seconds))
    api.put(1)
    listener = threading.Thread(target=telegram.listen, args=(stop,))
    listener.start()
    until(lambda: stored(ledger))
    until(lambda: telegram.state == 'connected')
    stop.set()
    listener.join()
    output = capsys.readouterr().out + caplog.text
    assert waits == [2, 4] and 'another poller or a webhook' in output and 'ConnectError' in output
    assert api.paths and all(TOKEN in path for path in api.paths)
    assert SECRET not in output
    assert not [path for path in state.rglob('*') if path.is_file() and SECRET.encode() in path.read_bytes()]


PROGRAM = '''
import sys
from bot_host.im import im_bridge, im_telegram
create = im_telegram.Telegram.__init__
im_telegram.Telegram.__init__ = lambda self, ledger, token: create(self, ledger, token, sys.argv[1])
im_bridge.main(sys.argv[2:])
'''


def test_a_killed_bridge_neither_loses_a_message_nor_repeats_a_reply(api, state, bot_host, tmp_path):
    token = tmp_path / 'token'
    token.write_text(TOKEN)
    token.chmod(0o600)
    config = tmp_path / 'im.json'
    config.write_text(json.dumps({'telegram': {'token_file': str(token)}}))
    base = [sys.executable, '-c', PROGRAM, api.url, '--root', str(state), '--config', str(config)]

    def run(*command):
        done = subprocess.run([*base, *command], check=True, capture_output=True, text=True, timeout=30)
        assert SECRET not in done.stdout + done.stderr
        return json.loads(done.stdout)

    def serve():
        with (state / 'bridge.log').open('a') as log:
            return subprocess.Popen([*base, 'serve'], stdout=log, stderr=log)

    assert run('bind', 'telegram', '42', 'heron', 'chat')['registration_id'] == 'reg-1'
    api.script = ['hold']
    api.put(1, 'first')
    bridge = serve()
    try:
        until(lambda: api.sent)
        second = subprocess.run([*base, 'serve'], check=False, capture_output=True, text=True, timeout=30)
        assert second.returncode == 1 and 'another bridge' in second.stderr
        os.kill(bridge.pid, signal.SIGKILL)
        bridge.wait()
        api.release.set()
        api.put(2, 'second')
        bridge = serve()
        until(lambda: len(api.sent) == 2)
        assert [message['text'] for message in api.sent] == ['FIRST', 'SECOND']
        assert bot_host.mail == [('telegram:10001:42:1', 'first'), ('telegram:10001:42:2', 'second')]
        until(lambda: not run('status')['bindings'][0]['waiting'])
        attention, = run('status')['attention']
        assert attention['state'] == 'unknown'
        run('settle', str(attention['id']), 'retry')
        until(lambda: len(api.sent) == 3)
        assert api.sent[2]['text'] == 'FIRST'
        bridge.send_signal(signal.SIGTERM)
        assert bridge.wait(20) == 0
    finally:
        bridge.kill()
        bridge.wait()
    assert run('status')['listeners'][0]['detail'] == 'stopped'
    assert not [path for path in state.rglob('*') if path.is_file() and SECRET.encode() in path.read_bytes()]


def test_bad_settings_stop_the_bridge(tmp_path, ledger):
    with pytest.raises(ValueError, match='no bot token'):
        im_telegram.Telegram(ledger, 'wrong')
    config = tmp_path / 'im.json'
    for value in ({}, [], {'slack': {}}, {'telegram': {}}, {'telegram': {'token': TOKEN, 'token_file': '/x'}},
                  {'feishu': {'app_id': 'cli_test', 'secret_file': '/x', 'domain': 'https://example.com'}}):
        config.write_text(json.dumps(value))
        with pytest.raises(ValueError):
            im_bridge.settings(config)
