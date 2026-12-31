import json
import sqlite3
import subprocess
import sys
import tempfile
import threading
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import create_engine, event
from test_webhook import SECRET, report
from test_webhook import post as deliver

from bot_host import webhook
from bot_host.edge import host
from bot_host.units import model_proxy
from bot_host.units.runtime import ROOT, ProcessRuntime, checked
from drills.fixtures import until
from unit import items

STATES = tuple(items.TRANSITIONS)
EDGES = {
    ('planned', 'in_progress'), ('planned', 'waiting'), ('planned', 'needs_you'), ('planned', 'canceled'),
    ('in_progress', 'waiting'), ('in_progress', 'needs_you'), ('in_progress', 'done'), ('in_progress', 'canceled'),
    ('waiting', 'in_progress'), ('waiting', 'needs_you'), ('waiting', 'canceled'),
    ('needs_you', 'in_progress'), ('needs_you', 'waiting'), ('needs_you', 'canceled'),
}
PATHS = {'planned': (), 'in_progress': ('in_progress',), 'waiting': ('waiting',), 'needs_you': ('needs_you',),
         'done': ('in_progress', 'done'), 'canceled': ('canceled',)}


class Store:
    """The Items of one database file, through an engine that is set up like the application engine of a unit."""

    def __init__(self, path, journal='WAL', synchronous='FULL'):
        self.path, self.keys = path, iter(range(10_000))
        self.engine = create_engine(f'sqlite:///{path}')

        @event.listens_for(self.engine, 'connect')
        def configure(connection, _record):
            connection.execute(f'PRAGMA journal_mode={journal}')
            connection.execute(f'PRAGMA synchronous={synchronous}')

    def apply(self, **request):
        with self.engine.begin() as connection:
            return items.apply(connection, {'key': f'auto-{next(self.keys)}', **request})

    @staticmethod
    def request(item, state):
        return {'action': 'move', 'id': item['id'], 'revision': item['revision'], 'state': state}

    def create(self, title='Ship it', **fields):
        return self.apply(action='create', title=title, **fields)

    def move(self, item, state, **fields):
        if state == 'needs_you':
            fields = {'prompt': 'Ship now?', **fields}
        return self.apply(**{**self.request(item, state), **fields})

    def list(self):
        with self.engine.connect() as connection:
            return items.listing(connection)

    def refused(self, status, message, call, *arguments, **fields):
        before = self.dump()
        with pytest.raises(items.Refused, match=message) as refusal:
            call(*arguments, **fields)
        assert refusal.value.status == status and self.dump() == before

    def dump(self):
        with closing(sqlite3.connect(self.path)) as connection:
            return list(connection.iterdump())


@pytest.fixture
def store(tmp_path):
    result = Store(tmp_path / 'deerflow.db')
    yield result
    result.engine.dispose()


@pytest.mark.parametrize('source', STATES)
def test_only_the_listed_transitions_change_an_item(store, source):
    for target in STATES:
        item = store.create()
        for state in PATHS[source]:
            item = store.move(item, state)
        if (source, target) in EDGES:
            moved = store.move(item, target)
            assert moved == {**item, 'state': target, 'revision': item['revision'] + 1, 'updated_at': moved['updated_at'],
                             'prompt': 'Ship now?' if target == 'needs_you' else None}
            item = moved
        else:
            store.refused(409, f'from {source} to {target}', store.move, item, target)
        assert item in store.list()
        if item['state'] not in items.CLOSED:
            store.move(item, 'canceled')


def test_a_repeated_request_returns_its_first_result(store):
    created = store.create(key='create-1')
    asked = store.move(created, 'needs_you', key='ask-1')
    closed = store.move(asked, 'canceled')
    before = store.dump()
    store.engine.dispose()
    later = Store(store.path)
    try:
        assert later.create(key='create-1') == created
        assert later.move(created, 'needs_you', key='ask-1') == asked
        assert later.list() == [closed] and later.dump() == before
        later.refused(409, 'another request', later.create, 'Other', key='create-1')
        later.refused(409, 'another request', later.move, created, 'needs_you', prompt='Other?', key='ask-1')
        later.refused(409, 'stale revision: the Item is at 3', later.move, created, 'needs_you')
    finally:
        later.engine.dispose()


def test_a_refused_request_does_not_use_up_its_key(store):
    item = store.create()
    store.refused(409, 'from planned to done', store.move, item, 'done', key='finish')
    assert store.move(store.move(item, 'in_progress'), 'done', key='finish')['state'] == 'done'


def test_prompts_are_bounded_in_length_and_number(store):
    item = store.create()
    longest = '问' * items.MAX_PROMPT
    for prompt in (None, '', ' \n', 7, longest + '问', 'nul\0', '\ud800'):
        store.refused(422, 'prompt', store.move, item, 'needs_you', prompt=prompt)
    store.refused(422, 'only needs_you', store.move, item, 'waiting', prompt='Why?')
    asked = [store.move(item, 'needs_you', prompt=longest)]
    asked += [store.move(store.create(), 'needs_you') for _ in range(items.MAX_PROMPTS - 1)]
    assert asked[0]['prompt'] == longest
    waiting = store.create()
    store.refused(409, 'already wait', store.move, waiting, 'needs_you')
    assert store.move(asked[0], 'in_progress')['prompt'] is None
    assert store.move(waiting, 'needs_you')['state'] == 'needs_you'


def test_closing_an_item_during_listing_never_lists_it_twice(store, monkeypatch):
    planned = store.create()
    closed = []
    with store.engine.connect() as reader:
        execute = reader.exec_driver_sql

        def close_after_read(statement):
            result = execute(statement)
            if 'FROM bot_unit_items' in statement and not closed:
                closed.append(store.move(planned, 'canceled'))
            return result

        monkeypatch.setattr(reader, 'exec_driver_sql', close_after_read)
        assert items.listing(reader) == [planned]
    assert closed and store.list() == closed


def test_titles_open_items_and_the_listing_are_bounded(store, monkeypatch):
    monkeypatch.setattr(items, 'MAX_OPEN', 2)
    monkeypatch.setattr(items, 'RECENT_CLOSED', 1)
    for title in ('', 'x' * (items.MAX_TITLE + 1), None):
        store.refused(422, 'title', store.create, title)
    first, second = store.create('x' * items.MAX_TITLE), store.create()
    store.refused(409, 'already has 2 open', store.create)
    store.move(first, 'canceled')
    third = store.create()
    last = store.move(second, 'canceled')
    assert store.list() == [third, last]


@pytest.mark.parametrize(('fields', 'status'), [
    ({'key': ''}, 422), ({'key': 'a b'}, 422), ({'key': 'x' * 129}, 422), ({'key': None}, 422), ({'action': 'delete'}, 422),
    ({'action': []}, 422), ({'extra': 1}, 422), ({'state': 'paused'}, 422), ({'state': []}, 422), ({'revision': True}, 422),
    ({'revision': '1'}, 422), ({'id': 5}, 422), ({'id': '\ud800'}, 422), ({'id': '0' * 32}, 404), ({'revision': 2}, 409),
])
def test_malformed_requests_change_nothing(store, fields, status):
    item = store.create()
    store.refused(status, None, store.apply, **{**store.request(item, 'in_progress'), **fields})


@pytest.mark.parametrize('levels', [{'synchronous': 'NORMAL'}, {'journal': 'DELETE'}])
def test_a_weaker_connection_writes_nothing(tmp_path, levels):
    weak = Store(tmp_path / 'weak.db', **levels)
    try:
        weak.refused(503, 'WAL and synchronous FULL', weak.create)
        assert weak.list() == []
    finally:
        weak.engine.dispose()


@pytest.mark.parametrize(('keys', 'winners'), [(['same'] * 4, 4), (['one', 'two', 'three', 'four'], 1)])
def test_concurrent_requests_have_one_effect(store, keys, winners):
    item, results = store.create(), []
    ready = threading.Barrier(len(keys))

    def send(key):
        ready.wait(30)
        try:
            results.append(store.move(item, 'in_progress', key=key))
        except items.Refused as refusal:
            results.append(refusal.status)

    workers = [threading.Thread(target=send, args=(key,)) for key in keys]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(30)
    current, = store.list()
    assert (current['state'], current['revision']) == ('in_progress', 2)
    assert results.count(current) == winners and results.count(409) == len(keys) - winners


def boot(unit):
    unit.provision()
    unit.attach_volume()
    unit.resume()


def post(unit, headers=None, **change):
    return unit.client.post('/api/bot-unit/items', headers=headers or unit.headers, json=change)


def test_real_units_keep_their_own_items_after_a_killed_gateway(tmp_path, monkeypatch):
    monkeypatch.setattr(model_proxy, 'shared', lambda: None)
    heron, crane = units = [ProcessRuntime(tmp_path / name) for name in ('heron', 'crane')]
    listed = []
    try:
        for unit in units:
            boot(unit)
        for unit in units:
            created = checked(post(unit, key='create-1', action='create', title=unit.root.name))
            asked = checked(post(unit, key='ask-1', action='move', id=created['id'], revision=1, state='needs_you', prompt='继续吗?'))
            listed.append([asked])
        assert listed[0][0]['id'] != listed[1][0]['id']
        request = {'key': 'foreign', 'action': 'move', 'id': listed[1][0]['id'], 'revision': 2, 'state': 'canceled'}
        assert post(heron, **request).status_code == 404
        without_boot = {name: value for name, value in heron.headers.items() if name != 'x-boot'}
        for headers in (without_boot, {**heron.headers, 'x-boot': crane.headers['x-boot']}):
            assert post(heron, headers, **request).status_code == 403
            assert heron.client.get('/api/bot-unit/items', headers=headers).status_code == 403
        with httpx.Client(base_url=heron.url, trust_env=False) as stranger:
            assert stranger.get('/api/bot-unit/items', headers=heron.headers).status_code == 401
        assert set(heron.sqlite) == {'application', 'checkpointer', 'store', 'sync-0'}
        former = heron.headers['x-boot']
        heron.kill()
        heron.pause()
        boot(heron)
        assert post(heron, {**heron.headers, 'x-boot': former}, **request).status_code == 403
        repeated = checked(post(heron, key='create-1', action='create', title='heron'))
        assert repeated == {**listed[0][0], 'state': 'planned', 'prompt': None, 'revision': 1, 'updated_at': repeated['created_at']}
        assert post(heron, key='finish', action='move', id=repeated['id'], revision=2, state='done').status_code == 409
        for unit, expected in zip(units, listed, strict=True):
            assert checked(unit.client.get('/api/bot-unit/items', headers=unit.headers)) == expected
        assert not [path for path in (heron.root / 'db').iterdir() if not path.name.startswith('deerflow.db')]
    finally:
        for unit in units:
            unit.pause()


@pytest.fixture
def served(monkeypatch):
    """A host with real Gateway processes behind its socket, and the operator command as its own process."""
    monkeypatch.setattr(model_proxy, 'shared', lambda: None)
    with (tempfile.TemporaryDirectory(dir='/tmp') as state,
          host.Server(str(Path(state) / 'control.sock'), host.Handler) as server):
        service = server.host = host.Host(Path(state), idle=.5)
        thread = threading.Thread(target=server.serve_forever, args=(.05,))
        thread.start()

        def bot(*command):
            done = subprocess.run([sys.executable, ROOT / 'host.py', '--root', state, *command],
                                  capture_output=True, text=True, timeout=120, check=False)
            assert done.stdout, done.stderr
            answer = json.loads(done.stdout)
            assert done.returncode == int('error' in answer), done.stderr
            return answer

        try:
            bot('register', 'heron', 'chat')
            yield SimpleNamespace(bot=bot, service=service, worker=service.pumps['heron'])
        finally:
            server.shutdown()
            thread.join()
            service.close()


def test_the_operator_command_changes_items_of_a_sleeping_real_unit(served):
    bot, worker, store = served.bot, served.worker, served.service.store

    def asleep():
        return until(lambda: worker.phase == 'stopped' and worker.runtime.status() == 'stopped', timeout=60)

    created = bot('item', 'heron', 'create', 'create-1', '发布 1.4')
    assert (created['state'], created['revision'], created['title']) == ('planned', 1, '发布 1.4')
    asleep()
    assert bot('item', 'heron', 'create', 'create-1', '发布 1.4') == created
    asked = bot('item', 'heron', 'move', 'ask-1', created['id'], '1', 'needs_you', '现在发布吗?')
    assert (asked['state'], asked['revision'], asked['prompt']) == ('needs_you', 2, '现在发布吗?')
    assert bot('item', 'heron', 'move', 'late', created['id'], '1', 'canceled') == {'error': 'stale revision: the Item is at 2', 'status': 409}
    assert bot('item', 'heron', 'move', 'odd', created['id'], '2', 'paused')['status'] == 422
    worker.idle = 600
    assert bot('items', 'heron') == [asked]
    worker.runtime.child.kill()
    worker.runtime.child.wait(10)
    assert 'outcome is unknown' in bot('item', 'heron', 'move', 'go-1', created['id'], '2', 'in_progress')['error']
    moved = bot('item', 'heron', 'move', 'go-1', created['id'], '2', 'in_progress')
    assert (moved['state'], moved['revision'], moved['prompt']) == ('in_progress', 3, None)
    row, = store.catalog()
    assert (row['tail'], row['imported'], row['ack']) == (0, 0, 0)
    bot('send', 'chat', 'message-1', 'hello')
    until(lambda: store.receipt('heron', 1)['reply'], timeout=60)
    worker.idle = 0
    asleep()
    generation = store.generation('heron')
    assert generation['issued'] == generation['confirmed'] == worker.runtime.boots
    with closing(sqlite3.connect(worker.runtime.root / 'db/deerflow.db')) as connection:
        assert [run for run, in connection.execute('SELECT run_id FROM runs')] == [store.receipt('heron', 1)['run_id']]
    assert worker.is_alive() and not worker.error


def test_a_worker_receipt_gives_a_sleeping_real_unit_exactly_one_run(served, tmp_path):
    bot, worker, store = served.bot, served.worker, served.service.store
    secret_file = tmp_path / 'secret'
    secret_file.write_text(SECRET)
    secret_file.chmod(0o600)

    def asleep():
        return until(lambda: worker.phase == 'stopped' and worker.runtime.status() == 'stopped', timeout=60)

    created = bot('item', 'heron', 'create', 'create-1', 'Build 1.4')
    started = bot('item', 'heron', 'move', 'start-1', created['id'], '1', 'in_progress')
    asleep()
    rule = webhook.bind(served.service.root, 'heron', 'chat', str(secret_file), created['id'])['rule']
    receipt = report(text='Build 1.4 is ready\nremember cedar', item=created['id'])
    with webhook.Server(served.service.root, 0) as adapter:
        thread = threading.Thread(target=adapter.serve_forever, args=(.02,))
        thread.start()
        try:
            assert [deliver(adapter, rule, receipt) for _ in range(2)] == [(202, {'seq': 1})] * 2
            until(lambda: store.receipt('heron', 1)['reply'] or worker.error, timeout=60)
            assert deliver(adapter, rule, receipt) == (202, {'seq': 1})
            assert deliver(adapter, rule, report('failed', item=created['id']))[0] == 409
        finally:
            adapter.shutdown()
            thread.join()
    stored = store.receipt('heron', 1)
    assert stored['reply'] == 'Heron: ' + stored['text'] and stored['attempt'] == 1
    assert json.loads(stored['text'])['worker_receipt'] == json.loads(receipt)
    assert bot('items', 'heron') == [started]
    assert bot('item', 'heron', 'move', 'finish-1', created['id'], '2', 'done')['state'] == 'done'
    asleep()
    row, = store.catalog()
    assert (row['tail'], row['imported'], row['ack']) == (1, 1, 1) and worker.is_alive() and not worker.error
    with closing(sqlite3.connect(worker.runtime.root / 'db/deerflow.db')) as connection:
        assert connection.execute('SELECT run_id FROM runs').fetchall() == [(stored['run_id'],)]
    assert not [path for path in served.service.root.rglob('*') if path.is_file() and SECRET.encode() in path.read_bytes()]
