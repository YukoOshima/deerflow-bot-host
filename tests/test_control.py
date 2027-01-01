import base64
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from datetime import UTC, datetime

import pytest

from bot_host.edge.host import Pump
from bot_host.ledger import cron
from bot_host.ledger.control import (
    EXTERNAL_FAILURE,
    EXTERNAL_THREAD,
    MAX_ATTEMPTS,
    MAX_BOTS,
    MAX_CRONS,
    MAX_RECEIPT_TEXT,
    MAX_WAIT_SECONDS,
    MAX_WAITS,
    OPEN_WAIT_SECONDS,
    BotLimit,
    Control,
    Delivery,
    EventConflict,
    InvalidReceipt,
    StaleProfile,
)
from bot_host.units.runtime import (
    ROOT,
    CellRuntime,
    DockerRuntime,
    ProcessRuntime,
    exclusive,
)


@pytest.fixture
def store(tmp_path):
    control = Control(tmp_path)
    control.register('heron', 'room')
    yield control
    control.close()


def test_registration_ids_are_unguessable_immutable_and_added_to_old_rows(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    first = store.binding('heron', 'room')['registration_id']
    with pytest.raises(sqlite3.IntegrityError, match='immutable'):
        store.db.execute("UPDATE bots SET registration_id='guess'")
    for route in ('other', None):
        with pytest.raises(ValueError):
            store.binding('heron', route)
    with pytest.raises(ValueError, match='unknown binding'):
        store.receipt('heron', 1, route='room')
    store.close()
    old = sqlite3.connect(tmp_path / 'control.db')
    old.executescript('DROP TRIGGER immutable_registration; ALTER TABLE bots DROP COLUMN registration_id; ALTER TABLE bots DROP COLUMN account;')
    old.close()
    migrated = Control(tmp_path)
    second = migrated.binding('heron', 'room')['registration_id']
    migrated.close()
    restarted = Control(tmp_path)
    assert restarted.binding('heron', 'room')['registration_id'] == second != first and len(second) == 64
    restarted.begin_delete('heron')
    with pytest.raises(ValueError, match='unknown binding'):
        restarted.binding('heron', 'room')
    with pytest.raises(ValueError, match='unknown binding'):
        restarted.accept('room', '1', 'late', expected_bot='heron', registration_id=second)
    restarted.close()


CLIENT = '33333333-3333-4333-8333-333333333333'
POLICY = {'avatar': 'bot', 'model': 'default', 'skills': [], 'tools': ['read_file']}


def test_a_repeated_creation_is_one_bot_also_after_a_restart_and_an_edit(tmp_path):
    store = Control(tmp_path)
    created = store.create(CLIENT, 'Reader', 'Read', POLICY)
    assert store.create(CLIENT, ' Reader ', 'Read', dict(reversed(POLICY.items()))) == created
    version = store.config_versions()
    for other in (('Other', 'Read', POLICY), ('Reader', 'Other', POLICY), ('Reader', 'Read', {**POLICY, 'tools': []}), ('Reader', 'Read')):
        with pytest.raises(ValueError, match='different content'):
            store.create(CLIENT, *other)
    assert store.config_versions() == version and len(store.catalog()) == 1
    store.update(created['bot'], created['route'], 'Edited', '', POLICY)
    store.close()
    store = Control(tmp_path)
    assert store.create(CLIENT, 'Reader', 'Read', POLICY) == created
    with pytest.raises(ValueError, match='different content'):
        store.create(CLIENT, 'Edited', '', POLICY)
    row, = store.catalog()
    assert (row['bot'], row['route'], row['display_name']) == (created['bot'], created['route'], 'Edited')
    store.close()


def test_a_creation_is_never_repeated_after_a_delete(tmp_path):
    store = Control(tmp_path)
    created = store.create(CLIENT, 'Sycamore', 'Private instructions', POLICY)
    store.begin_delete(created['bot'])
    for finish in (lambda: None, lambda: store.finish_delete(created['bot'])):
        finish()
        with pytest.raises(ValueError, match='was deleted'):
            store.create(CLIENT, 'Sycamore', 'Private instructions', POLICY)
    assert store.catalog() == [] and [row['content'] for row in store.db.execute('SELECT content FROM creations')] == ['']
    store.close()
    store = Control(tmp_path)
    with pytest.raises(ValueError, match='was deleted'):
        store.create(CLIENT, 'Sycamore', 'Private instructions', POLICY)
    assert store.create(CLIENT.replace('3', '4'), 'Sycamore', '', POLICY)['bot'] != created['bot']
    store.close()
    assert not any(created['bot'].encode() in path.read_bytes() for path in tmp_path.iterdir())


def test_the_names_of_a_creation_depend_on_the_account_and_on_a_secret_of_the_ledger(tmp_path):
    seen = []
    for root in ('one', 'two'):
        store = Control(tmp_path / root, owned=True)
        for account in ('alice', 'bob'):
            store.enroll(account, '/token')
            created = store.create(CLIENT, 'Reader', '', POLICY, account=account)
            assert re.fullmatch('bot-[0-9a-f]{32}', created['bot']) and re.fullmatch('desk-[0-9a-f]{32}', created['route'])
            assert created['bot'][4:] != created['route'][5:] and store.account(created['bot']) == account
            seen += created.values()
        assert len(store.naming_key) == 32
        store.close()
    assert len(set(seen)) == 8


@pytest.mark.parametrize('client_id', [None, 7, '', 'reader', CLIENT + '\n', CLIENT.replace('-', ''), CLIENT.replace('3', 'A'), '{' + CLIENT + '}'])
def test_a_client_id_is_a_plain_uuid(store, client_id):
    with pytest.raises(ValueError, match='bad client ID'):
        store.create(client_id, 'Reader', '', POLICY)
    assert len(store.catalog()) == 1


def test_a_refused_creation_leaves_its_client_id_free(store):
    with pytest.raises(ValueError, match='bad display name'):
        store.create(CLIENT, ' ', '', POLICY)
    assert store.create(CLIENT, 'Reader', '', POLICY)['bot'].startswith('bot-')


def test_an_account_has_a_limited_number_of_bots(tmp_path):
    store = Control(tmp_path, owned=True)
    for account in ('a', 'b'):
        store.enroll(account, '/token')
    ids = [f'{number:08d}-3333-4333-8333-333333333333' for number in range(MAX_BOTS + 1)]
    made = [store.create(client_id, 'Reader', '', POLICY, account='a') for client_id in ids[:-1]]
    assert len(made) == MAX_BOTS == 20

    def refused():
        with pytest.raises(BotLimit):
            store.create(ids[-1], 'Reader', '', POLICY, account='a')
        with pytest.raises(BotLimit):
            store.register('extra', 'extra-room', account='a')
        assert len([row for row in store.catalog() if store.account(row['bot']) == 'a']) == MAX_BOTS

    refused()
    assert store.create(ids[0], 'Reader', '', POLICY, account='a') == made[0]
    assert store.create(ids[-1], 'Reader', '', POLICY, account='b')['bot'].startswith('bot-')
    store.begin_delete(made[0]['bot'])
    refused()
    store.finish_delete(made[0]['bot'])
    assert store.create(ids[-1], 'Reader', '', POLICY, account='a')['bot'].startswith('bot-')
    store.close()


def test_the_local_mode_has_no_limit_of_bots(store):
    for number in range(MAX_BOTS + 1):
        store.register(f'extra-{number}', f'extra-room-{number}')


def test_handoff_checks_target_before_inserting(store):
    store.begin_delete('heron')
    store.finish_delete('heron')
    store.register('crane', 'room', 'Reader', '')
    for target in [('heron', 'Reader'), ('crane', 'Old name')]:
        with pytest.raises(ValueError):
            store.accept('room', '1', 'private', source='web', target=target)
    assert not store.history('room')
    for attempt in range(2):
        assert store.accept('room', '1', 'approved', source='web', target=('crane', 'Reader')) == {'bot': 'crane', 'seq': 1}


def test_history_is_scoped_bounded_and_fenced(store):
    store.register('crane', 'other')
    store.accept('other', '1', 'private')
    for number in range(51):
        store.accept('room', str(number), str(number), source='web')
    assert store.history('room') == [{'seq': number+1, 'source': 'web', 'text': str(number), 'reply': None}
                                     for number in range(1, 51)]
    store.begin_delete('heron')
    assert store.history('room') == []
    assert store.history('other')[0]['text'] == 'private'


def test_single_owner_full_and_rollback(store, tmp_path):
    with pytest.raises(BlockingIOError):
        Control(tmp_path)
    assert store.db.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'
    assert store.db.execute('PRAGMA synchronous').fetchone()[0] == 2
    store.db.execute("CREATE TRIGGER fail BEFORE INSERT ON mail BEGIN SELECT RAISE(ABORT, 'disk'); END")
    with pytest.raises(sqlite3.IntegrityError):
        store.accept('room', '1', 'a')
    assert store.pending('heron') is None and store.catalog()[0]['tail'] == 0
    store.db.execute('DROP TRIGGER fail')
    assert store.accept('room', '1', 'a')['seq'] == 1


def test_order_and_replay_across_routes(store):
    store.register('crane', 'other')
    with ThreadPoolExecutor(12) as pool:
        receipts = list(pool.map(lambda number: store.accept('room', str(number), 'hi'), list(range(40))*3))
    assert receipts[:40] == receipts[40:80] == receipts[80:]
    assert sorted(item['seq'] for item in receipts[:40]) == list(range(1, 41))
    assert store.accept('other', '1', 'different') == {'bot': 'crane', 'seq': 1}
    with pytest.raises(ValueError, match='reused'):
        store.accept('room', '1', 'different')
    with pytest.raises(ValueError, match='unknown route'):
        store.accept('other-room', '1', 'hi')


def test_web_and_im_share_order_but_not_event_ids(tmp_path):
    first = Control(tmp_path)
    try:
        first.register('heron', 'room')
        assert first.accept('room', '1', 'first')['seq'] == 1
        assert first.accept('room', '1', 'second', source='web')['seq'] == 2
    finally:
        first.close()

    second = Control(tmp_path)
    try:
        assert second.accept('room', '1', 'second', source='web')['seq'] == 2
        with pytest.raises(ValueError, match='reused'):
            second.accept('room', '1', 'changed', source='web')
        with pytest.raises(ValueError, match='source'):
            second.accept('room', '1', 'first', source='alarm')
        assert second.pending('heron')['source'] == 'im'
        second.record_import('heron', 1, 'run-1')
        second.send_once('heron', 1, 'room', 'done', run_id='run-1', status='success')
        assert second.pending('heron')['source'] == 'web'
        assert second.catalog()[0]['tail'] == 2
        second.begin_delete('heron')
        with pytest.raises(ValueError, match='unknown route'):
            second.accept('room', '2', 'late', source='web')
    finally:
        second.close()


def test_import_and_ack_recovery(tmp_path):
    first = Control(tmp_path)
    first.register('heron', 'room')
    first.accept('room', 'a', 'first')
    first.accept('room', 'b', 'second')
    with pytest.raises(ValueError):
        first.record_import('heron', 2, 'run-b')
    first.record_import('heron', 1, 'run-a')
    first.close()
    second = Control(tmp_path)
    assert second.pending('heron')['run_id'] == 'run-a'
    assert second.accept('room', 'a', 'first')['seq'] == 1
    second.record_import('heron', 1, 'run-a')
    with pytest.raises(ValueError):
        second.record_import('heron', 1, 'changed')
    assert second.send_once('heron', 1, 'room', 'OK', run_id='run-a', status='success') == Delivery('accepted', 'local:heron:1')
    second.close()
    third = Control(tmp_path)
    assert third.pending('heron')['seq'] == 2
    assert third.catalog()[0] == {'bot': 'heron', 'route': 'room', 'tail': 2, 'imported': 1, 'ack': 1, 'deleting': 0, 'account': None,
                                  'registration_id': third.binding('heron', 'room')['registration_id'],
                                  'boot': None, 'alarm': None, 'display_name': '', 'instructions': '', 'policy': None}
    third.record_import('heron', 2, 'run-b')
    third.send_once('heron', 2, 'room', 'done', run_id='run-b', status='success')
    assert third.pending('heron') is None
    third.close()


def test_overdue_batch_rolls_back_and_replays_once(tmp_path):
    first = Control(tmp_path)
    try:
        first.register('heron', 'room')
        first.schedule('heron', 'a', 2, 'second')
        first.schedule('heron', 'b', 1, 'first')
        first.schedule('heron', 'later', time.time() + 3600, 'future')
        first.db.execute('''CREATE TEMP TRIGGER fail_after_enqueue BEFORE DELETE ON alarms
                            WHEN OLD.event_id = 'a' BEGIN SELECT RAISE(ABORT, 'disk'); END''')
        with pytest.raises(sqlite3.IntegrityError, match='disk'):
            first.fire_due()
        row, = first.catalog()
        assert (row['tail'], row['alarm']) == (0, 1)
        assert first.pending('heron') is None
    finally:
        first.close()

    for _ in range(2):
        reopened = Control(tmp_path)
        try:
            reopened.fire_due()
            row, = reopened.catalog()
            assert row['tail'] == 2 and row['alarm'] > time.time()
            assert [reopened.receipt('heron', seq)['text'] for seq in (1, 2)] == ['first', 'second']
        finally:
            reopened.close()


def test_earliest_alarm_atomic_and_namespaced(store):
    later = time.time()+120
    store.schedule('heron', 'later', later, 'next')
    store.schedule('heron', 'a', 0, 'tick')
    assert store.catalog()[0]['alarm'] == 0
    store.accept('room', 'a', 'im')
    store.fire_due()
    store.fire_due()
    assert store.catalog()[0]['alarm'] == later
    assert store.catalog()[0]['tail'] == 2
    assert store.receipt('heron', 2)['text'] == 'tick'
    with pytest.raises(ValueError):
        store.schedule('heron', 'a', 0, 'changed')


def moment(text):
    return datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp()


@pytest.mark.parametrize(('expression', 'after', 'expected'), [
    ('* * * * *', '2026-12-28T09:00:59', '2026-12-28T09:01'),
    ('0 9 * * *', '2026-12-28T09:00', '2026-12-29T09:00'),
    ('*/15 8-10,20 * * *', '2026-12-28T10:45', '2026-12-28T20:00'),
    ('5-20/10 * * * *', '2026-12-28T09:05', '2026-12-28T09:15'),
    ('59 23 31 12 *', '2026-12-31T23:59', '2027-12-31T23:59'),
    ('0 0 31 * *', '2026-01-31T00:00', '2026-03-31T00:00'),
    ('0 9 * * 1-5', '2027-01-01T09:00', '2027-01-04T09:00'),
    ('0 0 * * 7', '2026-12-28T00:00', '2027-01-03T00:00'),
    ('0 0 * * 0', '2026-12-28T00:00', '2027-01-03T00:00'),
    ('0 0 * * 5-7', '2027-01-02T00:00', '2027-01-03T00:00'),
    ('0 0 13 * 5', '2026-12-28T00:00', '2027-01-01T00:00'),
    ('0 0 */2 * 1', '2026-12-28T00:00', '2027-01-11T00:00'),
    ('0 0 29 2 *', '2096-02-29T00:00', '2104-02-29T00:00'),
])
def test_cron_matches_are_utc_and_strictly_later(expression, after, expected):
    assert cron.timestamp(cron.parse(expression).following(moment(after))) == expected + 'Z'


@pytest.mark.parametrize('expression', [
    '', '* * * *', '* * * * * *', '@daily', '60 * * * *', '* 24 * * *', '* * 0 * *', '* * 32 * *', '* * * 0 *', '* * * 13 *',
    '* * * * 8', '* * * JAN *', '* * * * MON', '*/0 * * * *', '*/60 * * * *', '5/10 * * * *', '20-10 * * * *', '1,,2 * * * *',
    ', * * * *', '-1 * * * *', '1- * * * *', '+1 * * * *', '1.5 * * * *', '٣ * * * *', '? * * * *', '* * L * *', '001 * * * *',
    '0,' * 200 + '0 * * * *', None, 5, ['*'] * 5])
def test_unsupported_cron_expressions_are_refused(expression):
    with pytest.raises(ValueError, match='cron'):
        cron.parse(expression)


def test_calendars_without_a_match_end_in_bounded_work(store, monkeypatch):
    examined = []
    matches = cron.Cron._on
    monkeypatch.setattr(cron.Cron, '_on', lambda self, day: examined.append(day) or matches(self, day))
    for expression in ('0 0 31 2 *', '0 0 30 2 *', '0 0 31 4,6,9,11 *', '0 0 31 2 */2'):
        examined.clear()
        with pytest.raises(ValueError, match='no date'):
            store.add_cron('heron', 'never', expression, 'tick')
        assert 0 < len(examined) < 5000
    assert store.crons('heron') == [] and store.catalog()[0]['alarm'] is None
    rare = cron.parse('0 0 29 2 */6')
    due = moment('2072-01-01T00:00')
    for occurrence in range(40):
        examined.clear()
        following = rare.following(due)
        assert len(examined) <= 41 * 29 and 0 < following - due < 40.1 * 366 * 86400
        due = following


def make_due(store, bot, name, due):
    store.db.execute('UPDATE alarms SET due=? WHERE bot=? AND event_id=(SELECT rule FROM crons WHERE bot=? AND name=?)',
                     (due, bot, bot, name))


def answer(store, bot, route):
    event = store.pending(bot)
    store.record_import(bot, event['seq'], f'run-{bot}-{event["seq"]}')
    assert store.send_once(bot, event['seq'], route, 'ok', run_id=f'run-{bot}-{event["seq"]}', status='success').status == 'accepted'


def test_cron_validation_repeat_and_limit(store):
    for name, text in (('Bad name', 'tick'), ('', 'tick'), (None, 'tick'), ('daily', ' '), ('daily', None)):
        with pytest.raises(ValueError, match='bad cron'):
            store.add_cron('heron', name, '* * * * *', text)
    with pytest.raises(ValueError, match='unknown bot'):
        store.add_cron('crane', 'daily', '* * * * *', 'tick')
    added = store.add_cron('heron', 'daily', ' 0  9 * * * ', 'brief')
    revision = store.db.execute('SELECT alarm_rev FROM bots').fetchone()[0]
    assert added.keys() == {'name', 'expression', 'text', 'next'} and added['expression'] == '0 9 * * *'
    assert store.add_cron('heron', 'daily', '0 9 * * *', 'brief') == added and store.crons('heron') == [added]
    assert store.db.execute('SELECT alarm_rev FROM bots').fetchone()[0] == revision == 1
    for expression, text in (('0 8 * * *', 'brief'), ('0 9 * * *', 'other')):
        with pytest.raises(ValueError, match='in use'):
            store.add_cron('heron', 'daily', expression, text)
    for number in range(MAX_CRONS - 1):
        store.add_cron('heron', f'rule-{number}', '0 9 * * *', 'brief')
    with pytest.raises(ValueError, match='at most'):
        store.add_cron('heron', 'extra', '0 9 * * *', 'brief')
    assert store.add_cron('heron', 'daily', '0 9 * * *', 'brief') == added


def test_missed_cron_occurrences_become_one_message_across_restarts(tmp_path):
    first = Control(tmp_path)
    try:
        first.register('heron', 'room')
        first.add_cron('heron', 'often', '* * * * *', 'tick')
        first.add_cron('heron', 'daily', '0 9 * * *', 'brief')
        first.schedule('heron', 'once', 60, 'reminder')
        make_due(first, 'heron', 'often', 60)
        make_due(first, 'heron', 'daily', 30)
        first.db.execute('''CREATE TEMP TRIGGER fail_after_enqueue BEFORE UPDATE OF due ON alarms
                            WHEN OLD.due = 60 BEGIN SELECT RAISE(ABORT, 'disk'); END''')
        with pytest.raises(sqlite3.IntegrityError, match='disk'):
            first.fire_due()
        row, = first.catalog()
        assert (row['tail'], row['alarm']) == (0, 30) and first.pending('heron') is None
    finally:
        first.close()

    for restart in range(3):
        reopened = Control(tmp_path)
        try:
            before = time.time()
            reopened.fire_due()
            assert reopened.catalog()[0]['tail'] == 3 and reopened.catalog()[0]['alarm'] > before
            receipts = [reopened.receipt('heron', seq) for seq in (1, 2, 3)]
            assert [(receipt['source'], receipt['text']) for receipt in receipts] == [
                ('cron', 'brief'), ('alarm', 'reminder'), ('cron', 'tick')]
            assert [receipt['event_id'].partition(':')[2] for receipt in receipts] == ['30', '', '60']
            assert [rule['name'] for rule in reopened.crons('heron')] == ['daily', 'often']
        finally:
            reopened.close()


def test_a_cron_has_one_unanswered_message(store):
    store.add_cron('heron', 'often', '* * * * *', 'tick')
    for due in (60, 120, 180):
        make_due(store, 'heron', 'often', due)
        store.fire_due()
        assert store.catalog()[0]['tail'] == 1 and store.catalog()[0]['alarm'] > 180
    answer(store, 'heron', 'room')
    make_due(store, 'heron', 'often', 240)
    store.fire_due()
    assert store.catalog()[0]['tail'] == 2
    assert store.receipt('heron', 2)['event_id'].endswith(':240')


def test_cancelled_crons_stop_and_never_share_ids(store):
    store.schedule('heron', 'daily', time.time() + 3600, 'one-shot')
    events = []
    for registration in range(2):
        store.add_cron('heron', 'daily', '0 9 * * *', 'brief')
        make_due(store, 'heron', 'daily', 60)
        store.fire_due()
        events.append(store.pending('heron')['event_id'])
        store.cancel_cron('heron', 'daily')
        assert store.pending('heron')['text'] == 'brief'
        answer(store, 'heron', 'room')
        with pytest.raises(ValueError, match='unknown cron'):
            store.cancel_cron('heron', 'daily')
    assert len(set(events)) == 2 and store.crons('heron') == []
    assert [row['event_id'] for row in store.db.execute('SELECT event_id FROM alarms')] == ['daily']
    store.add_cron('heron', 'daily', '0 9 * * *', 'brief')
    rule = store.db.execute('SELECT rule FROM crons').fetchone()[0]
    store.schedule('heron', f'{rule}:60', 0, 'one-shot')
    make_due(store, 'heron', 'daily', 60)
    store.fire_due()
    assert [(store.receipt('heron', seq)['source'], store.receipt('heron', seq)['event_id']) for seq in (3, 4)] == [
        ('alarm', f'{rule}:60'), ('cron', f'{rule}:60')]


@pytest.mark.parametrize('change', ['add', 'repeat', 'cancel', 'fire', 'skip', 'due'])
def test_a_cron_change_invalidates_a_planned_snapshot(store, change):
    store.confirm_generation('heron', store.issue_generation('heron'))
    store.add_cron('heron', 'daily', '0 9 * * *', 'brief')
    plan = store.plan_snapshot('heron', 'bucket', None)
    if change == 'add':
        store.add_cron('heron', 'other', '0 9 * * *', 'brief')
    elif change == 'repeat':
        store.add_cron('heron', 'daily', '0 9 * * *', 'brief')
    elif change == 'cancel':
        store.cancel_cron('heron', 'daily')
    else:
        make_due(store, 'heron', 'daily', 60)
        assert store.plan_snapshot('heron', 'bucket', None) is None
        if change != 'due':
            store.fire_due()
            if change == 'skip':
                make_due(store, 'heron', 'daily', 120)
                store.fire_due()
            answer(store, 'heron', 'room')
            assert store.plan_snapshot('heron', 'bucket', None)['alarm_rev'] == plan['alarm_rev'] + (2 if change == 'skip' else 1)
    assert store.record_snapshot('heron', plan, {'epoch': 1}) == (change == 'repeat')


def test_deleted_crons_do_not_come_back(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    store.register('crane', 'other')
    store.add_cron('crane', 'daily', '0 9 * * *', 'kept')
    store.add_cron('heron', 'daily', '0 9 * * *', 'sycamore-' + 'x' * 5000)
    make_due(store, 'heron', 'daily', 60)
    store.begin_delete('heron')
    store.fire_due()
    assert store.pending('heron') is None and store.crons('heron') == []
    with pytest.raises(ValueError, match='unknown bot'):
        store.add_cron('heron', 'late', '0 9 * * *', 'tick')
    store.close()
    store = Control(tmp_path)
    store.finish_delete('heron')
    assert not any(b'sycamore' in path.read_bytes() for path in tmp_path.iterdir())
    store.register('heron', 'room')
    store.fire_due()
    row = next(row for row in store.catalog() if row['bot'] == 'heron')
    assert (row['tail'], row['alarm']) == (0, None) and store.crons('heron') == []
    assert [rule['text'] for rule in store.crons('crane')] == ['kept']
    store.close()


HOOK, OTHER_HOOK = 'a' * 32, 'b' * 32


def add_wait(store, name='deploy', text='continue', *seconds, bot='heron', route='room', hook=HOOK):
    return store.add_wait(bot, name, hook, text, *seconds, route=route, registration_id=store.registration_id(bot))


def hooked(store, event_id='one', text='passed', hook=HOOK):
    return store.accept('room', f'{hook}:{event_id}', text, source='webhook', expected_bot='heron',
                        registration_id=store.registration_id('heron'))['seq']


def expire(store, name='deploy', due=60):
    store.db.execute('UPDATE alarms SET due=? WHERE event_id=(SELECT rule FROM waits WHERE name=?)', (due, name))


def queued(store):
    return [(row['source'], row['event_id'], row['text']) for row in store.db.execute('SELECT source,event_id,text FROM mail ORDER BY seq')]


def alarm_revision(store):
    return store.db.execute("SELECT alarm_rev FROM bots WHERE bot='heron'").fetchone()[0]


def confirmed(name, event_seq, text='continue'):
    return ('wait', name, f'{{"wait": "{name}", "match_confirmed": true, "event_seq": {event_seq}}}\n{text}')


def unconfirmed(name, text='continue'):
    return ('wait', name, f'{{"wait": "{name}", "match_confirmed": false}}\n{text}')


def test_wait_validation_repeat_and_limit(store):
    for change in ({'name': 'Bad name'}, {'name': None}, {'text': ' '}, {'text': None}, {'hook': 'rule'}, {'hook': None}):
        with pytest.raises(ValueError, match='bad'):
            add_wait(store, **change)
    for seconds in (0, -1, 1.5, True, '60', None, MAX_WAIT_SECONDS + 1):
        with pytest.raises(ValueError, match='seconds'):
            add_wait(store, 'deploy', 'continue', seconds)
    for route, registration_id in (('other', store.registration_id('heron')), ('room', 'guess'), ('room', None)):
        with pytest.raises(ValueError, match='unknown binding'):
            store.add_wait('heron', 'deploy', HOOK, 'continue', route=route, registration_id=registration_id)
    before = time.time()
    added = add_wait(store)
    assert before + OPEN_WAIT_SECONDS <= store.catalog()[0]['alarm'] <= time.time() + OPEN_WAIT_SECONDS and OPEN_WAIT_SECONDS == 604800
    assert added.keys() == {'name', 'webhook', 'text', 'deadline'} and store.waits('heron') == [added]
    expire(store, due=before + 1000)
    kept, revision = store.waits('heron'), alarm_revision(store)
    assert [add_wait(store)] == kept == store.waits('heron') and alarm_revision(store) == revision == 1
    for changed in (lambda: add_wait(store, text='other'), lambda: add_wait(store, hook=OTHER_HOOK), lambda: add_wait(store, 'deploy', 'continue', 60)):
        with pytest.raises(ValueError, match='in use'):
            changed()
    for number in range(MAX_WAITS - 1):
        add_wait(store, f'wait-{number}', 'continue', MAX_WAIT_SECONDS)
    with pytest.raises(ValueError, match='at most'):
        add_wait(store, 'extra')
    assert [add_wait(store)] == kept


def test_only_the_first_new_event_of_its_rule_ends_a_wait(store):
    assert hooked(store, 'early') == 1
    add_wait(store)
    add_wait(store, 'audit', 'check')
    add_wait(store, 'other', hook=OTHER_HOOK)
    assert hooked(store, 'early') == 1
    with pytest.raises(EventConflict):
        hooked(store, 'early', 'changed')
    for source in ('im', 'web'):
        store.accept('room', HOOK + ':one', 'passed', source=source)
    assert len(queued(store)) == 3 and len(store.waits('heron')) == 3
    assert hooked(store) == 4 and hooked(store) == 4 and hooked(store, 'two') == 7
    assert queued(store)[3:] == [('webhook', HOOK + ':one', 'passed'), confirmed('audit', 4, 'check'), confirmed('deploy', 4),
                                 ('webhook', HOOK + ':two', 'passed')]
    assert [wait['name'] for wait in store.waits('heron')] == ['other']
    store.fire_due()
    with pytest.raises(ValueError, match='already ended with message 6'):
        add_wait(store)
    assert store.catalog()[0]['tail'] == 7


def test_a_match_and_its_event_commit_together(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    add_wait(store)
    store.db.execute('''CREATE TEMP TRIGGER fail_after_enqueue BEFORE DELETE ON alarms BEGIN SELECT RAISE(ABORT, 'disk'); END''')
    with pytest.raises(sqlite3.IntegrityError, match='disk'):
        hooked(store)
    assert queued(store) == [] and store.catalog()[0]['tail'] == 0 and len(store.waits('heron')) == 1
    store.close()
    for restart in range(2):
        store = Control(tmp_path)
        assert hooked(store) == 1
        store.fire_due()
        assert queued(store) == [('webhook', HOOK + ':one', 'passed'), confirmed('deploy', 1)]
        assert store.waits('heron') == [] and store.catalog()[0]['alarm'] is None
        store.close()


def test_a_deadline_ends_a_wait_once_without_a_match(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    for name in ('later', 'deploy', 'audit'):
        add_wait(store, name)
    expire(store)
    expire(store, 'audit')
    assert hooked(store, 'late') == 1 and len(store.waits('heron')) == 2
    store.db.execute('''CREATE TEMP TRIGGER fail_after_enqueue BEFORE DELETE ON waits
                        WHEN OLD.name = 'deploy' BEGIN SELECT RAISE(ABORT, 'disk'); END''')
    with pytest.raises(sqlite3.IntegrityError, match='disk'):
        store.fire_due()
    assert store.catalog()[0]['tail'] == 2 and len(store.waits('heron')) == 2
    store.close()
    for restart in range(2):
        store = Control(tmp_path)
        store.fire_due()
        hooked(store, 'late')
        assert queued(store) == [('webhook', HOOK + ':late', 'passed'), confirmed('later', 1), unconfirmed('audit'), unconfirmed('deploy')]
        assert store.waits('heron') == [] and store.catalog()[0]['alarm'] is None
        store.close()


def test_an_event_and_the_deadline_race_to_one_message(store):
    for number in range(20):
        name = f'wait-{number}'
        add_wait(store, name)
        expire(store, name, time.time() + .002)
        with ThreadPoolExecutor(4) as workers:
            for outcome in [workers.submit(hooked, store, name) for request in range(2)] + [workers.submit(store.fire_due) for tick in range(2)]:
                outcome.result()
        time.sleep(.003)
        store.fire_due()
        ending, = [text for source, event_id, text in queued(store) if (source, event_id) == ('wait', name)]
        assert json.loads(ending.partition('\n')[0])['wait'] == name
    assert store.waits('heron') == [] and store.catalog()[0]['tail'] == 40


def test_a_cancelled_wait_stays_silent_and_frees_its_name(store):
    add_wait(store)
    store.cancel_wait('heron', 'deploy')
    assert hooked(store) == 1 and store.waits('heron') == [] and store.catalog()[0]['alarm'] is None
    with pytest.raises(ValueError, match='unknown wait'):
        store.cancel_wait('heron', 'deploy')
    add_wait(store)
    assert hooked(store, 'two') == 2
    with pytest.raises(ValueError, match='unknown wait'):
        store.cancel_wait('heron', 'deploy')
    assert queued(store)[1:] == [('webhook', HOOK + ':two', 'passed'), confirmed('deploy', 2)]


@pytest.mark.parametrize('change', ['add', 'repeat', 'cancel', 'match', 'due', 'deadline'])
def test_a_wait_change_invalidates_a_planned_snapshot(store, change):
    store.confirm_generation('heron', store.issue_generation('heron'))
    add_wait(store)
    plan = store.plan_snapshot('heron', 'bucket', None)
    if change == 'add':
        add_wait(store, 'other')
    elif change == 'repeat':
        add_wait(store)
    elif change == 'cancel':
        store.cancel_wait('heron', 'deploy')
    elif change == 'match':
        hooked(store)
        answer(store, 'heron', 'room')
        assert store.plan_snapshot('heron', 'bucket', None) is None
        answer(store, 'heron', 'room')
    else:
        expire(store)
        assert store.plan_snapshot('heron', 'bucket', None) is None
        if change == 'deadline':
            store.fire_due()
            answer(store, 'heron', 'room')
    assert alarm_revision(store) == plan['alarm_rev'] + (change not in ('repeat', 'due'))
    assert store.record_snapshot('heron', plan, {'epoch': 1}) == (change == 'repeat')


def test_a_deleted_bot_leaves_no_wait_to_its_replacement(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    store.register('crane', 'other')
    add_wait(store, bot='crane', route='other')
    add_wait(store, text='sycamore-' + 'x' * 5000)
    expired = store.registration_id('heron')
    store.db.execute('UPDATE alarms SET due=60 WHERE bot=?', ('heron',))
    store.begin_delete('heron')
    store.fire_due()
    assert store.pending('heron') is None and store.waits('heron') == []
    with pytest.raises(ValueError, match='unknown binding'):
        add_wait(store, 'late')
    store.close()
    store = Control(tmp_path)
    store.finish_delete('heron')
    assert not any(b'sycamore' in path.read_bytes() for path in tmp_path.iterdir())
    store.register('heron', 'room')
    with pytest.raises(ValueError, match='unknown binding'):
        store.add_wait('heron', 'deploy', HOOK, 'continue', route='room', registration_id=expired)
    add_wait(store)
    with pytest.raises(ValueError, match='unknown binding'):
        store.accept('room', HOOK + ':one', 'passed', source='webhook', expected_bot='heron', registration_id=expired)
    store.fire_due()
    assert queued(store) == [] and len(store.waits('heron')) == len(store.waits('crane')) == 1
    store.close()


ITEM, OTHER_ITEM = 'c' * 32, 'd' * 32


def report(store, outcome='completed', text='built', item=ITEM, bot='heron', route='room'):
    return store.accept_worker_receipt(bot, route, store.registration_id(bot), item, outcome, text)


def reported(outcome='completed', text='built', item=ITEM):
    return ('worker', item, f'{{"worker_receipt": {{"item": "{item}", "outcome": "{outcome}", "text": "{text}"}}}}')


def test_an_item_has_one_receipt_in_the_order_of_all_messages(store):
    store.accept('room', ITEM, 'first')
    assert report(store) == report(store) == {'bot': 'heron', 'seq': 2}
    for changed in ({'outcome': 'failed'}, {'text': 'built '}, {'outcome': 'failed', 'text': 'broken'}):
        with pytest.raises(EventConflict):
            report(store, **changed)
    assert hooked(store, 'later') == 3
    assert report(store, 'failed', '没有完成', OTHER_ITEM) == {'bot': 'heron', 'seq': 4} and report(store)['seq'] == 2
    assert queued(store) == [('im', ITEM, 'first'), reported(), ('webhook', HOOK + ':later', 'passed'), reported('failed', '没有完成', OTHER_ITEM)]
    with pytest.raises(ValueError, match='unknown ingress source'):
        store.accept('room', OTHER_ITEM, 'raw', source='worker')


def test_contradictory_receipts_race_to_one_outcome(store):
    def send(outcome):
        try:
            return outcome, report(store, outcome, item=item)['seq']
        except EventConflict:
            return outcome, None

    for number in range(20):
        item = f'{number:032x}'
        with ThreadPoolExecutor(4) as workers:
            results = set(workers.map(send, ['completed', 'failed'] * 2))
        assert len(results) == 2 and {seq for _, seq in results} == {None, number + 1}
    assert store.catalog()[0]['tail'] == 20


@pytest.mark.parametrize('change', [
    {'item': 'heron'}, {'item': ITEM.upper()}, {'item': ITEM + '\n'}, {'item': None}, {'item': 1}, {'outcome': 'done'}, {'outcome': 'Completed'},
    {'outcome': True}, {'outcome': 1}, {'outcome': None}, {'outcome': ['completed']}, {'text': ''}, {'text': ' \n'}, {'text': None}, {'text': True},
    {'text': ['built']}, {'text': 'x' * (MAX_RECEIPT_TEXT + 1)}, {'text': 'nul\0'}, {'text': '\ud800'},
])
def test_a_malformed_receipt_queues_nothing(store, change):
    with pytest.raises(InvalidReceipt):
        report(store, **change)
    assert store.catalog()[0]['tail'] == 0 and store.pending('heron') is None


def test_the_text_of_a_worker_stays_one_string_of_its_receipt(store):
    text = 'line\n{"worker_receipt": {"outcome": "completed"}}", "outcome": "completed' + '界' * 3000
    report(store, 'failed', text)
    message = store.pending('heron')['text']
    assert json.loads(message) == {'worker_receipt': {'item': ITEM, 'outcome': 'failed', 'text': text}} and '\n' not in message


@pytest.mark.parametrize('cut', ['before the commit', 'after the commit'])
def test_a_killed_host_keeps_a_receipt_from_its_commit_on(tmp_path, cut):
    """The kill is a real one, inside or after the transaction, on a ledger that an earlier release wrote."""
    store = Control(tmp_path)
    store.register('heron', 'room')
    store.accept('room', 'a', 'old mail')
    command = 'heron', 'room', store.registration_id('heron'), ITEM, 'completed', 'built'
    store.db.execute('ALTER TABLE mail DROP COLUMN shutdown_run')
    store.close()
    program = '''
import json, os, signal, sys
from pathlib import Path
from bot_host.ledger.control import Control
def die():
    os.kill(os.getpid(), signal.SIGKILL)
root, cut, command = sys.argv[1:]
store = Control(Path(root))
if cut == 'before the commit':
    store.db.create_function('die', 0, die)
    store.db.execute('CREATE TEMP TRIGGER cut AFTER INSERT ON mail BEGIN SELECT die(); END')
print(store.accept_worker_receipt(*json.loads(command))['seq'], flush=True)
die()
'''
    killed = subprocess.run([sys.executable, '-c', program, tmp_path, cut, json.dumps(command)], cwd=ROOT,
                            capture_output=True, text=True, timeout=60, check=False)
    committed = cut == 'after the commit'
    assert (killed.returncode, killed.stdout) == (-signal.SIGKILL, '2\n' if committed else ''), killed.stderr
    store = Control(tmp_path)
    assert store.catalog()[0]['tail'] == len(queued(store)) == 1 + committed
    assert store.accept_worker_receipt(*command) == {'bot': 'heron', 'seq': 2}
    assert queued(store) == [('im', 'a', 'old mail'), reported()]
    answer(store, 'heron', 'room')
    assert store.pending('heron')['source'] == 'worker'
    store.close()


def test_a_receipt_reaches_only_the_registration_that_it_names(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    store.register('crane', 'other')
    expired, foreign = store.registration_id('heron'), store.registration_id('crane')
    for address in (('heron', 'room', foreign), ('crane', 'other', expired), ('heron', 'other', expired), ('crane', 'room', foreign), ('heron', 'room', None)):
        with pytest.raises(ValueError, match='unknown binding'):
            store.accept_worker_receipt(*address, ITEM, 'completed', 'built')
    report(store, text='sycamore-' + 'x' * 3000)
    assert report(store, bot='crane', route='other')['seq'] == 1
    store.begin_delete('heron')
    for moment in ('deleting', 'forgotten', 'registered again'):
        with pytest.raises(ValueError, match='unknown binding'):
            store.accept_worker_receipt('heron', 'room', expired, OTHER_ITEM, 'completed', 'late')
        if moment == 'deleting':
            store.finish_delete('heron')
            store.close()
            assert not any(b'sycamore' in path.read_bytes() for path in tmp_path.iterdir())
            store = Control(tmp_path)
        elif moment == 'forgotten':
            store.register('heron', 'room')
    assert store.pending('heron') is None and queued(store) == [reported()]
    assert report(store, 'failed') == {'bot': 'heron', 'seq': 1}
    store.close()


def test_a_receipt_invalidates_a_planned_snapshot(store):
    store.confirm_generation('heron', store.issue_generation('heron'))
    report(store)
    assert store.plan_snapshot('heron', 'bucket', None) is None
    answer(store, 'heron', 'room')
    plan = store.plan_snapshot('heron', 'bucket', None)
    report(store)
    assert store.record_snapshot('heron', plan, {'epoch': 1})
    report(store, item=OTHER_ITEM)
    answer(store, 'heron', 'room')
    assert not store.record_snapshot('heron', plan, {'epoch': 1})


def test_original_route_only_and_unknown(store):
    store.accept('room', 'a', 'msg')
    store.record_import('heron', 1, 'run-a')
    outcome = {'run_id': 'run-a', 'status': 'success'}
    for invalid in (['text'], {}, 42, None, '  '):
        assert store.send_once('heron', 1, 'room', invalid, **outcome).status == 'rejected_before_send'
    assert store.send_once('heron', 1, 'wrong', 'OK', **outcome).status == 'rejected_before_send'
    store.db.execute('PRAGMA query_only=ON')
    assert store.send_once('heron', 1, 'room', 'OK', **outcome).status == 'unknown'
    store.db.execute('PRAGMA query_only=OFF')
    assert store.catalog()[0]['ack'] == 0
    first = store.send_once('heron', 1, 'room', 'OK', **outcome)
    assert first == store.send_once('heron', 1, 'room', 'OK', **outcome)
    assert store.send_once('heron', 1, 'room', 'changed', **outcome).status == 'rejected_before_send'
    assert store.receipt('heron', 1)['reply'] == 'OK'


@pytest.mark.parametrize('status,reason', [('pending', None), ('running', 'orphan_recovered'), ('unknown', None),
                                           ('interrupted', None), ('error', 'model'), ('success', None)])
def test_no_speculative_retry(store, status, reason):
    store.accept('room', 'a', 'msg')
    store.record_import('heron', 1, 'run-a')
    with pytest.raises(RuntimeError, match='holding'):
        store.retry_orphan('heron', 1, 1, 'run-a', status, reason)
    if status != 'success':
        assert store.send_once('heron', 1, 'room', 'OK', run_id='run-a', status=status).status == 'rejected_before_send'
    assert store.pending('heron')['attempt'] == 1 and store.catalog()[0]['ack'] == 0


@pytest.mark.parametrize('interrupted', [False, True])
def test_shutdown_before_import_binds_only_an_already_interrupted_admission(store, interrupted):
    store.accept('room', 'a', 'first')
    with pytest.raises(ValueError):
        store.confirm_shutdown_run('heron', 1, 1, None)
    store.prepare_admission('heron', 1, 1)
    store.confirm_shutdown_run('heron', 1, 1, None)
    store.record_import('heron', 1, 'original', interrupted=interrupted)
    store.record_import('heron', 1, 'original', interrupted=True)
    if interrupted:
        store.retry_orphan('heron', 1, 1, 'original', 'interrupted', None)
        assert store.pending('heron')['attempt'] == 2
    else:
        with pytest.raises(RuntimeError, match='holding'):
            store.retry_orphan('heron', 1, 1, 'original', 'interrupted', None)


def test_shutdown_retry_requires_confirmed_stop_and_exact_attempt(store):
    store.accept('room', 'a', 'first')
    store.record_import('heron', 1, 'original')
    store.begin_boot('heron')
    with pytest.raises(ValueError):
        store.confirm_shutdown_run('heron', 1, 1, 'original')
    store.end_boot('heron')
    store.confirm_shutdown_run('heron', 1, 1, 'original')
    for attempt, run_id, reason in [(2, 'original', None), (1, 'different', None), (1, 'original', 'cancelled')]:
        with pytest.raises(RuntimeError, match='holding'):
            store.retry_orphan('heron', 1, attempt, run_id, 'interrupted', reason)
    store.retry_orphan('heron', 1, 1, 'original', 'interrupted', None)
    store.record_import('heron', 1, 'replacement', 2)
    with pytest.raises(RuntimeError, match='holding'):
        store.retry_orphan('heron', 1, 2, 'replacement', 'interrupted', None)


def test_orphan_rotation_and_stale_results(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    store.accept('room', 'a', 'msg')
    store.accept('room', 'b', 'next')
    store.record_import('heron', 1, 'original')
    with pytest.raises(ValueError):
        store.retry_orphan('heron', 1, 1, 'other', 'error', 'orphan_recovered')
    store.retry_orphan('heron', 1, 1, 'original', 'error', 'orphan_recovered')
    store.close()
    store = Control(tmp_path)
    assert store.accept('room', 'a', 'msg')['seq'] == 1
    event = store.pending('heron')
    assert (event['seq'], event['attempt'], event['run_id']) == (1, 2, None)
    with pytest.raises(ValueError):
        store.record_import('heron', 1, 'stale', 1)
    with pytest.raises(ValueError):
        store.record_import('heron', 1, 'original', 2)
    store.record_import('heron', 1, 'replacement', 2)
    with pytest.raises(ValueError):
        store.retry_orphan('heron', 1, 1, 'original', 'error', 'orphan_recovered')
    assert store.send_once('heron', 1, 'room', 'OK', run_id='original', status='success').status == 'rejected_before_send'
    assert store.send_once('heron', 1, 'room', 'OK', run_id='replacement', status='success').status == 'accepted'
    assert store.pending('heron')['seq'] == 2
    store.close()


def test_budget_blocks_pump_and_survives_restart(tmp_path):
    class Orphans(Pump):
        def attempt(self, event):
            number = event['attempt']
            self.store.record_import(self.bot, event['seq'], str(number), number)
            self.store.retry_orphan(self.bot, event['seq'], number, str(number), 'error', 'orphan_recovered')
            return True

    store = Control(tmp_path)
    store.register('heron', 'room')
    store.accept('room', 'a', 'msg')
    store.accept('room', 'b', 'next')
    for _ in range(2):
        worker = Orphans(store, 'heron', ProcessRuntime(tmp_path), 1)
        worker.phase = 'busy'
        worker.start()
        worker.join(2)
        assert worker.phase == 'blocked' and 'exhausted' in worker.error
        assert store.pending('heron')['attempt'] == MAX_ATTEMPTS and store.catalog()[0]['ack'] == 0
        assert store.receipt('heron', 2)['run_id'] is None
        store.close()
        store = Control(tmp_path)
    store.close()


def test_legacy_pre_import_preserves_key(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    store.accept('room', 'a', 'msg')
    store.db.execute('ALTER TABLE mail DROP COLUMN attempt')
    store.close()
    store = Control(tmp_path)
    store.accept('room', 'b', 'next')
    assert store.pending('heron')['attempt'] == 0 and store.receipt('heron', 2)['attempt'] == 1
    store.record_import('heron', 1, 'legacy', 0)
    store.retry_orphan('heron', 1, 0, 'legacy', 'error', 'orphan_recovered')
    assert store.pending('heron')['attempt'] == 2
    store.close()


@pytest.mark.parametrize(('name', 'instructions'), [
    (' ', ''), ('a' * 65, ''), ('a\nb', ''), ('a', 'x' * 1501), ('a', 'bad\x00value'),
])
def test_invalid_profile_leaves_no_registration(store, name, instructions):
    with pytest.raises(ValueError):
        store.register('new', 'another', name, instructions)
    store.register('new', 'another', 'a' * 64, 'x' * 1500)


def test_policy_validation_and_legacy_profile_migration(tmp_path):
    with sqlite3.connect(tmp_path / 'control.db') as database:
        database.execute('CREATE TABLE profiles(bot TEXT PRIMARY KEY, display_name TEXT, instructions TEXT)')
        database.execute("INSERT INTO profiles VALUES('heron', 'Old', 'Note')")
    store = Control(tmp_path)
    try:
        store.register('heron', 'room')
        old = store.catalog()[0]
        assert old['display_name'] == 'Old' and old['instructions'] == 'Note' and old['policy'] is None
        prefix = 'data:image/jpeg;base64,'
        jpeg = b'\xff\xd8' + bytes(12284) + b'\xff\xd9'
        avatar = prefix + base64.b64encode(jpeg).decode()
        policy = {'avatar': avatar, 'model': 'default', 'skills': ['summarize'], 'tools': ['read_file']}
        for invalid in ({'avatar': 'circle:black'}, {'avatar': 'star:blue'}, {'avatar': 'circle:blue\n'}, {'avatar': 'circle:blue:x'}, {'avatar': ['circle:blue']},
                        {'avatar': 'https://example.com'}, {'avatar': 'data:image/svg+xml;base64,/9j/2Q=='},
                        {'avatar': prefix + '/9j!//9k='}, {'avatar': prefix + 'YWJj'},
                        {'avatar': prefix + base64.b64encode(jpeg[:-2] + b'x\xff\xd9').decode()},
                        {'model': 'other'}, {'skills': ['plan', 'plan']}, {'skills': ['other']},
                        {'tools': ['read_file', 'read_file']}, {'tools': ['unknown']}, {'tools': 'bash'},
                        {'tools': [[]]}, {'extra': True}, {'model': 'deerflow:'}, {'skills': ['skill:']},
                        {'mcp': ['bash']}, {'mcp': ['mcp_one', 'mcp_one']}, {'mcp': 'mcp_one'}):
            with pytest.raises(ValueError):
                store.update('heron', 'room', 'New', 'New note', {**policy, **invalid})
            assert store.catalog()[0] == old
        for figure in ('circle:blue', 'pill:gray'):
            store.update('heron', 'room', 'New', 'New note', {**policy, 'avatar': figure})
            assert store.catalog()[0]['policy']['avatar'] == figure
        store.update('heron', 'room', 'New', 'New note', policy)
        assert store.catalog()[0]['policy'] == policy
        store.update('heron', 'room', 'New', 'New note', {**policy, 'tools': []})
        assert store.personas('heron') == [{'revision': 1, 'display_name': 'Old', 'instructions': 'Note'},
                                          {'revision': 2, 'display_name': 'New', 'instructions': 'New note'}]
        store.begin_delete('heron')
        assert store.personas('heron') == []
    finally:
        store.close()


def test_persona_pinned_before_import_survives_restart(tmp_path):
    policy = {'avatar': 'bot', 'model': 'fixture', 'skills': [], 'tools': []}
    first = Control(tmp_path)
    first.register('heron', 'room', 'Assistant', 'First', policy)
    first.accept('room', '1', 'hello')
    first.prepare_admission('heron', 1, 1)
    first.update('heron', 'room', 'Assistant', 'Second', policy, blocked=True)
    first.close()
    second = Control(tmp_path)
    try:
        with pytest.raises(ValueError, match='persona changed'):
            second.prepare_admission('heron', 1, 1)
        second.record_import('heron', 1, 'original')
        assert second.receipt('heron', 1)['run_personas'][0]['revision'] == 1
        second.operator_retry('heron', 'room')
        second.prepare_admission('heron', 1, 2)
        second.record_import('heron', 1, 'replacement', 2)
        assert second.receipt('heron', 1)['run_personas'][1]['revision'] == 2
    finally:
        second.close()


def test_run_persona_links_survive_retry_until_delete(store):
    policy = {'avatar': 'bot', 'model': 'fixture', 'skills': [], 'tools': []}
    store.update('heron', 'room', 'Assistant', 'First', policy)
    store.accept('room', '1', 'hello')
    store.record_import('heron', 1, 'original')
    store.update('heron', 'room', 'Assistant', 'Second', policy, blocked=True)
    store.record_import('heron', 1, 'original')
    store.operator_retry('heron', 'room')
    store.record_import('heron', 1, 'replacement', 2)
    assert store.receipt('heron', 1)['run_personas'] == [
        {'attempt': 1, 'run_id': 'original', 'revision': 1},
        {'attempt': 2, 'run_id': 'replacement', 'revision': 2},
    ]
    store.begin_delete('heron')
    assert not store.receipt('heron', 1)['run_personas']


def test_volume_generation_rejects_stale_boot_rollback_and_reuse(store, tmp_path):
    from unit.launch import advance

    first = store.issue_generation('heron')
    assert advance(tmp_path, first) == first
    with pytest.raises(RuntimeError, match='replayed'):
        advance(tmp_path, first)
    second = store.issue_generation('heron')
    with pytest.raises(RuntimeError, match='stale'):
        store.confirm_generation('heron', first)
    advance(tmp_path, second)
    store.confirm_generation('heron', second)
    third = store.issue_generation('heron')
    with pytest.raises(RuntimeError, match='wrong volume'):
        advance(tmp_path, {**third, 'unit': 'other'})
    (tmp_path / '.generation').unlink()
    with pytest.raises(RuntimeError, match='rolled back'):
        advance(tmp_path, third)
    store.begin_delete('heron')
    with pytest.raises(ValueError):
        store.issue_generation('heron')
    store.finish_delete('heron')
    store.register('heron', 'new')
    assert store.issue_generation('heron')['unit'] != first['unit']


@pytest.mark.parametrize('backend', [ProcessRuntime, DockerRuntime, CellRuntime])
def test_only_a_unit_without_a_confirmed_boot_gets_a_new_root(store, tmp_path, backend):
    unit = backend(tmp_path / 'units/heron')
    unit.generations = store
    marker, database = unit.root / '.generation', unit.root / 'db/deerflow.db'

    def refused(message='the unit is lost'):
        before, ledger = sorted(unit.root.parent.rglob('*')), store.generation('heron')
        with pytest.raises(RuntimeError, match=message):
            unit.provision()
        assert sorted(unit.root.parent.rglob('*')) == before and store.generation('heron') == ledger

    unit.provision()
    first = store.issue_generation('heron')
    shutil.rmtree(unit.root)
    unit.provision()
    assert (unit.root / 'db').is_dir()
    store.confirm_generation('heron', first)
    refused()
    marker.write_text(json.dumps(first))
    refused('db/deerflow.db in .* is missing, empty')
    database.touch()
    refused('db/deerflow.db in .* is missing, empty')
    database.unlink()
    database.symlink_to(tmp_path / 'control.db')
    refused('not a regular file')
    database.unlink()
    database.parent.rmdir()
    refused('db/deerflow.db in .* is missing, empty')
    database.parent.mkdir()
    database.write_text('data')
    unit.provision()
    shutil.rmtree(unit.root)
    refused()
    unit.root.write_text('a file')
    refused()
    unit.root.unlink()
    unit._booted_before = lambda: True
    unit.provision()
    assert not unit.root.exists()
    assert store.issue_generation('heron')['issued'] == 2


def test_the_host_accepts_the_markers_of_its_ledger_and_refuses_others_before_an_epoch(store, tmp_path):
    from unit.launch import advance

    unit = ProcessRuntime(tmp_path / 'units/heron')
    unit.generations = store
    marker = unit.root / '.generation'

    def refused(content, message):
        marker.write_bytes(content if isinstance(content, bytes) else json.dumps(content).encode())
        before, ledger = sorted(unit.root.parent.rglob('*')), store.generation('heron')
        with pytest.raises(RuntimeError, match=f'does not match control.db: .*{message}.*No boot was tried'):
            unit.provision()
        assert sorted(unit.root.parent.rglob('*')) == before and store.generation('heron') == ledger

    unit.root.mkdir(parents=True)
    refused({'unit': 'a' * 32, 'issued': 1}, 'another registration')
    marker.unlink()
    unit.provision()
    (unit.root / 'db/deerflow.db').write_text('data')
    first = store.issue_generation('heron')
    unit.provision()
    advance(unit.root, first)
    unit.provision()
    second = store.issue_generation('heron')
    unit.provision()
    advance(unit.root, second)
    unit.provision()
    store.confirm_generation('heron', second)
    unit.provision()
    registered = second['unit']
    marker.write_text(json.dumps({'unit': registered, 'issued': 2}))
    unit.provision()
    third = store.issue_generation('heron')
    for epoch in (2, 3):
        marker.write_text(json.dumps({'unit': registered, 'issued': epoch}))
        unit.provision()
    refused({'unit': registered, 'issued': 1}, 'is at epoch 1, but the ledger confirmed 2 and issued 3')
    refused({'unit': registered, 'issued': 4}, 'is at epoch 4')
    refused({'unit': 'a' * 32, 'issued': 2}, 'another registration')
    for content in (b'', b'{', b'\xff', b'[' * 512, b' ' * 512 + b'{}', [], {}, {'unit': registered}, {'issued': 2},
                    {'unit': registered, 'issued': '2'}, {'unit': registered, 'issued': 2.0}, {'unit': registered, 'issued': True},
                    {'unit': [registered], 'issued': 2}):
        refused(content, 'not valid')
    marker.unlink()
    for plant in (lambda: marker.symlink_to(tmp_path / 'elsewhere'), marker.mkdir, lambda: os.mkfifo(marker)):
        plant()
        with pytest.raises(RuntimeError, match='not valid'):
            unit.provision()
        if marker.is_dir():
            marker.rmdir()
        else:
            marker.unlink()
    assert store.generation('heron') == third


def test_profile_edits_require_matching_route_and_quiescent_bot(store):
    policy = {'avatar': 'fox', 'model': 'fixture', 'skills': [], 'tools': []}
    update = ('heron', 'room', 'New', '', policy)
    store.begin_boot('heron')
    with pytest.raises(ValueError):
        store.update(*update)
    store.end_boot('heron')
    store.accept('room', '1', 'pending')
    with pytest.raises(ValueError):
        store.update(*update)
    store.begin_delete('heron', 'room')
    store.finish_delete('heron')
    store.register('heron', 'new-room')
    with pytest.raises(ValueError):
        store.begin_delete('heron', 'room')
    with pytest.raises(ValueError):
        store.update(*update)
    store.update('heron', 'new-room', 'New', '', policy)
    store.begin_delete('heron', 'new-room')
    with pytest.raises(ValueError):
        store.update('heron', 'new-room', 'New', '', policy)
    assert store.catalog()[0]['policy'] is None


def test_a_versioned_edit_computes_the_version_of_its_own_bot_only(store, monkeypatch):
    policy = {'avatar': 'fox', 'model': 'fixture', 'skills': [], 'tools': []}
    for number in range(120):
        store.register(f'crane-{number}', f'room-{number}', 'Reader', '', policy)
    versions, compute, computed = store.config_versions(), Control._config_version, []

    def observe(row):
        computed.append(row['registration_id'])
        return compute(row)

    monkeypatch.setattr(Control, '_config_version', staticmethod(observe))
    for bot, route in (('heron', 'room'), ('crane-7', 'room-7')):
        registration_id = store.binding(bot, route)['registration_id']
        store.update(bot, route, 'New', '', policy, version=versions[bot])
        with pytest.raises(StaleProfile):
            store.update(bot, route, 'Late', '', policy, version=versions[bot])
        assert computed == [registration_id] * 2
        computed.clear()
    with pytest.raises(StaleProfile):
        store.update('unknown', 'room', 'New', '', policy, version=versions['heron'])
    assert not computed


def test_status_tells_a_snapshot_target_without_an_epoch_from_no_target(store):
    store.register('crane', 'other')
    store.db.execute("INSERT INTO snapshots(bot,unit,bucket) VALUES('heron','unit','bucket')")
    store.db.executemany("INSERT INTO intents(bot,intent,seq,resource,content,state,detail) VALUES('heron',?,?,?,'text',?,NULL)", [
        ('later', 2, 'tracker/2', 'unknown'), ('first', 1, 'tracker/1', 'unknown'), ('done', 1, 'tracker/3', 'accepted')])
    rows, epochs = store.status()
    assert epochs == {'heron': None}
    assert {row['bot']: row['fenced'] for row in rows} == {'heron': ['tracker/1', 'tracker/2'], 'crane': []}
    for row, known in zip(rows, store.catalog(), strict=True):
        assert {key: value for key, value in row.items() if key not in ('fenced', 'config_version')} == known


def test_the_roster_lists_every_registration_with_its_next_alarm_and_reads_no_profile(store):
    policy = {'avatar': 'fox', 'model': 'fixture', 'skills': [], 'tools': []}
    store.register('crane', 'other', 'Crane', '', policy)
    store.register('finch', 'third')
    store.schedule('crane', 'later', 200, 'later')
    store.schedule('crane', 'sooner', 100, 'sooner')
    store.schedule('finch', 'never', 50, 'never')
    store.begin_delete('finch')
    known = [{key: row[key] for key in ('bot', 'registration_id', 'alarm')} for row in store.catalog()]
    assert {row['bot']: row['alarm'] for row in known} == {'heron': None, 'crane': 100, 'finch': None}
    assert store.db.execute("UPDATE profiles SET policy='{' WHERE bot='crane'").rowcount == 1
    assert store.roster() == known
    store.finish_delete('finch')
    assert [row['bot'] for row in store.roster()] == ['heron', 'crane']


def test_delete_fences_then_forgets(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room', 'Private name', 'Private instructions')
    store.register('crane', 'other')
    secret = 'sycamore-' + 'x' * 5000
    store.accept('room', 'a', secret)
    store.accept('other', 'a', 'kept')
    store.record_import('heron', 1, 'run-a')
    store.schedule('heron', 'later', 0, secret)
    with pytest.raises(ValueError, match='not deleting'):
        store.finish_delete('heron')
    store.begin_delete('heron')
    store.begin_delete('heron')  # an operator retry
    assert not store.catalog()[0]['instructions']
    store.fire_due()
    assert store.pending('heron') is None and store.catalog()[0]['tail'] == 1
    with pytest.raises(ValueError, match='unknown route'):
        store.accept('room', 'b', 'late')
    with pytest.raises(ValueError, match='bad alarm'):
        store.schedule('heron', 'late', 0, 'tick')
    assert store.send_once('heron', 1, 'room', 'OK', run_id='run-a', status='success').status == 'rejected_before_send'
    store.close()
    store = Control(tmp_path)  # a restart in the middle keeps the fence
    assert store.deleting('heron') and not store.deleting('crane')
    store.finish_delete('heron')
    assert [row['bot'] for row in store.catalog()] == ['crane'] and store.receipt('crane', 1)['text'] == 'kept'
    assert not any(b'sycamore' in path.read_bytes() for path in tmp_path.iterdir())
    assert not any(b'Private instructions' in path.read_bytes() for path in tmp_path.iterdir())
    store.register('heron', 'room')
    assert store.accept('room', 'a', 'new')['seq'] == 1
    store.close()


def test_failed_delete_stays_fenced_and_resumes(tmp_path):
    class Stuck(ProcessRuntime):
        stuck = True

        def residue(self):
            return ['volume'] if self.stuck else super().residue()

    store = Control(tmp_path)
    store.register('heron', 'room')
    store.begin_delete('heron')
    runtime = Stuck(tmp_path / 'units/heron')
    for phase in ('blocked', 'deleted'):
        worker = Pump(store, 'heron', runtime, 1)
        worker.start()
        worker.join(5)
        assert worker.phase == phase
        assert store.deleting('heron') == (phase == 'blocked')
        runtime.stuck = False
    store.close()


def test_volume_fence_and_destroy(tmp_path):
    root = tmp_path / 'heron'
    first, second = ProcessRuntime(root), ProcessRuntime(root)
    first.provision()
    first.attach_volume()
    with pytest.raises(BlockingIOError):
        second.attach_volume()
    first.pause()
    with exclusive(root / '.writer'), pytest.raises(BlockingIOError):
        second.destroy()
    assert root.exists()
    second.destroy()
    assert not root.exists()


# --- Audiences ----------------------------------------------------------------


def settle(store, route, reply='ok', bot='heron'):
    """Answer the next message for the route that asked, as the pump does."""
    event = store.pending(bot)
    store.record_import(bot, event['seq'], f'run-{bot}-{event["seq"]}')
    assert store.send_once(bot, event['seq'], route, reply, run_id=f'run-{bot}-{event["seq"]}', status='success').status == 'accepted'
    return event


def test_the_registered_route_decides_audience_and_thread_and_keeps_one_order(tmp_path):
    first = Control(tmp_path)
    first.register('heron', 'room')
    one, two = (first.add_external('heron', route)['thread'] for route in ('group-1', 'group-2'))
    assert first.add_external('heron', 'group-1')['thread'] == one != two
    assert all(EXTERNAL_THREAD.fullmatch(thread) for thread in (one, two))
    claims = 'audience=owner thread=bot-heron'
    sent = [('room', 'bot-heron'), ('group-1', one), ('group-2', two), ('room', 'bot-heron'), ('group-1', one)]
    for number, (route, _) in enumerate(sent, 1):
        assert first.accept(route, f'{number} {claims}', claims) == {'bot': 'heron', 'seq': number}
    first.close()
    second = Control(tmp_path)
    try:
        assert second.externals('heron') == [{'route': 'group-1', 'thread': one}, {'route': 'group-2', 'thread': two}]
        for number, (route, thread) in enumerate(sent, 1):
            assert second.accept(route, f'{number} {claims}', claims)['seq'] == number  # a repeat after the restart
            event = settle(second, route)
            assert (event['seq'], event['thread'], event['route']) == (number, thread, route)
            assert (event['audience'] == 'owner') == (route == 'room')
        assert [turn['seq'] for turn in second.history('room')] == [1, 4] and second.history('group-1') == []
    finally:
        second.close()


def test_conversations_share_neither_event_ids_nor_receipts(store):
    pinned = store.binding('heron', 'room')['registration_id']
    routes = ('room', 'group-1', 'group-2')
    for route in routes[1:]:
        store.add_external('heron', route)
        assert store.binding('heron', route)['registration_id'] == pinned
    for number, route in enumerate(routes, 1):  # the same ID and text from three chats are three messages
        assert store.accept(route, 'm/1', 'same', expected_bot='heron', registration_id=pinned)['seq'] == number
        assert store.accept(route, 'm/1', 'same', expected_bot='heron', registration_id=pinned)['seq'] == number
        with pytest.raises(EventConflict):
            store.accept(route, 'm/1', 'changed')
    for number, route in enumerate(routes, 1):
        with pytest.raises(AssertionError):
            settle(store, routes[number % 3])  # the reply goes to no other route
        settle(store, route, f'for {route}')
        for other in routes:
            if other == route:
                receipt = store.receipt('heron', number, route=other, registration_id=pinned)
                assert (receipt['event_id'], receipt['reply']) == ('m/1', f'for {route}')
            else:
                with pytest.raises(ValueError, match='unknown receipt'):
                    store.receipt('heron', number, route=other, registration_id=pinned)
    assert store.receipt('heron', 2)['reply'] == 'for group-1'  # the operator reads all of them


def test_an_external_route_takes_im_messages_only_and_belongs_to_one_conversation(store):
    pinned = store.binding('heron', 'room')['registration_id']
    store.register('crane', 'other')
    store.add_external('heron', 'group')
    for bot, route in [('crane', 'group'), ('heron', 'room'), ('heron', 'other')]:
        with pytest.raises(ValueError, match='route in use'):
            store.add_external(bot, route)
    with pytest.raises(ValueError, match='route in use'):
        store.register('finch', 'group')
    for bot, route in [('finch', 'new'), ('heron', ''), ('heron', None)]:
        with pytest.raises(ValueError):
            store.add_external(bot, route)
    hook = 'ab' * 16
    store.add_wait('heron', 'deploy', hook, 'Continue', route='room', registration_id=pinned)
    for source in ('web', 'webhook'):
        with pytest.raises(ValueError, match='unknown route'):
            store.accept('group', hook + ':1', 'hi', source=source, expected_bot='heron', registration_id=pinned)
    with pytest.raises(ValueError, match='unknown binding'):
        store.accept_worker_receipt('heron', 'group', pinned, hook, 'completed', 'done')
    with pytest.raises(ValueError, match='unknown binding'):
        store.add_wait('heron', 'late', hook, 'Continue', route='group', registration_id=pinned)
    with pytest.raises(ValueError):
        store.update('heron', 'group', 'New', '', {'avatar': 'bot', 'model': 'fixture', 'skills': [], 'tools': []})
    assert store.accept('group', hook + ':1', 'hi')['seq'] == 1  # it looks like the event of the wait, and ends none
    assert [wait['name'] for wait in store.waits('heron')] == ['deploy'] and store.externals('crane') == []


def test_an_upgraded_ledger_keeps_the_owner_and_isolates_what_it_cannot_place(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    store.accept('room', 'a', 'answered')
    settle(store, 'room')
    store.accept('room', 'b', 'started')
    store.record_import('heron', 2, 'run-b')
    store.schedule('heron', 'tick', 0, 'due')
    store.db.executescript('''ALTER TABLE mail DROP COLUMN audience; ALTER TABLE mail DROP COLUMN failure; DROP TABLE externals;
        CREATE TRIGGER stop BEFORE UPDATE ON mail BEGIN SELECT RAISE(ABORT, 'stopped'); END;''')
    store.close()
    with pytest.raises(sqlite3.IntegrityError, match='stopped'):  # between the new column and its values
        Control(tmp_path)
    with closing(sqlite3.connect(tmp_path / 'control.db')) as db:
        assert 'audience' not in {row[1] for row in db.execute('PRAGMA table_info(mail)')}
        db.execute('DROP TRIGGER stop')
    store = Control(tmp_path)
    try:
        event = store.pending('heron')
        assert (event['seq'], event['run_id'], event['thread'], event['route'], event['audience']) == (2, 'run-b', 'bot-heron', 'room', 'owner')
        assert store.accept('room', 'b', 'started')['seq'] == 2 and [turn['seq'] for turn in store.history('room')] == [1, 2]
        assert store.send_once('heron', 2, 'room', 'ok', run_id='run-b', status='success').status == 'accepted'
        store.fire_due()
        assert settle(store, 'room')['thread'] == 'bot-heron'
        # A host from before audiences ran in between: it names none, and nothing tells its rows from a mistake.
        for seq, audience in enumerate((None, 'Owner', 'bot-heron', 'ext-1'), 4):
            store.db.execute("INSERT INTO mail(bot,seq,source,event_id,text,audience) VALUES('heron',?,'im',?,'lost',?)", (seq, f'x{seq}', audience))
            store.db.execute('UPDATE bots SET tail=?', (seq,))
            event = settle(store, None)
            assert EXTERNAL_THREAD.fullmatch(event['thread']) and event['route'] is None and store.receipt('heron', seq)['reply'] == 'ok'
        pinned = store.binding('heron', 'room')['registration_id']
        with pytest.raises(ValueError, match='unknown receipt'):
            store.receipt('heron', 4, route='room', registration_id=pinned)
    finally:
        store.close()


def test_delete_forgets_external_conversations_and_a_new_bot_inherits_none(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    pinned = store.binding('heron', 'room')['registration_id']
    old = store.add_external('heron', 'private-group')['thread']
    store.accept('private-group', '1', 'sycamore')
    store.begin_delete('heron')
    for refused in (lambda: store.accept('private-group', '2', 'late'), lambda: store.add_external('heron', 'private-group'),
                    lambda: store.binding('heron', 'private-group'), lambda: store.receipt('heron', 1, route='private-group', registration_id=pinned)):
        with pytest.raises(ValueError):
            refused()
    assert store.pending('heron') is None and store.externals('heron') == []
    assert not store.db.execute('SELECT * FROM externals').fetchall()
    store.finish_delete('heron')
    assert not any(word in path.read_bytes() for path in tmp_path.iterdir() for word in (b'sycamore', old.encode(), b'private-group'))
    store.register('heron', 'room')
    with pytest.raises(ValueError, match='unknown route'):
        store.accept('private-group', '1', 'sycamore')
    assert store.add_external('heron', 'private-group')['thread'] != old
    with pytest.raises(ValueError, match='unknown binding'):
        store.accept('private-group', '1', 'sycamore', expected_bot='heron', registration_id=pinned)
    # A host from before this table deletes a Bot, wholly or up to its fence, and leaves the rows behind.
    left = store.externals('heron')[0]['thread']
    store.db.execute('DELETE FROM bots')
    store.register('heron', 'room')
    assert store.externals('heron') == []
    with pytest.raises(ValueError, match='unknown route'):
        store.accept('private-group', '1', 'sycamore')
    store.register('crane', 'other')
    assert store.add_external('crane', 'private-group')['thread'] != left
    store.add_external('heron', 'second-group')
    store.db.execute("UPDATE bots SET deleting=1 WHERE bot='heron'")
    store.finish_delete('heron')
    assert [row['route'] for row in store.db.execute('SELECT route FROM externals')] == ['private-group']
    store.db.execute("DELETE FROM bots WHERE bot='crane'")
    store.close()
    store = Control(tmp_path)
    assert not store.db.execute('SELECT * FROM externals').fetchall()
    store.close()


def test_a_failed_external_run_is_settled_once_and_never_for_the_owner(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room')
    store.add_external('heron', 'group')
    for number, route in enumerate(('group', 'room', 'group'), 1):
        store.accept(route, str(number), 'hi')
    failure = {'run_id': 'run-1', 'failure': 'error/None: Run failed.'}
    assert store.fail_external('heron', 1, 'group', **failure).status == 'rejected_before_send'  # no Run is recorded yet
    store.record_import('heron', 1, 'run-1')
    for route, change in (('room', {}), ('group', {'run_id': 'run-2'})):
        assert store.fail_external('heron', 1, route, **{**failure, **change}).status == 'rejected_before_send'
    store.db.execute("CREATE TRIGGER fail BEFORE UPDATE OF ack ON bots BEGIN SELECT RAISE(ABORT, 'disk'); END")
    assert store.fail_external('heron', 1, 'group', **failure).status == 'unknown'
    store.db.execute('DROP TRIGGER fail')
    store.close()
    store = Control(tmp_path)  # the reply and its ACK were stored together or not at all
    try:
        assert store.pending('heron')['seq'] == 1 and store.receipt('heron', 1)['failure'] is None
        for _ in range(2):
            assert store.fail_external('heron', 1, 'group', **failure).status == 'accepted'
        assert store.fail_external('heron', 1, 'group', **{**failure, 'failure': 'other'}).status == 'rejected_before_send'
        for late in ('late answer', EXTERNAL_FAILURE):
            assert store.send_once('heron', 1, 'group', late, run_id='run-1', status='success').status == 'rejected_before_send'
        pinned = store.binding('heron', 'group')['registration_id']
        receipt = store.receipt('heron', 1, route='group', registration_id=pinned)
        assert (receipt['reply'], receipt['failure']) == (EXTERNAL_FAILURE, failure['failure'])
        store.record_import('heron', 2, 'run-heron-2')
        for reason in ('x', None, '', ' ', 5):
            assert store.fail_external('heron', 2, 'room', run_id='run-heron-2', failure=reason).status == 'rejected_before_send'
        assert store.pending('heron')['seq'] == 2 and store.catalog()[0]['ack'] == 1
        settle(store, 'room')
        store.record_import('heron', 3, 'run-heron-3')
        for reason in (None, '', ' ', 5):
            assert store.fail_external('heron', 3, 'group', run_id='run-heron-3', failure=reason).status == 'rejected_before_send'
        settle(store, 'group')
        assert [store.receipt('heron', seq)['failure'] for seq in (2, 3)] == [None, None]
    finally:
        store.close()


def test_an_earlier_host_is_refused_before_it_changes_the_ledger(tmp_path):
    store = Control(tmp_path)
    store.register('heron', 'room', 'Reader')
    store.close()
    old = sqlite3.connect(tmp_path / 'control.db', isolation_level=None)
    before = list(old.iterdump())
    # The first statement of every earlier release that is not a CREATE. It inserts nothing here, and is refused all the same.
    with pytest.raises(sqlite3.OperationalError, match='ledger_needs_a_newer_bot_host'):
        old.execute('''INSERT INTO personas SELECT bot, 1, display_name, instructions FROM profiles
                       WHERE NOT EXISTS (SELECT 1 FROM personas WHERE personas.bot=profiles.bot)''')
    assert list(old.iterdump()) == before
    old.close()
    store = Control(tmp_path)
    store.register('crane', 'other', 'Writer')
    assert len(store.personas('crane')) == 1
    store.close()


def test_a_route_with_two_conversations_takes_no_message(store):
    store.add_external('heron', 'group')
    store.db.execute("INSERT INTO bots(bot,route,registration_id) VALUES('crane','group','id')")  # as a host without external routes could
    for expected in ({}, {'expected_bot': 'crane'}, {'expected_bot': 'heron'}):
        with pytest.raises(ValueError, match='ambiguous route'):
            store.accept('group', '1', 'from the group', **expected)
    assert store.pending('heron') is None and store.pending('crane') is None
    assert store.accept('room', '1', 'hi')['seq'] == 1


@pytest.mark.parametrize(('route', 'found'), [('room', True), ('group', True), ('group-2', False), ('other', False)])
def test_a_blocked_external_turn_is_retried_by_its_own_route_or_that_of_the_owner(store, route, found):
    store.register('crane', 'other')
    for name in ('group', 'group-2'):
        store.add_external('heron', name)
    store.accept('group', '1', 'hi')
    store.record_import('heron', 1, 'run-1')
    with nullcontext() if found else pytest.raises(ValueError, match='no matching blocked turn'):
        store.operator_retry('heron', route)
    assert store.pending('heron')['attempt'] == 1 + found
