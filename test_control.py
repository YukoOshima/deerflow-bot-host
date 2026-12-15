import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from control import Control, Delivery
from runtime import ProcessRuntime, exclusive


@pytest.fixture
def store(tmp_path):
    control = Control(tmp_path)
    control.register('heron', 'room')
    yield control
    control.close()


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
    assert second.send_once('heron', 1, 'room', 'OK') == Delivery('accepted', 'local:heron:1')
    second.close()
    third = Control(tmp_path)
    assert third.pending('heron')['seq'] == 2
    assert third.catalog()[0] == {'bot': 'heron', 'route': 'room', 'tail': 2, 'imported': 1, 'ack': 1, 'alarm': None}
    third.record_import('heron', 2, 'run-b')
    third.send_once('heron', 2, 'room', 'done')
    assert third.pending('heron') is None
    third.close()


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


def test_original_route_only_and_unknown(store):
    store.accept('room', 'a', 'msg')
    store.record_import('heron', 1, 'run-a')
    assert store.send_once('heron', 1, 'wrong', 'OK').status == 'rejected_before_send'
    store.db.execute('PRAGMA query_only=ON')
    assert store.send_once('heron', 1, 'room', 'OK').status == 'unknown'
    store.db.execute('PRAGMA query_only=OFF')
    assert store.catalog()[0]['ack'] == 0
    first = store.send_once('heron', 1, 'room', 'OK')
    assert first == store.send_once('heron', 1, 'room', 'OK')
    assert store.send_once('heron', 1, 'room', 'changed').status == 'rejected_before_send'
    assert store.receipt('heron', 1)['reply'] == 'OK'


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
