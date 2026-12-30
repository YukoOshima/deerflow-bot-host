"""Kill the actual single-worker Gateway; observe replay through the normal pump."""
import argparse
import os
import signal
import subprocess
import tempfile
import threading
from pathlib import Path

from bot_host.edge.host import BACKENDS, Pump
from bot_host.ledger.control import Control
from bot_host.units.runtime import DockerRuntime, checked
from drills.fixtures import until

RUNS = '/api/threads/bot-heron/runs'
TURN = {'bot': 'heron', 'seq': 1, 'thread': 'bot-heron', 'text': 'remember cedar'}


def effects(unit):
    facts = checked(unit.client.get('/api/memory'))['facts']
    files = list(unit.root.glob('home/users/*/threads/bot-heron/user-data/workspace/note.txt'))
    assert len(files) <= 1
    return [fact['content'] for fact in facts], files[0].read_text() if files else None


def kill(unit):
    if isinstance(unit, DockerRuntime):
        subprocess.run(['docker', 'kill', '--signal=KILL', unit.name], check=True, stdout=subprocess.DEVNULL)
        assert unit.child.wait(timeout=30) == 137
    else:
        unit.child.kill()
        assert unit.child.wait(timeout=10) == -signal.SIGKILL


def exercise(base, backend, boundary, before):
    root = base / boundary
    unit = BACKENDS[backend](root / 'heron')
    unit.provision()
    gate = unit.root / 'crash-gate'
    release = threading.Event()
    if boundary != 'K3':
        gate.write_text(boundary)
    completed = boundary == 'K3'
    expected = ('success', None) if completed else ('error', 'orphan_recovered')
    replay = []
    delivered = []

    class Ledger(Control):
        def record_import(self, *args, **kwargs):
            super().record_import(*args, **kwargs)
            if completed and not release.wait(60):
                raise TimeoutError('K3 import barrier')

        def send_once(self, bot, seq, *args, **kwargs):
            result = super().send_once(bot, seq, *args, **kwargs)
            if result.status == 'accepted':
                delivered.append(seq)
            return result

    class Observer(Pump):
        def attempt(self, event):
            if unit.boots == 2 and not replay:
                run, = checked(unit.client.get(RUNS))
                assert run['run_id'] == original and (run['status'], run['stop_reason']) == expected
                assert effects(unit) == initial
                body = TURN if before else dict(TURN, attempt=1)
                same = checked(unit.client.post('/api/bot-unit/admit', json=body, headers=unit.headers))
                assert same['run_id'] == original and (same['status'], same['stop_reason']) == expected
                assert len(checked(unit.client.get(RUNS))) == 1
                replay.append(original)
            if event['seq'] == 2:
                assert delivered == [1] and store.catalog()[0]['ack'] == 1
            return super().attempt(event)

    store = Ledger(root)
    store.register('heron', 'chat')
    store.accept('chat', 'first', TURN['text'])
    assert before == ('attempt' not in store.pending('heron')), 'see RESULTS.md for the fdd332a baseline'
    worker = Observer(store, 'heron', unit, 300)
    worker.start()
    try:
        until(lambda: unit.boots == 1 and worker.phase == 'busy', 120)
        if not completed:
            until((unit.root / 'waiting').exists, 60)
        if boundary != 'K0':
            until(lambda: store.pending('heron')['run_id'])
        if completed:
            until(lambda: checked(unit.client.get(RUNS))[0]['status'] == 'success', 60)
        run, = checked(unit.client.get(RUNS))
        original = run['run_id']
        assert run['status'] == ('success' if completed else 'running')
        assert store.pending('heron')['run_id'] == (None if boundary == 'K0' else original)
        assert store.accept('chat', 'second', 'next')['seq'] == 2
        initial = effects(unit)
        fact, note = 'Notebook preference: cedar', 'File entry: cedar'
        assert initial == ([fact] if boundary in ('K2', 'K3') else [], note if completed else None), initial
        assert not delivered and store.catalog()[0]['ack'] == 0
        gate.unlink(missing_ok=True)
        kill(unit)
        release.set()
        if before:
            worker.join(60)
            assert worker.phase == 'blocked' and not delivered
            row = store.catalog()[0]
            assert (row['tail'], row['imported'], row['ack']) == (2, int(boundary != 'K0'), 0)
            worker = Observer(store, 'heron', unit, 300)
            worker.start()
        until(lambda: not worker.is_alive() or (worker.phase == 'idle' and store.catalog()[0]['ack'] == 2), 180)
        row = store.catalog()[0]
        marks = row['tail'], row['imported'], row['ack']
        assert replay == [original] and unit.boots == 2, worker.error
        log = unit.log.read_text()
        assert log.count(f'Run {original}: streaming with modes') == 1
        prefix = f'{backend} {boundary} restart={expected[0]}/{expected[1]} same_key=reused phase={worker.phase} marks={marks}'
        if before and not completed:
            assert worker.phase == 'blocked' and marks == (2, 1, 0) and not delivered
            assert store.pending('heron')['run_id'] == original
            print(prefix, 'stalled')
            return
        assert worker.phase == 'idle' and marks == (2, 2, 2) and delivered == [1, 2], worker.error
        first, second = (store.receipt('heron', seq) for seq in (1, 2))
        if not before:
            assert first['attempt'] == (1 if completed else 2) and second['attempt'] == 1
        assert 'write_file: OK' in first['reply'] and second['reply'] == 'Heron: next', first['reply']
        assert ('Duplicate fact' if boundary == 'K2' else '"status": "added"') in first['reply']
        assert (first['run_id'] == original) == completed and second['run_id'] != first['run_id']
        runs = checked(unit.client.get(RUNS))
        statuses = {run['run_id']: run['status'] for run in runs}
        assert len(runs) == (2 if completed else 3) and statuses == {
            original: expected[0], first['run_id']: 'success', second['run_id']: 'success'}
        facts, content = effects(unit)
        print(prefix, 'ack_order=', delivered, 'runs=', ['success'] if completed else ['error', 'success'],
              'facts=', len(facts), 'file=', content, 'reply=', first['reply'])
        assert facts == [fact] and content == note
    finally:
        release.set()
        (unit.root / 'release').touch()
        worker.shutdown.set()
        worker.join()
        store.close()


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('backend', choices=BACKENDS)
    parser.add_argument('--before', action='store_true', help='assert the original pump behaviour on fdd332a')
    args = parser.parse_args()
    base = Path(tempfile.mkdtemp(prefix='.state-crash-', dir='.'))
    print(args.backend, base)
    for boundary in ('K0', 'K1', 'K2', 'K3'):
        exercise(base, args.backend, boundary, args.before)
