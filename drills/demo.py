"""Exercise the same control, pump and real Gateway used by the CLI."""
import argparse
import os
import secrets
import signal
import statistics
import tempfile
import threading
import time
from pathlib import Path

from bot_host.edge.host import BACKENDS, Host, Pump
from bot_host.units.runtime import checked


class DrillPump(Pump):
    barrier_timeout = 15

    def __init__(self, *args):
        super().__init__(*args)
        self.hold = False
        self.draining = threading.Event()
        self.release = threading.Event()
        self.attempts = []

    def before_stop(self):
        if self.hold:
            self.hold = False
            self.draining.set()
            if not self.release.wait(self.barrier_timeout):
                raise TimeoutError('drain barrier')

    def after_create(self, child, event, run_id):
        if event['event_id'] != 'crash':
            return
        self.attempts.append((child.pid, run_id))
        if len(self.attempts) == 1:
            child.kill()
            code = child.wait(timeout=5)
            row = self.store.catalog()[0]
            assert code == -signal.SIGKILL and self.store.pending(self.bot)['run_id'] is None
            assert row['ack'] == row['imported'] == event['seq']-1
            print(f"C SIGKILL pid={child.pid} created={run_id} import=ack={row['ack']}")


def exercise(host):
    host.execute('register', 'heron', 'chat')
    worker = host.pumps['heron']
    unit = worker.runtime
    store = host.store

    def wait_for(predicate):
        deadline = time.monotonic() + 160
        while not predicate():
            if worker.error or time.monotonic() > deadline:
                raise RuntimeError(host.execute('status'))
            time.sleep(.01)

    def stopped():
        wait_for(lambda: worker.phase == 'stopped')
        assert unit.status() == 'stopped' and unit.child is None

    def send(key, text):
        return host.execute('send', 'chat', key, text)['seq']

    def response(seq):
        wait_for(lambda: store.receipt('heron', seq)['reply'] is not None)
        return store.receipt('heron', seq)

    def verify_runs(count):
        runs = checked(unit.client.get('/api/threads/bot-heron/runs'))
        assert all(run['status'] == 'success' for run in runs)
        assert len(runs) == count
        assert {run['run_id'] for run in runs} == {store.receipt('heron', seq)['run_id'] for seq in range(1, count+1)}
        return len(runs)

    def verify_single_turn(receipt):
        path = f"/api/threads/bot-heron/runs/{receipt['run_id']}/messages"
        page = checked(unit.client.get(path))
        assert not page['has_more']
        assert [row['content']['type'] for row in page['data']] == ['human', 'ai']
        assert page['data'][-1]['content']['content'] == receipt['reply']

    value = secrets.token_hex(5)
    first = response(send('save', 'remember ' + value))
    print('A', first['reply'])
    assert 'write_file: OK' in first['reply']
    stopped()
    assert (unit.root / 'db/deerflow.db').stat().st_size
    note, = unit.root.glob('home/users/*/threads/bot-heron/user-data/workspace/note.txt')
    assert note.read_text() == f'File entry: {value}'
    print('A idle -> stopped; db and workspace retained')
    worker.hold = True
    second = response(send('read', 'recall'))
    print('A awake', second['reply'])
    assert unit.boots == 2 and f'Notebook preference: {value}' in second['reply'] and f'File entry: {value}' in second['reply']
    facts = checked(unit.client.get('/api/memory'))['facts']
    assert [fact['content'] for fact in facts] == ['Notebook preference: ' + value]
    verify_runs(2)

    wait_for(worker.draining.is_set)
    assert worker.phase == 'draining' and unit.status() == 'running'
    seq = send('during-drain', 'in flight')
    assert send('during-drain', 'in flight') == seq == 3
    assert store.catalog()[0]['ack'] == 2
    print('B draining ingress + redelivery: tail=3 ack=2')
    worker.release.set()
    third = response(seq)
    assert third['reply'] == 'Heron: in flight' and unit.boots == 3
    verify_single_turn(third)
    print('B', third['reply'], 'boots=3 total_runs=', verify_runs(3))

    fourth = response(send('crash', 'restart consumer'))
    killed, replacement = worker.attempts
    assert killed[0] != replacement[0] and killed[1] == replacement[1] == fourth['run_id']
    assert fourth['reply'] == 'Heron: restart consumer'
    verify_single_turn(fourth)
    print(f'C restarted pid={replacement[0]} same_run={replacement[1]} total_runs={verify_runs(4)}')
    print('C', fourth['reply'], store.catalog()[0])

    latency, rss = [], []
    for trial in range(1, 4):
        stopped()
        start = time.perf_counter()
        receipt = response(send(f'probe-{trial}', 'ping'))
        latency.append(time.perf_counter()-start)
        assert receipt['reply'] == 'Heron: ping' and unit.boots == 3+trial
        rss.append(unit.rss_mib())
        print(f'D trial={trial} cold={latency[-1]:.3f}s RSS={rss[-1]:.1f}MiB')
    print(f'D median cold={statistics.median(latency):.3f}s RSS={statistics.median(rss):.1f}MiB')
    print('PASS runs=', verify_runs(7), store.catalog()[0])
    stopped()


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('backend', choices=BACKENDS)
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix='.state-demo-', dir='.'))
    print(args.backend, root)
    service = Host(root, args.backend, idle=1.5, pump=DrillPump)
    try:
        exercise(service)
    finally:
        service.close()
