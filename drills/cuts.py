"""Cuts that gates 2 and 4 of DeerFlow #9332 name and the first drills did not make.

P: the consumer is killed before the admission request leaves. S: the Gateway is killed during the first sign-in,
before and after the account of the host exists. W: a one-shot alarm wakes a stopped unit after a host restart.
W2: the alarm falls due while the host is down. L, Docker only: the client dies before the container.
"""
import argparse
import os
import signal
import subprocess
import tempfile
import time
from pathlib import Path

import httpx

from bot_host.edge.host import BACKENDS, Host
from bot_host.units.runtime import checked
from drills.demo import DrillPump
from drills.fixtures import until

RUNS = '/api/threads/bot-heron/runs'


class Early(DrillPump):
    """Kills the first consumer while it still waits for its job."""

    def before_send(self, child, event):
        self.attempts.append(child.pid)
        if len(self.attempts) == 1:
            child.kill()
            assert child.wait(timeout=5) == -signal.SIGKILL


def interrupted(backend, cut):
    """A unit whose Gateway is killed at the first sign-in: `before` or `after` the request that creates the account."""
    class Interrupted(backend):
        def _sign_in(self):
            post = self.client.post

            def create(url, **arguments):
                if 'json' not in arguments or not cut:  # the login is a form; the account is created with JSON
                    return post(url, **arguments)
                if cut.pop() == 'after':
                    checked(post(url, **arguments))
                self.kill()
                self.child.wait(timeout=60)
                raise httpx.ConnectError('the Gateway was killed at the first sign-in')

            self.client.post = create
            super()._sign_in()

    return Interrupted


def serve(root, backend, pump=DrillPump):
    service = Host(root, backend, idle=.2, pump=pump)
    # A host that starts on a used root starts the units of its Bots at once. They must be of this backend.
    assert all(isinstance(worker.runtime, backend) for worker in service.pumps.values())
    return service


def keep(service):
    """Hold the unit of the next turn up after its reply, so that its Runs can be read."""
    worker = service.pumps['heron']
    worker.barrier_timeout, worker.hold = 120, True


def answer(service, seq, timeout=180):
    worker = service.pumps['heron']
    until(lambda: service.store.receipt('heron', seq)['reply'] or worker.error, timeout=timeout)
    assert not worker.error, worker.error
    return service.store.receipt('heron', seq)


def runs(service):
    worker = service.pumps['heron']
    assert worker.draining.wait(60), service.execute('status')
    found = checked(worker.runtime.client.get(RUNS))
    worker.release.set()
    return found


def pre_send(base, backend):
    service = serve(base / 'pre-send', backend, Early)
    try:
        service.execute('register', 'heron', 'chat')
        keep(service)
        service.execute('send', 'chat', '1', 'ping')
        receipt = answer(service, 1)
        first, second = service.pumps['heron'].attempts
        run, = runs(service)
        assert receipt['reply'] == 'Heron: ping' and receipt['attempt'] == 1 and receipt['run_id'] == run['run_id'] and first != second
        print(f'P consumer {first} killed before it had the job; consumer {second} sent attempt 1: 1 Run, 1 reply')
    finally:
        service.pumps and service.pumps['heron'].release.set()
        service.close()


def sign_in(base, backend, when):
    root, cut = base / f'sign-in-{when}', [when]
    service = serve(root, interrupted(backend, cut))
    try:
        service.execute('register', 'heron', 'chat')
        worker = service.pumps['heron']
        service.execute('send', 'chat', '1', 'ping')
        until(lambda: not worker.is_alive(), timeout=180)
        row, = service.execute('status')
        assert not cut and row['phase'] == 'blocked' and 'killed at the first sign-in' in row['error'], row
        assert (row['tail'], row['imported'], row['ack']) == (1, 0, 0) and worker.runtime.status() == 'stopped'
    finally:
        service.close()
    service = serve(root, backend)  # the operator read the error and started the host again
    try:
        keep(service)
        receipt = answer(service, 1)
        run, = runs(service)
        assert receipt['reply'] == 'Heron: ping' and receipt['attempt'] == 1 and receipt['run_id'] == run['run_id']
        print(f'S Gateway killed {when} the account existed: blocked, then 1 Run and 1 reply after a host restart')
    finally:
        service.pumps and service.pumps['heron'].release.set()
        service.close()


def alarm(base, backend, *, overdue=False):
    root = base / ('overdue' if overdue else 'alarm')
    service = serve(root, backend)
    try:
        service.execute('register', 'heron', 'chat')
        worker = service.pumps['heron']
        service.execute('send', 'chat', '1', 'remember cedar')
        assert 'write_file: OK' in answer(service, 1)['reply']
        until(lambda: worker.phase == 'stopped' and worker.runtime.status() == 'stopped', timeout=120)
        service.execute('alarm', 'heron', 'reminder', '5', 'recall')
        due = service.store.catalog()[0]['alarm']
    finally:
        service.close()  # the alarm is in control.db only, and no unit runs
    assert time.time() < due, 'the alarm fell due before the host stopped; raise its delay'
    if overdue:
        until(lambda: time.time() >= due)
    service = serve(root, backend)
    try:
        keep(service)
        row, = service.store.catalog()
        if overdue:
            assert row['alarm'] is None and row['tail'] == 2
        else:
            assert row['alarm'] == due and row['tail'] == 1
            until(lambda: service.tick() or service.store.catalog()[0]['tail'] == 2, timeout=30)
        assert time.time() >= due and service.store.catalog()[0]['alarm'] is None
        receipt = answer(service, 2)
        assert receipt['source'] == 'alarm' and receipt['event_id'] == 'reminder'
        assert 'Notebook preference: cedar' in receipt['reply'] and 'File entry: cedar' in receipt['reply'], receipt['reply']
        native = runs(service)
        assert len(native) == 2 and service.pumps['heron'].runtime.boots == 1
        assert {run['run_id'] for run in native if run['status'] == 'success'} == {
            service.store.receipt('heron', 1)['run_id'], receipt['run_id']}
    finally:
        service.pumps and service.pumps['heron'].release.set()
        service.close()

    service = serve(root, backend)
    try:
        service.tick()
        row, = service.store.catalog()
        assert (row['tail'], row['imported'], row['ack'], row['alarm']) == (2, 2, 2, None)
        assert service.store.pending('heron') is None and service.store.receipt('heron', 2) == receipt
        assert service.pumps['heron'].runtime.boots == 0
        print('W2 overdue' if overdue else 'W scheduled', 'alarm woke once, no replay after restart:', receipt['reply'])
    finally:
        service.close()


def client_lost(base, backend):
    service = serve(base / 'client', backend)
    try:
        service.execute('register', 'heron', 'chat')
        worker = service.pumps['heron']
        keep(service)
        service.execute('send', 'chat', '1', 'ping')
        assert answer(service, 1)['reply'] == 'Heron: ping' and worker.draining.wait(60)
        unit = worker.runtime
        listing = ['docker', 'ps', '-aq', '--filter', f'name=^/{unit.name}$']
        unit.child.kill()  # the client only
        unit.child.wait(timeout=10)
        assert subprocess.check_output(listing, text=True).strip() and unit.status() == 'exited'
        worker.release.set()  # the idle stop goes on, with a client that has ended
        until(lambda: worker.phase == 'stopped' or worker.error, timeout=180)
        assert not worker.error and not subprocess.check_output(listing, text=True).strip(), worker.error
        service.execute('send', 'chat', '2', 'again')
        assert answer(service, 2)['reply'] == 'Heron: again' and unit.boots == 2
        print('L client killed while its container ran: the stop ended the container, and the next message woke a new one')
    finally:
        service.pumps and service.pumps['heron'].release.set()
        service.close()


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('backend', choices=['process', 'docker'])
    name = parser.parse_args().backend
    base = Path(tempfile.mkdtemp(prefix='.state-cuts-', dir='.'))
    print(name, base)
    pre_send(base, BACKENDS[name])
    sign_in(base, BACKENDS[name], 'before')
    sign_in(base, BACKENDS[name], 'after')
    alarm(base, BACKENDS[name])
    alarm(base, BACKENDS[name], overdue=True)
    if name == 'docker':
        client_lost(base, BACKENDS[name])
    print('PASS')
