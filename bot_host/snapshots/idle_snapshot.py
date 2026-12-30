"""Publish an epoch snapshot after an idle stop, in a child process that the host can end at any time. See SNAPSHOTS.md."""
import importlib.util
import json
import os
import re
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from bot_host import process
from bot_host.snapshots.object_store import Snapshots
from bot_host.snapshots.unit_snapshot import check_archive, publish_unit
from bot_host.units.runtime import DockerRuntime, exclusive

TIMEOUT = 1800
POLL = .1
END_GRACE = 10
SETTLE = 5
COMMITS = 3
PUBLISHERS = 2
MOST_PUBLISHERS = 16
ARCHIVE = 'snapshot.tar'
SWEEP_POLL = 1
SWEEP_FIRST = 60
SWEEP_LAST = 86400


def configured(backend):
    """The bucket and endpoint of idle snapshots, or None. Bad or unsupported settings must stop the host."""
    choice = os.environ.get('BOT_SNAPSHOT_ON_IDLE', '')
    if choice in ('', '0'):
        return None
    if choice != '1':
        raise ValueError('BOT_SNAPSHOT_ON_IDLE must be 0 or 1')
    if backend != 'kubernetes' and issubclass(backend, DockerRuntime):
        raise ValueError('BOT_SNAPSHOT_ON_IDLE supports the process and kubernetes backends only')
    bucket = os.environ.get('BOT_SNAPSHOT_BUCKET', '').strip()
    if not bucket:
        raise ValueError('BOT_SNAPSHOT_ON_IDLE requires BOT_SNAPSHOT_BUCKET')
    endpoint = os.environ.get('BOT_SNAPSHOT_ENDPOINT') or None
    Snapshots(bucket, 'bots/check/', endpoint)
    if importlib.util.find_spec('boto3') is None:
        raise ValueError('BOT_SNAPSHOT_ON_IDLE requires boto3; see requirements-storage.txt')
    return bucket, endpoint


def publisher_limit():
    """How many Bots of one host publish at the same time. A bad value must stop the host."""
    choice = os.environ.get('BOT_SNAPSHOT_PUBLISHERS') or str(PUBLISHERS)
    if not re.fullmatch('[0-9]{1,2}', choice) or not 1 <= int(choice) <= MOST_PUBLISHERS:
        raise ValueError(f'BOT_SNAPSHOT_PUBLISHERS must be a whole number from 1 to {MOST_PUBLISHERS}')
    return int(choice)


def purge(binding):
    """Remove every object of a deleted Bot. The second sweep finds a request that S3 finished after its publisher ended."""
    storage = Snapshots(binding['bucket'], f'bots/{binding["unit"]}/', binding['endpoint'])
    storage.purge()
    time.sleep(SETTLE)
    storage.purge()


class RetiredSweeper(threading.Thread):
    """Keep the prefixes of deleted Bots empty, one at a time, until an operator retires their records.

    S3 names no time after which an upload can no longer land, so a clean sweep only makes the next one later.
    The schedule lives in memory: a new host sweeps every record once and is immune to a changed clock.
    """

    def __init__(self, store):
        super().__init__(name='retired snapshot sweeper', daemon=True)
        self.store = store
        self.shutdown = threading.Event()
        self.schedule = {}

    def run(self):
        while not self.shutdown.is_set():
            if not self.step():
                self.shutdown.wait(SWEEP_POLL)

    def step(self):
        """Sweep the record that is due longest. False: nothing is due, or the ledger cannot be read."""
        try:
            records = {record['unit']: record for record in self.store.retired_snapshots()}
        except sqlite3.Error as error:
            if not self.shutdown.is_set():
                print(f'retired snapshots: cannot read the records: {error}', flush=True)
            return False
        self.schedule = {unit: plan for unit, plan in self.schedule.items() if unit in records}
        unit = min(records, key=self._due, default=None)
        if unit is None or self._due(unit) > time.monotonic():
            return False
        self._sweep(records[unit])
        return True

    def _due(self, unit):
        return self.schedule[unit]['due'] if unit in self.schedule else 0

    def _sweep(self, record):
        """Use the recorded bucket and endpoint only. `Snapshots` turns every storage error into a RuntimeError."""
        unit, failure = record['unit'], None
        try:
            Snapshots(record['bucket'], f'bots/{unit}/', record['endpoint']).purge()
            self.store.record_sweep(unit)
        except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
            failure = f'{type(error).__name__}: {error}'[:500]
            if not self.shutdown.is_set():
                print(f'retired snapshots {unit}: sweep failed: {failure!r}', flush=True)
        previous = self.schedule.get(unit)
        repeated = previous and bool(previous['error']) == bool(failure)
        delay = min(previous['delay'] * 2, SWEEP_LAST) if repeated else SWEEP_FIRST
        self.schedule[unit] = {'due': time.monotonic() + delay, 'delay': delay, 'error': failure}

    def report(self):
        """The records, with the error of the last sweep in this host process."""
        schedule = self.schedule
        return [{**record, 'error': schedule.get(record['unit'], {}).get('error')} for record in self.store.retired_snapshots()]


class Line:
    """Admit Bots to a limited number of places in the order of their arrival. The first `limit` tickets hold the places."""

    def __init__(self, limit):
        self.limit = limit
        self.lock = threading.Lock()
        self.tickets = []

    @contextmanager
    def place(self, cancelled):
        """Wait for a place and keep it until the block ends. Yields False when the wait was cancelled."""
        ticket = object()
        with self.lock:
            self.tickets.append(ticket)
        try:
            while not (admitted := self._admits(ticket)) and not cancelled():
                time.sleep(POLL)
            yield admitted
        finally:
            with self.lock:
                self.tickets.remove(ticket)

    def _admits(self, ticket):
        with self.lock:
            return self.tickets.index(ticket) < self.limit


class IdleSnapshots:
    def __init__(self, store, target, limit):
        self.store, self.target, self.line = store, target, Line(limit)

    def take(self, bot, unit, drained, cancelled, admitted):
        """Try once to back up a unit that just stopped. Returns the state for `status`; the Bot sleeps in every case.

        `admitted` is called when the wait for other publishers is over. It returns a reason to skip this snapshot, or None.
        """
        try:
            if drained is None and unit.needs_drain:
                return self._report(bot, 'skipped', 'this DeerFlow has no drain API, so nothing shows that its work was finished')
            if drained not in (None, 'drained'):
                return self._report(bot, 'skipped', f'drain ended with {drained}')
            if reason := unit.unquiesced():
                return self._report(bot, 'skipped', reason)
            return self._wait_and_back_up(bot, unit, cancelled, admitted)
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, sqlite3.Error, subprocess.SubprocessError) as error:
            return self._report(bot, 'failed', error)

    def _wait_and_back_up(self, bot, unit, cancelled, admitted):
        """A waiting Bot has no lock, no scratch directory and no plan, so a wake or a delete finds nothing to undo."""
        def unwanted():
            return cancelled() or self.store.pending(bot) is not None

        with self.line.place(unwanted) as granted:
            if not granted or cancelled():
                return 'interrupted'
            if reason := admitted():
                return self._report(bot, 'skipped', reason)
            return self._back_up(bot, unit, unwanted)

    def _back_up(self, bot, unit, unwanted):
        """Plan only now: what was true when the Bot joined the line can have changed."""
        plan = self.store.plan_snapshot(bot, *self.target)
        if not plan:
            return 'superseded'
        manifest = self._publish(unit, plan, unwanted)
        if not manifest:
            return 'interrupted'
        for attempt in range(COMMITS):
            if self.store.record_snapshot(bot, plan, manifest):
                return 'stored'
            following = self.store.plan_snapshot(bot, *self.target)
            if not following or (following['unit'], following['epoch']) != (plan['unit'], plan['epoch']):
                break
            plan = following
        return 'superseded'

    @staticmethod
    def _report(bot, state, reason):
        """The reason can name files that the unit chose, so it goes to the host log and not into `status`."""
        print(f'{bot}: snapshot {state}: {str(reason)[:500]!r}', flush=True)
        return state

    def _publish(self, unit, plan, cancelled):
        """Return the manifest, or None when the publication was cancelled. No publisher is left in either case."""
        unit.clear_scratch()
        unit.scratch.mkdir(mode=0o700)
        try:
            return self._work('unit', unit, plan, cancelled)
        finally:
            unit.clear_scratch()

    def _work(self, task, unit, plan, cancelled):
        """Do one task of `TASKS` in a child process. Returns its result, or None when it was cancelled."""
        job = {'task': task, 'root': str(unit.root), 'scratch': str(unit.scratch), 'unit': plan['unit'], 'epoch': plan['epoch'],
               'bucket': self.target[0], 'endpoint': self.target[1]}
        child = subprocess.Popen(process.command('bot_host.snapshots.idle_snapshot'), stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, start_new_session=True, bufsize=0)
        try:
            return self._follow(child, job, cancelled)
        finally:
            self._end(child)

    @staticmethod
    def _follow(child, job, cancelled):
        child.stdin.write(json.dumps(job).encode() + b'\n')
        deadline = time.monotonic() + TIMEOUT
        while child.poll() is None:
            if cancelled():
                return None
            if time.monotonic() >= deadline:
                raise RuntimeError(f'the publication exceeded {TIMEOUT} seconds')
            time.sleep(POLL)
        answer = child.stdout.read()
        if child.returncode or not answer:
            raise RuntimeError(f'the publisher ended with {child.returncode}')
        result = json.loads(answer)
        if 'error' in result:
            raise RuntimeError(result['error'])
        return result['result']

    @staticmethod
    def _end(child):
        """End the publisher. One that ignores SIGTERM is killed; one that survives both keeps its locks and blocks the Bot."""
        try:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=END_GRACE)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=END_GRACE)
        finally:
            child.stdin.close()
            child.stdout.close()


def follow_host():
    """End this publisher when its host is gone. The host keeps the other end of stdin open and writes nothing more."""
    os.read(0, 1)
    os.kill(os.getpid(), signal.SIGTERM)


def back_up_unit(snapshots, job):
    return publish_unit(snapshots, Path(job['root']), job['unit'], job['epoch'], Path(job['scratch']))


def probe_bucket(snapshots, job):
    """Fail before anything is prepared if the bucket does not answer a read."""
    snapshots.published(job['epoch'])
    return True


def back_up_archive(snapshots, job):
    """Publish the archive that a maintenance Pod built. The lock of the unit makes the next host wait for the end of this process."""
    scratch = Path(job['scratch'])
    archive = scratch / ARCHIVE
    with exclusive(Path(job['root']).with_suffix('.lock')):
        check_archive(archive, job['unit'], job['epoch'], scratch)
        return snapshots.publish(job['epoch'], archive)


TASKS = {'unit': back_up_unit, 'probe': probe_bucket, 'archive': back_up_archive}


def main():
    for ending in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(ending, lambda number, frame: sys.exit(128 + number))
    job = json.loads(sys.stdin.readline())
    threading.Thread(target=follow_host, daemon=True).start()
    snapshots = Snapshots(job['bucket'], f'bots/{job["unit"]}/', job['endpoint'])
    try:
        result = {'result': TASKS[job['task']](snapshots, job)}
    except (OSError, ValueError, RuntimeError) as error:
        result = {'error': f'{type(error).__name__}: {error}'[:500]}
    print(json.dumps(result), flush=True)


if __name__ == '__main__':
    main()
