"""Remove the published objects of deleted Bots. See SNAPSHOTS.md."""
import sqlite3
import threading
import time

from bot_host.snapshots.object_store import Snapshots

SETTLE = 5
SWEEP_POLL = 1
SWEEP_FIRST = 60
SWEEP_LAST = 86400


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
