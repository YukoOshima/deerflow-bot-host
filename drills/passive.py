"""Compare TERM and KILL with exactly one debounced extraction, then reboot."""
import os
import signal
import tempfile
import time
from pathlib import Path

from bot_host.units.runtime import checked
from drills.fixtures import ProbeRuntime, turn, until


def exercise(root, kill):
    unit = ProbeRuntime(root)
    unit.passive = True
    unit.provision()
    log = unit.log
    path = '/api/threads/passive/runs'
    try:
        unit.attach_volume()
        unit.resume()
        checked(unit.client.post('/api/threads', json={'thread_id': 'passive'}, headers=unit.headers))
        start = time.monotonic()
        checked(unit.client.post(path + '/wait', json=turn('I prefer cedar notebooks'), headers=unit.headers))
        run, = checked(unit.client.get(path))
        assert run['status'] == 'success'
        until(lambda: 'Memory update queued for thread passive, queue size: 1' in log.read_text())
        assert not checked(unit.client.get('/api/memory'))['facts']
        assert 'Processing 1 queued memory updates' not in log.read_text()
        assert time.monotonic() - start < 30
        child = unit.child
        if kill:
            child.kill()
            assert child.wait(timeout=10) == -signal.SIGKILL
        unit.pause()
        shutdown = log.read_text()
        flushed = 'Memory queue flush completed' in shutdown
        assert flushed != kill
        assert ('Memory update batch done: 1 succeeded, 0 failed' in shutdown) != kill
        unit.attach_volume()
        unit.resume()
        assert checked(unit.client.get(path))[0]['run_id'] == run['run_id']
        facts = [fact['content'] for fact in checked(unit.client.get('/api/memory'))['facts']]
        print(root.name, 'pending=1 before=[] flush=', flushed, 'restart=', facts)
        assert facts == ([] if kill else ['User prefers cedar notebooks'])
    finally:
        unit.pause()


if __name__ == '__main__':
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix='.state-memory-', dir='.'))
    print(root)
    exercise(root / 'term', False)
    exercise(root / 'kill', True)
