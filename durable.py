"""S2: the level of four connections that write a unit database, read through the connections themselves.

database.sqlite_synchronous is in DeerFlow since 86e042760 (PR #9710). An older snapshot ignores the key, and this
drill then shows the levels that it leaves.
"""
import argparse
import os
import tempfile
from pathlib import Path

from demo import DrillPump
from fixtures import until
from host import BACKENDS, Host
from runtime import PLUGIN, SOURCE, checked

LEVEL = ', sqlite_synchronous: full'
MAGIC = b'SQLite format 3\0'


def databases(root):
    """Every SQLite file below a unit root, by its header."""
    found = set()
    for path in root.rglob('*'):
        if path.is_file() and not path.is_symlink():
            with path.open('rb') as file:
                if file.read(len(MAGIC)) == MAGIC:
                    found.add(str(path.relative_to(root)))
    return sorted(found)


def unset(backend):
    """The same unit without the setting, as the control."""
    class Unset(backend):
        def _brokered(self, env):
            return (*super()._brokered(env), (LEVEL, ''))

    return Unset


def boot(root, backend, bot):
    """One turn that writes a Run, its events, checkpoints, a memory fact and a workspace file. The unit stays up."""
    service = Host(root, idle=.2, pump=DrillPump)
    service.backend = backend
    try:
        service.execute('register', bot, 'chat')
        worker = service.pumps[bot]
        worker.barrier_timeout = 120
        worker.hold = True
        service.execute('send', 'chat', '1', 'remember cedar')
        until(lambda: service.store.receipt(bot, 1)['reply'] or worker.error, timeout=180)
        assert 'write_file: OK' in service.store.receipt(bot, 1)['reply'], service.execute('status')
        assert worker.draining.wait(60), service.execute('status')
        unit = worker.runtime
        levels = checked(unit.client.get('/api/bot-unit/sqlite', headers=unit.headers))
        assert set(levels) == {'application', 'checkpointer', 'store', 'sync-0'}, levels
        until(lambda: unit.sqlite)
        assert service.execute('status')[0]['sqlite'] == levels == unit.sqlite
        assert unit.client.get('/api/bot-unit/sqlite').status_code == 403  # the owner's session alone is not the host
        return levels, databases(unit.root)
    finally:
        service.pumps and service.pumps[bot].release.set()
        service.close()


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('backend', choices=['process', 'docker'])
    backend = BACKENDS[parser.parse_args().backend]
    assert (PLUGIN / 'config.yaml').read_text().count(LEVEL) == 1
    root = Path(tempfile.mkdtemp(prefix='.state-s2-', dir='.'))
    print(root, (SOURCE.parent / 'revision').read_text()[:9])

    levels, files = boot(root / 'full', backend, 'heron')
    print('sqlite_synchronous: full ->', levels)
    assert 'db/deerflow.db' in files
    print('SQLite files in the unit:', files)
    if not (SOURCE / 'packages/harness/deerflow/persistence/sqlite_durability.py').exists():
        assert (levels['application'], levels['sync-0']) == ('wal/normal', 'wal/normal'), levels
        raise SystemExit('this DeerFlow has no sqlite_synchronous: the key is ignored, and FULL is not in effect')
    assert set(levels.values()) == {'wal/full'}, levels

    control, _ = boot(root / 'unset', unset(backend), 'crane')
    print('setting removed      ->', control)
    assert (control['application'], control['sync-0']) == ('wal/normal', 'wal/normal'), control  # so the first answer came from the setting
    print('PASS')
