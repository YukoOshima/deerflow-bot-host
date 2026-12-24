"""Delete a Bot while it runs a turn, while it is stopped, and after its host died. A second Bot must survive."""
import argparse
import os
import secrets
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import cells
from fixtures import until
from host import BACKENDS, Host
from runtime import ROOT, docker


def holders(root, marker):
    return [str(path) for path in root.rglob('*') if path.is_file() and marker.encode() in path.read_bytes()]


def leftovers(unit):
    """What Docker still has for this unit. Asked here, not through the code under test."""
    labels = [unit.label, 'bot.unit=' + cells.scope(unit.root)] if hasattr(unit, 'label') else []
    return [found for label in labels for found in (docker('ps', '-aq', '--filter', 'label=' + label),
                                                    docker('network', 'ls', '-q', '--filter', 'label=' + label)) if found]


def check_gone(host, unit, marker, neighbour):
    until(lambda: 'heron' not in [row['bot'] for row in host.store.catalog()] or host.pumps['heron'].error, timeout=60)
    assert 'heron' not in [row['bot'] for row in host.store.catalog()], host.execute('status')
    assert not list((host.root / 'units').glob('heron*')) and not holders(host.root, marker)
    assert not leftovers(unit), leftovers(unit)
    try:
        host.execute('send', 'chat', 'late', 'late')
    except ValueError as error:
        assert 'unknown route' in str(error)
    else:
        raise AssertionError('ingress after delete')
    assert holders(host.root, neighbour)


def answered(host, bot, seq):
    until(lambda: host.pumps[bot].error or host.store.receipt(bot, seq)['reply'], timeout=90)
    return host.store.receipt(bot, seq)['reply']


def drill(backend):
    root = Path(tempfile.mkdtemp(prefix='.state-delete-', dir='.')).resolve()
    marker, neighbour = 'heron-' + secrets.token_hex(8), 'crane-' + secrets.token_hex(8)

    host = Host(root, backend, idle=.2)
    try:
        host.execute('register', 'crane', 'other')
        host.execute('send', 'other', '1', 'remember ' + neighbour)
        assert 'write_file: OK' in answered(host, 'crane', 1)

        host.execute('register', 'heron', 'chat')
        host.execute('send', 'chat', '1', 'remember ' + marker)
        assert 'write_file: OK' in answered(host, 'heron', 1)
        until(lambda: host.pumps['heron'].phase == 'stopped', timeout=60)
        host.tick()
        assert holders(root, marker)
        boots = host.pumps['heron'].runtime.boots
        unit = host.pumps['heron'].runtime
        host.execute('delete', 'heron')
        check_gone(host, unit, marker, neighbour)
        assert unit.boots == boots
        print('stopped: deleted without a wake')

        host.tick()
        host.execute('register', 'heron', 'chat')  # name and route are free again
        host.tick()
        unit = host.pumps['heron'].runtime
        if backend == 'cells':
            command, reached = f'shell echo {marker} > /mnt/user-data/workspace/waiting; sleep 40', '**/workspace/waiting'
        else:  # the model call waits for a file that never comes, for 45 seconds
            unit.provision()
            (unit.root / 'crash-gate').write_text('K1')
            command, reached = f'remember {marker}', 'waiting'
        host.execute('send', 'chat', '1', command)
        until(lambda: list(unit.root.glob(reached)), timeout=90)
        assert host.pumps['heron'].phase == 'busy' and (backend == 'process' or leftovers(unit))
        started = time.monotonic()
        host.execute('delete', 'heron')
        check_gone(host, unit, marker, neighbour)
        took = time.monotonic() - started
        assert unit.child is None and took < 20, took
        print(f'running a turn: deleted after {took:.1f}s, the turn needs 40s')
    finally:
        host.close()

    # The host dies and leaves the Gateway behind.
    script = ("import sys, time; from pathlib import Path; import delete\n"
              "host = delete.Host(Path(sys.argv[1]), sys.argv[2], idle=600)\n"
              "host.execute('register', 'heron', 'chat'); host.execute('send', 'chat', '1', sys.argv[3])\n"
              "print(delete.answered(host, 'heron', 1), host.pumps['heron'].runtime.child.pid, flush=True); time.sleep(600)")
    command = f'shell echo {marker}' if backend == 'cells' else f'remember {marker}'  # leaves a cell behind, too
    with subprocess.Popen([sys.executable, '-c', script, root, backend, command], cwd=ROOT, stdout=subprocess.PIPE, text=True) as lost:
        line = next(line for line in lost.stdout if marker in line or 'write_file' in line)
        lost.kill()
        assert lost.wait(timeout=10) == -signal.SIGKILL
    pid = int(line.split()[-1])
    os.kill(pid, 0)  # still running
    host = Host(root, backend, idle=.2)
    try:
        unit = BACKENDS[backend](root / 'units/heron')
        assert backend != 'cells' or len(leftovers(unit)) == 4  # Gateway, cell and both networks
        host.execute('delete', 'heron')
        check_gone(host, unit, marker, neighbour)
        assert subprocess.run(['ps', '-p', str(pid)], stdout=subprocess.DEVNULL, check=False).returncode
        print('host lost: orphaned Gateway ended, Bot deleted')
        host.execute('send', 'other', '2', 'recall')
        assert neighbour in answered(host, 'crane', 2)
        print('PASS', backend, 'neighbour kept its memory and workspace')
        host.execute('delete', 'crane')
        until(lambda: not host.store.catalog(), timeout=60)
        assert not holders(root, neighbour)
    finally:
        host.close()


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('backend', choices=BACKENDS)
    drill(parser.parse_args().backend)
