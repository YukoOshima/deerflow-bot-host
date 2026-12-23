"""Delete a Bot while it runs a turn, while it is stopped, and after its host died. A second Bot must survive."""
import argparse
import os
import secrets
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

from fixtures import ProbeRuntime, until
from host import BACKENDS, Host
from runtime import ROOT, checked


def holders(root, marker):
    return [str(path) for path in root.rglob('*') if path.is_file() and marker.encode() in path.read_bytes()]


def check_gone(host, marker, neighbour):
    until(lambda: 'heron' not in [row['bot'] for row in host.store.catalog()] or host.pumps['heron'].error, timeout=60)
    assert 'heron' not in [row['bot'] for row in host.store.catalog()], host.execute('status')
    assert not list((host.root / 'units').glob('heron*')) and not holders(host.root, marker)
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
    runtime = ProbeRuntime if backend == 'process' else BACKENDS[backend]
    marker, neighbour = 'heron-' + secrets.token_hex(8), 'crane-' + secrets.token_hex(8)

    def start(idle):
        host = Host(root, backend, idle=idle)
        host.backend = runtime
        return host

    host = start(idle=.2)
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
        check_gone(host, marker, neighbour)
        assert unit.boots == boots
        print('stopped: deleted without a wake')

        host.tick()
        host.execute('register', 'heron', 'chat')  # name and route are free again
        host.tick()
        host.execute('send', 'chat', '1', f'shell echo {marker}; sleep 40' if backend == 'cells' else f'hold-{marker}')
        unit = host.pumps['heron'].runtime
        until(lambda: host.store.receipt('heron', 1)['run_id'], timeout=60)
        path = f"/api/threads/bot-heron/runs/{host.store.receipt('heron', 1)['run_id']}"
        until(lambda: checked(unit.client.get(path))['status'] == 'running')
        host.execute('delete', 'heron')
        check_gone(host, marker, neighbour)
        assert unit.child is None
        print('running a turn: deleted')
    finally:
        host.close()

    # The host dies and leaves the Gateway behind.
    script = ("import sys, time; from pathlib import Path; import delete\n"
              "host = delete.Host(Path(sys.argv[1]), sys.argv[2], idle=600)\n"
              "host.execute('register', 'heron', 'chat'); host.execute('send', 'chat', '1', 'remember ' + sys.argv[3])\n"
              "print(delete.answered(host, 'heron', 1), host.pumps['heron'].runtime.child.pid, flush=True); time.sleep(600)")
    with subprocess.Popen([sys.executable, '-c', script, root, backend, marker], cwd=ROOT, stdout=subprocess.PIPE, text=True) as lost:
        line = next(line for line in lost.stdout if 'write_file' in line)
        lost.kill()
        assert lost.wait(timeout=10) == -signal.SIGKILL
    pid = int(line.split()[-1])
    os.kill(pid, 0)  # still running
    host = start(idle=.2)
    try:
        host.execute('delete', 'heron')
        check_gone(host, marker, neighbour)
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
