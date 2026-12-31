"""Gate 3 of DeerFlow #9332: a Gateway that outlives its host, in the middle of a turn that writes.

The next host does not get the volume while the old Gateway holds it, and nothing that the old boot holds is
worth anything at the new broker. Process backend only.
"""
import json
import os
import re
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import ExitStack, closing
from pathlib import Path

import httpx

from bot_host.edge.host import Host
from bot_host.units.runtime import ProcessRuntime
from drills.fake_target import TOKEN, Target
from drills.fixtures import until


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def drill():
    root = Path(tempfile.mkdtemp(prefix='.state-stale-', dir='.'))  # relative: a Unix socket path is short
    keys = Path(tempfile.mkdtemp(prefix='bot-token-'))
    (keys / 'token').write_text(TOKEN)
    target, base = Target(), [sys.executable, 'host.py', '--root', str(root), '--idle', '300']
    target.patience = 600  # the hold ends with the release below, not with time on a slow machine
    with (root / 'host.log').open('a') as log:
        first = subprocess.Popen([*base, 'serve'], stdout=log, stderr=log)
    service, orphan = None, ProcessRuntime(root.resolve() / 'units/heron')

    def bot(*command):
        done = subprocess.run([*base, *command], check=False, capture_output=True, text=True, timeout=20)
        if done.returncode:
            raise RuntimeError(done.stdout + done.stderr)
        return json.loads(done.stdout)

    def write(url, key, content):
        return httpx.post(url, json={'resource': 'tracker/issue-9', 'content': content}, timeout=10, trust_env=False,
                          headers={'Authorization': 'Bearer ' + key})

    try:
        until(lambda: first.poll() is not None or (root / 'control.sock').exists(), timeout=30)
        bot('register', 'heron', 'chat')
        bot('grant', 'heron', 'tracker', target.url, str(keys / 'token'))
        bot('send', 'chat', 'm1', 'post tracker/issue-7 first')
        assert '"status": "accepted"' in until(lambda: bot('receipt', 'heron', '1')['reply'], timeout=120)
        target.script.append('hold')
        target.arrived.clear()
        bot('send', 'chat', 'm2', 'post tracker/issue-7 second')
        assert target.arrived.wait(120) and len(target.seen) == 2
        gateway = int((root / 'units/heron/.writer').read_text())
        environment = subprocess.check_output(['ps', 'eww', '-o', 'command=', '-p', str(gateway)], text=True)
        key, url = (re.search(rf'\b{name}=(\S+)', environment)[1] for name in ('WRITE_KEY', 'WRITE_URL'))
        with closing(sqlite3.connect(f'file:{root}/control.db?mode=ro', uri=True)) as ledger:
            boot, imported, ack = ledger.execute('SELECT boot,imported,ack FROM bots').fetchone()
        assert boot and (imported, ack) == (2, 1)

        first.send_signal(signal.SIGKILL)  # the host is gone in the turn; its Gateway goes on
        first.wait()
        target.release.set()
        (root / 'control.sock').unlink(missing_ok=True)
        assert alive(gateway)
        try:
            write(url, key, 'to the broker of the dead host')
            raise AssertionError('the broker of the dead host answered')
        except httpx.TransportError:
            pass

        service = Host(root, idle=.2)  # the next host, in this process
        worker = service.pumps['heron']
        until(lambda: not worker.is_alive(), timeout=60)
        row, = service.execute('status')
        assert row['phase'] == 'blocked' and row['boot'] is None and row['fenced'] == ['tracker/issue-7'], row
        assert 'Resource temporarily unavailable' in row['error'], row  # EAGAIN of the lock; its number differs by system
        assert alive(gateway) and worker.runtime.boots == 0
        print('volume: the next host did not start a unit while the old Gateway holds it:', row['error'])

        answer = write(f'http://127.0.0.1:{service.sentinel.port}/v1/writes', key, 'old key at the new broker')
        assert answer.status_code == 401
        assert (row['imported'], row['ack']) == (2, 1)  # the turn is still open, so only the boot decides
        late = service.sentinel.propose('heron', boot, 'tracker/issue-9', 'old boot inside the new broker')
        assert late == {'status': 'rejected', 'detail': 'not the current boot'}, late
        assert [request['content'] for request in target.seen] == ['first', 'second']
        print('broker: the key of the old boot gets 401, and its boot ID is refused in the open turn; no request left')

        service.close()
        service = None
        orphan._evict()  # the operator ends the Gateway that lost its host
        assert not alive(gateway)
        service = Host(root, idle=.2)
        reply = until(lambda: service.store.receipt('heron', 2)['reply'] or service.pumps['heron'].error, timeout=180)
        assert '"status": "unknown"' in reply, reply
        service.execute('send', 'chat', 'm3', 'post tracker/issue-7 third')  # this one reaches the broker of the new host
        assert '"status": "fenced"' in until(lambda: service.store.receipt('heron', 3)['reply'] or service.pumps['heron'].error, timeout=180)
        service.execute('send', 'chat', 'm4', 'hello')
        assert until(lambda: service.store.receipt('heron', 4)['reply'] or service.pumps['heron'].error, timeout=180) == 'Heron: hello'
        assert [request['content'] for request in target.seen] == ['first', 'second']
        print('after the operator ended it: the turn finished with the write unknown, its resource is fenced, chat answers, nothing was sent twice')
        service.execute('delete', 'heron')
        until(lambda: service.tick() or not service.execute('status'), timeout=60)
        print('PASS')
    finally:
        with ExitStack() as cleanup:  # every step runs, also after a failure of another one
            cleanup.callback(keys.rmdir)
            cleanup.callback((keys / 'token').unlink)
            cleanup.callback(target.shutdown)
            cleanup.callback(target.release.set)
            cleanup.callback(orphan._evict)
            if service:
                cleanup.callback(service.close)
            first.kill()
            first.wait()


if __name__ == '__main__':
    os.umask(0o077)
    drill()
