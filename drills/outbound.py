"""External writes through the host: a token that stays outside the unit, and a host killed during a request."""
import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

from bot_host.edge.host import BACKENDS
from drills.fake_target import TOKEN, Target
from drills.fixtures import until


def drill(backend):
    root = Path(tempfile.mkdtemp(prefix='.state-out-', dir='.'))  # relative: a Unix socket path is short
    keys = Path(tempfile.mkdtemp(prefix='bot-token-'))
    (keys / 'token').write_text(TOKEN)
    target, base = Target(), [sys.executable, 'host.py', '--root', str(root), '--backend', backend, '--idle', '3']

    def serve():
        with (root / 'host.log').open('a') as log:
            process = subprocess.Popen([*base, 'serve'], stdout=log, stderr=log)
        until(lambda: process.poll() is not None or (root / 'control.sock').exists(), timeout=30)
        return process

    def bot(*command):
        done = subprocess.run([*base, *command], check=False, capture_output=True, text=True, timeout=20)
        if done.returncode:
            raise RuntimeError(done.stdout + done.stderr)
        return json.loads(done.stdout)

    def say(number, text):
        bot('send', 'chat', f'm{number}', text)
        return until(lambda: bot('receipt', 'heron', str(number))['reply'] or bot('status')[0]['error'], timeout=120)

    host = serve()
    try:
        bot('register', 'heron', 'chat')
        bot('grant', 'heron', 'tracker', target.url, str(keys / 'token'))
        reply = say(1, 'post tracker/issue-7 shipped')
        assert '"status": "accepted"' in reply and target.seen[0]['authorization'] == 'Bearer ' + TOKEN, reply
        gateway = int((root / 'units/heron/.writer').read_text())
        if backend == 'process':
            environment = subprocess.check_output(['ps', 'eww', '-o', 'command=', '-p', str(gateway)], text=True)
        else:
            label = BACKENDS[backend](root.resolve() / 'units/heron').label
            names = subprocess.check_output(['docker', 'ps', '-q', '--filter', 'label=' + label], text=True).split()
            environment = subprocess.check_output(['docker', 'inspect', *names], text=True)
        assert 'WRITE_KEY=' in environment and TOKEN not in environment
        print('write 1: accepted, sent with the token of the host; the unit has only its boot key')

        target.script.append('hold')
        target.arrived.clear()
        bot('send', 'chat', 'm2', 'post tracker/issue-7 second')
        assert target.arrived.wait(120) and len(target.seen) == 2
        host.send_signal(signal.SIGKILL)  # the request is at the target, and no outcome is stored
        host.wait()
        # The Gateway outlived its host and holds the volume. Ending it is the operator's step after a host loss.
        BACKENDS[backend](root.resolve() / 'units/heron')._evict()
        target.release.set()
        (root / 'control.sock').unlink(missing_ok=True)
        host = serve()
        lost, = [item for item in bot('intents', 'heron') if item['state'] == 'unknown']
        assert lost['resource'] == 'tracker/issue-7' and bot('status')[0]['fenced'] == ['tracker/issue-7']
        reply = until(lambda: bot('receipt', 'heron', '2')['reply'] or bot('status')[0]['error'], timeout=180)
        assert '"status": "unknown"' in reply and bot('receipt', 'heron', '2')['attempt'] == 2 and len(target.seen) == 2, reply
        print('host killed during write 2: unknown after the restart; the replayed turn sent nothing')

        assert '"status": "fenced"' in say(3, 'post tracker/issue-7 third')
        assert '"status": "accepted"' in say(4, 'post tracker/issue-8 other')
        assert say(5, 'hello') == 'Heron: hello'
        assert [request['content'] for request in target.seen] == ['shipped', 'second', 'other']
        print('fence: issue-7 refused, issue-8 written, chat answered')

        bot('intent', 'heron', lost['intent'], 'rejected')
        assert '"status": "accepted"' in say(6, 'post tracker/issue-7 fourth') and bot('status')[0]['fenced'] == []
        assert not [path for path in root.rglob('*') if path.is_file() and TOKEN.encode() in path.read_bytes()]
        print('operator settled write 2: issue-7 accepts writes again; the token is in no state file')
        bot('delete', 'heron')
        until(lambda: not bot('status'), timeout=60)
        print('PASS', backend, [(request['resource'], request['content']) for request in target.seen])
    finally:
        host.send_signal(signal.SIGINT)
        try:
            host.wait(timeout=90)
        except subprocess.TimeoutExpired:
            host.kill()
        target.release.set()
        target.shutdown()
        (keys / 'token').unlink()
        keys.rmdir()


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('backend', choices=BACKENDS)
    drill(parser.parse_args().backend)
