import fcntl
import json
import os
import secrets
import socket
import sys
from pathlib import Path


def advance(root, permit):
    marker = root / '.generation'
    try:
        with os.fdopen(os.open(marker, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)) as stream:
            previous = json.loads(stream.read(512))
    except FileNotFoundError:
        previous = {'unit': permit['unit'], 'issued': 0}
    if previous['unit'] != permit['unit'] or not permit['confirmed'] <= previous['issued'] < permit['issued']:
        raise RuntimeError('wrong volume, rolled back generation or replayed permit')
    header = {key: permit[key] for key in ('unit', 'issued', 'confirmed')}
    temporary = root / ('.generation-' + secrets.token_hex(16))
    with temporary.open('x') as stream:
        json.dump(header, stream)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(marker)
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return header


def main():
    root = Path.cwd()
    with open('.writer', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock.truncate(0)
        print(os.getpid(), file=lock, flush=True)  # names the holder; exec keeps the PID
        permit = Path(os.environ.pop('BOT_PERMIT_FILE', root / '.permit'))
        expected = os.environ.pop('BOOT_PERMIT')
        if not secrets.compare_digest(permit.read_text(), expected):
            raise SystemExit('invalid boot permit')
        os.environ.pop('BOT_GENERATION', None)
        if expected.startswith('{'):
            os.environ['BOT_GENERATION'] = json.dumps(advance(root, json.loads(expected)))
        if permit == root / '.permit':
            permit.unlink()
        os.environ.update(
            HOME=str(root), DEER_FLOW_HOME=str(root / 'home'),
            DEER_FLOW_CONFIG_PATH=os.environ.get('DEER_FLOW_CONFIG_PATH', str(Path(__file__).with_name('config.yaml'))),
            DEER_FLOW_EXTENSIONS_CONFIG_PATH=str(Path(__file__).with_name('extensions.json')),
        )
        lock_fd = lock.fileno()
        os.set_inheritable(lock_fd, True)
        host = sys.argv[1]
        if host == 'container':  # the published interface, never a cell network joined later
            host = socket.gethostbyname(socket.gethostname())
        # -P: the working directory is writable for the unit and must not provide modules.
        os.execv(sys.executable, [sys.executable, '-P', '-m', 'uvicorn', 'app.gateway.app:app',
                                  '--workers', '1', '--host', host, '--port', sys.argv[2]])


if __name__ == '__main__':
    main()
