import fcntl
import json
import os
import secrets
import socket
import stat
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


def read_regular(path: Path, limit: int = 4096) -> str:
    flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | os.O_NONBLOCK
    fd = os.open(path, flags)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise RuntimeError(f'{path} is not a regular file')
        raw = os.read(fd, limit + 1)
        if len(raw) > limit:
            raise RuntimeError(f'{path} exceeds {limit} bytes')
        return raw.decode('utf-8')
    finally:
        os.close(fd)


def main():
    root = Path.cwd()
    flags = os.O_RDWR | os.O_CREAT | getattr(os, 'O_NOFOLLOW', 0) | os.O_NONBLOCK
    lock_fd = os.open(root / '.writer', flags, 0o600)
    if not stat.S_ISREG(os.fstat(lock_fd).st_mode):
        os.close(lock_fd)
        raise SystemExit('.writer is not a regular file')
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    os.ftruncate(lock_fd, 0)
    os.write(lock_fd, f'{os.getpid()}\n'.encode('ascii'))  # names the holder; exec keeps the PID
    os.fsync(lock_fd)

    permit = Path(os.environ.pop('BOT_PERMIT_FILE', root / '.permit'))
    expected = os.environ.pop('BOOT_PERMIT')
    if not secrets.compare_digest(read_regular(permit), expected):
        raise SystemExit('invalid boot permit')
    os.environ.pop('BOT_GENERATION', None)
    if expected.startswith('{'):
        os.environ['BOT_GENERATION'] = json.dumps(advance(root, json.loads(expected)))
    if permit == root / '.permit':
        permit.unlink()

    os.set_inheritable(lock_fd, True)
    os.environ.update(
        HOME=str(root),
        DEER_FLOW_HOME=str(root / 'home'),
        BOT_WRITER_LOCK_FD=str(lock_fd),
    )

    host = sys.argv[1]
    if host == 'container':  # the published interface, never a cell network joined later
        host = socket.gethostbyname(socket.gethostname())
    port = sys.argv[2]
    node_bin = os.environ.pop('BOT_NODE_EXECUTABLE', 'node')
    server_ts = os.environ.pop('BOT_PI_DURABLE_SERVER', str(Path(__file__).resolve().parent / 'src' / 'server.ts'))
    os.execvp(node_bin, [node_bin, '--disable-warning=ExperimentalWarning', '--experimental-strip-types',
                         server_ts, host, port])


if __name__ == '__main__':
    main()
