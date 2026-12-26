import fcntl
import os
import secrets
import socket
import sys
from pathlib import Path


def main():
    root = Path.cwd()
    with open('.writer', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock.truncate(0)
        print(os.getpid(), file=lock, flush=True)  # names the holder; exec keeps the PID
        permit = Path(os.environ.pop('BOT_PERMIT_FILE', root / '.permit'))
        if not secrets.compare_digest(permit.read_text(), os.environ.pop('BOOT_PERMIT')):
            raise SystemExit('invalid boot permit')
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
