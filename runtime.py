import fcntl
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Protocol

import httpx

ROOT = Path(__file__).resolve().parent
PLUGIN = ROOT / 'unit'


class BotSandboxRuntime(Protocol):
    def provision(self) -> None: ...
    def attach_volume(self) -> None: ...
    def resume(self) -> None: ...
    def confirm_exit(self) -> None: ...
    def pause(self) -> None: ...
    def destroy(self) -> None: ...
    def status(self) -> str: ...


def exclusive(path):
    handle = path.open('a')
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise
    return handle


def checked(response):
    if not response.is_success:
        raise RuntimeError(f'{response.request.url}: {response.status_code} {response.text[:500]}')
    return response.json()


class ProcessRuntime:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.lease = self.child = self.client = None
        self.boots = 0

    def provision(self):
        (self.root / 'db').mkdir(parents=True, exist_ok=True)

    def attach_volume(self):
        if self.lease:
            raise RuntimeError('already attached')
        self.lease = exclusive(self.root / '.attached')
        try:
            with exclusive(self.root / '.writer'):
                pass
        except OSError:
            self.lease.close()
            self.lease = None
            raise

    def _launch(self, env, port, log):
        env.update(PYTHONDONTWRITEBYTECODE='1', PYTHONPATH=os.pathsep.join(
            [str(ROOT / '.runtime/backend'), str(PLUGIN)]))
        return subprocess.Popen([sys.executable, PLUGIN / 'launch.py', '127.0.0.1', str(port)],
                                env=env, cwd=self.root, stdout=log, stderr=log, start_new_session=True)

    def resume(self):
        if self.child or not self.lease:
            raise RuntimeError('resume requires an attached stopped unit')
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        env = {'PATH': os.environ['PATH'], 'BOOT_PERMIT': secrets.token_hex(), 'BOT_SESSION': secrets.token_hex()}
        (self.root / '.permit').write_text(env['BOOT_PERMIT'])
        with (self.root / 'gateway.log').open('a') as log:
            self.child = self._launch(env, port, log)
        self.boots += 1
        self.url = f'http://127.0.0.1:{port}'
        self.client = httpx.Client(base_url=self.url, timeout=60, trust_env=False)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline and self.child.poll() is None:
            try:
                if self.client.get('/health/ready', timeout=2).is_success:
                    break
            except httpx.TransportError:
                pass
            time.sleep(0.05)
        else:
            raise RuntimeError(f'Gateway failed; see {self.root}/gateway.log')
        login = self.root.with_suffix('.login')
        if not login.exists():
            login.write_text(json.dumps({'email': f'{secrets.token_hex(8)}@example.com',
                                         'password': secrets.token_urlsafe(24) + 'aA9!'}))
        credentials = json.loads(login.read_text())
        response = self.client.post('/api/v1/auth/login/local', data={'username': credentials['email'],
                                                                       'password': credentials['password']})
        if response.status_code == 401:
            response = self.client.post('/api/v1/auth/register', json=credentials)
        checked(response)
        self.headers = {'x-boot': env['BOT_SESSION'], 'x-csrf-token': self.client.cookies['csrf_token']}

    def status(self):
        if not self.child:
            return 'stopped'
        return 'running' if self.child.poll() is None else 'exited'

    def _stop(self):
        self.child.terminate()

    def confirm_exit(self):
        self.child.wait(timeout=10)

    def pause(self):
        if self.child:
            if self.status() == 'running':
                self._stop()
            self.child.wait(timeout=60)
            self.child = None
            self.client.close()
        if self.lease:
            self.lease.close()
            self.lease = None

    def destroy(self):
        self.pause()
        if self.root.exists():
            self.attach_volume()
            try:
                self._remove_cells()
                shutil.rmtree(self.root)
                self.root.with_suffix('.login').unlink(missing_ok=True)
            finally:
                self.pause()

    def _remove_cells(self):
        pass

    def rss_mib(self):
        return int(subprocess.check_output(['ps', '-o', 'rss=', '-p', str(self.child.pid)])) / 1024


class DockerRuntime(ProcessRuntime):
    def confirm_exit(self):
        super().confirm_exit()
        if subprocess.check_output(['docker', 'ps', '-q', '--filter', f'name=^/{self.name}$']):
            raise RuntimeError('Gateway container still running')

    def start_cell(self, owner, thread):
        from cell import start

        if not self.lease:
            raise RuntimeError('cell requires an attached unit')
        return start(self.root, owner, thread)

    def _remove_cells(self):
        from cell import remove_all

        remove_all(self.root)

    def _launch(self, env, port, log):
        self.name = 'bot-unit-' + secrets.token_hex(8)
        return subprocess.Popen([
            'docker', 'run', '--rm', '--name', self.name, '--read-only', '--tmpfs', '/tmp',
            '--cap-drop=ALL', '--security-opt=no-new-privileges', '--user', f'{os.getuid()}:{os.getgid()}',
            '-p', f'127.0.0.1:{port}:8001', '-v', f'{self.root}:/unit', '-v', f'{PLUGIN}:/plugin:ro',
            '-e', 'BOOT_PERMIT', '-e', 'BOT_SESSION', 'bot-gateway:41e7a83', '0.0.0.0', '8001',
        ], env={**os.environ, **env}, stdout=log, stderr=log, start_new_session=True)

    def _stop(self):
        subprocess.run(['docker', 'stop', '-t', '55', self.name], check=True, stdout=subprocess.DEVNULL)

    def rss_mib(self):
        status = subprocess.check_output(['docker', 'exec', self.name, 'cat', '/proc/1/status'], text=True)
        return int(status.split('VmRSS:')[1].split()[0]) / 1024
