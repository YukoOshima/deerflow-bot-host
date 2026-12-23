import fcntl
import hashlib
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Protocol

import httpx

import model_proxy

ROOT = Path(__file__).resolve().parent
PLUGIN = ROOT / 'unit'
SOURCE = ROOT / os.environ.get('DEERFLOW_RUNTIME', '.runtime') / 'backend'
IMAGE = 'bot-gateway:64c63b1'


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


def remove_containers(label, timeout=30):
    """Remove by label until none is listed. Docker reports an error for a removal that already runs."""
    deadline = time.monotonic() + timeout
    while ids := subprocess.check_output(['docker', 'ps', '-aq', '--filter', 'label=' + label], text=True).split():
        done = subprocess.run(['docker', 'rm', '-f', *ids], text=True, capture_output=True, check=False)
        if time.monotonic() > deadline:
            raise RuntimeError(f'containers remain for {label}: {done.stderr.strip()[:200]}')
        time.sleep(.1)


class ProcessRuntime:
    host_address = '127.0.0.1'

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
            [str(SOURCE), str(SOURCE / 'packages/harness'), str(SOURCE / 'packages/extension-api'), str(PLUGIN)]))
        return subprocess.Popen([sys.executable, PLUGIN / 'launch.py', '127.0.0.1', str(port)],
                                env=env, cwd=self.root, stdout=log, stderr=log, start_new_session=True)

    def _config_path(self):
        return str(self.root / 'unit.yaml')

    def _brokered(self, env):
        """Settings of the services that the host brokers: unit config edits, and the env they refer to."""
        if not (proxy := model_proxy.shared()):
            return ()
        env.update(MODEL_KEY=proxy.admit(self.root), MODEL_NAME=proxy.model,
                   MODEL_URL=f'http://{self.host_address}:{proxy.port}/v1')
        return MODEL_CONFIG

    def resume(self):
        if self.child or not self.lease:
            raise RuntimeError('resume requires an attached stopped unit')
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        env = {'PATH': os.environ['PATH'], 'BOOT_PERMIT': secrets.token_hex(), 'BOT_SESSION': secrets.token_hex(),
               'DEER_FLOW_INTERNAL_AUTH_TOKEN': secrets.token_hex()}
        (self.root / '.permit').write_text(env['BOOT_PERMIT'])
        if edits := self._brokered(env):
            config = (PLUGIN / 'config.yaml').read_text()
            for old, new in edits:
                if config.count(old) != 1:
                    raise RuntimeError('unexpected unit config')
                config = config.replace(old, new)
            (self.root / 'unit.yaml').write_text(config)
            env['DEER_FLOW_CONFIG_PATH'] = self._config_path()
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
        self.control = {'x-csrf-token': self.client.cookies['csrf_token'],
                        'x-deerflow-internal-token': env['DEER_FLOW_INTERNAL_AUTH_TOKEN']}

    def drain(self, timeout=40):
        """Stop native admission, then wait for Runs and memory. None: this DeerFlow has no drain API."""
        response = self.client.post('/api/lifecycle/drain', headers=self.control)
        if response.status_code == 404:
            return None
        checked(response)
        response = self.client.post('/api/lifecycle/wait-drained', headers=self.control, json={'timeout': timeout})
        if response.status_code not in (200, 503, 504):
            checked(response)
        return response.json()['outcome']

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
        if proxy := model_proxy.shared():
            proxy.revoke(self.root)  # after the exit: the shutdown flush can still call the model
        if self.lease:
            self.lease.close()
            self.lease = None

    def kill(self):
        """End the Gateway now. The pump thread reaps it."""
        if child := self.child:
            child.kill()

    def _evict(self):
        """End a Gateway that an earlier host process left behind."""
        writer = self.root / '.writer'
        deadline = time.monotonic() + 10
        while writer.exists():
            try:
                exclusive(writer).close()
                return
            except BlockingIOError:
                pid = writer.read_text().strip()  # written by the process that holds the lock
                if time.monotonic() > deadline or not pid.isdigit() or int(pid) <= 1:
                    raise
                os.kill(int(pid), signal.SIGKILL)
                time.sleep(.1)

    def destroy(self):
        """Remove the unit without starting it, whether it runs, is stopped or lost its host."""
        self.pause()
        self._evict()
        if self.root.exists():
            self.attach_volume()
            try:
                shutil.rmtree(self.root)
            finally:
                self.pause()
        self.root.with_suffix('.login').unlink(missing_ok=True)

    def residue(self):
        return [str(path) for path in (self.root, self.root.with_suffix('.login')) if path.exists()]

    def rss_mib(self):
        return int(subprocess.check_output(['ps', '-o', 'rss=', '-p', str(self.child.pid)])) / 1024


class DockerRuntime(ProcessRuntime):
    host_address = 'host.docker.internal'

    def _config_path(self):
        return '/unit/unit.yaml'

    @property
    def label(self):
        return 'bot.gateway=' + hashlib.sha256(os.fsencode(self.root)).hexdigest()

    def _evict(self):
        remove_containers(self.label)

    def kill(self):
        self._evict()

    def residue(self):
        return super().residue() + subprocess.check_output(
            ['docker', 'ps', '-aq', '--filter', 'label=' + self.label], text=True).split()

    def confirm_exit(self):
        super().confirm_exit()
        if subprocess.check_output(['docker', 'ps', '-q', '--filter', f'name=^/{self.name}$']):
            raise RuntimeError('Gateway container still running')

    def _launch(self, env, port, log):
        self.name = 'bot-unit-' + secrets.token_hex(8)
        return subprocess.Popen([
            'docker', 'run', '--rm', '--name', self.name,
            '--label', self.label, '--read-only', '--tmpfs', '/tmp',
            '--cap-drop=ALL', '--security-opt=no-new-privileges', '--user', f'{os.getuid()}:{os.getgid()}',
            '-p', f'127.0.0.1:{port}:8001', '-v', f'{self.root}:/unit', '-v', f'{PLUGIN}:/plugin:ro',
            *(part for name in env if name != 'PATH' for part in ('-e', name)), IMAGE, 'container', '8001',
        ], env={**os.environ, **env}, stdout=log, stderr=log, start_new_session=True)

    def _stop(self):
        subprocess.run(['docker', 'stop', '-t', '55', self.name], check=True, stdout=subprocess.DEVNULL)

    def rss_mib(self):
        status = subprocess.check_output(['docker', 'exec', self.name, 'cat', '/proc/1/status'], text=True)
        return int(status.split('VmRSS:')[1].split()[0]) / 1024


class CellRuntime(DockerRuntime):
    """A Docker unit whose native tools run in per-thread AIO sandbox containers outside it."""

    broker = None

    def _brokered(self, env):
        from cells import Broker

        cls = type(self)
        cls.broker = cls.broker or Broker()
        env.update(CELL_KEY=self.broker.admit(self.root), CELL_URL=self.broker.url)
        return (*super()._brokered(env), *CELL_CONFIG)

    def resume(self):
        from cells import network

        super().resume()
        # Joined after start: the Gateway already listens on its first interface only.
        subprocess.run(['docker', 'network', 'connect', network(self.root), self.name], check=True)

    def pause(self):
        super().pause()
        if self.broker:
            self.broker.revoke(self.root)

    def _evict(self):
        from cells import close_unit

        super()._evict()
        close_unit(self.root)  # raises when a cell or its network remains


MODEL_CONFIG = (
    ("  - name: fixture\n    model: fixture\n    use: bot:OfflineModel\n", """  - name: default
    use: langchain_openai:ChatOpenAI
    model: $MODEL_NAME
    base_url: $MODEL_URL
    api_key: $MODEL_KEY
    max_retries: 2
"""),
)
CELL_CONFIG = (
    ("sandbox: {use: 'deerflow.sandbox.local:LocalSandboxProvider'}", """sandbox:
  use: deerflow.community.aio_sandbox:AioSandboxProvider
  provisioner_url: $CELL_URL
  provisioner_api_key: $CELL_KEY
  thread_data_mounts: true"""),
    ("tools:\n", "tools:\n  - {name: bash, group: 'file:write', use: 'deerflow.sandbox.tools:bash_tool'}\n"),
)
