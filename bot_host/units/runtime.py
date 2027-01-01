import hashlib
import itertools
import json
import os
import random
import re
import secrets
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Protocol

import httpx

from bot_host.units import cells, model_proxy, ov_memory_proxy
from bot_host.units.catalog import needs_catalog
from bot_host.units.containers import (
    docker,
    remove_containers,
    remove_networks,
    until_absent,
)
from bot_host.units.root_files import (
    exclusive,
    has_content,
    place,
    read_marker,
    remove_tree,
)

ROOT = Path(__file__).resolve().parents[2]
PLUGIN = ROOT / 'unit'
PI_SIDECAR = ROOT / 'pi_sidecar'
SOURCE = ROOT / os.environ.get('DEERFLOW_RUNTIME', '.runtime') / 'backend'
HOST_FILES = ('.login', '.log', '.lock')
LEVEL = re.compile('[a-z0-9/-]{1,32}', re.ASCII)
MAX_ITEMS_ANSWER = 256 * 1024
PI_DURABLE_TABLES = frozenset({'bot_unit_auth', 'bot_unit_runs', 'bot_unit_threads', 'memory_outbox'})


class BotSandboxRuntime(Protocol):
    def provision(self) -> None: ...
    def attach_volume(self) -> None: ...
    def resume(self) -> None: ...
    def confirm_exit(self) -> None: ...
    def pause(self) -> None: ...
    def destroy(self) -> None: ...
    def status(self) -> str: ...


def unusable(reason):
    return RuntimeError(f'{reason}. No boot was tried and the messages wait. '
                        'Stop the host before you put the unit back; see SNAPSHOTS.md')


def checked(response):
    if not response.is_success:
        raise RuntimeError(f'{response.request.url}: {response.status_code} {response.text[:500]}')
    return response.json()


def free_port():
    """A port for a Gateway that binds it seconds later. The system gives ports of this range to nobody by itself, so an
    outgoing connection cannot take it in between. Linux starts its own range at 32768, macOS at 49152."""
    for port in random.sample(range(20000, 32000), 100):
        with socket.socket() as sock:
            try:
                sock.bind(('127.0.0.1', port))
                return port
            except OSError:
                continue
    raise RuntimeError('no free port for the Gateway')


class ProcessRuntime:
    runtime_kind = 'python'
    host_address = '127.0.0.1'
    sentinel = None  # set by the host: the broker for external writes
    memory_proxy = None  # set by the host: the broker for OpenViking long-term memory
    owner_account = None
    last_erasure_receipt = None
    needs_drain = False
    has_cells = False

    def __init__(self, root: Path):
        self.root = root.resolve()
        self.display_name = self.instructions = ''
        self.policy = None
        self.catalog = None
        self.generations = None
        self.lease = self.child = self.client = self.sqlite = self.ended = None
        self.boots = 0
        self.log = self._beside('.log')

    def _beside(self, suffix):
        """A host file next to the unit root. The unit cannot reach it."""
        return self.root.with_suffix(suffix)

    @property
    def scratch(self):
        """Private copies of a snapshot in progress, outside the unit root."""
        return self._beside('.snapshot')

    def clear_scratch(self, timeout=15):
        """Remove the copies of an ended publisher. One that outlived its host ends by itself, so wait for its lock."""
        deadline = time.monotonic() + timeout
        while self.scratch.exists():
            try:
                with exclusive(self._beside('.lock')):
                    remove_tree(self.scratch)
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise RuntimeError('an earlier snapshot still holds the unit') from None
                time.sleep(.1)

    def _hold(self):
        if self.lease:
            raise RuntimeError('already attached')
        self.root.parent.mkdir(parents=True, exist_ok=True)  # a Bot can be deleted before its first boot
        self.lease = exclusive(self._beside('.lock'))

    def _booted_before(self):
        """Whether a Gateway already confirmed a boot, so that only the present root may boot again.

        Raises if the root is not the one of the ledger. The launcher decides again, with the writer lock held.
        """
        if not self.generations:
            return False
        ledger = self.generations.generation(self.root.name) or {'unit': None, 'issued': 0, 'confirmed': 0}
        booted = ledger['confirmed'] > 0
        try:
            marker = read_marker(self.root / '.generation')
        except (OSError, ValueError, RecursionError) as error:
            raise unusable(f'the unit does not match control.db: the .generation marker in {self.root} is not valid ({error})') from error
        if marker is None:
            if booted:
                raise unusable(f'the unit is lost: {self.root} or its .generation marker is missing')
            return False
        if marker['unit'] != ledger['unit']:
            raise unusable(f'the unit does not match control.db: {self.root} belongs to another registration')
        if not ledger['confirmed'] <= marker['issued'] <= ledger['issued']:
            raise unusable(f'the unit does not match control.db: {self.root} is at epoch {marker["issued"]}, but the ledger '
                           f'confirmed {ledger["confirmed"]} and issued {ledger["issued"]}')
        if booted and not has_content(self.root / 'db/deerflow.db'):
            raise unusable(f'the unit is lost: db/deerflow.db in {self.root} is missing, empty or not a regular file')
        return booted

    def provision(self):
        """Create the unit root before the first confirmed boot only, and refuse one that is not the unit of the ledger.

        The launcher refuses a wrong marker too, but by then the wake has used up an epoch, and `unit_recovery.py`
        accepts the last snapshot only while no later epoch exists. It does not look at the database, which DeerFlow
        would create again without an error.
        """
        if not self._booted_before():
            (self.root / 'db').mkdir(parents=True, exist_ok=True)

    def _read_unit_runtime(self):
        marker = self.root / '.unit-runtime'
        try:
            fd = os.open(marker, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except (FileNotFoundError, NotADirectoryError):
            return None
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise RuntimeError(f'{marker} is not a regular file')
            return os.read(fd, 64).decode('ascii').strip() or None
        finally:
            os.close(fd)

    def _infer_unit_runtime(self):
        if (self.root / 'db/pi_durable.db').exists():
            return 'pi_durable'
        db_path = self.root / 'db/deerflow.db'
        if db_path.is_file():
            try:
                with closing(sqlite3.connect(f'{db_path.as_uri()}?mode=ro', uri=True)) as conn:
                    tables = {
                        row[0]
                        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
                    }
            except sqlite3.Error:
                return 'python'
            if any(name.startswith('pi_') for name in tables) or tables & PI_DURABLE_TABLES:
                return 'pi_durable'
            return 'python'
        if (self.root / 'db/checkpoints.db').exists() or (self.root / 'home').exists():
            return 'python'
        return None

    def _check_runtime(self, write=False):
        existing = self._read_unit_runtime() or self._infer_unit_runtime()
        if existing is not None and existing != self.runtime_kind:
            raise RuntimeError(
                f'unit {self.root.name} belongs to {existing} runtime; '
                f'refusing to start with {self.runtime_kind}'
            )
        if write and self._read_unit_runtime() is None:
            place(self.root / '.unit-runtime', self.runtime_kind)

    def attach_volume(self):
        self._hold()
        try:
            with exclusive(self.root / '.writer'):
                pass
            self._check_runtime(write=False)
        except Exception:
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
        model = self.policy['model'] if self.policy is not None else 'default'
        proxy = model_proxy.shared() if model in ('default', 'host') else None
        if model == 'host' and not proxy:
            raise RuntimeError('host model is unavailable')
        if self.sentinel and (self.policy is None or 'external_write' in self.policy['tools']):
            env.update(WRITE_KEY=self.sentinel.admit(self.root), WRITE_URL=f'http://{self.host_address}:{self.sentinel.port}/v1/writes')
        if mem_proxy := (self.memory_proxy or ov_memory_proxy.shared()):
            owner_id = self.owner_account or mem_proxy.default_owner_user_id
            try:
                memory_key = mem_proxy.admit(self.root, owner_user_id=owner_id)
            except ov_memory_proxy.OpenVikingUnavailableError:
                print(f'ov memory proxy unavailable for {self.root.name}; starting without memory', flush=True)
            else:
                env.update(
                    MEMORY_KEY=memory_key,
                    MEMORY_URL=f'http://{self.host_address}:{mem_proxy.port}/v1/memory',
                    BOT_UNIT_SCOPE=self.root.name,
                    BOT_OV_OWNER_ID=owner_id,
                    **({'BOT_OV_TENANT_ID': mem_proxy.default_tenant_id} if mem_proxy.default_tenant_id is not None else {}),
                )
        if model.startswith('deerflow:'):
            return NATIVE_MODEL_CONFIG
        if not proxy:
            return ()
        env.update(MODEL_KEY=proxy.admit(self.root), MODEL_NAME=proxy.model,
                   MODEL_URL=f'http://{self.host_address}:{proxy.port}/v1')
        return MODEL_CONFIG

    def resume(self):
        if self.child or not self.lease:
            raise RuntimeError('resume requires an attached stopped unit')
        self._check_runtime(write=True)
        self.sqlite = self.ended = None  # what an earlier boot reported says nothing about this one
        port = free_port()
        env = {'PATH': os.environ['PATH'], 'BOOT_PERMIT': secrets.token_hex(), 'BOT_SESSION': secrets.token_hex(),
               'DEER_FLOW_INTERNAL_AUTH_TOKEN': secrets.token_hex()}
        if self.display_name:
            env.update(BOT_DISPLAY_NAME=self.display_name, BOT_INSTRUCTIONS=self.instructions)
        if self.policy is not None:
            env['BOT_POLICY'] = json.dumps({key: value for key, value in self.policy.items() if key != 'avatar'})
            if needs_catalog(self.policy):
                if not self.catalog:
                    raise RuntimeError('DeerFlow catalog unavailable')
                self.catalog.admit(self.root, self.host_address, self.policy, env)
        if self.generations:
            generation = self.generations.issue_generation(self.root.name)
            env['BOOT_PERMIT'] = json.dumps({**generation, 'nonce': env['BOOT_PERMIT']})
        place(self.root / '.permit', env['BOOT_PERMIT'])
        if edits := self._brokered(env):
            config = (PLUGIN / 'config.yaml').read_text()
            for old, new in edits:
                if config.count(old) != 1:
                    raise RuntimeError('unexpected unit config')
                config = config.replace(old, new)
            place(self.root / 'unit.yaml', config)
            env['DEER_FLOW_CONFIG_PATH'] = self._config_path()
        with self.log.open('a') as log:
            self.child = self._launch(env, port, log)
        self.boots += 1
        self.url = f'http://127.0.0.1:{port}'
        self.client = httpx.Client(base_url=self.url, timeout=60, trust_env=False)
        with self._limit(120):
            self._sign_in()
        self.headers = {'x-boot': env['BOT_SESSION'], 'x-csrf-token': self.client.cookies['csrf_token']}
        if self.generations:
            applied = checked(self.client.get('/api/bot-unit/generation', headers=self.headers))
            if applied != generation:
                raise RuntimeError('Gateway did not verify the expected volume generation')
            self.generations.confirm_generation(self.root.name, generation)
        if 'BOT_POLICY' in env:
            applied = checked(self.client.get('/api/bot-unit/policy', headers=self.headers))
            if applied != json.loads(env['BOT_POLICY']):
                raise RuntimeError('Gateway did not load the requested Bot policy')
        self.control = {'x-csrf-token': self.client.cookies['csrf_token'],
                        'x-deerflow-internal-token': env['DEER_FLOW_INTERNAL_AUTH_TOKEN']}
        with self._limit(30):
            self._verify_sqlite()

    def _verify_sqlite(self):
        self.sqlite = None
        self._read_sqlite(self.client, self.headers)
        required = {'application', 'checkpointer', 'store', 'sync-0'}
        if not self.sqlite or not required.issubset(self.sqlite) or set(self.sqlite.values()) != {'wal/full'}:
            raise RuntimeError(f'SQLite writers must report wal/full before dispatch; received {self.sqlite}')

    def _read_sqlite(self, client, headers):
        """Record only a bounded, well-formed report from the current boot's writers."""
        try:
            with client.stream('GET', '/api/bot-unit/sqlite', headers=headers) as response:
                levels = json.loads(b''.join(itertools.islice(response.iter_bytes(1024), 4))) if response.is_success else None
        except (httpx.HTTPError, ValueError, RecursionError, RuntimeError):  # RuntimeError: the client closed with the unit
            return
        # The answer goes into `status` for every Bot, so only short plain names and levels are kept.
        if client is self.client and not client.is_closed and isinstance(levels, dict) and all(
                isinstance(level, str) and LEVEL.fullmatch(name) and LEVEL.fullmatch(level) for name, level in levels.items()):
            self.sqlite = levels

    @contextmanager
    def _limit(self, seconds):
        """End a Gateway that does not finish in time. httpx limits each read, not the whole call."""
        timer = threading.Timer(seconds, self.kill)
        timer.daemon = True
        timer.start()
        try:
            yield
        finally:
            timer.cancel()

    def _sign_in(self):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline and self.child.poll() is None:
            try:
                if self.client.get('/health/ready', timeout=2).is_success:
                    break
            except httpx.TransportError:
                pass
            time.sleep(0.05)
        else:
            raise RuntimeError(f'Gateway failed; see {self.log}')
        login = self._beside('.login')
        if not login.exists():
            login.write_text(json.dumps({'email': f'{secrets.token_hex(8)}@example.com',
                                         'password': secrets.token_urlsafe(24) + 'aA9!'}))
        credentials = json.loads(login.read_text())
        response = self.client.post('/api/v1/auth/login/local', data={'username': credentials['email'],
                                                                       'password': credentials['password']})
        if response.status_code == 401:
            # First boot. The host's account takes the only administrator claim, and registration is off,
            # so no other client that reaches this Gateway can get an account.
            response = self.client.post('/api/v1/auth/initialize', json=credentials)
        checked(response)
    def _drain_outbox(self, timeout):
        response = self.client.post('/api/bot-unit/drain', headers=self.headers, json={'timeout': timeout})
        if response.status_code == 404:
            return None
        if response.status_code not in (200, 503, 504):
            checked(response)
        return response.json()['outcome']

    def drain(self, timeout=40, grace=20):
        """Stop native admission, then wait for Runs and memory. None: this DeerFlow has no drain API.

        Never raises: the caller stops the unit after every outcome.
        """
        if self.status() != 'running':
            return 'exited'
        mem_proxy = self.memory_proxy or ov_memory_proxy.shared()
        if mem_proxy:
            mem_proxy.begin_drain(self.root)
        try:
            deadline = time.monotonic() + timeout
            with self._limit(timeout + grace):
                outcome = None
                response = self.client.post('/api/lifecycle/drain', headers=self.control)
                if response.status_code != 404:
                    checked(response)
                    response = self.client.post('/api/lifecycle/wait-drained', headers=self.control, json={'timeout': timeout})
                    if response.status_code not in (200, 503, 504):
                        checked(response)
                    outcome = response.json()['outcome']
                if mem_proxy and getattr(self, 'headers', None):
                    outbox_outcome = self._drain_outbox(max(0.0, deadline - time.monotonic()))
                    if outbox_outcome is not None and outcome in (None, 'drained'):
                        outcome = outbox_outcome
                return outcome
        except (httpx.HTTPError, RuntimeError, ValueError, KeyError, TypeError) as error:
            return f'failed: {type(error).__name__}'

    def items(self, change=None, limit=30, read_timeout=10):
        """List the Items of the running unit, or send one change. A refusal of the unit comes back as `error` and `status`.

        The answer is bounded in size and in total time: a unit that only trickles one is ended at `limit`. Text that
        the operator command could not print counts as unusable.
        """
        with self._limit(limit), self.client.stream('GET' if change is None else 'POST', '/api/bot-unit/items', json=change,
                                                    headers=self.headers, timeout=read_timeout) as response:
            body = bytearray()
            for chunk in response.iter_bytes(4096):
                body += chunk
                if len(body) > MAX_ITEMS_ANSWER:
                    raise ValueError('the answer of the unit is too long')
        try:
            answer = json.loads(body)
            json.dumps(answer, ensure_ascii=False).encode()
        except (ValueError, RecursionError):
            answer = None
        if response.is_success and isinstance(answer, list if change is None else dict):
            return answer
        refused = response.is_client_error or response.status_code == 503
        if refused and isinstance(answer, dict) and isinstance(answer.get('detail'), str):
            return {'error': answer['detail'][:500], 'status': response.status_code}
        raise ValueError(f'the unit answered {response.status_code} without a usable body')

    def status(self):
        if not self.child:
            return 'stopped'
        return 'running' if self.child.poll() is None else 'exited'

    def _stop(self):
        self.child.terminate()

    def confirm_exit(self):
        self.child.wait(timeout=10)

    def pause(self):
        """Stop the unit. The lease stays when the stop is not confirmed."""
        self.sqlite = None
        if self.catalog:
            self.catalog.mcp.revoke(self.root)
        if self.sentinel:
            self.sentinel.revoke(self.root)  # first: this boot proposes no more writes, whatever the stop does
        try:
            if self.child:
                try:
                    if self.status() == 'running':
                        self._stop()
                    self.child.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    self.kill()
                    self.child.wait(timeout=10)
                self.child, self.ended = None, self.child
                self.client.close()
            self._gone()
        finally:
            if self.catalog and self.policy and self.policy['model'].startswith('deerflow:'):
                self.catalog.models.revoke(self.root)
            if mem_proxy := (self.memory_proxy or ov_memory_proxy.shared()):
                mem_proxy.revoke(self.root)  # after the exit, because drain and shutdown flush still use MEMORY_KEY
            if proxy := model_proxy.shared():
                proxy.revoke(self.root)  # after the exit, because the shutdown flush can still call the model
        if self.lease:
            self.lease.close()
            self.lease = None

    def unquiesced(self):
        """Why the last stop does not prove a quiet volume, or None. Only the host that reaped the Gateway can tell."""
        if self.child or self.lease or not self.ended:
            return 'no confirmed stop'
        if self.ended.returncode not in (0, -signal.SIGTERM):
            return f'the Gateway ended with {self.ended.returncode} instead of a clean stop'
        try:
            os.killpg(self.ended.pid, 0)
        except ProcessLookupError:
            return None
        except PermissionError:
            pass
        return 'a process of the unit still runs'

    def _gone(self):
        """Confirm that nothing of the unit runs. The exit of the child is enough for a process."""

    def kill(self):
        """End the Gateway now. The pump thread reaps it."""
        if child := self.child:
            child.kill()

    def _evict(self):
        """End a Gateway that an earlier host process left behind."""
        writer = self.root / '.writer'
        deadline = time.monotonic() + 10
        while writer.is_file() and not writer.is_symlink():
            try:
                exclusive(writer).close()
                return
            except BlockingIOError:
                pid = writer.read_text().strip()  # written by the process that holds the lock
                if time.monotonic() > deadline or not pid.isdigit() or int(pid) <= 1:
                    raise
                try:
                    os.kill(int(pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
                time.sleep(.1)

    def _after_remote_destroy(self):
        if mem_proxy := (self.memory_proxy or ov_memory_proxy.shared()):
            self.last_erasure_receipt = mem_proxy.erase_unit(
                self.root.name,
                self.root,
                owner_user_id=self.owner_account,
            )

    def destroy(self):
        """Remove the unit without starting it, whether it runs, is stopped or lost its host."""
        if mem_proxy := (self.memory_proxy or ov_memory_proxy.shared()):
            mem_proxy.revoke(self.root)
        self.pause()
        self.clear_scratch()
        self._evict()
        self._hold()
        try:
            self._after_remote_destroy()
            if self.root.exists():
                remove_tree(self.root)
        finally:
            self.lease.close()
            self.lease = None
        for suffix in HOST_FILES:
            self._beside(suffix).unlink(missing_ok=True)

    def residue(self):
        left = [str(path) for path in (self.root, self.scratch, *map(self._beside, HOST_FILES)) if path.exists()]
        if mem_proxy := (self.memory_proxy or ov_memory_proxy.shared()):
            left.extend(mem_proxy.residue(self.root.name))
        return left

    def rss_mib(self):
        return int(subprocess.check_output(['ps', '-o', 'rss=', '-p', str(self.child.pid)])) / 1024


class DockerRuntime(ProcessRuntime):
    host_address = 'host.docker.internal'
    name = None  # the container of the current boot

    def _config_path(self):
        return '/unit/unit.yaml'

    @property
    def label(self):
        return 'bot.gateway=' + hashlib.sha256(os.fsencode(self.root)).hexdigest()

    @property
    def network(self):
        return 'bot-unit-net-' + self.label.partition('=')[2][:20]

    def _evict(self):
        remove_containers(self.label)
        remove_networks(self.label)

    def kill(self):
        remove_containers(self.label)

    def _gone(self):
        """The child is the Docker client, and its container can outlive it.

        Only the container of this boot: one that an earlier host left stays for the operator.
        """
        if self.name:
            until_absent(('ps', '-aq', '--filter', f'name=^/{self.name}$'), self._end, 150)

    @staticmethod
    def _end(ids):
        docker('stop', '-t', '55', *ids, check=False, timeout=90)  # no stop reached it through the client
        docker('rm', '-f', *ids, check=False)

    def pause(self):
        super().pause()
        remove_networks(self.label)

    def residue(self):
        label = 'label=' + self.label
        return super().residue() + docker('ps', '-aq', '--filter', label).split() + docker('network', 'ls', '-q', '--filter', label).split()

    def confirm_exit(self):
        super().confirm_exit()
        if docker('ps', '-q', '--filter', f'name=^/{self.name}$'):
            raise RuntimeError('Gateway container still running')

    def _launch(self, env, port, log):
        self.name = 'bot-unit-' + secrets.token_hex(8)
        image = 'bot-gateway:' + (SOURCE.parent / 'revision').read_text()[:7]  # built by setup.sh from this snapshot
        remove_networks(self.label)
        docker('network', 'create', '--label', self.label, self.network)  # units do not share a bridge
        return subprocess.Popen([
            'docker', 'run', '--rm', '--name', self.name, '--network', self.network,
            '--label', self.label, '--read-only', '--tmpfs', '/tmp', '--memory=2g', '--cpus=2', '--pids-limit=512',
            '--cap-drop=ALL', '--security-opt=no-new-privileges', '--user', f'{os.getuid()}:{os.getgid()}',
            '-p', f'127.0.0.1:{port}:8001', '-v', f'{self.root}:/unit', '-v', f'{PLUGIN}:/plugin:ro',
            *(part for name in env if name != 'PATH' for part in ('-e', name)), image, 'container', '8001',
        ], env={**os.environ, **env}, stdout=log, stderr=log, start_new_session=True)

    def _stop(self):
        docker('stop', '-t', '55', self.name, check=False, timeout=90)  # pause() confirms the exit

    def rss_mib(self):
        status = docker('exec', self.name, 'cat', '/proc/1/status')
        return int(status.split('VmRSS:')[1].split()[0]) / 1024


class CellRuntime(DockerRuntime):
    """A Docker unit whose native tools run in per-thread AIO sandbox containers outside it."""
    has_cells = True

    @property
    def broker(self):
        return cells.shared()

    def revoke_access(self):
        self.broker.revoke_key(self.root)

    def _brokered(self, env):
        env.update(CELL_KEY=self.broker.admit(self.root), CELL_URL=self.broker.url)
        return (*super()._brokered(env), *CELL_CONFIG)

    def resume(self):
        super().resume()
        # Joined after start: the Gateway already listens on its first interface only.
        docker('network', 'connect', cells.network(self.root), self.name)

    def pause(self):
        try:
            super().pause()
        finally:
            self.broker.revoke(self.root)

    def _evict(self):
        super()._evict()
        cells.close_unit(self.root)  # raises when a cell or its network remains


class VeFaaSCellRuntime(ProcessRuntime):
    """A process unit whose native sandbox tools execute remotely in BytePlus/Volcengine veFaaS cells."""

    broker_override = None
    purge_storage = None

    @property
    def broker(self):
        if self.broker_override is not None:
            return self.broker_override
        from bot_host.units import vefaas_cells

        return vefaas_cells.shared(self.root.parent.parent)

    def _brokered(self, env):
        env.update(CELL_KEY=self.broker.admit(self.root), CELL_URL=self.broker.url)
        return (*super()._brokered(env), *CELL_CONFIG)

    def revoke_access(self):
        """Invalidate per-boot CELL_KEY immediately without blocking on cloud teardown."""
        self.broker.revoke_key(self.root, close_sockets=True)

    def drain(self, timeout=40, grace=20):
        """S3 drain barrier: 503 admission -> revoke WRITE_KEY -> finish runs/mirror -> revoke CELL_KEY & kill cells -> flush outbox."""
        if self.status() != 'running':
            return 'exited'
        mem_proxy = self.memory_proxy or ov_memory_proxy.shared()
        if mem_proxy:
            mem_proxy.begin_drain(self.root)
        outcome = None
        try:
            deadline = time.monotonic() + timeout
            with self._limit(timeout + grace):
                response = self.client.post('/api/lifecycle/drain', headers=self.control)
                if response.status_code != 404:
                    checked(response)
                    if self.sentinel:
                        self.sentinel.revoke(self.root)
                    response = self.client.post(
                        '/api/lifecycle/wait-drained',
                        headers=self.control,
                        json={'timeout': timeout},
                    )
                    if response.status_code not in (200, 503, 504):
                        checked(response)
                    outcome = response.json()['outcome']
                elif self.sentinel:
                    self.sentinel.revoke(self.root)
                self.broker.revoke_and_drain(self.root)
                if mem_proxy and getattr(self, 'headers', None):
                    outbox_outcome = self._drain_outbox(max(0.0, deadline - time.monotonic()))
                    if outbox_outcome is not None and outcome in (None, 'drained'):
                        outcome = outbox_outcome
                return outcome
        except (httpx.HTTPError, RuntimeError, ValueError, KeyError, TypeError) as error:
            return f'failed: {type(error).__name__}'

    def _gone(self):
        """Confirm remote veFaaS sandboxes are mirrored and absent BEFORE ProcessRuntime.pause() releases self.lease."""
        self.broker.revoke_and_drain(self.root)

    def rescue_and_pause(self):
        """Losslessly archive stuck remote sandboxes to Host tarballs, destroy them, and pause cleanly."""
        receipt = self.broker.rescue_unit_sandboxes(self.broker_scope())
        self.pause()
        return receipt

    def discard_unsynced_and_pause(self, *, confirm_discard: bool = False):
        """Discard stuck remote sandboxes without syncing and pause cleanly."""
        receipt = self.broker.discard_unsynced_unit(self.broker_scope(), confirm_discard=confirm_discard)
        self.pause()
        return receipt

    def broker_scope(self):
        from bot_host.units import vefaas_cells

        return vefaas_cells.scope(self.root)

    def destroy(self):
        """Verifiably tear down remote veFaaS sandboxes/snapshots/storage and OV memory before deleting local root or releasing .lock."""
        if self.sentinel:
            self.sentinel.revoke(self.root)
        self.broker.revoke_key(self.root, close_sockets=True)
        if mem_proxy := (self.memory_proxy or ov_memory_proxy.shared()):
            mem_proxy.revoke(self.root)
        if not self.lease:
            self.clear_scratch()
            self._hold()
        elif self.scratch.exists():
            remove_tree(self.scratch)
        self.sqlite = None
        try:
            if self.child:
                try:
                    if self.status() == 'running':
                        self._stop()
                    self.child.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    self.kill()
                    self.child.wait(timeout=10)
                self.child, self.ended = None, self.child
                if self.client:
                    self.client.close()
        finally:
            if self.catalog:
                self.catalog.mcp.revoke(self.root)
                if self.policy and self.policy['model'].startswith('deerflow:'):
                    self.catalog.models.revoke(self.root)
            if mem_proxy := (self.memory_proxy or ov_memory_proxy.shared()):
                mem_proxy.revoke(self.root)
            if proxy := model_proxy.shared():
                proxy.revoke(self.root)
        self._evict()
        self.last_s5_delete_receipt = self.broker.delete_unit(self.root, purge_storage=self.purge_storage)
        self._after_remote_destroy()
        try:
            if self.root.exists():
                remove_tree(self.root)
        finally:
            self.lease.close()
            self.lease = None
        for suffix in HOST_FILES:
            self._beside(suffix).unlink(missing_ok=True)

    def residue(self):
        return super().residue() + self.broker.residue(self.root)


class PiDurableRuntime(ProcessRuntime):
    """A single-PID Node/TypeScript pi-durable Bot Unit sidecar speaking the exact Bot Unit wire contract."""
    runtime_kind = 'pi_durable'
    needs_drain = True

    def _check_policy(self):
        model = self.policy['model'] if self.policy is not None else 'default'
        if model.startswith('deerflow:'):
            raise RuntimeError('pi_durable runtime does not support deerflow: model policies')
        if self.policy is not None and self.policy.get('mcp'):
            raise RuntimeError('pi_durable runtime does not support MCP tool policies')

    def _brokered(self, env):
        self._check_policy()
        super()._brokered(env)
        if 'MODEL_URL' not in env:
            if os.environ.get('BOT_PI_ALLOW_OFFLINE_FIXTURE') != '1':
                raise RuntimeError(
                    'pi_durable runtime requires a configured host model proxy '
                    '(set BOT_PI_ALLOW_OFFLINE_FIXTURE=1 for tests)'
                )
            env['BOT_PI_ALLOW_OFFLINE_FIXTURE'] = '1'
        return ()

    def resume(self):
        self._check_policy()
        super().resume()

    def _launch(self, env, port, log):
        if not (PI_SIDECAR / 'node_modules').is_dir():
            raise RuntimeError(
                'pi_sidecar/node_modules is missing; reinstall with deploy/release.py install --pi-durable '
                'or run npm --prefix pi_sidecar ci --ignore-scripts'
            )
        if node := os.environ.get('BOT_NODE_EXECUTABLE'):
            env['BOT_NODE_EXECUTABLE'] = node
        return subprocess.Popen([sys.executable, PI_SIDECAR / 'launch.py', '127.0.0.1', str(port)],
                                env=env, cwd=self.root, stdout=log, stderr=log, start_new_session=True)


class PiDurableCellRuntime(PiDurableRuntime):
    """A pi-durable Bot Unit sidecar whose bash tool runs in host-brokered S5 execution cells."""
    has_cells = True

    @property
    def broker(self):
        return cells.shared()

    def revoke_access(self):
        self.broker.revoke_key(self.root)

    def _brokered(self, env):
        super()._brokered(env)
        env.update(CELL_KEY=self.broker.admit(self.root),
                   CELL_URL=f'http://{self.host_address}:{self.broker.server.server_port}')
        return ()

    def pause(self):
        try:
            super().pause()
        finally:
            self.broker.revoke(self.root)

    def _evict(self):
        super()._evict()
        cells.close_unit(self.root)


NATIVE_MODEL_CONFIG = (('    use: bot:OfflineModel', '    use: native_model:NativeModel'),)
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
