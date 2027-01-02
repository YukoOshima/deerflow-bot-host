"""Operate one Bot Host instance: its edge (host.py), which holds Sentinel and starts the units, the desk, the IM bridge and the webhook adapter."""
import argparse
import contextlib
import fcntl
import json
import os
import plistlib
import re
import runpy
import secrets
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tarfile
import threading
import time
import tomllib
from pathlib import Path

RELEASE = Path(__file__).resolve().parent.parent
PLATFORM = sys.platform
BACKENDS = ('docker', 'process', 'cells', 'vefaas_cells', 'kubernetes')
COMPONENTS = ('edge', 'desk', 'im', 'webhook')
TOOLS = {'host': 'host.py', 'im': 'im_bridge.py', 'webhook': 'webhook.py', 'recover': 'cloud_recovery.py'}
SOCKET_LIMIT = 103
CLEANUP_SECONDS = 600
INHERITED = ('PATH', 'HOME', 'USER', 'LOGNAME', 'LANG', 'LC_ALL', 'TZ', 'TMPDIR', 'SSL_CERT_FILE',
             'DOCKER_HOST', 'DOCKER_CONTEXT', 'DOCKER_CONFIG', 'XDG_RUNTIME_DIR')
VARIABLE = re.compile('[A-Z][A-Z0-9_]*')
LOADER = re.compile('(PYTHON|LD_|DYLD_).*|DEERFLOW_RUNTIME')
CREDENTIAL = re.compile('.*(KEY|TOKEN|SECRET|PASSWORD|CREDENTIAL).*')
PLAIN_PATH = re.compile(r'/[A-Za-z0-9/._+-]*')
SCHEMA = {'edge': {'backend': str, 'idle_seconds': int, 'owner_gateway': str, 'self_enroll': bool}, 'desk': {'enabled': bool, 'port': int, 'workspace_origin': str},
          'im': {'enabled': bool, 'config': str}, 'webhook': {'enabled': bool, 'port': int}, 'environment': None, 'secret_files': None}
TEMPLATE = '''[edge]
backend = "{backend}"
idle_seconds = 300
owner_gateway = ""
self_enroll = false

[desk]
enabled = false
port = 8787
workspace_origin = ""

[im]
enabled = false
config = "im.json"

[webhook]
enabled = false
port = 8788

[environment]

[secret_files]
'''


class DeployError(Exception):
    pass


def private(path, kind):
    """Refuse a path that another account can read or replace."""
    info = path.lstat()
    if not kind(info.st_mode):
        raise DeployError(f'{path} is a link or has the wrong type')
    if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
        raise DeployError(f'{path} must belong to you and be closed to group and others')
    return path


class Instance:
    def __init__(self, root):
        self.root = root.resolve()
        private(self.root, stat.S_ISDIR)
        for name in ('state', 'run', 'log', 'secrets'):
            private(self.root / name, stat.S_ISDIR)
        self.state, self.socket = self.root / 'state', self.root / 'state/control.sock'
        config = tomllib.loads(private(self.root / 'config.toml', stat.S_ISREG).read_text())
        if config.keys() - SCHEMA.keys() or not all(isinstance(table, dict) for table in config.values()):
            raise DeployError(f'config.toml takes only the tables {", ".join(SCHEMA)}')
        defaults = tomllib.loads(TEMPLATE.format(backend=''))
        config = {table: {**values, **config.get(table, {})} for table, values in defaults.items()}
        for table, fields in SCHEMA.items():
            values = config[table]
            if fields is None:
                valid = all(isinstance(value, str) for value in values.values())
            else:
                valid = values.keys() == fields.keys() and all(type(values[name]) is kind for name, kind in fields.items())
            if not valid:
                raise DeployError(f'invalid names or types in [{table}]')
        self.edge, self.desk, self.im, self.webhook = config['edge'], config['desk'], config['im'], config['webhook']
        self.variables, self.secret_files = config['environment'], config['secret_files']
        self.check()

    def check(self):
        if self.edge['backend'] not in BACKENDS or self.edge['idle_seconds'] <= 0:
            raise DeployError(f'[edge] needs a backend of {", ".join(BACKENDS)} and a positive idle_seconds')
        if self.edge['self_enroll'] and not self.edge['owner_gateway']:
            raise DeployError('self_enroll needs an owner_gateway')
        if not 0 < self.desk['port'] < 65536:
            raise DeployError('[desk] port must be between 1 and 65535')
        if not 0 < self.webhook['port'] < 65536:
            raise DeployError('[webhook] port must be between 1 and 65535')
        if self.desk['enabled'] and self.webhook['enabled'] and self.desk['port'] == self.webhook['port']:
            raise DeployError('the desk and the webhook adapter need different ports')
        if self.desk['enabled'] and self.edge['owner_gateway'] and not self.desk['workspace_origin']:
            raise DeployError('in owner mode the desk needs a workspace_origin')
        if not self.im['config'] or Path(self.im['config']).name != self.im['config']:
            raise DeployError('[im] config must be a file name in the instance')
        if len(os.fsencode(self.socket)) > SOCKET_LIMIT:
            raise DeployError(f'the instance path is too long for a Unix socket: {self.socket}')
        for name in [*self.variables, *self.secret_files]:
            if not VARIABLE.fullmatch(name) or LOADER.fullmatch(name):
                raise DeployError(f'{name} is not an allowed variable')
        for name in self.variables:
            if CREDENTIAL.fullmatch(name):
                raise DeployError(f'move {name} to [secret_files]')
        if overlap := self.variables.keys() & self.secret_files.keys():
            raise DeployError(f'{sorted(overlap)} is set twice')

    def enabled(self):
        return [name for name in COMPONENTS if name == 'edge' or getattr(self, name)['enabled']]

    def bridge_config(self):
        return private(self.root / self.im['config'], stat.S_ISREG)

    def environment(self, credentials=False):
        """The whole environment of a component. Nothing else of the operator's shell gets in."""
        result = {name: os.environ[name] for name in INHERITED if name in os.environ}
        result.update(self.variables, PYTHONDONTWRITEBYTECODE='1', PYTHONUNBUFFERED='1')
        for name, location in self.secret_files.items() if credentials else ():
            value = private(self.root / location, stat.S_ISREG).read_text().strip()
            if not value or '\0' in value:
                raise DeployError(f'the secret file of {name} is empty or malformed')
            result[name] = value
        return result

    def stop_seconds(self):
        return int(self.variables.get('BOT_SHUTDOWN_GRACE', '15')) + CLEANUP_SECONDS

    def supported(self):
        """Refuse what needs a route from a container to host loopback. On Linux no such route was ever verified."""
        if not PLATFORM.startswith('linux'):
            return
        if self.edge['backend'] == 'cells':
            raise DeployError('cells is not supported on Linux: containers have no verified route to the cell broker on host loopback')
        if self.edge['backend'] == 'docker':
            for name in ('BOT_MODEL_API_KEY', 'BOT_DEERFLOW_ROOT'):
                if name in self.secret_files or name in self.variables:
                    raise DeployError(f'the docker backend does not support {name} on Linux: '
                                      'containers have no verified route to the model services on host loopback')

    def prerequisites(self):
        self.supported()
        self.environment(credentials=True)
        if self.im['enabled']:
            self.bridge_config()
        path = self.variables.get('PATH', os.environ.get('PATH', os.defpath))
        backend = self.edge['backend']
        needed = {'docker': 'docker', 'cells': 'docker', 'kubernetes': 'kubectl'}.get(backend)
        if needed and not shutil.which(needed, path=path):
            raise DeployError(f'{needed} is not on PATH; set PATH in [environment] for a service manager')
        revision = RELEASE / '.runtime/revision'
        if not revision.is_file():
            raise DeployError('this release has no DeerFlow snapshot; use an installed release')
        if needed == 'docker':
            image = 'bot-gateway:' + revision.read_text()[:7]
            found = subprocess.run(['docker', 'image', 'inspect', image], env={**self.environment(), 'PATH': path},
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30, check=False)
            if found.returncode:
                raise DeployError(f'{image} is missing or Docker does not answer; run deploy/release.py image')

    def warnings(self):
        found = []
        if self.edge['backend'] == 'process':
            found.append('process units run as your account, so they can read the state and the secrets of this instance')
        if PLATFORM.startswith('linux'):
            found.append('this release was never run on Linux; try it with synthetic data first')
            if self.edge['backend'] == 'docker':
                found.append('on Linux a container has no verified route to Sentinel on host loopback; expect external writes to fail')
        if self.desk['enabled'] and not self.edge['owner_gateway']:
            found.append('the desk trusts every local process and every page of its workspace origin')
        return found


@contextlib.contextmanager
def holding(path, wait=0):
    """Hold a lock file. A held lock proves that the process in it is alive, so its PID is not stale."""
    deadline = time.monotonic() + wait
    with os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), 'r+') as handle:
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise DeployError(f'{path.name} is held by another process') from None
                time.sleep(.05)
        handle.truncate(0)
        yield handle


def holder(instance, component):
    """The record of a live component, or None."""
    try:
        with os.fdopen(os.open(instance.root / 'run' / f'{component}.lock', os.O_RDONLY | os.O_NOFOLLOW)) as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_SH | fcntl.LOCK_NB)
                return None
            except BlockingIOError:
                text = handle.read()
                return json.loads(text) if text else {'pid': None, 'token': None, 'release': None}
    except FileNotFoundError:
        return None


def request(instance, command, timeout=10):
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(timeout)
        client.connect(str(instance.socket))
        client.sendall(json.dumps(command).encode() + b'\n')
        with client.makefile() as answer:
            return json.loads(answer.readline())


def answers(instance, component):
    try:
        if component == 'edge':
            return request(instance, ['status'])
        if component == 'im':
            return [] if holder(instance, component) else None
        socket.create_connection(('127.0.0.1', getattr(instance, component)['port']), timeout=2).close()
        return []
    except (OSError, ValueError):
        return None


def writers(instance):
    """Units whose Gateway still holds its volume lock. Docker Desktop does not show the locks of containers here."""
    live = []
    for path in sorted((instance.state / 'units').glob('*/.writer')):
        try:
            with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)) as handle:
                fcntl.flock(handle, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except OSError:
            live.append(path.parent.name)
    return live


def release_id():
    try:
        return json.loads((RELEASE / 'INSTALLED.json').read_text())['release']
    except FileNotFoundError:
        return 'source tree'


def describe(instance, component):
    record, answer = holder(instance, component), answers(instance, component)
    if record:
        state = 'running' if answer is not None else 'starting or stopping'
    else:
        state = 'stopped' if answer is None else 'running outside botctl'
    return {'state': state, 'pid': record and record['pid'], 'release': record and record['release']}, answer


def status(instance):
    edge, rows = describe(instance, 'edge')
    rows = rows if isinstance(rows, list) else None
    side = {name: describe(instance, name)[0] if name in instance.enabled() or holder(instance, name) else {'state': 'disabled'}
            for name in COMPONENTS[1:]}
    shown = ('bot', 'phase', 'error', 'held', 'drained', 'sqlite', 'cloud_unit')
    live = edge['state'].startswith('running')
    report = {
        'instance': str(instance.root), 'backend': instance.edge['backend'],
        'edge': edge, **side,
        'sentinel': {'state': 'in the edge process' if live else 'stopped',
                     'unsettled': {row['bot']: row['fenced'] for row in rows or () if row.get('fenced')}},
        'units': None if rows is None else [{name: row[name] for name in shown if name in row} for row in rows],
        'writers_without_edge': writers(instance) if edge['state'] == 'stopped' else [],
    }
    if edge['state'] == 'stopped':
        return report, 3
    healthy = rows is not None and not any(row['phase'] == 'blocked' for row in rows)
    return report, 0 if healthy and all(item['state'] in ('disabled', 'running') for item in side.values()) else 1


def redeliver_early_stop():
    """The edge handles SIGTERM only after its first units start. Hold an earlier one until then."""
    def deliver():
        while signal.getsignal(signal.SIGTERM) is early:
            time.sleep(.05)
        os.kill(os.getpid(), signal.SIGTERM)

    def early(number, frame):
        if not waiting:
            waiting.append(number)
            threading.Thread(target=deliver, daemon=True).start()

    waiting = []
    signal.signal(signal.SIGTERM, early)


def become(instance, script, arguments, environment):
    """Run a release script as the main program of this process, with exactly this environment."""
    os.environ.clear()
    os.environ.update(environment)
    os.chdir(instance.root)
    sys.path.insert(0, str(RELEASE))
    sys.argv = [script, *map(str, arguments)]
    runpy.run_path(str(RELEASE / script), run_name='__main__')


def serve(instance, component):
    """Run a component in this process, so a service manager sees the real one."""
    if component == 'edge':
        instance.supported()
    arguments = ['--root', instance.state]
    if component in ('edge', 'desk') and instance.edge['owner_gateway']:
        arguments += ['--owner-gateway', instance.edge['owner_gateway']]
    if component == 'edge':
        script = 'host.py'
        arguments += ['--backend', instance.edge['backend'], '--idle', instance.edge['idle_seconds']]
        arguments += ['--self-enroll', 'serve'] if instance.edge['self_enroll'] else ['serve']
    elif component == 'desk':
        script = 'desk.py'
        arguments += ['--port', instance.desk['port']]
        if instance.desk['workspace_origin']:
            arguments += ['--workspace-origin', instance.desk['workspace_origin']]
    elif component == 'webhook':
        script = 'webhook.py'
        arguments += ['serve', '--port', instance.webhook['port']]
    else:
        script = 'im_bridge.py'
        arguments += ['--config', instance.bridge_config(), 'serve']
    environment = instance.environment(credentials=component == 'edge')
    with holding(instance.root / 'run' / f'{component}.lock', wait=2) as lock:
        json.dump({'pid': os.getpid(), 'token': secrets.token_hex(8), 'release': release_id()}, lock)
        lock.flush()
        if component == 'edge':
            redeliver_early_stop()
        become(instance, script, arguments, environment)


def call(instance, tool, arguments):
    """Run an operator command of the release on this instance."""
    if 'serve' in arguments[:1]:
        raise DeployError('use start, or serve with a component name')
    if tool == 'host' and not instance.socket.exists():
        raise DeployError('the edge is not running')
    options = ['--root', instance.state]
    if tool == 'im' and arguments[:1] == ['bind']:
        options += ['--config', instance.bridge_config()]
    if tool == 'recover' and instance.edge['owner_gateway']:
        options.append('--owner-mode')
    become(instance, TOOLS[tool], [*options, *arguments], instance.environment(credentials=tool == 'recover'))


def launch(instance, component, timeout):
    if holder(instance, component):
        return
    if answers(instance, component) is not None:
        raise DeployError(f'another process already answers for the {component}')
    log = instance.root / 'log' / f'{component}.log'
    if log.exists():
        log.replace(log.with_suffix('.log.1'))
    with os.fdopen(os.open(log, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as output:
        child = subprocess.Popen([sys.executable, '-IB', __file__, '--instance', instance.root, 'serve', component],
                                 stdin=subprocess.DEVNULL, stdout=output, stderr=output, start_new_session=True)
    deadline = time.monotonic() + timeout
    settled = time.monotonic() + (3 if component == 'im' else 0)
    while answers(instance, component) is None or time.monotonic() < settled:
        if child.poll() is not None:
            raise DeployError(f'the {component} ended with exit code {child.returncode}; see {log}')
        if time.monotonic() > deadline:
            child.terminate()
            raise DeployError(f'the {component} was not ready in {timeout} seconds and was told to stop; see {log}')
        time.sleep(.1)


def start(instance, timeout):
    instance.prerequisites()
    if not holder(instance, 'edge') and (live := writers(instance)):
        raise DeployError(f'Gateways of an earlier edge still run for {live}; stop them first')
    launch(instance, 'edge', timeout)
    for component in instance.enabled()[1:]:
        launch(instance, component, timeout)


def terminate(instance, component, timeout):
    """Send one SIGTERM and wait. A second one would interrupt the ordered stop of the units, so it is never sent."""
    record = holder(instance, component)
    while record and not record['pid']:
        time.sleep(.05)
        record = holder(instance, component)
    if not record:
        if component == 'edge' and answers(instance, component) is not None:
            raise DeployError('the edge was not started by botctl; stop it where it was started')
        return
    sent = instance.root / 'run' / f'{component}.stop'
    if not sent.exists() or sent.read_text() != record['token']:
        sent.write_text(record['token'])
        with contextlib.suppress(ProcessLookupError):
            os.kill(record['pid'], signal.SIGTERM)
    deadline = time.monotonic() + timeout
    while (current := holder(instance, component)) and current['token'] == record['token']:
        if time.monotonic() > deadline:
            raise DeployError(f'the {component} still stops after {timeout} seconds; run stop again to keep waiting')
        time.sleep(.1)


def stop(instance, timeout):
    terminate(instance, 'webhook', 30)
    terminate(instance, 'im', 60)
    terminate(instance, 'desk', 30)
    terminate(instance, 'edge', timeout or instance.stop_seconds())


def backup(instance, target):
    """Copy the control database and the unit volumes together. The generation guard needs both of one moment."""
    if instance.edge['backend'] == 'kubernetes':
        raise DeployError('unit volumes are in the cluster; take a storage snapshot with the edge stopped')
    target = target.resolve()
    if target.is_relative_to(instance.root):
        raise DeployError('write the backup outside the instance')
    with (holding(instance.root / 'run/edge.lock'), holding(instance.root / 'run/im.lock'),
          holding(instance.state / '.control.lock')):
        if live := writers(instance):
            raise DeployError(f'Gateways still write for {live}')
        descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(descriptor, 'wb') as output:
                with tarfile.open(fileobj=output, mode='w') as bundle:
                    bundle.add(instance.root / 'config.toml', 'config.toml')
                    if instance.im['enabled']:
                        bundle.add(instance.bridge_config(), instance.im['config'])
                    # Tokens that owners brought themselves and per-Bot OpenViking keys are credentials, like `secrets`.
                    bundle.add(
                        instance.state,
                        'state',
                        filter=lambda entry: None if entry.name in ('state/owners', 'state/ov_memory.keys.json') else entry,
                    )
                output.flush()
                os.fsync(output.fileno())
        except BaseException:
            target.unlink()
            raise


def service(instance, component, manager):
    """A definition for the service manager of your account, printed only."""
    prefix = RELEASE.parent.parent
    stable = prefix / 'current' if (prefix / 'current').resolve() == RELEASE else RELEASE
    command = [str(stable / 'deploy/botctl'), '--instance', str(instance.root), 'serve', component]
    name, seconds = f'deerflow-bot-{component}', instance.stop_seconds()
    if manager == 'launchd':
        log = str(instance.root / 'log' / f'{component}.log')
        return plistlib.dumps({
            'Label': name, 'ProgramArguments': command, 'RunAtLoad': True, 'KeepAlive': {'SuccessfulExit': False},
            'ExitTimeOut': seconds, 'Umask': 0o077, 'StandardOutPath': log, 'StandardErrorPath': log,
        }).decode()
    if not all(PLAIN_PATH.fullmatch(part) for part in (command[0], command[2])):
        raise DeployError('a systemd unit needs paths with only letters, digits and /._+-')
    dependency = '' if component == 'edge' else 'Wants=deerflow-bot-edge.service\nAfter=deerflow-bot-edge.service\n'
    return f'''[Unit]
Description=DeerFlow Bot {component}
{dependency}
[Service]
Type=exec
ExecStart={' '.join(command)}
Restart=on-failure
RestartSec=10
KillMode=mixed
TimeoutStopSec={seconds}
UMask=0077
NoNewPrivileges=yes
LockPersonality=yes
RestrictSUIDSGID=yes

[Install]
WantedBy=default.target
'''


def create(root, backend):
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if any(root.iterdir()):
        raise DeployError(f'{root} is not empty')
    root.chmod(0o700)
    for name in ('state', 'run', 'log', 'secrets'):
        (root / name).mkdir(mode=0o700)
    config = root / 'config.toml'
    config.touch(mode=0o600)
    config.write_text(TEMPLATE.format(backend=backend))
    Instance(root)


def command_line():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--instance', type=Path, required=True)
    commands = parser.add_subparsers(dest='command', required=True)
    creating = commands.add_parser('init', help='create an instance directory')
    creating.add_argument('--backend', choices=BACKENDS, default='docker')
    commands.add_parser('check', help='check the settings, secrets and prerequisites')
    starting = commands.add_parser('start', help='start in the background and wait until ready')
    starting.add_argument('--timeout', type=float, default=120)
    stopping = commands.add_parser('stop', help='stop in order and wait')
    stopping.add_argument('--timeout', type=float)
    commands.add_parser('status', help='exit 0: running, 1: needs attention, 3: stopped')
    serving = commands.add_parser('serve', help='run one component in the foreground, for a service manager')
    serving.add_argument('component', choices=COMPONENTS)
    calling = commands.add_parser('call', help='run an operator command of host.py, im_bridge.py, webhook.py or cloud_recovery.py')
    calling.add_argument('tool', choices=TOOLS)
    calling.add_argument('arguments', nargs=argparse.REMAINDER)
    rescuing = commands.add_parser('rescue-sync', help='start archiving stuck veFaaS sandbox files and stop a blocked Bot in its worker')
    rescuing.add_argument('bot')
    discarding = commands.add_parser('discard-sync', help='start discarding unsynced veFaaS sandbox files and stop a blocked Bot in its worker')
    discarding.add_argument('bot')
    discarding.add_argument('--confirm', action='store_true', required=True, help='confirm irreversible discard of unsynced files')
    approvals_cmd = commands.add_parser('approvals', help='list pending out-of-band external write approvals for a Bot')
    approvals_cmd.add_argument('bot')
    connectors_cmd = commands.add_parser('connectors', help='list configured L7 connectors for a Bot without token file paths')
    connectors_cmd.add_argument('bot')
    approve_cmd = commands.add_parser('approve', help='approve and asynchronously dispatch a pending external write intent')
    approve_cmd.add_argument('bot')
    approve_cmd.add_argument('intent')
    reject_cmd = commands.add_parser('reject', help='reject a pending external write intent without sending it')
    reject_cmd.add_argument('bot')
    reject_cmd.add_argument('intent')
    reject_cmd.add_argument('--reason', help='optional rejection reason recorded in the audit log')
    saving = commands.add_parser('backup', help='archive the state of a stopped instance')
    saving.add_argument('target', type=Path)
    defining = commands.add_parser('service', help='print a service definition')
    defining.add_argument('manager', choices=('systemd', 'launchd'))
    defining.add_argument('component', choices=COMPONENTS)
    return parser


def main():
    arguments = command_line().parse_args()
    os.umask(0o077)
    try:
        if os.getuid() == 0:
            raise DeployError('run this as an ordinary account, not as root')
        if arguments.command == 'init':
            create(arguments.instance, arguments.backend)
            return
        instance = Instance(arguments.instance)
        match arguments.command:
            case 'check':
                instance.prerequisites()
                print(json.dumps({'release': release_id(), 'warnings': instance.warnings()}, indent=1))
            case 'serve':
                serve(instance, arguments.component)
            case 'call':
                call(instance, arguments.tool, arguments.arguments)
            case 'rescue-sync' | 'discard-sync':
                command = (['rescue-sync', arguments.bot] if arguments.command == 'rescue-sync'
                           else ['discard-sync', arguments.bot, '--confirm'])
                answer = request(instance, command, timeout=120)
                print(json.dumps(answer, indent=1))
                if isinstance(answer, dict) and 'error' in answer:
                    sys.exit(1)
            case 'approvals':
                answer = request(instance, ['approvals', arguments.bot], timeout=30)
                print(json.dumps(answer, indent=1))
                if isinstance(answer, dict) and 'error' in answer:
                    sys.exit(1)
            case 'connectors':
                answer = request(instance, ['connectors', arguments.bot], timeout=30)
                print(json.dumps(answer, indent=1))
                if isinstance(answer, dict) and 'error' in answer:
                    sys.exit(1)
            case 'approve':
                answer = request(instance, ['approve-intent', arguments.bot, arguments.intent], timeout=30)
                print(json.dumps(answer, indent=1))
                if isinstance(answer, dict) and 'error' in answer:
                    sys.exit(1)
            case 'reject':
                command = ['reject-intent', arguments.bot, arguments.intent]
                if arguments.reason is not None:
                    command.extend(['--reason', arguments.reason])
                answer = request(instance, command, timeout=30)
                print(json.dumps(answer, indent=1))
                if isinstance(answer, dict) and 'error' in answer:
                    sys.exit(1)
            case 'backup':
                with holding(instance.root / 'run/operation.lock'):
                    backup(instance, arguments.target)
            case 'service':
                print(service(instance, arguments.component, arguments.manager), end='')
            case 'start' | 'stop':
                with holding(instance.root / 'run/operation.lock'):
                    if arguments.command == 'start':
                        start(instance, arguments.timeout)
                    else:
                        stop(instance, arguments.timeout)
            case 'status':
                report, code = status(instance)
                print(json.dumps(report, indent=1))
                sys.exit(code)
    except (DeployError, OSError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f'botctl: {error}')


if __name__ == '__main__':
    main()
