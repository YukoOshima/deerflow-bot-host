"""Host-side cell broker: DeerFlow's provisioner API over one Docker container per (unit, thread).

A unit gets a URL and a per-boot key, never a Docker socket. The key selects the unit. The broker
derives every mount from that unit's own root and ignores the host paths in the request.
"""
import hashlib
import json
import os
import re
import secrets
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

IMAGE = os.environ.get('CELL_IMAGE', 'enterprise-public-cn-beijing.cr.volces.com/vefaas-public/all-in-one-sandbox:1.11.0')
NAME = re.compile('[A-Za-z0-9][A-Za-z0-9_-]{0,127}')
SHARED = ('workspace', 'uploads', 'outputs')
CAPACITY = {'max_bash_sessions': 'AIO_BASH_MAX_SESSIONS', 'max_shell_sessions': 'MAX_SHELL_SESSIONS'}


def docker(*args, check=True):
    done = subprocess.run(['docker', *args], text=True, capture_output=True, timeout=60, check=False)
    if check and done.returncode:
        raise RuntimeError(f'docker {args[0]}: {done.stderr.strip()[:300]}')
    return done.stdout.strip()


def scope(root):
    return hashlib.sha256(os.fsencode(root)).hexdigest()[:20]


def network(root):
    return 'bot-net-' + scope(root)


def container(root, sandbox_id):
    return f'bot-cell-{scope(root)}-{hashlib.sha256(sandbox_id.encode()).hexdigest()[:16]}'


def thread_mounts(root, user, thread):
    if not all(isinstance(name, str) and NAME.fullmatch(name) for name in (user, thread)):
        raise ValueError('unsafe thread identity')
    base = root / 'home/users' / user / 'threads' / thread / 'user-data'
    mounts = []
    for name in SHARED:
        path = base / name
        if ',' in str(path) or path.resolve() != path or not path.is_dir():
            raise ValueError('expected an existing thread directory without symlinks')
        mounts += ['--mount', f'type=bind,src={path},dst=/mnt/user-data/{name},bind-recursive=disabled']
    return mounts


def inspect(root, sandbox_id):
    raw = docker('inspect', container(root, sandbox_id), check=False)
    return json.loads(raw)[0] if raw and raw != '[]' else None


def describe(info):
    name = info['Name'].lstrip('/')
    phase = 'Running' if info['State']['Running'] else 'Failed'
    # DeerFlow admits Bash commands only when the capacity is reported, so read it from the container.
    environment = dict(item.split('=', 1) for item in info['Config']['Env'])
    capacity = {field: int(environment[name]) for field, name in CAPACITY.items() if name in environment}
    return {'sandbox_id': info['Config']['Labels']['bot.sandbox'], 'sandbox_url': f'http://{name}:8080',
            'status': phase, 'container_id': info['Id'], **capacity}


def create(root, request):
    sandbox_id = request['sandbox_id']
    if not isinstance(sandbox_id, str) or not NAME.fullmatch(sandbox_id):
        raise ValueError('unsafe sandbox id')
    mounts = thread_mounts(root, request.get('user_id'), request.get('thread_id'))
    capacity = []
    for field, name in CAPACITY.items():
        if (value := request.get(field)) is not None:
            if type(value) is not int or not 0 < value <= 200:
                raise ValueError('unsupported capacity')
            capacity += ['-e', f'{name}={value}']
    if info := inspect(root, sandbox_id):
        if info['State']['Running']:
            return describe(info)
        docker('rm', '-f', info['Id'])
    # The capability set and seccomp option are the ones DeerFlow uses for this image.
    docker('run', '-d', '--name', container(root, sandbox_id), '--label', 'bot.unit=' + scope(root),
           '--label', 'bot.sandbox=' + sandbox_id, '--network', network(root), '--cap-drop=ALL',
           *(f'--cap-add={cap}' for cap in ('CHOWN', 'FOWNER', 'SETUID', 'SETGID', 'DAC_OVERRIDE')),
           '--security-opt=no-new-privileges', '--security-opt=seccomp=unconfined',
           '--pids-limit=512', '--memory=2g', '--cpus=2', *capacity, *mounts, IMAGE)
    return describe(inspect(root, sandbox_id))


def listing(root):
    ids = docker('ps', '-q', '--no-trunc', '--filter', 'label=bot.unit=' + scope(root)).split()
    return [describe(info) for info in (json.loads(docker('inspect', *ids)) if ids else [])]


def remove(root, sandbox_id, generation=None):
    info = inspect(root, sandbox_id)
    if info and generation not in (None, info['Id']):
        return False
    if info:
        docker('rm', '-f', info['Id'])
    return True


def open_unit(root):
    if not docker('network', 'ls', '-q', '--filter', f'name=^{network(root)}$'):
        docker('network', 'create', '--internal', '--label', 'bot.unit=' + scope(root),
               '--opt', 'com.docker.network.bridge.gateway_mode_ipv4=isolated', network(root))


def close_unit(root):
    label = 'label=bot.unit=' + scope(root)
    if ids := docker('ps', '-aq', '--filter', label).split():
        docker('rm', '-f', *ids)
    # A unit that outlives its key keeps running, but loses the path to its cells.
    attached = docker('network', 'inspect', '-f', '{{range $id, $_ := .Containers}}{{$id}} {{end}}', network(root), check=False)
    for endpoint in attached.split():
        docker('network', 'disconnect', '-f', network(root), endpoint)
    docker('network', 'rm', network(root), check=False)
    if docker('ps', '-aq', '--filter', label) or docker('network', 'ls', '-q', '--filter', label):
        raise RuntimeError('cell cleanup incomplete')


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def handle_api(self):
        if (self.command, self.path) == ('GET', '/health'):
            return self.reply(200, {'status': 'ok'})
        root = self.server.broker.unit(self.headers.get('X-API-Key', ''))
        if root is None:
            return self.reply(401, {'detail': 'unknown unit key'})
        url = urlsplit(self.path)
        parts = url.path.strip('/').split('/')
        if parts[:2] != ['api', 'sandboxes'] or len(parts) > 4 or not all(NAME.fullmatch(part) for part in parts[2:]):
            return self.reply(404, {'detail': 'not found'})
        length = int(self.headers.get('Content-Length') or 0)
        if length > 65536:
            return self.reply(413, {'detail': 'request too large'})
        with self.server.broker.lock:
            match self.command, parts[2:]:
                case 'POST', []:
                    return self.reply(200, create(root, json.loads(self.rfile.read(length))))
                case 'GET', []:
                    cells = listing(root)
                    return self.reply(200, {'sandboxes': cells, 'count': len(cells)})
                case 'GET', [sandbox_id]:
                    info = inspect(root, sandbox_id)
                    return self.reply(200, describe(info)) if info else self.reply(404, {'detail': 'absent'})
                case 'GET', [sandbox_id, 'presence']:
                    info = inspect(root, sandbox_id)
                    return self.reply(200, {'sandbox_id': sandbox_id, 'exists': bool(info), 'container_id': info and info['Id']})
                case 'DELETE', [sandbox_id]:
                    remove(root, sandbox_id)
                    return self.reply(200, {'sandbox_id': sandbox_id})
                case 'DELETE', [sandbox_id, 'recovery']:
                    generation = parse_qs(url.query).get('pod_uid', [''])[0]
                    done = remove(root, sandbox_id, generation)
                    return self.reply(200 if done else 409, {'sandbox_id': sandbox_id})
        self.reply(404, {'detail': 'not found'})

    def do_GET(self):
        try:
            self.handle_api()
        except (KeyError, TypeError, ValueError) as error:
            self.reply(422, {'detail': str(error)[:200]})
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            print('cell broker:', error, flush=True)
            self.reply(500, {'detail': 'cell operation failed'})

    do_POST = do_DELETE = do_GET


class Broker:
    """One loopback listener for the whole host. Docker Desktop maps it to host.docker.internal."""

    def __init__(self, address='127.0.0.1'):
        self.lock = threading.Lock()
        self.units = {}
        self.server = ThreadingHTTPServer((address, 0), Handler)
        self.server.daemon_threads = True
        self.server.broker = self
        self.url = f'http://host.docker.internal:{self.server.server_port}'
        threading.Thread(target=self.server.serve_forever, name='cell-broker', daemon=True).start()

    def unit(self, key):
        return next((root for known, root in self.units.items() if secrets.compare_digest(known.encode(), key.encode())), None)

    def admit(self, root):
        close_unit(root)  # cells of an earlier boot
        open_unit(root)
        key = secrets.token_hex(32)
        self.units[key] = root
        return key

    def revoke(self, root):
        """End the key first, so that a late request cannot start a cell after the cleanup."""
        with self.lock:
            self.units = {key: unit for key, unit in self.units.items() if unit != root}
            close_unit(root)

    def close(self):
        self.server.shutdown()
        self.server.server_close()
