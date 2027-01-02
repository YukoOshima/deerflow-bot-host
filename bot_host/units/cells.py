"""Host-side cell broker: DeerFlow's provisioner API over one Docker container per sandbox ID.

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
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from bot_host.units.containers import docker, remove_containers, remove_networks

IMAGE = os.environ.get('CELL_IMAGE', 'enterprise-public-cn-beijing.cr.volces.com/vefaas-public/all-in-one-sandbox:1.11.0')
NAME = re.compile('[A-Za-z0-9][A-Za-z0-9_-]{0,127}')
SHARED = ('workspace', 'uploads', 'outputs')
MAX_CELLS = 4  # per unit; each may use 2 GB
MAX_BODY = 65536
CAPACITY = {'max_bash_sessions': 'AIO_BASH_MAX_SESSIONS', 'max_shell_sessions': 'MAX_SHELL_SESSIONS'}


class Full(Exception):
    pass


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
    for option, name in CAPACITY.items():
        if (value := request.get(option)) is not None:
            if type(value) is not int or not 0 < value <= 200:
                raise ValueError('unsupported capacity')
            capacity += ['-e', f'{name}={value}']
    if info := inspect(root, sandbox_id):
        if info['State']['Running']:
            return describe(info)
        docker('rm', '-f', info['Id'])
    if len(docker('ps', '-aq', '--filter', 'label=bot.unit=' + scope(root)).split()) >= MAX_CELLS:
        raise Full
    # The capability set and seccomp option are the ones DeerFlow uses for this image.
    try:
        docker('run', '-d', '--name', container(root, sandbox_id), '--label', 'bot.unit=' + scope(root),
               '--label', 'bot.sandbox=' + sandbox_id, '--network', network(root), '--cap-drop=ALL',
               *(f'--cap-add={cap}' for cap in ('CHOWN', 'FOWNER', 'SETUID', 'SETGID', 'DAC_OVERRIDE')),
               '--security-opt=no-new-privileges', '--security-opt=seccomp=unconfined',
               '--pids-limit=512', '--memory=2g', '--cpus=2', *capacity, *mounts, IMAGE)
    except RuntimeError:
        docker('rm', '-f', container(root, sandbox_id), check=False)  # a failed start leaves a created container
        raise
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
    label = 'bot.unit=' + scope(root)
    remove_containers(label)
    remove_networks(label)  # a unit that outlives its key keeps running, but loses the path to its cells


@dataclass(eq=False)
class Unit:
    root: Path
    lock: threading.Lock = field(default_factory=threading.Lock)
    live: bool = True


class Handler(BaseHTTPRequestHandler):
    timeout = 10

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
            return 200, {'status': 'ok'}
        unit = self.server.broker.unit(self.headers.get('X-API-Key', ''))
        if unit is None:
            return 401, {'detail': 'unknown unit key'}
        url = urlsplit(self.path)
        parts = url.path.strip('/').split('/')
        if parts[:2] != ['api', 'sandboxes'] or len(parts) > 4 or not all(NAME.fullmatch(part) for part in parts[2:]):
            return 404, {'detail': 'not found'}
        length = int(self.headers.get('Content-Length') or 0)
        if not 0 <= length <= MAX_BODY:
            return 413, {'detail': 'unsupported request size'}
        body = self.rfile.read(length)  # before the lock: only this connection waits for a slow sender
        with unit.lock:
            if not unit.live:  # revoked while this request waited
                return 401, {'detail': 'unknown unit key'}
            return self.operate(unit.root, parts[2:], body, parse_qs(url.query))

    def operate(self, root, parts, body, query):
        match self.command, parts:
            case 'POST', []:
                return 200, create(root, json.loads(body))
            case 'GET', []:
                cells = listing(root)
                return 200, {'sandboxes': cells, 'count': len(cells)}
            case 'GET', [sandbox_id]:
                info = inspect(root, sandbox_id)
                return (200, describe(info)) if info else (404, {'detail': 'absent'})
            case 'GET', [sandbox_id, 'presence']:
                info = inspect(root, sandbox_id)
                return 200, {'sandbox_id': sandbox_id, 'exists': bool(info), 'container_id': info and info['Id']}
            case 'DELETE', [sandbox_id]:
                remove(root, sandbox_id)
                return 200, {'sandbox_id': sandbox_id}
            case 'DELETE', [sandbox_id, 'recovery']:
                done = remove(root, sandbox_id, query.get('pod_uid', [''])[0])
                return 200 if done else 409, {'sandbox_id': sandbox_id}
        return 404, {'detail': 'not found'}

    def do_GET(self):
        self.close_connection = True
        try:
            status, body = self.handle_api()
        except Full:
            status, body = 429, {'detail': f'at most {MAX_CELLS} cells per unit'}
        except (KeyError, TypeError, ValueError) as error:
            status, body = 422, {'detail': str(error)[:200]}
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            print('cell broker:', error, flush=True)
            status, body = 500, {'detail': 'cell operation failed'}
        try:
            self.reply(status, body)
        except OSError:
            pass  # the unit went away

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
        with self.lock:
            return next((unit for known, unit in self.units.items() if secrets.compare_digest(known.encode(), key.encode())), None)

    def admit(self, root):
        self.revoke(root)  # cells of an earlier boot
        open_unit(root)
        key = secrets.token_hex(32)
        with self.lock:
            self.units[key] = Unit(root)
        return key

    def revoke_key(self, root):
        """End the key immediately so no new or waiting request can use this boot's cell key."""
        with self.lock:
            ended = [unit for unit in self.units.values() if unit.root == root]
            self.units = {key: unit for key, unit in self.units.items() if unit.root != root}
        for unit in ended:
            with unit.lock:
                unit.live = False

    def revoke(self, root):
        """End the key first, so that a late request cannot start a cell after the cleanup."""
        self.revoke_key(root)
        close_unit(root)

    def close(self):
        self.server.shutdown()
        self.server.server_close()


_shared = None
_shared_lock = threading.Lock()


def shared():
    """The broker of this host process. All units use the same one."""
    global _shared
    with _shared_lock:
        _shared = _shared or Broker()
        return _shared
