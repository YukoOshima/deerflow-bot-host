"""Native DeerFlow tools in per-thread AIO sandbox containers, through the host-side cell broker."""
import json
import os
import tempfile
from pathlib import Path
from unittest import mock

import httpx
import pytest

from bot_host.edge.consumer import deliver
from bot_host.units.cells import close_unit, docker, network, scope, thread_mounts
from bot_host.units.runtime import CellRuntime, checked

pytestmark = pytest.mark.skipif(not os.environ.get('CELL_TESTS'), reason='set CELL_TESTS=1; needs Docker and the AIO image')

PROBE = '''
import errno, json, os, pathlib, socket, sys
def dial(host, port):
    with socket.socket() as sock:
        sock.settimeout(2)
        return errno.errorcode.get(sock.connect_ex((host, port)), "open")
environ = pathlib.Path("/proc/self/environ").read_bytes().decode()
print(json.dumps({
    "unit_files": [path for path in ("/unit", "/unit/db/deerflow.db", "/plugin") if os.path.exists(path)],
    "docker_socket": os.path.exists("/var/run/docker.sock"),
    "secrets": [name for name in ("BOT_SESSION", "BOOT_PERMIT", "CELL_KEY", "CELL_URL", "AUTH_JWT_SECRET", "DEER_FLOW_INTERNAL_AUTH_TOKEN") if name in environ],
    "threads": sorted(os.listdir("/mnt/user-data")),
    "internet": dial("192.0.2.1", 443),
    "gateway": dial(sys.argv[1], 8001),
    "host": dial(sys.argv[2], int(sys.argv[3])),
}))
'''


@pytest.fixture
def unit():
    base = Path(tempfile.mkdtemp(prefix='.state-cells-', dir='.')).resolve()
    runtime = CellRuntime(base / 'heron')
    yield runtime
    runtime.destroy()
    close_unit(runtime.root)


def boot(runtime):
    runtime.provision()
    runtime.attach_volume()
    runtime.resume()


def turn(runtime, seq, text):
    """One admitted turn through the native Gateway; returns the reply."""
    event = {'bot': 'heron', 'thread': 'bot-heron', 'seq': seq, 'text': text, 'attempt': 1}
    run = checked(runtime.client.post('/api/bot-unit/admit', headers=runtime.headers, json=event))['run_id']
    job = {'url': runtime.url, 'headers': runtime.headers, 'cookies': dict(runtime.client.cookies), 'event': {**event, 'run_id': run}}
    with mock.patch('builtins.input', return_value='imported'):
        return deliver(job)


def cells(root):
    return docker('ps', '-aq', '--no-trunc', '--filter', 'label=bot.unit=' + scope(root)).split()


def test_native_bash_runs_outside_the_unit_and_survives_a_stop(unit):
    boot(unit)
    assert cells(unit.root) == []  # nothing runs until a tool needs it
    first = turn(unit, 1, 'shell echo cedar > /mnt/user-data/workspace/note.txt; id -un; hostname')
    assert first['status'] == 'success', first
    cell, = cells(unit.root)
    assert cell[:12] in first['reply']  # the command ran in the cell, not in the unit
    note, = unit.root.glob('home/users/*/threads/bot-heron/user-data/workspace/note.txt')
    assert note.read_text() == 'cedar\n'

    (note.parent / 'probe.py').write_text(PROBE)
    address = json.loads(docker('inspect', unit.name))[0]['NetworkSettings']['Networks'][unit.network]['IPAddress']
    # The host's brokers listen where the unit reaches them, and a cell must not.
    host = docker('exec', unit.name, 'python', '-c', "import socket; print(socket.gethostbyname('host.docker.internal'))")
    broker = f'{host} {unit.broker.server.server_port}'
    reply = turn(unit, 2, f'shell python3 /mnt/user-data/workspace/probe.py {address} {broker}')['reply']
    found = json.loads(reply[reply.index('{'):reply.rindex('}') + 1])
    assert found == {'unit_files': [], 'docker_socket': False, 'secrets': [], 'internet': 'ENETUNREACH',
                     'gateway': 'ENETUNREACH', 'host': 'ENETUNREACH', 'threads': ['outputs', 'uploads', 'workspace']}
    # The unit shares the cell network to reach the sandbox API, but does not listen there.
    peer = json.loads(docker('inspect', unit.name))[0]['NetworkSettings']['Networks'][network(unit.root)]['IPAddress']
    reply = turn(unit, 3, f'shell python3 /mnt/user-data/workspace/probe.py {peer} {broker}')['reply']
    assert json.loads(reply[reply.index('{'):reply.rindex('}') + 1])['gateway'] == 'ECONNREFUSED'

    unit.pause()
    assert cells(unit.root) == [] and not docker('network', 'ls', '-q', '--filter', f'name={network(unit.root)}')
    boot(unit)
    again = turn(unit, 4, 'shell cat /mnt/user-data/workspace/note.txt; hostname')
    replacement, = cells(unit.root)
    assert replacement != cell and 'cedar' in again['reply'] and replacement[:12] in again['reply']

    unit.destroy()
    assert not unit.root.exists() and cells(unit.root) == []


def test_broker_scopes_every_call_to_one_unit(unit):
    boot(unit)
    broker = unit.broker
    port = broker.server.server_port
    key = next(known for known, entry in broker.units.items() if entry.root == unit.root)
    api = httpx.Client(base_url=f'http://127.0.0.1:{port}', headers={'X-API-Key': key}, trust_env=False)
    assert httpx.get(f'http://127.0.0.1:{port}/api/sandboxes', trust_env=False).status_code == 401
    owner = checked(unit.client.get('/api/v1/auth/me'))['id']
    thread = unit.root / 'home/users' / owner / 'threads/one/user-data'
    for name in ('workspace', 'uploads', 'outputs'):
        (thread / name).mkdir(parents=True)
    request = {'sandbox_id': 'probe', 'user_id': owner, 'thread_id': 'one'}
    for change in ({'thread_id': '../one'}, {'user_id': 'someone-else'}, {'sandbox_id': 'a/b'}, {'thread_id': None}):
        assert api.post('/api/sandboxes', json={**request, **change}).status_code == 422
    hostile = {**request, 'extra_mounts': [{'host_path': str(unit.root / 'db'), 'container_path': '/mnt/skills/public', 'read_only': False}]}
    info = checked(api.post('/api/sandboxes', json=hostile))
    mounts = json.loads(docker('inspect', info['container_id']))[0]['Mounts']
    assert sorted(mount['Destination'] for mount in mounts if mount['Type'] == 'bind') == [
        '/mnt/user-data/outputs', '/mnt/user-data/uploads', '/mnt/user-data/workspace']
    assert checked(api.post('/api/sandboxes', json=request))['container_id'] == info['container_id']
    assert checked(api.get('/api/sandboxes'))['count'] == 1

    other = unit.root.parent / 'crane'
    try:
        foreign = httpx.Client(base_url=api.base_url, headers={'X-API-Key': broker.admit(other)}, trust_env=False)
        assert checked(foreign.get('/api/sandboxes'))['count'] == 0
        assert foreign.get('/api/sandboxes/probe').status_code == 404
        assert foreign.delete('/api/sandboxes/probe').status_code == 200
        assert checked(api.get('/api/sandboxes/probe/presence'))['container_id'] == info['container_id']
    finally:
        broker.revoke(other)
    assert api.delete('/api/sandboxes/probe/recovery', params={'pod_uid': 'stale'}).status_code == 409
    assert api.delete('/api/sandboxes/probe').status_code == 200
    assert checked(api.get('/api/sandboxes/probe/presence')) == {'sandbox_id': 'probe', 'exists': False, 'container_id': None}

    # Revoking a unit that is still running stops its cells and its access.
    checked(api.post('/api/sandboxes', json=request))
    broker.revoke(unit.root)
    assert unit.status() == 'running' and cells(unit.root) == []
    assert api.post('/api/sandboxes', json=request).status_code == 401


def test_another_unit_cannot_use_this_gateway(unit):
    """A second container stands in for a compromised unit: own network, same image, same host address."""
    boot(unit)
    address = json.loads(docker('inspect', unit.name))[0]['NetworkSettings']['Networks'][unit.network]['IPAddress']
    port = unit.url.rpartition(':')[2]
    account = {'email': 'other@example.com', 'password': 'Another-unit-1!'}
    code = f"""
import httpx
def ask(base, path):
    try:
        return httpx.post(base + path, json={account!r}, timeout=3, trust_env=False).status_code
    except httpx.TransportError as error:
        return type(error).__name__
direct, published = 'http://{address}:8001', 'http://host.docker.internal:{port}'
print(ask(direct, '/api/v1/auth/register'), ask(published, '/api/v1/auth/register'), ask(published, '/api/v1/auth/initialize'))
"""
    other = CellRuntime(unit.root.parent / 'crane')
    docker('network', 'create', '--label', other.label, other.network)
    try:
        image = json.loads(docker('inspect', unit.name))[0]['Config']['Image']
        seen = docker('run', '--rm', '--network', other.network, '--entrypoint', '/srv/backend/.venv/bin/python', image, '-c', code)
    finally:
        other._evict()
    direct, register, claim = seen.split()
    assert direct in ('ConnectTimeout', 'ConnectError')  # no route between unit networks
    # Docker Desktop still maps the host's loopback ports, so the Gateway itself must refuse.
    assert (register, claim) == ('403', '409')


def test_thread_mounts_reject_symlinks(tmp_path):
    base = tmp_path.resolve() / 'home/users/owner/threads/main/user-data'
    base.mkdir(parents=True)
    for name in ('uploads', 'outputs'):
        (base / name).mkdir()
    (base / 'workspace').symlink_to(tmp_path)
    with pytest.raises(ValueError):
        thread_mounts(tmp_path.resolve(), 'owner', 'main')
