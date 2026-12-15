import json
import tempfile
from pathlib import Path

import pytest

from cell import docker, execute, workspace
from fixtures import until
from runtime import DockerRuntime, checked

SAMPLE = '''
import errno, os, socket
from pathlib import Path

assert os.getuid() != 0
assert Path('marker').read_text() == 'own'
Path('output').write_text('allowed')
for path in forbidden:
    try:
        Path(path).read_bytes()
    except FileNotFoundError:
        continue
    raise AssertionError(path)
for name in ('BOT_SESSION', 'CELL_TEST_SECRET', 'AUTH_JWT_SECRET', 'OPENAI_API_KEY'):
    assert name not in os.environ and (name + '=').encode() not in Path('/proc/1/environ').read_bytes()
assert int(Path('/proc/self/status').read_text().split('CapEff:')[1].split()[0], 16) == 0
assert not Path('/proc/net/route').read_text().splitlines()[1:]
with socket.socket() as sock:
    sock.settimeout(1)
    assert sock.connect_ex(('192.0.2.1', 443)) == errno.ENETUNREACH
print('own=rw db=ENOENT secrets=absent outbound=ENETUNREACH sibling=ENOENT other_unit=ENOENT')
'''


def test_workspace_validation(tmp_path):
    with pytest.raises(ValueError):
        workspace(tmp_path, 'owner', '..')
    nested = tmp_path / 'home/users/owner/threads/main/user-data'
    nested.mkdir(parents=True)
    (nested / 'workspace').symlink_to(tmp_path)
    with pytest.raises(ValueError):
        workspace(tmp_path, 'owner', 'main')


def test_cell_boundary_and_destroy(monkeypatch):
    monkeypatch.setenv('CELL_TEST_SECRET', 'synthetic')
    base = Path(tempfile.mkdtemp(prefix='.state-cell-', dir='.')).resolve()
    unit, other = DockerRuntime(base / 'heron'), DockerRuntime(base / 'crane')
    try:
        for runtime in (unit, other):
            runtime.provision()
            runtime.attach_volume()
        unit.resume()
        checked(unit.client.post('/api/bot-unit/admit', headers=unit.headers,
                                 json={'bot': 'heron', 'thread': 'bot-heron', 'seq': 1, 'text': 'remember cedar'}))
        own = until(lambda: next(unit.root.glob('home/users/*/threads/bot-heron/user-data/workspace/note.txt'), None)).parent
        owner = own.parents[3].name
        assert own == workspace(unit.root, owner, 'bot-heron')
        assert docker('exec', unit.name, 'python', '-c', '''
import os
from pathlib import Path
db = Path('/unit/db/deerflow.db')
assert db.is_file() and os.access(db, os.R_OK) and os.environ['BOT_SESSION']
assert db in [path.resolve() for path in Path('/proc/1/fd').iterdir()]
print('visible')''') == 'visible'
        print('Gateway PID 1: /unit/db/deerflow.db open, BOT_SESSION set')
        sibling = own.parents[2] / 'sibling/user-data/workspace'
        foreign = other.root / own.relative_to(unit.root)
        for path, marker in ((own, 'own'), (sibling, 'sibling'), (foreign, 'foreign')):
            path.mkdir(parents=True, exist_ok=True)
            (path / 'marker').write_text(marker)
        cell = unit.start_cell(owner, 'bot-heron')
        peer = unit.start_cell(owner, 'sibling')
        separate = other.start_cell(owner, 'bot-heron')
        assert len({cell, peer, separate}) == 3
        info, = json.loads(docker('inspect', cell))
        mount, = info['Mounts']
        assert mount['Type'] == 'bind' and mount['Destination'] == '/workspace' and mount['Source'].endswith(str(own))
        policy = info['HostConfig']
        assert policy['NetworkMode'] == 'none' and policy['ReadonlyRootfs'] and policy['CapDrop'] == ['ALL']
        assert 'no-new-privileges' in policy['SecurityOpt']
        forbidden = ['/unit/db/deerflow.db', '/unit/' + str(sibling.relative_to(unit.root) / 'marker'),
                     '/workspace/../../../sibling/user-data/workspace/marker', str(sibling / 'marker'),
                     str(foreign / 'marker'), '/units/' + str(foreign.relative_to(base) / 'marker')]
        print(execute(cell, f'forbidden = {forbidden!r}\n' + SAMPLE))
        assert (own / 'output').read_text() == 'allowed'
        assert execute(peer, "print(open('marker').read())") == 'sibling'
        unit.destroy()
        assert not unit.root.exists() and not own.exists() and not sibling.exists()
        assert execute(separate, "print(open('marker').read())") == 'foreign'
        other.destroy()
        remaining = docker('ps', '-aq', '--no-trunc').splitlines()
        assert not {cell, peer, separate}.intersection(remaining) and not foreign.exists()
        print('cleanup: removed 2+1 cells and workspaces, other unit survived first deletion')
    finally:
        unit.destroy()
        other.destroy()
        base.rmdir()
