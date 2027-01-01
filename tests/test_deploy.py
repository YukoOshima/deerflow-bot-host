"""Release archives, installs and the operation of one instance. Offline; nothing outside temporary directories changes."""
import importlib.util
import io
import json
import os
import plistlib
import re
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib
from pathlib import Path

import pytest
from packaging.requirements import Requirement

SOURCE = Path(__file__).resolve().parent.parent
REVISION = tomllib.loads((SOURCE / 'deploy/release.toml').read_text())['deerflow']['revision']
STUB_HOST = '''
import json, os, signal, socket, sys, time
from pathlib import Path
state = Path(sys.argv[sys.argv.index('--root') + 1])
(state / 'seen.json').write_text(json.dumps({'environment': dict(os.environ), 'arguments': sys.argv[1:]}))
if 'serve' not in sys.argv:
    sys.exit(print(json.dumps(sys.argv[-2:])))
time.sleep(float((state / 'delay').read_text()) if (state / 'delay').exists() else 0)
stops = []
signal.signal(signal.SIGTERM, lambda number, frame: stops.append(number))
listener = socket.socket(socket.AF_UNIX)
listener.bind(str(state / 'control.sock'))
listener.listen()
listener.settimeout(.05)
rows = json.loads((state / 'rows').read_text()) if (state / 'rows').exists() else []
while not stops:
    try:
        client = listener.accept()[0]
    except TimeoutError:
        continue
    with client, client.makefile('rw') as stream:
        stream.readline()
        stream.write(json.dumps(rows) + chr(10))
(state / 'control.sock').unlink()
while (state / 'linger').exists():
    time.sleep(.02)
(state / 'stops').write_text(str(len(stops)))
'''
STUB_WAIT = 'import time\ntime.sleep(600)\n'
STUB_ECHO = 'import json, sys\nprint(json.dumps(sys.argv[1:]))\n'
STUB_WEBHOOK = '''
import json, os, socket, sys
from pathlib import Path
state = Path(sys.argv[sys.argv.index('--root') + 1])
(state / 'webhook.json').write_text(json.dumps({'environment': dict(os.environ), 'arguments': sys.argv[1:]}))
with socket.create_server(('127.0.0.1', int(sys.argv[-1]))) as listener:
    while True:
        listener.accept()[0].close()
'''
LOCK = '[[package]]\nname = "lark-oapi"\nversion = "{}"\n'
SDK = dict(re.findall('(.+)==(.+)', (SOURCE / 'requirements-im.txt').read_text()))['lark-oapi']


def load(name):
    spec = importlib.util.spec_from_file_location(f'deploy_{name}', SOURCE / f'deploy/{name}.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


release, botctl = load('release'), load('botctl')


def git(root, *arguments):
    identity = ('-c', 'user.name=test', '-c', 'user.email=test@example.com', '-c', 'commit.gpgsign=false')
    return subprocess.run(['git', '-C', root, *identity, *arguments], check=True, capture_output=True, text=True).stdout.strip()


def commit(root):
    git(root, 'add', '--all', '--force')
    git(root, 'commit', '--quiet', '--no-verify', '--message', 'state')
    return git(root, 'rev-parse', 'HEAD')


@pytest.fixture
def short():
    """Unix sockets need a shorter path than pytest offers on macOS."""
    root = Path(tempfile.mkdtemp(prefix='bot-', dir='/tmp')).resolve()
    yield root
    shutil.rmtree(root)


@pytest.fixture
def repository(tmp_path):
    """The release files of the working tree in a repository of their own."""
    root = tmp_path / 'repository'
    for name in release.select(SOURCE, release.settings(SOURCE)['files']):
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(SOURCE / name, target)
    git(root.parent, 'init', '--quiet', root)
    commit(root)
    return root


def members(archive):
    with tarfile.open(archive) as bundle:
        return {member.name: member for member in bundle}


def test_release_has_the_runtime_and_nothing_else(repository, tmp_path):
    for name in ('.env', 'private.pem', '.state/control.db', '.runtime/revision', 'unit/__pycache__/bot.pyc', 'notes.py'):
        path = repository / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('secret')
    result = release.build(repository, tmp_path / 'out')
    found = members(result['archive'])
    assert not result['dirty'] and all(member.isreg() for member in found.values())
    assert {'host.py', 'bot_host/__init__.py', 'bot_host/process.py', 'bot_host/edge/consumer.py', 'bot_host/units/sentinel.py', 'bot_host/cloud/cloud.py',
            'bot_host/snapshots/object_store.py', 'bot_host/edge/stream_events.py', 'bot_host/units/native_models.py',
            'bot_host/desk/desk.html', 'bot_host/im/im_feishu.py', 'unit/launch.py', 'RELEASE.json'} <= found.keys()
    assert not [name for name in found if name.startswith(('test_', '.', 'evidence', 'drills', 'extension')) or 'fixture' in name or 'pycache' in name]
    assert not {'private.pem', 'notes.py', 'unit/shutdown_model.py'} & found.keys()


def test_release_has_every_optional_part_and_guide(repository, tmp_path):
    found = members(release.build(repository, tmp_path)['archive']).keys()
    commands = {'cloud_recovery.py', 'cloud_acceptance.py', 'unit_maintenance.py', 'unit_snapshot.py', 'unit_recovery.py', 'im_bridge.py', 'webhook.py'}
    assert commands | {'requirements-im.txt', 'bot_host/owner.py', 'bot_host/webhook.py', 'bot_host/cloud_acceptance.py'} <= found
    for area, modules in (('cloud', 'cloud cloud_api cloud_journal cloud_maintenance cloud_recovery cloud_replace cloud_restore cloud_snapshot cloud_volumes'),
                          ('snapshots', 'object_store unit_maintenance unit_recovery unit_snapshot'), ('im', 'im_bridge im_core im_feishu im_telegram')):
        assert {f'bot_host/{area}/{module}.py' for module in modules.split()} <= found
    guides = {name for name in found if name.endswith('.md')}
    assert {'README.md', 'DEPLOY.md', 'OWNER.md', 'IM.md', 'WEBHOOK.md', 'CLOUD.md'} <= guides
    for guide in guides - {'RESULTS.md'}:
        links = re.findall(r'\]\((?!https?:|#)([^)#]+)', (repository / guide).read_text())
        assert set(links) <= found, guide
    assert '](DEPLOY.md)' in (repository / 'README.md').read_text().partition('\n## ')[0]

    (repository / 'IM.md').write_text('[later](LATER.md#part)')
    with pytest.raises(release.ReleaseError, match='LATER.md is missing'):
        release.build(repository, tmp_path, allow_dirty=True)
    (repository / 'LATER.md').write_text('')
    assert 'LATER.md' in members(release.build(repository, tmp_path, allow_dirty=True)['archive'])


def test_the_cloud_image_holds_the_whole_maintenance_program(repository):
    from bot_host.cloud import cloud_maintenance

    recipe = (repository / 'Dockerfile.cloud').read_text()
    pending, needed = ['unit_maintenance.py'], set()
    while pending:
        name = pending.pop()
        if name not in needed:
            needed.add(name)
            pending.extend(release.references(repository, name))
    copied = {name: target + Path(name).name for names, target in re.findall('^COPY (.+) (/maintenance/.*)$', recipe, re.MULTILINE) for name in names.split()}
    assert copied == {name: f'/maintenance/{name}' for name in needed} and cloud_maintenance.PROGRAM == '/maintenance/unit_maintenance.py'
    assert f'ENTRYPOINT ["{cloud_maintenance.PYTHON}"' in (repository / 'Dockerfile').read_text()


def test_archive_is_reproducible(repository, tmp_path):
    first = release.build(repository, tmp_path / 'first')
    clone = tmp_path / 'clone'
    git(tmp_path, 'clone', '--quiet', repository, clone)
    os.utime(clone / 'host.py', (1, 1))
    (clone / 'host.py').chmod(0o600)
    git(clone, 'config', 'core.fileMode', 'false')
    second = release.build(clone, tmp_path / 'second')
    assert first['sha256'] == second['sha256'] and first['release'] == second['release']


def test_uncommitted_files_need_consent_and_mark_the_version(repository, tmp_path):
    clean = release.build(repository, tmp_path)
    with (repository / 'host.py').open('a') as file:
        file.write('\n')
    with pytest.raises(release.ReleaseError, match='commit these files'):
        release.build(repository, tmp_path)
    changed = release.build(repository, tmp_path, allow_dirty=True)
    assert changed['dirty'] == ['host.py'] and '+dirty-' in changed['release'] and changed['release'] != clean['release']


def test_build_fails_closed(repository, tmp_path):
    for name in ('unit/surprise.py', 'bot_host/surprise.py', 'bot_host/desk/surprise.html'):
        (repository / name).write_text('')
        with pytest.raises(release.ReleaseError, match=name):
            release.build(repository, tmp_path)
        (repository / name).unlink()
    (repository / 'drills').mkdir()
    (repository / 'drills/fixtures.py').write_text('')
    original = (repository / 'desk.py').read_text()
    (repository / 'desk.py').write_text(original + '\nfrom drills import fixtures\n')
    with pytest.raises(release.ReleaseError, match='development file drills/fixtures.py'):
        release.build(repository, tmp_path, allow_dirty=True)
    (repository / 'desk.py').unlink()
    (tmp_path / 'outside').write_text(original)
    (repository / 'desk.py').symlink_to(tmp_path / 'outside')
    with pytest.raises(release.ReleaseError, match='link'):
        release.build(repository, tmp_path, allow_dirty=True)


@pytest.mark.parametrize('text', [
    'from bot_host.desk import extra', 'import bot_host.desk.extra', 'from bot_host.desk.extra import name', 'from . import extra', 'from .extra import name',
    'from ..desk.extra import name', 'def later():\n    from bot_host.desk import extra', "command('bot_host.desk.extra')", "ROOT / 'bot_host/desk/extra.py'", "'extra.py'",
])
def test_release_follows_every_way_to_a_module(repository, tmp_path, text):
    (repository / 'bot_host/desk/extra.py').write_text("PAGE = 'extra.css'\nfrom unit import fixture\n")
    (repository / 'bot_host/desk/extra.css').write_text('')
    page = repository / 'bot_host/desk/desk.py'
    page.write_text(page.read_text() + '\n' + text + '\n')
    assert {'bot_host/desk/extra.py', 'bot_host/desk/extra.css'} <= members(release.build(repository, tmp_path, allow_dirty=True)['archive']).keys()
    (repository / 'unit/fixture.py').write_text('')
    with pytest.raises(release.ReleaseError, match='development file unit/fixture.py'):
        release.build(repository, tmp_path, allow_dirty=True)


def rewrite(archive, target, change):
    with tarfile.open(archive) as bundle:
        items = [(member, bundle.extractfile(member).read()) for member in bundle]
    with tarfile.open(target, 'w') as bundle:
        for member, content in change(items):
            member.size = len(content)
            bundle.addfile(member, io.BytesIO(content))


def test_archive_is_verified_before_it_is_unpacked(repository, tmp_path):
    result = release.build(repository, tmp_path / 'out')
    archive, altered = Path(result['archive']), tmp_path / 'altered.tar'
    manifest, contents = release.unpack(archive, result['sha256'])
    assert release.identity(manifest) == result['release'] and len(contents) == len(manifest['files']) + 1
    with pytest.raises(release.ReleaseError, match='sha256'):
        release.unpack(archive, '0' * 64)

    def tampered(items):
        return [(member, content + b'\n' if member.name == 'host.py' else content) for member, content in items]

    def extra(items):
        return [*items, (tarfile.TarInfo('json.py'), b'')]

    def link(items):
        member = tarfile.TarInfo('state')
        member.type, member.linkname = tarfile.SYMTYPE, '/etc'
        return [*items, (member, b'')]

    def escaping(items):
        manifest['files']['../outside'] = manifest['files']['host.py']
        text = json.dumps(manifest).encode()
        return [(member, text if member.name == 'RELEASE.json' else content) for member, content in items]

    for change, message in ((tampered, 'manifest'), (extra, 'manifest'), (link, 'unexpected'), (escaping, 'unsafe')):
        rewrite(archive, altered, change)
        with pytest.raises(release.ReleaseError, match=message):
            release.unpack(altered)


@pytest.fixture
def upstream(repository, tmp_path, monkeypatch):
    """A small DeerFlow repository, and a uv that only creates the environment directory."""
    root = tmp_path / 'upstream'
    for name in ('backend/uv.lock', 'contracts/contract.json', 'frontend/ignored'):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(LOCK.format(SDK) if name.endswith('.lock') else name)
    git(tmp_path, 'init', '--quiet', root)
    pinned = commit(root)
    (root / 'backend/later').write_text('')
    commit(root)
    metadata = repository / 'deploy/release.toml'
    metadata.write_text(metadata.read_text().replace(REVISION, pinned))
    commit(repository)
    tools = tmp_path / 'tools'
    tools.mkdir()
    (tools / 'uv').write_text('#!/bin/sh\necho "$@" >> "$UV_LOG"\n[ ! -e "$UV_LOG.fail" ] || exit 1\n'
                              '[ -z "${UV_PROJECT_ENVIRONMENT:-}" ] || mkdir -p "$UV_PROJECT_ENVIRONMENT"\n')
    (tools / 'uv').chmod(0o755)
    monkeypatch.setenv('PATH', f'{tools}:{os.environ["PATH"]}')
    monkeypatch.setenv('UV_LOG', str(tmp_path / 'uv.log'))
    return root


def test_install_upgrade_and_rollback(repository, upstream, tmp_path):
    prefix, log = tmp_path / 'prefix', tmp_path / 'uv.log'
    first = release.build(repository, tmp_path / 'out')
    (tmp_path / 'uv.log.fail').touch()
    with pytest.raises(release.ReleaseError, match='uv sync'):
        release.install(Path(first['archive']), prefix, str(upstream))
    with pytest.raises(release.ReleaseError, match='not completely installed'):
        release.activate(prefix, first['release'])
    (tmp_path / 'uv.log.fail').unlink()
    installed = Path(release.install(Path(first['archive']), prefix, str(upstream), first['sha256'])['path'])
    assert (installed / '.runtime/contracts/contract.json').is_file() and (installed / '.venv').is_dir()
    assert not (installed / '.runtime/backend/later').exists() and not (installed / '.runtime/frontend').exists()
    assert not (installed / '.fetch').exists() and '--frozen --no-dev' in log.read_text()
    assert stat.S_IMODE((installed / 'unit/launch.py').stat().st_mode) == 0o644 and os.access(installed / 'deploy/botctl', os.X_OK)
    assert release.install(Path(first['archive']), prefix, str(upstream))['installed'] == 'earlier'
    with pytest.raises(release.ReleaseError, match='--cloud'):
        release.install(Path(first['archive']), prefix, str(upstream), cloud=True)

    assert json.loads((installed / 'INSTALLED.json').read_text()) == {
        'release': first['release'], 'cloud': False, 'pi_durable': False,
    }
    with pytest.raises(release.ReleaseError, match='--pi-durable'):
        release.install(Path(first['archive']), prefix, str(upstream), pi_durable=True)

    (repository / 'bot_host/desk/desk.html').write_text('next')
    commit(repository)
    second = release.build(repository, tmp_path / 'out')
    release.install(Path(second['archive']), prefix, str(upstream), cloud=True)
    assert '--require-hashes' in log.read_text()
    for chosen in (first, second, first):
        release.activate(prefix, chosen['release'])
        assert (prefix / 'current').resolve().name == chosen['release']
    (installed / 'host.py').write_text('changed')
    with pytest.raises(release.ReleaseError, match='changed after'):
        release.activate(prefix, first['release'])
    for name in ('..', '../releases', second['release'] + '/..'):
        with pytest.raises(release.ReleaseError, match='not completely installed'):
            release.activate(prefix, name)


def test_install_pi_durable_runs_npm_ci_ignore_scripts(repository, upstream, tmp_path, monkeypatch):
    npm_log = tmp_path / 'npm.log'
    tools = tmp_path / 'npm-tools'
    tools.mkdir()
    (tools / 'npm').write_text('#!/bin/sh\necho "$@" >> "$NPM_LOG"\n')
    (tools / 'npm').chmod(0o755)
    monkeypatch.setenv('PATH', f'{tools}:{os.environ["PATH"]}')
    monkeypatch.setenv('NPM_LOG', str(npm_log))

    prefix = tmp_path / 'prefix'
    built = release.build(repository, tmp_path / 'out')
    installed = Path(release.install(Path(built['archive']), prefix, str(upstream), pi_durable=True)['path'])
    assert json.loads((installed / 'INSTALLED.json').read_text()) == {
        'release': built['release'], 'cloud': False, 'pi_durable': True,
    }
    assert npm_log.read_text().strip() == f'--prefix {installed / "pi_sidecar"} ci --ignore-scripts'
    with pytest.raises(release.ReleaseError, match='--pi-durable'):
        release.install(Path(built['archive']), prefix, str(upstream), pi_durable=False)

    # Legacy INSTALLED.json without `pi_durable` behaves as `pi_durable=False`.
    legacy = json.loads((installed / 'INSTALLED.json').read_text())
    legacy.pop('pi_durable')
    (installed / 'INSTALLED.json').write_text(json.dumps(legacy) + '\n')
    assert release.install(Path(built['archive']), prefix, str(upstream), pi_durable=False)['installed'] == 'earlier'
    with pytest.raises(release.ReleaseError, match='--pi-durable'):
        release.install(Path(built['archive']), prefix, str(upstream), pi_durable=True)


def test_install_needs_the_sdk_version_of_the_frozen_runtime(repository, upstream, tmp_path):
    (repository / 'requirements-im.txt').write_text('lark-oapi==0.0.1\n')
    commit(repository)
    archive = Path(release.build(repository, tmp_path / 'out')['archive'])
    with pytest.raises(release.ReleaseError, match=f'pins lark-oapi 0.0.1, but the DeerFlow uv.lock has {re.escape(SDK)}'):
        release.install(archive, tmp_path / 'prefix', str(upstream))
    assert not (tmp_path / 'uv.log').exists() and not list((tmp_path / 'prefix').rglob('INSTALLED.json'))


@pytest.mark.parametrize(('requirements', 'lock', 'message'), [
    ('lark-oapi>=1', LOCK.format('1'), 'must pin'), ('lark-oapi==1', '', 'has nothing'),
    ('lark-oapi==1', LOCK.format('1') + LOCK.format('2'), 'has 1, 2'),
])
def test_unclear_sdk_pins_are_refused(tmp_path, requirements, lock, message):
    (tmp_path / '.runtime/backend').mkdir(parents=True)
    (tmp_path / '.runtime/backend/uv.lock').write_text(lock)
    (tmp_path / 'requirements-im.txt').write_text(requirements)
    with pytest.raises(release.ReleaseError, match=message):
        release.check_pins(tmp_path)


def test_pins_agree():
    assert f'DEERFLOW_REV:-{REVISION}' in (SOURCE / 'setup.sh').read_text()
    base = release.settings(SOURCE)['image']['base']
    assert (SOURCE / 'Dockerfile').read_text().startswith(f'FROM {base}\n')
    pinned = dict(re.findall(r'^([\w.-]+)==([^\s;]+)', (SOURCE / 'deploy/requirements-cloud.lock').read_text(), re.MULTILINE))
    assert {'kubernetes', 'boto3'} <= pinned.keys()
    storage = (SOURCE / 'requirements-storage.txt').read_text()
    development = (SOURCE / 'requirements-cloud.txt').read_text().replace('-r requirements-storage.txt\n', storage)
    released = set(map(Requirement, (SOURCE / 'deploy/requirements-cloud.in').read_text().split()))
    assert set(map(Requirement, development.split())) == released
    assert all(pinned[requirement.name] in requirement.specifier for requirement in released)
    backend = SOURCE / '.runtime/backend/uv.lock'
    if not backend.is_file():
        pytest.skip('needs the snapshot of setup.sh')
    locked = {}
    for package in tomllib.loads(backend.read_text())['package']:
        locked.setdefault(package['name'], set()).add(package.get('version'))
    assert not {name: version for name, version in pinned.items() if name in locked and version not in locked[name]}
    release.check_pins(SOURCE)
    for requirement in map(Requirement, (SOURCE / 'requirements-im.txt').read_text().split()):
        assert all(version in requirement.specifier for version in locked[requirement.name]), requirement


def create(root, backend='process', **settings):
    botctl.create(root, backend)
    configure(root, **settings)
    return root


def configure(root, **settings):
    config = root / 'config.toml'
    text = config.read_text()
    for table, addition in settings.items():
        for line in addition.splitlines():
            name = line.partition(' = ')[0]
            head, mark, tail = text.partition(f'[{table}]\n')
            body, following, rest = tail.partition('\n[')
            body = '\n'.join([*(kept for kept in body.splitlines() if not kept.startswith(name + ' = ')), line, ''])
            text = head + mark + body + following + rest
    config.write_text(text)


def test_new_instance_is_private_and_defaults_to_containers(short):
    root = short / 'instance'
    botctl.create(root, 'docker')
    assert all(stat.S_IMODE(path.stat().st_mode) == (0o700 if path.is_dir() else 0o600) for path in (root, *root.rglob('*')))
    instance = botctl.Instance(root)
    assert instance.edge['backend'] == 'docker' and instance.enabled() == ['edge']
    with pytest.raises(botctl.DeployError, match='not empty'):
        botctl.create(root, 'docker')


@pytest.mark.parametrize(('settings', 'message'), [
    ({'edge': 'backend = "podman"'}, 'backend'), ({'edge': 'idle_seconds = "5"'}, 'types'), ({'edge': 'typo = 1'}, 'names'),
    ({'desk': 'port = 0'}, 'port'), ({'webhook': 'port = 65536'}, 'port'), ({'webhook': 'host = "0.0.0.0"'}, 'names'),
    ({'desk': 'enabled = true', 'webhook': 'enabled = true\nport = 8787'}, 'different ports'),
    ({'edge': 'owner_gateway = "https://a"', 'desk': 'enabled = true'}, 'workspace_origin'), ({'im': 'config = "../im.json"'}, 'file name'),
    ({'environment': 'PYTHONPATH = "/tmp"'}, 'allowed'), ({'environment': 'DYLD_INSERT_LIBRARIES = "x"'}, 'allowed'),
    ({'environment': 'BOT_MODEL_API_KEY = "x"'}, 'secret_files'), ({'environment': 'BOT_NUMBER = 1'}, 'types'),
])
def test_bad_settings_are_refused(short, settings, message):
    root = create(short / 'instance', **settings)
    with pytest.raises(botctl.DeployError, match=message):
        botctl.Instance(root)


def test_config_of_an_earlier_release_gets_the_new_defaults(short):
    root = create(short / 'instance')
    config = root / 'config.toml'
    config.write_text('[edge]\nbackend = "process"\nidle_seconds = 7\n[environment]\n')
    instance = botctl.Instance(root)
    assert instance.edge == {'backend': 'process', 'idle_seconds': 7, 'owner_gateway': '', 'self_enroll': False} and instance.enabled() == ['edge']
    config.write_text('[edge]\nidle_seconds = 7\n')
    with pytest.raises(botctl.DeployError, match='backend'):
        botctl.Instance(root)
    config.write_text('[edge]\nbackend = "process"\n[later]\n')
    with pytest.raises(botctl.DeployError, match='only the tables'):
        botctl.Instance(root)


def test_only_configured_values_reach_a_component(short, monkeypatch):
    monkeypatch.setenv('AWS_SECRET_ACCESS_KEY', 'operator')
    monkeypatch.setenv('BOT_KUBE_CONTEXT', 'operator')
    root = create(short / 'instance', environment='BOT_MODEL = "small"', secret_files='BOT_MODEL_API_KEY = "secrets/model"')
    key = root / 'secrets/model'
    key.write_text('provider-key\n')
    key.chmod(0o600)
    instance = botctl.Instance(root)
    environment = instance.environment(credentials=True)
    assert environment['BOT_MODEL_API_KEY'] == 'provider-key' and environment['BOT_MODEL'] == 'small'
    assert not {'AWS_SECRET_ACCESS_KEY', 'BOT_KUBE_CONTEXT'} & environment.keys()
    assert 'BOT_MODEL_API_KEY' not in instance.environment()
    key.chmod(0o640)
    with pytest.raises(botctl.DeployError, match='closed to group'):
        instance.environment(credentials=True)
    key.chmod(0o600)
    key.write_text('\n')
    with pytest.raises(botctl.DeployError, match='empty'):
        instance.environment(credentials=True)
    key.rename(root / 'secrets/moved')
    key.symlink_to(root / 'secrets/moved')
    with pytest.raises(botctl.DeployError, match='link'):
        instance.environment(credentials=True)
    root.chmod(0o750)
    with pytest.raises(botctl.DeployError, match='closed to group'):
        botctl.Instance(root)


@pytest.mark.parametrize(('backend', 'settings', 'refused'), [
    ('cells', {}, 'cells is not supported on Linux'),
    ('docker', {'secret_files': 'BOT_MODEL_API_KEY = "secrets/model"'}, 'BOT_MODEL_API_KEY on Linux'),
    ('docker', {'environment': 'BOT_DEERFLOW_ROOT = "/srv/deer-flow"'}, 'BOT_DEERFLOW_ROOT on Linux'),
    ('docker', {}, None), ('process', {'secret_files': 'BOT_MODEL_API_KEY = "secrets/model"'}, None), ('kubernetes', {}, None),
])
def test_linux_refuses_what_needs_host_loopback(short, monkeypatch, backend, settings, refused):
    """The platform name is simulated. This says nothing about a run on Linux."""
    instance = botctl.Instance(create(short / 'instance', backend, **settings))
    started = []
    monkeypatch.setattr(botctl, 'become', lambda *arguments: started.append(arguments[1]))
    monkeypatch.setattr(botctl, 'PLATFORM', 'darwin')
    instance.supported()
    assert not [text for text in instance.warnings() if 'Linux' in text]
    monkeypatch.setattr(botctl, 'PLATFORM', 'linux')
    if refused:
        for enter in (instance.prerequisites, lambda: botctl.start(instance, 1), lambda: botctl.serve(instance, 'edge')):
            with pytest.raises(botctl.DeployError, match=refused):
                enter()
        assert not started and not list((instance.root / 'run').iterdir())
        assert botctl.status(instance)[1] == 3
        botctl.stop(instance, 1)
    else:
        instance.supported()
        assert any('never run on Linux' in text for text in instance.warnings())
        assert any('external writes to fail' in text for text in instance.warnings()) == (backend == 'docker')


def control(tree, root, *arguments, check=True):
    done = subprocess.run([sys.executable, '-IB', tree / 'deploy/botctl.py', '--instance', root, *arguments],
                          check=False, capture_output=True, text=True, timeout=400,
                          env={'PATH': os.environ['PATH'], 'HOME': str(root), 'LEAK': 'x'})
    assert not check or done.returncode == 0, done.stderr
    return done


def report(tree, root, code=0):
    done = control(tree, root, 'status', check=False)
    assert done.returncode == code, done.stdout + done.stderr
    return json.loads(done.stdout)


@pytest.fixture
def stub(short):
    """A release whose components are small stand-ins, for the contract between botctl and its processes."""
    tree = short / 'tree'
    (tree / 'deploy').mkdir(parents=True)
    (tree / '.runtime').mkdir()
    (tree / '.runtime/revision').write_text(REVISION)
    shutil.copy(SOURCE / 'deploy/botctl.py', tree / 'deploy')
    (tree / 'host.py').write_text(STUB_HOST)
    (tree / 'im_bridge.py').write_text(STUB_WAIT)
    root = create(short / 'instance')
    yield tree, root
    (root / 'state/linger').unlink(missing_ok=True)
    control(tree, root, 'stop', check=False)


def test_lifecycle_and_sealed_environment(stub):
    tree, root = stub
    configure(root, edge='owner_gateway = "https://deerflow.example"', im='enabled = true')
    (root / 'im.json').write_text('{}')
    (root / 'im.json').chmod(0o600)
    assert report(tree, root, 3)['edge']['state'] == 'stopped'
    control(tree, root, 'start')
    running = report(tree, root)
    assert running['edge']['state'] == running['im']['state'] == 'running' and running['desk'] == {'state': 'disabled'}
    control(tree, root, 'start')
    assert report(tree, root)['edge']['pid'] == running['edge']['pid']
    seen = json.loads((root / 'state/seen.json').read_text())
    assert 'LEAK' not in seen['environment']
    assert seen['arguments'][2:] == ['--owner-gateway', 'https://deerflow.example', '--backend', 'process', '--idle', '300', 'serve']
    assert control(tree, root, 'call', 'host', 'grant', '--flag').stdout == '["grant", "--flag"]\n'
    assert 'use start' in control(tree, root, 'call', 'host', 'serve', check=False).stderr
    (tree / 'desk.py').write_text('import sys; print(sys.argv[3:])')
    configure(root, desk='workspace_origin = "https://workspace.example"')
    assert control(tree, root, 'serve', 'desk').stdout.split() == str(
        ['--owner-gateway', 'https://deerflow.example', '--port', '8787', '--workspace-origin', 'https://workspace.example']).split()
    assert 'held' in control(tree, root, 'backup', root.parent / 'copy.tar', check=False).stderr
    os.kill(running['im']['pid'], signal.SIGKILL)
    assert report(tree, root, 1)['im']['state'] == 'stopped'
    control(tree, root, 'stop')
    assert 'not running' in control(tree, root, 'call', 'host', 'status', check=False).stderr
    assert report(tree, root, 3)['edge']['pid'] is None and (root / 'state/stops').read_text() == '1'


def test_the_webhook_adapter_is_off_until_it_is_enabled(stub):
    tree, root = stub
    (tree / 'webhook.py').write_text(STUB_WEBHOOK)
    configure(root, edge='owner_gateway = "https://deerflow.example"', secret_files='BOT_MODEL_API_KEY = "secrets/model"')
    (root / 'secrets/model').write_text('provider-key')
    (root / 'secrets/model').chmod(0o600)
    control(tree, root, 'start')
    assert report(tree, root)['webhook'] == {'state': 'disabled'}
    control(tree, root, 'stop')
    with socket.create_server(('127.0.0.1', 0)) as probe:
        port = probe.getsockname()[1]
    configure(root, webhook=f'enabled = true\nport = {port}')
    control(tree, root, 'start')
    assert report(tree, root)['webhook']['state'] == 'running'
    seen = json.loads((root / 'state/webhook.json').read_text())
    assert seen['arguments'] == ['--root', str(root / 'state'), 'serve', '--port', str(port)]
    assert 'provider-key' not in seen['environment'].values()
    control(tree, root, 'stop')
    assert report(tree, root, 3)['webhook']['state'] == 'stopped'
    (tree / 'webhook.py').write_text(STUB_ECHO)
    assert json.loads(control(tree, root, 'call', 'webhook', 'list').stdout) == ['--root', str(root / 'state'), 'list']


def test_recovery_inherits_owner_mode(stub):
    tree, root = stub
    (tree / 'cloud_recovery.py').write_text(STUB_ECHO)

    def recover(*arguments):
        return json.loads(control(tree, root, 'call', 'recover', *arguments).stdout)

    state = ['--root', str(root / 'state')]
    release_command = ['release', 'heron', '--boot', 'b', '--node', 'n', '--writer-stopped']
    assert recover('inspect', 'heron') == [*state, 'inspect', 'heron']
    configure(root, edge='owner_gateway = "https://deerflow.example"')
    assert recover('inspect', 'heron') == [*state, '--owner-mode', 'inspect', 'heron']
    assert recover(*release_command) == [*state, '--owner-mode', *release_command]
    preflight = ['verify-restore', 'heron', '--unit', 'a1' * 16, '--epoch', '1']
    assert recover(*preflight) == [*state, '--owner-mode', *preflight]
    restoring = ['restore', *preflight[1:], '--lost-volume', 'pv-one', '--writer-fenced', '--ledger-current']
    for command in (restoring, ['discard-restore', 'heron', '--operation', 'one']):
        assert recover(*command) == [*state, '--owner-mode', *command]


def examples(guide, program):
    """The arguments of each call of a program in the shell blocks of a guide."""
    blocks = re.findall(r'^```sh\n(.*?)^```', (SOURCE / guide).read_text(), re.MULTILINE | re.DOTALL)
    for line in ''.join(blocks).replace('\\\n', ' ').splitlines():
        words = [] if '() {' in line else shlex.split(line, comments=True)
        for position, word in enumerate(words):
            if Path(word).name == program and words[0] != 'tar':
                yield words[position + 1:]
                break


def test_examples_of_the_guide_match_the_commands(short):
    packaging = [release.command_line().parse_args(arguments).command for arguments in examples('DEPLOY.md', 'release.py')]
    assert set(packaging) == {'build', 'install', 'activate', 'image'}
    root, seen = create(short / 'instance', edge='owner_gateway = "https://deerflow.example"'), set()
    (root / 'im.json').write_text('{}')
    (root / 'im.json').chmod(0o600)
    host = (SOURCE / 'bot_host/edge/host.py').read_text()
    for arguments in examples('DEPLOY.md', 'botctl'):
        parsed = botctl.command_line().parse_args(['--instance', str(root), *arguments])
        seen.add(parsed.command if parsed.command != 'call' else parsed.tool)
        if parsed.command == 'call' and parsed.tool == 'host':
            assert re.search(rf"case \[?'{parsed.arguments[0]}'", host), arguments
        elif parsed.command == 'call':
            done = control(SOURCE, root, *arguments, check=False)
            assert done.returncode == 1 and done.stderr.startswith({'im': 'im: ', 'recover': 'cloud recovery: no control ledger'}[parsed.tool])
    assert {'init', 'start', 'status', 'stop', 'backup', 'host', 'im', 'recover'} <= seen


def test_port_of_a_disabled_desk_may_belong_to_another_program(stub):
    tree, root = stub
    with socket.create_server(('127.0.0.1', 0)) as other:
        port = other.getsockname()[1]
        configure(root, desk=f'port = {port}')
        control(tree, root, 'start')
        assert report(tree, root)['desk'] == {'state': 'disabled'}
        control(tree, root, 'stop')
        configure(root, desk=f'enabled = true\nport = {port}')
        assert 'already answers for the desk' in control(tree, root, 'start', check=False).stderr
        assert report(tree, root, 1)['desk']['state'] == 'running outside botctl'
        control(tree, root, 'stop')


def test_repeated_stop_sends_one_signal(stub):
    tree, root = stub
    control(tree, root, 'start')
    (root / 'state/linger').touch()
    for attempt in range(2):
        assert 'still stops' in control(tree, root, 'stop', '--timeout', '0.3', check=False).stderr
    assert report(tree, root, 1)['edge']['state'] == 'starting or stopping'
    (root / 'state/linger').unlink()
    control(tree, root, 'stop')
    assert (root / 'state/stops').read_text() == '1'


def test_early_stop_waits_until_the_edge_can_handle_it(stub):
    tree, root = stub
    (root / 'state/delay').write_text('2')
    edge = subprocess.Popen([sys.executable, '-IB', tree / 'deploy/botctl.py', '--instance', root, 'serve', 'edge'])
    while not (root / 'state/seen.json').exists():
        time.sleep(.02)
    edge.terminate()
    edge.terminate()
    assert edge.wait(20) == 0 and (root / 'state/stops').read_text() == '1'


def test_failed_start_and_second_edge(stub):
    tree, root = stub
    control(tree, root, 'start')
    second = control(tree, root, 'serve', 'edge', check=False)
    assert second.returncode == 1 and 'held by another process' in second.stderr
    control(tree, root, 'stop')
    (tree / 'host.py').write_text('raise ValueError("bad model settings")')
    failed = control(tree, root, 'start', check=False)
    assert failed.returncode == 1 and 'see ' in failed.stderr and 'bad model settings' in (root / 'log/edge.log').read_text()
    assert (root / 'log/edge.log.1').is_file()


def test_status_reports_attention_without_private_fields(stub):
    tree, root = stub
    row = {'bot': 'heron', 'route': 'private-route', 'phase': 'blocked', 'error': 'stop not confirmed', 'held': None,
           'fenced': ['tracker/issue-7'], 'retry_token': 'private-token', 'instructions': 'private-text'}
    (root / 'state/rows').write_text(json.dumps([row]))
    control(tree, root, 'start')
    found = report(tree, root, 1)
    assert found['units'] == [{'bot': 'heron', 'phase': 'blocked', 'error': 'stop not confirmed', 'held': None}]
    assert found['sentinel'] == {'state': 'in the edge process', 'unsettled': {'heron': ['tracker/issue-7']}}
    assert 'private-' not in json.dumps(found)


def test_leftover_writer_blocks_start_and_backup(stub):
    tree, root = stub
    unit = root / 'state/units/heron'
    unit.mkdir(parents=True)
    with botctl.holding(unit / '.writer'):
        assert report(tree, root, 3)['writers_without_edge'] == ['heron']
        assert 'earlier edge' in control(tree, root, 'start', check=False).stderr
        assert 'still write' in control(tree, root, 'backup', root.parent / 'copy.tar', check=False).stderr
    control(tree, root, 'start')


def test_service_definitions(short):
    root = create(short / 'instance', environment='BOT_SHUTDOWN_GRACE = "300"')
    instance = botctl.Instance(root)
    definition = plistlib.loads(botctl.service(instance, 'edge', 'launchd').encode())
    assert definition['ProgramArguments'][1:] == ['--instance', str(root), 'serve', 'edge'] and definition['ExitTimeOut'] == 900
    assert definition['Umask'] == 0o077 and 'EnvironmentVariables' not in definition
    unit = botctl.service(instance, 'desk', 'systemd')
    assert 'KillMode=mixed\nTimeoutStopSec=900\n' in unit and 'After=deerflow-bot-edge.service' in unit
    spaced = create(short / 'with space')
    with pytest.raises(botctl.DeployError, match='systemd'):
        botctl.service(botctl.Instance(spaced), 'edge', 'systemd')


def until(read, timeout=120):
    deadline = time.monotonic() + timeout
    while not (value := read()):
        assert time.monotonic() < deadline, 'timed out'
        time.sleep(.1)
    return value


@pytest.mark.skipif(not (SOURCE / '.runtime/revision').is_file(), reason='needs the snapshot of setup.sh')
def test_real_bot_survives_an_upgrade_and_a_restore(repository, short, tmp_path):
    """The packaged files alone run a native Gateway, and the state outlives the release."""
    trees = []
    for name in ('old', 'new'):
        (repository / 'DEPLOY.md').write_text(name)
        commit(repository)
        archive = release.build(repository, tmp_path)['archive']
        tree = short / name
        tree.mkdir()
        release.place(tree, release.unpack(Path(archive))[1])
        (tree / '.runtime').symlink_to(SOURCE / '.runtime')
        trees.append(tree)
    old, new = trees
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    root = create(short / 'instance', edge='idle_seconds = 2', desk=f'enabled = true\nport = {port}')

    def answer(tree, instance, seq, text):
        control(tree, instance, 'call', 'host', 'send', 'chat-1', f'message-{seq}', text)
        return until(lambda: json.loads(control(tree, instance, 'call', 'host', 'receipt', 'heron', str(seq)).stdout)['reply'])

    control(old, root, 'start')
    try:
        control(old, root, 'call', 'host', 'register', 'heron', 'chat-1')
        answer(old, root, 1, 'remember indigo')
        assert report(old, root)['desk']['state'] == 'running'
        control(old, root, 'stop')
        assert report(old, root, 3)['writers_without_edge'] == [] and not (root / 'state/control.sock').exists()
        copy = tmp_path / 'copy.tar'
        control(old, root, 'backup', copy)
        assert stat.S_IMODE(copy.stat().st_mode) == 0o600
        control(new, root, 'start')
        assert 'indigo' in answer(new, root, 2, 'recall')
        control(new, root, 'stop')

        restored = short / 'restored'
        botctl.create(restored, 'process')
        subprocess.run(['tar', '-xpf', copy, '-C', restored], check=True)
        control(old, restored, 'start')
        try:
            assert 'indigo' in answer(old, restored, 2, 'recall')
        finally:
            control(old, restored, 'stop')
    finally:
        control(new, root, 'stop', check=False)
    exposed = [path for path in (root, *root.rglob('*')) if path.name != 'units' and 'units' not in path.parts
               and not path.is_symlink() and path.stat().st_mode & 0o077]
    assert not exposed
