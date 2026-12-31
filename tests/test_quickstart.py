"""Quickstart with real files but no network, Docker, or installed services."""
import io
import json
import os
import stat
import subprocess
import urllib.error
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import test_deploy
import yaml
from test_deploy import botctl, load

short = test_deploy.short
qs = load('quickstart')
KEY = 'test-key-only-for-quickstart'
MODEL = SimpleNamespace(url='https://provider.example/v1', model='Chat "小鹿"', key=KEY)
DESK = 'http://127.0.0.1:8912'
GIT = 'https://github.com/deer-flow/deerflow-extension-bots'
REV, PREVIOUS = 'ce' * 20, '9d' * 20
PIN = f'git+{GIT}@{REV}'
ENTRY = 'plugins:\n- name: bots\n  use: deerflow_extension_bots:install\n  package: deerflow-extension-bots\n'
CONTRACT = 'backend/packages/extension-api/pyproject.toml'
MANAGER = 'backend/packages/harness/deerflow/extensions/manager.py'


def snapshot(root):
    return {path.relative_to(root): (path.lstat().st_mode, path.read_bytes() if path.is_file() else None)
            for path in root.rglob('*')}


@pytest.fixture
def options(short, monkeypatch):
    checkout = short / 'deer flow'
    for name, text in [('Makefile', 'extension-install:\n'), ('backend/pyproject.toml', '[dependency-groups]\nextensions = []\n'),
                       ('config.yaml', 'models: []\n'), (CONTRACT, '[project]\nname = "deerflow-extension-api"\nversion = "0.2.10"\n'),
                       (MANAGER, ''), (MANAGER.replace('manager.py', 'cli.py'), '')]:
        path = checkout / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    monkeypatch.delenv('DEER_FLOW_CONFIG_PATH', raising=False)
    monkeypatch.setattr(qs.sys.stdin, 'isatty', lambda: True)
    monkeypatch.setattr(qs, 'PLATFORM', 'darwin')
    monkeypatch.setattr(qs, 'os', SimpleNamespace(**vars(os)))
    monkeypatch.setattr(qs.os, 'getuid', lambda: 501)
    monkeypatch.setattr(qs.shutil, 'which', lambda name: '/bin/' + name)
    def quiet(*args, **env):
        output = f'{REV}\trefs/tags/v0.1.1\n' if 'ls-remote' in args else ''
        return subprocess.CompletedProcess(args, 0, output, '')

    monkeypatch.setattr(qs, 'quiet', quiet)
    monkeypatch.setattr(qs.urllib.request, 'urlopen', lambda url, timeout: io.BytesIO(b'{"info": {"version": "0.1.1"}}'))
    monkeypatch.setattr(qs, 'answered', lambda port: False)
    monkeypatch.setattr(qs, 'build_release', Mock(side_effect=AssertionError('unexpected install')))
    monkeypatch.setattr(qs, 'ask_model', Mock(side_effect=AssertionError('unexpected model prompt')))
    return qs.command_line().parse_args([str(checkout), '--instance', str(short / 'bot'), '--prefix', str(short / 'prefix')])


@pytest.mark.parametrize('case', ['no tty', 'root', 'Linux', 'git', 'uv', 'docker', 'daemon', 'buildx', 'in Docker',
                                  'ps failed', 'no manager', 'old API', 'no config', 'invalid YAML', 'busy', 'bad port',
                                  'partial instance', 'missing origin', 'bad origin', 'bad gateway', 'mixed case', 'space'])
def test_refused_before_questions_or_changes(short, options, monkeypatch, case):
    checkout = options.deerflow
    if case == 'no tty':
        monkeypatch.setattr(qs.sys.stdin, 'isatty', lambda: False)
    elif case == 'root':
        monkeypatch.setattr(qs.os, 'getuid', lambda: 0)
    elif case == 'Linux':
        monkeypatch.setattr(qs, 'PLATFORM', 'linux')
    elif case in ('git', 'uv', 'docker'):
        monkeypatch.setattr(qs.shutil, 'which', lambda name: None if name == case else '/bin/' + name)
    elif case in ('daemon', 'buildx', 'in Docker', 'ps failed'):
        def docker(*args, **env):
            failure = (case, args[1]) in [('daemon', 'info'), ('buildx', 'buildx'), ('ps failed', 'ps')]
            return subprocess.CompletedProcess(args, int(failure), 'running' if case == 'in Docker' and args[1] == 'ps' else '', '')
        monkeypatch.setattr(qs, 'quiet', docker)
    elif case == 'no manager':
        (checkout / MANAGER).unlink()
        (checkout / MANAGER.replace('manager.py', 'cli.py')).unlink()
    elif case == 'old API':
        (checkout / CONTRACT).write_text('[project]\nversion = "0.2.9"\n')
    elif case == 'no config':
        (checkout / 'config.yaml').unlink()
    elif case == 'invalid YAML':
        (checkout / 'config.yaml').write_text('plugins: [')
    elif case == 'busy':
        monkeypatch.setattr(qs, 'answered', lambda port: port == 8787)
    elif case == 'bad port':
        options.port = 65536
    elif case == 'partial instance':
        options.instance.mkdir()
        (options.instance / 'state').mkdir()
    elif case == 'missing origin':
        test_deploy.create(options.instance, 'docker', edge='owner_gateway = "http://localhost:8001"', desk='enabled = true')
        path = options.instance / 'config.toml'
        path.write_text(path.read_text().replace('workspace_origin = ""', ''))
    elif case == 'mixed case':
        options.origin = 'http://LOCALHOST:2026'
    elif case == 'space':
        options.gateway = 'https://invalid host'
    elif case == 'bad origin':
        options.origin = 'https://workspace.example/path'
    elif case == 'bad gateway':
        options.gateway = 'http://gateway.example'
    before = snapshot(short)
    with pytest.raises(qs.QuickstartError):
        qs.quickstart(options)
    assert snapshot(short) == before


@pytest.mark.parametrize('settings', ['{}', "{desk_url: 'http://localhost:8000'}", '\n    desk_url: http://localhost:8000'])
def test_only_the_bots_config_changes_and_the_file_mode_survives(tmp_path, settings):
    path = tmp_path / 'config.yaml'
    prefix = ('# 设置\n' + ENTRY + '  config: ').replace('\n', '\r\n')
    after = ' # keep\r\n- name: weather\r\n  config: {desk_url: another}\r\nmodels: []\r\n'
    original = prefix + settings.replace('\n', '\r\n') + after
    path.write_bytes(original.encode())
    path.chmod(0o640)
    updated = qs.with_desk_url(qs.read(path), DESK)
    assert updated.startswith(prefix) and updated.endswith(after)
    expected = yaml.safe_load(original)
    expected['plugins'][0]['config'] = {'desk_url': DESK}
    assert yaml.safe_load(updated) == expected
    assert qs.with_desk_url(updated, DESK) == updated
    qs.replace(path, updated)
    assert path.read_bytes() == updated.encode()
    assert stat.S_IMODE(path.stat().st_mode) == 0o640


@pytest.mark.parametrize('text', [ENTRY + '  config: &shared {}\n', 'other: &other {}\n' + ENTRY + '  config: *other\n',
                                  ENTRY + '  config: {keep: yes}\n', ENTRY + '  config: {}\n- name: bots\n  config: {}\n',
                                  'plugins: {}\n', 'plugins: []\nplugins: []\n'])
def test_ambiguous_plugins_are_rejected_before_installation(options, short, text):
    (options.deerflow / 'config.yaml').write_text(text)
    before = snapshot(short)
    with pytest.raises(qs.QuickstartError):
        qs.quickstart(options)
    assert snapshot(short) == before


def test_failed_atomic_write_leaves_the_old_config_and_no_temporary_file(tmp_path, monkeypatch):
    path = tmp_path / 'config.yaml'
    path.write_text('original')
    before = snapshot(tmp_path)
    monkeypatch.setattr(qs.os, 'replace', Mock(side_effect=OSError))
    with pytest.raises(OSError):
        qs.replace(path, 'replacement')
    assert snapshot(tmp_path) == before


def test_override_is_explicit_and_absolute(options, monkeypatch):
    checkout = options.deerflow
    (checkout / '.env').write_text('export DEER_FLOW_CONFIG_PATH=other.yaml\n')
    with pytest.raises(qs.QuickstartError):
        qs.config_file(checkout)
    monkeypatch.setenv('DEER_FLOW_CONFIG_PATH', 'other.yaml')
    with pytest.raises(qs.QuickstartError):
        qs.config_file(checkout)
    other = checkout / 'other.yaml'
    other.write_text('models: []')
    monkeypatch.setenv('DEER_FLOW_CONFIG_PATH', str(other))
    assert qs.config_file(checkout) == other


@pytest.mark.parametrize('url', ['http://remote.example/v1', 'https://user@host/', 'https://host/?key=sample',
                                 'https://host/#fragment', 'ftp://localhost/', 'http://localhost:99999'])
def test_model_url_must_be_safe_before_asking_for_a_key(url):
    with pytest.raises(qs.QuickstartError):
        qs.model_url(url)


def test_model_prompt_retries_without_printing_the_key_or_reply(monkeypatch, capsys):
    prompts = iter([MODEL.url, 'first', 'yes', MODEL.url + '/chat/completions', MODEL.model, 'yes', ''])
    monkeypatch.setattr('builtins.input', lambda question: next(prompts))
    monkeypatch.setattr(qs.getpass, 'getpass', Mock(return_value=KEY))
    monkeypatch.setattr(qs, 'proxies', lambda url: {})
    opener = Mock()
    opener.open.side_effect = [urllib.error.HTTPError(MODEL.url, 401, KEY, {}, io.BytesIO(KEY.encode())),
                               io.BytesIO(b'{"choices":[{"message":{"content":"OK"}}]}')]
    monkeypatch.setattr(qs.urllib.request, 'build_opener', Mock(return_value=opener))
    assert qs.ask_model() == MODEL
    assert qs.ask_self_enroll() is False
    assert qs.getpass.getpass.call_count == opener.open.call_count == 2
    request = opener.open.call_args.args[0]
    assert request.full_url == MODEL.url + '/chat/completions'
    assert request.get_header('Authorization') == 'Bearer ' + KEY
    assert json.loads(request.data)['model'] == MODEL.model and KEY.encode() not in request.data
    output = ''.join(capsys.readouterr())
    assert '401' in output and KEY not in output


def test_model_check_rejects_redirects_and_invalid_json_without_exposing_the_reply(monkeypatch):
    seen = []

    def send(handler, request):
        seen.append(request.full_url)
        if len(seen) == 1:
            response = io.BytesIO(b'')
            response.code, response.msg = 302, 'redirect'
            response.info = lambda: {'location': 'https://other.example/'}
            return response
        raise OSError(KEY)

    monkeypatch.setattr(qs, 'proxies', lambda url: {})
    monkeypatch.setattr(qs.urllib.request.HTTPSHandler, 'https_open', send)
    refusal = qs.try_model(MODEL.url, MODEL.model, KEY)
    assert refusal and KEY not in refusal and seen == [MODEL.url + '/chat/completions']
    opener = Mock()
    opener.open.side_effect = [io.BytesIO(KEY.encode()), OSError(KEY)]
    monkeypatch.setattr(qs.urllib.request, 'build_opener', Mock(return_value=opener))
    for _ in range(2):
        refusal = qs.try_model(MODEL.url, MODEL.model, KEY)
        assert refusal and KEY not in refusal


def test_declining_final_confirmation_writes_nothing(short, options, monkeypatch, capsys):
    monkeypatch.setattr(qs, 'ask_model', lambda: MODEL)
    monkeypatch.setattr(qs, 'agree', lambda *args: False)
    before = snapshot(short)
    with pytest.raises(qs.QuickstartError) as error:
        qs.quickstart(options)
    assert snapshot(short) == before
    assert KEY not in str(error.value) + ''.join(capsys.readouterr())


@pytest.mark.parametrize('failure', ['init', 'config', 'key', 'check', 'rename', None])
def test_no_partial_instance_or_unrelated_cleanup(short, options, monkeypatch, capsys, failure):
    assert qs.check_instance(options, None) is None
    assert (options.port, options.origin, options.gateway) == (8787, 'http://localhost:2026', 'http://127.0.0.1:8001')
    other = short / '.bot.new'
    other.mkdir()
    (other / 'keep').write_text('unrelated')
    before = snapshot(short)
    calls = []

    def run(label, binary, flag, directory, step, **kwargs):
        calls.append((binary, flag, directory, step, kwargs))
        assert not options.instance.exists()
        if step == failure:
            raise qs.QuickstartError('failed ' + step)
        if step == 'init':
            botctl.create(directory, 'docker')
            if failure == 'config':
                monkeypatch.setattr(Path, 'write_text', Mock(side_effect=OSError))
            elif failure == 'key':
                (directory / 'secrets/model-key').touch()
            elif failure == 'rename':
                monkeypatch.setattr(Path, 'rename', Mock(side_effect=OSError))

    monkeypatch.setattr(qs, 'run', run)
    if failure:
        with pytest.raises((qs.QuickstartError, OSError)) as error:
            qs.create_instance(options.instance, short / 'release', options, MODEL, True)
        assert KEY not in str(error.value)
        assert before == snapshot(short)
    else:
        qs.create_instance(options.instance, short / 'release', options, MODEL, True)
        instance = botctl.Instance(options.instance)
        assert instance.edge['self_enroll'] and instance.edge['owner_gateway'] == options.gateway
        assert instance.desk == {'port': 8787, 'enabled': True, 'workspace_origin': options.origin}
        assert instance.variables == {'BOT_MODEL': MODEL.model, 'BOT_MODEL_BASE_URL': MODEL.url}
        key = options.instance / instance.secret_files['BOT_MODEL_API_KEY']
        assert stat.S_IMODE(key.stat().st_mode) == 0o600 and key.read_text().strip() == KEY
        assert [f for f in short.rglob('*') if f.is_file() and KEY.encode() in f.read_bytes()] == [key]
        assert (other / 'keep').read_text() == 'unrelated'
    assert KEY not in repr(calls) + ''.join(capsys.readouterr())


@pytest.mark.parametrize('case', ['other desk', 'changed port', 'changed gateway', 'changed origin'])
def test_an_existing_instance_must_not_be_taken_over_or_reconfigured(short, options, monkeypatch, case):
    test_deploy.create(options.instance, 'docker', edge='owner_gateway = "http://localhost:8001"',
                       desk='enabled = true\nport = 8912\nworkspace_origin = "https://example.org"')
    current = options.prefix / 'current'
    current.mkdir(parents=True)
    if case.startswith('changed'):
        name = case.split()[1]
        setattr(options, name, 9999 if name == 'port' else 'https://other.example')
    state = 'running outside botctl' if case == 'other desk' else 'running'
    monkeypatch.setattr(qs, 'report', lambda *args: {'edge': {'state': 'running'}, 'desk': {'state': state}})
    before = snapshot(short)
    with pytest.raises(qs.QuickstartError):
        qs.quickstart(options)
    assert snapshot(short) == before


def test_a_fresh_instance_never_asks_the_previous_release_to_parse_new_settings(options, monkeypatch):
    old, placed = (options.prefix / 'releases' / version for version in ('old', 'new'))
    old.mkdir(parents=True)
    placed.mkdir()
    current = options.prefix / 'current'
    current.symlink_to(old)

    def activate(prefix, version):
        assert (prefix, version) == (options.prefix, 'new')
        current.unlink()
        current.symlink_to(placed)

    def run(label, binary, flag, instance, action):
        assert binary.resolve() == placed / 'deploy/botctl'
        assert (flag, instance, action) == ('--instance', options.instance, 'start')

    monkeypatch.setattr(qs, 'report', Mock(side_effect=AssertionError('old botctl cannot read self_enroll')))
    monkeypatch.setattr(qs, 'run', Mock(side_effect=run))
    monkeypatch.setattr(qs.release, 'activate', activate)
    qs.switch(options.prefix, options.instance, 'new', placed, True)
    qs.run.assert_called_once()


UPGRADE = ['check', 'stop', 'backup', 'activate', 'start']


@pytest.mark.parametrize('failure', [*UPGRADE, None])
def test_upgrade_prepares_before_stopping_and_never_skips_a_failed_step(options, monkeypatch, failure):
    prefix, instance = options.prefix, options.instance
    old, placed = (prefix / 'releases' / value for value in ('old', 'new'))
    old.mkdir(parents=True)
    placed.mkdir()
    (prefix / 'current').symlink_to(old)
    steps = []

    def step(name):
        steps.append(name)
        if name == failure:
            raise qs.QuickstartError(name)

    def run(label, binary, flag, root, name, *extra, **kwargs):
        assert root == instance and flag == '--instance'
        target = old if name in ('stop', 'backup') else placed
        assert binary.resolve() == target / 'deploy/botctl'
        if name == 'backup':
            assert len(extra) == 1 and not Path(extra[0]).is_relative_to(instance)
        step(name)

    def activate(root, release_id):
        assert (root, release_id) == (prefix, 'new')
        step('activate')
        (prefix / 'current').unlink()
        (prefix / 'current').symlink_to(placed)

    monkeypatch.setattr(qs, 'report', lambda root, instance: {'edge': {'release': 'old'}})
    monkeypatch.setattr(qs, 'run', run)
    monkeypatch.setattr(qs.release, 'activate', activate)
    if failure:
        with pytest.raises(qs.QuickstartError):
            qs.switch(prefix, instance, 'new', placed, False)
        assert steps == UPGRADE[:UPGRADE.index(failure) + 1]
    else:
        qs.switch(prefix, instance, 'new', placed, False)
        assert steps == UPGRADE


@pytest.mark.parametrize('present', [False, True])
def test_image_preparation_does_not_touch_the_active_release(short, monkeypatch, present):
    prefix = short / 'prefix'
    placed = prefix / 'releases/new'
    monkeypatch.setattr(qs.release, 'build', lambda root, output: {'archive': output / 'new.tar', 'release': 'new'})
    monkeypatch.setattr(qs.release, 'install', lambda archive, root: {'path': str(placed)})
    monkeypatch.setattr(qs.release, 'settings', lambda root: {'deerflow': {'revision': 'abcdef1234'}})
    monkeypatch.setattr(qs, 'quiet', Mock(return_value=subprocess.CompletedProcess([], int(not present))))
    monkeypatch.setattr(qs.release, 'activate', Mock(side_effect=AssertionError('activated too early')))
    monkeypatch.setattr(qs.release, 'image', Mock())
    assert qs.build_release(prefix) == ('new', placed)
    qs.quiet.assert_called_once_with('docker', 'image', 'inspect', 'bot-gateway:abcdef1')
    if present:
        qs.release.image.assert_not_called()
    else:
        qs.release.image.assert_called_once_with(placed)


@pytest.mark.parametrize('enroll', [True, False])
def test_extension_failure_is_retryable_without_replacing_settings_or_state(options, short, monkeypatch, capsys, enroll):
    command_line = [str(options.deerflow), '--instance', str(options.instance), '--prefix', str(options.prefix),
                    '--port', '8912', '--gateway', 'https://gateway.example', '--origin', 'https://workspace.example']
    options = qs.command_line().parse_args(command_line)
    root = options.instance
    placed = options.prefix / 'releases/r1'
    placed.mkdir(parents=True)
    current = options.prefix / 'current'
    config = options.deerflow / 'config.yaml'
    model = Mock(return_value=MODEL)
    commands = []
    attempts = []

    def activate(prefix, version):
        if not current.exists():
            current.symlink_to(placed)

    def run(label, *command, **kwargs):
        assert KEY not in repr((command, kwargs))
        if command[0] == 'uv':
            assert commands[-1] == 'start'
            assert command[-3:] == ('install', '--yes', PIN)
            assert kwargs['env']['DEER_FLOW_CONFIG_PATH'] == str(config)
            attempts.append(command)
            if len(attempts) == 1:
                raise qs.QuickstartError('extension install failed')
            config.write_text(ENTRY + '  config: {}\n')
        else:
            _, flag, directory, action = command
            assert flag == '--instance' and action in ('init', 'check', 'start')
            commands.append(action)
            if action == 'init':
                botctl.create(directory, 'docker')

    def report(release, instance):
        if 'start' in commands:
            return {'edge': {'state': 'running', 'release': 'r1'}, 'desk': {'state': 'running'}}
        return {'edge': {'state': 'stopped', 'release': None}, 'desk': {'state': 'stopped'}}

    monkeypatch.setattr(qs, 'build_release', lambda prefix: ('r1', placed))
    monkeypatch.setattr(qs.release, 'activate', activate)
    monkeypatch.setattr(qs, 'run', run)
    monkeypatch.setattr(qs, 'report', report)
    monkeypatch.setattr(qs, 'agree', lambda *args: True)
    monkeypatch.setattr(qs, 'ask_model', model)
    monkeypatch.setattr(qs, 'ask_self_enroll', lambda: enroll)
    with pytest.raises(qs.QuickstartError) as error:
        qs.quickstart(options)
    assert KEY not in str(error.value)
    assert commands == ['init', 'check', 'start']
    (root / 'state/memory').write_text('the existing conversation')
    before = snapshot(root)
    monkeypatch.setattr(qs, 'answered', lambda port: True)
    qs.quickstart(qs.command_line().parse_args(command_line))
    model.assert_called_once()
    assert snapshot(root) == before and len(attempts) == 2
    assert yaml.safe_load(config.read_text())['plugins'][0]['config'] == {'desk_url': DESK}
    output = ''.join(capsys.readouterr())
    assert KEY not in output
    assert ('Allow Bots' in output) == enroll
    assert ('enroll-owner' in output) != enroll


def test_upgrade_reenables_a_disabled_page_and_uses_the_selected_config(short, options, monkeypatch):
    checkout = options.deerflow
    (checkout / 'backend/pyproject.toml').write_text('[dependency-groups]\nextensions = ["deerflow_extension_bots>=0.0.1"]\n')
    config = short / 'selected.yaml'
    config.write_text(ENTRY + '  enabled: false\n')
    source = short / 'local extension'
    source.mkdir()
    calls = []

    def manage(command, **kwargs):
        assert kwargs['cwd'] == checkout / 'backend'
        assert kwargs['env']['DEER_FLOW_CONFIG_PATH'] == str(config)
        assert 'VIRTUAL_ENV' not in kwargs['env'] and 'PYTHONPATH' not in kwargs['env']
        assert kwargs['env']['PATH'] == '/usr/bin'
        calls.append(command[command.index('deerflow') + 1:])
        if calls[-1][1] == 'upgrade':
            config.write_text(config.read_text() + '  config: {}\n')
        else:
            config.write_text(config.read_text().replace('enabled: false', 'enabled: true'))
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setenv('VIRTUAL_ENV', str(short / 'other-env'))
    monkeypatch.setenv('PYTHONPATH', '/tmp')
    monkeypatch.setenv('PATH', f'{short}/other-env/bin:{qs.sys.prefix}/bin:/usr/bin')
    monkeypatch.setattr(qs.subprocess, 'run', manage)
    qs.add_page(checkout, config, str(source), DESK)
    assert calls == [['extensions', 'upgrade', '--yes', str(source)], ['extensions', 'enable', 'bots']]
    entry = yaml.safe_load(config.read_text())['plugins'][0]
    assert entry['enabled'] and entry['config'] == {'desk_url': DESK}
    assert (checkout / 'config.yaml').read_text() == 'models: []\n'


@pytest.mark.parametrize(('suffix', 'ref'), [('', 'HEAD'), ('@next/test', 'refs/heads/next/test'),
                                           ('@v1', 'refs/tags/v1'), ('@v1', 'refs/tags/v1^{}')])
def test_resolve_page_once_with_tag_precedence_and_no_prompt(monkeypatch, suffix, ref):
    def git(command, **kwargs):
        assert command[0] == 'git' and 'ls-remote' in command and GIT in command
        assert kwargs['env']['GIT_TERMINAL_PROMPT'] == '0' and kwargs['stdin'] == subprocess.DEVNULL
        wanted = suffix[1:] or 'HEAD'
        assert wanted in command and wanted + '^{}' in command
        refs = [f'{PREVIOUS}\trefs/heads/other/{wanted}']
        if not suffix:
            refs.extend([f'{PREVIOUS}\trefs/tags/HEAD', f'{PREVIOUS}\trefs/heads/HEAD'])
        if ref.startswith('refs/tags/'):
            refs.append(f'{PREVIOUS}\trefs/heads/{wanted}')
        if ref.endswith('^{}'):
            refs.append(f'{PREVIOUS}\trefs/tags/{wanted}')
        refs.append(f'{REV}\t{ref}')
        return subprocess.CompletedProcess(command, 0, '\n'.join(refs) + '\n', '')

    monkeypatch.setattr(qs.subprocess, 'run', Mock(side_effect=git))
    assert qs.page_source('git+' + GIT + suffix) == PIN
    qs.subprocess.run.assert_called_once()


def test_the_default_page_is_the_newest_published_version(options, monkeypatch):
    assert options.extension is None and qs.newest_release() == f'git+{GIT}@refs/tags/v0.1.1' and qs.page_source(qs.newest_release()) == PIN
    for answer in (b'', b'[]', b'{}', b'{"info": {"version": null}}', b'{"info": {"version": "0.2.0rc1"}}', b'{"info": {"version": "1 --x"}}'):
        monkeypatch.setattr(qs.urllib.request, 'urlopen', lambda url, timeout, answer=answer: io.BytesIO(answer))
        with pytest.raises(qs.QuickstartError, match='PyPI'):
            qs.newest_release()


def test_a_branch_named_like_the_release_is_not_the_release(options, monkeypatch):
    refs = f'{PREVIOUS}\trefs/heads/v0.1.1\n{PREVIOUS}\trefs/heads/refs/tags/v0.1.1\n'
    monkeypatch.setattr(qs, 'quiet', lambda *args, **env: subprocess.CompletedProcess(args, 0, refs, ''))
    with pytest.raises(qs.QuickstartError, match='cannot read'):
        qs.page_source(qs.newest_release())
    assert qs.page_source(f'git+{GIT}@v0.1.1') == f'git+{GIT}@{PREVIOUS}'
    refs += f'{PREVIOUS}\trefs/tags/v0.1.1\n{REV}\trefs/tags/v0.1.1^{{}}\n'
    assert qs.page_source(qs.newest_release()) == PIN


def test_an_unreadable_list_of_versions_stops_before_questions_or_changes(short, options, monkeypatch):
    monkeypatch.setattr(qs.urllib.request, 'urlopen', Mock(side_effect=OSError('offline')))
    before = snapshot(short)
    with pytest.raises(qs.QuickstartError, match='PyPI'):
        qs.quickstart(options)
    assert snapshot(short) == before
    qs.ask_model.assert_not_called()
    qs.build_release.assert_not_called()


def test_local_page_and_full_commit_do_not_need_git(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    source = tmp_path / 'my page'
    source.mkdir()
    monkeypatch.setattr(qs, 'quiet', Mock(side_effect=AssertionError('unexpected network lookup')))
    assert qs.page_source('my page') == str(source)
    assert qs.page_source(PIN) == PIN
    for invalid in ('missing-directory', 'http://example.org/page', 'git+ssh://example.org/page', 'git+' + GIT + '@',
                    'git+https:///missing-host', 'git+https://example.org', f'git+https://example.org@{REV}',
                    'git+https://example.org/', 'git+https://user@example.org/page'):
        with pytest.raises(qs.QuickstartError):
            qs.page_source(invalid)


def test_only_a_complete_git_object_id_can_pin_the_page(monkeypatch):
    invalid = f'not a ref\nshort\tHEAD\n{PREVIOUS}\tHEAD\textra\n{"z" * 40}\tHEAD\n{REV[:39]}\tHEAD\n'
    result = subprocess.CompletedProcess([], 0, invalid, '')
    monkeypatch.setattr(qs, 'quiet', lambda *args, **env: result)
    with pytest.raises(qs.QuickstartError):
        qs.page_source('git+' + GIT)
    result.stdout += f'{REV}\tHEAD\n'
    assert qs.page_source('git+' + GIT) == PIN


def test_missing_page_entry_stops_before_changes_and_the_suggested_entry_repairs_it(options, short, monkeypatch):
    checkout = options.deerflow
    config = checkout / 'config.yaml'
    (checkout / 'backend/pyproject.toml').write_text(
        '[dependency-groups]\nextensions = ["deerflow-extension-bots"]\n'
        f'[tool.uv.sources]\ndeerflow-extension-bots = {{ git = "{GIT}", rev = "{REV}" }}\n')
    before = snapshot(short)
    with pytest.raises(qs.QuickstartError) as failure:
        qs.quickstart(options)
    assert snapshot(short) == before
    qs.ask_model.assert_not_called()
    qs.build_release.assert_not_called()
    assert str(config) in str(failure.value)
    block = str(failure.value).split('\n', 1)[1]
    entry, = yaml.safe_load(block)
    assert entry['name'] == 'bots' and entry['use'] == 'deerflow_extension_bots:install'
    assert entry['package'] == 'deerflow-extension-bots' and entry['config'] == {}
    config.write_text('plugins:\n' + block + '\n')
    monkeypatch.setattr(qs, 'run', Mock(side_effect=AssertionError('already installed')))
    qs.add_page(checkout, config, PIN, DESK)
    assert yaml.safe_load(config.read_text())['plugins'][0]['config'] == {'desk_url': DESK}


@pytest.mark.parametrize('status', [None, 1, 0])
def test_unresolved_source_stops_before_questions_or_changes(short, options, monkeypatch, status):
    quiet = qs.quiet

    def unavailable(*args, **env):
        if 'ls-remote' not in args:
            return quiet(*args, **env)
        return None if status is None else subprocess.CompletedProcess(args, status, '', 'offline')

    monkeypatch.setattr(qs, 'quiet', unavailable)
    before = snapshot(short)
    with pytest.raises(qs.QuickstartError):
        qs.quickstart(options)
    assert snapshot(short) == before
    qs.ask_model.assert_not_called()
    qs.build_release.assert_not_called()


@pytest.mark.parametrize(('current', 'enabled', 'commands'), [
    (REV, True, []), (REV, False, [('enable', 'bots')]),
    (PREVIOUS, True, [('upgrade', '--yes', PIN)]), (None, True, [('upgrade', '--yes', PIN)]),
])
def test_git_rerun_pins_new_commits_but_always_configures_the_desk(options, monkeypatch, current, enabled, commands):
    checkout = options.deerflow
    config = checkout / 'config.yaml'
    config.write_text(ENTRY + f'  enabled: {str(enabled).lower()}\n  config: {{}}\n')
    pin = f', rev = "{current}"' if current else ''
    (checkout / 'backend/pyproject.toml').write_text(
        '[dependency-groups]\nextensions = ["deerflow-extension-bots"]\n'
        f'[tool.uv.sources]\ndeerflow-extension-bots = {{ git = "{GIT}"{pin} }}\n')
    actual = []

    def manage(label, *args, **kwargs):
        actual.append(args[args.index('deerflow') + 2:])
        if actual[-1][0] == 'enable':
            config.write_text(config.read_text().replace('enabled: false', 'enabled: true'))

    monkeypatch.setattr(qs, 'run', manage)
    qs.add_page(checkout, config, PIN, DESK)
    assert actual == commands
    entry = yaml.safe_load(config.read_text())['plugins'][0]
    assert entry['enabled'] and entry['config'] == {'desk_url': DESK}
