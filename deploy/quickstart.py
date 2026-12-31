"""Set up a Bot Host for one DeerFlow checkout on this Mac, or upgrade it: the Host, its settings, and the Bots page. Start it with deploy/quickstart."""
import argparse
import getpass
import importlib.util
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import yaml

HERE = Path(__file__).resolve().parent
PLATFORM = sys.platform
EXTENSION = 'git+https://github.com/deer-flow/deerflow-extension-bots'
DISTRIBUTION, ENTRY_POINT = 'deerflow-extension-bots', 'deerflow_extension_bots:install'
API = (0, 2, 10)
SOCKET_LIMIT = 103
NEW_ONLY = {'port': 8787, 'origin': 'http://localhost:2026', 'gateway': 'http://127.0.0.1:8001'}
LOCAL = ('127.0.0.1', 'localhost')
SETTINGS = '''[edge]
backend = "docker"
idle_seconds = 300
owner_gateway = {gateway}
self_enroll = {self_enroll}

[desk]
enabled = true
port = {port}
workspace_origin = {origin}

[environment]
BOT_MODEL = {model}
BOT_MODEL_BASE_URL = {url}

[secret_files]
BOT_MODEL_API_KEY = "secrets/model-key"
'''


class QuickstartError(Exception):
    pass


def load_release():
    spec = importlib.util.spec_from_file_location('deploy_release', HERE / 'release.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


release = load_release()


def environment(**extra):
    """The shell of the user, without the Python environment that `uv run` made for this script."""
    result = {name: value for name, value in os.environ.items() if name not in ('PYTHONPATH', 'PYTHONHOME', 'VIRTUAL_ENV')}
    own = [Path(path).resolve() for path in {sys.prefix, os.environ.get('VIRTUAL_ENV', sys.prefix)}]
    result['PATH'] = os.pathsep.join(entry for entry in os.environ.get('PATH', os.defpath).split(os.pathsep)
                                     if not any(Path(entry).resolve().is_relative_to(path) for path in own))
    return {**result, **extra}


def run(what, *command, **options):
    if code := subprocess.run([str(part) for part in command], check=False, **{'env': environment(), **options}).returncode:
        raise QuickstartError(f'{what} failed with exit code {code}; the reason is above')


def quiet(*command, **extra):
    try:
        return subprocess.run([str(part) for part in command], env=environment(**extra), capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL, check=False)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return None


def botctl(root, instance, *command):
    return root / 'deploy/botctl', '--instance', instance, *command


# DeerFlow

def config_file(checkout):
    """The file that the extension manager and `make dev` both use."""
    if chosen := os.environ.get('DEER_FLOW_CONFIG_PATH'):
        if not Path(chosen).is_absolute():
            raise QuickstartError('DEER_FLOW_CONFIG_PATH must be an absolute path')
        path = Path(chosen)
    else:
        dotenv = checkout / '.env'
        if dotenv.is_file() and re.search(r'^\s*(export\s+)?DEER_FLOW_CONFIG_PATH\s*=', dotenv.read_text(errors='replace'), re.MULTILINE):
            raise QuickstartError(f'{dotenv} sets DEER_FLOW_CONFIG_PATH; export it in this shell too, as an absolute path')
        path = next((path for path in (checkout / 'config.yaml', checkout / 'backend/config.yaml') if path.is_file()), checkout / 'config.yaml')
    if not path.is_file():
        raise QuickstartError(f'{path} is missing; run `make setup` in {checkout} first')
    path = path.resolve()
    if not os.access(path, os.R_OK | os.W_OK) or not os.access(path.parent, os.W_OK):
        raise QuickstartError(f'{path} cannot be changed by this account')
    return path


def normal(name):
    return re.sub('[-_.]+', '-', name).lower() if isinstance(name, str) else None


def is_bots(plugin):
    return isinstance(plugin, dict) and (plugin.get('name') == 'bots' or plugin.get('use') == ENTRY_POINT or normal(plugin.get('package')) == DISTRIBUTION)


def bots_entry(text):
    """The entry of the Bots page in config.yaml, or None. Refuse what the later steps cannot change safely."""
    try:
        tree, config = yaml.compose(text), yaml.safe_load(text)
    except yaml.YAMLError:
        raise QuickstartError('config.yaml of DeerFlow is not valid YAML') from None
    config = {} if config is None else config
    keys = [key for key, _ in tree.value] if isinstance(config, dict) and tree else []
    places = [index for index, key in enumerate(keys) if key.value == 'plugins']
    plugins = config.get('plugins') if isinstance(config, dict) else False
    plugins = [] if plugins is None else plugins
    if not isinstance(plugins, list) or len(places) > 1:
        raise QuickstartError('config.yaml of DeerFlow needs one list of `plugins`')
    if places:
        start = keys[places[0]].start_mark.index
        end = keys[places[0] + 1].start_mark.index if places[0] + 1 < len(keys) else len(text)
        if any(isinstance(token, (yaml.AnchorToken, yaml.AliasToken)) and start <= token.start_mark.index < end for token in yaml.scan(text)):
            raise QuickstartError('the `plugins` in config.yaml of DeerFlow use YAML anchors or aliases, which its extension manager does not keep; write them out')
    found = [plugin for plugin in plugins if is_bots(plugin)]
    if len(found) > 1:
        raise QuickstartError('config.yaml of DeerFlow has several entries for the Bots page; keep one')
    if not found:
        return None
    if found[0].get('use', ENTRY_POINT) != ENTRY_POINT:
        raise QuickstartError('config.yaml of DeerFlow has another plugin with the name `bots`')
    settings = found[0].get('config') or {}
    if not isinstance(settings, dict) or settings.keys() - {'desk_url'}:
        raise QuickstartError('the `bots` entry in config.yaml of DeerFlow has unknown settings under `config`')
    return found[0]


def with_desk_url(text, url):
    """`text` with this desk_url in the entry of the Bots page. Every other character stays."""
    entry = bots_entry(text)
    if entry is None:
        raise QuickstartError('config.yaml of DeerFlow has no entry for the Bots page')
    if (entry.get('config') or {}).get('desk_url') == url:
        return text
    config = yaml.safe_load(text)
    position = next(index for index, plugin in enumerate(config['plugins']) if is_bots(plugin))
    plugins = next(value for key, value in yaml.compose(text).value if key.value == 'plugins')
    fields = {key.value: value for key, value in plugins.value[position].value}
    node, written = fields.get('config'), f"{{desk_url: '{url}'}}"
    if isinstance(node, yaml.MappingNode) and node.value:
        node, written = next(value for key, value in node.value if key.value == 'desk_url'), f"'{url}'"
    refusal = QuickstartError(f"write this into the `bots` entry of config.yaml yourself: config: {{desk_url: '{url}'}}")
    if node is None:
        raise refusal
    start, end = node.start_mark.index, node.end_mark.index
    result = text[:start] + (' ' if start == end else '') + written + text[end:]
    config['plugins'][position]['config'] = {'desk_url': url}
    try:
        same = yaml.safe_load(result) == config
    except yaml.YAMLError:
        same = False
    if not same:
        raise refusal
    return result


def read(path):
    with path.open(encoding='utf-8', newline='') as stream:
        return stream.read()


def replace(path, text):
    descriptor, name = tempfile.mkstemp(dir=path.parent, prefix=f'.{path.name}.')
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8', newline='') as output:
            output.write(text)
            os.fchmod(output.fileno(), path.stat().st_mode & 0o7777)
            output.flush()
            os.fsync(output.fileno())
        os.replace(name, path)
    except BaseException:
        os.unlink(name)
        raise


def installed(checkout):
    project = tomllib.loads((checkout / 'backend/pyproject.toml').read_text())
    names = project.get('dependency-groups', {}).get('extensions', [])
    return any(isinstance(name, str) and normal(re.match(r'[\w.-]*', name)[0]) == DISTRIBUTION for name in names)


def newest_release():
    """The tag of the newest version on PyPI. A tag alone can be one that was never published.

    It is still installed from Git: the manager of DeerFlow keeps the old code when a Git source is replaced by a version from PyPI.
    """
    try:
        with urllib.request.urlopen(f'https://pypi.org/pypi/{DISTRIBUTION}/json', timeout=60) as answer:
            version = json.loads(answer.read(1 << 24))['info']['version']
    except (OSError, ValueError, KeyError, TypeError):
        version = None
    if not isinstance(version, str) or not re.fullmatch(r'\d+(\.\d+)+', version):
        raise QuickstartError('cannot read the newest version of the Bots page from PyPI; is this Mac online?')
    return f'{EXTENSION}@refs/tags/v{version}'  # in full, so that a branch of the same name does not count


def page_source(value):
    """A directory, or a Git URL with the full commit. Without a commit the manager keeps the locked one, and refuses the same URL a second time."""
    if Path(value).expanduser().is_dir():
        return str(Path(value).expanduser().resolve())
    found = re.fullmatch(r'git\+(https://[^@\s?#/]+/[^@\s?#]+)(?:@([^@\s?#]+))?', value)
    if not found:
        raise QuickstartError('--extension must be a directory, or git+https://HOST/PATH with an optional @BRANCH, @TAG or @COMMIT')
    url, wanted = found[1], found[2] or 'HEAD'
    if re.fullmatch('[0-9a-f]{40}', wanted):
        return value
    answer = quiet('git', '-c', 'credential.helper=', 'ls-remote', url, wanted, wanted + '^{}', GIT_TERMINAL_PROMPT='0')
    lines = [line.split('\t') for line in answer.stdout.splitlines() if line.count('\t') == 1] if answer and not answer.returncode else []
    names = [f'refs/tags/{wanted}^{{}}', f'refs/tags/{wanted}', f'refs/heads/{wanted}'] if found[2] else ['HEAD']
    if wanted.startswith('refs/tags/'):
        names = [wanted + '^{}', wanted]
    commit = next((commit for name in names for commit, ref in lines if ref == name and re.fullmatch('[0-9a-f]{40}', commit)), None)
    if not commit:
        raise QuickstartError(f'cannot read {wanted} of {url}; is this Mac online?')
    return f'git+{url}@{commit}'


def is_installed(checkout, source):
    """Whether DeerFlow already has exactly this commit of the page."""
    sources = tomllib.loads((checkout / 'backend/pyproject.toml').read_text()).get('tool', {}).get('uv', {}).get('sources', {})
    declared = next((value for name, value in sources.items() if normal(name) == DISTRIBUTION), None)
    return isinstance(declared, dict) and source == f'git+{declared.get("git")}@{declared.get("rev")}'


def add_page(checkout, config, source, url):
    """Let DeerFlow's own manager install the page, then tell the page where the desk is."""
    def manage(*command):
        run('the extension manager of DeerFlow', 'uv', 'run', '--frozen', '--no-group', 'extensions', 'deerflow', 'extensions', *command,
            cwd=checkout / 'backend', env=environment(DEER_FLOW_CONFIG_PATH=str(config)))

    before = bots_entry(read(config))
    known = installed(checkout)
    try:
        if not (known and is_installed(checkout, source)):
            manage('upgrade' if known else 'install', '--yes', source)
    except QuickstartError as error:
        hint = f'. If the page came from another source, run `make extension-remove NAME=bots` in {checkout} first' if known else ''
        raise QuickstartError(f'{error}{hint}') from None
    if before and before.get('enabled') is False:
        manage('enable', 'bots')
    text = read(config)
    if (changed := with_desk_url(text, url)) != text:
        replace(config, changed)


# Checks. They change nothing.

def answered(port):
    with socket.socket() as client:
        client.settimeout(2)
        return client.connect_ex(('127.0.0.1', port)) == 0


def origin(value, name):
    try:
        url = urlsplit(value)
        exact = url.scheme in ('http', 'https') and url.hostname and value == f'{url.scheme}://{url.hostname}' + (f':{url.port}' if url.port else '')
    except ValueError:
        exact = False
    if not exact or not value.isprintable() or ' ' in value or (url.scheme == 'http' and url.hostname not in LOCAL):
        raise QuickstartError(f'--{name} must be an exact origin such as {NEW_ONLY[name]}, and HTTPS unless it is on this Mac')
    return value


def check_computer():
    if PLATFORM != 'darwin':
        raise QuickstartError('this works on macOS only. On Linux the Bot Host cannot run Docker Bots with a real model yet; see DEPLOY.md')
    if os.getuid() == 0:
        raise QuickstartError('run this as an ordinary account, not as root')
    for name in ('git', 'uv', 'docker'):
        if not shutil.which(name):
            raise QuickstartError(f'{name} is not installed')
    for command in (('docker', 'info'), ('docker', 'buildx', 'version')):
        answer = quiet(*command)
        if answer is None or answer.returncode:
            raise QuickstartError(f'`{" ".join(command)}` does not work; start or update Docker')


def check_checkout(path):
    checkout = path.expanduser().resolve()
    contract = checkout / 'backend/packages/extension-api/pyproject.toml'
    if not all(path.is_file() for path in (checkout / 'Makefile', contract, checkout / 'backend/packages/harness/deerflow/extensions/cli.py')):
        raise QuickstartError(f'{checkout} is not a DeerFlow checkout with an extension manager')
    version = tomllib.loads(contract.read_text())['project']['version']
    if tuple(int(part) for part in re.findall(r'\d+', version)[:3]) < API:
        raise QuickstartError(f'this DeerFlow is too old for the Bots page: it has extension API {version}, and the page needs {".".join(map(str, API))}. Update the checkout')
    running = quiet('docker', 'ps', '--quiet', '--filter', 'name=^deer-flow-gateway$')
    if running is None or running.returncode:
        raise QuickstartError('`docker ps` does not work; start Docker')
    if running.stdout.strip():
        raise QuickstartError('DeerFlow runs in Docker here. The Bots page needs it outside Docker: stop it, then use `make dev` or `make start`')
    return checkout


def check_instance(options, current):
    """The settings of the instance to upgrade, or None for a new one."""
    root = options.instance
    if len(os.fsencode(root.with_name(f'.{root.name}.12345678') / 'state/control.sock')) > SOCKET_LIMIT:
        raise QuickstartError(f'{root} is too long for a Unix socket; pass a shorter --instance')
    if root.is_symlink() or (root.exists() and (not root.is_dir() or any(root.iterdir()))):
        try:
            config = tomllib.loads((root / 'config.toml').read_text())
            edge, desk = config['edge'], config['desk']
            whole = edge['backend'] == 'docker' and edge['owner_gateway'] and desk['enabled'] and desk['workspace_origin'] and all((root / name).is_dir() for name in ('state', 'run', 'log', 'secrets'))
        except (OSError, KeyError, TypeError, ValueError):
            whole = False
        if not whole or root.is_symlink():
            raise QuickstartError(f'{root} exists, and is not an instance with Docker Bots, a desk and an owner_gateway; pass another --instance')
        port = desk.get('port', NEW_ONLY['port'])
        settings = SimpleNamespace(port=port, self_enroll=edge.get('self_enroll', False), origin=desk['workspace_origin'], gateway=edge['owner_gateway'])
        # The same command must work again after an interrupted run.
        if other := [name for name in NEW_ONLY if getattr(options, name) not in (None, getattr(settings, name))]:
            raise QuickstartError(f'{root} exists and keeps its settings; change {root}/config.toml instead of passing another --{other[0]}')
        if current:
            state = report(current, root)
            if 'running outside botctl' in (state['edge']['state'], state['desk']['state']):
                raise QuickstartError(f'another process answers for {root} or on its port {port}; stop it first')
        elif answered(port):
            raise QuickstartError(f'port {port} of {root} is in use; stop that process first')
        return settings
    for name, value in NEW_ONLY.items():
        if getattr(options, name) is None:
            setattr(options, name, value)
    origin(options.origin, 'origin')
    origin(options.gateway, 'gateway')
    if not 0 < options.port < 65536:
        raise QuickstartError('--port must be between 1 and 65535')
    if answered(options.port):
        raise QuickstartError(f'port {options.port} is in use; pass another one with --port')
    return None


def report(root, instance):
    answer = quiet(*botctl(root, instance, 'status'))
    try:
        return json.loads(answer.stdout)
    except (AttributeError, ValueError):
        raise QuickstartError(f'`botctl status` of {instance} gives no answer: {(answer.stderr if answer else "").strip()}') from None


# Questions

def ask(question, default=None):
    while True:
        answer = input(f'{question}{f" [{default}]" if default else ""}: ').strip() or default
        if answer:
            return answer


def agree(question, default):
    while True:
        answer = input(f'{question} [{"Y/n" if default else "y/N"}] ').strip().lower()
        if answer in ('', 'y', 'yes', 'n', 'no'):
            return default if not answer else answer.startswith('y')


def model_url(value):
    """The base URL, or an error in words. A key must not travel in plain text or be part of the address."""
    value = value.rstrip('/').removesuffix('/chat/completions')
    try:
        url = urlsplit(value)
        valid = url.hostname and url.port != 0 and '@' not in url.netloc and not url.query and not url.fragment and value.isprintable() and ' ' not in value
    except ValueError:
        valid = False
    if not valid or url.scheme not in ('http', 'https'):
        raise QuickstartError('this is not an address such as https://provider.example/v1')
    if url.scheme == 'http' and url.hostname not in LOCAL:
        raise QuickstartError('the address must use https, unless the model runs on this Mac')
    return value


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *arguments):
        return None


def proxies(url):
    """What the Host will use: the proxy of macOS, and none for a model on this Mac. It does not see the variables of this shell."""
    system = getattr(urllib.request, 'getproxies_macosx_sysconf', dict)
    return {} if urlsplit(url).hostname in LOCAL else system()


def try_model(url, model, key):
    """One short request. Return what is wrong, or None. The answer of the provider is never shown: it can repeat the key."""
    body = json.dumps({'model': model, 'messages': [{'role': 'user', 'content': 'Say OK.'}]}).encode()
    request = urllib.request.Request(url + '/chat/completions', data=body, headers={'Authorization': f'Bearer {key}', 'Content-Type': 'application/json'})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler(proxies(url)), NoRedirect)
    try:
        with opener.open(request, timeout=90) as response:
            answer = json.loads(response.read(1 << 20))
        return None if isinstance(answer, dict) and answer.get('choices') else 'the answer is not one of a chat model'
    except urllib.error.HTTPError as error:
        error.close()
        meaning = {401: ', so the key is wrong', 403: ', so the key may not use this model', 404: ', so the address or the model name is wrong'}
        return f'the provider answered {error.code}{meaning.get(error.code, "")}'
    except (OSError, ValueError) as error:
        cause = getattr(error, 'reason', error)
        return f'no usable answer ({type(cause).__name__}). The Bot Host does not use proxy variables of your shell'


def ask_model():
    print('\nWhich model should the Bots use? Its API must be compatible with OpenAI.')
    while True:
        try:
            url = model_url(ask('  Address, for example https://provider.example/v1'))
        except QuickstartError as error:
            print(f'  {error}')
            continue
        model = ask('  Model name')
        key = getpass.getpass('  API key (not shown): ').strip()
        if not key or not key.isascii() or not key.isprintable() or not model.isprintable():
            print('  The key is empty, or a value has characters that are not allowed.')
            continue
        if not agree(f'  Send the key and one short test message to {url}?', True):
            continue
        if problem := try_model(url, model, key):
            print(f'  That did not work: {problem}.')
            continue
        print('  The model answers.')
        return SimpleNamespace(url=url, model=model, key=key)


def ask_self_enroll():
    print('\nShould every account of this DeerFlow be able to use Bots?\n'
          '  Yes: each user presses a button on the Bots page. All of them use your model and your key,\n'
          '       and DeerFlow lets anybody who can reach it register, unless you turned that off.\n'
          '  No:  you add each account yourself.')
    return agree('  Let every account use Bots?', False)


# Work

def build_release(prefix):
    """Install the release of this checkout beside the current one. Nothing that runs changes."""
    print('\n== Install the Bot Host', flush=True)
    with tempfile.TemporaryDirectory() as output:
        built = release.build(HERE.parent, Path(output))
        placed = Path(release.install(Path(built['archive']), prefix)['path'])
    tag = 'bot-gateway:' + release.settings(placed)['deerflow']['revision'][:7]
    found = quiet('docker', 'image', 'inspect', tag)
    if found is None or found.returncode:
        print(f'\n== Build the container of the Bots, {tag}', flush=True)
        release.image(placed)
    return built['release'], placed


def create_instance(root, placed, options, model, self_enroll):
    """Fill a private directory beside the final one, check it, then rename it. So an instance is there as a whole or not at all."""
    root.parent.mkdir(parents=True, exist_ok=True)
    new = Path(tempfile.mkdtemp(dir=root.parent, prefix=f'.{root.name}.'))
    try:
        run('botctl init', *botctl(placed, new, 'init'))
        texts = {name: json.dumps(value, ensure_ascii=False) for name, value in
                 {'gateway': options.gateway, 'origin': options.origin, 'model': model.model, 'url': model.url}.items()}
        (new / 'config.toml').write_text(SETTINGS.format(port=options.port, self_enroll=str(self_enroll).lower(), **texts))
        with os.fdopen(os.open(new / 'secrets/model-key', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as output:
            output.write(model.key + '\n')
        run('botctl check', *botctl(placed, new, 'check'), stdout=subprocess.DEVNULL)
        new.rename(root)
    finally:
        shutil.rmtree(new, ignore_errors=True)


def switch(prefix, instance, release_id, placed, new):
    """Move the instance to this release and leave it running. A backup comes first, because a release migrates the state forward only."""
    current = prefix / 'current'
    old = current.resolve() if current.exists() else placed
    if not new and (old != placed or report(old, instance)['edge']['release'] not in (None, release_id)):
        run('botctl check', *botctl(placed, instance, 'check'), stdout=subprocess.DEVNULL)
        print('\n== Stop the Bots and back them up', flush=True)
        run('botctl stop', *botctl(old, instance, 'stop'))
        target = instance.with_name(f'{instance.name}-before-{release_id}-{time.strftime("%Y%m%d%H%M%S")}.tar')
        run('botctl backup', *botctl(old, instance, 'backup', target))
        print(f'   {target}')
    release.activate(prefix, release_id)
    print('\n== Start the Bot Host', flush=True)
    run('botctl start', *botctl(current, instance, 'start'))


def next_steps(checkout, prefix, instance, settings):
    command = f'{prefix}/current/deploy/botctl --instance {instance}'
    allow = ('Open Bots in the sidebar and press Allow Bots.' if settings.self_enroll else
             f'Create a token and store it in a private file, as in step 4 of "Deploy" in {HERE.parent}/OWNER.md. Then add your account and reload Bots:\n     {command} call host enroll-owner /absolute/path/of/the/token-file')
    print(f'''
Done. What is left:

  1. Restart DeerFlow: cd {checkout} && make stop && make dev-daemon
     If it says that a port is in use, wait half a minute.
  2. Open {settings.origin} and sign in.
  3. {allow}

The Bot Host runs until you stop it or restart the Mac:
  {command} status      (or: start, stop)
Its settings are in {instance}/config.toml. Run this script again to upgrade.''')


def command_line():
    home = Path.home()
    parser = argparse.ArgumentParser(prog='deploy/quickstart', description=__doc__)
    parser.add_argument('deerflow', type=Path, help='your DeerFlow checkout')
    parser.add_argument('--prefix', type=Path, default=home / 'bot-host', help='where the releases go (default: ~/bot-host)')
    parser.add_argument('--instance', type=Path, default=home / 'bot', help='settings and state of your Bots (default: ~/bot)')
    parser.add_argument('--port', type=int, help='port of the desk on 127.0.0.1, for a new instance (default: 8787)')
    parser.add_argument('--origin', help='address of DeerFlow in the browser, for a new instance (default: http://localhost:2026)')
    parser.add_argument('--gateway', help='address of the DeerFlow Gateway, for a new instance (default: http://127.0.0.1:8001)')
    parser.add_argument('--extension', help='source of the Bots page: a local directory, or git+https://HOST/PATH[@BRANCH, @TAG or @COMMIT] (default: the newest release)')
    return parser


def quickstart(options):
    options.prefix, options.instance = (Path(os.path.abspath(path.expanduser())) for path in (options.prefix, options.instance))
    if not sys.stdin.isatty():
        raise QuickstartError('this asks questions, so run it in a terminal')
    check_computer()
    checkout = check_checkout(options.deerflow)
    config = config_file(checkout)
    entry = bots_entry(read(config))
    if not entry and installed(checkout):
        raise QuickstartError(f'DeerFlow has the package of the Bots page, but {config} has no entry for it. Add this to the end of its `plugins:`, then run this again:\n'
                              f'- name: bots\n  package: {DISTRIBUTION}\n  use: {ENTRY_POINT}\n  config: {{}}')
    options.extension = page_source(options.extension or newest_release())
    current = options.prefix / 'current'
    settings = check_instance(options, current.resolve() if current.exists() else None)
    page = f'http://127.0.0.1:{settings.port if settings else options.port}'
    if entry and 'config' in entry:
        with_desk_url(read(config), page)
    if new := settings is None:
        model = ask_model()
        settings = SimpleNamespace(port=options.port, origin=options.origin, gateway=options.gateway, self_enroll=ask_self_enroll())
    print(f'''
This will change:
  {options.prefix}: a release of the Bot Host, and a Docker image for the Bots
  {options.instance}: {"a new instance with your settings and the key. Only your account on this Mac can read it" if new else "keeps its settings and Bots; if the release is new, it stops for a moment and is backed up first"}
  {checkout}: the Bots page from {options.extension}
    in backend/pyproject.toml, backend/uv.lock and {config}. Its code runs with the rights of the DeerFlow Gateway.''')
    if not agree('Go on?', True):
        raise QuickstartError('stopped; nothing was changed')
    try:
        release_id, placed = build_release(options.prefix)
        if new:
            create_instance(options.instance, placed, options, model, settings.self_enroll)
        switch(options.prefix, options.instance, release_id, placed, new)
        print('\n== Add the Bots page to DeerFlow', flush=True)
        add_page(checkout, config, options.extension, page)
    except (QuickstartError, release.ReleaseError) as error:
        raise QuickstartError(f'{error}\nRun the same command again when that is solved. It goes on with what is there') from None
    next_steps(checkout, options.prefix, options.instance, settings)


def main():
    try:
        quickstart(command_line().parse_args())
    except (QuickstartError, OSError, ValueError) as error:
        sys.exit(f'quickstart: {error}')
    except (KeyboardInterrupt, EOFError):
        sys.exit('\nquickstart: stopped. Run the same command again to go on')


if __name__ == '__main__':
    main()
