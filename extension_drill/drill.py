"""The Bots extension on an unmodified DeerFlow, in a real browser. See README.md.

`prepare` builds the frontend once. `hop` measures the transport with a fake desk, through the Next.js proxy and through nginx.
`run` is the scenario with real accounts, host.py and desk.py, through one of the two.
BOTS_PAGE is a checkout of the page to test instead of the published version.
"""
import argparse
import contextlib
import hashlib
import io
import json
import os
import platform
import secrets
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import urllib.request
from contextlib import ExitStack
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
# The page under test: the source archive on PyPI, because the wheel has no fake_desk.py. A new version needs all three lines.
VERSION = '0.1.1'
ARCHIVE = 'https://files.pythonhosted.org/packages/e8/ac/cd974640583baca163e960b2b75e2d06075070c8e362f3e041431fb1e698/deerflow_extension_bots-0.1.1.tar.gz'
SHA256 = '1bfd74c4a0f0e795f445941465c0439bd0e953a79354fcb4af38cd082a85b340'


def page(folder):
    """Unpack the archive. It is downloaded once and checked every time."""
    kept = ROOT / '.state-bots-page' / ARCHIVE.rsplit('/', 1)[1]
    if not kept.exists():
        kept.parent.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=kept.parent) as part, urllib.request.urlopen(ARCHIVE, timeout=60) as answer:
            (Path(part) / kept.name).write_bytes(answer.read())
            (Path(part) / kept.name).replace(kept)
    data = kept.read_bytes()
    if hashlib.sha256(data).hexdigest() != SHA256:
        raise SystemExit(f'{kept} is not the expected file; remove it yourself')
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        archive.extractall(folder, filter='data')
    return Path(folder) / f'deerflow_extension_bots-{VERSION}'


UNPACKED = tempfile.TemporaryDirectory(prefix='bots-page-')  # removed at the end of the process
PAGE = Path(os.environ['BOTS_PAGE']).resolve(strict=True) if os.environ.get('BOTS_PAGE') else page(UNPACKED.name)
sys.path[:0] = [str(ROOT), str(PAGE / 'tests')]

from fake_desk import FakeDesk

from drills import native_browser as native
from drills import owner_browser as owned

WORK = ROOT / '.state-bots-extension'
PACKAGE = PAGE / 'deerflow_extension_bots'
NGINX_IMAGE = 'nginx:1.31.2-alpine'
TIME_LIMIT = 1200
DRILL = (*(f'extension_drill/{name}' for name in ('drill.py', 'drill.mjs', 'hop.mjs', 'browser.mjs', 'drill_control.py')),
         'drills/native_browser_items.mjs', 'drills/owner_browser_audit.mjs')
NAMES = {'A': 'Alder', 'B': 'Birch'}


def docker(*args, check=True):
    return subprocess.run(['docker', *args], check=check, capture_output=True, text=True, timeout=60).stdout


class Services(owned.Services):
    """The services of the owner drill, with the extension in the private configuration of the Gateway."""

    def __init__(self, stack, root, source, ingress, control=False):
        super().__init__(stack, WORK, root, json.loads((WORK / owned.MARKER).read_text()))
        self.source, self.control = source, control
        self.next_origin = self.origin
        self.nginx_port = native.free_ports(1)[0]
        self.nginx_origin = f'http://localhost:{self.nginx_port}'
        self.origin = self.nginx_origin if ingress == 'nginx' else self.next_origin
        self.base = (self.home / 'config.yaml').read_text()
        # Only the Gateway of this drill has `model` on its import path.
        shutil.copytree(PACKAGE, root / 'model/deerflow_extension_bots', ignore=shutil.ignore_patterns('__pycache__'))
        shutil.copy(HERE / 'drill_control.py', root / 'model')
        self.configure('enabled')

    def configure(self, state):
        desk = {'desk_url': f"http://127.0.0.1:{self.ports['desk']}"}
        entries = [{'name': 'bots', 'use': 'deerflow_extension_bots:install', 'enabled': state == 'enabled', 'required': True, 'config': desk}]
        if state == 'removed':
            entries = []
        if self.control:
            entries.append({'name': 'drill-control', 'use': 'drill_control:install', 'required': True, 'config': desk})
        (self.home / 'config.yaml').write_text(self.base + 'plugins: ' + json.dumps(entries) + '\n')

    def start_host(self):
        code = self.work / 'host'
        host = native.spawn(self.stack, 'host', owned.isolated(
            [code], 'drills.native_browser_host', '--root', self.state, '--idle', 900, '--owner-gateway', self.gateway, 'serve'), self.root,
            cwd=code, env=native.clean_env(HOME=str(self.root)))
        native.ready(host, (self.state / 'control.sock').exists)

    def start_desk(self):
        code, port = self.work / 'host', self.ports['desk']
        self.desk = native.spawn(self.stack, 'desk', owned.isolated(
            [code], 'desk', '--root', self.state, '--port', port, '--workspace-origin', self.origin, '--owner-gateway', self.gateway),
            self.root, cwd=code, env=native.clean_env(HOME=str(self.root)))
        native.ready(self.desk, lambda: native.httpx.get(f'http://127.0.0.1:{port}/', trust_env=False).status_code == 404)

    def start_next(self):
        port = self.ports['frontend']
        web = native.spawn(self.stack, 'next', native.next_command('start', '-H', '127.0.0.1', '-p', str(port)), self.root,
                           cwd=self.work / 'deerflow/frontend', env=owned.frontend_env(
            self.root, self.ports, DEER_FLOW_TRUSTED_ORIGINS=self.origin, BETTER_AUTH_SECRET=self.signing))
        native.ready(web, lambda: native.answers(f'http://127.0.0.1:{port}/login'))

    def start_nginx(self):
        """docker/nginx/nginx.conf of the source. Only the two upstream names change, because the services run outside Docker."""
        text = (self.source / 'docker/nginx/nginx.conf').read_text()
        for name, address in (('gateway', 'gateway:8001'), ('frontend', 'frontend:3000')):
            old = f'set ${name}_upstream {address};'
            if text.count(old) != 1:
                raise RuntimeError('the upstream lines of nginx.conf moved')
            text = text.replace(old, f'set ${name}_upstream host.docker.internal:{self.ports[name]};')
        folder = self.root / 'nginx'
        folder.mkdir()
        (folder / 'nginx.conf').write_text(text)
        name = 'bots-extension-drill-' + secrets.token_hex(4)
        docker('network', 'create', name)
        self.stack.callback(docker, 'network', 'rm', name, check=False)
        self.stack.callback(docker, 'rm', '-f', name, check=False)
        docker('run', '-d', '--name', name, '--network', name, '-p', f'127.0.0.1:{self.nginx_port}:2026',
               '-v', f'{folder}/nginx.conf:/etc/nginx/nginx.conf:ro', NGINX_IMAGE)
        for _ in range(100):
            with contextlib.suppress(native.httpx.HTTPError):
                if native.answers(self.nginx_origin + '/api/v1/auth/setup-status'):
                    return
            time.sleep(.1)
        raise TimeoutError('nginx is not ready: ' + docker('logs', name, check=False)[-500:])

    def status(self):
        accounts = {account: who for who, account in self.enrolled.items()}
        return {'bots': {accounts[row['account']]: {'phase': row['phase'], 'held': row['held']} for row in self.ask_host('status') if row['phase'] != 'deleted'}}

    def answer(self, message):
        match message:
            case {'op': 'desk-stop'}:
                self.desk.terminate()
                self.desk.wait(15)
            case {'op': 'desk-start'}:
                self.start_desk()
            case {'op': 'desk-freeze'}:
                self.desk.send_signal(signal.SIGSTOP)
            case {'op': 'desk-thaw'}:
                self.desk.send_signal(signal.SIGCONT)
            case {'op': 'unit-user', 'bot': bot}:
                (user,), = native.rows(self.state / f'units/{bot}/db/deerflow.db', 'SELECT DISTINCT user_id FROM runs')
                return {'user': user}
            case {'op': 'plugin', 'state': state}:
                self.stop_gateway()
                self.configure(state)
                self.start_gateway()
            case _:
                return super().answer(message)
        return {}


class HopServices(Services):
    fake = None

    def answer(self, message):
        match message:
            case {'op': 'desk'}:
                return {'open': self.fake.open, 'requests': len(self.fake.requests)}
            case {'op': 'release'}:
                self.fake.release.set()
                return {}
            case {'op': 'hold'}:
                self.fake.release.clear()
                return {}
        return super().answer(message)


def browse(services, script, job):
    """Run one browser script. It asks for operator actions line by line. Credentials travel only over these pipes."""
    browsers = os.environ.get('PLAYWRIGHT_BROWSERS_PATH') or str(Path.home() / (
        'Library/Caches/ms-playwright' if platform.system() == 'Darwin' else '.cache/ms-playwright'))
    env = native.clean_env(HOME=str(services.root), TMPDIR=str(services.root / 'tmp'), PLAYWRIGHT_BROWSERS_PATH=browsers)
    job = {'frontend': str(services.work / 'deerflow/frontend'), 'units': str(services.state / 'units'), **job}
    with subprocess.Popen(['node', str(HERE / script)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env,
                          cwd=services.root, start_new_session=True) as child:
        limit = threading.Timer(TIME_LIMIT, lambda: os.killpg(child.pid, signal.SIGKILL))
        limit.start()
        try:
            def send(message):
                child.stdin.write(json.dumps(message) + '\n')
                child.stdin.flush()

            send(job)
            for line in child.stdout:
                message = json.loads(line)
                if message.get('op') == 'report':
                    return message['report']
                try:
                    reply = services.answer(message)
                except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
                    reply = {'error': type(error).__name__ if isinstance(error, subprocess.SubprocessError) else f'{type(error).__name__}: {error}'}
                send(reply)
        finally:
            limit.cancel()
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGTERM)
    raise RuntimeError('the browser script ended without a report')


def person(name):
    return {'email': f'{name.lower()}-{secrets.token_hex(4)}@example.com', 'secret': secrets.token_urlsafe(18), 'next': secrets.token_urlsafe(18)}


def stored(services, report):
    """What host.py and each unit kept, read after all processes stopped."""
    facts, problems = {}, []
    control = services.state / 'control.db'
    if sorted(native.rows(control, 'SELECT bot FROM bots')) != sorted([bot['bot']] for bot in report['bots'].values()):
        problems.append('the registered Bots differ from the ones that the two users kept')
    for who, bot in report['bots'].items():
        mail = native.rows(control, f"SELECT text, reply, attempt, run_id FROM mail WHERE bot='{bot['bot']}' ORDER BY seq")
        runs = native.rows(services.state / f"units/{bot['bot']}/db/deerflow.db", 'SELECT run_id, status FROM runs')
        facts[who] = {'messages': [{'text': text, 'answered': reply == f'{NAMES[who]}: {text}', 'attempts': attempt} for text, reply, attempt, _ in mail],
                      'runs': [status for _, status in runs]}
        items = [[title, state, prompt] for _, title, state, prompt, _ in native.unit_items(services.state / f"units/{bot['bot']}/db/deerflow.db")]
        profile = native.rows(control, f"SELECT display_name, instructions FROM personas WHERE bot='{bot['bot']}' ORDER BY revision DESC LIMIT 1")
        facts[who] |= {'items': items, 'profile': profile}
        if sorted(items, key=str) != sorted(bot['items'], key=str):
            problems.append(f'the Items of {who} differ from the ones it made')
        if profile != [bot['profile']]:
            problems.append(f'the settings of {who} differ from the ones it saved')
        if not bot['deleted'] or any((services.state / 'units' / gone).exists() for gone in bot['deleted']):
            problems.append(f'the unit of a deleted Bot of {who} is still there')
        interrupted = set(bot['interrupted'])
        if [text for text, *_ in mail] != bot['sent']:
            problems.append(f'the messages of {who} differ from the ones it sent')
        if any(reply != f'{NAMES[who]}: {text}' for text, reply, *_ in mail):
            problems.append(f'a message of {who} has no reply of its own')
        if any(attempt != 1 for text, _, attempt, _ in mail if text not in interrupted):
            problems.append(f'a message of {who} ran more than once')
        if not {run for *_, run in mail} <= {run for run, _ in runs} or len(runs) != sum(attempt for _, _, attempt, _ in mail):
            problems.append(f'the Runs of {who} differ from its messages')
    if native.rows(services.home / 'db/deerflow.db', 'SELECT run_id FROM runs'):
        problems.append('the Classic Gateway stored a Run')
    return facts, problems


def record(services, source, name, report, people, extra, passed):
    leaked = owned.leaks(services)
    built = json.loads((WORK / owned.MARKER).read_text())
    status = native.git(source, 'status', '--porcelain')
    evidence = {'passed': passed and not leaked and not built['tested']['deerflow']['uncommitted'], 'tested': built['tested'], 'changed_since_build': owned.drift(built, source),
                'deerflow_checkout_is_unmodified': not status,
                'package': {str(path.relative_to(PACKAGE.parent)): owned.digest(path.read_bytes()) for path in sorted(PACKAGE.rglob('*'))
                            if path.is_file() and '__pycache__' not in path.parts},
                'drill': {file: owned.digest((ROOT / file).read_bytes()) for file in DRILL},
                'platform': f'{platform.system()} {platform.machine()}', **extra, 'files_with_credentials': leaked}
    known = {'ids': report['ids'], 'threads': {}, 'runs': report.get('runs', {'A': [], 'B': []}), 'bots': {who: report.get('bots', {}).get(who, {}) for who in ('A', 'B')}}
    text = owned.sanitized(evidence, services, known, people)
    (HERE / 'evidence').mkdir(exist_ok=True)
    (HERE / 'evidence' / name).write_text(text + '\n')
    return evidence['passed']


def hop(services, source, headed):
    people = {who: person(who) for who in ('A', 'B')}
    services.secrets.update(value for item in people.values() for key, value in item.items() if key != 'email')
    services.start_gateway()
    services.start_next()
    services.start_nginx()
    with FakeDesk(services.ports['desk']) as services.fake:
        report = browse(services, 'hop.mjs', {'origins': {'next': services.next_origin, 'nginx': services.nginx_origin}, 'people': people, 'headed': headed})
    # No token file exists in this part, so there is nothing that the search of owner_browser.py could find as its own control.
    failed = [name for name, item in report['checks'].items() if not item['passed']]
    done = record(services, source, 'hop.json', report, people, {
        'nginx': NGINX_IMAGE, **{key: report[key] for key in ('browser', 'error', 'checks', 'measured') if key in report}, 'failed_checks': failed},
                  bool(report.get('finished')) and not failed)
    print(json.dumps({'passed': done, 'failed': failed, 'error': report.get('error')}, indent=2))
    return done


def scenario(services, source, ingress, headed, keep):
    people = {who: person(who) for who in ('operator', 'A', 'B')}
    services.secrets.update(value for item in people.values() for key, value in item.items() if key != 'email')
    services.start_gateway()
    services.start_host()
    services.start_desk()
    services.start_next()
    if ingress == 'nginx':
        services.start_nginx()
    report = browse(services, 'drill.mjs', {'origin': services.origin, 'people': people, 'headed': headed,
                                            **({'screenshots': str(services.root)} if keep else {})})
    services.stack.close()
    failed = [name for name, item in report['checks'].items() if not item['passed']]
    facts, problems = stored(services, report) if report.get('finished') else ({}, ['the scenario did not finish'])
    done = record(services, source, f'browser_{ingress}.json', report, people, {
        'ingress': ingress, **{key: report[key] for key in ('browser', 'error', 'checks', 'timings', 'sign_out_ends_open_stream', 'host_cache_keeps_the_account_id_in_a_stale_tab', 'violations', 'counts', 'page_errors') if key in report},
        'failed_checks': failed, 'stored': {**facts, 'problems': problems}}, bool(report.get('finished')) and not failed and not problems and not report['violations'])
    print(json.dumps({'passed': done, 'failed': failed, 'stored_problems': problems, 'violations': report['violations'][:5], 'error': report.get('error')}, indent=2))
    return done


def main():
    os.umask(0o077)
    if not sys.flags.isolated:
        raise SystemExit('run it with python -I')
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('action', choices=('prepare', 'hop', 'run'))
    parser.add_argument('--source', type=Path, required=True, help='unmodified DeerFlow checkout')
    parser.add_argument('--ingress', choices=('next', 'nginx'), default='next')
    parser.add_argument('--headed', action='store_true')
    parser.add_argument('--keep', action='store_true', help='keep the run directory for diagnosis; it holds synthetic credentials')
    args = parser.parse_args()
    source = args.source.resolve(strict=True)
    if args.action == 'prepare':
        return owned.prepare(WORK, source)
    root = Path(tempfile.mkdtemp(prefix='.state-bx-', dir=ROOT))
    try:
        with ExitStack() as stack:
            if args.action == 'hop':
                done = hop(HopServices(stack, root, source, 'next', control=True), source, args.headed)
            else:
                done = scenario(Services(stack, root, source, args.ingress), source, args.ingress, args.headed, args.keep)
        raise SystemExit(not done)
    finally:
        if args.keep:
            print('kept, delete it yourself:', root, file=sys.stderr)
        else:
            shutil.rmtree(root)


if __name__ == '__main__':
    main()
