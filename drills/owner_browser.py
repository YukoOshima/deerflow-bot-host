"""RFC 9332 owner mode in a real browser: native Next, Classic Gateway, Bot Host and desk with signed-in users. See OWNER_BROWSER.md."""
import argparse
import hashlib
import json
import os
import platform
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
from contextlib import ExitStack
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))

from drills import native_browser as drill

EVIDENCE = ROOT / 'evidence/owner_browser.json'
MARKER = 'owner-browser-build.json'
OWN = ('owner_browser.py', 'owner_browser.mjs', 'owner_browser_audit.mjs', 'owner_browser_observe.mjs', 'owner_browser_launch.py')
REUSED = ('native_browser.py', 'native_browser_audit.mjs', 'native_browser_host.py', 'native_browser_items.mjs', 'native_browser_model.py')
FRONTEND = ('frontend', 'backend', 'examples', 'contracts')
PRIVATE = re.compile(r'(^|/)(\.env[^/]*|config\.yaml|extensions_config\.json|credentials[^/]*|[^/]*\.(pem|key|token|db|sqlite3?|log))$')
TIME_LIMIT = 1200


def digest(value):
    return hashlib.sha256(value if isinstance(value, bytes) else json.dumps(value, sort_keys=True).encode()).hexdigest()


def names(checkout, *args):
    listing = subprocess.run(['git', '-C', str(checkout), *args], check=True, capture_output=True, text=True,
                             env={**os.environ, 'GIT_OPTIONAL_LOCKS': '0'}).stdout
    return [name for name in listing.split('\0') if name]


def frontend_files(source):
    """Tracked files, and new files that Git does not ignore. Ignored files hold private state and never enter."""
    return names(source, 'ls-files', '-z', '--', *FRONTEND), names(source, 'ls-files', '-z', '-o', '--exclude-standard', '--', *FRONTEND)


def host_files(source):
    """The host's code. Evidence, deployment files, documents and this drill are not under test."""
    def wanted(name):
        path = Path(name)
        own = name.startswith(('unit/', 'bot_host/')) or path.parent in (Path(), Path('drills')) and path.suffix in ('.py', '.html')
        return own and not path.name.startswith(('owner_browser', 'test_'))

    return tuple([name for name in names(source, 'ls-files', '-z', *extra) if wanted(name)] for extra in ((), ('-o', '--exclude-standard')))


def manifest(source, listing):
    tracked, added = listing(source)
    if refused := [name for name in added if PRIVATE.search(name)]:
        raise RuntimeError(f'untracked files look private, so they are not copied: {refused}')
    return {name: digest((source / name).read_bytes()) for name in sorted({*tracked, *added})
            if (source / name).is_file() and not (source / name).is_symlink()}


def snapshot(source, listing, target):
    """Copy the working tree. Other people edit it, so copy again until nothing changed during the copy."""
    for _ in range(5):
        shutil.rmtree(target, ignore_errors=True)
        files = manifest(source, listing)
        for name in files:
            (target / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(source / name, target / name)
        if {name: digest((target / name).read_bytes()) for name in files} == files == manifest(source, listing):
            head = drill.git(source, 'rev-parse', 'HEAD')
            changed = {*names(source, 'diff', '--name-only', '-z', 'HEAD'), *listing(source)[1]}
            return {'commit': head, 'files': len(files), 'sha256': digest(files),
                    'uncommitted': {name: files[name] for name in sorted(changed & files.keys())}}, files
    raise RuntimeError(f'{source.name} keeps changing')


def runtime_facts():
    root = ROOT / '.runtime'
    files = {str(path.relative_to(root)): digest(path.read_bytes()) for path in sorted(root.rglob('*'))
             if path.is_file() and '__pycache__' not in path.parts}
    return {'commit': (root / 'revision').read_text().strip(), 'files': len(files), 'sha256': digest(files)}


def prepare(work, source):
    """Snapshot both working trees and build the frontend once. The checkouts are only read.

    The empty `.git` is a boundary: the CSS build reads the .gitignore files above it, and this directory is ignored there.
    """
    if work.exists():
        if not (work / MARKER).exists():
            raise SystemExit(f'{work} is not a build of this drill; remove it yourself')
        shutil.rmtree(work)
    work.mkdir(mode=0o700)
    (work / MARKER).write_text('{}')
    ports = dict(zip(('gateway', 'frontend', 'desk'), drill.free_ports(3), strict=True))
    deerflow, frontend_manifest = snapshot(source, frontend_files, work / 'deerflow')
    host, host_manifest = snapshot(ROOT, host_files, work / 'host')
    (work / 'host/.runtime').symlink_to(ROOT / '.runtime')
    (work / 'deerflow/.git').mkdir()
    tree = work / 'deerflow/frontend'
    if (tree / 'pnpm-lock.yaml').read_bytes() != (source / 'frontend/pnpm-lock.yaml').read_bytes():
        raise RuntimeError('the installed frontend packages belong to another lock file')
    copy = ['cp', '-cR'] if platform.system() == 'Darwin' else ['cp', '-R', '--reflink=auto']
    subprocess.run([*copy, source / 'frontend/node_modules', tree / 'node_modules'], check=True)
    (work / 'home').mkdir()
    with (work / 'build.log').open('w') as log:
        subprocess.run(drill.next_command('build'), cwd=tree, stdout=log, stderr=log, check=True, env=frontend_env(work / 'home', ports))
    facts = {'ports': ports, 'tested': {'deerflow': deerflow, 'host': host, 'unit_runtime': runtime_facts()},
             'manifests': {'deerflow': frontend_manifest, 'host': host_manifest},
             'build_id': (tree / '.next/BUILD_ID').read_text().strip()}
    (work / MARKER).write_text(json.dumps(facts))
    print('built', deerflow['sha256'][:12], host['sha256'][:12], flush=True)


def frontend_env(home, ports, **extra):
    return drill.clean_env(HOME=str(home), SKIP_ENV_VALIDATION='1', NEXT_PUBLIC_EXTENSION_REGISTRY_URL='',
                           DEER_FLOW_INTERNAL_GATEWAY_BASE_URL=f"http://127.0.0.1:{ports['gateway']}",
                           DEER_FLOW_INTERNAL_BOT_DESK_URL=f"http://127.0.0.1:{ports['desk']}", **extra)


def drift(facts, source):
    """Files that changed since the build, so a reader knows if the evidence is still current."""
    result = {}
    for name, checkout, listing in (('deerflow', source, frontend_files), ('host', ROOT, host_files)):
        before, now = facts['manifests'][name], manifest(checkout, listing)
        result[name] = sorted(path for path in before.keys() | now.keys() if before.get(path) != now.get(path))
    return result


def isolated(paths, module, *args):
    return [str(ROOT / '.venv/bin/python'), '-I', '-B', '-u', str(HERE / 'owner_browser_launch.py'), os.pathsep.join(map(str, paths)), module, *map(str, args)]


class Services:
    def __init__(self, stack, work, root, facts):
        self.stack, self.work, self.root, self.ports = stack, work, root, facts['ports']
        self.origin = f"http://localhost:{self.ports['frontend']}"
        self.gateway = f"http://127.0.0.1:{self.ports['gateway']}"
        self.state, self.home = root / 's', root / 'classic'
        self.signing = secrets.token_hex(32)
        self.secrets = {self.signing}
        self.starts, self.classic, self.enrolled = 0, None, {}
        for path in (self.home / 'gates', self.home / 'skills/public', self.home / 'skills/custom', root / 'tokens', root / 'model', root / 'tmp'):
            path.mkdir(parents=True)
        (self.home / 'config.yaml').write_text(drill.CONFIG.format(home=self.home))
        (self.home / 'extensions.json').write_text('{"mcpServers": {}, "skills": {}}')
        shutil.copy(work / 'host/drills/native_browser_model.py', root / 'model')
        if len(str(self.state / 'control.sock')) > 100:
            raise RuntimeError('the path of this checkout is too long for a Unix socket')

    def start_gateway(self):
        self.starts += 1
        backend = self.work / 'deerflow/backend'
        paths = (backend, backend / 'packages/harness', backend / 'packages/extension-api', self.root / 'model')
        self.classic = drill.spawn(self.stack, f'classic-{self.starts}', isolated(
            paths, 'uvicorn', 'app.gateway.app:app', '--workers', '1', '--host', '127.0.0.1', '--port', self.ports['gateway']), self.root,
            cwd=self.home, env=drill.clean_env(
                HOME=str(self.home), DEER_FLOW_HOME=str(self.home / 'home'), DEER_FLOW_CONFIG_PATH=str(self.home / 'config.yaml'),
                DEER_FLOW_EXTENSIONS_CONFIG_PATH=str(self.home / 'extensions.json'), AUTH_JWT_SECRET=self.signing,
                GATEWAY_CORS_ORIGINS=self.origin, NATIVE_BROWSER_GATES=str(self.home / 'gates')))
        drill.ready(self.classic, lambda: drill.answers(self.gateway + '/health/ready'))

    def stop_gateway(self):
        self.classic.send_signal(signal.SIGTERM)
        try:
            self.classic.wait(15)
        except subprocess.TimeoutExpired:
            os.killpg(self.classic.pid, signal.SIGKILL)
            self.classic.wait()

    def start(self):
        self.start_gateway()
        code = self.work / 'host'
        env = drill.clean_env(HOME=str(self.root))
        host = drill.spawn(self.stack, 'host', isolated(
            [code], 'drills.native_browser_host', '--root', self.state, '--idle', 900, '--owner-gateway', self.gateway, 'serve'), self.root, cwd=code, env=env)
        drill.ready(host, (self.state / 'control.sock').exists)
        desk = drill.spawn(self.stack, 'desk', isolated(
            [code], 'desk', '--root', self.state, '--port', self.ports['desk'], '--workspace-origin', self.origin,
            '--owner-gateway', self.gateway), self.root, cwd=code, env=env)
        drill.ready(desk, lambda: drill.httpx.get(f"http://127.0.0.1:{self.ports['desk']}/", trust_env=False).status_code == 404)
        web = drill.spawn(self.stack, 'next', drill.next_command('start', '-H', '127.0.0.1', '-p', str(self.ports['frontend'])), self.root,
                          cwd=self.work / 'deerflow/frontend', env=frontend_env(
            self.root, self.ports, DEER_FLOW_TRUSTED_ORIGINS=self.origin, BETTER_AUTH_SECRET=self.signing))
        drill.ready(web, lambda: drill.answers(f"http://127.0.0.1:{self.ports['frontend']}/login"))

    def ask_host(self, *command):
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(30)
            client.connect(str(self.state / 'control.sock'))
            client.sendall(json.dumps(command).encode() + b'\n')
            answer = json.loads(client.makefile().readline())
        if isinstance(answer, dict) and 'error' in answer:
            raise RuntimeError(answer['error'])
        return answer

    def enroll(self, who, token):
        """Store the token as OWNER.md describes: a private new file, renamed over the old one."""
        self.secrets.add(token)
        path = self.root / 'tokens' / who
        fresh = path.with_suffix('.new')
        with os.fdopen(os.open(fresh, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as file:
            file.write(token)
        fresh.rename(path)
        if who not in self.enrolled:
            done = subprocess.run(isolated([self.work / 'host'], 'host', '--root', self.state, 'enroll-owner', path),
                                  capture_output=True, text=True, timeout=60, check=True, env=drill.clean_env(HOME=str(self.root)))
            self.enrolled[who] = json.loads(done.stdout)['account']
        return {'account': self.enrolled[who]}

    def status(self):
        accounts = {account: who for who, account in self.enrolled.items()}
        return {'bots': {accounts[row['account']]: {'phase': row['phase'], 'held': row['held']} for row in self.ask_host('status')}}

    def answer(self, message):
        match message:
            case {'op': 'secrets', 'values': values}:
                self.secrets.update(values)
            case {'op': 'enroll', 'who': who, 'token': token}:
                return self.enroll(who, token)
            case {'op': 'status'}:
                return self.status()
            case {'op': 'gateway-stop'}:
                self.stop_gateway()
            case {'op': 'gateway-start'}:
                self.start_gateway()
            case _:
                raise ValueError('unknown request of the browser script')
        return {}


def browse(services, headed, keep):
    """Run the browser script. It asks for operator actions line by line, and credentials travel only over these pipes."""
    people = {who: {'email': f'{who.lower()}-{secrets.token_hex(4)}@example.com', 'secret': secrets.token_urlsafe(18)} for who in ('operator', 'A', 'B')}
    services.secrets.update(person['secret'] for person in people.values())
    job = {'origin': services.origin, 'people': people, 'headed': headed, 'units': str(services.state / 'units'),
           'frontend': str(services.work / 'deerflow/frontend'), **({'screenshot': str(services.root / 'failure.png')} if keep else {})}
    browsers = os.environ.get('PLAYWRIGHT_BROWSERS_PATH') or str(Path.home() / (
        'Library/Caches/ms-playwright' if platform.system() == 'Darwin' else '.cache/ms-playwright'))
    env = drill.clean_env(HOME=str(services.root), TMPDIR=str(services.root / 'tmp'), PLAYWRIGHT_BROWSERS_PATH=browsers)
    report = None
    with subprocess.Popen(['node', str(HERE / 'owner_browser.mjs')], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env, cwd=services.root,
                          start_new_session=True) as child:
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
                    report = message['report']
                    break
                try:
                    reply = services.answer(message)
                except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
                    reply = {'error': type(error).__name__ if isinstance(error, subprocess.SubprocessError) else f'{type(error).__name__}: {error}'}
                send(reply)
        finally:
            limit.cancel()
            if report is None and child.poll() is None:
                os.killpg(child.pid, signal.SIGTERM)
    if report is None:
        raise RuntimeError('the browser script ended without a report')
    return report, people


def stored(services, report):
    """Read what each process stored, after all of them stopped. Compare it with what each user submitted."""
    label = {report['ids'][who]: who for who in ('A', 'B') if report['ids'].get(who)}
    control = services.state / 'control.db'
    facts, problems = {'bots': {}}, []
    rows = drill.rows(services.home / 'db/deerflow.db', 'SELECT thread_id, user_id, status FROM runs')
    facts['classic_runs'] = sorted([label.get(user, 'other'), status] for _, user, status in rows)
    if sorted((thread, label.get(user)) for thread, user, _ in rows) != sorted((thread, who) for who, thread in report['threads'].items()):
        problems.append('a Classic chat belongs to another account')
    if facts['classic_runs'] != [['A', 'success'], ['B', 'success']]:
        problems.append('the Classic Runs differ from the two submitted messages')
    owners = {bot: label.get(account) for bot, account in drill.rows(control, 'SELECT bot, account FROM bots')}
    if owners != {report['bots'][who].get('bot'): who for who in ('A', 'B')}:
        problems.append('the Bots or their owners differ from what the two users created')
    for who in ('A', 'B'):
        bot = report['bots'][who].get('bot')
        if not bot:
            continue
        name = {'A': 'Alder', 'B': 'Birch'}[who]
        mail = drill.rows(control, f"SELECT text, reply, attempt FROM mail WHERE bot='{bot}' ORDER BY seq")
        facts['bots'][who] = [{'text': text, 'answered': reply == f'{name}: {text}', 'attempts': attempt} for text, reply, attempt in mail]
        if [text for text, _, _ in mail] != report['bots'][who]['sent']:
            problems.append(f'the mail of {who} is not what {who} sent')
        if not all(item['answered'] for item in facts['bots'][who]):
            problems.append(f'a message of {who} has no reply of its own')
        if any(item['attempts'] != (2 if item['text'] in ('hold-alder-live', 'hold-alder-token') else 1) for item in facts['bots'][who]):
            problems.append(f'the attempts of {who} differ from one per interruption')
        items = drill.unit_items(services.state / f'units/{bot}/db/deerflow.db')
        facts['bots'][who] = {'mail': facts['bots'][who], 'items': [dict(zip(('title', 'state', 'prompt', 'revision'), item[1:], strict=True)) for item in items]}
        if items != report['bots'][who]['items']:
            problems.append(f'the Items of {who} are not what {who} saved')
        others = [other for other in owners if other != bot]
        if any(other in (services.state / f'units/{bot}.log').read_text(errors='replace') for other in others):
            problems.append(f'the unit of {who} served another Bot')
    logs = ''.join(path.read_text(errors='replace') for path in sorted(services.root.glob('classic-*.log')))
    if any(f'/{prefix}{bot}' in logs for bot in owners for prefix in ('', 'bot-')):
        problems.append('the Classic Gateway received a Bot path')
    return facts, problems


def leaks(services):
    """Files that contain a credential of this run. Only the token files that the host reads may."""
    values = [value.encode() for value in services.secrets if value]
    tokens = services.root / 'tokens'
    found = {path for path in services.root.rglob('*')
             if path.is_file() and not path.is_symlink() and any(value in path.read_bytes() for value in values)}
    if services.enrolled and not any(path.parent == tokens for path in found):
        raise RuntimeError('the credential search missed the token files, so it proves nothing')
    return sorted(str(path.relative_to(services.root)) for path in found if path.parent != tokens)


def sanitized(evidence, services, report, people):
    """Replace every identifier by a label, then refuse to return a text that still holds a credential or a private path."""
    text = json.dumps(evidence, indent=2, ensure_ascii=False)
    known = {report['ids'].get(who): f'<account {who}>' for who in people}
    known |= {person['email']: f'<email {who}>' for who, person in people.items()}
    for who in ('A', 'B'):
        known |= {report['threads'].get(who): f'<chat {who}>', report['bots'][who].get('bot'): f'<bot {who}>', report['bots'][who].get('route'): f'<route {who}>'}
        known |= {run: f'<run {who}>' for run in report['runs'][who]}
    for value, name in known.items():
        if value:
            text = text.replace(value, name)
    text = text.replace(str(services.root), '<run>').replace(str(services.work), '<build>').replace(str(ROOT), '<checkout>')
    if any(value in text for value in services.secrets) or str(Path.home()) in text or '@example.com' in text:
        raise RuntimeError('the evidence still holds a private value; nothing was written')
    return text


def run(work, source, headed, keep):
    facts = json.loads((work / MARKER).read_text())
    if 'tested' not in facts:
        raise SystemExit('the last build did not finish; run prepare again')
    root = Path(tempfile.mkdtemp(prefix='.state-ob-', dir=ROOT))
    services = None
    try:
        with ExitStack() as stack:
            services = Services(stack, work, root, facts)
            services.start()
            report, people = browse(services, headed, keep)
        failed = [name for name, item in report['checks'].items() if not item['passed']]
        durable, problems = stored(services, report) if report.get('finished') else ({}, ['the scenario did not finish'])
        leaked = leaks(services)
        verdict = {
            'scenario_finished': bool(report.get('finished')), 'every_check_passed': not failed and bool(report['checks']),
            'no_cross_user_request_or_text': not report['violations'], 'stored_data_belongs_to_its_user': not problems,
            'no_credential_in_logs_or_state': not leaked,
        }
        shown = {key: report[key] for key in ('browser', 'error', 'workaround', 'checks', 'timings', 'violations', 'classic_text_after_switch', 'counts', 'page_errors', 'settings_dialog_reopened') if key in report}
        evidence = {'passed': all(verdict.values()), 'verdict': verdict, 'failed_checks': failed, 'tested': facts['tested'], 'build_id': facts['build_id'],
                    'changed_since_build': drift(facts, source), 'drill': {name: digest((HERE / name).read_bytes()) for name in (*OWN, *REUSED)},
                    'platform': f'{platform.system()} {platform.machine()}', **shown, 'stored': {**durable, 'problems': problems}, 'files_with_credentials': leaked}
        text = sanitized(evidence, services, report, people)
        EVIDENCE.write_text(text + '\n')
        print(json.dumps({'passed': evidence['passed'], **verdict, 'failed_checks': failed, 'stored_problems': problems,
                          'changed_since_build': evidence['changed_since_build']}, indent=2))
        return evidence['passed']
    finally:
        if keep:
            print('kept, delete it yourself:', root, file=sys.stderr)
        else:
            shutil.rmtree(root)


def main():
    os.umask(0o077)
    if not sys.flags.isolated:
        raise SystemExit('run it with python -I')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'run', 'all'))
    parser.add_argument('--source', type=Path, required=True, help='DeerFlow checkout whose working tree is tested')
    parser.add_argument('--headed', action='store_true')
    parser.add_argument('--keep', action='store_true', help='keep the run directory for diagnosis; it holds synthetic credentials')
    args = parser.parse_args()
    work, source = ROOT / '.state-owner-browser', args.source.resolve(strict=True)
    if args.action != 'run':
        prepare(work, source)
    if args.action != 'prepare':
        raise SystemExit(not run(work, source, args.headed, args.keep))


if __name__ == '__main__':
    main()
