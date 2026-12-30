"""RFC 9332 Gate 1: the native Next UI, a Classic Gateway, a Bot Host and one Chromium. See BROWSER.md."""
import argparse
import json
import os
import platform
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import httpx

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
EVIDENCE = ROOT / 'evidence'
OWN = ('native_browser_host.py', 'native_browser_model.py')
VARIANTS = ('disabled', 'enabled', 'crossed')
CROSSING = (
    ('["bot-history", url, bot.bot, bot.route]', '["bot-history", url]'),
    ('["bot-history", scope.apiUrl, scope.bot, scope.route]', '["bot-history", scope.apiUrl]'),
)
CONFIG = """config_version: 71
log_level: info
database: {{backend: sqlite, sqlite_dir: {home}/db}}
run_events: {{backend: db}}
sandbox: {{use: 'deerflow.sandbox.local:LocalSandboxProvider'}}
skills: {{path: {home}/skills, container_path: /mnt/skills}}
models:
  - name: fixture
    model: fixture
    use: native_browser_model:ClassicModel
title: {{enabled: false}}
suggestions: {{enabled: false}}
memory: {{enabled: false, injection_enabled: false}}
summarization: {{enabled: false}}
"""


def git(checkout, *args):
    return subprocess.run(['git', '-C', str(checkout), *args], check=True, capture_output=True, text=True).stdout.strip()


def free_ports(count):
    held = [socket.socket() for _ in range(count)]
    try:
        for sock in held:
            sock.bind(('127.0.0.1', 0))
        return [sock.getsockname()[1] for sock in held]
    finally:
        for sock in held:
            sock.close()


def snapshot(checkout, revision, target, *paths):
    target.mkdir(parents=True)
    archive = target / 'source.tar'
    git(checkout, 'archive', revision, '-o', str(archive), *paths)
    subprocess.run(['tar', '-xf', archive, '-C', target], check=True)
    archive.unlink()


def clean_env(**extra):
    kept = {name: os.environ[name] for name in ('PATH', 'TMPDIR', 'LANG') if name in os.environ}
    return {**kept, 'NEXT_TELEMETRY_DISABLED': '1', 'PYTHONDONTWRITEBYTECODE': '1', **extra}


def next_command(*args):
    return ['node', 'node_modules/next/dist/bin/next', *args]


def build(work, variant, ports):
    """Both addresses are compiled into the frontend, so each variant has its own tree and ports."""
    tree = work / variant / 'frontend'
    env = clean_env(HOME=str(work), SKIP_ENV_VALIDATION='1', NEXT_PUBLIC_EXTENSION_REGISTRY_URL='',
                    DEER_FLOW_AUTH_DISABLED='1', DEER_FLOW_INTERNAL_GATEWAY_BASE_URL=f"http://127.0.0.1:{ports['gateway']}")
    if variant != 'disabled':
        env['NEXT_PUBLIC_BOT_DESK_PORT'] = str(ports['desk'])
    if variant == 'crossed':
        chat = tree / 'src/components/workspace/bots/bot-chat.tsx'
        text = chat.read_text()
        for old, new in CROSSING:
            if text.count(old) != 1:
                raise RuntimeError('the scoped cache key moved: ' + old)
            text = text.replace(old, new)
        chat.write_text(text)
    started = time.monotonic()
    with (work / f'build-{variant}.log').open('w') as log:
        subprocess.run(next_command('build'), cwd=tree, env=env, stdout=log, stderr=log, check=True)
    print('built', variant, round(time.monotonic() - started), 's', flush=True)


def prepare(work, source, revision):
    """Snapshot both repositories and build the frontend once per variant. The checkouts are only read."""
    work.mkdir(parents=True)
    ports = free_ports(3 * len(VARIANTS))
    facts = {'ports': {variant: dict(zip(('gateway', 'frontend', 'desk'), ports[index * 3:], strict=False))
                       for index, variant in enumerate(VARIANTS)},
             'frontend_revision': git(source, 'rev-parse', revision), 'host_revision': git(ROOT, 'rev-parse', 'HEAD'),
             'unit_revision': (ROOT / '.runtime/revision').read_text().strip()}
    snapshot(source, revision, work / 'deerflow', 'frontend', 'backend', 'examples', 'contracts')
    snapshot(ROOT, 'HEAD', work / 'host')
    (work / 'host/.runtime').symlink_to(ROOT / '.runtime')
    tree = work / 'deerflow/frontend'
    if (tree / 'pnpm-lock.yaml').read_bytes() != (source / 'frontend/pnpm-lock.yaml').read_bytes():
        raise RuntimeError('the installed frontend packages belong to another lock file')
    copy = ['cp', '-cR'] if platform.system() == 'Darwin' else ['cp', '-R', '--reflink=auto']
    subprocess.run([*copy, source / 'frontend/node_modules', tree / 'node_modules'], check=True)
    for variant in VARIANTS:
        (work / variant).mkdir()
        for name in ('frontend', 'examples', 'contracts'):
            subprocess.run([*copy, work / 'deerflow' / name, work / variant / name], check=True)
    for variant in VARIANTS:
        build(work, variant, facts['ports'][variant])
    (work / 'facts.json').write_text(json.dumps(facts, indent=2))


def spawn(stack, name, command, root, **options):
    log = stack.enter_context((root / f'{name}.log').open('w'))
    child = subprocess.Popen(command, stdout=log, stderr=log, start_new_session=True, **options)

    def stop():
        if child.poll() is None:
            child.send_signal(signal.SIGTERM)
        try:
            child.wait(timeout=90)
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()

    stack.callback(stop)
    return child


def ready(child, read, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if child.poll() is not None:
            raise RuntimeError(f'process ended with {child.returncode}')
        try:
            if read():
                return
        except (httpx.TransportError, OSError):
            pass
        time.sleep(.1)
    raise TimeoutError('service not ready')


def answers(url):
    return httpx.get(url, trust_env=False, timeout=5).is_success


def rows(path, query):
    with sqlite3.connect(f'file:{path}?mode=ro', uri=True) as database:
        return [list(row) for row in database.execute(query)]


def unit_items(path):
    """The Items in the database of one unit. A unit that never got a change has no table."""
    if not rows(path, "SELECT 1 FROM sqlite_master WHERE type='table' AND name='bot_unit_items'"):
        return []
    return rows(path, 'SELECT id, title, state, prompt, revision FROM bot_unit_items ORDER BY created_at, id')


def access(path, marker):
    return [line for line in path.read_text(errors='replace').splitlines() if marker in line and 'HTTP/1.1"' in line]


def server_side(root, result):
    """Read what each process stored and served, after all of them stopped."""
    runs = 'SELECT thread_id, run_id, status FROM runs'
    classic = rows(root / 'classic/db/deerflow.db', runs)
    probe = result.get('negative_control', {}).get('classic_probe')
    served = access(root / 'classic.log', 'bot-')
    report = {'classic_runs': classic, 'classic_log_mentions_bot': sum(probe is None or probe not in line for line in served),
              'classic_log_control_probe': sum(probe is not None and probe in line for line in served), 'bots': {}}
    for name, bot in result.get('bots', {}).items():
        unit = root / 'state/units' / bot['bot']
        mail = rows(root / 'state/control.db', f"SELECT seq, text, run_id, reply FROM mail WHERE bot='{bot['bot']}' ORDER BY seq")
        others = [other['bot'] for other in result['bots'].values() if other is not bot]
        log = unit.with_suffix('.log').read_text(errors='replace')
        report['bots'][name] = {'mail': mail, 'runs': rows(unit / 'db/deerflow.db', runs),
                                'items': unit_items(unit / 'db/deerflow.db'),
                                'log_mentions_other_bot': sum(other in log for other in others)}
    return report


def check_server(report, result, variant):
    """Compare durable state with what the browser submitted. Returns the differences."""
    problems = []
    bots = result.get('bots', {})
    expected = result['classic']['threads']
    threads = {thread for thread, _, _ in report['classic_runs']}
    if threads != set(expected):
        problems.append({'rule': 'classic-threads', 'found': sorted(threads), 'expected': expected})
    if len(report['classic_runs']) != result['classic']['runs']:
        problems.append({'rule': 'classic-run-count', 'found': len(report['classic_runs']), 'expected': result['classic']['runs']})
    if any(status != 'success' for _, _, status in report['classic_runs']):
        problems.append({'rule': 'classic-run-status', 'found': report['classic_runs']})
    if report['classic_log_mentions_bot']:
        problems.append({'rule': 'classic-served-bot-path', 'found': report['classic_log_mentions_bot']})
    counts = result['counts']
    if counts['in_network_but_not_observed']:
        problems.append({'rule': 'observer-missed-requests', 'missed': counts['in_network_but_not_observed']})
    if counts['observed_but_not_in_network']:
        problems.append({'rule': 'network-missed-requests', 'missed': counts['observed_but_not_in_network']})
    phases = result['phases']
    if bots:
        streams = result['counts']['bot_host_paths'].get('POST /stream', 0)
        held = [held for moment in ('held_before_switching', 'held_after_switching') for held in phases[moment].values()]
        if len(bots) != 2 or streams < 4 or not phases['same_query_client'] or not all(held):
            problems.append({'rule': 'scenario-not-exercised', 'streams': streams, 'phases': phases})
    if variant == 'enabled' and not (bots and phases.get('items', {}).get('finished') and all(bot.get('items') for bot in bots.values())):
        problems.append({'rule': 'items-not-exercised', 'phases': phases.get('items')})
    for name, bot in bots.items():
        found = report['bots'][name]
        if found['items'] != bot.get('items', []):
            problems.append({'rule': 'bot-items', 'bot': name, 'found': found['items'], 'expected': bot.get('items', [])})
        if [text for _, text, _, _ in found['mail']] != bot['sent']:
            problems.append({'rule': 'bot-mail', 'bot': name, 'found': found['mail'], 'expected': bot['sent']})
        if [reply for _, _, _, reply in found['mail']] != [f'{name}: {text}' for text in bot['sent']]:
            problems.append({'rule': 'bot-reply', 'bot': name, 'found': found['mail']})
        wanted = sorted(['bot-' + bot['bot'], run, 'success'] for _, _, run, _ in found['mail'])
        if sorted(found['runs']) != wanted:
            problems.append({'rule': 'bot-runs', 'bot': name, 'found': found['runs'], 'expected': wanted})
        if found['log_mentions_other_bot']:
            problems.append({'rule': 'bot-served-other-bot', 'bot': name})
    return problems


def run(work, variant, rounds, headed):
    facts = json.loads((work / 'facts.json').read_text())
    ports = facts['ports'][variant]
    tree = work / variant / 'frontend'
    backend = work / 'deerflow/backend'
    python = str(ROOT / '.venv/bin/python')
    root = Path(tempfile.mkdtemp(prefix=f'nb-{variant}-', dir='/tmp')).resolve()
    home = root / 'classic'
    for path in (home / 'gates', home / 'skills/public', home / 'skills/custom'):
        path.mkdir(parents=True)
    (home / 'config.yaml').write_text(CONFIG.format(home=home))
    (home / 'extensions.json').write_text('{"mcpServers": {}, "skills": {}}')
    origin = f"http://localhost:{ports['frontend']}"
    gateway = f"http://127.0.0.1:{ports['gateway']}"
    print(variant, root, flush=True)
    with ExitStack() as stack:
        modules = os.pathsep.join(map(str, (backend, backend / 'packages/harness', backend / 'packages/extension-api', root / 'model')))
        (root / 'model').mkdir()
        shutil.copy(HERE / 'native_browser_model.py', root / 'model')
        classic = spawn(stack, 'classic', [python, '-P', '-m', 'uvicorn', 'app.gateway.app:app', '--workers', '1', '--host', '127.0.0.1',
                                           '--port', str(ports['gateway'])], root, cwd=home, env=clean_env(
            HOME=str(home), PYTHONPATH=modules, DEER_FLOW_HOME=str(home / 'home'), DEER_FLOW_CONFIG_PATH=str(home / 'config.yaml'),
            DEER_FLOW_EXTENSIONS_CONFIG_PATH=str(home / 'extensions.json'), DEER_FLOW_AUTH_DISABLED='1',
            AUTH_JWT_SECRET=secrets.token_hex(32), GATEWAY_CORS_ORIGINS=origin, NATIVE_BROWSER_GATES=str(home / 'gates')))
        ready(classic, lambda: answers(gateway + '/health/ready'))
        job = {'variant': variant, 'origin': origin, 'rounds': rounds, 'headed': headed, 'gates': str(home / 'gates'),
               'frontend': str(tree), 'output': str(root / 'browser.json')}
        if variant != 'disabled':
            state = root / 'state'
            host = spawn(stack, 'host', [python, '-u', '-m', 'drills.native_browser_host', '--root', str(state), '--idle', '600', 'serve'], root,
                         cwd=work / 'host', env=clean_env(HOME=str(root)))
            ready(host, (state / 'control.sock').exists)
            desk = spawn(stack, 'desk', [python, '-u', 'desk.py', '--root', str(state), '--port', str(ports['desk']),
                                         '--workspace-origin', origin], root, cwd=work / 'host', env=clean_env(HOME=str(root)))
            job.update(desk=f"http://127.0.0.1:{ports['desk']}", units=str(state / 'units'), control=str(state / 'control.sock'))
            ready(desk, lambda: answers(job['desk'] + '/'))
        web = spawn(stack, 'next', next_command('start', '-H', '127.0.0.1', '-p', str(ports['frontend'])), root, cwd=tree, env=clean_env(
            HOME=str(root), SKIP_ENV_VALIDATION='1', DEER_FLOW_AUTH_DISABLED='1', DEER_FLOW_TRUSTED_ORIGINS=origin,
            BETTER_AUTH_SECRET=secrets.token_hex(32), DEER_FLOW_INTERNAL_GATEWAY_BASE_URL=gateway))
        ready(web, lambda: answers(f"http://127.0.0.1:{ports['frontend']}/workspace/chats/new"))
        browser = subprocess.run(['node', HERE / 'native_browser.mjs'], input=json.dumps(job), text=True, timeout=480, check=False,
                                 env={**clean_env(), 'HOME': os.environ['HOME']})
    output = root / 'browser.json'
    if not output.exists():
        raise SystemExit(f'the browser ended with {browser.returncode} and no report; see {root}')
    result = json.loads(output.read_text())
    report = {'variant': variant, **facts, 'browser_exit': browser.returncode, **result}
    if not result.get('error'):
        report['server'] = server_side(root, result)
        report['server_problems'] = check_server(report['server'], result, variant)
    if variant != 'disabled':
        report['host_files'] = {'committed_revision': facts['host_revision'], 'own': list(OWN)}
    return report


def passed(report):
    return not report['browser_exit'] and not report.get('error') and not report['violations'] and not report['server_problems']


def items_passed(report):
    """The Items steps and the Bot switching alone. Late Classic calls for its own Thread fail `enabled`, not this. See BROWSER.md."""
    if report['browser_exit'] or report.get('error'):
        return False
    violations = [item for item in report['violations'] if item['rule'] != 'classic-thread-call-from-bot-view']
    return bool(report['phases'].get('items', {}).get('finished')) and not violations and not report['server_problems']


def crossing_detected(report):
    """The changed build must fail for its own reason: a Bot history cached under a key that both Bots share."""
    rules = {item['rule'] for item in report.get('violations', [])}
    return 'cache-key-shared' in rules or 'cache-foreign-data' in rules


def compare(reports):
    """Classic must behave the same with the Bots entry off and on."""
    first, second = ({**reports[name]['classic']['contract'],
                      'finished_while_away': [[item['crossings'], item['reply_shown'], item.get('shown_after_reload')]
                                              for item in reports[name]['phases']['return_without_bots']]} for name in ('disabled', 'enabled'))
    return [{'step': step, 'disabled': first.get(step), 'enabled': second.get(step)}
            for step in sorted(first.keys() | second.keys()) if first.get(step) != second.get(step)]


def bot_only_stalls(report):
    """Visits after which Classic came back complete from the Chats page, but not from a Bot."""
    plain = {item['crossings']: item['reply_shown'] for item in report['phases'].get('return_without_bots', [])}
    return [item for item in report['phases'].get('return_via_bot', []) if plain.get(item['crossings']) and not item['reply_shown']]


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'run'))
    parser.add_argument('--work', type=Path, default=Path('/tmp/native-browser'))
    parser.add_argument('--source', type=Path, default=os.environ.get('DEERFLOW_SRC'))
    parser.add_argument('--revision', default='903680a1e')
    parser.add_argument('--rounds', type=int, default=6)
    parser.add_argument('--headed', action='store_true')
    parser.add_argument('--only', choices=VARIANTS)
    args = parser.parse_args()
    if args.action == 'prepare':
        if not args.source:
            parser.error('prepare needs --source or DEERFLOW_SRC')
        return prepare(args.work.resolve(), args.source.resolve(), args.revision)
    work = args.work.resolve()
    for name in OWN:
        shutil.copy(HERE / name, work / 'host/drills')
    chosen = [args.only] if args.only else VARIANTS
    with ThreadPoolExecutor() as pool:
        reports = dict(zip(chosen, pool.map(lambda variant: run(work, variant, args.rounds, args.headed), chosen), strict=True))
    verdict = {name: passed(report) for name, report in reports.items() if name != 'crossed'}
    if 'enabled' in reports:
        verdict['items_and_bot_switching'] = items_passed(reports['enabled'])
    if 'crossed' in reports:
        verdict['crossed_build_is_caught'] = crossing_detected(reports['crossed'])
    if {'disabled', 'enabled'} <= reports.keys():
        difference = compare(reports)
        verdict['classic_same_when_disabled_and_enabled'] = verdict['disabled'] and verdict['enabled'] and not difference
        reports['classic_difference'] = difference
        verdict['classic_returns_from_bots_as_from_chats'] = verdict['enabled'] and not bot_only_stalls(reports['enabled'])
    EVIDENCE.mkdir(exist_ok=True)
    name = f'native_browser_{args.only}.json' if args.only else 'native_browser.json'
    (EVIDENCE / name).write_text(json.dumps({'verdict': verdict, **reports}, indent=2) + '\n')
    print(json.dumps(verdict, indent=2))
    raise SystemExit(not all(verdict.values()))


if __name__ == '__main__':
    main()
