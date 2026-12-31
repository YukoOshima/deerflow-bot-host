"""RFC 9332 Gate 1 for the extension: classic chats with the plugin off and on, and rapid switching. See README.md.

Both variants use the one build of `drill.py prepare`. Only the plugin list in the Gateway's config.yaml differs.
"""
import argparse
import json
import math
import os
import platform
import re
import secrets
import shutil
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import drill
from drill import native, owned

DRILL = ('extension_drill/gate1.py', 'extension_drill/gate1.mjs', 'extension_drill/gate1_audit.mjs', 'extension_drill/gate1_observe.mjs', 'extension_drill/drill.py', 'extension_drill/browser.mjs',
         'drills/native_browser.py', 'drills/native_browser_audit.mjs', 'drills/native_browser_observe.mjs', 'drills/owner_browser.py')
ROUNDS = 6
VISITS = [1, 3, 3, 3, 3, 3, 'rapid']
# The outcome of each classic step in both variants. Other fields are only compared.
STEPS = {
    'create': {'status': 200}, 'stream': {'status': 200, 'partial': True, 'pointer': True}, 'inputs': {'status': 200, 'target': True, 'followed': 200},
    'resume_stream': {'status': 200}, 'runs_after_inputs': 3, 'wait': {'status': 200, 'reply': True},
    'command_resume': {'without_pause': 409, 'pause': 200, 'reply_before': False, 'status': 200, 'reply': True}, 'run_statuses': ['success'] * 6,
}
WAITED = 10000  # gate1.mjs reloads after this many milliseconds
SLOWER_BY = 500  # milliseconds; replies in time came after 60 to 220
ADDED = {f'GET /api/plugins/bots/assets/<hash>/{file}': 1 for file in json.loads((drill.PACKAGE / 'ui_manifest.json').read_text())['files']} | {'GET /workspace/extensions/bots/home': 2}
PLUGIN_VIEW = 'page of the plugin'
# One mistake for each copy of the page, and the rule that must report it: (file, old text, new text). DeerFlow's requestBackend
# refuses to work for a page that was left, so the first copy also asks with its own fetch.
BROKEN = {
    'keeps asking after it was left': ('desk-call-from-classic-view', (
        ('api.mjs', "    signal.throwIfAborted();\n    let response;", '    let response;'),
        ('api.mjs', "await context.requestBackend(ROUTE + operation, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body), signal});",
         """await fetch(ROUTE + operation, {method: 'POST', body: JSON.stringify(body), headers: {'Content-Type': 'application/json',
        'X-CSRF-Token': decodeURIComponent(document.cookie.match(/csrf_token=([^;]+)/)[1])}});"""),
        ('page.mjs', '      if (context.signal.aborted) return null;\n', ''),
        ('page.mjs', 'if (mine === asked && !disposed && !context.signal.aborted) listTimer', 'if (mine === asked) listTimer'),
        ('page.mjs', '      clearTimeout(listTimer);\n      forget();', '      forget();'))),
    'a chat asks with the Bot opened first': ('bot-call-from-other-view', (
        ('chat.mjs', 'const identity = {bot: bot.bot, route: bot.route};', 'const identity = openChat.first ??= {bot: bot.bot, route: bot.route};'),)),
}


def damaged(read, changes):
    """The files with these changes. `read` gives the text of one file."""
    files = {}
    for name, old, new in changes:
        text = files.get(name) or read(name)
        if text.count(old) != 1:
            raise RuntimeError(f'{name} moved: {old}')
        files[name] = text.replace(old, new)
    return files


class Services(drill.Services):
    def __init__(self, stack, root, source, variant):
        super().__init__(stack, root, source, 'next')
        self.configure('enabled' if variant == 'enabled' else 'removed')

    def answer(self, message):
        match message:
            case {'op': 'bot', 'name': name, 'route': route}:
                bot = f'bot-{name.lower()}-{secrets.token_hex(4)}'
                self.ask_host('register-for', self.enrolled['A'], bot, route, name, '')
                return {'bot': bot, 'route': route}
            case {'op': 'page', 'broken': name}:
                served = self.root / 'model/deerflow_extension_bots/static'
                shutil.copytree(drill.PACKAGE / 'static', served, dirs_exist_ok=True)  # without the mistake of the copy before
                for file, text in damaged(lambda file: (served / file).read_text(), BROKEN[name][1]).items():
                    (served / file).write_text(text)
                self.stop_gateway()
                self.start_gateway()
                return {}
        return super().answer(message)


def in_rounds(order, names):
    return len(order) >= ROUNDS * len(names) and order == list(names) * (len(order) // len(names))


def matches(found, wanted):
    return found == wanted if not isinstance(wanted, dict) else isinstance(found, dict) and all(name in found and found[name] == value for name, value in wanted.items())


def absent(report, variant):
    """What the scenario had to do and did not. A run that did not happen must not pass."""
    phases, counts = report['phases'], report['counts']
    contract, order, presses = report['classic']['contract'], counts.get('switch_order', {}), counts.get('presses', {})

    def visited(phase):
        visits = phases.get(phase, [])
        return {f'{phase}: one visit, five times three, and one after rapid switching': [item['crossings'] for item in visits] == VISITS,
                f'{phase}: each reply was shown': bool(visits) and all(item['reply_shown'] is True for item in visits)}

    facts = {
        'the classic steps had their known outcome': all(matches(contract.get(step), wanted) for step, wanted in STEPS.items()),
        **visited('return_without_bots'),
        'six whole rounds of the control': in_rounds(order.get('plain', []), ('chats', 'tasks', 'classic')),
        'Back and Forward in the control': presses.get('plain, back and forward') == 14,
        'three loads of a classic chat were measured': len(report.get('page_cost', [])) == 3 and all(item['asked'] for item in report['page_cost']),
    }
    if variant == 'enabled':
        joined = phases.get('joined_while_switching', {})
        facts |= {
            **visited('return_via_bot'),
            'the three Runs were held through the switching': all(phases.get(moment) == {'classic': True, 'bots': True} for moment in ('held_before_switching', 'held_after_switching')),
            'one document': phases.get('same_document') is True,
            'one query client': phases.get('same_query_client') is True,
            'six whole rapid rounds': in_rounds(order.get('rapid', []), ('Alder', 'Birch', 'classic')),
            'Back and Forward between Classic and Bots': presses.get('rapid, back and forward') == 14,
            'each Bot was joined at least twice while switching': all(joined.get(name, 0) >= 2 for name in ('Alder', 'Birch')),
            'calls were seen in each view of the page': all(counts['bot_calls_by_view'].get(view) for view in ('bots', 'Alder', 'Birch')),
            'the text of each view was read': all(counts['screens'].get(view) for view in ('bots', 'Alder', 'Birch', 'classic')),
            'the text of each place was read': all(counts.get('places', {}).get(place) for place in ('main', 'outside', 'title')),
            'storage and cookies were read': all(counts.get('storage_values_found', {}).get(store) for store in ('local', 'session', 'cookie')),
            'writes to the client cache were seen': counts['cache_writes'] > 0,
            'a stream ends when its chat is left': phases.get('open_streams') == {'in_the_chat_of_a_bot': 1, 'in_classic': 0},
            'each reply of a Bot is shown once in the document of the switching': phases.get('first_shown') == {'Alder': 1, 'Birch': 1},
            'each reply is shown once in its view': phases.get('replies') == {'Alder': 1, 'Birch': 1, 'classic': 1},
            'each reply is stored once': phases.get('stored') == {'Alder': 1, 'Birch': 1, 'classic': 1},
        }
    return [name for name, happened in facts.items() if not happened]


def left_over(report):
    """Traces of the page in the variant without the plugin."""
    facts = report['phases'].get('without_plugin')
    return [] if facts == {'entries': 0, 'route': 404, 'unavailable_page': True} and not report['counts']['bot_calls'] else [facts]


def undetected(report):
    """Faults and broken pages that the audit did not report."""
    control = report.get('negative_control', {})
    found = [f"no fault for {rule}" for rule in control.get('missed', ['any rule'])] + [item['rule'] for item in control.get('faults', []) if not item['caught']]
    pages = report.get('broken_pages', {})
    return found + [name for name, (rule, _) in BROKEN.items() if not pages.get(name, {}).get('served') or not pages[name]['violations'].get(rule)]


WAYS = {'without the plugin': ('disabled', 'return_without_bots'), 'with the plugin': ('enabled', 'return_without_bots'), 'with the plugin, after a Bot': ('enabled', 'return_via_bot')}


def late_replies(runs):
    """How often a finished classic reply was missing for 10 seconds, by the number of visits before: [late, all]."""
    found = {way: {} for way in WAYS}
    for run in runs:
        for way, (variant, phase) in WAYS.items():
            for item in run[variant]['phases'].get(phase, []):
                count = found[way].setdefault(str(item['crossings']), [0, 0])
                count[0] += item['needed_a_reload']
                count[1] += 1
    return found


def chance(late, total, base_late, base_total):
    """Fisher's exact test, one side: how probable at least this many late replies are, if the plugin changes nothing."""
    every, all_late = total + base_total, late + base_late
    return sum(math.comb(total, count) * math.comb(base_total, all_late - count) for count in range(late, min(total, all_late) + 1)
               if all_late - count <= base_total) / math.comb(every, all_late)


def later_with_the_plugin(found):
    base = found['without the plugin']
    return [f'{way}, {step}' for way in list(WAYS)[1:] for step, (late, total) in found[way].items() if step in base and chance(late, total, *base[step]) < .05]


def not_decided(found):
    """Steps with too few visits: even if every reply were late with the plugin, `chance` could not show it."""
    base = found['without the plugin']
    return [f'{way}, {step}' for way in list(WAYS)[1:] for step, (_, total) in found[way].items() if step not in base or chance(total, total, *base[step]) >= .05]


def return_times(reports):
    """The median wait in milliseconds of the six visits before the rapid switching. A late reply counts as the full wait."""
    times = {way: [item['milliseconds'] for item in reports[variant]['phases'].get(phase, []) if item['crossings'] != 'rapid'] for way, (variant, phase) in WAYS.items()}
    return {way: median(waits) if waits else None for way, waits in times.items()}


def slower_returns(reports):
    times = return_times(reports)
    base = times['without the plugin']
    if base is None or base + SLOWER_BY >= WAITED:
        return ['the replies without the plugin came too late for a comparison']
    return [way for way, value in times.items() if value is None or value > base + SLOWER_BY]


def errors_only_with_plugin(reports):
    """Uncaught errors in the page before the injected faults."""
    seen = {name: {re.sub(r'[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}', '<id>', item['message']) for item in reports[name]['page_errors'] if item['step'] != 'after'} for name in reports}
    return sorted(seen['enabled'] - seen['disabled'])


def late_calls(report):
    calls = report['counts']['late_classic_calls']
    behind = sum(count for name, count in calls.items() if name.startswith(PLUGIN_VIEW))
    return {'on_the_page_of_the_plugin': behind, 'on_pages_of_deerflow': sum(calls.values()) - behind}


def request_difference(reports):
    """Requests of three loads of one classic chat, by path. Counts that differ between loads of one variant are timing."""
    loads = {name: [item['asked'] for item in reports[name]['page_cost']] for name in reports}
    paths = {name: {path for asked in loads[name] for path in asked} for name in loads}
    per_load = {name: [sum(asked.values()) for asked in loads[name]] for name in loads}
    return {'requests_per_load': per_load, 'only_without_plugin': sorted(paths['disabled'] - paths['enabled']),
            'only_with_plugin': {path: [asked.get(path, 0) for asked in loads['enabled']] for path in sorted(paths['enabled'] - paths['disabled'])},
            'other_counts': {path: {name: [asked.get(path, 0) for asked in loads[name]] for name in loads} for path in sorted(paths['disabled'] & paths['enabled'])
                             if {asked.get(path, 0) for asked in loads['disabled']} != {asked.get(path, 0) for asked in loads['enabled']}},
            'plugin_files': {name: {'first': reports[name]['first_plugin_loads'], 'later': reports[name]['page_cost'][-1]['plugin']} for name in reports}}


def unknown_requests(difference):
    """Requests of a classic page that only the plugin adds: each of its modules once, and at most two for the link in the sidebar."""
    return [path for path, counts in difference['only_with_plugin'].items() if max(counts) > ADDED.get(path, 0)]


def verdict_of(reports):
    clean = {name: bool(report['finished']) and not report['violations'] and not report['server_problems'] and not report['files_with_credentials']
             for name, report in reports.items()}
    both = all(report['finished'] for report in reports.values())
    enabled = reports['enabled']
    difference = request_difference(reports) if both else {}
    return {
        'without_the_plugin': clean['disabled'] and not left_over(reports['disabled']),
        'with_the_plugin': clean['enabled'],
        'scenario_happened': both and not any(absent(report, name) for name, report in reports.items()),
        'classic_is_the_same': both and not native.compare(reports),
        'classic_requests_are_the_same': both and not difference['only_without_plugin'] and not difference['other_counts'],
        'only_the_plugin_adds_requests': both and not unknown_requests(difference),
        'classic_replies_come_as_fast': both and not slower_returns(reports),
        'no_page_error_only_with_the_plugin': both and not errors_only_with_plugin(reports),
        'every_fault_and_broken_page_is_reported': not undetected(enabled),
    }


def run(source, variant, options):
    root = Path(tempfile.mkdtemp(prefix='.state-bg-', dir=drill.ROOT))
    people = {'A': drill.person('A')}
    try:
        with ExitStack() as stack:
            services = Services(stack, root, source, variant)
            services.secrets.update((people['A']['secret'], people['A']['next']))
            services.start_gateway()
            if variant == 'enabled':
                services.start_host()
                services.start_desk()
            services.start_next()
            report = drill.browse(services, 'gate1.mjs', {'variant': variant, 'origin': services.origin, 'people': people, 'rounds': options.rounds, 'broken': list(BROKEN), 'nameAborts': options.name_aborts,
                                                          'gates': str(services.home / 'gates'), 'headed': options.headed, **({'screenshots': str(root)} if options.keep else {})})
        del report['checks']  # of the other browser scripts
        report['files_with_credentials'] = owned.leaks(services)
        report['server_problems'] = ['the scenario did not finish']
        if report['finished']:
            # The names that native_browser.py reads.
            (root / 'state').symlink_to(services.state)
            (root / 'classic.log').write_text(''.join(path.read_text(errors='replace') for path in sorted(root.glob('classic-*.log'))))
            stored = native.server_side(root, report)
            report['server_problems'] = native.check_server(stored, report, 'extension')
            report['server'] = {'classic_runs': len(stored['classic_runs']), 'bots': {name: {'messages': len(bot['mail']), 'runs': len(bot['runs'])} for name, bot in stored['bots'].items()}}
        bots = report['bots']
        known = {'ids': report['ids'], 'threads': {'A': next(iter(report['classic']['threads']), None)},
                 'bots': {'A': bots.get('Alder', {}), 'B': bots.get('Birch', {})}, 'runs': {'A': bots.get('Alder', {}).get('runs', []), 'B': bots.get('Birch', {}).get('runs', [])}}
        return json.loads(owned.sanitized(report, services, known, people))
    finally:
        if options.keep:
            print('kept, delete it yourself:', root, file=sys.stderr)
        else:
            shutil.rmtree(root)


def one(source, options):
    reports = {variant: run(source, variant, options) for variant in ('disabled', 'enabled')}
    verdict = verdict_of(reports)
    complete = all(report['finished'] for report in reports.values())
    result = {'passed': all(verdict.values()), 'verdict': verdict, 'absent': {name: absent(report, name) for name, report in reports.items()}, 'undetected': undetected(reports['enabled']),
              'classic_difference': native.compare(reports) if complete else None, 'classic_page_requests': request_difference(reports) if complete else None,
              'classic_return_times': return_times(reports), 'slower_with_the_plugin': slower_returns(reports), 'errors_only_with_the_plugin': errors_only_with_plugin(reports),
              'late_classic_replies': late_replies([reports]),
              'exempt_classic_reads_from_a_bot_view': {name: sum(report['counts']['exempt_classic_reads'].values()) for name, report in reports.items()},
              'frame_reads_from_a_bot_view': {name: report['counts']['frame_reads'] for name, report in reports.items()},
              'late_classic_calls': {name: late_calls(report) for name, report in reports.items()}, **reports}
    for report in reports.values():
        report.pop('page_cost', None)
        report.pop('first_plugin_loads', None)
    print(json.dumps({key: result[key] for key in ('passed', 'verdict', 'absent', 'undetected', 'classic_difference', 'classic_return_times', 'slower_with_the_plugin', 'errors_only_with_the_plugin',
                                               'exempt_classic_reads_from_a_bot_view', 'frame_reads_from_a_bot_view', 'late_classic_replies', 'late_classic_calls')} | {
        name: {key: report[key] for key in ('error', 'server_problems') if report.get(key)} | {'violations': report['violations'][:5]} for name, report in reports.items()}, indent=2), flush=True)
    return result


def main():
    os.umask(0o077)
    if not sys.flags.isolated:
        raise SystemExit('run it with python -I')
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--source', type=Path, required=True, help='unmodified DeerFlow checkout, the one of `drill.py prepare`')
    parser.add_argument('--repeat', type=int, default=1, help='runs in a row; every result is written, also a failed one')
    parser.add_argument('--rounds', type=int, default=ROUNDS)
    parser.add_argument('--headed', action='store_true')
    parser.add_argument('--keep', action='store_true', help='keep the run directories for diagnosis; they hold synthetic credentials')
    parser.add_argument('--name-aborts', action='store_true', help='diagnosis: let the page name aborted requests so that the LangGraph SDK does not repeat them')
    options = parser.parse_args()
    source = options.source.resolve(strict=True)
    built = json.loads((drill.WORK / owned.MARKER).read_text())
    if 'tested' not in built:
        raise SystemExit('the last build did not finish; run drill.py prepare again')
    runs = [one(source, options) for _ in range(options.repeat)]
    current = not built['tested']['deerflow']['uncommitted'] and not native.git(source, 'status', '--porcelain')
    late = late_replies(runs)
    later = later_with_the_plugin(late)
    evidence = {'passed': current and not later and all(item['passed'] for item in runs), 'diagnosis_with_named_aborts': options.name_aborts,
                'late_classic_replies': late, 'classic_replies_are_later_with_the_plugin': later, 'lateness_not_decided': not_decided(late), 'passed_runs': [item['passed'] for item in runs], 'tested': built['tested'], 'build_id': built['build_id'],
                'changed_since_build': owned.drift(built, source), 'deerflow_checkout_is_unmodified': current,
                'package': {str(path.relative_to(drill.PACKAGE.parent)): owned.digest(path.read_bytes()) for path in sorted(drill.PACKAGE.rglob('*')) if path.is_file() and '__pycache__' not in path.parts},
                'drill': {name: owned.digest((drill.ROOT / name).read_bytes()) for name in DRILL}, 'platform': f'{platform.system()} {platform.machine()}', 'runs': runs}
    (HERE / 'evidence' / ('gate1_named_aborts.json' if options.name_aborts else 'gate1.json')).write_text(json.dumps(evidence, indent=2, ensure_ascii=False) + '\n')
    print('passed:', evidence['passed'], evidence['passed_runs'], json.dumps(late), later)
    raise SystemExit(not evidence['passed'])


if __name__ == '__main__':
    main()
