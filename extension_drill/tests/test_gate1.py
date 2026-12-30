"""The verdict of the Gate 1 drill must fail when the scenario did not happen or a fault was not found."""
import copy
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gate1

ONCE = {'Alder': 1, 'Birch': 1, 'classic': 1}
HASH = 'a' * 64
VISITS = [{'crossings': crossings, 'reply_shown': True, 'milliseconds': 200, 'needed_a_reload': False} for crossings in gate1.VISITS]
ASKED = {'GET /api/v1/auth/me': 1, 'GET /workspace/chats/<id>': 2}
WITH_PLUGIN = ASKED | {'GET /api/plugins/bots/assets/<hash>/static/page.mjs': 1, 'GET /workspace/extensions/bots/home': 2}


def loads(asked):
    return [{'asked': dict(asked), 'plugin': []} for _ in range(3)]


PLAIN = {
    'finished': True, 'violations': [], 'server_problems': [], 'files_with_credentials': [], 'page_errors': [], 'page_cost': loads(ASKED), 'first_plugin_loads': [],
    'classic': {'contract': copy.deepcopy(gate1.STEPS)},
    'phases': {'return_without_bots': copy.deepcopy(VISITS), 'without_plugin': {'entries': 0, 'route': 404, 'unavailable_page': True}},
    'counts': {'bot_calls': 0, 'cache_writes': 5, 'switch_order': {'plain': ['chats', 'tasks', 'classic'] * 6, 'rapid': []}, 'presses': {'plain, back and forward': 14}},
}
GOOD = copy.deepcopy(PLAIN) | {
    'page_cost': loads(WITH_PLUGIN),
    'phases': {'return_without_bots': copy.deepcopy(VISITS), 'return_via_bot': copy.deepcopy(VISITS),
               'held_before_switching': {'classic': True, 'bots': True}, 'held_after_switching': {'classic': True, 'bots': True}, 'same_document': True,
               'same_query_client': True, 'joined_while_switching': {'Alder': 7, 'Birch': 7, 'classic': 0}, 'replies': dict(ONCE), 'first_shown': {'Alder': 1, 'Birch': 1}, 'open_streams': {'in_the_chat_of_a_bot': 1, 'in_classic': 0}, 'stored': dict(ONCE)},
    'counts': {'bot_calls': 100, 'cache_writes': 5, 'bot_calls_by_view': {'bots': 1, 'Alder': 1, 'Birch': 1}, 'screens': {'bots': 1, 'Alder': 1, 'Birch': 1, 'classic': 1},
               'places': {'main': 1, 'outside': 1, 'title': 1}, 'storage_values_found': {'local': 1, 'session': 1, 'cookie': 1},
               'switch_order': {'plain': ['chats', 'tasks', 'classic'] * 6, 'rapid': ['Alder', 'Birch', 'classic'] * 6}, 'presses': {'plain, back and forward': 14, 'rapid, back and forward': 14}},
    'negative_control': {'missed': [], 'faults': [{'rule': 'x', 'caught': True}]},
    'broken_pages': {name: {'served': True, 'violations': {rule: 1}} for name, (rule, _) in gate1.BROKEN.items()},
}


def both():
    return {'disabled': copy.deepcopy(PLAIN), 'enabled': copy.deepcopy(GOOD)}


def change(report, path, value):
    *parents, last = path
    for name in parents:
        report = report[name]
    if value is GONE:
        del report[last]
    else:
        report[last] = value


GONE = object()


def failed(reports):
    return [name for name, passed in gate1.verdict_of(reports).items() if not passed]


def test_gate1_browser_audit():
    subprocess.run(['node', '--test', Path(__file__).with_name('gate1.test.mjs')], check=True, timeout=120)


def test_a_complete_scenario_is_accepted():
    assert gate1.absent(PLAIN, 'disabled') == gate1.absent(GOOD, 'enabled') == gate1.undetected(GOOD) == failed(both()) == []


@pytest.mark.parametrize('variant', ['disabled', 'enabled'])
@pytest.mark.parametrize(('path', 'value'), [
    (('phases', 'return_without_bots', 2, 'reply_shown'), False), (('phases', 'return_without_bots', 6, 'reply_shown'), False), (('phases', 'return_without_bots', 6), GONE),
    (('phases', 'return_without_bots', 0), GONE), (('phases', 'return_without_bots', 0, 'crossings'), 3),
    (('classic', 'contract', 'wait', 'status'), 500), (('classic', 'contract', 'run_statuses', 3), 'error'), (('classic', 'contract', 'runs_after_inputs'), 2),
    *((('classic', 'contract', step), GONE) for step in gate1.STEPS), (('classic', 'contract'), {}),
    (('counts', 'switch_order', 'plain'), []), (('counts', 'switch_order', 'plain'), ['chats', 'tasks', 'classic'] * 5), (('counts', 'switch_order', 'plain', 4), 'chats'),
    (('counts', 'switch_order', 'plain', 17), GONE), (('counts', 'presses'), {'rapid, back and forward': 14}), (('page_cost', 2), GONE), (('page_cost', 0, 'asked'), {})])
def test_a_classic_part_that_did_not_happen_fails_in_either_variant(variant, path, value):
    reports = both()
    change(reports[variant], path, value)
    assert len(gate1.absent(reports[variant], variant)) == 1
    assert 'scenario_happened' in failed(reports)


def test_the_same_loss_in_both_variants_fails():
    for path, value in ((('phases', 'return_without_bots', 3, 'reply_shown'), False), (('phases', 'return_without_bots'), []), (('classic', 'contract'), {})):
        reports = both()
        for report in reports.values():
            change(report, path, value)
        assert 'scenario_happened' in failed(reports)


@pytest.mark.parametrize(('path', 'value'), [
    (('phases', 'return_via_bot', 3, 'reply_shown'), False), (('phases', 'return_via_bot', 6), GONE),
    (('phases', 'held_after_switching', 'bots'), False), (('phases', 'held_before_switching'), {}), (('phases', 'same_document'), False),
    (('phases', 'same_query_client'), False), (('phases', 'joined_while_switching', 'Birch'), 1), (('phases', 'replies', 'Alder'), 2),
    (('phases', 'replies', 'classic'), 0), (('phases', 'stored', 'Birch'), 2), (('phases', 'first_shown', 'Alder'), 2), (('phases', 'open_streams', 'in_classic'), 1),
    (('phases', 'open_streams', 'in_the_chat_of_a_bot'), 0), (('counts', 'switch_order', 'rapid', 17), GONE), (('counts', 'switch_order', 'rapid', 1), 'Alder'),
    (('counts', 'presses', 'rapid, back and forward'), 13), (('counts', 'cache_writes'), 0),
    (('counts', 'bot_calls_by_view', 'Alder'), 0), (('counts', 'screens', 'classic'), 0), (('counts', 'places', 'outside'), 0), (('counts', 'places', 'title'), 0),
    (('counts', 'storage_values_found', 'cookie'), 0)])
def test_a_part_with_bots_that_did_not_happen_fails(path, value):
    reports = both()
    change(reports['enabled'], path, value)
    assert len(gate1.absent(reports['enabled'], 'enabled')) == 1
    assert 'scenario_happened' in failed(reports)


def test_visits_to_a_bot_that_are_not_in_the_report_fail():
    reports = both()
    del reports['enabled']['phases']['return_via_bot']
    assert 'scenario_happened' in failed(reports)


@pytest.mark.parametrize(('variant', 'path', 'value', 'verdict'), [
    ('disabled', ('violations',), [{'rule': 'x'}], 'without_the_plugin'), ('disabled', ('phases', 'without_plugin', 'entries'), 1, 'without_the_plugin'),
    ('enabled', ('violations',), [{'rule': 'x'}], 'with_the_plugin'), ('enabled', ('server_problems',), ['x'], 'with_the_plugin'), ('enabled', ('files_with_credentials',), ['x'], 'with_the_plugin'),
    ('enabled', ('classic', 'contract', 'create'), {'status': 200, 'type': 'text/html'}, 'classic_is_the_same'),
    ('enabled', ('page_cost',), loads({**WITH_PLUGIN, 'GET /api/v1/auth/me': 10}), 'classic_requests_are_the_same'),
    ('enabled', ('page_cost',), loads({path: count for path, count in WITH_PLUGIN.items() if 'auth' not in path}), 'classic_requests_are_the_same'),
    ('enabled', ('page_cost',), loads({**WITH_PLUGIN, 'GET /api/new': 1}), 'only_the_plugin_adds_requests'),
    ('enabled', ('page_cost',), loads({**WITH_PLUGIN, 'GET /new': 1}), 'only_the_plugin_adds_requests'),
    ('enabled', ('page_cost',), loads({**WITH_PLUGIN, 'GET /api/plugins/bots/assets/<hash>/static/other.mjs': 1}), 'only_the_plugin_adds_requests'),
    ('enabled', ('page_cost',), loads({**WITH_PLUGIN, 'GET /api/plugins/bots/assets/<hash>/static/page.mjs': 2}), 'only_the_plugin_adds_requests'),
    ('enabled', ('page_cost',), loads({**WITH_PLUGIN, 'GET /workspace/extensions/bots/home': 3}), 'only_the_plugin_adds_requests'),
    ('enabled', ('page_errors',), [{'step': 'rapid', 'message': 'TypeError: x'}], 'no_page_error_only_with_the_plugin'),
    ('enabled', ('negative_control', 'missed'), ['x'], 'every_fault_and_broken_page_is_reported')])
def test_each_part_of_the_verdict_can_fail_alone(variant, path, value, verdict):
    reports = both()
    change(reports[variant], path, value)
    assert failed(reports) == [verdict]


def test_an_error_that_also_comes_without_the_plugin_or_from_a_fault_does_not_fail():
    reports = both()
    one, two = ('Failed to fetch 01234567-89ab-cdef-0123-456789abcdef', 'Failed to fetch 99999999-89ab-cdef-0123-456789abcdef')
    reports['disabled']['page_errors'] = [{'step': 'plain', 'message': one}]
    reports['enabled']['page_errors'] = [{'step': 'rapid', 'message': two}, {'step': 'after', 'message': 'a fault'}]
    assert failed(reports) == []


@pytest.mark.parametrize('phase', ['return_without_bots', 'return_via_bot'])
def test_replies_that_come_slower_with_the_plugin_fail(phase):
    def verdict(waits, base=200):
        reports = both()
        for item in reports['disabled']['phases']['return_without_bots'][:6]:
            item['milliseconds'] = base
        for item, wait in zip(reports['enabled']['phases'][phase], waits, strict=False):
            item['milliseconds'] = wait
        return failed(reports)

    assert verdict([9900] * 6) == verdict([800] * 6) == ['classic_replies_come_as_fast']
    assert verdict([10000, 10000, 200, 200, 200, 200]) == verdict([600] * 6) == []
    assert verdict([10000] * 6, base=10000) == ['classic_replies_come_as_fast']


def test_a_run_that_stopped_early_is_not_accepted():
    empty = {'finished': False, 'classic': {'contract': {}}, 'phases': {}, 'counts': {'cache_writes': 0, 'bot_calls': 0, 'bot_calls_by_view': {}, 'screens': {}},
             'violations': [], 'server_problems': ['x'], 'files_with_credentials': [], 'page_errors': []}
    assert len(gate1.absent(empty, 'enabled')) >= 15 and len(gate1.absent(empty, 'disabled')) >= 5 and gate1.undetected(empty)
    assert not any(gate1.verdict_of({'disabled': copy.deepcopy(empty), 'enabled': copy.deepcopy(empty)}).values())


def test_a_fault_or_a_broken_page_that_nobody_noticed_is_reported():
    for damage in (lambda report: report['negative_control'].update(missed=['x']), lambda report: report['negative_control']['faults'][0].update(caught=False),
                   lambda report: next(iter(report['broken_pages'].values())).update(violations={'another rule': 1}),
                   lambda report: next(iter(report['broken_pages'].values())).update(served=False)):
        report = copy.deepcopy(GOOD)
        damage(report)
        assert len(gate1.undetected(report)) == 1


def test_replies_that_are_late_more_often_with_the_plugin_are_reported():
    def series(disabled, enabled):
        return gate1.later_with_the_plugin(gate1.late_replies([{
            name: {'phases': {'return_without_bots': [{'crossings': 3, 'needed_a_reload': turn < late} for turn in range(15)]}}
            for name, late in (('disabled', disabled), ('enabled', enabled))}]))

    assert series(0, 5) == ['with the plugin, 3']
    assert series(0, 1) == series(15, 15) == series(4, 7) == series(9, 0) == []


def test_a_step_that_can_never_show_lateness_is_named():
    found = {'without the plugin': {'1': [0, 3], '3': [1, 15], 'rapid': [3, 3]}, 'with the plugin': {'1': [0, 3], '3': [0, 15], 'rapid': [3, 3]}}
    assert gate1.not_decided(found | {'with the plugin, after a Bot': {}}) == ['with the plugin, 1', 'with the plugin, rapid']


def test_the_mistakes_still_fit_the_page():
    def read(name):
        return (gate1.drill.PACKAGE / 'static' / name).read_text()

    for _, changes in gate1.BROKEN.values():
        files = gate1.damaged(read, changes)
        assert set(files) == {name for name, *_ in changes} and all(new in files[name] for name, _, new in changes)
        assert all(files[name] != read(name) for name in files)
    with pytest.raises(RuntimeError):
        gate1.damaged(read, (('page.mjs', 'no such line', ''),))
