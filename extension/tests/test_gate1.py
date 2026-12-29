"""The verdict of the Gate 1 drill must fail when the scenario did not happen or a fault was not found."""
import copy
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gate1

ONCE = {'Alder': 1, 'Birch': 1, 'classic': 1}
GOOD = {
    'phases': {'held_before_switching': {'classic': True, 'bots': True}, 'held_after_switching': {'classic': True, 'bots': True}, 'same_document': True,
               'same_query_client': True, 'joined_while_switching': {'Alder': 7, 'Birch': 7, 'classic': 0}, 'replies': dict(ONCE), 'first_shown': {'Alder': 1, 'Birch': 1}, 'open_streams': {'in_the_chat_of_a_bot': 1, 'in_classic': 0}, 'stored': dict(ONCE)},
    'counts': {'rapid_switches': 18, 'cache_writes': 5, 'bot_calls_by_view': {'bots': 1, 'Alder': 1, 'Birch': 1}, 'screens': {'bots': 1, 'Alder': 1, 'Birch': 1, 'classic': 1}},
    'negative_control': {'missed': [], 'faults': [{'rule': 'x', 'caught': True}]},
    'broken_pages': {name: {'served': True, 'violations': {rule: 1}} for name, (rule, _) in gate1.BROKEN.items()},
}


def test_a_complete_scenario_is_accepted():
    assert gate1.absent(GOOD) == [] and gate1.undetected(GOOD) == []


@pytest.mark.parametrize(('path', 'value'), [
    (('phases', 'held_after_switching', 'bots'), False), (('phases', 'held_before_switching'), {}), (('phases', 'same_document'), False),
    (('phases', 'same_query_client'), False), (('phases', 'joined_while_switching', 'Birch'), 1), (('phases', 'replies', 'Alder'), 2),
    (('phases', 'replies', 'classic'), 0), (('phases', 'stored', 'Birch'), 2), (('phases', 'first_shown', 'Alder'), 2), (('phases', 'open_streams', 'in_classic'), 1),
    (('phases', 'open_streams', 'in_the_chat_of_a_bot'), 0), (('counts', 'rapid_switches'), 17), (('counts', 'cache_writes'), 0),
    (('counts', 'bot_calls_by_view', 'Alder'), 0), (('counts', 'screens', 'classic'), 0)])
def test_a_scenario_that_did_not_happen_is_reported(path, value):
    report = copy.deepcopy(GOOD)
    *parents, last = path
    place = report
    for name in parents:
        place = place[name]
    place[last] = value
    assert len(gate1.absent(report)) == 1


def test_a_run_that_stopped_early_is_not_accepted():
    empty = {'phases': {}, 'counts': {'rapid_switches': 0, 'cache_writes': 0, 'bot_calls_by_view': {}, 'screens': {}}}
    assert len(gate1.absent(empty)) >= 8 and gate1.undetected(empty)


def test_a_fault_or_a_broken_page_that_nobody_noticed_is_reported():
    for change in (lambda report: report['negative_control'].update(missed=['x']), lambda report: report['negative_control']['faults'][0].update(caught=False),
                   lambda report: next(iter(report['broken_pages'].values())).update(violations={'another rule': 1}),
                   lambda report: next(iter(report['broken_pages'].values())).update(served=False)):
        report = copy.deepcopy(GOOD)
        change(report)
        assert len(gate1.undetected(report)) == 1


def test_replies_that_are_late_more_often_with_the_plugin_are_reported():
    def series(disabled, enabled):
        return gate1.later_with_the_plugin(gate1.late_replies([{
            name: {'phases': {'return_without_bots': [{'crossings': 3, 'needed_a_reload': turn < late} for turn in range(15)]}}
            for name, late in (('disabled', disabled), ('enabled', enabled))}]))

    assert series(0, 5) == ['with the plugin, 3']
    assert series(0, 1) == series(15, 15) == series(4, 7) == series(9, 0) == []


def test_the_mistakes_still_fit_the_page():
    text = (gate1.drill.PACKAGE / 'static/page.mjs').read_text()
    for _, changes in gate1.BROKEN.values():
        assert gate1.damaged(text, changes) != text
    with pytest.raises(RuntimeError):
        gate1.damaged(text, (('no such line', ''),))
