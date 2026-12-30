"""The areas of the product code depend on each other in one direction. An import inside a function counts as well."""
import ast
from collections import defaultdict
from pathlib import Path

import pytest

from bot_host.units.runtime import ROOT

PRODUCT = ROOT / 'bot_host'
# An area may import the areas before it only.
ORDER = ('process', 'owner', 'im', 'webhook', 'units', 'ledger', 'snapshots', 'cloud', 'edge', 'desk')
# The acceptance run drives a whole Host, and the Host starts cloud units. So today these two areas form a cycle.
KNOWN = {('bot_host/cloud/cloud_acceptance.py', 'edge')}


def area(name):
    """The area of a dotted module name, or None outside the product code."""
    parts = name.split('.')
    return parts[1] if parts[0] == 'bot_host' and len(parts) > 1 else None


def names(source, package):
    """What a module imports, and the modules that it names in a string to start them as a process."""
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = '.'.join([*package[:len(package) - node.level + 1], *filter(None, [node.module])]) if node.level else node.module
            yield from (f'{module}.{alias.name}' for alias in node.names)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value.startswith('bot_host.'):
            yield node.value


def dependencies(root):
    """Pairs of a file and another area that it uses, and the files that use a drill or a test."""
    pairs, misplaced = set(), set()
    for path in root.rglob('*.py'):
        file = path.relative_to(root.parent)
        own = area('.'.join(file.with_suffix('').parts))
        for name in names(path.read_text(), file.parent.parts):
            if name.split('.')[0] in ('drills', 'tests', 'extension_drill') or name.startswith('test_'):
                misplaced.add(str(file))
            elif area(name) not in (None, own):
                pairs.add((str(file), own, area(name)))
    return pairs, misplaced


def cycles(pairs):
    """The areas that can reach themselves."""
    direct = defaultdict(set)
    for _, own, other in pairs:
        direct[own].add(other)
    found = set()
    for start in direct:
        reached, pending = set(), [*direct[start]]
        while pending:
            if (current := pending.pop()) not in reached:
                reached.add(current)
                pending.extend(direct.get(current, ()))
        if start in reached:
            found.add(start)
    return found


def test_areas_import_in_one_direction():
    pairs, misplaced = dependencies(PRODUCT)
    assert not misplaced
    assert {own for _, own, _ in pairs} | {other for *_, other in pairs} <= set(ORDER)
    backwards = {(file, other) for file, own, other in pairs if ORDER.index(other) > ORDER.index(own)}
    assert backwards == KNOWN, 'an area imports a later one, or a known exception is gone and must leave the list'
    assert not cycles({pair for pair in pairs if (pair[0], pair[2]) not in KNOWN})
    assert cycles(pairs) == {'cloud', 'edge'}


@pytest.mark.parametrize('text', ['import bot_host.edge.host', 'from bot_host.edge import host', 'from ..edge import host', 'from .. import edge',
                                  'def later():\n    from bot_host.edge.host import Host', "command('bot_host.edge.consumer')"])
def test_every_way_to_another_area_is_seen(tmp_path, text):
    for name, content in (('ledger/control.py', text), ('edge/host.py', 'from bot_host.ledger import control')):
        path = Path(tmp_path, 'bot_host', name)
        path.parent.mkdir(parents=True)
        path.write_text(content)
    pairs, _ = dependencies(tmp_path / 'bot_host')
    assert ('bot_host/ledger/control.py', 'ledger', 'edge') in pairs and cycles(pairs) == {'ledger', 'edge'}
