from pathlib import Path

import pytest

from bot_host.units.native_skills import Skills


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    monkeypatch.delenv('DEER_FLOW_HOME', raising=False)
    monkeypatch.delenv('DEER_FLOW_SKILLS_PATH', raising=False)
    return Skills(tmp_path)


def install(directory: Path, name, body='Instructions', extra=''):
    package = directory / name
    package.mkdir(parents=True)
    file = package / 'SKILL.md'
    file.write_text(f'---\nname: {name}\ndescription: About {name}\n{extra}---\n{body}\n')
    return file


def test_public_integration_custom_and_fallback(catalog):
    root = catalog.skills
    install(root / 'public', 'reader', '阅读')
    install(root / 'custom', 'legacy')
    install(catalog.home / 'integrations/skills/provider', 'weather')
    install(catalog.home / 'users/other/skills/custom', 'other')
    assert [row['id'] for row in catalog.options()] == ['legacy', 'reader', 'weather']
    install(catalog.user / 'custom', 'personal')
    assert catalog.options()[0] == {'id': 'personal', 'label': 'personal', 'description': 'About personal'}
    assert catalog.resolve(['reader', 'personal']) == {'reader': '阅读', 'personal': 'Instructions'}
    with pytest.raises(ValueError):
        catalog.resolve(['legacy'])


def test_reload_and_fail_closed(catalog):
    markdown = install(catalog.user / 'custom', 'reader')
    assert catalog.resolve(['reader']) == {'reader': 'Instructions'}
    personal = catalog.user / '_skill_states.json'
    personal.write_text('{"reader":{"enabled":false}}')
    with pytest.raises(ValueError):
        catalog.resolve(['reader'])
    personal.write_text('{"reader":{"enabled":true}}')
    shared = catalog.root / 'extensions_config.json'
    shared.write_text('{"skills":{"reader":{"enabled":false}}}')
    assert not catalog.options()
    for invalid in ('{', '[]', '{"skills":{"reader":{"enabled":"no"}}}', '{"skills":{},"skills":{}}'):
        shared.write_text(invalid)
        with pytest.raises(ValueError, match='skill catalog unavailable'):
            catalog.options()
        with pytest.raises(ValueError):
            catalog.resolve(['reader'])
    shared.write_text('{}')
    markdown.write_text(markdown.read_text().replace('Instructions', 'Revised'))
    assert catalog.resolve(['reader']) == {'reader': 'Revised'}
    markdown.unlink()
    with pytest.raises(ValueError):
        catalog.resolve(['reader'])


def test_skip_unsafe_and_ambiguous_entries(catalog):
    public = catalog.skills / 'public'
    install(public, 'valid')
    install(public / 'valid', 'nested')
    install(public / '.hidden', 'hidden')
    install(public, 'duplicate')
    install(catalog.user / 'custom', 'duplicate')
    install(public, 'invalid', extra='name: second\n')
    install(public, 'secret', extra='required-secrets: [KEY]\n')
    install(public, 'oversized', 'x' * 65536)
    outside = install(catalog.root, 'outside')
    (public / 'alias').symlink_to(outside.parent)
    (public / 'link').mkdir()
    (public / 'link/SKILL.md').symlink_to(outside)
    assert [row['id'] for row in catalog.options()] == ['valid']
    for invalid in (['duplicate'], ['../outside'], ['valid', 'valid'], ['valid', 'nested'], [1], 'valid'):
        with pytest.raises(ValueError):
            catalog.resolve(invalid)


def test_configured_directory_and_aggregate_limit(catalog):
    (catalog.root / 'config.yaml').write_text('skills: {path: local}')
    skills = Skills(catalog.root)
    for name in ('alpha', 'beta'):
        install(catalog.root / 'local/public', name, 'x' * 32000)
    assert len(skills.options()) == 2
    assert len(skills.resolve(['alpha'])['alpha']) == 32000
    with pytest.raises(ValueError):
        skills.resolve(['alpha', 'beta'])


@pytest.mark.parametrize('path', ['alias', 'backend/../shared'])
def test_configured_skill_root_is_pinned_but_child_links_are_rejected(catalog, path):
    shared = catalog.root / 'shared'
    alias = catalog.root / 'alias'
    install(shared / 'public', 'reader')
    alias.symlink_to(shared)
    (catalog.root / 'config.yaml').write_text(f'skills: {{path: {path}}}')
    skills = Skills(catalog.root)
    assert [item['id'] for item in skills.options()] == ['reader']
    alias.unlink()
    assert skills.resolve(['reader']) == {'reader': 'Instructions'}
    public = shared / 'public'
    moved = public.rename(catalog.root / 'moved')
    public.symlink_to(moved)
    with pytest.raises(ValueError, match='skill catalog unavailable'):
        skills.options()
    with pytest.raises(ValueError, match='skill unavailable'):
        skills.resolve(['reader'])


def test_unsupported_enrollment_database_is_not_bypassed(catalog):
    install(catalog.skills / 'public', 'reader')
    (catalog.root / 'config.yaml').write_text('database: {backend: postgres}')
    skills = Skills(catalog.root)
    with pytest.raises(ValueError, match='skill catalog unavailable'):
        skills.options()
    with pytest.raises(ValueError):
        skills.resolve(['reader'])


def test_trusted_home_alias_is_pinned_but_user_links_are_rejected(catalog, monkeypatch):
    home = catalog.root / 'real/home'
    alias = catalog.root / 'alias'
    install(home / 'users/default/skills/custom', 'reader')
    alias.symlink_to(home.parent)
    monkeypatch.setenv('DEER_FLOW_HOME', str(alias / 'home'))
    skills = Skills(catalog.root)
    assert [item['id'] for item in skills.options()] == ['reader']
    alias.unlink()
    assert skills.resolve(['reader']) == {'reader': 'Instructions'}
    owner = home / 'users/default'
    other = owner.rename(home / 'users/other')
    owner.symlink_to(other)
    with pytest.raises(ValueError, match='skill catalog unavailable'):
        skills.options()
    with pytest.raises(ValueError, match='skill unavailable'):
        skills.resolve(['reader'])
