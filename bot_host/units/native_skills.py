"""Read-only instruction catalog for a trusted single-user DeerFlow checkout."""
import json
import os
import stat
from pathlib import Path
from types import SimpleNamespace

import yaml
from deerflow.config.database_config import DatabaseConfig
from deerflow.skills.frontmatter import split_skill_markdown
from deerflow.skills.mutations.enrollment import require_unenrolled
from deerflow.skills.parser import parse_allowed_tools
from deerflow.skills.storage.skill_storage import SkillStorage
from deerflow_extension_api.host_capabilities import HostCapabilityError

LIMIT = 60 * 1024


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError('ambiguous skill state')
    return result


def _states(path, *, global_scope=False):
    if path.is_symlink():
        raise ValueError('unsafe skill state')
    if not path.exists():
        return {}
    data = json.loads(path.read_text('utf-8'), object_pairs_hook=_unique)
    if global_scope and isinstance(data, dict):
        data = data.get('skills', {})
    if not isinstance(data, dict) or any(not isinstance(entry, dict) or not isinstance(entry.get('enabled', True), bool)
                                         for entry in data.values()):
        raise ValueError('invalid skill state')
    return {name: entry.get('enabled', True) for name, entry in data.items()}


def _read_package(directory):
    descriptor = os.open('SKILL.md', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(descriptor, 'rb') as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError('unsafe skill file')
        raw = source.read(LIMIT + 1)
    if len(raw) > LIMIT or b'\0' in raw:
        raise ValueError('invalid skill file')
    parts, _ = split_skill_markdown(raw.decode('utf-8'))
    if not parts or not parts.body.strip():
        raise ValueError('missing skill instructions')
    info = parts.metadata
    name, description = info.get('name'), info.get('description')
    if not isinstance(name, str) or not isinstance(description, str) or not description.strip():
        raise ValueError('missing skill metadata')
    name = SkillStorage.validate_skill_name(name)
    parse_allowed_tools(info.get('allowed-tools'), Path('SKILL.md'))
    if info.get('required-secrets'):
        raise ValueError('skill requires secret support')
    return name, description.strip(), parts.body.strip()


def _packages(root):
    if root.resolve() != root:
        raise ValueError('unsafe skill root')
    if not root.exists():
        return
    for _, folders, files, directory in os.fwalk(root):
        folders[:] = [name for name in folders if not name.startswith('.')]
        if 'SKILL.md' not in files:
            continue
        folders.clear()
        try:
            yield _read_package(directory)
        except (OSError, ValueError, RecursionError):
            yield None


class Skills:
    def __init__(self, root: Path):
        self.root = root.resolve(strict=True)
        self.home = (self.root / (os.getenv('DEER_FLOW_HOME') or 'backend/.deer-flow')).resolve()
        self.user = self.home / 'users/default/skills'
        file = self.root / 'config.yaml'
        config = yaml.safe_load(file.read_text('utf-8')) if file.exists() else {}
        source = (config or {}).get('skills') or {}
        skill_path = source.get('path') or os.getenv('DEER_FLOW_SKILLS_PATH') or 'skills'
        self.skills = (self.root / skill_path).resolve()
        settings = (config or {}).get('database') or {}
        backend = settings.get('backend', 'sqlite')
        sqlite_dir = settings.get('sqlite_dir', '.deer-flow/data')
        self.database = None
        if backend in ('memory', 'sqlite') and isinstance(sqlite_dir, str) and '$' not in sqlite_dir:
            self.database = DatabaseConfig(backend=backend, sqlite_dir=str(self.root / 'backend' / sqlite_dir))

    def _catalog(self):
        if self.database is None or self.user.resolve() != self.user:
            raise ValueError('unsafe skill storage')
        require_unenrolled(SimpleNamespace(user_id='default', _app_config=SimpleNamespace(database=self.database)))
        global_flags = _states(self.root / 'extensions_config.json', global_scope=True)
        personal = _states(self.user / '_skill_states.json')
        custom = list(_packages(self.user / 'custom'))
        sources = ((_packages(self.skills / 'public'), {}), (_packages(self.home / 'integrations/skills'), personal),
                   (custom or _packages(self.skills / 'custom'), personal))
        entries = {}
        seen = set()
        for packages, flags in sources:
            for package in packages:
                if not package:
                    continue
                name, description, instructions = package
                if name in seen:
                    entries.pop(name, None)
                    continue
                seen.add(name)
                if global_flags.get(name, True) and flags.get(name, True):
                    entries[name] = (description, instructions)
        return entries

    def options(self):
        try:
            entries = self._catalog()
        except (ValueError, OSError, RuntimeError, HostCapabilityError):
            raise ValueError('skill catalog unavailable') from None
        return [{'id': name, 'label': name, 'description': entries[name][0]} for name in sorted(entries)]

    def resolve(self, ids):
        if not isinstance(ids, list) or not all(isinstance(name, str) for name in ids) or len(set(ids)) != len(ids):
            raise ValueError('invalid skill selection')
        if not ids:
            return {}
        try:
            entries = self._catalog()
            selected = {name: entries[name][1] for name in ids}
        except (KeyError, ValueError, OSError, RuntimeError, HostCapabilityError):
            raise ValueError('skill unavailable') from None
        if len(json.dumps(selected, ensure_ascii=False).encode()) > LIMIT:
            raise ValueError('combined skill instructions too large')
        return selected
