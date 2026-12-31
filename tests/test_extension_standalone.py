"""The extension repository is seeded with just the contents of extension/."""
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.fixture
def source(tmp_path):
    # Use tracked paths but working copies so the check also works before commit.
    root = Path(__file__).resolve().parent.parent / 'extension'
    paths = subprocess.check_output(['git', 'ls-files', '-z'], cwd=root, text=True)
    for name in paths.rstrip('\0').split('\0'):
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / name, target, follow_symlinks=False)
    return tmp_path


def test_source_leaves_provisioned_files_to_the_importer(source):
    assert (source / 'pyproject.toml').is_file()
    for name in ('CODEOWNERS', 'deerflow-compatibility.toml', 'workflows/ci.yml', 'workflows/release.yml'):
        assert not (source / '.github' / name).exists(), name


def test_host_drills_are_not_part_of_the_import(source):
    for pattern in ('drill*', 'gate1*', 'browser.mjs', 'hop.mjs', 'evidence', 'tests/*gate1*'):
        assert not list(source.glob(pattern)), pattern


def test_readme_links_stay_inside_the_import_or_use_urls(source):
    for link in re.findall(r'\]\(<?([^\s)>]+)', (source / 'README.md').read_text()):
        if link.startswith(('https://', 'http://', '#')):
            continue
        target = (source / link.split('#')[0]).resolve()
        assert target.is_relative_to(source) and target.exists(), link


def test_extension_collects_and_runs_browser_tests_without_bot_host(source):
    # Collect all Python tests, including any that accidentally import the host.
    subprocess.run([sys.executable, '-I', '-m', 'pytest', '-q', 'tests', '-k', 'test_browser_modules'],
                   cwd=source, env=dict(os.environ, PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'), check=True, timeout=45)
