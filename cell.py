"""Host-only, serialized provisioning on a trusted local unit tree."""
import hashlib
import os
import re
import subprocess


def docker(*args, stdin=None):
    return subprocess.check_output(['docker', *args], text=True, input=stdin, timeout=30).strip()


def scope(root):
    return hashlib.sha256(os.fsencode(root)).hexdigest()


def workspace(root, owner, thread):
    if not all(re.fullmatch('[a-z0-9][a-z0-9_-]{0,95}', name) for name in (owner, thread)):
        raise ValueError('unsafe workspace identity')
    path = root / 'home/users' / owner / 'threads' / thread / 'user-data/workspace'
    if ',' in str(path) or path.resolve() != path or not path.is_dir():
        raise ValueError('expected existing non-symlink workspace')
    return path


def start(root, owner, thread):
    path = workspace(root, owner, thread)
    if not os.getuid():
        raise RuntimeError('non-root host required')
    return docker('run', '-d', '--name', 'bot-cell-' + scope(path), '--label', 'bot.unit=' + scope(root),
                  '--read-only', '--network=none', '--cap-drop=ALL', '--security-opt=no-new-privileges',
                  '--user', f'{os.getuid()}:{os.getgid()}', '--pids-limit=32', '--memory=128m', '--cpus=0.5',
                  '--mount', f'type=bind,src={path},dst=/workspace,bind-recursive=disabled', '-w', '/workspace',
                  'python:3.12-slim-bookworm', 'sleep', 'infinity')


def execute(cell_id, source):
    return docker('exec', '-i', cell_id, 'python', '-I', '-', stdin=source)


def remove_all(root):
    filters = ('ps', '-aq', '--filter', 'label=bot.unit=' + scope(root))
    ids = docker(*filters).splitlines()
    if ids:
        docker('rm', '-f', *ids)
    if docker(*filters):
        raise RuntimeError('cell cleanup incomplete')
