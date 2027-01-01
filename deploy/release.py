"""Build, install and activate a Bot Host release. Standard library only; needs Python 3.12, git and uv."""
import argparse
import ast
import contextlib
import fcntl
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tomllib
from pathlib import Path, PurePosixPath

HERE = Path(__file__).resolve().parent.parent
MANIFEST = 'RELEASE.json'
INSTALLED = 'INSTALLED.json'
EXECUTABLE = {'deploy/botctl'}
TIMESTAMP = 315532800
PACKAGE = 'bot_host'
FILE = re.compile(r'([\w-]+/)*[\w-]+\.(py|html|js|mjs|css|json|sql)', re.ASCII)
MODULE = re.compile(r'\w+(\.\w+)+', re.ASCII)
FULL_COMMIT = re.compile('[0-9a-f]{40}')
GUIDE = re.compile(r'\]\(([\w-]+\.md)[)#]', re.ASCII)
PIN = re.compile(r'^([\w.-]+)==([^\s;]+)', re.ASCII | re.MULTILINE)


class ReleaseError(Exception):
    pass


def run(*command, **options):
    try:
        return subprocess.run([str(part) for part in command], check=True, **options)
    except FileNotFoundError:
        raise ReleaseError(f'{command[0]} is not installed') from None
    except subprocess.CalledProcessError as error:
        raise ReleaseError(f'{command[0]} {command[1]} failed with exit code {error.returncode}') from None


def git(root, *arguments):
    return run('git', '-C', root, *arguments, stdout=subprocess.PIPE).stdout


def settings(root):
    release = tomllib.loads((root / 'deploy/release.toml').read_text())
    if release['format'] != 1 or not FULL_COMMIT.fullmatch(release['deerflow']['revision']):
        raise ReleaseError('release.toml needs format 1 and a full DeerFlow commit')
    return release


def imported(name):
    """The files that the import of a dotted name can load: the module, and every package on the way to it."""
    parts = name.split('.')
    paths = ['/'.join(parts[:length]) for length in range(1, len(parts) + 1)]
    return {file for path in paths for file in (f'{path}.py', f'{path}/__init__.py')}


def references(root, name):
    """Files that a module imports, at any depth of its code, or names in a string: a file such as desk.html, from the
    root or beside the module, or a module that it starts as a process, such as bot_host.edge.consumer.

    For a guide, the guides that it links to. A missing one stops the build.
    """
    if name.endswith('.md'):
        return set(GUIDE.findall((root / name).read_text()))
    folder = PurePosixPath(name).parent
    found = {str(parent / '__init__.py') for parent in (folder, *folder.parents)}
    for node in ast.walk(ast.parse((root / name).read_text(), name)):
        if isinstance(node, ast.Import):
            found.update(*(imported(alias.name) for alias in node.names))
        elif isinstance(node, ast.ImportFrom):
            package = folder.parts[:len(folder.parts) - node.level + 1] if node.level else ()
            module = '.'.join([*package, *([node.module] if node.module else [])])
            found.update(*(imported(f'{module}.{alias.name}') for alias in node.names))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if FILE.fullmatch(node.value):
                found.update((node.value, str(folder / node.value)))
            if MODULE.fullmatch(node.value):
                found.update(imported(node.value))
    return {candidate for candidate in found if (root / candidate).is_file()}


def developed(name, development):
    """Whether a file is a test, or listed as development by itself or by a directory such as drills/."""
    return PurePosixPath(name).name.startswith('test_') or any(
        name == entry or entry.endswith('/') and name.startswith(entry) for entry in development)


def select(root, files):
    """The files of a release: the closure of the entry points and guides plus the listed assets."""
    selected, pending = set(files['assets']), [*files['entrypoints'], *files['guides']]
    while pending:
        name = pending.pop()
        if developed(name, files['development']):
            raise ReleaseError(f'a release module refers to the development file {name}')
        if name not in selected:
            selected.add(name)
            if name.endswith(('.py', '.md')):
                if not (root / name).is_file():
                    raise ReleaseError(f'{name} is missing')
                pending.extend(references(root, name))
    present = {path.relative_to(root) for folder in ('unit', PACKAGE) for path in (root / folder).rglob('*')
               if path.is_symlink() or not path.is_dir()}
    if unclassified := {str(path) for path in present if '__pycache__' not in path.parts} - selected - set(files['development']):
        raise ReleaseError(f'list these files as assets or development in deploy/release.toml: {sorted(unclassified)}')
    return sorted(selected)


def read_regular(root, name):
    path = root / name
    if path.resolve() != root.resolve() / name or not path.is_file():
        raise ReleaseError(f'{name} is missing, a link or not a regular file')
    return path.read_bytes()


def uncommitted(root, names):
    tracked = git(root, 'ls-files', '-z', '--', *names).decode().split('\0')
    changed = git(root, 'diff', '--name-only', '-z', '--relative', 'HEAD', '--', *names).decode().split('\0')
    return sorted((set(names) - set(tracked)) | (set(changed) - {''}))


def identity(manifest):
    digest = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    return f'{manifest["version"]}-{digest[:16]}'


def build(root, output, allow_dirty=False):
    release = settings(root)
    names = select(root, release['files'])
    dirty = uncommitted(root, names)
    if dirty and not allow_dirty:
        raise ReleaseError(f'commit these files first, or pass --allow-dirty for a local test: {dirty}')
    contents = {name: read_regular(root, name) for name in names}
    manifest = {
        'format': 1, 'name': release['name'], 'version': release['version'] + ('+dirty' if dirty else ''),
        'commit': git(root, 'rev-parse', 'HEAD').decode().strip(), 'deerflow': release['deerflow']['revision'],
        'files': {name: hashlib.sha256(content).hexdigest() for name, content in contents.items()},
    }
    contents[MANIFEST] = json.dumps(manifest, indent=1, sort_keys=True).encode() + b'\n'
    release_id = identity(manifest)
    output.mkdir(parents=True, exist_ok=True)
    archive = output / f'{release["name"]}-{release_id}.tar'
    partial = archive.with_suffix('.partial')
    with tarfile.open(partial, 'w', format=tarfile.USTAR_FORMAT) as bundle:
        for name in sorted(contents):
            member = tarfile.TarInfo(name)
            member.size, member.mtime = len(contents[name]), TIMESTAMP
            member.mode = 0o755 if name in EXECUTABLE else 0o644
            bundle.addfile(member, io.BytesIO(contents[name]))
    partial.replace(archive)
    return {'archive': str(archive), 'release': release_id, 'dirty': dirty,
            'sha256': hashlib.sha256(archive.read_bytes()).hexdigest()}


def check_manifest(manifest):
    names = manifest['files']
    if manifest['format'] != 1 or not re.fullmatch(r'[0-9A-Za-z.+]+', manifest['version']):
        raise ReleaseError('unsupported release manifest')
    for name in names:
        parts = PurePosixPath(name)
        if parts.is_absolute() or '..' in parts.parts or str(parts) != name or name == MANIFEST or name.startswith('.'):
            raise ReleaseError(f'unsafe file name in the manifest: {name}')


def unpack(archive, expected=None):
    """Read and verify the whole archive before anything reaches the disk."""
    data = archive.read_bytes()
    if expected and hashlib.sha256(data).hexdigest() != expected:
        raise ReleaseError('the archive does not match --sha256')
    contents = {}
    with tarfile.open(fileobj=io.BytesIO(data), mode='r:') as bundle:
        for member in bundle:
            if not member.isreg() or member.name in contents:
                raise ReleaseError(f'unexpected archive member {member.name}')
            contents[member.name] = bundle.extractfile(member).read()
    if MANIFEST not in contents:
        raise ReleaseError('the archive has no release manifest')
    manifest = json.loads(contents[MANIFEST])
    check_manifest(manifest)
    actual = {name: hashlib.sha256(content).hexdigest() for name, content in contents.items() if name != MANIFEST}
    if actual != manifest['files']:
        raise ReleaseError('the archive does not match its manifest')
    return manifest, contents


def verify(release):
    """Compare an unpacked release with its manifest. Returns the manifest."""
    manifest = json.loads((release / MANIFEST).read_text())
    check_manifest(manifest)
    for name, digest in manifest['files'].items():
        if hashlib.sha256(read_regular(release, name)).hexdigest() != digest:
            raise ReleaseError(f'{name} was changed after the release was built')
    return manifest


def place(release, contents):
    for name, content in contents.items():
        path = release / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        path.chmod(0o755 if name in EXECUTABLE else 0o644)


def snapshot(release, source, revision):
    """Extract the pinned DeerFlow commit. Git checks the content against the commit ID."""
    runtime, repository = release / '.runtime', release / '.fetch'
    runtime.mkdir()
    run('git', 'init', '--quiet', '--bare', repository)
    git(repository, 'fetch', '--quiet', '--depth=1', '--no-tags', source, revision)
    if git(repository, 'rev-parse', 'FETCH_HEAD^{commit}').decode().strip() != revision:
        raise ReleaseError('the DeerFlow source returned another commit')
    bundle = git(repository, 'archive', '--format=tar', revision, 'backend', 'contracts')
    with tarfile.open(fileobj=io.BytesIO(bundle)) as archive:
        archive.extractall(runtime, filter='data')
    (runtime / 'revision').write_text(revision + '\n')
    shutil.rmtree(repository)


def check_pins(release):
    """The IM bridge overrides private methods of its SDK, and it runs in the frozen DeerFlow environment. Both must name one version."""
    wanted = dict(PIN.findall((release / 'requirements-im.txt').read_text()))
    if 'lark-oapi' not in wanted:
        raise ReleaseError('requirements-im.txt must pin lark-oapi with ==')
    locked = {}
    for package in tomllib.loads((release / '.runtime/backend/uv.lock').read_text()).get('package', []):
        locked.setdefault(package['name'], set()).add(package.get('version'))
    for name, version in wanted.items():
        if locked.get(name) != {version}:
            found = ', '.join(sorted(map(str, locked.get(name, ())))) or 'nothing'
            raise ReleaseError(f'requirements-im.txt pins {name} {version}, but the DeerFlow uv.lock has {found}')


def environment(release, python, cloud, pi_durable=False):
    venv = release / '.venv'
    inherited = {name: value for name, value in os.environ.items() if name not in ('PYTHONPATH', 'PYTHONHOME', 'VIRTUAL_ENV')}
    run('uv', 'sync', '--project', release / '.runtime/backend', '--python', python, '--frozen', '--no-dev',
        env={**inherited, 'UV_PROJECT_ENVIRONMENT': str(venv)})
    if cloud:
        run('uv', 'pip', 'install', '--python', venv / 'bin/python', '--no-deps', '--require-hashes',
            '-r', release / 'deploy/requirements-cloud.lock', env=inherited)
    if pi_durable:
        run('npm', '--prefix', release / 'pi_sidecar', 'ci', '--ignore-scripts', env=inherited)


@contextlib.contextmanager
def installing(prefix):
    prefix.mkdir(parents=True, exist_ok=True)
    with (prefix / '.install.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ReleaseError('another install uses this prefix') from None
        yield


def install(archive, prefix, source=None, expected=None, cloud=False, pi_durable=False):
    manifest, contents = unpack(archive, expected)
    release_id, prefix = identity(manifest), prefix.resolve()
    release = prefix / 'releases' / release_id
    os.umask(0o022)
    with installing(prefix):
        if (release / INSTALLED).is_file():
            verify(release)
            installed = json.loads((release / INSTALLED).read_text())
            if installed['cloud'] != cloud:
                raise ReleaseError(f'{release_id} is installed with another --cloud choice; remove {release} first')
            if installed.get('pi_durable', False) != pi_durable:
                raise ReleaseError(f'{release_id} is installed with another --pi-durable choice; remove {release} first')
            return {'release': release_id, 'path': str(release), 'installed': 'earlier'}
        if release.exists():
            shutil.rmtree(release)
        release.mkdir(parents=True)
        place(release, contents)
        configured = settings(release)
        if configured['deerflow']['revision'] != manifest['deerflow']:
            raise ReleaseError('the manifest and release.toml name different DeerFlow commits')
        snapshot(release, source or configured['deerflow']['source'], manifest['deerflow'])
        check_pins(release)
        environment(release, configured['python'], cloud, pi_durable)
        (release / INSTALLED).write_text(
            json.dumps({'release': release_id, 'cloud': cloud, 'pi_durable': pi_durable}) + '\n'
        )
    return {'release': release_id, 'path': str(release), 'installed': 'now'}


def activate(prefix, release_id):
    prefix = prefix.resolve()
    if release_id != PurePosixPath(release_id).name or not (prefix / 'releases' / release_id / INSTALLED).is_file():
        raise ReleaseError(f'{release_id} is not completely installed in {prefix}')
    if identity(verify(prefix / 'releases' / release_id)) != release_id:
        raise ReleaseError('the release directory does not match its manifest')
    with installing(prefix):
        link = prefix / '.current.new'
        link.unlink(missing_ok=True)
        link.symlink_to(Path('releases') / release_id)
        link.replace(prefix / 'current')
    return {'release': release_id, 'current': str(prefix / 'current')}


def image(release, replace=False):
    """Build the Gateway image that the docker and cells backends start, on the pinned base image."""
    configured = settings(release)
    base, digest = configured['image']['base'], configured['image']['digest']
    tag = 'bot-gateway:' + configured['deerflow']['revision'][:7]
    present = subprocess.run(['docker', 'image', 'inspect', tag], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    if present.returncode == 0 and not replace:
        raise ReleaseError(f'{tag} exists; pass --replace to build it again')
    run('docker', 'buildx', 'build', '--load', '--build-context', f'{base}=docker-image://{base.partition(":")[0]}@{digest}',
        '-f', release / 'Dockerfile', '-t', tag, release / '.runtime')
    return {'image': tag, 'base': digest}


def command_line():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    building = commands.add_parser('build', help='write a release archive from this repository')
    building.add_argument('--output', type=Path, required=True)
    building.add_argument('--allow-dirty', action='store_true')
    placing = commands.add_parser('install', help='unpack an archive and create its environment')
    placing.add_argument('archive', type=Path)
    placing.add_argument('--prefix', type=Path, required=True)
    placing.add_argument('--sha256')
    placing.add_argument('--deerflow-source', help='a Git URL or a local checkout that has the pinned commit')
    placing.add_argument('--cloud', action='store_true', help='add the Kubernetes and S3 clients')
    placing.add_argument('--pi-durable', action='store_true', help='install npm packages for the pi_durable sidecar')
    switching = commands.add_parser('activate', help='point <prefix>/current at an installed release')
    switching.add_argument('release')
    switching.add_argument('--prefix', type=Path, required=True)
    imaging = commands.add_parser('image', help='build the Gateway image of the release that has this script')
    imaging.add_argument('--replace', action='store_true')
    return parser


def main():
    arguments = command_line().parse_args()
    try:
        match arguments.command:
            case 'build':
                result = build(HERE, arguments.output, arguments.allow_dirty)
            case 'install':
                result = install(arguments.archive, arguments.prefix, arguments.deerflow_source, arguments.sha256,
                                 arguments.cloud, arguments.pi_durable)
            case 'activate':
                result = activate(arguments.prefix, arguments.release)
            case 'image':
                result = image(HERE, arguments.replace)
    except (ReleaseError, OSError, KeyError, TypeError, ValueError, tarfile.TarError) as error:
        sys.exit(f'release: {error}')
    print(json.dumps(result, indent=1))


if __name__ == '__main__':
    main()
