"""Publish the durable data of one stopped unit as an epoch snapshot, or restore one into a new staging directory. See SNAPSHOTS.md."""
import argparse
import contextlib
import fcntl
import json
import os
import re
import secrets
import shutil
import signal
import sqlite3
import stat
import sys
import tarfile
import tempfile
from pathlib import Path

from object_store import CHUNK, MAX_ARCHIVE, Snapshots

FORMAT = 1
BLOCK = tarfile.BLOCKSIZE
INDEX = 'snapshot.json'
DATABASE = 'db/deerflow.db'
WAL = DATABASE + '-wal'
MAX_ENTRIES = 100_000
MAX_INDEX = 32 * 1024 ** 2
MAX_DEPTH = 64
MAX_MARKER = 512
UNIT = re.compile('[0-9a-f]{32}')
USER = 'home/users/[A-Za-z0-9_-]+'
THREAD = USER + '/threads/[A-Za-z0-9~_-][^/]*'
DURABLE = re.compile(
    rf'home/\.user-thread-directories-v1|{USER}/(memory\.json|USER\.md|agents/[A-Za-z0-9_-]+/(facts|\.metadata)/.+)|{THREAD}/user-data/.+',
    re.DOTALL)
SKIPPED = re.compile(
    r'lost\+found|\.writer|\.generation(-[0-9a-f]{32})?|\.permit|unit\.yaml|db/deerflow\.db-shm'
    r'|home/(\.jwt_secret|\.credentials_key|\.retrieval|skills_view|\.skills_view\.projection\.lock|\.\.user-thread-directories-v1\.lock)'
    rf'|{USER}/(\.memory\.lock|skills_view|\.skills_view\.projection\.lock|(agents/[A-Za-z0-9_-]+/(facts|\.metadata)/(.+/)?)?\.[^/]+\.[0-9a-f]{{32}}\.tmp)'
    rf'|{USER}/agents/external/(config\.yaml|SOUL\.md|tmp[^/]+\.tmp)'  # unit/bot.py writes this definition again before each Run
    rf'|{THREAD}/(skills_view|subagent_skills_views|\.skills_view\.projection\.lock)')
WRITER = '.writer'
MARKER = '.generation'
STAGING = '.restoring'
PENDING = {'unit': None, 'issued': 0}
LIVE = ('.writer', '.generation', '.permit', '.control.lock', 'control.db')


class SnapshotRefused(RuntimeError):
    """The unit, the archive or the destination does not meet the conditions of a snapshot."""


def _check_identity(snapshots, unit, epoch):
    if not isinstance(unit, str) or not UNIT.fullmatch(unit):
        raise SnapshotRefused('expected a unit identity of 32 hex digits')
    if type(epoch) is not int or epoch <= 0:
        raise SnapshotRefused('expected a positive epoch')
    if snapshots.prefix != f'bots/{unit}/':
        raise SnapshotRefused(f'the snapshot prefix of this unit is bots/{unit}/')


def _open_beneath(root, path, flags):
    """Open a path below a directory descriptor without following a link in any component."""
    *parents, name = path.split('/')
    current = os.dup(root)
    try:
        for parent in parents:
            following = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=current)
            os.close(current)
            current = following
        return os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=current)
    finally:
        os.close(current)


def _check_marker(root, unit, epoch):
    with os.fdopen(_open_beneath(root, '.generation', os.O_RDONLY), 'rb') as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise SnapshotRefused('.generation is not a regular file')
        raw = stream.read(MAX_MARKER + 1)
    try:
        marker = json.loads(raw) if len(raw) <= MAX_MARKER else None
    except (ValueError, RecursionError):
        marker = None
    if (not isinstance(marker, dict) or marker.keys() - {'confirmed'} != {'unit', 'issued'}
            or type(marker['issued']) is not int or type(marker.get('confirmed', 0)) is not int
            or not 0 <= marker.get('confirmed', 0) < marker['issued']):
        raise SnapshotRefused('the volume has no valid .generation marker')
    if marker['unit'] != unit or marker['issued'] != epoch:
        raise SnapshotRefused('the volume belongs to another unit or epoch')


@contextlib.contextmanager
def _host_lease(root):
    """Hold the host's lock beside a local unit, if there is one. Docker Desktop does not show .writer locks of containers."""
    try:
        lease = os.open(root.with_suffix('.lock'), os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        yield
        return
    try:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(lease)


@contextlib.contextmanager
def _stopped_unit(root, unit, epoch):
    """Hold the locks of a stopped unit and yield a descriptor of its root.

    .writer names its holder by contract: a host that deletes the unit kills the PID in it, so a stale one must not stay.
    """
    with contextlib.ExitStack() as cleanup:
        try:
            cleanup.enter_context(_host_lease(root))
            directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            cleanup.callback(os.close, directory)
            writer = _open_beneath(directory, '.writer', os.O_RDWR)
            cleanup.callback(os.close, writer)
            info = os.fstat(writer)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise SnapshotRefused('.writer is a link or not a regular file')
            fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SnapshotRefused('the unit is in use: its writer lock or host lock is held') from None
        _check_marker(directory, unit, epoch)
        os.ftruncate(writer, 0)
        cleanup.callback(os.ftruncate, writer, 0)
        os.pwrite(writer, f'{os.getpid()}\n'.encode(), 0)
        yield directory


def _signature(info):
    return info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _scan(root):
    """The durable files with their state, and the durable directories. Every other file is refused by name."""
    files, directories, unknown, pending = {}, [], [], ['']
    seen = 0
    while pending:
        parent = pending.pop()
        descriptor = _open_beneath(root, parent or '.', os.O_RDONLY | os.O_DIRECTORY)
        try:
            with os.scandir(descriptor) as entries:
                for entry in entries:
                    path = f'{parent}/{entry.name}' if parent else entry.name
                    if SKIPPED.fullmatch(path):
                        continue
                    seen += 1
                    if seen > MAX_ENTRIES or path.count('/') >= MAX_DEPTH:
                        raise SnapshotRefused(f'the unit has more than {MAX_ENTRIES} entries or {MAX_DEPTH} levels')
                    path.encode()
                    info = entry.stat(follow_symlinks=False)
                    if stat.S_ISDIR(info.st_mode):
                        pending.append(path)
                        if DURABLE.fullmatch(path):
                            directories.append(path)
                    elif not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                        raise SnapshotRefused(f'{path!r} is a link or a special file')
                    elif path in (DATABASE, WAL) or DURABLE.fullmatch(path):
                        files[path] = _signature(info)
                    else:
                        unknown.append(path)
        finally:
            os.close(descriptor)
    if unknown:
        raise SnapshotRefused(f'{len(unknown)} files are not supported in a snapshot, such as {sorted(unknown)[:5]}')
    if DATABASE not in files:
        raise SnapshotRefused(f'the unit has no {DATABASE}')
    if sum(signature[3] for signature in files.values()) > MAX_ARCHIVE:
        raise SnapshotRefused(f'the unit holds more than {MAX_ARCHIVE} bytes')
    return files, sorted(directories)


def _copy(source, target, size):
    while size:
        chunk = source.read(min(CHUNK, size))
        if not chunk:
            raise SnapshotRefused('a file is shorter than expected')
        target.write(chunk)
        size -= len(chunk)


def _copy_durable(root, path, signature, target):
    with os.fdopen(_open_beneath(root, path, os.O_RDONLY), 'rb') as source:
        if _signature(os.fstat(source.fileno())) != signature:
            raise SnapshotRefused(f'{path!r} changed during the snapshot')
        _copy(source, target, signature[3])


def _create(path, executable=False):
    return os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o700 if executable else 0o600), 'wb')


def _check_database(connection):
    if connection.execute('PRAGMA integrity_check(1)').fetchone() != ('ok',):
        raise SnapshotRefused('the database fails its integrity check')
    if not connection.execute("SELECT count(*) FROM sqlite_master WHERE type='table'").fetchone()[0]:
        raise SnapshotRefused('the database has no tables')


def _consolidate(root, files, work):
    """Copy the database with its write-ahead log, and merge both in the copy. The volume itself is never opened by SQLite."""
    database = work / 'deerflow.db'
    for path in (DATABASE, WAL):
        if path in files:
            with _create(work / Path(path).name) as target:
                _copy_durable(root, path, files[path], target)
    try:
        with contextlib.closing(sqlite3.connect(database, isolation_level=None)) as connection:
            _check_database(connection)
            if connection.execute('PRAGMA journal_mode=DELETE').fetchone() != ('delete',):
                raise SnapshotRefused('the write-ahead log cannot be merged')
            _check_database(connection)
    except sqlite3.Error as error:
        raise SnapshotRefused(f'the database cannot be read: {error}') from error
    return database


def _header(path, size, executable=False):
    member = tarfile.TarInfo(path)
    member.size, member.mode = size, 0o700 if executable else 0o600
    return member.tobuf(tarfile.PAX_FORMAT, 'utf-8', 'strict')


def _padding(size):
    return bytes(-size % BLOCK)


def _build(root, unit, epoch, work):
    """Write the archive. The same volume always gives the same bytes, so a failed publication can be repeated."""
    scanned = _scan(root)
    files, directories = scanned
    database = _consolidate(root, files, work)
    rows = [[path, signature[3], bool(signature[2] & stat.S_IXUSR)]
            for path, signature in files.items() if path not in (DATABASE, WAL)]
    rows = sorted([*rows, [DATABASE, database.stat().st_size, False]])
    index = json.dumps({'format': FORMAT, 'unit': unit, 'epoch': epoch, 'directories': directories, 'files': rows},
                       sort_keys=True, separators=(',', ':')).encode()
    if len(index) > MAX_INDEX:
        raise SnapshotRefused('the paths of the unit take too much space')
    archive = work / 'snapshot.tar'
    with _create(archive) as target:
        target.write(_header(INDEX, len(index)) + index + _padding(len(index)))
        for path, size, executable in rows:
            target.write(_header(path, size, executable))
            if path == DATABASE:
                with database.open('rb') as source:
                    _copy(source, target, size)
            else:
                _copy_durable(root, path, files[path], target)
            target.write(_padding(size))
        target.write(bytes(2 * BLOCK))
    if _scan(root) != scanned:
        raise SnapshotRefused('the unit changed during the snapshot')
    return archive


@contextlib.contextmanager
def archived_unit(root, unit, epoch, scratch):
    """Archive a stopped unit in a private temporary directory. Its locks are held until the block ends."""
    root, scratch = Path(root).resolve(strict=True), Path(scratch).resolve(strict=True)
    if scratch.is_relative_to(root):
        raise SnapshotRefused('the scratch directory must be outside the unit')
    with _stopped_unit(root, unit, epoch) as directory, tempfile.TemporaryDirectory(prefix='.unit-snapshot-', dir=scratch) as work:
        yield _build(directory, unit, epoch, Path(work))


def publish_unit(snapshots, root, unit, epoch, scratch):
    """Archive a stopped unit and publish it, with its locks held throughout."""
    _check_identity(snapshots, unit, epoch)
    with archived_unit(root, unit, epoch, scratch) as archive:
        return snapshots.publish(epoch, archive)


def _read_index(source, unit, epoch):
    """Check the whole index and the exact archive size before anything is written."""
    try:
        size = tarfile.TarInfo.frombuf(source.read(BLOCK), 'utf-8', 'strict').size
        if not 0 < size <= MAX_INDEX:
            raise ValueError('invalid index size')
        header = _header(INDEX, size)
        source.seek(0)
        if source.read(len(header)) != header:
            raise ValueError('the index is not the first member')
        raw = source.read(size)
        if source.read(-size % BLOCK) != _padding(size):
            raise ValueError('invalid index padding')
        index = json.loads(raw)
        if not isinstance(index, dict) or index.keys() != {'format', 'unit', 'epoch', 'directories', 'files'}:
            raise ValueError('unexpected index fields')
        if type(index['format']) is not int or index['format'] != FORMAT:
            raise ValueError('unsupported format')
        if index['unit'] != unit or type(index['epoch']) is not int or index['epoch'] != epoch:
            raise ValueError('the archive names another unit or epoch')
        directories, files = index['directories'], index['files']
        if not isinstance(directories, list) or not isinstance(files, list) or len(directories) + len(files) > MAX_ENTRIES:
            raise ValueError('invalid number of entries')
        for row in files:
            if not isinstance(row, list) or [type(field) for field in row] != [str, int, bool] or row[1] < 0:
                raise ValueError('invalid file entry')
        paths = [row[0] for row in files]
        for path in [*directories, *paths]:
            if not isinstance(path, str) or '\0' in path or {'', '.', '..'} & set(path.split('/')) or path.count('/') >= MAX_DEPTH:
                raise ValueError('unsafe path')
            if path != DATABASE and (SKIPPED.fullmatch(path) or not DURABLE.fullmatch(path)):
                raise ValueError('unsupported path')
        if DATABASE not in paths or DATABASE in directories or len({*directories, *paths}) != len(directories) + len(files):
            raise ValueError('missing database or repeated path')
        expected = source.tell() + 2 * BLOCK
        expected += sum(len(_header(*row)) + row[1] + -row[1] % BLOCK for row in files)
        if expected != os.fstat(source.fileno()).st_size:
            raise ValueError('the archive size does not match its index')
    except (ValueError, OverflowError, RecursionError, tarfile.TarError) as error:
        raise SnapshotRefused(f'invalid unit archive: {error}') from error
    return index, raw


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _private_directory(root, path):
    """Create a directory and its missing parents. Path.mkdir would apply the mode to the last one only."""
    for part in path.split('/'):
        root /= part
        root.mkdir(mode=0o700, exist_ok=True)


def _sync(target):
    target.flush()
    os.fsync(target.fileno())


def _members(source, index):
    """Yield every file entry with the source at its content, which the caller must consume.

    Every tar header must be the one that its index entry produces.
    """
    for path, size, executable in index['files']:
        header = _header(path, size, executable)
        if source.read(len(header)) != header:
            raise SnapshotRefused('invalid unit archive: a member does not match the index')
        yield path, size, executable
        if source.read(-size % BLOCK) != _padding(size):
            raise SnapshotRefused('invalid unit archive: invalid padding')
    if source.read(2 * BLOCK + 1) != bytes(2 * BLOCK):
        raise SnapshotRefused('invalid unit archive: invalid end')


def _check_archived_database(database):
    try:
        with contextlib.closing(sqlite3.connect(f'{database.as_uri()}?mode=ro', uri=True)) as connection:
            if connection.execute('PRAGMA journal_mode').fetchone() != ('delete',):
                raise SnapshotRefused('the restored database expects a write-ahead log')
            _check_database(connection)
    except sqlite3.Error as error:
        raise SnapshotRefused(f'the restored database cannot be read: {error}') from error


def check_archive(archive, unit, epoch, scratch):
    """Verify an archive that another machine built, as a restore would. Only its database is written out.

    The other files stay packed, because names that differ in case only cannot be unpacked on every host.
    """
    with tempfile.TemporaryDirectory(prefix='.unit-check-', dir=scratch) as work:
        database = Path(work).resolve() / 'deerflow.db'
        with archive.open('rb') as source:
            index, _ = _read_index(source, unit, epoch)
            for path, size, _ in _members(source, index):
                if path == DATABASE:
                    with _create(database) as target:
                        _copy(source, target, size)
                else:
                    source.seek(size, os.SEEK_CUR)
        _check_archived_database(database)


def _unpack(archive, staging, unit, epoch):
    """Write an archive below a new private directory."""
    with archive.open('rb') as source:
        index, raw = _read_index(source, unit, epoch)
        staging.mkdir(mode=0o700)
        with _create(staging / INDEX) as target:
            target.write(raw)
            _sync(target)
        volume = staging / 'unit'
        volume.mkdir(mode=0o700)
        for path in index['directories']:
            _private_directory(volume, path)
        for path, size, executable in _members(source, index):
            _private_directory(volume, path.rpartition('/')[0])
            with _create(volume / path, executable) as target:
                _copy(source, target, size)
                _sync(target)
    _check_archived_database(volume / DATABASE)
    for directory, _, _ in os.walk(staging):
        sync_directory(directory)


def stage_unit(snapshots, unit, epoch, work, expected=None):
    """Download, verify and unpack a snapshot in a private directory. Returns the manifest and the directory with `snapshot.json` and `unit/`."""
    archive, staging = work / 'snapshot.tar', work / 'staging'
    manifest = snapshots.restore(epoch, archive)
    if expected not in (None, manifest):
        raise SnapshotRefused('the published manifest is not the expected one')
    _unpack(archive, staging, unit, epoch)
    return manifest, staging


def _write_marker(path, marker):
    with _create(path) as target:
        target.write(json.dumps(marker).encode())
        _sync(target)


def mark_generation(volume, unit, epoch):
    """Give a staged volume the boot marker of its epoch, which the archive leaves out.

    Only `unit_recovery.py` may call this, after control.db confirmed that no later boot exists. `restored_unit` writes the
    same content for a host that confirmed it. The `confirmed` of that boot was never recorded, so the marker has none.
    The boot guard compares `unit` and `issued` only.
    """
    _write_marker(volume / MARKER, {'unit': unit, 'issued': epoch})
    sync_directory(volume)


def move_into_place(staged, volume):
    """Move the finished unit to its place without replacing anything there.

    A plain rename replaces an empty directory. So claim the name first: `mkdir` fails if anything has it, and the
    rename then replaces only this claim, and only while it is empty.
    """
    try:
        volume.mkdir(mode=0o700)
    except FileExistsError:
        raise SnapshotRefused(f'{volume} appeared during the recovery') from None
    try:
        staged.rename(volume)
    except BaseException:
        with contextlib.suppress(OSError):
            volume.rmdir()
        raise
    sync_directory(volume.parent)


def _check_fresh(directory, own=()):
    """Refuse a volume that holds anything but the empty `lost+found` of a new filesystem and the names in `own`."""
    listing = _open_beneath(directory, '.', os.O_RDONLY | os.O_DIRECTORY)
    try:
        with os.scandir(listing) as entries:
            for entry in entries:
                if entry.name in own:
                    continue
                if entry.name != 'lost+found' or not entry.is_dir(follow_symlinks=False):
                    raise SnapshotRefused(f'the volume is not fresh: it has {entry.name!r}')
                _check_empty(directory, entry)
    finally:
        os.close(listing)


def _check_empty(directory, entry):
    """The filesystem creates `lost+found` for root. Only then may it be unreadable, because nobody else could have filled it."""
    try:
        found = _open_beneath(directory, entry.name, os.O_RDONLY | os.O_DIRECTORY)
    except PermissionError:
        if entry.stat(follow_symlinks=False).st_uid == 0:
            return
        raise
    try:
        if os.listdir(found):
            raise SnapshotRefused(f'the volume is not fresh: {entry.name!r} is not empty')
    finally:
        os.close(found)


@contextlib.contextmanager
def fresh_volume(root):
    """Lock an empty volume against another restore, without a change to it, and yield a descriptor of its root."""
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SnapshotRefused('another restore holds the volume') from None
        _check_fresh(directory)
        yield directory
    finally:
        os.close(directory)


@contextlib.contextmanager
def _claimed_writer(directory):
    """Create and hold the writer lock of a volume that never had one."""
    try:
        writer = os.open(WRITER, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
    except FileExistsError:
        raise SnapshotRefused('the volume is not fresh: it has a writer lock') from None
    try:
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.pwrite(writer, f'{os.getpid()}\n'.encode(), 0)
        yield
    finally:
        os.ftruncate(writer, 0)
        os.close(writer)


def _stage_volume(root, directory, archive, unit, epoch):
    """Unpack beside the final place. From the first change on, the pending marker makes every boot and snapshot refuse.

    A failure here takes everything back, the marker last. So a volume that cannot be cleaned stays refused.
    """
    try:
        _check_fresh(directory, {WRITER})
    except BaseException:
        os.unlink(WRITER, dir_fd=directory)
        raise
    _write_marker(root / MARKER, PENDING)
    try:
        sync_directory(root)
        _unpack(archive, root / STAGING, unit, epoch)
    except BaseException:
        with contextlib.suppress(OSError):
            if os.path.lexists(root / STAGING):
                shutil.rmtree(root / STAGING)
            sync_directory(root)
            os.unlink(WRITER, dir_fd=directory)
            os.unlink(MARKER, dir_fd=directory)
            sync_directory(root)
        raise


def _check_installed(root, directory, index):
    _check_archived_database(root / DATABASE)
    files, directories = _scan(directory)
    rows = sorted([path, signature[3], bool(signature[2] & stat.S_IXUSR)] for path, signature in files.items())
    if rows != sorted(index['files']) or not set(index['directories']) <= set(directories):
        raise SnapshotRefused('the installed files do not match the archive')


@contextlib.contextmanager
def restored_unit(root, directory, archive, unit, epoch, scratch):
    """Install an archive in the volume that `fresh_volume` yielded as `directory`. Its writer lock is held until the block ends.

    The block starts only after everything is durable and checked. The real marker is the last write. An error after the
    first move leaves the volume refused; it must be discarded, because nothing here deletes a unit at its final place.
    """
    root = Path(root).absolute()
    check_archive(archive, unit, epoch, scratch)
    with _claimed_writer(directory):
        _stage_volume(root, directory, archive, unit, epoch)
        staging = root / STAGING
        index = json.loads((staging / INDEX).read_bytes())
        for staged in sorted((staging / 'unit').iterdir()):
            move_into_place(staged, root / staged.name)
        (staging / INDEX).unlink()
        (staging / 'unit').rmdir()
        staging.rmdir()
        sync_directory(root)
        _check_installed(root, directory, index)
        replacement = root / f'{MARKER}-{secrets.token_hex(16)}'
        _write_marker(replacement, {'unit': unit, 'issued': epoch})
        replacement.replace(root / MARKER)
        sync_directory(root)
        _check_marker(directory, unit, epoch)
        yield


def restore_unit(snapshots, unit, epoch, destination):
    """Restore a snapshot into a directory that does not exist yet. The result has no boot marker, permit or lock file."""
    _check_identity(snapshots, unit, epoch)
    destination = Path(os.path.abspath(destination))
    parent = destination.parent.resolve(strict=True)
    destination = parent / destination.name
    if os.path.lexists(destination):
        raise FileExistsError(f'{destination} already exists')
    for ancestor in (parent, *parent.parents):
        if any(os.path.lexists(ancestor / name) for name in LIVE):
            raise SnapshotRefused(f'{ancestor} holds live state; choose a destination outside it')
    with tempfile.TemporaryDirectory(prefix='.unit-restore-', dir=parent) as work:
        manifest, staging = stage_unit(snapshots, unit, epoch, Path(work))
        destination.mkdir(mode=0o700)
        try:
            staging.rename(destination)
        except BaseException:
            destination.rmdir()
            raise
        sync_directory(parent)
    return manifest


def command_line():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    publishing = commands.add_parser('publish', help='archive and publish the durable data of a stopped unit')
    publishing.add_argument('--root', type=Path, required=True, help='the unit root, or the mounted volume of the unit')
    publishing.add_argument('--scratch', type=Path, required=True, help='a directory outside the unit with room for two copies')
    publishing.add_argument('--writer-stopped', action='store_true',
                            help='your statement that no Gateway or sandbox writes this volume, and none starts until the command ends')
    restoring = commands.add_parser('restore', help='restore a snapshot into a new staging directory')
    restoring.add_argument('--destination', type=Path, required=True, help='a path that does not exist, outside all live state')
    for command in (publishing, restoring):
        command.add_argument('--unit', required=True, help='the 32 hex digits of the registration')
        command.add_argument('--epoch', type=int, required=True)
        command.add_argument('--bucket', required=True)
        command.add_argument('--prefix', required=True, help='bots/<unit>/')
        command.add_argument('--endpoint', help='an HTTPS or loopback S3-compatible service')
    return parser


def main(arguments=None):
    options = command_line().parse_args(arguments)
    for ending in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(ending, lambda number, frame: sys.exit(128 + number))
    try:
        if options.command == 'publish' and not options.writer_stopped:
            raise SnapshotRefused('publish needs --writer-stopped: confirm that nothing writes this volume')
        snapshots = Snapshots(options.bucket, options.prefix, options.endpoint)
        if options.command == 'publish':
            result = publish_unit(snapshots, options.root, options.unit, options.epoch, options.scratch)
        else:
            result = restore_unit(snapshots, options.unit, options.epoch, options.destination)
    except (OSError, ValueError, RuntimeError) as error:
        sys.exit(f'unit_snapshot: {error}')
    print(json.dumps(result, indent=1))


if __name__ == '__main__':
    main()
