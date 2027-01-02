"""The archive of one unit: which files it holds, and how it is built, checked and unpacked. See SNAPSHOTS.md.

This knows no lock, no boot marker and no bucket. The caller makes sure that nothing writes the unit.
"""
import contextlib
import json
import os
import re
import sqlite3
import stat
import tarfile
import tempfile
from pathlib import Path

from bot_host.snapshots.object_store import CHUNK, MAX_ARCHIVE

FORMAT = 1
BLOCK = tarfile.BLOCKSIZE
INDEX = 'snapshot.json'
DATABASE = 'db/deerflow.db'
WAL = DATABASE + '-wal'
MAX_ENTRIES = 100_000
MAX_INDEX = 32 * 1024 ** 2
MAX_DEPTH = 64
USER = 'home/users/[A-Za-z0-9_-]+'
THREAD = USER + '/threads/[A-Za-z0-9~_-][^/]*'
DURABLE = re.compile(
    rf'home/\.user-thread-directories-v1|{USER}/(memory\.json|USER\.md|agents/[A-Za-z0-9_-]+/(facts|\.metadata)/.+)|{THREAD}/user-data/.+',
    re.DOTALL)
SKIPPED = re.compile(
    r'lost\+found|\.writer|\.generation(-[0-9a-f]{32})?|\.permit|\.unit-runtime|unit\.yaml|db/deerflow\.db-shm'
    r'|home/(\.jwt_secret|\.credentials_key|\.retrieval|skills_view|\.skills_view\.projection\.lock|\.\.user-thread-directories-v1\.lock)'
    rf'|{USER}/(\.memory\.lock|skills_view|\.skills_view\.projection\.lock|(agents/[A-Za-z0-9_-]+/(facts|\.metadata)/(.+/)?)?\.[^/]+\.[0-9a-f]{{32}}\.tmp)'
    rf'|{USER}/agents/external/(config\.yaml|SOUL\.md|tmp[^/]+\.tmp)'  # unit/bot.py writes this definition again before each Run
    rf'|{THREAD}/(skills_view|subagent_skills_views|\.skills_view\.projection\.lock)')


class SnapshotRefused(RuntimeError):
    """The unit, the archive or the destination does not meet the conditions of a snapshot."""


def open_beneath(root, path, flags):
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


def _signature(info):
    return info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _scan(root):
    """The durable files with their state, and the durable directories. Every other file is refused by name."""
    files, directories, unknown, pending = {}, [], [], ['']
    seen = 0
    while pending:
        parent = pending.pop()
        descriptor = open_beneath(root, parent or '.', os.O_RDONLY | os.O_DIRECTORY)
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
    with os.fdopen(open_beneath(root, path, os.O_RDONLY), 'rb') as source:
        if _signature(os.fstat(source.fileno())) != signature:
            raise SnapshotRefused(f'{path!r} changed during the snapshot')
        _copy(source, target, signature[3])


def create(path, executable=False):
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
            with create(work / Path(path).name) as target:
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


def build(root, unit, epoch, work):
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
    with create(archive) as target:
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


def sync(target):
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
                    with create(database) as target:
                        _copy(source, target, size)
                else:
                    source.seek(size, os.SEEK_CUR)
        _check_archived_database(database)


def unpack(archive, staging, unit, epoch):
    """Write an archive below a new private directory."""
    with archive.open('rb') as source:
        index, raw = _read_index(source, unit, epoch)
        staging.mkdir(mode=0o700)
        with create(staging / INDEX) as target:
            target.write(raw)
            sync(target)
        volume = staging / 'unit'
        volume.mkdir(mode=0o700)
        for path in index['directories']:
            _private_directory(volume, path)
        for path, size, executable in _members(source, index):
            _private_directory(volume, path.rpartition('/')[0])
            with create(volume / path, executable) as target:
                _copy(source, target, size)
                sync(target)
    _check_archived_database(volume / DATABASE)
    for directory, _, _ in os.walk(staging):
        sync_directory(directory)


def check_installed(root, directory, index):
    _check_archived_database(root / DATABASE)
    files, directories = _scan(directory)
    rows = sorted([path, signature[3], bool(signature[2] & stat.S_IXUSR)] for path, signature in files.items())
    if rows != sorted(index['files']) or not set(index['directories']) <= set(directories):
        raise SnapshotRefused('the installed files do not match the archive')
