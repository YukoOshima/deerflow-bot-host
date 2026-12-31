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
import stat
import sys
import tempfile
from pathlib import Path

from bot_host.snapshots.object_store import Snapshots
from bot_host.snapshots.unit_archive import (
    INDEX,
    SnapshotRefused,
    build,
    check_archive,
    check_installed,
    create,
    open_beneath,
    sync,
    sync_directory,
    unpack,
)

MAX_MARKER = 512
UNIT = re.compile('[0-9a-f]{32}')
WRITER = '.writer'
MARKER = '.generation'
STAGING = '.restoring'
PENDING = {'unit': None, 'issued': 0}
LIVE = ('.writer', '.generation', '.permit', '.control.lock', 'control.db')


def _check_identity(snapshots, unit, epoch):
    if not isinstance(unit, str) or not UNIT.fullmatch(unit):
        raise SnapshotRefused('expected a unit identity of 32 hex digits')
    if type(epoch) is not int or epoch <= 0:
        raise SnapshotRefused('expected a positive epoch')
    if snapshots.prefix != f'bots/{unit}/':
        raise SnapshotRefused(f'the snapshot prefix of this unit is bots/{unit}/')


def _check_marker(root, unit, epoch):
    with os.fdopen(open_beneath(root, '.generation', os.O_RDONLY), 'rb') as stream:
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
            writer = open_beneath(directory, '.writer', os.O_RDWR)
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


@contextlib.contextmanager
def archived_unit(root, unit, epoch, scratch):
    """Archive a stopped unit in a private temporary directory. Its locks are held until the block ends."""
    root, scratch = Path(root).resolve(strict=True), Path(scratch).resolve(strict=True)
    if scratch.is_relative_to(root):
        raise SnapshotRefused('the scratch directory must be outside the unit')
    with _stopped_unit(root, unit, epoch) as directory, tempfile.TemporaryDirectory(prefix='.unit-snapshot-', dir=scratch) as work:
        yield build(directory, unit, epoch, Path(work))


def publish_unit(snapshots, root, unit, epoch, scratch):
    """Archive a stopped unit and publish it, with its locks held throughout."""
    _check_identity(snapshots, unit, epoch)
    with archived_unit(root, unit, epoch, scratch) as archive:
        return snapshots.publish(epoch, archive)


def stage_unit(snapshots, unit, epoch, work, expected=None):
    """Download, verify and unpack a snapshot in a private directory. Returns the manifest and the directory with `snapshot.json` and `unit/`."""
    archive, staging = work / 'snapshot.tar', work / 'staging'
    manifest = snapshots.restore(epoch, archive)
    if expected not in (None, manifest):
        raise SnapshotRefused('the published manifest is not the expected one')
    unpack(archive, staging, unit, epoch)
    return manifest, staging


def _write_marker(path, marker):
    with create(path) as target:
        target.write(json.dumps(marker).encode())
        sync(target)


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
    listing = open_beneath(directory, '.', os.O_RDONLY | os.O_DIRECTORY)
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
        found = open_beneath(directory, entry.name, os.O_RDONLY | os.O_DIRECTORY)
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
        unpack(archive, root / STAGING, unit, epoch)
    except BaseException:
        with contextlib.suppress(OSError):
            if os.path.lexists(root / STAGING):
                shutil.rmtree(root / STAGING)
            sync_directory(root)
            os.unlink(WRITER, dir_fd=directory)
            os.unlink(MARKER, dir_fd=directory)
            sync_directory(root)
        raise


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
        check_installed(root, directory, index)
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
