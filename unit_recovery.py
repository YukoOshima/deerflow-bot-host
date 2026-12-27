"""Put the missing unit of a stopped `process` host back from its last recorded idle snapshot. See SNAPSHOTS.md.

`inspect` lists every reason against it and changes nothing. `recover` never replaces a unit and never writes control.db:
the next host verifies the owner and issues the next epoch as for any other wake.
"""
import argparse
import json
import os
import signal
import sqlite3
import sys
import tempfile
from contextlib import closing, contextmanager, suppress
from pathlib import Path

from object_store import Snapshots
from runtime import exclusive
from unit_snapshot import SnapshotRefused, mark_generation, stage_unit, sync_directory

MAX_LOGIN = 4096


@contextmanager
def held(path, message):
    try:
        lock = exclusive(path)
    except BlockingIOError:
        raise SnapshotRefused(message) from None
    with lock:
        yield


@contextmanager
def open_ledger(root):
    """Read control.db only. `Control` would migrate the file and end boots, so it is not used here."""
    with closing(sqlite3.connect(f'{(root / "control.db").as_uri()}?mode=ro', uri=True)) as connection:
        connection.row_factory = sqlite3.Row
        yield connection


def read_ledger(root, bot):
    """What control.db says about the Bot."""
    with open_ledger(root) as connection:
        row = connection.execute('''
            SELECT bots.deleting, bots.boot, bots.tail, bots.imported, bots.ack, generations.unit, issued, confirmed,
                snapshots.unit AS stored_unit, bucket, endpoint, epoch, manifest, snapshots.tail AS stored_tail,
                EXISTS(SELECT 1 FROM cloud_units WHERE cloud_units.bot=bots.bot) AS cloud,
                (SELECT count(*) FROM mail WHERE mail.bot=bots.bot AND seq>bots.ack AND seq<=bots.tail AND run_id IS NULL
                    AND admission_revision IS NULL AND shutdown_run IS NULL AND reply IS NULL) AS waiting
            FROM bots LEFT JOIN generations USING(bot) LEFT JOIN snapshots USING(bot) WHERE bots.bot=?''', (bot,)).fetchone()
    if not row:
        raise SnapshotRefused('unknown Bot')
    return dict(row)


def ledger_blockers(row):
    if row['cloud']:
        return ['the Bot belongs to a cloud host']
    return continuity_blockers(row)


def continuity_blockers(row):
    """The snapshot must hold everything that the Bot ever did. Mail that no boot has seen yet may wait."""
    if row['epoch'] is None or row['manifest'] is None:
        return ['no snapshot is recorded for the Bot']
    checks = {
        'the Bot is being deleted': row['deleting'],
        'a boot of the Bot did not end': row['boot'] is not None,
        'the snapshot belongs to another registration': row['stored_unit'] != row['unit'],
        f'the last boot is epoch {row["issued"]}, confirmed {row["confirmed"]}, but the snapshot is epoch {row["epoch"]}':
            not row['epoch'] == row['issued'] == row['confirmed'],
        'the Bot worked on messages after the snapshot': not row['stored_tail'] == row['imported'] == row['ack'],
        'the queue is not intact': row['waiting'] != row['tail'] - row['ack'],
    }
    return [message for message, blocked in checks.items() if blocked]


def has_login(path):
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
            login = json.loads(stream.read(MAX_LOGIN))
    except (OSError, ValueError, RecursionError):
        return False
    return isinstance(login, dict) and all(isinstance(login.get(name), str) and login[name] for name in ('email', 'password'))


def local_blockers(volume):
    existing = [f'{volume} exists; an existing unit is never replaced'] if os.path.lexists(volume) else []
    return existing + host_file_blockers(volume)


def host_file_blockers(volume):
    scratch = volume.with_suffix('.snapshot')
    checks = {
        'the host has no usable login for the account in the snapshot, so the next boot would fail': not has_login(volume.with_suffix('.login')),
        f'{scratch} is not a directory': os.path.lexists(scratch) and (scratch.is_symlink() or not scratch.is_dir()),
    }
    return [message for message, blocked in checks.items() if blocked]


def storage_blockers(snapshots, row):
    """Objects of a later epoch prove that control.db is older than the Bot, for example after a restored backup."""
    try:
        if snapshots.published(row['epoch']) != json.loads(row['manifest']):
            return ['the published manifest is missing or is not the recorded one']
        if later := sorted(epoch for epoch in snapshots.epochs() if epoch > row['epoch']):
            return [f'the bucket has objects of later epochs, such as {later[0]}; control.db is out of date']
    except (RuntimeError, ValueError) as error:
        return [str(error)]
    return []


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
        with suppress(OSError):
            volume.rmdir()
        raise
    sync_directory(volume.parent)


@contextmanager
def private_work(volume):
    """A private temporary directory beside the unit. It is gone at the end, whatever the outcome."""
    scratch = volume.with_suffix('.snapshot')
    scratch.mkdir(mode=0o700, exist_ok=True)
    try:
        with tempfile.TemporaryDirectory(prefix='.unit-recovery-', dir=scratch) as work:
            yield Path(work)
    finally:
        with suppress(OSError):
            scratch.rmdir()


@contextmanager
def locked_unit(root, bot):
    """Lock out every host and publisher, and yield the resolved state directory, the ledger row and the unit path."""
    root = Path(root).resolve(strict=True)
    if not (root / 'control.db').is_file():
        raise SnapshotRefused(f'no control ledger in {root}')
    with held(root / '.control.lock', 'the host is running; stop it first'):
        row = read_ledger(root, bot)
        volume = root / 'units' / bot
        if not volume.parent.is_dir():
            raise SnapshotRefused(f'{volume.parent} is missing, and the logins of the units with it')
        with held(volume.with_suffix('.lock'), 'another process holds the unit'):
            yield root, row, volume


@contextmanager
def examined(root, bot):
    """Yield the ledger row, the unit path, its storage and the reasons against a recovery, with the locks held."""
    with locked_unit(root, bot) as (_state, row, volume):
        blockers = ledger_blockers(row) + local_blockers(volume)
        snapshots = None
        if not blockers:
            snapshots = Snapshots(row['bucket'], f'bots/{row["unit"]}/', row['endpoint'])
            blockers = storage_blockers(snapshots, row)
        yield row, volume, snapshots, blockers


def inspect(root, bot):
    with examined(root, bot) as (row, _, _, blockers):
        return {'bot': bot, 'unit': row['unit'], 'epoch': row['epoch'], 'waiting': row['waiting'],
                'ready': not blockers, 'blockers': blockers}


def recover(root, bot, unit, epoch, writer_stopped):
    """Stage and verify the unit beside its place, then move it there as a whole."""
    if not writer_stopped:
        raise SnapshotRefused('recover needs --writer-stopped: confirm that nothing writes the lost unit or a copy of it')
    with examined(root, bot) as (row, volume, snapshots, blockers):
        if blockers:
            raise SnapshotRefused('; '.join(blockers))
        if (unit, epoch) != (row['unit'], row['epoch']):
            raise SnapshotRefused('that unit and epoch are not the recorded ones; inspect again')
        with private_work(volume) as work:
            _, staging = stage_unit(snapshots, unit, epoch, work, json.loads(row['manifest']))
            staged = staging / 'unit'
            mark_generation(staged, unit, epoch)
            move_into_place(staged, volume)
        return {'bot': bot, 'unit': unit, 'epoch': epoch, 'waiting': row['waiting'], 'recovered': str(volume)}


def command_line():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True, help='the state directory of the stopped host')
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('inspect', help='list what stands against a recovery').add_argument('bot')
    recovering = commands.add_parser('recover', help='put the missing unit back')
    recovering.add_argument('bot')
    recovering.add_argument('--unit', required=True, help='the unit that inspect shows')
    recovering.add_argument('--epoch', type=int, required=True, help='the epoch that inspect shows')
    recovering.add_argument('--writer-stopped', action='store_true',
                            help='your statement that no process writes the lost unit, wherever its files are now')
    return parser


def main(arguments=None):
    os.umask(0o077)
    options = command_line().parse_args(arguments)
    for ending in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(ending, lambda number, frame: sys.exit(128 + number))
    try:
        if options.command == 'inspect':
            result = inspect(options.root, options.bot)
        else:
            result = recover(options.root, options.bot, options.unit, options.epoch, options.writer_stopped)
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
        sys.exit(f'unit recovery: {error}')
    print(json.dumps(result, indent=1))
    if not result.get('ready', True):
        sys.exit(1)


if __name__ == '__main__':
    main()
