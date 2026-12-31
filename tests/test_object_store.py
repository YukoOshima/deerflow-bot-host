import fcntl
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tarfile
from contextlib import closing, contextmanager
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock

import pytest
from deerflow.persistence.sqlite_durability import apply_sqlite_synchronous
from sqlalchemy import create_engine

from bot_host.snapshots import object_store, unit_archive, unit_snapshot
from bot_host.snapshots.object_store import SnapshotConflict, Snapshots
from bot_host.snapshots.unit_snapshot import SnapshotRefused, publish_unit, restore_unit
from bot_host.units.runtime import ROOT
from unit import items


@pytest.mark.parametrize('prefix', ['', '/', '/cell/', 'cell', 'cell//', 'cell/../', './', '  /'])
def test_requires_dedicated_prefix(prefix):
    with pytest.raises(ValueError):
        Snapshots('snapshots', prefix)


def test_requires_bucket_and_secure_endpoint():
    with pytest.raises(ValueError):
        Snapshots('', 'cell/')
    with pytest.raises(ValueError):
        Snapshots('snapshots', 'cell/', 'http://example.com')
    assert Snapshots('snapshots', 'cell/', 'http://localhost:9000').prefix == 'cell/'


@pytest.mark.parametrize('page', [{}, {'IsTruncated': True}, {'IsTruncated': False, 'Uploads': [{'Key': 'cell2/file', 'UploadId': 'other'}]}])
def test_untrusted_inventory_blocks_cleanup(page):
    store = Snapshots('snapshots', 'cell/')
    store.client = Mock()
    store.client.get_paginator.return_value.paginate.return_value = [page]
    with pytest.raises(RuntimeError, match='inventory'):
        store.purge()
    store.client.abort_multipart_upload.assert_not_called()
    store.client.delete_objects.assert_not_called()


@pytest.fixture
def store(monkeypatch):
    moto = pytest.importorskip('moto')
    monkeypatch.setenv('AWS_DEFAULT_REGION', 'us-east-1')
    monkeypatch.setenv('AWS_IGNORE_CONFIGURED_ENDPOINT_URLS', 'true')
    with moto.mock_aws():
        snapshots = Snapshots('snapshots', 'bots/heron/')
        snapshots.client.create_bucket(Bucket=snapshots.bucket)
        yield snapshots


@pytest.mark.parametrize('status', [None, 'Enabled', 'Suspended'])
def test_purge_only_own_versions_markers_and_uploads(store, status):
    client = store.client
    neighbor = Snapshots(store.bucket, 'bots/heron2/')
    if status:
        client.put_bucket_versioning(Bucket=store.bucket, VersioningConfiguration={'Status': 'Enabled'})
    for target in (store, neighbor):
        key = target.prefix + 'nested/snapshot'
        for body in (b'first', b'second'):
            client.put_object(Bucket=store.bucket, Key=key, Body=body)
        if status != 'Suspended':
            client.delete_object(Bucket=store.bucket, Key=key)
        client.create_multipart_upload(Bucket=store.bucket, Key=key)
    if status == 'Suspended':
        client.put_bucket_versioning(Bucket=store.bucket, VersioningConfiguration={'Status': status})
    for target in (store, neighbor):
        client.put_object(Bucket=store.bucket, Key=target.prefix, Body=b'')
    untouched = neighbor.residue()
    assert len(store.residue()) == len(untouched) >= 2
    if status == 'Enabled':
        assert len(untouched) == 5
    store.purge()
    store.purge()
    assert store.residue() == []
    assert neighbor.residue() == untouched


def test_partial_delete_and_silent_failure(store, monkeypatch):
    store.client.put_object(Bucket=store.bucket, Key=store.prefix + 'file', Body=b'data')
    delete = store.client.delete_objects
    failed = Mock(return_value={'Errors': [{'Code': 'AccessDenied'}]})
    monkeypatch.setattr(store.client, 'delete_objects', failed)
    with pytest.raises(RuntimeError, match='cleanup failed'):
        store.purge()
    assert failed.call_count == 3
    failed.return_value = {}
    with pytest.raises(RuntimeError, match='left residue'):
        store.purge()
    monkeypatch.setattr(store.client, 'delete_objects', delete)
    store.purge()
    assert not store.residue()


def test_paginated_unversioned_fallback_and_batch_limit():
    store = Snapshots('snapshots', 'cell/')
    store.client = Mock()
    empty = {'IsTruncated': False}
    first = {'IsTruncated': True, 'Contents': [{'Key': f'cell/{index}'} for index in range(1000)]}
    last = {'IsTruncated': False, 'Contents': [{'Key': 'cell/last'}]}
    store.client.get_paginator.return_value.paginate.side_effect = [[empty], [empty], [first, last], [empty], [empty], [empty]]
    store.client.delete_objects.return_value = {}
    store.purge()
    batches = [call.kwargs['Delete']['Objects'] for call in store.client.delete_objects.call_args_list]
    assert list(map(len, batches)) == [1000, 1]
    assert batches[-1] == [{'Key': 'cell/last'}]


ARCHIVE = b'closed archive ' * 40


@pytest.fixture
def archive(tmp_path, monkeypatch):
    monkeypatch.setattr(object_store, 'CHUNK', 64)
    path = tmp_path / 'source.tar'
    path.write_bytes(ARCHIVE)
    return path


def other_archive(tmp_path):
    path = tmp_path / 'other.tar'
    path.write_bytes(b'other content')
    return path


def keys(store):
    return [entry.removeprefix('object:' + store.prefix) for entry in store.residue()]


def service_error(status, code):
    from botocore.exceptions import ClientError
    return ClientError({'Error': {'Code': code}, 'ResponseMetadata': {'HTTPStatusCode': status}}, 'PutObject')


def intercept(store, monkeypatch, operation, action):
    """Call action(original, arguments) in place of one S3 operation."""
    original = getattr(store.client, operation)
    monkeypatch.setattr(store.client, operation, lambda **arguments: action(original, arguments))


def assert_nothing_restored(store, epoch, tmp_path, message):
    before = sorted(tmp_path.iterdir())
    with pytest.raises(RuntimeError, match=message):
        store.restore(epoch, tmp_path / 'restored.tar')
    assert sorted(tmp_path.iterdir()) == before


def test_publish_reads_back_before_manifest_and_restores(store, archive, tmp_path, monkeypatch):
    calls = []

    def record(operation):
        def action(original, arguments):
            calls.append((operation, arguments['Key'].rpartition('/')[2].partition('-')[0]))
            return original(**arguments)
        intercept(store, monkeypatch, operation, action)

    record('put_object')
    record('get_object')
    manifest = store.publish(7, archive)
    assert calls == [('get_object', 'MANIFEST'), ('put_object', 'payload'), ('get_object', 'payload'),
                     ('put_object', 'MANIFEST'), ('get_object', 'MANIFEST')]
    assert manifest == {'epoch': 7, 'payload': manifest['payload'], 'sha256': sha256(ARCHIVE).hexdigest(), 'size': len(ARCHIVE)}
    assert sorted(keys(store)) == ['epochs/7/MANIFEST', f'epochs/7/payload-{manifest["payload"]}']
    destination = tmp_path / 'restored.tar'
    assert store.restore(7, destination) == manifest
    assert destination.read_bytes() == ARCHIVE
    assert destination.stat().st_mode & 0o777 == 0o600 and destination.stat().st_nlink == 1
    assert sorted(path.name for path in tmp_path.iterdir()) == ['restored.tar', 'source.tar']


def test_transfers_are_streamed_in_bounded_chunks(store, archive, tmp_path, monkeypatch):
    amounts = []

    def tracked(original, arguments):
        response = original(**arguments)
        read = response['Body'].read
        response['Body'].read = lambda amount=None: amounts.append(amount) or read(amount)
        return response

    def upload(original, arguments):
        assert isinstance(arguments['Body'], bytes) == arguments['Key'].endswith('/MANIFEST')
        return original(**arguments)

    intercept(store, monkeypatch, 'get_object', tracked)
    intercept(store, monkeypatch, 'put_object', upload)
    store.publish(1, archive)
    store.restore(1, tmp_path / 'restored.tar')
    assert set(amounts) == {64, object_store.MAX_MANIFEST + 1}
    assert amounts.count(64) > 2 * len(ARCHIVE) // 64


def test_retry_is_idempotent_and_conflict_never_overwrites(store, archive, tmp_path):
    first = store.publish(1, archive)
    before = store.residue()
    assert store.publish(1, archive) == first
    with pytest.raises(SnapshotConflict):
        store.publish(1, other_archive(tmp_path))
    assert store.residue() == before
    second = store.publish(2, tmp_path / 'other.tar')
    assert second['payload'] != first['payload']
    store.restore(1, tmp_path / 'first')
    store.restore(2, tmp_path / 'second')
    assert (tmp_path / 'first').read_bytes() == ARCHIVE
    assert (tmp_path / 'second').read_bytes() == b'other content'


@pytest.mark.parametrize('identical', [True, False])
def test_concurrent_publication_has_one_winner(store, archive, tmp_path, monkeypatch, identical):
    rival = Snapshots(store.bucket, store.prefix)
    rival_source = archive if identical else other_archive(tmp_path)
    winners = []

    def race(original, arguments):
        if arguments['Key'].endswith('/MANIFEST'):
            winners.append(rival.publish(3, rival_source))
        return original(**arguments)

    intercept(store, monkeypatch, 'put_object', race)
    if identical:
        assert store.publish(3, archive) == winners[0]
    else:
        with pytest.raises(SnapshotConflict):
            store.publish(3, archive)
    assert len(winners) == 1 and len(store.residue()) == 3
    assert store.restore(3, tmp_path / 'restored.tar') == winners[0]
    assert (tmp_path / 'restored.tar').read_bytes() == rival_source.read_bytes()


@pytest.mark.parametrize('failure', ['timeout', 'precondition'])
@pytest.mark.parametrize('lost', ['MANIFEST', 'payload'])
def test_lost_response_after_commit(store, archive, tmp_path, monkeypatch, lost, failure):
    error = TimeoutError('lost') if failure == 'timeout' else service_error(412, 'PreconditionFailed')

    def lose(original, arguments):
        original(**arguments)
        if lost in arguments['Key']:
            raise error

    with monkeypatch.context() as patch:
        intercept(store, patch, 'put_object', lose)
        if lost == 'payload' and failure == 'timeout':
            with pytest.raises(RuntimeError, match='cannot upload'):
                store.publish(1, archive)
            assert 'epochs/1/MANIFEST' not in keys(store)
        else:
            store.publish(1, archive)
    manifest = store.publish(1, archive)
    assert store.restore(1, tmp_path / 'restored.tar') == manifest


@pytest.mark.parametrize('conflicts', [2, 3])
def test_conditional_conflict_is_retried_within_a_bound(store, archive, monkeypatch, conflicts):
    attempts = []

    def conflict(original, arguments):
        if arguments['Key'].endswith('/MANIFEST'):
            attempts.append(arguments['IfNoneMatch'])
            if len(attempts) <= conflicts:
                raise service_error(409, 'ConditionalRequestConflict')
        return original(**arguments)

    intercept(store, monkeypatch, 'put_object', conflict)
    if conflicts == 2:
        assert store.publish(1, archive)['epoch'] == 1
    else:
        with pytest.raises(RuntimeError, match='cannot confirm'):
            store.publish(1, archive)
        assert 'epochs/1/MANIFEST' not in keys(store)
    assert attempts == ['*'] * 3


@pytest.mark.parametrize('damage', [lambda raw: raw[:-1], lambda raw: raw + b'x', lambda raw: b'X' + raw[1:]])
def test_damaged_payload_is_never_published_or_restored(store, archive, tmp_path, monkeypatch, damage):
    def corrupt(original, arguments):
        if '/payload-' in arguments['Key']:
            arguments = {'Bucket': arguments['Bucket'], 'Key': arguments['Key'], 'Body': damage(ARCHIVE)}
        return original(**arguments)

    with monkeypatch.context() as patch:
        intercept(store, patch, 'put_object', corrupt)
        with pytest.raises(RuntimeError, match='does not match'):
            store.publish(1, archive)
    assert [key.partition('-')[0] for key in keys(store)] == ['epochs/1/payload']
    assert_nothing_restored(store, 1, tmp_path, 'no published snapshot')
    manifest = store.publish(1, archive)
    store.client.put_object(Bucket=store.bucket, Key=store._payload_key(manifest), Body=damage(ARCHIVE))
    assert_nothing_restored(store, 1, tmp_path, 'does not match')
    with pytest.raises(RuntimeError, match='does not match'):
        store.publish(1, archive)


def test_interrupted_and_missing_payload_leave_no_destination(store, archive, tmp_path, monkeypatch):
    manifest = store.publish(1, archive)

    def interrupt(original, arguments):
        response = original(**arguments)
        if '/payload-' in arguments['Key']:
            response['Body'].read = Mock(side_effect=[ARCHIVE[:64], TimeoutError('stalled')])
        return response

    with monkeypatch.context() as patch:
        intercept(store, patch, 'get_object', interrupt)
        assert_nothing_restored(store, 1, tmp_path, 'cannot read the snapshot payload')
    store.client.delete_object(Bucket=store.bucket, Key=store._payload_key(manifest))
    assert_nothing_restored(store, 1, tmp_path, 'cannot read the snapshot payload')


VALID = {'epoch': 1, 'payload': 'a' * 32, 'sha256': 'b' * 64, 'size': 5}


@pytest.mark.parametrize('raw', [
    b'', b'null', b'[]', b'{', b'\xff', b'[' * 1000, b' ' * 2000,
    json.dumps(VALID).encode(),
    b'{"epoch":2,' + json.dumps(VALID, separators=(',', ':')).encode()[1:],
    {**VALID, 'extra': 1},
    {'epoch': 1, 'payload': 'a' * 32, 'size': 5},
    {**VALID, 'epoch': 2}, {**VALID, 'epoch': True}, {**VALID, 'epoch': 1.0}, {**VALID, 'epoch': '1'},
    {**VALID, 'size': 0}, {**VALID, 'size': -1}, {**VALID, 'size': True}, {**VALID, 'size': object_store.MAX_ARCHIVE + 1},
    {**VALID, 'sha256': 'B' * 64}, {**VALID, 'sha256': 'b' * 63}, {**VALID, 'sha256': None},
    {**VALID, 'payload': '../../../heron2/epochs/1/payload-' + 'a' * 32}, {**VALID, 'payload': 'a' * 32 + '\n'},
    {**VALID, 'payload': 'bots/heron2/file'}, {**VALID, 'payload': ['a' * 32]},
])
def test_malformed_manifest_blocks_restore_and_publish(archive, tmp_path, raw):
    body = raw if isinstance(raw, bytes) else json.dumps(raw, sort_keys=True, separators=(',', ':')).encode()
    store = Snapshots('snapshots', 'bots/heron/')
    store.client = Mock()
    store.client.get_object.side_effect = lambda **arguments: {'Body': BytesIO(body)}
    assert_nothing_restored(store, 1, tmp_path, 'invalid snapshot manifest')
    with pytest.raises(RuntimeError, match='invalid snapshot manifest'):
        store.publish(1, archive)
    assert [(call[0], call.kwargs) for call in store.client.mock_calls] == [
        ('get_object', {'Bucket': 'snapshots', 'Key': 'bots/heron/epochs/1/MANIFEST'})] * 2


def test_unreadable_manifest_is_not_treated_as_absent(store, archive, tmp_path, monkeypatch):
    monkeypatch.setattr(store.client, 'get_object', Mock(side_effect=service_error(403, 'AccessDenied')))
    with pytest.raises(RuntimeError, match='cannot read the snapshot manifest'):
        store.publish(1, archive)
    assert_nothing_restored(store, 1, tmp_path, 'cannot read the snapshot manifest')
    assert store.residue() == []


def test_restore_keeps_an_existing_or_concurrently_created_destination(store, archive, tmp_path, monkeypatch):
    store.publish(1, archive)
    destination = tmp_path / 'restored.tar'
    destination.symlink_to(tmp_path / 'absent')
    with pytest.raises(FileExistsError):
        store.restore(1, destination)
    assert destination.is_symlink()
    destination.unlink()

    def create(original, arguments):
        if '/payload-' in arguments['Key']:
            destination.write_bytes(b'mine')
        return original(**arguments)

    intercept(store, monkeypatch, 'get_object', create)
    with pytest.raises(FileExistsError):
        store.restore(1, destination)
    assert destination.read_bytes() == b'mine'
    assert sorted(path.name for path in tmp_path.iterdir()) == ['restored.tar', 'source.tar']


@pytest.mark.parametrize('epoch', [0, -1, True, 1.0, '1', None, 2 ** 63])
def test_rejects_invalid_epoch(archive, tmp_path, epoch):
    store = Snapshots('snapshots', 'cell/')
    store.client = Mock()
    with pytest.raises(ValueError):
        store.publish(epoch, archive)
    with pytest.raises(ValueError):
        store.restore(epoch, tmp_path / 'restored.tar')
    assert not store.client.mock_calls


def test_rejects_unsuitable_sources_before_any_request(archive, tmp_path, monkeypatch):
    store = Snapshots('snapshots', 'cell/')
    store.client = Mock()
    (tmp_path / 'empty').touch()
    (tmp_path / 'link').symlink_to(archive)
    os.mkfifo(tmp_path / 'fifo')
    for name in ('empty', 'link', 'fifo', 'absent', '.'):
        with pytest.raises((ValueError, OSError)):
            store.publish(1, tmp_path / name)
    monkeypatch.setattr(object_store, 'MAX_ARCHIVE', len(ARCHIVE) - 1)
    with pytest.raises(ValueError):
        store.publish(1, archive)
    assert not store.client.mock_calls


def test_source_changed_after_hashing_is_not_published(store, archive, monkeypatch):
    def rewrite(original, arguments):
        if '/payload-' in arguments['Key']:
            archive.write_bytes(ARCHIVE.upper())
            arguments = {name: value for name, value in arguments.items() if name != 'ChecksumSHA256'}
        return original(**arguments)

    intercept(store, monkeypatch, 'put_object', rewrite)
    with pytest.raises(RuntimeError, match='does not match'):
        store.publish(1, archive)
    assert 'epochs/1/MANIFEST' not in keys(store)


@pytest.mark.parametrize('versioned', [False, True])
def test_purge_removes_snapshots_and_abandoned_work_only_here(store, archive, tmp_path, monkeypatch, versioned):
    client = store.client
    if versioned:
        client.put_bucket_versioning(Bucket=store.bucket, VersioningConfiguration={'Status': 'Enabled'})
    neighbor = Snapshots(store.bucket, 'bots/heron2/')
    kept = neighbor.publish(1, archive)
    manifest = store.publish(1, archive)

    def refuse(original, arguments):
        if arguments['Key'].endswith('/MANIFEST'):
            raise service_error(403, 'AccessDenied')
        return original(**arguments)

    with monkeypatch.context() as patch:
        intercept(store, patch, 'put_object', refuse)
        with pytest.raises(RuntimeError, match='cannot confirm'):
            store.publish(2, archive)
    client.create_multipart_upload(Bucket=store.bucket, Key=store.prefix + 'epochs/3/payload-' + 'c' * 32)
    client.put_object(Bucket=store.bucket, Key=store._payload_key(manifest), Body=b'later version')
    client.delete_object(Bucket=store.bucket, Key=store._payload_key(manifest))
    assert len(store.residue()) == (6 if versioned else 3)
    untouched = neighbor.residue()
    store.purge()
    assert store.residue() == []
    assert neighbor.residue() == untouched
    assert_nothing_restored(store, 1, tmp_path, 'no published snapshot')
    assert neighbor.restore(1, tmp_path / 'neighbor.tar') == kept


UNIT = 'a1' * 16
EPOCH = 4
OWNER = 'home/users/owner-1'
FILES = f'{OWNER}/threads/bot-heron/user-data'
NOTE = 'écrit à la main 笔记\n'
DEEP = 'workspace/' + 'long-directory-name/' * 12 + 'résumé.txt'
SECRETS = {
    '.permit': 'boot-permit-value', 'unit.yaml': 'model-key-value', 'home/.jwt_secret': 'jwt-secret-value',
    'home/.credentials_key': 'credentials-key-value', '.generation-' + 'c' * 32: 'interrupted-marker',
}


def write(root, files):
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)


def tree(root):
    return {path.relative_to(root).as_posix(): path.read_bytes() if path.is_file() else None for path in root.rglob('*')}


@pytest.fixture
def heron(tmp_path):
    """A stopped unit as a killed Gateway leaves it: the last commit is only in the write-ahead log."""
    root = tmp_path / 'units' / 'heron'
    (root / 'db').mkdir(parents=True)
    live = tmp_path / 'live.db'
    with closing(sqlite3.connect(live, isolation_level=None)) as connection:
        connection.execute('PRAGMA journal_mode=WAL')
        connection.execute('CREATE TABLE runs(run_id TEXT PRIMARY KEY, status TEXT)')
        connection.execute("INSERT INTO runs VALUES('first', 'success')")
        connection.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        connection.execute("INSERT INTO runs VALUES('only-in-wal', 'success')")
        for suffix in ('', '-wal', '-shm'):
            shutil.copy(f'{live}{suffix}', root / f'db/deerflow.db{suffix}')
    write(root, {
        **SECRETS,
        '.writer': '999999\n',
        '.generation': json.dumps({'unit': UNIT, 'issued': EPOCH, 'confirmed': EPOCH - 1}),
        'home/.user-thread-directories-v1': '',
        'home/.retrieval/memory-fts5.sqlite3': 'derived index',
        'home/skills_view/.projection-manifest.json': '{}',
        f'{OWNER}/.memory.lock': '',
        f'{OWNER}/agents/external/config.yaml': 'name: external',
        f'{OWNER}/agents/external/SOUL.md': '',
        f'{OWNER}/agents/external/tmpk2x_9a.tmp': 'name: ext',
        f'{OWNER}/threads/ext-1/.skills_view.projection.lock': '',
        f'{OWNER}/memory.json': '{"revision": 1}',
        f'{OWNER}/agents/__default__/facts/7b/fact_1.md': 'prefers cedar',
        f'{FILES}/workspace/note.txt': NOTE,
        f'{FILES}/workspace/run.sh': 'true',
        f'{FILES}/workspace/empty.txt': '',
        f'{FILES}/{DEEP}': 'deep',
    })
    (root / FILES / 'workspace/run.sh').chmod(0o755)
    (root / FILES / 'outputs').mkdir()
    (root / OWNER / '.recovery').mkdir()
    return root


@pytest.fixture
def scratch(tmp_path):
    path = tmp_path / 'scratch'
    path.mkdir()
    return path


@pytest.fixture
def cell(store):
    return Snapshots(store.bucket, f'bots/{UNIT}/')


def assert_refused(root, scratch, message, unit=UNIT, epoch=EPOCH, prefix=f'bots/{UNIT}/'):
    """The refusal comes before any request, leaves no copy behind and does not change the volume."""
    offline = Snapshots('snapshots', prefix)
    offline.client = Mock()
    before = {path: path.lstat().st_mtime_ns for path in root.rglob('*') if path.name != '.writer'}
    with pytest.raises(SnapshotRefused, match=message):
        publish_unit(offline, root, unit, epoch, scratch)
    assert not offline.client.mock_calls and not list(scratch.iterdir())
    assert before == {path: path.lstat().st_mtime_ns for path in root.rglob('*') if path.name != '.writer'}


def test_unit_roundtrip_keeps_durable_data_and_drops_secrets(cell, heron, scratch, tmp_path):
    before = {name: content for name, content in tree(heron).items() if name != '.writer'}
    manifest = publish_unit(cell, heron, UNIT, EPOCH, scratch)
    assert {name: content for name, content in tree(heron).items() if name != '.writer'} == before
    assert (heron / '.writer').read_text() == '' and not list(scratch.iterdir())

    destination = tmp_path / 'staging'
    assert restore_unit(cell, UNIT, EPOCH, destination) == manifest
    volume = destination / 'unit'
    with closing(sqlite3.connect(volume / 'db/deerflow.db')) as connection:
        assert connection.execute('PRAGMA integrity_check').fetchall() == [('ok',)]
        assert connection.execute('SELECT run_id FROM runs ORDER BY run_id').fetchall() == [('first',), ('only-in-wal',)]
    expected = {'home/.user-thread-directories-v1', f'{OWNER}/memory.json', f'{OWNER}/agents/__default__/facts/7b/fact_1.md',
                *(f'{FILES}/{name}' for name in ('workspace/note.txt', 'workspace/run.sh', 'workspace/empty.txt', DEEP))}
    restored = tree(volume)
    assert {name for name, content in restored.items() if content is not None} == expected | {'db/deerflow.db'}
    assert {name: restored[name] for name in expected} == {name: before[name] for name in expected}
    assert restored[f'{FILES}/outputs'] is None
    index = json.loads((destination / 'snapshot.json').read_text())
    assert (index['unit'], index['epoch']) == (UNIT, EPOCH)
    for path in [destination, *destination.rglob('*')]:
        private = 0o700 if path.is_dir() or path.name == 'run.sh' else 0o600
        assert path.stat().st_mode & 0o777 == private, path
    assert sorted(path.name for path in tmp_path.iterdir()) == ['live.db', 'scratch', 'staging', 'units']

    cell.restore(EPOCH, tmp_path / 'plain.tar')
    raw = (tmp_path / 'plain.tar').read_bytes()
    assert not [value for value in SECRETS.values() if value.encode() in raw]
    with tarfile.open(tmp_path / 'plain.tar') as bundle:
        assert set(bundle.getnames()) == expected | {'db/deerflow.db', 'snapshot.json'}


def test_items_survive_a_snapshot_with_their_request_keys(cell, heron, scratch, tmp_path):
    asked = {'key': 'ask-1', 'action': 'move', 'revision': 1, 'state': 'needs_you', 'prompt': 'Ship now?'}

    def connected(root, use, *arguments):
        engine = create_engine(f'sqlite:///{root / "db/deerflow.db"}')
        with engine.begin() as connection:
            apply_sqlite_synchronous(connection.connection.dbapi_connection, 'full')
            result = use(connection, *arguments)
        engine.dispose()
        return result

    asked['id'] = connected(heron, items.apply, {'key': 'create-1', 'action': 'create', 'title': 'Release'})['id']
    current = connected(heron, items.apply, asked)
    publish_unit(cell, heron, UNIT, EPOCH, scratch)
    restore_unit(cell, UNIT, EPOCH, tmp_path / 'staging')
    volume = tmp_path / 'staging/unit'
    assert connected(volume, items.listing) == [current]
    assert connected(volume, items.apply, asked) == current and connected(volume, items.listing) == [current]


def test_locks_are_held_until_publication_ends(cell, heron, scratch, monkeypatch):
    lease = heron.with_suffix('.lock')
    lease.touch()
    held = []

    def probe(original, arguments):
        for path in (heron / '.writer', lease):
            with path.open('a') as handle, pytest.raises(BlockingIOError):
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        held.append((heron / '.writer').read_text().strip())
        return original(**arguments)

    intercept(cell, monkeypatch, 'put_object', probe)
    publish_unit(cell, heron, UNIT, EPOCH, scratch)
    assert held == [str(os.getpid())] * 2
    for path in (heron / '.writer', lease):
        with path.open('a') as handle:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)


@pytest.mark.parametrize('name', ['.writer', '../heron.lock'])
def test_running_unit_is_refused(heron, scratch, name):
    with (heron / name).open('a') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert_refused(heron, scratch, 'in use')
    assert (heron / '.writer').read_text() == '999999\n'


@pytest.mark.parametrize('failing', ['payload', 'MANIFEST'])
@pytest.mark.parametrize('stored', [False, True])
def test_failed_publication_cleans_up_and_can_be_repeated(cell, heron, scratch, tmp_path, monkeypatch, failing, stored):
    def fail(original, arguments):
        if failing in arguments['Key']:
            if stored:
                original(**arguments)
            raise service_error(403, 'AccessDenied')
        return original(**arguments)

    def unreadable(original, arguments):
        if arguments['Key'].endswith('/MANIFEST') and any('/MANIFEST' in key for key in keys(cell)):
            raise service_error(503, 'SlowDown')
        return original(**arguments)

    with monkeypatch.context() as patch:
        intercept(cell, patch, 'put_object', fail)
        intercept(cell, patch, 'get_object', unreadable)
        with pytest.raises(RuntimeError):
            publish_unit(cell, heron, UNIT, EPOCH, scratch)
    assert not list(scratch.iterdir()) and (heron / '.writer').read_text() == ''
    manifest = publish_unit(cell, heron, UNIT, EPOCH, scratch)
    assert publish_unit(cell, heron, UNIT, EPOCH, scratch) == manifest
    assert restore_unit(cell, UNIT, EPOCH, tmp_path / 'staging') == manifest


@pytest.mark.parametrize('marker', [
    None, '', '[]', '{', '[' * 400, ' ' * 600, {'issued': EPOCH}, {'unit': UNIT, 'issued': EPOCH, 'confirmed': 0, 'extra': 1},
    {'unit': UNIT, 'issued': str(EPOCH), 'confirmed': 0}, {'unit': UNIT, 'issued': True, 'confirmed': 0},
    {'unit': UNIT, 'issued': EPOCH, 'confirmed': EPOCH}, {'unit': UNIT, 'issued': EPOCH, 'confirmed': -1},
    {'unit': 'b2' * 16, 'issued': EPOCH, 'confirmed': 3}, {'unit': UNIT, 'issued': EPOCH + 1, 'confirmed': EPOCH},
])
def test_marker_must_be_valid_and_match(heron, scratch, marker):
    path = heron / '.generation'
    path.unlink()
    if marker is None:
        with pytest.raises(FileNotFoundError):
            publish_unit(Snapshots('snapshots', f'bots/{UNIT}/'), heron, UNIT, EPOCH, scratch)
        return
    path.write_text(marker if isinstance(marker, str) else json.dumps(marker))
    assert_refused(heron, scratch, 'marker|another unit or epoch')


def test_a_marker_may_lack_the_confirmed_epoch_that_a_recovery_cannot_know(cell, heron, scratch):
    (heron / '.generation').write_text(json.dumps({'unit': UNIT, 'issued': EPOCH}))
    assert publish_unit(cell, heron, UNIT, EPOCH, scratch)['epoch'] == EPOCH


def test_identity_prefix_and_scratch_are_checked(heron, scratch, tmp_path):
    for arguments in ({'unit': 'heron'}, {'unit': UNIT.upper()}, {'epoch': 0}, {'epoch': True}, {'prefix': 'bots/heron/'},
                      {'prefix': f'bots/{UNIT}/epochs/'}):
        assert_refused(heron, scratch, 'expected|prefix', **arguments)
        offline = Snapshots('snapshots', arguments.get('prefix', f'bots/{UNIT}/'))
        with pytest.raises(SnapshotRefused):
            restore_unit(offline, arguments.get('unit', UNIT), arguments.get('epoch', EPOCH), tmp_path / 'staging')
    with pytest.raises(SnapshotRefused, match='outside the unit'):
        publish_unit(Snapshots('snapshots', f'bots/{UNIT}/'), heron, UNIT, EPOCH, heron / 'home')


@pytest.mark.parametrize('kind', ['symlink', 'directory symlink', 'hard link', 'fifo'])
def test_links_and_special_files_are_refused(heron, scratch, kind):
    path = heron / FILES / 'workspace/planted'
    if kind == 'symlink':
        path.symlink_to(heron / 'home/.jwt_secret')
    elif kind == 'directory symlink':
        path.symlink_to(heron / 'home')
    elif kind == 'hard link':
        path.hardlink_to(heron / 'home/.jwt_secret')
    else:
        os.mkfifo(path)
    assert_refused(heron, scratch, 'link or a special file')


@pytest.mark.parametrize('name', [
    'notes.txt', 'db/other.db', 'db/deerflow.db-journal', 'home/users/owner-1/integrations/mcp.json', 'home/config.yaml',
    f'{OWNER}/.memory.journal.json', f'{OWNER}/.recovery/7f/memory.json', f'{OWNER}/agents/custom/config.yaml',
    f'{OWNER}/agents/external/notes.md', f'{OWNER}/agents/custom/tmpk2x_9a.tmp',
])
def test_unsupported_files_are_named_not_dropped(heron, scratch, name):
    write(heron, {name: 'data'})
    assert_refused(heron, scratch, 'not supported in a snapshot.*' + name.rpartition('/')[2])


@pytest.mark.parametrize('damage', ['pages', 'empty', 'text', 'missing'])
def test_unusable_database_is_refused(heron, scratch, damage):
    database = heron / 'db/deerflow.db'
    (heron / 'db/deerflow.db-wal').unlink()
    if damage == 'missing':
        database.unlink()
    elif damage == 'pages':
        raw = bytearray(database.read_bytes())
        raw[5000:] = b'x' * (len(raw) - 5000)
        database.write_bytes(raw)
    else:
        database.write_text('' if damage == 'empty' else 'text' * 2000)
    assert_refused(heron, scratch, 'database|has no db')


@pytest.mark.parametrize('change', ['content', 'new file'])
def test_change_during_the_snapshot_is_refused(heron, scratch, monkeypatch, change):
    consolidate = unit_archive._consolidate
    path = heron / FILES / ('workspace/note.txt' if change == 'content' else 'workspace/later.txt')

    def write_meanwhile(*arguments):
        path.write_text('a sandbox still writes')
        return consolidate(*arguments)

    monkeypatch.setattr(unit_archive, '_consolidate', write_meanwhile)
    offline = Snapshots('snapshots', f'bots/{UNIT}/')
    offline.client = Mock()
    with pytest.raises(SnapshotRefused, match='changed during the snapshot'):
        publish_unit(offline, heron, UNIT, EPOCH, scratch)
    assert not offline.client.mock_calls and not list(scratch.iterdir())


@pytest.mark.parametrize('limit', ['MAX_ENTRIES', 'MAX_DEPTH', 'MAX_INDEX', 'MAX_ARCHIVE'])
def test_unit_limits(heron, scratch, monkeypatch, limit):
    monkeypatch.setattr(unit_archive, limit, 5)
    assert_refused(heron, scratch, 'more than|too much')


def test_restore_refuses_existing_and_live_destinations(cell, heron, scratch, tmp_path):
    publish_unit(cell, heron, UNIT, EPOCH, scratch)
    (tmp_path / 'link').symlink_to(heron)
    (tmp_path / 'dangling').symlink_to(tmp_path / 'absent')
    before = tree(tmp_path)
    for destination in (heron, scratch, tmp_path / 'dangling'):
        with pytest.raises(FileExistsError):
            restore_unit(cell, UNIT, EPOCH, destination)
    for destination in (heron / 'new', heron / 'home/new', tmp_path / 'link/new'):
        with pytest.raises(SnapshotRefused, match='live state'):
            restore_unit(cell, UNIT, EPOCH, destination)
    assert tree(tmp_path) == before


def build_archive(path, entries, unit=UNIT, epoch=EPOCH, directories=(), end=bytes(1024), renamed=None):
    rows = [[name, len(content), False] for name, content in entries]
    index = json.dumps({'format': 1, 'unit': unit, 'epoch': epoch, 'directories': list(directories), 'files': rows}).encode()
    raw = b''
    for name, content in [('snapshot.json', index), *entries]:
        member = (renamed or {}).get(name, name)
        raw += unit_archive._header(member, len(content)) + content + bytes(-len(content) % 512)
    path.write_bytes(raw + end)
    return path


@pytest.mark.parametrize('case', [
    'other unit', 'other epoch', 'traversal', 'absolute', 'permit', 'marker', 'secret', 'config', 'wal', 'repeated', 'file as parent',
    'directory', 'renamed', 'trailing', 'truncated', 'no database', 'bad database', 'text',
])
def test_hostile_archive_leaves_nothing(cell, tmp_path, case):
    path = tmp_path / 'valid.db'
    with closing(sqlite3.connect(path)) as connection:
        connection.execute('CREATE TABLE runs(run_id TEXT)')
    database = ('db/deerflow.db', path.read_bytes())
    path.unlink()
    note = f'{FILES}/workspace/note.txt'
    extra = {'traversal': f'{FILES}/../../../../../../escaped', 'absolute': '/escaped', 'permit': '.permit', 'marker': '.generation',
             'secret': 'home/.jwt_secret', 'config': 'unit.yaml', 'wal': 'db/deerflow.db-wal', 'repeated': 'db/deerflow.db',
             'file as parent': f'{note}/child'}
    options = {'other unit': {'unit': 'b2' * 16}, 'other epoch': {'epoch': EPOCH - 1}, 'directory': {'directories': ['../escaped']},
               'renamed': {'renamed': {note: '../escaped'.ljust(len(note), 'x')}}, 'trailing': {'end': bytes(1536)},
               'truncated': {'end': b''}}
    entries = [database, (note, b'note')]
    if case in extra:
        entries.append((extra[case], b'planted'))
    if case == 'no database':
        entries = entries[1:]
    if case == 'bad database':
        entries[0] = ('db/deerflow.db', b'text' * 2000)
    source = build_archive(tmp_path / 'hostile.tar', entries, **options.get(case, {}))
    if case == 'text':
        source.write_text('not an archive' * 100)
    cell.publish(EPOCH, source)
    with pytest.raises((SnapshotRefused, OSError)):
        restore_unit(cell, UNIT, EPOCH, tmp_path / 'staging')
    assert [entry.name for entry in tmp_path.iterdir()] == ['hostile.tar']


@pytest.mark.parametrize('end', [b'', bytes(1023), bytes(1025), bytes(1024 ** 2)])
def test_the_end_of_an_archive_is_read_with_a_bound(end):
    """An archive that grows after the check of its size must not be read into memory as a whole."""
    source = BytesIO(end)
    with pytest.raises(SnapshotRefused, match='invalid end'):
        list(unit_archive._members(source, {'files': []}))
    assert source.tell() <= 1025


def test_minimal_archive_restores(cell, tmp_path):
    """The control of the hostile cases: the same builder makes an archive that restores."""
    path = tmp_path / 'valid.db'
    with closing(sqlite3.connect(path)) as connection:
        connection.execute('CREATE TABLE runs(run_id TEXT)')
    note = f'{FILES}/workspace/note.txt'
    cell.publish(EPOCH, build_archive(tmp_path / 'valid.tar', [('db/deerflow.db', path.read_bytes()), (note, b'note')]))
    restore_unit(cell, UNIT, EPOCH, tmp_path / 'staging')
    assert (tmp_path / 'staging/unit' / note).read_bytes() == b'note'


@pytest.fixture
def packed(heron, scratch, tmp_path):
    """The archive of a real unit, and a fresh volume as a new filesystem gives it."""
    archive = tmp_path / 'packed.tar'
    with unit_snapshot.archived_unit(heron, UNIT, EPOCH, scratch) as built:
        shutil.copy(built, archive)
    volume = tmp_path / 'volume'
    (volume / 'lost+found').mkdir(parents=True)
    return archive, volume


@contextmanager
def installed(archive, volume, scratch):
    with (unit_snapshot.fresh_volume(volume) as directory,
          unit_snapshot.restored_unit(volume, directory, archive, UNIT, EPOCH, scratch)):
        yield


def assert_install_refused(archive, volume, scratch, message):
    before = tree(volume)
    with pytest.raises((SnapshotRefused, OSError), match=message), installed(archive, volume, scratch):
        pytest.fail('a refused volume was reported as restored')
    assert tree(volume) == before and not list(scratch.iterdir())


def assert_unusable(volume, scratch, archive):
    """Neither the registration of the snapshot nor a new one can boot it, and no command accepts it."""
    from unit.launch import advance

    for unit, confirmed in ((UNIT, EPOCH), (UNIT, 0), ('b2' * 16, 0)):
        with pytest.raises(RuntimeError, match='wrong volume'):
            advance(volume, {'unit': unit, 'issued': EPOCH + 1, 'confirmed': confirmed})
    with pytest.raises((SnapshotRefused, OSError)), unit_snapshot.archived_unit(volume, UNIT, EPOCH, scratch):
        pass
    assert_install_refused(archive, volume, scratch, 'not fresh')


def test_a_fresh_volume_gets_the_whole_unit_and_continues_its_epochs(packed, heron, scratch):
    from unit.launch import advance

    archive, volume = packed
    with installed(archive, volume, scratch):
        with (volume / '.writer').open('a') as writer, pytest.raises(BlockingIOError):
            fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert json.loads((volume / '.generation').read_text()) == {'unit': UNIT, 'issued': EPOCH}
    assert {path.name for path in volume.iterdir()} == {'.generation', '.writer', 'db', 'home', 'lost+found'}
    assert (volume / '.writer').read_bytes() == b'' and not list(scratch.iterdir())
    for name in (f'{OWNER}/memory.json', f'{FILES}/workspace/note.txt', f'{FILES}/{DEEP}'):
        assert (volume / name).read_bytes() == (heron / name).read_bytes()
    assert (volume / FILES / 'outputs').is_dir() and (volume / FILES / 'workspace/run.sh').stat().st_mode & 0o777 == 0o700
    assert not [value for value in SECRETS.values() for content in tree(volume).values() if value.encode() in (content or b'')]
    with closing(sqlite3.connect(volume / 'db/deerflow.db')) as connection:
        assert connection.execute('SELECT run_id FROM runs').fetchall() == [('first',), ('only-in-wal',)]
    with unit_snapshot.archived_unit(volume, UNIT, EPOCH, scratch) as again:
        assert again.read_bytes() == archive.read_bytes()
    with pytest.raises(RuntimeError, match='rolled back'):
        advance(volume, {'unit': UNIT, 'issued': EPOCH + 2, 'confirmed': EPOCH + 1})
    assert advance(volume, {'unit': UNIT, 'issued': EPOCH + 1, 'confirmed': EPOCH})['issued'] == EPOCH + 1


@pytest.mark.parametrize('kind', ['file', 'empty directory', '.generation', '.writer', '.restoring', 'full lost+found',
                                  'linked lost+found', 'lost+found file', 'linked home'])
def test_a_volume_with_any_content_is_refused_and_not_changed(packed, scratch, tmp_path, kind):
    archive, volume = packed
    outside = tmp_path / 'outside'
    outside.mkdir()
    lost = volume / 'lost+found'
    if kind == 'full lost+found':
        (lost / '#12').write_text('found by fsck')
    elif kind == 'linked lost+found':
        lost.rmdir()
        lost.symlink_to(outside)
    elif kind == 'lost+found file':
        lost.rmdir()
        lost.write_text('')
    elif kind == 'linked home':
        (volume / 'home').symlink_to(outside)
    elif kind in ('empty directory', '.restoring'):
        (volume / {'empty directory': 'home'}.get(kind, kind)).mkdir()
    else:
        (volume / {'file': 'notes.txt'}.get(kind, kind)).write_text('')
    assert_install_refused(archive, volume, scratch, 'not fresh')
    assert not list(outside.iterdir())


def test_a_linked_a_busy_and_an_unreadable_volume_are_refused(packed, scratch, tmp_path):
    archive, volume = packed
    (tmp_path / 'link').symlink_to(volume)
    with pytest.raises(OSError), unit_snapshot.fresh_volume(tmp_path / 'link'):
        pass
    with unit_snapshot.fresh_volume(volume):
        assert_install_refused(archive, volume, scratch, 'another restore')
    (volume / 'lost+found').chmod(0)
    try:
        if os.geteuid():
            assert_install_refused(archive, volume, scratch, 'Permission denied')
    finally:
        (volume / 'lost+found').chmod(0o700)


@pytest.mark.parametrize('owner', [0, 10001])
def test_only_the_lost_and_found_of_root_may_be_unreadable(monkeypatch, owner):
    monkeypatch.setattr(unit_snapshot, 'open_beneath', Mock(side_effect=PermissionError('denied')))
    entry = Mock(stat=Mock(return_value=Mock(st_uid=owner)))
    if owner:
        with pytest.raises(PermissionError):
            unit_snapshot._check_empty(3, entry)
    else:
        unit_snapshot._check_empty(3, entry)


def test_content_that_appears_during_the_transfer_is_kept(packed, scratch):
    archive, volume = packed
    with unit_snapshot.fresh_volume(volume) as directory:
        (volume / '.generation').write_text('foreign')
        before = tree(volume)
        with (
            pytest.raises(SnapshotRefused, match='not fresh'),
            unit_snapshot.restored_unit(volume, directory, archive, UNIT, EPOCH, scratch),
        ):
            pass
        assert tree(volume) == before


@pytest.mark.parametrize('damage', ['other unit', 'other epoch', 'trailing', 'bad database', 'secret', 'traversal'])
def test_an_invalid_archive_never_touches_the_volume(packed, scratch, tmp_path, monkeypatch, damage):
    _, volume = packed
    database = ('db/deerflow.db', b'text' * 2000)
    extra = {'secret': ('home/.jwt_secret', b'planted'), 'traversal': ('home/../../escaped', b'planted')}
    options = {'other unit': {'unit': 'b2' * 16}, 'other epoch': {'epoch': EPOCH - 1}, 'trailing': {'end': bytes(1536)}}
    archive = build_archive(tmp_path / 'hostile.tar', [database, *([extra[damage]] if damage in extra else [])],
                            **options.get(damage, {}))
    claim = Mock()
    monkeypatch.setattr(unit_snapshot, '_claimed_writer', claim)
    assert_install_refused(archive, volume, scratch, 'database' if damage == 'bad database' else 'invalid unit archive')
    assert not claim.called


@pytest.mark.parametrize('failure', [OSError('No space left on device'), SystemExit(143)])
def test_a_failure_before_the_first_move_leaves_a_fresh_volume(packed, scratch, monkeypatch, failure):
    archive, volume = packed
    before = tree(volume)
    with monkeypatch.context() as patch:
        patch.setattr(unit_archive, '_check_archived_database', Mock(side_effect=[None, failure]))
        with pytest.raises(type(failure)), installed(archive, volume, scratch):
            pytest.fail('restored')
    assert tree(volume) == before and not list(scratch.iterdir())
    with installed(archive, volume, scratch):
        pass


def test_a_volume_that_cannot_be_cleaned_stays_refused(packed, scratch, monkeypatch):
    archive, volume = packed
    remove = shutil.rmtree

    def fail_on_the_volume(path, *arguments, **options):
        if volume in Path(path).parents:
            raise OSError('read-only file system')
        return remove(path, *arguments, **options)

    with monkeypatch.context() as patch:
        patch.setattr(unit_archive, '_check_archived_database', Mock(side_effect=[None, OSError('damaged disk')]))
        patch.setattr(unit_snapshot.shutil, 'rmtree', fail_on_the_volume)
        with pytest.raises(OSError, match='damaged disk'), installed(archive, volume, scratch):
            pytest.fail('restored')
    assert_unusable(volume, scratch, archive)


@pytest.mark.parametrize('step', ['second move', 'check', 'marker'])
@pytest.mark.parametrize('failure', [OSError('No space left on device'), SystemExit(143)])
def test_a_failure_after_the_first_move_leaves_a_refused_volume(packed, scratch, monkeypatch, step, failure):
    archive, volume = packed
    name = {'second move': 'move_into_place', 'check': 'check_installed', 'marker': '_write_marker'}[step]
    original = getattr(unit_snapshot, name)
    with monkeypatch.context() as patch:
        calls = []

        def fail(*arguments):
            calls.append(arguments)
            if step == 'check' or len(calls) == 2:
                raise failure
            return original(*arguments)

        patch.setattr(unit_snapshot, name, fail)
        with pytest.raises(type(failure)), installed(archive, volume, scratch):
            pytest.fail('restored')
    assert_unusable(volume, scratch, archive)


KILLED = '''
import os, signal, sys
source, archive, volume, scratch, unit, epoch, name, count = sys.argv[1:]
sys.path.insert(0, source)
from bot_host.snapshots import unit_archive, unit_snapshot
module = unit_archive if name == '_check_archived_database' else unit_snapshot
original, calls = getattr(module, name), []
def kill(*arguments):
    calls.append(arguments)
    if len(calls) == int(count):
        os.kill(os.getpid(), signal.SIGKILL)
    return original(*arguments)
setattr(module, name, kill)
from pathlib import Path
with unit_snapshot.fresh_volume(volume) as directory:
    with unit_snapshot.restored_unit(volume, directory, Path(archive), unit, int(epoch), scratch):
        print('restored')
'''


@pytest.mark.parametrize('name,count', [('unpack', 1), ('_check_archived_database', 2), ('move_into_place', 1), ('move_into_place', 2),
                                        ('check_installed', 1), ('_write_marker', 2)])
def test_a_killed_restore_leaves_a_refused_volume(packed, scratch, name, count):
    archive, volume = packed
    result = subprocess.run([sys.executable, '-I', '-c', KILLED, ROOT, archive, volume, scratch, UNIT, str(EPOCH), name, str(count)],
                            check=False, capture_output=True, timeout=60)
    assert result.returncode == -signal.SIGKILL and result.stdout == b''
    for left in scratch.iterdir():
        shutil.rmtree(left)
    assert_unusable(volume, scratch, archive)


def test_an_installed_file_that_differs_from_the_archive_is_never_committed(packed, scratch, monkeypatch):
    archive, volume = packed
    move = unit_snapshot.move_into_place

    def shorten(staged, place):
        move(staged, place)
        if place.name == 'home':
            (volume / FILES / 'workspace/note.txt').write_text('')

    monkeypatch.setattr(unit_snapshot, 'move_into_place', shorten)
    with pytest.raises(SnapshotRefused, match='do not match'), installed(archive, volume, scratch):
        pytest.fail('restored')
    assert_unusable(volume, scratch, archive)


def test_restored_directory_cannot_continue_a_confirmed_unit(cell, heron, scratch, tmp_path):
    from unit.launch import advance

    publish_unit(cell, heron, UNIT, EPOCH, scratch)
    restore_unit(cell, UNIT, EPOCH, tmp_path / 'staging')
    with pytest.raises(RuntimeError, match='rolled back'):
        advance(tmp_path / 'staging/unit', {'unit': UNIT, 'issued': EPOCH + 1, 'confirmed': EPOCH})


def test_snapshot_command(cell, heron, scratch, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(unit_snapshot.signal, 'signal', Mock())
    common = ['--unit', UNIT, '--epoch', str(EPOCH), '--bucket', cell.bucket, '--prefix', cell.prefix]
    publishing = ['publish', '--root', str(heron), '--scratch', str(scratch), *common]
    with pytest.raises(SystemExit, match='--writer-stopped'):
        unit_snapshot.main(publishing)
    assert cell.residue() == []
    unit_snapshot.main([*publishing, '--writer-stopped'])
    published = json.loads(capsys.readouterr().out)
    restoring = ['restore', '--destination', str(tmp_path / 'staging'), *common]
    unit_snapshot.main(restoring)
    assert json.loads(capsys.readouterr().out) == published
    with pytest.raises(SystemExit, match='already exists'):
        unit_snapshot.main(restoring)
