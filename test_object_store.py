import json
import os
from hashlib import sha256
from io import BytesIO
from unittest.mock import Mock

import pytest

import object_store
from object_store import SnapshotConflict, Snapshots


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
