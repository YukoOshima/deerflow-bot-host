from unittest.mock import Mock

import pytest

from object_store import Snapshots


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
