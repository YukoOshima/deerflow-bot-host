"""Publish, restore and purge the epoch snapshots of one cell under its dedicated S3 prefix. See SNAPSHOTS.md."""

import json
import os
import re
import stat
import tempfile
from base64 import b64encode
from contextlib import closing
from functools import cached_property
from hashlib import sha256
from itertools import batched, chain
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

MAX_ARCHIVE = 5 * 1024 ** 3
MAX_EPOCH = 2 ** 63 - 1
MAX_MANIFEST = 1024
CHUNK = 1024 ** 2


class SnapshotConflict(RuntimeError):
    """The epoch already has a verified manifest for different content."""


def _encode(manifest):
    return json.dumps(manifest, sort_keys=True, separators=(',', ':')).encode()


def _decode(raw, epoch):
    try:
        if len(raw) > MAX_MANIFEST:
            raise ValueError('oversized manifest')
        manifest = json.loads(raw)
        if not isinstance(manifest, dict) or manifest.keys() != {'epoch', 'payload', 'sha256', 'size'}:
            raise ValueError('unexpected manifest fields')
        if _encode(manifest) != raw:
            raise ValueError('manifest is not in canonical form')
        if type(manifest['epoch']) is not int or manifest['epoch'] != epoch:
            raise ValueError('manifest names another epoch')
        if type(manifest['size']) is not int or not 0 < manifest['size'] <= MAX_ARCHIVE:
            raise ValueError('invalid payload size')
        for field, length in (('payload', 32), ('sha256', 64)):
            if not isinstance(manifest[field], str) or not re.fullmatch(f'[0-9a-f]{{{length}}}', manifest[field]):
                raise ValueError(f'invalid {field}')
        return manifest
    except (ValueError, RecursionError) as exc:
        raise RuntimeError(f'invalid snapshot manifest for epoch {epoch}') from exc


def _open_archive(source):
    archive = os.fdopen(os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb')
    try:
        info = os.fstat(archive.fileno())
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_ARCHIVE:
            raise ValueError(f'expected a regular, non-empty archive of at most {MAX_ARCHIVE} bytes')
        return archive
    except BaseException:
        archive.close()
        raise


def _measure(archive):
    digest, size = sha256(), 0
    while chunk := archive.read(CHUNK):
        size += len(chunk)
        if size > MAX_ARCHIVE:
            raise ValueError('the archive grew past the size limit')
        digest.update(chunk)
    if size != os.fstat(archive.fileno()).st_size:
        raise ValueError('the archive changed while it was read')
    return {'sha256': digest.hexdigest(), 'size': size}


def _status(exc):
    return getattr(exc, 'response', {}).get('ResponseMetadata', {}).get('HTTPStatusCode')


class Snapshots:
    def __init__(self, bucket, prefix, endpoint=None):
        if not isinstance(bucket, str) or not bucket.strip() or '/' in bucket:
            raise ValueError('missing or invalid snapshot bucket')
        if (not isinstance(prefix, str) or not prefix.endswith('/') or '\\' in prefix
                or any(part.strip() in ('', '.', '..') for part in prefix[:-1].split('/'))):
            raise ValueError('expected a dedicated snapshot prefix ending in /')
        if endpoint is not None:
            url = urlsplit(endpoint)
            local = url.scheme == 'http' and url.hostname in ('localhost', '127.0.0.1', '::1')
            if not url.hostname or url.username is not None or not (local or url.scheme == 'https'):
                raise ValueError('expected HTTPS or a loopback S3 endpoint')
        self.bucket = bucket
        self.prefix = prefix
        self.endpoint = endpoint

    @cached_property
    def client(self):
        try:
            import boto3
            from botocore.config import Config
            config = Config(connect_timeout=5, read_timeout=30, ignore_configured_endpoint_urls=True,
                            retries={'mode': 'standard', 'total_max_attempts': 4})
            return boto3.session.Session().client('s3', endpoint_url=self.endpoint, config=config)
        except Exception as exc:
            raise RuntimeError('cannot start S3 client; check boto3 and AWS configuration') from exc

    def _epoch_key(self, epoch, name):
        if type(epoch) is not int or not 0 < epoch <= MAX_EPOCH:
            raise ValueError('expected a positive 64-bit epoch')
        return f'{self.prefix}epochs/{epoch}/{name}'

    def _payload_key(self, manifest):
        return self._epoch_key(manifest['epoch'], 'payload-' + manifest['payload'])

    def _manifest(self, epoch):
        try:
            body = self.client.get_object(Bucket=self.bucket, Key=self._epoch_key(epoch, 'MANIFEST'))['Body']
            with closing(body):
                raw = body.read(MAX_MANIFEST + 1)
        except Exception as exc:
            if getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'NoSuchKey':
                return None
            raise RuntimeError(f'cannot read the snapshot manifest for epoch {epoch}') from exc
        return _decode(raw, epoch)

    def _chunks(self, key):
        try:
            body = self.client.get_object(Bucket=self.bucket, Key=key)['Body']
            with closing(body):
                while chunk := body.read(CHUNK):
                    yield chunk
        except Exception as exc:
            raise RuntimeError('cannot read the snapshot payload') from exc

    def _receive(self, manifest, target=None):
        digest, size = sha256(), 0
        with closing(self._chunks(self._payload_key(manifest))) as chunks:
            for chunk in chunks:
                size += len(chunk)
                if size > manifest['size']:
                    break
                digest.update(chunk)
                if target:
                    target.write(chunk)
        if size != manifest['size'] or digest.hexdigest() != manifest['sha256']:
            raise RuntimeError('the snapshot payload does not match its size and SHA-256')

    def _upload(self, manifest, archive):
        checksum = b64encode(bytes.fromhex(manifest['sha256'])).decode()
        archive.seek(0)
        try:
            self.client.put_object(Bucket=self.bucket, Key=self._payload_key(manifest), Body=archive,
                                   ContentLength=manifest['size'], ChecksumSHA256=checksum, IfNoneMatch='*')
        except Exception as exc:
            if _status(exc) != 412:
                raise RuntimeError('cannot upload the snapshot payload') from exc

    def _commit(self, manifest):
        for attempt in range(3):
            try:
                self.client.put_object(Bucket=self.bucket, Key=self._epoch_key(manifest['epoch'], 'MANIFEST'),
                                       Body=_encode(manifest), IfNoneMatch='*')
            except Exception as exc:
                published = self._manifest(manifest['epoch'])
                if not published and (attempt == 2 or _status(exc) != 409):
                    raise RuntimeError('cannot confirm the snapshot manifest; retry the same archive') from exc
            else:
                published = self._manifest(manifest['epoch'])
                if not published:
                    raise RuntimeError('the snapshot manifest is missing after its upload')
            if published:
                return published

    def publish(self, epoch, source) -> dict:
        """Store one closed archive for the epoch and return its manifest, which is written last and never replaced."""
        self._epoch_key(epoch, 'MANIFEST')
        with _open_archive(source) as archive:
            content = _measure(archive)
            published = self._manifest(epoch)
            if not published:
                manifest = {'epoch': epoch, 'payload': uuid4().hex, **content}
                self._upload(manifest, archive)
                self._receive(manifest)
                published = self._commit(manifest)
                if published == manifest:
                    return published
        if {field: published[field] for field in content} != content:
            raise SnapshotConflict(f'epoch {epoch} already has a snapshot with different content')
        self._receive(published)
        return published

    def restore(self, epoch, destination) -> dict:
        """Write the verified archive of the epoch to a new file and return its manifest."""
        self._epoch_key(epoch, 'MANIFEST')
        destination = Path(destination)
        if os.path.lexists(destination):
            raise FileExistsError(f'{destination} already exists')
        manifest = self._manifest(epoch)
        if not manifest:
            raise RuntimeError(f'no published snapshot for epoch {epoch}')
        descriptor, temporary = tempfile.mkstemp(prefix='.restore-', suffix='.partial', dir=destination.parent)
        try:
            with os.fdopen(descriptor, 'wb') as target:
                self._receive(manifest, target)
                target.flush()
                os.fsync(target.fileno())
            os.link(temporary, destination)
        finally:
            os.unlink(temporary)
        directory = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        return manifest

    def published(self, epoch):
        """The manifest of the epoch, or None. Its payload is not read."""
        return self._manifest(epoch)

    def epochs(self):
        """Every epoch that has any trace under the prefix: a version, a delete marker or an incomplete upload."""
        found = set()
        for key, _ in chain(*self._inventory()):
            match = re.fullmatch('epochs/([1-9][0-9]*)/.+', key.removeprefix(self.prefix), re.ASCII)
            if not match:
                raise RuntimeError('unexpected object under the snapshot prefix')
            found.add(int(match[1]))
        return found

    def _entries(self, operation, *groups):
        pages = self.client.get_paginator(operation).paginate(Bucket=self.bucket, Prefix=self.prefix)
        complete = False
        for page in pages:
            complete = page.get('IsTruncated') is False
            for group in groups:
                for item in page.get(group, []):
                    if not item['Key'].startswith(self.prefix):
                        raise RuntimeError('S3 returned a key outside the snapshot prefix')
                    yield item
        if not complete:
            raise RuntimeError('incomplete S3 snapshot listing')

    def _inventory(self):
        try:
            uploads = [(item['Key'], item['UploadId']) for item in self._entries('list_multipart_uploads', 'Uploads')]
            versions = [(item['Key'], item['VersionId']) for item in self._entries('list_object_versions', 'Versions', 'DeleteMarkers')]
            if any(not identifier for _, identifier in uploads + versions):
                raise RuntimeError('missing S3 upload or version identifier')
            versioned = {key for key, _ in versions}
            versions.extend((item['Key'], None) for item in self._entries('list_objects_v2', 'Contents') if item['Key'] not in versioned)
            return uploads, versions
        except Exception as exc:
            raise RuntimeError('cannot verify S3 snapshot inventory') from exc

    def residue(self) -> list[str]:
        uploads, objects = self._inventory()
        return [f'upload:{key}' for key, _ in uploads] + [f'object:{key}' for key, _ in objects]

    def purge(self):
        for attempt in range(3):
            uploads, objects = self._inventory()
            if not uploads and not objects:
                return
            try:
                for key, upload_id in uploads:
                    self.client.abort_multipart_upload(Bucket=self.bucket, Key=key, UploadId=upload_id)
                for batch in batched(objects, 1000):
                    targets = [{'Key': key, 'VersionId': version} if version else {'Key': key} for key, version in batch]
                    result = self.client.delete_objects(Bucket=self.bucket, Delete={'Objects': targets})
                    if result.get('Errors'):
                        raise RuntimeError('S3 rejected one or more snapshot deletions')
            except Exception as exc:
                if attempt == 2:
                    raise RuntimeError('S3 snapshot cleanup failed') from exc
        if self.residue():
            raise RuntimeError('S3 snapshot cleanup left residue')
