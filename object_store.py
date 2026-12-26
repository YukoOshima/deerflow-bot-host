"""Purge one retired cell's dedicated S3 prefix after its writers stop."""

from functools import cached_property
from itertools import batched
from urllib.parse import urlsplit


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
            return boto3.client('s3', endpoint_url=self.endpoint, config=config)
        except Exception as exc:
            raise RuntimeError('cannot start S3 client; check boto3 and AWS configuration') from exc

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
