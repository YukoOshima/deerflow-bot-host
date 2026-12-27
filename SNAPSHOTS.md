# Epoch snapshots in object storage

`object_store.py` stores one archive file per epoch under the S3 prefix of one Bot registration. It covers the storage part of the "verified epoch-scoped snapshot" and "`MANIFEST`-last" clauses of [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332).

**Status:** a library only. The host does not call `publish` or `restore`, so **no Bot is backed up automatically**. The code was tested offline against a simulated S3, never against a real bucket.

```python
from pathlib import Path
from object_store import Snapshots

snapshots = Snapshots(bucket, f'bots/{cloud_unit}/', endpoint)
manifest = snapshots.publish(epoch, Path('heron.tar'))
manifest = snapshots.restore(epoch, Path('restored.tar'))
```

Both methods return the manifest: `epoch`, `payload`, `sha256` and `size`.

## What the caller must do

- **Quiesce first.** Pass a closed, complete archive that nothing writes to. A live SQLite file, or a copy made while a Gateway runs, can be uploaded and verified and still be unusable. The digest proves that the bytes are the same, not that the database is consistent.
- **Exclude secrets.** The archive is opaque here: nothing inspects, filters or encrypts it. Leave out model keys, boot permits, internal tokens and channel credentials. Encryption at rest is the setting of the bucket.
- **Choose the epoch.** It is a positive integer below 2^63 that never repeats for this registration. The library does not check that epochs increase, and has no call that lists epochs or finds the latest one. Record the epoch when `publish` returns.
- **Use the registration's own prefix**, `bots/<cloud_unit>/`, never the reusable Bot name.
- **Stop every publisher before `purge`** and keep the prefix retired. An upload still in flight can land after the last inventory.
- **Unpack with care.** `restore` returns the archive file and does not extract it.

## Layout and publish order

```text
bots/<cloud_unit>/epochs/<epoch>/payload-<32 hex digits>
bots/<cloud_unit>/epochs/<epoch>/MANIFEST
```

1. Hash the source file and read the current `MANIFEST` of the epoch.
2. Upload the payload under a new random name.
3. Download the whole payload again and compare its size and SHA-256.
4. Write `MANIFEST` with `If-None-Match: *`, then read it back.

A payload without a `MANIFEST` is not a snapshot, and `restore` never looks at it.

| Situation | Result |
| --- | --- |
| Same content published again | The stored payload is verified again and the existing manifest is returned |
| Different content for a published epoch | `SnapshotConflict`; nothing is replaced |
| Two publishers at once | One manifest wins. The other call returns it if the content is the same, otherwise it raises `SnapshotConflict` |
| Other `RuntimeError` from `publish` | The outcome can be unknown. Calling `publish` again with the same archive is always safe |
| Published payload damaged later | `publish` and `restore` both fail. The epoch cannot be repaired; publish a new one |

`SnapshotConflict` is a `RuntimeError`, so catch it first. A retry cannot fix a conflict, an invalid manifest or a published payload that is damaged. The last two have no exception type of their own, so limit the retries.

A failed or losing call can leave its payload behind. It stays, and costs storage, until `purge` removes it with everything else under the prefix: all epochs, versions, delete markers and incomplete multipart uploads.

## Restore

The manifest must be in the exact form that `publish` writes and must name the requested epoch. It holds only the random part of the payload name, so it cannot point to another epoch or prefix.

The data goes to a private temporary file next to the destination. After the size and SHA-256 match, the file is synced and linked to its final name with mode `0600`. An existing destination, including a dangling link, raises `FileExistsError` and stays as it is. The parent directory must exist, and its filesystem must support hard links. A killed process can leave a `.restore-*.partial` file, which is safe to delete.

If only the last sync of the directory fails, `restore` raises although the complete, verified file is in place.

## Limits

- The archive is a regular, non-empty file of at most 5 GiB, the limit of a single S3 `PutObject`. Symbolic links are refused. The default 10 GiB volume of a cloud unit can hold more than that.
- Each new publish reads the file twice and transfers it twice, up and down. Memory use stays bounded.
- The S3 service must enforce `If-None-Match: *` on `PutObject`. AWS does. A compatible service that ignores the header can replace a manifest, and this code cannot detect that in every case.
- `MANIFEST` is protected against another `publish`, not against someone with write or delete rights on the bucket. It is not signed.
- A lifecycle rule must not expire objects under the prefix while their epoch is needed.

Beyond the rights for [cleanup](README.md#kubernetes-sandbox), the credentials need `s3:PutObject` and `s3:GetObject` on the prefix. A bucket with a customer-managed KMS key also needs `kms:GenerateDataKey` and `kms:Decrypt`. Without `s3:ListBucket`, S3 answers 403 for a missing manifest, and both methods stop instead of treating it as absent.

## Test

```sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -I -m pytest -q test_object_store.py
```
