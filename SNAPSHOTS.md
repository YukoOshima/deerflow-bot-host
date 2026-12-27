# Epoch snapshots in object storage

`object_store.py` stores one archive file per epoch under the S3 prefix of one Bot registration. `unit_snapshot.py` makes that archive from a stopped unit and restores it into a new staging directory. Together they cover the storage part of the "verified epoch-scoped snapshot" and "`MANIFEST`-last" clauses of [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332).

**Status:** a library and a manual operator command. The host calls neither, so **no Bot is backed up automatically**, and nothing starts a Bot from a snapshot. The code was tested offline against a simulated S3, never against a real bucket, and never on a mounted cloud volume.

## Snapshot a stopped unit

You need the unit root on this machine: `<state>/units/<bot>` of a local backend, or the mounted volume of a cloud unit. Cloud volumes are `ReadWriteOncePod`, and this repository has no maintenance Pod that mounts one, so that step is yours.

1. **Stop the writer.** Stop the host (`botctl stop`), and confirm that the unit has no Gateway process, container or Pod and no sandbox cell. For a cloud unit, use the evidence in [CLOUD.md](CLOUD.md#what-counts-as-a-stopped-writer).
2. **Keep the unit in maintenance until the command ends.** Do not start the host, and do not delete the Bot.
3. **Read the identity and the epoch** from the host's `control.db`, not from the volume. The command compares them with the volume.

   ```sh
   sqlite3 .state/control.db 'SELECT bot, unit, issued FROM generations'
   ```

   `unit` is the `cloud_unit` of a cloud Bot. The epoch is `issued`, the number of the last boot. If a boot failed before its Gateway started, the volume is still at an earlier epoch and the command refuses. Find out why before you use the number in `.generation`.
4. **Publish.** `--scratch` is an existing directory outside the unit, with room for the archive and a second copy of the database.

   ```sh
   .venv/bin/python unit_snapshot.py publish --writer-stopped \
     --root .state/units/heron --scratch "$HOME/snapshot-work" \
     --unit <unit> --epoch <issued> --bucket <bucket> --prefix bots/<unit>/
   ```

The command prints the manifest. Record it with the epoch. If the command fails, run it again: with the same installed release, an unchanged unit gives the same archive, so a repeat confirms or completes the first attempt. Another release can bring another SQLite version, which writes its number into the database file; a repeat can then raise `SnapshotConflict`, although the first attempt is stored and restorable. Add `--endpoint` for an S3-compatible service.

`--writer-stopped` is your statement, and the command cannot prove it. It takes the same non-blocking lock on `.writer` as the Gateway, and the host's lock beside a local unit if that file exists. It holds both until the publication ends. **A free lock is not proof of a stopped writer:** Docker Desktop does not show the locks of containers, a network file system may not share them, and a sandbox cell writes without one. The files are compared before and after the archive is made, which finds many late writes but not all.

**Never delete the Bot meanwhile.** `.writer` holds the PID of the lock holder, and a delete kills that process. For this reason the command writes its own PID there, and empties the file at the end. This is its only change to the volume, so the volume must be mounted writable.

### What the archive holds

| Data | Handling |
| --- | --- |
| `db/deerflow.db` with its `-wal` | Both are copied, merged and checked in the scratch directory. SQLite never opens the files of the unit |
| `home/users/<user>/memory.json`, `USER.md`, and `agents/<agent>/facts` and `.metadata` | Included |
| `home/users/<user>/threads/<thread>/user-data/` | Included with every file, whatever its content |
| `home/.user-thread-directories-v1` | Included; it marks a finished directory migration |
| `.permit`, `unit.yaml`, `.jwt_secret`, `.credentials_key`, `.generation`, `.writer` | Left out: permits, credentials, settings and boot state |
| `.retrieval`, `skills_view`, lock files, `-shm`, interrupted temporary files, `lost+found` | Left out: derived or temporary |
| Any other file | The command refuses and names it, so that nothing is lost silently |

Symbolic links, hard links, sockets, pipes and devices are refused anywhere outside the parts that are left out. A hard link in a workspace could otherwise bring in a secret under another name. A `.memory.journal.json` means that a memory write was interrupted. It is refused too. DeerFlow finishes such a write when it next reads or changes that memory; a start alone may not be enough, and this path was not tested. Files left in `.recovery` without a journal are also refused, and nothing removes them automatically.

**The archive is private data.** It holds conversations, files and memory in plain text, and the database holds the password hash of the unit's account and any tokens that DeerFlow stored encrypted. The scratch copies are only open to your account and are removed at the end, also after an error, Ctrl-C, SIGTERM or a closed terminal. A `kill -9` or a power loss leaves a `.unit-snapshot-*` directory, which you must delete.

## Restore into a staging directory

```sh
.venv/bin/python unit_snapshot.py restore --destination "$HOME/heron-check" \
  --unit <unit> --epoch <epoch> --bucket <bucket> --prefix bots/<unit>/
```

The destination must not exist. Its parent must exist, and may not be inside a unit or a host state directory. The result is `snapshot.json`, the index of the archive, and `unit/`, the data. Directories have mode `0700` and files `0600`, or `0700` if they were executable.

The unit and epoch in the archive, every path, all sizes and every tar header are checked against the index. The database must pass its integrity check. The destination gets its name only after that; a failure leaves nothing, and a killed process can leave a `.unit-restore-*` directory.

**This is for inspection and manual recovery. It does not start a Bot or authorize a boot.** There is no `.generation`, no permit and no lock file in the result, and no epoch is changed. The boot guard therefore refuses the data for a registration that already confirmed a boot. **It does not refuse it for a new registration**, which takes a volume without a marker as a fresh one. So keep `unit/` out of every unit root and volume. Do not add a `.generation` by hand to get past the guard: the host may have confirmed later epochs, and their messages and external writes would be forgotten. No supported way back into service exists yet. To return a local instance to an earlier state, use the [backup](DEPLOY.md), which keeps `control.db` and all volumes of one moment together.

### Limits of the command

- Nothing runs on a schedule, at a stop or at a delete. Host integration, a choice of the latest epoch and a fenced boot from a snapshot are not built.
- The host's own data is not included: `control.db`, the message ledger, the Sentinel ledger, and the `.login` file that opens the unit's account.
- Without `.credentials_key`, tokens that DeerFlow encrypted with it cannot be read after a restore. A new `.jwt_secret` ends old sessions.
- DeerFlow treats `.retrieval` as a derived index. That it rebuilds after a restore was not tested, and no Gateway was started on restored data.
- Modification times, owners, extended attributes and exact modes are not kept. Workspaces that sandbox containers share need their modes set again.
- Custom agents, custom skills, integrations and project files are not supported, and their files are refused.
- The limits are 100,000 files and directories, 64 levels, and 5 GiB of data.
- The integrity check proves that the database is well formed, not that every commit is there. SQLite drops the frames after a damaged one in the write-ahead log without an error.
- One epoch takes one snapshot. If the volume changed without a new boot, or the instance was restored from an older backup and its epochs repeat, `publish` raises `SnapshotConflict`.

## The storage library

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
- **Exclude secrets.** `unit_snapshot.py` does this for a unit. The archive is opaque here: nothing inspects, filters or encrypts it. Leave out model keys, boot permits, internal tokens and channel credentials. Encryption at rest is the setting of the bucket.
- **Choose the epoch.** It is a positive integer below 2^63 that never repeats for this registration. The library does not check that epochs increase, and has no call that lists epochs or finds the latest one. Record the epoch when `publish` returns.
- **Use the registration's own prefix**, `bots/<cloud_unit>/`, never the reusable Bot name.
- **Stop every publisher before `purge`** and keep the prefix retired. An upload still in flight can land after the last inventory.
- **Unpack with care.** `Snapshots.restore` returns the archive file and does not extract it. Use the command above for a unit.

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

## Restore the archive file

The manifest must be in the exact form that `publish` writes and must name the requested epoch. It holds only the random part of the payload name, so it cannot point to another epoch or prefix.

The data goes to a private temporary file next to the destination. After the size and SHA-256 match, the file is synced and linked to its final name with mode `0600`. An existing destination, including a dangling link, raises `FileExistsError` and stays as it is. The parent directory must exist, and its filesystem must support hard links. A killed process can leave a `.restore-*.partial` file, which is safe to delete.

If only the last sync of the directory fails, `restore` raises although the complete, verified file is in place.

## Limits of the library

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
