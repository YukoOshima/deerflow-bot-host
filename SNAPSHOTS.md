# Epoch snapshots in object storage

`bot_host/snapshots/object_store.py` stores one archive file per epoch under the S3 prefix of one Bot registration. `unit_snapshot.py` makes that archive from a stopped unit and restores it into a new staging directory. `bot_host/snapshots/idle_snapshot.py` lets the host do the first part after an idle stop. `unit_recovery.py` puts a missing unit back from such a snapshot, by hand. `cloud_recovery.py snapshot` archives the volume of a stopped Kubernetes unit through a maintenance Pod, and `cloud_recovery.py verify-restore` checks such a snapshot after the volume was lost. `cloud_recovery.py restore` [installs it in a new volume](#restore-a-lost-kubernetes-volume) and registers that one, by hand. Together they cover the storage part of the "verified epoch-scoped snapshot" and "`MANIFEST`-last" clauses of [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332).

**Status:** a library, manual operator commands and an opt-in for the `process` and `kubernetes` backends. **By default no Bot is backed up automatically**, and no unit is ever restored automatically. The code was tested offline against a simulated S3 and a simulated Kubernetes API, never against a real bucket or cluster, and never on a mounted cloud volume.

## Snapshot at every idle stop

This is for the `process` backend, which is for development, and for `kubernetes`, with the [differences below](#idle-snapshots-on-kubernetes). Set these for `host.py serve`:

```sh
export BOT_SNAPSHOT_ON_IDLE=1
export BOT_SNAPSHOT_BUCKET=bot-lab-snapshots
export BOT_SNAPSHOT_ENDPOINT=https://s3.example.com   # optional
export BOT_SNAPSHOT_PUBLISHERS=2                      # optional, 1 to 16; 2 is the default
```

The host needs `boto3` (`requirements-storage.txt`, or a release installed with `--cloud`), AWS credentials and a region. It refuses to start with another backend, without a bucket, without `boto3`, with another value than `0` or `1`, or with a number of publishers outside the range. It does not contact the bucket at the start, so wrong credentials show up at the first snapshot. `BOT_SNAPSHOT_BUCKET` alone keeps its old meaning: cleanup on Kubernetes, nothing on local backends. `BOT_SNAPSHOT_PUBLISHERS` is ignored while `BOT_SNAPSHOT_ON_IDLE` is off.

`BOT_SNAPSHOT_PUBLISHERS` is the number of Bots of this host that publish at the same time. Each one needs room under `<state>/units` for its archive of up to 5 GiB and a second copy of its database, and transfers the archive up and down. Raise the number only if the disk and the network can take that many at once.

### Order

1. The queue is empty for the idle time. The host drains the Gateway.
2. The host stops the Gateway, reaps it and releases its lock.
3. It checks that the stop was quiet: the drain ended with `drained`, or this DeerFlow has no drain API; the Gateway ended with exit code 0 or by the SIGTERM of the host; and no process of its process group is left.
4. If all publishers are busy, the Bot waits in line, first come, first served. It holds no lock, scratch copy or plan meanwhile, and its Gateway stays stopped. When its turn comes, the host verifies the owner again.
5. One `control.db` transaction reads the plan: unit, epoch, `tail` and `alarm_rev`. It continues only if every message is answered, no alarm is due, the boot has ended and the Bot is not being deleted. It also stores the bucket and endpoint for the Bot, **before the first upload**, so that a delete always finds the objects.
6. A child process publishes the unit as [below](#snapshot-a-stopped-unit), with the host lock and the writer lock held.
7. One transaction compares the plan with the current state, and records the epoch and the manifest only if they match. `alarm_rev` grows when an alarm is set or fires, when a Cron rule is added, cancelled, fired or skips a match, and when a one-shot wait is added, cancelled or ended.

**The RFC lists the snapshot and the comparison before the stop. Here the stop comes first**, because a snapshot needs a stopped writer. The comparison therefore decides whether the snapshot counts, not whether the unit stops. If only an alarm for later was set meanwhile, the host reads a new plan and compares again, because alarms are not part of the archive.

### What ends a publication

A message, an alarm that fires, a delete, a host stop and a revoked owner end the child at once. They also take a waiting Bot out of the line, and the next Bot moves up. The message is then answered first. Owner checks go on until the wait and the publication end. A publication also ends after 30 minutes; the wait does not count and has no limit of its own. Every outcome, also a failure, frees the publisher for the next Bot. The child ends by itself when its host is gone, and the next host waits up to 15 seconds for it before it starts that Bot.

`bot status` shows `snapshot` with the `state` of the last idle stop in this host process and the last recorded `epoch`:

| State | Meaning |
| --- | --- |
| `queued` | Waiting for a free publisher. The phase is already `stopped` |
| `publishing` | In progress. The phase is already `stopped` |
| `stored` | Verified, and recorded with this epoch |
| `skipped` | The stop was not quiet, or the owner was not verified, so nothing was uploaded |
| `superseded` | Work arrived. The objects of this epoch can exist, but the host did not record them |
| `interrupted` | A message, a delete, a stop or a revoked owner ended the wait or the publication |
| `failed` | The unit was refused, or storage failed or took too long. The host log has the reason, which can name files of the Bot |

No outcome in this table loses the volume of the Bot, and none blocks the Bot by itself. On Kubernetes, a [maintenance Pod that is not proven stopped](#if-the-maintenance-pod-does-not-stop) does. A child that even `SIGKILL` does not end keeps its locks, so the next wake blocks the Bot; so does a child of an earlier host that lives longer than the 15 seconds. Restart the host when that process is gone. There is one attempt per idle stop, and the next one follows the next message.

### Delete

`bot delete` ends a running publication, removes the unit and its scratch copies, and purges `bots/<unit>/`: objects, versions, delete markers and incomplete uploads. It sweeps again after five seconds, for an upload that S3 finished after its publisher ended. The Bot stays listed until the prefix is empty. If the bucket cannot be reached, the delete is blocked; repeat it or restart the host.

The host uses the stored bucket and endpoint, also after `BOT_SNAPSHOT_ON_IDLE` is switched off. It then still needs `boto3` and the credentials. While a Bot has a stored target, the host refuses to start with another bucket or endpoint. To move, delete these Bots first.

### After a delete

S3 can finish an upload after both sweeps, and it names no time after which that is impossible. So the transaction that forgets the Bot leaves a record in `control.db`: the random `unit`, the bucket, the endpoint, and the times of the delete and of the last clean sweep. It holds no Bot name, route, content or credentials. A new Bot with the same name gets another `unit`, so a sweep never touches its objects.

One background thread of the host purges these prefixes, one at a time: right after the delete, after one minute, and then at doubling intervals up to once a day. A failure is retried after one minute, then also at doubling intervals. Every start of the host schedules each record for a sweep. Bots and commands do not wait for storage requests. On shutdown the host waits up to one second for the thread.

The sweeps go on with `BOT_SNAPSHOT_ON_IDLE` switched off and on every backend, and need `boto3` and the credentials. They always use the recorded bucket and endpoint, never the current settings. After a move, the credentials must therefore still reach the old bucket.

**A record never expires by itself.** Only you can decide that no late upload is possible any more, or that the bucket is gone:

```sh
bot retired-snapshots          # unit, bucket, endpoint, retired, clean, error
bot forget-snapshots <unit>    # ends the sweeps and deletes nothing in S3
```

`retired` and `clean` are Unix times, and `error` is that of the last sweep in this host process. A sweep that already runs is finished. Before you forget a prefix, check that `clean` is well after `retired` and that `error` is `null`. An upload that lands later stays in the bucket.

### Idle snapshots on Kubernetes

The same settings turn it on, and the line, the states, the plan, the comparison and the delete are the same. `BOT_SNAPSHOT_BUCKET` and `BOT_SNAPSHOT_ENDPOINT` must be those of the registrations, as for every start of a Kubernetes host. **Two things must be in the image** `BOT_KUBE_IMAGE`:

- the program of the maintenance Pod, so build it from the current `Dockerfile.cloud`;
- **a DeerFlow with the drain API** of [#9463](https://github.com/bytedance/deer-flow/pull/9463). The default revision of `setup.sh` does not have it. Without it every idle stop ends as `skipped`, because nothing shows that the memory work was finished. The `process` backend accepts that gap; this one does not.

For example, to build an image from the drain PR instead of the default base, set `DEERFLOW_SRC` to a checkout containing the commit below and `BOT_KUBE_IMAGE` to a new image tag. From the Bot Host source directory, run:

```sh
DEERFLOW_RUNTIME=.runtime-s3 DEERFLOW_REV=f9eb28dd961fd91c006f0fa269e6cb0d63c55195 sh setup.sh docker
docker build -f Dockerfile.cloud --build-arg BASE=bot-gateway:f9eb28d -t "$BOT_KUBE_IMAGE" .
```

What differs from the [order above](#order):

1. A quiet stop means that the drain ended with `drained`, that the kubelet [proved the stop](CLOUD.md#what-counts-as-a-stopped-writer), and that it reported exit code 0 or 143 for the Gateway container. An operator's word, a Pod that never ran and any other exit code are not enough.
2. After the plan, the host checks the cluster conditions of the [manual snapshot](#steps): the unit and epoch of the plan are the recorded ones, no restore is unfinished, no Pod, Secret or open boot is left, and the volume has the [registered identity](CLOUD.md#volume-identity) and is exclusive and detached. Then the bucket must answer a read. A failure up to here has requested no Pod.
3. The maintenance Pod builds the archive, and the host fetches it and **ends the Pod with proof before anything is uploaded**. The Pod gets no storage credential.
4. A child process of the host checks the archive as a restore would, and publishes it. It holds the lock of the unit, so the next host waits for it.

While the Pod exists, `status` shows the phase `stopped`, the snapshot `publishing` and a `cloud_boot` whose name starts with `maintenance-`.

**A message waits for the end of the Pod.** Two Pods must never hold the volume, so what [ends a publication](#what-ends-a-publication) first ends the Pod, waits for the proof and for the detached volume, and only then starts the Gateway. A Pod that was requested but does not run yet is first given its two minutes to start: a container that never started may leave no proof of its end, and the Bot would need an operator. During the upload no Pod exists, and the message only waits for the end of the child. Other Bots are not affected.

#### If the maintenance Pod does not stop

The host tries once more to confirm the stop. If that fails too, nothing was uploaded, and the Bot is `blocked` with a `stop_token`, as after any unconfirmed idle stop. Messages wait in the queue. Nothing releases this by itself:

- If the node answers again, use `confirm-stop <bot> <stop_token>`. The host does not need a restart.
- If the node is lost, stop the host and use `cloud_recovery.py`, as [after a host loss](CLOUD.md#recover-after-host-loss).

A `kill -9` of the host, or a crash of its machine, while a maintenance Pod runs leaves the same fence for the next host. Use `cloud_recovery.py stop` then. **With this option a host loss can therefore fence a Bot that was already asleep.**

#### Limits on Kubernetes

- It was tested against a simulated Kubernetes API and a simulated S3 only, never against a real cluster. An [opt-in test](#native-gateway-in-the-cloud-path) uses real Gateways there. The time that a real volume needs to detach and attach is unknown, and every idle stop now costs one more round of it.
- Each publisher can run one Pod with up to 12 GiB of ephemeral storage on its node, and needs room on the host as [above](#snapshot-at-every-idle-stop). A place in the line can be taken for up to an hour by the Pod and 30 minutes by the upload.
- A cancelled transfer that receives no data is noticed after up to 10 seconds. Checks of the cluster and a host stop can wait up to two minutes for a volume to detach.
- An image that cannot be pulled on the node of the maintenance Pod can leave a Pod without proof of its end, which fences the Bot. Use a tag that does not change, and keep it available.
- The [limits of the manual snapshot](#limits-of-the-cloud-snapshot) and the [gaps](#gaps) below apply too. A snapshot is restored [by hand](#restore-a-lost-kubernetes-volume) only.

### Gaps

- `docker` and `cells` are not supported. Their stop needs other evidence, and a free lock is not enough there.
- Only an idle stop makes a snapshot. A host stop, a crash and a stop confirmed with `confirm-stop` do not. An epoch that was missed is not made up for, so a Bot that sleeps for long can have an older snapshot or none.
- The limit of publishers counts Bots of one host process, not bytes, and nothing checks the free disk space. Another host on the same machine has its own limit. A child that even `SIGKILL` does not end no longer counts, so that it cannot stop the snapshots of all other Bots.
- The line lives in memory and has no maximum length. A Bot that is woken while it waits joins again at the end after its next idle stop. With slow storage a snapshot can therefore come long after the idle stop.
- Every epoch is a full archive, and nothing removes old ones before the delete. The bucket grows with every wake.
- A Bot that is never quiet long enough to finish the wait and a publication never gets a snapshot. A publication that hangs keeps its place for up to 30 minutes. The time limit is not configurable.
- Without a drain API, which the default DeerFlow revision does not have, only the graceful stop of a `process` unit stands for finished memory jobs. A `kubernetes` unit is skipped.
- A `process` unit runs as your account and can read the AWS credentials of the host. The host does not pass them to the unit and they are not in the archive, but nothing isolates them.
- A bucket is known by its name and endpoint. The same name in another account is not detected.
- After a restore of a [local backup](DEPLOY.md#back-up-upgrade-and-roll-back), epochs repeat. The snapshots fail with a conflict until the epoch passes the highest published one. A Bot whose first snapshot is newer than the backup has no stored target after it. Its prefix is purged only if it makes a snapshot again before its delete. An older release does not know the target either, so delete such Bots before a downgrade.
- An upload that lands after the delete stays until the next successful [sweep](#after-a-delete). The scheduling interval is at most a day, but a backlog, host downtime or storage failures can delay cleanup further.
- Every deleted Bot that had a stored target costs one small record and at least three S3 list requests per sweep until you forget it. Nothing limits the number of records.
- Records are lost with `control.db`, and a restored backup lacks those of later deletes. Bots deleted by a release without these records have none. An older release keeps the records but does not sweep. In these cases check `bots/<unit>/` yourself.
- A `kill -9` of the child or a power loss can leave private copies in `<state>/units/<bot>.snapshot`. The next start of the host removes them, and so does a delete. A killed [recovery](#put-a-missing-unit-back) leaves them there too.

## Snapshot a stopped unit

You need the unit root on this machine: `<state>/units/<bot>` of a local backend. The volume of a cloud unit is `ReadWriteOncePod` and not on this machine; use the [next section](#snapshot-a-stopped-kubernetes-unit) for it.

1. **Stop the writer.** Stop the host (`botctl stop`), and confirm that the unit has no Gateway process, container or Pod and no sandbox cell.
2. **Keep the unit in maintenance until the command ends.** Do not start the host, and do not delete the Bot.
3. **Read the identity and the epoch** from the host's `control.db`, not from the volume. The command compares them with the volume.

   ```sh
   sqlite3 .state/control.db 'SELECT bot, unit, issued FROM generations'
   ```

   The epoch is `issued`, the number of the last boot. If a boot failed before its Gateway started, the volume is still at an earlier epoch and the command refuses. Find out why before you use the number in `.generation`.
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
| `agents/external/` with `config.yaml` and `SOUL.md` | Left out: the unit writes this definition again before each Run of an [external conversation](REFERENCE.md#owner-and-external-conversations) |
| Any other file | The command refuses and names it, so that nothing is lost silently |

Symbolic links, hard links, sockets, pipes and devices are refused anywhere outside the parts that are left out. A hard link in a workspace could otherwise bring in a secret under another name. A `.memory.journal.json` means that a memory write was interrupted. It is refused too. DeerFlow finishes such a write when it next reads or changes that memory; a start alone may not be enough, and this path was not tested. Files left in `.recovery` without a journal are also refused, and nothing removes them automatically.

**The archive is private data.** It holds conversations, files and memory in plain text, and the database holds the password hash of the unit's account and any tokens that DeerFlow stored encrypted. The scratch copies are only open to your account and are removed at the end, also after an error, Ctrl-C, SIGTERM or a closed terminal. A `kill -9` or a power loss leaves a `.unit-snapshot-*` directory, which you must delete.

## Snapshot a stopped Kubernetes unit

This is the manual command, for one Bot at a time. The host stays stopped for the whole time. A running host can do the same [at every idle stop](#idle-snapshots-on-kubernetes), as an opt-in.

Before the first use, **build and push the image again** (`Dockerfile.cloud`, see the [reference](REFERENCE.md#kubernetes-sandbox)) and point `BOT_KUBE_IMAGE` to it. An earlier image does not have the program of the maintenance Pod in `/maintenance`. The Bot must have been registered with `BOT_SNAPSHOT_BUCKET` set.

1. **Let the Bot go idle, then stop the host.** `status` must show the phase `stopped`, and `cloud_boot` must be `null`.
2. **Read the identity**, with the same `BOT_KUBE_*` and `BOT_SNAPSHOT_*` settings as the host. `record` and `pod` must be `null` and `attached` empty.

   ```sh
   .venv/bin/python cloud_recovery.py --root .state/cloud inspect heron
   ```
3. **Snapshot**, with `generation.unit` and `generation.issued` from there:

   ```sh
   .venv/bin/python cloud_recovery.py --root .state/cloud snapshot heron --unit <unit> --epoch <issued>
   ```
4. **Start the host.**

With a release, use `botctl call recover snapshot heron --unit <unit> --epoch <issued>`. For a host in owner mode, add `--owner-mode` before the command; `botctl` does that itself.

The command prints the manifest. `recorded` says whether `control.db` now names this epoch as the last snapshot. It is `false` if an alarm came due meanwhile; the snapshot is then stored, verified and restorable all the same.

### Steps

1. The command takes the lock of the ledger and keeps it until the end, so no host can start.
2. It checks the conditions below. A refusal here has requested no Pod.
3. It records a boot in `units/<bot>.boot`, with a name that starts with `maintenance-`, and creates a Secret and a Pod. The Pod has **the name, the finalizer and the record of a Gateway Pod**, so the two can never exist together.
4. The Pod checks `.generation` against the unit and epoch, takes the writer lock and builds [the archive](#what-the-archive-holds). It offers the archive on Pod loopback only.
5. The host fetches the archive over `kubectl port-forward`, up to three times if the transfer breaks or is too short, and compares size and SHA-256. More bytes than announced end the command at once.
6. The host deletes the Pod and waits for the [proof of a stopped writer](CLOUD.md#what-counts-as-a-stopped-writer). Without the proof nothing is uploaded.
7. The host checks the archive as a restore would, and publishes it under `bots/<unit>/` in the bucket of the registration. There is no option for another bucket or prefix.

| Condition | Checked where |
| --- | --- |
| The namespace has the recorded UID; bucket, endpoint and storage class are those of the registration | host |
| `--unit` and `--epoch` are the recorded unit and the last epoch issued, and that epoch was confirmed | host |
| No Pod or Secret of the unit exists, and no recorded boot may still run | host |
| The claim and the volume have the [recorded identity](CLOUD.md#volume-identity), are bound and exclusive, and no `VolumeAttachment` is left. The identity is checked again when the Pod runs, before the transfer | host |
| Every message is answered, no alarm is due, and the Bot is not being deleted | host |
| `control.db` holds no open boot of the Bot (`bots.boot`) | host |
| The bucket answers a read | host |
| `.generation` names the same unit and epoch, and `.writer` is free | Pod |

### What the Pod gets

One Secret with the unit, the epoch and a random token for this one archive. It gets no AWS or cluster credential, no bucket name, no service account token and none of the keys of a Gateway. The token is not printed or logged. The Pod needs no right beyond the [table in CLOUD.md](CLOUD.md#permissions).

### If it fails

After an error, Ctrl-C, SIGTERM or a closed terminal, the command ends the Pod in the same way, removes its copies and exits with an error. Run it again when the cause is fixed: with the same image, an unchanged volume gives the same archive.

**If the Pod is not proven stopped, the Bot can neither wake nor be deleted.** This is the case when the node does not answer, and after a `kill -9` or a crash of this machine. The record is still there then, and `status` shows it as `cloud_boot`. A new snapshot is refused too. Use `cloud_recovery.py stop`, or `release` if the node is lost, as for a [Gateway](CLOUD.md#recover-after-host-loss). A `delete` ends an abandoned Pod itself if its node answers. Nothing forces a delete or takes a finalizer of someone else off.

An abandoned Pod ends its program after one hour and stays as evidence. After a `kill -9`, its `kubectl port-forward` can run until then, and `<bot>.snapshot` keeps a copy of the archive until the next start of the host, snapshot or delete.

**The refusal that starts with `the Bot has unanswered messages` lists every reason it can have.** One is a boot that the host did not end: the last host stopped, for example in a crash, and left it open in `control.db`. The command does not clear it, because an open boot is no proof of an idle Bot, and neither do `stop` and `release`. No Pod was requested. Let the host settle it:

1. Run `inspect`. If `record` or `pod` is not `null`, use `stop` or `release` first, as [after a host loss](CLOUD.md#recover-after-host-loss). Both work with an open boot.
2. Start the host with the same settings. Its start ends the open boots of all Bots and marks their interrupted external writes as `unknown`.
3. Wait until `status` shows the phase `stopped`, `boot` as `null` and `cloud_boot` as `null`. Then stop the host, run `inspect` again for the current epoch, and repeat the snapshot.

Do not edit `bots.boot` by hand. The current Kubernetes backend offers no external writes and so opens no such boot; the check covers a ledger that has one anyway.

### Limits of the cloud snapshot

- **It was never run against a real cluster.** The tests run the real program of the Pod as a local process behind a simulated API, without `kubectl`, a container, a CSI driver or a kubelet.
- `unit_recovery.py` refuses a cloud Bot. The only way back into service is a [restore after the volume was lost](#restore-a-lost-kubernetes-volume). A snapshot never replaces a volume that still exists.
- The manual command cannot tell how the last Gateway ended, only that it did. A Gateway that was killed can leave memory work unfinished, although every message is answered.
- The archive must be ready within 30 minutes, building and transfer together may take one hour, and the command gives up when the port-forward does not answer for two minutes. None of this is configurable.
- The node needs up to 12 GiB of ephemeral storage for the copies in the Pod, and the host needs room for the archive and a second copy of the database. Neither is checked first. The copies are plain text, and the one on the node goes with the Pod.
- A Pod that never starts, for example because its image cannot be pulled, may leave no proof of its end and then needs the manual release.
- Another image can bring another SQLite version and so other bytes. A repeat for a published epoch then raises `SnapshotConflict`, and the first snapshot stays.
- The other limits of [`unit_snapshot.py`](#limits-of-unit_snapshotpy) apply too, such as 5 GiB and unsupported files.

## Check a snapshot against a lost Kubernetes volume

For one case: the host is stopped, and the claim and the volume of a cloud Bot are gone. `verify-restore` answers whether the last recorded snapshot holds everything that the Bot ever did, can be read down to its database, and has no trace of the old volume or of a writer beside it. **It restores nothing.** To put the Bot back into service, use [`restore`](#restore-a-lost-kubernetes-volume), which repeats every check.

1. **Stop the host** and keep its state directory. Use the same `BOT_KUBE_*` and `BOT_SNAPSHOT_*` settings as the host.
2. **Read the identity** with `cloud_recovery.py inspect`. If `record`, `pod` or `secret` is not empty, settle it first, as [after a host loss](CLOUD.md#recover-after-host-loss).
3. **Check**, with `generation.unit` and `generation.issued` from there:

   ```sh
   .venv/bin/python cloud_recovery.py --root .state/cloud verify-restore heron --unit <unit> --epoch <issued>
   ```

With a release, use `botctl call recover verify-restore heron --unit <unit> --epoch <issued>`. For a host in owner mode, add `--owner-mode` before the command; `botctl` does that itself.

Exit code 0 and `"verified": true` mean that every check passed. Anything else is a refusal with its reasons and a non-zero exit code. There is no override.

| Condition | Source |
| --- | --- |
| No host runs, and none can start until the command ends | locks of the ledger and the unit |
| The Bot is in the given mode, its owner is enrolled, and it is not being deleted | `control.db` |
| The unit of the registration, of its boots and of the snapshot is the same one, and `--unit` and `--epoch` name it | `control.db` |
| The snapshot is of the last epoch issued and confirmed, and no boot is open | `control.db` |
| Every message up to the snapshot is answered, no boot has seen a later one, and the queue has no gap | `control.db` |
| `<bot>.login` is readable. Its content is not compared with the snapshot | host disk |
| No boot is recorded in `units/<bot>.boot`, not even a settled one | host disk |
| The namespace UID, storage class, bucket and endpoint are those of the registration | cluster, settings |
| The recorded [identity of the volume](CLOUD.md#volume-identity) is complete, or completely empty as an earlier release left it | `control.db` |
| No Pod, Secret or claim of the unit, no registered volume, no other volume whose `claimRef` names the claim or that has the registered disk, and no `VolumeAttachment` of the volume or its disk | cluster |
| `MANIFEST` is exactly the recorded one, no object of a later epoch exists, and nothing foreign is under the prefix | bucket |
| The payload has the recorded size and SHA-256, the archive passes the checks of a [restore](#restore-into-a-staging-directory), and the database its integrity check | bucket |

The checks of the cluster, the `MANIFEST` and the later epochs run before the download and again after it. A denied, partial or malformed answer is a refusal, because it does not show that something is absent. That includes a `VolumeAttachment` of any volume in the cluster that does not have exactly one valid source.

### What a pass does and does not authorize

A pass says that these conditions held while the command ran. Nothing records it, and it can be out of date as soon as the command ends. **It does not authorize you to:**

- create a claim or a volume for the unit, or copy the snapshot into one;
- write a `.generation` marker, or change `control.db`, such as the registered volume or the epoch;
- remove a boot record, `claimRef` or finalizer, or clear any other fence;
- start the host in the hope that the Bot recovers. A wake is still refused with `registered cloud volume missing`.

It does not show either:

- that the old disk is erased, or that no node or provider snapshot still has it. The cluster knows only its own objects. A disk that was imported under another volume name is found only if its driver and handle were recorded, so not for a volume [without a recorded identity](CLOUD.md#volumes-without-a-recorded-identity);
- that `control.db` is current. Objects of later epochs reveal an old ledger, but later boots that published nothing do not. Never use it on a restored backup of the state;
- that a new volume can be created, that the image starts, or that the Gateway accepts the data and the login.

### What it touches

It sends only reads to the cluster and the bucket, opens `control.db` read-only, also one that an earlier release left, and does not run the recovery of a host start. It can create an empty `<bot>.lock` or `.control.lock`, and SQLite can leave its `-wal` and `-shm` files beside `control.db`.

The archive and its database are plain text in `<bot>.snapshot`, open to your account only, and are removed at the end, also after an error, Ctrl-C, SIGTERM or a closed terminal. After a `kill -9` or a power loss they stay until the next start of the host. The command needs room for both copies and does not check it first. The other files in the archive are not unpacked. The credentials need `s3:GetObject` and the three list rights of a [cleanup](REFERENCE.md#kubernetes-sandbox), and the cluster rights that the host has.

It was tested against a simulated Kubernetes API and a simulated S3 only, never against a real cluster or bucket.

## Restore a lost Kubernetes volume

For one case: the host is stopped, the claim and the volume of a cloud Bot are gone, and the last recorded snapshot holds everything that the Bot ever did. `restore` creates a new volume, lets the maintenance Pod fill it, and registers it in `control.db`. It does not start the Bot. **It is manual, one Bot at a time, and was tested against a simulated Kubernetes API and a simulated S3 only.**

1. **Stop the host.** Build and push the current `Dockerfile.cloud` first; an image without the [restore mode](#restore-into-a-fresh-volume-in-the-pod) fails after the claim was created.
2. **Cut off the old writer.** Nothing may still write the lost volume or its disk, also not a node that the cluster has forgotten. Confirm this at the infrastructure provider. The command sees only the objects of the cluster.
3. **Make sure that this state is the original** of the last host, not a restored backup and not a copy. An old `control.db` would bring back an old Bot, and later boots that published nothing leave no trace that the command could find.
4. **Read the identity** with `cloud_recovery.py inspect`: `generation.unit`, `generation.issued` and `volume`. `record`, `pod` and `restore` must be `null`, and `secret` must be `false`.
5. **Restore:**

   ```sh
   .venv/bin/python cloud_recovery.py --root .state/cloud restore heron --unit <unit> --epoch <issued> \
     --lost-volume <volume> --writer-fenced --ledger-current
   ```
6. **Start the host.** The next message wakes the Bot as usual: the host verifies the owner, checks the claim and the volume, and issues the next epoch.

`--writer-fenced` and `--ledger-current` are your statements for steps 2 and 3. **If one is wrong, two writers can exist or messages of the Bot are lost.** Nothing can check them, and there is no default and no override of any other condition. With a release, use `botctl call recover restore` with the same arguments. For a host in owner mode, add `--owner-mode` before the command; `botctl` does that itself.

Exit code 0 and `"restored": true` mean that the new volume is registered. The answer names it as `volume`.

### Steps of the restore

The command holds the locks of the ledger and of the unit from the first check to the last write.

1. It does everything that [`verify-restore`](#check-a-snapshot-against-a-lost-kubernetes-volume) does, and keeps the verified archive.
2. It lists every volume of the cluster by name, UID and disk.
3. It opens a **record of the restore** in `control.db`, with a random operation ID. A ledger of an earlier release gets its missing columns in the same transaction. From here on the Bot can neither wake nor be deleted, and a snapshot, a check or another restore is refused.
4. It creates the claim `bot-<unit>` with the annotation `deerflow.io/restore: <operation>`, and goes on only with the answer to this request. The UIDs of the claim and its volume go into the record.
5. It requires a new volume: neither in the list of step 2 nor the lost one by name, UID or disk, provisioned by its CSI driver, the only one of the claim, exclusive, and attached nowhere.
6. It records a boot and starts the maintenance Pod with the name, finalizer and record of a Gateway Pod. The boot record names the lost volume, because that one is still registered.
7. It checks the whole [identity](CLOUD.md#volume-identity) of the claim and the volume again and uploads the archive, up to three times. **Only the status `restored` with the values of this job counts**, never the answer to the upload.
8. It ends the Pod, waits for the [proof of a stopped writer](CLOUD.md#what-counts-as-a-stopped-writer), and waits until the new volume is detached.
9. It checks again: the login, `MANIFEST` and later epochs, the namespace, the identity of the claim and the volume, no Pod, Secret or boot record, no lost volume, and no attachment of either one.
10. In one transaction it compares the whole ledger entry of the Bot with the one from step 1, replaces the lost volume by the new one with its name, both UIDs, driver and handle, and ends the record. There is no moment with a new name and an old identity. No epoch, message or snapshot entry changes.

### If the restore fails

An error before step 3 has changed nothing. So has a claim that the API server refused, except with `409`. Fix the cause and repeat the command.

**After every other error, Ctrl-C, SIGTERM, `kill -9` or crash the record stays, and the Bot can neither wake nor be deleted.** `inspect` shows it as `restore`. The old volume stays registered. The command cannot continue an earlier restore, not even one whose Pod had finished, and never uses its volume again. Remove what is left and start over:

1. Stop the host if it runs, and run `inspect`. If `restore` is `null`, there is nothing to discard: either no restore began, or it was registered and `volume` names the new volume.
2. If `record`, `pod` or `secret` is not empty, use `cloud_recovery.py stop`. If the node is lost, use `release` as [after a host loss](CLOUD.md#recover-after-host-loss). `attached` includes the new volume here. Both leave the record of the restore.
3. Look at the claim. **Go on only if its annotation `deerflow.io/restore` is `restore.operation`, and its UID is `restore.claim` if that is set.** Any other claim is not of this restore; find out whose it is first.

   ```sh
   kubectl -n <namespace> get pvc bot-<unit> -o yaml
   ```
4. Delete that claim, and wait until its volume is gone too. This removes only the copy in the new volume; the snapshot stays in the bucket. Do not take off a finalizer. If the volume stays, see [a volume is left without its claim](CLOUD.md#a-volume-is-left-without-its-claim).

   ```sh
   kubectl -n <namespace> delete pvc bot-<unit>
   ```
5. Discard the record:

   ```sh
   .venv/bin/python cloud_recovery.py --root .state/cloud discard-restore heron --operation <restore.operation>
   ```
6. Repeat the restore, or start the host and delete the Bot.

`discard-restore` deletes nothing in the cluster. It refuses while a boot record, a Pod, a Secret, the claim, one of the two volumes or an attachment of them is there, and when an answer is denied, partial or malformed. If the answer to the claim request was lost, the claim can also appear after the discard. It then blocks the next restore, and a wake refuses it, because its volume is not the registered one.

After a `kill -9`, the archive in `<bot>.snapshot` stays until the next start of the host, and the `kubectl port-forward` can run for up to an hour.

### Limits of the restore

- **It was never run against a real cluster, CSI driver or bucket.** The tests run the real program of the Pod as a local process.
- In owner mode, a restore does not ask the classic Gateway, and it authorizes no wake. One test revokes the token after the restore and before the host start: the message waits, with no Pod and no new epoch, until a new token is in the token file. Then the Bot answers it once, on the new volume, and a later host start does not send it again. The host, its consumer and the boot guard are real there. The classic Gateway, the Gateway of the Bot, the cluster and the bucket are simulated.
- One test ends the real command with `kill -9` inside the transaction of step 10, after its last change and before the commit. The lost volume stays registered, the record stays open, and the next host refuses the wake. The other interruptions are simulated inside the test process. A power loss, and a kill during the commit itself, were not tested.
- The storage class must bind with `Immediate`, as for every cloud unit. The driver must report the same name as provisioner and in the volume.
- The disk is compared with the volumes that the cluster lists. A disk that only the storage provider knows is not found; the Pod still refuses it unless it is empty.
- It works for the last recorded snapshot only, and refuses whenever `verify-restore` does, for example after a failed boot.
- What the archive leaves out is new or gone, as for a [staging restore](#restore-into-a-staging-directory). Cluster and storage rights are those of a snapshot and a normal wake.
- The time limits of a [snapshot](#limits-of-the-cloud-snapshot) apply to the upload and the installation.
- An older release does not know the record. Do not downgrade while a restore is unfinished. A restore that an older release left unfinished can be discarded with this one.
- A lost volume without a recorded identity can be restored. The new volume then gets a complete identity, but the lost disk is not searched for under another name.

## Restore into a fresh volume, in the Pod

This is the Pod side of a [restore](#restore-a-lost-kubernetes-volume). Alone it does not bring a Bot back: nothing here creates a claim or a volume, starts a Pod, changes `control.db` or wakes a Bot.

`unit_maintenance.py` has two modes. Without a mode it makes a [snapshot](#snapshot-a-stopped-kubernetes-unit), with the same arguments, job and answers as before. The restore must be named:

```text
unit_maintenance.py restore /unit /tmp /boot/JOB 8001
```

`JOB` is a JSON object with exactly these fields. A snapshot refuses a job that has a `mode`, and a restore refuses one without it.

| Field | Value |
| --- | --- |
| `mode` | `restore` |
| `unit`, `epoch` | The registration, and the epoch of the snapshot |
| `size`, `sha256` | Those of the archive, from the recorded manifest. At most 5 GiB |
| `token` | Random, for this one job |

### Protocol

The program listens on Pod loopback only. Every request needs `Authorization: Bearer <token>`; without it the answer is 401.

`PUT /archive` takes the archive as its body. `Content-Length` must be exactly `size`, and a chunked body is refused, both with 400 before anything is read. One upload runs at a time, and any other gets 409. 200 means only that the bytes arrived intact. **It does not mean that the unit is restored.** 422 means a short or damaged body. A transfer that breaks can be repeated; the third one that is not intact ends the job. A client can lose the answer, so read the status.

`GET /status` answers with a `state`:

| State | Meaning |
| --- | --- |
| `checking` | The job and the volume are being checked |
| `waiting` | Ready for an upload. `failures` counts the transfers that were not intact |
| `receiving` | An upload is in progress |
| `installing` | No more uploads are accepted |
| `restored` | Everything is durable and checked. Repeats `unit`, `epoch`, `size` and `sha256`. **Only this is success** |
| `refused` | The job ended with the reason in `error` |

After `restored` or `refused` the program answers until the Pod ends. It ends by itself one hour after its start, whatever it is doing.

### Order

1. Lock the root directory of the volume, and check that the volume is fresh. **The volume may hold nothing except an empty directory `lost+found`.** An empty directory, a link or a leftover of an earlier restore is refused too, and stays as it is. Only a `lost+found` that belongs to root may be unreadable, because the program then cannot see inside.
2. Receive the archive in the scratch directory, and compare its size and SHA-256.
3. Check it there as a [restore](#restore-into-a-staging-directory) would: identity, epoch, paths, sizes, headers and the database. Until here the volume has not changed.
4. Create `.writer`, lock it as a Gateway would, and check again that nothing else appeared.
5. Write a **pending marker** as `.generation`. It names no unit, so the boot guard refuses it for every registration, also for a new one, and a snapshot refuses it as well.
6. Unpack into `.restoring` on the volume, sync every file and directory, and check the database again.
7. Move `db` and `home` to their places without replacing anything, and remove `.restoring`.
8. Compare names, sizes and executable bits on the volume with the index, and check the database at its final place.
9. Replace the pending marker with the real one, sync, and read it back. Then report `restored`, with the writer lock held until the Pod ends.

### If it fails

| When | The volume |
| --- | --- |
| Before step 4, also after `kill -9` | Unchanged. It can be used again |
| An error or SIGTERM in steps 4 to 6 | Normally taken back to a fresh volume. If that fails or is interrupted, the volume stays refused |
| An error or SIGTERM after that, or a `kill -9` from step 4 on | Not fresh, so a second restore refuses it. Discard the volume and start with a new one |

The program never deletes what is at its final place, and it cannot continue an interrupted restore. In a failure right at step 9, the real marker can be there without a `restored`. The data is then complete and checked, but its durability is not confirmed. Discard that volume too.

### Marker and handoff

The marker is `{"unit": ..., "issued": <epoch>}`, as in a [local recovery](#put-a-missing-unit-back). It says that this volume holds the snapshot of that epoch. **It is no permission to boot.** The Pod cannot know whether the epoch is the last one, or whether the old volume is gone. So `cloud_recovery.py restore`, and anything else that uses this, must:

- hold the lock of the ledger from before the check until after the handoff, and have every condition of [`verify-restore`](#check-a-snapshot-against-a-lost-kubernetes-volume) met;
- take `unit`, `epoch`, `size` and `sha256` from the recorded snapshot, never from the volume or from an operator's guess;
- record the Pod as a boot before it requests it, as for a snapshot, so that no Gateway can exist beside it;
- mount a new, exclusive volume at `/unit`. The program checks its content, not which volume it is. It cannot tell an empty volume of someone else from the right one;
- accept only `restored` with the values of its own job, and then prove that the Pod stopped, before it registers the volume. A lost answer, a `refused` or a Pod that is gone counts as a failure, and the volume must be discarded;
- register the new volume in `control.db` as a step of its own. Until then the open record of the restore refuses every wake. The next wake issues `epoch + 1`, as after any stop.

### Limits of the Pod side

- The suite runs the maintenance program on a local directory. A separate Linux container smoke test ran as UID 10001 with a read-only root and a fresh tmpfs volume. It rejected corrupt and duplicate uploads and verified the database, memory file and generation after SIGTERM. Real CSI volumes, Kubernetes and power loss remain untested.
- The scratch directory needs room for the archive and a second copy of the database, and the volume needs room for the unit. Neither is checked first; a full disk is a failure as above.
- An upload that sends nothing for 60 seconds counts as broken. Time spent waiting counts towards the hour.
- What the archive leaves out is new or gone, as for a staging restore. That includes `.jwt_secret` and `.credentials_key`.

## Restore into a staging directory

```sh
.venv/bin/python unit_snapshot.py restore --destination "$HOME/heron-check" \
  --unit <unit> --epoch <epoch> --bucket <bucket> --prefix bots/<unit>/
```

The destination must not exist. Its parent must exist, and may not be inside a unit or a host state directory. The result is `snapshot.json`, the index of the archive, and `unit/`, the data. Directories have mode `0700` and files `0600`, or `0700` if they were executable.

The unit and epoch in the archive, every path, all sizes and every tar header are checked against the index. The database must pass its integrity check. The destination gets its name only after that; a failure leaves nothing, and a killed process can leave a `.unit-restore-*` directory.

**This is for inspection. It does not start a Bot or authorize a boot.** There is no `.generation`, no permit and no lock file in the result, and no epoch is changed. The boot guard therefore refuses the data for a registration that already confirmed a boot. **It does not refuse it for a new registration**, which takes a volume without a marker as a fresh one. So keep `unit/` out of every unit root and volume. Do not add a `.generation` by hand to get past the guard: the host may have confirmed later epochs, and their messages and external writes would be forgotten. The only supported way back into service is, for a `process` host, the [next section](#put-a-missing-unit-back), which does not use this directory. To return a local instance to an earlier state, use the [backup](DEPLOY.md), which keeps `control.db` and all volumes of one moment together.

## Put a missing unit back

For one case only: a `process` host is stopped, the directory `<state>/units/<bot>` is gone, and the last idle snapshot holds everything that the Bot ever did. `control.db` and `<bot>.login` beside the unit must still be there.

1. **Stop the host.** If a message or an alarm already tried to wake the Bot, `bot status` shows it as `blocked` with `the unit is lost`. That wake changed nothing: there is no new directory, boot or epoch, and the message waits with its first attempt. The Bot stays blocked after every restart until the unit is back, or until you delete it, which works as usual.

   If the directory is there but wrong, the wake is refused in the same way. `the unit does not match control.db` means that its `.generation` marker is damaged, from another registration, or outside the epochs of the ledger. `the unit is lost` can also mean that only the marker or `db/deerflow.db` is missing. Do not edit the marker. Look for the right directory first, for example after a mixed-up restore, and put it back. Only if there is none, move the wrong directory out of `<state>/units`, keep it, and go on here. Files in it that are newer than the snapshot are not recovered.
2. **Confirm that the old writer is stopped.** No Gateway may run on the lost directory, also not where someone moved it. The locks cannot show this, because they went with the directory. Such a Gateway knows its files by path and would write into the recovered unit.
3. **Ask what stands against it.** `inspect` changes no data; it can create an empty lock file, and SQLite can leave its `-wal` and `-shm` files beside `control.db`. Exit code 0 means ready.

   ```sh
   .venv/bin/python unit_recovery.py --root .state inspect heron
   ```
4. **Recover**, with the `unit` and `epoch` that `inspect` showed.

   ```sh
   .venv/bin/python unit_recovery.py --root .state recover heron \
     --unit <unit> --epoch <epoch> --writer-stopped
   ```
5. **Start the host.** The next message wakes the Bot as usual: the host verifies the owner first and issues the next epoch.

Both commands need `boto3`, the AWS credentials and a region, like the host. The credentials need `s3:GetObject` and the three list rights that a [cleanup](REFERENCE.md#kubernetes-sandbox) uses. The commands take the bucket and the endpoint from `control.db`, never from the settings. They hold the lock of the ledger and of the unit, so no host can start meanwhile. They only read `control.db`: no epoch, message or acknowledgement changes, and waiting mail is answered after the next start.

### What is checked

| Condition | Otherwise |
| --- | --- |
| The recorded snapshot has the same unit as the Bot, and its epoch is the last one issued and confirmed | A later boot, even a failed one, can have changed data that is not in the snapshot |
| All messages up to the snapshot are answered, and no boot has seen a later one | Work of the Bot would be missing |
| The Bot is not being deleted, no boot is open, and it is no cloud Bot | |
| Nothing is at the place of the unit, not even an empty directory or a link | An existing unit is never replaced |
| `<bot>.login` is readable. Its password is not compared with the database | The host could not sign in, and the failed boot would use up the epoch |
| `MANIFEST` in the bucket is exactly the recorded one | It was replaced or removed |
| The bucket has no object of a later epoch, and nothing foreign under the prefix | `control.db` is older than the Bot |

`inspect` does not download the archive, so a damaged payload shows up only in `recover`. That command verifies the archive as for a [staging restore](#restore-into-a-staging-directory), in `<bot>.snapshot` beside the unit. It then claims the place with a new empty directory, which fails if anything is there, and renames the finished directory over this claim. So the unit appears complete or not at all, and an error, Ctrl-C or SIGTERM before the rename leaves nothing; you can repeat the command. If only the last sync after the rename fails, the command reports an error although the unit is in place. `inspect` then says that it exists.

**The command writes the `.generation` marker itself**, which the archive leaves out. This is why the boot guard accepts the unit, and why the conditions are strict. The marker names the unit and epoch that `control.db` confirmed. A marker of a normal boot has a third field, `confirmed`. Its value for that boot was never recorded, so it is left out here; the boot guard compares the unit and the epoch only. No permit, key or login is copied.

### Limits of the recovery

- It is manual, one Bot at a time, and for idle snapshots of the `process` backend only. An epoch published with `unit_snapshot.py` is not in `control.db`.
- After a crash or a host stop during a turn, it refuses. It also refuses after a wake without the unit under an older release, which used up an epoch.
- The host checks the unit at the start of a wake. A directory that disappears or changes later, while the Gateway starts, can still cost the epoch.
- The host checks only that `db/deerflow.db` is a file with content. It does not notice a damaged database, or an older one under a current marker.
- Nothing else may use the place of the unit meanwhile. The locks keep hosts and publishers out, but not other programs. Files that such a program puts there are never replaced; the recovery then fails. Only the empty claim itself can be replaced, also if another program started to use it.
- A `kill -9` or a power loss between the claim and the rename leaves an empty directory. So can a SIGTERM at the very moment of the claim. The host does not boot on it, and `inspect` says that it exists. Remove it with `rmdir` and repeat.
- There is no override of a refusal. Only the [backup](DEPLOY.md#back-up-upgrade-and-roll-back) helps then.
- **Never use it on a restored backup of the state.** Objects of later epochs reveal an old `control.db`, but later boots that published nothing do not.
- If all of `<state>/units` is lost, the login is lost too, and it refuses.
- What the archive leaves out is new or gone, as for a staging restore. Files of the unit that were changed by hand after the stop are not in it.
- It needs room for the archive and the unpacked unit at the same time, and does not check the free space.
- It was tested with one real Gateway on macOS and a simulated S3. The Bot found its earlier memory, file and conversation database. Power loss was not tested.

## Limits of `unit_snapshot.py`

- The command does not run by itself; see [above](#snapshot-at-every-idle-stop) for the idle stop. No host boots from a snapshot by itself.
- The host's own data is not included: `control.db`, the message ledger, the Sentinel ledger, and the `.login` file that opens the unit's account.
- Without `.credentials_key`, tokens that DeerFlow encrypted with it cannot be read after a restore. A new `.jwt_secret` ends old sessions.
- DeerFlow treats `.retrieval` as a derived index. A real Gateway found a memory fact by search after a [recovery](#put-a-missing-unit-back); larger or damaged indexes were not tested.
- Modification times, owners, extended attributes and exact modes are not kept. Workspaces that sandbox containers share need their modes set again.
- Custom agents other than the unit's own `external`, custom skills, integrations and project files are not supported, and their files are refused.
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

Beyond the rights for [cleanup](REFERENCE.md#kubernetes-sandbox), the credentials need `s3:PutObject` and `s3:GetObject` on the prefix. A bucket with a customer-managed KMS key also needs `kms:GenerateDataKey` and `kms:Decrypt`. Without `s3:ListBucket`, S3 answers 403 for a missing manifest, and both methods stop instead of treating it as absent.

## Test

```sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -I -m pytest -q tests/test_object_store.py tests/test_idle_snapshot.py tests/test_cloud.py
```

`tests/test_idle_snapshot.py` starts the real publisher process, which reaches the simulated S3 over loopback. With the snapshot of `setup.sh` it also backs up one native Gateway, and wakes another one on a recovered unit.

### Native Gateway in the cloud path

One test of `tests/test_cloud.py` runs real Gateways through the whole [idle path on Kubernetes](#idle-snapshots-on-kubernetes) and the [restore of a lost volume](#restore-a-lost-kubernetes-volume). It needs a DeerFlow with the drain API, which the default revision does not have, so it is skipped unless `DEERFLOW_RUNTIME` names one:

```sh
DEERFLOW_RUNTIME=.runtime-s3-f9eb28d DEERFLOW_REV=f9eb28dd961fd91c006f0fa269e6cb0d63c55195 sh setup.sh
DEERFLOW_RUNTIME=.runtime-s3-f9eb28d PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 \
  .venv/bin/python -I -m pytest -q -rs tests/test_cloud.py -k native_cloud
```

Expect `1 passed`. `1 skipped` means that the runtime was not set or has no `/api/lifecycle`. The absolute path of a DeerFlow checkout works too. It is only read, but then its uncommitted changes are tested as well.

The Bot sleeps twice, loses its claim and volume, gets a message that waits, is restored with `cloud_recovery.py restore` and answers that message on the next epoch. The first Gateway would extract memory only 300 seconds after the turn. Its memory is empty before the drain and holds the fact right after it, before the upload and `SIGTERM`, and the fact is there again after the restore.

| Real | Simulated |
| --- | --- |
| The host, its ledger, the consumer processes, sign-in, admission and the drain of the Gateway | The model, a fixed program that makes real tool calls |
| The Gateway process with its launcher and boot guard, and its exit code after `SIGTERM` | The Kubernetes API with its scheduler, kubelet and attach controller. Each Pod is a local process, without the image, its user or its limits |
| The maintenance program, the publisher process and the restore command | S3, by Moto behind a loopback port. `kubectl port-forward`, by the port of the process itself |
| The Kubernetes and S3 client libraries | The volume, a local directory. The loss, which deletes the directory, the claim and the volume object |

The test changes the unit config in two ways: memory tokens are counted without the download that `tiktoken` needs, and the first Gateway uses passive memory. The proxy settings of each Gateway point to a closed port, so HTTP clients that honor them cannot reach another machine.
