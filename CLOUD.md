# Cloud lifecycle: fence, recovery and acceptance

This describes the optional Kubernetes backend for [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332). Setup is in the [reference](REFERENCE.md#kubernetes-sandbox).

**Status:** every behavior below was tested offline, against a loopback Kubernetes API and a simulated S3. Nothing has run against a real cluster, CSI driver or bucket. The acceptance run exists for that and is still open.

## What counts as a stopped writer

The host never starts a second writer because a Pod is missing or a node is silent. The cluster can remove a Pod object while its process still runs: a force delete, a deleted Node and Pod garbage collection all do that. Garbage collection also writes the phase `Failed`, so the phase is no evidence.

- Before each boot the host writes and syncs `units/<bot>.boot`, next to the unit root. It names the boot, the volume, the Pod and the node.
- The Pod carries the finalizer `deerflow.io/writer-stop`. A deleted Pod therefore stays readable until the host has seen how its containers ended.
- A stop is proven when a Pod that is being deleted was never scheduled, or when the kubelet reports every container, including init and ephemeral ones, as terminated with a container ID and an exit code. An unknown end such as `ContainerStatusUnknown` proves nothing, with or without a container ID. Neither does a status that is missing, incomplete, duplicated or malformed.
- The kubelet can also report `ContainerStatusUnknown` for a container that never started, for example after a failed image pull. Such a boot needs the manual release too.
- After the proof the host removes its own finalizer, the boot Secret and then the record.
- The maintenance Pod of a [snapshot](SNAPSHOTS.md#snapshot-a-stopped-kubernetes-unit) counts as a boot. It has the same name, finalizer and record, and its boot ID starts with `maintenance-`.
- An open record blocks the next boot **and** the delete of the Bot. Inbound messages stay in the host queue. There is no automatic failover and no timeout that releases the fence.

A launch that the API server refuses, for example because of a quota, clears without an operator. A launch request without an answer stays fenced.

## Exclusive disk

Before each boot the host requires all of these, and a denied or incomplete answer blocks the boot:

- The claim and the volume are `ReadWriteOncePod`, bound to each other, with the `Delete` reclaim policy and the CSI deletion finalizer.
- The `CSIDriver` object exists and reports `attachRequired: true`. Without an attach step the cluster has no record that shows a detached volume.
- The claim and the volume have the [recorded identity](#volume-identity), also after the wait for the detach.
- No `VolumeAttachment` leads to the volume, by its name or inline by its driver and handle. The host waits up to two minutes for the last one to go. An attachment of any volume that does not have exactly one valid source, such as `source: {}`, blocks the boot, because it could be the one of this volume.

## Volume identity

A name does not identify a disk: someone can delete a claim or a volume and create another one with the same name. So `control.db` keeps five values for each registration, in `cloud_units`:

| Column | Source |
| --- | --- |
| `volume` | `spec.volumeName` of the claim |
| `claim_uid` | `metadata.uid` of the claim, which `spec.claimRef.uid` of the volume must repeat |
| `volume_uid` | `metadata.uid` of the volume |
| `csi_driver`, `csi_handle` | `spec.csi.driver` and `spec.csi.volumeHandle` of the volume |

The first bind writes all five in one transaction, before the first Pod. After that only a [restore](SNAPSHOTS.md#restore-a-lost-kubernetes-volume) replaces them, also all at once. A missing, partial or malformed identity is refused, never completed.

| When | What a mismatch prevents |
| --- | --- |
| Before a boot or a snapshot, and again right before the Gateway Pod is requested | Nothing is created in the cluster |
| When the Gateway or maintenance Pod runs | The host sends no message and fetches no archive. It ends the Pod |
| Before a delete removes the claim | The claim and the volume stay. The Pod of this unit is stopped first, because that is a fence and touches no volume |
| Before a restore uploads, and before it registers | See [the steps of the restore](SNAPSHOTS.md#steps-of-the-restore) |

`cloud volume identity changed` in `status` means that the cluster has another claim, volume or disk under the registered names. **Do not edit `control.db` to accept it.** Compare `identity` and `observed` in `cloud_recovery.py inspect`, find out who replaced the object, and look for the original disk at the storage provider. If the registered claim and volume are really lost, remove the replacement yourself and use a restore.

### Volumes without a recorded identity

Releases before this one registered only the volume name. The first start of this release adds the empty columns and changes nothing else. **It never fills them from the cluster**, because it cannot know whether the present claim is still the original one. Such a Bot is `blocked` at its next wake, snapshot or delete with `has no recorded identity`. Its messages wait, and its claim and volume stay as they are. Reconcile each Bot by hand:

1. Stop the host, and run `inspect` with the same `BOT_KUBE_*` and `BOT_SNAPSHOT_*` settings as the host. If `record`, `pod` or `secret` is not empty, settle it first, as [after a host loss](#recover-after-host-loss); `stop` and `release` need no identity.

   ```sh
   .venv/bin/python cloud_recovery.py --root .state/cloud inspect heron
   ```
2. **Prove that `observed` is the original.** `observed` is only what the cluster has now. Use sources that a replacement would not share:
   - `volume` must be the registered name. The usual external provisioner names a volume `pvc-<UID of its claim>`, so the name that was registered at the first boot then repeats `observed.claim_uid`. With another naming scheme this check says nothing.
   - The creation times of the claim and the volume must fit the first boot of the Bot, not a later date: `kubectl -n <namespace> get pvc bot-<unit> -o yaml` and `kubectl get pv <volume> -o yaml`.
   - The disk `observed.handle` must exist at the storage provider with a matching creation time and without a restore or a copy in its history. Check the audit log of the cluster for deletes of either object, if you have one.
3. Repeat the values to the tool:

   ```sh
   .venv/bin/python cloud_recovery.py --root .state/cloud reconcile-volume heron \
     --volume <observed.volume> --claim-uid <observed.claim_uid> --volume-uid <observed.volume_uid> \
     --driver <observed.driver> --handle <observed.handle> --volume-verified
   ```
4. Start the host.

`--volume-verified` is your statement for step 2. **If it is wrong, the Bot runs on the disk of someone else or on an old copy.** The boot guard on the volume refuses many wrong disks by its generation, but not a copy of the right one. If you cannot prove the origin, do not reconcile.

The command changes only `control.db`. It refuses values that differ from the cluster, a claim that is not bound, a volume that is being deleted, a second volume with the same claim or disk, any attachment, an open boot and an unfinished restore. It never replaces an identity that is already recorded, and it has no override. With a release, use `botctl call recover reconcile-volume` with the same arguments. For a host in owner mode, add `--owner-mode` before the command; `botctl` does that itself.

**If the claim and the volume are already gone,** there is nothing to reconcile. A wake is refused with `registered cloud volume missing` as before, and a [restore](SNAPSHOTS.md#restore-a-lost-kubernetes-volume) or a delete works without an identity. The checks can then look for the lost volume by its name and its claim only, not by its disk.

A partial or malformed identity comes from a damaged or edited ledger. No command repairs it. Return to a [backup](DEPLOY.md) of the whole state.

## Permissions

| Resource | Verbs | Scope |
| --- | --- | --- |
| `pods` | get, create, delete, **patch** | namespace |
| `secrets`, `persistentvolumeclaims` | get, create, delete | namespace |
| `pods/portforward` | get, create | namespace |
| `namespaces` | get | cluster |
| `persistentvolumes` | get, **list** | cluster |
| **`volumeattachments`** | **list** | cluster |
| **`csidrivers`** | **get** | cluster |

Bold entries are new. The acceptance run also needs `list` on `pods`, `secrets` and `persistentvolumeclaims`, and `get` on `storageclasses`. Kubernetes 1.29 or later is required, where `ReadWriteOncePod` is stable.

`list` on `persistentvolumes` lets the controller read the metadata of every volume in the cluster, because Kubernetes cannot limit it to one claim. Every delete needs it, also for a Bot that never started. The controller never deletes a `PersistentVolume` and needs no such right.

**Upgrade:** let every Bot go idle before you replace the host code. A Pod from the earlier version has no finalizer, so its end can be missed and then needs the manual release. Grant the new rights first. Without them boots or deletes block until you grant them and retry. Then [reconcile every Bot that already has a volume](#volumes-without-a-recorded-identity).

**Downgrade:** there is no supported way back on Kubernetes. A release from before [external conversations](REFERENCE.md#owner-and-external-conversations) refuses the upgraded `control.db`, and `botctl backup` [does not cover the volumes in the cluster](DEPLOY.md#back-up-upgrade-and-roll-back).

An older `control.db` can still reach this release later. A release without volume identities checks the volume name only. A volume that it registers has no identity, and one that it restores contradicts the recorded one. This release refuses both.

## Recover after host loss

The operator command `host.py --root .state/cloud status` shows the recorded boot of each Bot as `cloud_boot`. It reads the host disk only and asks the cluster nothing:

| `state` | Meaning |
| --- | --- |
| `writer may run` | A Pod was requested and no stop is proven. This is normal for a Bot that is awake. For a `blocked` Bot it is the fence: `boot`, `pod` and `node` name what must stop |
| `stopped` | The stop is proven or attested, and `stopped` says how. The cleanup is not finished |
| `not requested` | The record was opened, but no Pod was requested, or the API server refused it |
| `invalid` | The record fails its checks. Nothing from it is shown. See the end of this section |

`cloud_boot` is `null` when no boot is recorded. A Pod or Secret can still block then, and `error` says so. The desk receives neither `cloud_boot` nor the retry token below.

To prove or release a stop, stop the host first: the tool takes the same lock on the ledger and refuses while a host runs. Use the same `BOT_KUBE_*` and `BOT_SNAPSHOT_*` settings.

```sh
.venv/bin/python cloud_recovery.py --root .state/cloud inspect heron
.venv/bin/python cloud_recovery.py --root .state/cloud stop heron
```

`stop` asks for a graceful delete and accepts only the proof above. Use it when the controller machine was lost and the node is healthy. If it succeeds, start the host again.

If the node does not answer:

1. Power the node off, or cut it from the storage, at the infrastructure provider. Confirm this there, not in Kubernetes.
2. Have the cluster administrator follow [non-graceful node shutdown](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/#non-graceful-node-shutdown). The cluster then ends the Pod and detaches the volume.
3. Run `inspect` again. `attached` must be empty. It covers the registered volume, its disk, the volume that the claim names now and the one of an unfinished restore. One malformed attachment in the cluster fails the command.
4. Release exactly the boot and node that `inspect` shows, then start the host:

```sh
.venv/bin/python cloud_recovery.py --root .state/cloud release heron \
  --boot <record.boot> --node <record.node> --writer-stopped
```

`--writer-stopped` is your statement that the node cannot write any more. **If it is wrong, two writers can corrupt the database.** The tool refuses another boot, another node, a Pod that is not being deleted, and a volume that is still attached. It never forces a delete, taints a node or touches a CSI finalizer. Use `--node unscheduled` when the record and the Pod name no node. That means only that the host never saw a node: it can be lost between the Pod request and the first answer. The release then rests on the empty `attached` list and on your own check that no Gateway of this unit runs.

For a host in owner mode, add `--owner-mode` before the command.

No command of this tool does the recovery of a host start. Open boots in `control.db` and external writes in progress stay as the last host left them, for every Bot, until the next host starts. `inspect`, `stop` and `release` work regardless; [`snapshot` refuses an open boot](SNAPSHOTS.md#if-it-fails).

The same tool can [snapshot a stopped unit](SNAPSHOTS.md#snapshot-a-stopped-kubernetes-unit) to the bucket of its registration, and [check the last snapshot](SNAPSHOTS.md#check-a-snapshot-against-a-lost-kubernetes-volume) after the claim and the volume were lost. That check only reads, and a pass releases no fence and authorizes no new volume. `restore` then [installs the snapshot in a new volume](SNAPSHOTS.md#restore-a-lost-kubernetes-volume) and registers it. While a restore is unfinished, the Bot can neither wake nor be deleted, `inspect` shows it as `restore`, and only `discard-restore` ends it.

Each read checks the types of the record, that its fields fit together, that its stop evidence has a known form for the same Pod and node, and that its volume is the registered one. A record that fails blocks boot, delete and the tool, `release` included. Prove that the writer stopped before you move that file away.

A release covers only what `inspect` showed. If a Pod of that boot appears later, it needs its own evidence or another release.

### Retry a refused boot without a host restart

When a check before the boot fails, only that Bot is `blocked`. Examples are a denied read, an unregistered CSI driver, a volume that is still attached, or an invalid record that you moved away after proving the stop. Fix the cause, then use the `cloud_retry_token` from `status`:

```sh
.venv/bin/python host.py --root .state/cloud status
.venv/bin/python host.py --root .state/cloud cloud-retry heron <cloud_retry_token>
```

- The command starts one new worker for the Bot. That worker verifies the owner, then repeats every check. The other Bots keep running, and the queued message keeps its attempt number.
- It releases nothing. If the fence is still closed, the Bot blocks again with a new token.
- A token works once and ends with the host process. The command refuses a wrong or used token, a worker that still runs, an unconfirmed stop (use `confirm-stop`) and a Bot that is being deleted (repeat `delete`).
- A boot that fails after these checks gets no such token.

**`cloud_recovery.py` still needs a stopped host**, so `stop` and `release` do cost a restart of the host. That restart also retries every Bot, so no `cloud-retry` is needed after it.

## Delete

Delete ends the recorded boot first, then waits until the Pod, Secret, claim, volume, attachments and object versions are gone, and lists them again. The catalog row goes last.

RFC gate 4 asks for a delete of an unreachable Bot. Here the route is closed at once, but the volume stays until the writer is proven stopped or released by hand. Removing a volume under a writer that may still run could not be verified.

The host registers a volume only after claim and volume prove that they match, and deletes the claim only while both have the [registered identity](#volume-identity). If the claim vanishes before that, the host knows no name. So a missing claim or registered volume does not finish a delete. The host also lists all volumes and requires that no `claimRef` names the namespace and claim `bot-<cloud_unit>` of this registration and that no volume of any name has the registered disk. A denied, partial or malformed listing blocks the delete, and so does another volume under the registered name. Other volumes are ignored.

### A volume is left without its claim

The delete stays blocked, and `status` names the volume and the claim. The host does not register or delete that volume, because nothing has verified it. As the cluster administrator:

1. Compare the claim in the error with `spec.claimRef` of the volume. Stop if namespace or name differ.

```sh
kubectl get pv <volume> -o yaml
```

2. Check that no Pod uses the volume and that no `VolumeAttachment` names it.
3. With the reclaim policy `Delete`, repair the CSI driver or its credentials and let it remove the volume. With `Retain`, delete the disk at the storage provider first, then the `PersistentVolume` object.
4. Repeat `bot delete heron` or restart the host.

**Do not clear `claimRef` or strip the finalizers.** Both hide the volume from the check while the disk still exists.

## Acceptance run

This creates and deletes **real resources that cost money**. Without `--execute` it prints the plan and contacts nothing.

1. Create a namespace whose name starts with `bot-accept-`, with the label `deerflow.io/disposable=true`, default-deny network policies and no Pods, claims or Secrets. An image pull Secret also counts as in use, so let the nodes pull the image.
2. Optional: create a **versioned** bucket whose name starts with `bot-accept-`, with the tag `deerflow.io/disposable=true` and nothing under `bots/`. The credentials also need `s3:GetBucketTagging`, `s3:PutObject` and the delete permissions from the README.
3. Set the `BOT_KUBE_*` and `BOT_SNAPSHOT_*` variables, then:

```sh
.venv/bin/python cloud_acceptance.py
.venv/bin/python cloud_acceptance.py --execute --confirm "$BOT_KUBE_CONTEXT/$BOT_KUBE_NAMESPACE" --root .state/accept-1
```

| Step | Shows |
| --- | --- |
| `run` | A real Gateway Pod finishes a Run on a new CSI volume |
| `exclusive` | The scheduler refuses a second Pod because of `ReadWriteOncePod`, and the host refuses a second boot |
| `pause` | Kubelet stop evidence, no Pod or Secret, a detached volume |
| `wake` | The second boot reads the file of the first |
| `delete` | No Pod, Secret, claim, volume, attachment or object is left |
| `objects` | A neighbour prefix is unchanged; only with a bucket |

The run does not break a node. Rehearse host loss by hand on a disposable node, with the recovery steps above.

**Cleanup after a failed run.** The run keeps its state and resources. Run `host.py --root <root> --backend kubernetes serve` with the same settings, then `host.py --root <root> delete acceptance`. If the state directory is lost, prove that the Pod stopped, then remove only the `deerflow.io/writer-stop` finalizer. A namespace with such a Pod does not finish its deletion before that. Test data under `bots/neighbour-*` needs a manual delete.

## Model provider: not connected

Kubernetes units still use the offline model. A test checks that the boot Secret holds only its known fields and that no provider key reaches the cluster. The current proxy cannot serve a Pod:

- It listens on the loopback of the host and keeps its unit keys in memory. `kubectl port-forward` only connects toward the Pod.
- `host.py` refuses the Kubernetes backend when `BOT_MODEL_API_KEY` is set.
- `resume()` writes `unit.yaml` to the host disk, which the Pod never sees.

Putting the provider key into the Pod would break the RFC rule that a unit holds no credentials. The missing piece is a broker outside the unit that offers a TLS address to Pods, accepts one key per boot, allows one model, and lets the host add and revoke keys. The Pod network policy must allow that address only. The RFC lists full key brokering as work after the first release.

## Integration still needed

These need changes outside the cloud modules:

- **`cloud_recovery.py`, release beside a running host:** the tool needs the lock on the ledger, so a release still costs a host restart. `cloud-retry` can continue the Bot once a release is possible without one.
- **`deploy/botctl.py`, status:** its field list does not include `cloud_boot`. Use `host.py status`.
- **`host.py` and `bot_host/units/runtime.py`, model:** let the cloud runtime supply a remote broker, and send the unit config with the boot Secret.

## Limits

- Snapshots are off by default. They are made by hand with a stopped host, or [at every idle stop](SNAPSHOTS.md#idle-snapshots-on-kubernetes) as an opt-in that needs an image with the DeerFlow drain API. A Bot returns to service from one only by a [manual restore](SNAPSHOTS.md#restore-a-lost-kubernetes-volume) after its volume was lost; see [the limits](SNAPSHOTS.md#limits-of-the-restore).
- Every abrupt node loss needs a manual release, including a reclaimed spot node and a deleted Node object. Use nodes that end gracefully.
- While the host is down, a deleted Pod stays `Terminating` because of the finalizer. This also holds up `kubectl drain`. Start the host or run `stop`.
- The proof trusts the kubelet, the Kubernetes API and its administrators. Someone who edits Pod status or finalizers can forge it.
- The storage provider, not this code, must refuse writes from a detached node. Check that for your driver.
- The identity is as good as the API. A driver that gives a new disk the handle of an old one, or a provider that restores other data into the same disk, is not detected.
- The first bind trusts the claim named after the random `cloud_unit`. No data of the Bot exists before it.
- A Pod names its claim, not a UID. A claim that is replaced between the last check and the start of the Pod is noticed only when the Pod runs. The boot guard on the volume is the only check before that.
- Losing the host state directory loses the record. The volume generation marker still rejects another registration, but nothing here can release the old one.
- Absence is what the APIs show. It does not cover provider backups, replicas or physical erasure.
- The volume listing shows one moment. If someone else deletes a claim while its volume is still being created, or a claim request without an answer lands late, a volume can appear after the check.

## Offline tests

```sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q tests/test_cloud.py tests/test_object_store.py
```
