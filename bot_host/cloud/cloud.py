"""One private Gateway Pod and one exclusive CSI claim per Bot registration."""
import json
import os
import re
import signal
import subprocess
import time

import httpx

from bot_host.cloud import cloud_api
from bot_host.cloud.cloud_api import Api, Rejected, Unconfirmed, is_name, section
from bot_host.cloud.cloud_journal import (
    BootJournal,
    WriterFence,
    exit_code,
    stop_evidence,
)
from bot_host.cloud.cloud_volumes import (
    VolumeIdentity,
    attached_nodes,
    claimed_volumes,
    matched_volume,
    read_volume,
)
from bot_host.snapshots.object_store import Snapshots
from bot_host.units.runtime import ProcessRuntime

BOOT_LABEL = 'deerflow.io/boot'
STOP_FINALIZER = 'deerflow.io/writer-stop'


def required(key):
    value = os.environ.get(key, '').strip()
    if not value:
        raise ValueError(f'{key} is required for the Kubernetes backend')
    return value


class Cluster(Api):
    """The settings of the backend, and the namespace that they name."""

    def __init__(self):
        from kubernetes import config

        self.context = required('BOT_KUBE_CONTEXT')
        namespace = required('BOT_KUBE_NAMESPACE')
        self.image = required('BOT_KUBE_IMAGE')
        self.storage = required('BOT_KUBE_STORAGE_CLASS')
        self.bucket = os.getenv('BOT_SNAPSHOT_BUCKET')
        self.endpoint = os.getenv('BOT_SNAPSHOT_ENDPOINT')
        if not re.fullmatch('[a-z0-9][a-z0-9-]{0,62}', namespace):
            raise ValueError('invalid Kubernetes namespace')
        if self.endpoint and not self.bucket:
            raise ValueError('BOT_SNAPSHOT_ENDPOINT requires BOT_SNAPSHOT_BUCKET')
        if self.bucket:
            Snapshots(self.bucket, 'bots/check/', self.endpoint)
        client = config.new_client_from_config(context=self.context)
        try:
            super().__init__(client, namespace)
            self.target = json.dumps([self.namespace_uid, self.namespace, self.storage, self.bucket, self.endpoint])
        except Exception:
            client.close()
            raise

    def runtime(self, root, store):
        return KubernetesRuntime(root, self, store)


class KubernetesRuntime(ProcessRuntime):
    needs_drain = True

    def __init__(self, root, cluster, store):
        super().__init__(root)
        self.cluster, self.store = cluster, store
        self.unit, self.volume = store.cloud_unit(root.name)
        self.identity = VolumeIdentity(*store.volume_identity(root.name))
        self.name = 'bot-' + self.unit
        self.base = f'/api/v1/namespaces/{cluster.namespace}'
        self.metadata = {'name': self.name, 'labels': {'deerflow.io/unit': self.unit}}
        self.snapshots = Snapshots(cluster.bucket, f'bots/{self.unit}/', cluster.endpoint) if cluster.bucket else None
        self.owns_boot = False
        self.pod_uid = None
        self.gateway_exit = None
        self.reconnected_run = None
        self.journal = BootJournal(self._beside('.boot'), self.unit, lambda: self.volume)

    def boot_summary(self):
        """The recorded boot for the operator, from the host disk only. None: no boot is open.

        A record that does not pass the checks is untrusted, so neither its content nor its path is repeated.
        """
        try:
            record = self.journal.read()
        except (WriterFence, RecursionError):
            return {'state': 'invalid'}
        if not record:
            return None
        state = 'stopped' if record['stopped'] else 'writer may run' if record['requested'] else 'not requested'
        return {'state': state, **{key: record[key] for key in ('boot', 'pod', 'node', 'stopped')}}

    def _get(self, resource):
        """This unit's resource, or None when the API server has none. Callers rely on the shape checked here."""
        found = self.cluster.request(f'{self.base}/{resource}/{self.name}', missing=True)
        if found is None:
            return None
        metadata = section(found, 'metadata', resource)
        labels = metadata.get('labels')
        if not isinstance(labels, dict) or labels.get('deerflow.io/unit') != self.unit:
            raise RuntimeError(f'refusing foreign {resource} resource')
        if (not all(is_name(metadata.get(key)) for key in ('uid', 'resourceVersion'))
                or not isinstance(metadata.get('finalizers', []), list)):
            raise RuntimeError(f'malformed {resource} metadata')
        if resource != 'secrets':
            section(found, 'spec', resource)
            section({'status': {}, **found}, 'status', resource)
        if resource == 'pods' and self.pod_uid and metadata['uid'] != self.pod_uid:
            raise RuntimeError('Gateway Pod replaced')
        return found

    def _create(self, resource, kind, *, metadata=None, **fields):
        body = {'apiVersion': 'v1', 'kind': kind, 'metadata': metadata or self.metadata, **fields}
        return self.cluster.request(f'{self.base}/{resource}', 'POST', body)

    def _delete(self, resource, current):
        options = {'apiVersion': 'v1', 'kind': 'DeleteOptions', 'preconditions': {'uid': current['metadata']['uid']}}
        self.cluster.request(f'{self.base}/{resource}/{self.name}', 'DELETE', options, missing=True)

    def _remove(self, resource, current=None):
        if current is None:
            current = self._get(resource)
        if current is None:
            return
        self._delete(resource, current)
        cloud_api.wait_for(lambda: self._get(resource) is None)

    def _volume(self, name=None):
        name = name or self.volume
        return read_volume(self.cluster, name) if name else None

    def _claimed_volumes(self, registered=None):
        return claimed_volumes(self.cluster, self.name, registered or self.identity.disk)

    def _volumes_left(self):
        """The registered volume, or else any that the cluster still ties to the claim.

        A missing registered volume is not enough: a claim that vanished before its volume was registered
        leaves that volume behind, and a later boot can register another one.
        """
        return [self.volume] if self._volume() else self._claimed_volumes()

    def attachments(self, *others):
        """Nodes that the cluster still lists for the volume, or for one of the others."""
        volumes = {self.volume, self.identity.disk, *others} - {None}
        return attached_nodes(self.cluster, volumes) if volumes else []

    def _verify_exclusive(self):
        """The wait for the last attachment can be long, so the claim and the volume must prove their identity again after it."""
        spec = section(self._volume(), 'spec', 'volume')
        if spec.get('accessModes') != ['ReadWriteOncePod']:
            raise RuntimeError('the volume itself must be ReadWriteOncePod')
        source = spec.get('csi')
        if not isinstance(source, dict) or not is_name(source.get('driver')):
            raise RuntimeError('the volume names no CSI driver')
        self.cluster.verify_driver(source['driver'])
        cloud_api.wait_for(lambda: not self.attachments())
        self.require_bound()

    def _match(self, claim=None):
        return matched_volume(self.cluster, self._get('persistentvolumeclaims') if claim is None else claim)

    def _verify_registration(self):
        """Refuse a registration that cannot tell its volume from another one with the same name."""
        if self.identity.valid and self.volume or self.identity.unknown and not self.volume:
            return
        if self.identity.unknown:
            raise RuntimeError(f'the registered volume {self.volume} has no recorded identity; stop the host and see CLOUD.md, '
                               '"Volumes without a recorded identity"')
        raise RuntimeError('the registration has an incomplete or malformed volume identity')

    def _bound(self, claim=None):
        """Whether the claim is bound. The first volume that proves to match the claim is registered, and any other is refused."""
        matched = self._match(claim)
        self._verify_registration()
        if not matched:
            return False
        name, identity, _, bound = matched
        self.store.bind_volume(self.unit, name, identity)
        self.volume, self.identity = name, identity
        return bound

    def require_bound(self):
        if not self._bound():
            raise RuntimeError('claim is not bound')

    def refuse_restoration(self):
        """An unfinished restore can have a claim, a volume or a Pod that no other record names."""
        if pending := self.store.restoration(self.root.name):
            raise WriterFence(f'the restore {pending["operation"]} of the lost volume is unfinished; '
                              'stop the host and see SNAPSHOTS.md, "If the restore fails"')

    def _create_claim(self, metadata=None):
        return self._create('persistentvolumeclaims', 'PersistentVolumeClaim', metadata=metadata, spec={
            'accessModes': ['ReadWriteOncePod'], 'storageClassName': self.cluster.storage,
            'resources': {'requests': {'storage': '10Gi'}},
        })

    def _booted_before(self):
        """Not on this disk: the volume of a cloud unit holds its marker, and only the launcher in the Pod can read it."""
        return False

    def _require_stopped(self):
        """Refuse while an earlier boot is present or not proven stopped. A settled record ends here."""
        record = self.journal.read()
        if self._get('pods') or self._get('secrets') or (record and record['requested'] and not record['stopped']):
            raise WriterFence('earlier cloud boot still present or not proven stopped; '
                              'stop the host and use cloud_recovery.py')
        if record:
            self.journal.clear()

    def provision(self):
        self.refuse_restoration()
        self.cluster.verify_namespace()
        super().provision()
        self._require_stopped()
        if not self._get('persistentvolumeclaims'):
            if self.volume:
                raise RuntimeError('registered cloud volume missing')
            self._verify_registration()
            self._create_claim()
        cloud_api.wait_for(self._bound)
        self._verify_exclusive()

    def _brokered(self, env):
        if self.policy is not None and self.policy['model'] == 'host':
            raise RuntimeError('Kubernetes units cannot reach the host model proxy')
        return ()

    def _running(self, *, allow_missing=False):
        pod = self._get('pods')
        if not pod and allow_missing:
            return False
        if not pod or pod['metadata'].get('deletionTimestamp') or pod.get('status', {}).get('phase') in ('Failed', 'Succeeded'):
            raise RuntimeError('the Pod of this boot ended before its work was done')
        if node := pod['spec'].get('nodeName'):
            self.journal.update(node=node)
        return pod.get('status', {}).get('phase') == 'Running'

    def _launch(self, env, port, log):
        self.require_bound()
        credentials = {key: env[key] for key in ('BOT_SESSION', 'BOOT_PERMIT', 'DEER_FLOW_INTERNAL_AUTH_TOKEN')}
        if 'BOT_DISPLAY_NAME' in env:
            credentials.update(BOT_DISPLAY_NAME=env['BOT_DISPLAY_NAME'], BOT_INSTRUCTIONS=env['BOT_INSTRUCTIONS'])
        if 'BOT_POLICY' in env:
            credentials['BOT_POLICY'] = env['BOT_POLICY']
        self._open_boot(credentials, self._create_gateway)
        self.forward_port = port
        cloud_api.wait_for(self._running)
        self.require_bound()
        return self._forward(log)

    def _open_boot(self, secret, create, boot=None):
        """Record the boot on the host disk before the first request that can start a writer."""
        boot = self.journal.open(boot)['boot']
        self.owns_boot = True
        self.gateway_exit = None
        self._create('secrets', 'Secret', immutable=True, stringData=secret)
        self.journal.update(requested=True)
        try:
            pod = create(boot)
        except Rejected:
            self.journal.update(requested=False)
            raise
        self.pod_uid = pod['metadata']['uid']
        self.journal.update(pod=self.pod_uid)

    def _create_gateway(self, boot):
        return self._create_pod(boot, 'BOOT_PERMIT', '1Gi', {
            'name': 'gateway', 'args': ['127.0.0.1', '8001'],
            'envFrom': [{'secretRef': {'name': self.name}}],
            'env': [{'name': 'BOT_PERMIT_FILE', 'value': '/boot/BOOT_PERMIT'}],
        })

    def _create_pod(self, boot, permit, scratch, container):
        """The one Pod that may mount the volume. `permit` is the key of the boot Secret that it finds in /boot.

        The finalizer keeps a deleted Pod readable until the host has seen how its containers ended.
        """
        metadata = {'name': self.name, 'labels': {**self.metadata['labels'], BOOT_LABEL: boot},
                    'finalizers': [STOP_FINALIZER]}
        return self._create('pods', 'Pod', metadata=metadata, spec={
            'restartPolicy': 'Never', 'terminationGracePeriodSeconds': 60,
            'automountServiceAccountToken': False, 'enableServiceLinks': False,
            'securityContext': {'runAsNonRoot': True, 'runAsUser': 10001, 'runAsGroup': 10001,
                                'fsGroup': 10001, 'seccompProfile': {'type': 'RuntimeDefault'}},
            'containers': [{
                **container, 'image': self.cluster.image,
                'resources': {'requests': {'cpu': '250m', 'memory': '512Mi'}, 'limits': {'cpu': '2', 'memory': '2Gi'}},
                'securityContext': {'allowPrivilegeEscalation': False, 'readOnlyRootFilesystem': True,
                                    'capabilities': {'drop': ['ALL']}},
                'volumeMounts': [{'name': 'data', 'mountPath': '/unit'}, {'name': 'tmp', 'mountPath': '/tmp'},
                                 {'name': 'permit', 'mountPath': '/boot', 'readOnly': True}],
            }],
            'volumes': [{'name': 'data', 'persistentVolumeClaim': {'claimName': self.name}},
                        {'name': 'tmp', 'emptyDir': {'sizeLimit': scratch}},
                        {'name': 'permit', 'secret': {'secretName': self.name, 'defaultMode': 0o440,
                                                      'items': [{'key': permit, 'path': permit}]}}],
        })

    def _forward(self, log):
        return subprocess.Popen(['kubectl', '--context', self.cluster.context, '-n', self.cluster.namespace,
                                 'port-forward', '--address=127.0.0.1', 'pod/' + self.name, f'{self.forward_port}:8001'],
                                stdout=log, stderr=log, start_new_session=True)

    def reconnect(self, run_id):
        if not self.owns_boot or not self.pod_uid or not run_id or self.reconnected_run == run_id:
            return False
        self.cluster.verify_namespace()
        if not self._running(allow_missing=True):
            return False
        self.reconnected_run = run_id
        if self.child.poll() is None:
            self.child.terminate()
        self.child.wait(timeout=5)
        with self.log.open('a') as log:
            self.child = self._forward(log)
        deadline = time.monotonic() + 10
        while self.child.poll() is None and time.monotonic() < deadline:
            try:
                if httpx.get(self.url + '/health/ready', timeout=1, trust_env=False).is_success:
                    self.cluster.verify_namespace()
                    if self._running() and self.child.poll() is None:
                        return True
                    break
            except httpx.TransportError:
                pass
            time.sleep(.1)
        raise RuntimeError('Gateway port-forward recovery failed')

    def confirm_exit(self):
        super().confirm_exit()
        if self._get('pods'):
            raise RuntimeError('port-forward ended while the Gateway Pod still exists')

    def _evict(self):
        """End the recorded boot. The record goes last, and only after the writer is proven or attested stopped."""
        self.cluster.verify_namespace()
        record, pod = self.journal.read(), self._get('pods')
        if pod:
            self._end_writer(record, pod)
        elif record and record['requested'] and not record['stopped']:
            raise WriterFence(f'Gateway Pod of boot {record["boot"]} is gone without stop evidence; '
                              f'node {record["node"]} may still run it; stop the host and use cloud_recovery.py')
        self._remove('secrets')
        self.journal.clear()
        self.owns_boot = False
        self.pod_uid = None

    def _end_writer(self, record, pod):
        """Evidence from before this Pod was seen does not cover it, because a lost create request can still land."""
        identity = pod['metadata']['uid']
        boot = pod['metadata']['labels'].get(BOOT_LABEL, identity)
        record = record or self.journal.open(boot)
        if record['boot'] != boot or record['pod'] not in (None, identity):
            raise WriterFence('the Gateway Pod does not belong to the recorded boot')
        self.pod_uid = identity
        covered = record['stopped'] if record['pod'] == identity else None
        record = self.journal.update(requested=True, pod=identity, node=pod['spec'].get('nodeName') or record['node'],
                                     stopped=covered)
        if not pod['metadata'].get('deletionTimestamp'):
            self._delete('pods', pod)
        if not record['stopped']:
            cloud_api.wait_for(self._writer_stopped)
        cloud_api.wait_for(self._pod_released)

    def _writer_stopped(self):
        pod = self._get('pods')
        if not pod:
            raise WriterFence('Gateway Pod vanished before its containers were reported stopped; '
                              'stop the host and use cloud_recovery.py')
        evidence = stop_evidence(pod)
        if evidence:
            seen = {'node': pod['spec']['nodeName']} if pod['spec'].get('nodeName') else {}
            self.journal.update(stopped=evidence, **seen)
            self.gateway_exit = exit_code(pod, 'gateway')
        return evidence is not None

    def unquiesced(self):
        """The child here is only the port-forward, so the report of the kubelet on the Gateway container decides."""
        if self.child or self.lease or self.owns_boot or self.journal.read():
            return 'no confirmed stop'
        if self.gateway_exit is None:
            return 'the kubelet did not report how the Gateway ended'
        if self.gateway_exit not in (0, 128 + signal.SIGTERM):
            return f'the Gateway ended with {self.gateway_exit} instead of a clean stop'
        return None

    def _pod_released(self):
        """Take off this backend's own finalizer only. The API server and the kubelet still decide on the removal."""
        pod = self._get('pods')
        if pod and STOP_FINALIZER in (pins := pod['metadata'].get('finalizers', [])):
            metadata = {key: pod['metadata'][key] for key in ('uid', 'resourceVersion')}
            metadata['finalizers'] = [pin for pin in pins if pin != STOP_FINALIZER]
            try:
                self.cluster.request(f'{self.base}/pods/{self.name}', 'PATCH', {'metadata': metadata}, missing=True)
            except Rejected as error:
                if error.status != 409:
                    raise
                return False
            pod = self._get('pods')
        return pod is None

    def _gone(self):
        if self.owns_boot:
            self._evict()

    def destroy(self):
        self.refuse_restoration()
        super().destroy()
        if self.volume is None or not self.identity.unknown:
            self._verify_registration()
        claim = self._get('persistentvolumeclaims')
        if claim:
            if claim['metadata'].get('deletionTimestamp'):
                cloud_api.wait_for(lambda: self._get('persistentvolumeclaims') is None)
            elif not self._bound(claim):
                raise RuntimeError('claim not bound; reconcile storage before deleting')
            else:
                self._remove('persistentvolumeclaims', claim)
        try:
            cloud_api.wait_for(lambda: not self._volumes_left())
        except Unconfirmed as error:
            raise RuntimeError(f'{error}; volumes {self._volumes_left()} of claim '
                               f'{self.cluster.namespace}/{self.name} are not reclaimed') from error
        if self.snapshots:
            self.snapshots.purge()

    def residue(self):
        self.cluster.verify_namespace()
        left = super().residue()
        left.extend(kind for kind in ('pods', 'secrets', 'persistentvolumeclaims') if self._get(kind))
        if self.journal.path.exists():
            left.append(str(self.journal.path))
        left.extend(self._volumes_left())
        left.extend(f'attachment:{node}' for node in self.attachments())
        if self.snapshots:
            left.extend(self.snapshots.residue())
        return left
