"""One private Gateway Pod and one exclusive CSI claim per Bot registration."""
import json
import os
import re
import subprocess
import time

import httpx

from object_store import Snapshots
from runtime import ProcessRuntime


def required(key):
    value = os.environ.get(key, '').strip()
    if not value:
        raise ValueError(f'{key} is required for the Kubernetes backend')
    return value


def wait_for(read, timeout=120):
    deadline = time.monotonic() + timeout
    while not read():
        if time.monotonic() >= deadline:
            raise RuntimeError('Kubernetes transition unconfirmed; retry after checking the cluster')
        time.sleep(1)


class Cluster:
    def __init__(self):
        from kubernetes import config

        self.context = required('BOT_KUBE_CONTEXT')
        self.namespace = required('BOT_KUBE_NAMESPACE')
        self.image = required('BOT_KUBE_IMAGE')
        self.storage = required('BOT_KUBE_STORAGE_CLASS')
        self.bucket = os.getenv('BOT_SNAPSHOT_BUCKET')
        self.endpoint = os.getenv('BOT_SNAPSHOT_ENDPOINT')
        if not re.fullmatch('[a-z0-9][a-z0-9-]{0,62}', self.namespace):
            raise ValueError('invalid Kubernetes namespace')
        if self.endpoint and not self.bucket:
            raise ValueError('BOT_SNAPSHOT_ENDPOINT requires BOT_SNAPSHOT_BUCKET')
        if self.bucket:
            Snapshots(self.bucket, 'bots/check/', self.endpoint)
        self.api = config.new_client_from_config(context=self.context)
        try:
            namespace = self.request(f'/api/v1/namespaces/{self.namespace}')
            self.namespace_uid = namespace['metadata']['uid']
            self.target = json.dumps([self.namespace_uid, self.namespace, self.storage, self.bucket, self.endpoint])
        except Exception:
            self.close()
            raise

    def request(self, path, method='GET', body=None, missing=False):
        from kubernetes.client.exceptions import ApiException
        from urllib3.exceptions import HTTPError

        try:
            result = self.api.call_api(path, method, body=body, auth_settings=['BearerToken'],
                                       header_params={'Content-Type': 'application/json', 'Accept': 'application/json'},
                                       response_type='object', _return_http_data_only=True, _request_timeout=(5, 30))
        except ApiException as error:
            if missing and error.status == 404:
                return None
            raise RuntimeError(f'Kubernetes {method} {path} returned {error.status}') from None
        except HTTPError:
            raise RuntimeError(f'Kubernetes {method} {path} failed') from None
        if not isinstance(result, dict) or not result:
            raise RuntimeError('invalid Kubernetes response')
        return result

    def runtime(self, root, store):
        return KubernetesRuntime(root, self, store)

    def verify_namespace(self):
        current = self.request(f'/api/v1/namespaces/{self.namespace}')
        if current['metadata']['uid'] != self.namespace_uid:
            raise RuntimeError('cloud namespace replaced')

    def close(self):
        self.api.close()


class KubernetesRuntime(ProcessRuntime):
    def __init__(self, root, cluster, store):
        super().__init__(root)
        self.cluster, self.store = cluster, store
        self.unit, self.volume = store.cloud_unit(root.name)
        self.name = 'bot-' + self.unit
        self.base = f'/api/v1/namespaces/{cluster.namespace}'
        self.metadata = {'name': self.name, 'labels': {'deerflow.io/unit': self.unit}}
        self.snapshots = Snapshots(cluster.bucket, f'bots/{self.unit}/', cluster.endpoint) if cluster.bucket else None
        self.owns_boot = False
        self.pod_uid = None
        self.reconnected_run = None

    def _get(self, resource):
        found = self.cluster.request(f'{self.base}/{resource}/{self.name}', missing=True)
        if found is not None and found['metadata'].get('labels', {}).get('deerflow.io/unit') != self.unit:
            raise RuntimeError(f'refusing foreign {resource} resource')
        if resource == 'pods' and found and self.pod_uid and found['metadata'].get('uid') != self.pod_uid:
            raise RuntimeError('Gateway Pod replaced')
        return found

    def _create(self, resource, kind, **fields):
        body = {'apiVersion': 'v1', 'kind': kind, 'metadata': self.metadata, **fields}
        return self.cluster.request(f'{self.base}/{resource}', 'POST', body)

    def _remove(self, resource, current=None):
        if current is None:
            current = self._get(resource)
        if current is None:
            return
        options = {'apiVersion': 'v1', 'kind': 'DeleteOptions', 'preconditions': {'uid': current['metadata']['uid']}}
        self.cluster.request(f'{self.base}/{resource}/{self.name}', 'DELETE', options, missing=True)
        wait_for(lambda: self._get(resource) is None)

    def _volume(self):
        return self.cluster.request('/api/v1/persistentvolumes/' + self.volume, missing=True) if self.volume else None

    def _bound(self, claim=None):
        if claim is None:
            claim = self._get('persistentvolumeclaims')
        if not claim or claim['metadata'].get('deletionTimestamp'):
            raise RuntimeError('exclusive claim unavailable')
        spec = claim['spec']
        if spec['accessModes'] != ['ReadWriteOncePod'] or spec['storageClassName'] != self.cluster.storage:
            raise RuntimeError('expected exclusive storage class and ReadWriteOncePod')
        if not spec.get('volumeName'):
            return False
        self.store.bind_volume(self.unit, spec['volumeName'])
        self.volume = spec['volumeName']
        volume = self._volume()
        if not volume or volume['spec'].get('claimRef', {}).get('uid') != claim['metadata']['uid']:
            raise RuntimeError('volume does not belong to this claim')
        if volume['spec'].get('persistentVolumeReclaimPolicy') != 'Delete' or not volume['spec'].get('csi'):
            raise RuntimeError('a CSI volume with Delete reclaim policy is required')
        if 'external-provisioner.volume.kubernetes.io/finalizer' not in volume['metadata'].get('finalizers', []):
            raise RuntimeError('CSI deletion protection is required')
        return claim['status']['phase'] == 'Bound'

    def provision(self):
        self.cluster.verify_namespace()
        super().provision()
        if self._get('pods') or self._get('secrets'):
            raise RuntimeError('earlier cloud boot still present; reconcile before restarting')
        if not self._get('persistentvolumeclaims'):
            if self.volume:
                raise RuntimeError('registered cloud volume missing')
            self._create('persistentvolumeclaims', 'PersistentVolumeClaim', spec={
                'accessModes': ['ReadWriteOncePod'], 'storageClassName': self.cluster.storage,
                'resources': {'requests': {'storage': '10Gi'}},
            })
        wait_for(self._bound)

    def _brokered(self, env):
        if self.policy is not None and self.policy['model'] == 'host':
            raise RuntimeError('Kubernetes units cannot reach the host model proxy')
        return ()

    def _running(self, *, allow_missing=False):
        pod = self._get('pods')
        if not pod and allow_missing:
            return False
        if not pod or pod['metadata'].get('deletionTimestamp') or pod.get('status', {}).get('phase') in ('Failed', 'Succeeded'):
            raise RuntimeError('Gateway Pod exited before the port-forward was ready')
        return pod.get('status', {}).get('phase') == 'Running'

    def _launch(self, env, port, log):
        if not self._bound():
            raise RuntimeError('claim is not bound')
        credentials = {key: env[key] for key in ('BOT_SESSION', 'BOOT_PERMIT', 'DEER_FLOW_INTERNAL_AUTH_TOKEN')}
        if 'BOT_DISPLAY_NAME' in env:
            credentials.update(BOT_DISPLAY_NAME=env['BOT_DISPLAY_NAME'], BOT_INSTRUCTIONS=env['BOT_INSTRUCTIONS'])
        if 'BOT_POLICY' in env:
            credentials['BOT_POLICY'] = env['BOT_POLICY']
        self._create('secrets', 'Secret', immutable=True, stringData=credentials)
        self.owns_boot = True
        pod = self._create('pods', 'Pod', spec={
            'restartPolicy': 'Never', 'terminationGracePeriodSeconds': 60,
            'automountServiceAccountToken': False, 'enableServiceLinks': False,
            'securityContext': {'runAsNonRoot': True, 'runAsUser': 10001, 'runAsGroup': 10001,
                                'fsGroup': 10001, 'seccompProfile': {'type': 'RuntimeDefault'}},
            'containers': [{
                'name': 'gateway', 'image': self.cluster.image, 'args': ['127.0.0.1', '8001'],
                'envFrom': [{'secretRef': {'name': self.name}}],
                'env': [{'name': 'BOT_PERMIT_FILE', 'value': '/boot/BOOT_PERMIT'}],
                'resources': {'requests': {'cpu': '250m', 'memory': '512Mi'}, 'limits': {'cpu': '2', 'memory': '2Gi'}},
                'securityContext': {'allowPrivilegeEscalation': False, 'readOnlyRootFilesystem': True,
                                    'capabilities': {'drop': ['ALL']}},
                'volumeMounts': [{'name': 'data', 'mountPath': '/unit'}, {'name': 'tmp', 'mountPath': '/tmp'},
                                 {'name': 'permit', 'mountPath': '/boot', 'readOnly': True}],
            }],
            'volumes': [{'name': 'data', 'persistentVolumeClaim': {'claimName': self.name}},
                        {'name': 'tmp', 'emptyDir': {'sizeLimit': '1Gi'}},
                        {'name': 'permit', 'secret': {'secretName': self.name, 'defaultMode': 0o440,
                                                      'items': [{'key': 'BOOT_PERMIT', 'path': 'BOOT_PERMIT'}]}}],
        })
        self.pod_uid = pod['metadata']['uid']
        self.forward_port = port
        wait_for(self._running)
        return self._forward(log)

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
        self.cluster.verify_namespace()
        self._remove('pods')
        self._remove('secrets')
        self.owns_boot = False
        self.pod_uid = None

    def _gone(self):
        if self.owns_boot:
            self._evict()

    def destroy(self):
        super().destroy()
        claim = self._get('persistentvolumeclaims')
        if claim:
            if claim['metadata'].get('deletionTimestamp') and self.volume:
                wait_for(lambda: self._get('persistentvolumeclaims') is None)
            elif not self._bound(claim):
                raise RuntimeError('claim not bound; reconcile storage before deleting')
            else:
                self._remove('persistentvolumeclaims', claim)
        wait_for(lambda: self._volume() is None)
        if self.snapshots:
            self.snapshots.purge()

    def residue(self):
        self.cluster.verify_namespace()
        left = super().residue()
        left.extend(kind for kind in ('pods', 'secrets', 'persistentvolumeclaims') if self._get(kind))
        if self._volume():
            left.append(self.volume)
        if self.snapshots:
            left.extend(self.snapshots.residue())
        return left
