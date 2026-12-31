"""Requests to the Kubernetes API of one namespace, and which answers are no evidence, so that the caller must stop."""
import re
import time

STORAGE_API = '/apis/storage.k8s.io/v1'


class Rejected(RuntimeError):
    """The API server answered that it did not apply the request."""

    def __init__(self, message, status):
        super().__init__(message)
        self.status = status


class Unconfirmed(RuntimeError):
    """The cluster answered, but did not reach the expected state in time."""


def is_name(value):
    return isinstance(value, str) and re.fullmatch('[A-Za-z0-9][A-Za-z0-9._-]{0,252}', value) is not None


def wait_for(read, timeout=120):
    deadline = time.monotonic() + timeout
    while not read():
        if time.monotonic() >= deadline:
            raise Unconfirmed('Kubernetes transition unconfirmed; retry after checking the cluster')
        time.sleep(1)


def section(found, key, resource):
    """One object inside an API answer. Without it the answer is no evidence, so the caller must stop."""
    value = found.get(key) if isinstance(found, dict) else None
    if isinstance(value, dict):
        return value
    raise RuntimeError(f'the {resource} is missing or malformed')


class Api:
    """One namespace through a client of the Kubernetes SDK. If the constructor fails, the caller closes the client."""

    def __init__(self, client, namespace):
        self.api, self.namespace = client, namespace
        self.namespace_uid = self._read_namespace_uid()

    def request(self, path, method='GET', body=None, missing=False):
        from kubernetes.client.exceptions import ApiException
        from urllib3.exceptions import HTTPError

        content = 'application/merge-patch+json' if method == 'PATCH' else 'application/json'
        try:
            result = self.api.call_api(path, method, body=body, auth_settings=['BearerToken'],
                                       header_params={'Content-Type': content, 'Accept': 'application/json'},
                                       response_type='object', _return_http_data_only=True, _request_timeout=(5, 30))
        except ApiException as error:
            if missing and error.status == 404:
                return None
            message = f'Kubernetes {method} {path} returned {error.status}'
            if error.status in (400, 401, 403, 404, 409, 422, 429):
                raise Rejected(message, error.status) from None
            raise RuntimeError(message) from None
        except HTTPError:
            raise RuntimeError(f'Kubernetes {method} {path} failed') from None
        if not isinstance(result, dict) or not result:
            raise RuntimeError('invalid Kubernetes response')
        return result

    def listing(self, path):
        """Every item of a collection. A partial or malformed answer raises, because callers prove absence with it."""
        found = self.request(path)
        metadata = section(found, 'metadata', f'listing of {path}')
        if (not isinstance(found.get('items'), list) or metadata.get('continue') not in (None, '')
                or metadata.get('remainingItemCount') is not None):
            raise RuntimeError(f'incomplete Kubernetes listing of {path}')
        return found['items']

    def verify_driver(self, driver):
        """Without an attach step no VolumeAttachment exists, so a volume could not be shown to be detached."""
        found = self.request(f'{STORAGE_API}/csidrivers/{driver}', missing=True)
        spec = found.get('spec') if found else None
        if not isinstance(spec, dict) or spec.get('attachRequired') is not True:
            raise RuntimeError(f'CSI driver {driver} must be registered and require attachment')

    def _read_namespace_uid(self):
        """The identity of the namespace. Two answers without one must not compare as the same namespace."""
        found = self.request(f'/api/v1/namespaces/{self.namespace}')
        uid = section(found, 'metadata', 'cloud namespace').get('uid')
        if not is_name(uid):
            raise RuntimeError('the cloud namespace has a missing or malformed uid')
        return uid

    def verify_namespace(self):
        if self._read_namespace_uid() != self.namespace_uid:
            raise RuntimeError('cloud namespace replaced')

    def close(self):
        self.api.close()
