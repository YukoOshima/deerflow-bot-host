"""Host-side record of the one cloud boot that may still write a volume.

The cluster can forget a Pod that still runs: a force delete, a deleted Node and Pod garbage collection all remove the
API object without an answer from the kubelet. The record outlives them, so a missing Pod never counts as a stopped one.
"""
import json
import os
import re
import secrets
import time
from typing import NamedTuple

FIELDS = {'unit', 'boot', 'volume', 'requested', 'pod', 'node', 'stopped'}
NEVER_SCHEDULED = 'never scheduled'
TERMINATED = 'kubelet reported every container terminated'
UNSCHEDULED = 'unscheduled'
CONTAINER_KINDS = (('containers', 'containerStatuses'), ('initContainers', 'initContainerStatuses'),
                   ('ephemeralContainers', 'ephemeralContainerStatuses'))


def is_name(value):
    return isinstance(value, str) and re.fullmatch('[A-Za-z0-9][A-Za-z0-9._-]{0,252}', value) is not None


class VolumeIdentity(NamedTuple):
    """What tells a registered claim and volume from others with the same names. Without any value, only the name was registered."""
    claim_uid: str | None = None
    volume_uid: str | None = None
    driver: str | None = None
    handle: str | None = None

    @property
    def unknown(self):
        return all(value is None for value in self)

    @property
    def valid(self):
        return all(map(is_name, self[:3])) and isinstance(self.handle, str) and self.handle != ''

    @property
    def disk(self):
        """The driver and its handle, as `cloud.disk` reads them from a volume. None: not recorded."""
        return self[2:] if self.valid else None


def attestation(node):
    """The operator's word that no writer on this node is left."""
    return f'operator attested {node or UNSCHEDULED} at {int(time.time())}'


def _evidence_fits(record):
    """Whether the stop evidence has a known form and covers the Pod and the node of the same record."""
    stopped, pod, node = record['stopped'], record['pod'], record['node']
    if stopped is None:
        return True
    if not isinstance(stopped, str) or not record['requested']:
        return False
    if stopped == NEVER_SCHEDULED:
        return pod is not None and node is None
    if stopped == TERMINATED:
        return node is not None
    attested = re.fullmatch('operator attested ([^ ]+) at [0-9]+', stopped)
    return attested is not None and attested[1] == (node or UNSCHEDULED)


class WriterFence(RuntimeError):
    """An earlier writer is not proven stopped. Only evidence or an operator can release this."""


class BootJournal:
    def __init__(self, path, unit, registered_volume):
        self.path, self.unit, self.registered_volume = path, unit, registered_volume

    def read(self):
        try:
            with os.fdopen(os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW)) as stream:
                record = json.load(stream)
        except FileNotFoundError:
            return None
        except (OSError, ValueError) as error:
            raise WriterFence(f'unreadable boot record {self.path}; keep the unit stopped') from error
        return self._checked(record)

    def _checked(self, record):
        """The record, if this module could have written it for this unit. Anything else might hide a live writer."""
        if not isinstance(record, dict) or set(record) != FIELDS or record['unit'] != self.unit:
            raise WriterFence(f'boot record {self.path} does not describe this unit')
        pod, node = record['pod'], record['node']
        if (not is_name(record['boot']) or not is_name(record['volume']) or not isinstance(record['requested'], bool)
                or not all(value is None or is_name(value) for value in (pod, node))
                or (pod and not record['requested']) or (node and not pod) or not _evidence_fits(record)):
            raise WriterFence(f'boot record {self.path} is malformed or contradicts itself; keep the unit stopped')
        if record['volume'] != self.registered_volume():
            raise WriterFence(f'boot record {self.path} names another volume than the registration')
        return record

    def open(self, boot=None):
        if self.read():
            raise WriterFence('an earlier cloud boot is still recorded')
        return self._write({'unit': self.unit, 'boot': boot or secrets.token_hex(8),
                            'volume': self.registered_volume(), 'requested': False, 'pod': None, 'node': None, 'stopped': None})

    def update(self, **changes):
        record = self.read()
        if not record:
            raise WriterFence('boot record missing')
        if all(record[key] == value for key, value in changes.items()):
            return record
        return self._write({**record, **changes})

    def clear(self):
        if self.path.exists():
            self.path.unlink()
            self._sync_directory()

    def _write(self, record):
        self._checked(record)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_name(f'{self.path.name}-{secrets.token_hex(8)}')
        try:
            with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
                json.dump(record, stream)
                stream.flush()
                os.fsync(stream.fileno())
            temporary.replace(self.path)
        finally:
            temporary.unlink(missing_ok=True)
        self._sync_directory()
        return record

    def _sync_directory(self):
        directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)


def _by_name(items):
    """The items by name, or None unless each one is an object with a name of its own."""
    if not isinstance(items, list) or not all(isinstance(item, dict) and is_name(item.get('name')) for item in items):
        return None
    found = {item['name']: item for item in items}
    return found if len(found) == len(items) else None


def _ended(status):
    """Whether the kubelet saw this container run and end. An unknown end can carry an exit code too, but proves nothing."""
    state, container = status.get('state'), status.get('containerID')
    if not isinstance(state, dict) or set(state) != {'terminated'} or not isinstance(container, str) or not container:
        return False
    details = state['terminated']
    if not isinstance(details, dict) or type(details.get('exitCode')) is not int:
        return False
    reason = details.get('reason', '')
    return isinstance(reason, str) and 'unknown' not in reason.lower() and details.get('containerID', container) == container


def stop_evidence(pod):
    """Why this Pod object proves that its containers do not run, or None. A malformed or incomplete object proves nothing.

    The phase is no evidence: Pod garbage collection writes Failed for a node that never answered.
    Only the kubelet writes a terminated container state.
    """
    metadata, spec, status = pod.get('metadata'), pod.get('spec'), pod.get('status', {})
    if not all(isinstance(part, dict) for part in (metadata, spec, status)) or not metadata.get('deletionTimestamp'):
        return None
    if not _by_name(spec.get('containers')):
        return None
    node = spec.get('nodeName')
    if node in (None, ''):
        return None if any(status.get(reported) for _, reported in CONTAINER_KINDS) else NEVER_SCHEDULED
    if not is_name(node):
        return None
    for declared, reported in CONTAINER_KINDS:
        containers, statuses = _by_name(spec.get(declared, [])), _by_name(status.get(reported, []))
        if containers is None or statuses is None or set(containers) != set(statuses):
            return None
        if not all(map(_ended, statuses.values())):
            return None
    return TERMINATED


def exit_code(pod, name):
    """How one container of a Pod with stop evidence ended, or None if the kubelet reported no such container."""
    statuses = _by_name(pod.get('status', {}).get('containerStatuses')) or {}
    return statuses[name]['state']['terminated']['exitCode'] if name in statuses else None
