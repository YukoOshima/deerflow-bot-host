"""What the cluster shows about volumes: which one belongs to a claim, what tells it from another one, and where it is attached."""
from typing import NamedTuple

from bot_host.cloud.cloud_api import STORAGE_API, is_name, section

VOLUMES = '/api/v1/persistentvolumes'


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
        """The driver and its handle, as `disk` reads them from a volume. None: not recorded."""
        return self[2:] if self.valid else None


def disk(volume):
    """The CSI driver and handle of a volume, or None for a volume of another kind."""
    if 'csi' not in volume['spec']:
        return None
    source = section(volume['spec'], 'csi', 'CSI source of a volume')
    found = source.get('driver'), source.get('volumeHandle')
    if not all(isinstance(value, str) and value for value in found):
        raise RuntimeError('a volume has a missing or malformed CSI driver or handle')
    return found


def read_volume(cluster, name):
    return cluster.request(f'{VOLUMES}/{name}', missing=True)


def attached_nodes(cluster, volumes):
    """Nodes that the cluster lists for one of the volumes, each given by its name or by its disk.

    Every attachment must have exactly one valid source, because an unclear one could be the one that matters. A volume that
    a Pod defines inline has no PersistentVolume, so only its disk can match.
    """
    nodes = []
    for item in cluster.listing(STORAGE_API + '/volumeattachments'):
        spec = section(item, 'spec', 'volume attachment')
        source = section(spec, 'source', 'source of a volume attachment')
        node = spec.get('nodeName')
        if 'inlineVolumeSpec' in source:
            target = disk({'spec': section(source, 'inlineVolumeSpec', 'inline source of a volume attachment')})
            valid = target is not None and is_name(target[0])
        else:
            target = source.get('persistentVolumeName')
            valid = is_name(target)
        if len(source) != 1 or not valid or (target in volumes and not is_name(node)):
            raise RuntimeError('malformed volume attachment; cannot show that the volume is detached')
        if target in volumes:
            nodes.append(node)
    return nodes


def claimed_volumes(cluster, claim, registered):
    """Volumes whose claimRef names this claim, or that lead to its registered disk under any name.

    The claim name is unique to the registration. The names serve as proof of absence and for the operator. They are
    never registered or deleted.
    """
    claimed = []
    for item in cluster.listing(VOLUMES):
        name = section(item, 'metadata', 'listed volume').get('name')
        if not is_name(name):
            raise RuntimeError('a listed volume has a missing or malformed name')
        details = section(item, 'spec', f'listed volume {name}')
        if (found := disk(item)) and found == registered:
            claimed.append(name)
            continue
        if 'claimRef' not in details:
            continue
        owner = section(details, 'claimRef', f'claimRef of volume {name}')
        if not all(is_name(owner.get(key)) for key in ('namespace', 'name')):
            raise RuntimeError(f'the claimRef of volume {name} is malformed; cannot show that no volume is left')
        if (owner['namespace'], owner['name']) == (cluster.namespace, claim):
            claimed.append(name)
    return claimed


def matched_volume(cluster, claim):
    """The volume that proves to belong to the claim, its identity and whether the claim is bound, or None before it names one.

    This says nothing about the registration. A restore uses it for a volume that is not registered yet.
    """
    if not claim or claim['metadata'].get('deletionTimestamp'):
        raise RuntimeError('exclusive claim unavailable')
    spec = claim['spec']
    if spec.get('accessModes') != ['ReadWriteOncePod'] or spec.get('storageClassName') != cluster.storage:
        raise RuntimeError('expected exclusive storage class and ReadWriteOncePod')
    name = spec.get('volumeName')
    if name is None or name == '':
        return None
    phase = section(claim, 'status', 'claim').get('phase')
    if not is_name(name) or not is_name(phase):
        raise RuntimeError('the claim names a malformed volume or phase')
    volume = read_volume(cluster, name)
    pins = section(volume, 'metadata', 'volume').get('finalizers')
    details = section(volume, 'spec', 'volume')
    owner, source = details.get('claimRef'), details.get('csi')
    if not isinstance(owner, dict) or owner.get('uid') != claim['metadata']['uid']:
        raise RuntimeError('volume does not belong to this claim')
    if (details.get('persistentVolumeReclaimPolicy') != 'Delete' or not isinstance(source, dict)
            or not is_name(source.get('driver'))):
        raise RuntimeError('a CSI volume with Delete reclaim policy is required')
    if not isinstance(pins, list) or 'external-provisioner.volume.kubernetes.io/finalizer' not in pins:
        raise RuntimeError('CSI deletion protection is required')
    identity = VolumeIdentity(claim['metadata']['uid'], volume['metadata'].get('uid'), *disk(volume))
    if volume['metadata'].get('name') != name or not identity.valid:
        raise RuntimeError('the volume has a missing or malformed name or uid')
    return name, identity, volume, phase == 'Bound'
