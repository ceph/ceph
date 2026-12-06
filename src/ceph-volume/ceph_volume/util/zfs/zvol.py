"""ZFS volume (zvol) helpers: listing, reading and setting ceph:* properties."""

import logging
from typing import Dict, List, Optional

from ceph_volume import process, sys_info

logger = logging.getLogger(__name__)


# Every ceph:* user property this plugin sets, on a pool or on a zvol.
# This is the OSD metadata store: the ZFS counterpart of the ceph.*
# LVM tags, named after them so the two backends read alike.
#
# Reading these by name rather than asking for `all` is what keeps the
# read bounded: `zfs get all` on a host with many snapshots runs to
# hundreds of thousands of lines, nearly all of it properties nobody
# here looks at.  tag_zvol() and zpool.tag_pool() set nothing outside
# this list, which a test checks, so a property added without being
# listed here does not go unnoticed.
#
# On the pool, written by zpool.tag_pool():
#   managed_by    the only test for "this pool is ours"; everything
#                 destructive is gated on it.  No LVM counterpart --
#                 there a ceph.* tag on the LV is itself the marker.
#   osd_id        what find_osd() matches on
#   osd_fsid      the same
#   cluster_name  the cluster activate reconstructs the OSD under,
#                 falling back to ceph_volume.conf.cluster
#   type          block/db/wal, so a pool dedicated to metadata says so
#   zvol_name     which zvol holds the pool's block device.  The
#                 counterpart of LVM's ceph.block_uuid: a record of the
#                 volume behind the device.  find_osd() does not need it,
#                 because it resolves the zvol by ceph:type, but
#                 `prepare` prints it among the commands that finish a
#                 rollback by hand.
#
# On the zvol, written by tag_zvol():
#   type                block/db/wal.  This is the one find_osd() leans
#                       on: it walks a pool's zvols and reads this to
#                       tell which is which.
#   osd_id, osd_fsid    identification, as on the pool
#   cluster_name        as on the pool
#   cluster_fsid        the cluster's own fsid, for prime-osd-dir
#   objectstore         bluestore
#   crush_device_class  hdd/ssd, as handed to `ceph osd new`
#   block_device        the block zvol's path; read by `zfs list`
#   db_device           the db zvol's path, and
#   wal_device          the wal zvol's path: cross-links that matter when
#                       db or wal lives in a pool of its own, where the
#                       walk over one pool's zvols would never reach it.
#
# Four names sit on both a pool and its zvols -- osd_id, osd_fsid,
# cluster_name and type -- so each read asks for the whole set and
# throws away the dashes zfs returns for the rest.  One list that
# cannot drift beats two that can.
CEPH_PROPERTIES = (
    'ceph:block_device',
    'ceph:cluster_fsid',
    'ceph:cluster_name',
    'ceph:crush_device_class',
    'ceph:db_device',
    'ceph:managed_by',
    'ceph:objectstore',
    'ceph:osd_fsid',
    'ceph:osd_id',
    'ceph:type',
    'ceph:wal_device',
    'ceph:zvol_name',
)


def all_zvols(pools: List[str]) -> Dict[str, List[Dict[str, str]]]:
    """
    Every zvol in the named pools, grouped by the pool it lives in,
    from one `zfs list -H -p -t volume -o name,volsize <pools...>`:

      {'ceph-osd-0': [{'name': 'osd-block-f82dade2-...',
                       'dataset': 'ceph-osd-0/osd-block-f82dade2-...',
                       'size': '1834568089600'}]}

    `zfs list` takes any number of datasets, so this is one call for
    every pool at once, and -p gives the exact byte count rather than
    the 1.67T a person sees.

    Naming the pools matters as much as naming no dataset would: left
    to itself zfs walks every dataset on the host, and a pool holding
    a few hundred thousand snapshots makes that walk the most
    expensive thing in the run even though -t volume means none of it
    is reported.  The pools this plugin made are known from the pool
    properties, which are cheap, so the walk is kept inside them.

    What it reads, one line per zvol, tab separated:

      ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c\t1834568089600
      ceph-osd-1/osd-block-378aeb3a-32e4-4c69-b89e-0d83f5ea2881\t1834568089600

    Returns nothing for an empty pool list rather than reading the
    whole host.
    """
    volumes: Dict[str, List[Dict[str, str]]] = {}
    if not pools:
        return volumes
    command = ['/sbin/zfs', 'list', '-H', '-p', '-t', 'volume',
               '-o', 'name,volsize'] + list(pools)
    out, err, rc = process.call(command, verbose_on_failure=False)
    if rc != 0 or not out:
        return volumes
    for line in out:
        # -H separates the fields with a tab precisely so a value may
        # hold spaces, so there is no splitting on whitespace to fall
        # back to: a line without tabs is not a record and is skipped.
        fields = line.split('\t')
        if len(fields) < 2:
            continue
        dataset, volsize = fields[0], fields[1]
        volumes.setdefault(dataset.split('/', 1)[0], []).append({
            'dataset': dataset,
            'name': dataset.split('/', 1)[-1],
            'size': volsize,
        })
    return volumes

def all_zvol_properties(pools: List[str]) -> Dict[str, Dict[str, str]]:
    """
    The ceph:* properties of every zvol in the named pools, keyed by
    dataset, from one `zfs get -H -o name,property,value -t volume -r
    <properties> <pools...>`.

    The properties are named one by one instead of asking for `all`,
    and the pools are named instead of letting zfs walk the host: both
    keep this bounded on a machine with many datasets.  Asking for
    `all` on one such host returned two hundred thousand lines and
    thirty-nine megabytes, none of which is read here beyond the dozen
    properties in CEPH_PROPERTIES.

    The option order matters: `zfs get ... all -t volume` is rejected
    with "cannot open '-t'", because everything after the property
    list is read as a dataset name.

    What it reads, for one zvol:

      ceph-osd-1/osd-block-378aeb3a-...\tceph:osd_id\t1
      ceph-osd-1/osd-block-378aeb3a-...\tceph:type\tblock

    A property that is not set reads as a dash, which is dropped, so a
    zvol with none gets an entry holding an empty dict.
    """
    datasets: Dict[str, Dict[str, str]] = {}
    if not pools:
        return datasets
    command = ['/sbin/zfs', 'get', '-H', '-o', 'name,property,value',
               '-t', 'volume', '-r',
               ','.join(CEPH_PROPERTIES)] + list(pools)
    out, err, rc = process.call(command, verbose_on_failure=False)
    if rc != 0 or not out:
        return datasets
    for line in out:
        # -H separates the fields with a tab precisely so a value may
        # hold spaces, so there is no splitting on whitespace to fall
        # back to: a line without tabs is not a record and is skipped.
        fields = line.split('\t')
        if len(fields) < 3:
            continue
        dataset, key, value = fields[0], fields[1], fields[2]
        properties = datasets.setdefault(dataset, {})
        if key.startswith('ceph:') and value != '-':
            properties[key[len('ceph:'):]] = value
    return datasets

def forget_pools() -> None:
    """
    Drops the per-run view of pools and zvols that
    ceph_volume.util.zfs.zpool.get_pools() builds in sys_info.

    It lives here rather than beside get_pools() because both this
    module and zpool call it after a `zfs set` or a `zpool set`, which
    makes what was read before that call wrong.
    """
    sys_info.pools = {}

def set_properties(dataset: str, properties: Dict[str, str]) -> None:
    """
    Sets ZFS user properties on a dataset (zvol or filesystem).
    Keys with an empty or None value are skipped.
    """
    for key, value in properties.items():
        if not value:
            continue
        logger.debug('Setting %s=%s on %s', key, value, dataset)
        process.run(['/sbin/zfs', 'set', '{}={}'.format(key, value), dataset])
    # what was read before this call no longer describes the dataset
    forget_pools()


def tag_zvol(dataset: str, osd_id: str, osd_fsid: str,
             cluster_name: str, cluster_fsid: str,
             objectstore: str, crush_device_class: str,
             device_type: str = 'block',
             metadata_devices: Optional[Dict[str, str]] = None,
             block_zvol_path: Optional[str] = None) -> None:
    """
    Sets ceph:* user properties on a zvol -- the metadata store
    equivalent to LVM tags.

    *metadata_devices* maps ``'db'``/``'wal'`` to their zvol dataset
    paths (used for cross-links when *device_type* is ``'block'``).
    *block_zvol_path* is the ``/dev/zvol/...`` path of the main block
    zvol (used for cross-links when tagging a db or wal zvol).
    """
    properties: Dict[str, str] = {
        'ceph:osd_id': str(osd_id),
        'ceph:osd_fsid': str(osd_fsid),
        'ceph:cluster_name': str(cluster_name),
        'ceph:cluster_fsid': cluster_fsid,
        'ceph:type': device_type,
        'ceph:objectstore': str(objectstore),
        'ceph:crush_device_class': crush_device_class or '',
    }
    if device_type == 'block' and metadata_devices:
        for other in ('db', 'wal'):
            other_dataset = metadata_devices.get(other)
            if other_dataset:
                properties['ceph:{}_device'.format(other)] = \
                    '/dev/zvol/{}'.format(other_dataset)
    elif device_type != 'block' and block_zvol_path:
        properties['ceph:block_device'] = block_zvol_path
    set_properties(dataset, properties)


def create_cmd(size: str, dataset: str, thin: bool = False) -> List[str]:
    """
    Builds a ``zfs create -V`` command for a zvol.
    Pass *thin=True* for a sparse (-s) zvol.
    """
    cmd = ['/sbin/zfs', 'create']
    if thin:
        cmd.append('-s')
    cmd.extend(['-V', size, dataset])
    return cmd
