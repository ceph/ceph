"""ZFS volume (zvol) helpers: listing, reading and setting ceph:* properties."""

import logging
import os
import socket
import time
from typing import Dict, List, Optional

from ceph_volume import process, sys_info

logger = logging.getLogger(__name__)


# `zfs create -V` returns before the device node exists: OpenZFS
# creates it from its own thread, and devfs publishes it after that.
# A committer put it plainly in FreeBSD bug 262189 -- the node is
# created asynchronously, which is why the reproducer there has a
# `sleep 5` between the create and the first write.
ZVOL_DEVICE_TIMEOUT = 30.0
ZVOL_DEVICE_POLL = 0.2
# How many consecutive polls must find the device before it counts as
# settled.  Two, because the node can appear twice: OpenZFS first
# publishes it with the pool-wide default volmode, then removes it and
# republishes it with the volmode that was asked for (same bug
# report).  A single successful poll can land on the first,
# short-lived node, and the open would then fail a moment later.
ZVOL_DEVICE_CONFIRMATIONS = 2
# How zvols are exposed on FreeBSD.  The system default is `full`
# (`geom` is accepted as a synonym and stored as `full`; the mode is
# also settable host-wide through vfs.zfs.vol.mode).  In that mode
# every zvol is a GEOM provider, which means GEOM tastes it: it reads
# the first and last sectors looking for partition tables and labels.
# On a raw bluestore device that is at best wasted work and at worst a
# device GEOM has claimed and holds open, which ceph-osd then cannot
# get at.  `dev` publishes the same /dev/zvol/<pool>/<name> node as a
# plain character device with no tasting and no partition providers,
# which is what a raw application device wants.
#
# What `dev` costs, measured on both modes rather than assumed:
#
#   DIOCGMEDIASIZE                  works on both.  This is the one
#                                   BlkDev::get_size() needs.
#   DIOCGSECTORSIZE                 works on both.
#   DIOCGATTR GEOM::rotation_rate   fails on both -- ENOTTY on `dev`,
#                                   EOPNOTSUPP on `full`.
#   DIOCGATTR GEOM::candelete       answers 1 on both, even on the
#                                   `dev` node that is not a GEOM
#                                   provider.
#
# So nothing is lost: the GEOM attributes were already unavailable
# through a zvol in the default mode.  A zvol therefore always reads
# as rotational -- is_rotational() maps a failed ioctl to "probably
# spinny" -- which means an OSD on a pool of SSDs lands in the crush
# map as hdd unless the device class is given explicitly.  That is not
# something `full` would have fixed.
#
# candelete answering 1 does not make bluestore issue a discard
# either: on FreeBSD BlkDev::discard() is an unconditional
# -EOPNOTSUPP, and support_discard() only looks at candelete in a
# FREEBSD_WITH_TRIM build, a macro the tree never defines.
#
# The property is honoured at create time (`geom <class> list` shows
# only the `full` zvol as a provider), so FreeBSD bug 251828 -- where
# `zfs create -o volmode=` was ignored and the node always got the
# default mode -- does not apply to the versions this plugin targets.
ZVOL_VOLMODE = 'dev'


def device_is_openable(path: str) -> bool:
    """
    Whether *path* exists and can be opened for reading right now.

    os.path.exists() is not enough on its own: during the republish
    described above the name is briefly present while the node behind
    it is going away, and the open is what notices.
    """
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError as error:
        logger.debug('%s not openable yet: %s', path, error)
        return False
    os.close(fd)
    return True


def wait_for_device(path: str, timeout: float = ZVOL_DEVICE_TIMEOUT) -> None:
    """
    Blocks until *path* is a device that can be opened, or raises.

    Called after every `zfs create -V`.  Without it the next step
    works on a path that is merely a string: `ceph-bluestore-tool
    prime-osd-dir --dev /dev/zvol/...` fails with ENOENT, and the
    failure arrives after `ceph osd new` has already taken an id.
    """
    deadline = time.time() + timeout
    confirmations = 0
    while True:
        if device_is_openable(path):
            confirmations += 1
            if confirmations >= ZVOL_DEVICE_CONFIRMATIONS:
                return
        else:
            confirmations = 0
        if time.time() >= deadline:
            raise RuntimeError(
                'zvol device {} did not appear within {:g}s. Check `zfs list '
                '-t volume` and `ls /dev/zvol/`; a volmode of none would '
                'explain it, as would vfs.zfs.vol.mode'.format(path, timeout))
        time.sleep(ZVOL_DEVICE_POLL)


def admin_socket_path(cluster: Optional[str], osd_id: str) -> str:
    """
    Where ceph-osd puts an OSD's admin socket.  The name carries the
    cluster and the id, which is what makes a liveness check built on
    it per-OSD.

    cluster is optional because conf.cluster is: on the activate path
    it is read from the OSD's own properties and may not be set yet.
    """
    return '/var/run/ceph/{}-osd.{}.asok'.format(cluster or 'ceph', osd_id)


def asok_is_live(path: str) -> Optional[bool]:
    """
    Whether a daemon is listening on the admin socket *path*.

    True, False or None for "cannot tell".  This is how the ZFS
    backend decides whether an OSD is up, and it has to be per-OSD:
    the socket is named ``<cluster>-osd.<id>.asok``, so there is no
    way to confuse one OSD with another.  `service ceph_osd onestatus`
    cannot do that job, because the rc.d script's own check is not
    per-instance.

    A connect() is the test rather than the file's presence: an OSD
    that died without cleaning up leaves the socket behind, and
    connecting to it is refused.
    """
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.settimeout(0.5)
        sock.connect(path)
    except (FileNotFoundError, ConnectionRefusedError) as error:
        logger.debug('admin socket %s is not live: %s', path, error)
        return False
    except OSError as error:
        logger.debug('admin socket %s could not be probed: %s', path, error)
        return None
    finally:
        sock.close()
    return True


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


def create_cmd(size: str, dataset: str, thin: bool = False,
               volmode: str = ZVOL_VOLMODE) -> List[str]:
    """
    Builds a ``zfs create -V`` command for a zvol.
    Pass *thin=True* for a sparse (-s) zvol.

    volmode is set here rather than left to the pool or to
    vfs.zfs.vol.mode, so the device a given OSD gets does not depend
    on what the host happens to be tuned to.  See ZVOL_VOLMODE.
    """
    cmd = ['/sbin/zfs', 'create']
    if thin:
        cmd.append('-s')
    cmd.extend(['-o', 'volmode={}'.format(volmode)])
    cmd.extend(['-V', size, dataset])
    return cmd
