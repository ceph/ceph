"""zpool helpers: vdev discovery, membership and ceph:* properties."""

import json
import logging
from typing import Any, Dict, List, Optional

from ceph_volume import conf, process, sys_info
from ceph_volume.util.zfs import dev_path
from ceph_volume.util.zfs.zvol import (
    CEPH_PROPERTIES,
    all_zvol_properties,
    all_zvols,
    forget_pools,
)
from ceph_volume.util.zfs.gpart import (
    Partition,
    device_on_disk,
    get_label_aliases,
    get_partitions,
    resolve_device,
)

logger = logging.getLogger(__name__)


# One leaf vdev: pool_name, vdev_name (None for a stripe member),
# vdev_type and path.
LeafVdev = Dict[str, Any]
# One device backing a pool: path, state and vdev_type.
VdevPath = Dict[str, str]

# `zpool status` prints these as headers of their own, with the devices
# of that class below them; they are not vdev groups and carry no index.
VDEV_SECTIONS = ('logs', 'log', 'cache', 'l2cache', 'spares', 'dedup',
                 'special')


def is_vdev_group(name: str) -> bool:
    """
    True for a group name `zpool status` prints above its members:
    mirror-0, raidz-1, raidz2-0.  A group is a kind and an index joined
    by a dash, which is what tells it from a device name.
    """
    kind, dash, index = name.rpartition('-')
    if not dash or not index.isdigit():
        return False
    if kind == 'mirror':
        return True
    return kind == 'raidz' or (kind.startswith('raidz')
                               and kind[len('raidz'):].isdigit())


def vdev_type(name: str) -> str:
    """
    'raidz2-0' -> 'raidz2', 'mirror-1' -> 'mirror', anything else as it
    is.

    Passing anything else through unchanged is what makes a cache or
    spare device report its section as its type: those sit directly
    under the "cache"/"spares" header with no group of their own, so
    the name handed in here is the section name.
    """
    if 'raidz' in name:
        return name.split('-')[0]
    if 'mirror' in name:
        return 'mirror'
    return name


def collect_leaf_vdevs(vdevs: Dict[str, Any], pool_name: str,
                       parent_name: str, leaves: List[LeafVdev]) -> None:
    """
    Walks the nested 'vdevs' of `zpool status -j` (root -> mirror/raidz ->
    leaf disks) and collects every leaf, with the group it sits in.
    """
    for name, vdev in vdevs.items():
        children = vdev.get('vdevs')
        if children:
            collect_leaf_vdevs(children, pool_name, name, leaves)
        elif vdev.get('path'):
            grouped = parent_name and parent_name != pool_name
            leaves.append({
                'pool_name': pool_name,
                'vdev_name': parent_name if grouped else None,
                'vdev_type': vdev_type(parent_name) if grouped else 'stripe',
                'path': vdev['path'],
            })


def zpool_leaf_vdevs_plaintext() -> List[LeafVdev]:
    """
    Fallback for `zpool status -j` (OpenZFS < 2.3, e.g. ZFS 2.2.x on
    FreeBSD 14): reads `zpool status -P`, where a leaf vdev is a line that
    starts with a full device path. Indentation tells a leaf of a group
    (mirror-0, raidz2-0, logs, cache, spares) from a direct child of the
    pool.

    The -P is load-bearing: a leaf is recognised by its line starting
    with a path, and without it zpool prints a bare name (da11) that
    nothing here would match.

    The layout, with <tab> for the tab every table line begins with:

        <tab>NAME                   STATE ...    header, ignored
        <tab>zfsraid                ONLINE       the pool
        <tab>  raidz2-0             ONLINE       a group
        <tab>    /dev/da11          ONLINE       its member
        <tab>logs                                a section
        <tab>  mirror-2             ONLINE       a group
        <tab>    /dev/gpt/datalog0  ONLINE       its member
        <tab>cache                               a section
        <tab>  /dev/gpt/datacache0  ONLINE       no group of its own

    Because of that tab the real indentation is 1, 3 and 5 rather than
    the 8, 10 and 12 a terminal shows. Only relative depth is compared,
    so both parse -- but a fixture typed off a screen is not what zpool
    writes.

    A device under "logs" therefore reports the mirror it belongs to,
    while one under "cache" reports "cache": a group inside a section
    overwrites the section, and a section with nothing between it and
    the device stays the nearest enclosing name. Plain stripe members
    have no name above them at all and come back with vdev_name None.
    """
    command = ['/sbin/zpool', 'status', '-P']
    out, err, rc = process.call(command, verbose_on_failure=False)
    leaves: List[LeafVdev] = []
    if rc != 0 or not out:
        return leaves
    pool: Optional[str] = None
    group: Optional[str] = None
    group_indent = -1
    for line in out:
        stripped = line.strip()
        indent = len(line) - len(line.lstrip())
        if stripped.startswith('pool:'):
            names = stripped[len('pool:'):].split()
            if names:
                pool = names[0]
                group = None
                group_indent = -1
            continue
        # Group names (mirror-N, raidz-N) and section headers (logs,
        # cache, spares, dedup, special) are both matched here, one
        # indentation level apart. A section header can be the only
        # thing on its line, so nothing may be required after it: a
        # cache device was being reported as a plain stripe member
        # because "cache" never matched.
        fields = stripped.split()
        if fields and (fields[0] in VDEV_SECTIONS or is_vdev_group(fields[0])):
            group = fields[0]
            group_indent = indent
            continue
        if not pool or not fields or not fields[0].startswith('/'):
            continue
        # Deeper than the name above it means it belongs to it. This
        # leans on zpool printing the sections after the pool's own
        # vdevs, which it does: a plain stripe member turning up after
        # a "cache" header, at the depth a group name has, would be
        # read as a cache device.
        member_of = group if group is not None and indent > group_indent else None
        leaves.append({
            'pool_name': pool,
            'vdev_name': member_of,
            'vdev_type': vdev_type(member_of) if member_of else 'stripe',
            'path': fields[0],
            # the column after the path, which is what the per-pool vdev
            # list reports; a line with nothing after the path has none
            'state': fields[1] if len(fields) > 1 else '',
        })
    return leaves


def zpool_supports_json() -> bool:
    """
    True when `zpool status -j` exists, which is OpenZFS 2.3 and newer.

    Running `zpool status -j` and reading the exit status would be the
    obvious probe, but ceph_volume.process logs every command that
    fails at WARNING and offers no way to turn that off, so a host on
    2.2 would record a zpool usage error on every single run.  Read the
    version instead: `zpool version` prints a first line of the form
    "zfs-2.2.6-FreeBSD_g33174af15".

    What it reads, from the two hosts this was developed on:

      zfs-2.2.9-FreeBSD_g079ba86d7        (FreeBSD 14, no -j)
      zfs-kmod-2.2.9-FreeBSD_g079ba86d7

      zfs-2.4.2-1-FreeBSD_g6330a45b0      (FreeBSD 15.1, -j works)
      zfs-kmod-2.4.2-1-FreeBSD_g6330a45b0

    Only the first line is read. On 2.2.9 `zpool status -j` answers
    "invalid option 'j'" with exit status 2.

    Cached: this is a build constant, and it used to be read once per
    pool on every run.
    """
    out, err, rc = process.call(['/sbin/zpool', 'version'],
                                verbose_on_failure=False)
    if rc != 0 or not out:
        return False
    first = out[0].strip()
    if not first.startswith('zfs-'):
        return False
    # 'zfs-2.4.2-1-FreeBSD_g6330a45b0' -> '2.4.2' -> (2, 4)
    fields = first[len('zfs-'):].split('-')[0].split('.')
    if len(fields) < 2 or not (fields[0].isdigit() and fields[1].isdigit()):
        return False
    return (int(fields[0]), int(fields[1])) >= (2, 3)


def zpool_status() -> Dict[str, Any]:
    """
    One parsed `zpool status -j`, the whole host in a single call:

      {'ceph-osd-0': {'state': 'ONLINE', 'vdevs': {'ceph-osd-0':
         {'vdev_type': 'root', 'vdevs': {'da2': {'path': '/dev/da2',
          'state': 'ONLINE', 'vdev_type': 'disk', ...}}}}}, ...}

    Keyed by pool name, each pool holding the recursive vdev tree
    OpenZFS prints: a root vdev named after the pool, groups below it,
    devices below those, each level carrying vdev_type, state, class
    and -- on a leaf -- path.  That nesting is why this replaces the
    `zpool status -P` parser on 2.3 and newer: the structure is given
    rather than rebuilt from indentation.

    Empty on OpenZFS before 2.3, where the flag does not exist; the
    callers fall back to zpool_leaf_vdevs_plaintext() there.

    Cached, and no pool is named: `activate --all` on four OSDs ran
    `zpool status -j <pool>` twenty times.
    """
    if not zpool_supports_json():
        return {}
    out, err, rc = process.call(['/sbin/zpool', 'status', '-j'],
                                verbose_on_failure=False)
    if rc != 0 or not out:
        return {}
    try:
        data = json.loads(''.join(out))
    except (ValueError, TypeError):
        logger.debug('zpool status -j did not return usable JSON')
        return {}
    pools = data.get('pools')
    return pools if isinstance(pools, dict) else {}


def all_zpool_properties() -> Dict[str, Dict[str, str]]:
    """
    The ceph:* properties of every imported pool, keyed by pool name,
    from one `zpool get -H -o name,property,value <properties>`:

      {'ceph-osd-0': {'managed_by': 'ceph-volume-zfs', 'osd_id': '0',
                      ...},
       'zroot': {}}

    Naming no pool is what makes this one call instead of one per
    pool, and it doubles as the pool listing: zpool reports every pool
    for each property asked, with a dash where it is not set, so a
    pool with no ceph:* properties still gets an entry -- holding an
    empty dict -- and list_zpools() needs no `zpool list` of its own.

    The properties are named rather than asked for as `all`, which
    keeps the output a dozen lines a pool instead of ninety.

    What it reads:

      ceph-osd-0\tceph:managed_by\tceph-volume-zfs
      ceph-osd-0\tceph:osd_id\t0
      zroot\tceph:managed_by\t-

    Cached for the run; tag_pool() drops it, since a `zpool set` makes
    it stale.
    """
    command = ['/sbin/zpool', 'get', '-H', '-o', 'name,property,value',
               ','.join(CEPH_PROPERTIES)]
    out, err, rc = process.call(command, verbose_on_failure=False)
    pools: Dict[str, Dict[str, str]] = {}
    if rc != 0 or not out:
        return pools
    for line in out:
        # -H separates the fields with a tab precisely so a value may
        # hold spaces, so there is no splitting on whitespace to fall
        # back to: a line without tabs is not a record and is skipped.
        fields = line.split('\t')
        if len(fields) < 3:
            continue
        pool, key, value = fields[0], fields[1], fields[2]
        properties = pools.setdefault(pool, {})
        # a property that is not set on this pool reads as a dash
        if key.startswith('ceph:') and value != '-':
            properties[key[len('ceph:'):]] = value
    return pools


def build_pools() -> Dict[str, Any]:
    """
    Everything this run needs to know about ZFS, in one structure
    keyed by pool name:

      {'ceph-osd-0': {'properties': {'managed_by': 'ceph-volume-zfs',
                                     'osd_id': '0', ...},
                      'vdevs': [{'path': '/dev/da2', 'state': 'ONLINE',
                                 'vdev_type': 'disk'}],
                      'leaves': [{'pool_name': 'ceph-osd-0',
                                  'vdev_name': None,
                                  'vdev_type': 'stripe',
                                  'path': '/dev/da2', ...}],
                      'zvols': [{'dataset': 'ceph-osd-0/osd-block-...',
                                 'name': 'osd-block-...',
                                 'size': '1834568089600',
                                 'device': '/dev/zvol/ceph-osd-0/...',
                                 'properties': {...}}]},
       'zroot': {'properties': {}, ...}}

    Built from five commands whose count does not grow with the number
    of pools, OSDs or zvols:

      zpool version
      zpool get -H -o name,property,value <ceph properties>
      zpool status -j            (or status -P before OpenZFS 2.3)
      zfs list -H -p -t volume -o name,volsize <our pools>
      zfs get -H -o name,property,value -t volume -r <props> <our pools>

    The two zfs calls are scoped to the pools this plugin made, which
    the first call already named: left to themselves they walk every
    dataset on the host, and `zfs get all` on a machine with many
    snapshots runs to two hundred thousand lines.

    This is the pool half of the same idea as the disk half in
    sys_info.devices: read the machine once, then answer from what was
    read.  Before it, one list_ceph_zpools() cost twenty-two
    subprocesses, and `activate --all` on four OSDs ran it five times
    -- once in activate_all() and again per OSD through find_osd() --
    for a hundred and ten in total.

    'vdevs' is what a pool is made of and 'leaves' the same devices
    with the group each belongs to, which is what tells a disk's
    membership; both come from the one status read.
    """
    properties = all_zpool_properties()
    status = zpool_status()
    leaves = read_leaf_vdevs(status)
    # Only this plugin's own pools hold zvols worth reading, and
    # scoping the two zfs calls to them keeps zfs from walking every
    # dataset and snapshot on the host.
    ours = sorted(name for name, props in properties.items()
                  if props.get('managed_by') == 'ceph-volume-zfs')
    zvols = all_zvols(ours)
    zvol_properties = all_zvol_properties(ours)

    pools: Dict[str, Any] = {}
    for pool_name in properties:
        pool_zvols: List[Dict[str, Any]] = []
        for zvol in zvols.get(pool_name, []):
            # the zvol's own fields are strings; 'properties' below is a
            # dict, so this is wider than what all_zvols() hands over
            entry: Dict[str, Any] = dict(zvol)
            entry['device'] = '/dev/zvol/{}'.format(entry['dataset'])
            entry['properties'] = dict(
                zvol_properties.get(entry['dataset'], {}))
            pool_zvols.append(entry)
        pools[pool_name] = {
            'properties': dict(properties[pool_name]),
            'vdevs': pool_vdevs(pool_name, status, leaves),
            'leaves': [leaf for leaf in leaves
                       if leaf['pool_name'] == pool_name],
            'zvols': pool_zvols,
        }
    return pools


def get_zpool_leaf_vdevs() -> List[LeafVdev]:
    """
    Every leaf vdev of every imported pool, flattened out of the
    structure:
    [{'pool_name': 'zroot', 'vdev_name': 'mirror-0',
      'vdev_type': 'mirror', 'path': '/dev/gptid/fa257269-...'}, ...]
    vdev_name is None for a plain stripe member.

    This is what decides which disk belongs to which pool, so the disk
    half calls it once per run; answering from the structure is what
    keeps that from being a second `zpool status`.
    """
    return [dict(leaf)
            for pool in get_pools().values()
            for leaf in pool['leaves']]


def get_pools() -> Dict[str, Any]:
    """
    The run's view of every pool, built on first use and kept in
    sys_info for the rest of the run, the way sys_info.devices holds
    the disks.
    """
    if not sys_info.pools:
        sys_info.pools = build_pools()
    return sys_info.pools


def pool_vdevs(pool_name: str, status: Dict[str, Any],
               leaves: List[LeafVdev]) -> List[VdevPath]:
    """
    The devices backing one pool, from the status already read.  On
    OpenZFS before 2.3 there is no JSON to walk, so the same devices
    come from the plaintext leaf listing, which carries the state
    column beside each path.
    """
    if not status:
        return [{'path': leaf['path'],
                 'state': leaf.get('state', ''),
                 'vdev_type': 'disk'}
                for leaf in leaves if leaf['pool_name'] == pool_name]
    paths: List[VdevPath] = []
    collect_vdev_paths(status.get(pool_name, {}).get('vdevs') or {}, paths)
    return paths


def read_leaf_vdevs(status: Dict[str, Any]) -> List[LeafVdev]:
    """
    Every leaf vdev of every imported pool, out of the status already
    read: [{'pool_name': 'zroot', 'vdev_name': 'mirror-0',
    'vdev_type': 'mirror', 'path': '/dev/gptid/fa257269-...'}, ...]
    vdev_name is None for a plain stripe member.

    Takes the status rather than reading it, so build_pools() reads
    `zpool status` once.  An empty one means OpenZFS before 2.3, where
    the devices come from the plaintext listing instead.
    """
    if not status:
        return zpool_leaf_vdevs_plaintext()
    leaves: List[LeafVdev] = []
    for pool_name, pool in status.items():
        # 'vdevs' holds one root vdev named after the pool, and
        # every group hangs below it, so the walk from here finds
        # anything nested, a logs or cache group included.
        collect_leaf_vdevs(pool.get('vdevs') or {}, pool_name,
                           pool_name, leaves)
        # A pool that has them also carries these beside 'vdevs',
        # keyed either by a group name holding nested vdevs or by
        # the device itself. Pass the key as the parent so a
        # device sitting directly under one is reported as part of
        # that class rather than as a bare stripe member. Absent
        # keys cost nothing, and which of these OpenZFS actually
        # emits has not been seen on a live pool yet.
        for key in VDEV_SECTIONS:
            section = pool.get(key)
            if isinstance(section, dict):
                collect_leaf_vdevs(section, pool_name, key, leaves)
    return leaves


def get_zpool_membership(diskname: str,
                         partitions: Optional[List[Partition]] = None,
                         aliases: Optional[Dict[str, str]] = None,
                         leaves: Optional[List[LeafVdev]] = None) -> Dict[str, Any]:
    """
    Checks whether this disk (or any gpart partition on it) is a member of
    an imported zpool. A pool names its devices as it was created: by
    /dev/daNpM, but just as often by label (gpt/zfs0) or by gptid
    (gptid/<uuid>), so every vdev path is resolved to the device it stands
    for before it is compared with this disk.

    Returns a dict:
      {'in_pool': bool, 'pool_name': str or None, 'vdev_name': str or None,
       'vdev_type': str or None,
       'partitions': {'da4p3': {'pool_name': ..., 'vdev_name': ..., 'vdev_type': ...}}}
    The first four describe the first match; 'partitions' has every
    partition (or the bare disk) that is a member.
    """
    result: Dict[str, Any] = {'in_pool': False, 'pool_name': None,
                              'vdev_name': None, 'vdev_type': None,
                              'partitions': {}}
    if leaves is None:
        leaves = get_zpool_leaf_vdevs()
    if not leaves:
        return result
    if partitions is None:
        partitions = get_partitions(diskname)
    if aliases is None:
        aliases = get_label_aliases(partitions)
    for leaf in leaves:
        matched = device_on_disk(resolve_device(leaf['path'], aliases), diskname)
        if not matched:
            continue
        member = {'pool_name': leaf['pool_name'], 'vdev_name': leaf['vdev_name'],
                  'vdev_type': leaf['vdev_type']}
        result['partitions'][matched] = member
        if not result['in_pool']:
            result.update(in_pool=True, **member)
    return result


def get_zpool_ceph_properties(pool_name: str) -> Dict[str, str]:
    """
    The `ceph:*` user properties that
    ceph_volume.objectstore.zfs.Zfs._tag_zpool() sets on pools it
    creates, keyed without the 'ceph:' prefix.

    A pool is considered managed by this plugin only if it carries
    'managed_by' == 'ceph-volume-zfs'. Anything else -- an unrelated
    user pool, zroot -- has no such property and must never be
    treated as ours.
    """
    pool = get_pools().get(pool_name, {})
    return dict(pool.get('properties', {}))


def zpool_is_ceph_managed(pool_name: str) -> bool:
    """
    True only if the pool carries ceph:managed_by=ceph-volume-zfs,
    i.e. this plugin created it. Everything else is somebody else's
    pool.
    """
    props = get_zpool_ceph_properties(pool_name)
    return props.get('managed_by') == 'ceph-volume-zfs'


def list_zpools() -> List[str]:
    """
    Every zpool name on the system, imported pools only -- exported
    pools are not visible to zpool and so are absent here, which is
    why zap cannot lean on pool membership alone to decide that a disk
    is free.
    """
    return sorted(get_pools())


def collect_vdev_paths(vdevs: Dict[str, Any], paths: List[VdevPath]) -> None:
    """
    Recursively collects leaf vdev 'path' values from the nested
    'vdevs' structure of `zpool status -j`.
    """
    for name, vdev in vdevs.items():
        path = vdev.get('path')
        children = vdev.get('vdevs')
        if children:
            collect_vdev_paths(children, paths)
        elif path:
            paths.append({
                'path': path,
                'state': vdev.get('state', ''),
                'vdev_type': vdev.get('vdev_type', ''),
            })


def get_zpool_vdevs(pool_name: str) -> List[VdevPath]:
    """
    The physical devices backing one pool, as a list of dicts:
    [{'path': '/dev/ada0', 'state': 'ONLINE', 'vdev_type': 'disk'}].
    """
    pool = get_pools().get(pool_name, {})
    return [dict(vdev) for vdev in pool.get('vdevs', [])]


def list_ceph_zpools() -> List[Dict[str, Any]]:
    """
    Discovery entry point for `ceph-volume zfs list` and activate:
    every imported zpool this plugin created, identified by
    ceph:managed_by=ceph-volume-zfs.

    Returns a list of dicts, one per Ceph-managed pool:
      {
        'pool': 'ceph-osd-5',
        'properties': {...},        # pool-level ceph:* properties
        'vdevs': [                  # physical devices backing the pool
            {'path': '/dev/ada0', 'state': 'ONLINE', 'vdev_type': 'disk'},
        ],
        'zvols': [                  # each zvol with its own ceph:* props
            {'name': ..., 'dataset': ..., 'size': ...,
             'device': '/dev/zvol/<dataset>', 'properties': {...}},
        ],
      }

    Read from get_pools(), so calling this twice in a run -- which
    activate does, once in activate_all() and again per OSD through
    find_osd() -- costs nothing the second time.
    """
    results: List[Dict[str, Any]] = []
    for pool_name, pool in sorted(get_pools().items()):
        if pool['properties'].get('managed_by') != 'ceph-volume-zfs':
            continue
        results.append({
            'pool': pool_name,
            'properties': dict(pool['properties']),
            'vdevs': [dict(vdev) for vdev in pool['vdevs']],
            'zvols': [dict(zvol) for zvol in pool['zvols']],
        })
    return results


def pool_osd_users(pool_name: str) -> List[Dict[str, Any]]:
    """
    Every OSD that keeps a db or wal zvol in *pool_name*, and where
    that OSD's block pool is:

      [{'osd_id': '0', 'osd_fsid': '<fsid>', 'type': 'db',
        'dataset': 'ceph-osd-0-db/osd-db-<fsid>',
        'block_pool': 'ceph-osd-0', 'block_devices': ['/dev/da2']}]

    This is osd_metadata_pools() the other way round, and it is what
    `zap --destroy` needs when it is pointed at a dedicated db or wal
    disk rather than at the block disk.  Destroying that pool takes
    the db out from under an OSD that is otherwise untouched -- and
    out from under every other OSD with a zvol in the same pool.

    A block pool returns [] here: its own zvol is of type 'block', so
    nothing matches, and the check in zap stays off the path it
    already handles.

    `block_pool` is empty when that pool is not imported, which is not
    the same as "that OSD is gone": a caller must not read it as
    permission to destroy.  It is one of two signals, the other being
    whether the OSD's daemon answers on its admin socket.
    """
    pools = get_pools()
    pool = pools.get(pool_name)
    if not pool:
        return []
    # osd_fsid -> the pool that holds that OSD's block zvol.  One pass
    # over what get_pools() already read, rather than a scan per zvol.
    owners: Dict[str, Dict[str, Any]] = {}
    for name, other in pools.items():
        for zvol in other.get('zvols') or []:
            properties = zvol.get('properties') or {}
            if properties.get('type') != 'block':
                continue
            fsid = properties.get('osd_fsid') or ''
            if fsid:
                owners[fsid] = {
                    'pool': name,
                    'devices': [vdev['path']
                                for vdev in other.get('vdevs') or []],
                }
    users: List[Dict[str, Any]] = []
    for zvol in pool.get('zvols') or []:
        properties = zvol.get('properties') or {}
        device_type = properties.get('type') or ''
        if device_type not in ('db', 'wal'):
            continue
        fsid = properties.get('osd_fsid') or ''
        owner = owners.get(fsid, {})
        users.append({
            'osd_id': properties.get('osd_id') or '',
            'osd_fsid': fsid,
            'type': device_type,
            'dataset': zvol.get('dataset') or '',
            'block_pool': owner.get('pool', ''),
            'block_devices': owner.get('devices') or [],
        })
    return users


def osd_metadata_pools(pool_name: str) -> List[Dict[str, Any]]:
    """
    The separate db/wal pools belonging to the OSD whose block pool is
    *pool_name*, as that OSD's own block zvol records them:

      [{'type': 'db', 'pool': 'ceph-osd-0-db',
        'zvol': '/dev/zvol/ceph-osd-0-db/osd-db-<fsid>',
        'dataset': 'ceph-osd-0-db/osd-db-<fsid>',
        'devices': ['/dev/nda0'],
        'shared': []}]

    `devices` and `shared` are lists and not strings joined on a space:
    a caller prints them inside a command, and joining them here would
    leave it to quote a name it can no longer take apart.

    This is what `zap --destroy` needs to say out loud.  Destroying the
    block pool leaves these behind, and they are not harmless leftovers:
    a db pool still carries ceph:osd_id, so `ceph-volume zfs list` goes
    on reporting an OSD whose block device is gone, and the disk under
    it stays unusable until its labels are cleared.

    The record is read from the block zvol rather than by scanning for
    pools with a matching osd_fsid, because the zvol's properties are
    what `prepare` wrote and they survive the sibling being exported.
    `devices` is then filled in from the pool itself and is empty for a
    pool that is not imported -- the pool is still named, which is the
    part the person needs.

    A db or wal zvol carved out of the block pool itself (the
    `--block.db same-pool` form) is not listed: it goes with the pool
    being destroyed.

    `shared` names the datasets in that pool that are NOT this OSD's,
    and it decides what a caller may advise.  `prepare` creates a pool
    per OSD per device type and `zpool create` refuses a device that
    is already in a pool, so today one metadata device carries one
    OSD -- but nothing here relies on that.  A pool that holds a
    second OSD's zvol, or any zvol this code did not tag, must not be
    destroyed to get rid of one OSD, and telling someone to zap the
    disk it sits on would take the others with it.
    """
    pools = get_pools()
    pool = pools.get(pool_name)
    if not pool:
        return []
    block_properties: Dict[str, str] = {}
    for zvol in pool['zvols']:
        if zvol['properties'].get('type') == 'block':
            block_properties = zvol['properties']
            break
    found: List[Dict[str, Any]] = []
    for device_type in ('db', 'wal'):
        zvol_path = block_properties.get('{}_device'.format(device_type))
        if not zvol_path:
            continue
        prefix = '/dev/zvol/'
        if not zvol_path.startswith(prefix):
            logger.debug('ceph:%s_device on %s is not a zvol path: %r',
                         device_type, pool_name, zvol_path)
            continue
        sibling = zvol_path[len(prefix):].split('/')[0]
        if not sibling or sibling == pool_name:
            continue
        sibling_pool = pools.get(sibling) or {}
        vdevs = sibling_pool.get('vdevs') or []
        osd_fsid = block_properties.get('osd_fsid')
        # A zvol with no osd_fsid of ours counts as somebody else's:
        # an untagged zvol is exactly what must not be destroyed on a
        # guess.
        others = [zvol['dataset']
                  for zvol in sibling_pool.get('zvols') or []
                  if not osd_fsid
                  or zvol['properties'].get('osd_fsid') != osd_fsid]
        found.append({
            'type': device_type,
            'pool': sibling,
            'zvol': zvol_path,
            'dataset': zvol_path[len(prefix):],
            'devices': [vdev['path'] for vdev in vdevs],
            'shared': sorted(others),
        })
    return found


def tag_pool(pool_name: str, osd_id: str, osd_fsid: str,
             cluster_name: str,
             device_type: str = 'block',
             zvol_name: Optional[str] = None) -> None:
    """
    Sets a minimal set of ceph:* user properties on a zpool, so
    ``ceph-volume zfs list``/``activate`` can find Ceph-managed pools
    directly via ``zpool get``.
    """
    properties: Dict[str, str] = {
        'ceph:osd_id': str(osd_id),
        'ceph:osd_fsid': str(osd_fsid),
        'ceph:cluster_name': str(cluster_name),
        'ceph:managed_by': 'ceph-volume-zfs',
        'ceph:type': device_type,
    }
    if device_type == 'block' and zvol_name:
        properties['ceph:zvol_name'] = zvol_name
    set_properties(pool_name, properties)


def find_osd(osd_id: Optional[str] = None,
             osd_fsid: Optional[str] = None,
             default_cluster: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """
    Locates a prepared OSD by scanning Ceph-managed zpools for
    matching ``ceph:osd_id`` / ``ceph:osd_fsid`` properties.  Returns
    a dict with the block/db/wal device paths, or ``None``.

    This is the ZFS counterpart to LVM's tag lookup: everything
    needed to reconstruct the OSD directory lives in the ZFS
    properties ``prepare()`` wrote, so no external state is required.

    *default_cluster* is used as the cluster name when the pool does
    not carry one (falls back to ``ceph_volume.conf.cluster``).
    """
    for entry in list_ceph_zpools():
        props = entry['properties']
        if osd_id is not None and str(props.get('osd_id')) != str(osd_id):
            continue
        if osd_fsid is not None and props.get('osd_fsid') != osd_fsid:
            continue
        cluster_name = props.get('cluster_name')
        if not cluster_name:
            # Pools tagged before tag_pool() wrote this property. The
            # fallback keeps them activatable, but under the default
            # cluster name, which is wrong for any other name: say so
            # in the log so it can be traced to "zpool set".
            logger.debug(
                'zpool %s carries no ceph:cluster_name, falling back to %r',
                entry['pool'], default_cluster or conf.cluster)
        found: Dict[str, Any] = {
            'osd_id': props.get('osd_id'),
            'osd_fsid': props.get('osd_fsid'),
            'cluster_name': cluster_name or default_cluster or conf.cluster,
            'block': None,
            'db': None,
            'wal': None,
        }
        for zvol in entry['zvols']:
            ztype = zvol['properties'].get('type')
            if ztype in ('block', 'db', 'wal'):
                found[ztype] = zvol['device']
            for other in ('db', 'wal'):
                linked = zvol['properties'].get('{}_device'.format(other))
                if linked and not found[other]:
                    found[other] = linked
        if found['block']:
            return found
    return None


def set_properties(pool_name: str, properties: Dict[str, str]) -> None:
    """
    Sets ZFS user properties on a zpool.
    Keys with an empty or None value are skipped.
    """
    for key, value in properties.items():
        if not value:
            continue
        logger.debug('Setting %s=%s on zpool %s', key, value, pool_name)
        process.run(['/sbin/zpool', 'set', '{}={}'.format(key, value), pool_name])
    # what was read before this call no longer describes the pool
    forget_pools()


# `zdb -l` reports a pool's state as a number: these are
# POOL_STATE_ACTIVE, POOL_STATE_EXPORTED and POOL_STATE_DESTROYED.
# The difference matters when refusing a disk: an exported pool can
# still be imported, a destroyed one cannot.
ZFS_POOL_STATES = {'0': 'active', '1': 'exported', '2': 'destroyed'}

# What each state means for the person who just got a refusal. Keyed
# by the names in ZFS_POOL_STATES plus the fallback, so a lookup can
# never raise.
ZFS_LABEL_HINTS = {
    'active': 'The pool is not imported here, so it may be in use on '
              'another host.',
    'exported': 'It was exported, not destroyed, so it can still be '
                'imported -- here or elsewhere.',
    'destroyed': 'The pool was destroyed; these are leftover labels.',
    'unknown': 'zdb reported a state this version does not know.',
}


def read_zfs_labels(device: str) -> Dict[str, str]:
    """
    The ZFS labels written on a whole device, or {} when it carries
    none:

      {'name': 'zfsraid', 'state': '0', 'state_name': 'active',
       'pool_guid': '13337910419035150487', 'hostid': '2820233771',
       'hostname': 'zfs.digiware.nl'}

    This is what `zpool status` cannot tell you: it lists imported
    pools only, so a disk holding the labels of an *exported* pool
    looks free to every other check here -- no membership, and no
    partition table either, because a whole-disk member has none.
    `zpool create` without -f then refuses it, but only after
    `ceph osd new` has already taken an OSD id from the monitors.

    The exit status is the signal.  On a device with labels zdb prints
    them and exits 0; on one without it prints four lines and exits 2:

      failed to unpack label 0
      failed to unpack label 1
      failed to unpack label 2
      failed to unpack label 3

    A partitioned disk reports nothing even when one of its partitions
    holds a pool -- zdb reads the label at the whole-device offsets --
    so this never fires on a boot disk whose p3 carries zroot.

    Only the fields below are kept.  In particular the vdev_tree's
    `path` entries are NOT: they hold the device names as they were
    when the pool was created, and FreeBSD renumbers da* devices, so a
    label on da0 was seen in the field claiming `path: '/dev/da11'`.
    Trusting that would point at the wrong disk.

    Anything other than a clean exit 0 reads as "no labels", which is
    also what a zdb that could not open the device answers -- so a
    caller may act on a positive result and must not read a negative
    one as proof that a disk is blank.
    """
    out, err, rc = process.call(['/usr/sbin/zdb', '-l', dev_path(device)],
                                verbose_on_failure=False)
    if rc != 0 or not out:
        return {}
    wanted = ('name', 'state', 'pool_guid', 'hostid', 'hostname')
    labels: Dict[str, str] = {}
    for line in out:
        key, sep, value = line.strip().partition(': ')
        if not sep or key not in wanted:
            continue
        # The first occurrence is the pool's own; the vdev_tree below
        # repeats some of these for each member.
        labels.setdefault(key, value.strip().strip("'"))
    if not labels:
        # A clean exit with nothing recognisable in it is not a label.
        return {}
    labels['state_name'] = ZFS_POOL_STATES.get(labels.get('state', ''),
                                               'unknown')
    return labels


def pool_fraction_size(pool_name: str, fraction: float = 0.95) -> str:
    """
    Returns *fraction* of the pool's available bytes as an absolute
    size string suitable for ``zfs create -V``, rounded DOWN to a
    whole MiB.
    Must be called after the pool exists.

    Rounding down matters: `zfs create -V` rounds a size that is not a
    multiple of volblocksize up to the next one, silently, so an
    unaligned byte count hands out slightly more than the fraction
    asked for -- eating into the headroom the fraction exists to keep.

    What it reads is one line, the byte count on its own, because -H
    drops the header and the column padding and -p asks for the exact
    number rather than the 1.76T a person would be shown:

      139687915520
    """
    out, err, rc = process.call(
        ['/sbin/zfs', 'get', '-Hp', '-o', 'value', 'available', pool_name]
    )
    if rc != 0 or not out:
        raise RuntimeError(
            'Could not determine available space in zpool {}'.format(pool_name)
        )
    wanted = int(int(out[0].strip()) * fraction)
    mib = 1024 * 1024
    return str((wanted // mib) * mib)
