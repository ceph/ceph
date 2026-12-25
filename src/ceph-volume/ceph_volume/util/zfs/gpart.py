"""GEOM partition and label helpers for FreeBSD (gpart, glabel)."""

import json
import logging
from typing import Any, Dict, List, Optional

from ceph_volume import process
from ceph_volume.util.disk import human_readable_size
from ceph_volume.util.zfs import (
    normalize_diskname,
    strip_dev_prefix,
)


logger = logging.getLogger(__name__)


# gpart's BSD scheme takes up to 20 entries, so a disklabel letter runs
# a to t and not just a to h.
BSD_LETTERS = 'abcdefghijklmnopqrst'


# One partition as get_partitions() returns it; every value is a string.
Partition = Dict[str, str]
# gpart_list_all(): geom -> {scheme: str, parent: str, partitions: [Partition]}
GpartTables = Dict[str, Dict[str, Any]]


def part_index(part: Partition) -> int:
    """
    The index ``gpart delete -i`` wants, which is also the sort key for
    one gpart table: p4 before p5 and s1 before s2, by index rather
    than by the start sector gpart orders its output on.

    ``gpart list`` reports the index outright for every partition, and
    that is the only way to get it: a BSD partition is named by a
    letter (da0s1d), which says nothing about its index -- that one is
    index 4, because the BSD scheme reserves c.
    """
    index = part.get('index', '')
    return int(index) if index.isdigit() else 0


def gpart_list_all() -> GpartTables:
    """
    Every gpart table on the system, from one `gpart --libxo json list`,
    keyed by the geom the table sits on:

      {'ada0': {'scheme': 'GPT',
                'partitions': [{'name': 'ada0p1', 'index': '1',
                                'type': 'freebsd-zfs', ...}]},
       'md0s1': {'scheme': 'BSD', 'parent': 'md0', ...}}

    Called once per run, and naming no geom is what makes that
    possible.  Asking gpart per disk means a failed command for every
    disk without a table, and ceph_volume.process logs each of those at
    WARNING: a host whose pool members are whole disks recorded a "No
    such geom" error for every one of them.  Reading every table in one
    go also picks up nested ones, since an MBR slice carrying a BSD
    disklabel is a geom in its own right.

    What it reads, cut down to a single provider (the real output is one
    long line):

      {"__version": "1", "PART": [
        {"name":"md0s1","state":"OK","entries":"8","scheme":"BSD",
         "providers": [
           {"name":"md0s1d","mediasize":262144000,"sectorsize":512,
            "mode":"r0w0e0","rawtype":"27","type":"freebsd-zfs",
            "index":"4","offset":"157286400","start":"307200"}],
         "consumers": [{"name":"md0s1","mediasize":419430400}]}]}

    A geom carries the name of the device its table lives on, so the
    nesting is resolved from the other direction: the geom that offers
    that device as one of its partitions is the parent.  No device name
    is taken apart to find it, which is what makes this work with
    kern.geom.part.separator set.

    libxo is not consistent about types -- mediasize and sectorsize come
    out as JSON numbers while index, offset, start and end come out as
    strings -- so every field kept here is normalised to a string.

    This needs the --libxo support FreeBSD added to geom in 14.3;
    an older base system does not know the flag and this returns {}.
    """
    out, err, rc = process.call(['/sbin/gpart', '--libxo', 'json', 'list'],
                                verbose_on_failure=False)
    tables: GpartTables = {}
    if rc != 0 or not out:
        return tables
    try:
        geoms = json.loads('\n'.join(out)).get('PART', [])
    except ValueError:
        logger.warning('gpart did not return usable JSON; '
                       'FreeBSD 14.3 or newer is needed here')
        return tables

    owner_of = {}
    for geom in geoms:
        for provider in geom.get('providers', []):
            owner_of[provider.get('name')] = geom.get('name')

    for geom in geoms:
        name = geom.get('name')
        if not name:
            continue
        table: Dict[str, Any] = {'scheme': geom.get('scheme'),
                                 'partitions': []}
        if owner_of.get(name):
            table['parent'] = owner_of[name]
        for provider in geom.get('providers', []):
            part: Partition = {
                'name': provider.get('name', ''),
                'type': provider.get('type', ''),
                'index': str(provider.get('index', '')),
                'size_human': human_readable_size(
                    int(provider.get('mediasize') or 0)),
            }
            for key in ('label', 'rawuuid'):
                value = provider.get(key)
                if value and value != '(null)':
                    part[key] = value
            if provider.get('mode'):
                part['mode'] = provider['mode']
            table['partitions'].append(part)
        table['partitions'].sort(key=part_index)
        tables[name] = table
    return tables


def get_partitions(diskname: str,
                   tables: Optional[GpartTables] = None) -> List[Partition]:
    """
    Every partition on a disk, as a list of dicts:
    [{'name': 'ada0p1', 'index': '1', 'type': 'freebsd-boot',
      'size_human': '512.00 KB', 'label': 'gptboot0', ...}, ...].

    An MBR slice can hold a BSD disklabel of its own, and that label is
    a gpart table in its own right, so what it holds follows the slice
    in the list carrying 'parent' with the slice name.  A filesystem or
    a pool sitting on such a label would otherwise never be matched
    against the disk it is on.

    Returns an empty list if the disk has no partition table at all.
    """
    if tables is None:
        tables = gpart_list_all()
    result: List[Partition] = []
    for part in (tables.get(diskname) or {}).get('partitions', []):
        # copy, so that the per-disk keys added below never land on the
        # shared tables dict
        result.append(dict(part))
        nested = tables.get(part['name']) or {}
        for sub in nested.get('partitions', []):
            sub = dict(sub)
            sub['parent'] = part['name']
            result.append(sub)
    return result


def get_glabel_aliases() -> Dict[str, str]:
    """
    Every GEOM label on the system, from one `glabel status`:
    {'gpt/zfs0': 'ada2p3', 'gptid/fa257269-...': 'da4p3', ...}.

    This is the same for every disk, so get_disks() reads it once and
    hands it to get_label_aliases() per disk.
    """
    aliases: Dict[str, str] = {}
    out, err, rc = process.call(['/sbin/glabel', 'status'], verbose_on_failure=False)
    if rc != 0:
        return aliases
    for line in out:
        fields = line.split()
        if len(fields) >= 3 and fields[0] != 'Name':
            aliases[fields[0]] = fields[2]
    return aliases


def get_label_aliases(partitions: Optional[List[Partition]] = None,
                      glabel: Optional[Dict[str, str]] = None,
                      idents: Optional[Dict[str, str]] = None
                      ) -> Dict[str, str]:
    """
    Maps GEOM label names (gpt/zfs0, gptid/fa257269-..., diskid/DISK-...)
    to the device they stand for ('da4p3'). zpool, mount and swap often
    use these names, so comparing only with /dev/daNpM misses them.

    Built from `glabel status`, plus three fallbacks for the names
    glabel does not list: a partition's label and raw uuid, and a whole
    disk's serial.

    The serial one matters because `zpool create tank diskid/DISK-<s>`
    is a reasonable thing to do -- that name does not move when FreeBSD
    renumbers the da* devices -- and `zpool status` then reports the
    pool's member under that name.  Without the mapping, a disk that is
    in a pool looks free.  glabel normally lists these, but only while
    kern.geom.label.disk_ident.enable is on, and not at all if glabel
    itself fails.

    Pass `glabel` from get_glabel_aliases() to avoid running glabel
    again, and `idents` as {device: serial} -- `geom disk list` reports
    the serial as `ident`, so a caller that has already read the disks
    has it without running anything.
    """
    aliases = dict(glabel) if glabel is not None else get_glabel_aliases()
    for part in partitions or []:
        if part.get('label'):
            aliases.setdefault('gpt/' + part['label'], part['name'])
        if part.get('rawuuid'):
            aliases.setdefault('gptid/' + part['rawuuid'], part['name'])
    for device, ident in (idents or {}).items():
        # geom reports an empty ident for a disk that has no serial, and
        # 'diskid/DISK-' on its own would then match every one of them.
        if ident:
            aliases.setdefault('diskid/DISK-' + ident, device)
    return aliases


def resolve_device(path: str, aliases: Dict[str, str]) -> str:
    """'/dev/gptid/fa257269-...' -> 'da4p3'; plain names are returned as they are."""
    name = strip_dev_prefix(path)
    return aliases.get(name, name)


def device_on_disk(name: str, diskname: str) -> Optional[str]:
    """
    'da4p3' -> 'da4p3' when it is the disk or something on it, else None.

    What a partitioning scheme can put after the disk name on FreeBSD:
      p<n>      GPT partition                        da4p3
      s<n>      MBR slice, or an EBR one past s4     da4s1, da4s5
      s<n><l>   BSD disklabel inside a slice         da4s1a
      <l>       BSD disklabel on the raw disk        da4a
    gpart's BSD scheme takes up to 20 entries, so the disklabel letter
    runs a-t and not just a-h.  APM, LDM and BSD64 are left out: they
    describe Apple, Windows NT and DragonFly disks.

    Known gap: kern.geom.part.separator inserts a separator between the
    disk name and the partition name, so with that tunable set the names
    become da4.p3 and nothing matches here.
    """
    name = normalize_diskname(name)
    if name == diskname:
        return name
    if not name.startswith(diskname):
        return None
    rest = name[len(diskname):]
    if rest[0] in ('p', 's'):
        index = rest[1:]
        if rest[0] == 's' and index and index[-1] in BSD_LETTERS:
            # A BSD disklabel inside a slice: the letter follows the
            # slice number, as in da4s1a.
            index = index[:-1]
        return name if index.isdigit() else None
    if len(rest) == 1 and rest in BSD_LETTERS:
        return name
    return None


def get_gpart_info(diskname: str,
                   tables: Optional[GpartTables] = None) -> Dict[str, Any]:
    """
    The partition scheme of one disk, from the tables gpart_list_all()
    prepared, plus the partition list from get_partitions().  Returns a
    dict with:
      - 'has_partitions': bool
      - 'scheme': 'GPT'/'MBR'/None
      - 'empty': bool -- True if there's no partition table AND no
        partitions at all (the disk is genuinely blank)
      - 'partitions': list of partition dicts (see get_partitions)

    A disk with an existing partition table is not safe to blindly
    hand to `prepare` without an explicit zap first.
    """
    if tables is None:
        tables = gpart_list_all()
    table = tables.get(diskname) or {}
    info: Dict[str, Any] = {
        'has_partitions': False,
        'scheme': table.get('scheme'),
        'empty': True,
        'partitions': [],
    }
    if not table:
        # no table for this geom at all: the disk is genuinely blank
        return info
    if info['scheme']:
        info['has_partitions'] = True
        info['empty'] = False
    partitions = get_partitions(diskname, tables=tables)
    info['partitions'] = partitions
    if partitions:
        info['empty'] = False
        info['has_partitions'] = True
    return info
