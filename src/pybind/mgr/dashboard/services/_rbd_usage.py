# -*- coding: utf-8 -*-
"""
RBD disk usage from the object maps.

Walking an image with diff_iterate() and a Python callback takes minutes and holds the GIL for an
image with millions of allocated objects. The numbers it adds up are already in the object maps of
the image and its snapshots, so this reads those maps (one rados call each, a few big-int
operations) and folds them exactly like librbd's object_map::DiffRequest does for
diff_iterate(whole_object=True).

What it cannot reproduce exactly it leaves out: the usage is None and the dashboard shows "-".
That is: a clone (the walk also counts the parent's data), striping v2, an object map flagged
invalid (librbd would then list_snaps every object on the OSDs), a resize between snapshots, too
many or too large maps, an exhausted time budget. It never falls back to the walk.
"""
import logging
import struct
import threading
import time

import rados
import rbd

logger = logging.getLogger(__name__)

RBD_USAGE_MAX_MAP_BYTES = 8 * 1024 * 1024       # one map: 8 MiB = 32 M objects = 128 TiB
RBD_USAGE_MAX_TOTAL_BYTES = 32 * 1024 * 1024    # all the maps of one image together
RBD_USAGE_MAX_SNAPSHOTS = 16
RBD_USAGE_TIME_BUDGET = 5.0                     # seconds per image
RBD_USAGE_MAX_CONCURRENT = 4                    # images computed at the same time per process
_RBD_USAGE_SLOTS = threading.BoundedSemaphore(RBD_USAGE_MAX_CONCURRENT)
_RBD_USAGE_REPORTED = set()                     # (image spec, reason) already logged
_RBD_USAGE_REPORTED_LOCK = threading.Lock()


class _UsageUnavailable(Exception):
    pass


def _omap_oid(image_id, snap_id=None):
    # librbd ObjectMap<>::object_map_name()
    return 'rbd_object_map.' + image_id + ('' if snap_id is None else '.%016x' % snap_id)


def _omap_mask(nobj):
    """Bit 0 of each of the first `nobj` 2-bit fields (object 0 is the top two bits of byte 0)."""
    mask = bytearray(b'\x55' * ((nobj + 3) // 4))
    if nobj % 4:
        mask[-1] &= (0xFF << (8 - 2 * (nobj % 4))) & 0xFF
    return int.from_bytes(mask, 'big')


def _omap_planes(ioctx, oid, nobj, mask):
    """cls rbd object_map_load -> (lo, hi): bit 0 and bit 1 of every object's state as big ints
    on the bit positions of `mask`. States: 0 nonexistent, 1 exists, 2 pending, 3 exists-clean."""
    nbytes = (nobj + 3) // 4
    # reply: u32 14 | u8 1 | u8 1 | u32 8 | u64 nobjects | data | u32 footer length (0)
    # = 22 bytes + data
    _, raw = ioctx.execute(oid, 'rbd', 'object_map_load', b'', length=22 + nbytes + 64)
    hdr_len, version, compat, size_len, size = struct.unpack_from('<IBBIQ', raw, 0)
    if ((hdr_len, version, compat, size_len) != (14, 1, 1, 8) or size != nobj
            or len(raw) < 18 + nbytes):
        raise _UsageUnavailable('unexpected layout of %s' % oid)
    bits = int.from_bytes(raw[18:18 + nbytes], 'big')
    return bits & mask, (bits >> 1) & mask


def _omap_fold(maps, mask):
    """librbd object_map::DiffRequest::process_object_map() for diff_iterate, bit-sliced. `maps`
    are the planes of the start snapshot, of every snapshot in between (any namespace) and of the
    end version, in that order. Returns the mask of the objects diff_iterate reports with
    exists=true. Diff state per object is (d1, d0): 00 hole, 01 data, 10 hole-updated, 11
    data-updated; the start snapshot's pending objects start as data-updated."""
    lo, hi = maps[0]
    d0, d1 = lo | hi, hi & (lo ^ mask)
    for i in range(1, len(maps)):
        lo, hi = maps[i]
        end = mask if i == len(maps) - 1 else 0
        live = lo | hi              # not nonexistent
        clean = lo & hi             # exists-clean
        d0, d1 = (live & (end | d0 | d1),
                  d1 | ((d1 ^ mask) & ((d0 & (clean ^ mask)) | ((d0 ^ mask) & live & end))))
    return d0 & d1


def _omap_bytes(objects, nobj, obj_size, size):
    """The bytes of these objects: whole objects, the last one cut at the end of the image."""
    used = bin(objects).count('1') * obj_size     # int.bit_count() needs Python 3.10
    if size % obj_size and nobj and (objects >> (6 - 2 * ((nobj - 1) % 4))) & 1:
        used -= obj_size - size % obj_size
    return used


def _object_map_usage(ioctx, img, stat):
    """(total, HEAD, {user snapshot id: bytes}) as the diff_iterate() walk reports
    them, or raises _UsageUnavailable."""
    size, obj_size = stat['size'], stat['obj_size']
    if stat['parent'] is not None:
        raise _UsageUnavailable('clone: the walk also counts the parent data')
    if stat['stripe_count'] != 1 or stat['stripe_unit'] != obj_size:
        raise _UsageUnavailable('striping v2')
    nobj = (size + obj_size - 1) // obj_size
    map_bytes = 22 + (nobj + 3) // 4
    if map_bytes > RBD_USAGE_MAX_MAP_BYTES:
        raise _UsageUnavailable('object map of %d bytes' % map_bytes)
    mask = _omap_mask(nobj)
    deadline = time.monotonic() + RBD_USAGE_TIME_BUDGET

    def planes(snap_id, required=True):
        if time.monotonic() > deadline:
            raise _UsageUnavailable('time budget of %.0f s used up' % RBD_USAGE_TIME_BUDGET)
        try:
            if snap_id is None:
                img.set_snap(None)
            else:
                img.set_snap_by_id(snap_id)
        except rbd.ImageNotFound:
            if required:
                raise _UsageUnavailable('snapshot %s vanished' % snap_id)
            return None
        if img.flags() & (rbd.RBD_FLAG_OBJECT_MAP_INVALID | rbd.RBD_FLAG_FAST_DIFF_INVALID):
            raise _UsageUnavailable('object map flagged invalid')
        oid = _omap_oid(stat['id'], snap_id)
        try:
            return _omap_planes(ioctx, oid, nobj, mask)
        except rados.ObjectNotFound:
            if required:
                raise _UsageUnavailable('%s is missing' % oid)
            return None             # librbd ignores a missing intermediate map as well

    user = sorted((s for s in stat['snapshots']
                   if s['namespace'] == rbd.RBD_SNAP_NAMESPACE_TYPE_USER),
                  key=lambda s: s['id'])
    if not user:
        # no user snapshot: the walk starts at the beginning of time, only the HEAD map counts
        lo, hi = planes(None)
        head = _omap_bytes(lo | hi, nobj, obj_size, size)
        return head, head, {}

    # librbd folds every snapshot between two diffed versions, whatever its namespace
    # (trash included)
    snaps = sorted(img.list_snaps(), key=lambda s: s['id'])
    if len(snaps) > RBD_USAGE_MAX_SNAPSHOTS or any(s['size'] != size for s in snaps):
        raise _UsageUnavailable('%d snapshots, or the image was resized' % len(snaps))
    if (len(snaps) + 1) * map_bytes > RBD_USAGE_MAX_TOTAL_BYTES:
        raise _UsageUnavailable('the object maps of %d snapshots are too large' % len(snaps))
    per_snap = {}
    head = 0
    prev, prev_id = None, 0
    for cur_id in [s['id'] for s in user] + [None]:         # None: HEAD
        cur = planes(cur_id)
        if prev is None:
            objects = cur[0] | cur[1]       # from the beginning of time only the end counts
        else:
            between = [planes(s['id'], False) for s in snaps
                       if prev_id < s['id'] and (cur_id is None or s['id'] < cur_id)]
            objects = _omap_fold([prev] + [m for m in between if m] + [cur], mask)
        used = _omap_bytes(objects, nobj, obj_size, size)
        if cur_id is None:
            head = used
        else:
            per_snap[cur_id] = used
        prev, prev_id = cur, cur_id
    return head + sum(per_snap.values()), head, per_snap


def _report(spec, exc):
    """Logs why an image has no usage, once per image and reason."""
    reason = (str(exc) if isinstance(exc, _UsageUnavailable)
              else '%s: %s' % (type(exc).__name__, exc))
    with _RBD_USAGE_REPORTED_LOCK:
        if (spec, reason) in _RBD_USAGE_REPORTED:
            return
        if len(_RBD_USAGE_REPORTED) >= 1024:
            _RBD_USAGE_REPORTED.clear()
        _RBD_USAGE_REPORTED.add((spec, reason))
    log = logger.info if isinstance(exc, _UsageUnavailable) else logger.warning
    log('RBD usage of %s not shown: %s', spec, reason)


def set_image_usage(ioctx, img, stat, spec):
    """Sets total_disk_usage, disk_usage (HEAD) and the user snapshots' disk_usage from the
    object maps. When that cannot be done exactly, the first two are None (shown as "-") and the
    snapshots have no disk_usage. Never walks the image."""
    stat['total_disk_usage'] = None
    stat['disk_usage'] = None
    try:
        if not _RBD_USAGE_SLOTS.acquire(timeout=RBD_USAGE_TIME_BUDGET):
            raise _UsageUnavailable(
                '%d usage computations already running' % RBD_USAGE_MAX_CONCURRENT)
        try:
            total, head, per_snap = _object_map_usage(ioctx, img, stat)
        finally:
            _RBD_USAGE_SLOTS.release()
    except Exception as e:  # pylint: disable=broad-except
        _report(spec, e)
    else:
        stat['total_disk_usage'] = total
        stat['disk_usage'] = head
        for snap in stat['snapshots']:
            if snap['id'] in per_snap:
                snap['disk_usage'] = per_snap[snap['id']]
    finally:
        img.set_snap(None)      # leave the image at HEAD
