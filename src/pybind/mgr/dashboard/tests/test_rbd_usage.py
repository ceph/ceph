# -*- coding: utf-8 -*-
# pylint: disable=protected-access,unused-argument
"""
The image usage computed from the object maps must equal what a diff_iterate() walk reports.

walk() adds up a fake image whose diff_iterate() is a per-object transcription of librbd
(object_map::DiffRequest::process_object_map(), whole_object=true), on random snapshot histories.
_object_map_usage() reads the same maps through a fake rados ioctx.
"""
import random
import struct
import unittest

from ..services import _rbd_usage as rbd_usage

OBJ = 4 * 1024 * 1024
NONEXISTENT, EXISTS, PENDING, CLEAN = 0, 1, 2, 3
HOLE, DATA, HOLE_UPDATED, DATA_UPDATED = 0, 1, 2, 3
USER, MIRROR = 0, 3
HEAD_ID = 1 << 64


class ImageNotFound(Exception):
    pass


class ObjectNotFound(Exception):
    pass


def pack(states):
    out = bytearray((len(states) + 3) // 4)
    for i, state in enumerate(states):
        out[i >> 2] |= state << (6 - 2 * (i & 3))
    return bytes(out)


def ref_diff(versions, from_zero):
    """versions: [states of the start snapshot, intermediate maps..., states of the end version]"""
    n = len(versions[-1])
    diff = [None] * n
    for idx, states in enumerate(versions):
        is_start = idx == 0 and not from_zero
        is_end = idx == len(versions) - 1
        for o in range(0 if idx == 0 else n):
            state, prev = states[o], diff[o]
            if prev == HOLE and state != NONEXISTENT and is_end:
                diff[o] = DATA_UPDATED
            elif prev == DATA and state == NONEXISTENT:
                diff[o] = HOLE_UPDATED
            elif prev == DATA and state != CLEAN:
                diff[o] = DATA_UPDATED
            elif prev == HOLE_UPDATED and state != NONEXISTENT:
                diff[o] = DATA_UPDATED
            elif prev == DATA_UPDATED and state == NONEXISTENT:
                diff[o] = HOLE_UPDATED
        if idx == 0:
            for o in range(n):
                state = states[o]
                if state == NONEXISTENT:
                    diff[o] = HOLE
                elif not is_start:
                    diff[o] = DATA_UPDATED if is_end else HOLE
                else:
                    diff[o] = DATA if state != PENDING else DATA_UPDATED
    return diff


class World:
    """versions: dicts id, name, ns, states (None: no object map), flags; sorted by id."""

    def __init__(self, size, versions, head_states, flags=0):
        self.size, self.image_id, self.versions = size, 'abc123', versions
        self.head = {'id': HEAD_ID, 'name': None, 'ns': USER, 'states': head_states, 'flags': flags}
        self.maps = {rbd_usage._omap_oid(self.image_id, v['id']): v['states']
                     for v in versions if v['states'] is not None}
        self.maps[rbd_usage._omap_oid(self.image_id)] = head_states

    def snapshots(self):
        return [{'id': v['id'], 'name': v['name'], 'namespace': v['ns'], 'size': self.size}
                for v in self.versions]


class FakeIoctx:
    def __init__(self, world):
        self.world = world

    def execute(self, oid, cls, method, data, length=8192):
        assert (cls, method, data) == ('rbd', 'object_map_load', b'')
        if oid not in self.world.maps:
            raise ObjectNotFound(oid)
        states = self.world.maps[oid]
        out = struct.pack('<IBBIQ', 14, 1, 1, 8, len(states)) + pack(states) + struct.pack('<I', 0)
        return len(out), out


class FakeImage:
    def __init__(self, world):
        self.world, self.cur = world, world.head

    def set_snap(self, name):
        if name is None:
            self.cur = self.world.head
            return
        for v in self.world.versions:
            if v['ns'] == USER and v['name'] == name:
                self.cur = v
                return
        raise ImageNotFound(name)

    def set_snap_by_id(self, snap_id):
        for v in self.world.versions:
            if v['id'] == snap_id:
                self.cur = v
                return
        raise ImageNotFound(snap_id)

    def flags(self):
        return self.cur['flags']

    def list_snaps(self):
        return iter(self.world.snapshots())

    def diff_iterate(self, offset, length, from_snapshot, callback, whole_object=False):
        assert whole_object and offset == 0
        if from_snapshot is None:
            diff = ref_diff([self.cur['states']], True)
        else:
            start = [v for v in self.world.versions
                     if v['ns'] == USER and v['name'] == from_snapshot][0]
            if start['id'] == self.cur['id']:
                return
            between = [v['states'] for v in self.world.versions
                       if start['id'] < v['id'] < self.cur['id'] and v['states'] is not None]
            diff = ref_diff([start['states']] + between + [self.cur['states']], False)
        for o, state in enumerate(diff):
            if state in (DATA_UPDATED, HOLE_UPDATED):
                callback(o * OBJ, min(OBJ, length - o * OBJ), state == DATA_UPDATED)


def random_world(rnd):
    nobj = rnd.randint(1, 37)
    size = nobj * OBJ - (rnd.choice([0, 0, 1, OBJ // 2, OBJ - 1]) if nobj > 1 else 0)
    head = [rnd.choice([NONEXISTENT, EXISTS, EXISTS, PENDING, CLEAN]) for _ in range(nobj)]
    versions = []
    for i in range(rnd.randint(0, 4)):
        ns = USER if i == 0 or rnd.random() < 0.7 else MIRROR
        states = None if ns == MIRROR and rnd.random() < 0.3 else \
            [rnd.choice([NONEXISTENT, EXISTS, PENDING, CLEAN]) for _ in range(nobj)]
        versions.append({'id': 10 + 3 * i, 'name': 'snap%d' % i, 'ns': ns, 'states': states,
                         'flags': 0})
    return World(size, versions, head)


def stat_of(world):
    return {'size': world.size, 'obj_size': OBJ, 'parent': None, 'stripe_count': 1,
            'stripe_unit': OBJ, 'id': world.image_id, 'pool_name': 'pool', 'namespace': '',
            'name': 'img', 'snapshots': world.snapshots()}


def walk(world):
    """(total, HEAD, {user snapshot id: bytes}) added up from a diff_iterate() walk"""
    image, per_version, prev = FakeImage(world), {}, None
    for version in [v for v in world.versions if v['ns'] == USER] + [world.head]:
        extents = []
        image.set_snap(version['name'])
        image.diff_iterate(0, world.size, prev,
                           lambda offset, length, exists, out=extents: out.append(length * exists),
                           whole_object=True)
        per_version[version['id']] = sum(extents)
        prev = version['name']
    total, head = sum(per_version.values()), per_version.pop(HEAD_ID)
    return total, head, per_version


class RbdObjectMapUsageTest(unittest.TestCase):

    def setUp(self):
        # rados and rbd are Mock objects in the unit tests: give them the few names the code uses
        # and put the previous attributes back afterwards (mock.patch would delete them
        # from the Mock,
        # and a deleted attribute of a Mock raises AttributeError for every later test)
        for module, name, value in (
                (rbd_usage.rbd, 'ImageNotFound', ImageNotFound),
                (rbd_usage.rbd, 'RBD_SNAP_NAMESPACE_TYPE_USER', USER),
                (rbd_usage.rbd, 'RBD_FLAG_OBJECT_MAP_INVALID', 1),
                (rbd_usage.rbd, 'RBD_FLAG_FAST_DIFF_INVALID', 2),
                (rbd_usage.rados, 'ObjectNotFound', ObjectNotFound)):
            self.addCleanup(setattr, module, name, getattr(module, name))
            setattr(module, name, value)

    def usage(self, world, **stat_override):
        stat = stat_of(world)
        stat.update(stat_override)
        return rbd_usage._object_map_usage(FakeIoctx(world), FakeImage(world), stat)

    def test_equals_the_diff_iterate_walk(self):
        rnd = random.Random(73894)
        with_snapshots = 0
        for _ in range(400):
            world = random_world(rnd)
            with_snapshots += any(v['ns'] == USER for v in world.versions)
            self.assertEqual(self.usage(world), walk(world))
        self.assertGreater(with_snapshots, 100)

    def test_bit_helpers(self):
        # objects 0..4 -> the high bit of each 2-bit field, the last byte cut after object 4
        self.assertEqual(rbd_usage._omap_mask(5), int.from_bytes(b'\x55\x40', 'big'))
        self.assertEqual(rbd_usage._omap_mask(8), int.from_bytes(b'\x55\x55', 'big'))
        mask = rbd_usage._omap_mask(5)
        lo, hi = rbd_usage._omap_planes(FakeIoctx(World(5 * OBJ, [], [0, 1, 2, 3, 1])),
                                        rbd_usage._omap_oid('abc123'), 5, mask)
        # states 0 1 2 3 1: bit 0 is 0 1 0 1 1 and bit 1 is 0 0 1 1 0, both on the positions of mask
        self.assertEqual(lo, int.from_bytes(pack([0, 1, 0, 1, 1]), 'big'))
        self.assertEqual(hi, int.from_bytes(pack([0, 0, 1, 1, 0]), 'big'))
        # the short last object is counted by its real size
        objects = int.from_bytes(pack([1, 0, 0, 1]), 'big')
        self.assertEqual(rbd_usage._omap_bytes(objects, 4, OBJ, 4 * OBJ - 100), 2 * OBJ - 100)

    def test_declines_what_it_cannot_reproduce(self):
        world = random_world(random.Random(1))
        for override in ({'parent': {'pool': 'p'}}, {'stripe_count': 4}, {'stripe_unit': OBJ // 2}):
            with self.assertRaises(rbd_usage._UsageUnavailable):
                self.usage(world, **override)
        world.head['flags'] = 1                                     # object map flagged invalid
        with self.assertRaises(rbd_usage._UsageUnavailable):
            self.usage(world)
        world = World(3 * OBJ, [], [1, 1, 1])
        del world.maps[rbd_usage._omap_oid('abc123')]             # no object map
        with self.assertRaises(rbd_usage._UsageUnavailable):
            self.usage(world)

    def test_usage_is_none_and_the_image_back_at_head_when_declined(self):
        world = World(3 * OBJ, [{'id': 5, 'name': 's', 'ns': USER, 'states': None, 'flags': 0}],
                      [1, 1, 1])
        image = FakeImage(world)
        stat = stat_of(world)
        rbd_usage.set_image_usage(FakeIoctx(world), image, stat, 'pool/img')
        # the keys are always there: the API and the frontend expect them
        self.assertIsNone(stat['total_disk_usage'])
        self.assertIsNone(stat['disk_usage'])
        self.assertNotIn('disk_usage', stat['snapshots'][0])
        self.assertIs(image.cur, world.head)

    def test_rbd_usage_fills_the_same_keys_as_the_walk(self):
        world = random_world(random.Random(5))
        stat = stat_of(world)
        rbd_usage.set_image_usage(FakeIoctx(world), FakeImage(world), stat, 'pool/img')
        total, head, per_snap = walk(world)
        self.assertEqual((stat['total_disk_usage'], stat['disk_usage']), (total, head))
        self.assertEqual({s['id']: s['disk_usage'] for s in stat['snapshots'] if 'disk_usage' in s},
                         per_snap)
