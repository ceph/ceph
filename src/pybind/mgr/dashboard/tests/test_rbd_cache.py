import unittest
from unittest.mock import MagicMock

try:
    import mock
except ImportError:
    import unittest.mock as mock

from .. import mgr
from ..controllers.rbd import RbdNamespace, RbdSnapshot, RbdTrash
from ..plugins.ttl_cache import CacheManager
from ..services.rbd import POOL_NAMESPACES_CACHE, RBD_IMAGE_REFS_CACHE_REFERENCE, RbdService


def _undecorated(func):
    # Step through the endpoint decorators (task, permission, ...) down to the
    # wrapper closest to the method body, so the test does not need a task
    # manager or a request context to run it.
    while hasattr(getattr(func, '__wrapped__', None), '__wrapped__'):
        func = func.__wrapped__
    return func


class RbdCacheInvalidationTest(unittest.TestCase):
    """
    Operations that add or remove images or namespaces must drop the cached
    listings, otherwise the dashboard shows the old state until the TTL runs
    out.
    """

    def setUp(self):
        mgr.rados = MagicMock()
        self.image_refs = CacheManager.get(RBD_IMAGE_REFS_CACHE_REFERENCE)
        self.namespaces = CacheManager.get(POOL_NAMESPACES_CACHE)
        self.image_refs['stale'] = []
        self.namespaces['stale'] = []

    def test_move_image_to_trash(self):
        with mock.patch.object(RbdService, '_rbd_inst'):
            RbdService.move_image_to_trash('pool/image', 0)
        self.assertEqual(len(self.image_refs.cache), 0)

    def test_clone(self):
        ctrl = RbdSnapshot()
        with mock.patch('dashboard.controllers.rbd.rbd'):
            _undecorated(RbdSnapshot.clone)(ctrl, 'pool/parent', 'snap',
                                            'pool', 'child')
        self.assertEqual(len(self.image_refs.cache), 0)

    def test_trash_restore(self):
        ctrl = RbdTrash()
        _undecorated(RbdTrash.restore)(ctrl, 'pool/1234', 'image')
        self.assertEqual(len(self.image_refs.cache), 0)

    def test_namespace_create(self):
        ctrl = RbdNamespace()
        ctrl.rbd_inst.namespace_list.return_value = []
        _undecorated(RbdNamespace.create)(ctrl, 'pool', 'ns')
        self.assertEqual(len(self.namespaces.cache), 0)

    def test_namespace_delete(self):
        ctrl = RbdNamespace()
        with mock.patch.object(RbdService, 'rbd_pool_list',
                               return_value=([], None)):
            _undecorated(RbdNamespace.delete)(ctrl, 'pool', 'ns')
        self.assertEqual(len(self.namespaces.cache), 0)
