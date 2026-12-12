import re

from typing import Dict, Optional, Tuple, TYPE_CHECKING, Union

from mgr_util import is_pool_migration_stub, pool_migration_root


GLOBAL_POOL_KEY = (None, None)


class NotAuthorizedError(Exception):
    pass


if TYPE_CHECKING:
    from rbd_support.module import Module


def is_authorized(module: 'Module',
                  pool: Optional[str],
                  namespace: Optional[str]) -> bool:
    return module.is_authorized({"pool": pool or '',
                                 "namespace": namespace or ''})


def authorize_request(module: 'Module',
                      pool: Optional[str],
                      namespace: Optional[str]) -> None:
    if not is_authorized(module, pool, namespace):
        raise NotAuthorizedError("not authorized on pool={}, namespace={}".format(
            pool, namespace))


PoolKeyT = Union[Tuple[str, str], Tuple[None, None]]


def extract_pool_key(pool_spec: Optional[str]) -> PoolKeyT:
    if not pool_spec:
        return GLOBAL_POOL_KEY

    match = re.match(r'^([^/]+)(?:/([^/]+))?$', pool_spec)
    if not match:
        raise ValueError("Invalid pool spec: {}".format(pool_spec))
    return (match.group(1), match.group(2) or '')


def get_rbd_pools(module: 'Module') -> Dict[int, str]:
    """The RBD pools, by the id to store and compare for them.

    Pool migration: a source stub keeps the applications of its pool but
    holds no data of its own, and its target has the pool's name, so the
    stubs are left out. A migrated pool is keyed by the root id of its chain:
    the id that schedules and specs from before the migration have (see
    get_pool_id()). Its ioctx (open_ioctx2) reaches the pool's data."""
    osd_map = module.get('osd_map')
    pools = {pool['pool']: pool for pool in osd_map['pools']}
    return {pool_migration_root(pools, pool['pool']): pool['pool_name']
            for pool in osd_map['pools']
            if 'rbd' in pool.get('application_metadata', {})
            and not is_pool_migration_stub(pool)}


def get_rbd_pools_by_own_id(module: 'Module') -> Dict[int, str]:
    """The RBD pools by their own ids, pool migration stubs included, as
    the OSDs report them in perf counters."""
    osd_map = module.get('osd_map')
    return {pool['pool']: pool['pool_name'] for pool in osd_map['pools']
            if 'rbd' in pool.get('application_metadata', {})}


def get_pool_id(module: 'Module', pool_id: int) -> int:
    """The id to store and compare for pool_id: after a pool migration a
    lookup by name gives the migration target's id, while schedules and
    specs from before it have the root id of the chain."""
    osd_map = module.get('osd_map')
    pools = {pool['pool']: pool for pool in osd_map['pools']}
    return pool_migration_root(pools, pool_id)
