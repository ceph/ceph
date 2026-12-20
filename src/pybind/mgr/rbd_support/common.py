import re

from typing import Dict, Optional, Tuple, TYPE_CHECKING, Union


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


def is_authorized_for_level(module: 'Module',
                            pool: Optional[str],
                            namespace: Optional[str]) -> bool:
    # A pool level (no namespace) acts on every namespace of the pool, and the
    # level of all pools (no pool) on every pool, so each is asked without the
    # argument it covers in full: the Manager does not match a grant that
    # constrains an argument the request leaves out.
    arguments: Dict[str, str] = {}
    if pool is not None:
        arguments['pool'] = pool
        if namespace is not None:
            arguments['namespace'] = namespace
    return module.is_authorized(arguments)


def authorize_level_request(module: 'Module',
                            pool: Optional[str],
                            namespace: Optional[str]) -> None:
    if is_authorized_for_level(module, pool, namespace):
        return
    if pool is None:
        level = "all pools"
    elif namespace is None:
        level = "pool={}, all namespaces".format(pool)
    else:
        level = "pool={}, namespace={}".format(pool, namespace)
    # the Manager appends its own text to a refusal
    raise NotAuthorizedError("not authorized on {}; ".format(level))


PoolKeyT = Union[Tuple[str, str], Tuple[None, None]]


def extract_pool_key(pool_spec: Optional[str]) -> PoolKeyT:
    if not pool_spec:
        return GLOBAL_POOL_KEY

    match = re.match(r'^([^/]+)(?:/([^/]+))?$', pool_spec)
    if not match:
        raise ValueError("Invalid pool spec: {}".format(pool_spec))
    return (match.group(1), match.group(2) or '')


def get_rbd_pools(module: 'Module') -> Dict[int, str]:
    pools = module.get('osd_map_pools')
    return {pool['pool']: pool['pool_name'] for pool in pools
            if 'rbd' in pool.get('application_metadata', {})}
