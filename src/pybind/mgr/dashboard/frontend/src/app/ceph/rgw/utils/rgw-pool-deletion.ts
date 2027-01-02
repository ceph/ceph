export interface RgwPoolInfo {
  pool_name: string;
  flags_names?: string;
}

/**
 * Pools that are going to be deleted but have the 'nodelete' flag set, which
 * prevents their deletion until the flag is unset.
 */
export function getNoDeletePools(pools: RgwPoolInfo[], includedPools: Set<string>): string[] {
  return pools
    .filter(
      (pool) =>
        includedPools.has(pool.pool_name) &&
        (pool.flags_names || '').split(',').includes('nodelete')
    )
    .map((pool) => pool.pool_name);
}

/**
 * Deleting an RGW multisite entity is always possible, only deleting its pools
 * has prerequisites. The 'mon_allow_pool_delete' option is only warned about,
 * as its effective value cannot always be determined (e.g. when it is only set
 * in ceph.conf).
 */
export function isPoolDeletionBlocked(
  deletePools: boolean,
  pools: RgwPoolInfo[],
  includedPools: Set<string>
): boolean {
  return !!deletePools && getNoDeletePools(pools, includedPools).length > 0;
}
