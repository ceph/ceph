import { getNoDeletePools, isPoolDeletionBlocked } from './rgw-pool-deletion';

describe('rgw-pool-deletion', () => {
  const pools = [
    { pool_name: 'z.rgw.log', flags_names: 'hashpspool' },
    { pool_name: 'z.rgw.meta', flags_names: 'hashpspool,nodelete' },
    { pool_name: 'other', flags_names: 'nodelete' },
    { pool_name: 'noflags' }
  ];
  const included = new Set(['z.rgw.log', 'z.rgw.meta', 'noflags']);

  describe('getNoDeletePools', () => {
    it('should list the included pools with the nodelete flag only', () => {
      expect(getNoDeletePools(pools, included)).toEqual(['z.rgw.meta']);
    });

    it('should return nothing if no included pool has the flag', () => {
      expect(getNoDeletePools(pools, new Set(['z.rgw.log']))).toEqual([]);
    });
  });

  describe('isPoolDeletionBlocked', () => {
    it('should not block when the pools are not going to be deleted', () => {
      expect(isPoolDeletionBlocked(false, pools, included)).toBe(false);
    });

    it('should block when a pool to delete has the nodelete flag', () => {
      expect(isPoolDeletionBlocked(true, pools, included)).toBe(true);
    });

    it('should not block when no pool to delete has the nodelete flag', () => {
      expect(isPoolDeletionBlocked(true, pools, new Set(['z.rgw.log']))).toBe(false);
    });
  });
});
