import { PoolPageHelper } from '../pools/pools.po';
import { LogsPageHelper } from './logs.po';

describe('Logs page', () => {
  const logs = new LogsPageHelper();
  const pools = new PoolPageHelper();

  beforeEach(() => {
    cy.login();
  });

  describe('breadcrumb and tab tests', () => {
    beforeEach(() => {
      logs.navigateTo();
    });

    it('should open and show breadcrumb', () => {
      logs.expectBreadcrumbText('Logs');
    });

    it('should show three tabs', () => {
      logs.getTabsCount().should('eq', 3);
    });

    it('should show cluster logs tab at first', () => {
      logs.getTabText(0).should('eq', 'Cluster Logs');
    });

    it('should show audit logs as a second tab', () => {
      logs.getTabText(1).should('eq', 'Audit Logs');
    });

    it('should show daemon logs as a third tab', () => {
      logs.getTabText(2).should('eq', 'Service instance logs');
    });
  });

  describe('audit logs respond to pool creation and deletion test', () => {
    let poolToCleanUp: string;

    function createPool() {
      // Cypress retries a single test, even if the previous attempt already deleted its pool.
      const now = new Date();
      const poolname = `e2e_logs_test_pool_${now.getTime()}_${Cypress._.random(0, 1e6)}`;
      poolToCleanUp = poolname;

      pools.navigateTo('create');
      pools.create(poolname, 8, ['rbd']);
      pools.navigateTo();
      pools.existTableCell(poolname, true);
      return { poolname, hour: now.getHours() % 12 || 12, minute: now.getMinutes() };
    }

    afterEach(() => {
      if (!poolToCleanUp) {
        return;
      }
      cy.request({
        method: 'DELETE',
        url: `api/pool/${poolToCleanUp}`,
        headers: { Accept: 'application/vnd.ceph.api.v1.0+json' },
        failOnStatusCode: false
      }).then(({ status }) => {
        expect(status).to.be.oneOf([200, 202, 204, 404]);
      });
    });

    it('should create pool and check audit logs reacted', () => {
      const { poolname, hour, minute } = createPool();
      logs.checkAuditForPoolFunction(poolname, 'create', hour, minute);
    });

    it('should delete pool and check audit logs reacted', () => {
      const { poolname, hour, minute } = createPool();
      pools.delete(poolname, null, null, true, false, false, true);
      cy.then(() => {
        poolToCleanUp = '';
      });
      logs.checkAuditForPoolFunction(poolname, 'delete', hour, minute);
    });
  });
});
