import { OSDsPageHelper } from '../cluster/osds.po';
import { OverviewPagehelper } from '../ui/overview.po';

describe('OSDs page', () => {
  const osds = new OSDsPageHelper();
  const overview = new OverviewPagehelper();

  before(() => {
    cy.login();
  });

  beforeEach(() => {
    cy.login();
    osds.navigateTo();
  });

  describe('when Orchestrator is available', () => {
    it('should create and delete OSDs', () => {
      osds.getTableCount('total').as('initOSDCount');
      osds.navigateTo('create');
      osds.create('hdd');

      cy.get('@newOSDCount').then((newCount) => {
        cy.get('@initOSDCount').then((oldCount) => {
          const expectedCount = Number(oldCount) + Number(newCount);

          // check total rows
          osds.expectTableCount('total', expectedCount);

          // landing page is easier to check OSD status
          overview.navigateTo();
          overview.clickSystemsTab();
          cy.get(`[data-test-id="OSD-value"]`).should(
            'contain.text',
            `${expectedCount} / ${expectedCount} up`
          );
          cy.get(`[data-test-id="OSD-state-value"]`).should(
            'contain.text',
            `${expectedCount} / ${expectedCount} in`
          );

          cy.wait(30000);
          expect(Number(newCount)).to.be.gte(2);
          // Delete the first OSD we created
          osds.navigateTo();
          const deleteOsdId = Number(oldCount);
          osds.deleteByIDs([deleteOsdId], false);
          osds.ensureNoOsd(deleteOsdId);

          cy.wait(30000);
          // Replace the second OSD we created
          const replaceID = Number(oldCount) + 1;
          osds.deleteByIDs([replaceID], true);
          osds.checkStatus(replaceID, ['destroyed']);
        });
      });
    });
  });
});
