import { OverviewPagehelper } from './overview.po';

describe('Overview page - OSD status', () => {
  const overview = new OverviewPagehelper();

  beforeEach(() => {
    cy.login();
  });

  it('should show the OSD counts reported by the health snapshot', () => {
    cy.intercept('GET', '**/api/health/snapshot').as('snapshot');
    overview.navigateTo();
    overview.clickSystemsTab();

    cy.wait('@snapshot').then(({ response }) => {
      const { num_osds: total, up, in: osdIn } = response.body.osdmap;
      cy.get('[data-test-id="OSD-value"]').should('contain.text', `${up} / ${total} up`);
      cy.get('[data-test-id="OSD-state-value"]').should('contain.text', `${osdIn} / ${total} in`);
    });
  });

  it('should show down and out OSDs when some OSDs are degraded', () => {
    cy.intercept('GET', '**/api/health/snapshot', (req) => {
      req.continue((res) => {
        res.body.osdmap = { num_osds: 10, up: 8, in: 7 };
      });
    });
    overview.navigateTo();
    overview.clickSystemsTab();

    cy.get('[data-test-id="OSD-value"]').should('contain.text', '8 / 10 up');
    cy.get('[data-test-id="OSD-state-value"]').should('contain.text', '7 / 10 in');
  });
});
