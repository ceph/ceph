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

  it('should not link the OSD, Monitor or Nodes labels', () => {
    overview.navigateTo();
    overview.clickSystemsTab();

    cy.get('cd-overview-health-card a.overview-health-card-icon-and-text').should('not.exist');
  });

  it('should link the up and in numbers to the filtered OSD list when OSDs are degraded', () => {
    cy.intercept('GET', '**/api/health/snapshot', (req) => {
      req.continue((res) => {
        res.body.osdmap = { num_osds: 10, up: 8, in: 7 };
      });
    });
    overview.navigateTo();
    overview.clickSystemsTab();

    cy.get('[data-test-id="OSD-up-link"]')
      .should('have.text', '8')
      .and('have.attr', 'href')
      .and('include', '/osd?status=down');
    cy.get('[data-test-id="OSD-in-link"]')
      .should('have.text', '7')
      .and('have.attr', 'href')
      .and('include', '/osd?state=out');

    cy.get('[data-test-id="OSD-up-link"]').should('have.attr', 'title', 'View 2 down OSDs');
    cy.get('[data-test-id="OSD-in-link"]').should('have.attr', 'title', 'View 3 out OSDs');

    cy.get('[data-test-id="OSD-in-link"]').click();
    cy.location('hash')
      .should('include', '/osd')
      .and('match', /(state|status)=out/);
  });

  it('should render the up and in numbers as plain text when all OSDs are up and in', () => {
    cy.intercept('GET', '**/api/health/snapshot', (req) => {
      req.continue((res) => {
        res.body.osdmap = { num_osds: 10, up: 10, in: 10 };
      });
    });
    overview.navigateTo();
    overview.clickSystemsTab();

    cy.get('[data-test-id="OSD-value"]').should('contain.text', '10 / 10 up');
    cy.get('[data-test-id="OSD-up-link"]').should('not.exist');
    cy.get('[data-test-id="OSD-in-link"]').should('not.exist');
  });
});
