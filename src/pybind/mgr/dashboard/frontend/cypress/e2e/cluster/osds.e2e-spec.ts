import { OSDsPageHelper } from './osds.po';

describe('OSDs page', () => {
  const osds = new OSDsPageHelper();

  beforeEach(() => {
    cy.login();
    osds.navigateTo();
  });

  describe('breadcrumb and tab tests', () => {
    it('should open and show breadcrumb', () => {
      osds.expectBreadcrumbText('OSDs');
    });

    it('should show two tabs', () => {
      osds.getTabsCount().should('eq', 2);
      osds.getTabText(0).should('eq', 'OSDs List');
      osds.getTabText(1).should('eq', 'Overall Performance');
    });
  });

  describe('check existence of fields on OSD page', () => {
    it('should check that number of rows and count in footer match', () => {
      osds.getTableCount('total').then((text) => {
        osds.getTableRows().its('length').should('equal', text);
      });
    });

    it('should verify that buttons exist', () => {
      cy.contains('button', 'Create');
      cy.contains('button', 'Cluster-wide configuration');
    });

    describe('by selecting one row in OSDs List', () => {
      beforeEach(() => {
        osds.getExpandCollapseElement().click();
      });

      it('should show the correct text for the tab labels', () => {
        cy.get('#tabset-osd-details > a').then(($tabs) => {
          const tabHeadings = $tabs.map((_i, e) => e.textContent).get();

          expect(tabHeadings).to.eql([
            'Devices',
            'Attributes (OSD map)',
            'Metadata',
            'Device health',
            'Performance counter',
            'Performance Details'
          ]);
        });
      });
    });
  });

  describe('URL-based filtering and table filter synchronization', () => {
    it('should apply status filter from URL query parameter and filter rows', () => {
      osds.navigateToWithParams('status=down');
      osds.expectFilterTag('Status=down');
      cy.location('hash').should('include', 'status=down');
      osds.expectTableCount('total', 0);
    });

    it('should apply host filter from URL query parameter and show matching rows', () => {
      osds.navigateToWithParams('host=cephalobox');
      osds.expectFilterTag('Host=cephalobox');
      cy.location('hash').should('include', 'host=cephalobox');
      osds.getTableRows().should('have.length.gte', 1);
    });

    it('should support combined URL filters', () => {
      osds.navigateToWithParams('status=up&device_class=hdd');
      osds.expectFilterTag('Status=up');
      osds.expectFilterTag('Device class=hdd');
      cy.location('hash').should('include', 'status=up');
      cy.location('hash').should('include', 'device_class=hdd');
      osds.getTableRows().should('have.length.gte', 1);
    });

    it('should synchronize URL when clearing filters', () => {
      osds.navigateToWithParams('status=down');
      osds.expectFilterTag('Status=down');
      osds.clearFilters();
      cy.get('.filter-tags cds-tag-filter').should('not.exist');
      cy.location('hash').should('not.include', 'status=down');
      osds.getTableRows().should('have.length.gte', 1);
    });
  });
});
