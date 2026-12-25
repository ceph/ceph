import { DataTable, Then, When } from '@badeball/cypress-cucumber-preprocessor';

const expandedRow = () => cy.get('[data-testid="datatable-row-detail"]');

// When you are clicking on an action in the table actions dropdown button
When('I click on {string} button from the table actions', (button: string) => {
  cy.get(`[aria-label="${button}"]`).click({ force: true });
});

// When you are clicking on an action inside the expanded table row
When('I click on {string} button from the expanded row', (button: string) => {
  cy.get('[data-testid="datatable-row-detail"]').within(() => {
    cy.get(`[data-testid="primary-action"][aria-label="${button}"]`).click();
  });
});

When('I click on {string} button from the table actions in the expanded row', (button: string) => {
  cy.get('[data-testid="datatable-row-detail"]').within(() => {
    cy.get('[data-testid="table-action-btn"]').first().click();
    cy.get(`[aria-label="${button}"]`).first().click({ force: true });
  });
});

When('I expand the row {string}', (row: string) => {
  cy.contains('[cdstablerow] [cdstabledata]', row)
    .parent('[cdstablerow]')
    .find('[cdstableexpandbutton] .cds--table-expand__button')
    .click();
});

// Opens the resource page of the row whose link text contains the given name
When('I open the resource page of the row {string}', (row: string) => {
  cy.contains('[cdstablerow] [cdstabledata]', row)
    .parent('[cdstablerow]')
    .find('[cdstabledata] a, [cdstabledata] [cdslink]')
    .contains(row)
    .click();
});

/**
 * Selects any row on the datatable if it matches the given name
 */
When('I select a row {string}', (row: string) => {
  cy.get('.cds--search-input').first().clear().type(row);
  cy.contains('[cdstablerow] [cdstabledata]', row)
    .parent('[cdstablerow]')
    .find('[data-testid="table-action-btn"]')
    .click({ force: true });
});

When('I select a row {string} in the expanded row', (row: string) => {
  expandedRow().within(() => {
    cy.get('.cds--search-input').first().clear().type(row);
    cy.contains('[cdstablerow] [cdstabledata]', row).should('exist').click();
  });
});

/**
 * Waits for an expanded-row cd-table to finish loading before row search/selection.
 */
Then('the table in the expanded row is ready', () => {
  expandedRow().within(() => {
    cy.get('cd-loading-panel').should('not.exist');
    cy.get('cd-table').should('exist');
    cy.get('.cds--search-input').should('be.visible');
  });
});

Then('I should see a row with {string}', (row: string) => {
  cy.get('.cds--search-input').first().clear().type(row);
  cy.contains(`[cdstablerow]`, row).should('exist');
});

Then('I should not see a row with {string}', (row: string) => {
  cy.get('.cds--search-input').first().clear().type(row);
  cy.contains(`[cdstablerow]`, row).should('not.exist');
});

Then('I should see a table in the expanded row', () => {
  cy.get('[data-testid="datatable-row-detail"]').within(() => {
    cy.get('cd-table').should('exist');
    cy.get('.no-data');
  });
});

Then('I should not see a row with {string} in the expanded row', (row: string) => {
  expandedRow().within(() => {
    cy.get('cd-loading-panel').should('not.exist');
    cy.get('cds-icon-button.toolbar-action').first().click();
    cy.get('cd-loading-panel').should('not.exist');
    cy.get('.cds--search-input').first().clear().type(row);
    cy.contains(`[cdstablerow] [cdstabledata]`, row).should('not.exist');
  });
});

Then('I should see rows with following entries', (entries: DataTable) => {
  entries.hashes().forEach((entry) => {
    cy.get('.cds--search-input').first().clear().type(entry.hostname);
    cy.contains(`[cdstablerow] [cdstabledata]`, entry.hostname).should('exist');
  });
});

Then('I should see row {string} have {string}', (row: string, options: string) => {
  if (options) {
    cy.get('.cds--search-input').first().clear().type(row);
    for (const option of options.split(',')) {
      cy.contains(`[cdstablerow] [cdstabledata] cds-tag span`, option).should('exist');
    }
  }
});

Then('I should see row {string} of the expanded row to have a usage bar', (row: string) => {
  cy.get('[data-testid="datatable-row-detail"]').within(() => {
    cy.get('.cds--search-input').first().clear().type(row);
    cy.contains(`[cdstablerow] [cdstabledata]`, row).should('exist');
    cy.get('[cdstablerow] [cdstabledata] cd-usage-bar').should('exist');
  });
});

Then('I should see row {string} does not have {string}', (row: string, options: string) => {
  if (options) {
    cy.get('.cds--search-input').first().clear().type(row);
    for (const option of options.split(',')) {
      cy.contains(`[cdstablerow] [cdstabledata] .tag`, option).should('not.exist');
    }
  }
});

Then('I should see a row with {string} in the expanded row', (row: string) => {
  cy.get('[data-testid="datatable-row-detail"]').within(() => {
    cy.get('.cds--search-input').first().clear().type(row);
    cy.contains(`[cdstablerow] [cdstabledata]`, row).should('exist');
  });
});

Then('I should see row {string} have {string} on this tab', (row: string, options: string) => {
  if (options) {
    cy.get('cd-table').should('exist');
    cy.get('.no-data');
    cy.get('[data-testid="datatable-row-detail"]').within(() => {
      cy.get('.cds--search-input').first().clear().type(row);
      for (const option of options.split(',')) {
        cy.contains(`[cdstablerow] [cdstabledata] span`, option).should('exist');
      }
    });
  }
});

Then('I should see an alert {string} in the expanded row', (alert: string) => {
  cy.get('[data-testid="datatable-row-detail"]').within(() => {
    cy.get('.cds--actionable-notification__content').contains(alert);
  });
});
