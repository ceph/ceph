import { LogsPageHelper } from '../cluster/logs.po';

describe('Copy to clipboard button accessibility', { retries: 0 }, () => {
  const logs = new LogsPageHelper();

  beforeEach(() => {
    cy.login();
    const entry = {
      name: 'accessibility-test',
      rank: '0',
      addrs: { addrvec: [] },
      stamp: new Date().toISOString(),
      seq: 1,
      channel: 'cluster',
      priority: '[INF]',
      message: 'Clipboard accessibility test'
    };
    cy.intercept('GET', '**/api/logs/all', {
      statusCode: 200,
      body: {
        clog: [entry],
        audit_log: [{ ...entry, channel: 'audit' }]
      }
    });
    logs.navigateTo();
  });

  it('icon-only copy to clipboard button should have an accessible name', () => {
    // The logs page renders the shared clipboard button without visible text.
    cy.get('.log-actions cd-copy-2-clipboard-button button')
      .should('exist')
      .and('have.attr', 'aria-label', 'Copy to Clipboard');
    cy.injectAxe();
    cy.checkAccessibility('.log-actions');
  });
});
