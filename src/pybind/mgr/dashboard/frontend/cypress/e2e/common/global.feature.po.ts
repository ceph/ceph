import { Given, Then, When } from '@badeball/cypress-cucumber-preprocessor';

import { UrlsCollection } from './urls.po';

const urlsCollection = new UrlsCollection();

Given('I am logged in', () => {
  cy.login();
});

Given('I am on the {string} page', (page: string) => {
  cy.softVisit(urlsCollection.pages[page].url);
  cy.get(urlsCollection.pages[page].id).should('exist');
});

Then('I should be on the {string} page', (page: string) => {
  cy.get(urlsCollection.pages[page].id).should('exist');
});

Then('I should see a button to {string}', (button: string) => {
  cy.get(`[aria-label="${button}"]`).should('be.visible');
});

When('I click on {string} button', (button: string) => {
  cy.get(`[aria-label="${button}"]`).first().click({ force: true });
});

Then('I should see the modal', () => {
  cy.get('cd-modal').should('exist');
});

// @TODO: Replace with the existing (above one)
// once carbon migration is completed
Then('I should see the carbon modal', () => {
  cy.get('cds-modal').should('exist');
});

Then('I should not see the modal', () => {
  cy.get('cd-modal').should('not.exist');
});

Then('I should not see the carbon modal', () => {
  cy.get('cds-modal').should('not.exist');
});

Then('I go to the {string} tab', (names: string) => {
  for (const name of names.split(', ')) {
    cy.contains('.nav.nav-tabs a', name).click();
  }
});

// Navigates through the sidebar of a resource page
Then('I go to the {string} sidebar item', (name: string) => {
  cy.contains('cds-sidenav-item a', new RegExp(`^\\s*${name}\\s*$`)).click();
});

Then('I wait for {string} seconds', (seconds: number) => {
  cy.wait(seconds * 1000);
});
