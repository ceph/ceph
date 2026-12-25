import { LoginPageHelper } from './login.po';

describe('Login page', () => {
  const login = new LoginPageHelper();

  it('should login and navigate to overview page', () => {
    login.navigateTo();
    login.doLogin();
  });

  it('should logout when clicking the button', () => {
    cy.intercept('GET', '**/ui-api/standard_settings').as('settings');
    login.navigateTo();
    login.doLogin();
    // Logging out while this request is pending makes it fail with 401
    cy.wait('@settings', { requestTimeout: 30000 });

    login.doLogout();
  });

  // it('should have no accessibility violations', () => {
  //   login.navigateTo();
  //   cy.injectAxe();
  //   cy.checkA11y();
  // });
});
