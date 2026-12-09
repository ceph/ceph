import { And, Then } from 'cypress-cucumber-preprocessor/steps';

/**
 * Replaces the content of an input, including a value the form pre-fills.
 * clear() can run before the pre-filled value is written, in which case the
 * typed text is appended to it, so the final value is verified and forced.
 */
const replaceInputValue = (selector: string, value: string) => {
  cy.get(selector).clear().type(value);
  cy.get(selector).then(($input) => {
    if ($input.val() !== value) {
      cy.wrap($input).invoke('val', value).trigger('input');
    }
  });
  cy.get(selector).should('have.value', value);
};

/**
 * Fills in the given field using the value provided
 * @param field ID of the field that needs to be filled out.
 * @param value Value that should be filled in the field.
 */
And('enter {string} {string}', (field: string, value: string) => {
  replaceInputValue(`input[id=${field}]`, value);
});

/**
 * Ticks a checkbox in the form
 * @param field name of the field that needs to be filled out.
 */
And('checks {string}', (field: string) => {
  cy.get('cds-checkbox span').contains(field).click();
});

/**
 * Fills in the given field using the value provided
 * @param field ID of the field that needs to be filled out.
 * @param value Value that should be filled in the field.
 */
And('enter {string} {string} in the modal', (field: string, value: string) => {
  cy.get('cd-modal').within(() => {
    cy.get(`input[id=${field}]`).clear().type(value);
  });
});

/**
 * Fills in the given field using the value provided in carbon modal
 * @param field ID of the field that needs to be filled out.
 * @param value Value that should be filled in the field.
 */
And('enter {string} {string} in the carbon modal', (field: string, value: string) => {
  cy.get('cds-modal').within(() => {
    replaceInputValue(`input[id=${field}]`, value);
  });
});

And('select options {string}', (labels: string) => {
  if (labels) {
    // Open Carbon combo-box dropdown (finds first multi-select combo-box)
    cy.get('cds-combo-box[type="multi"] input.cds--text-input').first().click({ force: true });
    cy.get('.cds--list-box__menu.cds--multi-select').should('be.visible');
    for (const label of labels.split(', ')) {
      cy.get('.cds--list-box__menu.cds--multi-select .cds--checkbox-label')
        .contains('.cds--checkbox-label-text', label, { matchCase: false })
        .parent()
        .click({ force: true });
    }
    // Close the dropdown
    cy.get('body').type('{esc}');
  }
});

And('{string} option {string}', (action: string, labels: string) => {
  if (labels) {
    cy.get('cds-modal').find('input[id=labels]').click();
    if (action === 'add') {
      for (const label of labels.split(', ')) {
        cy.get('input[id=labels]').clear().type(`${label}`);

        cy.get('cds-dropdown-list').find('li').should('have.attr', 'title', label).click();
      }
    } else {
      for (const label of labels.split(', ')) {
        cy.get('input[id=labels]').clear().type(`${label}`);
        cy.get('cds-dropdown-list').find('li').should('have.attr', 'title', label).click();
      }
    }
  }
});

And('I click on submit button', () => {
  cy.get('[data-testid=submitBtn]').click();
});

/**
 * Clicks a button in the carbon modal and waits for the modal to close.
 * The form must be done validating before the click: the submit button
 * silently ignores clicks while the form is invalid or has pending
 * validators, which leaves the modal open and fails every later step.
 */
And('I submit the carbon modal with {string}', (button: string) => {
  cy.get('cds-modal form').should('have.class', 'ng-valid');
  cy.get(`cds-modal button[aria-label="${button}"]`).should('be.enabled').click();
  cy.get('cds-modal').should('not.exist');
});

/**
 * Some modals have an additional confirmation to be provided
 * by ticking the 'Are you sure?' box.
 */
Then('I check the tick box in modal', () => {
  cy.get('cd-modal input#confirmation').click();
});

Then('I check the tick box in carbon modal', () => {
  cy.get('cds-modal input#confirmation_input').click({ force: true });
});

Then('I confirm the resource {string}', (name: string) => {
  cy.get('cds-modal input#resource_name').type(name);
});

And('I confirm to {string}', (action: string) => {
  cy.contains('cd-modal button', action).click();
  cy.get('cd-modal').should('not.exist');
});

And('I confirm to {string} on carbon modal', (action: string) => {
  cy.contains('cds-modal button', action).click();
  cy.get('cds-modal').should('not.exist');
});

Then('I should see an error in {string} field', (field: string) => {
  cy.get('cds-modal').within(() => {
    cy.get(`input[id=${field}]`).should('have.class', 'ng-invalid');
  });
});

And('select {string} {string}', (selectionName: string, option: string) => {
  cy.get('body').then(($body) => {
    if ($body.find(`cds-select[id=${selectionName}]`).length > 0) {
      // Carbon Design System select
      cy.get(`cds-select[id=${selectionName}] select`).select(option, { force: true });
      cy.get(`cds-select[id=${selectionName}] select option:checked`).should(($opt) => {
        expect($opt.text().trim().toLowerCase()).to.include(option.toLowerCase());
      });
    } else if ($body.find(`cds-radio-group[formControlName=${selectionName}]`).length > 0) {
      // Carbon Design System radio group
      cy.get(
        `cds-radio-group[formControlName=${selectionName}] cds-radio input[type="radio"][value="${option}"]`
      ).check({ force: true });
    } else {
      // Native select
      cy.get(`select[id=${selectionName}]`).select(option);
      cy.get(`select[id=${selectionName}] option:checked`).contains(option);
    }
  });
});
