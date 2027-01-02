import { PageHelper } from '../page-helper.po';

const WAIT_TIMER = 500;
const pages = {
  index: { url: '#/rgw/bucket', id: 'cd-rgw-bucket-list' },
  create: { url: '#/rgw/bucket/create', id: 'cd-rgw-bucket-form' }
};

export class BucketsPageHelper extends PageHelper {
  static readonly USERS = ['dashboard', 'testid'];

  pages = pages;

  columnIndex = {
    name: 1,
    owner: 2
  };

  versioningStateEnabled = 'Enabled';
  versioningStateSuspended = 'Suspended';

  /**
   * OVERRIDE: Returns a specific table cell by column index and content.
   */
  getTableCell(columnIndex: number, content: string) {
    return cy.contains(
      `tbody tr [cdstabledata]:nth-child(${columnIndex})`,
      new RegExp(`^\\s*${content}\\s*$`)
    );
  }

  private openConfigurationTab() {
    cy.contains('cds-sidenav-item a', /^\s*Configuration\s*$/).click();
  }

  private selectOwner(owner: string) {
    return this.selectOption('owner', owner);
  }

  private selectLockMode(lockMode: string) {
    return this.selectOption('lock_mode', lockMode);
  }

  private getOverviewValueByLabel(label: string) {
    return cy
      .contains('.cd-overview-item .cd-overview-label', new RegExp(`^\\s*${label}\\s*$`))
      .closest('.cd-overview-item')
      .find('.cd-overview-value');
  }

  @PageHelper.restrictTo(pages.create.url)
  create(name: string, owner: string, isLocking = false, lockDays: number | null = 3) {
    // Enter in bucket name
    cy.get('#bid').type(name);

    // Select bucket owner
    this.selectOwner(owner);
    cy.get('#owner').should('have.class', 'ng-valid');

    if (isLocking) {
      cy.get('#lock_enabled_input').click({ force: true });
      // Select lock mode:
      this.selectLockMode('Compliance');
      if (lockDays !== null) {
        cy.get('[data-testid=lock-retention-days]').find('input').clear().type(String(lockDays));
      }
    }

    // Click the create button and wait for bucket to be made
    cy.contains('button', 'Create Bucket').wait(WAIT_TIMER).click();

    this.getFirstTableCell(name).should('exist');
  }

  @PageHelper.restrictTo(pages.create.url)
  testLockRetentionZeroIsValid() {
    cy.get('#lock_enabled_input').click({ force: true });
    this.selectLockMode('Compliance');
    cy.get('[data-testid=lock-retention-days]').find('input').should('have.value', '0');
    // 0 must not trigger a validation error
    cy.get('[data-testid=lock-retention-days]').find('input').clear().type('0').blur();
    cy.get('[data-testid=lock-retention-days]').find('span.invalid-feedback').should('not.exist');
  }

  @PageHelper.restrictTo(pages.index.url)
  edit(name: string, new_owner: string, isLocking = false) {
    this.navigateEdit(name, false, false, null);

    // Placement target is not allowed to be edited and should be hidden
    cy.get('input[name=placement-target]').should('not.exist');

    this.selectOwner(new_owner);

    // If object locking is enabled versioning shouldn't be visible
    if (isLocking) {
      cy.get('input[name=versioning]').should('be.disabled');
      cy.contains('button', 'Edit Bucket').click();

      this.getTableCell(this.columnIndex.name, name)
        .parent()
        .find(`[cdstabledata]:nth-child(${this.columnIndex.owner})`)
        .should(($elements) => {
          const bucketName = $elements.text();
          expect(bucketName).to.eq(new_owner);
        });

      // wait to be back on buckets page with table visible and click
      this.getResourcePage(name).click();
      this.openConfigurationTab();

      // Check versioning enabled:
      this.getOverviewValueByLabel('Versioning').should(
        'contain.text',
        this.versioningStateEnabled
      );

      // Return to bucket list so callers can use getDataTables()
      this.navigateTo();
      return;
    }
    // Enable versioning
    cy.get('input[name=versioning]').should('not.be.checked');
    cy.get('label[for=versioning_input]').click();
    cy.get('input[name=versioning]').should('be.checked');
    cy.contains('button', 'Edit Bucket').click();

    // Check if the owner is updated
    this.getTableCell(this.columnIndex.name, name)
      .parent()
      .find(`[cdstabledata]:nth-child(${this.columnIndex.owner})`)
      .should(($elements) => {
        const bucketName = $elements.text();
        expect(bucketName).to.eq(new_owner);
      });

    // wait to be back on buckets page with table visible and click
    this.getResourcePage(name).click();
    this.openConfigurationTab();

    // Check versioning enabled:
    this.getOverviewValueByLabel('Versioning').should('contain.text', this.versioningStateEnabled);

    // Navigate back to bucket list before editing again:
    this.navigateTo();

    // Disable versioning:
    this.navigateEdit(name, false, true, null);
    cy.get('input[name=versioning]').should('be.checked');
    cy.get('label[for=versioning_input]').click();
    cy.get('input[name=versioning]').should('not.be.checked');
    cy.contains('button', 'Edit Bucket').wait(WAIT_TIMER).click();

    // Check versioning suspended:
    this.getResourcePage(name).click();
    this.openConfigurationTab();

    this.getOverviewValueByLabel('Versioning').should(
      'contain.text',
      this.versioningStateSuspended
    );

    // Return to bucket list so callers can use getDataTables()
    this.navigateTo();
  }

  testInvalidCreate() {
    this.navigateTo('create');
    cy.get('#bid').as('nameInputField'); // Grabs name box field

    // Gives an invalid name (too short), then waits for dashboard to determine validity
    cy.get('@nameInputField').type('rq');

    cy.contains('button', 'Create Bucket').wait(WAIT_TIMER).click(); // To trigger a validation

    // Waiting for website to decide if name is valid or not
    // Check that name input field was marked invalid in the css
    cy.get('@nameInputField')
      .should('not.have.class', 'ng-pending')
      .and('have.class', 'ng-invalid');

    // Check that error message was printed under name input field
    cy.get('cds-text-label[for=bid]')
      .find('span.invalid-feedback')
      .should('have.text', 'Bucket names must be 3 to 63 characters long.');

    // Test invalid owner input
    // select some valid option. The owner drop down error message will not appear unless a valid user was selected at
    // one point before the invalid placeholder user is selected.
    this.selectOwner(BucketsPageHelper.USERS[1]);

    // select the first option, which is invalid because it is a placeholder
    this.selectOwner('-- Select a user --');

    cy.get('@nameInputField').click();

    // Check that owner drop down field was marked invalid in the css
    cy.get('cds-select[id=owner]').should('have.class', 'ng-invalid');

    // Check that error message was printed under owner drop down field
    cy.get('cds-select[id=owner]')
      .find('.invalid-feedback')
      .should('have.text', 'This field is required.');

    // Clicks the Create Bucket button but the page doesn't move.
    // Done by testing for the breadcrumb
    cy.contains('button', 'Create Bucket').wait(WAIT_TIMER).click(); // Clicks Create Bucket button
    this.expectBreadcrumbText('Create');
    // content in fields seems to subsist through tests if not cleared, so it is cleared
    cy.get('@nameInputField').clear();
    return cy.contains('button', 'Cancel').click();
  }

  testInvalidEdit(name: string) {
    this.navigateEdit(name, false, true, null);

    cy.get('input[name=versioning]').should('exist').and('not.be.checked');

    // Chooses 'Select a user' rather than a valid owner on Edit Bucket page
    // and checks if it's an invalid input

    // select the first option, which is invalid because it is a placeholder
    this.selectOwner('-- Select a user --');

    cy.contains('button', 'Edit Bucket').click();

    // Check that owner drop down field was marked invalid in the css
    cy.get('cds-select[id=owner]').should('have.class', 'ng-invalid');

    // Check that error message was printed under owner drop down field
    cy.get('cds-select[id=owner]')
      .find('.invalid-feedback')
      .should('have.text', 'This field is required.');

    this.expectBreadcrumbText('Edit');
  }
}
