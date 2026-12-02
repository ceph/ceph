import { PageHelper } from '../page-helper.po';

const pages = {
  index: { url: '#/services', id: 'cd-services' },
  create: { url: '#/services/(modal:create)', id: 'cd-service-form' }
};

export class ServicesPageHelper extends PageHelper {
  pages = pages;

  columnIndex = {
    service_name: 1,
    placement: 2,
    running: 3,
    size: 4,
    last_refresh: 5
  };

  serviceDetailColumnIndex = {
    daemonName: 2,
    status: 4
  };

  check_for_service() {
    this.getTableCount('total').should('not.be.eq', 0);
  }

  private selectServiceType(serviceType: string) {
    return this.selectOption('service_type', serviceType);
  }

  // cds-number keeps id on the host, and it writes the form control only
  // from the native change event. type() updates the DOM without that event,
  // so the submitted count stays at the previous value.
  private setServiceCount(count: string | number) {
    const value = String(count);
    cy.get('cds-number#count input')
      .should('be.visible')
      .click()
      .type(`{selectall}{backspace}${value}`)
      .blur()
      .trigger('change')
      .should('have.value', value);
  }

  private getServiceSidebarLabel(tabName: string) {
    const legacyToSidebarLabel: Record<string, string> = {
      Daemons: 'Service Instances',
      Events: 'Service Events'
    };
    return legacyToSidebarLabel[tabName] || tabName;
  }

  clickServiceTab(serviceName: string, tabName: string) {
    const sidebarLabel = this.getServiceSidebarLabel(tabName);
    this.getResourcePage(serviceName).click({ force: true });
    cy.get('cd-service-resource-page').should('exist');
    cy.contains('cds-sidenav a.cds--side-nav__link', sidebarLabel).click({ force: true });
  }

  addService(
    serviceType: string,
    exist?: boolean,
    count = 1,
    snmpVersion?: string,
    snmpPrivProtocol?: boolean,
    unmanaged = false
  ) {
    cy.get(`${this.pages.create.id}`).within(() => {
      this.selectServiceType(serviceType);
      switch (serviceType) {
        case 'rgw':
          cy.get('#service_id').type('foo');
          unmanaged
            ? cy.get('cds-checkbox#unmanaged input[type="checkbox"]').check({ force: true })
            : this.setServiceCount(count);
          break;

        case 'ingress':
          if (unmanaged) {
            cy.get('cds-checkbox#unmanaged input[type="checkbox"]').check({ force: true });
          }
          this.selectOption('backend_service', 'rgw.foo');
          cy.get('#service_id').should('have.value', 'rgw.foo');
          cy.get('#virtual_ip').type('192.168.100.1/24');
          cy.get('#frontend_port').type('8081');
          cy.get('#monitor_port').type('8082');
          break;

        case 'nfs':
          cy.get('#service_id').type('testnfs');
          unmanaged
            ? cy.get('cds-checkbox#unmanaged input[type="checkbox"]').check({ force: true })
            : this.setServiceCount(count);
          break;

        case 'smb':
          cy.get('#service_id').type('testsmb');
          unmanaged
            ? cy.get('cds-checkbox#unmanaged input[type="checkbox"]').check({ force: true })
            : this.setServiceCount(count);
          cy.get('#cluster_id').type('cluster_foo');
          cy.get('#config_uri').type('rados://.smb/foo/scc.toml');
          break;

        case 'snmp-gateway':
          this.selectOption('snmp_version', snmpVersion);
          cy.get('#snmp_destination').type('192.168.0.1:8443');
          if (snmpVersion === 'V2c') {
            cy.get('#snmp_community').type('public');
          } else {
            cy.get('#engine_id').type('800C53F00000');
            this.selectOption('auth_protocol', 'SHA');
            if (snmpPrivProtocol) {
              this.selectOption('privacy_protocol', 'DES');
              cy.get('#snmp_v3_priv_password').type('testencrypt');
            }

            // Credentials
            cy.get('#snmp_v3_auth_username').type('test');
            cy.get('#snmp_v3_auth_password').type('testpass');
          }
          break;

        case 'oauth2-proxy':
          cy.get('#https_address').type('localhost:8443');
          cy.get('#provider_display_name').type('provider');
          cy.get('#client_id').type('foo');
          cy.get('#client_secret').type('bar');
          cy.get('#oidc_issuer_url').type('http://127.0.0.0:8080/realms/ceph');
          break;

        case 'mgmt-gateway':
          cy.get('#port').clear().type('8443');
          cy.get('cds-checkbox#enable_auth input[type="checkbox"]').check({ force: true });
          break;

        default:
          cy.get('#service_id').type('test');
          unmanaged
            ? cy.get('cds-checkbox#unmanaged input[type="checkbox"]').check({ force: true })
            : this.setServiceCount(count);
          break;
      }
      cy.wait(1000);
      cy.get('cd-submit-button').click();
    });
    if (exist) {
      cy.get('#service_id').should('have.class', 'ng-invalid');
    } else {
      // back to service list
      cy.get(`${this.pages.index.id}`);
    }
  }

  editService(name: string, daemonCount: string) {
    // The form fills count from the service spec after it opens. Typing
    // before that response arrives gets overwritten by the saved count.
    cy.intercept('GET', '**/api/service?*service_name=*').as('serviceSpec');
    this.navigateEdit(name, true, false);
    cy.wait('@serviceSpec');
    cy.get(`${this.pages.create.id}`).within(() => {
      cy.get('cds-select#service_type select').should('be.disabled');
      cy.get('#service_id').should('be.disabled');
      cy.get('cds-number#count input').should(($input) => {
        expect(String($input.val() ?? ''), 'saved service count').to.match(/^[1-9][0-9]*$/);
      });
      this.setServiceCount(daemonCount);
      cy.get('cd-submit-button').click();
    });
  }

  checkServiceStatus(daemon: string, expectedStatus = 'running') {
    let daemonNameIndex = this.serviceDetailColumnIndex.daemonName;
    let statusIndex = this.serviceDetailColumnIndex.status;

    // since hostname row is hidden from the hosts details table,
    // we'll need to manually override the indexes when this check is being
    // done for the daemons in host details page. So we'll get the url and
    // verify if the current page is not the services index page
    cy.url().then((url) => {
      if (!url.includes(pages.index.url)) {
        daemonNameIndex = 1;
        statusIndex = 3;
      }

      cy.get('cd-service-daemon-list').within(() => {
        cy.wait(1000); // wait for the status to be updated
        this.getTableCell(daemonNameIndex, daemon, true)
          .parent()
          .find(`[cdstabledata]:nth-child(${statusIndex}) cds-tag`)
          .should(($ele) => {
            const status = $ele.toArray().map((v) => v.innerText);
            expect(status).to.include(expectedStatus);
          });
      });
    });
  }

  expectPlacementCount(serviceName: string, expectedCount: string) {
    this.getTableCell(this.columnIndex.service_name, serviceName)
      .parent()
      .find(`[cdstabledata]:nth-child(${this.columnIndex.placement})`)
      .should(($ele) => {
        const running = $ele.text().split(';');
        expect(running).to.include(`count:${expectedCount}`);
      });
  }

  checkExist(serviceName: string, exist: boolean) {
    this.getTableCell(this.columnIndex.service_name, serviceName).should(($elements) => {
      const services = $elements
        .map((_, el) => (el.textContent || '').trim())
        .get()
        .filter((value) => value.length > 0);
      if (exist) {
        expect(services).to.include(serviceName);
      } else {
        expect(services).to.not.include(serviceName);
      }
    });
  }

  isUnmanaged(serviceName: string, unmanaged: boolean) {
    this.getTableCell(this.columnIndex.service_name, serviceName)
      .parent()
      .find(`[cdstabledata]:nth-child(${this.columnIndex.placement})`)
      .should(($ele) => {
        const placement = $ele.text().split(';');
        unmanaged
          ? expect(placement).to.include('unmanaged')
          : expect(placement).to.not.include('unmanaged');
      });
  }

  deleteService(serviceName: string) {
    this.clickRowActionButton(serviceName, 'delete', 3 * 1000);

    cy.get('cds-modal [aria-label="confirmation"]').click({ force: true });
    cy.get('cds-modal button').contains('Delete', { matchCase: false }).click({ force: true });

    // Wait for modal to close
    cy.get('cds-modal').should('not.exist');
    cy.wait(1 * 1000);
    this.checkExist(serviceName, false);
  }

  daemonAction(daemon: string, action: string) {
    cy.get('cd-service-daemon-list').within(() => {
      this.clickRowActionButton(daemon, action);
    });
  }
}
