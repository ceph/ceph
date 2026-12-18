/* tslint:disable*/
import { PageHelper } from '../../../page-helper.po';
/* tslint:enable*/

const pages = {
  cephfs_index: { url: '#cephfs/nfs', id: 'cd-nfs-cluster' },
  cephfs_create: { url: '#cephfs/nfs/create', id: 'cd-nfs-form' },
  cephfs_cluster_create: { url: '#cephfs/nfs/cluster/create', id: 'cd-nfs-cluster-form' },
  rgw_index: { url: '#rgw/nfs', id: 'cd-nfs-cluster' },
  rgw_create: { url: '#rgw/nfs/create', id: 'cd-nfs-form' }
};

export class NFSPageHelper extends PageHelper {
  pages = pages;

  /**
   * Opens a cluster listing page and waits for its table. The app can be slow to
   * bootstrap right after a service was deployed, hence the longer timeouts.
   */
  openClusterList(page: 'cephfs_index' | 'rgw_index' = 'cephfs_index') {
    cy.visit(this.pages[page].url);
    // The module status guard redirects to the error page when the nfs mgr module
    // is unavailable; fail with an explicit message instead of a missing element.
    cy.location('hash', { timeout: 60000 }).should((hash) => {
      expect(hash, 'NFS page was not redirected to the error page').to.include('/nfs');
    });
    cy.get(this.pages[page].id, { timeout: 60000 }).should('exist');
    cy.get(`${this.pages[page].id} cd-table`, { timeout: 60000 }).should('exist');
  }

  expectClusterColumns(columns: string[]) {
    this.getDataTableHeaders().should(($headers) => {
      const names = $headers.toArray().map((header) => header.innerText.trim());
      columns.forEach((column) => expect(names).to.include(column));
    });
  }

  /**
   * Searches the cluster table and asserts whether a row for the cluster is listed.
   */
  expectClusterListed(clusterId: string, listed = true) {
    this.searchTable(clusterId);
    if (listed) {
      cy.contains('[cdstablerow] [cdstabledata]', clusterId).should('be.visible');
    } else {
      cy.contains('[cdstablerow] [cdstabledata]', clusterId).should('not.exist');
    }
  }

  /**
   * Asserts the text of a cluster row cell. The column is resolved by its header
   * name so the check does not depend on the column order.
   */
  expectClusterRowCell(clusterId: string, column: string, value: string | RegExp) {
    this.getDataTableHeaders().then(($headers) => {
      const names = $headers.toArray().map((header) => header.innerText.trim());
      const index = names.indexOf(column);
      expect(index, `column '${column}' in [${names.join(', ')}]`).to.be.at.least(0);

      cy.contains('[cdstablerow]', clusterId)
        .find(`[cdstabledata]:nth-child(${index + 1})`)
        .invoke('text')
        .should((text: string) => {
          if (value instanceof RegExp) {
            expect(text).to.match(value);
          } else {
            expect(text.trim()).to.equal(value);
          }
        });
    });
  }

  /**
   * Opens the resource page of a cluster and asserts that its (empty) share list is shown.
   */
  openClusterShareList(clusterId: string) {
    this.getResourcePage(clusterId).click({ force: true });
    cy.get('cd-nfs-cluster-resource-page', { timeout: 60000 }).should('exist');
    cy.get('cd-nfs-list').should('exist');
  }

  expectNoShares() {
    cy.get('cd-nfs-list').contains('No shares available.');
  }

  /**
   * Fills the cluster form and submits it.
   * @param clusterId Name of the NFS service cluster.
   * @param options Optional protocol version label ('NFS v4.1' | 'NFS v3 and v4') and port.
   */
  createCluster(clusterId: string, options: { protocol?: string; port?: number } = {}) {
    cy.get('#cluster_id').clear().type(clusterId);
    if (options.protocol) {
      this.selectOption('protocol_version', options.protocol, true);
    }
    if (options.port !== undefined) {
      this.setPort(options.port);
    }
    this.submitForm();
  }

  setPort(port: number | string) {
    // cds-number only updates the form value on change, so blur after typing.
    cy.get('cds-number#port input').clear().type(String(port)).blur();
  }

  /**
   * Asserts that a validation message is rendered in the form.
   */
  expectInvalidFeedback(text: string) {
    cy.contains('.invalid-feedback', text).should('exist');
  }

  /**
   * Triggers form submission so that all invalid fields get flagged.
   */
  submitForm() {
    cy.get('cd-submit-button').click();
  }

  /**
   * Puts the NFSv3/NFSv4 checkboxes of the export form into the requested state.
   */
  setProtocols(nfsv3: boolean, nfsv4: boolean) {
    const setState = (label: string, wanted: boolean) => {
      cy.contains('cds-checkbox', label).within(() => {
        cy.get('input[type=checkbox]').then(($input) => {
          if ($input.prop('checked') !== wanted) {
            cy.get('label').click({ force: true });
          }
        });
      });
    };
    setState('NFSv3', nfsv3);
    setState('NFSv4', nfsv4);
  }

  create(backend: string, squash: string, client: object, pseudo: string, rgwPath?: string) {
    this.selectOption('cluster_id', 'testnfs', true);
    if (backend === 'CephFS') {
      this.selectOption('fs_name', 'myfs', true);
      cy.get('#security_label').click({ force: true });
    } else {
      cy.get('input[id=path]').type(rgwPath);
    }

    cy.get('input[name=pseudo]').type(pseudo);
    this.selectOption('squash', squash, true);

    // Add clients
    cy.get('button[name=add_client]').click({ force: true });
    cy.get('input[name=addresses]').type(client['addresses']);

    // Check if we can remove clients and add it again
    cy.get('[data-testid=remove_client]').click({ force: true });
    cy.get('button[name=add_client]').click({ force: true });
    cy.get('input[name=addresses]').type(client['addresses']);

    cy.get('cd-submit-button').click();
  }

  editExport(pseudo: string, editPseudo: string) {
    this.navigateEdit(pseudo, true, true);

    cy.get('input[name=pseudo]').clear().type(editPseudo);

    cy.get('cd-submit-button').click();

    // Click the export and check its details table for updated content
    this.getExpandCollapseElement(editPseudo).click();
    cy.get('.active.tab-pane').should('contain.text', editPseudo);
  }
}
