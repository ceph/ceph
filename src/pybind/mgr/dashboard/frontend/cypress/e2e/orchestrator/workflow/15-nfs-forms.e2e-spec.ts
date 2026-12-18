/* tslint:disable*/
import { NFSPageHelper } from './nfs/nfs-export.po';
/* tslint:enable*/

describe('NFS forms', () => {
  const nfsExport = new NFSPageHelper();
  const clusterName = 'e2e-nfs-cluster';

  beforeEach(() => {
    cy.login();
  });

  describe('Cluster form validation', () => {
    beforeEach(() => {
      nfsExport.navigateTo('cephfs_cluster_create');
    });

    it('should show defaults for protocol version and port', () => {
      nfsExport.expectSelectOption('protocol_version', 'NFS v4.1', true);
      cy.get('cds-number#port input').should('have.value', '2049');
    });

    it('should require a name', () => {
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('This field is required.');
    });

    it('should reject names with invalid characters', () => {
      cy.get('#cluster_id').type('Invalid_Name');
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('Use lowercase letters, numbers, and hyphens.');
    });

    it('should reject names starting or ending with a hyphen', () => {
      cy.get('#cluster_id').type('-nfs');
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('Cannot start or end with a hyphen.');
      cy.get('#cluster_id').clear().type('nfs-');
      nfsExport.expectInvalidFeedback('Cannot start or end with a hyphen.');
    });

    it('should reject out of range ports', () => {
      cy.get('#cluster_id').type(clusterName);
      nfsExport.setPort(0);
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('The value must be at least 1.');
      nfsExport.setPort(65536);
      nfsExport.expectInvalidFeedback('The value cannot exceed 65535.');
    });

    it('should show the deployment settings only when expanded', () => {
      cy.get('#count').should('not.exist');
      cy.contains('cd-form-section-toggle a', 'Show service deployment settings').click();
      cy.get('#count').should('exist');
      cy.contains('cd-form-section-toggle a', 'Hide service deployment settings').click();
      cy.get('#count').should('not.exist');
    });

    it('should require a virtual IP when high availability is enabled', () => {
      cy.get('#virtual_ip').should('not.exist');
      cy.get('cds-checkbox#ingress label').click({ force: true });
      cy.get('#virtual_ip').should('exist');
      cy.get('#cluster_id').type(clusterName);
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('This field is required.');
    });

    it('should reject an invalid virtual IP', () => {
      cy.get('cds-checkbox#ingress label').click({ force: true });
      cy.get('#cluster_id').type(clusterName);
      cy.get('#virtual_ip').type('not-an-ip');
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('Enter a valid IPv4 address');
    });
  });

  describe('Export form validation (RGW)', () => {
    let rgwAvailable = false;

    before(() => {
      // The RGW export form redirects to the error page when no RGW service is configured.
      cy.login();
      cy.request({
        url: 'ui-api/rgw/status',
        headers: { Accept: 'application/vnd.ceph.api.v1.0+json' },
        failOnStatusCode: false
      }).then((resp) => {
        rgwAvailable = resp.status === 200 && resp.body?.available === true;
      });
    });

    beforeEach(function () {
      if (!rgwAvailable) {
        this.skip();
      }
      nfsExport.navigateTo('rgw_create');
    });

    it('should require the bucket name', () => {
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('This field is required.');
    });

    it('should reject a bucket that does not exist', () => {
      cy.get('input[id=path]').type('e2e.nfs.missing-bucket');
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('The bucket does not exist');
    });

    it('should require at least one NFS protocol', () => {
      nfsExport.setProtocols(false, false);
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('This field is required.');
    });

    it('should reject a pseudo that does not start with a slash', () => {
      cy.get('input[name=pseudo]').type('noslash');
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback("Pseudo needs to start with a '/'");
    });

    it('should reject a pseudo that is just a slash', () => {
      cy.get('input[name=pseudo]').type('/');
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback("cannot be just '/'");
    });

    it('should warn when enabling write access on the RGW backend', () => {
      const warning = 'limitations which will seriously affect applications writing';
      nfsExport.selectOption('access_type', 'RW', true);
      cy.contains(warning).should('exist');
      nfsExport.selectOption('access_type', 'RO', true);
      cy.contains(warning).should('not.exist');
    });
  });

  describe('Cluster create and delete', () => {
    it('should create an NFS cluster through the form', () => {
      nfsExport.navigateTo('cephfs_cluster_create');
      nfsExport.createCluster(clusterName, { protocol: 'NFS v3 and v4', port: 2050 });

      nfsExport.navigateTo('cephfs_index');
      nfsExport.existTableCell(clusterName);
    });

    it('should not allow creating a cluster with a duplicate name', () => {
      nfsExport.navigateTo('cephfs_cluster_create');
      cy.get('#cluster_id').type(clusterName);
      nfsExport.submitForm();
      nfsExport.expectInvalidFeedback('A cluster with this name already exists.');
    });

    it('should delete the NFS cluster', () => {
      nfsExport.navigateTo('cephfs_index');
      nfsExport.delete(clusterName, null, null, true, false, true);
    });
  });
});
