/* tslint:disable*/
import { ServicesPageHelper } from '../../cluster/services.po';
import { NFSPageHelper } from './nfs/nfs-export.po';
/* tslint:enable*/

describe('NFS listing page', () => {
  const nfs = new NFSPageHelper();
  const services = new ServicesPageHelper();
  const clusterId = 'testnfs';
  const serviceName = `nfs.${clusterId}`;

  beforeEach(() => {
    cy.login();
  });

  describe('cluster list', () => {
    it('should open and show the cluster list', () => {
      nfs.openClusterList('cephfs_index');
      nfs.expectClusterColumns(['Name', 'Status', 'Shares', 'Protocol']);
    });

    it('should not list a cluster that does not exist', () => {
      nfs.openClusterList('cephfs_index');
      nfs.expectClusterListed(clusterId, false);
    });
  });

  describe('with an NFS cluster', () => {
    it('should create an NFS service', () => {
      services.navigateTo('create');
      services.addService('nfs', false);

      services.navigateTo();
      services.checkExist(serviceName, true);
    });

    it('should list the newly created NFS cluster', () => {
      nfs.openClusterList('cephfs_index');
      nfs.expectClusterListed(clusterId);
      nfs.expectClusterRowCell(clusterId, 'Name', clusterId);
      nfs.expectClusterRowCell(clusterId, 'Shares', '0');
      nfs.expectClusterRowCell(clusterId, 'Protocol', /NFSv4/);
    });

    it('should filter the cluster list with the table search', () => {
      nfs.openClusterList('cephfs_index');
      nfs.expectClusterListed('no-such-cluster', false);
      nfs.expectClusterListed(clusterId);
    });

    it('should open the share list of a cluster', () => {
      nfs.openClusterList('cephfs_index');
      nfs.expectClusterListed(clusterId);
      nfs.openClusterShareList(clusterId);
      nfs.expectNoShares();
    });

    it('should delete the NFS service and no longer list the cluster', () => {
      services.navigateTo();
      services.deleteService(serviceName);

      nfs.openClusterList('cephfs_index');
      nfs.expectClusterListed(clusterId, false);
    });
  });
});
