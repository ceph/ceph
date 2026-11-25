import { TestBed } from '@angular/core/testing';

import { MultiClusterService } from './multi-cluster.service';
import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
describe('MultiClusterService', () => {
  let service: MultiClusterService;
  let httpTesting: HttpTestingController;

  beforeEach(() => {
    TestBed.configureTestingModule({
      imports: [HttpClientTestingModule]
    });
    service = TestBed.inject(MultiClusterService);
    httpTesting = TestBed.inject(HttpTestingController);
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should identify the cluster to reconnect by its name', () => {
    service.reConnectCluster('https://remote:8443', 'admin', null, false, '', 'fsid').subscribe();
    const req = httpTesting.expectOne('api/multi-cluster/reconnect_cluster');
    expect(req.request.method).toBe('PUT');
    expect(req.request.body.name).toBe('fsid');
    expect(req.request.body.url).toBe('https://remote:8443');
    expect(req.request.body.username).toBe('admin');
    req.flush(true);
    httpTesting.verify();
  });

  it('should ask for API 2.0 of the endpoints that identify a cluster by its name and user', () => {
    const accept = 'application/vnd.ceph.api.v2.0+json';

    service.getCluster().subscribe();
    let req = httpTesting.expectOne('api/multi-cluster/get_config');
    expect(req.request.headers.get('Accept')).toBe(accept);
    req.flush({});

    service.setCluster({ name: 'fsid', url: 'https://remote:8443', user: 'admin' }).subscribe();
    req = httpTesting.expectOne('api/multi-cluster/set_config');
    expect(req.request.headers.get('Accept')).toBe(accept);
    req.flush({});

    service.checkTokenStatus().subscribe();
    req = httpTesting.expectOne('api/multi-cluster/check_token_status');
    expect(req.request.headers.get('Accept')).toBe(accept);
    req.flush({});
    httpTesting.verify();
  });
});
