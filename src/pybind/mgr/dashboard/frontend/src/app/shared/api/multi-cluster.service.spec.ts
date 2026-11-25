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
});
