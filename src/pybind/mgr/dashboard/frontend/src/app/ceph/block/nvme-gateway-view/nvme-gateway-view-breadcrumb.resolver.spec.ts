import { TestBed } from '@angular/core/testing';
import { ActivatedRouteSnapshot } from '@angular/router';

import { NvmeGatewayViewBreadcrumbResolver } from './nvme-gateway-view-breadcrumb.resolver';

describe('NvmeGatewayViewBreadcrumbResolver', () => {
  let resolver: NvmeGatewayViewBreadcrumbResolver;
  let route: ActivatedRouteSnapshot;

  beforeEach(() => {
    TestBed.configureTestingModule({
      providers: [NvmeGatewayViewBreadcrumbResolver]
    });
    resolver = TestBed.inject(NvmeGatewayViewBreadcrumbResolver);
    route = new ActivatedRouteSnapshot();
  });

  it('should be created', () => {
    expect(resolver).toBeTruthy();
  });

  it('should resolve breadcrumb with group name from route params', () => {
    route.params = { group: 'test-group' };
    spyOn(resolver, 'getFullPath').and.returnValue('full/path/test-group');

    const result = resolver.resolve(route);

    expect(result).toEqual([{ text: 'test-group', path: 'full/path/test-group' }]);
  });
});
