import { TestBed } from '@angular/core/testing';
import { ActivatedRouteSnapshot } from '@angular/router';
import { RgwStorageClassResourceBreadcrumbResolver } from './rgw-storage-class-resource-breadcrumb.resolver';

describe('RgwStorageClassResourceBreadcrumbResolver', () => {
  let resolver: RgwStorageClassResourceBreadcrumbResolver;

  beforeEach(() => {
    TestBed.configureTestingModule({
      providers: [RgwStorageClassResourceBreadcrumbResolver]
    });

    resolver = TestBed.inject(RgwStorageClassResourceBreadcrumbResolver);

    // Mock the inherited getFullPath method so we don't have to build a full route tree
    jest.spyOn(resolver, 'getFullPath').mockReturnValue('/mock/full/path');
  });

  it('should be created', () => {
    expect(resolver).toBeTruthy();
  });

  describe('resolve', () => {
    it('should extract storage_class from route params', () => {
      const route = {
        params: { storage_class: 'mock-sc-name' }
      } as unknown as ActivatedRouteSnapshot;

      const result = resolver.resolve(route);

      expect(result).toEqual([
        { text: 'mock-sc-name', path: '/mock/full/path', disableSplit: true }
      ]);
      expect(resolver.getFullPath).toHaveBeenCalledWith(route);
    });

    it('should return an empty string if storage_class is missing entirely', () => {
      const route = { params: {} } as unknown as ActivatedRouteSnapshot;

      const result = resolver.resolve(route);

      expect(result).toEqual([{ text: '', path: '/mock/full/path', disableSplit: true }]);
    });
  });
});
