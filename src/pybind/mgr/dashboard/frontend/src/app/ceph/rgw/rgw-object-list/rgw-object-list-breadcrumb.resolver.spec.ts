import { ActivatedRouteSnapshot } from '@angular/router';

import { RgwObjectListBreadcrumbResolver } from './rgw-object-list-breadcrumb.resolver';

describe('RgwObjectListBreadcrumbResolver', () => {
  const resolver = new RgwObjectListBreadcrumbResolver();

  const resolve = (queryParams: Record<string, string>) =>
    resolver.resolve({
      queryParams,
      url: [{ path: 'objects' }],
      pathFromRoot: [{ url: [{ path: 'rgw' }] }, { url: [{ path: 'objects' }] }]
    } as unknown as ActivatedRouteSnapshot);

  it('should only have the objects crumb at the root of the bucket', () => {
    expect(resolve({})).toEqual([{ text: 'Objects', path: '/rgw/objects' }]);
  });

  it('should add a crumb for each folder, linking to it', () => {
    const crumbs = resolve({ folder: 'docs/img/' });
    expect(crumbs.map((c) => c.text)).toEqual(['Objects', 'docs', 'img']);
    expect(crumbs[1].path).toBe('/rgw/objects?folder=docs%2F');
    expect(crumbs[2].path).toBe('/rgw/objects?folder=docs%2Fimg%2F');
    expect(crumbs[1].disableSplit).toBe(true);
  });

  it('should keep crumbs of repeated folder names apart', () => {
    const crumbs = resolve({ folder: 'node_modules/a/node_modules/' });
    expect(crumbs.map((c) => c.text)).toEqual(['Objects', 'node_modules', 'a', 'node_modules']);
    // the crumbs with the same text are not dropped as duplicates
    expect(new Set(crumbs.map((c) => c.id ?? c.text)).size).toBe(4);
  });

  it('should keep a folder named like the root crumb', () => {
    const crumbs = resolve({ folder: 'Objects/xyz/' });
    expect(crumbs.map((c) => c.text)).toEqual(['Objects', 'Objects', 'xyz']);
    expect(new Set(crumbs.map((c) => c.id ?? c.text)).size).toBe(3);
  });
});
