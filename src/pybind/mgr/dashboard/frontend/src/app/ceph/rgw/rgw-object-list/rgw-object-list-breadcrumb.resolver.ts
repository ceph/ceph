import { Injectable } from '@angular/core';
import { ActivatedRouteSnapshot } from '@angular/router';

import { BreadcrumbsResolver, IBreadcrumb } from '~/app/shared/models/breadcrumbs';
import { RGW_OBJECT_FOLDER_DELIMITER, RGW_OBJECT_FOLDER_PARAM } from '../models/rgw-object';

/**
 * Breadcrumbs of the objects page: 'Objects' followed by the folders being
 * browsed, which are kept in the `folder` query parameter.
 */
@Injectable({
  providedIn: 'root'
})
export class RgwObjectListBreadcrumbResolver extends BreadcrumbsResolver {
  resolve(route: ActivatedRouteSnapshot): IBreadcrumb[] {
    const path = this.getFullPath(route);
    const folder: string = route.queryParams?.[RGW_OBJECT_FOLDER_PARAM] ?? '';
    const names = folder.split(RGW_OBJECT_FOLDER_DELIMITER).filter((name) => name);
    const crumbs: IBreadcrumb[] = [{ text: 'Objects', path }];

    names.forEach((name, index) => {
      const folderPath =
        names.slice(0, index + 1).join(RGW_OBJECT_FOLDER_DELIMITER) + RGW_OBJECT_FOLDER_DELIMITER;
      const folderUrl = `${path}?${RGW_OBJECT_FOLDER_PARAM}=${encodeURIComponent(folderPath)}`;
      // Crumbs with the same text are dropped as duplicates, but a folder can be
      // named like the bucket, 'Objects' or a parent folder: tell them apart.
      crumbs.push({ text: name, path: folderUrl, disableSplit: true, id: folderUrl });
    });

    return crumbs;
  }
}
