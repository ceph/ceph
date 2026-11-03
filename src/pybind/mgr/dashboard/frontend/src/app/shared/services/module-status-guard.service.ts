import { HttpClient } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { ActivatedRouteSnapshot, Router } from '@angular/router';

import { forkJoin, of as observableOf } from 'rxjs';
import { catchError, map } from 'rxjs/operators';

import { MgrModuleService } from '~/app/shared/api/mgr-module.service';
import { Icons } from '~/app/shared/enum/icons.enum';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';

/**
 * This service checks if a route can be activated by executing a
 * REST API call to '/ui-api/<uiApiPath>/status'. If the returned response
 * states that the module is not available, then the user is redirected
 * to the specified <redirectTo> URL path.
 *
 * A controller implementing this endpoint should return an object of
 * the following form:
 * {'available': true|false, 'message': null|string}.
 *
 * The configuration of this guard should look like this:
 * const routes: Routes = [
 * {
 *   path: 'rgw/bucket',
 *   component: RgwBucketListComponent,
 *   canActivate: [AuthGuardService, ModuleStatusGuardService],
 *   data: {
 *     moduleStatusGuardConfig: {
 *       uiApiPath: 'rgw',
 *       redirectTo: 'rgw/501'
 *     }
 *   }
 * },
 * ...
 */
@Injectable({
  providedIn: 'root'
})
export class ModuleStatusGuardService {
  // TODO: Hotfix - remove ALLOWLIST'ing when a generic ErrorComponent is implemented
  static readonly ALLOWLIST: string[] = ['501'];

  constructor(
    private http: HttpClient,
    private router: Router,
    private mgrModuleService: MgrModuleService,
    private authStorageService: AuthStorageService
  ) {}

  canActivate(route: ActivatedRouteSnapshot) {
    return this.doCheck(route);
  }

  canActivateChild(childRoute: ActivatedRouteSnapshot) {
    return this.doCheck(childRoute);
  }

  private doCheck(route: ActivatedRouteSnapshot) {
    if (route.url.length > 0 && ModuleStatusGuardService.ALLOWLIST.includes(route.url[0].path)) {
      return observableOf(true);
    }
    const config = this.getGuardConfig(route);
    if (!config?.uiApiPath) {
      return observableOf(true);
    }
    let backendCheck = false;
    if (config.backend && this.authStorageService.getPermissions().configOpt?.read) {
      this.mgrModuleService.getConfig('orchestrator').subscribe(
        (resp) => {
          backendCheck = config.backend === resp['orchestrator'];
        },
        () => {
          this.router.navigate([config.redirectTo]);
          return observableOf(false);
        }
      );
    }

    const status$ = this.http.get(`ui-api/${config.uiApiPath}/status`);
    const backendCheckEnabled =
      !!config.backend && !!this.authStorageService.getPermissions().configOpt?.read;

    // Resolve backend match in the same stream as status. A fire-and-forget
    // getConfig().subscribe() error handler previously redirected independently
    // of the guard result and raced with the status request.
    const backendMatch$ = backendCheckEnabled
      ? this.mgrModuleService.getConfig('orchestrator').pipe(
          map((resp) => config.backend === resp['orchestrator']),
          catchError(() => observableOf(false))
        )
      : observableOf(false);

    return forkJoin([status$, backendMatch$]).pipe(
      map(([resp, backendMatch]: [any, boolean]) => {
        // Allow when the module status is available OR the configured backend
        // matches. Both checks must finish together so a late/failed getConfig
        // cannot redirect after status already allowed the route.
        const allow = !!resp?.available || backendMatch;
        if (!allow) {
          this.router.navigate([config.redirectTo || ''], {
            state: {
              header: config.header,
              message: resp?.message,
              section: config.section,
              section_info: config.section_info,
              button_name: config.button_name,
              button_route: config.button_route,
              button_title: config.button_title,
              secondary_button_name: config.secondary_button_name,
              secondary_button_route: config.secondary_button_route,
              secondary_button_title: config.secondary_button_title,
              module_name: config.module_name,
              navigate_to: config.navigate_to,
              uiConfig: config.uiConfig,
              uiApiPath: config.uiApiPath,
              icon: Icons.wrench,
              component: config.component
            }
          });
        }
        return allow;
      }),
      catchError(() => {
        this.router.navigate([config.redirectTo]);
        return observableOf(false);
      })
    );
  }

  private getGuardConfig(route: ActivatedRouteSnapshot): any {
    let current: ActivatedRouteSnapshot | null = route;
    while (current) {
      if (current.data?.['moduleStatusGuardConfig']) {
        return current.data['moduleStatusGuardConfig'];
      }
      current = current.parent;
    }
    return undefined;
  }
}
