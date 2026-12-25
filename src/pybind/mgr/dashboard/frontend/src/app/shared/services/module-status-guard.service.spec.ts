import { HttpClient } from '@angular/common/http';
import { Component, NgZone } from '@angular/core';
import { fakeAsync, TestBed, tick } from '@angular/core/testing';
import { ActivatedRouteSnapshot, Router, RouterStateSnapshot, Routes } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';

import { of as observableOf, throwError } from 'rxjs';

import { configureTestBed } from '~/testing/unit-test-helper';
import { MgrModuleService } from '../api/mgr-module.service';
import { ModuleStatusGuardService } from './module-status-guard.service';
import { AuthStorageService } from './auth-storage.service';

import { CdDatePipe } from '../pipes/cd-date.pipe';
import { SharedModule } from '../shared.module';

describe('ModuleStatusGuardService', () => {
  let service: ModuleStatusGuardService;
  let httpClient: HttpClient;
  let router: Router;
  let route: ActivatedRouteSnapshot;
  let state: RouterStateSnapshot;
  let ngZone: NgZone;
  let mgrModuleService: MgrModuleService;
  let authStorageService: AuthStorageService;

  @Component({ selector: 'cd-foo', template: '', standalone: false })
  class FooComponent {}

  const fakeService = {
    get: () => true
  };

  const routes: Routes = [{ path: '**', component: FooComponent }];

  const testCanActivate = (
    getResult: {},
    activateResult: boolean,
    urlResult: string,
    backend = 'cephadm',
    configOptPermission = true
  ) => {
    let result: boolean;
    spyOn(httpClient, 'get').and.returnValue(observableOf(getResult));
    spyOn(authStorageService, 'getPermissions').and.returnValue({
      configOpt: { read: configOptPermission }
    } as any);
    const orchBackend = { orchestrator: backend };
    const getConfigSpy = spyOn(mgrModuleService, 'getConfig');
    getConfigSpy.and.returnValue(configOptPermission ? observableOf(orchBackend) : throwError({}));
    ngZone.run(() => {
      service.canActivateChild(route, state).subscribe((resp) => {
        result = resp;
      });
    });

    tick();
    expect(result).toBe(activateResult);
    expect(router.url).toBe(urlResult);
  };

  configureTestBed({
    imports: [RouterTestingModule.withRoutes(routes), SharedModule],
    providers: [
      ModuleStatusGuardService,
      { provide: HttpClient, useValue: fakeService },
      CdDatePipe
    ],
    declarations: [FooComponent]
  });

  beforeEach(() => {
    service = TestBed.inject(ModuleStatusGuardService);
    httpClient = TestBed.inject(HttpClient);
    mgrModuleService = TestBed.inject(MgrModuleService);
    authStorageService = TestBed.inject(AuthStorageService);
    router = TestBed.inject(Router);
    route = new ActivatedRouteSnapshot();
    route.url = [];
    route.queryParams = {};
    route.data = {
      moduleStatusGuardConfig: {
        uiApiPath: 'bar',
        redirectTo: '/foo',
        backend: 'rook'
      }
    };
    state = { url: '/bar', root: route } as RouterStateSnapshot;
    ngZone = TestBed.inject(NgZone);
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should test canActivate with status available', fakeAsync(() => {
    route.data.moduleStatusGuardConfig.redirectTo = 'foo';
    testCanActivate({ available: true, message: 'foo' }, true, '/');
  }));

  it('should test canActivateChild with status unavailable', fakeAsync(() => {
    testCanActivate({ available: false, message: null }, false, '/foo');
  }));

  it('should test canActivateChild with status unavailable', fakeAsync(() => {
    testCanActivate(null, false, '/foo');
  }));

  it('should redirect normally if the backend provided matches the current backend', fakeAsync(() => {
    testCanActivate({ available: true, message: 'foo' }, true, '/', 'rook');
  }));

  it('should skip backend check for user without config-opt permission', fakeAsync(() => {
    testCanActivate({ available: true, message: 'foo' }, true, '/', 'rook', false);
  }));

  it('should allow nested child routes without moduleStatusGuardConfig', fakeAsync(() => {
    const child = new ActivatedRouteSnapshot();
    child.url = [];
    child.data = { breadcrumbs: 'Overview', section: 'overview' };
    // Simulate a root snapshot (i.e. one with no parent) the way the real
    // router would, since a standalone snapshot has no `_routerState` set.
    (child as any)._routerState = { parent: () => null };

    spyOn(httpClient, 'get').and.returnValue(observableOf({ available: true, message: 'foo' }));
    let result: boolean;
    ngZone.run(() => {
      service.canActivateChild(child, state).subscribe((resp) => {
        result = resp;
      });
    });
    tick();
    expect(result).toBe(true);
    expect(httpClient.get).not.toHaveBeenCalled();
  }));

  it('should allow add-storage?welcome=true even if orchestrator is unavailable', fakeAsync(() => {
    Object.defineProperty(route, 'routeConfig', { value: { path: 'add-storage' } });
    route.queryParams = { welcome: 'true' };
    state = { url: '/add-storage?welcome=true', root: route } as RouterStateSnapshot;
    let result: boolean;
    spyOn(httpClient, 'get').and.returnValue(observableOf({ available: false }));
    ngZone.run(() => {
      service.canActivate(route, state).subscribe((resp) => {
        result = resp;
      });
    });
    tick();
    expect(result).toBe(true);
    expect(httpClient.get).not.toHaveBeenCalled();
    expect(router.url).toBe('/');
  }));

  it('should allow add-storage welcome when only state.url has welcome=true', fakeAsync(() => {
    route.queryParams = {};
    state = { url: '/add-storage?welcome=true', root: route } as RouterStateSnapshot;
    let result: boolean;
    spyOn(httpClient, 'get').and.returnValue(observableOf({ available: false }));
    ngZone.run(() => {
      service.canActivate(route, state).subscribe((resp) => {
        result = resp;
      });
    });
    tick();
    expect(result).toBe(true);
    expect(httpClient.get).not.toHaveBeenCalled();
  }));

  it('should not bypass guard for other routes with welcome=true', fakeAsync(() => {
    Object.defineProperty(route, 'routeConfig', { value: { path: 'upgrade' } });
    route.queryParams = { welcome: 'true' };
    state = { url: '/upgrade?welcome=true', root: route } as RouterStateSnapshot;
    testCanActivate({ available: false, message: null }, false, '/foo');
  }));
});
