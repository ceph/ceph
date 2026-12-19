import { HttpClient, HttpErrorResponse } from '@angular/common/http';
import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { fakeAsync, TestBed, tick, flush } from '@angular/core/testing';
import { Router } from '@angular/router';

import { AppModule } from '~/app/app.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { NotificationType } from '../enum/notification-type.enum';
import { CdNotification, CdNotificationConfig } from '../models/cd-notification';
import { ApiInterceptorService } from './api-interceptor.service';
import { NotificationService } from './notification.service';

describe('ApiInterceptorService', () => {
  let notificationService: NotificationService;
  let httpTesting: HttpTestingController;
  let httpClient: HttpClient;
  let router: Router;
  const url = 'api/xyz';

  const httpError = (error: any, errorOpts: object, done = (_resp: any): any => undefined) => {
    httpClient.get(url).subscribe(
      () => true,
      (resp) => {
        // Error must have been forwarded by the interceptor.
        expect(resp instanceof HttpErrorResponse).toBeTruthy();
        done(resp);
      }
    );
    httpTesting.expectOne(url).error(error, errorOpts);
  };

  const runRouterTest = (errorOpts: object, expectedCallParams: any[]) => {
    httpError(new ErrorEvent('abc'), errorOpts);
    httpTesting.verify();
    expect(router.navigate).toHaveBeenCalledWith(...expectedCallParams);
  };

  const runNotificationTest = (
    error: any,
    errorOpts: object,
    expectedCallParams: CdNotification
  ) => {
    httpError(error, errorOpts);
    httpTesting.verify();
    expect(notificationService.show).toHaveBeenCalled();
    expect(notificationService.save).toHaveBeenCalledWith(
      jasmine.objectContaining({
        type: expectedCallParams.type,
        title: expectedCallParams.title,
        message: expectedCallParams.message,
        application: expectedCallParams.application
      })
    );
  };

  const createCdNotification = (
    type: NotificationType,
    title?: string,
    message?: string,
    options?: any,
    application?: string
  ) => {
    return new CdNotification(new CdNotificationConfig(type, title, message, options, application));
  };

  configureTestBed({
    imports: [AppModule, HttpClientTestingModule],
    providers: [
      NotificationService,
      {
        useValue: {
          error: () => true
        }
      }
    ]
  });

  beforeEach(() => {
    const baseTime = new Date('2022-02-22');
    spyOn(Date, 'now').and.returnValue(baseTime.getTime());

    httpClient = TestBed.inject(HttpClient);
    httpTesting = TestBed.inject(HttpTestingController);

    notificationService = TestBed.inject(NotificationService);
    spyOn(notificationService, 'show').and.callThrough();
    spyOn(notificationService, 'save');

    router = TestBed.inject(Router);
    spyOn(router, 'navigate');
  });

  it('should be created', () => {
    const service = TestBed.inject(ApiInterceptorService);
    expect(service).toBeTruthy();
  });

  describe('requests that always go to the hub', () => {
    beforeEach(() => {
      localStorage.setItem('cluster_api_url', 'https://remote:8443');
      localStorage.setItem('current_cluster_name', 'fsid-admin');
    });

    afterEach(() => {
      localStorage.removeItem('cluster_api_url');
      localStorage.removeItem('current_cluster_name');
    });

    it('should not forward hub-only requests to the selected remote cluster', () => {
      for (const hubUrl of [
        'api/multi-cluster/reconnect_cluster',
        'ui-api/rgw/multisite/multisite-replications'
      ]) {
        httpClient.put(hubUrl, {}).subscribe();
        httpTesting.expectOne(hubUrl).flush({});
      }
      httpTesting.verify();
    });

    it('should send the token status check to the hub', () => {
      httpClient.get('api/multi-cluster/check_token_status').subscribe();
      httpTesting.expectOne('api/multi-cluster/check_token_status').flush({});
      httpTesting.verify();
    });

    it('should send a request marked for the hub to the hub, without the marker', () => {
      httpClient
        .get('api/summary', {
          headers: { [ApiInterceptorService.HUB_REQUEST_HEADER]: 'true' }
        })
        .subscribe();
      const req = httpTesting.expectOne('api/summary');
      expect(req.request.headers.has(ApiInterceptorService.HUB_REQUEST_HEADER)).toBe(false);
      expect(req.request.headers.has('Authorization')).toBe(false);
      req.flush({});
      httpTesting.verify();
    });

    it('should still forward the summary to the selected remote cluster by default', () => {
      httpClient.get('api/summary').subscribe();
      httpTesting.expectOne('https://remote:8443/api/summary').flush({});
      httpTesting.verify();
    });

    it('should forward other requests to the selected remote cluster', () => {
      httpClient.get('api/osd').subscribe();
      httpTesting.expectOne('https://remote:8443/api/osd').flush({});
      httpTesting.verify();
    });
  });

  describe('test different error behaviours', () => {
    beforeEach(() => {
      spyOn(window, 'setTimeout').and.callFake((fn) => fn());
    });

    it('should redirect 401', () => {
      runRouterTest(
        {
          status: 401
        },
        [['/login']]
      );
    });

    it('should redirect 403 for api/ requests', () => {
      runRouterTest(
        {
          status: 403
        },
        [['error'], {'state': {'header': 'Access Denied', 'icon': 'locked', 'message': "Sorry, you don't have permission to view this page or resource.", 'source': 'forbidden'}}] // prettier-ignore
      );
    });

    it('should not redirect 403 for prometheus ui-api/ background check requests', () => {
      for (const uiApiUrl of [
        'ui-api/prometheus/prometheus-api-host',
        'ui-api/prometheus/alertmanager-api-host'
      ]) {
        httpClient.get(uiApiUrl).subscribe(
          () => true,
          (_resp) => undefined
        );
        httpTesting.expectOne(uiApiUrl).error(new ErrorEvent('abc'), { status: 403 });
        httpTesting.verify();
        expect(router.navigate).not.toHaveBeenCalled();
      }
    });

    it('should redirect 403 for non-whitelisted ui-api/ requests', () => {
      const scopedUiApiUrl = 'ui-api/osd/deployment_options';
      httpClient.get(scopedUiApiUrl).subscribe(
        () => true,
        (_resp) => undefined
      );
      httpTesting.expectOne(scopedUiApiUrl).error(new ErrorEvent('abc'), { status: 403 });
      httpTesting.verify();
      expect(router.navigate).toHaveBeenCalledWith(
        ['error'],
        { state: { header: 'Access Denied', icon: 'locked', message: "Sorry, you don't have permission to view this page or resource.", source: 'forbidden' } } // prettier-ignore
      );
    });

    it('should show notification (error string)', () => {
      runNotificationTest(
        'foobar',
        {
          status: 500,
          statusText: 'Foo Bar'
        },
        createCdNotification(0, '500 - Foo Bar', 'foobar')
      );
    });

    it('should show notification (error object, triggered from backend)', () => {
      runNotificationTest(
        { detail: 'abc' },
        {
          status: 504,
          statusText: 'AAA bbb CCC'
        },
        createCdNotification(0, '504 - AAA bbb CCC', 'abc')
      );
    });

    it('should show notification (error object with unknown keys)', () => {
      runNotificationTest(
        { type: 'error' },
        {
          status: 0,
          statusText: 'Unknown Error',
          message: 'Http failure response for (unknown url): 0 Unknown Error',
          name: 'HttpErrorResponse',
          ok: false,
          url: null
        },
        createCdNotification(
          0,
          '0 - Unknown Error',
          'Http failure response for api/xyz: 0 Unknown Error'
        )
      );
    });

    it('should show notification (undefined error)', () => {
      runNotificationTest(
        undefined,
        {
          status: 502
        },
        createCdNotification(0, '502 - Unknown Error', 'Http failure response for api/xyz: 502 ')
      );
    });

    it('should show 400 notification', () => {
      spyOn(notificationService, 'notifyTask');
      httpError({ task: { name: 'mytask', metadata: { component: 'foobar' } } }, { status: 400 });
      httpTesting.verify();
      expect(notificationService.show).toHaveBeenCalledTimes(0);
      expect(notificationService.notifyTask).toHaveBeenCalledWith({
        exception: { task: { metadata: { component: 'foobar' }, name: 'mytask' } },
        metadata: { component: 'foobar' },
        name: 'mytask',
        success: false
      });
    });
  });

  describe('interceptor error handling', () => {
    const expectSaveToHaveBeenCalled = (called: boolean) => {
      tick(510);
      if (called) {
        expect(notificationService.save).toHaveBeenCalled();
      } else {
        expect(notificationService.save).not.toHaveBeenCalled();
      }
    };

    it('should show default behaviour', fakeAsync(() => {
      httpError(undefined, { status: 500 });
      expectSaveToHaveBeenCalled(true);
      flush();
    }));

    it('should prevent the default behaviour with preventDefault', fakeAsync(() => {
      httpError(undefined, { status: 500 }, (resp) => resp.preventDefault());
      expectSaveToHaveBeenCalled(false);
    }));

    it('should be able to use preventDefault with 400 errors', fakeAsync(() => {
      httpError(
        { task: { name: 'someName', metadata: { component: 'someComponent' } } },
        { status: 400 },
        (resp) => resp.preventDefault()
      );
      expectSaveToHaveBeenCalled(false);
    }));

    it('should prevent the default behaviour by status code', fakeAsync(() => {
      httpError(undefined, { status: 500 }, (resp) => resp.ignoreStatusCode(500));
      expectSaveToHaveBeenCalled(false);
    }));

    it('should use different application icon (default Ceph) in error message', fakeAsync(() => {
      const msg = 'Cannot connect to Alertmanager';
      httpError(undefined, { status: 500 }, (resp) => {
        ((resp.application = 'Prometheus'), (resp.message = msg));
      });
      expectSaveToHaveBeenCalled(true);
      flush();
      expect(notificationService.save).toHaveBeenCalledWith(
        jasmine.objectContaining({
          type: 0,
          title: '500 - Unknown Error',
          message: msg,
          application: 'Prometheus'
        })
      );
    }));
  });
});
