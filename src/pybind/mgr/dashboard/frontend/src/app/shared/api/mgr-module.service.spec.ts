import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import {
  ComponentFixture,
  discardPeriodicTasks,
  fakeAsync,
  flush,
  TestBed,
  tick
} from '@angular/core/testing';
import { of as observableOf, throwError as observableThrowError } from 'rxjs';

import { configureTestBed } from '~/testing/unit-test-helper';
import { MgrModuleService } from './mgr-module.service';
import { CdTableSelection } from '../models/cd-table-selection';
import { NotificationService } from '~/app/shared/services/notification.service';
import { MgrModuleListComponent } from '~/app/ceph/cluster/mgr-modules/mgr-module-list/mgr-module-list.component';

import { SharedModule } from '../shared.module';
import { GlobalLoaderService } from '../services/global-loader.service';
import { SummaryService } from '../services/summary.service';

describe('MgrModuleService', () => {
  let service: MgrModuleService;
  let httpTesting: HttpTestingController;
  let globalLoaderService: GlobalLoaderService;

  configureTestBed({
    declarations: [MgrModuleListComponent],
    imports: [HttpClientTestingModule, SharedModule],
    providers: [MgrModuleService]
  });

  beforeEach(() => {
    service = TestBed.inject(MgrModuleService);
    httpTesting = TestBed.inject(HttpTestingController);
    globalLoaderService = TestBed.inject(GlobalLoaderService);
  });

  afterEach(() => {
    httpTesting.verify();
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should call list', () => {
    service.list().subscribe();
    const req = httpTesting.expectOne('api/mgr/module');
    expect(req.request.method).toBe('GET');
  });

  it('should call getConfig', () => {
    service.getConfig('foo').subscribe();
    const req = httpTesting.expectOne('api/mgr/module/foo');
    expect(req.request.method).toBe('GET');
  });

  it('should call updateConfig', () => {
    const config = { foo: 'bar' };
    service.updateConfig('xyz', config).subscribe();
    const req = httpTesting.expectOne('api/mgr/module/xyz');
    expect(req.request.method).toBe('PUT');
    expect(req.request.body.config).toEqual(config);
  });

  it('should call enable', () => {
    service.enable('foo').subscribe();
    const req = httpTesting.expectOne('api/mgr/module/foo/enable');
    expect(req.request.method).toBe('POST');
    expect(req.request.body).toBeNull();
  });

  it('should call enable with force for whitelisted modules', () => {
    service.enable('feedback').subscribe();
    const req = httpTesting.expectOne('api/mgr/module/feedback/enable');
    expect(req.request.method).toBe('POST');
    expect(req.request.body).toEqual({ force: true });
  });

  it('should call enable with explicit force', () => {
    service.enable('foo', true).subscribe();
    const req = httpTesting.expectOne('api/mgr/module/foo/enable');
    expect(req.request.method).toBe('POST');
    expect(req.request.body).toEqual({ force: true });
  });

  it('should call disable', () => {
    service.disable('bar').subscribe();
    const req = httpTesting.expectOne('api/mgr/module/bar/disable');
    expect(req.request.method).toBe('POST');
  });

  it('should call getOptions', () => {
    service.getOptions('foo').subscribe();
    const req = httpTesting.expectOne('api/mgr/module/foo/options');
    expect(req.request.method).toBe('GET');
  });

  describe('should update module state', () => {
    let component: MgrModuleListComponent;
    let notificationService: NotificationService;
    let fixture: ComponentFixture<MgrModuleListComponent>;

    beforeEach(() => {
      fixture = TestBed.createComponent(MgrModuleListComponent);
      component = fixture.componentInstance;
      notificationService = TestBed.inject(NotificationService);

      component.selection = new CdTableSelection();
      spyOn(notificationService, 'suspendToasties');
      spyOn(globalLoaderService, 'start');
      spyOn(globalLoaderService, 'stop');
      const summaryService = TestBed.inject(SummaryService);
      spyOn(summaryService, 'startPolling');
    });

    it('should enable module', fakeAsync(() => {
      spyOn(service, 'enable').and.returnValue(observableThrowError('y'));
      spyOn(service, 'list').and.returnValues(observableThrowError('z'), observableOf([]));
      component.selection.add({
        name: 'foo',
        enabled: false,
        always_on: false
      });
      const selected = component.selection.first();
      service.updateModuleState(selected.name, selected.enabled);
      tick(service.REFRESH_INTERVAL);
      tick(service.REFRESH_INTERVAL);
      tick(service.REFRESH_INTERVAL);
      expect(service.enable).toHaveBeenCalledWith('foo', false);
      expect(service.list).toHaveBeenCalledTimes(2);
      expect(notificationService.suspendToasties).toHaveBeenCalledTimes(2);
      expect(globalLoaderService.start).toHaveBeenCalled();
      expect(globalLoaderService.stop).toHaveBeenCalled();
    }));

    it('should disable module', fakeAsync(() => {
      spyOn(service, 'disable').and.returnValue(observableThrowError('x'));
      spyOn(service, 'list').and.returnValue(observableOf([]));
      component.selection.add({
        name: 'bar',
        enabled: true,
        always_on: false
      });
      const selected = component.selection.first();
      service.updateModuleState(selected.name, selected.enabled);
      tick(service.REFRESH_INTERVAL);
      expect(service.disable).toHaveBeenCalledWith('bar');
      expect(service.list).toHaveBeenCalledTimes(1);
      expect(notificationService.suspendToasties).toHaveBeenCalledTimes(2);
      expect(globalLoaderService.start).toHaveBeenCalled();
      expect(globalLoaderService.stop).toHaveBeenCalled();
    }));

    it('should enable multiple modules sequentially', fakeAsync(() => {
      const summaryService = TestBed.inject(SummaryService);
      spyOn(service, 'enable').and.returnValues(
        observableThrowError('mirroring reconnect'),
        observableOf(null)
      );
      spyOn(service, 'list').and.returnValue(observableOf([]));
      spyOn(notificationService, 'show');
      spyOn(service.updateCompleted$, 'next');

      service.updateModuleState(
        ['mirroring', 'snap_schedule'],
        false,
        null,
        '',
        'Enabled mirroring modules'
      );
      tick(service.REFRESH_INTERVAL);
      flush();

      expect(service.enable).toHaveBeenCalledWith('mirroring', false);
      expect(service.enable).toHaveBeenCalledWith('snap_schedule', false);
      expect(service.list).toHaveBeenCalledTimes(2);
      expect(notificationService.show).toHaveBeenCalledWith(
        jasmine.any(Number),
        jasmine.any(String)
      );
      expect(service.updateCompleted$.next).toHaveBeenCalled();
      expect(summaryService.startPolling).toHaveBeenCalled();
      discardPeriodicTasks();
    }));

    it('should settle with list() after a successful enable before completing', fakeAsync(() => {
      const summaryService = TestBed.inject(SummaryService);
      spyOn(service, 'enable').and.returnValue(observableOf(null));
      spyOn(service, 'list').and.returnValue(observableOf([]));
      spyOn(notificationService, 'show');
      spyOn(service.updateCompleted$, 'next');

      service.updateModuleState('mirroring', false, null, '', 'Enabled mirroring module');
      flush();

      expect(service.enable).toHaveBeenCalledWith('mirroring', false);
      expect(service.list).toHaveBeenCalledTimes(1);
      expect(blockUIService.start).not.toHaveBeenCalled();
      expect(notificationService.show).toHaveBeenCalledWith(
        jasmine.any(Number),
        jasmine.any(String)
      );
      expect(service.updateCompleted$.next).toHaveBeenCalled();
      expect(summaryService.startPolling).toHaveBeenCalled();
    }));

    it('should not disable module without selecting one', () => {
      expect(component.getTableActionDisabledDesc()).toBeTruthy();
    });

    it('should not disable dashboard module', () => {
      component.selection.selected = [
        {
          name: 'dashboard'
        }
      ];
      expect(component.getTableActionDisabledDesc()).toBeTruthy();
    });

    it('should not disable an always-on module', () => {
      component.selection.selected = [
        {
          name: 'bar',
          always_on: true
        }
      ];
      expect(component.getTableActionDisabledDesc()).toBe('This Manager module is always on.');
    });
  });
});
