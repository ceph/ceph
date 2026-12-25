import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { fakeAsync, TestBed, tick } from '@angular/core/testing';

import { configureTestBed } from '~/testing/unit-test-helper';
import { CdTableFetchDataContext } from '../models/cd-table-fetch-data-context';
import { OrchestratorService } from './orchestrator.service';
import { DeviceService } from '../services/device.service';
import { HostService } from './host.service';

describe('HostService', () => {
  let service: HostService;
  let httpTesting: HttpTestingController;

  const deviceServiceStub = {
    prepareDevice: (device: any) => device
  };

  const orchestratorServiceStub = {
    getTableActionDisableDesc: jasmine.createSpy('getTableActionDisableDesc').and.returnValue(false)
  };

  configureTestBed({
    providers: [
      HostService,
      { provide: DeviceService, useValue: deviceServiceStub },
      { provide: OrchestratorService, useValue: orchestratorServiceStub }
    ],
    imports: [HttpClientTestingModule]
  });

  beforeEach(() => {
    service = TestBed.inject(HostService);
    httpTesting = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpTesting.verify();
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should call list with include_service_instances=false by default', fakeAsync(() => {
    let result: any[] = [{}, {}];
    const hostContext = new CdTableFetchDataContext(() => undefined);
    service.list(hostContext.toParams(), 'true').subscribe((resp) => (result = resp));
    const req = httpTesting.expectOne(
      'api/host?offset=0&limit=10&search=&sort=%2Bname&facts=true&include_service_instances=false'
    );
    expect(req.request.method).toBe('GET');
    req.flush([{ foo: 1 }, { bar: 2 }]);
    tick();
    expect(result[0].foo).toEqual(1);
    expect(result[1].bar).toEqual(2);
  }));

  it('should call list with include_service_instances=true when requested', fakeAsync(() => {
    const hostContext = new CdTableFetchDataContext(() => undefined);
    service.list(hostContext.toParams(), 'true', true).subscribe();
    const req = httpTesting.expectOne(
      'api/host?offset=0&limit=10&search=&sort=%2Bname&facts=true&include_service_instances=true'
    );
    expect(req.request.method).toBe('GET');
    req.flush([]);
    tick();
  }));

  it('should make a GET request on the devices endpoint when requesting devices', () => {
    const hostname = 'hostname';
    service.getDevices(hostname).subscribe();
    const req = httpTesting.expectOne(`api/host/${hostname}/devices`);
    expect(req.request.method).toBe('GET');
  });

  it('should update host', fakeAsync(() => {
    service.update('mon0', true, ['foo', 'bar'], true, false).subscribe();
    const req = httpTesting.expectOne('api/host/mon0');
    expect(req.request.method).toBe('PUT');
    expect(req.request.body).toEqual({
      force: false,
      labels: ['foo', 'bar'],
      maintenance: true,
      update_labels: true,
      drain: false,
      zap_osd_devices: false
    });
  }));

  it('should test host drain call', fakeAsync(() => {
    service.update('host0', false, null, false, false, true).subscribe();
    const req = httpTesting.expectOne('api/host/host0');
    expect(req.request.method).toBe('PUT');
    expect(req.request.body).toEqual({
      force: false,
      labels: null,
      maintenance: false,
      update_labels: false,
      drain: true,
      zap_osd_devices: false
    });
  }));

  it('should test host drain call with zap OSD devices', fakeAsync(() => {
    service.update('host0', false, [], false, false, true, true).subscribe();
    const req = httpTesting.expectOne('api/host/host0');
    expect(req.request.method).toBe('PUT');
    expect(req.request.body).toEqual({
      force: false,
      labels: [],
      maintenance: false,
      update_labels: false,
      drain: true,
      zap_osd_devices: true
    });
  }));

  it('should call getInventory', () => {
    service.getInventory('host-0').subscribe();
    let req = httpTesting.expectOne('api/host/host-0/inventory');
    expect(req.request.method).toBe('GET');

    service.getInventory('host-0', true).subscribe();
    req = httpTesting.expectOne('api/host/host-0/inventory?refresh=true');
    expect(req.request.method).toBe('GET');
  });

  it('should call inventoryList', () => {
    service.inventoryList().subscribe();
    let req = httpTesting.expectOne('ui-api/host/inventory');
    expect(req.request.method).toBe('GET');

    service.inventoryList(true).subscribe();
    req = httpTesting.expectOne('ui-api/host/inventory?refresh=true');
    expect(req.request.method).toBe('GET');
  });

  describe('memory helpers', () => {
    it('getTotalMemoryBytes converts kb to bytes', () => {
      expect(service.getTotalMemoryBytes({ memory_total_kb: 1024 })).toBe(1048576);
      expect(service.getTotalMemoryBytes({ memory_total_kb: '2048' })).toBe(2097152);
    });

    it('getTotalMemoryBytes returns undefined for missing values', () => {
      expect(service.getTotalMemoryBytes({})).toBeUndefined();
      expect(service.getTotalMemoryBytes({ memory_total_kb: 'n/a' })).toBeUndefined();
      expect(service.getTotalMemoryBytes()).toBeUndefined();
    });

    it('getHostsTotalMemoryBytes sums raw bytes and skips invalid hosts', () => {
      expect(
        service.getHostsTotalMemoryBytes([
          { memory_total_kb: 1024 },
          { memory_total_kb: undefined },
          { memory_total_kb: 2048 }
        ])
      ).toBe(1048576 + 2097152);
    });

    it('getHostsTotalMemoryBytes returns undefined when no host has memory', () => {
      expect(service.getHostsTotalMemoryBytes([])).toBeUndefined();
      expect(service.getHostsTotalMemoryBytes([{ memory_total_kb: 'bad' }])).toBeUndefined();
    });
  });

  it('should return the total number of CPU cores of a host', () => {
    expect(service.getTotalCpuCores({ cpu_count: 2, cpu_cores: 24 })).toBe(48);
    expect(service.getTotalCpuCores({ cpu_count: '1', cpu_cores: '8' })).toBe(8);
    expect(service.getTotalCpuCores({ cpu_cores: 24 })).toBeUndefined();
    expect(service.getTotalCpuCores(undefined)).toBeUndefined();
  });
});
