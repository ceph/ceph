import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';

import { configureTestBed } from '~/testing/unit-test-helper';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { CentralizedLogComponent } from './centralized-log.component';

describe('CentralizedLogComponent', () => {
  let component: CentralizedLogComponent;
  let fixture: ComponentFixture<CentralizedLogComponent>;
  let httpTesting: HttpTestingController;

  configureTestBed({
    imports: [HttpClientTestingModule, CentralizedLogComponent]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(CentralizedLogComponent);
    component = fixture.componentInstance;
    httpTesting = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpTesting.verify();
  });

  const flushInitialQuery = (queryRangeResponse: any = { resultType: 'streams', result: [] }) => {
    // autoReload=0 makes cd-table call reloadData() on init, which emits
    // fetchData with a context (same path as toolbar refresh).
    fixture.detectChanges();

    const queryReq = httpTesting.expectOne((r) => r.url === 'api/loki/query_range');
    expect(queryReq.request.method).toBe('GET');
    expect(queryReq.request.params.get('query')).toBe('{component="mgr"}');
    queryReq.flush(queryRangeResponse);
  };

  const expectQueryRange = (
    expectedQuery: string,
    response: any = { resultType: 'streams', result: [] }
  ) => {
    const queryReq = httpTesting.expectOne((r) => r.url === 'api/loki/query_range');
    expect(queryReq.request.method).toBe('GET');
    expect(queryReq.request.params.get('query')).toBe(expectedQuery);
    queryReq.flush(response);
  };

  it('should create', () => {
    flushInitialQuery();
    expect(component).toBeTruthy();
  });

  it('should configure columns in order: timestamp, log message, level, host, component, service instance', () => {
    flushInitialQuery();
    expect(component.columns.map((c) => c.prop)).toEqual([
      'timestamp',
      'message',
      'level',
      'host',
      'component',
      'serviceInstance'
    ]);
  });

  it('should use component=mgr as the default query_range selector', () => {
    expect(component.defaultValues).toEqual({ component: 'mgr' });
    expect(component.buildLogQLQuery()).toBe('{component="mgr"}');
    expect(component.buildLogQLQuery({})).toBe('{component="mgr"}');
    expect(component.buildLogQLQuery({ component: 'mon' })).toBe('{component="mon"}');
  });

  it('should escape LogQL label values that contain quotes or backslashes', () => {
    expect(component.buildLogQLQuery({ component: 'mgr"x' })).toBe('{component="mgr\\"x"}');
    expect(component.buildLogQLQuery({ component: 'a\\b' })).toBe('{component="a\\\\b"}');
  });

  it('should not fan out label/value discovery on init', () => {
    flushInitialQuery();
    httpTesting.expectNone((r) => r.url === 'api/loki/labels');
    httpTesting.expectNone((r) => /api\/loki\/label\/.+\/values/.test(r.url));
  });

  it('should map query_range stream labels onto rows without mutating the response', () => {
    const originalMessage = '2026-03-01 [INF] osd.0 is up';
    const response = {
      resultType: 'streams',
      result: [
        {
          stream: {
            component: 'osd',
            host: 'node-1',
            level: 'info',
            filename: '/var/log/ceph/ceph-osd.0.log',
            job: 'Cluster Logs'
          },
          values: [
            ['1609459200000000000', originalMessage],
            ['1609459260000000000', 'plain log line']
          ]
        }
      ]
    };

    flushInitialQuery(response);

    expect(component.data.length).toBe(2);
    expect(component.data[0]).toEqual({
      id: 'osd|node-1|/var/log/ceph/ceph-osd.0.log|osd.0|1609459200000000000|0',
      timestamp: 1609459200,
      message: originalMessage,
      level: 'info',
      host: 'node-1',
      component: 'osd',
      serviceInstance: 'osd.0'
    });
    expect(component.data[1]).toEqual({
      id: 'osd|node-1|/var/log/ceph/ceph-osd.0.log|osd.0|1609459260000000000|1',
      timestamp: 1609459260,
      message: 'plain log line',
      level: 'info',
      host: 'node-1',
      component: 'osd',
      serviceInstance: 'osd.0'
    });
    // Original Loki response must remain untouched.
    expect(response.result[0].values[0][1]).toBe(originalMessage);
    expect(component.data[0].message).toBe(originalMessage);
  });

  it('should assign unique ids when equal timestamps come from different streams', () => {
    const response = {
      resultType: 'streams',
      result: [
        {
          stream: {
            component: 'osd',
            host: 'node-1',
            filename: '/var/log/ceph/ceph-osd.0.log'
          },
          values: [['1609459200000000000', 'osd line']]
        },
        {
          stream: {
            component: 'mon',
            host: 'node-2',
            filename: '/var/log/ceph/ceph-mon.a.log'
          },
          values: [['1609459200000000000', 'mon line']]
        }
      ]
    };

    flushInitialQuery(response);

    expect(component.data.map((row) => row.id)).toEqual([
      'osd|node-1|/var/log/ceph/ceph-osd.0.log|osd.0|1609459200000000000|0',
      'mon|node-2|/var/log/ceph/ceph-mon.a.log|mon.a|1609459200000000000|0'
    ]);
    expect(component.data[0].id).not.toBe(component.data[1].id);
  });

  it('should extract level from the log message when stream.level is absent', () => {
    const response = {
      resultType: 'streams',
      result: [
        {
          stream: {
            component: 'osd',
            host: 'node-2'
          },
          values: [['1609459320000000000', 'disk failure [ERR] on device']]
        }
      ]
    };

    flushInitialQuery(response);

    expect(component.data[0].level).toBe('error');
    expect(component.data[0].host).toBe('node-2');
    expect(component.data[0].component).toBe('osd');
    expect(component.data[0].serviceInstance).toBe('-');
  });

  it('should guard missing filename when resolving service instance', () => {
    const response = {
      resultType: 'streams',
      result: [
        {
          stream: {
            component: 'osd',
            host: 'node-1',
            level: 'warning'
          },
          values: [['1609459380000000000', 'slow op']]
        }
      ]
    };

    flushInitialQuery(response);

    expect(component.data[0].serviceInstance).toBe('-');
    expect(component.data[0].level).toBe('warning');
  });

  it('should extract service instance from filename paths', () => {
    expect(component.extractServiceInstanceFromFilename('/var/log/ceph/ceph-osd.12.log')).toBe(
      'osd.12'
    );
    expect(
      component.extractServiceInstanceFromFilename('/var/log/ceph/ceph-client.rgw.foo.bar.log')
    ).toBe('rgw.foo.bar');
    expect(component.extractServiceInstanceFromFilename('/var/log/ceph/ceph.log')).toBe('cluster');
    // Generic: newly introduced daemon types must work without hardcoded keywords.
    expect(component.extractServiceInstanceFromFilename('/var/log/ceph/ceph-nvmeof.gw0.log')).toBe(
      'nvmeof.gw0'
    );
    expect(
      component.extractServiceInstanceFromFilename('/var/log/ceph/ceph-client.smb.cluster1.log')
    ).toBe('smb.cluster1');
    expect(component.extractServiceInstanceFromFilename('')).toBe('-');
    expect(component.extractServiceInstanceFromFilename(undefined)).toBe('-');
    expect(component.extractServiceInstanceFromFilename('/tmp/unrelated.txt')).toBe('-');
  });

  it('should refresh logs via toolbar refresh by calling query_range again', () => {
    flushInitialQuery();

    const refreshedMessage = 'refreshed mgr log line';
    const context = new CdTableFetchDataContext(() => undefined);
    component.refresh(context);

    expectQueryRange('{component="mgr"}', {
      resultType: 'streams',
      result: [
        {
          stream: {
            component: 'mgr',
            host: 'node-1',
            level: 'info',
            filename: '/var/log/ceph/ceph-mgr.x.log'
          },
          values: [['1609459400000000000', refreshedMessage]]
        }
      ]
    });

    expect(component.data.length).toBe(1);
    expect(component.data[0].message).toBe(refreshedMessage);
    expect(component.data[0].serviceInstance).toBe('mgr.x');
  });

  it('should surface Loki errors through the table context without clearing rows', () => {
    flushInitialQuery({
      resultType: 'streams',
      result: [
        {
          stream: { component: 'mgr', host: 'node-1', level: 'info' },
          values: [['1609459400000000000', 'kept row']]
        }
      ]
    });
    expect(component.data.length).toBe(1);

    const context = new CdTableFetchDataContext(() => undefined);
    spyOn(context, 'error');
    component.refresh(context);

    const refreshReq = httpTesting.expectOne((r) => r.url === 'api/loki/query_range');
    refreshReq.flush({ message: 'boom' }, { status: 500, statusText: 'Server Error' });

    expect(context.errorConfig.resetData).toBe(false);
    expect(context.error).toHaveBeenCalled();
    expect(component.data.length).toBe(1);
    expect(component.data[0].message).toBe('kept row');
  });

  it('should surface initial Loki failures through the table fetch context', () => {
    const refreshSpy = spyOn(component, 'refresh').and.callThrough();

    fixture.detectChanges();

    // autoReload=0 → cd-table.reloadData() emits fetchData with a real context.
    expect(refreshSpy).toHaveBeenCalled();
    const context = refreshSpy.calls.mostRecent().args[0] as CdTableFetchDataContext;
    expect(context instanceof CdTableFetchDataContext).toBeTruthy();
    const errorSpy = spyOn(context, 'error');

    const req = httpTesting.expectOne((r) => r.url === 'api/loki/query_range');
    req.flush({ message: 'boom' }, { status: 500, statusText: 'Server Error' });

    expect(errorSpy).toHaveBeenCalled();
    expect(component.data.length).toBe(0);
  });
});
