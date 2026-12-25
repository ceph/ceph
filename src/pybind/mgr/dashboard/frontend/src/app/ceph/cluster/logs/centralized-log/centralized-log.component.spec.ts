import { Component } from '@angular/core';
import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';

import { configureTestBed } from '~/testing/unit-test-helper';
import { CentralizedLogFiltersComponent } from '../centralized-log-filters/centralized-log-filters.component';
import { CENTRALIZED_LOG_LEVEL_ALL } from '../centralized-log.model';
import { CentralizedLogComponent } from './centralized-log.component';

@Component({
  selector: 'cd-centralized-log-filters',
  standalone: true,
  template: ''
})
class CentralizedLogFiltersStubComponent {}

describe('CentralizedLogComponent', () => {
  let component: CentralizedLogComponent;
  let fixture: ComponentFixture<CentralizedLogComponent>;
  let httpTesting: HttpTestingController;

  configureTestBed({
    imports: [HttpClientTestingModule, CentralizedLogComponent]
  });

  beforeEach(() => {
    // Avoid Carbon ComboBox destroy crashes in unit tests that never open the UI.
    TestBed.overrideComponent(CentralizedLogComponent, {
      remove: { imports: [CentralizedLogFiltersComponent] },
      add: { imports: [CentralizedLogFiltersStubComponent] }
    });
    fixture = TestBed.createComponent(CentralizedLogComponent);
    component = fixture.componentInstance;
    httpTesting = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpTesting.verify();
  });

  const flushInitialRequests = (
    labels: string[] = ['component', 'host', 'filename', 'level'],
    labelValues: Record<string, string[]> = {
      component: ['osd', 'mon', 'mgr'],
      host: ['node-1'],
      filename: [
        '/var/log/ceph/ceph-osd.0.log',
        '/var/log/ceph/ceph-osd.1.log',
        '/var/log/ceph/ceph-mgr.x.log',
        '/var/log/ceph/ceph-mon.a.log',
        '/var/log/ceph/ceph-client.rgw.zone.log'
      ],
      level: ['debug', 'info', 'warning', 'error']
    },
    queryRangeResponse: any = { resultType: 'streams', result: [] }
  ) => {
    fixture.detectChanges();

    const labelsReq = httpTesting.expectOne((r) => r.url === 'api/loki/labels');
    expect(labelsReq.request.method).toBe('GET');
    labelsReq.flush(labels);

    labels.forEach((label) => {
      const valuesReq = httpTesting.expectOne((r) => r.url === `api/loki/label/${label}/values`);
      expect(valuesReq.request.method).toBe('GET');
      valuesReq.flush(labelValues[label] || []);
    });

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
    flushInitialRequests();
    expect(component).toBeTruthy();
  });

  it('should configure columns in order: timestamp, log message, level, host, component, service instance', () => {
    flushInitialRequests();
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

    component.selectedComponent = 'mon';
    expect(component.buildLogQLQuery()).toBe('{component="mon"}');
  });

  it('should populate filter dropdowns from dynamically fetched labels', () => {
    flushInitialRequests();

    expect(component.componentItems.map((i) => i.content)).toEqual(['mgr', 'mon', 'osd']);
    expect(component.componentItems.find((i) => i.content === 'mgr')?.selected).toBe(true);
    expect(component.componentItems.filter((i) => i.selected).length).toBe(1);
    expect(component.serviceInstanceItems.map((i) => i.content)).toEqual(['mgr.x']);
    expect(component.serviceInstanceItems.every((i) => !i.selected)).toBe(true);
    expect(component.levelItems.map((i) => i.content)).toEqual([
      'All',
      'DEBUG',
      'ERR',
      'INFO',
      'WARN'
    ]);
    expect(component.levelItems[0].value).toBe(CENTRALIZED_LOG_LEVEL_ALL);
    expect(component.levelItems[0].selected).toBe(true);
  });

  it('should refetch logs when component filter changes and show eligible service instances', () => {
    flushInitialRequests();

    component.onServiceInstanceSelected({ content: 'mgr.x', selected: true });
    expectQueryRange('{component="mgr", filename="/var/log/ceph/ceph-mgr.x.log"}');
    const previousKey = component.serviceInstanceComboKey;

    component.onComponentSelected({ content: 'osd', selected: true });
    expect(component.selectedComponent).toBe('osd');
    expect(component.selectedServiceInstance).toBeNull();
    expect(component.serviceInstanceComboKey).toBe(previousKey + 1);
    expect(component.serviceInstanceItems.map((i) => i.content)).toEqual(['osd.0', 'osd.1']);
    expect(component.serviceInstanceItems.every((i) => !i.selected)).toBe(true);
    expectQueryRange('{component="osd"}');
  });

  it('should refetch logs when service instance filter changes', () => {
    flushInitialRequests();

    component.onComponentSelected({ content: 'osd', selected: true });
    expectQueryRange('{component="osd"}');

    component.onServiceInstanceSelected({ content: 'osd.0', selected: true });
    expect(component.selectedServiceInstance).toBe('osd.0');
    expectQueryRange('{component="osd", filename="/var/log/ceph/ceph-osd.0.log"}');
  });

  it('should filter rows client-side when level filter changes', () => {
    const response = {
      resultType: 'streams',
      result: [
        {
          stream: {
            component: 'mgr',
            host: 'node-1',
            level: 'info',
            filename: '/var/log/ceph/ceph-mgr.x.log'
          },
          values: [['1609459200000000000', 'info line']]
        },
        {
          stream: {
            component: 'mgr',
            host: 'node-1',
            level: 'ERR',
            filename: '/var/log/ceph/ceph-mgr.x.log'
          },
          values: [['1609459260000000000', 'error line']]
        },
        {
          stream: {
            component: 'mgr',
            host: 'node-1',
            level: 'warning',
            filename: '/var/log/ceph/ceph-mgr.x.log'
          },
          values: [['1609459320000000000', 'warn line']]
        }
      ]
    };
    flushInitialRequests(
      ['component', 'host', 'filename', 'level'],
      {
        component: ['osd', 'mon', 'mgr'],
        host: ['node-1'],
        filename: ['/var/log/ceph/ceph-mgr.x.log'],
        level: ['DBG', 'INFO', 'WARN', 'ERR']
      },
      response
    );

    expect(component.data.length).toBe(3);
    expect(component.levelItems.map((i) => i.content)).toEqual([
      'All',
      'DEBUG',
      'ERR',
      'INFO',
      'WARN'
    ]);

    component.onLevelSelected({ content: 'ERR', selected: true });
    expect(component.selectedLevel).toBe('error');
    expect(component.levelItems.find((i) => i.content === 'ERR')?.selected).toBe(true);
    expect(component.levelItems.find((i) => i.content === 'All')?.selected).toBe(false);
    httpTesting.expectNone((r) => r.url === 'api/loki/query_range');
    expect(component.data.length).toBe(1);
    expect(component.data[0].message).toBe('error line');
    expect(component.data[0].level).toBe('error');

    component.onLevelSelected({ content: 'WARN', selected: true });
    expect(component.selectedLevel).toBe('warning');
    expect(component.data.length).toBe(1);
    expect(component.data[0].message).toBe('warn line');

    // "All" restores every fetched row.
    component.onLevelSelected({ content: 'All', value: CENTRALIZED_LOG_LEVEL_ALL, selected: true });
    expect(component.selectedLevel).toBeNull();
    expect(component.levelItems.find((i) => i.content === 'All')?.selected).toBe(true);
    expect(component.data.length).toBe(3);
  });

  it('should keep a single component selection and load its logs', () => {
    flushInitialRequests();

    component.onComponentSelected({ content: 'osd', selected: true });
    expectQueryRange('{component="osd"}');
    expect(component.selectedComponent).toBe('osd');
    expect(component.componentItems.filter((i) => i.selected).length).toBe(1);
    expect(component.serviceInstanceItems.map((i) => i.content)).toEqual(['osd.0', 'osd.1']);

    component.onComponentSelected({ content: 'mon', selected: true });
    expectQueryRange('{component="mon"}');
    expect(component.selectedComponent).toBe('mon');
    expect(component.serviceInstanceItems.map((i) => i.content)).toEqual(['mon.a']);
  });

  it('should restore defaults when combo-box clear handlers run', () => {
    flushInitialRequests();

    component.onComponentSelected({ content: 'osd', selected: true });
    expectQueryRange('{component="osd"}');
    component.onServiceInstanceSelected({ content: 'osd.0', selected: true });
    expectQueryRange('{component="osd", filename="/var/log/ceph/ceph-osd.0.log"}');
    component.onLevelSelected({ content: 'ERR', selected: true });
    expect(component.selectedLevel).toBe('error');

    component.onServiceInstanceCleared();
    expect(component.selectedServiceInstance).toBeNull();
    expectQueryRange('{component="osd"}');

    component.onLevelCleared();
    expect(component.selectedLevel).toBeNull();
    expect(component.levelItems.find((i) => i.content === 'All')?.selected).toBe(true);

    component.onComponentCleared();
    expect(component.selectedComponent).toBe('mgr');
    expect(component.selectedServiceInstance).toBeNull();
    expectQueryRange('{component="mgr"}');
  });

  it('should clear service instance when component changes', () => {
    const response = {
      resultType: 'streams',
      result: [
        {
          stream: {
            component: 'mgr',
            host: 'node-1',
            level: 'info',
            filename: '/var/log/ceph/ceph-mgr.x.log'
          },
          values: [['1609459200000000000', 'info line']]
        }
      ]
    };
    flushInitialRequests(
      ['component', 'host', 'filename', 'level'],
      {
        component: ['osd', 'mon', 'mgr'],
        host: ['node-1'],
        filename: [
          '/var/log/ceph/ceph-mgr.x.log',
          '/var/log/ceph/ceph-osd.0.log',
          '/var/log/ceph/ceph-mon.a.log'
        ],
        level: ['debug', 'info', 'warning', 'error']
      },
      response
    );

    component.onServiceInstanceSelected({ content: 'mgr.x', selected: true });
    expectQueryRange('{component="mgr", filename="/var/log/ceph/ceph-mgr.x.log"}', response);

    component.onComponentSelected({ content: 'osd', selected: true });
    expect(component.selectedServiceInstance).toBeNull();
    expect(component.serviceInstanceItems.map((i) => i.content)).toEqual(['osd.0']);
    expectQueryRange('{component="osd"}', response);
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

    flushInitialRequests(
      ['component', 'host', 'filename', 'level'],
      {
        component: ['osd'],
        host: ['node-1'],
        filename: ['/var/log/ceph/ceph-osd.0.log'],
        level: ['info']
      },
      response
    );

    expect(component.data.length).toBe(2);
    expect(component.data[0].message).toBe(originalMessage);
    expect(component.data[0].component).toBe('osd');
    expect(component.data[0].serviceInstance).toBe('osd.0');
    expect(response.result[0].stream.job).toBe('Cluster Logs');
  });

  it('should leave serviceInstance as "-" when filename label is absent', () => {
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

    flushInitialRequests(['component'], { component: ['osd'] }, response);

    expect(component.data[0].serviceInstance).toBe('-');
    expect(component.data[0].level).toBe('warning');
  });

  it('should extract service instance names from filenames eligible for a component', () => {
    flushInitialRequests();

    expect(component.getServiceInstancesForComponent('osd')).toEqual(['osd.0', 'osd.1']);
    expect(component.getServiceInstancesForComponent('mon')).toEqual(['mon.a']);
    expect(component.getServiceInstancesForComponent('rgw')).toEqual(['rgw.zone']);
    expect(component.getServiceInstancesForComponent()).toEqual(['mgr.x']);
  });

  it('should extract service instance from filename paths', () => {
    expect(component.extractServiceInstanceFromFilename('/var/log/ceph/ceph-osd.12.log')).toBe(
      'osd.12'
    );
    expect(
      component.extractServiceInstanceFromFilename('/var/log/ceph/ceph-client.rgw.foo.bar.log')
    ).toBe('rgw.foo.bar');
    expect(component.extractServiceInstanceFromFilename('/var/log/ceph/ceph.log')).toBe('cluster');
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
    flushInitialRequests();

    const refreshedMessage = 'refreshed mgr log line';
    component.refresh();

    const labelsReq = httpTesting.expectOne((r) => r.url === 'api/loki/labels');
    labelsReq.flush(['component', 'filename', 'level']);
    ['component', 'filename', 'level'].forEach((label) => {
      httpTesting
        .expectOne((r) => r.url === `api/loki/label/${label}/values`)
        .flush(
          label === 'component'
            ? ['mgr']
            : label === 'filename'
              ? ['/var/log/ceph/ceph-mgr.x.log']
              : ['info']
        );
    });

    const refreshReq = httpTesting.expectOne((r) => r.url === 'api/loki/query_range');
    expect(refreshReq.request.method).toBe('GET');
    expect(refreshReq.request.params.get('query')).toBe('{component="mgr"}');
    refreshReq.flush({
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
});
