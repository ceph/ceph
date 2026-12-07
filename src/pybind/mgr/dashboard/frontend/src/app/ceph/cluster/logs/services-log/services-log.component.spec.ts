import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';

import { configureTestBed } from '~/testing/unit-test-helper';
import { ServicesLogComponent } from './services-log.component';

describe('ServicesLogComponent', () => {
  let component: ServicesLogComponent;
  let fixture: ComponentFixture<ServicesLogComponent>;
  let httpTesting: HttpTestingController;

  configureTestBed({
    imports: [HttpClientTestingModule, ServicesLogComponent]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(ServicesLogComponent);
    component = fixture.componentInstance;
    httpTesting = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpTesting.verify();
  });

  const flushInitialRequests = (
    labels: string[] = ['component', 'host', 'filename'],
    labelValues: Record<string, string[]> = {
      component: ['osd', 'mon', 'mgr'],
      host: ['node-1'],
      filename: [
        '/var/log/ceph/ceph-osd.0.log',
        '/var/log/ceph/ceph-osd.1.log',
        '/var/log/ceph/ceph-mgr.x.log',
        '/var/log/ceph/ceph-mon.a.log',
        '/var/log/ceph/ceph-client.rgw.zone.log'
      ]
    },
    queryRangeResponse: any = { resultType: 'streams', result: [] }
  ) => {
    fixture.detectChanges();

    const labelsReq = httpTesting.expectOne((r) => r.url === 'api/loki/labels');
    expect(labelsReq.request.method).toBe('GET');
    labelsReq.flush(labels);

    labels.forEach((label) => {
      const valuesReq = httpTesting.expectOne(
        (r) => r.url === `api/loki/label/${label}/values`
      );
      expect(valuesReq.request.method).toBe('GET');
      valuesReq.flush(labelValues[label] || []);
    });

    const queryReq = httpTesting.expectOne((r) => r.url === 'api/loki/query_range');
    expect(queryReq.request.method).toBe('GET');
    expect(queryReq.request.params.get('query')).toBe('{component="mgr"}');
    queryReq.flush(queryRangeResponse);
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
    expect(component.buildLogQLQuery({})).toBe('{component="mgr"}');
    expect(component.buildLogQLQuery({ component: 'mon' })).toBe('{component="mon"}');
  });

  it('should fetch labels and values dynamically for future filters', () => {
    flushInitialRequests(['component', 'job'], {
      component: ['osd', 'mgr'],
      job: ['Cluster Logs']
    });

    expect(component.labelValues).toEqual({
      component: ['osd', 'mgr'],
      job: ['Cluster Logs']
    });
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

    flushInitialRequests(['component', 'filename'], { component: ['osd'], filename: [] }, response);

    expect(component.data.length).toBe(2);
    expect(component.data[0]).toEqual({
      timestamp: 1609459200,
      message: originalMessage,
      level: 'info',
      host: 'node-1',
      component: 'osd',
      serviceInstance: 'osd.0'
    });
    // Stream labels are attached to every row in the stream.
    expect(component.data[1]).toEqual({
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

  it('should not derive level/host/component from the log message body', () => {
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

    flushInitialRequests(['component'], { component: ['osd'] }, response);

    expect(component.data[0]).toEqual({
      timestamp: 1609459320,
      message: 'disk failure [ERR] on device',
      level: '-',
      host: 'node-2',
      component: 'osd',
      serviceInstance: '-'
    });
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
    expect(
      component.extractServiceInstanceFromFilename('/var/log/ceph/ceph-osd.12.log')
    ).toBe('osd.12');
    expect(
      component.extractServiceInstanceFromFilename('/var/log/ceph/ceph-client.rgw.foo.bar.log')
    ).toBe('rgw.foo.bar');
    expect(component.extractServiceInstanceFromFilename('/var/log/ceph/ceph.log')).toBe(
      'cluster'
    );
    // Generic: newly introduced daemon types must work without hardcoded keywords.
    expect(
      component.extractServiceInstanceFromFilename('/var/log/ceph/ceph-nvmeof.gw0.log')
    ).toBe('nvmeof.gw0');
    expect(
      component.extractServiceInstanceFromFilename(
        '/var/log/ceph/ceph-client.smb.cluster1.log'
      )
    ).toBe('smb.cluster1');
    expect(component.extractServiceInstanceFromFilename('')).toBe('-');
    expect(component.extractServiceInstanceFromFilename(undefined)).toBe('-');
    expect(component.extractServiceInstanceFromFilename('/tmp/unrelated.txt')).toBe('-');
  });
  it('should refresh logs via toolbar refresh by calling query_range again', () => {
    flushInitialRequests();

    const refreshedMessage = 'refreshed mgr log line';
    component.refresh();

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
