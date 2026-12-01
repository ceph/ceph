import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';

import { configureTestBed } from '~/testing/unit-test-helper';
import { LogsService } from './logs.service';

describe('LogsService', () => {
  let service: LogsService;
  let httpTesting: HttpTestingController;

  configureTestBed({
    providers: [LogsService],
    imports: [HttpClientTestingModule]
  });

  beforeEach(() => {
    service = TestBed.inject(LogsService);
    httpTesting = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpTesting.verify();
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should call getLogs', () => {
    service.getLogs().subscribe();
    const req = httpTesting.expectOne('api/logs/all');
    expect(req.request.method).toBe('GET');
  });

  it('should call getLokiQuery', () => {
    service.getLokiQuery({ params: 'sum(rate({job="varlogs"}[10m]))', limit: 100 }).subscribe();
    const req = httpTesting.expectOne(
      (r) => r.url === 'api/loki/query' && r.method === 'GET'
    );
    expect(req.request.params.get('params')).toBe('sum(rate({job="varlogs"}[10m]))');
    expect(req.request.params.get('limit')).toBe('100');
  });

  it('should call getLokiQueryRange', () => {
    service
      .getLokiQueryRange({
        query: '{job="varlogs"}',
        start: '1609459200000000000',
        end: '1609462800000000000',
        direction: 'backward'
      })
      .subscribe();
    const req = httpTesting.expectOne(
      (r) => r.url === 'api/loki/query_range' && r.method === 'GET'
    );
    expect(req.request.params.get('query')).toBe('{job="varlogs"}');
    expect(req.request.params.get('start')).toBe('1609459200000000000');
    expect(req.request.params.get('end')).toBe('1609462800000000000');
    expect(req.request.params.get('direction')).toBe('backward');
  });

  it('should call getLokiLabels', () => {
    service.getLokiLabels({ since: '6h' }).subscribe();
    const req = httpTesting.expectOne(
      (r) => r.url === 'api/loki/labels' && r.method === 'GET'
    );
    expect(req.request.params.get('since')).toBe('6h');
  });

  it('should call getLokiLabelValues', () => {
    service
      .getLokiLabelValues('job', { params: '{job="Cluster Logs"}', since: '24h' })
      .subscribe();
    const req = httpTesting.expectOne(
      (r) => r.url === 'api/loki/label/job/values' && r.method === 'GET'
    );
    expect(req.request.params.get('params')).toBe('{job="Cluster Logs"}');
    expect(req.request.params.get('since')).toBe('24h');
  });

  it('should omit undefined Loki query params', () => {
    service
      .getLokiQueryRange({
        query: '{job="varlogs"}',
        since: '1h',
        start: undefined,
        end: undefined
      })
      .subscribe();
    const req = httpTesting.expectOne(
      (r) => r.url === 'api/loki/query_range' && r.method === 'GET'
    );
    expect(req.request.params.get('query')).toBe('{job="varlogs"}');
    expect(req.request.params.get('since')).toBe('1h');
    expect(req.request.params.has('start')).toBeFalse();
    expect(req.request.params.has('end')).toBeFalse();
  });
});
