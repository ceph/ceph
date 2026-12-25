import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';

import { configureTestBed, RgwHelper } from '~/testing/unit-test-helper';
import { RgwObjectService } from './rgw-object.service';

describe('RgwObjectService', () => {
  let service: RgwObjectService;
  let httpTesting: HttpTestingController;

  configureTestBed({
    providers: [RgwObjectService],
    imports: [HttpClientTestingModule]
  });

  beforeEach(() => {
    service = TestBed.inject(RgwObjectService);
    httpTesting = TestBed.inject(HttpTestingController);
    RgwHelper.selectDaemon();
  });

  afterEach(() => {
    httpTesting.verify();
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should list objects of a bucket without params', () => {
    service.list('my-bucket').subscribe((response) => {
      expect(response.objects.length).toBe(1);
      expect(response.objects[0].key).toBe('test.txt');
    });
    const req = httpTesting.expectOne(
      `api/rgw/bucket/my-bucket/object?${RgwHelper.DAEMON_QUERY_PARAM}`
    );
    expect(req.request.method).toBe('GET');
    req.flush({
      objects: [
        {
          key: 'test.txt',
          size: 1024,
          last_modified: '2026-07-13T17:24:29+00:00',
          etag: '"d41d8cd98f00b204e9800998ecf8427e"',
          storage_class: 'STANDARD'
        }
      ],
      common_prefixes: [],
      is_truncated: false,
      key_count: 1,
      prefix: '',
      next_continuation_token: ''
    });
  });

  it('should list objects with params', () => {
    service
      .list('my-bucket', {
        prefix: 'photos/',
        delimiter: '/',
        max_keys: 50,
        continuation_token: 'token123'
      })
      .subscribe();
    const req = httpTesting.expectOne(
      `api/rgw/bucket/my-bucket/object?${RgwHelper.DAEMON_QUERY_PARAM}&prefix=photos/&delimiter=/&max_keys=50&continuation_token=token123`
    );
    expect(req.request.method).toBe('GET');
    req.flush({
      objects: [],
      common_prefixes: ['photos/sub/'],
      is_truncated: false,
      key_count: 1,
      prefix: 'photos/',
      next_continuation_token: ''
    });
  });

  it('should call getObjects helper method', () => {
    service.getObjects('my-bucket', 'prefix/', '/', 10, 'token').subscribe();
    const req = httpTesting.expectOne(
      `api/rgw/bucket/my-bucket/object?${RgwHelper.DAEMON_QUERY_PARAM}&prefix=prefix/&delimiter=/&max_keys=10&continuation_token=token`
    );
    expect(req.request.method).toBe('GET');
  });

  it('should encode tenanted bucket names properly', () => {
    service.list('tenant1/my-bucket').subscribe();
    const req = httpTesting.expectOne(
      `api/rgw/bucket/tenant1%2Fmy-bucket/object?${RgwHelper.DAEMON_QUERY_PARAM}`
    );
    expect(req.request.method).toBe('GET');
  });
});
