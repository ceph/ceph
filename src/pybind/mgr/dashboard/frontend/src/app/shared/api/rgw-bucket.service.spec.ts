import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';

import { configureTestBed, RgwHelper } from '~/testing/unit-test-helper';
import { RgwBucketService } from './rgw-bucket.service';
import { RgwTopicService } from './rgw-topic.service';

describe('RgwBucketService', () => {
  let service: RgwBucketService;
  let httpTesting: HttpTestingController;

  configureTestBed({
    providers: [RgwBucketService],
    imports: [HttpClientTestingModule]
  });

  beforeEach(() => {
    service = TestBed.inject(RgwBucketService);
    httpTesting = TestBed.inject(HttpTestingController);
    RgwHelper.selectDaemon();
  });

  afterEach(() => {
    httpTesting.verify();
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should call list', () => {
    service.list().subscribe();
    const req = httpTesting.expectOne(`api/rgw/bucket?${RgwHelper.DAEMON_QUERY_PARAM}&stats=false`);
    expect(req.request.method).toBe('GET');
  });

  it('should call list with stats and user id', () => {
    service.list(true, 'test-name').subscribe();
    const req = httpTesting.expectOne(
      `api/rgw/bucket?${RgwHelper.DAEMON_QUERY_PARAM}&stats=true&uid=test-name`
    );
    expect(req.request.method).toBe('GET');
  });

  it('should call get', () => {
    service.get('foo').subscribe();
    const req = httpTesting.expectOne(`api/rgw/bucket/foo?${RgwHelper.DAEMON_QUERY_PARAM}`);
    expect(req.request.method).toBe('GET');
  });

  it('should call create', () => {
    service
      .create(
        'foo',
        'bar',
        'default',
        null,
        false,
        'COMPLIANCE',
        '5',
        true,
        'aws:kms',
        'qwerty1',
        null,
        null,
        'private',
        'true'
      )
      .subscribe();
    const req = httpTesting.expectOne(
      `api/rgw/bucket?bucket=foo&uid=bar&zonegroup=default&lock_enabled=false&lock_mode=COMPLIANCE&lock_retention_period_days=5&encryption_state=true&encryption_type=aws%253Akms&key_id=qwerty1&tags=null&bucket_policy=null&canned_acl=private&replication=true&${RgwHelper.DAEMON_QUERY_PARAM}`
    );
    expect(req.request.method).toBe('POST');
  });

  it('should call update', () => {
    service
      .update(
        'foo',
        'bar',
        'baz',
        'Enabled',
        true,
        'aws:kms',
        'qwerty1',
        'Enabled',
        '1',
        '223344',
        'GOVERNANCE',
        '10',
        null,
        null,
        'private',
        'true',
        null
      )
      .subscribe();
    const req = httpTesting.expectOne(
      `api/rgw/bucket/foo?${RgwHelper.DAEMON_QUERY_PARAM}&bucket_id=bar&uid=baz&encryption_state=true&encryption_type=aws%253Akms&key_id=qwerty1&mfa_delete=Enabled&mfa_token_serial=1&mfa_token_pin=223344&lock_mode=GOVERNANCE&lock_retention_period_days=10&tags=null&bucket_policy=null&canned_acl=private&replication=true&lifecycle=null&versioning_state=Enabled`
    );
    expect(req.request.method).toBe('PUT');
  });

  it('should call update without versioning_state when empty', () => {
    service
      .update(
        'foo',
        'bar',
        'baz',
        '',
        true,
        'aws:kms',
        'qwerty1',
        'Enabled',
        '1',
        '223344',
        'GOVERNANCE',
        '10',
        null,
        null,
        'private',
        'true',
        null
      )
      .subscribe();
    const req = httpTesting.expectOne(
      `api/rgw/bucket/foo?${RgwHelper.DAEMON_QUERY_PARAM}&bucket_id=bar&uid=baz&encryption_state=true&encryption_type=aws%253Akms&key_id=qwerty1&mfa_delete=Enabled&mfa_token_serial=1&mfa_token_pin=223344&lock_mode=GOVERNANCE&lock_retention_period_days=10&tags=null&bucket_policy=null&canned_acl=private&replication=true&lifecycle=null`
    );
    expect(req.request.method).toBe('PUT');
  });

  describe('bucket details cache for tenanted buckets', () => {
    const updateBucket = (bucket: string) =>
      service
        .update(
          bucket,
          'bar',
          '',
          'Suspended',
          false,
          null,
          null,
          'Disabled',
          '',
          '',
          'COMPLIANCE',
          '0',
          '',
          '{}',
          'private',
          'false',
          '{}'
        )
        .subscribe();

    it('should drop the cached details after update', () => {
      service.get('kenny/testing-bucket').subscribe();
      const first = httpTesting.expectOne(
        `api/rgw/bucket/kenny%2Ftesting-bucket?${RgwHelper.DAEMON_QUERY_PARAM}`
      );
      first.flush({ versioning: 'Enabled' });

      // Served from the cache, no new request.
      service.get('kenny/testing-bucket').subscribe();
      httpTesting.expectNone(
        `api/rgw/bucket/kenny%2Ftesting-bucket?${RgwHelper.DAEMON_QUERY_PARAM}`
      );

      updateBucket('kenny/testing-bucket');
      httpTesting
        .expectOne(
          (req) => req.method === 'PUT' && req.url === 'api/rgw/bucket/kenny%2Ftesting-bucket'
        )
        .flush({});

      // The stale entry must be gone, so the details are fetched again.
      service.get('kenny/testing-bucket').subscribe();
      const second = httpTesting.expectOne(
        `api/rgw/bucket/kenny%2Ftesting-bucket?${RgwHelper.DAEMON_QUERY_PARAM}`
      );
      second.flush({ versioning: 'Suspended' });
    });

    it('should drop the cached details after setLifecycle', () => {
      service.get('kenny/testing-bucket').subscribe();
      httpTesting
        .expectOne(`api/rgw/bucket/kenny%2Ftesting-bucket?${RgwHelper.DAEMON_QUERY_PARAM}`)
        .flush({});

      service.setLifecycle('testing-bucket', '{}', 'owner', 'kenny').subscribe();
      httpTesting.expectOne((req) => req.method === 'PUT').flush({});

      service.get('kenny/testing-bucket').subscribe();
      httpTesting
        .expectOne(`api/rgw/bucket/kenny%2Ftesting-bucket?${RgwHelper.DAEMON_QUERY_PARAM}`)
        .flush({});
    });
  });

  it('should call delete', () => {
    service.delete('foo').subscribe();
    const req = httpTesting.expectOne(`api/rgw/bucket/foo?${RgwHelper.DAEMON_QUERY_PARAM}`);
    expect(req.request.method).toBe('DELETE');
  });

  it('should call exists', () => {
    let result;
    service.exists('foo').subscribe((resp) => {
      result = resp;
    });
    const req = httpTesting.expectOne(`api/rgw/bucket/foo?${RgwHelper.DAEMON_QUERY_PARAM}`);
    expect(req.request.method).toBe('GET');
    req.flush(['foo', 'bar']);
    expect(result).toBe(true);
  });

  it('should return false when bucket does not exist', () => {
    let result;
    service.exists('missing').subscribe((resp) => {
      result = resp;
    });
    const req = httpTesting.expectOne(`api/rgw/bucket/missing?${RgwHelper.DAEMON_QUERY_PARAM}`);
    req.flush({ detail: 'NoSuchBucket' }, { status: 404, statusText: 'Not Found' });
    expect(result).toBe(false);
  });

  it('should invalidate cached topics when notifications change', () => {
    const topicService = TestBed.inject(RgwTopicService);
    const invalidateCache = jest.spyOn(topicService, 'invalidateCache');

    service.setNotification('bucket1', '{}', 'owner').subscribe();
    const setReq = httpTesting.expectOne((req) =>
      req.url.startsWith('api/rgw/bucket/notification')
    );
    expect(setReq.request.method).toBe('PUT');
    setReq.flush(null);
    expect(invalidateCache).toHaveBeenCalledTimes(1);

    service.deleteNotification('bucket1', 'notif-1').subscribe();
    const deleteReq = httpTesting.expectOne((req) =>
      req.url.startsWith('api/rgw/bucket/notification')
    );
    expect(deleteReq.request.method).toBe('DELETE');
    deleteReq.flush(null);
    expect(invalidateCache).toHaveBeenCalledTimes(2);
  });

  it('should convert lock retention period to days', () => {
    expect(service.getLockDays({ lock_retention_period_years: 1000 })).toBe(365242);
    expect(service.getLockDays({ lock_retention_period_days: 5 })).toBe(5);
    expect(service.getLockDays({})).toBe(0);
  });
});
