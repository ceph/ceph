import { HttpClient, HttpParams } from '@angular/common/http';
import { Injectable } from '@angular/core';

import { BehaviorSubject, Observable, of as observableOf, throwError } from 'rxjs';
import { catchError, distinctUntilChanged, map, shareReplay, tap } from 'rxjs/operators';
import { Bucket } from '~/app/ceph/rgw/models/rgw-bucket';
import { RgwRateLimitConfig } from '~/app/ceph/rgw/models/rgw-rate-limit';

import { ApiClient } from '~/app/shared/api/api-client';
import { RgwDaemonService } from '~/app/shared/api/rgw-daemon.service';
import { cdEncode, cdEncodeNot } from '~/app/shared/decorators/cd-encode';
import { KmipConfig, VaultConfig } from '../models/rgw-encryption-config-keys';

@cdEncode
@Injectable({
  providedIn: 'root'
})
export class RgwBucketService extends ApiClient {
  private url = 'api/rgw/bucket';
  private bucketDetailsCache = new Map<string, Observable<any>>();
  private bucketRateLimitCache = new Map<string, Observable<any>>();
  private bucketsSubject = new BehaviorSubject<Bucket[]>([]);
  private totalNumObjectsSubject = new BehaviorSubject<number>(0);
  private totalUsedCapacitySubject = new BehaviorSubject<number>(0);
  private averageObjectSizeSubject = new BehaviorSubject<number>(0);
  buckets$ = this.bucketsSubject.asObservable();
  totalNumObjects$ = this.totalNumObjectsSubject.asObservable();
  totalUsedCapacity$ = this.totalUsedCapacitySubject.asObservable();
  averageObjectSize$ = this.averageObjectSizeSubject.asObservable();

  constructor(
    private http: HttpClient,
    private rgwDaemonService: RgwDaemonService
  ) {
    super();

    this.rgwDaemonService.selectedDaemon$
      .pipe(
        map((daemon) => daemon?.id || ''),
        distinctUntilChanged()
      )
      .subscribe(() => this.clearCaches());
  }

  private clearCaches() {
    this.bucketDetailsCache.clear();
    this.bucketRateLimitCache.clear();
  }

  // The callers already pass the URI-encoded bucket id (see @cdEncode), which is how
  // the caches are keyed. Encoding it again would never match a tenanted bucket id
  // such as 'tenant%2Fbucket' and leave stale entries behind.
  private invalidateBucketCache(@cdEncodeNot bucket: string) {
    this.bucketDetailsCache.delete(bucket);
    this.bucketRateLimitCache.delete(bucket);
  }

  fetchAndTransformBuckets() {
    return this.list(true).pipe(
      map((buckets: Bucket[]) => {
        let totalNumObjects = 0;
        let totalUsedCapacity = 0;
        const transformedBuckets = buckets.map((bucket) => this.transformBucket(bucket));
        transformedBuckets.forEach((bucket) => {
          totalNumObjects += bucket?.num_objects || 0;
          totalUsedCapacity += bucket?.bucket_size || 0;
        });
        const averageObjectSize = this.calculateAverageObjectSize(
          totalNumObjects,
          totalUsedCapacity
        );
        this.bucketsSubject.next(transformedBuckets);
        this.totalNumObjectsSubject.next(totalNumObjects);
        this.totalUsedCapacitySubject.next(totalUsedCapacity);
        this.averageObjectSizeSubject.next(averageObjectSize);
      })
    );
  }

  transformBucket(bucket: Bucket) {
    const maxBucketSize = bucket?.bucket_quota?.max_size ?? 0;
    const maxBucketObjects = bucket?.bucket_quota?.max_objects ?? 0;
    const bucket_size = bucket['usage']?.['rgw.main']?.['size_actual'] || 0;
    const num_objects = bucket['usage']?.['rgw.main']?.['num_objects'] || 0;
    return {
      ...bucket,
      bucket_size,
      num_objects,
      size_usage: this.calculateSizeUsage(bucket_size, maxBucketSize),
      object_usage: this.calculateObjectUsage(num_objects, maxBucketObjects)
    };
  }

  calculateSizeUsage(bucket_size: number, maxBucketSize: number) {
    return maxBucketSize > 0 ? bucket_size / maxBucketSize : undefined;
  }

  calculateObjectUsage(num_objects: number, maxBucketObjects: number) {
    return maxBucketObjects > 0 ? num_objects / maxBucketObjects : undefined;
  }

  calculateAverageObjectSize(totalNumObjects: number, totalUsedCapacity: number) {
    return totalNumObjects > 0 ? totalUsedCapacity / totalNumObjects : 0;
  }

  /**
   * Get the list of buckets.
   * Without stats: bucket names. With stats: full bucket objects.
   */
  list(stats?: false, uid?: string): Observable<string[]>;
  list(stats: true, uid?: string): Observable<Bucket[]>;
  list(stats: boolean = false, uid: string = ''): Observable<string[] | Bucket[]> {
    return this.rgwDaemonService.request((params: HttpParams) => {
      params = params.append('stats', stats.toString());
      if (uid) {
        params = params.append('uid', uid);
      }
      return this.http.get<string[] | Bucket[]>(this.url, {
        headers: { Accept: this.getVersionHeaderValue(1, 1) },
        params: params
      });
    });
  }

  statsPage(
    limit: number,
    @cdEncodeNot marker: string
  ): Observable<{ buckets: Bucket[]; marker: string | null }> {
    return this.rgwDaemonService.request((params: HttpParams) => {
      params = params.set('limit', limit);
      if (marker) {
        params = params.set('marker', marker);
      }
      return this.http.get(`ui-${this.url}/stats_page`, { params });
    });
  }

  get(bucket: string, forceRefresh = false) {
    if (forceRefresh) {
      this.bucketDetailsCache.delete(bucket);
    }

    const cached = this.bucketDetailsCache.get(bucket);
    if (cached) {
      return cached;
    }

    const request$ = this.rgwDaemonService
      .request((params: HttpParams) => {
        return this.http.get(`${this.url}/${bucket}`, { params: params });
      })
      .pipe(
        shareReplay(1),
        catchError((error) => {
          this.bucketDetailsCache.delete(bucket);
          return throwError(() => error);
        })
      );

    this.bucketDetailsCache.set(bucket, request$);
    return request$;
  }

  getTotalBucketsAndUsersLength() {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.get(`ui-${this.url}/buckets_and_users_count`, { params: params });
    });
  }

  create(
    bucket: string,
    uid: string,
    zonegroup: string,
    placementTarget: string,
    lockEnabled: boolean,
    lock_mode: 'GOVERNANCE' | 'COMPLIANCE',
    lock_retention_period_days: string,
    encryption_state: boolean,
    encryption_type: string,
    key_id: string,
    tags: string,
    bucketPolicy: string,
    cannedAcl: string,
    replication: string
  ) {
    return this.rgwDaemonService
      .request((params: HttpParams) => {
        const paramsObject = {
          bucket,
          uid,
          zonegroup,
          lock_enabled: String(lockEnabled),
          lock_mode,
          lock_retention_period_days,
          encryption_state: String(encryption_state),
          encryption_type,
          key_id,
          tags: tags,
          bucket_policy: bucketPolicy,
          canned_acl: cannedAcl,
          replication: replication,
          daemon_name: params.get('daemon_name')
        };

        if (placementTarget) {
          paramsObject['placement_target'] = placementTarget;
        }

        return this.http.post(this.url, null, {
          params: new HttpParams({ fromObject: paramsObject })
        });
      })
      .pipe(tap(() => this.invalidateBucketCache(bucket)));
  }

  update(
    bucket: string,
    bucketId: string,
    uid: string,
    versioningState: string,
    encryptionState: boolean,
    encryptionType: string,
    keyId: string,
    mfaDelete: string,
    mfaTokenSerial: string,
    mfaTokenPin: string,
    lockMode: 'GOVERNANCE' | 'COMPLIANCE',
    lockRetentionPeriodDays: string,
    tags: string,
    bucketPolicy: string,
    cannedAcl: string,
    replication: string,
    lifecycle: string
  ) {
    return this.rgwDaemonService
      .request((params: HttpParams) => {
        const paramsObject: Record<string, string> = {
          bucket_id: bucketId,
          uid: uid,
          encryption_state: String(encryptionState),
          encryption_type: encryptionType,
          key_id: keyId,
          mfa_delete: mfaDelete,
          mfa_token_serial: mfaTokenSerial,
          mfa_token_pin: mfaTokenPin,
          lock_mode: lockMode,
          lock_retention_period_days: lockRetentionPeriodDays,
          tags: tags,
          bucket_policy: bucketPolicy,
          canned_acl: cannedAcl,
          replication: replication,
          lifecycle: lifecycle
        };
        if (versioningState) {
          paramsObject['versioning_state'] = versioningState;
        }
        params = params.appendAll(paramsObject);
        return this.http.put(`${this.url}/${bucket}`, null, { params: params });
      })
      .pipe(tap(() => this.invalidateBucketCache(bucket)));
  }

  delete(bucket: string) {
    return this.rgwDaemonService
      .request((params: HttpParams) => {
        return this.http.delete(`${this.url}/${bucket}`, { params: params });
      })
      .pipe(tap(() => this.invalidateBucketCache(bucket)));
  }

  /**
   * Check if the specified bucket exists.
   * Uses a direct GET (not the details cache) so a 404 used only for
   * existence checks can reliably call preventDefault and avoid toasts.
   * @param {string} bucket The bucket name to check.
   * @return Observable<boolean>
   */
  exists(bucket: string) {
    return this.rgwDaemonService
      .request((params: HttpParams) => {
        return this.http.get(`${this.url}/${bucket}`, { params: params });
      })
      .pipe(
        map(() => true),
        catchError((error: any) => {
          if (error?.status === 404) {
            error?.preventDefault?.();
            return observableOf(false);
          }
          throw error;
        })
      );
  }

  getLockDays(bucketData: object): number {
    if (bucketData['lock_retention_period_years'] > 0) {
      return Math.floor(bucketData['lock_retention_period_years'] * 365.242);
    }

    return bucketData['lock_retention_period_days'] || 0;
  }

  setEncryptionConfig(config: VaultConfig | KmipConfig) {
    const reqBody = {
      ...config
    };
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.put(`${this.url}/setEncryptionConfig`, reqBody, { params: params });
    });
  }

  getEncryption(bucket: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.get(`${this.url}/${bucket}/getEncryption`, { params: params });
    });
  }

  deleteEncryption(bucket: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.get(`${this.url}/${bucket}/deleteEncryption`, { params: params });
    });
  }

  getEncryptionConfig() {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.get(`${this.url}/getEncryptionConfig`, { params: params });
    });
  }

  setLifecycle(bucket_name: string, lifecycle: string, owner: string, tenant: string) {
    // tenant and bucket_name are already encoded by @cdEncode, so only the separator
    // needs encoding to build the same key that get() uses.
    const bid = tenant ? `${tenant}${encodeURIComponent('/')}${bucket_name}` : bucket_name;
    return this.rgwDaemonService
      .request((params: HttpParams) => {
        params = params.appendAll({
          bucket_name: bucket_name,
          lifecycle: lifecycle,
          owner: owner,
          tenant: tenant
        });
        return this.http.put(`${this.url}/lifecycle`, null, { params: params });
      })
      .pipe(tap(() => this.invalidateBucketCache(bid)));
  }

  getLifecycle(bucket_name: string, owner: string, tenant: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      params = params.appendAll({
        bucket_name: bucket_name,
        owner: owner,
        tenant: tenant
      });
      return this.http.get(`${this.url}/lifecycle`, { params: params });
    });
  }
  updateBucketRateLimit(bid: string, bucketRateLimitArgs: RgwRateLimitConfig) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http
        .put(`${this.url}/${bid}/ratelimit`, bucketRateLimitArgs, { params })
        .pipe(tap(() => this.bucketRateLimitCache.delete(bid)));
    });
  }

  getBucketRateLimit(uid: string, forceRefresh = false) {
    if (forceRefresh) {
      this.bucketRateLimitCache.delete(uid);
    }

    const cached = this.bucketRateLimitCache.get(uid);
    if (cached) {
      return cached;
    }

    const request$ = this.rgwDaemonService
      .request((params: HttpParams) => {
        return this.http.get(`${this.url}/${uid}/ratelimit`, { params });
      })
      .pipe(
        shareReplay(1),
        catchError((error) => {
          this.bucketRateLimitCache.delete(uid);
          return throwError(() => error);
        })
      );

    this.bucketRateLimitCache.set(uid, request$);
    return request$;
  }

  getGlobalBucketRateLimit() {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.get(`${this.url}/ratelimit`, { params });
    });
  }

  listNotification(bucket_name: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      params = params.appendAll({
        bucket_name: bucket_name
      });
      return this.http.get(`${this.url}/notification`, { params: params });
    });
  }

  setNotification(bucket_name: string, notification: string, owner: string) {
    return this.rgwDaemonService
      .request((params: HttpParams) => {
        params = params.appendAll({
          bucket_name: bucket_name,
          notification: notification,
          owner: owner
        });
        return this.http.put(`${this.url}/notification`, null, { params: params });
      })
      .pipe(tap(() => this.invalidateBucketCache(bucket_name)));
  }

  deleteNotification(bucket_name: string, notification_id: string) {
    return this.rgwDaemonService
      .request((params: HttpParams) => {
        params = params.appendAll({
          bucket_name: bucket_name,
          notification_id: notification_id
        });
        return this.http.delete(`${this.url}/notification`, { params });
      })
      .pipe(tap(() => this.invalidateBucketCache(bucket_name)));
  }
}
