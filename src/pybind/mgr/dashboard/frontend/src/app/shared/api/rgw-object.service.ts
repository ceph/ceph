import { HttpClient, HttpParams } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';

import { ApiClient } from '~/app/shared/api/api-client';
import { RgwDaemonService } from '~/app/shared/api/rgw-daemon.service';
import { RgwObjectListParams, RgwObjectListResponse } from '~/app/ceph/rgw/models/rgw-object';

@Injectable({
  providedIn: 'root'
})
export class RgwObjectService extends ApiClient {
  private url = 'api/rgw/bucket';

  constructor(
    private http: HttpClient,
    private rgwDaemonService: RgwDaemonService
  ) {
    super();
  }

  list(bucket: string, paramsObj?: RgwObjectListParams): Observable<RgwObjectListResponse> {
    return this.rgwDaemonService.request((params: HttpParams) => {
      if (paramsObj?.prefix) {
        params = params.append('prefix', paramsObj.prefix);
      }
      if (paramsObj?.delimiter) {
        params = params.append('delimiter', paramsObj.delimiter);
      }
      if (paramsObj?.max_keys !== undefined) {
        params = params.append('max_keys', paramsObj.max_keys.toString());
      }
      if (paramsObj?.continuation_token) {
        params = params.append('continuation_token', paramsObj.continuation_token);
      }
      return this.http.get<RgwObjectListResponse>(
        `${this.url}/${encodeURIComponent(bucket)}/object`,
        {
          params: params
        }
      );
    });
  }

  getObjects(
    bucket: string,
    prefix?: string,
    delimiter?: string,
    maxKeys?: number,
    continuationToken?: string
  ): Observable<RgwObjectListResponse> {
    return this.list(bucket, {
      prefix,
      delimiter,
      max_keys: maxKeys,
      continuation_token: continuationToken
    });
  }
}
