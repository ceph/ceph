import { HttpClient, HttpParams } from '@angular/common/http';
import { Injectable } from '@angular/core';

import { Observable } from 'rxjs';

export type LokiQueryParams = {
  // LogQL expression. Backend also accepts `params` and remaps it to `query`.
  query?: string;
  params?: string;
  limit?: string | number;
  time?: string | number;
  start?: string | number;
  end?: string | number;
  since?: string;
  step?: string | number;
  interval?: string;
  direction?: 'forward' | 'backward';
  [key: string]: string | number | undefined;
};

/** One Loki stream: labels plus [nanosecondTimestamp, line] pairs. */
export type LokiStream = {
  stream: Record<string, string>;
  values: [string, string][];
};

/** Minimal Loki query / query_range response shape. */
export type LokiQueryResponse = {
  resultType: string;
  result: LokiStream[];
};

@Injectable({
  providedIn: 'root'
})
export class LogsService {
  private lokiBaseURL = 'api/loki';

  constructor(private http: HttpClient) {}

  getLogs() {
    return this.http.get('api/logs/all');
  }

  validateDashboardUrl(uid: string) {
    return this.http.get(`api/grafana/validation/${uid}`);
  }

  /**
   * Instant Loki query. Proxies to GET /api/loki/query.
   */
  getLokiQuery(params: LokiQueryParams): Observable<LokiQueryResponse> {
    return this.http.get<LokiQueryResponse>(`${this.lokiBaseURL}/query`, {
      params: this.toHttpParams(params)
    });
  }

  /**
   * Range Loki query. Proxies to GET /api/loki/query_range.
   */
  getLokiQueryRange(params: LokiQueryParams): Observable<LokiQueryResponse> {
    return this.http.get<LokiQueryResponse>(`${this.lokiBaseURL}/query_range`, {
      params: this.toHttpParams(params)
    });
  }

  /**
   * List Loki label names. Proxies to GET /api/loki/labels.
   */
  getLokiLabels(params?: LokiQueryParams): Observable<string[]> {
    return this.http.get<string[]>(`${this.lokiBaseURL}/labels`, {
      params: this.toHttpParams(params)
    });
  }

  /**
   * List values for a Loki label. Proxies to GET /api/loki/label/{name}/values.
   */
  getLokiLabelValues(name: string, params?: LokiQueryParams): Observable<string[]> {
    return this.http.get<string[]>(`${this.lokiBaseURL}/label/${encodeURIComponent(name)}/values`, {
      params: this.toHttpParams(params)
    });
  }

  /**
   * Convert an optional Loki query object into Angular HttpParams.
   *
   * Kept as a local helper because the frontend has no shared equivalent:
   * - `new HttpParams({ fromObject })` requires a fully-populated object and
   *   does not drop missing optional fields.
   * - `CdTableFetchDataContext.toParams()` is pagination/search specific.
   *
   * This helper centralizes query building for all Loki endpoints, skips
   * null/undefined values, and stringifies numbers so optional fields never
   * leak as literal "undefined"/"null" query params.
   */
  private toHttpParams(params?: LokiQueryParams): HttpParams {
    let httpParams = new HttpParams();
    if (!params) {
      return httpParams;
    }
    Object.keys(params).forEach((key) => {
      const value = params[key];
      if (value !== undefined && value !== null) {
        httpParams = httpParams.set(key, String(value));
      }
    });
    return httpParams;
  }
}
