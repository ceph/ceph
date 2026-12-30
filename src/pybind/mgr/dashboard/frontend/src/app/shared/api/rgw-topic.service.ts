import { HttpClient, HttpParams } from '@angular/common/http';
import { Injectable } from '@angular/core';
import _ from 'lodash';
import { Observable, of as observableOf } from 'rxjs';
import { ApiClient } from './api-client';
import { Topic, TopicRequest } from '~/app/shared/models/topic.model';
import { catchError, mapTo, shareReplay, tap } from 'rxjs/operators';
import { RgwDaemonService } from './rgw-daemon.service';

@Injectable({
  providedIn: 'root'
})
export class RgwTopicService extends ApiClient {
  baseURL = 'api/rgw/topic';

  private topicCache = new Map<string, Observable<Topic>>();
  private subscribedBucketsCache = new Map<string, Observable<string[] | null>>();

  constructor(
    private http: HttpClient,
    private rgwDaemonService: RgwDaemonService
  ) {
    super();
  }

  listTopic(): Observable<Topic[]> {
    return this.http.get<Topic[]>(this.baseURL);
  }

  getTopic(key: string): Observable<Topic> {
    if (!this.topicCache.has(key)) {
      const request$ = this.http
        .get<Topic>(`${this.baseURL}/${encodeURIComponent(key)}`)
        .pipe(tap({ error: () => this.topicCache.delete(key) }), shareReplay(1));
      this.topicCache.set(key, request$);
    }
    return this.topicCache.get(key)!;
  }

  /**
   * Bucket subscriptions are loaded only for the subscribed-buckets view.
   * ``topic get`` also reads the notification mapping, which edit and
   * existence checks do not need.
   */
  getSubscribedBuckets(key: string): Observable<string[] | null> {
    if (!this.subscribedBucketsCache.has(key)) {
      const request$ = this.http
        .get<string[] | null>(`${this.baseURL}/${encodeURIComponent(key)}/subscribed_buckets`)
        .pipe(tap({ error: () => this.subscribedBucketsCache.delete(key) }), shareReplay(1));
      this.subscribedBucketsCache.set(key, request$);
    }
    return this.subscribedBucketsCache.get(key)!;
  }

  create(createParam: TopicRequest) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http
        .post(`${this.baseURL}`, createParam, { params: params })
        .pipe(tap(() => this.invalidateCache()));
    });
  }

  delete(key: string) {
    return this.http
      .delete(`${this.baseURL}/${key}`, {
        observe: 'response'
      })
      .pipe(tap(() => this.invalidateCache(key)));
  }

  exists(key: string): Observable<boolean> {
    const encodedKey = encodeURIComponent(`:${key}`);
    return this.getTopic(encodedKey).pipe(
      mapTo(true),
      catchError((error: Event) => {
        if (_.isFunction(error.preventDefault)) {
          error.preventDefault();
        }
        return observableOf(false);
      })
    );
  }

  /**
   * Drop cached topic details. A notification edit can move a bucket between
   * topics, and delete only identifies notifications by id, so callers that
   * do not know the topic pass no key and every entry is dropped.
   */
  invalidateCache(key?: string): void {
    if (key) {
      this.topicCache.delete(key);
      this.subscribedBucketsCache.delete(key);
    } else {
      this.topicCache.clear();
      this.subscribedBucketsCache.clear();
    }
  }
}
