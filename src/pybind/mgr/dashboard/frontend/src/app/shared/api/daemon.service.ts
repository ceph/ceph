import { HttpClient } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';

import { Daemon } from '../models/daemon.interface';

@Injectable({
  providedIn: 'root'
})
export class DaemonService {
  private url = 'api/daemon';

  constructor(private http: HttpClient) {}

  action(daemonName: string, actionType: string, force?: boolean) {
    const body: Record<string, string | boolean | null> = {
      action: actionType,
      container_image: null
    };
    if (force !== undefined) {
      body['force'] = force;
    }
    return this.http.put(`${this.url}/${encodeURIComponent(daemonName)}`, body, {
      headers: { Accept: 'application/vnd.ceph.api.v0.1+json' },
      observe: 'response'
    });
  }

  list(daemonTypes: string[]): Observable<Daemon[]> {
    return this.http.get<Daemon[]>(this.url, {
      params: { daemon_types: daemonTypes }
    });
  }
}
