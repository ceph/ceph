import { HttpClient, HttpParams } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { RgwRealm, RgwZone, RgwZonegroup } from '~/app/ceph/rgw/models/rgw-multisite';
import { RgwDaemonService } from './rgw-daemon.service';
import { BehaviorSubject, Observable } from 'rxjs';
import { map } from 'rxjs/operators';
import { MgrModuleInfo } from '../models/mgr-modules.interface';
import { RGW } from '~/app/ceph/rgw/utils/constants';
import { MgrModuleService } from './mgr-module.service';

export interface MultisiteReplicationOptions {
  /** fsid of the secondary cluster */
  cluster?: string;
  /** user of the connection to the secondary cluster */
  clusterUser?: string;
  clusterDetailsArray?: any;
  replicationZoneName?: string;
  secondaryTierType?: string;
  selectedRealmName?: string;
  /** fsid of the primary cluster, when it is not the one the browser is logged in to */
  primaryCluster?: string;
  primaryUser?: string;
}

@Injectable({
  providedIn: 'root'
})
export class RgwMultisiteService {
  private uiUrl = 'ui-api/rgw/multisite';
  private url = 'api/rgw/multisite';

  private restartGatewayMessageSource = new BehaviorSubject<boolean>(null);
  restartGatewayMessage$ = this.restartGatewayMessageSource.asObservable();

  constructor(
    private http: HttpClient,
    public rgwDaemonService: RgwDaemonService,
    private mgrModuleService: MgrModuleService
  ) {}

  migrate(realm: RgwRealm, zonegroup: RgwZonegroup, zone: RgwZone, username: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      params = params.appendAll({
        realm_name: realm.name,
        zonegroup_name: zonegroup.name,
        zone_name: zone.name,
        zonegroup_endpoints: zonegroup.endpoints,
        zone_endpoints: zone.endpoints,
        username: username
      });
      return this.http.put(`${this.uiUrl}/migrate`, null, { params: params });
    });
  }

  getSyncStatus() {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.get(`${this.url}/sync_status`, { params: params });
    });
  }

  status() {
    return this.http.get(`${this.uiUrl}/status`);
  }

  getSyncPolicy(bucketName?: string, zonegroup?: string, fetchAllPolicy = false) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      if (bucketName) {
        params = params.append('bucket_name', bucketName);
      }
      if (zonegroup) {
        params = params.append('zonegroup_name', zonegroup);
      }
      // fetchAllPolicy - if true, will fetch all the policy either linked or not linked with the buckets
      params = params.append('all_policy', fetchAllPolicy);
      return this.http.get(`${this.url}/sync-policy`, { params });
    });
  }

  getSyncPolicyGroup(group_id: string, bucket_name?: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      if (bucket_name) {
        params = params.append('bucket_name', bucket_name);
      }
      return this.http.get(`${this.url}/sync-policy-group/${encodeURIComponent(group_id)}`, {
        params
      });
    });
  }

  createSyncPolicyGroup(payload: { group_id: string; status: string; bucket_name?: string }) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.post(`${this.url}/sync-policy-group`, payload, { params: params });
    });
  }

  modifySyncPolicyGroup(payload: { group_id: string; status: string; bucket_name?: string }) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.put(`${this.url}/sync-policy-group`, payload, { params: params });
    });
  }

  removeSyncPolicyGroup(group_id: string, bucket_name?: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      if (bucket_name) {
        params = params.append('bucket_name', bucket_name);
      }
      return this.http.delete(`${this.url}/sync-policy-group/${encodeURIComponent(group_id)}`, {
        params
      });
    });
  }

  setUpMultisiteReplication(
    realmName: string,
    zonegroupName: string,
    zonegroupEndpoints: string,
    zoneName: string,
    zoneEndpoints: string,
    username: string,
    options: MultisiteReplicationOptions = {}
  ) {
    const {
      cluster,
      clusterUser,
      clusterDetailsArray,
      replicationZoneName,
      secondaryTierType,
      selectedRealmName,
      primaryCluster,
      primaryUser
    } = options;
    let params = new HttpParams()
      .set('realm_name', realmName)
      .set('zonegroup_name', zonegroupName)
      .set('zonegroup_endpoints', zonegroupEndpoints)
      .set('zone_name', zoneName)
      .set('zone_endpoints', zoneEndpoints)
      .set('username', username);

    if (cluster) {
      params = params.set('cluster_fsid', cluster);
      if (clusterUser) {
        params = params.set('cluster_user', clusterUser);
      }
    }

    if (clusterDetailsArray) {
      params = params.set('cluster_details', JSON.stringify(clusterDetailsArray));
    }

    if (replicationZoneName) {
      params = params.set('replication_zone_name', replicationZoneName);
    }

    if (selectedRealmName) {
      params = params.set('selectedRealmName', selectedRealmName);
    }

    if (secondaryTierType) {
      params = params.set('secondary_tier_type', secondaryTierType);
    }

    if (primaryCluster) {
      params = params.set('primary_cluster', primaryCluster).set('primary_user', primaryUser);
    }

    return this.http.post(`${this.uiUrl}/multisite-replications`, null, { params: params });
  }

  createEditSyncFlow(payload: any) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      return this.http.put(`${this.url}/sync-flow`, payload, { params: params });
    });
  }

  removeSyncFlow(flow_id: string, flow_type: string, group_id: string, bucket_name?: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      if (bucket_name) {
        params = params.append('bucket_name', bucket_name);
      }
      return this.http.delete(
        `${this.url}/sync-flow/${encodeURIComponent(flow_id)}/${flow_type}/${encodeURIComponent(
          group_id
        )}`,
        { params }
      );
    });
  }

  createEditSyncPipe(payload: any, user?: string, mode?: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      if (user) {
        params = params.append('user', user);
      }
      if (mode) {
        params = params.append('mode', mode);
      }
      return this.http.put(`${this.url}/sync-pipe`, payload, { params });
    });
  }

  removeSyncPipe(pipe_id: string, group_id: string, bucket_name?: string) {
    return this.rgwDaemonService.request((params: HttpParams) => {
      if (bucket_name) {
        params = params.append('bucket_name', bucket_name);
      }
      return this.http.delete(
        `${this.url}/sync-pipe/${encodeURIComponent(group_id)}/${encodeURIComponent(pipe_id)}`,
        { params }
      );
    });
  }

  setRestartGatewayMessage(value: boolean): void {
    this.restartGatewayMessageSource.next(value);
  }

  getRgwModuleStatus(): Observable<boolean> {
    return this.mgrModuleService.list().pipe(
      map((moduleData: MgrModuleInfo[]) => {
        const rgwModule = moduleData.find((module) => module.name === RGW);
        return !!rgwModule?.enabled;
      })
    );
  }
}
