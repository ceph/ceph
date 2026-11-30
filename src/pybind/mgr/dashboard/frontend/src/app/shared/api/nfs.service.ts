import { HttpClient, HttpResponse } from '@angular/common/http';
import { Injectable } from '@angular/core';

import { Observable, of, throwError } from 'rxjs';
import { catchError, map } from 'rxjs/operators';
import { NFSCluster, NFSClusterPayload, NfsFormModel } from '~/app/ceph/nfs/models/nfs.model';
import { NFSBwIopConfig, QOSTypeItem } from '~/app/ceph/nfs/models/nfs-cluster-config';
import { NfsFSAbstractionLayer, SUPPORTED_FSAL } from '~/app/ceph/nfs/models/nfs.fsal';
import { ApiClient } from '~/app/shared/api/api-client';

export interface Directory {
  paths: string[];
}

@Injectable({
  providedIn: 'root'
})
export class NfsService extends ApiClient {
  apiPath = 'api/nfs-ganesha';
  uiApiPath = 'ui-api/nfs-ganesha';

  nfsAccessType = [
    {
      value: 'RW',
      help: $localize`Allows all operations`
    },
    {
      value: 'RO',
      help: $localize`Allows only operations that do not modify the server`
    },
    {
      value: 'NONE',
      help: $localize`Allows no access at all`
    }
  ];

  nfsFsal: NfsFSAbstractionLayer[] = [
    {
      value: SUPPORTED_FSAL.CEPH,
      descr: $localize`CephFS`,
      disabled: false
    },
    {
      value: SUPPORTED_FSAL.RGW,
      descr: $localize`Object Gateway`,
      disabled: false
    }
  ];
  qosType: QOSTypeItem[] = [
    {
      key: $localize`Shares only`,
      value: 'PerShare',
      help: $localize`Allows individual per share setting of export and client bandwidth`
    },
    {
      key: $localize`Clients only`,
      value: 'PerClient',
      help: $localize`Allows individual per client setting of export and client bandwidth`
    },
    {
      key: $localize`Shares and clients both`,
      value: 'PerShare_PerClient',
      help: $localize`Allows individual per share and per client setting of export and client bandwidth`
    }
  ];

  nfsSquash = {
    no_root_squash: ['no_root_squash', 'noidsquash', 'none'],
    root_id_squash: ['root_id_squash', 'rootidsquash', 'rootid'],
    root_squash: ['root_squash', 'rootsquash', 'root'],
    all_squash: ['all_squash', 'allsquash', 'all', 'allanonymous', 'all_anonymous']
  };
  constructor(private http: HttpClient) {
    super();
  }

  list(clusterId?: string) {
    return this.http.get(`${this.apiPath}/export`, {
      params: clusterId ? { cluster_id: clusterId } : {}
    });
  }

  get(clusterId: string, exportId: string): Observable<NfsFormModel> {
    return this.http.get<NfsFormModel>(`${this.apiPath}/export/${clusterId}/${exportId}`);
  }

  create(nfs: any) {
    return this.http.post(`${this.apiPath}/export`, nfs, {
      headers: { Accept: this.getVersionHeaderValue(2, 0) },
      observe: 'response'
    });
  }

  update(clusterId: string, id: number, nfs: any) {
    return this.http.put(`${this.apiPath}/export/${clusterId}/${id}`, nfs, {
      headers: { Accept: this.getVersionHeaderValue(2, 0) },
      observe: 'response'
    });
  }

  delete(clusterId: string, exportId: string) {
    return this.http.delete(`${this.apiPath}/export/${clusterId}/${exportId}`, {
      headers: { Accept: this.getVersionHeaderValue(2, 0) },
      observe: 'response'
    });
  }

  listClusters(info: false): Observable<string[]>;
  listClusters(info?: true): Observable<NFSCluster[]>;
  listClusters(info = true): Observable<NFSCluster[] | string[]> {
    return this.http.get<NFSCluster[] | string[]>(`${this.apiPath}/cluster`, {
      headers: { Accept: this.getVersionHeaderValue(0, 1) },
      params: { info: String(info) }
    });
  }

  getCluster(clusterId: string): Observable<NFSCluster> {
    return this.http.get<NFSCluster>(`${this.apiPath}/cluster/${encodeURIComponent(clusterId)}`, {
      headers: { Accept: this.getVersionHeaderValue(0, 1) }
    });
  }

  exists(clusterId: string): Observable<boolean> {
    return this.listClusters(false).pipe(
      map((names) => names.includes(clusterId)),
      catchError(() => of(false))
    );
  }

  lsDir(fs_name: string, root_dir: string): Observable<Directory> {
    if (!fs_name) {
      return throwError($localize`Please specify a filesystem volume.`);
    }
    return this.http.get<Directory>(`${this.uiApiPath}/lsdir/${fs_name}?root_dir=${root_dir}`);
  }

  fsals() {
    return this.http.get(`${this.uiApiPath}/fsals`);
  }

  filesystems() {
    return this.http.get(`${this.uiApiPath}/cephfs/filesystems`);
  }

  createCluster(requestModel: NFSClusterPayload): Observable<HttpResponse<null>> {
    return this.http.post<null>(`${this.apiPath}/cluster`, requestModel, {
      headers: { Accept: this.getVersionHeaderValue(1, 0) },
      observe: 'response'
    });
  }

  updateCluster(
    clusterId: string,
    requestModel: NFSClusterPayload
  ): Observable<HttpResponse<null>> {
    return this.http.put<null>(`${this.apiPath}/cluster/${clusterId}`, requestModel, {
      headers: { Accept: this.getVersionHeaderValue(1, 0) },
      observe: 'response'
    });
  }

  deleteCluster(clusterId: string): Observable<HttpResponse<null>> {
    return this.http.delete<null>(`${this.apiPath}/cluster/${clusterId}`, {
      headers: { Accept: this.getVersionHeaderValue(1, 0) },
      observe: 'response'
    });
  }

  applyClusterQos(obj: NFSBwIopConfig) {
    return this.http.patch(`${this.apiPath}/cluster/qos`, obj, {
      headers: { Accept: this.getVersionHeaderValue(1, 0) },
      observe: 'response'
    });
  }

  getClusterBandwidthOpsConfig(clusterId: string): Observable<NFSBwIopConfig> {
    return this.http.get<NFSBwIopConfig>(`${this.apiPath}/cluster/qos`, {
      headers: { Accept: this.getVersionHeaderValue(1, 0) },
      params: { cluster_id: clusterId }
    });
  }

  enableQosForExports(exportObj: NFSBwIopConfig) {
    return this.http.patch(`${this.apiPath}/export/qos`, exportObj, {
      headers: { Accept: this.getVersionHeaderValue(1, 0) },
      observe: 'response'
    });
  }

  enableQosOpsForExports(exportObj: NFSBwIopConfig) {
    return this.http.patch(`${this.apiPath}/export/qos/ops`, exportObj, {
      headers: { Accept: this.getVersionHeaderValue(1, 0) },
      observe: 'response'
    });
  }

  getExportBandwidthOpsConfig(clusterId: string, pseudoPath: string): Observable<NFSBwIopConfig> {
    return this.http.get<NFSBwIopConfig>(`${this.apiPath}/export/qos`, {
      headers: { Accept: this.getVersionHeaderValue(1, 0) },
      params: { cluster_id: clusterId, pseudo_path: pseudoPath }
    });
  }
}
