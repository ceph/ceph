import { HttpClient, HttpParams } from '@angular/common/http';
import { Injectable } from '@angular/core';

import _ from 'lodash';
import { Observable, of as observableOf } from 'rxjs';
import { map, mergeMap, toArray } from 'rxjs/operators';

import { InventoryDevice } from '~/app/ceph/cluster/inventory/inventory-devices/inventory-device.model';
import { InventoryHost } from '~/app/ceph/cluster/inventory/inventory-host.model';
import { ApiClient } from '~/app/shared/api/api-client';
import { OrchestratorService } from '~/app/shared/api/orchestrator.service';
import { CdHelperClass } from '~/app/shared/classes/cd-helper.class';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { Daemon } from '../models/daemon.interface';
import { CdDevice } from '../models/devices';
import { SmartDataResponseV1 } from '../models/smart';
import { DeviceService } from '../services/device.service';
import { Host } from '../models/host.interface';
import { OrchestratorFeature } from '../models/orchestrator.enum';
import { OrchestratorStatus } from '../models/orchestrator.interface';

export interface HostModalRef {
  [key: string]: unknown;
}

export interface HostFactsCapacitySource {
  cpu_count?: number | string;
  cpu_cores?: number | string;
  memory_total_kb?: number | string;
  hdd_capacity_bytes?: number | string;
  flash_capacity_bytes?: number | string;
}

@Injectable({
  providedIn: 'root'
})
export class HostService extends ApiClient {
  baseURL = 'api/host';
  baseUIURL = 'ui-api/host';

  predefinedLabels = ['mon', 'mgr', 'osd', 'mds', 'rgw', 'nfs', 'iscsi', 'rbd', 'grafana'];

  constructor(
    private http: HttpClient,
    private deviceService: DeviceService,
    private orchService: OrchestratorService
  ) {
    super();
  }

  list(params: any, facts: string, includeServiceInstances: boolean = false): Observable<object[]> {
    params = params.set('facts', facts);
    params = params.set('include_service_instances', includeServiceInstances);
    return this.http
      .get<object[]>(this.baseURL, {
        headers: { Accept: this.getVersionHeaderValue(1, 2) },
        params: params,
        observe: 'response'
      })
      .pipe(
        map((response: any) => {
          return response['body'].map((host: any) => {
            host['headers'] = response.headers;
            return host;
          });
        })
      );
  }

  create(hostname: string, addr: string, labels: string[], status: string) {
    return this.http.post(
      this.baseURL,
      { hostname: hostname, addr: addr, labels: labels, status: status },
      { observe: 'response', headers: { Accept: CdHelperClass.cdVersionHeader('0', '1') } }
    );
  }

  delete(hostname: string) {
    return this.http.delete(`${this.baseURL}/${hostname}`, { observe: 'response' });
  }

  getDevices(hostname: string): Observable<CdDevice[]> {
    return this.http
      .get<CdDevice[]>(`${this.baseURL}/${hostname}/devices`)
      .pipe(map((devices) => devices.map((device) => this.deviceService.prepareDevice(device))));
  }

  getSmartData(hostname: string) {
    return this.http.get<SmartDataResponseV1>(`${this.baseURL}/${hostname}/smart`);
  }

  getDaemons(hostname: string): Observable<Daemon[]> {
    return this.http.get<Daemon[]>(`${this.baseURL}/${hostname}/daemons`);
  }

  getLabels(): Observable<string[]> {
    return this.http.get<string[]>(`${this.baseUIURL}/labels`);
  }

  update(
    hostname: string,
    updateLabels = false,
    labels: string[] = [],
    maintenance = false,
    force = false,
    drain = false,
    zapOsdDevices = false
  ) {
    return this.http.put(
      `${this.baseURL}/${hostname}`,
      {
        update_labels: updateLabels,
        labels: labels,
        maintenance: maintenance,
        force: force,
        drain: drain,
        zap_osd_devices: zapOsdDevices
      },
      { headers: { Accept: this.getVersionHeaderValue(0, 1) } }
    );
  }

  identifyDevice(hostname: string, device: string, duration: number) {
    return this.http.post(`${this.baseURL}/${hostname}/identify_device`, {
      device,
      duration
    });
  }

  private getInventoryParams(refresh?: boolean): HttpParams {
    let params = new HttpParams();
    if (refresh) {
      params = params.append('refresh', _.toString(refresh));
    }
    return params;
  }

  /**
   * Get inventory of a host.
   *
   * @param hostname the host query.
   * @param refresh true to ask the Orchestrator to refresh inventory.
   */
  getInventory(hostname: string, refresh?: boolean): Observable<InventoryHost> {
    const params = this.getInventoryParams(refresh);
    return this.http.get<InventoryHost>(`${this.baseURL}/${hostname}/inventory`, {
      params: params
    });
  }

  /**
   * Get inventories of all hosts.
   *
   * @param refresh true to ask the Orchestrator to refresh inventory.
   */
  inventoryList(refresh?: boolean): Observable<InventoryHost[]> {
    const params = this.getInventoryParams(refresh);
    return this.http.get<InventoryHost[]>(`${this.baseUIURL}/inventory`, { params: params });
  }

  /**
   * Get device list via host inventories.
   *
   * @param hostname the host to query. undefined for all hosts.
   * @param refresh true to ask the Orchestrator to refresh inventory.
   */
  inventoryDeviceList(hostname?: string, refresh?: boolean): Observable<InventoryDevice[]> {
    let observable;
    if (hostname) {
      observable = this.getInventory(hostname, refresh).pipe(toArray());
    } else {
      observable = this.inventoryList(refresh);
    }
    return observable.pipe(
      mergeMap((hosts: InventoryHost[]) => {
        const devices = _.flatMap(hosts, (host) => {
          return host.devices.map((device) => {
            device.hostname = host.name;
            device.uid = device.device_id
              ? `${device.device_id}-${device.hostname}-${device.path}`
              : `${device.hostname}-${device.path}`;
            return device;
          });
        });
        return observableOf(devices);
      })
    );
  }

  getAllHosts(): Observable<Host[]> {
    return this.http.get<Host[]>(`${this.baseUIURL}/list`);
  }

  /**
   * Returns total memory in bytes when memory_total_kb is available.
   */
  getTotalMemoryBytes(host?: HostFactsCapacitySource): number | undefined {
    const memoryKb = Number(host?.memory_total_kb);
    if (!Number.isFinite(memoryKb)) {
      return undefined;
    }
    return memoryKb * 1024;
  }

  /**
   * Sums host memory in raw bytes (sum-then-format). Skips hosts without
   * usable memory_total_kb. Returns undefined when no host contributes.
   */
  getHostsTotalMemoryBytes(hosts: HostFactsCapacitySource[] = []): number | undefined {
    return hosts.reduce<number | undefined>((total, host) => {
      const memoryBytes = this.getTotalMemoryBytes(host);
      return memoryBytes === undefined ? total : (total ?? 0) + memoryBytes;
    }, undefined);
  }

  /**
   * Returns raw capacity in bytes when both HDD and flash capacities are available.
   */
  getRawCapacityBytes(host?: HostFactsCapacitySource): number | undefined {
    const hdd = Number(host?.hdd_capacity_bytes);
    const flash = Number(host?.flash_capacity_bytes);
    if (!Number.isFinite(hdd) || !Number.isFinite(flash)) {
      return undefined;
    }
    return hdd + flash;
  }

  /**
   * Returns the total number of CPU cores when the CPU facts are available.
   * The host facts report the number of CPU sockets (cpu_count) and the cores
   * of a single socket (cpu_cores), so a host with two 24-core CPUs has 48.
   */
  getTotalCpuCores(host?: HostFactsCapacitySource): number | undefined {
    const sockets = Number(host?.cpu_count);
    const coresPerSocket = Number(host?.cpu_cores);
    if (!Number.isFinite(sockets) || !Number.isFinite(coresPerSocket)) {
      return undefined;
    }
    return sockets * coresPerSocket;
  }

  getDisable<TAction extends string>(
    action: TAction,
    selection: CdTableSelection,
    orchStatus: OrchestratorStatus | undefined,
    actionOrchFeatures: Record<TAction, OrchestratorFeature[]>,
    nonOrchHostMessage: string,
    requireSingleSelectionActions: TAction[]
  ): boolean | string {
    if (requireSingleSelectionActions.includes(action)) {
      if (!selection?.hasSingleSelection) {
        return true;
      }
      if (!_.every(selection.selected, 'sources.orchestrator')) {
        return nonOrchHostMessage;
      }
    }

    return this.orchService.getTableActionDisableDesc(
      orchStatus as OrchestratorStatus,
      actionOrchFeatures[action]
    );
  }

  /**
   * Returns whether host facts are available from the orchestrator.
   */
  checkHostsFactsAvailable(orchStatus: OrchestratorStatus) {
    return !!orchStatus?.features?.get_facts?.available;
  }
}
