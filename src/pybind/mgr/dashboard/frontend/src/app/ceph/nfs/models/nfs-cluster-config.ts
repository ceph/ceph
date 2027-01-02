import { NFSBackend } from './nfs.model';

export type NFSClusterStatus = 'Running' | 'Degraded' | 'Stopped' | 'Error' | 'Unknown';

/** Shared by cluster list tags and resource overview status icons. */
export const NFS_CLUSTER_STATUS_MAP: Record<
  NFSClusterStatus,
  { class: string; status: 'success' | 'warning' | 'danger' | 'info' }
> = {
  Running: { class: 'tag-success', status: 'success' },
  Degraded: { class: 'tag-warning', status: 'warning' },
  Stopped: { class: 'tag-danger', status: 'danger' },
  Error: { class: 'tag-danger', status: 'danger' },
  Unknown: { class: 'tag-dark', status: 'info' }
};

/**
 * Derives the cluster status from its backend daemons.
 * Labels match the NFS cluster list and other service status tags.
 * - Unknown  : no backend daemons reported
 * - Running  : every daemon is in 'running' state
 * - Degraded : at least one (but not all) daemon is running
 * - Stopped  : no daemon is running
 */
export function getClusterStatus(backends: NFSBackend[] = []): NFSClusterStatus {
  if (!backends.length) {
    return 'Unknown';
  }
  const running = backends.filter((b) => b.status?.toLowerCase() === 'running').length;
  if (running === backends.length) {
    return 'Running';
  }
  if (running > 0) {
    return 'Degraded';
  }
  return 'Stopped';
}

export function formatNfsProtocol(enableNfsv3?: boolean): string {
  return enableNfsv3 ? $localize`NFSv3, NFSv4` : $localize`NFSv4`;
}

/** QoS config: *_control = backend read; enable_qos/ops = form; enable_bw/disable_* = API write */
export interface NFSBwIopConfig {
  cluster_id?: string;
  qos_type?: string;
  max_export_write_bw?: number;
  max_export_read_bw?: number;
  max_client_write_bw?: number;
  max_client_read_bw?: number;
  max_export_combined_bw?: number;
  max_client_combined_bw?: number;
  disable_qos?: boolean; // write
  enable_qos?: boolean; // form
  enable_bw?: boolean; // write
  enable_bw_control?: boolean; // read
  combined_rw_bw_control?: boolean;
  pseudo_path?: string;
  max_export_iops?: number;
  max_client_iops?: number;
  disable_ops?: boolean; // write
  enable_ops?: boolean; // form / write
  enable_iops_control?: boolean; // read
}

export enum QOSType {
  PerShare = 'PerShare',
  PerClient = 'PerClient',
  PerSharePerClient = 'PerShare_PerClient'
}

export interface QOSTypeItem {
  key: string;
  value: string;
  help: string;
}

export enum NfsType {
  export = 'export',
  cluster = 'cluster'
}

export enum RateLimitType {
  Bandwidth = 'bandwidth',
  Iops = 'iops'
}

export const BW_UNITS: string[] = ['KiB/s', 'MiB/s', 'GiB/s'];

export const DEFAULT_BW_UNIT = 'MiB/s';

export const UNIT_TO_BYTES: { [key: string]: number } = {
  'KiB/s': 1024,
  'MiB/s': 1024 ** 2,
  'GiB/s': 1024 ** 3
};

export const MIN_BW_BYTES = 128 * 1024;

export const MAX_BW_BYTES = 100 * 1024 ** 3;
