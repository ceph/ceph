import { MirroringSyncStatus } from '../enum/cephfs-mirroring-sync-status.enum';

export interface MountData {
  clusterFSID: string;
  fsName: string;
  path: string;
}

export const PERMISSION_NAMES = {
  READ: 'read',
  WRITE: 'write',
  SNAPSHOT: 'snapshot',
  QUOTA: 'quota',
  ROOTSQUASH: 'rootSquash'
} as const;

interface RemoteInfo {
  client_name: string;
  cluster_name: string;
  fs_name: string;
  fsid?: string;
  mon_host?: string;
}

interface PeerStats {
  failure_count: number;
  recovery_count: number;
}

export interface Peer {
  uuid: string;
  remote: RemoteInfo;
  stats: PeerStats;
}

export interface Filesystem {
  filesystem_id: number;
  name: string;
  directory_count: number;
  peers: Peer[];
  id: string;
}

export interface Daemon {
  daemon_id: number;
  filesystems: Filesystem[];
}

export interface MirroringRow {
  remote_site_name: string;
  fs_name: string;
  local_fs_name?: string;
  client_name: string;
  directory_count: number;
  filesystem_id?: number;
  peer_uuid?: string;
  peerId?: string;
  failure_count?: number;
  recovery_count?: number;
  sync_status?: MirroringSyncStatus;
  sync_status_label?: string;
  id?: string;
  bytes_replicated?: string;
  last_sync?: string;
}

type CephfsPool = {
  pool: string;
  used: number;
};

export type CephfsDetail = {
  id: number;
  mdsmap: {
    info: Record<string, any>;
    fs_name: string;
    enabled: boolean;
    [key: string]: any;
  };
  mirror_info?: {
    peers?: Record<string, string>;
  };
  cephfs: {
    id: number;
    name: string;
    pools: CephfsPool[];
    flags?: {
      enabled?: boolean;
    };
    mirror_info?: {
      peers?: Record<string, unknown>;
    };
  };
};

interface MirrorPeerListEntry {
  client_name: string;
  site_name: string;
  fs_name: string;
}

export type MirrorPeerList = Record<string, MirrorPeerListEntry>;

interface MirrorSyncProgress {
  state?: string;
  duration?: string;
}

interface MirrorSyncSnapBytes {
  sync_bytes?: string;
  total_bytes?: string;
  sync_percent?: string;
}

interface MirrorSyncSnapFiles {
  sync_files?: number;
  total_files?: number;
  sync_percent?: string;
}

interface MirrorCurrentSyncingSnap {
  id?: number;
  name: string;
  'sync-mode'?: string;
  avg_read_throughput_bytes?: string;
  avg_write_throughput_bytes?: string;
  crawl?: MirrorSyncProgress;
  datasync_queue_wait?: MirrorSyncProgress;
  bytes?: MirrorSyncSnapBytes;
  files?: MirrorSyncSnapFiles;
  eta?: string;
}

interface MirrorLastSyncedSnap {
  id?: number;
  name?: string;
  crawl_duration?: string;
  datasync_queue_wait_duration?: string;
  sync_duration?: string;
  sync_time_stamp?: number | string;
  sync_bytes?: number | string;
  sync_files?: number;
}

export interface MirrorDirStatus {
  state?: string;
  last_synced_snap?: MirrorLastSyncedSnap;
  current_syncing_snap?: MirrorCurrentSyncingSnap;
  current_sync_snap?: MirrorCurrentSyncingSnap;
  snaps_synced?: number;
  snaps_deleted?: number;
  snaps_renamed?: number;
  metrics_updated_at?: number | string;
}

interface MirrorDirMetrics {
  peer?: Record<string, MirrorDirStatus>;
}

type MirrorStatusMetrics = Record<string, MirrorDirMetrics>;

export interface MirrorStatusResponse {
  metrics?: MirrorStatusMetrics;
}

export function hasPendingReplication(
  status: MirrorStatusResponse | null | undefined,
  peerUuid?: string
): boolean {
  if (!status?.metrics || !peerUuid) {
    return false;
  }
  return Object.values(status.metrics).some((dirMetric) => {
    const metric = dirMetric?.peer?.[peerUuid];
    return metric?.state === MirroringSyncStatus.SYNCING || !!metric?.current_syncing_snap;
  });
}

export type MirrorCheckpointStatus = 'created' | 'complete' | 'failed' | 'unknown';

export interface MirrorCheckpoint {
  snap_id: number;
  snap_name: string;
  status: MirrorCheckpointStatus;
  created_at: string;
  updated_at: string;
  error_msg?: string;
}

export interface MirrorCheckpointListResponse {
  dir_root: string;
  checkpoints: MirrorCheckpoint[];
}

export interface MirrorCheckpointMutationResponse {
  status: string;
  message: string;
  dir_root: string;
  snap_id?: number;
  snap_name?: string;
  checkpoint_status?: string;
}

export interface DaemonOverviewInfo {
  mirrorPaths: number;
  failures: number;
  siteName: string;
  destinationFsName: string;
  fsid: string;
  monitorEndpoint: string;
  peerUuid?: string;
}

interface MirroringFsOverviewStats {
  mirrorPaths: number;
  syncingPaths: number;
  failures: number;
}

interface MirroringFsDestinationCluster {
  siteName: string;
  destinationFsName: string;
  fsid: string;
  monitorEndpoint: string;
}

export interface MirroringFsSyncInfo {
  bytesSynced: string;
  path: string;
  snapName: string;
  syncedAt: number | null;
}

export interface MirroringFsOverviewData {
  fsName: string;
  stats: MirroringFsOverviewStats;
  destination: MirroringFsDestinationCluster;
  sync: MirroringFsSyncInfo;
}

export interface BootstrapTokenResponse {
  token?: string;
  data?: string;
}

export const CONFIRM_DISABLE = $localize`Confirm disable`;
export const CONFIRM_DISABLE_MESSAGE = $localize`Replication to the destination cluster will stop for this filesystem. Existing replicated data will remain available unless deleted but will no longer stay synchronized.`;

export const CLIENT_PREFIX = 'client.';
export const MAX_TYPEAHEAD_SUGGESTIONS = 10;
export const VALID_USERNAME_PATTERN = /[^a-zA-Z0-9_-]/;

export type CephfsMirroringSetupEvent = {
  filesystem: string;
};
