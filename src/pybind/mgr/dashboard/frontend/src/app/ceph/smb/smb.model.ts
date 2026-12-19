import { CephServicePlacement } from '~/app/shared/models/service.interface';
import { USER } from '~/app/shared/constants/app.constants';

export interface SMBDebugLevel {
  samba?: string;
  ctdb?: string;
}

export interface SMBCluster {
  resource_type: typeof CLUSTER_RESOURCE;
  cluster_id: string;
  auth_mode: (typeof AUTHMODE)[keyof typeof AUTHMODE];
  domain_settings?: DomainSettings;
  user_group_settings?: JoinSource[];
  custom_dns?: string[];
  placement?: CephServicePlacement;
  clustering?: Clustering;
  public_addrs?: PublicAddress[];
  client_compat?: ClientCompat;
  debug_level?: SMBDebugLevel;
  count?: number;
}

export const DEBUG_LEVEL = {
  Error: 'ERROR',
  Warning: 'WARNING',
  Notice: 'NOTICE',
  Info: 'INFO',
  Debug: 'DEBUG'
} as const;

export type DebugLevel = (typeof DEBUG_LEVEL)[keyof typeof DEBUG_LEVEL];

/** Maps numeric Samba/CTDB levels to named tiers (matches mgr smb constants). */
export const DEBUG_LEVEL_TIERS: [DebugLevel, number, number][] = [
  [DEBUG_LEVEL.Error, 0, 0],
  [DEBUG_LEVEL.Warning, 1, 2],
  [DEBUG_LEVEL.Notice, 3, 4],
  [DEBUG_LEVEL.Info, 5, 8],
  [DEBUG_LEVEL.Debug, 9, 10]
];

/** One numeric option per tier (high end; matches backend name→number mapping). */
export const DEBUG_LEVEL_VALUES: string[] = DEBUG_LEVEL_TIERS.map(([, , high]) => String(high));

/** Resolve a numeric or named debug level to its display label. */
export function debugLevelLabel(value?: string | null): DebugLevel | string {
  if (!value) {
    return '';
  }
  const upper = value.toUpperCase();
  if ((Object.values(DEBUG_LEVEL) as string[]).includes(upper)) {
    return upper as DebugLevel;
  }
  if (/^\d+$/.test(value)) {
    const numeric = Number(value);
    for (const [name, low, high] of DEBUG_LEVEL_TIERS) {
      if (numeric >= low && numeric <= high) {
        return name;
      }
    }
  }
  return value;
}

export const CLIENT_COMPAT = {
  Default: 'default',
  MacOS: 'macos'
} as const;

export type ClientCompat = (typeof CLIENT_COMPAT)[keyof typeof CLIENT_COMPAT];

export interface ClusterRequestModel {
  cluster_resource: SMBCluster;
}

export interface ShareRequestModel {
  share_resource: SMBShare;
}

interface SMBCephfs {
  volume: string;
  path: string;
  subvolumegroup?: string;
  subvolume?: string;
  provider?: string;
  qos?: SMBShareQoS;
}

export interface SMBRgw {
  bucket: string;
  user_id?: string;
}

interface SMBShareLoginControl {
  name: string;
  access: 'read' | 'read-write' | 'none' | 'admin';
  category?: typeof USER | 'group';
}

export interface Filesystem {
  id: string;
  name: string;
}

export interface DomainSettings {
  realm?: string;
  join_sources?: JoinSource[];
}

export interface JoinSource {
  sourceType: string;
  ref: string;
}

export interface PublicAddress {
  address: string;
  destination?: string;
}

export const CLUSTERING = {
  Default: 'default',
  Always: 'always',
  Never: 'never'
};

export const RESOURCE = {
  ClusterResource: 'cluster_resource',
  Resource: 'resource'
};

export const AUTHMODE = {
  User: USER,
  ActiveDirectory: 'active-directory'
};

export const PLACEMENT = {
  host: 'hosts',
  label: 'label'
};

export interface SMBShareQoS {
  read_iops_limit?: number;
  write_iops_limit?: number;
  read_bw_limit?: number;
  write_bw_limit?: number;
  read_burst_mult?: number;
  write_burst_mult?: number;
}

export interface SMBShare {
  resource_type: string;
  cluster_id: string;
  share_id: string;
  cephfs?: SMBCephfs;
  rgw?: SMBRgw;
  intent?: string;
  name?: string;
  readonly?: boolean;
  browseable?: boolean;
  restrict_access?: boolean;
  login_control?: SMBShareLoginControl;
}

export interface SMBJoinAuth {
  resource_type: string;
  auth_id: string;
  auth: Auth;
  linked_to_cluster?: string;
}

export interface SMBUsersGroups {
  resource_type: string;
  users_groups_id: string;
  values: Value;
  linked_to_cluster?: string;
}

interface Auth {
  username: string;
  password: string;
}

export interface User {
  name: string;
  password: string;
}

export interface Group {
  name: string;
}

interface Value {
  users: User[];
  groups: Group[];
}

export type SMBResource = SMBCluster | SMBShare | SMBJoinAuth | SMBUsersGroups;

export const CLUSTER_RESOURCE = 'ceph.smb.cluster' as const;
export const SHARE_RESOURCE = 'ceph.smb.share' as const;
export const JOIN_AUTH_RESOURCE = 'ceph.smb.join.auth' as const;
export const USERSGROUPS_RESOURCE = 'ceph.smb.usersgroups' as const;

export const PROVIDER = 'samba-vfs';

type Clustering = 'default' | 'never' | 'always';
