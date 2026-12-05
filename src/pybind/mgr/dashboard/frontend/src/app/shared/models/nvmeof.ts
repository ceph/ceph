import { CephServiceSpec } from './service.interface';

export interface NvmeofGateway {
  version: string;
  name: string;
  group: string;
  addr: string;
  port: string;
  load_balancing_group: string;
  spdk_version: string;
}

export interface NvmeofSubsystem {
  nqn: string;
  serial_number: string;
  model_number: string;
  min_cntlid: number;
  max_cntlid: number;
  namespace_count: number;
  subtype: string;
  max_namespaces: number;
  allow_any_host?: boolean;
  enable_ha?: boolean;
  gw_group?: string;
  initiator_count?: number;
  has_dhchap_key: boolean;
  network_mask?: string[];
  use_group_config_network_masks?: boolean;
}

export interface NvmeofSubsystemData extends NvmeofSubsystem {
  auth?: string;
  hosts?: number;
}

export interface NvmeofSubsystemInitiator {
  nqn: string;
  use_dhchap?: boolean;
}

export interface NvmeofListener {
  host_name: string;
  trtype: string;
  traddr: string;
  adrfam: number; // 0: IPv4, 1: IPv6
  trsvcid: number; // 4420
  id?: number; // for table
  full_addr?: string; // for table
}

export interface NvmeofSubsystemNamespace {
  nsid: number;
  uuid: string;
  bdev_name: string;
  rbd_image_name: string;
  rbd_pool_name: string;
  rados_namespace_name?: string; // empty string or absent means default RADOS namespace
  load_balancing_group: number;
  rbd_image_size: number | string;
  block_size: number;
  rw_ios_per_second: number | string;
  rw_mbytes_per_second: number | string;
  r_mbytes_per_second: number | string;
  w_mbytes_per_second: number | string;
  subsystem_nqn?: string; // Field from JSON (mapped from ns_subsystem_nqn if needed)
}

export type RadosNamespace = {
  namespace: string;
  num_images: number;
};

export interface NvmeofGatewayGroup extends CephServiceSpec {
  name: string;
  gatewayCount: {
    running: number;
    error: number;
  };
  subSystemCount: number;
  nodeCount: number;
}

export enum NvmeofSubsystemAuthType {
  NO_AUTH = 'No authentication',
  UNIDIRECTIONAL = 'Unidirectional',
  BIDIRECTIONAL = 'Bi-directional'
}

export enum NvmeofGatewayNodeMode {
  SELECTOR = 'selector',
  DETAILS = 'details'
}

export enum AUTHENTICATION {
  Unidirectional = 'unidirectional',
  Bidirectional = 'bidirectional',
  None = 'none'
}

export const ALLOW_ALL_HOST = '*';
export const NO_AUTH = 'No authentication';

export const HOST_TYPE = {
  ALL: 'all',
  SPECIFIC: 'specific'
};

export interface ListenerItem {
  content: string;
  addr: string;
}

export type NvmeofInitiatorsResponse =
  NvmeofSubsystemInitiator[] | { hosts?: NvmeofSubsystemInitiator[] };

export function normalizeInitiators(
  initiators: NvmeofInitiatorsResponse
): NvmeofSubsystemInitiator[] {
  if (initiators && 'hosts' in initiators && Array.isArray(initiators.hosts)) {
    return initiators.hosts;
  }
  if (Array.isArray(initiators)) {
    return initiators;
  }
  return [];
}

/**
 * When `allow_any_host` is true, the subsystem allows all hosts unless specific
 * (non-wildcard) initiators are present, indicating the wildcard was removed and
 * access is now restricted.
 */
export function isSubsystemAllowAllHosts(
  subsystem: Pick<NvmeofSubsystem, 'allow_any_host'> | null | undefined,
  initiators: NvmeofInitiatorsResponse
): boolean {
  if (!subsystem?.allow_any_host) {
    return false;
  }
  const hostsList = normalizeInitiators(initiators);
  return hostsList.length === 0 || hostsList.some((initiator) => initiator.nqn === ALLOW_ALL_HOST);
}

/**
 * Determines the authentication status of a subsystem based on PSK and initiators.
 * Can be reused across subsystem pages.
 */
export function getSubsystemAuthStatus(
  subsystem: NvmeofSubsystem,
  _initiators: NvmeofInitiatorsResponse
): string {
  // Import enum value strings to avoid circular dependency
  const UNIDIRECTIONAL = 'Unidirectional';
  const BIDIRECTIONAL = 'Bi-directional';

  let auth = NO_AUTH;

  const hostsList = normalizeInitiators(_initiators);
  const hostHasDhchapKey = hostsList.some((host) => !!host.use_dhchap);

  if (hostHasDhchapKey) {
    auth = UNIDIRECTIONAL;
  }

  if (subsystem.has_dhchap_key && hostHasDhchapKey) {
    auth = BIDIRECTIONAL;
  }

  return auth;
}

// Form control names for NvmeofNamespacesFormComponent
export enum NsFormField {
  POOL = 'pool',
  SUBSYSTEM = 'subsystem',
  IMAGE_SIZE = 'image_size',
  NS_COUNT = 'nsCount',
  RBD_IMAGE_CREATION = 'rbd_image_creation',
  RBD_IMAGE_NAME = 'rbd_image_name',
  NAMESPACE_SIZE = 'namespace_size',
  HOST_ACCESS = 'host_access',
  INITIATORS = 'initiators'
}

export enum RbdImageCreation {
  GATEWAY_PROVISIONED = 'gateway_provisioned',
  EXTERNALLY_MANAGED = 'externally_managed'
}

export enum LISTENER_MODE {
  AUTO_FETCH = 'auto-fetch',
  MANUAL = 'manual'
}

export type NvmeofNamespaceListResponse =
  NvmeofSubsystemNamespace[] | { namespaces: NvmeofSubsystemNamespace[] };

export type NvmeofInitiatorCandidate = {
  content: string;
  selected: boolean;
};

export type HostStepType = {
  addedHosts: Array<string>;
  hostname: string;
  hostType: string;
};

export type AuthStepType = {
  authType: AUTHENTICATION;
  subsystemDchapKey: string;
  hostDchapKeyList: Array<{
    dhchap_key: string;
    host_nqn: string;
  }>;
};

export type DetailsStepType = {
  nqn: string;
  listeners: Array<string>;
  listenerMode?: string;
  subnetMask?: string;
  useGroupNetworkMask?: boolean;
  groupNetworkMasks?: string[];
};
