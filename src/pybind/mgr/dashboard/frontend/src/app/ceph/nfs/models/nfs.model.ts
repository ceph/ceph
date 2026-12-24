import { IngressMode } from '../nfs.constant';
import type { NFSBwIopConfig } from './nfs-cluster-config';

export interface NFSBackend {
  hostname: string;
  ip: string;
  port?: number;
  monitoring_port?: number;
  rdma_port?: number;
  status?: string;
}

export type NFSHostPattern = string | { pattern: string; pattern_type?: string };

export interface NFSClusterPlacement {
  hosts?: string[];
  count?: number;
  label?: string;
  host_pattern?: NFSHostPattern;
}

export interface NFSCluster {
  name: string;
  virtual_ip: string | null;
  port?: number;
  backend: NFSBackend[];
  enable_nfsv3?: boolean;
  placement: NFSClusterPlacement;
  networks?: string[];
  bind_addrs?: NFSBindAddr[];
  enable_rdma?: boolean;
  deployment_type?: string;
  ingress_mode?: IngressMode;
  ingress_placement?: NFSClusterPlacement;
  monitor_port?: number;
  monitoring_port?: number;
  rdma_port?: number;
  error?: string;
}

export interface NFSClusterOption {
  cluster_id: string;
  enable_rdma?: boolean;
}

export interface NFSShare {
  cluster_id?: string;
  export_id?: number;
  path?: string;
  pseudo?: string | null;
  fsal?: NfsFsal;
}

export interface NfsClient {
  addresses: string | string[];
  access_type: string;
  squash: string;
}

export interface NfsFsal {
  name: string;
  user_id?: string;
  fs_name?: string;
  sec_label_xattr?: string | null;
}

export interface NfsFormModel {
  cluster_id?: string;
  export_id?: number;
  path?: string;
  pseudo?: string | null;
  access_type?: string;
  squash?: string;
  security_label?: boolean;
  clients: NfsClient[];
  fsal: NfsFsal;
  protocols?: number[];
  transports?: string[];
  protocolNfsv3?: boolean;
  protocolNfsv4?: boolean;
  transportTCP?: boolean;
  transportUDP?: boolean;
  transportRDMA?: boolean;
  sec_label_xattr?: string;
  rgw_export_type?: string;
  subvolume?: string;
  subvolume_group?: string;
  rateLimit?: NFSBwIopConfig;
}

export interface NFSBindAddr {
  hostname: string;
  ip: string;
}

export interface NFSClusterPayload {
  cluster_id: string;
  port?: number;
  placement?: NFSClusterPlacement;
  networks?: string[];
  bind_addrs?: NFSBindAddr[];
  ingress?: boolean;
  virtual_ip?: string;
  ingress_mode?: IngressMode;
  ingress_placement?: NFSClusterPlacement;
  enable_nfsv3?: boolean;
  enable_rdma?: boolean;
  rdma_port?: number;
  monitoring_port?: number;
}
