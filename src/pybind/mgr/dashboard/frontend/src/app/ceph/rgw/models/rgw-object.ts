export interface RgwObject {
  key: string;
  size: number;
  last_modified: string;
  etag: string;
  storage_class: string;
}

export interface RgwObjectListResponse {
  objects: RgwObject[];
  common_prefixes: string[];
  is_truncated: boolean;
  key_count: number;
  prefix: string;
  next_continuation_token: string;
}

export interface RgwObjectListParams {
  prefix?: string;
  delimiter?: string;
  max_keys?: number;
  continuation_token?: string;
  daemon_name?: string;
}
