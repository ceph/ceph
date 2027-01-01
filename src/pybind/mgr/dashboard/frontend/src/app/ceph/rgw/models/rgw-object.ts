export interface RgwObject {
  key: string;
  size: number;
  last_modified: string;
  etag: string;
  storage_class: string;
}

// 'folder' groups the keys by '/' and lets the user browse them like folders,
// 'flat' lists every key of the bucket.
export const RGW_OBJECT_VIEW_MODE = { folder: 'folder', flat: 'flat' } as const;
export type RgwObjectViewMode = (typeof RGW_OBJECT_VIEW_MODE)[keyof typeof RGW_OBJECT_VIEW_MODE];
export const RGW_OBJECT_FOLDER_DELIMITER = '/';
export const RGW_OBJECT_FOLDER_PARAM = 'folder';

export const RGW_OBJECT_ROW_TYPE = { file: 'file', folder: 'folder' } as const;
export type RgwObjectRowType = (typeof RGW_OBJECT_ROW_TYPE)[keyof typeof RGW_OBJECT_ROW_TYPE];

export interface RgwObjectRow {
  key: string;
  name: string;
  type: RgwObjectRowType;
  size: number | null;
  last_modified: string | null;
  storage_class: string;
}

export interface RgwObjectListResponse {
  objects: RgwObject[];
  common_prefixes: string[];
  is_truncated: boolean;
  key_count: number;
  prefix: string;
  next_continuation_token: string;
  // Objects of the whole bucket according to the bucket statistics.
  bucket_num_objects?: number;
}

export interface RgwObjectListParams {
  prefix?: string;
  delimiter?: string;
  max_keys?: number;
  continuation_token?: string;
  daemon_name?: string;
}
