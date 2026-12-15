use std::collections::{HashMap, HashSet};
use std::ffi::{c_char, c_void, CStr, CString};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{
    ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::metadata::SqlInfoDataBuilder;
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionBeginTransactionRequest, ActionBeginTransactionResult, ActionEndTransactionRequest,
    CommandGetCatalogs, CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTableTypes,
    CommandGetTables, CommandStatementQuery, CommandStatementUpdate, ProstMessageExt, SqlInfo,
    SqlSupportedTransaction, TicketStatementQuery,
};
use arrow_flight::{
    Action, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse,
    Ticket,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::catalog::{
    CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    AlterTableOperation, ColumnOption, DataType as SqlDataType, ObjectName, ObjectType,
    RenameTableNameKind, SchemaName, SetExpr, Statement, TableFactor, TableWithJoins,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use futures::{stream, Stream, TryStreamExt};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, TableMetadata, Type};
use prost::Message;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::cls::{
    principal_matches, reject_denied_columns_in_query, resolve_effective_cls,
    types_compatible_for_mask, validate_masking_policy_expr, GrantEffect, MaskingPolicyDef,
    TableClsPolicy,
};
use crate::stream::{caller_to_cls_ctx, StreamFlightHandler, StreamRuntimeConfig};

// ============================================================================
// FFI Structs matching rgw_iceberg_ffi.h
// ============================================================================

#[repr(C)]
#[derive(Copy, Clone)]
pub struct RgwIcebergCatalogCallbacks {
    pub user_data: *mut c_void,
    pub authenticate: Option<
        unsafe extern "C" fn(
            user_data: *mut c_void,
            auth_header: *const c_char,
            x_amz_date: *const c_char,
            x_amz_security_token: *const c_char,
            x_amz_content_sha256: *const c_char,
            authority: *const c_char,
            grpc_path: *const c_char,
            out_caller_json: *mut *mut c_char,
            out_err_msg: *mut *mut c_char,
        ) -> i32,
    >,
    pub catalog_call: Option<
        unsafe extern "C" fn(
            user_data: *mut c_void,
            caller_json: *const c_char,
            action: *const c_char,
            req_json: *const c_char,
            out_resp_json: *mut *mut c_char,
            out_err_msg: *mut *mut c_char,
        ) -> i32,
    >,
    pub free_cb_string: Option<unsafe extern "C" fn(s: *mut c_char)>,
    pub stream_call: Option<
        unsafe extern "C" fn(
            user_data: *mut c_void,
            caller_json: *const c_char,
            action: *const c_char,
            req_json: *const c_char,
            req_bin: *const u8,
            req_bin_len: usize,
            out_resp_json: *mut *mut c_char,
            out_resp_bin: *mut *mut u8,
            out_resp_bin_len: *mut usize,
            out_err_msg: *mut *mut c_char,
        ) -> i32,
    >,
    pub free_cb_bytes: Option<unsafe extern "C" fn(p: *mut c_void)>,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct RgwStreamFlightConfig {
    pub io_threads: u32,
    pub ipc_compression: *const c_char,
    pub max_append_bytes: u64,
    pub read_task_bytes: u64,
    pub feed_poll_ms: u32,
    pub feed_heartbeat_secs: u32,
    pub ticket_hmac_key: *const c_char,
}

unsafe impl Send for RgwIcebergCatalogCallbacks {}
unsafe impl Sync for RgwIcebergCatalogCallbacks {}

// ============================================================================
// Backend Trait & DTOs (enables both FFI production & in-process testing)
// ============================================================================

#[derive(Debug, Clone, Default)]
pub struct AuthHeaders {
    pub authorization: String,
    pub x_amz_date: String,
    pub x_amz_security_token: String,
    pub x_amz_content_sha256: String,
    pub authority: String,
    pub grpc_path: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CallerInfo {
    pub raw_json: String,
    pub account_id: String,
    pub principal: String,
    #[serde(default)]
    pub tenant: String,
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub is_root: bool,
    #[serde(default)]
    pub is_admin: bool,
    #[serde(default)]
    pub has_account: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TbEntry {
    pub name: String,
    pub arn: String,
    #[serde(default)]
    pub table_bucket_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NsEntry {
    pub levels: Vec<String>,
    #[serde(default)]
    pub namespace_id: String,
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TblSummary {
    pub ns_levels: Vec<String>,
    pub name: String,
    #[serde(default)]
    pub table_arn: String,
    #[serde(default)]
    pub warehouse_location: String,
    #[serde(default)]
    pub metadata_location: String,
    #[serde(default)]
    pub format: String,
    #[serde(default)]
    pub format_version: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoadedTable {
    pub metadata_location: String,
    pub metadata_json: String,
    #[serde(default)]
    pub table_arn: String,
    #[serde(default)]
    pub warehouse_location: String,
    #[serde(default)]
    pub owner_account_id: String,
    #[serde(default)]
    pub cls_policy_json: String,
    #[serde(default)]
    pub masking_policies: Vec<MaskingPolicyDef>,
}

#[async_trait::async_trait]
pub trait CatalogBackend: Send + Sync + 'static {
    async fn authenticate(&self, hdrs: AuthHeaders) -> Result<CallerInfo, Status>;
    async fn mint_flight_token(&self, caller: &CallerInfo) -> Result<String, Status>;
    async fn list_table_buckets(&self, caller: &CallerInfo) -> Result<Vec<TbEntry>, Status>;
    async fn get_table_bucket(&self, caller: &CallerInfo, tb_ref: &str) -> Result<TbEntry, Status>;
    async fn list_namespaces(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
    ) -> Result<Vec<NsEntry>, Status>;
    async fn create_namespace(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        levels: &[String],
        props: &HashMap<String, String>,
    ) -> Result<(), Status>;
    async fn drop_namespace(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        levels: &[String],
    ) -> Result<(), Status>;
    async fn list_tables(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: Option<&[String]>,
    ) -> Result<Vec<TblSummary>, Status>;
    async fn load_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
    ) -> Result<LoadedTable, Status>;
    async fn create_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        create_req_json: &str,
    ) -> Result<(), Status>;
    async fn commit_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
        commit_req_json: &str,
    ) -> Result<(), Status>;
    async fn commit_transaction(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        changes_json: &str,
    ) -> Result<(), Status>;
    async fn drop_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
    ) -> Result<(), Status>;
    async fn rename_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        src_ns: &[String],
        src_name: &str,
        dst_ns: &[String],
        dst_name: &str,
    ) -> Result<(), Status>;

    // Column-Level Security (CLS) & Masking Policy operations
    async fn put_table_cls(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
        cls_policy_json: &str,
        required_masking_policy_keys: &[String],
    ) -> Result<(), Status>;

    async fn create_masking_policy(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        def: &MaskingPolicyDef,
        or_replace: bool,
        if_not_exists: bool,
    ) -> Result<(), Status>;

    async fn alter_masking_policy(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
        body_expr: &str,
    ) -> Result<(), Status>;

    async fn drop_masking_policy(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
        if_exists: bool,
    ) -> Result<(), Status>;

    async fn list_masking_policies(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: Option<&[String]>,
    ) -> Result<Vec<MaskingPolicyDef>, Status>;

    /// Scan table rows (Parquet + unflushed tail) with CLS pruning & column masking
    /// already applied for ADBC Flight SQL `SELECT` queries.
    async fn scan_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status>;
}

// ============================================================================
// FFI Catalog Backend
// ============================================================================

pub struct FfiCatalogBackend {
    pub cbs: RgwIcebergCatalogCallbacks,
    pub stream_cfg: StreamRuntimeConfig,
}

impl FfiCatalogBackend {
    fn take_cb_string(&self, p: *mut c_char) -> Option<String> {
        if p.is_null() {
            return None;
        }
        let s = unsafe { CStr::from_ptr(p).to_string_lossy().into_owned() };
        if let Some(free_fn) = self.cbs.free_cb_string {
            unsafe { free_fn(p) };
        }
        Some(s)
    }

    pub fn stream_call_sync(
        &self,
        caller: &CallerInfo,
        action: &str,
        req_json: &str,
        req_bin: &[u8],
    ) -> Result<(String, Vec<u8>), Status> {
        let cb = self
            .cbs
            .stream_call
            .ok_or_else(|| Status::unimplemented("stream_call callback not wired"))?;
        let c_caller = CString::new(caller.raw_json.as_str())
            .map_err(|_| Status::internal("invalid caller json"))?;
        let c_action = CString::new(action).map_err(|_| Status::internal("invalid stream action"))?;
        let c_req = CString::new(req_json).map_err(|_| Status::invalid_argument("invalid stream req json"))?;
        let mut out_resp: *mut c_char = std::ptr::null_mut();
        let mut out_bin: *mut u8 = std::ptr::null_mut();
        let mut out_bin_len: usize = 0;
        let mut out_err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            cb(
                self.cbs.user_data,
                c_caller.as_ptr(),
                c_action.as_ptr(),
                c_req.as_ptr(),
                if req_bin.is_empty() { std::ptr::null() } else { req_bin.as_ptr() },
                req_bin.len(),
                &mut out_resp,
                &mut out_bin,
                &mut out_bin_len,
                &mut out_err,
            )
        };
        let resp_json = self.take_cb_string(out_resp).unwrap_or_default();
        let err_msg = self.take_cb_string(out_err).unwrap_or_default();
        let resp_bin = if !out_bin.is_null() && out_bin_len > 0 {
            let v = unsafe { std::slice::from_raw_parts(out_bin, out_bin_len).to_vec() };
            if let Some(free_b) = self.cbs.free_cb_bytes {
                unsafe { free_b(out_bin as *mut c_void) };
            }
            v
        } else {
            if !out_bin.is_null() {
                if let Some(free_b) = self.cbs.free_cb_bytes {
                    unsafe { free_b(out_bin as *mut c_void) };
                }
            }
            Vec::new()
        };
        if rc == 0 {
            Ok((resp_json, resp_bin))
        } else {
            let msg = if err_msg.is_empty() {
                format!("stream action '{action}' failed with gRPC code {rc}")
            } else {
                err_msg
            };
            Err(crate::stream::grpc_code_to_status(rc, msg))
        }
    }

    fn map_http_err(code: i32, msg: String) -> Status {
        match code {
            400 => Status::invalid_argument(msg),
            401 => Status::unauthenticated(msg),
            403 => Status::permission_denied(msg),
            404 => Status::not_found(msg),
            409 => Status::already_exists(msg),
            501 => Status::unimplemented(msg),
            503 => Status::unavailable(msg),
            _ => Status::internal(msg),
        }
    }

    fn call_sync(
        &self,
        caller_json: &str,
        action: &str,
        req_json: &str,
    ) -> Result<String, Status> {
        let cb = self
            .cbs
            .catalog_call
            .ok_or_else(|| Status::internal("catalog_call callback not wired"))?;
        let c_caller = CString::new(caller_json)
            .map_err(|_| Status::internal("invalid caller json"))?;
        let c_action = CString::new(action).map_err(|_| Status::internal("invalid action"))?;
        let c_req = CString::new(req_json).map_err(|_| Status::invalid_argument("invalid json"))?;
        let mut out_resp: *mut c_char = std::ptr::null_mut();
        let mut out_err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            cb(
                self.cbs.user_data,
                c_caller.as_ptr(),
                c_action.as_ptr(),
                c_req.as_ptr(),
                &mut out_resp,
                &mut out_err,
            )
        };
        let resp = self.take_cb_string(out_resp).unwrap_or_default();
        let err = self.take_cb_string(out_err).unwrap_or_default();
        if rc == 0 || (200..300).contains(&rc) {
            Ok(resp)
        } else {
            Err(Self::map_http_err(
                rc,
                if err.is_empty() {
                    format!("catalog action '{action}' failed with status {rc}")
                } else {
                    err
                },
            ))
        }
    }
}

#[async_trait::async_trait]
impl CatalogBackend for FfiCatalogBackend {
    async fn authenticate(&self, hdrs: AuthHeaders) -> Result<CallerInfo, Status> {
        let cb = self
            .cbs
            .authenticate
            .ok_or_else(|| Status::unauthenticated("authenticate callback not wired"))?;
        let c_auth = CString::new(hdrs.authorization).unwrap_or_default();
        let c_date = CString::new(hdrs.x_amz_date).unwrap_or_default();
        let c_tok = CString::new(hdrs.x_amz_security_token).unwrap_or_default();
        let c_sha = CString::new(hdrs.x_amz_content_sha256).unwrap_or_default();
        let c_host = CString::new(hdrs.authority).unwrap_or_default();
        let c_path = CString::new(hdrs.grpc_path).unwrap_or_default();
        let mut out_caller: *mut c_char = std::ptr::null_mut();
        let mut out_err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            cb(
                self.cbs.user_data,
                c_auth.as_ptr(),
                c_date.as_ptr(),
                c_tok.as_ptr(),
                c_sha.as_ptr(),
                c_host.as_ptr(),
                c_path.as_ptr(),
                &mut out_caller,
                &mut out_err,
            )
        };
        let caller_str = self.take_cb_string(out_caller).unwrap_or_default();
        let err_str = self.take_cb_string(out_err).unwrap_or_default();
        if rc != 0 {
            return Err(Status::unauthenticated(if err_str.is_empty() {
                "Flight SQL authentication failed".to_string()
            } else {
                err_str
            }));
        }
        let val: serde_json::Value = serde_json::from_str(&caller_str)
            .map_err(|e| Status::internal(format!("Bad caller JSON from RGW: {e}")))?;
        Ok(CallerInfo {
            account_id: val["account_id"].as_str().unwrap_or_default().to_string(),
            principal: val["principal"].as_str().unwrap_or_default().to_string(),
            tenant: val["tenant"].as_str().unwrap_or_default().to_string(),
            user_id: val["user_id"].as_str().unwrap_or_default().to_string(),
            is_root: val["is_root"].as_bool().unwrap_or(false),
            is_admin: val["is_admin"].as_bool().unwrap_or(false),
            has_account: val["has_account"].as_bool().unwrap_or(false),
            raw_json: caller_str,
        })
    }

    async fn mint_flight_token(&self, caller: &CallerInfo) -> Result<String, Status> {
        let resp = self.call_sync(&caller.raw_json, "mint_flight_token", "{}")?;
        let val: serde_json::Value =
            serde_json::from_str(&resp).map_err(|e| Status::internal(e.to_string()))?;
        val["access_token"]
            .as_str()
            .map(|s| s.to_string())
            .ok_or_else(|| Status::internal("missing access_token in mint_flight_token"))
    }

    async fn list_table_buckets(&self, caller: &CallerInfo) -> Result<Vec<TbEntry>, Status> {
        let resp = self.call_sync(&caller.raw_json, "list_table_buckets", "{}")?;
        #[derive(Deserialize)]
        struct Wrap {
            #[serde(default)]
            table_buckets: Vec<TbEntry>,
        }
        let w: Wrap = serde_json::from_str(&resp).map_err(|e| Status::internal(e.to_string()))?;
        Ok(w.table_buckets)
    }

    async fn get_table_bucket(&self, caller: &CallerInfo, tb_ref: &str) -> Result<TbEntry, Status> {
        let req = serde_json::json!({"table_bucket": tb_ref}).to_string();
        let resp = self.call_sync(&caller.raw_json, "get_table_bucket", &req)?;
        serde_json::from_str(&resp).map_err(|e| Status::internal(e.to_string()))
    }

    async fn list_namespaces(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
    ) -> Result<Vec<NsEntry>, Status> {
        let req = serde_json::json!({"table_bucket": tb_ref}).to_string();
        let resp = self.call_sync(&caller.raw_json, "list_namespaces", &req)?;
        #[derive(Deserialize)]
        struct Wrap {
            #[serde(default)]
            namespaces: Vec<NsEntry>,
        }
        let w: Wrap = serde_json::from_str(&resp).map_err(|e| Status::internal(e.to_string()))?;
        Ok(w.namespaces)
    }

    async fn create_namespace(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        levels: &[String],
        props: &HashMap<String, String>,
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "namespace": levels,
            "properties": props,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "create_namespace", &req)?;
        Ok(())
    }

    async fn drop_namespace(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        levels: &[String],
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "namespace": levels,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "drop_namespace", &req)?;
        Ok(())
    }

    async fn list_tables(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: Option<&[String]>,
    ) -> Result<Vec<TblSummary>, Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "namespace": ns_levels,
        })
        .to_string();
        let resp = self.call_sync(&caller.raw_json, "list_tables", &req)?;
        #[derive(Deserialize)]
        struct Wrap {
            #[serde(default)]
            tables: Vec<TblSummary>,
        }
        let w: Wrap = serde_json::from_str(&resp).map_err(|e| Status::internal(e.to_string()))?;
        Ok(w.tables)
    }

    async fn load_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
    ) -> Result<LoadedTable, Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "namespace": ns_levels,
            "name": name,
        })
        .to_string();
        let resp = self.call_sync(&caller.raw_json, "load_table", &req)?;
        serde_json::from_str(&resp).map_err(|e| Status::internal(e.to_string()))
    }

    async fn create_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        create_req_json: &str,
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "namespace": ns_levels,
            "create_req_json": create_req_json,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "create_table", &req)?;
        Ok(())
    }

    async fn commit_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
        commit_req_json: &str,
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "namespace": ns_levels,
            "name": name,
            "commit_req_json": commit_req_json,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "commit_table", &req)?;
        Ok(())
    }

    async fn commit_transaction(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        changes_json: &str,
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "table_changes_json": changes_json,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "commit_transaction", &req)?;
        Ok(())
    }

    async fn drop_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "namespace": ns_levels,
            "name": name,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "drop_table", &req)?;
        Ok(())
    }

    async fn rename_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        src_ns: &[String],
        src_name: &str,
        dst_ns: &[String],
        dst_name: &str,
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "src_namespace": src_ns,
            "src_name": src_name,
            "dst_namespace": dst_ns,
            "dst_name": dst_name,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "rename_table", &req)?;
        Ok(())
    }

    async fn put_table_cls(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
        cls_policy_json: &str,
        required_masking_policy_keys: &[String],
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "namespace": ns_levels,
            "name": name,
            "cls_policy_json": cls_policy_json,
            "required_masking_policy_keys": required_masking_policy_keys,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "put_table_cls", &req)?;
        Ok(())
    }

    async fn create_masking_policy(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        def: &MaskingPolicyDef,
        or_replace: bool,
        if_not_exists: bool,
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "ns_levels": def.ns_levels,
            "name": def.name,
            "param_name": def.param_name,
            "param_type": def.param_type,
            "return_type": def.return_type,
            "body_expr": def.body_expr,
            "or_replace": or_replace,
            "if_not_exists": if_not_exists,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "create_masking_policy", &req)?;
        Ok(())
    }

    async fn alter_masking_policy(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
        body_expr: &str,
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "ns_levels": ns_levels,
            "name": name,
            "body_expr": body_expr,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "alter_masking_policy", &req)?;
        Ok(())
    }

    async fn drop_masking_policy(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
        if_exists: bool,
    ) -> Result<(), Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "ns_levels": ns_levels,
            "name": name,
            "if_exists": if_exists,
        })
        .to_string();
        let _ = self.call_sync(&caller.raw_json, "drop_masking_policy", &req)?;
        Ok(())
    }

    async fn list_masking_policies(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: Option<&[String]>,
    ) -> Result<Vec<MaskingPolicyDef>, Status> {
        let req = serde_json::json!({
            "table_bucket": tb_ref,
            "ns_levels": ns_levels,
        })
        .to_string();
        let resp = self.call_sync(&caller.raw_json, "list_masking_policies", &req)?;
        #[derive(Deserialize)]
        struct Wrap {
            #[serde(default)]
            masking_policies: Vec<MaskingPolicyDef>,
        }
        let w: Wrap = serde_json::from_str(&resp).map_err(|e| Status::internal(e.to_string()))?;
        Ok(w.masking_policies)
    }

    async fn scan_table(
        &self,
        caller: &CallerInfo,
        tb_ref: &str,
        ns_levels: &[String],
        name: &str,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        let handler = StreamFlightHandler::new(
            Arc::new(FfiCatalogBackend {
                cbs: self.cbs,
                stream_cfg: self.stream_cfg.clone(),
            }),
            self.stream_cfg.clone(),
        );
        handler
            .scan_table_for_sql(caller, tb_ref, ns_levels, name)
            .await
    }
}

// ============================================================================
// Transaction Buffer & Ticket Cache
// ============================================================================

#[derive(Debug, Clone)]
enum BufferedOp {
    CreateNamespace {
        tb_ref: String,
        levels: Vec<String>,
        props: HashMap<String, String>,
    },
    DropNamespace {
        tb_ref: String,
        levels: Vec<String>,
    },
    CreateTable {
        tb_ref: String,
        ns_levels: Vec<String>,
        create_req_json: String,
    },
    DropTable {
        tb_ref: String,
        ns_levels: Vec<String>,
        name: String,
    },
    RenameTable {
        tb_ref: String,
        src_ns: Vec<String>,
        src_name: String,
        dst_ns: Vec<String>,
        dst_name: String,
    },
    CommitTable {
        tb_ref: String,
        ns_levels: Vec<String>,
        name: String,
        commit_req_json: String,
    },
}

struct ActiveTxn {
    owner_account: String,
    last_active: Instant,
    ops: Vec<BufferedOp>,
}

struct CachedResult {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    created_at: Instant,
}

// ============================================================================
// SQL-First Arrow Flight SQL Service
// ============================================================================

pub struct FlightSqlCatalogService<B: CatalogBackend> {
    backend: Arc<B>,
    sql_info: arrow_flight::sql::metadata::SqlInfoData,
    txns: Arc<Mutex<HashMap<String, ActiveTxn>>>,
    tickets: Arc<Mutex<HashMap<String, CachedResult>>>,
}

impl<B: CatalogBackend> FlightSqlCatalogService<B> {
    pub fn new(backend: Arc<B>) -> Self {
        let mut builder = SqlInfoDataBuilder::new();
        builder.append(SqlInfo::FlightSqlServerName, "Ceph RGW Iceberg S3 Tables");
        builder.append(SqlInfo::FlightSqlServerVersion, "1.0.0");
        builder.append(SqlInfo::FlightSqlServerSql, true);
        builder.append(SqlInfo::FlightSqlServerSubstrait, false);
        builder.append(
            SqlInfo::FlightSqlServerTransaction,
            SqlSupportedTransaction::Transaction as i32,
        );
        builder.append(SqlInfo::FlightSqlServerReadOnly, false);
        let sql_info = builder.build().expect("valid static SqlInfoData");

        Self {
            backend,
            sql_info,
            txns: Arc::new(Mutex::new(HashMap::new())),
            tickets: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn extract_headers(md: &MetadataMap, path: &str) -> AuthHeaders {
        let get = |k: &str| {
            md.get(k)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string()
        };
        AuthHeaders {
            authorization: get("authorization"),
            x_amz_date: get("x-amz-date"),
            x_amz_security_token: get("x-amz-security-token"),
            x_amz_content_sha256: get("x-amz-content-sha256"),
            authority: {
                let a = get(":authority");
                if a.is_empty() {
                    get("host")
                } else {
                    a
                }
            },
            grpc_path: path.to_string(),
        }
    }

    fn default_catalog_header(md: &MetadataMap) -> Option<String> {
        md.get("x-iceberg-catalog")
            .or_else(|| md.get("x-rgw-table-bucket"))
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
    }

    async fn auth(&self, md: &MetadataMap, path: &str) -> Result<CallerInfo, Status> {
        self.backend
            .authenticate(Self::extract_headers(md, path))
            .await
    }

    fn make_flight_info<T: ProstMessageExt>(
        cmd: T,
        descriptor: FlightDescriptor,
        schema: &ArrowSchema,
    ) -> Result<FlightInfo, Status> {
        let ticket = Ticket::new(cmd.as_any().encode_to_vec());
        let endpoint = FlightEndpoint::new().with_ticket(ticket);
        FlightInfo::new()
            .try_with_schema(schema)
            .map_err(|e| Status::internal(format!("FlightInfo schema encode error: {e}")))?
            .with_descriptor(descriptor)
            .with_endpoint(endpoint)
            .with_total_records(-1)
            .with_total_bytes(-1)
            .into_ok()
    }

    fn batches_to_stream(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Response<<Self as FlightService>::DoGetStream> {
        let batch_stream = stream::iter(batches.into_iter().map(Ok::<_, FlightError>));
        let flight_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batch_stream)
            .map_err(|e| Status::internal(e.to_string()));
        Response::new(Box::pin(flight_stream))
    }

    fn store_ticket(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> String {
        let id = Uuid::new_v4().to_string();
        let mut map = self.tickets.lock().unwrap();
        let now = Instant::now();
        map.retain(|_, v| now.duration_since(v.created_at) < Duration::from_secs(300));
        map.insert(
            id.clone(),
            CachedResult {
                schema,
                batches,
                created_at: now,
            },
        );
        id
    }

    fn take_ticket(&self, id: &str) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        let mut map = self.tickets.lock().unwrap();
        map.remove(id)
            .map(|c| (c.schema, c.batches))
            .ok_or_else(|| Status::not_found("Flight statement ticket expired or invalid"))
    }

    async fn resolve_default_tb(
        &self,
        caller: &CallerInfo,
        hint: Option<&str>,
    ) -> Result<TbEntry, Status> {
        if let Some(h) = hint {
            match self.backend.list_table_buckets(caller).await {
                Ok(buckets) => {
                    if let Some(found) = buckets.iter().find(|b| b.name == h || b.arn == h) {
                        return Ok(found.clone());
                    }
                    // Fallback to direct GetTableBucket (e.g. delegated bucket resource policy).
                    return self.backend.get_table_bucket(caller, h).await;
                }
                Err(st) if st.code() == tonic::Code::PermissionDenied => {
                    return self.backend.get_table_bucket(caller, h).await;
                }
                Err(st) => return Err(st),
            }
        }
        let buckets = self.backend.list_table_buckets(caller).await?;
        if buckets.is_empty() {
            return Err(Status::not_found(
                "No table buckets exist; create a table bucket first or specify catalog name",
            ));
        }
        Ok(buckets[0].clone())
    }

    /// Resolve a 2-part (`ns.tbl`) or 3-part (`cat.ns.tbl`) object name.
    async fn resolve_table_target(
        &self,
        caller: &CallerInfo,
        parts: &[String],
        catalog_hint: Option<&str>,
    ) -> Result<(TbEntry, Vec<String>, String), Status> {
        match parts.len() {
            2 => {
                let tb = self.resolve_default_tb(caller, catalog_hint).await?;
                Ok((tb, vec![parts[0].clone()], parts[1].clone()))
            }
            3 => {
                let tb = self.resolve_default_tb(caller, Some(&parts[0])).await?;
                Ok((tb, vec![parts[1].clone()], parts[2].clone()))
            }
            n if n > 3 => {
                let tb = self.resolve_default_tb(caller, Some(&parts[0])).await?;
                let ns = parts[1..n - 1].to_vec();
                let name = parts[n - 1].clone();
                Ok((tb, ns, name))
            }
            _ => Err(Status::invalid_argument(
                "Table identifier must include namespace and table name (e.g. sales.orders)",
            )),
        }
    }

    async fn resolve_namespace_target(
        &self,
        caller: &CallerInfo,
        parts: &[String],
        catalog_hint: Option<&str>,
    ) -> Result<(TbEntry, Vec<String>), Status> {
        match parts.len() {
            1 => {
                let tb = self.resolve_default_tb(caller, catalog_hint).await?;
                Ok((tb, vec![parts[0].clone()]))
            }
            2 => {
                let buckets = self.backend.list_table_buckets(caller).await?;
                if let Some(b) = buckets.iter().find(|b| b.name == parts[0] || b.arn == parts[0]) {
                    Ok((b.clone(), vec![parts[1].clone()]))
                } else {
                    let tb = self.resolve_default_tb(caller, catalog_hint).await?;
                    Ok((tb, parts.to_vec()))
                }
            }
            n if n > 2 => {
                let tb = self.resolve_default_tb(caller, Some(&parts[0])).await?;
                Ok((tb, parts[1..].to_vec()))
            }
            _ => Err(Status::invalid_argument("Namespace name must not be empty")),
        }
    }

    // ========================================================================
    // SQL-First Execution Engine
    // ========================================================================

    async fn execute_sql_query(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
        txn_id: Option<&str>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            return Err(Status::invalid_argument("Empty SQL statement"));
        }

        // Handle SHOW / DESCRIBE / CREATE NAMESPACE / DROP NAMESPACE directly
        // before sqlparser (GenericDialect has quirks with NAMESPACE & DESCRIBE).
        if let Some(res) = self
            .try_execute_special_sql(caller, trimmed, catalog_hint, txn_id)
            .await?
        {
            return Ok(res);
        }

        let dialect = GenericDialect {};
        let stmts = Parser::parse_sql(&dialect, trimmed)
            .map_err(|e| Status::invalid_argument(format!("SQL parse error: {e}")))?;
        if stmts.len() != 1 {
            return Err(Status::invalid_argument(
                "Exactly one SQL statement per Flight SQL request is supported",
            ));
        }

        match &stmts[0] {
            Statement::Query(_) => {
                let mut refs = Vec::new();
                collect_query_table_refs(&stmts[0], &mut refs);
                let all_info = !refs.is_empty()
                    && refs.iter().all(|p| classify_info_schema_ref(p).is_some());
                if all_info || refs.is_empty() {
                    self.execute_information_schema_query(caller, trimmed, &stmts[0], catalog_hint)
                        .await
                } else {
                    self.execute_user_table_query(caller, trimmed, &stmts[0], catalog_hint)
                        .await
                }
            }
            Statement::CreateSchema { .. }
            | Statement::CreateTable(_)
            | Statement::Drop { .. }
            | Statement::AlterTable { .. } => {
                let affected = self
                    .execute_ddl_statement(caller, &stmts[0], catalog_hint, txn_id)
                    .await?;
                let schema = Arc::new(ArrowSchema::new(vec![Field::new(
                    "affected_rows",
                    DataType::Int64,
                    false,
                )]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(Int64Array::from(vec![affected])) as ArrayRef],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                Ok((schema, vec![batch]))
            }
            Statement::Insert(_)
            | Statement::Update { .. }
            | Statement::Delete(_)
            | Statement::Merge { .. } => Err(Status::unimplemented(
                "DML statements (INSERT/UPDATE/DELETE/MERGE) are not supported by the RGW Iceberg metadata catalog; write data files via S3 FileIO and commit metadata",
            )),
            other => Err(Status::unimplemented(format!(
                "Unsupported SQL statement in RGW Iceberg catalog: {other}"
            ))),
        }
    }

    async fn try_execute_special_sql(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
        txn_id: Option<&str>,
    ) -> Result<Option<(SchemaRef, Vec<RecordBatch>)>, Status> {
        let tokens: Vec<&str> = sql.split_whitespace().collect();
        if tokens.is_empty() {
            return Ok(None);
        }
        let kw0 = tokens[0].to_ascii_uppercase();

        // SHOW CATALOGS | SHOW TABLE BUCKETS | SHOW SCHEMAS | SHOW NAMESPACES | SHOW TABLES
        if kw0 == "SHOW" && tokens.len() >= 2 {
            let kw1 = tokens[1].to_ascii_uppercase();
            if kw1 == "CATALOGS"
                || (kw1 == "TABLE"
                    && tokens.get(2).map(|s| s.to_ascii_uppercase()) == Some("BUCKETS".to_string()))
            {
                let buckets = self.backend.list_table_buckets(caller).await?;
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("catalog_name", DataType::Utf8, false),
                    Field::new("arn", DataType::Utf8, false),
                ]));
                let names: Vec<String> = buckets.iter().map(|b| b.name.clone()).collect();
                let arns: Vec<String> = buckets.iter().map(|b| b.arn.clone()).collect();
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(names)) as ArrayRef,
                        Arc::new(StringArray::from(arns)) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                return Ok(Some((schema, vec![batch])));
            }
            if kw1 == "SCHEMAS" || kw1 == "NAMESPACES" {
                let target_cat = if tokens.len() >= 4
                    && (tokens[2].eq_ignore_ascii_case("IN") || tokens[2].eq_ignore_ascii_case("FROM"))
                {
                    Some(unquote_ident(tokens[3]))
                } else {
                    catalog_hint.map(|s| s.to_string())
                };
                let tb = self
                    .resolve_default_tb(caller, target_cat.as_deref())
                    .await?;
                let nss = self.backend.list_namespaces(caller, &tb.arn).await?;
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("catalog_name", DataType::Utf8, false),
                    Field::new("namespace", DataType::Utf8, false),
                ]));
                let cats: Vec<String> = vec![tb.name.clone(); nss.len()];
                let ns_names: Vec<String> = nss.iter().map(|n| n.levels.join(".")).collect();
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(cats)) as ArrayRef,
                        Arc::new(StringArray::from(ns_names)) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                return Ok(Some((schema, vec![batch])));
            }
            if kw1 == "TABLES" {
                let (tb, ns_opt) = if tokens.len() >= 4
                    && (tokens[2].eq_ignore_ascii_case("IN") || tokens[2].eq_ignore_ascii_case("FROM"))
                {
                    let parts = split_dotted_ident(tokens[3]);
                    let (tb, ns) = self
                        .resolve_namespace_target(caller, &parts, catalog_hint)
                        .await?;
                    (tb, Some(ns))
                } else {
                    let tb = self.resolve_default_tb(caller, catalog_hint).await?;
                    (tb, None)
                };
                let tables = self
                    .backend
                    .list_tables(caller, &tb.arn, ns_opt.as_deref())
                    .await?;
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("catalog_name", DataType::Utf8, false),
                    Field::new("namespace", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("table_type", DataType::Utf8, false),
                ]));
                let cats: Vec<String> = vec![tb.name.clone(); tables.len()];
                let nss: Vec<String> = tables.iter().map(|t| t.ns_levels.join(".")).collect();
                let names: Vec<String> = tables.iter().map(|t| t.name.clone()).collect();
                let types: Vec<&str> = vec!["TABLE"; tables.len()];
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(cats)) as ArrayRef,
                        Arc::new(StringArray::from(nss)) as ArrayRef,
                        Arc::new(StringArray::from(names)) as ArrayRef,
                        Arc::new(StringArray::from(types)) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                return Ok(Some((schema, vec![batch])));
            }
            if kw1 == "GRANTS" {
                return Ok(Some(
                    self.execute_show_grants(caller, sql, catalog_hint).await?,
                ));
            }
            if kw1 == "MASKING"
                && tokens
                    .get(2)
                    .map(|s| s.eq_ignore_ascii_case("POLICIES"))
                    == Some(true)
            {
                return Ok(Some(
                    self.execute_show_masking_policies(caller, sql, catalog_hint)
                        .await?,
                ));
            }
        }

        // DESCRIBE [TABLE] <ns>.<table>  (CLS-aware: omits denied columns, shows masking_policy)
        if (kw0 == "DESCRIBE" || kw0 == "DESC") && tokens.len() >= 2 {
            let ident_tok = if tokens[1].eq_ignore_ascii_case("TABLE") {
                tokens
                    .get(2)
                    .ok_or_else(|| Status::invalid_argument("DESCRIBE TABLE missing table name"))?
            } else {
                tokens[1]
            };
            let parts = split_dotted_ident(ident_tok);
            let (tb, ns_levels, tname) = self
                .resolve_table_target(caller, &parts, catalog_hint)
                .await?;
            let loaded = self
                .backend
                .load_table(caller, &tb.arn, &ns_levels, &tname)
                .await?;
            let meta: TableMetadata = serde_json::from_str(&loaded.metadata_json)
                .map_err(|e| Status::internal(format!("Invalid TableMetadata: {e}")))?;
            let cls_policy = TableClsPolicy::from_json_str(&loaded.cls_policy_json)
                .map_err(|e| Status::internal(format!("Fail-closed CLS error: {e}")))?;
            let caller_ctx = caller_to_cls_ctx(caller, &loaded.owner_account_id);
            let eff = resolve_effective_cls(
                &caller_ctx,
                meta.current_schema(),
                &cls_policy,
                &loaded.masking_policies,
            )?;

            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("col_name", DataType::Utf8, false),
                Field::new("data_type", DataType::Utf8, false),
                Field::new("nullable", DataType::Boolean, false),
                Field::new("comment", DataType::Utf8, true),
                Field::new("masking_policy", DataType::Utf8, true),
            ]));
            let fields: Vec<_> = meta
                .current_schema()
                .as_struct()
                .fields()
                .iter()
                .filter(|f| eff.allowed_field_ids.contains(&f.id))
                .collect();
            let col_names: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
            let data_types: Vec<String> = fields.iter().map(|f| f.field_type.to_string()).collect();
            let nullables: Vec<bool> = fields.iter().map(|f| !f.required).collect();
            let comments: Vec<Option<String>> = fields.iter().map(|f| f.doc.clone()).collect();
            let masks: Vec<Option<String>> = fields
                .iter()
                .map(|f| eff.masks_by_field_id.get(&f.id).map(|m| m.policy_name.clone()))
                .collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(col_names)) as ArrayRef,
                    Arc::new(StringArray::from(data_types)) as ArrayRef,
                    Arc::new(BooleanArray::from(nullables)) as ArrayRef,
                    Arc::new(StringArray::from(comments)) as ArrayRef,
                    Arc::new(StringArray::from(masks)) as ArrayRef,
                ],
            )
            .map_err(|e| Status::internal(e.to_string()))?;
            return Ok(Some((schema, vec![batch])));
        }

        // GRANT / DENY / REVOKE column-level privileges
        if kw0 == "GRANT" || kw0 == "DENY" || kw0 == "REVOKE" {
            self.execute_cls_grant_deny_revoke(caller, sql, catalog_hint)
                .await?;
            return Ok(Some(zero_affected_result()?));
        }

        // CREATE [OR REPLACE] MASKING POLICY ...
        if kw0 == "CREATE" {
            let up = sql.to_ascii_uppercase();
            if up.contains("MASKING POLICY") {
                self.execute_create_masking_policy(caller, sql, catalog_hint)
                    .await?;
                return Ok(Some(zero_affected_result()?));
            }
        }

        // ALTER MASKING POLICY ... SET BODY ...
        if kw0 == "ALTER"
            && tokens.get(1).map(|s| s.eq_ignore_ascii_case("MASKING")) == Some(true)
            && tokens.get(2).map(|s| s.eq_ignore_ascii_case("POLICY")) == Some(true)
        {
            self.execute_alter_masking_policy(caller, sql, catalog_hint)
                .await?;
            return Ok(Some(zero_affected_result()?));
        }

        // DROP MASKING POLICY [IF EXISTS] ...
        if kw0 == "DROP"
            && tokens.get(1).map(|s| s.eq_ignore_ascii_case("MASKING")) == Some(true)
            && tokens.get(2).map(|s| s.eq_ignore_ascii_case("POLICY")) == Some(true)
        {
            self.execute_drop_masking_policy(caller, sql, catalog_hint)
                .await?;
            return Ok(Some(zero_affected_result()?));
        }

        // CREATE NAMESPACE [IF NOT EXISTS] [<cat>.]<ns>
        if kw0 == "CREATE" && tokens.get(1).map(|s| s.eq_ignore_ascii_case("NAMESPACE")) == Some(true)
        {
            let mut idx = 2;
            let mut if_not_exists = false;
            if tokens.len() >= idx + 3
                && tokens[idx].eq_ignore_ascii_case("IF")
                && tokens[idx + 1].eq_ignore_ascii_case("NOT")
                && tokens[idx + 2].eq_ignore_ascii_case("EXISTS")
            {
                if_not_exists = true;
                idx += 3;
            }
            let ident = tokens
                .get(idx)
                .ok_or_else(|| Status::invalid_argument("CREATE NAMESPACE missing name"))?;
            let parts = split_dotted_ident(ident);
            let (tb, levels) = self
                .resolve_namespace_target(caller, &parts, catalog_hint)
                .await?;
            self.apply_create_namespace(caller, &tb.arn, &levels, HashMap::new(), if_not_exists, txn_id)
                .await?;
            return Ok(Some(zero_affected_result()?));
        }

        // DROP NAMESPACE [IF EXISTS] [<cat>.]<ns>
        if kw0 == "DROP" && tokens.get(1).map(|s| s.eq_ignore_ascii_case("NAMESPACE")) == Some(true)
        {
            let mut idx = 2;
            let mut if_exists = false;
            if tokens.len() >= idx + 2
                && tokens[idx].eq_ignore_ascii_case("IF")
                && tokens[idx + 1].eq_ignore_ascii_case("EXISTS")
            {
                if_exists = true;
                idx += 2;
            }
            let ident = tokens
                .get(idx)
                .ok_or_else(|| Status::invalid_argument("DROP NAMESPACE missing name"))?;
            let parts = split_dotted_ident(ident);
            let (tb, levels) = self
                .resolve_namespace_target(caller, &parts, catalog_hint)
                .await?;
            self.apply_drop_namespace(caller, &tb.arn, &levels, if_exists, txn_id)
                .await?;
            return Ok(Some(zero_affected_result()?));
        }

        // ALTER TABLE <t> SET/UNSET TBLPROPERTIES or ALTER/MODIFY COLUMN SET/UNSET MASKING POLICY
        if kw0 == "ALTER" && tokens.get(1).map(|s| s.eq_ignore_ascii_case("TABLE")) == Some(true) {
            let upper = sql.to_ascii_uppercase();
            if upper.contains(" SET TBLPROPERTIES") || upper.contains(" UNSET TBLPROPERTIES") {
                self.execute_alter_tblproperties(caller, sql, catalog_hint, txn_id)
                    .await?;
                return Ok(Some(zero_affected_result()?));
            }
            if upper.contains(" SET MASKING POLICY") || upper.contains(" UNSET MASKING POLICY") {
                self.execute_alter_table_column_mask(caller, sql, catalog_hint)
                    .await?;
                return Ok(Some(zero_affected_result()?));
            }
        }

        Ok(None)
    }

    async fn execute_alter_tblproperties(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
        txn_id: Option<&str>,
    ) -> Result<i64, Status> {
        let tokens: Vec<&str> = sql.split_whitespace().collect();
        if tokens.len() < 5 {
            return Err(Status::invalid_argument("Invalid ALTER TABLE TBLPROPERTIES syntax"));
        }
        let parts = split_dotted_ident(tokens[2]);
        let (tb, ns_levels, tname) = self
            .resolve_table_target(caller, &parts, catalog_hint)
            .await?;

        let open = sql
            .find('(')
            .ok_or_else(|| Status::invalid_argument("Missing '(' in TBLPROPERTIES"))?;
        let close = sql
            .rfind(')')
            .ok_or_else(|| Status::invalid_argument("Missing ')' in TBLPROPERTIES"))?;
        if close <= open {
            return Err(Status::invalid_argument("Malformed TBLPROPERTIES clause"));
        }
        let inner = &sql[open + 1..close];
        let is_unset = tokens[3].eq_ignore_ascii_case("UNSET");

        let commit_json = if is_unset {
            let keys: Vec<String> = inner
                .split(',')
                .map(|s| unquote_sql_str(s.trim()))
                .filter(|s| !s.is_empty())
                .collect();
            serde_json::json!({
                "requirements": [],
                "updates": [{
                    "action": "remove-properties",
                    "removals": keys,
                }]
            })
            .to_string()
        } else {
            let mut props = HashMap::new();
            for pair in inner.split(',') {
                let Some((k, v)) = pair.split_once('=') else {
                    return Err(Status::invalid_argument(format!(
                        "Invalid property assignment '{pair}'"
                    )));
                };
                props.insert(unquote_sql_str(k.trim()), unquote_sql_str(v.trim()));
            }
            serde_json::json!({
                "requirements": [],
                "updates": [{
                    "action": "set-properties",
                    "updates": props,
                }]
            })
            .to_string()
        };

        self.apply_commit_table(caller, &tb.arn, &ns_levels, &tname, &commit_json, txn_id)
            .await?;
        Ok(0)
    }

    async fn execute_ddl_statement(
        &self,
        caller: &CallerInfo,
        stmt: &Statement,
        catalog_hint: Option<&str>,
        txn_id: Option<&str>,
    ) -> Result<i64, Status> {
        match stmt {
            Statement::CreateSchema {
                schema_name,
                if_not_exists,
                ..
            } => {
                let obj_name = match schema_name {
                    SchemaName::Simple(n) => n,
                    SchemaName::NamedAuthorization(n, _) => n,
                    SchemaName::UnnamedAuthorization(_) => {
                        return Err(Status::invalid_argument("Schema name required"));
                    }
                };
                let parts = object_name_parts(obj_name);
                let (tb, levels) = self
                    .resolve_namespace_target(caller, &parts, catalog_hint)
                    .await?;
                self.apply_create_namespace(
                    caller,
                    &tb.arn,
                    &levels,
                    HashMap::new(),
                    *if_not_exists,
                    txn_id,
                )
                .await?;
                Ok(0)
            }
            Statement::CreateTable(ct) => {
                let parts = object_name_parts(&ct.name);
                let (tb, ns_levels, tname) = self
                    .resolve_table_target(caller, &parts, catalog_hint)
                    .await?;
                let mut fields = Vec::with_capacity(ct.columns.len());
                for (idx, col) in ct.columns.iter().enumerate() {
                    let ice_ty = sql_type_to_iceberg(&col.data_type)?;
                    let required = col
                        .options
                        .iter()
                        .any(|o| matches!(o.option, ColumnOption::NotNull));
                    let nf = if required {
                        NestedField::required((idx + 1) as i32, col.name.value.clone(), ice_ty)
                    } else {
                        NestedField::optional((idx + 1) as i32, col.name.value.clone(), ice_ty)
                    };
                    fields.push(nf.into());
                }
                let schema = IcebergSchema::builder()
                    .with_schema_id(0)
                    .with_fields(fields)
                    .build()
                    .map_err(|e| Status::invalid_argument(format!("Invalid table schema: {e}")))?;

                let create_json = serde_json::json!({
                    "name": tname,
                    "schema": schema,
                    "properties": {},
                })
                .to_string();

                let res = self
                    .apply_create_table(caller, &tb.arn, &ns_levels, &create_json, txn_id)
                    .await;
                match res {
                    Ok(()) => Ok(0),
                    Err(st) if ct.if_not_exists && st.code() == tonic::Code::AlreadyExists => Ok(0),
                    Err(st) => Err(st),
                }
            }
            Statement::Drop {
                object_type,
                if_exists,
                names,
                ..
            } => {
                for name in names {
                    let parts = object_name_parts(name);
                    match object_type {
                        ObjectType::Table => {
                            let (tb, ns_levels, tname) = self
                                .resolve_table_target(caller, &parts, catalog_hint)
                                .await?;
                            let res = self
                                .apply_drop_table(caller, &tb.arn, &ns_levels, &tname, txn_id)
                                .await;
                            match res {
                                Ok(()) => {}
                                Err(st) if *if_exists && st.code() == tonic::Code::NotFound => {}
                                Err(st) => return Err(st),
                            }
                        }
                        ObjectType::Schema => {
                            let (tb, levels) = self
                                .resolve_namespace_target(caller, &parts, catalog_hint)
                                .await?;
                            self.apply_drop_namespace(caller, &tb.arn, &levels, *if_exists, txn_id)
                                .await?;
                        }
                        _ => {
                            return Err(Status::unimplemented(format!(
                                "DROP {object_type} is not supported"
                            )));
                        }
                    }
                }
                Ok(0)
            }
            Statement::AlterTable {
                name, operations, ..
            } => {
                let parts = object_name_parts(name);
                let (tb, ns_levels, tname) = self
                    .resolve_table_target(caller, &parts, catalog_hint)
                    .await?;
                for op in operations {
                    match op {
                        AlterTableOperation::RenameTable { table_name } => {
                            let obj_name = match table_name {
                                RenameTableNameKind::As(n) | RenameTableNameKind::To(n) => n,
                            };
                            let dst_parts = object_name_parts(obj_name);
                            let (dst_ns, dst_name) = if dst_parts.len() == 1 {
                                (ns_levels.clone(), dst_parts[0].clone())
                            } else {
                                let (_, dn, dt) = self
                                    .resolve_table_target(caller, &dst_parts, catalog_hint)
                                    .await?;
                                (dn, dt)
                            };
                            self.apply_rename_table(
                                caller, &tb.arn, &ns_levels, &tname, &dst_ns, &dst_name, txn_id,
                            )
                            .await?;
                        }
                        AlterTableOperation::AddColumn { column_def, .. } => {
                            let loaded = self
                                .backend
                                .load_table(caller, &tb.arn, &ns_levels, &tname)
                                .await?;
                            let meta: TableMetadata = serde_json::from_str(&loaded.metadata_json)
                                .map_err(|e| Status::internal(e.to_string()))?;
                            let cur = meta.current_schema();
                            let next_id = meta.last_column_id() + 1;
                            let ice_ty = sql_type_to_iceberg(&column_def.data_type)?;
                            let required = column_def
                                .options
                                .iter()
                                .any(|o| matches!(o.option, ColumnOption::NotNull));
                            let mut new_fields: Vec<_> = cur.as_struct().fields().to_vec();
                            let nf = if required {
                                NestedField::required(next_id, column_def.name.value.clone(), ice_ty)
                            } else {
                                NestedField::optional(next_id, column_def.name.value.clone(), ice_ty)
                            };
                            new_fields.push(nf.into());
                            let new_schema = IcebergSchema::builder()
                                .with_schema_id(cur.schema_id() + 1)
                                .with_fields(new_fields)
                                .build()
                                .map_err(|e| Status::invalid_argument(e.to_string()))?;
                            let commit_json = serde_json::json!({
                                "requirements": [
                                    {"type": "assert-table-uuid", "uuid": meta.uuid().to_string()},
                                    {"type": "assert-current-schema-id", "current-schema-id": cur.schema_id()}
                                ],
                                "updates": [
                                    {"action": "add-schema", "schema": new_schema, "last-column-id": next_id},
                                    {"action": "set-current-schema", "schema-id": -1}
                                ]
                            })
                            .to_string();
                            self.apply_commit_table(
                                caller, &tb.arn, &ns_levels, &tname, &commit_json, txn_id,
                            )
                            .await?;
                        }
                        AlterTableOperation::DropColumn {
                            column_names,
                            if_exists,
                            ..
                        } => {
                            let loaded = self
                                .backend
                                .load_table(caller, &tb.arn, &ns_levels, &tname)
                                .await?;
                            let meta: TableMetadata = serde_json::from_str(&loaded.metadata_json)
                                .map_err(|e| Status::internal(e.to_string()))?;
                            let cur = meta.current_schema();
                            let drop_set: HashSet<&str> =
                                column_names.iter().map(|c| c.value.as_str()).collect();
                            let orig_len = cur.as_struct().fields().len();
                            let new_fields: Vec<_> = cur
                                .as_struct()
                                .fields()
                                .iter()
                                .filter(|f| !drop_set.contains(f.name.as_str()))
                                .cloned()
                                .collect();
                            if new_fields.len() == orig_len {
                                if *if_exists {
                                    continue;
                                }
                                return Err(Status::not_found(format!(
                                    "Column(s) not found"
                                )));
                            }
                            let new_schema = IcebergSchema::builder()
                                .with_schema_id(cur.schema_id() + 1)
                                .with_fields(new_fields)
                                .build()
                                .map_err(|e| Status::invalid_argument(e.to_string()))?;
                            let commit_json = serde_json::json!({
                                "requirements": [
                                    {"type": "assert-table-uuid", "uuid": meta.uuid().to_string()},
                                    {"type": "assert-current-schema-id", "current-schema-id": cur.schema_id()}
                                ],
                                "updates": [
                                    {"action": "add-schema", "schema": new_schema},
                                    {"action": "set-current-schema", "schema-id": -1}
                                ]
                            })
                            .to_string();
                            self.apply_commit_table(
                                caller, &tb.arn, &ns_levels, &tname, &commit_json, txn_id,
                            )
                            .await?;
                        }
                        AlterTableOperation::RenameColumn {
                            old_column_name,
                            new_column_name,
                        } => {
                            let loaded = self
                                .backend
                                .load_table(caller, &tb.arn, &ns_levels, &tname)
                                .await?;
                            let meta: TableMetadata = serde_json::from_str(&loaded.metadata_json)
                                .map_err(|e| Status::internal(e.to_string()))?;
                            let cur = meta.current_schema();
                            let mut found = false;
                            let new_fields: Vec<_> = cur
                                .as_struct()
                                .fields()
                                .iter()
                                .map(|f| {
                                    if f.name == old_column_name.value {
                                        found = true;
                                        let mut cloned = (**f).clone();
                                        cloned.name = new_column_name.value.clone();
                                        Arc::new(cloned)
                                    } else {
                                        f.clone()
                                    }
                                })
                                .collect();
                            if !found {
                                return Err(Status::not_found(format!(
                                    "Column '{}' not found",
                                    old_column_name.value
                                )));
                            }
                            let new_schema = IcebergSchema::builder()
                                .with_schema_id(cur.schema_id() + 1)
                                .with_fields(new_fields)
                                .build()
                                .map_err(|e| Status::invalid_argument(e.to_string()))?;
                            let commit_json = serde_json::json!({
                                "requirements": [
                                    {"type": "assert-table-uuid", "uuid": meta.uuid().to_string()},
                                    {"type": "assert-current-schema-id", "current-schema-id": cur.schema_id()}
                                ],
                                "updates": [
                                    {"action": "add-schema", "schema": new_schema},
                                    {"action": "set-current-schema", "schema-id": -1}
                                ]
                            })
                            .to_string();
                            self.apply_commit_table(
                                caller, &tb.arn, &ns_levels, &tname, &commit_json, txn_id,
                            )
                            .await?;
                        }
                        other => {
                            return Err(Status::unimplemented(format!(
                                "Unsupported ALTER TABLE operation: {other}"
                            )));
                        }
                    }
                }
                Ok(0)
            }
            _ => Err(Status::unimplemented("Unsupported DDL statement")),
        }
    }

    // Transaction-aware DDL application helpers
    async fn apply_create_namespace(
        &self,
        caller: &CallerInfo,
        tb_arn: &str,
        levels: &[String],
        props: HashMap<String, String>,
        if_not_exists: bool,
        txn_id: Option<&str>,
    ) -> Result<(), Status> {
        if let Some(tid) = txn_id {
            let mut map = self.txns.lock().unwrap();
            let t = map
                .get_mut(tid)
                .ok_or_else(|| Status::not_found("Unknown or expired transaction ID"))?;
            if t.owner_account != caller.account_id {
                return Err(Status::permission_denied("Transaction belongs to another account"));
            }
            t.last_active = Instant::now();
            t.ops.push(BufferedOp::CreateNamespace {
                tb_ref: tb_arn.to_string(),
                levels: levels.to_vec(),
                props,
            });
            return Ok(());
        }
        match self
            .backend
            .create_namespace(caller, tb_arn, levels, &props)
            .await
        {
            Ok(()) => Ok(()),
            Err(st) if if_not_exists && st.code() == tonic::Code::AlreadyExists => Ok(()),
            Err(st) => Err(st),
        }
    }

    async fn apply_drop_namespace(
        &self,
        caller: &CallerInfo,
        tb_arn: &str,
        levels: &[String],
        if_exists: bool,
        txn_id: Option<&str>,
    ) -> Result<(), Status> {
        if let Some(tid) = txn_id {
            let mut map = self.txns.lock().unwrap();
            let t = map
                .get_mut(tid)
                .ok_or_else(|| Status::not_found("Unknown or expired transaction ID"))?;
            if t.owner_account != caller.account_id {
                return Err(Status::permission_denied("Transaction belongs to another account"));
            }
            t.last_active = Instant::now();
            t.ops.push(BufferedOp::DropNamespace {
                tb_ref: tb_arn.to_string(),
                levels: levels.to_vec(),
            });
            return Ok(());
        }
        match self.backend.drop_namespace(caller, tb_arn, levels).await {
            Ok(()) => Ok(()),
            Err(st) if if_exists && st.code() == tonic::Code::NotFound => Ok(()),
            Err(st) => Err(st),
        }
    }

    async fn apply_create_table(
        &self,
        caller: &CallerInfo,
        tb_arn: &str,
        ns_levels: &[String],
        create_req_json: &str,
        txn_id: Option<&str>,
    ) -> Result<(), Status> {
        if let Some(tid) = txn_id {
            let mut map = self.txns.lock().unwrap();
            let t = map
                .get_mut(tid)
                .ok_or_else(|| Status::not_found("Unknown or expired transaction ID"))?;
            if t.owner_account != caller.account_id {
                return Err(Status::permission_denied("Transaction belongs to another account"));
            }
            t.last_active = Instant::now();
            t.ops.push(BufferedOp::CreateTable {
                tb_ref: tb_arn.to_string(),
                ns_levels: ns_levels.to_vec(),
                create_req_json: create_req_json.to_string(),
            });
            return Ok(());
        }
        self.backend
            .create_table(caller, tb_arn, ns_levels, create_req_json)
            .await
    }

    async fn apply_commit_table(
        &self,
        caller: &CallerInfo,
        tb_arn: &str,
        ns_levels: &[String],
        name: &str,
        commit_req_json: &str,
        txn_id: Option<&str>,
    ) -> Result<(), Status> {
        if let Some(tid) = txn_id {
            let mut map = self.txns.lock().unwrap();
            let t = map
                .get_mut(tid)
                .ok_or_else(|| Status::not_found("Unknown or expired transaction ID"))?;
            if t.owner_account != caller.account_id {
                return Err(Status::permission_denied("Transaction belongs to another account"));
            }
            t.last_active = Instant::now();
            t.ops.push(BufferedOp::CommitTable {
                tb_ref: tb_arn.to_string(),
                ns_levels: ns_levels.to_vec(),
                name: name.to_string(),
                commit_req_json: commit_req_json.to_string(),
            });
            return Ok(());
        }
        self.backend
            .commit_table(caller, tb_arn, ns_levels, name, commit_req_json)
            .await
    }

    async fn apply_drop_table(
        &self,
        caller: &CallerInfo,
        tb_arn: &str,
        ns_levels: &[String],
        name: &str,
        txn_id: Option<&str>,
    ) -> Result<(), Status> {
        if let Some(tid) = txn_id {
            let mut map = self.txns.lock().unwrap();
            let t = map
                .get_mut(tid)
                .ok_or_else(|| Status::not_found("Unknown or expired transaction ID"))?;
            if t.owner_account != caller.account_id {
                return Err(Status::permission_denied("Transaction belongs to another account"));
            }
            t.last_active = Instant::now();
            t.ops.push(BufferedOp::DropTable {
                tb_ref: tb_arn.to_string(),
                ns_levels: ns_levels.to_vec(),
                name: name.to_string(),
            });
            return Ok(());
        }
        self.backend.drop_table(caller, tb_arn, ns_levels, name).await
    }

    async fn apply_rename_table(
        &self,
        caller: &CallerInfo,
        tb_arn: &str,
        src_ns: &[String],
        src_name: &str,
        dst_ns: &[String],
        dst_name: &str,
        txn_id: Option<&str>,
    ) -> Result<(), Status> {
        if let Some(tid) = txn_id {
            let mut map = self.txns.lock().unwrap();
            let t = map
                .get_mut(tid)
                .ok_or_else(|| Status::not_found("Unknown or expired transaction ID"))?;
            if t.owner_account != caller.account_id {
                return Err(Status::permission_denied("Transaction belongs to another account"));
            }
            t.last_active = Instant::now();
            t.ops.push(BufferedOp::RenameTable {
                tb_ref: tb_arn.to_string(),
                src_ns: src_ns.to_vec(),
                src_name: src_name.to_string(),
                dst_ns: dst_ns.to_vec(),
                dst_name: dst_name.to_string(),
            });
            return Ok(());
        }
        self.backend
            .rename_table(caller, tb_arn, src_ns, src_name, dst_ns, dst_name)
            .await
    }

    // ========================================================================
    // Column-Level Security (CLS) & Masking Policy DDL Executors
    // ========================================================================

    async fn resolve_masking_policy_target(
        &self,
        caller: &CallerInfo,
        parts: &[String],
        catalog_hint: Option<&str>,
    ) -> Result<(TbEntry, Vec<String>, String), Status> {
        match parts.len() {
            1 => {
                let tb = self.resolve_default_tb(caller, catalog_hint).await?;
                Ok((tb, Vec::new(), parts[0].clone()))
            }
            2 => {
                let buckets = self.backend.list_table_buckets(caller).await?;
                if let Some(b) = buckets.iter().find(|b| b.name == parts[0] || b.arn == parts[0]) {
                    Ok((b.clone(), Vec::new(), parts[1].clone()))
                } else {
                    let tb = self.resolve_default_tb(caller, catalog_hint).await?;
                    Ok((tb, vec![parts[0].clone()], parts[1].clone()))
                }
            }
            n if n >= 3 => {
                let tb = self.resolve_default_tb(caller, Some(&parts[0])).await?;
                Ok((tb, parts[1..n - 1].to_vec(), parts[n - 1].clone()))
            }
            _ => Err(Status::invalid_argument("Masking policy name must not be empty")),
        }
    }

    /// Execute:
    /// - `GRANT SELECT [(col1, col2, ...)] ON [TABLE] <tbl> TO <principal>`
    /// - `DENY SELECT [(col1, col2, ...)] ON [TABLE] <tbl> TO <principal>`
    /// - `REVOKE [SELECT | DENY | ALL [PRIVILEGES]] [(col1, col2, ...)] ON [TABLE] <tbl> FROM <principal>`
    async fn execute_cls_grant_deny_revoke(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
    ) -> Result<(), Status> {
        let parsed = parse_grant_deny_revoke_sql(sql)?;
        let tbl_parts = split_dotted_ident(&parsed.table_ident);
        let (tb, ns_levels, tname) = self
            .resolve_table_target(caller, &tbl_parts, catalog_hint)
            .await?;

        let loaded = self
            .backend
            .load_table(caller, &tb.arn, &ns_levels, &tname)
            .await?;
        let meta: TableMetadata = serde_json::from_str(&loaded.metadata_json)
            .map_err(|e| Status::internal(format!("Invalid TableMetadata: {e}")))?;
        let schema_fields = meta.current_schema().as_struct().fields();
        let all_field_ids: Vec<i32> = schema_fields.iter().map(|f| f.id).collect();

        let mut field_ids = Vec::new();
        for cname in &parsed.columns {
            let f = schema_fields
                .iter()
                .find(|f| f.name == *cname)
                .or_else(|| {
                    schema_fields
                        .iter()
                        .find(|f| f.name.eq_ignore_ascii_case(cname))
                })
                .ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "Column '{cname}' does not exist in table '{tname}'"
                    ))
                })?;
            field_ids.push(f.id);
        }

        let mut policy = TableClsPolicy::from_json_str(&loaded.cls_policy_json)
            .map_err(|e| Status::internal(format!("Corrupt cls_policy_json: {e}")))?;

        match parsed.verb {
            ClsVerb::Grant => {
                policy.apply_grant_or_deny(
                    &parsed.principal,
                    GrantEffect::Allow,
                    parsed.all_columns,
                    &field_ids,
                );
            }
            ClsVerb::Deny => {
                policy.apply_grant_or_deny(
                    &parsed.principal,
                    GrantEffect::Deny,
                    parsed.all_columns,
                    &field_ids,
                );
            }
            ClsVerb::Revoke(target_eff) => {
                policy.apply_revoke(
                    &parsed.principal,
                    target_eff,
                    parsed.all_columns,
                    &field_ids,
                    &all_field_ids,
                );
            }
        }

        let req_keys = policy.required_masking_policy_keys();
        self.backend
            .put_table_cls(
                caller,
                &tb.arn,
                &ns_levels,
                &tname,
                &policy.to_json_string(),
                &req_keys,
            )
            .await
    }

    /// Execute `CREATE [OR REPLACE] MASKING POLICY [IF NOT EXISTS] <name> AS (<param> <type>) RETURNS <ret_type> [-> | BODY] <expr>`
    async fn execute_create_masking_policy(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
    ) -> Result<(), Status> {
        let parsed = parse_create_masking_policy_sql(sql)?;
        validate_masking_policy_expr(
            &parsed.param_name,
            &parsed.param_type,
            &parsed.return_type,
            &parsed.body_expr,
        )
        .await?;

        let parts = split_dotted_ident(&parsed.policy_ident);
        let (tb, ns_levels, pname) = self
            .resolve_masking_policy_target(caller, &parts, catalog_hint)
            .await?;

        let def = MaskingPolicyDef {
            ns_levels,
            name: pname,
            param_name: parsed.param_name,
            param_type: parsed.param_type,
            return_type: parsed.return_type,
            body_expr: parsed.body_expr,
            created_by: caller.principal.clone(),
        };
        self.backend
            .create_masking_policy(caller, &tb.arn, &def, parsed.or_replace, parsed.if_not_exists)
            .await
    }

    /// Execute `ALTER MASKING POLICY <name> SET BODY [-> | =] <expr>`
    async fn execute_alter_masking_policy(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
    ) -> Result<(), Status> {
        let (policy_ident, new_body) = parse_alter_masking_policy_sql(sql)?;
        let parts = split_dotted_ident(&policy_ident);
        let (tb, ns_levels, pname) = self
            .resolve_masking_policy_target(caller, &parts, catalog_hint)
            .await?;

        let all = self.backend.list_masking_policies(caller, &tb.arn, None).await?;
        let existing = all
            .iter()
            .find(|p| p.name == pname && p.ns_levels == ns_levels)
            .ok_or_else(|| {
                Status::not_found(format!("Masking policy '{policy_ident}' does not exist"))
            })?;

        validate_masking_policy_expr(
            &existing.param_name,
            &existing.param_type,
            &existing.return_type,
            &new_body,
        )
        .await?;

        self.backend
            .alter_masking_policy(caller, &tb.arn, &ns_levels, &pname, &new_body)
            .await
    }

    /// Execute `DROP MASKING POLICY [IF EXISTS] <name>`
    async fn execute_drop_masking_policy(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
    ) -> Result<(), Status> {
        let tokens: Vec<&str> = sql.split_whitespace().collect();
        let mut idx = 3; // DROP MASKING POLICY
        let mut if_exists = false;
        if tokens.len() >= idx + 2
            && tokens[idx].eq_ignore_ascii_case("IF")
            && tokens[idx + 1].eq_ignore_ascii_case("EXISTS")
        {
            if_exists = true;
            idx += 2;
        }
        let ident = tokens
            .get(idx)
            .ok_or_else(|| Status::invalid_argument("DROP MASKING POLICY missing policy name"))?;
        let parts = split_dotted_ident(ident);
        let (tb, ns_levels, pname) = self
            .resolve_masking_policy_target(caller, &parts, catalog_hint)
            .await?;
        self.backend
            .drop_masking_policy(caller, &tb.arn, &ns_levels, &pname, if_exists)
            .await
    }

    /// Execute:
    /// - `ALTER TABLE <tbl> ALTER|MODIFY [COLUMN] <col> SET MASKING POLICY <policy>`
    /// - `ALTER TABLE <tbl> ALTER|MODIFY [COLUMN] <col> UNSET MASKING POLICY`
    async fn execute_alter_table_column_mask(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
    ) -> Result<(), Status> {
        let parsed = parse_alter_column_mask_sql(sql)?;
        let tbl_parts = split_dotted_ident(&parsed.table_ident);
        let (tb, ns_levels, tname) = self
            .resolve_table_target(caller, &tbl_parts, catalog_hint)
            .await?;

        let loaded = self
            .backend
            .load_table(caller, &tb.arn, &ns_levels, &tname)
            .await?;
        let meta: TableMetadata = serde_json::from_str(&loaded.metadata_json)
            .map_err(|e| Status::internal(format!("Invalid TableMetadata: {e}")))?;
        let full_arrow = schema_to_arrow_schema(meta.current_schema())
            .map_err(|e| Status::internal(format!("Schema conversion failed: {e}")))?;

        let field = meta
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .find(|f| f.name == parsed.column_name)
            .or_else(|| {
                meta.current_schema()
                    .as_struct()
                    .fields()
                    .iter()
                    .find(|f| f.name.eq_ignore_ascii_case(&parsed.column_name))
            })
            .ok_or_else(|| {
                Status::not_found(format!(
                    "Column '{}' not found in table '{tname}'",
                    parsed.column_name
                ))
            })?;

        let mut policy = TableClsPolicy::from_json_str(&loaded.cls_policy_json)
            .map_err(|e| Status::internal(format!("Corrupt cls_policy_json: {e}")))?;

        if let Some(pol_ident) = parsed.policy_ident {
            let pol_parts = split_dotted_ident(&pol_ident);
            let all_mps = self.backend.list_masking_policies(caller, &tb.arn, None).await?;
            let found_mp = if pol_parts.len() == 1 {
                let pname = &pol_parts[0];
                // Prefer policy in the table's namespace, then bucket-wide policy.
                all_mps
                    .iter()
                    .find(|p| p.name == *pname && p.ns_levels == ns_levels)
                    .or_else(|| all_mps.iter().find(|p| p.name == *pname && p.ns_levels.is_empty()))
            } else {
                let (mp_tb, mp_ns, mp_name) = self
                    .resolve_masking_policy_target(caller, &pol_parts, Some(&tb.arn))
                    .await?;
                if mp_tb.arn != tb.arn {
                    return Err(Status::invalid_argument(
                        "Masking policy must reside in the same Table Bucket as the target table",
                    ));
                }
                all_mps
                    .iter()
                    .find(|p| p.name == mp_name && p.ns_levels == mp_ns)
            };
            let mp = found_mp.ok_or_else(|| {
                Status::not_found(format!("Masking policy '{pol_ident}' does not exist"))
            })?;

            // Validate column Arrow data type matches masking policy signature.
            let arrow_field = full_arrow
                .field_with_name(&field.name)
                .map_err(|e| Status::internal(e.to_string()))?;
            if !types_compatible_for_mask(arrow_field.data_type(), &mp.param_type)
                || !types_compatible_for_mask(arrow_field.data_type(), &mp.return_type)
            {
                return Err(Status::invalid_argument(format!(
                    "Masking policy '{}' ({} -> {}) is incompatible with column '{}' type {:?}",
                    mp.name,
                    mp.param_type,
                    mp.return_type,
                    field.name,
                    arrow_field.data_type()
                )));
            }

            policy.set_column_mask(field.id, mp.ns_levels.clone(), mp.name.clone());
        } else {
            policy.unset_column_mask(field.id);
        }

        let req_keys = policy.required_masking_policy_keys();
        self.backend
            .put_table_cls(
                caller,
                &tb.arn,
                &ns_levels,
                &tname,
                &policy.to_json_string(),
                &req_keys,
            )
            .await
    }

    async fn execute_show_grants(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        let tokens: Vec<&str> = sql.split_whitespace().collect();
        // SHOW GRANTS ON [TABLE] <tbl>
        let mut idx = 2;
        if tokens.get(idx).map(|s| s.eq_ignore_ascii_case("ON")) == Some(true) {
            idx += 1;
        }
        if tokens.get(idx).map(|s| s.eq_ignore_ascii_case("TABLE")) == Some(true) {
            idx += 1;
        }
        let tbl_tok = tokens
            .get(idx)
            .ok_or_else(|| Status::invalid_argument("SHOW GRANTS ON [TABLE] missing table name"))?;
        let parts = split_dotted_ident(tbl_tok);
        let (tb, ns_levels, tname) = self
            .resolve_table_target(caller, &parts, catalog_hint)
            .await?;
        let loaded = self
            .backend
            .load_table(caller, &tb.arn, &ns_levels, &tname)
            .await?;
        let meta: TableMetadata = serde_json::from_str(&loaded.metadata_json)
            .map_err(|e| Status::internal(format!("Invalid TableMetadata: {e}")))?;
        let policy = TableClsPolicy::from_json_str(&loaded.cls_policy_json)
            .map_err(|e| Status::internal(e))?;
        let caller_ctx = caller_to_cls_ctx(caller, &loaded.owner_account_id);
        let show_all = caller_ctx.is_owner_or_admin();

        let id_to_name: HashMap<i32, String> = meta
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|f| (f.id, f.name.clone()))
            .collect();
        let ns_str = ns_levels.join(".");

        let mut cats = Vec::new();
        let mut nss = Vec::new();
        let mut tbls = Vec::new();
        let mut princs = Vec::new();
        let mut privs = Vec::new();
        let mut cols = Vec::new();
        let mut fids = Vec::new();

        for g in &policy.grants {
            if !show_all && !principal_matches(&g.principal, &caller_ctx) {
                continue;
            }
            let ptype = match g.effect {
                GrantEffect::Allow => "SELECT",
                GrantEffect::Deny => "DENY",
            };
            if g.all_columns {
                cats.push(tb.name.clone());
                nss.push(ns_str.clone());
                tbls.push(tname.clone());
                princs.push(g.principal.clone());
                privs.push(ptype.to_string());
                cols.push("*".to_string());
                fids.push(0i32);
            } else {
                for &fid in &g.field_ids {
                    cats.push(tb.name.clone());
                    nss.push(ns_str.clone());
                    tbls.push(tname.clone());
                    princs.push(g.principal.clone());
                    privs.push(ptype.to_string());
                    cols.push(
                        id_to_name
                            .get(&fid)
                            .cloned()
                            .unwrap_or_else(|| format!("<dropped:{fid}>")),
                    );
                    fids.push(fid);
                }
            }
        }

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("table_catalog", DataType::Utf8, false),
            Field::new("table_schema", DataType::Utf8, false),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("principal", DataType::Utf8, false),
            Field::new("privilege_type", DataType::Utf8, false),
            Field::new("column_name", DataType::Utf8, false),
            Field::new("field_id", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(cats)) as ArrayRef,
                Arc::new(StringArray::from(nss)) as ArrayRef,
                Arc::new(StringArray::from(tbls)) as ArrayRef,
                Arc::new(StringArray::from(princs)) as ArrayRef,
                Arc::new(StringArray::from(privs)) as ArrayRef,
                Arc::new(StringArray::from(cols)) as ArrayRef,
                Arc::new(Int32Array::from(fids)) as ArrayRef,
            ],
        )
        .map_err(|e| Status::internal(e.to_string()))?;
        Ok((schema, vec![batch]))
    }

    async fn execute_show_masking_policies(
        &self,
        caller: &CallerInfo,
        sql: &str,
        catalog_hint: Option<&str>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        let tokens: Vec<&str> = sql.split_whitespace().collect();
        let (tb, ns_opt) = if tokens.len() >= 5 && tokens[3].eq_ignore_ascii_case("IN") {
            if tokens[4].eq_ignore_ascii_case("CATALOG") && tokens.len() >= 6 {
                let tb = self
                    .resolve_default_tb(caller, Some(&unquote_ident(tokens[5])))
                    .await?;
                (tb, None)
            } else {
                let parts = split_dotted_ident(tokens[4]);
                let (tb, ns) = self
                    .resolve_namespace_target(caller, &parts, catalog_hint)
                    .await?;
                (tb, Some(ns))
            }
        } else {
            let tb = self.resolve_default_tb(caller, catalog_hint).await?;
            (tb, None)
        };

        let policies = self
            .backend
            .list_masking_policies(caller, &tb.arn, ns_opt.as_deref())
            .await?;
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("policy_catalog", DataType::Utf8, false),
            Field::new("policy_schema", DataType::Utf8, false),
            Field::new("policy_name", DataType::Utf8, false),
            Field::new("param_name", DataType::Utf8, false),
            Field::new("param_type", DataType::Utf8, false),
            Field::new("return_type", DataType::Utf8, false),
            Field::new("body", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![tb.name.clone(); policies.len()])) as ArrayRef,
                Arc::new(StringArray::from(
                    policies.iter().map(|p| p.ns_levels.join(".")).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    policies.iter().map(|p| p.name.clone()).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    policies.iter().map(|p| p.param_name.clone()).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    policies.iter().map(|p| p.param_type.clone()).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    policies.iter().map(|p| p.return_type.clone()).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    policies.iter().map(|p| p.body_expr.clone()).collect::<Vec<_>>(),
                )) as ArrayRef,
            ],
        )
        .map_err(|e| Status::internal(e.to_string()))?;
        Ok((schema, vec![batch]))
    }

    // ========================================================================
    // ADBC User-Table SELECT Execution via DataFusion (CLS + Masking Enforced)
    // ========================================================================

    async fn execute_user_table_query(
        &self,
        caller: &CallerInfo,
        raw_sql: &str,
        stmt: &Statement,
        catalog_hint: Option<&str>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        let mut refs = Vec::new();
        collect_query_table_refs(stmt, &mut refs);
        if refs.is_empty() {
            return Err(Status::invalid_argument("Query references no tables"));
        }

        let ctx = SessionContext::new();
        let mut catalogs: HashMap<String, Arc<MemoryCatalogProvider>> = HashMap::new();
        let mut schemas: HashMap<(String, String), Arc<MemorySchemaProvider>> = HashMap::new();
        let mut seen_tables: HashSet<Vec<String>> = HashSet::new();

        for parts in &refs {
            if classify_info_schema_ref(parts).is_some() {
                return Err(Status::unimplemented(
                    "Mixing INFORMATION_SCHEMA and user tables in a single SELECT is not supported",
                ));
            }
            if !seen_tables.insert(parts.clone()) {
                continue;
            }

            let (tb, ns_levels, tname) = self
                .resolve_table_target(caller, parts, catalog_hint)
                .await?;
            let loaded = self
                .backend
                .load_table(caller, &tb.arn, &ns_levels, &tname)
                .await?;
            let meta: TableMetadata = serde_json::from_str(&loaded.metadata_json)
                .map_err(|e| Status::internal(format!("Invalid TableMetadata: {e}")))?;
            let cls_policy = TableClsPolicy::from_json_str(&loaded.cls_policy_json)
                .map_err(|e| Status::internal(format!("Fail-closed CLS error: {e}")))?;
            let caller_ctx = caller_to_cls_ctx(caller, &loaded.owner_account_id);
            let eff = resolve_effective_cls(
                &caller_ctx,
                meta.current_schema(),
                &cls_policy,
                &loaded.masking_policies,
            )?;

            if eff.allowed_column_names.is_empty() {
                return Err(Status::permission_denied(format!(
                    "Principal '{}' has no permitted columns on table '{tname}'",
                    caller.principal
                )));
            }

            // Reject explicit projections OR WHERE/ORDER BY/GROUP BY/HAVING references
            // to any denied column BEFORE executing DataFusion!
            reject_denied_columns_in_query(stmt, &eff.denied_column_names, &caller.principal)?;

            // Scan table data (Parquet + unflushed CSEG tail) with denied columns already
            // pruned and column masks ALREADY applied (prevents WHERE inference side-channels).
            let (masked_schema, batches) = self
                .backend
                .scan_table(caller, &tb.arn, &ns_levels, &tname)
                .await?;

            let partitions = if batches.is_empty() {
                vec![vec![]]
            } else {
                vec![batches]
            };
            let mt = MemTable::try_new(masked_schema, partitions)
                .map_err(|e| Status::internal(format!("DataFusion MemTable failed: {e}")))?;

            // Register under exact catalog/schema/table names referenced in SQL.
            let (cat_key, sch_key, tbl_key) = match parts.as_slice() {
                [ns, tbl] => (
                    "datafusion".to_string(),
                    ns.to_ascii_lowercase(),
                    tbl.to_ascii_lowercase(),
                ),
                [cat, ns, tbl] => (
                    cat.to_ascii_lowercase(),
                    ns.to_ascii_lowercase(),
                    tbl.to_ascii_lowercase(),
                ),
                _ => (
                    "datafusion".to_string(),
                    ns_levels.join(".").to_ascii_lowercase(),
                    tname.to_ascii_lowercase(),
                ),
            };

            let sp = schemas
                .entry((cat_key.clone(), sch_key.clone()))
                .or_insert_with(|| Arc::new(MemorySchemaProvider::new()))
                .clone();
            let _ = sp.register_table(tbl_key, Arc::new(mt));

            let cp = catalogs
                .entry(cat_key.clone())
                .or_insert_with(|| Arc::new(MemoryCatalogProvider::new()))
                .clone();
            let _ = cp.register_schema(&sch_key, sp);
        }

        for (cat_key, cp) in catalogs {
            ctx.register_catalog(cat_key, cp);
        }

        let df = ctx
            .sql(raw_sql)
            .await
            .map_err(|e| Status::invalid_argument(format!("SQL query error: {e}")))?;
        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
        let batches = df
            .collect()
            .await
            .map_err(|e| Status::internal(format!("SQL execution error: {e}")))?;
        Ok((schema, batches))
    }

    // ========================================================================
    // INFORMATION_SCHEMA Virtual Tables via DataFusion (zero data-file scans)
    // ========================================================================

    async fn execute_information_schema_query(
        &self,
        caller: &CallerInfo,
        raw_sql: &str,
        stmt: &Statement,
        catalog_hint: Option<&str>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        let mut refs = Vec::new();
        collect_query_table_refs(stmt, &mut refs);

        let mut need_detailed_meta = false;
        let mut need_masking_policies = false;
        for parts in &refs {
            let Some(info_tbl) = classify_info_schema_ref(parts) else {
                return Err(Status::unimplemented(format!(
                    "Unsupported INFORMATION_SCHEMA reference '{}'",
                    parts.join(".")
                )));
            };
            if matches!(
                info_tbl.as_str(),
                "columns"
                    | "column_privileges"
                    | "policy_references"
                    | "snapshots"
                    | "refs"
                    | "history"
                    | "table_properties"
            ) {
                need_detailed_meta = true;
            }
            if matches!(info_tbl.as_str(), "masking_policies" | "policy_references") {
                need_masking_policies = true;
            }
        }

        // Gather live catalog snapshot for the authenticated caller.
        // If caller lacks account-wide ListTableBuckets (e.g. delegated Table Bucket policy),
        // fall back cleanly to the explicit catalog_hint via GetTableBucket.
        let buckets = match self.backend.list_table_buckets(caller).await {
            Ok(b) => b,
            Err(st) if st.code() == tonic::Code::PermissionDenied => {
                if let Some(h) = catalog_hint {
                    vec![self.backend.get_table_bucket(caller, h).await?]
                } else {
                    return Err(st);
                }
            }
            Err(st) => return Err(st),
        };
        let mut all_schemata = Vec::new();
        let mut all_tables = Vec::new();
        let mut all_columns = Vec::new();
        let mut all_col_privs = Vec::new();
        let mut all_masking_policies = Vec::new();
        let mut all_policy_refs = Vec::new();
        let mut all_snapshots = Vec::new();
        let mut all_refs = Vec::new();
        let mut all_history = Vec::new();
        let mut all_props = Vec::new();

        for tb in &buckets {
            if let Some(hint) = catalog_hint {
                if tb.name != hint && tb.arn != hint && refs.iter().all(|r| r.len() <= 3) {
                    // Still allow explicit catalog qualification if requested
                }
            }
            if need_masking_policies {
                if let Ok(mps) = self.backend.list_masking_policies(caller, &tb.arn, None).await {
                    for mp in mps {
                        all_masking_policies.push((
                            tb.name.clone(),
                            mp.ns_levels.join("."),
                            mp.name,
                            mp.param_name,
                            mp.param_type,
                            mp.return_type,
                            mp.body_expr,
                        ));
                    }
                }
            }
            let nss = match self.backend.list_namespaces(caller, &tb.arn).await {
                Ok(v) => v,
                Err(_) => continue,
            };
            for ns in &nss {
                all_schemata.push((tb.name.clone(), ns.levels.join("."), ns.namespace_id.clone()));
            }
            let tbls = match self.backend.list_tables(caller, &tb.arn, None).await {
                Ok(v) => v,
                Err(_) => continue,
            };
            for t in &tbls {
                let ns_str = t.ns_levels.join(".");
                all_tables.push((
                    tb.name.clone(),
                    ns_str.clone(),
                    t.name.clone(),
                    "TABLE".to_string(),
                    t.table_arn.clone(),
                    t.warehouse_location.clone(),
                    t.metadata_location.clone(),
                    t.format.clone(),
                    t.format_version,
                ));
                if need_detailed_meta {
                    if let Ok(loaded) = self
                        .backend
                        .load_table(caller, &tb.arn, &t.ns_levels, &t.name)
                        .await
                    {
                        if let Ok(meta) = serde_json::from_str::<TableMetadata>(&loaded.metadata_json)
                        {
                            let cls_policy = TableClsPolicy::from_json_str(&loaded.cls_policy_json)
                                .unwrap_or_default();
                            let caller_ctx = caller_to_cls_ctx(caller, &loaded.owner_account_id);
                            let eff_opt = resolve_effective_cls(
                                &caller_ctx,
                                meta.current_schema(),
                                &cls_policy,
                                &loaded.masking_policies,
                            )
                            .ok();
                            let id_to_name: HashMap<i32, String> = meta
                                .current_schema()
                                .as_struct()
                                .fields()
                                .iter()
                                .map(|f| (f.id, f.name.clone()))
                                .collect();

                            let mut ord = 0i32;
                            for f in meta.current_schema().as_struct().fields() {
                                if let Some(ref eff) = eff_opt {
                                    if !eff.allowed_field_ids.contains(&f.id) {
                                        continue;
                                    }
                                }
                                ord += 1;
                                let mask_name = eff_opt
                                    .as_ref()
                                    .and_then(|e| e.masks_by_field_id.get(&f.id))
                                    .map(|m| m.policy_name.clone())
                                    .unwrap_or_default();
                                all_columns.push((
                                    tb.name.clone(),
                                    ns_str.clone(),
                                    t.name.clone(),
                                    f.name.clone(),
                                    ord,
                                    f.id,
                                    if f.required { "NO".to_string() } else { "YES".to_string() },
                                    f.field_type.to_string(),
                                    f.doc.clone().unwrap_or_default(),
                                    mask_name,
                                ));
                            }

                            // Populate COLUMN_PRIVILEGES (admins see all; non-admins see matching grants)
                            let is_admin = caller_ctx.is_owner_or_admin();
                            for g in &cls_policy.grants {
                                if !is_admin && !principal_matches(&g.principal, &caller_ctx) {
                                    continue;
                                }
                                let ptype = match g.effect {
                                    GrantEffect::Allow => "SELECT",
                                    GrantEffect::Deny => "DENY",
                                };
                                if g.all_columns {
                                    all_col_privs.push((
                                        g.principal.clone(),
                                        tb.name.clone(),
                                        ns_str.clone(),
                                        t.name.clone(),
                                        "*".to_string(),
                                        0i32,
                                        ptype.to_string(),
                                    ));
                                } else {
                                    for &fid in &g.field_ids {
                                        let cname = id_to_name
                                            .get(&fid)
                                            .cloned()
                                            .unwrap_or_else(|| format!("<dropped:{fid}>"));
                                        all_col_privs.push((
                                            g.principal.clone(),
                                            tb.name.clone(),
                                            ns_str.clone(),
                                            t.name.clone(),
                                            cname,
                                            fid,
                                            ptype.to_string(),
                                        ));
                                    }
                                }
                            }

                            // Populate POLICY_REFERENCES
                            for (fid_str, binding) in &cls_policy.column_masks {
                                let fid = fid_str.parse::<i32>().unwrap_or(0);
                                if !is_admin {
                                    if let Some(ref eff) = eff_opt {
                                        if !eff.allowed_field_ids.contains(&fid) {
                                            continue;
                                        }
                                    }
                                }
                                let cname = id_to_name
                                    .get(&fid)
                                    .cloned()
                                    .unwrap_or_else(|| format!("<dropped:{fid}>"));
                                all_policy_refs.push((
                                    tb.name.clone(),
                                    binding.namespace.join("."),
                                    binding.policy_name.clone(),
                                    tb.name.clone(),
                                    ns_str.clone(),
                                    t.name.clone(),
                                    cname,
                                    fid,
                                ));
                            }
                            for (k, v) in meta.properties() {
                                all_props.push((
                                    tb.name.clone(),
                                    ns_str.clone(),
                                    t.name.clone(),
                                    k.clone(),
                                    v.clone(),
                                ));
                            }
                            if let Ok(val) =
                                serde_json::from_str::<serde_json::Value>(&loaded.metadata_json)
                            {
                                if let Some(snaps) = val.get("snapshots").and_then(|v| v.as_array())
                                {
                                    for s in snaps {
                                        all_snapshots.push((
                                            tb.name.clone(),
                                            ns_str.clone(),
                                            t.name.clone(),
                                            s["snapshot-id"].as_i64().unwrap_or(0),
                                            s["parent-snapshot-id"].as_i64(),
                                            s["sequence-number"].as_i64().unwrap_or(0),
                                            s["timestamp-ms"].as_i64().unwrap_or(0),
                                            s["manifest-list"]
                                                .as_str()
                                                .unwrap_or_default()
                                                .to_string(),
                                            s["summary"]["operation"]
                                                .as_str()
                                                .unwrap_or_default()
                                                .to_string(),
                                        ));
                                    }
                                }
                                if let Some(ref_map) = val.get("refs").and_then(|v| v.as_object()) {
                                    for (rname, rval) in ref_map {
                                        all_refs.push((
                                            tb.name.clone(),
                                            ns_str.clone(),
                                            t.name.clone(),
                                            rname.clone(),
                                            rval["type"]
                                                .as_str()
                                                .unwrap_or("branch")
                                                .to_string(),
                                            rval["snapshot-id"].as_i64().unwrap_or(0),
                                        ));
                                    }
                                }
                                if let Some(hist) =
                                    val.get("snapshot-log").and_then(|v| v.as_array())
                                {
                                    for h in hist {
                                        all_history.push((
                                            tb.name.clone(),
                                            ns_str.clone(),
                                            t.name.clone(),
                                            h["timestamp-ms"].as_i64().unwrap_or(0),
                                            h["snapshot-id"].as_i64().unwrap_or(0),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Build DataFusion SessionContext with virtual information_schema providers.
        let ctx = SessionContext::new();

        // Helper to build a MemorySchemaProvider populated with filtered virtual tables.
        let make_info_schema = |cat_filter: Option<&str>,
                                ns_filter: Option<&str>|
         -> Result<Arc<MemorySchemaProvider>, Status> {
            let sp = MemorySchemaProvider::new();

            // schemata
            {
                let rows: Vec<_> = all_schemata
                    .iter()
                    .filter(|(c, n, _)| {
                        cat_filter.map(|cf| c == cf).unwrap_or(true)
                            && ns_filter.map(|nf| n == nf).unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("catalog_name", DataType::Utf8, false),
                    Field::new("schema_name", DataType::Utf8, false),
                    Field::new("namespace_id", DataType::Utf8, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("schemata".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // tables
            {
                let rows: Vec<_> = all_tables
                    .iter()
                    .filter(|r| {
                        cat_filter.map(|cf| r.0 == cf).unwrap_or(true)
                            && ns_filter.map(|nf| r.1 == nf).unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("table_catalog", DataType::Utf8, false),
                    Field::new("table_schema", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("table_type", DataType::Utf8, false),
                    Field::new("table_arn", DataType::Utf8, false),
                    Field::new("warehouse_location", DataType::Utf8, false),
                    Field::new("metadata_location", DataType::Utf8, false),
                    Field::new("format", DataType::Utf8, false),
                    Field::new("format_version", DataType::Int32, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.3.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.4.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.5.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.6.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.7.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int32Array::from(
                            rows.iter().map(|r| r.8).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("tables".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // views (forward-compatible empty virtual table for pass 1)
            {
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("table_catalog", DataType::Utf8, false),
                    Field::new("table_schema", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("view_definition", DataType::Utf8, true),
                ]));
                let batch = RecordBatch::new_empty(schema.clone());
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("views".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // columns
            {
                let rows: Vec<_> = all_columns
                    .iter()
                    .filter(|r| {
                        cat_filter.map(|cf| r.0 == cf).unwrap_or(true)
                            && ns_filter.map(|nf| r.1 == nf).unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("table_catalog", DataType::Utf8, false),
                    Field::new("table_schema", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("column_name", DataType::Utf8, false),
                    Field::new("ordinal_position", DataType::Int32, false),
                    Field::new("field_id", DataType::Int32, false),
                    Field::new("is_nullable", DataType::Utf8, false),
                    Field::new("data_type", DataType::Utf8, false),
                    Field::new("comment", DataType::Utf8, false),
                    Field::new("masking_policy", DataType::Utf8, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.3.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int32Array::from(
                            rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int32Array::from(
                            rows.iter().map(|r| r.5).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.6.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.7.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.8.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.9.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("columns".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // column_privileges
            {
                let rows: Vec<_> = all_col_privs
                    .iter()
                    .filter(|r| {
                        cat_filter.map(|cf| r.1 == cf).unwrap_or(true)
                            && ns_filter.map(|nf| r.2 == nf).unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("grantee", DataType::Utf8, false),
                    Field::new("table_catalog", DataType::Utf8, false),
                    Field::new("table_schema", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("column_name", DataType::Utf8, false),
                    Field::new("field_id", DataType::Int32, false),
                    Field::new("privilege_type", DataType::Utf8, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.3.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.4.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int32Array::from(
                            rows.iter().map(|r| r.5).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.6.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("column_privileges".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // masking_policies
            {
                let rows: Vec<_> = all_masking_policies
                    .iter()
                    .filter(|r| {
                        cat_filter.map(|cf| r.0 == cf).unwrap_or(true)
                            && ns_filter
                                .map(|nf| r.1.is_empty() || r.1 == nf)
                                .unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("policy_catalog", DataType::Utf8, false),
                    Field::new("policy_schema", DataType::Utf8, false),
                    Field::new("policy_name", DataType::Utf8, false),
                    Field::new("param_name", DataType::Utf8, false),
                    Field::new("param_type", DataType::Utf8, false),
                    Field::new("return_type", DataType::Utf8, false),
                    Field::new("body", DataType::Utf8, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.3.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.4.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.5.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.6.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("masking_policies".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // policy_references
            {
                let rows: Vec<_> = all_policy_refs
                    .iter()
                    .filter(|r| {
                        cat_filter.map(|cf| r.3 == cf).unwrap_or(true)
                            && ns_filter.map(|nf| r.4 == nf).unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("policy_catalog", DataType::Utf8, false),
                    Field::new("policy_schema", DataType::Utf8, false),
                    Field::new("policy_name", DataType::Utf8, false),
                    Field::new("table_catalog", DataType::Utf8, false),
                    Field::new("table_schema", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("column_name", DataType::Utf8, false),
                    Field::new("field_id", DataType::Int32, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.3.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.4.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.5.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.6.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int32Array::from(
                            rows.iter().map(|r| r.7).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("policy_references".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // snapshots
            {
                let rows: Vec<_> = all_snapshots
                    .iter()
                    .filter(|r| {
                        cat_filter.map(|cf| r.0 == cf).unwrap_or(true)
                            && ns_filter.map(|nf| r.1 == nf).unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("table_catalog", DataType::Utf8, false),
                    Field::new("table_schema", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("snapshot_id", DataType::Int64, false),
                    Field::new("parent_snapshot_id", DataType::Int64, true),
                    Field::new("sequence_number", DataType::Int64, false),
                    Field::new("timestamp_ms", DataType::Int64, false),
                    Field::new("manifest_list", DataType::Utf8, false),
                    Field::new("operation", DataType::Utf8, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int64Array::from(
                            rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int64Array::from(
                            rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int64Array::from(
                            rows.iter().map(|r| r.5).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int64Array::from(
                            rows.iter().map(|r| r.6).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.7.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.8.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("snapshots".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // refs
            {
                let rows: Vec<_> = all_refs
                    .iter()
                    .filter(|r| {
                        cat_filter.map(|cf| r.0 == cf).unwrap_or(true)
                            && ns_filter.map(|nf| r.1 == nf).unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("table_catalog", DataType::Utf8, false),
                    Field::new("table_schema", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("ref_name", DataType::Utf8, false),
                    Field::new("ref_type", DataType::Utf8, false),
                    Field::new("snapshot_id", DataType::Int64, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.3.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.4.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int64Array::from(
                            rows.iter().map(|r| r.5).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("refs".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // history
            {
                let rows: Vec<_> = all_history
                    .iter()
                    .filter(|r| {
                        cat_filter.map(|cf| r.0 == cf).unwrap_or(true)
                            && ns_filter.map(|nf| r.1 == nf).unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("table_catalog", DataType::Utf8, false),
                    Field::new("table_schema", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("made_current_at_ms", DataType::Int64, false),
                    Field::new("snapshot_id", DataType::Int64, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int64Array::from(
                            rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(Int64Array::from(
                            rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("history".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            // table_properties
            {
                let rows: Vec<_> = all_props
                    .iter()
                    .filter(|r| {
                        cat_filter.map(|cf| r.0 == cf).unwrap_or(true)
                            && ns_filter.map(|nf| r.1 == nf).unwrap_or(true)
                    })
                    .collect();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("table_catalog", DataType::Utf8, false),
                    Field::new("table_schema", DataType::Utf8, false),
                    Field::new("table_name", DataType::Utf8, false),
                    Field::new("property_key", DataType::Utf8, false),
                    Field::new("property_value", DataType::Utf8, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.3.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                        Arc::new(StringArray::from(
                            rows.iter().map(|r| r.4.clone()).collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ],
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                let mt = MemTable::try_new(schema, vec![vec![batch]])
                    .map_err(|e| Status::internal(e.to_string()))?;
                sp.register_table("table_properties".to_string(), Arc::new(mt))
                    .map_err(|e| Status::internal(e.to_string()))?;
            }

            Ok(Arc::new(sp))
        };

        // 1. Register global `information_schema` on default catalog (`datafusion`).
        let default_cat = MemoryCatalogProvider::new();
        default_cat
            .register_schema(
                "information_schema",
                make_info_schema(catalog_hint, None)?,
            )
            .map_err(|e| Status::internal(e.to_string()))?;
        ctx.register_catalog("datafusion", Arc::new(default_cat));

        // 2. Register each Table Bucket as a catalog (`<tb>.information_schema.*`).
        let mut registered_cats: HashSet<String> = HashSet::new();
        for tb in &buckets {
            let key = tb.name.to_ascii_lowercase();
            let cp = MemoryCatalogProvider::new();
            cp.register_schema("information_schema", make_info_schema(Some(&tb.name), None)?)
                .map_err(|e| Status::internal(e.to_string()))?;
            ctx.register_catalog(key.clone(), Arc::new(cp));
            registered_cats.insert(key);
        }

        // 3. Register each Namespace as a DataFusion catalog so
        //    `SELECT * FROM <namespace>.INFORMATION_SCHEMA.TABLES` works directly!
        for (_, ns_name, _) in &all_schemata {
            let key = ns_name.to_ascii_lowercase();
            if !registered_cats.contains(&key) {
                let cp = MemoryCatalogProvider::new();
                cp.register_schema(
                    "information_schema",
                    make_info_schema(catalog_hint, Some(ns_name))?,
                )
                .map_err(|e| Status::internal(e.to_string()))?;
                ctx.register_catalog(key.clone(), Arc::new(cp));
                registered_cats.insert(key);
            }
        }

        // 4. Support 4-part `<catalog>.<namespace>.INFORMATION_SCHEMA.<table>` by rewriting
        //    to a synthetic `"<cat>__<ns>".information_schema.<table>` catalog!
        let mut exec_sql = raw_sql.to_string();
        for parts in &refs {
            if parts.len() == 4 && parts[2].eq_ignore_ascii_case("information_schema") {
                let synth_cat = format!(
                    "{}__{}",
                    parts[0].to_ascii_lowercase(),
                    parts[1].to_ascii_lowercase()
                );
                if !registered_cats.contains(&synth_cat) {
                    let cp = MemoryCatalogProvider::new();
                    cp.register_schema(
                        "information_schema",
                        make_info_schema(Some(&parts[0]), Some(&parts[1]))?,
                    )
                    .map_err(|e| Status::internal(e.to_string()))?;
                    ctx.register_catalog(synth_cat.clone(), Arc::new(cp));
                    registered_cats.insert(synth_cat.clone());
                }
                let pat = format!("{}.{}.{}.{}", parts[0], parts[1], parts[2], parts[3]);
                let repl = format!("\"{synth_cat}\".information_schema.{}", parts[3]);
                exec_sql = exec_sql.replace(&pat, &repl);
            }
        }

        let df = ctx
            .sql(&exec_sql)
            .await
            .map_err(|e| Status::invalid_argument(format!("SQL query error: {e}")))?;
        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
        let batches = df
            .collect()
            .await
            .map_err(|e| Status::internal(format!("SQL execution error: {e}")))?;
        Ok((schema, batches))
    }
}

trait IntoOk<T> {
    fn into_ok(self) -> Result<T, Status>;
}
impl<T> IntoOk<T> for T {
    fn into_ok(self) -> Result<T, Status> {
        Ok(self)
    }
}

#[tonic::async_trait]
impl<B: CatalogBackend> FlightSqlService for FlightSqlCatalogService<B> {
    type FlightService = FlightSqlCatalogService<B>;

    async fn do_handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        let caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/Handshake")
            .await?;
        let token = self.backend.mint_flight_token(&caller).await?;
        let mut resp = Response::new(Box::pin(stream::once(async {
            Ok(HandshakeResponse::default())
        }))
            as Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>);
        let val = MetadataValue::try_from(format!("Bearer {token}"))
            .map_err(|e| Status::internal(e.to_string()))?;
        resp.metadata_mut().insert("authorization", val);
        Ok(resp)
    }

    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/GetFlightInfo")
            .await?;
        let descriptor = request.into_inner();
        let builder = query.clone().into_builder(&self.sql_info);
        let schema = builder.schema();
        let info = Self::make_flight_info(query, descriptor, schema.as_ref())?;
        Ok(Response::new(info))
    }

    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let _caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoGet")
            .await?;
        let builder = query.into_builder(&self.sql_info);
        let schema = builder.schema();
        let batch = builder
            .build()
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Self::batches_to_stream(schema, vec![batch]))
    }

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/GetFlightInfo")
            .await?;
        let descriptor = request.into_inner();
        let schema = query.clone().into_builder().schema();
        let info = Self::make_flight_info(query, descriptor, schema.as_ref())?;
        Ok(Response::new(info))
    }

    async fn do_get_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoGet")
            .await?;
        let buckets = self.backend.list_table_buckets(&caller).await?;
        let mut builder = query.into_builder();
        let schema = builder.schema();
        for b in buckets {
            builder.append(b.name);
        }
        let batch = builder
            .build()
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Self::batches_to_stream(schema, vec![batch]))
    }

    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/GetFlightInfo")
            .await?;
        let descriptor = request.into_inner();
        let schema = query.clone().into_builder().schema();
        let info = Self::make_flight_info(query, descriptor, schema.as_ref())?;
        Ok(Response::new(info))
    }

    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoGet")
            .await?;
        let buckets = self.backend.list_table_buckets(&caller).await?;
        let catalog_filter = query.catalog.clone();
        let mut builder = query.into_builder();
        let schema = builder.schema();
        for tb in buckets {
            if let Some(ref cf) = catalog_filter {
                if tb.name != *cf && tb.arn != *cf {
                    continue;
                }
            }
            if let Ok(nss) = self.backend.list_namespaces(&caller, &tb.arn).await {
                for ns in nss {
                    builder.append(&tb.name, ns.levels.join("."));
                }
            }
        }
        let batch = builder
            .build()
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Self::batches_to_stream(schema, vec![batch]))
    }

    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/GetFlightInfo")
            .await?;
        let descriptor = request.into_inner();
        let schema = query.clone().into_builder().schema();
        let info = Self::make_flight_info(query, descriptor, schema.as_ref())?;
        Ok(Response::new(info))
    }

    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoGet")
            .await?;
        let buckets = self.backend.list_table_buckets(&caller).await?;
        let catalog_filter = query.catalog.clone();
        let include_schema = query.include_schema;
        let mut builder = query.into_builder();
        let schema = builder.schema();
        let empty_schema = ArrowSchema::empty();

        for tb in buckets {
            if let Some(ref cf) = catalog_filter {
                if tb.name != *cf && tb.arn != *cf {
                    continue;
                }
            }
            if let Ok(tbls) = self.backend.list_tables(&caller, &tb.arn, None).await {
                for t in tbls {
                    let ns_str = t.ns_levels.join(".");
                    let tbl_arrow_schema = if include_schema {
                        if let Ok(loaded) = self
                            .backend
                            .load_table(&caller, &tb.arn, &t.ns_levels, &t.name)
                            .await
                        {
                            serde_json::from_str::<TableMetadata>(&loaded.metadata_json)
                                .ok()
                                .and_then(|m| schema_to_arrow_schema(m.current_schema()).ok())
                                .unwrap_or_else(ArrowSchema::empty)
                        } else {
                            ArrowSchema::empty()
                        }
                    } else {
                        empty_schema.clone()
                    };
                    builder
                        .append(&tb.name, &ns_str, &t.name, "TABLE", &tbl_arrow_schema)
                        .map_err(|e| Status::internal(e.to_string()))?;
                }
            }
        }
        let batch = builder
            .build()
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Self::batches_to_stream(schema, vec![batch]))
    }

    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/GetFlightInfo")
            .await?;
        let descriptor = request.into_inner();
        let schema = query.clone().into_builder().schema();
        let info = Self::make_flight_info(query, descriptor, schema.as_ref())?;
        Ok(Response::new(info))
    }

    async fn do_get_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let _caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoGet")
            .await?;
        let mut builder = query.into_builder();
        let schema = builder.schema();
        builder.append("TABLE");
        let batch = builder
            .build()
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Self::batches_to_stream(schema, vec![batch]))
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/GetFlightInfo")
            .await?;
        let catalog_hint = Self::default_catalog_header(request.metadata());
        let txn_id = query
            .transaction_id
            .as_ref()
            .and_then(|b| std::str::from_utf8(b).ok())
            .filter(|s| !s.is_empty());

        let (schema, batches) = self
            .execute_sql_query(&caller, &query.query, catalog_hint.as_deref(), txn_id)
            .await?;
        let handle = self.store_ticket(schema.clone(), batches);
        let ticket_cmd = TicketStatementQuery {
            statement_handle: handle.into_bytes().into(),
        };
        let descriptor = request.into_inner();
        let info = Self::make_flight_info(ticket_cmd, descriptor, schema.as_ref())?;
        Ok(Response::new(info))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let _caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoGet")
            .await?;
        let id = std::str::from_utf8(&ticket.statement_handle)
            .map_err(|_| Status::invalid_argument("Invalid UTF-8 statement handle"))?;
        let (schema, batches) = self.take_ticket(id)?;
        Ok(Self::batches_to_stream(schema, batches))
    }

    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        self.execute_statement_update_meta(ticket, request.metadata()).await
    }

    async fn do_action_begin_transaction(
        &self,
        _query: ActionBeginTransactionRequest,
        request: Request<Action>,
    ) -> Result<ActionBeginTransactionResult, Status> {
        let caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoAction")
            .await?;
        let tid = Uuid::new_v4().to_string();
        self.txns.lock().unwrap().insert(
            tid.clone(),
            ActiveTxn {
                owner_account: caller.account_id,
                last_active: Instant::now(),
                ops: Vec::new(),
            },
        );
        Ok(ActionBeginTransactionResult {
            transaction_id: tid.into_bytes().into(),
        })
    }

    async fn do_action_end_transaction(
        &self,
        query: ActionEndTransactionRequest,
        request: Request<Action>,
    ) -> Result<(), Status> {
        let caller = self
            .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoAction")
            .await?;
        let tid = std::str::from_utf8(&query.transaction_id)
            .map_err(|_| Status::invalid_argument("Invalid transaction_id"))?;
        let active = {
            let mut map = self.txns.lock().unwrap();
            let Some(t) = map.get(tid) else {
                return Err(Status::not_found("Unknown or expired transaction ID"));
            };
            if t.owner_account != caller.account_id {
                return Err(Status::permission_denied(
                    "Transaction belongs to another account",
                ));
            }
            map.remove(tid).unwrap()
        };

        // EndTransaction::Commit == 1, Rollback == 2
        if query.action == 2 {
            return Ok(());
        }
        if query.action != 1 {
            return Err(Status::invalid_argument("Invalid EndTransaction action"));
        }

        // Fast atomic path: if all ops are CommitTable within the same Table Bucket,
        // submit as a single multi-table Percolator transaction!
        if !active.ops.is_empty()
            && active
                .ops
                .iter()
                .all(|o| matches!(o, BufferedOp::CommitTable { .. }))
        {
            let first_tb = match &active.ops[0] {
                BufferedOp::CommitTable { tb_ref, .. } => tb_ref.clone(),
                _ => unreachable!(),
            };
            if active.ops.iter().all(|o| match o {
                BufferedOp::CommitTable { tb_ref, .. } => tb_ref == &first_tb,
                _ => false,
            }) {
                let mut changes = Vec::new();
                for op in active.ops {
                    if let BufferedOp::CommitTable {
                        ns_levels,
                        name,
                        commit_req_json,
                        ..
                    } = op
                    {
                        let val: serde_json::Value =
                            serde_json::from_str(&commit_req_json).unwrap_or_default();
                        changes.push(serde_json::json!({
                            "identifier": {"namespace": ns_levels, "name": name},
                            "requirements": val["requirements"],
                            "updates": val["updates"],
                        }));
                    }
                }
                let changes_json = serde_json::Value::Array(changes).to_string();
                self.backend
                    .commit_transaction(&caller, &first_tb, &changes_json)
                    .await?;
                return Ok(());
            }
        }

        // Mixed DDL batch: apply buffered ops sequentially.
        for op in active.ops {
            match op {
                BufferedOp::CreateNamespace {
                    tb_ref,
                    levels,
                    props,
                } => {
                    self.backend
                        .create_namespace(&caller, &tb_ref, &levels, &props)
                        .await?;
                }
                BufferedOp::DropNamespace { tb_ref, levels } => {
                    self.backend.drop_namespace(&caller, &tb_ref, &levels).await?;
                }
                BufferedOp::CreateTable {
                    tb_ref,
                    ns_levels,
                    create_req_json,
                } => {
                    self.backend
                        .create_table(&caller, &tb_ref, &ns_levels, &create_req_json)
                        .await?;
                }
                BufferedOp::DropTable {
                    tb_ref,
                    ns_levels,
                    name,
                } => {
                    self.backend
                        .drop_table(&caller, &tb_ref, &ns_levels, &name)
                        .await?;
                }
                BufferedOp::RenameTable {
                    tb_ref,
                    src_ns,
                    src_name,
                    dst_ns,
                    dst_name,
                } => {
                    self.backend
                        .rename_table(&caller, &tb_ref, &src_ns, &src_name, &dst_ns, &dst_name)
                        .await?;
                }
                BufferedOp::CommitTable {
                    tb_ref,
                    ns_levels,
                    name,
                    commit_req_json,
                } => {
                    self.backend
                        .commit_table(&caller, &tb_ref, &ns_levels, &name, &commit_req_json)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

impl<B: CatalogBackend> FlightSqlCatalogService<B> {
    async fn execute_statement_update_meta(
        &self,
        ticket: CommandStatementUpdate,
        metadata: &MetadataMap,
    ) -> Result<i64, Status> {
        let caller = self
            .auth(metadata, "/arrow.flight.protocol.FlightService/DoPut")
            .await?;
        let catalog_hint = Self::default_catalog_header(metadata);
        let txn_id = ticket
            .transaction_id
            .as_ref()
            .and_then(|b| std::str::from_utf8(b).ok())
            .filter(|s| !s.is_empty());
        let trimmed = ticket.query.trim().trim_end_matches(';').trim();

        if self
            .try_execute_special_sql(&caller, trimmed, catalog_hint.as_deref(), txn_id)
            .await?
            .is_some()
        {
            return Ok(0);
        }

        let dialect = GenericDialect {};
        let stmts = Parser::parse_sql(&dialect, trimmed)
            .map_err(|e| Status::invalid_argument(format!("SQL parse error: {e}")))?;
        if stmts.len() != 1 {
            return Err(Status::invalid_argument(
                "Exactly one SQL statement per update is supported",
            ));
        }
        match &stmts[0] {
            Statement::Insert(_)
            | Statement::Update { .. }
            | Statement::Delete(_)
            | Statement::Merge { .. } => Err(Status::unimplemented(
                "DML statements are not supported by the RGW Iceberg metadata catalog",
            )),
            _ => {
                self.execute_ddl_statement(&caller, &stmts[0], catalog_hint.as_deref(), txn_id)
                    .await
            }
        }
    }
}

// ============================================================================
// Unified Flight Service: serves BOTH Flight SQL (ADBC) AND S3 Tables Streaming
// ============================================================================

struct UnifiedFlightService {
    sql: FlightSqlCatalogService<FfiCatalogBackend>,
    stream: crate::stream::StreamFlightHandler,
}

#[tonic::async_trait]
impl FlightService for UnifiedFlightService {
    type HandshakeStream = <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::HandshakeStream;
    type ListFlightsStream = <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::ListFlightsStream;
    type DoGetStream = futures::stream::BoxStream<'static, Result<arrow_flight::FlightData, Status>>;
    type DoPutStream = futures::stream::BoxStream<'static, Result<arrow_flight::PutResult, Status>>;
    type DoActionStream = futures::stream::BoxStream<'static, Result<arrow_flight::Result, Status>>;
    type ListActionsStream = <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::ListActionsStream;
    type DoExchangeStream = <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::DoExchangeStream;

    async fn handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::handshake(&self.sql, request).await
    }

    async fn list_flights(
        &self,
        request: Request<arrow_flight::Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::list_flights(&self.sql, request).await
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::get_flight_info(&self.sql, request).await
    }

    async fn poll_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<arrow_flight::PollInfo>, Status> {
        <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::poll_flight_info(&self.sql, request).await
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<arrow_flight::SchemaResult>, Status> {
        <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::get_schema(&self.sql, request).await
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let raw = &request.get_ref().ticket;
        if raw.starts_with(crate::stream::TICKET_PREFIX.as_bytes()) || raw.starts_with(b"{") {
            let caller = self
                .sql
                .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoGet")
                .await?;
            return self.stream.do_get(caller, request.into_inner()).await;
        }
        let resp = <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::do_get(&self.sql, request).await?;
        let (md, body, ext) = resp.into_parts();
        Ok(Response::from_parts(md, Box::pin(body), ext))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<arrow_flight::FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        use futures::StreamExt;
        let (md, ext, mut incoming) = request.into_parts();
        let Some(first_res) = incoming.next().await else {
            return Err(Status::invalid_argument("Empty DoPut stream"));
        };
        let first_msg = first_res?;
        let cmd_bytes = first_msg
            .flight_descriptor
            .as_ref()
            .map(|d| d.cmd.as_ref())
            .unwrap_or(&[]);

        if cmd_bytes.starts_with(b"{") {
            let caller = self
                .sql
                .auth(&md, "/arrow.flight.protocol.FlightService/DoPut")
                .await?;
            return self.stream.do_put(caller, first_msg, incoming).await;
        }

        // Standard Flight SQL DoPut (CommandStatementUpdate)
        let any = arrow_flight::sql::Any::decode(cmd_bytes)
            .map_err(|e| Status::invalid_argument(format!("Invalid Flight SQL DoPut Any: {e}")))?;
        let cmd = arrow_flight::sql::Command::try_from(any)
            .map_err(|e| Status::invalid_argument(format!("Invalid Flight SQL DoPut command: {e}")))?;
        match cmd {
            arrow_flight::sql::Command::CommandStatementUpdate(upd) => {
                let record_count = self.sql.execute_statement_update_meta(upd, &md).await?;
                let res = arrow_flight::sql::DoPutUpdateResult { record_count };
                let out = futures::stream::iter(vec![Ok(arrow_flight::PutResult {
                    app_metadata: res.as_any().encode_to_vec().into(),
                })]);
                let _ = ext;
                Ok(Response::new(Box::pin(out)))
            }
            other => Err(Status::unimplemented(format!(
                "Unsupported Flight SQL DoPut command: {other:?}"
            ))),
        }
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        if crate::stream::is_streaming_action(&request.get_ref().r#type) {
            let caller = self
                .sql
                .auth(request.metadata(), "/arrow.flight.protocol.FlightService/DoAction")
                .await?;
            return self.stream.do_action(caller, request.into_inner()).await;
        }
        let resp = <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::do_action(&self.sql, request).await?;
        let (md, body, ext) = resp.into_parts();
        Ok(Response::from_parts(md, Box::pin(body), ext))
    }

    async fn list_actions(
        &self,
        request: Request<arrow_flight::Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::list_actions(&self.sql, request).await
    }

    async fn do_exchange(
        &self,
        request: Request<Streaming<arrow_flight::FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        <FlightSqlCatalogService<FfiCatalogBackend> as FlightService>::do_exchange(&self.sql, request).await
    }
}

// ============================================================================
// Server Lifecycle Handle (FFI-owned)
// ============================================================================

pub struct RgwIcebergFlightServer {
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: Option<std::thread::JoinHandle<()>>,
}

impl RgwIcebergFlightServer {
    pub fn start(
        bind_addr: &str,
        tls_cert_path: Option<&str>,
        tls_key_path: Option<&str>,
        txn_idle_timeout_secs: u64,
        callbacks: RgwIcebergCatalogCallbacks,
        io_threads: u32,
        stream_cfg: crate::stream::StreamRuntimeConfig,
    ) -> Result<Self, String> {
        let addr: SocketAddr = bind_addr
            .parse()
            .map_err(|e| format!("Invalid Flight SQL bind address '{bind_addr}': {e}"))?;

        let tls_identity = match (tls_cert_path, tls_key_path) {
            (Some(cert), Some(key)) if !cert.is_empty() && !key.is_empty() => {
                let cert_pem = std::fs::read(cert)
                    .map_err(|e| format!("Failed to read TLS cert '{cert}': {e}"))?;
                let key_pem = std::fs::read(key)
                    .map_err(|e| format!("Failed to read TLS key '{key}': {e}"))?;
                Some(Identity::from_pem(cert_pem, key_pem))
            }
            _ => None,
        };

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(4)
            .max_blocking_threads(io_threads.max(1) as usize)
            .thread_name("rgw-iceberg-flight")
            .build()
            .map_err(|e| format!("Failed to create Tokio runtime: {e}"))?;

        let backend = Arc::new(FfiCatalogBackend {
            cbs: callbacks,
            stream_cfg: stream_cfg.clone(),
        });
        let sql_service = FlightSqlCatalogService::new(backend.clone());
        let txns_ref = sql_service.txns.clone();
        let unified = UnifiedFlightService {
            sql: sql_service,
            stream: StreamFlightHandler::new(backend, stream_cfg),
        };
        let idle_timeout = Duration::from_secs(txn_idle_timeout_secs.max(10));

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), String>>();

        let join_handle = std::thread::Builder::new()
            .name("rgw-iceberg-flight-main".to_string())
            .spawn(move || {
                rt.block_on(async move {
                    let listener = match tokio::net::TcpListener::bind(addr).await {
                        Ok(l) => l,
                        Err(e) => {
                            let _ = ready_tx.send(Err(format!("Failed to bind {addr}: {e}")));
                            return;
                        }
                    };
                    let _ = ready_tx.send(Ok(()));

                    // Spawn idle transaction reaper
                    let reaper = tokio::spawn(async move {
                        let mut tick = tokio::time::interval(Duration::from_secs(5));
                        loop {
                            tick.tick().await;
                            let now = Instant::now();
                            if let Ok(mut map) = txns_ref.lock() {
                                map.retain(|_, t| now.duration_since(t.last_active) < idle_timeout);
                            }
                        }
                    });

                    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
                    let mut builder = match tls_identity {
                        Some(id) => match Server::builder()
                            .tls_config(ServerTlsConfig::new().identity(id))
                        {
                            Ok(b) => b,
                            Err(_) => Server::builder(),
                        },
                        None => Server::builder(),
                    };

                    let _ = builder
                        .add_service(FlightServiceServer::new(unified))
                        .serve_with_incoming_shutdown(incoming, async move {
                            let _ = shutdown_rx.await;
                        })
                        .await;
                    reaper.abort();
                });
            })
            .map_err(|e| format!("Failed to spawn Flight SQL thread: {e}"))?;

        match ready_rx.recv_timeout(Duration::from_secs(10)) {
            Ok(Ok(())) => Ok(Self {
                shutdown_tx: Some(shutdown_tx),
                join_handle: Some(join_handle),
            }),
            Ok(Err(e)) => {
                let _ = join_handle.join();
                Err(e)
            }
            Err(_) => Err("Timed out waiting for Flight SQL listener bind".to_string()),
        }
    }

    pub fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(jh) = self.join_handle.take() {
            let _ = jh.join();
        }
    }
}

// ============================================================================
// SQL Helpers
// ============================================================================

fn zero_affected_result() -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "affected_rows",
        DataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![0i64])) as ArrayRef],
    )
    .map_err(|e| Status::internal(e.to_string()))?;
    Ok((schema, vec![batch]))
}

fn unquote_ident(s: &str) -> String {
    let s = s.trim();
    if (s.starts_with('"') && s.ends_with('"')) || (s.starts_with('`') && s.ends_with('`')) {
        s[1..s.len() - 1].to_string()
    } else {
        s.to_string()
    }
}

fn unquote_sql_str(s: &str) -> String {
    let s = s.trim();
    if (s.starts_with('\'') && s.ends_with('\'')) || (s.starts_with('"') && s.ends_with('"')) {
        s[1..s.len() - 1].to_string()
    } else {
        s.to_string()
    }
}

fn split_dotted_ident(s: &str) -> Vec<String> {
    s.split('.')
        .map(unquote_ident)
        .filter(|p| !p.is_empty())
        .collect()
}

fn object_name_parts(name: &ObjectName) -> Vec<String> {
    name.0
        .iter()
        .filter_map(|p| p.as_ident().map(|id| id.value.clone()))
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClsVerb {
    Grant,
    Deny,
    Revoke(Option<GrantEffect>),
}

#[derive(Debug, Clone)]
struct ParsedGrantDenyRevoke {
    verb: ClsVerb,
    all_columns: bool,
    columns: Vec<String>,
    table_ident: String,
    principal: String,
}

/// Find keyword (whole word, case-insensitive, outside quotes/parens) in `s`, returning byte start/end.
fn find_keyword_outside_quotes(s: &str, kw: &str) -> Option<(usize, usize)> {
    let bytes = s.as_bytes();
    let klen = kw.len();
    let mut in_sq = false;
    let mut in_dq = false;
    let mut paren_depth: usize = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_sq {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_sq = false;
            }
            i += 1;
            continue;
        }
        if in_dq {
            if b == b'"' {
                in_dq = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => {
                in_sq = true;
                i += 1;
                continue;
            }
            b'"' => {
                in_dq = true;
                i += 1;
                continue;
            }
            b'(' => {
                paren_depth += 1;
                i += 1;
                continue;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
                continue;
            }
            _ => {}
        }
        if paren_depth == 0 && i + klen <= bytes.len() {
            let prev_ok = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            let next_ok = i + klen == bytes.len()
                || !(bytes[i + klen].is_ascii_alphanumeric() || bytes[i + klen] == b'_');
            if prev_ok && next_ok && s[i..i + klen].eq_ignore_ascii_case(kw) {
                return Some((i, i + klen));
            }
        }
        i += 1;
    }
    None
}

fn parse_grant_deny_revoke_sql(sql: &str) -> Result<ParsedGrantDenyRevoke, Status> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let (on_start, on_end) = find_keyword_outside_quotes(trimmed, "ON").ok_or_else(|| {
        Status::invalid_argument("GRANT/DENY/REVOKE statement missing ON <table> clause")
    })?;
    let lhs = trimmed[..on_start].trim();
    let rhs = trimmed[on_end..].trim();

    let lhs_words: Vec<&str> = lhs.split_whitespace().collect();
    if lhs_words.is_empty() {
        return Err(Status::invalid_argument("Empty GRANT/DENY/REVOKE clause"));
    }
    let kw0 = lhs_words[0].to_ascii_uppercase();
    let (verb, after_verb) = match kw0.as_str() {
        "GRANT" => {
            let rest = lhs[lhs_words[0].len()..].trim();
            if !rest.to_ascii_uppercase().starts_with("SELECT") {
                return Err(Status::invalid_argument(
                    "Only GRANT SELECT [(columns)] ON <table> TO <principal> is supported",
                ));
            }
            (ClsVerb::Grant, rest["SELECT".len()..].trim())
        }
        "DENY" => {
            let rest = lhs[lhs_words[0].len()..].trim();
            if !rest.to_ascii_uppercase().starts_with("SELECT") {
                return Err(Status::invalid_argument(
                    "Only DENY SELECT [(columns)] ON <table> TO <principal> is supported",
                ));
            }
            (ClsVerb::Deny, rest["SELECT".len()..].trim())
        }
        "REVOKE" => {
            let rest = lhs[lhs_words[0].len()..].trim();
            let up = rest.to_ascii_uppercase();
            if up.starts_with("SELECT") {
                (ClsVerb::Revoke(Some(GrantEffect::Allow)), rest["SELECT".len()..].trim())
            } else if up.starts_with("DENY") {
                let mut r = rest["DENY".len()..].trim();
                if r.to_ascii_uppercase().starts_with("SELECT") {
                    r = r["SELECT".len()..].trim();
                }
                (ClsVerb::Revoke(Some(GrantEffect::Deny)), r)
            } else if up.starts_with("ALL") {
                let mut r = rest["ALL".len()..].trim();
                if r.to_ascii_uppercase().starts_with("PRIVILEGES") {
                    r = r["PRIVILEGES".len()..].trim();
                }
                (ClsVerb::Revoke(None), r)
            } else {
                return Err(Status::invalid_argument(
                    "REVOKE requires SELECT, DENY, or ALL [PRIVILEGES]",
                ));
            }
        }
        _ => return Err(Status::invalid_argument("Expected GRANT, DENY, or REVOKE")),
    };

    // Parse optional `(col1, col2, ...)` column list.
    let (all_columns, columns) = if after_verb.is_empty() {
        (true, Vec::new())
    } else if after_verb.starts_with('(') && after_verb.ends_with(')') {
        let inner = &after_verb[1..after_verb.len() - 1];
        let cols: Vec<String> = inner
            .split(',')
            .map(unquote_ident)
            .filter(|s| !s.is_empty())
            .collect();
        if cols.is_empty() {
            return Err(Status::invalid_argument("Column list in GRANT/DENY/REVOKE cannot be empty"));
        }
        (false, cols)
    } else {
        return Err(Status::invalid_argument(format!(
            "Unexpected clause '{after_verb}' before ON; expected optional (col1, col2, ...)"
        )));
    };

    // Parse `[TABLE] <tbl> (TO|FROM) <principal>`
    let target_kw = match verb {
        ClsVerb::Grant | ClsVerb::Deny => "TO",
        ClsVerb::Revoke(_) => "FROM",
    };
    let (p_start, p_end) = find_keyword_outside_quotes(rhs, target_kw).ok_or_else(|| {
        Status::invalid_argument(format!("Missing '{target_kw} <principal>' clause"))
    })?;
    let mut tbl_part = rhs[..p_start].trim();
    if tbl_part.len() >= 5 && tbl_part[..5].eq_ignore_ascii_case("TABLE") {
        let after_tbl = &tbl_part[5..];
        if after_tbl.starts_with(char::is_whitespace) {
            tbl_part = after_tbl.trim();
        }
    }
    if tbl_part.is_empty() {
        return Err(Status::invalid_argument("Missing table identifier after ON"));
    }
    let mut principal_part = rhs[p_end..].trim();
    // Optional `USER` / `ROLE` keyword before principal
    for prefix_kw in ["USER", "ROLE"] {
        if principal_part.len() > prefix_kw.len()
            && principal_part[..prefix_kw.len()].eq_ignore_ascii_case(prefix_kw)
            && principal_part[prefix_kw.len()..].starts_with(char::is_whitespace)
        {
            principal_part = principal_part[prefix_kw.len()..].trim();
            break;
        }
    }
    let principal = unquote_sql_str(principal_part);
    if principal.is_empty() {
        return Err(Status::invalid_argument("Missing principal in GRANT/DENY/REVOKE"));
    }

    Ok(ParsedGrantDenyRevoke {
        verb,
        all_columns,
        columns,
        table_ident: tbl_part.to_string(),
        principal,
    })
}

#[derive(Debug, Clone)]
struct ParsedCreateMaskingPolicy {
    or_replace: bool,
    if_not_exists: bool,
    policy_ident: String,
    param_name: String,
    param_type: String,
    return_type: String,
    body_expr: String,
}

fn parse_create_masking_policy_sql(sql: &str) -> Result<ParsedCreateMaskingPolicy, Status> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    // Locate `AS (` outside quotes.
    let (as_start, as_end) = find_keyword_outside_quotes(trimmed, "AS").ok_or_else(|| {
        Status::invalid_argument(
            "CREATE MASKING POLICY syntax: CREATE [OR REPLACE] MASKING POLICY [IF NOT EXISTS] <name> AS (<param> <type>) RETURNS <ret_type> -> <expr>",
        )
    })?;
    let header = trimmed[..as_start].trim();
    let rest = trimmed[as_end..].trim();

    let htoks: Vec<&str> = header.split_whitespace().collect();
    let mut idx = 0;
    if htoks.get(idx).map(|s| s.eq_ignore_ascii_case("CREATE")) != Some(true) {
        return Err(Status::invalid_argument("Expected CREATE"));
    }
    idx += 1;
    let mut or_replace = false;
    if htoks.get(idx).map(|s| s.eq_ignore_ascii_case("OR")) == Some(true)
        && htoks.get(idx + 1).map(|s| s.eq_ignore_ascii_case("REPLACE")) == Some(true)
    {
        or_replace = true;
        idx += 2;
    }
    if htoks.get(idx).map(|s| s.eq_ignore_ascii_case("MASKING")) != Some(true)
        || htoks.get(idx + 1).map(|s| s.eq_ignore_ascii_case("POLICY")) != Some(true)
    {
        return Err(Status::invalid_argument("Expected MASKING POLICY"));
    }
    idx += 2;
    let mut if_not_exists = false;
    if htoks.get(idx).map(|s| s.eq_ignore_ascii_case("IF")) == Some(true)
        && htoks.get(idx + 1).map(|s| s.eq_ignore_ascii_case("NOT")) == Some(true)
        && htoks.get(idx + 2).map(|s| s.eq_ignore_ascii_case("EXISTS")) == Some(true)
    {
        if_not_exists = true;
        idx += 3;
    }
    let policy_ident = htoks
        .get(idx)
        .ok_or_else(|| Status::invalid_argument("Missing masking policy name"))?
        .to_string();

    // Parse `(<param_name> <param_type>)`
    if !rest.starts_with('(') {
        return Err(Status::invalid_argument("Expected (<param_name> <param_type>) after AS"));
    }
    let close_paren = rest
        .find(')')
        .ok_or_else(|| Status::invalid_argument("Unclosed parameter list '(' in MASKING POLICY"))?;
    let param_inner = rest[1..close_paren].trim();
    let mut param_parts = param_inner.splitn(2, char::is_whitespace);
    let param_name = unquote_ident(
        param_parts
            .next()
            .ok_or_else(|| Status::invalid_argument("Missing parameter name"))?,
    );
    let param_type = param_parts
        .next()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Status::invalid_argument("Missing parameter type"))?;

    let after_param = rest[close_paren + 1..].trim();
    let (ret_start, ret_end) =
        find_keyword_outside_quotes(after_param, "RETURNS").ok_or_else(|| {
            Status::invalid_argument("Missing RETURNS <type> clause in CREATE MASKING POLICY")
        })?;
    if ret_start != 0 {
        return Err(Status::invalid_argument(
            "Expected RETURNS immediately after parameter list",
        ));
    }
    let after_ret = after_param[ret_end..].trim();

    // Split `<return_type>` and `<body_expr>` on `->` or `BODY`.
    let (return_type, body_expr) = if let Some(arrow_pos) = after_ret.find("->") {
        (
            after_ret[..arrow_pos].trim().to_string(),
            after_ret[arrow_pos + 2..].trim().to_string(),
        )
    } else if let Some((b_start, b_end)) = find_keyword_outside_quotes(after_ret, "BODY") {
        (
            after_ret[..b_start].trim().to_string(),
            after_ret[b_end..].trim().to_string(),
        )
    } else {
        return Err(Status::invalid_argument(
            "Missing '->' or 'BODY' before masking policy expression",
        ));
    };

    if return_type.is_empty() || body_expr.is_empty() {
        return Err(Status::invalid_argument(
            "Masking policy return type and body expression must not be empty",
        ));
    }

    Ok(ParsedCreateMaskingPolicy {
        or_replace,
        if_not_exists,
        policy_ident,
        param_name,
        param_type,
        return_type,
        body_expr,
    })
}

fn parse_alter_masking_policy_sql(sql: &str) -> Result<(String, String), Status> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let (set_start, set_end) = find_keyword_outside_quotes(trimmed, "SET").ok_or_else(|| {
        Status::invalid_argument("ALTER MASKING POLICY syntax: ALTER MASKING POLICY <name> SET BODY -> <expr>")
    })?;
    let header = trimmed[..set_start].trim();
    let htoks: Vec<&str> = header.split_whitespace().collect();
    if htoks.len() < 4 {
        return Err(Status::invalid_argument("ALTER MASKING POLICY missing policy name"));
    }
    let policy_ident = htoks[3].to_string();

    let mut rhs = trimmed[set_end..].trim();
    if rhs.len() >= 4 && rhs[..4].eq_ignore_ascii_case("BODY") {
        rhs = rhs[4..].trim();
    } else {
        return Err(Status::invalid_argument("Expected SET BODY -> <expr>"));
    }
    if let Some(rest) = rhs.strip_prefix("->") {
        rhs = rest.trim();
    } else if let Some(rest) = rhs.strip_prefix('=') {
        rhs = rest.trim();
    }
    if rhs.is_empty() {
        return Err(Status::invalid_argument("Masking policy body expression cannot be empty"));
    }
    Ok((policy_ident, rhs.to_string()))
}

#[derive(Debug, Clone)]
struct ParsedAlterColumnMask {
    table_ident: String,
    column_name: String,
    policy_ident: Option<String>, // Some => SET, None => UNSET
}

fn parse_alter_column_mask_sql(sql: &str) -> Result<ParsedAlterColumnMask, Status> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let toks: Vec<&str> = trimmed.split_whitespace().collect();
    // ALTER TABLE <tbl> (ALTER|MODIFY) [COLUMN] <col> (SET MASKING POLICY <pol> | UNSET MASKING POLICY)
    if toks.len() < 7
        || !toks[0].eq_ignore_ascii_case("ALTER")
        || !toks[1].eq_ignore_ascii_case("TABLE")
    {
        return Err(Status::invalid_argument(
            "Invalid ALTER TABLE ... MASKING POLICY syntax",
        ));
    }
    let table_ident = toks[2].to_string();
    let mut idx = 3;
    if !(toks[idx].eq_ignore_ascii_case("ALTER") || toks[idx].eq_ignore_ascii_case("MODIFY")) {
        return Err(Status::invalid_argument("Expected ALTER COLUMN or MODIFY COLUMN"));
    }
    idx += 1;
    if toks.get(idx).map(|s| s.eq_ignore_ascii_case("COLUMN")) == Some(true) {
        idx += 1;
    }
    let column_name = unquote_ident(
        toks.get(idx)
            .ok_or_else(|| Status::invalid_argument("Missing column name"))?,
    );
    idx += 1;

    let action = toks
        .get(idx)
        .ok_or_else(|| Status::invalid_argument("Expected SET or UNSET MASKING POLICY"))?;
    if action.eq_ignore_ascii_case("SET") {
        if toks.get(idx + 1).map(|s| s.eq_ignore_ascii_case("MASKING")) != Some(true)
            || toks.get(idx + 2).map(|s| s.eq_ignore_ascii_case("POLICY")) != Some(true)
        {
            return Err(Status::invalid_argument("Expected SET MASKING POLICY <policy_name>"));
        }
        let pol = toks
            .get(idx + 3)
            .ok_or_else(|| Status::invalid_argument("Missing masking policy name"))?;
        Ok(ParsedAlterColumnMask {
            table_ident,
            column_name,
            policy_ident: Some(pol.to_string()),
        })
    } else if action.eq_ignore_ascii_case("UNSET") {
        if toks.get(idx + 1).map(|s| s.eq_ignore_ascii_case("MASKING")) != Some(true)
            || toks.get(idx + 2).map(|s| s.eq_ignore_ascii_case("POLICY")) != Some(true)
        {
            return Err(Status::invalid_argument("Expected UNSET MASKING POLICY"));
        }
        Ok(ParsedAlterColumnMask {
            table_ident,
            column_name,
            policy_ident: None,
        })
    } else {
        Err(Status::invalid_argument("Expected SET or UNSET MASKING POLICY"))
    }
}

fn collect_query_table_refs(stmt: &Statement, out: &mut Vec<Vec<String>>) {
    if let Statement::Query(q) = stmt {
        let mut cte_names: HashSet<String> = HashSet::new();
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                collect_set_expr_refs(&cte.query.body, out, &cte_names);
                cte_names.insert(cte.alias.name.value.to_ascii_lowercase());
            }
        }
        collect_set_expr_refs(&q.body, out, &cte_names);
    }
}

fn collect_set_expr_refs(
    expr: &SetExpr,
    out: &mut Vec<Vec<String>>,
    cte_names: &HashSet<String>,
) {
    match expr {
        SetExpr::Select(sel) => {
            for twj in &sel.from {
                collect_table_with_joins(twj, out, cte_names);
            }
        }
        SetExpr::Query(q) => {
            let mut inner_ctes = cte_names.clone();
            if let Some(with) = &q.with {
                for cte in &with.cte_tables {
                    collect_set_expr_refs(&cte.query.body, out, &inner_ctes);
                    inner_ctes.insert(cte.alias.name.value.to_ascii_lowercase());
                }
            }
            collect_set_expr_refs(&q.body, out, &inner_ctes);
        }
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_refs(left, out, cte_names);
            collect_set_expr_refs(right, out, cte_names);
        }
        _ => {}
    }
}

fn collect_table_with_joins(
    twj: &TableWithJoins,
    out: &mut Vec<Vec<String>>,
    cte_names: &HashSet<String>,
) {
    collect_table_factor(&twj.relation, out, cte_names);
    for j in &twj.joins {
        collect_table_factor(&j.relation, out, cte_names);
    }
}

fn collect_table_factor(
    tf: &TableFactor,
    out: &mut Vec<Vec<String>>,
    cte_names: &HashSet<String>,
) {
    match tf {
        TableFactor::Table { name, .. } => {
            let parts = object_name_parts(name);
            if parts.len() == 1 && cte_names.contains(&parts[0].to_ascii_lowercase()) {
                return;
            }
            out.push(parts);
        }
        TableFactor::Derived { subquery, .. } => {
            collect_set_expr_refs(&subquery.body, out, cte_names);
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_table_with_joins(table_with_joins, out, cte_names);
        }
        _ => {}
    }
}

/// Returns Some(info_table_lowercase) if `parts` references an INFORMATION_SCHEMA virtual table:
/// - `information_schema.<table>` (2 parts)
/// - `<ns_or_cat>.information_schema.<table>` (3 parts)
/// - `<cat>.<ns>.information_schema.<table>` (4 parts)
fn classify_info_schema_ref(parts: &[String]) -> Option<String> {
    const VALID: &[&str] = &[
        "schemata",
        "tables",
        "views",
        "columns",
        "column_privileges",
        "masking_policies",
        "policy_references",
        "snapshots",
        "refs",
        "history",
        "table_properties",
    ];
    let (schema_idx, tbl_idx) = match parts.len() {
        2 => (0, 1),
        3 => (1, 2),
        4 => (2, 3),
        _ => return None,
    };
    if !parts[schema_idx].eq_ignore_ascii_case("information_schema") {
        return None;
    }
    let tbl = parts[tbl_idx].to_ascii_lowercase();
    if VALID.contains(&tbl.as_str()) {
        Some(tbl)
    } else {
        None
    }
}

fn sql_type_to_iceberg(dt: &SqlDataType) -> Result<Type, Status> {
    match dt {
        SqlDataType::Boolean | SqlDataType::Bool => Ok(Type::Primitive(PrimitiveType::Boolean)),
        SqlDataType::Int(_)
        | SqlDataType::Integer(_)
        | SqlDataType::Int4(_)
        | SqlDataType::SmallInt(_)
        | SqlDataType::TinyInt(_) => Ok(Type::Primitive(PrimitiveType::Int)),
        SqlDataType::BigInt(_) | SqlDataType::Int8(_) | SqlDataType::Int64 => {
            Ok(Type::Primitive(PrimitiveType::Long))
        }
        SqlDataType::Float(_) | SqlDataType::Real | SqlDataType::Float4 => {
            Ok(Type::Primitive(PrimitiveType::Float))
        }
        SqlDataType::Double(_) | SqlDataType::DoublePrecision | SqlDataType::Float8 | SqlDataType::Float64 => {
            Ok(Type::Primitive(PrimitiveType::Double))
        }
        SqlDataType::Varchar(_)
        | SqlDataType::Char(_)
        | SqlDataType::Text
        | SqlDataType::String(_) => Ok(Type::Primitive(PrimitiveType::String)),
        SqlDataType::Date => Ok(Type::Primitive(PrimitiveType::Date)),
        SqlDataType::Time(_, _) => Ok(Type::Primitive(PrimitiveType::Time)),
        SqlDataType::Timestamp(_, tz) => {
            let s = format!("{tz:?}");
            if s.contains("WithTimeZone") {
                Ok(Type::Primitive(PrimitiveType::Timestamptz))
            } else {
                Ok(Type::Primitive(PrimitiveType::Timestamp))
            }
        }
        SqlDataType::Uuid => Ok(Type::Primitive(PrimitiveType::Uuid)),
        SqlDataType::Binary(_)
        | SqlDataType::Varbinary(_)
        | SqlDataType::Bytea
        | SqlDataType::Blob(_) => Ok(Type::Primitive(PrimitiveType::Binary)),
        SqlDataType::Decimal(info) | SqlDataType::Numeric(info) => {
            let s = format!("{info}");
            let nums: Vec<u32> = s
                .trim_matches(|c| c == '(' || c == ')')
                .split(',')
                .filter_map(|p| p.trim().parse::<u32>().ok())
                .collect();
            let (p, sc) = match nums.as_slice() {
                [p, sc] => (*p, *sc),
                [p] => (*p, 0),
                _ => (38, 10),
            };
            Type::decimal(p, sc)
                .map_err(|e| Status::invalid_argument(format!("Invalid decimal({p},{sc}): {e}")))
        }
        SqlDataType::Custom(name, _) => {
            let s = object_name_parts(name).join(".").to_ascii_lowercase();
            match s.as_str() {
                "long" => Ok(Type::Primitive(PrimitiveType::Long)),
                "string" => Ok(Type::Primitive(PrimitiveType::String)),
                "timestamptz" => Ok(Type::Primitive(PrimitiveType::Timestamptz)),
                other => Err(Status::invalid_argument(format!(
                    "Unsupported Iceberg column type '{other}'"
                ))),
            }
        }
        other => Err(Status::invalid_argument(format!(
            "Unsupported SQL column type '{other}'"
        ))),
    }
}

// ============================================================================
// End-to-End Flight SQL Unit & Integration Tests (Loopback gRPC)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata;
    use arrow_array::Array;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use tonic::transport::Endpoint;

    #[derive(Default)]
    struct MockState {
        buckets: Vec<TbEntry>,
        namespaces: HashMap<String, Vec<NsEntry>>,
        tables: HashMap<(String, Vec<String>, String), LoadedTable>,
        masking_policies: HashMap<String, Vec<MaskingPolicyDef>>,
        table_data: HashMap<(String, Vec<String>, String), Vec<RecordBatch>>,
    }

    struct MockBackend {
        state: Mutex<MockState>,
    }

    impl MockBackend {
        fn with_default_bucket() -> Self {
            let mut st = MockState::default();
            let arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/analytics".to_string();
            st.buckets.push(TbEntry {
                name: "analytics".to_string(),
                arn: arn.clone(),
                table_bucket_id: "tb-uuid-1".to_string(),
            });
            st.namespaces.insert(arn, Vec::new());
            Self {
                state: Mutex::new(st),
            }
        }

        fn insert_mock_rows(&self, ns: &[&str], table: &str, batch: RecordBatch) {
            let mut st = self.state.lock().unwrap();
            let arn = st.buckets[0].arn.clone();
            let key = (
                arn,
                ns.iter().map(|s| s.to_string()).collect(),
                table.to_string(),
            );
            st.table_data.entry(key).or_default().push(batch);
        }
    }

    #[async_trait::async_trait]
    impl CatalogBackend for MockBackend {
        async fn authenticate(&self, hdrs: AuthHeaders) -> Result<CallerInfo, Status> {
            if hdrs.authorization == "Bearer valid-token"
                || hdrs.authorization.starts_with("AWS4-HMAC-SHA256")
            {
                Ok(CallerInfo {
                    raw_json: r#"{"account_id":"123456789012","principal":"arn:aws:iam::123456789012:root","tenant":"","user_id":"root","is_root":true,"is_admin":true,"has_account":true}"#
                        .to_string(),
                    account_id: "123456789012".to_string(),
                    principal: "arn:aws:iam::123456789012:root".to_string(),
                    tenant: String::new(),
                    user_id: "root".to_string(),
                    is_root: true,
                    is_admin: true,
                    has_account: true,
                })
            } else if hdrs.authorization == "Bearer analyst-token" {
                Ok(CallerInfo {
                    raw_json: r#"{"account_id":"123456789012","principal":"arn:aws:iam::123456789012:user/analyst","tenant":"","user_id":"analyst","is_root":false,"is_admin":false,"has_account":true}"#
                        .to_string(),
                    account_id: "123456789012".to_string(),
                    principal: "arn:aws:iam::123456789012:user/analyst".to_string(),
                    tenant: String::new(),
                    user_id: "analyst".to_string(),
                    is_root: false,
                    is_admin: false,
                    has_account: true,
                })
            } else if hdrs.authorization == "Bearer stranger-token" {
                Ok(CallerInfo {
                    raw_json: r#"{"account_id":"123456789012","principal":"arn:aws:iam::123456789012:user/stranger","tenant":"","user_id":"stranger","is_root":false,"is_admin":false,"has_account":true}"#
                        .to_string(),
                    account_id: "123456789012".to_string(),
                    principal: "arn:aws:iam::123456789012:user/stranger".to_string(),
                    tenant: String::new(),
                    user_id: "stranger".to_string(),
                    is_root: false,
                    is_admin: false,
                    has_account: true,
                })
            } else {
                Err(Status::unauthenticated("missing or invalid credentials"))
            }
        }

        async fn mint_flight_token(&self, _caller: &CallerInfo) -> Result<String, Status> {
            Ok("valid-token".to_string())
        }

        async fn list_table_buckets(&self, _caller: &CallerInfo) -> Result<Vec<TbEntry>, Status> {
            Ok(self.state.lock().unwrap().buckets.clone())
        }

        async fn get_table_bucket(&self, _caller: &CallerInfo, tb_ref: &str) -> Result<TbEntry, Status> {
            let st = self.state.lock().unwrap();
            st.buckets
                .iter()
                .find(|b| b.name == tb_ref || b.arn == tb_ref)
                .cloned()
                .ok_or_else(|| Status::not_found(format!("table bucket '{tb_ref}' not found")))
        }

        async fn list_namespaces(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
        ) -> Result<Vec<NsEntry>, Status> {
            let st = self.state.lock().unwrap();
            Ok(st.namespaces.get(tb_ref).cloned().unwrap_or_default())
        }

        async fn create_namespace(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
            levels: &[String],
            props: &HashMap<String, String>,
        ) -> Result<(), Status> {
            let mut st = self.state.lock().unwrap();
            let entry = st.namespaces.entry(tb_ref.to_string()).or_default();
            if entry.iter().any(|n| n.levels == levels) {
                return Err(Status::already_exists("namespace exists"));
            }
            entry.push(NsEntry {
                levels: levels.to_vec(),
                namespace_id: Uuid::new_v4().to_string(),
                properties: props.clone(),
            });
            Ok(())
        }

        async fn drop_namespace(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
            levels: &[String],
        ) -> Result<(), Status> {
            let mut st = self.state.lock().unwrap();
            let has_tbl = st
                .tables
                .keys()
                .any(|(tb, ns, _)| tb == tb_ref && ns == levels);
            if has_tbl {
                return Err(Status::failed_precondition("namespace not empty"));
            }
            let entry = st.namespaces.entry(tb_ref.to_string()).or_default();
            let before = entry.len();
            entry.retain(|n| n.levels != levels);
            if entry.len() == before {
                return Err(Status::not_found("namespace not found"));
            }
            Ok(())
        }

        async fn list_tables(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: Option<&[String]>,
        ) -> Result<Vec<TblSummary>, Status> {
            let st = self.state.lock().unwrap();
            let mut out = Vec::new();
            for ((tb, ns, name), lt) in &st.tables {
                if tb != tb_ref {
                    continue;
                }
                if let Some(f) = ns_levels {
                    if ns.as_slice() != f {
                        continue;
                    }
                }
                out.push(TblSummary {
                    ns_levels: ns.clone(),
                    name: name.clone(),
                    table_arn: lt.table_arn.clone(),
                    warehouse_location: lt.warehouse_location.clone(),
                    metadata_location: lt.metadata_location.clone(),
                    format: "ICEBERG".to_string(),
                    format_version: 2,
                });
            }
            out.sort_by(|a, b| a.name.cmp(&b.name));
            Ok(out)
        }

        async fn load_table(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: &[String],
            name: &str,
        ) -> Result<LoadedTable, Status> {
            let st = self.state.lock().unwrap();
            let mut lt = st
                .tables
                .get(&(tb_ref.to_string(), ns_levels.to_vec(), name.to_string()))
                .cloned()
                .ok_or_else(|| Status::not_found("table not found"))?;
            lt.masking_policies = st
                .masking_policies
                .get(tb_ref)
                .cloned()
                .unwrap_or_default();
            Ok(lt)
        }

        async fn create_table(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: &[String],
            create_req_json: &str,
        ) -> Result<(), Status> {
            let v: serde_json::Value = serde_json::from_str(create_req_json)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let name = v["name"].as_str().unwrap_or_default().to_string();
            let uuid = Uuid::new_v4().to_string();
            let loc = format!("s3://s3t-tb-uuid-1/{uuid}");
            let meta = metadata::create_table_metadata(create_req_json, &loc, &uuid, 2)
                .map_err(|e| Status::invalid_argument(e.message))?;
            let mut st = self.state.lock().unwrap();
            let key = (tb_ref.to_string(), ns_levels.to_vec(), name);
            if st.tables.contains_key(&key) {
                return Err(Status::already_exists("table exists"));
            }
            st.tables.insert(
                key,
                LoadedTable {
                    metadata_location: format!("{loc}/metadata/{}", meta.next_metadata_filename),
                    metadata_json: meta.metadata_json,
                    table_arn: format!("{tb_ref}/table/{uuid}"),
                    warehouse_location: loc,
                    owner_account_id: "123456789012".to_string(),
                    cls_policy_json: String::new(),
                    masking_policies: Vec::new(),
                },
            );
            Ok(())
        }

        async fn commit_table(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: &[String],
            name: &str,
            commit_req_json: &str,
        ) -> Result<(), Status> {
            let mut st = self.state.lock().unwrap();
            let key = (tb_ref.to_string(), ns_levels.to_vec(), name.to_string());
            let cur = st
                .tables
                .get(&key)
                .cloned()
                .ok_or_else(|| Status::not_found("table not found"))?;
            let out = metadata::commit_table_updates(
                Some(&cur.metadata_json),
                Some(&cur.metadata_location),
                commit_req_json,
                &cur.warehouse_location,
                None,
            )
            .map_err(|e| Status::invalid_argument(e.message))?;
            st.tables.insert(
                key,
                LoadedTable {
                    metadata_location: format!(
                        "{}/metadata/{}",
                        cur.warehouse_location, out.next_metadata_filename
                    ),
                    metadata_json: out.metadata_json,
                    table_arn: cur.table_arn,
                    warehouse_location: cur.warehouse_location,
                    owner_account_id: cur.owner_account_id,
                    cls_policy_json: cur.cls_policy_json,
                    masking_policies: Vec::new(),
                },
            );
            Ok(())
        }

        async fn commit_transaction(
            &self,
            caller: &CallerInfo,
            tb_ref: &str,
            changes_json: &str,
        ) -> Result<(), Status> {
            let arr: Vec<serde_json::Value> = serde_json::from_str(changes_json)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            for ch in arr {
                let ns: Vec<String> = serde_json::from_value(ch["identifier"]["namespace"].clone())
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                let name = ch["identifier"]["name"].as_str().unwrap_or_default();
                let req = serde_json::json!({
                    "requirements": ch["requirements"],
                    "updates": ch["updates"],
                })
                .to_string();
                self.commit_table(caller, tb_ref, &ns, name, &req).await?;
            }
            Ok(())
        }

        async fn drop_table(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: &[String],
            name: &str,
        ) -> Result<(), Status> {
            let mut st = self.state.lock().unwrap();
            let key = (tb_ref.to_string(), ns_levels.to_vec(), name.to_string());
            if st.tables.remove(&key).is_none() {
                return Err(Status::not_found("table not found"));
            }
            Ok(())
        }

        async fn rename_table(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
            src_ns: &[String],
            src_name: &str,
            dst_ns: &[String],
            dst_name: &str,
        ) -> Result<(), Status> {
            let mut st = self.state.lock().unwrap();
            let skey = (tb_ref.to_string(), src_ns.to_vec(), src_name.to_string());
            let dkey = (tb_ref.to_string(), dst_ns.to_vec(), dst_name.to_string());
            if st.tables.contains_key(&dkey) {
                return Err(Status::already_exists("destination exists"));
            }
            let tbl = st
                .tables
                .remove(&skey)
                .ok_or_else(|| Status::not_found("source not found"))?;
            st.tables.insert(dkey, tbl);
            Ok(())
        }

        async fn put_table_cls(
            &self,
            caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: &[String],
            name: &str,
            cls_policy_json: &str,
            required_masking_policy_keys: &[String],
        ) -> Result<(), Status> {
            if !caller.is_admin && !caller.is_root {
                return Err(Status::permission_denied("Not authorized to perform s3tables:PutTablePolicy"));
            }
            let mut st = self.state.lock().unwrap();
            let mps = st.masking_policies.get(tb_ref).cloned().unwrap_or_default();
            for req_k in required_masking_policy_keys {
                let exists = mps
                    .iter()
                    .any(|p| crate::cls::masking_policy_percolator_key(&p.ns_levels, &p.name) == *req_k);
                if !exists {
                    return Err(Status::not_found(format!("Masking policy '{req_k}' does not exist")));
                }
            }
            let key = (tb_ref.to_string(), ns_levels.to_vec(), name.to_string());
            let tbl = st
                .tables
                .get_mut(&key)
                .ok_or_else(|| Status::not_found("table not found"))?;
            tbl.cls_policy_json = cls_policy_json.to_string();
            Ok(())
        }

        async fn create_masking_policy(
            &self,
            caller: &CallerInfo,
            tb_ref: &str,
            def: &MaskingPolicyDef,
            or_replace: bool,
            if_not_exists: bool,
        ) -> Result<(), Status> {
            if !caller.is_admin && !caller.is_root {
                return Err(Status::permission_denied(
                    "Not authorized to perform s3tables:PutTableBucketPolicy",
                ));
            }
            let mut st = self.state.lock().unwrap();
            let list = st.masking_policies.entry(tb_ref.to_string()).or_default();
            if let Some(pos) = list
                .iter()
                .position(|p| p.name == def.name && p.ns_levels == def.ns_levels)
            {
                if or_replace {
                    list[pos] = def.clone();
                    return Ok(());
                }
                if if_not_exists {
                    return Ok(());
                }
                return Err(Status::already_exists("masking policy already exists"));
            }
            list.push(def.clone());
            Ok(())
        }

        async fn alter_masking_policy(
            &self,
            caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: &[String],
            name: &str,
            body_expr: &str,
        ) -> Result<(), Status> {
            if !caller.is_admin && !caller.is_root {
                return Err(Status::permission_denied(
                    "Not authorized to perform s3tables:PutTableBucketPolicy",
                ));
            }
            let mut st = self.state.lock().unwrap();
            let list = st.masking_policies.entry(tb_ref.to_string()).or_default();
            let mp = list
                .iter_mut()
                .find(|p| p.name == name && p.ns_levels == ns_levels)
                .ok_or_else(|| Status::not_found("masking policy not found"))?;
            mp.body_expr = body_expr.to_string();
            Ok(())
        }

        async fn drop_masking_policy(
            &self,
            caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: &[String],
            name: &str,
            if_exists: bool,
        ) -> Result<(), Status> {
            if !caller.is_admin && !caller.is_root {
                return Err(Status::permission_denied(
                    "Not authorized to perform s3tables:PutTableBucketPolicy",
                ));
            }
            let mut st = self.state.lock().unwrap();
            // Refuse drop if attached to any table column
            for ((tb, _, tname), lt) in &st.tables {
                if tb != tb_ref || lt.cls_policy_json.is_empty() {
                    continue;
                }
                if let Ok(pol) = TableClsPolicy::from_json_str(&lt.cls_policy_json) {
                    if pol
                        .column_masks
                        .values()
                        .any(|b| b.policy_name == name && b.namespace == ns_levels)
                    {
                        return Err(Status::already_exists(format!(
                            "Masking policy '{name}' is still attached to table '{tname}'"
                        )));
                    }
                }
            }
            let list = st.masking_policies.entry(tb_ref.to_string()).or_default();
            let before = list.len();
            list.retain(|p| !(p.name == name && p.ns_levels == ns_levels));
            if list.len() == before && !if_exists {
                return Err(Status::not_found("masking policy not found"));
            }
            Ok(())
        }

        async fn list_masking_policies(
            &self,
            _caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: Option<&[String]>,
        ) -> Result<Vec<MaskingPolicyDef>, Status> {
            let st = self.state.lock().unwrap();
            let all = st.masking_policies.get(tb_ref).cloned().unwrap_or_default();
            Ok(match ns_levels {
                Some(ns) => all.into_iter().filter(|p| p.ns_levels == ns).collect(),
                None => all,
            })
        }

        async fn scan_table(
            &self,
            caller: &CallerInfo,
            tb_ref: &str,
            ns_levels: &[String],
            name: &str,
        ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
            let (loaded, raw_batches) = {
                let st = self.state.lock().unwrap();
                let key = (tb_ref.to_string(), ns_levels.to_vec(), name.to_string());
                let mut lt = st
                    .tables
                    .get(&key)
                    .cloned()
                    .ok_or_else(|| Status::not_found("table not found"))?;
                lt.masking_policies = st
                    .masking_policies
                    .get(tb_ref)
                    .cloned()
                    .unwrap_or_default();
                let data = st.table_data.get(&key).cloned().unwrap_or_default();
                (lt, data)
            };
            let meta: TableMetadata = serde_json::from_str(&loaded.metadata_json)
                .map_err(|e| Status::internal(e.to_string()))?;
            let cls_policy = TableClsPolicy::from_json_str(&loaded.cls_policy_json)
                .map_err(Status::internal)?;
            let caller_ctx = caller_to_cls_ctx(caller, &loaded.owner_account_id);
            let eff = resolve_effective_cls(
                &caller_ctx,
                meta.current_schema(),
                &cls_policy,
                &loaded.masking_policies,
            )?;
            let full_arrow = Arc::new(
                schema_to_arrow_schema(meta.current_schema())
                    .map_err(|e| Status::internal(e.to_string()))?,
            );
            let mut fields = Vec::new();
            for cname in &eff.allowed_column_names {
                let f = full_arrow.field_with_name(cname).unwrap();
                if eff.masks_by_column.contains_key(cname) {
                    fields.push(f.clone().with_nullable(true));
                } else {
                    fields.push(f.clone());
                }
            }
            let result_schema = Arc::new(ArrowSchema::new_with_metadata(
                fields,
                full_arrow.metadata().clone(),
            ));
            let mut proj_batches = Vec::new();
            for rb in raw_batches {
                let p = crate::segment::project_batch_to_schema(&rb, result_schema.clone())
                    .map_err(Status::internal)?;
                proj_batches.push(p);
            }
            let masks = eff.masks_for_columns(&eff.allowed_column_names);
            crate::cls::apply_column_masks(proj_batches, result_schema, &masks, &caller_ctx).await
        }
    }

    async fn fetch_all_batches(
        client: &mut FlightSqlServiceClient<tonic::transport::Channel>,
        info: FlightInfo,
    ) -> Vec<RecordBatch> {
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let stream = client.do_get(ticket).await.unwrap();
        stream.try_collect().await.unwrap()
    }

    #[tokio::test]
    async fn test_flight_sql_end_to_end_information_schema_and_ddl() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

        let backend = Arc::new(MockBackend::with_default_bucket());
        let svc = FlightSqlCatalogService::new(backend);
        let (tx, rx) = oneshot::channel::<()>();

        let srv_task = tokio::spawn(async move {
            Server::builder()
                .add_service(FlightServiceServer::new(svc))
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = rx.await;
                })
                .await
                .unwrap();
        });

        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = FlightSqlServiceClient::new(channel);

        // 1. Handshake auth with SigV4 header -> returns Bearer token
        client.set_header("authorization", "AWS4-HMAC-SHA256 Credential=test/20261215/us-east-1/s3tables/aws4_request");
        let _ = client.handshake("", "").await.unwrap();
        client.set_token("valid-token".to_string());

        // 2. Standard Flight SQL metadata RPC: GetCatalogs
        let cat_info = client.get_catalogs().await.unwrap();
        let cat_batches = fetch_all_batches(&mut client, cat_info).await;
        assert_eq!(cat_batches[0].num_rows(), 1);

        // 3. SQL DDL: CREATE NAMESPACE + CREATE TABLE
        client
            .execute_update("CREATE NAMESPACE sales".to_string(), None)
            .await
            .unwrap();
        client
            .execute_update(
                "CREATE TABLE sales.orders (id BIGINT NOT NULL, amount DOUBLE, customer STRING)"
                    .to_string(),
                None,
            )
            .await
            .unwrap();

        // 4. SELECT * FROM <namespace>.INFORMATION_SCHEMA.TABLES
        let info = client
            .execute("SELECT table_name, table_schema, format FROM sales.INFORMATION_SCHEMA.TABLES".to_string(), None)
            .await
            .unwrap();
        let batches = fetch_all_batches(&mut client, info).await;
        assert_eq!(batches[0].num_rows(), 1);
        let tname_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(tname_col.value(0), "orders");

        // 5. SELECT FROM sales.INFORMATION_SCHEMA.COLUMNS
        let col_info = client
            .execute(
                "SELECT column_name, data_type, is_nullable FROM sales.INFORMATION_SCHEMA.COLUMNS WHERE table_name = 'orders' ORDER BY ordinal_position".to_string(),
                None,
            )
            .await
            .unwrap();
        let col_batches = fetch_all_batches(&mut client, col_info).await;
        assert_eq!(col_batches[0].num_rows(), 3);
        let cname_col = col_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(cname_col.value(0), "id");
        assert_eq!(cname_col.value(1), "amount");
        assert_eq!(cname_col.value(2), "customer");

        // 6. Standard Flight SQL GetTables with include_schema=true
        let tbl_info = client
            .get_tables(arrow_flight::sql::CommandGetTables {
                catalog: Some("analytics".to_string()),
                db_schema_filter_pattern: Some("sales".to_string()),
                table_name_filter_pattern: None,
                table_types: vec!["TABLE".to_string()],
                include_schema: true,
            })
            .await
            .unwrap();
        let tbl_batches = fetch_all_batches(&mut client, tbl_info).await;
        assert_eq!(tbl_batches[0].num_rows(), 1);

        // 7. ALTER TABLE ADD COLUMN + SET TBLPROPERTIES + Transaction commit
        let tid = client.begin_transaction().await.unwrap();
        client
            .execute_update(
                "ALTER TABLE sales.orders ADD COLUMN status STRING".to_string(),
                Some(tid.clone()),
            )
            .await
            .unwrap();
        client
            .execute_update(
                "ALTER TABLE sales.orders SET TBLPROPERTIES ('owner'='analytics')".to_string(),
                Some(tid.clone()),
            )
            .await
            .unwrap();
        client
            .end_transaction(tid, arrow_flight::sql::EndTransaction::Commit)
            .await
            .unwrap();

        let desc_info = client
            .execute("DESCRIBE sales.orders".to_string(), None)
            .await
            .unwrap();
        let desc_batches = fetch_all_batches(&mut client, desc_info).await;
        assert_eq!(desc_batches[0].num_rows(), 4);

        // 8. Verify user-table SELECT works (empty table -> 0 rows) while DML remains UNIMPLEMENTED
        let sel_info = client
            .execute("SELECT * FROM sales.orders".to_string(), None)
            .await
            .unwrap();
        let sel_batches = fetch_all_batches(&mut client, sel_info).await;
        let sel_rows: usize = sel_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(sel_rows, 0);

        let err_ins = client
            .execute_update(
                "INSERT INTO sales.orders VALUES (1, 9.99, 'alice', 'open')".to_string(),
                None,
            )
            .await
            .unwrap_err();
        assert!(err_ins.to_string().contains("not supported"));

        // 9. RENAME + DROP TABLE + DROP NAMESPACE
        client
            .execute_update("ALTER TABLE sales.orders RENAME TO sales.orders_v2".to_string(), None)
            .await
            .unwrap();
        client
            .execute_update("DROP TABLE sales.orders_v2".to_string(), None)
            .await
            .unwrap();
        client
            .execute_update("DROP NAMESPACE sales".to_string(), None)
            .await
            .unwrap();

        let _ = tx.send(());
        srv_task.await.unwrap();
    }

    #[tokio::test]
    async fn test_flight_sql_cls_ddl_masking_and_select() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

        let backend = Arc::new(MockBackend::with_default_bucket());
        let svc = FlightSqlCatalogService::new(backend.clone());
        let (tx, rx) = oneshot::channel::<()>();

        let srv_task = tokio::spawn(async move {
            Server::builder()
                .add_service(FlightServiceServer::new(svc))
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = rx.await;
                })
                .await
                .unwrap();
        });

        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut admin = FlightSqlServiceClient::new(channel.clone());
        admin.set_token("valid-token".to_string());

        let mut analyst = FlightSqlServiceClient::new(channel.clone());
        analyst.set_token("analyst-token".to_string());

        let mut stranger = FlightSqlServiceClient::new(channel);
        stranger.set_token("stranger-token".to_string());

        // 1. Setup namespace + table + sample rows
        admin
            .execute_update("CREATE NAMESPACE hr".to_string(), None)
            .await
            .unwrap();
        admin
            .execute_update(
                "CREATE TABLE hr.employees (id BIGINT NOT NULL, name STRING, salary BIGINT, ssn STRING)"
                    .to_string(),
                None,
            )
            .await
            .unwrap();

        let data_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("salary", DataType::Int64, true),
            Field::new("ssn", DataType::Utf8, true),
        ]));
        let sample_batch = RecordBatch::try_new(
            data_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("Alice"), Some("Bob")])),
                Arc::new(Int64Array::from(vec![Some(150000), Some(120000)])),
                Arc::new(StringArray::from(vec![
                    Some("123-45-6789"),
                    Some("987-65-4321"),
                ])),
            ],
        )
        .unwrap();
        backend.insert_mock_rows(&["hr"], "employees", sample_batch);

        // 2. Non-admin cannot execute CLS DDL (must fail PERMISSION_DENIED)
        let denied_ddl = analyst
            .execute_update(
                "GRANT SELECT (id) ON hr.employees TO 'arn:aws:iam::123456789012:user/analyst'"
                    .to_string(),
                None,
            )
            .await
            .unwrap_err();
        assert!(denied_ddl.to_string().contains("Not authorized"), "err={denied_ddl}");

        // 3. Admin grants analyst (id, name, ssn) — withholding salary!
        admin
            .execute_update(
                "GRANT SELECT (id, name, ssn) ON hr.employees TO 'arn:aws:iam::123456789012:user/analyst'"
                    .to_string(),
                None,
            )
            .await
            .unwrap();

        // 4. Admin creates masking policy on ssn and attaches it
        admin
            .execute_update(
                "CREATE MASKING POLICY hr.mask_ssn AS (val STRING) RETURNS STRING -> \
                 CASE WHEN IS_ADMIN() THEN val ELSE CONCAT('***-**-', RIGHT(val, 4)) END"
                    .to_string(),
                None,
            )
            .await
            .unwrap();
        admin
            .execute_update(
                "ALTER TABLE hr.employees ALTER COLUMN ssn SET MASKING POLICY hr.mask_ssn"
                    .to_string(),
                None,
            )
            .await
            .unwrap();

        // 5. DROP MASKING POLICY while attached MUST fail!
        assert!(admin
            .execute_update("DROP MASKING POLICY hr.mask_ssn".to_string(), None)
            .await
            .is_err());

        // 6. Analyst SELECT * -> sees ONLY (id, name, ssn) with masked ssn (salary pruned!)
        let a_info = analyst
            .execute("SELECT * FROM hr.employees ORDER BY id".to_string(), None)
            .await
            .unwrap();
        let a_batches = fetch_all_batches(&mut analyst, a_info).await;
        let a_schema = a_batches[0].schema();
        let col_names: Vec<&str> = a_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(col_names, vec!["id", "name", "ssn"]);
        let a_ssn = a_batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(a_ssn.value(0), "***-**-6789");
        assert_eq!(a_ssn.value(1), "***-**-4321");

        // 7. Admin SELECT * -> sees ALL 4 columns + unmasked ssn (IS_ADMIN() = true)
        let r_info = admin
            .execute("SELECT * FROM hr.employees ORDER BY id".to_string(), None)
            .await
            .unwrap();
        let r_batches = fetch_all_batches(&mut admin, r_info).await;
        assert_eq!(r_batches[0].num_columns(), 4);
        let r_ssn = r_batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(r_ssn.value(0), "123-45-6789");

        // 8. Analyst explicit projection OR WHERE probe on denied `salary` -> PERMISSION_DENIED!
        let err_proj = analyst
            .execute("SELECT salary FROM hr.employees".to_string(), None)
            .await
            .unwrap_err();
        assert!(err_proj.to_string().contains("not accessible"), "err={err_proj}");

        let err_where = analyst
            .execute("SELECT id FROM hr.employees WHERE salary > 100000".to_string(), None)
            .await
            .unwrap_err();
        assert!(err_where.to_string().contains("not accessible"), "err={err_where}");

        // 9. Side-channel check on MASKED column: WHERE ssn = '123-45-6789' returns 0 rows!
        let probe_info = analyst
            .execute(
                "SELECT id FROM hr.employees WHERE ssn = '123-45-6789'".to_string(),
                None,
            )
            .await
            .unwrap();
        let probe_batches = fetch_all_batches(&mut analyst, probe_info).await;
        let probe_rows: usize = probe_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(probe_rows, 0);

        // 10. Ungranted stranger fails closed under allowlist mode!
        assert!(stranger
            .execute("SELECT * FROM hr.employees".to_string(), None)
            .await
            .is_err());

        // 11. Introspection: INFORMATION_SCHEMA.COLUMNS, COLUMN_PRIVILEGES, MASKING_POLICIES, POLICY_REFERENCES, SHOW GRANTS
        let info_cols = analyst
            .execute(
                "SELECT column_name, masking_policy FROM hr.INFORMATION_SCHEMA.COLUMNS WHERE table_name = 'employees' ORDER BY ordinal_position"
                    .to_string(),
                None,
            )
            .await
            .unwrap();
        let ic_batches = fetch_all_batches(&mut analyst, info_cols).await;
        assert_eq!(ic_batches[0].num_rows(), 3); // salary omitted!

        let info_privs = admin
            .execute(
                "SELECT grantee, column_name, privilege_type FROM hr.INFORMATION_SCHEMA.COLUMN_PRIVILEGES"
                    .to_string(),
                None,
            )
            .await
            .unwrap();
        let ip_batches = fetch_all_batches(&mut admin, info_privs).await;
        assert_eq!(ip_batches[0].num_rows(), 3);

        let info_refs = admin
            .execute(
                "SELECT policy_name, column_name FROM hr.INFORMATION_SCHEMA.POLICY_REFERENCES"
                    .to_string(),
                None,
            )
            .await
            .unwrap();
        let ir_batches = fetch_all_batches(&mut admin, info_refs).await;
        assert_eq!(ir_batches[0].num_rows(), 1);

        // 12. ALTER TABLE RENAME COLUMN ssn TO tax_id -> field_id=4 stays masked!
        admin
            .execute_update(
                "ALTER TABLE hr.employees RENAME COLUMN ssn TO tax_id".to_string(),
                None,
            )
            .await
            .unwrap();
        // Update mock data column name to match schema rename
        {
            let mut st = backend.state.lock().unwrap();
            let key = (
                st.buckets[0].arn.clone(),
                vec!["hr".to_string()],
                "employees".to_string(),
            );
            let renamed_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, true),
                Field::new("salary", DataType::Int64, true),
                Field::new("tax_id", DataType::Utf8, true),
            ]));
            let old = st.table_data.get(&key).unwrap()[0].clone();
            let new_rb = RecordBatch::try_new(renamed_schema, old.columns().to_vec()).unwrap();
            st.table_data.insert(key, vec![new_rb]);
        }
        let ren_info = analyst
            .execute("SELECT id, tax_id FROM hr.employees ORDER BY id".to_string(), None)
            .await
            .unwrap();
        let ren_batches = fetch_all_batches(&mut analyst, ren_info).await;
        let ren_tax = ren_batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ren_tax.value(0), "***-**-6789");

        // 13. ALTER MASKING POLICY -> immediately takes effect without re-attaching!
        admin
            .execute_update(
                "ALTER MASKING POLICY hr.mask_ssn SET BODY -> 'REDACTED'".to_string(),
                None,
            )
            .await
            .unwrap();
        let alt_info = analyst
            .execute("SELECT tax_id FROM hr.employees ORDER BY id".to_string(), None)
            .await
            .unwrap();
        let alt_batches = fetch_all_batches(&mut analyst, alt_info).await;
        let alt_tax = alt_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(alt_tax.value(0), "REDACTED");

        // 14. UNSET MASKING POLICY -> DROP MASKING POLICY succeeds!
        admin
            .execute_update(
                "ALTER TABLE hr.employees ALTER COLUMN tax_id UNSET MASKING POLICY".to_string(),
                None,
            )
            .await
            .unwrap();
        admin
            .execute_update("DROP MASKING POLICY hr.mask_ssn".to_string(), None)
            .await
            .unwrap();

        let _ = tx.send(());
        srv_task.await.unwrap();
    }

    /// Live end-to-end Arrow Flight SQL client test against a running radosgw instance.
    /// Run with: RGW_LIVE_FLIGHT_URL=http://127.0.0.1:8815 RGW_LIVE_FLIGHT_TOKEN=<tok> \
    ///           cargo test -- --ignored test_live_rgw_flight_sql
    #[tokio::test]
    #[ignore]
    async fn test_live_rgw_flight_sql() {
        let url = std::env::var("RGW_LIVE_FLIGHT_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:8815".to_string());
        let token = std::env::var("RGW_LIVE_FLIGHT_TOKEN")
            .expect("RGW_LIVE_FLIGHT_TOKEN env var required");

        let channel = Endpoint::from_shared(url).unwrap().connect().await.unwrap();
        let mut client = FlightSqlServiceClient::new(channel);
        client.set_token(token);

        // 1. GetCatalogs -> must include 'analytics' created via S3 Tables REST
        let cat_info = client.get_catalogs().await.unwrap();
        let cat_batches = fetch_all_batches(&mut client, cat_info).await;
        let cats: Vec<String> = cat_batches
            .iter()
            .flat_map(|b| {
                let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                (0..col.len()).map(|i| col.value(i).to_string()).collect::<Vec<_>>()
            })
            .collect();
        assert!(cats.contains(&"analytics".to_string()), "catalogs={cats:?}");

        // 2. SELECT * FROM sales.INFORMATION_SCHEMA.TABLES -> sees 'events' & 'orders'
        let info = client
            .execute(
                "SELECT table_name, table_schema, format FROM sales.INFORMATION_SCHEMA.TABLES ORDER BY table_name".to_string(),
                None,
            )
            .await
            .unwrap();
        let batches = fetch_all_batches(&mut client, info).await;
        let names: Vec<String> = batches
            .iter()
            .flat_map(|b| {
                let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                (0..col.len()).map(|i| col.value(i).to_string()).collect::<Vec<_>>()
            })
            .collect();
        assert!(names.contains(&"orders".to_string()), "tables={names:?}");
        assert!(names.contains(&"events".to_string()), "tables={names:?}");

        // 3. SELECT FROM sales.INFORMATION_SCHEMA.COLUMNS
        let cinfo = client
            .execute(
                "SELECT column_name, data_type FROM sales.INFORMATION_SCHEMA.COLUMNS WHERE table_name = 'orders' ORDER BY ordinal_position".to_string(),
                None,
            )
            .await
            .unwrap();
        let cbatches = fetch_all_batches(&mut client, cinfo).await;
        let cols: Vec<String> = cbatches
            .iter()
            .flat_map(|b| {
                let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                (0..col.len()).map(|i| col.value(i).to_string()).collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(cols, vec!["id".to_string(), "amount".to_string()]);

        // 4. CREATE TABLE + ALTER TABLE ADD COLUMN + DESCRIBE + DROP TABLE over live Percolator
        client
            .execute_update(
                "CREATE TABLE sales.flight_created (k BIGINT NOT NULL, v STRING)".to_string(),
                None,
            )
            .await
            .unwrap();
        client
            .execute_update(
                "ALTER TABLE sales.flight_created ADD COLUMN score DOUBLE".to_string(),
                None,
            )
            .await
            .unwrap();
        let dinfo = client
            .execute("DESCRIBE sales.flight_created".to_string(), None)
            .await
            .unwrap();
        let dbatches = fetch_all_batches(&mut client, dinfo).await;
        assert_eq!(dbatches[0].num_rows(), 3);

        // 5. User-table SELECT must be UNIMPLEMENTED
        let err = client
            .execute("SELECT * FROM sales.flight_created".to_string(), None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not supported"), "err={err}");

        client
            .execute_update("DROP TABLE sales.flight_created".to_string(), None)
            .await
            .unwrap();
    }
}
