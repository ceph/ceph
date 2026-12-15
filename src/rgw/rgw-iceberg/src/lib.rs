pub mod flight;
pub mod metadata;

use std::ffi::{c_char, CStr, CString};
use std::ptr;

use flight::{RgwIcebergCatalogCallbacks, RgwIcebergFlightServer};
use metadata::{MetaError, MetadataOutput, SummaryOutput};

#[repr(C)]
pub struct RgwIcebergMetadataResult {
    pub metadata_json: *mut c_char,
    pub table_uuid: *mut c_char,
    pub next_metadata_filename: *mut c_char,
    pub format_version: i32,
    pub is_create: bool,
    pub error_type: *mut c_char,
    pub error_message: *mut c_char,
}

#[repr(C)]
pub struct RgwIcebergSummaryResult {
    pub table_uuid: *mut c_char,
    pub location: *mut c_char,
    pub format_version: i32,
    pub current_snapshot_id: i64,
    pub has_current_snapshot: bool,
    pub error_type: *mut c_char,
    pub error_message: *mut c_char,
}

fn to_c_string(s: String) -> *mut c_char {
    CString::new(s)
        .unwrap_or_else(|_| CString::new("invalid interior nul").unwrap())
        .into_raw()
}

unsafe fn cstr_to_opt<'a>(p: *const c_char) -> Result<Option<&'a str>, MetaError> {
    if p.is_null() {
        return Ok(None);
    }
    CStr::from_ptr(p)
        .to_str()
        .map(Some)
        .map_err(|e| MetaError::bad_request(format!("Invalid UTF-8 input: {e}")))
}

unsafe fn cstr_to_req<'a>(p: *const c_char, field: &str) -> Result<&'a str, MetaError> {
    cstr_to_opt(p)?
        .ok_or_else(|| MetaError::bad_request(format!("Missing required argument '{field}'")))
}

fn fill_meta_ok(out: &mut RgwIcebergMetadataResult, res: MetadataOutput) -> i32 {
    out.metadata_json = to_c_string(res.metadata_json);
    out.table_uuid = to_c_string(res.table_uuid);
    out.next_metadata_filename = to_c_string(res.next_metadata_filename);
    out.format_version = res.format_version;
    out.is_create = res.is_create;
    out.error_type = ptr::null_mut();
    out.error_message = ptr::null_mut();
    0
}

fn fill_meta_err(out: &mut RgwIcebergMetadataResult, err: MetaError) -> i32 {
    out.metadata_json = ptr::null_mut();
    out.table_uuid = ptr::null_mut();
    out.next_metadata_filename = ptr::null_mut();
    out.format_version = 0;
    out.is_create = false;
    out.error_type = to_c_string(err.error_type);
    out.error_message = to_c_string(err.message);
    err.code
}

fn fill_summary_ok(out: &mut RgwIcebergSummaryResult, res: SummaryOutput) -> i32 {
    out.table_uuid = to_c_string(res.table_uuid);
    out.location = to_c_string(res.location);
    out.format_version = res.format_version;
    out.current_snapshot_id = res.current_snapshot_id.unwrap_or(0);
    out.has_current_snapshot = res.current_snapshot_id.is_some();
    out.error_type = ptr::null_mut();
    out.error_message = ptr::null_mut();
    0
}

fn fill_summary_err(out: &mut RgwIcebergSummaryResult, err: MetaError) -> i32 {
    out.table_uuid = ptr::null_mut();
    out.location = ptr::null_mut();
    out.format_version = 0;
    out.current_snapshot_id = 0;
    out.has_current_snapshot = false;
    out.error_type = to_c_string(err.error_type);
    out.error_message = to_c_string(err.message);
    err.code
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_create_table_metadata(
    create_req_json: *const c_char,
    managed_location: *const c_char,
    table_uuid: *const c_char,
    default_format_version: i32,
    out: *mut RgwIcebergMetadataResult,
) -> i32 {
    if out.is_null() {
        return 400;
    }
    let out = &mut *out;
    let res = (|| {
        let req = cstr_to_req(create_req_json, "create_req_json")?;
        let loc = cstr_to_req(managed_location, "managed_location")?;
        let uuid = cstr_to_req(table_uuid, "table_uuid")?;
        metadata::create_table_metadata(req, loc, uuid, default_format_version)
    })();
    match res {
        Ok(ok) => fill_meta_ok(out, ok),
        Err(err) => fill_meta_err(out, err),
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_create_s3tables_metadata(
    s3tables_metadata_json: *const c_char,
    managed_location: *const c_char,
    table_uuid: *const c_char,
    out: *mut RgwIcebergMetadataResult,
) -> i32 {
    if out.is_null() {
        return 400;
    }
    let out = &mut *out;
    let res = (|| {
        let meta = cstr_to_opt(s3tables_metadata_json)?;
        let loc = cstr_to_req(managed_location, "managed_location")?;
        let uuid = cstr_to_req(table_uuid, "table_uuid")?;
        metadata::create_s3tables_metadata(meta, loc, uuid)
    })();
    match res {
        Ok(ok) => fill_meta_ok(out, ok),
        Err(err) => fill_meta_err(out, err),
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_commit_table_updates(
    current_metadata_json: *const c_char,
    current_metadata_location: *const c_char,
    commit_req_json: *const c_char,
    managed_location: *const c_char,
    assigned_uuid_if_create: *const c_char,
    out: *mut RgwIcebergMetadataResult,
) -> i32 {
    if out.is_null() {
        return 400;
    }
    let out = &mut *out;
    let res = (|| {
        let cur_json = cstr_to_opt(current_metadata_json)?;
        let cur_loc = cstr_to_opt(current_metadata_location)?;
        let commit_req = cstr_to_req(commit_req_json, "commit_req_json")?;
        let loc = cstr_to_req(managed_location, "managed_location")?;
        let create_uuid = cstr_to_opt(assigned_uuid_if_create)?;
        metadata::commit_table_updates(cur_json, cur_loc, commit_req, loc, create_uuid)
    })();
    match res {
        Ok(ok) => fill_meta_ok(out, ok),
        Err(err) => fill_meta_err(out, err),
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_filter_metadata_snapshots(
    metadata_json: *const c_char,
    snapshots_mode: *const c_char,
    out_metadata_json: *mut *mut c_char,
    out_error_type: *mut *mut c_char,
    out_error_message: *mut *mut c_char,
) -> i32 {
    if out_metadata_json.is_null() {
        return 400;
    }
    *out_metadata_json = ptr::null_mut();
    if !out_error_type.is_null() {
        *out_error_type = ptr::null_mut();
    }
    if !out_error_message.is_null() {
        *out_error_message = ptr::null_mut();
    }
    let res = (|| {
        let json = cstr_to_req(metadata_json, "metadata_json")?;
        let mode = cstr_to_opt(snapshots_mode)?.unwrap_or("all");
        metadata::filter_metadata_snapshots(json, mode)
    })();
    match res {
        Ok(filtered) => {
            *out_metadata_json = to_c_string(filtered);
            0
        }
        Err(err) => {
            if !out_error_type.is_null() {
                *out_error_type = to_c_string(err.error_type);
            }
            if !out_error_message.is_null() {
                *out_error_message = to_c_string(err.message);
            }
            err.code
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_parse_metadata_summary(
    metadata_json: *const c_char,
    out: *mut RgwIcebergSummaryResult,
) -> i32 {
    if out.is_null() {
        return 400;
    }
    let out = &mut *out;
    let res = (|| {
        let json = cstr_to_req(metadata_json, "metadata_json")?;
        metadata::parse_metadata_summary(json)
    })();
    match res {
        Ok(ok) => fill_summary_ok(out, ok),
        Err(err) => fill_summary_err(out, err),
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_check_streaming_schema_compat(
    old_metadata_json: *const c_char,
    new_metadata_json: *const c_char,
    out_error_message: *mut *mut c_char,
) -> i32 {
    if !out_error_message.is_null() {
        *out_error_message = ptr::null_mut();
    }
    let res = (|| {
        let old_j = cstr_to_req(old_metadata_json, "old_metadata_json")?;
        let new_j = cstr_to_req(new_metadata_json, "new_metadata_json")?;
        metadata::check_streaming_schema_compat(old_j, new_j)
    })();
    match res {
        Ok(()) => 0,
        Err(err) => {
            if !out_error_message.is_null() {
                *out_error_message = to_c_string(err.message);
            }
            err.code
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_free_string(s: *mut c_char) {
    if !s.is_null() {
        let _ = CString::from_raw(s);
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_free_metadata_result(res: *mut RgwIcebergMetadataResult) {
    if res.is_null() {
        return;
    }
    let r = &mut *res;
    rgw_iceberg_free_string(r.metadata_json);
    rgw_iceberg_free_string(r.table_uuid);
    rgw_iceberg_free_string(r.next_metadata_filename);
    rgw_iceberg_free_string(r.error_type);
    rgw_iceberg_free_string(r.error_message);
    r.metadata_json = ptr::null_mut();
    r.table_uuid = ptr::null_mut();
    r.next_metadata_filename = ptr::null_mut();
    r.error_type = ptr::null_mut();
    r.error_message = ptr::null_mut();
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_free_summary_result(res: *mut RgwIcebergSummaryResult) {
    if res.is_null() {
        return;
    }
    let r = &mut *res;
    rgw_iceberg_free_string(r.table_uuid);
    rgw_iceberg_free_string(r.location);
    rgw_iceberg_free_string(r.error_type);
    rgw_iceberg_free_string(r.error_message);
    r.table_uuid = ptr::null_mut();
    r.location = ptr::null_mut();
    r.error_type = ptr::null_mut();
    r.error_message = ptr::null_mut();
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_flight_start(
    bind_addr: *const c_char,
    tls_cert_path: *const c_char,
    tls_key_path: *const c_char,
    txn_idle_timeout_secs: u64,
    callbacks: RgwIcebergCatalogCallbacks,
    out_server: *mut *mut RgwIcebergFlightServer,
    out_err_msg: *mut *mut c_char,
) -> i32 {
    if out_server.is_null() {
        return 400;
    }
    *out_server = ptr::null_mut();
    if !out_err_msg.is_null() {
        *out_err_msg = ptr::null_mut();
    }
    let res = (|| -> Result<RgwIcebergFlightServer, String> {
        let addr = cstr_to_req(bind_addr, "bind_addr").map_err(|e| e.message)?;
        let cert = cstr_to_opt(tls_cert_path).map_err(|e| e.message)?;
        let key = cstr_to_opt(tls_key_path).map_err(|e| e.message)?;
        RgwIcebergFlightServer::start(addr, cert, key, txn_idle_timeout_secs, callbacks)
    })();
    match res {
        Ok(srv) => {
            *out_server = Box::into_raw(Box::new(srv));
            0
        }
        Err(msg) => {
            if !out_err_msg.is_null() {
                *out_err_msg = to_c_string(msg);
            }
            500
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_iceberg_flight_stop(server: *mut RgwIcebergFlightServer) {
    if !server.is_null() {
        let srv = Box::from_raw(server);
        srv.stop();
    }
}
