pub mod cls;
pub mod flight;
pub mod flush;
pub mod metadata;
pub mod segment;
pub mod stream;

use std::ffi::{c_char, c_void, CStr, CString};
use std::ptr;

use flight::{RgwIcebergCatalogCallbacks, RgwIcebergFlightServer, RgwStreamFlightConfig};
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
    stream_cfg: *const RgwStreamFlightConfig,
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
        let (io_threads, scfg) = if stream_cfg.is_null() {
            (16u32, stream::StreamRuntimeConfig::default())
        } else {
            let c = &*stream_cfg;
            let comp_str = cstr_to_opt(c.ipc_compression)
                .map_err(|e| e.message)?
                .unwrap_or("lz4_frame");
            let hmac_key = cstr_to_opt(c.ticket_hmac_key)
                .map_err(|e| e.message)?
                .unwrap_or("rgw-stream-default-ticket-key");
            (
                if c.io_threads == 0 { 16 } else { c.io_threads },
                stream::StreamRuntimeConfig {
                    ipc_compression: segment::FrameCompression::from_str(comp_str),
                    max_append_bytes: if c.max_append_bytes == 0 {
                        8 * 1024 * 1024
                    } else {
                        c.max_append_bytes
                    },
                    read_task_bytes: if c.read_task_bytes == 0 {
                        256 * 1024 * 1024
                    } else {
                        c.read_task_bytes
                    },
                    feed_poll_ms: if c.feed_poll_ms == 0 { 200 } else { c.feed_poll_ms },
                    feed_heartbeat_secs: if c.feed_heartbeat_secs == 0 {
                        1
                    } else {
                        c.feed_heartbeat_secs
                    },
                    ticket_hmac_key: hmac_key.as_bytes().to_vec(),
                },
            )
        };
        RgwIcebergFlightServer::start(
            addr,
            cert,
            key,
            txn_idle_timeout_secs,
            callbacks,
            io_threads,
            scfg,
        )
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

/* ============================================================================
 * Streaming Tier FFI (Segment Schema + Parquet/Avro Flush + Rebase)
 * ============================================================================
 */

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RgwStreamSalCallbacks {
    pub user_data: *mut c_void,
    pub open_writer: unsafe extern "C" fn(
        user_data: *mut c_void,
        rel_key: *const c_char,
        content_type: *const c_char,
        out_handle: *mut *mut c_void,
        out_err: *mut *mut c_char,
    ) -> i32,
    pub write_chunk: unsafe extern "C" fn(
        handle: *mut c_void,
        data: *const u8,
        len: usize,
        out_err: *mut *mut c_char,
    ) -> i32,
    pub complete_writer: unsafe extern "C" fn(
        handle: *mut c_void,
        out_err: *mut *mut c_char,
    ) -> i32,
    pub abort_writer: unsafe extern "C" fn(handle: *mut c_void),
    pub write_bytes: unsafe extern "C" fn(
        user_data: *mut c_void,
        rel_key: *const c_char,
        content_type: *const c_char,
        data: *const u8,
        len: usize,
        out_err: *mut *mut c_char,
    ) -> i32,
    pub read_bytes: unsafe extern "C" fn(
        user_data: *mut c_void,
        rel_key: *const c_char,
        out_data: *mut *mut u8,
        out_len: *mut usize,
        out_err: *mut *mut c_char,
    ) -> i32,
    pub free_cb_buf: unsafe extern "C" fn(p: *mut c_void),
}

unsafe impl Send for RgwStreamSalCallbacks {}
unsafe impl Sync for RgwStreamSalCallbacks {}

struct FfiSalHandle {
    cb: RgwStreamSalCallbacks,
    handle: *mut c_void,
}

unsafe impl Send for FfiSalHandle {}

impl flush::SalStreamHandle for FfiSalHandle {
    fn write_chunk(&mut self, data: &[u8]) -> Result<(), String> {
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let rc = unsafe { (self.cb.write_chunk)(self.handle, data.as_ptr(), data.len(), &mut err_ptr) };
        if rc == 0 {
            Ok(())
        } else {
            let msg = take_cb_err(self.cb.free_cb_buf, err_ptr, rc);
            Err(msg)
        }
    }

    fn complete(self: Box<Self>) -> Result<(), String> {
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let rc = unsafe { (self.cb.complete_writer)(self.handle, &mut err_ptr) };
        if rc == 0 {
            Ok(())
        } else {
            Err(take_cb_err(self.cb.free_cb_buf, err_ptr, rc))
        }
    }

    fn abort(self: Box<Self>) {
        unsafe { (self.cb.abort_writer)(self.handle) };
    }
}

struct FfiSalIo {
    cb: RgwStreamSalCallbacks,
}

fn take_cb_err(free_fn: unsafe extern "C" fn(*mut c_void), err_ptr: *mut c_char, rc: i32) -> String {
    if err_ptr.is_null() {
        return format!("SAL callback failed with code {rc}");
    }
    let s = unsafe { CStr::from_ptr(err_ptr).to_string_lossy().into_owned() };
    unsafe { free_fn(err_ptr as *mut c_void) };
    s
}

impl flush::SalFileIo for FfiSalIo {
    fn open_writer(
        &self,
        rel_key: &str,
        content_type: &str,
    ) -> Result<Box<dyn flush::SalStreamHandle>, String> {
        let k = CString::new(rel_key).map_err(|e| format!("Invalid key: {e}"))?;
        let ct = CString::new(content_type).map_err(|e| format!("Invalid content-type: {e}"))?;
        let mut handle: *mut c_void = ptr::null_mut();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let rc = unsafe {
            (self.cb.open_writer)(
                self.cb.user_data,
                k.as_ptr(),
                ct.as_ptr(),
                &mut handle,
                &mut err_ptr,
            )
        };
        if rc != 0 || handle.is_null() {
            return Err(take_cb_err(self.cb.free_cb_buf, err_ptr, rc));
        }
        Ok(Box::new(FfiSalHandle {
            cb: self.cb,
            handle,
        }))
    }

    fn write_bytes(&self, rel_key: &str, content_type: &str, bytes: &[u8]) -> Result<(), String> {
        let k = CString::new(rel_key).map_err(|e| format!("Invalid key: {e}"))?;
        let ct = CString::new(content_type).map_err(|e| format!("Invalid content-type: {e}"))?;
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let rc = unsafe {
            (self.cb.write_bytes)(
                self.cb.user_data,
                k.as_ptr(),
                ct.as_ptr(),
                bytes.as_ptr(),
                bytes.len(),
                &mut err_ptr,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(take_cb_err(self.cb.free_cb_buf, err_ptr, rc))
        }
    }

    fn read_bytes(&self, rel_key: &str) -> Result<Vec<u8>, String> {
        let k = CString::new(rel_key).map_err(|e| format!("Invalid key: {e}"))?;
        let mut data_ptr: *mut u8 = ptr::null_mut();
        let mut data_len: usize = 0;
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let rc = unsafe {
            (self.cb.read_bytes)(
                self.cb.user_data,
                k.as_ptr(),
                &mut data_ptr,
                &mut data_len,
                &mut err_ptr,
            )
        };
        if rc != 0 {
            return Err(take_cb_err(self.cb.free_cb_buf, err_ptr, rc));
        }
        if data_ptr.is_null() || data_len == 0 {
            return Ok(Vec::new());
        }
        let slice = unsafe { std::slice::from_raw_parts(data_ptr, data_len) };
        let out = slice.to_vec();
        unsafe { (self.cb.free_cb_buf)(data_ptr as *mut c_void) };
        Ok(out)
    }
}

#[repr(C)]
pub struct RgwStreamFlushInputC {
    pub arrow_schema_ipc: *const u8,
    pub arrow_schema_len: usize,
    pub start_row: u64,
    pub end_row: u64,
    pub seg_blobs: *const *const u8,
    pub seg_lens: *const usize,
    pub seg_count: usize,
}

#[no_mangle]
pub unsafe extern "C" fn rgw_stream_schema_from_metadata(
    metadata_json: *const c_char,
    out_schema_id: *mut i32,
    out_ipc_bytes: *mut *mut u8,
    out_ipc_len: *mut usize,
    out_err: *mut *mut c_char,
) -> i32 {
    if !out_err.is_null() {
        *out_err = ptr::null_mut();
    }
    if out_schema_id.is_null() || out_ipc_bytes.is_null() || out_ipc_len.is_null() {
        return 400;
    }
    *out_ipc_bytes = ptr::null_mut();
    *out_ipc_len = 0;
    let res = (|| -> Result<(i32, Vec<u8>), String> {
        let j = cstr_to_req(metadata_json, "metadata_json").map_err(|e| e.message)?;
        let (sid, _schema, ipc) = segment::iceberg_metadata_to_arrow_schema(j)?;
        Ok((sid, ipc))
    })();
    match res {
        Ok((sid, ipc)) => {
            *out_schema_id = sid;
            *out_ipc_len = ipc.len();
            let boxed = ipc.into_boxed_slice();
            *out_ipc_bytes = Box::into_raw(boxed) as *mut u8;
            0
        }
        Err(msg) => {
            if !out_err.is_null() {
                *out_err = to_c_string(msg);
            }
            400
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_stream_free_bytes(ptr_buf: *mut u8, len: usize) {
    if !ptr_buf.is_null() {
        let slice = std::ptr::slice_from_raw_parts_mut(ptr_buf, len);
        let _ = Box::from_raw(slice);
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_stream_build_flush(
    table_metadata_json: *const c_char,
    inputs: *const RgwStreamFlushInputC,
    input_count: usize,
    cycle_id: *const c_char,
    flush_memory_bytes: usize,
    sal_cb: RgwStreamSalCallbacks,
    out_result_json: *mut *mut c_char,
    out_err: *mut *mut c_char,
) -> i32 {
    if !out_result_json.is_null() {
        *out_result_json = ptr::null_mut();
    }
    if !out_err.is_null() {
        *out_err = ptr::null_mut();
    }
    if out_result_json.is_null() || (input_count > 0 && inputs.is_null()) {
        return 400;
    }

    let res = (|| -> Result<String, String> {
        let meta_j = cstr_to_req(table_metadata_json, "table_metadata_json").map_err(|e| e.message)?;
        let cid = cstr_to_req(cycle_id, "cycle_id").map_err(|e| e.message)?;
        let mut rust_inputs = Vec::with_capacity(input_count);
        for i in 0..input_count {
            let inp = &*inputs.add(i);
            let ipc = if inp.arrow_schema_ipc.is_null() || inp.arrow_schema_len == 0 {
                Vec::new()
            } else {
                std::slice::from_raw_parts(inp.arrow_schema_ipc, inp.arrow_schema_len).to_vec()
            };
            let mut blobs = Vec::with_capacity(inp.seg_count);
            for j in 0..inp.seg_count {
                let bp = *inp.seg_blobs.add(j);
                let bl = *inp.seg_lens.add(j);
                if !bp.is_null() && bl > 0 {
                    blobs.push(std::slice::from_raw_parts(bp, bl).to_vec());
                }
            }
            rust_inputs.push(flush::StreamFlushInput {
                arrow_schema_ipc: ipc,
                start_row: inp.start_row,
                end_row: inp.end_row,
                segment_blobs: blobs,
            });
        }
        let sal = FfiSalIo { cb: sal_cb };
        let built = flush::build_flush_cycle(meta_j, &rust_inputs, cid, flush_memory_bytes, &sal)?;
        serde_json::to_string(&built).map_err(|e| format!("JSON serialize failed: {e}"))
    })();

    match res {
        Ok(json) => {
            *out_result_json = to_c_string(json);
            0
        }
        Err(msg) => {
            if !out_err.is_null() {
                *out_err = to_c_string(msg);
            }
            500
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn rgw_stream_rebase_flush(
    new_table_metadata_json: *const c_char,
    manifest_file_json: *const c_char,
    cycle_id: *const c_char,
    sal_cb: RgwStreamSalCallbacks,
    out_result_json: *mut *mut c_char,
    out_err: *mut *mut c_char,
) -> i32 {
    if !out_result_json.is_null() {
        *out_result_json = ptr::null_mut();
    }
    if !out_err.is_null() {
        *out_err = ptr::null_mut();
    }
    if out_result_json.is_null() {
        return 400;
    }

    let res = (|| -> Result<String, String> {
        let meta_j = cstr_to_req(new_table_metadata_json, "new_table_metadata_json").map_err(|e| e.message)?;
        let mf_j = cstr_to_req(manifest_file_json, "manifest_file_json").map_err(|e| e.message)?;
        let cid = cstr_to_req(cycle_id, "cycle_id").map_err(|e| e.message)?;
        let sal = FfiSalIo { cb: sal_cb };
        let rebased = flush::rebase_flush_manifest_list(meta_j, mf_j, cid, &sal)?;
        serde_json::to_string(&rebased).map_err(|e| format!("JSON serialize failed: {e}"))
    })();

    match res {
        Ok(json) => {
            *out_result_json = to_c_string(json);
            0
        }
        Err(msg) => {
            if !out_err.is_null() {
                *out_err = to_c_string(msg);
            }
            500
        }
    }
}
