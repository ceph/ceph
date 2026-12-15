use std::ffi::{c_char, c_void};

#[repr(C)]
#[derive(Clone, Copy)]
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
}

unsafe impl Send for RgwIcebergCatalogCallbacks {}
unsafe impl Sync for RgwIcebergCatalogCallbacks {}

pub struct RgwIcebergFlightServer {
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    join_handle: Option<std::thread::JoinHandle<()>>,
}

impl RgwIcebergFlightServer {
    pub fn start(
        _bind_addr: &str,
        _tls_cert_path: Option<&str>,
        _tls_key_path: Option<&str>,
        _txn_idle_timeout_secs: u64,
        _callbacks: RgwIcebergCatalogCallbacks,
    ) -> Result<Self, String> {
        // Phase B Flight SQL server implementation wired in Step 7.
        Ok(Self {
            shutdown_tx: None,
            join_handle: None,
        })
    }

    pub fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.join_handle.take() {
            let _ = h.join();
        }
    }
}
