use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::utils::flight_data_to_arrow_batch;
use arrow_flight::{
    Action, FlightData, FlightEndpoint, PutResult, Result as FlightResult, SchemaAsIpc, Ticket,
};
use arrow_ipc::writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use arrow_schema::{Schema, SchemaRef};
use base64::Engine as _;
use bytes::Bytes;
use datafusion::prelude::{DataFrame, SessionContext};
use futures::stream::{BoxStream, StreamExt};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{
    DataContentType, Manifest, ManifestList, ManifestStatus, TableMetadata,
};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use parquet::file::reader::{ChunkReader, Length};
use ring::hmac;
use serde::{Deserialize, Serialize};
use tonic::{Code, Response, Status, Streaming};

use crate::cls::{
    apply_column_masks, reject_denied_columns_in_filter, resolve_effective_cls, CallerClsContext,
    MaskingPolicyDef, ResolvedMask, TableClsPolicy,
};
use crate::flight::{CallerInfo, FfiCatalogBackend};
use crate::flush::s3_uri_to_rel_key;
use crate::segment::{
    decode_frames, decode_ipc_schema, encode_frame, encode_ipc_schema, project_batch_to_schema,
    slice_frames_to_range, validate_batch_schema, FrameCompression,
};

pub const TICKET_PREFIX: &str = "RGWST1:";

#[derive(Debug, Clone)]
pub struct StreamRuntimeConfig {
    pub ipc_compression: FrameCompression,
    pub max_append_bytes: u64,
    pub read_task_bytes: u64,
    pub feed_poll_ms: u32,
    pub feed_heartbeat_secs: u32,
    pub ticket_hmac_key: Vec<u8>,
}

impl Default for StreamRuntimeConfig {
    fn default() -> Self {
        Self {
            ipc_compression: FrameCompression::Lz4Frame,
            max_append_bytes: 8 * 1024 * 1024,
            read_task_bytes: 256 * 1024 * 1024,
            feed_poll_ms: 200,
            feed_heartbeat_secs: 1,
            ticket_hmac_key: b"rgw-stream-default-ticket-key".to_vec(),
        }
    }
}

pub fn grpc_code_to_status(code: i32, msg: String) -> Status {
    let c = match code {
        0 => Code::Ok,
        1 => Code::Cancelled,
        2 => Code::Unknown,
        3 => Code::InvalidArgument,
        4 => Code::DeadlineExceeded,
        5 => Code::NotFound,
        6 => Code::AlreadyExists,
        7 => Code::PermissionDenied,
        8 => Code::ResourceExhausted,
        9 => Code::FailedPrecondition,
        10 => Code::Aborted,
        11 => Code::OutOfRange,
        12 => Code::Unimplemented,
        13 => Code::Internal,
        14 => Code::Unavailable,
        15 => Code::DataLoss,
        16 => Code::Unauthenticated,
        _ => Code::Internal,
    };
    Status::new(c, msg)
}

pub fn is_streaming_action(action_type: &str) -> bool {
    matches!(
        action_type,
        "CreateWriteStream"
            | "GetWriteStream"
            | "FinalizeWriteStream"
            | "AbortWriteStream"
            | "FlushRows"
            | "BatchCommitWriteStreams"
            | "CreateReadSession"
            | "RenewReadSession"
            | "CloseReadSession"
            | "FlushTable"
    )
}

// ============================================================================
// HMAC-SHA256 Signed Read Session Tickets
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind")]
pub enum ReadTaskSpec {
    #[serde(rename = "file")]
    File {
        tenant: String,
        bucket: String,
        rel_key: String,
        row_groups: Vec<usize>,
        delete_keys: Vec<String>,
        file_path: String,
    },
    #[serde(rename = "tail")]
    Tail {
        stream_id: String,
        arrow_schema_b64: String,
        start_row: u64,
        end_row: u64,
        segment_oids: Vec<String>,
        segment_byte_limits: Vec<u64>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SignedReadTicket {
    pub session_id: String,
    pub principal: String,
    pub table_uuid: String,
    pub read_ts: u64,
    pub result_schema_b64: String,
    pub columns: Vec<String>,
    pub filter: String,
    #[serde(default)]
    pub masks: Vec<ResolvedMask>,
    #[serde(default)]
    pub caller_ctx: CallerClsContext,
    pub task: ReadTaskSpec,
}

pub fn caller_to_cls_ctx(caller: &CallerInfo, owner_account_id: &str) -> CallerClsContext {
    CallerClsContext {
        principal: caller.principal.clone(),
        account_id: caller.account_id.clone(),
        user_id: caller.user_id.clone(),
        tenant: caller.tenant.clone(),
        is_root: caller.is_root,
        is_admin: caller.is_admin,
        has_account: caller.has_account,
        owner_account_id: owner_account_id.to_string(),
    }
}

pub fn sign_ticket(ticket: &SignedReadTicket, key: &[u8]) -> Result<Vec<u8>, String> {
    let payload = serde_json::to_vec(ticket).map_err(|e| format!("Ticket encode failed: {e}"))?;
    let payload_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&payload);
    let skey = hmac::Key::new(hmac::HMAC_SHA256, key);
    let tag = hmac::sign(&skey, payload_b64.as_bytes());
    let sig_hex = hex::encode(tag.as_ref());
    Ok(format!("{TICKET_PREFIX}{payload_b64}.{sig_hex}").into_bytes())
}

pub fn verify_ticket(raw: &[u8], key: &[u8]) -> Result<SignedReadTicket, String> {
    let s = std::str::from_utf8(raw).map_err(|_| "Ticket is not valid UTF-8".to_string())?;
    let rest = s
        .strip_prefix(TICKET_PREFIX)
        .ok_or_else(|| "Ticket missing RGWST1 prefix".to_string())?;
    let (payload_b64, sig_hex) = rest
        .rsplit_once('.')
        .ok_or_else(|| "Malformed ticket signature separator".to_string())?;
    let sig = hex::decode(sig_hex).map_err(|_| "Invalid hex signature in ticket".to_string())?;
    let skey = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::verify(&skey, payload_b64.as_bytes(), &sig)
        .map_err(|_| "Ticket HMAC signature verification failed".to_string())?;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .map_err(|_| "Invalid base64 payload in ticket".to_string())?;
    serde_json::from_slice(&payload).map_err(|e| format!("Invalid ticket JSON payload: {e}"))
}

// ============================================================================
// SAL-backed ChunkReader for Parquet ranged reads in Server mode
// ============================================================================

#[derive(Clone)]
struct SalParquetReader {
    backend: Arc<FfiCatalogBackend>,
    caller: CallerInfo,
    tenant: String,
    bucket: String,
    rel_key: String,
    file_len: u64,
}

impl Length for SalParquetReader {
    fn len(&self) -> u64 {
        self.file_len
    }
}

impl ChunkReader for SalParquetReader {
    type T = std::io::Cursor<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let len = self.file_len.saturating_sub(start);
        let b = self.get_bytes(start, len as usize)?;
        Ok(std::io::Cursor::new(b))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let req = serde_json::json!({
            "tenant": self.tenant,
            "bucket": self.bucket,
            "key": self.rel_key,
            "offset": start,
            "length": length as u64,
        });
        let (_json, bytes) = self
            .backend
            .stream_call_sync(&self.caller, "sal_read_range", &req.to_string(), &[])
            .map_err(|st| parquet::errors::ParquetError::External(Box::new(std::io::Error::other(st.message().to_string()))))?;
        Ok(Bytes::from(bytes))
    }
}

// ============================================================================
// DataFusion SQL predicate evaluation over Arrow RecordBatches
// ============================================================================

async fn apply_sql_filter(
    batches: Vec<RecordBatch>,
    schema: SchemaRef,
    filter_sql: &str,
) -> Result<Vec<RecordBatch>, Status> {
    let trimmed = filter_sql.trim();
    if trimmed.is_empty() || batches.is_empty() {
        return Ok(batches);
    }
    let ctx = SessionContext::new();
    ctx.register_batch("t", batches[0].clone())
        .map_err(|e| Status::internal(format!("DataFusion register failed: {e}")))?;
    // For multi-batch input, register via MemTable so all batches are scanned in one query.
    let mem = datafusion::datasource::MemTable::try_new(schema, vec![batches])
        .map_err(|e| Status::internal(format!("DataFusion MemTable failed: {e}")))?;
    let _ = ctx.deregister_table("t");
    ctx.register_table("t", Arc::new(mem))
        .map_err(|e| Status::internal(format!("DataFusion register_table failed: {e}")))?;

    let sql = format!("SELECT * FROM t WHERE ({trimmed})");
    let df: DataFrame = ctx
        .sql(&sql)
        .await
        .map_err(|e| Status::invalid_argument(format!("Invalid SQL filter '{trimmed}': {e}")))?;
    let filtered = df
        .collect()
        .await
        .map_err(|e| Status::internal(format!("Filter execution failed: {e}")))?;
    Ok(filtered.into_iter().filter(|b| b.num_rows() > 0).collect())
}

// ============================================================================
// Position delete helper (Iceberg v2 position delete Parquet files)
// ============================================================================

fn load_deleted_positions_for_file(
    backend: &Arc<FfiCatalogBackend>,
    caller: &CallerInfo,
    tenant: &str,
    bucket: &str,
    delete_keys: &[String],
    target_file_path: &str,
) -> Result<HashSet<i64>, Status> {
    let mut deleted = HashSet::new();
    for dk in delete_keys {
        let stat_req = serde_json::json!({
            "tenant": tenant,
            "bucket": bucket,
            "key": dk,
        });
        let (stat_json, _) = backend.stream_call_sync(caller, "sal_stat", &stat_req.to_string(), &[])?;
        let sz = serde_json::from_str::<serde_json::Value>(&stat_json)
            .ok()
            .and_then(|v| v["size"].as_u64())
            .unwrap_or(0);
        if sz == 0 {
            continue;
        }
        let reader = SalParquetReader {
            backend: backend.clone(),
            caller: caller.clone(),
            tenant: tenant.to_string(),
            bucket: bucket.to_string(),
            rel_key: dk.clone(),
            file_len: sz,
        };
        let pq = ParquetRecordBatchReaderBuilder::try_new(reader)
            .map_err(|e| Status::internal(format!("Position delete open failed: {e}")))?
            .build()
            .map_err(|e| Status::internal(format!("Position delete build failed: {e}")))?;
        for rb in pq {
            let batch = rb.map_err(|e| Status::internal(format!("Position delete read failed: {e}")))?;
            if batch.num_columns() < 2 {
                continue;
            }
            let fp_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>();
            let pos_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>();
            if let (Some(fps), Some(poss)) = (fp_col, pos_col) {
                for i in 0..batch.num_rows() {
                    if !fps.is_null(i) && !poss.is_null(i) && fps.value(i) == target_file_path {
                        deleted.insert(poss.value(i));
                    }
                }
            }
        }
    }
    Ok(deleted)
}

fn filter_out_deleted_positions(
    batch: &RecordBatch,
    base_row_pos: i64,
    deleted: &HashSet<i64>,
) -> Result<RecordBatch, Status> {
    if deleted.is_empty() || batch.num_rows() == 0 {
        return Ok(batch.clone());
    }
    let mut keep = Vec::with_capacity(batch.num_rows());
    let mut any_deleted = false;
    for i in 0..batch.num_rows() {
        let is_del = deleted.contains(&(base_row_pos + i as i64));
        if is_del {
            any_deleted = true;
        }
        keep.push(!is_del);
    }
    if !any_deleted {
        return Ok(batch.clone());
    }
    let mask = arrow_array::BooleanArray::from(keep);
    arrow_select::filter::filter_record_batch(batch, &mask)
        .map_err(|e| Status::internal(format!("Delete filter failed: {e}")))
}

// ============================================================================
// StreamFlightHandler — handles DoAction, DoPut, and DoGet for S1-S4
// ============================================================================

pub struct StreamFlightHandler {
    pub backend: Arc<FfiCatalogBackend>,
    pub cfg: StreamRuntimeConfig,
}

impl StreamFlightHandler {
    pub fn new(backend: Arc<FfiCatalogBackend>, cfg: StreamRuntimeConfig) -> Self {
        Self { backend, cfg }
    }

    /// Dispatch streaming control actions (`DoAction` with JSON bodies).
    pub async fn do_action(
        &self,
        caller: CallerInfo,
        action: Action,
    ) -> Result<Response<BoxStream<'static, Result<FlightResult, Status>>>, Status> {
        let action_type = action.r#type.clone();
        let body_str = std::str::from_utf8(&action.body)
            .map_err(|_| Status::invalid_argument("Action body must be valid UTF-8 JSON"))?
            .to_string();

        if action_type == "CreateReadSession" {
            let resp_json = self.handle_create_read_session(caller, &body_str).await?;
            let stream = futures::stream::iter(vec![Ok(FlightResult {
                body: Bytes::from(resp_json.into_bytes()),
            })]);
            return Ok(Response::new(Box::pin(stream)));
        }

        // Delegate control actions directly to C++ StreamManager via spawn_blocking.
        let backend = self.backend.clone();
        let (resp_json, _resp_bin) = tokio::task::spawn_blocking(move || {
            backend.stream_call_sync(&caller, &action_type, &body_str, &[])
        })
        .await
        .map_err(|e| Status::internal(format!("Blocking stream task panicked: {e}")))??;

        let stream = futures::stream::iter(vec![Ok(FlightResult {
            body: Bytes::from(resp_json.into_bytes()),
        })]);
        Ok(Response::new(Box::pin(stream)))
    }

    /// Handle pipelined Arrow IPC streaming appends over `DoPut`.
    pub async fn do_put(
        &self,
        caller: CallerInfo,
        first_msg: FlightData,
        mut rest: Streaming<FlightData>,
    ) -> Result<Response<BoxStream<'static, Result<PutResult, Status>>>, Status> {
        let desc = first_msg
            .flight_descriptor
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("DoPut missing FlightDescriptor"))?;
        let cmd_json: serde_json::Value = serde_json::from_slice(&desc.cmd)
            .map_err(|e| Status::invalid_argument(format!("Invalid DoPut JSON descriptor: {e}")))?;

        let explicit_stream_id = cmd_json
            .get("stream_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let start_offset_opt = cmd_json.get("offset").and_then(|v| v.as_u64());

        // Determine stream_id, schema_id, and bound stream Arrow schema.
        let is_default_stream = explicit_stream_id.is_none();
        let (stream_id, schema_id, stream_schema) = if let Some(sid) = explicit_stream_id {
            let req = serde_json::json!({ "stream_id": sid }).to_string();
            let backend = self.backend.clone();
            let c_clone = caller.clone();
            let (resp_json, _) = tokio::task::spawn_blocking(move || {
                backend.stream_call_sync(&c_clone, "GetWriteStream", &req, &[])
            })
            .await
            .map_err(|e| Status::internal(format!("Blocking task failed: {e}")))??;

            let v: serde_json::Value = serde_json::from_str(&resp_json)
                .map_err(|e| Status::internal(format!("Invalid GetWriteStream JSON: {e}")))?;
            let state = v["state"].as_str().unwrap_or("");
            if state != "OPEN" {
                return Err(Status::failed_precondition(format!(
                    "Stream '{sid}' is {state}, not OPEN"
                )));
            }
            let schema_id = v["schema_id"].as_i64().unwrap_or(0) as i32;
            let schema_b64 = v["arrow_schema_b64"]
                .as_str()
                .ok_or_else(|| Status::internal("GetWriteStream missing arrow_schema_b64"))?;
            let schema_bytes = base64::engine::general_purpose::STANDARD
                .decode(schema_b64)
                .map_err(|e| Status::internal(format!("Invalid schema base64: {e}")))?;
            let schema = decode_ipc_schema(&schema_bytes)
                .map_err(|e| Status::internal(format!("Invalid stream Arrow schema: {e}")))?;
            (sid, schema_id, schema)
        } else {
            // DEFAULT stream: created automatically for this Flight connection!
            let mut create_req = cmd_json.clone();
            create_req["type"] = serde_json::json!("DEFAULT");
            let req_str = create_req.to_string();
            let backend = self.backend.clone();
            let c_clone = caller.clone();
            let (resp_json, _) = tokio::task::spawn_blocking(move || {
                backend.stream_call_sync(&c_clone, "CreateWriteStream", &req_str, &[])
            })
            .await
            .map_err(|e| Status::internal(format!("Blocking task failed: {e}")))??;

            let v: serde_json::Value = serde_json::from_str(&resp_json)
                .map_err(|e| Status::internal(format!("Invalid CreateWriteStream JSON: {e}")))?;
            let sid = v["stream_id"]
                .as_str()
                .ok_or_else(|| Status::internal("CreateWriteStream missing stream_id"))?
                .to_string();
            let schema_id = v["schema_id"].as_i64().unwrap_or(0) as i32;
            let schema_b64 = v["arrow_schema_b64"]
                .as_str()
                .ok_or_else(|| Status::internal("CreateWriteStream missing arrow_schema_b64"))?;
            let schema_bytes = base64::engine::general_purpose::STANDARD
                .decode(schema_b64)
                .map_err(|e| Status::internal(format!("Invalid schema base64: {e}")))?;
            let schema = decode_ipc_schema(&schema_bytes)
                .map_err(|e| Status::internal(format!("Invalid stream Arrow schema: {e}")))?;
            (sid, schema_id, schema)
        };

        // First FlightData message carries the client's Arrow schema; validate it!
        let client_schema: SchemaRef = Arc::new(
            Schema::try_from(&first_msg)
                .map_err(|e| Status::invalid_argument(format!("First DoPut message must carry Arrow schema: {e}")))?,
        );
        validate_batch_schema(&stream_schema, &client_schema).map_err(|e| {
            Status::failed_precondition(format!("SchemaMismatch: {e}"))
        })?;

        let backend = self.backend.clone();
        let compression = self.cfg.ipc_compression;
        let max_append_bytes = self.cfg.max_append_bytes;
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<PutResult, Status>>(16);

        tokio::spawn(async move {
            let mut next_expected_opt = start_offset_opt;
            let dicts: HashMap<i64, arrow_array::ArrayRef> = HashMap::new();

            while let Some(msg_res) = rest.next().await {
                let msg = match msg_res {
                    Ok(m) => m,
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        break;
                    }
                };
                if msg.data_header.is_empty() && msg.data_body.is_empty() {
                    continue;
                }
                let batch = match flight_data_to_arrow_batch(&msg, client_schema.clone(), &dicts) {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::invalid_argument(format!(
                                "Invalid Arrow RecordBatch in DoPut: {e}"
                            ))))
                            .await;
                        break;
                    }
                };
                let row_count = batch.num_rows() as u32;
                if row_count == 0 {
                    continue;
                }

                let batch_offset_opt = if !msg.app_metadata.is_empty() {
                    serde_json::from_slice::<serde_json::Value>(&msg.app_metadata)
                        .ok()
                        .and_then(|v| v.get("offset").and_then(|o| o.as_u64()))
                        .or(next_expected_opt)
                } else {
                    next_expected_opt
                };

                let frame_first_row = batch_offset_opt.unwrap_or(0);
                let frame_bytes = match encode_frame(&batch, frame_first_row, schema_id, compression)
                {
                    Ok(fb) => fb,
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!("Frame encode failed: {e}"))))
                            .await;
                        break;
                    }
                };
                if frame_bytes.len() as u64 > max_append_bytes {
                    let _ = tx
                        .send(Err(Status::invalid_argument(format!(
                            "Encoded append frame ({} bytes) exceeds rgw_stream_max_append_bytes ({})",
                            frame_bytes.len(),
                            max_append_bytes
                        ))))
                        .await;
                    break;
                }

                let req = serde_json::json!({
                    "stream_id": stream_id,
                    "has_offset": !is_default_stream && batch_offset_opt.is_some(),
                    "offset": frame_first_row,
                    "row_count": row_count,
                })
                .to_string();

                let b_clone = backend.clone();
                let c_clone = caller.clone();
                let call_res = tokio::task::spawn_blocking(move || {
                    b_clone.stream_call_sync(&c_clone, "append_frame", &req, &frame_bytes)
                })
                .await;
                let (resp_json, _) = match call_res {
                    Ok(Ok(r)) => r,
                    Ok(Err(st)) => {
                        let _ = tx.send(Err(st)).await;
                        break;
                    }
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!(
                                "Blocking append task failed: {e}"
                            ))))
                            .await;
                        break;
                    }
                };

                let ack: serde_json::Value = match serde_json::from_str(&resp_json) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!(
                                "Invalid append_frame ack JSON: {e}"
                            ))))
                            .await;
                        break;
                    }
                };
                let ack_offset = ack["offset"].as_u64().unwrap_or(frame_first_row);
                let ack_rows = ack["rows"].as_u64().unwrap_or(row_count as u64);
                if next_expected_opt.is_some() {
                    next_expected_opt = Some(ack_offset + ack_rows);
                }

                if tx
                    .send(Ok(PutResult {
                        app_metadata: Bytes::from(resp_json.into_bytes()),
                    }))
                    .await
                    .is_err()
                {
                    break;
                }
            }

            // DEFAULT stream: finalize automatically when the DoPut connection closes!
            if is_default_stream {
                let req = serde_json::json!({ "stream_id": stream_id }).to_string();
                let b_clone = backend.clone();
                let c_clone = caller.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    b_clone.stream_call_sync(&c_clone, "FinalizeWriteStream", &req, &[])
                })
                .await;
            }
        });

        let out_stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(out_stream)))
    }

    /// Handle `CreateReadSession`: plan files + unflushed tail at timestamp T, return signed FlightEndpoints.
    async fn handle_create_read_session(
        &self,
        caller: CallerInfo,
        req_json: &str,
    ) -> Result<String, Status> {
        let req_val: serde_json::Value = serde_json::from_str(req_json)
            .map_err(|e| Status::invalid_argument(format!("Invalid CreateReadSession JSON: {e}")))?;
        let mode = req_val
            .get("mode")
            .and_then(|v| v.as_str())
            .unwrap_or("server")
            .to_ascii_lowercase();
        let columns: Vec<String> = req_val
            .get("columns")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let filter = req_val
            .get("filter")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let backend = self.backend.clone();
        let c_clone = caller.clone();
        let req_owned = req_json.to_string();
        let (plan_json, _) = tokio::task::spawn_blocking(move || {
            backend.stream_call_sync(&c_clone, "CreateReadSession", &req_owned, &[])
        })
        .await
        .map_err(|e| Status::internal(format!("Blocking CreateReadSession failed: {e}")))??;

        let plan: serde_json::Value = serde_json::from_str(&plan_json)
            .map_err(|e| Status::internal(format!("Invalid plan JSON from C++: {e}")))?;

        let session_id = plan["session_id"].as_str().unwrap_or("").to_string();
        let table_uuid = plan["table_uuid"].as_str().unwrap_or("").to_string();
        let owner_account_id = plan["owner_account_id"].as_str().unwrap_or("").to_string();
        let tenant = plan["tenant"].as_str().unwrap_or("").to_string();
        let bucket = plan["backing_bucket_name"].as_str().unwrap_or("").to_string();
        let read_ts = plan["read_ts"].as_u64().unwrap_or(0);
        let expires_ms = plan["expires_ms"].as_u64().unwrap_or(0);
        let principal = plan["principal"].as_str().unwrap_or("").to_string();
        let metadata_json = plan["metadata_json"].as_str().unwrap_or("");
        let cls_policy_json = plan["cls_policy_json"].as_str().unwrap_or("");
        let masking_policies: Vec<MaskingPolicyDef> = plan
            .get("masking_policies")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();

        let close_session_on_err = |sid: String, caller: CallerInfo, backend: Arc<FfiCatalogBackend>| {
            tokio::spawn(async move {
                let req = serde_json::json!({"session_id": sid}).to_string();
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = backend.stream_call_sync(&caller, "CloseReadSession", &req, &[]);
                })
                .await;
            });
        };

        let meta: TableMetadata = serde_json::from_str(metadata_json)
            .map_err(|e| Status::internal(format!("Invalid table metadata JSON: {e}")))?;
        let full_arrow_schema = schema_to_arrow_schema(meta.current_schema().as_ref())
            .map_err(|e| Status::internal(format!("Schema conversion failed: {e}")))?;

        let cls_policy = match TableClsPolicy::from_json_str(cls_policy_json) {
            Ok(p) => p,
            Err(e) => {
                close_session_on_err(session_id, caller, self.backend.clone());
                return Err(Status::internal(format!("Fail-closed CLS error: {e}")));
            }
        };
        let caller_ctx = caller_to_cls_ctx(&caller, &owner_account_id);
        let eff = match resolve_effective_cls(
            &caller_ctx,
            meta.current_schema(),
            &cls_policy,
            &masking_policies,
        ) {
            Ok(e) => e,
            Err(st) => {
                close_session_on_err(session_id, caller, self.backend.clone());
                return Err(st);
            }
        };

        if mode == "engine" && eff.is_restricted_for_vending {
            close_session_on_err(session_id, caller, self.backend.clone());
            return Err(Status::permission_denied(
                "Direct engine read mode is disabled when column-level security or masking \
                 is active for this principal; use mode='server'",
            ));
        }

        // Enforce CLS on requested columns (prune on wildcard, PERMISSION_DENIED on explicit).
        let effective_columns: Vec<String> = if columns.is_empty() {
            if eff.allowed_column_names.is_empty() {
                let p = caller.principal.clone();
                close_session_on_err(session_id, caller, self.backend.clone());
                return Err(Status::permission_denied(format!(
                    "Principal '{p}' has no permitted columns on this table"
                )));
            }
            eff.allowed_column_names.clone()
        } else {
            for cname in &columns {
                if full_arrow_schema.field_with_name(cname).is_err() {
                    close_session_on_err(session_id, caller, self.backend.clone());
                    return Err(Status::invalid_argument(format!("Unknown column '{cname}'")));
                }
                if eff.is_column_denied(cname) {
                    let p = caller.principal.clone();
                    close_session_on_err(session_id, caller, self.backend.clone());
                    return Err(Status::permission_denied(format!(
                        "Column '{cname}' is not accessible to principal '{p}'"
                    )));
                }
            }
            columns.clone()
        };

        // Prevent filter side-channel probing on denied columns.
        if let Err(st) = reject_denied_columns_in_filter(&filter, &eff, &caller.principal) {
            close_session_on_err(session_id, caller, self.backend.clone());
            return Err(st);
        }

        let active_masks = eff.masks_for_columns(&effective_columns);

        // Build projected result schema (preserving PARQUET:field_id metadata;
        // masked columns are nullable because a masking expression may return NULL).
        let mut fields = Vec::with_capacity(effective_columns.len());
        for cname in &effective_columns {
            let f = full_arrow_schema
                .field_with_name(cname)
                .map_err(|_| Status::invalid_argument(format!("Unknown column '{cname}'")))?;
            if eff.masks_by_column.contains_key(cname) {
                fields.push(f.clone().with_nullable(true));
            } else {
                fields.push(f.clone());
            }
        }
        let result_schema: SchemaRef = Arc::new(Schema::new_with_metadata(
            fields,
            full_arrow_schema.metadata().clone(),
        ));
        let result_schema_ipc = encode_ipc_schema(&result_schema)
            .map_err(|e| Status::internal(format!("Encode result schema failed: {e}")))?;
        let result_schema_b64 = base64::engine::general_purpose::STANDARD.encode(&result_schema_ipc);

        let mut endpoints_json: Vec<serde_json::Value> = Vec::new();
        let target_task_bytes = self.cfg.read_task_bytes.max(1024 * 1024);

        // 1. Plan Iceberg file tasks from snapshot current at read_ts!
        if let Some(snap) = meta.current_snapshot() {
            let mlist_key = s3_uri_to_rel_key(snap.manifest_list())
                .map_err(|e| Status::internal(e))?;
            let b_clone = self.backend.clone();
            let c_clone = caller.clone();
            let t_clone = tenant.clone();
            let bk_clone = bucket.clone();
            let mlist_bytes = tokio::task::spawn_blocking(move || {
                let sreq = serde_json::json!({"tenant": t_clone, "bucket": bk_clone, "key": mlist_key});
                let (sj, _) = b_clone.stream_call_sync(&c_clone, "sal_stat", &sreq.to_string(), &[])?;
                let sz = serde_json::from_str::<serde_json::Value>(&sj)
                    .ok()
                    .and_then(|v| v["size"].as_u64())
                    .unwrap_or(0);
                let rreq = serde_json::json!({"tenant": t_clone, "bucket": bk_clone, "key": mlist_key, "offset": 0, "length": sz});
                let (_, bytes) = b_clone.stream_call_sync(&c_clone, "sal_read_range", &rreq.to_string(), &[])?;
                Ok::<Vec<u8>, Status>(bytes)
            })
            .await
            .map_err(|e| Status::internal(format!("Blocking manifest list read failed: {e}")))??;

            let mlist = ManifestList::parse_with_version(&mlist_bytes, meta.format_version())
                .map_err(|e| Status::internal(format!("Parse manifest list failed: {e}")))?;

            let mut data_files = Vec::new();
            let mut pos_delete_keys = Vec::new();
            let mut has_equality_deletes = false;

            for mf in mlist.entries() {
                let mkey = s3_uri_to_rel_key(&mf.manifest_path)
                    .map_err(|e| Status::internal(e))?;
                let b_clone = self.backend.clone();
                let c_clone = caller.clone();
                let t_clone = tenant.clone();
                let bk_clone = bucket.clone();
                let mbytes = tokio::task::spawn_blocking(move || {
                    let sreq = serde_json::json!({"tenant": t_clone, "bucket": bk_clone, "key": mkey});
                    let (sj, _) = b_clone.stream_call_sync(&c_clone, "sal_stat", &sreq.to_string(), &[])?;
                    let sz = serde_json::from_str::<serde_json::Value>(&sj)
                        .ok()
                        .and_then(|v| v["size"].as_u64())
                        .unwrap_or(0);
                    let rreq = serde_json::json!({"tenant": t_clone, "bucket": bk_clone, "key": mkey, "offset": 0, "length": sz});
                    let (_, bytes) = b_clone.stream_call_sync(&c_clone, "sal_read_range", &rreq.to_string(), &[])?;
                    Ok::<Vec<u8>, Status>(bytes)
                })
                .await
                .map_err(|e| Status::internal(format!("Blocking manifest read failed: {e}")))??;

                let manifest = Manifest::parse_avro(&mbytes)
                    .map_err(|e| Status::internal(format!("Parse manifest failed: {e}")))?;
                for entry in manifest.entries() {
                    if entry.status() == ManifestStatus::Deleted {
                        continue;
                    }
                    let df = entry.data_file();
                    match df.content_type() {
                        DataContentType::Data => {
                            data_files.push(df.clone());
                        }
                        DataContentType::PositionDeletes => {
                            if let Ok(dk) = s3_uri_to_rel_key(df.file_path()) {
                                pos_delete_keys.push(dk);
                            }
                        }
                        DataContentType::EqualityDeletes => {
                            has_equality_deletes = true;
                        }
                    }
                }
            }

            if has_equality_deletes && mode != "engine" {
                return Err(Status::unimplemented(
                    "Equality deletes are UNIMPLEMENTED in server read mode",
                ));
            }

            for df in data_files {
                let rel_key = s3_uri_to_rel_key(df.file_path())
                    .map_err(|e| Status::internal(e))?;

                if mode == "engine" {
                    // Engine mode: return Iceberg FileScanTask JSON in endpoint app_metadata!
                    let task_meta = serde_json::json!({
                        "kind": "file",
                        "file_path": df.file_path(),
                        "file_size_in_bytes": df.file_size_in_bytes(),
                        "record_count": df.record_count(),
                        "delete_files": pos_delete_keys,
                    });
                    endpoints_json.push(serde_json::json!({
                        "kind": "file",
                        "ticket_b64": "",
                        "app_metadata": task_meta,
                    }));
                    continue;
                }

                // Server mode: inspect Parquet row groups if file > target_task_bytes, else 1 task.
                let mut rg_groups: Vec<Vec<usize>> = Vec::new();
                if df.file_size_in_bytes() > target_task_bytes {
                    let b_clone = self.backend.clone();
                    let c_clone = caller.clone();
                    let t_clone = tenant.clone();
                    let bk_clone = bucket.clone();
                    let rk_clone = rel_key.clone();
                    let flen = df.file_size_in_bytes();
                    let rg_splits = tokio::task::spawn_blocking(move || {
                        let rdr = SalParquetReader {
                            backend: b_clone,
                            caller: c_clone,
                            tenant: t_clone,
                            bucket: bk_clone,
                            rel_key: rk_clone,
                            file_len: flen,
                        };
                        let meta = ArrowReaderMetadata::load(&rdr, Default::default())
                            .map_err(|e| Status::internal(format!("Parquet footer load failed: {e}")))?;
                        let mut splits = Vec::new();
                        let mut cur = Vec::new();
                        let mut cur_bytes = 0u64;
                        for (i, rg) in meta.metadata().row_groups().iter().enumerate() {
                            let sz = rg.compressed_size().max(0) as u64;
                            if !cur.is_empty() && cur_bytes + sz > target_task_bytes {
                                splits.push(cur);
                                cur = Vec::new();
                                cur_bytes = 0;
                            }
                            cur.push(i);
                            cur_bytes += sz;
                        }
                        if !cur.is_empty() {
                            splits.push(cur);
                        }
                        Ok::<Vec<Vec<usize>>, Status>(splits)
                    })
                    .await
                    .map_err(|e| Status::internal(format!("Parquet split failed: {e}")))??;
                    rg_groups = rg_splits;
                } else {
                    rg_groups.push(Vec::new()); // empty => all row groups
                }

                for rgs in rg_groups {
                    let ticket_obj = SignedReadTicket {
                        session_id: session_id.clone(),
                        principal: principal.clone(),
                        table_uuid: table_uuid.clone(),
                        read_ts,
                        result_schema_b64: result_schema_b64.clone(),
                        columns: effective_columns.clone(),
                        filter: filter.clone(),
                        masks: active_masks.clone(),
                        caller_ctx: caller_ctx.clone(),
                        task: ReadTaskSpec::File {
                            tenant: tenant.clone(),
                            bucket: bucket.clone(),
                            rel_key: rel_key.clone(),
                            row_groups: rgs,
                            delete_keys: pos_delete_keys.clone(),
                            file_path: df.file_path().to_string(),
                        },
                    };
                    let raw_t = sign_ticket(&ticket_obj, &self.cfg.ticket_hmac_key)
                        .map_err(Status::internal)?;
                    endpoints_json.push(serde_json::json!({
                        "kind": "file",
                        "ticket_b64": base64::engine::general_purpose::STANDARD.encode(&raw_t),
                        "app_metadata": {"kind": "file", "file_path": df.file_path()},
                    }));
                }
            }
        }

        // 2. Plan unflushed stream tail tasks from C++ plan snapshot at read_ts!
        if let Some(tails) = plan["tail_slices"].as_array() {
            for ts in tails {
                let sid = ts["stream_id"].as_str().unwrap_or("").to_string();
                let schema_b64 = ts["arrow_schema_b64"].as_str().unwrap_or("").to_string();
                let start_row = ts["start_row"].as_u64().unwrap_or(0);
                let end_row = ts["end_row"].as_u64().unwrap_or(0);
                let seg_oids: Vec<String> = ts["segment_oids"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|x| x.as_str().map(|s| s.to_string()))
                            .collect()
                    })
                    .unwrap_or_default();
                let seg_lims: Vec<u64> = ts["segment_byte_limits"]
                    .as_array()
                    .map(|a| a.iter().filter_map(|x| x.as_u64()).collect())
                    .unwrap_or_default();
                if end_row <= start_row || seg_oids.is_empty() {
                    continue;
                }

                let ticket_obj = SignedReadTicket {
                    session_id: session_id.clone(),
                    principal: principal.clone(),
                    table_uuid: table_uuid.clone(),
                    read_ts,
                    result_schema_b64: result_schema_b64.clone(),
                    columns: effective_columns.clone(),
                    filter: filter.clone(),
                    masks: active_masks.clone(),
                    caller_ctx: caller_ctx.clone(),
                    task: ReadTaskSpec::Tail {
                        stream_id: sid.clone(),
                        arrow_schema_b64: schema_b64,
                        start_row,
                        end_row,
                        segment_oids: seg_oids,
                        segment_byte_limits: seg_lims,
                    },
                };
                let raw_t = sign_ticket(&ticket_obj, &self.cfg.ticket_hmac_key)
                    .map_err(Status::internal)?;
                endpoints_json.push(serde_json::json!({
                    "kind": "tail",
                    "ticket_b64": base64::engine::general_purpose::STANDARD.encode(&raw_t),
                    "app_metadata": {"kind": "tail", "stream_id": sid, "start_row": start_row, "end_row": end_row},
                }));
            }
        }

        let resp = serde_json::json!({
            "session_id": session_id,
            "table_uuid": table_uuid,
            "read_ts": read_ts,
            "expires_ms": expires_ms,
            "mode": mode,
            "arrow_schema_b64": result_schema_b64,
            "endpoints": endpoints_json,
        });
        Ok(resp.to_string())
    }

    /// Handle `DoGet` for signed ReadSession tickets (`RGWST1:...`) and Change Feed (`ReadChanges`).
    pub async fn do_get(
        &self,
        caller: CallerInfo,
        ticket: Ticket,
    ) -> Result<Response<BoxStream<'static, Result<FlightData, Status>>>, Status> {
        if ticket.ticket.starts_with(TICKET_PREFIX.as_bytes()) {
            return self.do_get_read_task(caller, &ticket.ticket).await;
        }
        if ticket.ticket.starts_with(b"{") {
            let cmd: serde_json::Value = serde_json::from_slice(&ticket.ticket)
                .map_err(|e| Status::invalid_argument(format!("Invalid DoGet JSON command: {e}")))?;
            if cmd.get("command").and_then(|v| v.as_str()) == Some("ReadChanges")
                || cmd.get("type").and_then(|v| v.as_str()) == Some("ReadChanges")
                || cmd.get("start_ts").is_some()
            {
                return self.do_get_read_changes(caller, cmd).await;
            }
        }
        Err(Status::invalid_argument("Unsupported streaming DoGet ticket"))
    }

    async fn execute_signed_read_ticket(
        &self,
        caller: &CallerInfo,
        signed: SignedReadTicket,
        validate_session: bool,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        if validate_session {
            // Verify session still exists, is unexpired, and belongs to this principal!
            let val_req = serde_json::json!({
                "session_id": signed.session_id,
                "ticket_principal": signed.principal,
            })
            .to_string();
            let backend = self.backend.clone();
            let c_clone = caller.clone();
            tokio::task::spawn_blocking(move || {
                backend.stream_call_sync(&c_clone, "validate_read_session", &val_req, &[])
            })
            .await
            .map_err(|e| Status::internal(format!("Blocking validate_read_session failed: {e}")))??;
        }

        let result_schema_bytes = base64::engine::general_purpose::STANDARD
            .decode(&signed.result_schema_b64)
            .map_err(|e| Status::internal(format!("Invalid ticket schema b64: {e}")))?;
        let result_schema = decode_ipc_schema(&result_schema_bytes)
            .map_err(|e| Status::internal(format!("Invalid ticket Arrow schema: {e}")))?;

        let raw_batches: Vec<RecordBatch> = match signed.task {
            ReadTaskSpec::File {
                tenant,
                bucket,
                rel_key,
                row_groups,
                delete_keys,
                file_path,
            } => {
                let backend = self.backend.clone();
                let c_clone = caller.clone();
                let rs_clone = result_schema.clone();
                tokio::task::spawn_blocking(move || {
                    let stat_req = serde_json::json!({"tenant": tenant, "bucket": bucket, "key": rel_key});
                    let (sj, _) = backend.stream_call_sync(&c_clone, "sal_stat", &stat_req.to_string(), &[])?;
                    let sz = serde_json::from_str::<serde_json::Value>(&sj)
                        .ok()
                        .and_then(|v| v["size"].as_u64())
                        .unwrap_or(0);
                    if sz == 0 {
                        return Ok(Vec::new());
                    }
                    let deleted_pos = if delete_keys.is_empty() {
                        HashSet::new()
                    } else {
                        load_deleted_positions_for_file(
                            &backend,
                            &c_clone,
                            &tenant,
                            &bucket,
                            &delete_keys,
                            &file_path,
                        )?
                    };

                    let rdr = SalParquetReader {
                        backend,
                        caller: c_clone,
                        tenant,
                        bucket,
                        rel_key,
                        file_len: sz,
                    };
                    let meta = ArrowReaderMetadata::load(&rdr, Default::default())
                        .map_err(|e| Status::internal(format!("Parquet metadata load failed: {e}")))?;

                    // Compute starting row position per row group for position deletes.
                    let mut rg_offsets = Vec::new();
                    let mut acc = 0i64;
                    for rg in meta.metadata().row_groups() {
                        rg_offsets.push(acc);
                        acc += rg.num_rows();
                    }
                    let selected_rgs: Vec<usize> = if row_groups.is_empty() {
                        (0..meta.metadata().num_row_groups()).collect()
                    } else {
                        row_groups
                    };

                    let mut out = Vec::new();
                    for rg_idx in selected_rgs {
                        let base_pos = *rg_offsets.get(rg_idx).unwrap_or(&0);
                        let sub_builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
                            rdr.clone(),
                            meta.clone(),
                        );
                        let sub = sub_builder
                            .with_row_groups(vec![rg_idx])
                            .build()
                            .map_err(|e| Status::internal(format!("Parquet build failed: {e}")))?;
                        let mut cur_pos = base_pos;
                        for rb in sub {
                            let b = rb.map_err(|e| Status::internal(format!("Parquet read failed: {e}")))?;
                            let n = b.num_rows() as i64;
                            let cleaned = filter_out_deleted_positions(&b, cur_pos, &deleted_pos)?;
                            cur_pos += n;
                            if cleaned.num_rows() > 0 {
                                let proj = project_batch_to_schema(&cleaned, rs_clone.clone())
                                    .map_err(Status::internal)?;
                                out.push(proj);
                            }
                        }
                    }
                    Ok::<Vec<RecordBatch>, Status>(out)
                })
                .await
                .map_err(|e| Status::internal(format!("Parquet read task panicked: {e}")))??
            }
            ReadTaskSpec::Tail {
                arrow_schema_b64,
                start_row,
                end_row,
                segment_oids,
                segment_byte_limits,
                ..
            } => {
                let s_bytes = base64::engine::general_purpose::STANDARD
                    .decode(&arrow_schema_b64)
                    .map_err(|e| Status::internal(format!("Invalid stream schema b64: {e}")))?;
                let stream_schema = decode_ipc_schema(&s_bytes)
                    .map_err(|e| Status::internal(format!("Invalid stream schema: {e}")))?;
                let backend = self.backend.clone();
                let c_clone = caller.clone();
                let rs_clone = result_schema.clone();
                tokio::task::spawn_blocking(move || {
                    let mut out = Vec::new();
                    for (idx, seg_oid) in segment_oids.iter().enumerate() {
                        let lim = *segment_byte_limits.get(idx).unwrap_or(&0);
                        let req = serde_json::json!({
                            "seg_oid": seg_oid,
                            "byte_limit": lim,
                        });
                        let (_, blob) = backend.stream_call_sync(
                            &c_clone,
                            "read_segment_bytes",
                            &req.to_string(),
                            &[],
                        )?;
                        if blob.is_empty() {
                            continue;
                        }
                        let frames = decode_frames(&blob, stream_schema.clone())
                            .map_err(Status::internal)?;
                        for (_first, sliced) in slice_frames_to_range(&frames, start_row, end_row) {
                            if sliced.num_rows() > 0 {
                                let proj = project_batch_to_schema(&sliced, rs_clone.clone())
                                    .map_err(Status::internal)?;
                                out.push(proj);
                            }
                        }
                    }
                    Ok::<Vec<RecordBatch>, Status>(out)
                })
                .await
                .map_err(|e| Status::internal(format!("Tail read task panicked: {e}")))??
            }
        };

        // CRITICAL SECURITY ORDER: Apply column masks FIRST so user predicates/filters
        // NEVER see raw unmasked values (closes WHERE/ORDER BY inference side-channels)!
        let (masked_schema, masked_batches) =
            apply_column_masks(raw_batches, result_schema, &signed.masks, &signed.caller_ctx)
                .await?;
        let filtered =
            apply_sql_filter(masked_batches, masked_schema.clone(), &signed.filter).await?;
        Ok((masked_schema, filtered))
    }

    /// Scan an entire table (flushed Parquet + live CSEG tail) at a single MVCC timestamp
    /// with full CLS pruning and pre-query column masking for ADBC Flight SQL `SELECT`.
    pub async fn scan_table_for_sql(
        &self,
        caller: &CallerInfo,
        tb_arn: &str,
        ns_levels: &[String],
        table_name: &str,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        let req = serde_json::json!({
            "table_bucket_arn": tb_arn,
            "namespace": ns_levels,
            "name": table_name,
            "mode": "server",
        })
        .to_string();
        let resp_json = self
            .handle_create_read_session(caller.clone(), &req)
            .await?;
        let resp: serde_json::Value = serde_json::from_str(&resp_json)
            .map_err(|e| Status::internal(format!("Invalid internal ReadSession JSON: {e}")))?;

        let session_id = resp["session_id"].as_str().unwrap_or("").to_string();
        let schema_b64 = resp["arrow_schema_b64"].as_str().unwrap_or("");
        let schema_bytes = base64::engine::general_purpose::STANDARD
            .decode(schema_b64)
            .map_err(|e| Status::internal(format!("Invalid ReadSession schema b64: {e}")))?;
        let mut out_schema = decode_ipc_schema(&schema_bytes)
            .map_err(|e| Status::internal(format!("Invalid ReadSession Arrow schema: {e}")))?;

        let mut all_batches = Vec::new();
        let mut exec_err: Option<Status> = None;
        if let Some(eps) = resp["endpoints"].as_array() {
            for ep in eps {
                let tb64 = ep["ticket_b64"].as_str().unwrap_or("");
                if tb64.is_empty() {
                    continue;
                }
                let raw_t = match base64::engine::general_purpose::STANDARD.decode(tb64) {
                    Ok(v) => v,
                    Err(e) => {
                        exec_err = Some(Status::internal(format!("Ticket b64 decode failed: {e}")));
                        break;
                    }
                };
                let signed = match verify_ticket(&raw_t, &self.cfg.ticket_hmac_key) {
                    Ok(s) => s,
                    Err(e) => {
                        exec_err = Some(Status::internal(format!("Internal ticket verify failed: {e}")));
                        break;
                    }
                };
                match self
                    .execute_signed_read_ticket(caller, signed, false)
                    .await
                {
                    Ok((s, mut bs)) => {
                        out_schema = s;
                        all_batches.append(&mut bs);
                    }
                    Err(st) => {
                        exec_err = Some(st);
                        break;
                    }
                }
            }
        }

        // Always close the transient ReadSession so GC safe point is released immediately.
        if !session_id.is_empty() {
            let b_close = self.backend.clone();
            let c_close = caller.clone();
            let close_req = serde_json::json!({"session_id": session_id}).to_string();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = b_close.stream_call_sync(&c_close, "CloseReadSession", &close_req, &[]);
            })
            .await;
        }

        if let Some(st) = exec_err {
            return Err(st);
        }
        Ok((out_schema, all_batches))
    }

    async fn do_get_read_task(
        &self,
        caller: CallerInfo,
        raw_ticket: &[u8],
    ) -> Result<Response<BoxStream<'static, Result<FlightData, Status>>>, Status> {
        let signed = verify_ticket(raw_ticket, &self.cfg.ticket_hmac_key)
            .map_err(|e| Status::permission_denied(format!("Invalid read ticket: {e}")))?;
        let (result_schema, filtered) = self
            .execute_signed_read_ticket(&caller, signed, true)
            .await?;

        let encoder = FlightDataEncoderBuilder::new()
            .with_schema(result_schema)
            .build(futures::stream::iter(filtered.into_iter().map(Ok)));
        let mapped = encoder.map(|res| res.map_err(|e| Status::internal(format!("Flight encode failed: {e}"))));
        Ok(Response::new(Box::pin(mapped)))
    }

    /// Phase S4 Change Feed (`ReadChanges`) over Arrow Flight `DoGet`.
    /// Streams committed stream rows strictly ordered by `(commit_ts, stream_id, offset)`
    /// interleaved with monotonic `{"type":"resolved","ts":R}` markers and heartbeats.
    async fn do_get_read_changes(
        &self,
        caller: CallerInfo,
        cmd: serde_json::Value,
    ) -> Result<Response<BoxStream<'static, Result<FlightData, Status>>>, Status> {
        let start_ts = cmd.get("start_ts").and_then(|v| v.as_u64()).unwrap_or(0);
        let columns: Vec<String> = cmd
            .get("columns")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let filter = cmd
            .get("filter")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        // Step 1: Authorize & check retention via C++ `feed_init`.
        let init_req = cmd.to_string();
        let backend = self.backend.clone();
        let c_init = caller.clone();
        let (init_json, _) = tokio::task::spawn_blocking(move || {
            backend.stream_call_sync(&c_init, "feed_init", &init_req, &[])
        })
        .await
        .map_err(|e| Status::internal(format!("feed_init panicked: {e}")))??;

        let init_v: serde_json::Value = serde_json::from_str(&init_json)
            .map_err(|e| Status::internal(format!("Invalid feed_init response: {e}")))?;
        let table_uuid = init_v["table_uuid"]
            .as_str()
            .ok_or_else(|| Status::internal("feed_init missing table_uuid"))?
            .to_string();
        let owner_account_id = init_v["owner_account_id"].as_str().unwrap_or("").to_string();
        let num_shards = init_v["num_shards"].as_u64().unwrap_or(8) as u32;
        let metadata_json = init_v["metadata_json"].as_str().unwrap_or("");
        let cls_policy_json = init_v["cls_policy_json"].as_str().unwrap_or("");
        let masking_policies: Vec<MaskingPolicyDef> = init_v
            .get("masking_policies")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();

        let cls_policy = TableClsPolicy::from_json_str(cls_policy_json)
            .map_err(|e| Status::internal(format!("Fail-closed CLS error: {e}")))?;
        let caller_ctx = caller_to_cls_ctx(&caller, &owner_account_id);

        // Derive CLS-enforced projected Arrow result schema from current Iceberg table metadata.
        let (result_schema, active_masks): (SchemaRef, Vec<ResolvedMask>) = if !metadata_json.is_empty() {
            let meta: TableMetadata = serde_json::from_str(metadata_json)
                .map_err(|e| Status::internal(format!("Invalid Iceberg metadata JSON: {e}")))?;
            let eff = resolve_effective_cls(
                &caller_ctx,
                meta.current_schema(),
                &cls_policy,
                &masking_policies,
            )?;
            let full_arrow = Arc::new(
                schema_to_arrow_schema(meta.current_schema())
                    .map_err(|e| Status::internal(format!("Iceberg->Arrow schema failed: {e}")))?,
            );

            let effective_cols: Vec<String> = if columns.is_empty() {
                if eff.allowed_column_names.is_empty() {
                    return Err(Status::permission_denied(format!(
                        "Principal '{}' has no permitted columns on this table",
                        caller.principal
                    )));
                }
                eff.allowed_column_names.clone()
            } else {
                for cname in &columns {
                    if full_arrow.field_with_name(cname).is_err() {
                        return Err(Status::invalid_argument(format!("Unknown column '{cname}'")));
                    }
                    if eff.is_column_denied(cname) {
                        return Err(Status::permission_denied(format!(
                            "Column '{cname}' is not accessible to principal '{}'",
                            caller.principal
                        )));
                    }
                }
                columns.clone()
            };

            reject_denied_columns_in_filter(&filter, &eff, &caller.principal)?;

            let masks = eff.masks_for_columns(&effective_cols);
            let mut fields = Vec::with_capacity(effective_cols.len());
            for cname in &effective_cols {
                let f = full_arrow
                    .field_with_name(cname)
                    .map_err(|_| Status::invalid_argument(format!("Unknown column '{cname}'")))?;
                if eff.masks_by_column.contains_key(cname) {
                    fields.push(f.clone().with_nullable(true));
                } else {
                    fields.push(f.clone());
                }
            }
            (
                Arc::new(Schema::new_with_metadata(
                    fields,
                    full_arrow.metadata().clone(),
                )),
                masks,
            )
        } else {
            (Arc::new(Schema::empty()), Vec::new())
        };

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<FlightData, Status>>(64);
        let backend_bg = self.backend.clone();
        let cfg_bg = self.cfg.clone();
        let schema_bg = result_schema.clone();
        let caller_bg = caller;
        let masks_bg = active_masks;
        let caller_ctx_bg = caller_ctx;

        tokio::spawn(async move {
            let ipc_opts = IpcWriteOptions::default();
            let schema_msg: FlightData = SchemaAsIpc::new(&schema_bg, &ipc_opts).into();
            if tx.send(Ok(schema_msg)).await.is_err() {
                return;
            }

            let poll_dur = std::time::Duration::from_millis(cfg_bg.feed_poll_ms.max(10) as u64);
            let hb_dur = std::time::Duration::from_secs(cfg_bg.feed_heartbeat_secs.max(1) as u64);
            let mut prev_resolved_ts: u64 = start_ts;
            let mut last_emitted_resolved: u64 = 0;
            let mut stream_prev_rows: HashMap<String, u64> = HashMap::new();
            let mut last_hb = tokio::time::Instant::now()
                .checked_sub(hb_dur)
                .unwrap_or_else(tokio::time::Instant::now);

            let ipc_gen = IpcDataGenerator::default();
            let mut dict_tracker = DictionaryTracker::new(false);
            let mut comp_ctx = CompressionContext::default();

            loop {
                if tx.is_closed() {
                    break;
                }

                let poll_req = serde_json::json!({
                    "table_uuid": table_uuid,
                    "num_shards": num_shards,
                    "prev_resolved_ts": prev_resolved_ts,
                    "stream_prev_rows": stream_prev_rows,
                })
                .to_string();

                let b_clone = backend_bg.clone();
                let c_clone = caller_bg.clone();
                let poll_res = tokio::task::spawn_blocking(move || {
                    b_clone.stream_call_sync(&c_clone, "feed_poll", &poll_req, &[])
                })
                .await;

                let (poll_json, _) = match poll_res {
                    Ok(Ok(pair)) => pair,
                    Ok(Err(st)) => {
                        let _ = tx.send(Err(st)).await;
                        break;
                    }
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!("feed_poll panicked: {e}"))))
                            .await;
                        break;
                    }
                };

                let poll_v: serde_json::Value = match serde_json::from_str(&poll_json) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!(
                                "Invalid feed_poll response: {e}"
                            ))))
                            .await;
                        break;
                    }
                };

                let new_resolved = poll_v["resolved_ts"].as_u64().unwrap_or(prev_resolved_ts);
                if let Some(obj) = poll_v.get("stream_prev_rows").and_then(|v| v.as_object()) {
                    for (k, v) in obj {
                        if let Some(r) = v.as_u64() {
                            stream_prev_rows.insert(k.clone(), r);
                        }
                    }
                }

                let mut emitted_rows = false;
                if let Some(events) = poll_v.get("events").and_then(|v| v.as_array()) {
                    for ev in events {
                        let commit_ts = ev["commit_ts"].as_u64().unwrap_or(0);
                        let stream_id = ev["stream_id"].as_str().unwrap_or("").to_string();
                        let schema_b64 = ev["arrow_schema_b64"].as_str().unwrap_or("");
                        let first_row = ev["first_row"].as_u64().unwrap_or(0);
                        let end_row = ev["end_row"].as_u64().unwrap_or(0);
                        let seg_oids: Vec<String> = ev["segment_oids"]
                            .as_array()
                            .map(|a| {
                                a.iter()
                                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                                    .collect()
                            })
                            .unwrap_or_default();
                        let seg_lims: Vec<u64> = ev["segment_byte_limits"]
                            .as_array()
                            .map(|a| a.iter().filter_map(|x| x.as_u64()).collect())
                            .unwrap_or_default();

                        let s_bytes = match base64::engine::general_purpose::STANDARD
                            .decode(schema_b64)
                        {
                            Ok(b) => b,
                            Err(e) => {
                                let _ = tx
                                    .send(Err(Status::internal(format!(
                                        "Invalid stream schema b64: {e}"
                                    ))))
                                    .await;
                                return;
                            }
                        };
                        let stream_schema = match decode_ipc_schema(&s_bytes) {
                            Ok(s) => s,
                            Err(e) => {
                                let _ = tx
                                    .send(Err(Status::internal(format!(
                                        "Invalid stream Arrow schema: {e}"
                                    ))))
                                    .await;
                                return;
                            }
                        };

                        let b_seg = backend_bg.clone();
                        let c_seg = caller_bg.clone();
                        let s_schema = stream_schema.clone();
                        let rs_clone = schema_bg.clone();
                        let sliced_res = tokio::task::spawn_blocking(move || {
                            let mut out: Vec<(u64, RecordBatch)> = Vec::new();
                            for (idx, seg_oid) in seg_oids.iter().enumerate() {
                                let lim = *seg_lims.get(idx).unwrap_or(&0);
                                let req = serde_json::json!({
                                    "seg_oid": seg_oid,
                                    "byte_limit": lim,
                                });
                                let (_, blob) = match b_seg.stream_call_sync(
                                    &c_seg,
                                    "read_segment_bytes",
                                    &req.to_string(),
                                    &[],
                                ) {
                                    Ok(p) => p,
                                    Err(st) if st.code() == Code::NotFound => {
                                        return Err(Status::out_of_range(
                                            "Segment reclaimed by retention GC during change feed; \
                                             bootstrap again with a read session",
                                        ));
                                    }
                                    Err(st) => return Err(st),
                                };
                                if blob.is_empty() {
                                    continue;
                                }
                                let frames = decode_frames(&blob, s_schema.clone())
                                    .map_err(Status::internal)?;
                                for (frame_first, batch) in
                                    slice_frames_to_range(&frames, first_row, end_row)
                                {
                                    if batch.num_rows() > 0 {
                                        let proj = project_batch_to_schema(&batch, rs_clone.clone())
                                            .map_err(Status::internal)?;
                                        out.push((frame_first, proj));
                                    }
                                }
                            }
                            Ok::<Vec<(u64, RecordBatch)>, Status>(out)
                        })
                        .await;

                        let batches = match sliced_res {
                            Ok(Ok(v)) => v,
                            Ok(Err(st)) => {
                                let _ = tx.send(Err(st)).await;
                                return;
                            }
                            Err(e) => {
                                let _ = tx
                                    .send(Err(Status::internal(format!(
                                        "Segment read task panicked: {e}"
                                    ))))
                                    .await;
                                return;
                            }
                        };

                        for (frame_first, batch) in batches {
                            // Apply column masks BEFORE filter evaluation to prevent predicate side-channels!
                            let (eff_schema, masked_vec) = match apply_column_masks(
                                vec![batch],
                                schema_bg.clone(),
                                &masks_bg,
                                &caller_ctx_bg,
                            )
                            .await
                            {
                                Ok(pair) => pair,
                                Err(st) => {
                                    let _ = tx.send(Err(st)).await;
                                    return;
                                }
                            };
                            let filtered = if filter.is_empty() {
                                masked_vec
                            } else {
                                match apply_sql_filter(masked_vec, eff_schema, &filter).await {
                                    Ok(v) => v,
                                    Err(st) => {
                                        let _ = tx.send(Err(st)).await;
                                        return;
                                    }
                                }
                            };
                            for fb in filtered {
                                if fb.num_rows() == 0 {
                                    continue;
                                }
                                let (dicts, data) = match ipc_gen.encode(
                                    &fb,
                                    &mut dict_tracker,
                                    &ipc_opts,
                                    &mut comp_ctx,
                                ) {
                                    Ok(p) => p,
                                    Err(e) => {
                                        let _ = tx
                                            .send(Err(Status::internal(format!(
                                                "Arrow IPC encode failed: {e}"
                                            ))))
                                            .await;
                                        return;
                                    }
                                };
                                for d in dicts {
                                    let fd: FlightData = d.into();
                                    if tx.send(Ok(fd)).await.is_err() {
                                        return;
                                    }
                                }
                                let mut fd: FlightData = data.into();
                                fd.app_metadata = serde_json::json!({
                                    "type": "rows",
                                    "commit_ts": commit_ts,
                                    "stream_id": stream_id,
                                    "first_row": frame_first,
                                })
                                .to_string()
                                .into_bytes()
                                .into();
                                if tx.send(Ok(fd)).await.is_err() {
                                    return;
                                }
                                emitted_rows = true;
                            }
                        }
                    }
                }

                let monotonic_resolved = new_resolved.max(prev_resolved_ts);
                prev_resolved_ts = monotonic_resolved;

                // Emit resolved timestamp marker after emitting rows, or on heartbeat interval.
                if emitted_rows
                    || last_hb.elapsed() >= hb_dur
                    || (monotonic_resolved > last_emitted_resolved && last_emitted_resolved == 0)
                {
                    let mut rfd = FlightData::default();
                    rfd.app_metadata = serde_json::json!({
                        "type": "resolved",
                        "ts": monotonic_resolved,
                    })
                    .to_string()
                    .into_bytes()
                    .into();
                    if tx.send(Ok(rfd)).await.is_err() {
                        return;
                    }
                    last_emitted_resolved = monotonic_resolved;
                    last_hb = tokio::time::Instant::now();
                }

                tokio::select! {
                    _ = tokio::time::sleep(poll_dur) => {},
                    _ = tx.closed() => break,
                }
            }
        });

        let out_stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(out_stream)))
    }
}

/// Pure helper computing a monotonic resolved timestamp from a read timestamp `T`,
/// the previous resolved timestamp, and active lock `start_ts` values observed on
/// the shard objects.
pub fn compute_resolved_ts(read_ts: u64, prev_resolved_ts: u64, lock_start_tss: &[u64]) -> u64 {
    let mut candidate = read_ts;
    for &sts in lock_start_tss {
        if sts > 0 && sts <= read_ts {
            candidate = candidate.min(sts.saturating_sub(1));
        }
    }
    candidate.max(prev_resolved_ts)
}

// Keep unused imports clean
#[allow(dead_code)]
fn _keep_flight_imports(ticket: Vec<u8>) -> FlightEndpoint {
    FlightEndpoint::new().with_ticket(Ticket::new(ticket))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field};

    #[test]
    fn test_ticket_hmac_sign_verify_and_tamper() {
        let key = b"super-secret-rgw-ticket-key";
        let ticket = SignedReadTicket {
            session_id: "rs1.tbl-1.abcd".to_string(),
            principal: "arn:aws:iam::RGW00000123456789012:root".to_string(),
            table_uuid: "tbl-1".to_string(),
            read_ts: 999_000,
            result_schema_b64: "AAAA".to_string(),
            columns: vec!["id".to_string()],
            filter: "id > 10".to_string(),
            masks: Vec::new(),
            caller_ctx: CallerClsContext::default(),
            task: ReadTaskSpec::Tail {
                stream_id: "s1.tbl-1.xyz".to_string(),
                arrow_schema_b64: "AAAA".to_string(),
                start_row: 0,
                end_row: 100,
                segment_oids: vec!["seg.tbl-1.s1.tbl-1.xyz.00000000".to_string()],
                segment_byte_limits: vec![4096],
            },
        };

        let raw = sign_ticket(&ticket, key).unwrap();
        let verified = verify_ticket(&raw, key).unwrap();
        assert_eq!(verified, ticket);

        // Wrong key fails
        assert!(verify_ticket(&raw, b"wrong-key").is_err());

        // Tampered payload fails
        let mut tampered = raw.clone();
        tampered[12] ^= 0x01;
        assert!(verify_ticket(&tampered, key).is_err());
    }

    #[tokio::test]
    async fn test_datafusion_sql_filter_on_batches() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let b = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["us", "eu", "us", "ap"])),
            ],
        )
        .unwrap();
        let out = apply_sql_filter(vec![b], schema, "region = 'us' AND id > 1")
            .await
            .unwrap();
        let total: usize = out.iter().map(|x| x.num_rows()).sum();
        assert_eq!(total, 1);
        let ids = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 3);
    }

    #[test]
    fn test_compute_resolved_ts_from_synthetic_locks() {
        // No locks: advances to read_ts.
        assert_eq!(compute_resolved_ts(1000, 500, &[]), 1000);
        // Lock strictly above read_ts does not hold back R.
        assert_eq!(compute_resolved_ts(1000, 500, &[1001, 2000]), 1000);
        // Active locks <= read_ts hold R to min(start_ts) - 1.
        assert_eq!(compute_resolved_ts(1000, 500, &[900, 750, 1200]), 749);
        // Monotonicity: never regresses below prev_resolved_ts.
        assert_eq!(compute_resolved_ts(1000, 800, &[750]), 800);
        // Boundary: lock at start_ts == read_ts holds R at read_ts - 1.
        assert_eq!(compute_resolved_ts(1000, 500, &[1000]), 999);
    }
}
