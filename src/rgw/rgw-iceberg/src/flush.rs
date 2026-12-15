use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Write};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_ord::sort::{lexsort_to_indices, SortColumn, SortOptions};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use iceberg::arrow::{schema_to_arrow_schema, RecordBatchPartitionSplitter};
use iceberg::io::FileIOBuilder;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, ManifestFile,
    ManifestList, ManifestListWriter, ManifestWriterBuilder, NullOrder, PartitionKey,
    PrimitiveType, Schema, SortDirection, Struct, TableMetadata, Type,
};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression as ParquetCompression;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use parquet::file::statistics::Statistics;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::segment::{
    decode_frames, decode_ipc_schema, project_batch_to_schema, slice_frames_to_range,
};

pub trait SalStreamHandle: Send {
    fn write_chunk(&mut self, data: &[u8]) -> Result<(), String>;
    fn complete(self: Box<Self>) -> Result<(), String>;
    fn abort(self: Box<Self>);
}

pub trait SalFileIo: Send + Sync {
    fn open_writer(
        &self,
        rel_key: &str,
        content_type: &str,
    ) -> Result<Box<dyn SalStreamHandle>, String>;
    fn write_bytes(&self, rel_key: &str, content_type: &str, bytes: &[u8]) -> Result<(), String>;
    fn read_bytes(&self, rel_key: &str) -> Result<Vec<u8>, String>;
}

#[derive(Debug, Clone)]
pub struct StreamFlushInput {
    pub arrow_schema_ipc: Vec<u8>,
    pub start_row: u64,
    pub end_row: u64,
    pub segment_blobs: Vec<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushBuildResult {
    pub snapshot_id: i64,
    pub rows_flushed: u64,
    pub bytes_written: u64,
    pub data_file_keys: Vec<String>,
    pub manifest_key: String,
    pub manifest_list_key: String,
    pub manifest_file_json: String,
    pub commit_req_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushRebaseResult {
    pub snapshot_id: i64,
    pub manifest_list_key: String,
    pub commit_req_json: String,
}

/// Streaming `std::io::Write` adapter forwarding Parquet bytes directly into SAL's atomic writer.
#[derive(Clone)]
struct SharedSalWriteAdapter {
    inner: Arc<std::sync::Mutex<SalWriteState>>,
}

struct SalWriteState {
    handle: Option<Box<dyn SalStreamHandle>>,
    bytes_written: u64,
}

impl SharedSalWriteAdapter {
    fn new(handle: Box<dyn SalStreamHandle>) -> Self {
        Self {
            inner: Arc::new(std::sync::Mutex::new(SalWriteState {
                handle: Some(handle),
                bytes_written: 0,
            })),
        }
    }

    fn complete(&self) -> Result<u64, String> {
        let mut g = self.inner.lock().unwrap();
        let total = g.bytes_written;
        if let Some(h) = g.handle.take() {
            h.complete()?;
        }
        Ok(total)
    }

    fn abort(&self) {
        let mut g = self.inner.lock().unwrap();
        if let Some(h) = g.handle.take() {
            h.abort();
        }
    }
}

impl Write for SharedSalWriteAdapter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut g = self.inner.lock().unwrap();
        let h = g
            .handle
            .as_mut()
            .ok_or_else(|| io::Error::other("SAL stream handle already closed"))?;
        h.write_chunk(buf).map_err(io::Error::other)?;
        g.bytes_written += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Extract bucket-relative object key from an `s3://<bucket>/<key>` URI.
pub fn s3_uri_to_rel_key(uri: &str) -> Result<String, String> {
    let rest = uri
        .strip_prefix("s3://")
        .or_else(|| uri.strip_prefix("s3a://"))
        .ok_or_else(|| format!("Invalid S3 URI '{uri}'"))?;
    let slash = rest
        .find('/')
        .ok_or_else(|| format!("S3 URI missing object key: '{uri}'"))?;
    Ok(rest[slash + 1..].to_string())
}

fn allocate_snapshot_id(meta: &TableMetadata) -> i64 {
    let existing: HashSet<i64> = meta.snapshots().map(|s| s.snapshot_id()).collect();
    loop {
        let raw = (Uuid::new_v4().as_u128() as u64) & 0x7FFF_FFFF_FFFF_FFFF;
        let id = raw as i64;
        if id > 0 && !existing.contains(&id) {
            return id;
        }
    }
}

fn build_field_id_type_map(schema: &Schema) -> HashMap<i32, PrimitiveType> {
    let mut map = HashMap::new();
    for f in schema.as_struct().fields() {
        if let Type::Primitive(p) = f.field_type.as_ref() {
            map.insert(f.id, p.clone());
        }
    }
    map
}

fn parquet_stat_to_datum(
    ptype: &PrimitiveType,
    stats: &Statistics,
    is_min: bool,
) -> Option<Datum> {
    match (ptype, stats) {
        (PrimitiveType::Boolean, Statistics::Boolean(s)) => {
            let v = if is_min { *s.min_opt()? } else { *s.max_opt()? };
            Some(Datum::bool(v))
        }
        (PrimitiveType::Int, Statistics::Int32(s)) => {
            let v = if is_min { *s.min_opt()? } else { *s.max_opt()? };
            Some(Datum::int(v))
        }
        (PrimitiveType::Date, Statistics::Int32(s)) => {
            let v = if is_min { *s.min_opt()? } else { *s.max_opt()? };
            Some(Datum::date(v))
        }
        (PrimitiveType::Long, Statistics::Int64(s)) => {
            let v = if is_min { *s.min_opt()? } else { *s.max_opt()? };
            Some(Datum::long(v))
        }
        (PrimitiveType::Timestamp, Statistics::Int64(s)) => {
            let v = if is_min { *s.min_opt()? } else { *s.max_opt()? };
            Some(Datum::timestamp_micros(v))
        }
        (PrimitiveType::Timestamptz, Statistics::Int64(s)) => {
            let v = if is_min { *s.min_opt()? } else { *s.max_opt()? };
            Some(Datum::timestamptz_micros(v))
        }
        (PrimitiveType::Float, Statistics::Float(s)) => {
            let v = if is_min { *s.min_opt()? } else { *s.max_opt()? };
            if v.is_nan() {
                None
            } else {
                Some(Datum::float(v))
            }
        }
        (PrimitiveType::Double, Statistics::Double(s)) => {
            let v = if is_min { *s.min_opt()? } else { *s.max_opt()? };
            if v.is_nan() {
                None
            } else {
                Some(Datum::double(v))
            }
        }
        (PrimitiveType::String, Statistics::ByteArray(s)) => {
            let b = if is_min { s.min_bytes_opt()? } else { s.max_bytes_opt()? };
            let st = std::str::from_utf8(b).ok()?;
            Some(Datum::string(st))
        }
        (PrimitiveType::Binary, Statistics::ByteArray(s)) => {
            let b = if is_min { s.min_bytes_opt()? } else { s.max_bytes_opt()? };
            Some(Datum::binary(b.to_vec()))
        }
        _ => None,
    }
}

fn extract_datafile_from_parquet(
    pq_meta: &ParquetMetaData,
    iceberg_schema: &Schema,
    file_path: String,
    partition: Struct,
    partition_spec_id: i32,
    file_size_bytes: u64,
    record_count: u64,
    sort_order_id: Option<i32>,
) -> Result<DataFile, String> {
    let prim_types = build_field_id_type_map(iceberg_schema);
    let mut column_sizes: HashMap<i32, u64> = HashMap::new();
    let mut value_counts: HashMap<i32, u64> = HashMap::new();
    let mut null_value_counts: HashMap<i32, u64> = HashMap::new();
    let mut lower_bounds: HashMap<i32, Datum> = HashMap::new();
    let mut upper_bounds: HashMap<i32, Datum> = HashMap::new();
    let mut split_offsets: Vec<i64> = Vec::new();

    for rg in pq_meta.row_groups() {
        if let Some(col0) = rg.columns().first() {
            let off = col0
                .dictionary_page_offset()
                .unwrap_or_else(|| col0.data_page_offset());
            split_offsets.push(off);
        }
        for col in rg.columns() {
            let basic = col.column_descr().self_type().get_basic_info();
            if !basic.has_id() {
                continue;
            }
            let fid = basic.id();
            *column_sizes.entry(fid).or_insert(0) += col.compressed_size().max(0) as u64;
            *value_counts.entry(fid).or_insert(0) += col.num_values().max(0) as u64;

            if let Some(stats) = col.statistics() {
                if let Some(nc) = stats.null_count_opt() {
                    *null_value_counts.entry(fid).or_insert(0) += nc;
                }
                if let Some(ptype) = prim_types.get(&fid) {
                    if let Some(min_d) = parquet_stat_to_datum(ptype, stats, true) {
                        lower_bounds
                            .entry(fid)
                            .and_modify(|cur| {
                                if min_d < *cur {
                                    *cur = min_d.clone();
                                }
                            })
                            .or_insert(min_d);
                    }
                    if let Some(max_d) = parquet_stat_to_datum(ptype, stats, false) {
                        upper_bounds
                            .entry(fid)
                            .and_modify(|cur| {
                                if max_d > *cur {
                                    *cur = max_d.clone();
                                }
                            })
                            .or_insert(max_d);
                    }
                }
            }
        }
    }
    split_offsets.sort_unstable();

    let mut builder = DataFileBuilder::default();
    builder
        .content(DataContentType::Data)
        .file_path(file_path)
        .file_format(DataFileFormat::Parquet)
        .partition(partition)
        .partition_spec_id(partition_spec_id)
        .record_count(record_count)
        .file_size_in_bytes(file_size_bytes)
        .column_sizes(column_sizes)
        .value_counts(value_counts)
        .null_value_counts(null_value_counts)
        .lower_bounds(lower_bounds)
        .upper_bounds(upper_bounds)
        .split_offsets(if split_offsets.is_empty() {
            None
        } else {
            Some(split_offsets)
        });
    if let Some(sid) = sort_order_id {
        builder.sort_order_id(sid);
    }

    builder
        .build()
        .map_err(|e| format!("Failed to build Iceberg DataFile: {e}"))
}

fn maybe_sort_batch(
    batch: RecordBatch,
    meta: &TableMetadata,
) -> Result<(RecordBatch, Option<i32>), String> {
    let sort_order = meta.default_sort_order();
    if sort_order.fields.is_empty() || batch.num_rows() <= 1 {
        return Ok((batch, None));
    }
    let schema = meta.current_schema();
    let arrow_schema = batch.schema();
    let mut sort_cols = Vec::with_capacity(sort_order.fields.len());

    for sf in &sort_order.fields {
        // Only apply identity-transform sort columns; if a complex transform is present, fall back to unsorted.
        if sf.transform != iceberg::spec::Transform::Identity {
            return Ok((batch, None));
        }
        let Some(ice_field) = schema.field_by_id(sf.source_id) else {
            return Ok((batch, None));
        };
        let Ok(col_idx) = arrow_schema.index_of(&ice_field.name) else {
            return Ok((batch, None));
        };
        sort_cols.push(SortColumn {
            values: batch.column(col_idx).clone(),
            options: Some(SortOptions {
                descending: sf.direction == SortDirection::Descending,
                nulls_first: sf.null_order == NullOrder::First,
            }),
        });
    }

    let indices = lexsort_to_indices(&sort_cols, None)
        .map_err(|e| format!("Failed to sort flush batch: {e}"))?;
    let sorted = take_record_batch(&batch, &indices)
        .map_err(|e| format!("Failed to materialize sorted batch: {e}"))?;
    Ok((sorted, Some(sort_order.order_id as i32)))
}

fn write_partition_parquet_files(
    batches: Vec<RecordBatch>,
    target_arrow_schema: SchemaRef,
    meta: &TableMetadata,
    partition_struct: &Struct,
    partition_path: &str,
    flush_memory_bytes: usize,
    sal: &dyn SalFileIo,
    out_data_file_keys: &mut Vec<String>,
) -> Result<(Vec<DataFile>, u64, u64), String> {
    if batches.is_empty() {
        return Ok((Vec::new(), 0, 0));
    }

    let target_file_bytes: u64 = meta
        .properties()
        .get("write.target-file-size-bytes")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(128 * 1024 * 1024)
        .max(1024 * 1024);

    let rg_bytes: usize = meta
        .properties()
        .get("write.parquet.row-group-size-bytes")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(128 * 1024 * 1024);
    let max_rg_rows = (rg_bytes / 128).clamp(4096, 1_048_576);

    let total_mem: usize = batches.iter().map(|b| b.get_array_memory_size()).sum();
    let (ordered_batches, sort_order_id) =
        if !meta.default_sort_order().fields.is_empty() && total_mem <= flush_memory_bytes {
            let combined = concat_batches(&target_arrow_schema, &batches)
                .map_err(|e| format!("Failed to concat partition batches for sorting: {e}"))?;
            let (sorted, sid) = maybe_sort_batch(combined, meta)?;
            (vec![sorted], sid)
        } else {
            (batches, None)
        };

    let table_loc = meta.location().trim_end_matches('/');
    let table_rel = s3_uri_to_rel_key(table_loc)?;
    let part_spec_id = meta.default_partition_spec_id();

    let props = WriterProperties::builder()
        .set_compression(ParquetCompression::SNAPPY)
        .set_max_row_group_size(max_rg_rows)
        .build();

    let mut data_files = Vec::new();
    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;

    let mut idx = 0usize;
    while idx < ordered_batches.len() {
        let fname = format!("{}.parquet", Uuid::new_v4());
        let rel_sub = if partition_path.is_empty() {
            format!("data/{fname}")
        } else {
            format!("data/{partition_path}/{fname}")
        };
        let rel_key = format!("{table_rel}/{rel_sub}");
        let full_uri = format!("{table_loc}/{rel_sub}");

        let handle = sal.open_writer(&rel_key, "application/vnd.apache.parquet")?;
        let adapter = SharedSalWriteAdapter::new(handle);
        let mut writer =
            ArrowWriter::try_new(adapter.clone(), target_arrow_schema.clone(), Some(props.clone()))
                .map_err(|e| format!("Failed to initialize ArrowWriter: {e}"))?;

        let mut file_rows = 0u64;
        while idx < ordered_batches.len() {
            let b = &ordered_batches[idx];
            if b.num_rows() > 0 {
                if let Err(e) = writer.write(b) {
                    drop(writer);
                    adapter.abort();
                    return Err(format!("Parquet write failed: {e}"));
                }
                file_rows += b.num_rows() as u64;
            }
            idx += 1;
            if writer.in_progress_size() as u64 >= target_file_bytes && idx < ordered_batches.len() {
                break;
            }
        }

        let pq_meta = match writer.finish() {
            Ok(m) => m,
            Err(e) => {
                adapter.abort();
                return Err(format!("Failed to finish Parquet footer: {e}"));
            }
        };
        let file_bytes = adapter.complete()?;

        let df = extract_datafile_from_parquet(
            &pq_meta,
            meta.current_schema().as_ref(),
            full_uri,
            partition_struct.clone(),
            part_spec_id,
            file_bytes,
            file_rows,
            sort_order_id,
        )?;
        out_data_file_keys.push(rel_key);
        data_files.push(df);
        total_rows += file_rows;
        total_bytes += file_bytes;
    }

    Ok((data_files, total_rows, total_bytes))
}

async fn write_manifest_and_list_async(
    meta: &TableMetadata,
    data_files: Vec<DataFile>,
    snapshot_id: i64,
    next_seq: i64,
    cycle_id: &str,
    sal: &dyn SalFileIo,
) -> Result<(ManifestFile, String, String, String), String> {
    let mem_io = FileIOBuilder::new("memory")
        .build()
        .map_err(|e| format!("Failed to create memory FileIO: {e}"))?;

    let table_loc = meta.location().trim_end_matches('/');
    let table_rel = s3_uri_to_rel_key(table_loc)?;

    // 1. Write Avro manifest into memory FileIO, then persist to SAL.
    let manifest_fname = format!("{}-m0.avro", Uuid::new_v4());
    let mem_manifest_path = format!("memory:///{manifest_fname}");
    let out_manifest = mem_io
        .new_output(&mem_manifest_path)
        .map_err(|e| format!("Memory OutputFile error: {e}"))?;

    let mut mwriter = ManifestWriterBuilder::new(
        out_manifest,
        Some(snapshot_id),
        None,
        meta.current_schema().clone(),
        (**meta.default_partition_spec()).clone(),
    )
    .build_v2_data();

    for df in data_files {
        mwriter
            .add_file(df, next_seq)
            .map_err(|e| format!("ManifestWriter add_file failed: {e}"))?;
    }

    let mut manifest_file = mwriter
        .write_manifest_file()
        .await
        .map_err(|e| format!("ManifestWriter write_manifest_file failed: {e}"))?;

    let manifest_bytes = mem_io
        .new_input(&mem_manifest_path)
        .map_err(|e| format!("Memory InputFile error: {e}"))?
        .read()
        .await
        .map_err(|e| format!("Failed to read memory manifest bytes: {e}"))?;

    let manifest_rel_key = format!("{table_rel}/metadata/{manifest_fname}");
    let manifest_s3_uri = format!("{table_loc}/metadata/{manifest_fname}");
    sal.write_bytes(&manifest_rel_key, "application/avro", &manifest_bytes)?;

    // Patch manifest_path and sequence numbers for the real S3 location.
    manifest_file.manifest_path = manifest_s3_uri;
    manifest_file.manifest_length = manifest_bytes.len() as i64;
    manifest_file.sequence_number = next_seq;
    manifest_file.min_sequence_number = next_seq;
    manifest_file.added_snapshot_id = snapshot_id;

    // 2. Write Avro manifest list combining parent snapshot's manifests + new manifest.
    let (mlist_rel_key, commit_req_json) =
        write_manifest_list_and_commit_json_async(meta, &manifest_file, snapshot_id, next_seq, cycle_id, sal)
            .await?;

    Ok((manifest_file, manifest_rel_key, mlist_rel_key, commit_req_json))
}

async fn write_manifest_list_and_commit_json_async(
    meta: &TableMetadata,
    new_manifest: &ManifestFile,
    snapshot_id: i64,
    next_seq: i64,
    cycle_id: &str,
    sal: &dyn SalFileIo,
) -> Result<(String, String), String> {
    let mem_io = FileIOBuilder::new("memory")
        .build()
        .map_err(|e| format!("Failed to create memory FileIO: {e}"))?;

    let table_loc = meta.location().trim_end_matches('/');
    let table_rel = s3_uri_to_rel_key(table_loc)?;
    let parent_snap = meta.current_snapshot();
    let parent_snap_id = parent_snap.map(|s| s.snapshot_id());

    let mut all_manifests: Vec<ManifestFile> = Vec::new();
    if let Some(parent) = parent_snap {
        let parent_mlist_key = s3_uri_to_rel_key(parent.manifest_list())?;
        let parent_bytes = sal.read_bytes(&parent_mlist_key)?;
        let parsed = ManifestList::parse_with_version(&parent_bytes, meta.format_version())
            .map_err(|e| format!("Failed to parse parent manifest list: {e}"))?;
        all_manifests.extend(parsed.consume_entries());
    }

    let mut rebased_manifest = new_manifest.clone();
    rebased_manifest.sequence_number = next_seq;
    rebased_manifest.min_sequence_number = next_seq;
    rebased_manifest.added_snapshot_id = snapshot_id;
    all_manifests.push(rebased_manifest.clone());

    let mlist_fname = format!("snap-{snapshot_id}-1-{}.avro", Uuid::new_v4());
    let mem_mlist_path = format!("memory:///{mlist_fname}");
    let out_mlist = mem_io
        .new_output(&mem_mlist_path)
        .map_err(|e| format!("Memory manifest list OutputFile error: {e}"))?;

    let mut ml_writer = match meta.format_version() {
        FormatVersion::V1 => ManifestListWriter::v1(out_mlist, snapshot_id, parent_snap_id),
        FormatVersion::V2 => {
            ManifestListWriter::v2(out_mlist, snapshot_id, parent_snap_id, next_seq)
        }
        FormatVersion::V3 => {
            ManifestListWriter::v3(out_mlist, snapshot_id, parent_snap_id, next_seq, None)
        }
    };
    ml_writer
        .add_manifests(all_manifests.into_iter())
        .map_err(|e| format!("ManifestListWriter add_manifests failed: {e}"))?;
    ml_writer
        .close()
        .await
        .map_err(|e| format!("ManifestListWriter close failed: {e}"))?;

    let mlist_bytes = mem_io
        .new_input(&mem_mlist_path)
        .map_err(|e| format!("Memory manifest list InputFile error: {e}"))?
        .read()
        .await
        .map_err(|e| format!("Failed to read memory manifest list bytes: {e}"))?;

    let mlist_rel_key = format!("{table_rel}/metadata/{mlist_fname}");
    let mlist_s3_uri = format!("{table_loc}/metadata/{mlist_fname}");
    sal.write_bytes(&mlist_rel_key, "application/avro", &mlist_bytes)?;

    let added_files = rebased_manifest.added_files_count.unwrap_or(0) as u64;
    let added_rows = rebased_manifest.added_rows_count.unwrap_or(0) as u64;
    let prev_total_files = parent_snap
        .and_then(|s| s.summary().additional_properties.get("total-data-files"))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let prev_total_rows = parent_snap
        .and_then(|s| s.summary().additional_properties.get("total-records"))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);

    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut snapshot_obj = serde_json::json!({
        "snapshot-id": snapshot_id,
        "sequence-number": next_seq,
        "timestamp-ms": now_ms,
        "manifest-list": mlist_s3_uri,
        "summary": {
            "operation": "append",
            "added-data-files": added_files.to_string(),
            "added-records": added_rows.to_string(),
            "total-data-files": (prev_total_files + added_files).to_string(),
            "total-records": (prev_total_rows + added_rows).to_string(),
            "ceph.stream-flush": cycle_id
        },
        "schema-id": meta.current_schema_id()
    });
    if let Some(pid) = parent_snap_id {
        snapshot_obj["parent-snapshot-id"] = serde_json::json!(pid);
    }

    let commit_req = serde_json::json!({
        "requirements": [
            {
                "type": "assert-ref-snapshot-id",
                "ref": "main",
                "snapshot-id": parent_snap_id
            }
        ],
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": snapshot_obj
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "type": "branch",
                "snapshot-id": snapshot_id
            }
        ]
    });

    Ok((mlist_rel_key, commit_req.to_string()))
}

/// Build Parquet data files, Avro manifest, Avro manifest list, and Iceberg commit
/// request JSON for one streaming flush cycle.
pub fn build_flush_cycle(
    table_metadata_json: &str,
    inputs: &[StreamFlushInput],
    cycle_id: &str,
    flush_memory_bytes: usize,
    sal: &dyn SalFileIo,
) -> Result<FlushBuildResult, String> {
    let meta: TableMetadata = serde_json::from_str(table_metadata_json)
        .map_err(|e| format!("Invalid TableMetadata JSON: {e}"))?;
    let target_arrow_schema: SchemaRef = Arc::new(
        schema_to_arrow_schema(meta.current_schema().as_ref())
            .map_err(|e| format!("Failed to convert Iceberg schema to Arrow: {e}"))?,
    );

    // 1. Decode all stream segment blobs, slice strictly to [start_row, end_row), and project.
    let mut projected_batches: Vec<RecordBatch> = Vec::new();
    for inp in inputs {
        if inp.end_row <= inp.start_row {
            continue;
        }
        let stream_schema = decode_ipc_schema(&inp.arrow_schema_ipc)?;
        for blob in &inp.segment_blobs {
            if blob.is_empty() {
                continue;
            }
            let frames = decode_frames(blob, stream_schema.clone())?;
            for (_first_row, sliced) in slice_frames_to_range(&frames, inp.start_row, inp.end_row) {
                if sliced.num_rows() == 0 {
                    continue;
                }
                let proj = project_batch_to_schema(&sliced, target_arrow_schema.clone())?;
                projected_batches.push(proj);
            }
        }
    }

    if projected_batches.is_empty() {
        return Err("No committed rows in requested flush ranges".to_string());
    }

    // 2. Fan out by default partition spec.
    let part_spec = meta.default_partition_spec();
    let mut grouped: BTreeMap<String, (Struct, Vec<RecordBatch>)> = BTreeMap::new();
    if part_spec.is_unpartitioned() {
        grouped.insert(String::new(), (Struct::empty(), projected_batches));
    } else {
        let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(
            meta.current_schema().clone(),
            part_spec.clone(),
        )
        .map_err(|e| format!("Failed to create partition splitter: {e}"))?;
        for b in projected_batches {
            let parts: Vec<(PartitionKey, RecordBatch)> = splitter
                .split(&b)
                .map_err(|e| format!("Partition split failed: {e}"))?;
            for (pk, pbatch) in parts {
                if pbatch.num_rows() == 0 {
                    continue;
                }
                let path = pk.to_path();
                let entry = grouped
                    .entry(path)
                    .or_insert_with(|| (pk.data().clone(), Vec::new()));
                entry.1.push(pbatch);
            }
        }
    }

    // 3. Write Parquet files per partition via streaming SAL writer.
    let mut data_files = Vec::new();
    let mut data_file_keys = Vec::new();
    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;

    for (part_path, (part_struct, pbatches)) in grouped {
        let (dfs, rows, bytes) = write_partition_parquet_files(
            pbatches,
            target_arrow_schema.clone(),
            &meta,
            &part_struct,
            &part_path,
            flush_memory_bytes,
            sal,
            &mut data_file_keys,
        )?;
        data_files.extend(dfs);
        total_rows += rows;
        total_bytes += bytes;
    }

    let snapshot_id = allocate_snapshot_id(&meta);
    let next_seq = meta.last_sequence_number() + 1;

    // 4. Write Avro manifest & manifest list via iceberg-rust on memory FileIO -> SAL.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("Failed to build tokio runtime for manifest write: {e}"))?;
    let (manifest_file, manifest_key, manifest_list_key, commit_req_json) =
        rt.block_on(write_manifest_and_list_async(
            &meta,
            data_files,
            snapshot_id,
            next_seq,
            cycle_id,
            sal,
        ))?;

    // Encode ManifestFile losslessly as a 1-entry Avro ManifestList (base64) for rebase reuse.
    let manifest_file_json = rt.block_on(encode_single_manifest_b64(&manifest_file, meta.format_version()))?;

    Ok(FlushBuildResult {
        snapshot_id,
        rows_flushed: total_rows,
        bytes_written: total_bytes,
        data_file_keys,
        manifest_key,
        manifest_list_key,
        manifest_file_json,
        commit_req_json,
    })
}

async fn encode_single_manifest_b64(
    mf: &ManifestFile,
    version: FormatVersion,
) -> Result<String, String> {
    let mem_io = FileIOBuilder::new("memory")
        .build()
        .map_err(|e| format!("Memory FileIO error: {e}"))?;
    let p = format!("memory:///mf-{}.avro", Uuid::new_v4());
    let out = mem_io
        .new_output(&p)
        .map_err(|e| format!("Memory OutputFile error: {e}"))?;
    let mut w = match version {
        FormatVersion::V1 => ManifestListWriter::v1(out, mf.added_snapshot_id, None),
        FormatVersion::V2 => {
            ManifestListWriter::v2(out, mf.added_snapshot_id, None, mf.sequence_number)
        }
        FormatVersion::V3 => {
            ManifestListWriter::v3(out, mf.added_snapshot_id, None, mf.sequence_number, None)
        }
    };
    w.add_manifests(std::iter::once(mf.clone()))
        .map_err(|e| format!("Encode manifest entry failed: {e}"))?;
    w.close()
        .await
        .map_err(|e| format!("Close manifest entry failed: {e}"))?;
    let bytes = mem_io
        .new_input(&p)
        .map_err(|e| format!("Memory InputFile error: {e}"))?
        .read()
        .await
        .map_err(|e| format!("Read manifest entry bytes failed: {e}"))?;
    Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
}

fn decode_single_manifest_b64(b64: &str, version: FormatVersion) -> Result<ManifestFile, String> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|e| format!("Invalid base64 manifest blob: {e}"))?;
    let ml = ManifestList::parse_with_version(&bytes, version)
        .map_err(|e| format!("Failed to parse saved manifest entry: {e}"))?;
    ml.consume_entries()
        .into_iter()
        .next()
        .ok_or_else(|| "Saved manifest entry blob was empty".to_string())
}

/// Rebase a conflicted flush commit onto freshly reloaded TableMetadata:
/// reuses the already-written Parquet data files and manifest verbatim,
/// writing ONLY a new manifest list pointing at the updated `main` snapshot.
pub fn rebase_flush_manifest_list(
    new_table_metadata_json: &str,
    manifest_file_json: &str,
    cycle_id: &str,
    sal: &dyn SalFileIo,
) -> Result<FlushRebaseResult, String> {
    let meta: TableMetadata = serde_json::from_str(new_table_metadata_json)
        .map_err(|e| format!("Invalid TableMetadata JSON on rebase: {e}"))?;
    let manifest_file = decode_single_manifest_b64(manifest_file_json, meta.format_version())?;

    let snapshot_id = allocate_snapshot_id(&meta);
    let next_seq = meta.last_sequence_number() + 1;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("Failed to build tokio runtime for rebase: {e}"))?;
    let (manifest_list_key, commit_req_json) =
        rt.block_on(write_manifest_list_and_commit_json_async(
            &meta,
            &manifest_file,
            snapshot_id,
            next_seq,
            cycle_id,
            sal,
        ))?;

    Ok(FlushRebaseResult {
        snapshot_id,
        manifest_list_key,
        commit_req_json,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::{commit_table_updates, create_table_metadata};
    use crate::segment::{encode_frame, iceberg_metadata_to_arrow_schema, FrameCompression};
    use arrow_array::{Date32Array, Float64Array, Int64Array, StringArray};
    use iceberg::spec::Manifest;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::sync::Mutex;

    struct ArcMemSal {
        objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    }

    impl ArcMemSal {
        fn new() -> Self {
            Self {
                objects: Arc::new(Mutex::new(HashMap::new())),
            }
        }
        fn get(&self, k: &str) -> Vec<u8> {
            self.objects.lock().unwrap().get(k).cloned().unwrap()
        }
    }

    struct ArcMemHandle {
        objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
        key: String,
        buf: Vec<u8>,
    }

    impl SalStreamHandle for ArcMemHandle {
        fn write_chunk(&mut self, data: &[u8]) -> Result<(), String> {
            self.buf.extend_from_slice(data);
            Ok(())
        }
        fn complete(self: Box<Self>) -> Result<(), String> {
            self.objects.lock().unwrap().insert(self.key, self.buf);
            Ok(())
        }
        fn abort(self: Box<Self>) {}
    }

    impl SalFileIo for ArcMemSal {
        fn open_writer(
            &self,
            rel_key: &str,
            _content_type: &str,
        ) -> Result<Box<dyn SalStreamHandle>, String> {
            Ok(Box::new(ArcMemHandle {
                objects: self.objects.clone(),
                key: rel_key.to_string(),
                buf: Vec::new(),
            }))
        }
        fn write_bytes(&self, rel_key: &str, _ct: &str, bytes: &[u8]) -> Result<(), String> {
            self.objects
                .lock()
                .unwrap()
                .insert(rel_key.to_string(), bytes.to_vec());
            Ok(())
        }
        fn read_bytes(&self, rel_key: &str) -> Result<Vec<u8>, String> {
            self.objects
                .lock()
                .unwrap()
                .get(rel_key)
                .cloned()
                .ok_or_else(|| format!("missing key {rel_key}"))
        }
    }

    #[test]
    fn test_partitioned_flush_parquet_manifest_and_rebase() {
        let uuid = Uuid::new_v4().to_string();
        let loc = format!("s3://s3t-bucket/{uuid}");
        let create_req = r#"{
            "name": "orders",
            "schema": {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "order_id", "required": true, "type": "long"},
                    {"id": 2, "name": "order_date", "required": true, "type": "date"},
                    {"id": 3, "name": "region", "required": true, "type": "string"},
                    {"id": 4, "name": "amount", "required": false, "type": "double"}
                ]
            },
            "partition-spec": {
                "spec-id": 0,
                "fields": [
                    {"source-id": 3, "field-id": 1000, "name": "region", "transform": "identity"}
                ]
            }
        }"#;
        let created = create_table_metadata(create_req, &loc, &uuid, 2).unwrap();
        let (schema_id, arrow_schema, ipc_schema) =
            iceberg_metadata_to_arrow_schema(&created.metadata_json).unwrap();

        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(Date32Array::from(vec![20000, 20000, 20001, 20001])),
                Arc::new(StringArray::from(vec!["us", "eu", "us", "eu"])),
                Arc::new(Float64Array::from(vec![Some(10.5), Some(20.0), None, Some(5.25)])),
            ],
        )
        .unwrap();

        let seg_blob = encode_frame(&batch, 0, schema_id, FrameCompression::Lz4Frame).unwrap();
        let sal = ArcMemSal::new();

        let res = build_flush_cycle(
            &created.metadata_json,
            &[StreamFlushInput {
                arrow_schema_ipc: ipc_schema,
                start_row: 0,
                end_row: 4,
                segment_blobs: vec![seg_blob],
            }],
            "cycle-1",
            64 * 1024 * 1024,
            &sal,
        )
        .unwrap();

        assert_eq!(res.rows_flushed, 4);
        assert_eq!(res.data_file_keys.len(), 2); // us and eu partitions!
        assert!(res.data_file_keys.iter().any(|k| k.contains("region=us")));
        assert!(res.data_file_keys.iter().any(|k| k.contains("region=eu")));

        // Verify Parquet files decode cleanly and contain all 4 rows total.
        let mut total_pq_rows = 0usize;
        for dk in &res.data_file_keys {
            let pq_bytes = bytes::Bytes::from(sal.get(dk));
            let reader = ParquetRecordBatchReaderBuilder::try_new(pq_bytes)
                .unwrap()
                .build()
                .unwrap();
            for rb in reader {
                total_pq_rows += rb.unwrap().num_rows();
            }
        }
        assert_eq!(total_pq_rows, 4);

        // Verify Avro manifest & manifest list parse cleanly with iceberg-rust.
        let manifest_bytes = sal.get(&res.manifest_key);
        let parsed_manifest = Manifest::parse_avro(&manifest_bytes).unwrap();
        assert_eq!(parsed_manifest.entries().len(), 2);

        let mlist_bytes = sal.get(&res.manifest_list_key);
        let parsed_mlist =
            ManifestList::parse_with_version(&mlist_bytes, FormatVersion::V2).unwrap();
        assert_eq!(parsed_mlist.entries().len(), 1);

        // Apply commit_req_json through existing Iceberg metadata engine!
        let committed = commit_table_updates(
            Some(&created.metadata_json),
            Some(&format!("{loc}/metadata/{}", created.next_metadata_filename)),
            &res.commit_req_json,
            &loc,
            None,
        )
        .unwrap();

        // Now test rebase onto the committed metadata (reusing the same manifest!)
        let rebased = rebase_flush_manifest_list(
            &committed.metadata_json,
            &res.manifest_file_json,
            "cycle-1-rebased",
            &sal,
        )
        .unwrap();
        let rebased_mlist = ManifestList::parse_with_version(
            &sal.get(&rebased.manifest_list_key),
            FormatVersion::V2,
        )
        .unwrap();
        assert_eq!(rebased_mlist.entries().len(), 2);

        let committed2 = commit_table_updates(
            Some(&committed.metadata_json),
            Some(&format!("{loc}/metadata/{}", committed.next_metadata_filename)),
            &rebased.commit_req_json,
            &loc,
            None,
        )
        .unwrap();
        assert!(committed2.next_metadata_filename.starts_with("00002-"));
    }
}
