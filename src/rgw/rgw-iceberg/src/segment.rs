use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch};
use arrow_ipc::reader::{read_record_batch, StreamReader};
use arrow_ipc::writer::{
    CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions, StreamWriter,
};
use arrow_ipc::{root_as_message, CompressionType, MessageHeader};
use arrow_schema::{Field, Schema, SchemaRef};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::TableMetadata;

pub const FRAME_MAGIC: [u8; 4] = *b"CSEG";
pub const FRAME_VERSION: u8 = 1;
pub const FRAME_HEADER_LEN: usize = 32;
pub const PARQUET_FIELD_ID_KEY: &str = "PARQUET:field_id";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameCompression {
    None = 0,
    Lz4Frame = 1,
    Zstd = 2,
}

impl FrameCompression {
    pub fn from_str(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" | "" => Self::None,
            "zstd" => Self::Zstd,
            _ => Self::Lz4Frame,
        }
    }

    pub fn from_flags(flags: u8) -> Result<Self, String> {
        match flags & 0x03 {
            0 => Ok(Self::None),
            1 => Ok(Self::Lz4Frame),
            2 => Ok(Self::Zstd),
            other => Err(format!("Unsupported segment frame compression flags: {other}")),
        }
    }

    fn to_arrow(self) -> Option<CompressionType> {
        match self {
            Self::None => None,
            Self::Lz4Frame => Some(CompressionType::LZ4_FRAME),
            Self::Zstd => Some(CompressionType::ZSTD),
        }
    }
}

/// Pure-Rust Castagnoli CRC-32C (polynomial 0x82F63B78).
pub fn crc32c(data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for i in 0..256u32 {
            let mut crc = i;
            for _ in 0..8 {
                if (crc & 1) != 0 {
                    crc = (crc >> 1) ^ 0x82F6_3B78;
                } else {
                    crc >>= 1;
                }
            }
            t[i as usize] = crc;
        }
        t
    });
    let mut crc = !0u32;
    for &b in data {
        crc = table[((crc ^ (b as u32)) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameHeader {
    pub version: u8,
    pub flags: u8,
    pub first_row: u64,
    pub row_count: u32,
    pub schema_id: i32,
    pub payload_len: u32,
    pub crc32c: u32,
}

impl FrameHeader {
    pub fn encode(&self) -> [u8; FRAME_HEADER_LEN] {
        let mut buf = [0u8; FRAME_HEADER_LEN];
        buf[0..4].copy_from_slice(&FRAME_MAGIC);
        buf[4] = self.version;
        buf[5] = self.flags;
        buf[6..8].copy_from_slice(&0u16.to_le_bytes());
        buf[8..16].copy_from_slice(&self.first_row.to_le_bytes());
        buf[16..20].copy_from_slice(&self.row_count.to_le_bytes());
        buf[20..24].copy_from_slice(&self.schema_id.to_le_bytes());
        buf[24..28].copy_from_slice(&self.payload_len.to_le_bytes());
        buf[28..32].copy_from_slice(&self.crc32c.to_le_bytes());
        buf
    }

    pub fn decode(buf: &[u8]) -> Result<Self, String> {
        if buf.len() < FRAME_HEADER_LEN {
            return Err(format!(
                "Truncated frame header: {} < {}",
                buf.len(),
                FRAME_HEADER_LEN
            ));
        }
        if buf[0..4] != FRAME_MAGIC {
            return Err("Invalid segment frame magic (expected CSEG)".to_string());
        }
        let version = buf[4];
        if version != FRAME_VERSION {
            return Err(format!("Unsupported segment frame version: {version}"));
        }
        let flags = buf[5];
        let first_row = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        let row_count = u32::from_le_bytes(buf[16..20].try_into().unwrap());
        let schema_id = i32::from_le_bytes(buf[20..24].try_into().unwrap());
        let payload_len = u32::from_le_bytes(buf[24..28].try_into().unwrap());
        let crc = u32::from_le_bytes(buf[28..32].try_into().unwrap());
        Ok(Self {
            version,
            flags,
            first_row,
            row_count,
            schema_id,
            payload_len,
            crc32c: crc,
        })
    }
}

#[derive(Debug, Clone)]
pub struct DecodedFrame {
    pub first_row: u64,
    pub row_count: u32,
    pub schema_id: i32,
    pub batch: RecordBatch,
}

/// Encode an Arrow Schema into standard Arrow IPC stream schema bytes (no batches).
pub fn encode_ipc_schema(schema: &Schema) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut buf, schema)
        .map_err(|e| format!("Failed to encode IPC schema: {e}"))?;
    writer
        .finish()
        .map_err(|e| format!("Failed to finalize IPC schema: {e}"))?;
    Ok(buf)
}

/// Decode an Arrow Schema from Arrow IPC stream bytes.
pub fn decode_ipc_schema(bytes: &[u8]) -> Result<SchemaRef, String> {
    let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .map_err(|e| format!("Failed to decode IPC schema: {e}"))?;
    Ok(reader.schema())
}

/// Convert Iceberg TableMetadata JSON into (current_schema_id, Arrow SchemaRef, IPC schema bytes).
pub fn iceberg_metadata_to_arrow_schema(
    metadata_json: &str,
) -> Result<(i32, SchemaRef, Vec<u8>), String> {
    let meta: TableMetadata = serde_json::from_str(metadata_json)
        .map_err(|e| format!("Invalid Iceberg TableMetadata JSON: {e}"))?;
    let cur = meta.current_schema();
    let schema_id = cur.schema_id();
    let arrow_schema = schema_to_arrow_schema(cur.as_ref())
        .map_err(|e| format!("Failed to convert Iceberg schema to Arrow: {e}"))?;
    let ipc_bytes = encode_ipc_schema(&arrow_schema)?;
    Ok((schema_id, Arc::new(arrow_schema), ipc_bytes))
}

fn field_id(f: &Field) -> Option<i32> {
    f.metadata()
        .get(PARQUET_FIELD_ID_KEY)
        .and_then(|s| s.parse::<i32>().ok())
}

/// Validate an incoming batch schema against the stream's bound Arrow schema:
/// same field IDs (from PARQUET:field_id) or, without IDs, same names, with
/// identical data types. Nullability may only widen (non-null input -> nullable stream ok;
/// nullable input -> non-null stream rejected).
pub fn validate_batch_schema(stream_schema: &Schema, batch_schema: &Schema) -> Result<(), String> {
    if stream_schema.fields().len() != batch_schema.fields().len() {
        return Err(format!(
            "Schema field count mismatch: stream has {}, batch has {}",
            stream_schema.fields().len(),
            batch_schema.fields().len()
        ));
    }
    for (idx, (sf, bf)) in stream_schema
        .fields()
        .iter()
        .zip(batch_schema.fields().iter())
        .enumerate()
    {
        match (field_id(sf), field_id(bf)) {
            (Some(sid), Some(bid)) => {
                if sid != bid {
                    return Err(format!(
                        "Field {idx} PARQUET:field_id mismatch: stream has {sid} ('{}'), batch has {bid} ('{}')",
                        sf.name(),
                        bf.name()
                    ));
                }
            }
            _ => {
                if sf.name() != bf.name() {
                    return Err(format!(
                        "Field {idx} name mismatch: stream has '{}', batch has '{}'",
                        sf.name(),
                        bf.name()
                    ));
                }
            }
        }
        if sf.data_type() != bf.data_type() {
            return Err(format!(
                "Field '{}' type mismatch: stream has {:?}, batch has {:?}",
                sf.name(),
                sf.data_type(),
                bf.data_type()
            ));
        }
        if !sf.is_nullable() && bf.is_nullable() {
            return Err(format!(
                "Field '{}' nullability narrowing not allowed: stream is non-nullable, batch is nullable",
                sf.name()
            ));
        }
    }
    Ok(())
}

/// Encode a single Arrow RecordBatch into a framed segment payload:
/// [32-byte CSEG header][IPC encapsulated RecordBatch message (no schema message)].
pub fn encode_frame(
    batch: &RecordBatch,
    first_row: u64,
    schema_id: i32,
    compression: FrameCompression,
) -> Result<Vec<u8>, String> {
    let row_count = u32::try_from(batch.num_rows())
        .map_err(|_| format!("Batch row count {} overflows u32", batch.num_rows()))?;

    let mut write_opts = IpcWriteOptions::default();
    if let Some(comp) = compression.to_arrow() {
        write_opts = write_opts
            .try_with_compression(Some(comp))
            .map_err(|e| format!("Failed to configure IPC compression: {e}"))?;
    }

    let gen = IpcDataGenerator::default();
    let mut dict_tracker = DictionaryTracker::new(false);
    let mut comp_ctx = CompressionContext::default();
    let (_dicts, encoded) = gen
        .encode(batch, &mut dict_tracker, &write_opts, &mut comp_ctx)
        .map_err(|e| format!("Failed to encode Arrow IPC record batch: {e}"))?;

    // Encapsulate just the single RecordBatch IPC message:
    // [0xFFFFFFFF][metadata_len: u32 LE][flatbuf metadata (8-byte padded)][arrow_data]
    let mut payload = Vec::with_capacity(16 + encoded.ipc_message.len() + encoded.arrow_data.len());
    payload.extend_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
    let meta_len = encoded.ipc_message.len();
    let pad = (8 - (meta_len % 8)) % 8;
    let padded_meta_len = (meta_len + pad) as u32;
    payload.extend_from_slice(&padded_meta_len.to_le_bytes());
    payload.extend_from_slice(&encoded.ipc_message);
    payload.resize(payload.len() + pad, 0);
    payload.extend_from_slice(&encoded.arrow_data);

    let payload_len = u32::try_from(payload.len())
        .map_err(|_| format!("Encoded frame payload {} exceeds u32", payload.len()))?;
    let checksum = crc32c(&payload);

    let hdr = FrameHeader {
        version: FRAME_VERSION,
        flags: compression as u8,
        first_row,
        row_count,
        schema_id,
        payload_len,
        crc32c: checksum,
    };

    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(&hdr.encode());
    out.extend_from_slice(&payload);
    Ok(out)
}

/// Decode a single encapsulated IPC RecordBatch message payload using `schema`.
fn decode_ipc_batch_payload(payload: &[u8], schema: SchemaRef) -> Result<RecordBatch, String> {
    if payload.len() < 8 {
        return Err("Truncated IPC batch message payload".to_string());
    }
    let continuation = u32::from_le_bytes(payload[0..4].try_into().unwrap());
    let (meta_start, meta_len) = if continuation == 0xFFFF_FFFF {
        let len = u32::from_le_bytes(payload[4..8].try_into().unwrap()) as usize;
        (8usize, len)
    } else {
        (4usize, continuation as usize)
    };
    let body_start = meta_start
        .checked_add(meta_len)
        .ok_or_else(|| "IPC metadata length overflow".to_string())?;
    if body_start > payload.len() {
        return Err(format!(
            "Truncated IPC metadata: need {body_start}, have {}",
            payload.len()
        ));
    }
    let meta_bytes = &payload[meta_start..body_start];
    let body_bytes = &payload[body_start..];

    let msg = root_as_message(meta_bytes)
        .map_err(|e| format!("Invalid Arrow IPC flatbuffer message: {e}"))?;
    if msg.header_type() != MessageHeader::RecordBatch {
        return Err(format!(
            "Expected IPC RecordBatch message, got {:?}",
            msg.header_type()
        ));
    }
    let ipc_batch = msg
        .header_as_record_batch()
        .ok_or_else(|| "Missing RecordBatch header in IPC message".to_string())?;

    let buf = arrow_buffer::Buffer::from_slice_ref(body_bytes);
    let dicts = HashMap::new();
    read_record_batch(&buf, ipc_batch, schema, &dicts, None, &msg.version())
        .map_err(|e| format!("Failed to decode Arrow IPC RecordBatch: {e}"))
}

/// Decode all frames from a contiguous segment byte buffer.
/// Verifies magic, version, flags, bounds, and CRC-32C on every frame.
pub fn decode_frames(segment_bytes: &[u8], schema: SchemaRef) -> Result<Vec<DecodedFrame>, String> {
    let mut frames = Vec::new();
    let mut pos = 0usize;
    while pos < segment_bytes.len() {
        if segment_bytes.len() - pos < FRAME_HEADER_LEN {
            return Err(format!(
                "Trailing {} truncated bytes at end of segment (offset {pos})",
                segment_bytes.len() - pos
            ));
        }
        let hdr = FrameHeader::decode(&segment_bytes[pos..pos + FRAME_HEADER_LEN])?;
        let _comp = FrameCompression::from_flags(hdr.flags)?;
        let payload_start = pos + FRAME_HEADER_LEN;
        let payload_end = payload_start
            .checked_add(hdr.payload_len as usize)
            .ok_or_else(|| "Frame payload length overflow".to_string())?;
        if payload_end > segment_bytes.len() {
            return Err(format!(
                "Truncated frame payload at offset {pos}: need {}, have {}",
                hdr.payload_len,
                segment_bytes.len() - payload_start
            ));
        }
        let payload = &segment_bytes[payload_start..payload_end];
        let actual_crc = crc32c(payload);
        if actual_crc != hdr.crc32c {
            return Err(format!(
                "Segment frame CRC-32C mismatch at first_row={}: expected {:#010x}, got {:#010x}",
                hdr.first_row, hdr.crc32c, actual_crc
            ));
        }
        let batch = decode_ipc_batch_payload(payload, schema.clone())?;
        if batch.num_rows() != hdr.row_count as usize {
            return Err(format!(
                "Frame row_count mismatch: header has {}, decoded batch has {}",
                hdr.row_count,
                batch.num_rows()
            ));
        }
        frames.push(DecodedFrame {
            first_row: hdr.first_row,
            row_count: hdr.row_count,
            schema_id: hdr.schema_id,
            batch,
        });
        pos = payload_end;
    }
    Ok(frames)
}

/// Slice decoded frames strictly to the half-open stream row range `[start_row, end_row)`.
pub fn slice_frames_to_range(
    frames: &[DecodedFrame],
    start_row: u64,
    end_row: u64,
) -> Vec<(u64, RecordBatch)> {
    let mut out = Vec::new();
    if end_row <= start_row {
        return out;
    }
    for f in frames {
        let f_start = f.first_row;
        let f_end = f.first_row.saturating_add(f.row_count as u64);
        let lo = f_start.max(start_row);
        let hi = f_end.min(end_row);
        if lo < hi {
            let offset = (lo - f_start) as usize;
            let len = (hi - lo) as usize;
            out.push((lo, f.batch.slice(offset, len)));
        }
    }
    out
}

/// Project a stream's RecordBatch onto a target Arrow schema by PARQUET:field_id
/// (falling back to field name when field IDs are absent). Newly added optional
/// columns in `target_schema` are populated with null arrays.
pub fn project_batch_to_schema(
    batch: &RecordBatch,
    target_schema: SchemaRef,
) -> Result<RecordBatch, String> {
    let src_schema = batch.schema();
    let mut by_id: HashMap<i32, usize> = HashMap::new();
    let mut by_name: HashMap<&str, usize> = HashMap::new();
    for (idx, f) in src_schema.fields().iter().enumerate() {
        if let Some(id) = field_id(f) {
            by_id.insert(id, idx);
        }
        by_name.insert(f.name().as_str(), idx);
    }

    let num_rows = batch.num_rows();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for tf in target_schema.fields() {
        let src_idx = field_id(tf)
            .and_then(|id| by_id.get(&id).copied())
            .or_else(|| by_name.get(tf.name().as_str()).copied());
        match src_idx {
            Some(i) => {
                let col = batch.column(i);
                if col.data_type() == tf.data_type() {
                    cols.push(col.clone());
                } else {
                    let casted = arrow_cast::cast(col, tf.data_type()).map_err(|e| {
                        format!(
                            "Failed to cast column '{}' from {:?} to {:?}: {e}",
                            tf.name(),
                            col.data_type(),
                            tf.data_type()
                        )
                    })?;
                    cols.push(casted);
                }
            }
            None => {
                if !tf.is_nullable() {
                    return Err(format!(
                        "Required target column '{}' missing from stream batch",
                        tf.name()
                    ));
                }
                cols.push(new_null_array(tf.data_type(), num_rows));
            }
        }
    }

    RecordBatch::try_new(target_schema, cols)
        .map_err(|e| format!("Failed to construct projected RecordBatch: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Float64Array, Int64Array, StringArray};
    use arrow_schema::DataType;

    fn test_schema() -> SchemaRef {
        let f1 = Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_KEY.to_string(),
            "1".to_string(),
        )]));
        let f2 = Field::new("name", DataType::Utf8, true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_KEY.to_string(),
            "2".to_string(),
        )]));
        Arc::new(Schema::new(vec![f1, f2]))
    }

    fn test_batch(schema: SchemaRef, start: i64, n: usize) -> RecordBatch {
        let ids: Vec<i64> = (start..start + n as i64).collect();
        let names: Vec<Option<String>> = ids
            .iter()
            .map(|i| if i % 2 == 0 { Some(format!("row-{i}")) } else { None })
            .collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_frame_roundtrip_all_compressions_and_crc() {
        let schema = test_schema();
        let b1 = test_batch(schema.clone(), 0, 10);
        let b2 = test_batch(schema.clone(), 10, 5);

        for comp in [
            FrameCompression::None,
            FrameCompression::Lz4Frame,
            FrameCompression::Zstd,
        ] {
            let mut seg = encode_frame(&b1, 0, 0, comp).unwrap();
            let f2 = encode_frame(&b2, 10, 0, comp).unwrap();
            seg.extend_from_slice(&f2);

            let decoded = decode_frames(&seg, schema.clone()).unwrap();
            assert_eq!(decoded.len(), 2);
            assert_eq!(decoded[0].first_row, 0);
            assert_eq!(decoded[0].row_count, 10);
            assert_eq!(decoded[0].batch, b1);
            assert_eq!(decoded[1].first_row, 10);
            assert_eq!(decoded[1].row_count, 5);
            assert_eq!(decoded[1].batch, b2);

            // Slice across frame boundary [7, 13) -> 3 rows from b1 + 3 rows from b2
            let sliced = slice_frames_to_range(&decoded, 7, 13);
            assert_eq!(sliced.len(), 2);
            assert_eq!(sliced[0].0, 7);
            assert_eq!(sliced[0].1.num_rows(), 3);
            assert_eq!(sliced[1].0, 10);
            assert_eq!(sliced[1].1.num_rows(), 3);

            // Corrupt 1 payload byte -> CRC-32C failure
            let mut bad = seg.clone();
            let last = bad.len() - 1;
            bad[last] ^= 0xFF;
            let err = decode_frames(&bad, schema.clone()).unwrap_err();
            assert!(err.contains("CRC-32C mismatch"), "unexpected err: {err}");
        }
    }

    #[test]
    fn test_ipc_schema_roundtrip_and_validation() {
        let schema = test_schema();
        let bytes = encode_ipc_schema(&schema).unwrap();
        let decoded = decode_ipc_schema(&bytes).unwrap();
        assert_eq!(schema, decoded);

        // Same schema passes
        validate_batch_schema(&schema, &decoded).unwrap();

        // Non-nullable input into nullable stream field (widening) -> allowed
        let widened = Schema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_KEY.to_string(),
                "1".to_string(),
            )])),
            Field::new("name", DataType::Utf8, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_KEY.to_string(),
                "2".to_string(),
            )])),
        ]);
        validate_batch_schema(&schema, &widened).unwrap();

        // Nullable input into non-nullable stream field (narrowing) -> rejected
        let narrowed = Schema::new(vec![
            Field::new("id", DataType::Int64, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_KEY.to_string(),
                "1".to_string(),
            )])),
            Field::new("name", DataType::Utf8, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_KEY.to_string(),
                "2".to_string(),
            )])),
        ]);
        assert!(validate_batch_schema(&schema, &narrowed).is_err());
    }

    #[test]
    fn test_project_batch_with_added_optional_column() {
        let old_schema = test_schema();
        let batch = test_batch(old_schema, 100, 4);

        let new_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_KEY.to_string(),
                "1".to_string(),
            )])),
            Field::new("name", DataType::Utf8, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_KEY.to_string(),
                "2".to_string(),
            )])),
            Field::new("score", DataType::Float64, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_KEY.to_string(),
                "3".to_string(),
            )])),
        ]));

        let proj = project_batch_to_schema(&batch, new_schema.clone()).unwrap();
        assert_eq!(proj.num_columns(), 3);
        assert_eq!(proj.num_rows(), 4);
        let score_col = proj
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(score_col.null_count(), 4);
    }
}
