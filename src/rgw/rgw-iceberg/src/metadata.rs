use std::collections::{HashMap, HashSet};

use iceberg::spec::{
    FormatVersion, NestedField, PrimitiveType, Schema, SortOrder, TableMetadata,
    TableMetadataBuilder, Type, UnboundPartitionSpec,
};
use iceberg::{ErrorKind, TableCreation, TableRequirement, TableUpdate};
use serde::Deserialize;
use uuid::Uuid;

#[derive(Debug)]
pub struct MetaError {
    pub code: i32,
    pub error_type: String,
    pub message: String,
}

impl MetaError {
    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self {
            code: 400,
            error_type: "BadRequestException".to_string(),
            message: msg.into(),
        }
    }

    pub fn conflict(error_type: &str, msg: impl Into<String>) -> Self {
        Self {
            code: 409,
            error_type: error_type.to_string(),
            message: msg.into(),
        }
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        Self {
            code: 500,
            error_type: "InternalServerError".to_string(),
            message: msg.into(),
        }
    }
}

#[derive(Debug)]
pub struct MetadataOutput {
    pub metadata_json: String,
    pub table_uuid: String,
    pub next_metadata_filename: String,
    pub format_version: i32,
    pub is_create: bool,
}

#[derive(Debug)]
pub struct SummaryOutput {
    pub table_uuid: String,
    pub location: String,
    pub format_version: i32,
    pub current_snapshot_id: Option<i64>,
}

/// Iceberg REST `CreateTableRequest` payload shape.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct RestCreateTableRequest {
    name: String,
    #[serde(default)]
    location: Option<String>,
    schema: Schema,
    #[serde(default)]
    partition_spec: Option<UnboundPartitionSpec>,
    #[serde(default)]
    write_order: Option<SortOrder>,
    #[serde(default)]
    #[allow(dead_code)]
    stage_create: Option<bool>,
    #[serde(default)]
    properties: HashMap<String, String>,
}

/// Iceberg REST `CommitTableRequest` payload shape.
#[derive(Debug, Deserialize)]
struct RestCommitTableRequest {
    #[serde(default)]
    requirements: Vec<TableRequirement>,
    #[serde(default)]
    updates: Vec<TableUpdate>,
}

/// AWS S3 Tables `CreateTable` `metadata` payload shape (matches AWS Smithy `TableMetadata`).
#[derive(Debug, Deserialize)]
struct S3TablesCreateMetadata {
    iceberg: Option<S3TablesIcebergMetadata>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct S3TablesIcebergMetadata {
    #[serde(default)]
    schema: Option<S3TablesSchema>,
    #[serde(default)]
    schema_v2: Option<serde_json::Value>,
    #[serde(default)]
    partition_spec: Option<serde_json::Value>,
    #[serde(default)]
    write_order: Option<serde_json::Value>,
    #[serde(default)]
    properties: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
struct S3TablesSchema {
    fields: Vec<S3TablesSchemaField>,
}

#[derive(Debug, Deserialize)]
struct S3TablesSchemaField {
    #[serde(default)]
    id: Option<i32>,
    name: String,
    #[serde(rename = "type")]
    field_type: serde_json::Value,
    #[serde(default)]
    required: bool,
}

fn parse_format_version(v: i32) -> Result<FormatVersion, MetaError> {
    match v {
        1 => Ok(FormatVersion::V1),
        2 => Ok(FormatVersion::V2),
        3 => Ok(FormatVersion::V3),
        _ => Err(MetaError::bad_request(format!(
            "Unsupported Iceberg format version: {v}"
        ))),
    }
}

fn format_version_to_i32(v: FormatVersion) -> i32 {
    match v {
        FormatVersion::V1 => 1,
        FormatVersion::V2 => 2,
        FormatVersion::V3 => 3,
    }
}

fn normalize_loc(loc: &str) -> String {
    loc.trim_end_matches('/').to_string()
}

fn is_location_within_managed(candidate: &str, managed: &str) -> bool {
    let c = normalize_loc(candidate);
    let m = normalize_loc(managed);
    if c == m {
        return true;
    }
    if let Some(rest) = c.strip_prefix(&m) {
        return rest.starts_with('/') && !rest.split('/').any(|seg| seg == ".." || seg == ".");
    }
    false
}

/// Compute next `<NNNNN>-<uuid>.metadata.json` filename from previous metadata location.
pub fn next_metadata_filename(previous_location: Option<&str>) -> String {
    let next_ver: u64 = previous_location
        .and_then(|loc| loc.rsplit('/').next())
        .and_then(|fname| fname.split('-').next())
        .and_then(|num| num.parse::<u64>().ok())
        .map(|v| v + 1)
        .unwrap_or(0);
    format!("{:05}-{}.metadata.json", next_ver, Uuid::new_v4())
}

pub fn create_table_metadata(
    create_req_json: &str,
    managed_location: &str,
    table_uuid_str: &str,
    default_format_version: i32,
) -> Result<MetadataOutput, MetaError> {
    let req: RestCreateTableRequest = serde_json::from_str(create_req_json)
        .map_err(|e| MetaError::bad_request(format!("Invalid CreateTableRequest JSON: {e}")))?;

    if req.name.is_empty() {
        return Err(MetaError::bad_request("Table name must not be empty"));
    }

    if let Some(ref loc) = req.location {
        if !loc.is_empty() && !is_location_within_managed(loc, managed_location) {
            return Err(MetaError::bad_request(format!(
                "Managed S3 Tables catalog does not allow external location '{loc}'"
            )));
        }
    }

    let uuid = Uuid::parse_str(table_uuid_str)
        .map_err(|e| MetaError::bad_request(format!("Invalid table UUID '{table_uuid_str}': {e}")))?;

    let mut props = req.properties;
    let fmt_ver = if let Some(fv_str) = props.remove("format-version") {
        let fv_num: i32 = fv_str.parse().map_err(|_| {
            MetaError::bad_request(format!("Invalid format-version property: {fv_str}"))
        })?;
        parse_format_version(fv_num)?
    } else {
        parse_format_version(default_format_version)?
    };

    let creation = TableCreation::builder()
        .name(req.name)
        .location(normalize_loc(managed_location))
        .schema(req.schema)
        .partition_spec_opt(req.partition_spec)
        .sort_order_opt(req.write_order)
        .properties(props)
        .format_version(fmt_ver)
        .build();

    let builder = TableMetadataBuilder::from_table_creation(creation)
        .map_err(|e| MetaError::bad_request(format!("Invalid table definition: {e}")))?
        .assign_uuid(uuid);

    let build_res = builder
        .build()
        .map_err(|e| MetaError::bad_request(format!("Failed to build TableMetadata: {e}")))?;
    let meta = build_res.metadata;

    let metadata_json = serde_json::to_string(&meta)
        .map_err(|e| MetaError::internal(format!("Failed to serialize TableMetadata: {e}")))?;

    Ok(MetadataOutput {
        metadata_json,
        table_uuid: meta.uuid().to_string(),
        next_metadata_filename: next_metadata_filename(None),
        format_version: format_version_to_i32(meta.format_version()),
        is_create: true,
    })
}

fn parse_s3tables_type(v: &serde_json::Value) -> Result<Type, MetaError> {
    if let Some(s) = v.as_str() {
        let prim = match s {
            "boolean" => PrimitiveType::Boolean,
            "int" => PrimitiveType::Int,
            "long" => PrimitiveType::Long,
            "float" => PrimitiveType::Float,
            "double" => PrimitiveType::Double,
            "date" => PrimitiveType::Date,
            "time" => PrimitiveType::Time,
            "timestamp" => PrimitiveType::Timestamp,
            "timestamptz" => PrimitiveType::Timestamptz,
            "timestamp_ns" => PrimitiveType::TimestampNs,
            "timestamptz_ns" => PrimitiveType::TimestamptzNs,
            "string" => PrimitiveType::String,
            "uuid" => PrimitiveType::Uuid,
            "binary" => PrimitiveType::Binary,
            other => {
                // Delegate parameterized types like decimal(p,s), fixed[L] to iceberg's serde
                return serde_json::from_value::<Type>(serde_json::Value::String(
                    other.to_string(),
                ))
                .map_err(|e| MetaError::bad_request(format!("Unsupported Iceberg type '{other}': {e}")));
            }
        };
        return Ok(Type::Primitive(prim));
    }
    serde_json::from_value::<Type>(v.clone())
        .map_err(|e| MetaError::bad_request(format!("Invalid Iceberg field type JSON: {e}")))
}

pub fn create_s3tables_metadata(
    s3tables_metadata_json: Option<&str>,
    managed_location: &str,
    table_uuid_str: &str,
) -> Result<MetadataOutput, MetaError> {
    let uuid = Uuid::parse_str(table_uuid_str)
        .map_err(|e| MetaError::bad_request(format!("Invalid table UUID '{table_uuid_str}': {e}")))?;

    let mut schema_opt: Option<Schema> = None;
    let mut part_spec_opt: Option<UnboundPartitionSpec> = None;
    let mut sort_order_opt: Option<SortOrder> = None;
    let mut props: HashMap<String, String> = HashMap::new();

    if let Some(raw) = s3tables_metadata_json {
        if !raw.trim().is_empty() {
            let parsed: S3TablesCreateMetadata = serde_json::from_str(raw).map_err(|e| {
                MetaError::bad_request(format!("Invalid S3 Tables metadata JSON: {e}"))
            })?;
            if let Some(ice) = parsed.iceberg {
                if ice.schema.is_some() && ice.schema_v2.is_some() {
                    return Err(MetaError::bad_request(
                        "Specify either metadata.iceberg.schema or metadata.iceberg.schemaV2, not both",
                    ));
                }
                if let Some(s1) = ice.schema {
                    let mut fields = Vec::with_capacity(s1.fields.len());
                    let mut next_id: i32 = 1;
                    for f in s1.fields {
                        let fid = f.id.unwrap_or(next_id);
                        if fid >= next_id {
                            next_id = fid + 1;
                        }
                        let ty = parse_s3tables_type(&f.field_type)?;
                        let nf = if f.required {
                            NestedField::required(fid, f.name, ty)
                        } else {
                            NestedField::optional(fid, f.name, ty)
                        };
                        fields.push(nf.into());
                    }
                    schema_opt = Some(
                        Schema::builder()
                            .with_schema_id(0)
                            .with_fields(fields)
                            .build()
                            .map_err(|e| MetaError::bad_request(format!("Invalid Iceberg schema: {e}")))?,
                    );
                } else if let Some(mut s2) = ice.schema_v2 {
                    if let Some(obj) = s2.as_object_mut() {
                        obj.entry("schema-id".to_string())
                            .or_insert_with(|| serde_json::json!(0));
                    }
                    let parsed_s2: Schema = serde_json::from_value(s2).map_err(|e| {
                        MetaError::bad_request(format!("Invalid metadata.iceberg.schemaV2: {e}"))
                    })?;
                    schema_opt = Some(parsed_s2);
                }

                if let Some(mut ps) = ice.partition_spec {
                    if let Some(obj) = ps.as_object_mut() {
                        obj.entry("spec-id".to_string())
                            .or_insert_with(|| serde_json::json!(0));
                    }
                    let parsed_ps: UnboundPartitionSpec = serde_json::from_value(ps).map_err(|e| {
                        MetaError::bad_request(format!("Invalid metadata.iceberg.partitionSpec: {e}"))
                    })?;
                    part_spec_opt = Some(parsed_ps);
                }

                if let Some(wo) = ice.write_order {
                    let parsed_wo: SortOrder = serde_json::from_value(wo).map_err(|e| {
                        MetaError::bad_request(format!("Invalid metadata.iceberg.writeOrder: {e}"))
                    })?;
                    sort_order_opt = Some(parsed_wo);
                }

                props = ice.properties;
            }
        }
    }

    let schema = match schema_opt {
        Some(s) => s,
        None => Schema::builder()
            .with_schema_id(0)
            .with_fields(Vec::new())
            .build()
            .map_err(|e| MetaError::bad_request(format!("Invalid Iceberg schema: {e}")))?,
    };
    let part_spec = part_spec_opt.unwrap_or_else(|| UnboundPartitionSpec::builder().build());
    let sort_order = sort_order_opt.unwrap_or_else(SortOrder::unsorted_order);

    let builder = TableMetadataBuilder::new(
        schema,
        part_spec,
        sort_order,
        normalize_loc(managed_location),
        FormatVersion::V2,
        props,
    )
    .map_err(|e| MetaError::bad_request(format!("Failed to initialize TableMetadata: {e}")))?
    .assign_uuid(uuid);

    let meta = builder
        .build()
        .map_err(|e| MetaError::bad_request(format!("Failed to build TableMetadata: {e}")))?
        .metadata;

    let metadata_json = serde_json::to_string(&meta)
        .map_err(|e| MetaError::internal(format!("Failed to serialize TableMetadata: {e}")))?;

    Ok(MetadataOutput {
        metadata_json,
        table_uuid: meta.uuid().to_string(),
        next_metadata_filename: next_metadata_filename(None),
        format_version: format_version_to_i32(meta.format_version()),
        is_create: true,
    })
}

fn build_from_stage_create_updates(
    updates: Vec<TableUpdate>,
    managed_location: &str,
    assigned_uuid: Uuid,
) -> Result<TableMetadata, MetaError> {
    let mut format_version = FormatVersion::V2;
    let mut uuid = assigned_uuid;
    let mut initial_schema: Option<Schema> = None;
    let mut initial_spec: Option<UnboundPartitionSpec> = None;
    let mut initial_sort: Option<SortOrder> = None;
    let mut initial_props: HashMap<String, String> = HashMap::new();
    let mut remaining: Vec<TableUpdate> = Vec::new();

    for upd in updates {
        match upd {
            TableUpdate::AssignUuid { uuid: u } => {
                uuid = u;
            }
            TableUpdate::UpgradeFormatVersion { format_version: fv } => {
                format_version = fv;
            }
            TableUpdate::SetLocation { location } => {
                if !location.is_empty() && !is_location_within_managed(&location, managed_location)
                {
                    return Err(MetaError::bad_request(format!(
                        "Managed S3 Tables catalog rejects external set-location '{location}'"
                    )));
                }
            }
            TableUpdate::AddSchema { schema } if initial_schema.is_none() => {
                initial_schema = Some(schema);
            }
            TableUpdate::SetCurrentSchema { schema_id: -1 } if remaining.is_empty() => {
                // Already handled by initial_schema
            }
            TableUpdate::AddSpec { spec } if initial_spec.is_none() => {
                initial_spec = Some(spec);
            }
            TableUpdate::SetDefaultSpec { spec_id: -1 } if remaining.is_empty() => {
                // Already handled by initial_spec
            }
            TableUpdate::AddSortOrder { sort_order } if initial_sort.is_none() => {
                initial_sort = Some(sort_order);
            }
            TableUpdate::SetDefaultSortOrder { sort_order_id: -1 } if remaining.is_empty() => {
                // Already handled by initial_sort
            }
            TableUpdate::SetProperties { updates: props } if remaining.is_empty() => {
                initial_props.extend(props);
            }
            other => remaining.push(other),
        }
    }

    let schema = initial_schema.ok_or_else(|| {
        MetaError::bad_request("Staged table create commit requires an add-schema update")
    })?;
    let spec = initial_spec.unwrap_or_else(|| UnboundPartitionSpec::builder().build());
    let sort_order = initial_sort.unwrap_or_else(SortOrder::unsorted_order);

    let mut builder = TableMetadataBuilder::new(
        schema,
        spec,
        sort_order,
        normalize_loc(managed_location),
        format_version,
        initial_props,
    )
    .map_err(|e| MetaError::bad_request(format!("Invalid staged create metadata: {e}")))?
    .assign_uuid(uuid);

    for upd in remaining {
        builder = upd
            .apply(builder)
            .map_err(|e| MetaError::bad_request(format!("Failed to apply update: {e}")))?;
    }

    Ok(builder
        .build()
        .map_err(|e| MetaError::bad_request(format!("Failed to build metadata: {e}")))?
        .metadata)
}

pub fn commit_table_updates(
    current_metadata_json: Option<&str>,
    current_metadata_location: Option<&str>,
    commit_req_json: &str,
    managed_location: &str,
    assigned_uuid_if_create: Option<&str>,
) -> Result<MetadataOutput, MetaError> {
    let req: RestCommitTableRequest = serde_json::from_str(commit_req_json)
        .map_err(|e| MetaError::bad_request(format!("Invalid CommitTableRequest JSON: {e}")))?;

    let current_meta: Option<TableMetadata> = match current_metadata_json {
        Some(json) if !json.is_empty() => Some(
            serde_json::from_str(json)
                .map_err(|e| MetaError::internal(format!("Corrupt stored TableMetadata: {e}")))?,
        ),
        _ => None,
    };

    let has_assert_create = req
        .requirements
        .iter()
        .any(|r| matches!(r, TableRequirement::NotExist));

    // Check every requirement against current state (None when table doesn't exist).
    for requirement in &req.requirements {
        if let Err(e) = requirement.check(current_meta.as_ref()) {
            let err_type = if matches!(requirement, TableRequirement::NotExist) {
                "AlreadyExistsException"
            } else {
                "CommitFailedException"
            };
            return Err(MetaError::conflict(err_type, e.to_string()));
        }
    }

    // Validate managed-location invariant on all updates before applying.
    for upd in &req.updates {
        if let TableUpdate::SetLocation { location } = upd {
            if !is_location_within_managed(location, managed_location) {
                return Err(MetaError::bad_request(format!(
                    "Managed S3 Tables catalog rejects set-location '{location}' outside '{managed_location}'"
                )));
            }
        }
    }

    let (new_meta, is_create) = match current_meta {
        None => {
            if !has_assert_create {
                return Err(MetaError {
                    code: 404,
                    error_type: "NoSuchTableException".to_string(),
                    message: "Table does not exist".to_string(),
                });
            }
            let uuid = match assigned_uuid_if_create {
                Some(s) if !s.is_empty() => Uuid::parse_str(s)
                    .map_err(|e| MetaError::bad_request(format!("Invalid UUID '{s}': {e}")))?,
                _ => Uuid::new_v4(),
            };
            let meta = build_from_stage_create_updates(req.updates, managed_location, uuid)?;
            (meta, true)
        }
        Some(prev) => {
            let mut builder = TableMetadataBuilder::new_from_metadata(
                prev,
                current_metadata_location.map(|s| s.to_string()),
            );
            for upd in req.updates {
                builder = upd.apply(builder).map_err(|e| {
                    if e.kind() == ErrorKind::CatalogCommitConflicts {
                        MetaError::conflict("CommitFailedException", e.to_string())
                    } else {
                        MetaError::bad_request(format!("Failed to apply update: {e}"))
                    }
                })?;
            }
            let meta = builder
                .build()
                .map_err(|e| MetaError::bad_request(format!("Invalid resulting metadata: {e}")))?
                .metadata;
            (meta, false)
        }
    };

    let metadata_json = serde_json::to_string(&new_meta)
        .map_err(|e| MetaError::internal(format!("Failed to serialize TableMetadata: {e}")))?;

    Ok(MetadataOutput {
        metadata_json,
        table_uuid: new_meta.uuid().to_string(),
        next_metadata_filename: next_metadata_filename(if is_create {
            None
        } else {
            current_metadata_location
        }),
        format_version: format_version_to_i32(new_meta.format_version()),
        is_create,
    })
}

pub fn filter_metadata_snapshots(
    metadata_json: &str,
    snapshots_mode: &str,
) -> Result<String, MetaError> {
    // Always validate as valid Iceberg TableMetadata first
    let meta: TableMetadata = serde_json::from_str(metadata_json)
        .map_err(|e| MetaError::internal(format!("Invalid TableMetadata JSON: {e}")))?;

    match snapshots_mode {
        "" | "all" => Ok(metadata_json.to_string()),
        "refs" => {
            let mut val: serde_json::Value = serde_json::from_str(metadata_json)
                .map_err(|e| MetaError::internal(format!("JSON parse failed: {e}")))?;
            let mut referenced_ids: HashSet<i64> = HashSet::new();
            if let Some(refs_obj) = val.get("refs").and_then(|v| v.as_object()) {
                for r in refs_obj.values() {
                    if let Some(id) = r.get("snapshot-id").and_then(|v| v.as_i64()) {
                        referenced_ids.insert(id);
                    }
                }
            }
            if let Some(cur_id) = meta.current_snapshot_id() {
                referenced_ids.insert(cur_id);
            }
            if let Some(obj) = val.as_object_mut() {
                if let Some(snaps) = obj.get_mut("snapshots").and_then(|v| v.as_array_mut()) {
                    snaps.retain(|s| {
                        s.get("snapshot-id")
                            .and_then(|id| id.as_i64())
                            .map(|id| referenced_ids.contains(&id))
                            .unwrap_or(false)
                    });
                }
            }
            serde_json::to_string(&val)
                .map_err(|e| MetaError::internal(format!("JSON serialize failed: {e}")))
        }
        other => Err(MetaError::bad_request(format!(
            "Invalid snapshots query parameter '{other}': expected 'all' or 'refs'"
        ))),
    }
}

pub fn parse_metadata_summary(metadata_json: &str) -> Result<SummaryOutput, MetaError> {
    let meta: TableMetadata = serde_json::from_str(metadata_json)
        .map_err(|e| MetaError::bad_request(format!("Invalid TableMetadata JSON: {e}")))?;

    Ok(SummaryOutput {
        table_uuid: meta.uuid().to_string(),
        location: meta.location().to_string(),
        format_version: format_version_to_i32(meta.format_version()),
        current_snapshot_id: meta.current_snapshot_id(),
    })
}

fn check_struct_streaming_compat(
    old_st: &iceberg::spec::StructType,
    new_st: &iceberg::spec::StructType,
) -> Result<(), String> {
    use iceberg::spec::Type;

    // Every field in old_st must still exist in new_st with identical id, name, required, and type.
    for old_f in old_st.fields() {
        let new_f = new_st.field_by_id(old_f.id).ok_or_else(|| {
            format!(
                "Cannot drop column '{}' (id={}) while table has active write streams",
                old_f.name, old_f.id
            )
        })?;
        if new_f.name != old_f.name {
            return Err(format!(
                "Cannot rename column '{}' to '{}' (id={}) while table has active write streams",
                old_f.name, new_f.name, old_f.id
            ));
        }
        if new_f.required != old_f.required {
            return Err(format!(
                "Cannot change nullability of column '{}' (id={}) while table has active write streams",
                old_f.name, old_f.id
            ));
        }
        match (old_f.field_type.as_ref(), new_f.field_type.as_ref()) {
            (Type::Struct(os), Type::Struct(ns)) => {
                check_struct_streaming_compat(os, ns)?;
            }
            (ot, nt) => {
                if ot != nt {
                    return Err(format!(
                        "Cannot change type of column '{}' (id={}) from {:?} to {:?} while table has active write streams",
                        old_f.name, old_f.id, ot, nt
                    ));
                }
            }
        }
    }

    // Any newly added field must be optional (required == false).
    for new_f in new_st.fields() {
        if old_st.field_by_id(new_f.id).is_none() && new_f.required {
            return Err(format!(
                "Cannot add required column '{}' (id={}) while table has active write streams",
                new_f.name, new_f.id
            ));
        }
    }
    Ok(())
}

/// Prerequisite 5: Verify that a schema transition only adds optional columns
/// (no drop, rename, type promotion, nullability change, or required column addition).
pub fn check_streaming_schema_compat(
    old_metadata_json: &str,
    new_metadata_json: &str,
) -> Result<(), MetaError> {
    let old_meta: TableMetadata = serde_json::from_str(old_metadata_json)
        .map_err(|e| MetaError::internal(format!("Invalid old TableMetadata JSON: {e}")))?;
    let new_meta: TableMetadata = serde_json::from_str(new_metadata_json)
        .map_err(|e| MetaError::internal(format!("Invalid new TableMetadata JSON: {e}")))?;

    let old_schema = old_meta.current_schema();
    let new_schema = new_meta.current_schema();
    if old_schema == new_schema {
        return Ok(());
    }
    check_struct_streaming_compat(old_schema.as_struct(), new_schema.as_struct())
        .map_err(|msg| MetaError::conflict("CommitFailedException", msg))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_create_json() -> &'static str {
        r#"{
            "name": "orders",
            "schema": {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 2, "name": "amount", "required": false, "type": "double"}
                ]
            },
            "properties": {"owner": "analytics"}
        }"#
    }

    #[test]
    fn test_create_and_commit_and_filter() {
        let uuid = Uuid::new_v4().to_string();
        let loc = format!("s3://s3t-bucket/{uuid}");
        let created = create_table_metadata(sample_create_json(), &loc, &uuid, 2).unwrap();
        assert_eq!(created.table_uuid, uuid);
        assert_eq!(created.format_version, 2);
        assert!(created.next_metadata_filename.starts_with("00000-"));

        let now_ms = chrono::Utc::now().timestamp_millis() + 1000;
        // Commit adding snapshot 100 and setting main ref
        let commit1 = format!(
            r#"{{
                "requirements": [
                    {{"type": "assert-table-uuid", "uuid": "{uuid}"}},
                    {{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}}
                ],
                "updates": [
                    {{
                        "action": "add-snapshot",
                        "snapshot": {{
                            "snapshot-id": 100,
                            "sequence-number": 1,
                            "timestamp-ms": {now_ms},
                            "summary": {{"operation": "append"}},
                            "manifest-list": "{loc}/metadata/snap-100.avro",
                            "schema-id": 0
                        }}
                    }},
                    {{
                        "action": "set-snapshot-ref",
                        "ref-name": "main",
                        "type": "branch",
                        "snapshot-id": 100
                    }}
                ]
            }}"#
        );
        let meta_loc_0 = format!("{loc}/metadata/{}", created.next_metadata_filename);
        let res1 = commit_table_updates(
            Some(&created.metadata_json),
            Some(&meta_loc_0),
            &commit1,
            &loc,
            None,
        )
        .unwrap();
        assert!(res1.next_metadata_filename.starts_with("00001-"));

        // Stale requirement must fail with 409 CommitFailedException
        let conflict = commit_table_updates(
            Some(&res1.metadata_json),
            Some(&format!("{loc}/metadata/{}", res1.next_metadata_filename)),
            &commit1,
            &loc,
            None,
        )
        .unwrap_err();
        assert_eq!(conflict.code, 409);
        assert_eq!(conflict.error_type, "CommitFailedException");

        // Unknown update type must fail with 400 BadRequestException
        let bad = commit_table_updates(
            Some(&res1.metadata_json),
            None,
            r#"{"requirements": [], "updates": [{"action": "bogus-update"}]}"#,
            &loc,
            None,
        )
        .unwrap_err();
        assert_eq!(bad.code, 400);
        assert_eq!(bad.error_type, "BadRequestException");

        // External set-location must be rejected with 400
        let ext = commit_table_updates(
            Some(&res1.metadata_json),
            None,
            r#"{"requirements": [], "updates": [{"action": "set-location", "location": "s3://evil-bucket/stolen"}]}"#,
            &loc,
            None,
        )
        .unwrap_err();
        assert_eq!(ext.code, 400);

        // Add second snapshot 200 without updating main -> snapshots=refs should only keep 100
        let ts2 = now_ms + 2000;
        let commit2 = format!(
            r#"{{
                "requirements": [{{"type": "assert-table-uuid", "uuid": "{uuid}"}}],
                "updates": [
                    {{
                        "action": "add-snapshot",
                        "snapshot": {{
                            "snapshot-id": 200,
                            "parent-snapshot-id": 100,
                            "sequence-number": 2,
                            "timestamp-ms": {ts2},
                            "summary": {{"operation": "append"}},
                            "manifest-list": "{loc}/metadata/snap-200.avro",
                            "schema-id": 0
                        }}
                    }}
                ]
            }}"#
        );
        let res2 = commit_table_updates(
            Some(&res1.metadata_json),
            Some(&format!("{loc}/metadata/{}", res1.next_metadata_filename)),
            &commit2,
            &loc,
            None,
        )
        .unwrap();

        let filtered = filter_metadata_snapshots(&res2.metadata_json, "refs").unwrap();
        let val: serde_json::Value = serde_json::from_str(&filtered).unwrap();
        let snaps = val["snapshots"].as_array().unwrap();
        assert_eq!(snaps.len(), 1);
        assert_eq!(snaps[0]["snapshot-id"].as_i64(), Some(100));
    }

    #[test]
    fn test_stage_create_assert_create() {
        let uuid = Uuid::new_v4().to_string();
        let loc = format!("s3://s3t-bucket/{uuid}");
        let req = format!(
            r#"{{
                "requirements": [{{"type": "assert-create"}}],
                "updates": [
                    {{"action": "assign-uuid", "uuid": "{uuid}"}},
                    {{"action": "upgrade-format-version", "format-version": 2}},
                    {{
                        "action": "add-schema",
                        "schema": {{
                            "type": "struct",
                            "schema-id": 0,
                            "fields": [{{"id": 1, "name": "k", "required": true, "type": "string"}}]
                        }}
                    }},
                    {{"action": "set-current-schema", "schema-id": -1}},
                    {{"action": "set-location", "location": "{loc}"}}
                ]
            }}"#
        );
        let res = commit_table_updates(None, None, &req, &loc, Some(&uuid)).unwrap();
        assert!(res.is_create);
        assert_eq!(res.table_uuid, uuid);
        assert!(res.next_metadata_filename.starts_with("00000-"));

        // Re-running assert-create against existing metadata -> 409 AlreadyExistsException
        let dup = commit_table_updates(Some(&res.metadata_json), None, &req, &loc, None)
            .unwrap_err();
        assert_eq!(dup.code, 409);
        assert_eq!(dup.error_type, "AlreadyExistsException");
    }

    #[test]
    fn test_streaming_schema_compat_guard() {
        let uuid = Uuid::new_v4().to_string();
        let loc = format!("s3://s3t-bucket/{uuid}");
        let created = create_table_metadata(sample_create_json(), &loc, &uuid, 2).unwrap();

        // Adding optional column -> allowed
        let add_opt = r#"{
            "requirements": [],
            "updates": [
                {
                    "action": "add-schema",
                    "schema": {
                        "type": "struct",
                        "schema-id": 1,
                        "fields": [
                            {"id": 1, "name": "id", "required": true, "type": "long"},
                            {"id": 2, "name": "amount", "required": false, "type": "double"},
                            {"id": 3, "name": "note", "required": false, "type": "string"}
                        ]
                    },
                    "last-column-id": 3
                },
                {"action": "set-current-schema", "schema-id": -1}
            ]
        }"#;
        let opt_res = commit_table_updates(Some(&created.metadata_json), None, add_opt, &loc, None).unwrap();
        check_streaming_schema_compat(&created.metadata_json, &opt_res.metadata_json).unwrap();

        // Adding required column -> 409 Conflict
        let add_req = r#"{
            "requirements": [],
            "updates": [
                {
                    "action": "add-schema",
                    "schema": {
                        "type": "struct",
                        "schema-id": 1,
                        "fields": [
                            {"id": 1, "name": "id", "required": true, "type": "long"},
                            {"id": 2, "name": "amount", "required": false, "type": "double"},
                            {"id": 3, "name": "req_col", "required": true, "type": "string"}
                        ]
                    },
                    "last-column-id": 3
                },
                {"action": "set-current-schema", "schema-id": -1}
            ]
        }"#;
        let req_res = commit_table_updates(Some(&created.metadata_json), None, add_req, &loc, None).unwrap();
        assert_eq!(
            check_streaming_schema_compat(&created.metadata_json, &req_res.metadata_json).unwrap_err().code,
            409
        );

        // Renaming column -> 409 Conflict
        let rename_col = r#"{
            "requirements": [],
            "updates": [
                {
                    "action": "add-schema",
                    "schema": {
                        "type": "struct",
                        "schema-id": 1,
                        "fields": [
                            {"id": 1, "name": "id", "required": true, "type": "long"},
                            {"id": 2, "name": "total_amount", "required": false, "type": "double"}
                        ]
                    },
                    "last-column-id": 2
                },
                {"action": "set-current-schema", "schema-id": -1}
            ]
        }"#;
        let ren_res = commit_table_updates(Some(&created.metadata_json), None, rename_col, &loc, None).unwrap();
        assert_eq!(
            check_streaming_schema_compat(&created.metadata_json, &ren_res.metadata_json).unwrap_err().code,
            409
        );

        // Dropping column -> 409 Conflict
        let drop_col = r#"{
            "requirements": [],
            "updates": [
                {
                    "action": "add-schema",
                    "schema": {
                        "type": "struct",
                        "schema-id": 1,
                        "fields": [
                            {"id": 1, "name": "id", "required": true, "type": "long"}
                        ]
                    },
                    "last-column-id": 2
                },
                {"action": "set-current-schema", "schema-id": -1}
            ]
        }"#;
        let drp_res = commit_table_updates(Some(&created.metadata_json), None, drop_col, &loc, None).unwrap();
        assert_eq!(
            check_streaming_schema_compat(&created.metadata_json, &drp_res.metadata_json).unwrap_err().code,
            409
        );
    }

    #[test]
    fn test_s3tables_create_metadata() {
        let uuid = Uuid::new_v4().to_string();
        let loc = format!("s3://s3t-bucket/{uuid}");
        let s3t_meta = r#"{
            "iceberg": {
                "schema": {
                    "fields": [
                        {"name": "id", "type": "long", "required": true},
                        {"name": "name", "type": "string", "required": false},
                        {"name": "price", "type": "decimal(10, 2)", "required": false}
                    ]
                }
            }
        }"#;
        let out = create_s3tables_metadata(Some(s3t_meta), &loc, &uuid).unwrap();
        assert_eq!(out.table_uuid, uuid);
        let summary = parse_metadata_summary(&out.metadata_json).unwrap();
        assert_eq!(summary.table_uuid, uuid);
        assert_eq!(summary.format_version, 2);
        assert_eq!(summary.location, loc);

        // Omitted metadata (valid in Smithy CreateTable) produces a valid empty-schema Iceberg v2 table
        let empty_out = create_s3tables_metadata(None, &loc, &uuid).unwrap();
        assert_eq!(empty_out.table_uuid, uuid);

        // Smithy schemaV2 (nested struct/list) + partitionSpec + writeOrder + properties
        let s3t_v2 = r#"{
            "iceberg": {
                "schemaV2": {
                    "type": "struct",
                    "schema-id": 0,
                    "identifier-field-ids": [1],
                    "fields": [
                        {"id": 1, "name": "id", "type": "long", "required": true, "doc": "PK"},
                        {"id": 2, "name": "dt", "type": "date", "required": true},
                        {
                            "id": 3,
                            "name": "tags",
                            "type": {"type": "list", "element-id": 4, "element": "string", "element-required": false},
                            "required": false
                        }
                    ]
                },
                "partitionSpec": {
                    "spec-id": 0,
                    "fields": [
                        {"source-id": 2, "transform": "month", "name": "dt_month"}
                    ]
                },
                "writeOrder": {
                    "order-id": 1,
                    "fields": [
                        {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-last"}
                    ]
                },
                "properties": {"write.format.default": "parquet"}
            }
        }"#;
        let out_v2 = create_s3tables_metadata(Some(s3t_v2), &loc, &uuid).unwrap();
        let meta_val: serde_json::Value = serde_json::from_str(&out_v2.metadata_json).unwrap();
        assert_eq!(meta_val["properties"]["write.format.default"], "parquet");
        assert_eq!(meta_val["partition-specs"][0]["fields"][0]["name"], "dt_month");
        assert_eq!(meta_val["sort-orders"][0]["fields"][0]["direction"], "asc");

        // Specifying both schema and schemaV2 must return 400 BadRequestException
        let both = r#"{"iceberg": {"schema": {"fields": []}, "schemaV2": {"type": "struct", "fields": []}}}"#;
        let err = create_s3tables_metadata(Some(both), &loc, &uuid).unwrap_err();
        assert_eq!(err.code, 400);
    }
}
