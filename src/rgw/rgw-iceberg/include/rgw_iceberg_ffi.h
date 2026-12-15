// -*- mode:C; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RGW_ICEBERG_FFI_H
#define CEPH_RGW_ICEBERG_FFI_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define RGW_ICEBERG_OK                0
#define RGW_ICEBERG_ERR_BAD_REQUEST   400
#define RGW_ICEBERG_ERR_NOT_FOUND     404
#define RGW_ICEBERG_ERR_CONFLICT      409
#define RGW_ICEBERG_ERR_INTERNAL      500

typedef struct RgwIcebergMetadataResult {
  char *metadata_json;
  char *table_uuid;
  char *next_metadata_filename;
  int32_t format_version;
  bool is_create;
  char *error_type;
  char *error_message;
} RgwIcebergMetadataResult;

typedef struct RgwIcebergSummaryResult {
  char *table_uuid;
  char *location;
  int32_t format_version;
  int64_t current_snapshot_id;
  bool has_current_snapshot;
  char *error_type;
  char *error_message;
} RgwIcebergSummaryResult;

/*
 * Build initial TableMetadata JSON from an Iceberg REST CreateTableRequest JSON.
 * Enforces `managed_location` and assigns `table_uuid`.
 */
int32_t rgw_iceberg_create_table_metadata(
    const char *create_req_json,
    const char *managed_location,
    const char *table_uuid,
    int32_t default_format_version,
    RgwIcebergMetadataResult *out);

/*
 * Build initial TableMetadata JSON from an AWS S3 Tables CreateTable `metadata`
 * JSON object (e.g. {"iceberg": {"schema": {"fields": [...]}}}).
 */
int32_t rgw_iceberg_create_s3tables_metadata(
    const char *s3tables_metadata_json,
    const char *managed_location,
    const char *table_uuid,
    RgwIcebergMetadataResult *out);

/*
 * Validate Iceberg TableRequirements and apply TableUpdates against
 * `current_metadata_json` (pass NULL when creating via `assert-create`).
 * Rejects unknown requirement/update types with RGW_ICEBERG_ERR_BAD_REQUEST.
 * Rejects set-location outside `managed_location` with RGW_ICEBERG_ERR_BAD_REQUEST.
 */
int32_t rgw_iceberg_commit_table_updates(
    const char *current_metadata_json,
    const char *current_metadata_location,
    const char *commit_req_json,
    const char *managed_location,
    const char *assigned_uuid_if_create,
    RgwIcebergMetadataResult *out);

/*
 * Filter a TableMetadata JSON document for `snapshots=refs` (retaining only
 * snapshots referenced by branches/tags). For `snapshots=all` returns validated JSON.
 */
int32_t rgw_iceberg_filter_metadata_snapshots(
    const char *metadata_json,
    const char *snapshots_mode,
    char **out_metadata_json,
    char **out_error_type,
    char **out_error_message);

/*
 * Validate an Iceberg TableMetadata JSON document and extract key summary fields.
 */
int32_t rgw_iceberg_parse_metadata_summary(
    const char *metadata_json,
    RgwIcebergSummaryResult *out);

/*
 * Check whether transitioning from `old_metadata_json` to `new_metadata_json`
 * only adds optional columns (safe while a table has active write streams).
 * Returns RGW_ICEBERG_OK if compatible, RGW_ICEBERG_ERR_CONFLICT otherwise.
 */
int32_t rgw_iceberg_check_streaming_schema_compat(
    const char *old_metadata_json,
    const char *new_metadata_json,
    char **out_error_message);

void rgw_iceberg_free_metadata_result(RgwIcebergMetadataResult *res);
void rgw_iceberg_free_summary_result(RgwIcebergSummaryResult *res);
void rgw_iceberg_free_string(char *s);

/* ============================================================================
 * Phase B: SQL-first ADBC / Arrow Flight SQL Server FFI
 * ============================================================================
 */

typedef struct RgwIcebergFlightServer RgwIcebergFlightServer;

typedef struct RgwIcebergCatalogCallbacks {
  void *user_data;

  /* Authenticate a bearer token or SigV4 headers; writes JSON caller context
   * {"account_id": "...", "principal": "...", "tenant": "..."} into *out_json.
   * Returns 0 on success, negative errno on failure. */
  int32_t (*authenticate)(void *user_data,
                          const char *auth_header,
                          const char *x_amz_date,
                          const char *x_amz_security_token,
                          const char *x_amz_content_sha256,
                          const char *authority,
                          const char *grpc_path,
                          char **out_caller_json,
                          char **out_err_msg);

  /* Execute a catalog RPC encoded as JSON request -> JSON response.
   * Actions: list_table_buckets, list_namespaces, create_namespace, drop_namespace,
   * list_tables, load_table, create_table, update_table, drop_table, rename_table,
   * begin_txn, commit_txn, rollback_txn.
   * Returns HTTP-like status (0/200 on ok, 400/403/404/409/500 on error). */
  int32_t (*catalog_call)(void *user_data,
                          const char *caller_json,
                          const char *action,
                          const char *req_json,
                          char **out_resp_json,
                          char **out_err_msg);

  /* Free strings allocated by C++ callbacks. */
  void (*free_cb_string)(char *s);
} RgwIcebergCatalogCallbacks;

int32_t rgw_iceberg_flight_start(
    const char *bind_addr,
    const char *tls_cert_path,
    const char *tls_key_path,
    uint64_t txn_idle_timeout_secs,
    RgwIcebergCatalogCallbacks callbacks,
    RgwIcebergFlightServer **out_server,
    char **out_err_msg);

void rgw_iceberg_flight_stop(RgwIcebergFlightServer *server);

#ifdef __cplusplus
}
#endif

#endif /* CEPH_RGW_ICEBERG_FFI_H */
