// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "include/encoding.h"
#include "include/expected.hpp"
#include "rgw_arn.h"
#include "common/async/yield_context.h"
#include <boost/algorithm/string/predicate.hpp>
#include "lancedb.h"

namespace ceph {
class Formatter;
}
class JSONObj;
class JSONParser;
class DoutPrefixProvider;

namespace arrow {
class Array;
}

namespace rgw::sal {
class Bucket;
class Driver;
class User;
}

namespace rgw::s3vector {

enum class DistanceMetric {
  UNKNOWN,
  COSINE,
  EUCLIDEAN,
};

enum class FilterableMetadataType {
  STRING,
  NUMBER,
  BOOLEAN,
  STRING_LIST,
  NUMBER_LIST,
  BOOLEAN_LIST,
};

struct filterable_metadata_key_t {
  std::string name;
  FilterableMetadataType type = FilterableMetadataType::STRING;
  bool must_exist = false;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

// Backend type for S3 Vector storage
enum class BackendType {
  LOCAL, // Local filesystem storage (default)
  RGW    // RGW Storage Abstraction Layer (internal)
};

// Convert string to backend type (case-insensitive)
// Returns 0 on success, -EINVAL for unrecognized values
inline int get_backend_type(const std::string& str, BackendType& type) {
  if (boost::iequals(str, "local")) {
    type = BackendType::LOCAL;
    return 0;
  }
  if (boost::iequals(str, "rgw")) {
    type = BackendType::RGW;
    return 0;
  }
  return -EINVAL;
}

// Helper functions to check backend type
inline bool is_local_backend(BackendType type) {
  return type == BackendType::LOCAL;
}

inline bool is_rgw_backend(BackendType type) {
  return type == BackendType::RGW;
}

// the namespace of a vector bucket. the name of a vector bucket is unique in the
// account that owns it, or in the tenant of its owner when the owner does not
// belong to an account
struct bucket_namespace_t {
  // the tenant of the owner. with the RGW backend, this is also the tenant of
  // the backing S3 bucket
  std::string tenant;
  // the ID of the account that owns the vector bucket. empty when the owner
  // does not belong to an account
  std::string account;

  // the ID of the account when there is one, and the tenant otherwise.
  // this is the "account" of the ARNs of the vector bucket, and the "tenant"
  // of its metadata key
  const std::string& name() const {
    return account.empty() ? tenant : account;
  }
};

// Where the LanceDB data of a vector bucket is stored, when the backend is "rgw".
// The choice is made when the vector bucket is created (from the
// rgw_s3vector_data_s3_bucket option) and then recorded on the bucket as an
// immutable attribute; it never changes afterwards.
enum class StorageMode {
  VECTOR_BUCKET,  // store the data inside the vector bucket itself (default)
  S3_BUCKET, // store the data in a same-name S3 bucket
};

// Values persisted in the bucket attribute.
constexpr const char* storage_mode_vector = "vector_bucket";
constexpr const char* storage_mode_s3 = "s3_bucket";

inline const char* to_string(StorageMode mode) {
  return mode == StorageMode::S3_BUCKET ? storage_mode_s3 : storage_mode_vector;
}

// Convert string to storage mode. Returns 0 on success, -EINVAL otherwise.
inline int get_storage_mode(const std::string& str, StorageMode& mode) {
  if (boost::iequals(str, storage_mode_vector)) {
    mode = StorageMode::VECTOR_BUCKET;
    return 0;
  }
  if (boost::iequals(str, storage_mode_s3)) {
    mode = StorageMode::S3_BUCKET;
    return 0;
  }
  return -EINVAL;
}

inline bool uses_vector_bucket_storage(StorageMode mode) {
  return mode == StorageMode::VECTOR_BUCKET;
}

// Server-resolved settings, separate from the REST request representation.
struct BackendConfig {
  BackendType backend_type;
  // Unset for requests without a target bucket, such as ListVectorBuckets.
  std::optional<StorageMode> storage_mode;
};

// Internal execution input. Only rest_config participates in JSON decoding/dumping.
template<typename RestConfig>
struct VectorBucketConfig {
  RestConfig rest_config;
  BackendConfig backend_config{};
};

// Resolve from loaded metadata, or the creation default when bucket is null.
int get_bucket_storage_mode(const DoutPrefixProvider* dpp,
    rgw::sal::Bucket* bucket, StorageMode& mode);

// Read the immutable storage mode. Before creation, use the configured default.
// Metadata read errors and invalid attributes are returned to the caller.
int get_bucket_storage_mode(const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver, const bucket_namespace_t& ns,
    const std::string& vector_bucket_name, StorageMode& mode, optional_yield y);

// Create a LanceDB session with RGW provider. The namespace is the owner
// account/tenant for native vector storage, or the tenant for S3 backing storage.
// use_vector_bucket selects the entrypoint namespace of the object operations.
LanceDBSession* create_rgw_session(const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver,
    const std::string& tenant,
    bool use_vector_bucket,
    const void* options = nullptr);

/*
  {
    "dataType": "string",
    "dimension": number,
    "distanceMetric": "string",
    "indexName": "string",
    "metadataConfiguration": {
      "nonFilterableMetadataKeys": [ "string" ]
    },
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
struct create_index_t {
  std::string data_type;
  unsigned int dimension; /* 1 - 4096 */
  DistanceMetric distance_metric;
  std::string index_name;
  std::vector<std::string> non_filterable_metadata_keys;
  std::vector<filterable_metadata_key_t> filterable_metadata_keys;
  boost::optional<rgw::ARN> vector_bucket_arn;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

struct create_index_reply_t {
  std::string index_arn;

  void dump(ceph::Formatter* f) const;
};

/*
  {
    "vectorBucketName": "string"
  }
*/
struct create_vector_bucket_t {
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

struct create_vector_bucket_reply_t {
  std::string vector_bucket_arn;

  void dump(ceph::Formatter* f) const;
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
  }
*/
struct delete_index_t {
  boost::optional<rgw::ARN> index_arn;
  std::string index_name;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
struct delete_vector_bucket_t {
  boost::optional<rgw::ARN> vector_bucket_arn;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
struct delete_vector_bucket_policy_t {
  boost::optional<rgw::ARN> vector_bucket_arn;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

using VectorData = std::vector<float>;
/*
  {
    "distance": "float",
    "key": "string",
    "data": {"float32": ["float"]},
    "metadata": {}
  }
*/
struct vector_item_t {
  std::optional<float> distance;
  std::string key;
  std::optional<VectorData> data;
  std::string metadata; // JSON string

  void dump(ceph::Formatter* f) const;
};

struct validation_error_t {
  std::string path;
  std::string message;
};

inline constexpr size_t max_metadata_size = 40*1024;
inline constexpr size_t max_metadata_keys = 50;

// the vectors of a PutVectors request, as the arrow arrays that are written
// to the index. the arrays are filled directly from the payload of the request.
// the schema of the index is not known when the payload is parsed, so:
// - the values of all the vectors are held in one flat array, that is turned
//   into a list of vectors (without copying) once the dimension is known
// - the filterable metadata columns are extracted from the metadata array
// the vectors that follow a vector of a different dimension are not added to the arrays
struct put_vectors_data_t {
  std::shared_ptr<arrow::Array> keys;     // strings
  std::shared_ptr<arrow::Array> values;   // floats, "dimension" values per vector
  std::shared_ptr<arrow::Array> metadata; // JSON strings, null when there is no metadata
  // the number of vectors in the request
  size_t num_vectors = 0;
  // the number of vectors in the arrays
  size_t num_rows = 0;
  // the dimension of the first vector, all other vectors must match it
  size_t dimension = 0;
  // the index and dimension of the first vector that does not match
  std::optional<std::pair<size_t, size_t>> dimension_mismatch;
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string",
    "vectors": [
      {
        "key": "string",
        "data": {"float32": ["float"]},
        "metadata": {}
      }
    ]
  }
*/
struct put_vectors_t {
  boost::optional<rgw::ARN> index_arn;
  std::string index_name;
  std::string vector_bucket_name;
  put_vectors_data_t data;
};

// parse the JSON payload of a PutVectors request (implemented in rgw_s3vector_parse.cc).
// the payload has a fixed structure, anything else is rejected with -EINVAL.
// the parsing stops at the first invalid vector, with -EINVAL and a validation error.
// in this case, fields of the request that follow the vectors are not read.
// the number of vectors, and their dimension, are verified by put_vectors()
int parse_put_vectors(const DoutPrefixProvider* dpp, std::string_view payload, put_vectors_t& request,
    std::vector<validation_error_t>& errors);

// set the names of the index and its vector bucket from the fields of a
// request: either the ARN of the index, or the names of both.
// returns -EINVAL if they are invalid
int resolve_index_name(const DoutPrefixProvider* dpp, const std::string& str_arn,
    std::string& vector_bucket_name, std::string& index_name, boost::optional<rgw::ARN>& arn);

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
    "keys": ["string"],
    "returnData": boolean,
    "returnMetadata": boolean,
  }
*/
struct get_vectors_t {
  boost::optional<rgw::ARN> index_arn;
  std::string index_name;
  std::string vector_bucket_name;
  std::vector<std::string> keys;
  bool return_data = false;
  bool return_metadata = false;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectors": [vector_item_t]
  }
*/
struct get_vectors_reply_t {
  std::vector<vector_item_t> vectors;

  void dump(ceph::Formatter* f) const;
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string",
    "maxResults": number,
    "nextToken": "string",
    "returnData": boolean,
    "returnMetadata": boolean,
    "segmentCount": number,
    "segmentIndex": number
  }
*/
struct list_vectors_t {
  boost::optional<rgw::ARN> index_arn;
  std::string index_name;
  std::string vector_bucket_name;
  static constexpr unsigned int default_max_results = 500;
  unsigned int max_results = default_max_results;
  unsigned int offset = 0; // from nextToken
  bool return_data = false;
  bool return_metadata = false;
  unsigned int segment_count = 0;
  unsigned int segment_index = 0;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "nextToken": "string",
    "vectors": [vector_item_t]
  }
*/
struct list_vectors_reply_t {
  std::string next_token;
  std::vector<vector_item_t> vectors;

  void dump(ceph::Formatter* f) const;
};

/*
  {
    "maxResults": number,
    "nextToken": "string",
    "prefix": "string"
  }
*/
struct list_vector_buckets_t {
  static constexpr unsigned int default_max_results = 500;
  unsigned int max_results = default_max_results;
  std::string next_token;
  std::string prefix;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
struct get_vector_bucket_t {
  boost::optional<rgw::ARN> vector_bucket_arn;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
  }
*/
struct get_index_t {
  boost::optional<rgw::ARN> index_arn;
  std::string index_name;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "index": {
      "creationTime": number,
      "dataType": "string",
      "dimension": number,
      "distanceMetric": "string",
      "indexArn": "string",
      "indexName": "string",
      "metadataConfiguration": {
         "nonFilterableMetadataKeys": [ "string" ]
      },
      "vectorBucketName": "string"
    }
  }
 */
struct get_index_reply_t {
  unsigned int creation_time;
  std::string data_type;
  unsigned int dimension; /* 1 - 4096 */
  DistanceMetric distance_metric;
  std::string index_arn;
  std::string index_name;
  std::vector<std::string> non_filterable_metadata_keys;
  std::vector<filterable_metadata_key_t> filterable_metadata_keys;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
};

struct get_index_stats_t {
  std::string index_name;
  std::string vector_bucket_name;
  boost::optional<rgw::ARN> index_arn;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

struct get_index_stats_reply_t {
  size_t num_indexed_rows = 0;
  size_t num_unindexed_rows = 0;
  unsigned int num_index_segments = 0;

  void dump(ceph::Formatter* f) const;
};

int get_index_stats(const VectorBucketConfig<get_index_stats_t>& operation, rgw::sal::Driver* driver, const rgw::sal::User* user, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, get_index_stats_reply_t& reply);

/*
  {
    "maxResults": number,
    "nextToken": "string",
    "prefix": "string",
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
struct list_indexes_t {
  static constexpr unsigned int default_max_results = 500;
  unsigned int max_results = default_max_results;
  std::string next_token;
  std::string prefix;
  boost::optional<rgw::ARN> vector_bucket_arn;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
     "creationTime": number,
     "indexArn": "string",
     "indexName": "string",
     "vectorBucketName": "string"
  }
 */
struct index_summary_t {
  unsigned int creation_time;
  std::string index_arn;
  std::string index_name;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "indexes": [
      {
         "creationTime": number,
         "indexArn": "string",
         "indexName": "string",
         "vectorBucketName": "string"
      }
    ],
    "nextToken": "string"
  }
*/
struct list_indexes_reply_t {
  std::vector<index_summary_t> indexes;
  std::string next_token;

  void dump(ceph::Formatter* f) const;
};

/*
  {
    "policy": "string",
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
struct put_vector_bucket_policy_t {
  std::string policy;
  boost::optional<rgw::ARN> vector_bucket_arn;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
struct get_vector_bucket_policy_t {
  boost::optional<rgw::ARN> vector_bucket_arn;
  std::string vector_bucket_name;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
    "keys": ["string"],
  }
*/
struct delete_vectors_t {
  boost::optional<rgw::ARN> index_arn;
  std::string index_name;
  std::string vector_bucket_name;
  std::vector<std::string> keys;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
  {
    "filter": {},
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
    "queryVector": {"float32": [float]},
    "returnDistance": boolean,
    "returnMetadata": boolean,
    "topK": number,
    "postFiltering": boolean,
  }
*/
struct query_vectors_t {
  std::string filter;
  boost::optional<rgw::ARN> index_arn;
  std::string index_name;
  std::string vector_bucket_name;
  VectorData query_vector;
  bool return_distance = false;
  bool return_metadata = false;
  unsigned int top_k;
  bool post_filtering = false;
  bool explain_plan = false;
  bool explain_only = false;

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};

/*
{
  "distanceMetric": "string",
  "vectors": [vector_item_t]
}
*/

struct query_vectors_reply_t {
  DistanceMetric distance_metric;
  std::vector<vector_item_t> vectors;
  std::optional<std::string> query_plan;

  void dump(ceph::Formatter* f) const;
};

inline rgw::ARN index_arn(const std::string& zonegroup, const std::string& account, const std::string& vector_bucket_name, std::string_view index_name) {
  return rgw::ARN(rgw::Partition::aws,
      rgw::Service::s3vectors,
      zonegroup,
      account,
      fmt::format("bucket/{}/index/{}", vector_bucket_name, index_name)
    );
}

inline rgw::ARN vector_bucket_arn(const std::string& zonegroup, const std::string& account, const std::string& vector_bucket_name) {
  return rgw::ARN(rgw::Partition::aws,
      rgw::Service::s3vectors,
      zonegroup,
      account,
      fmt::format("bucket/{}", vector_bucket_name)
    );
}

// names of the internal columns of the index table. all of them start with an
// underscore, which is why a metadata key name may not start with one
inline constexpr const char* key_field = "_key";
inline constexpr const char* data_field = "_data";
inline constexpr const char* vector_index_name = "_data_idx";
inline constexpr const char* metadata_field = "_metadata";
inline constexpr const char* distance_field = "_distance";

// maximum length of a metadata key name declared at CreateIndex
inline constexpr size_t max_metadata_key_name_length = 63;

// existing and future internal columns (and only them) must start with underscore
inline constexpr char internal_column_prefix = '_';

inline bool is_internal_column(const std::string& name) {
  return name.starts_with(internal_column_prefix);
}

// a column name handed to datafusion is parsed as a SQL identifier, so an
// unquoted name is lowercased and stripped of its surrounding whitespace, and a
// name wrapped in quotes or backticks is unwrapped. in such a case the column
// names won't match the filter expression.
// this is needed only for filterable metadata keys. keys of the
// metadata JSON document are treated as string literals
inline std::string quote_column_name(const std::string& name) {
  std::string quoted;
  quoted.reserve(name.size() + 2);
  quoted += '"';
  for (const auto c : name) {
    // an interior double quote is escaped by doubling it
    if (c == '"') quoted += '"';
    quoted += c;
  }
  quoted += '"';
  return quoted;
}

// the result of validating a metadata key name: either valid, or the reason it
// is not. the reason is a string literal with no subject, so that the caller
// could prefix it with the name as it appears in its own context
using key_name_validation = tl::expected<void, std::string_view>;

inline key_name_validation invalid_key_name(std::string_view reason) {
  return tl::make_unexpected(reason);
}

// validate the name of a metadata key
inline key_name_validation validate_metadata_key_name(const std::string& name) {
  if (name.empty()) {
    return invalid_key_name("must not be empty");
  }
  if (is_internal_column(name)) {
    static_assert(internal_column_prefix == '_', "keep the message below in step with the prefix");
    return invalid_key_name("must not start with '_'");
  }
  if (name.find('.') != std::string::npos) {
    return invalid_key_name("must not contain '.'");
  }
  return {};
}

// validate the name of a metadata key that is declared at CreateIndex, in either
// filterableMetadataKeys or nonFilterableMetadataKeys
inline key_name_validation validate_declared_metadata_key_name(const std::string& name) {
  if (const auto result = validate_metadata_key_name(name); !result) {
    return result;
  }
  if (name.size() > max_metadata_key_name_length) {
    static_assert(max_metadata_key_name_length == 63, "keep the message below in step with the limit");
    return invalid_key_name("must not exceed 63 characters");
  }
  if (name.find('`') != std::string::npos) {
    return invalid_key_name("must not contain a backtick (`)");
  }
  return {};
}

int create_index(const VectorBucketConfig<create_index_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, std::vector<validation_error_t>& errors);
int create_vector_bucket(const VectorBucketConfig<create_vector_bucket_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y);
int delete_index(const VectorBucketConfig<delete_index_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y);
int remove_indexes(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver, const bucket_namespace_t& ns, const std::string& vector_bucket_name, bool delete_indexes, optional_yield y);
int delete_vector_bucket_policy(const delete_vector_bucket_policy_t& configuration, DoutPrefixProvider* dpp, optional_yield y);
int put_vectors(const VectorBucketConfig<put_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, std::vector<validation_error_t>& errors);
int get_vectors(const VectorBucketConfig<get_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, get_vectors_reply_t& reply);
int list_vectors(const VectorBucketConfig<list_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, list_vectors_reply_t& reply);
int get_index(const VectorBucketConfig<get_index_t>& operation, const std::string& region, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, get_index_reply_t& reply);
int list_indexes(const VectorBucketConfig<list_indexes_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, list_indexes_reply_t& reply);
int put_vector_bucket_policy(const put_vector_bucket_policy_t& configuration, DoutPrefixProvider* dpp, optional_yield y);
int get_vector_bucket_policy(const get_vector_bucket_policy_t& configuration, DoutPrefixProvider* dpp, optional_yield y);
int delete_vectors(const VectorBucketConfig<delete_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y);
int query_vectors(const VectorBucketConfig<query_vectors_t>& operation, std::optional<JSONParser>& filter, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, query_vectors_reply_t& reply, std::vector<validation_error_t>& errors);


// utility functions used by the background manager
LanceDBConnection* connect(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver, const bucket_namespace_t& ns, const std::string& vector_bucket_name, const BackendConfig& backend_config, int& result);
LanceDBTable* open_table(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver, const bucket_namespace_t& ns, const std::string& vector_bucket_name, const std::string& index_name, int& result);
DistanceMetric get_distance_metric(const LanceDBTable* table, DoutPrefixProvider* dpp);
LanceDBDistanceType to_lancedb_distance(DistanceMetric metric);
// Extract the vector dimension from the table's Arrow schema (used for memory estimation).
int get_vector_dimension(const std::string& index_name, LanceDBTable* table, DoutPrefixProvider* dpp, unsigned int& dimension);

}

