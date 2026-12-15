// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "gtest/gtest.h"
#include "rgw_s3vector.h"
#include "rgw_s3vector_filter.h"
#include "rgw_sal_filter.h"
#include "common/ceph_json.h"
#include "common/dout.h"
#include "lancedb.h"
#include "global/global_init.h"
#include "common/ceph_argparse.h"
#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/spawn.hpp>
#include <filesystem>
#include <map>

#define dout_subsys ceph_subsys_rgw

using namespace rgw::s3vector;

class S3VectorConnectionTest : public ::testing::Test {
protected:
  class Driver : public rgw::sal::FilterDriver {
  public:
    bool expect_yield = false;
    int reads = 0;
    int resumed = 0;

    Driver() : FilterDriver(nullptr) {}

    int load_vector_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
        std::unique_ptr<rgw::sal::VectorBucket>* bucket, optional_yield y) override {
      ++reads;
      EXPECT_EQ(expect_yield, bool(y));
      EXPECT_EQ("connection-test", b.name);
      EXPECT_EQ("tenant", b.tenant);
      if (y) {
        auto& yield = y.get_yield_context();
        boost::asio::post(yield.get_executor(), yield);
        ++resumed;
      }
      return -EACCES;
    }
  } driver;

  NoDoutPrefix dpp{g_ceph_context, dout_subsys};
  const bucket_namespace_t ns{"tenant", ""};
  std::string old_backend;
  std::string old_local_path;

  void SetUp() override {
    old_backend = g_ceph_context->_conf.get_val<std::string>("rgw_s3vector_backend");
    old_local_path = g_ceph_context->_conf.get_val<std::string>("rgw_s3vector_local_path");
    ASSERT_EQ(0, g_ceph_context->_conf.set_val("rgw_s3vector_backend", "rgw"));
    ASSERT_EQ(0, g_ceph_context->_conf.set_val("rgw_s3vector_local_path", ""));
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  void TearDown() override {
    g_ceph_context->_conf.set_val("rgw_s3vector_backend", old_backend.c_str());
    g_ceph_context->_conf.set_val("rgw_s3vector_local_path", old_local_path.c_str());
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  template<typename RestConfig>
  VectorBucketConfig<RestConfig> config() {
    VectorBucketConfig<RestConfig> value{};
    value.rest_config.vector_bucket_name = "connection-test";
    return value;
  }

};

// Yield coverage belongs to the shared metadata lookup and administrative
// cleanup path. REST execution consumes already resolved backend settings.
class S3VectorYieldTest : public S3VectorConnectionTest,
                          public ::testing::WithParamInterface<bool> {
protected:
  void SetUp() override {
    S3VectorConnectionTest::SetUp();
    driver.expect_yield = GetParam();
  }

  template<typename Operation>
  void check_operation(int expected_result, int expected_reads, Operation operation) {
    if (GetParam()) {
      boost::asio::io_context io;
      std::exception_ptr exception;
      boost::asio::spawn(io, [&](boost::asio::yield_context yield) {
        EXPECT_EQ(expected_result, operation(optional_yield{yield}));
      }, [&](std::exception_ptr e) { exception = e; });
      io.run();
      EXPECT_FALSE(exception);
      EXPECT_EQ(expected_reads, driver.resumed);
    } else {
      EXPECT_EQ(expected_result, operation(null_yield));
    }
    EXPECT_EQ(expected_reads, driver.reads);
  }
};

TEST_F(S3VectorConnectionTest, GetIndexRequiresResolvedBackend) {
  auto configuration = config<get_index_t>();
  get_index_reply_t reply;
  EXPECT_EQ(-EINVAL, get_index(configuration, "region", &driver, ns,
                     &dpp, null_yield, reply));
  EXPECT_EQ(0, driver.reads);
}

TEST_F(S3VectorConnectionTest, GetVectorsWithoutCachedSessionRequiresResolvedBackend) {
  auto configuration = config<get_vectors_t>();
  get_vectors_reply_t reply;
  EXPECT_EQ(-EINVAL, get_vectors(configuration, &driver, ns, &dpp, null_yield, reply));
  EXPECT_EQ(0, driver.reads);
}

TEST_F(S3VectorConnectionTest, CreateIndexRequiresResolvedBackend) {
  auto configuration = config<create_index_t>();
  std::vector<validation_error_t> errors;
  EXPECT_EQ(-EINVAL, create_index(configuration, &driver, ns, &dpp, null_yield, errors));
  EXPECT_EQ(0, driver.reads);
}

TEST_F(S3VectorConnectionTest, CreateVectorBucketRequiresResolvedBackend) {
  auto configuration = config<create_vector_bucket_t>();
  EXPECT_EQ(-EINVAL, create_vector_bucket(configuration, &driver, ns, &dpp, null_yield));
  EXPECT_EQ(0, driver.reads);
}

TEST_P(S3VectorYieldTest, RemoveIndexes) {
  check_operation(-EACCES, 1, [&](optional_yield y) {
    return remove_indexes(&dpp, &driver, ns, "connection-test", true, y);
  });
}

TEST_F(S3VectorConnectionTest, PutVectorsRequiresResolvedBackend) {
  auto configuration = config<put_vectors_t>();
  std::vector<validation_error_t> errors;
  EXPECT_EQ(-EINVAL, put_vectors(configuration, &driver, ns, &dpp, null_yield, errors));
  EXPECT_EQ(0, driver.reads);
}

TEST_P(S3VectorYieldTest, StorageModeLookupPropagatesYieldAndError) {
  StorageMode mode;
  check_operation(-EACCES, 1, [&](optional_yield y) {
    return get_bucket_storage_mode(&dpp, &driver, ns,
                                   "connection-test", mode, y);
  });
}

// A resolved local backend must be honored even though the current global
// setting says RGW. An empty local path fails before any FFI I/O or bucket read.
TEST_F(S3VectorConnectionTest, GetIndexUsesResolvedBackend) {
  auto configuration = config<get_index_t>();
  configuration.backend_config = BackendConfig{BackendType::LOCAL, StorageMode::VECTOR_BUCKET};
  get_index_reply_t reply;
  EXPECT_EQ(-EIO, get_index(configuration, "region", &driver, ns,
                     &dpp, null_yield, reply));
  EXPECT_EQ(0, driver.reads);
}

TEST_F(S3VectorConnectionTest, GetVectorsUsesResolvedBackend) {
  auto configuration = config<get_vectors_t>();
  configuration.backend_config = BackendConfig{BackendType::LOCAL, StorageMode::VECTOR_BUCKET};
  get_vectors_reply_t reply;
  EXPECT_EQ(-EIO, get_vectors(configuration, &driver, ns, &dpp, null_yield, reply));
  EXPECT_EQ(0, driver.reads);
}

TEST_F(S3VectorConnectionTest, ListVectorsUsesResolvedBackend) {
  auto configuration = config<list_vectors_t>();
  configuration.backend_config = BackendConfig{BackendType::LOCAL, StorageMode::VECTOR_BUCKET};
  list_vectors_reply_t reply;
  EXPECT_EQ(-EIO, list_vectors(configuration, &driver, ns, &dpp, null_yield, reply));
  EXPECT_EQ(0, driver.reads);
}

TEST_F(S3VectorConnectionTest, CreateVectorBucketUsesResolvedBackend) {
  auto configuration = config<create_vector_bucket_t>();
  configuration.backend_config = BackendConfig{BackendType::LOCAL, StorageMode::VECTOR_BUCKET};
  EXPECT_EQ(-EIO, create_vector_bucket(configuration, &driver, ns, &dpp, null_yield));
  EXPECT_EQ(0, driver.reads);
}

TEST_F(S3VectorConnectionTest, PutVectorsUsesResolvedBackend) {
  auto configuration = config<put_vectors_t>();
  configuration.backend_config = BackendConfig{BackendType::LOCAL, StorageMode::VECTOR_BUCKET};
  std::vector<validation_error_t> errors;
  ASSERT_EQ(0, parse_put_vectors(&dpp, R"({"vectorBucketName": "bucket", "indexName": "index",
    "vectors": [{"key": "k1", "data": {"float32": [1]}}]})", configuration.rest_config, errors));
  EXPECT_EQ(-EIO, put_vectors(configuration, &driver, ns, &dpp, null_yield, errors));
  EXPECT_EQ(0, driver.reads);
}

INSTANTIATE_TEST_SUITE_P(YieldingAndBlocking, S3VectorYieldTest,
                        ::testing::Bool());

class S3VectorStorageModeTest : public ::testing::TestWithParam<bool> {
protected:
  class Bucket : public rgw::sal::FilterBucket {
  public:
    rgw::sal::Attrs attrs;
    Bucket() : FilterBucket(nullptr) {}
    rgw::sal::Attrs& get_attrs() override { return attrs; }
  } bucket;
  NoDoutPrefix dpp{g_ceph_context, dout_subsys};
  bool old_default;

  void SetUp() override {
    old_default = g_ceph_context->_conf.get_val<bool>("rgw_s3vector_data_s3_bucket");
    ASSERT_EQ(0, g_ceph_context->_conf.set_val("rgw_s3vector_data_s3_bucket",
                                            GetParam() ? "true" : "false"));
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  void TearDown() override {
    g_ceph_context->_conf.set_val("rgw_s3vector_data_s3_bucket",
                                old_default ? "true" : "false");
    g_ceph_context->_conf.apply_changes(nullptr);
  }
};

TEST_P(S3VectorStorageModeTest, PersistedModeOverridesCreationDefault) {
  for (auto persisted : {StorageMode::VECTOR_BUCKET, StorageMode::S3_BUCKET}) {
    bufferlist value;
    value.append(to_string(persisted));
    bucket.attrs[RGW_ATTR_S3VECTOR_STORAGE] = std::move(value);
    StorageMode mode;
    ASSERT_EQ(0, get_bucket_storage_mode(&dpp, &bucket, mode));
    EXPECT_EQ(persisted, mode);
  }
}

TEST_P(S3VectorStorageModeTest, MissingBucketUsesCreationDefault) {
  StorageMode mode;
  ASSERT_EQ(0, get_bucket_storage_mode(&dpp, nullptr, mode));
  EXPECT_EQ(GetParam() ? StorageMode::S3_BUCKET : StorageMode::VECTOR_BUCKET,
            mode);
}

TEST_P(S3VectorStorageModeTest, MissingOrInvalidAttributeDoesNotUseDefault) {
  StorageMode mode;
  EXPECT_EQ(-EINVAL, get_bucket_storage_mode(&dpp, &bucket, mode));
  bucket.attrs[RGW_ATTR_S3VECTOR_STORAGE].append("invalid");
  EXPECT_EQ(-EINVAL, get_bucket_storage_mode(&dpp, &bucket, mode));
}

INSTANTIATE_TEST_SUITE_P(CreationDefaults, S3VectorStorageModeTest,
                        ::testing::Bool());

template<typename Configuration>
class S3VectorConfigurationTest : public ::testing::Test {};
using S3VectorConfigurations = ::testing::Types<
    create_index_t, create_vector_bucket_t, delete_index_t,
    delete_vector_bucket_t, get_vectors_t, list_vectors_t,
    get_index_t, list_indexes_t, delete_vectors_t, query_vectors_t,
    delete_vector_bucket_policy_t, list_vector_buckets_t, get_vector_bucket_t,
    put_vector_bucket_policy_t, get_vector_bucket_policy_t>;
TYPED_TEST_SUITE(S3VectorConfigurationTest, S3VectorConfigurations);

TYPED_TEST(S3VectorConfigurationTest, BackendSettingsAreSeparateFromRequest) {
  static_assert(!requires(TypeParam request) { request.storage_mode; });
  static_assert(!requires(TypeParam request) { request.backend_type; });
  static_assert(!requires(VectorBucketConfig<TypeParam> config, JSONObj* obj) {
    config.decode_json(obj);
  });
  // Client fields cannot supply or override the separately resolved backend.
  const std::string json = R"({
    "vectorBucketName": "configuration-test", "indexName": "index",
    "dataType": "float32", "dimension": 1, "distanceMetric": "cosine",
    "keys": ["key"], "vectors": [{"key": "key", "data": {"float32": [1]}}],
    "queryVector": {"float32": [1]}, "topK": 1, "policy": "{}",
    "storageMode": "s3_bucket", "storage_mode": "s3_bucket",
    "backend_type": "local",
    "backend_config": {"backend_type": "local", "storage_mode": "s3_bucket"}
  })";
  JSONParser parser;
  ASSERT_TRUE(parser.parse(json.c_str(), json.size()));
  VectorBucketConfig<TypeParam> configuration{};
  ASSERT_NO_THROW(decode_json_obj(configuration.rest_config, &parser));
  EXPECT_FALSE(configuration.backend_config.storage_mode);
  configuration.backend_config = BackendConfig{BackendType::RGW, StorageMode::VECTOR_BUCKET};
  ASSERT_NO_THROW(decode_json_obj(configuration.rest_config, &parser));
  ASSERT_TRUE(configuration.backend_config.storage_mode);
  EXPECT_EQ(BackendType::RGW, configuration.backend_config.backend_type);
  EXPECT_EQ(StorageMode::VECTOR_BUCKET, *configuration.backend_config.storage_mode);

  JSONFormatter formatter;
  configuration.rest_config.dump(&formatter);
  std::ostringstream output;
  formatter.flush(output);
  EXPECT_EQ(std::string::npos, output.str().find("storageMode"));
  EXPECT_EQ(std::string::npos, output.str().find("storage_mode"));
  EXPECT_EQ(std::string::npos, output.str().find("backend"));
}

// the payload of PutVectors is parsed directly into arrow arrays
class S3VectorPutVectorsParseTest : public ::testing::Test {
protected:
  NoDoutPrefix dpp{g_ceph_context, dout_subsys};
  // the validation errors of the last payload that was parsed
  std::vector<validation_error_t> errors;

  int parse(const std::string& json, put_vectors_t& request) {
    errors.clear();
    return parse_put_vectors(&dpp, json, request, errors);
  }

  int parse(const std::string& json) {
    put_vectors_t request;
    return parse(json, request);
  }

  // parse a request whose structure is valid
  put_vectors_data_t info(const std::string& vectors) {
    put_vectors_t request;
    const auto json = R"({"vectorBucketName": "bucket", "indexName": "index", "vectors": )" + vectors + "}";
    EXPECT_EQ(0, parse(json, request)) << json;
    return request.data;
  }

  // the parsing stops at the first invalid vector, with a validation error
  void expect_error(const std::string& vectors, const std::string& path) {
    put_vectors_t request;
    const auto json = R"({"vectorBucketName": "bucket", "indexName": "index", "vectors": )" + vectors + "}";
    EXPECT_EQ(-EINVAL, parse(json, request)) << vectors;
    ASSERT_EQ(1U, errors.size()) << vectors;
    EXPECT_EQ(path, errors[0].path) << vectors;
  }
};

TEST_F(S3VectorPutVectorsParseTest, Names) {
  put_vectors_t request;
  ASSERT_EQ(0, parse(R"({
    "vectorBucketName": "bucket", "indexName": "index",
    "vectors": [{"key": "k1", "data": {"float32": [1, 2.5, -3e-1]}}]
  })", request));
  EXPECT_EQ("bucket", request.vector_bucket_name);
  EXPECT_EQ("index", request.index_name);
  EXPECT_FALSE(request.index_arn);
  ASSERT_TRUE(request.data.keys);
  EXPECT_EQ(1, request.data.keys->length());
  EXPECT_EQ(3, request.data.values->length());
  EXPECT_EQ(1, request.data.metadata->null_count());

  // the fields may come in any order
  put_vectors_t by_arn;
  ASSERT_EQ(0, parse(R"({
    "vectors": [{"data": {"float32": [1]}, "key": "k1"}],
    "indexArn": "arn:aws:s3vectors:region:account:bucket/my-bucket/index/my-index"
  })", by_arn));
  EXPECT_EQ("my-bucket", by_arn.vector_bucket_name);
  EXPECT_EQ("my-index", by_arn.index_name);
  ASSERT_TRUE(by_arn.index_arn);
  EXPECT_EQ("account", by_arn.index_arn->account);

  const std::string vectors = R"("vectors": [{"key": "k1", "data": {"float32": [1]}}])";
  // no index
  EXPECT_EQ(-EINVAL, parse(R"({"vectorBucketName": "bucket", )" + vectors + "}"));
  // no vector bucket
  EXPECT_EQ(-EINVAL, parse(R"({"indexName": "index", )" + vectors + "}"));
  // both name and ARN
  EXPECT_EQ(-EINVAL, parse(R"({"indexName": "index", "vectorBucketName": "bucket",
    "indexArn": "arn:aws:s3vectors:region:account:bucket/my-bucket/index/my-index", )" + vectors + "}"));
  // invalid ARN
  EXPECT_EQ(-EINVAL, parse(R"({"indexArn": "arn:aws:s3vectors:region:account:my-bucket", )" + vectors + "}"));
  // name is too short
  EXPECT_EQ(-EINVAL, parse(R"({"indexName": "ix", "vectorBucketName": "bucket", )" + vectors + "}"));
}

TEST_F(S3VectorPutVectorsParseTest, Vectors) {
  auto result = info(R"([
    {"key": "k1", "data": {"float32": [1, 2, 3]}},
    {"key": "k\u0032", "data": {"float32": [4.5, 5e2, -6]}, "metadata": {"genre": "rock", "info": {"year": null}}},
    {"metadata": "{\"genre\": \"jazz\"}", "data": {"float32": [7, 8, 9]}, "key": "k3"},
    {"key": "k4", "data": {"float32": [7, 8, 9]}, "metadata": ""}
  ])");
  EXPECT_EQ(4U, result.num_vectors);
  EXPECT_EQ(4U, result.num_rows);
  EXPECT_EQ(3U, result.dimension);
  EXPECT_FALSE(result.dimension_mismatch);
  EXPECT_TRUE(errors.empty());
  // the arrays that are written to the index
  const auto& keys = static_cast<const arrow::StringArray&>(*result.keys);
  ASSERT_EQ(4, keys.length());
  EXPECT_EQ("k2", keys.GetView(1));
  const auto& values = static_cast<const arrow::FloatArray&>(*result.values);
  ASSERT_EQ(12, values.length());
  EXPECT_EQ(500, values.Value(4));
  const auto& metadata = static_cast<const arrow::StringArray&>(*result.metadata);
  ASSERT_EQ(4, metadata.length());
  EXPECT_TRUE(metadata.IsNull(0));
  EXPECT_EQ(R"({"genre": "rock", "info": {"year": null}})", metadata.GetView(1));
  EXPECT_EQ(R"({"genre": "jazz"})", metadata.GetView(2));
  EXPECT_TRUE(metadata.IsNull(3));

  // when a field is repeated, the last one is used
  result = info(R"([{"key": "k1", "key": "k2", "data": {"float32": [1]}, "data": {"float32": [2, 3], "float32": [4, 5, 6]},
    "metadata": {"a": 1}, "metadata": {"b": 2}}])");
  EXPECT_TRUE(errors.empty());
  EXPECT_EQ(1U, result.num_rows);
  EXPECT_EQ(3U, result.dimension);
  EXPECT_EQ("k2", static_cast<const arrow::StringArray&>(*result.keys).GetView(0));
  ASSERT_EQ(3, result.values->length());
  EXPECT_EQ(4, static_cast<const arrow::FloatArray&>(*result.values).Value(0));
  EXPECT_EQ(R"({"b": 2})", static_cast<const arrow::StringArray&>(*result.metadata).GetView(0));

  // conversion stops at the first vector of a different dimension
  result = info(R"([
    {"key": "k1", "data": {"float32": [1, 2, 3]}},
    {"key": "k2", "data": {"float32": [1, 2]}},
    {"key": "k3", "data": {"float32": [1, 2, 3, 4]}}
  ])");
  EXPECT_EQ(3U, result.num_vectors);
  EXPECT_EQ(1U, result.num_rows);
  EXPECT_EQ(3U, result.dimension);
  ASSERT_TRUE(result.dimension_mismatch);
  EXPECT_EQ(1U, result.dimension_mismatch->first);
  result = info(R"([
    {"key": "k1", "data": {"float32": [1, 2, 3]}},
    {"key": "k2", "data": {"float32": [1, 2, 3, 4]}}
  ])");
  ASSERT_TRUE(result.dimension_mismatch);
  EXPECT_EQ(1U, result.dimension_mismatch->first);
}

TEST_F(S3VectorPutVectorsParseTest, NoVectors) {
  // no vectors is not an error of the parsing
  const std::string names = R"({"vectorBucketName": "bucket", "indexName": "index")";
  put_vectors_t request;
  EXPECT_EQ(0, parse(names + "}", request));
  EXPECT_EQ(0U, request.data.num_vectors);
  EXPECT_TRUE(errors.empty());
  EXPECT_EQ(0, parse(names + R"(, "vectors": [])" + "}", request));
  EXPECT_EQ(0U, request.data.num_vectors);
  EXPECT_TRUE(errors.empty());
  // when the vectors are repeated, all of them are used
  const std::string vectors = R"(, "vectors": [{"key": "k1", "data": {"float32": [1]}}])";
  EXPECT_EQ(0, parse(names + vectors + vectors + "}", request));
  EXPECT_EQ(2U, request.data.num_vectors);
  EXPECT_EQ(2U, request.data.num_rows);
  EXPECT_TRUE(errors.empty());
}

TEST_F(S3VectorPutVectorsParseTest, MaxVectors) {
  const size_t max_vectors = g_ceph_context->_conf->rgw_s3vector_max_put_vectors;
  std::string vectors = "[";
  for (size_t i = 0; i <= max_vectors; ++i) {
    vectors += fmt::format(R"({}{{"key": "k{}", "data": {{"float32": [1]}}}})", i ? "," : "", i);
  }
  vectors += "]";
  // the vectors over the maximum are counted, and not converted
  const auto result = info(vectors);
  EXPECT_EQ(max_vectors + 1, result.num_vectors);
  EXPECT_EQ(max_vectors, result.num_rows);
}

TEST_F(S3VectorPutVectorsParseTest, InvalidVectors) {
  const std::string valid = R"({"key": "k1", "data": {"float32": [1, 2]}},)";
  expect_error("[" + valid + R"({"key": "", "data": {"float32": [1, 2]}}])", "vectors[1].key");
  // missing fields
  expect_error(R"([{}])", "vectors[0].key");
  expect_error("[" + valid + R"({"data": {"float32": [1, 2]}}])", "vectors[1].key");
  expect_error("[" + valid + R"({"key": "k2"}])", "vectors[1].data");
  expect_error("[" + valid + R"({"key": "k2", "data": {}}])", "vectors[1].data");
  expect_error(R"([{"key": "k1", "data": {"float32": []}}])", "vectors[0].data");
  // only the first error is reported
  expect_error(R"([{"key": "", "data": {"float32": []}}, {}])", "vectors[0].key");
  // malformed metadata that is passed as a string
  expect_error("[" + valid + R"({"key": "k2", "data": {"float32": [1, 2]}, "metadata": "{\"info\": {\"value\": \"missing end quote}}"}])",
      "vectors[1].metadata");
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": "{} trailing"}])", "vectors[0].metadata");
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": "{\"a\": tru}"}])", "vectors[0].metadata");
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": "{\"a\": {\"b\": [1 2]}}"}])", "vectors[0].metadata");
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": "[1]"}])", "vectors[0].metadata");
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": 5}])", "vectors[0].metadata");
  // null values, in both forms of the metadata. the vectors after the invalid one are skipped
  expect_error("[" + valid + R"({"key": "k2", "metadata": {"genre": "rock", "year": null}, "data": {"float32": [1, 2]}},)" + valid.substr(0, valid.size() - 1) + "]",
      "vectors[1].metadata.year");
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": "{\"color\": null}"}])", "vectors[0].metadata.color");
  // duplicate fields
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": {"color": "red", "color": "blue"}}])", "vectors[0].metadata.color");
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": "{\"color\": \"red\", \"color\": \"blue\"}"}])", "vectors[0].metadata.color");
  // invalid field name
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": {"": 1}}])", "vectors[0].metadata.");
  // too many fields. nested fields are not counted
  std::string fields;
  for (int i = 0; i < 50; ++i) {
    fields += fmt::format(R"({}"key-{}": {{"a": 1, "b": [1, 2]}})", i ? "," : "", i);
  }
  info(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": {)" + fields + "}}]");
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": {)" + fields + R"(, "one-more": 1}}])", "vectors[0].metadata");
  // metadata is too large
  expect_error(R"([{"key": "k2", "data": {"float32": [1, 2]}, "metadata": {"big": ")" + std::string(40*1024, 'x') + R"("}}])", "vectors[0].metadata");
}

TEST_F(S3VectorPutVectorsParseTest, InvalidStructure) {
  const std::string prefix = R"({"vectorBucketName": "bucket", "indexName": "index", "vectors": )";
  // a payload that is not valid JSON, or does not have the structure of the request, fails the parsing
  for (const std::string vectors : {
      // wrong types
      R"({})",
      R"("vectors")",
      R"([1])",
      R"([[]])",
      R"([{"key": 1, "data": {"float32": [1]}}])",
      R"([{"key": "k1", "data": [1]}])",
      R"([{"key": "k1", "data": {"float32": 1}}])",
      R"([{"key": "k1", "data": {"float32": ["1"]}}])",
      R"([{"key": "k1", "data": {"float32": [1, null]}}])",
      R"([{"key": "k1", "data": {"float32": [1e99]}}])",
      R"([{"key": "k1", "data": {"float32": [[1]]}}])",
      // unknown fields
      R"([{"key": "k1", "data": {"float64": [1]}}])",
      R"([{"key": "k1", "data": {"float32": [1]}, "other": 1}])",
      // malformed JSON
      R"([{"key": "k1", "data": {"float32": [1,]}}])",
      R"([{"key": "k1", "data": {"float32": [1 2]}}])",
      R"([{"key": "k1" "data": {"float32": [1]}}])",
      R"([{"key": "k1", "data": {"float32": [1]}, "other": {"a": }}])",
      R"([{"key": "k1", "data": {"other": [1}}])",
      R"([{"key": k1, "data": {"float32": [1]}}])",
      R"([{"key": "k1", "data": {"float32": [1]}, "metadata": {"a": }}])",
      R"([{"key": "k1", "data": {"float32": [1]}, "metadata": {"a": tru}}])",
      R"([{"key": "k1", "data": {"float32": [1]}, "metadata": {"a": {"b": [1 2]}}}])",
      R"([{"key": "k1", "data": {"float32": [1]}, "metadata": {"a": {"b": "missing end quote}}}])",
      R"([{"key": "k1", "data": {"float32": [1]}},])",
      R"([{"key": "k1", "data": {"float32": [1]}})",
      R"([{"key": "k1", "data": {"float32": [1]})",
      // a vector that is cut is not reported as an invalid one
      R"([{"key": "k1", "data": {"float32": [1]}}, {"key": "k2", "data": {"float32": [1, 2})",
      R"([{"key": "k1", "data": {"float32": [1]}}, {"data": {"float32": [1]}, "key": )",
    }) {
    EXPECT_EQ(-EINVAL, parse(prefix + vectors + "}")) << vectors;
  }
  // when the parsing fails after an invalid vector was found, the invalid vector is reported
  expect_error(R"([{"key": "", "data": {"float32": [1]}}, {"key": "k1", "data": {"float32": [1]}, "other": 1}])", "vectors[0].key");
  expect_error(R"([{"key": "", "data": {"float32": [1]}}, {"key": "k1", "data": {"float32": [1})", "vectors[0].key");
  expect_error(R"([{"key": "", "data": {"float32": [1]}})", "vectors[0].key");
  // the invalid vector is reported also when the names of the vector bucket and index follow the vectors
  EXPECT_EQ(-EINVAL, parse(R"({"vectors": [{"key": "", "data": {"float32": [1]}}], "vectorBucketName": "bucket", "indexName": "index"})"));
  ASSERT_EQ(1U, errors.size());
  EXPECT_EQ("vectors[0].key", errors[0].path);
  EXPECT_EQ(-EINVAL, parse(""));
  EXPECT_TRUE(errors.empty());
  // also outside of the vectors
  EXPECT_EQ(-EINVAL, parse(R"({"vectorBucketName": "bucket", "indexName": "index", "vectors": {"a": })"));
  EXPECT_EQ(-EINVAL, parse(R"({"vectorBucketName": "bucket", "indexName": "index", "other": [1,]})"));
  EXPECT_EQ(-EINVAL, parse("[]"));
  const std::string valid = prefix + R"([{"key": "k1", "data": {"float32": [1]}}])";
  EXPECT_EQ(0, parse(valid + "}"));
  EXPECT_EQ(-EINVAL, parse(valid + R"(, "other": 1})"));
  EXPECT_EQ(-EINVAL, parse(valid + R"(, "indexName": 1})"));
  EXPECT_EQ(-EINVAL, parse(valid + "} {}"));
  EXPECT_EQ(-EINVAL, parse(valid + "}}"));
  // the payload does not have to be null terminated
  const std::string payload = valid + "}";
  const std::string padded = payload + R"(, "other": 1})";
  put_vectors_t request;
  EXPECT_EQ(0, parse_put_vectors(&dpp, std::string_view(padded).substr(0, payload.size()), request, errors));
  EXPECT_EQ(1U, request.data.num_rows);
  EXPECT_EQ(-EINVAL, parse_put_vectors(&dpp, std::string_view(padded).substr(0, payload.size() - 1), request, errors));
}

// write the parsed vectors to an index of the local backend, and read them back
class S3VectorPutVectorsLocalTest : public ::testing::Test {
protected:
  rgw::sal::FilterDriver driver{nullptr};
  NoDoutPrefix dpp{g_ceph_context, dout_subsys};
  const bucket_namespace_t ns{"tenant", ""};
  const BackendConfig backend{BackendType::LOCAL, StorageMode::VECTOR_BUCKET};
  std::string old_local_path;
  std::string local_path;

  void SetUp() override {
    old_local_path = g_ceph_context->_conf.get_val<std::string>("rgw_s3vector_local_path");
    char path[] = "/tmp/unittest_rgw_s3vector.XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path));
    local_path = path;
    ASSERT_EQ(0, g_ceph_context->_conf.set_val("rgw_s3vector_local_path", local_path));
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  void TearDown() override {
    g_ceph_context->_conf.set_val("rgw_s3vector_local_path", old_local_path.c_str());
    g_ceph_context->_conf.apply_changes(nullptr);
    std::error_code ec;
    std::filesystem::remove_all(local_path, ec);
  }

  template<typename RestConfig>
  VectorBucketConfig<RestConfig> decode(const std::string& json) {
    VectorBucketConfig<RestConfig> configuration{};
    JSONParser parser;
    EXPECT_TRUE(parser.parse(json.c_str(), json.size()));
    decode_json_obj(configuration.rest_config, &parser);
    configuration.backend_config = backend;
    return configuration;
  }

  void create(const std::string& metadata_configuration = "") {
    ASSERT_EQ(0, create_vector_bucket(
          decode<create_vector_bucket_t>(R"({"vectorBucketName": "bucket"})"),
          &driver, ns, &dpp, null_yield));
    std::vector<validation_error_t> errors;
    ASSERT_EQ(0, create_index(
          decode<create_index_t>(R"({"vectorBucketName": "bucket", "indexName": "index",
            "dataType": "float32", "dimension": 3, "distanceMetric": "cosine")" + metadata_configuration + "}"),
          &driver, ns, &dpp, null_yield, errors));
  }

  int put(const std::string& vectors, std::vector<validation_error_t>& errors) {
    VectorBucketConfig<put_vectors_t> configuration{};
    const auto json = R"({"vectorBucketName": "bucket", "indexName": "index", "vectors": )" + vectors + "}";
    if (const int ret = parse_put_vectors(&dpp, json, configuration.rest_config, errors); ret < 0) {
      return ret;
    }
    configuration.backend_config = backend;
    return put_vectors(configuration, &driver, ns, &dpp, null_yield, errors);
  }

  int put(const std::string& vectors) {
    std::vector<validation_error_t> errors;
    const int ret = put(vectors, errors);
    EXPECT_TRUE(errors.empty());
    return ret;
  }

  void expect_error(const std::string& vectors, const std::string& path) {
    std::vector<validation_error_t> errors;
    EXPECT_EQ(-EINVAL, put(vectors, errors)) << vectors;
    ASSERT_EQ(1U, errors.size()) << vectors;
    EXPECT_EQ(path, errors[0].path) << vectors;
  }

  std::map<std::string, vector_item_t> get(const std::string& keys) {
    get_vectors_reply_t reply;
    EXPECT_EQ(0, get_vectors(
          decode<get_vectors_t>(R"({"vectorBucketName": "bucket", "indexName": "index",
            "returnData": true, "returnMetadata": true, "keys": )" + keys + "}"),
          &driver, ns, &dpp, null_yield, reply));
    std::map<std::string, vector_item_t> result;
    for (auto& vector : reply.vectors) {
      result[vector.key] = std::move(vector);
    }
    return result;
  }
};

TEST_F(S3VectorPutVectorsLocalTest, PutAndGet) {
  create();
  ASSERT_EQ(0, put(R"([
    {"key": "k1", "data": {"float32": [1, 2, 3]}},
    {"key": "k2", "data": {"float32": [4.5, 5e2, -6]}, "metadata": {"genre": "rock", "info": {"year": 1970}}},
    {"key": "k3", "data": {"float32": [7, 8, 9]}, "metadata": "{\"genre\": \"jazz\"}"}
  ])"));
  auto vectors = get(R"(["k1", "k2", "k3", "k4"])");
  ASSERT_EQ(3U, vectors.size());
  EXPECT_EQ(VectorData({1, 2, 3}), vectors["k1"].data);
  EXPECT_TRUE(vectors["k1"].metadata.empty());
  EXPECT_EQ(VectorData({4.5, 500, -6}), vectors["k2"].data);
  EXPECT_EQ(R"({"genre": "rock", "info": {"year": 1970}})", vectors["k2"].metadata);
  EXPECT_EQ(VectorData({7, 8, 9}), vectors["k3"].data);
  EXPECT_EQ(R"({"genre": "jazz"})", vectors["k3"].metadata);

  // existing vectors are updated
  ASSERT_EQ(0, put(R"([
    {"key": "k1", "data": {"float32": [3, 2, 1]}, "metadata": {"genre": "pop"}},
    {"key": "k4", "data": {"float32": [0, 0, 1]}}
  ])"));
  vectors = get(R"(["k1", "k2", "k3", "k4"])");
  ASSERT_EQ(4U, vectors.size());
  EXPECT_EQ(VectorData({3, 2, 1}), vectors["k1"].data);
  EXPECT_EQ(R"({"genre": "pop"})", vectors["k1"].metadata);
  EXPECT_EQ(VectorData({4.5, 500, -6}), vectors["k2"].data);
  EXPECT_EQ(VectorData({0, 0, 1}), vectors["k4"].data);
}

TEST_F(S3VectorPutVectorsLocalTest, InvalidVectors) {
  create();
  // none of the vectors match the dimension of the index
  expect_error(R"([{"key": "k1", "data": {"float32": [1, 2]}}, {"key": "k2", "data": {"float32": [1, 2]}}])",
      "vectors[0].data");
  // some of the vectors do not match the dimension of the index
  expect_error(R"([{"key": "k1", "data": {"float32": [1, 2, 3]}}, {"key": "k2", "data": {"float32": [1, 2]}}])",
      "vectors[1].data");
  expect_error(R"([{"key": "k1", "data": {"float32": [1, 2, 3]}}, {"key": "k2", "data": {"float32": [1, 2, 3, 4]}}])",
      "vectors[1].data");
  expect_error(R"([{"key": "k1", "data": {"float32": [1, 2, 3]}}, {"key": "k2", "data": {"float32": [1, 2, 3]}, "metadata": {"year": null}}])",
      "vectors[1].metadata.year");
  // missing fields
  expect_error(R"([{"key": "k1", "data": {"float32": [1, 2, 3]}}, {"data": {"float32": [1, 2, 3]}}])",
      "vectors[1].key");
  expect_error(R"([{"key": "k1", "data": {"float32": [1, 2, 3]}}, {"key": "k2"}])",
      "vectors[1].data");
  expect_error(R"([{"key": "k1"}])", "vectors[0].data");
  // no vectors
  expect_error(R"([])", "vectors");
  // too many vectors
  const size_t max_vectors = g_ceph_context->_conf->rgw_s3vector_max_put_vectors;
  std::string vectors = "[";
  for (size_t i = 0; i <= max_vectors; ++i) {
    vectors += fmt::format(R"({}{{"key": "k{}", "data": {{"float32": [1, 2, 3]}}}})", i ? "," : "", i);
  }
  expect_error(vectors + "]", "vectors");
  // nothing was written
  EXPECT_TRUE(get(R"(["k1", "k2", "k0"])").empty());
}

TEST_F(S3VectorPutVectorsLocalTest, FilterableMetadata) {
  create(R"(, "metadataConfiguration": {"filterableMetadataKeys": [
    {"name": "genre"}, {"name": "year", "type": "Number", "mustExist": true}, {"name": "tags", "type": "StringList"}]})");
  ASSERT_EQ(0, put(R"([
    {"key": "k1", "data": {"float32": [1, 2, 3]}, "metadata": {"genre": "rock", "year": 1970, "tags": ["a", "b"]}},
    {"key": "k2", "data": {"float32": [4, 5, 6]}, "metadata": "{\"year\": 1980, \"other\": true}"}
  ])"));
  auto vectors = get(R"(["k1", "k2"])");
  ASSERT_EQ(2U, vectors.size());
  EXPECT_EQ(VectorData({4, 5, 6}), vectors["k2"].data);
  // a required field is missing
  expect_error(R"([{"key": "k3", "data": {"float32": [1, 2, 3]}, "metadata": {"year": 1}}, {"key": "k4", "data": {"float32": [1, 2, 3]}}])",
      "vectors[1].metadata.year");
  expect_error(R"([{"key": "k3", "data": {"float32": [1, 2, 3]}, "metadata": {"genre": "rock"}}])",
      "vectors[0].metadata.year");
  // wrong types
  expect_error(R"([{"key": "k3", "data": {"float32": [1, 2, 3]}, "metadata": {"year": "abc"}}])",
      "vectors[0].metadata.year");
  expect_error(R"([{"key": "k3", "data": {"float32": [1, 2, 3]}, "metadata": {"year": 1, "tags": "a"}}])",
      "vectors[0].metadata.tags");
  EXPECT_TRUE(get(R"(["k3", "k4"])").empty());
}

class S3VectorFilterTest : public ::testing::Test {
protected:
  NoDoutPrefix no_dpp{g_ceph_context, dout_subsys};
  DoutPrefixProvider* dpp = &no_dpp;
  std::vector<rgw::s3vector::validation_error_t> errors;

  // parse a JSON string into a JSONParser and call build_filter_expr
  std::optional<FilterExprs> build(
      const std::string& json,
      const std::vector<filterable_metadata_key_t>& filterable_keys = {},
      const std::vector<std::string>& nonfilterable_keys = {}) {
    errors.clear();
    JSONParser parser;
    EXPECT_TRUE(parser.parse(json.c_str(), json.size()));
    return build_filter_expr(parser, filterable_keys, nonfilterable_keys, dpp, errors);
  }

  void free_exprs(FilterExprs& fe) {
    lancedb_expr_free(fe.column_expr);
    lancedb_expr_free(fe.json_expr);
  }
};

// ---- empty filter ----

TEST_F(S3VectorFilterTest, EmptyFilterMatchesAll) {
  // an empty filter has no conditions, so no expression is built and every vector matches
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

// ---- implicit $eq ----

TEST_F(S3VectorFilterTest, ImplicitEqOnColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre": "rock"})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, ImplicitEqOnJson) {
  auto result = build(R"({"color": "red"})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

// ---- explicit operators on columns ----

TEST_F(S3VectorFilterTest, ExplicitEqOnColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre": {"$eq": "rock"}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, NumericRangeOnColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"year", FilterableMetadataType::NUMBER, false}};
  auto result = build(R"({"year": {"$gt": 2019, "$lt": 2026}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, BooleanEqOnColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"active", FilterableMetadataType::BOOLEAN, false}};
  auto result = build(R"({"active": {"$eq": true}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

// ---- value conversion on columns ----
// the declared type of the column decides how the value is read, so the JSON type
// of the value in the filter does not have to match it

TEST_F(S3VectorFilterTest, QuotedNumberOnNumberColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"year", FilterableMetadataType::NUMBER, false}};
  auto result = build(R"({"year": {"$eq": "2021"}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, NumberOnStringColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre": {"$eq": 42}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, QuotedBooleanOnBooleanColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"active", FilterableMetadataType::BOOLEAN, false}};
  auto result = build(R"({"active": {"$eq": "true"}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

// ---- explicit operators on JSON metadata ----

TEST_F(S3VectorFilterTest, ExplicitEqOnJson) {
  auto result = build(R"({"color": {"$eq": "red"}})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, NumericRangeOnJson) {
  auto result = build(R"({"score": {"$gte": 0.5, "$lte": 1.0}})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, NotEqOnJson) {
  auto result = build(R"({"color": {"$ne": "blue"}})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

// ---- $exists ----

TEST_F(S3VectorFilterTest, ExistsOnNullableColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre": {"$exists": true}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, ExistsOnListColumn) {
  // $exists is the only operator supported on a list-type column
  std::vector<filterable_metadata_key_t> keys = {{"tags", FilterableMetadataType::STRING_LIST, false}};
  auto result = build(R"({"tags": {"$exists": true}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, ExistsTrueOnNonNullableColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"year", FilterableMetadataType::NUMBER, false}};
  auto result = build(R"({"year": {"$exists": true}})", keys);
  ASSERT_TRUE(result.has_value());
  // for non-nullable column, $exists returns a constant boolean expression
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, ExistsFalseOnNonNullableColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"year", FilterableMetadataType::NUMBER, false}};
  auto result = build(R"({"year": {"$exists": false}})", keys);
  ASSERT_TRUE(result.has_value());
  // for non-nullable column, $exists: false returns a constant false expression
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, ExistsOnJson) {
  auto result = build(R"({"color": {"$exists": true}})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, NotExistsOnJson) {
  auto result = build(R"({"color": {"$exists": false}})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, ExistsWithQuotedTrueRejected) {
  auto result = build(R"({"color": {"$exists": "true"}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ExistsWithNumberRejected) {
  auto result = build(R"({"color": {"$exists": 1}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ExistsWithEmptyValueRejected) {
  auto result = build(R"({"color": {"$exists": ""}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

// ---- $in / $nin ----

TEST_F(S3VectorFilterTest, InOnColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre": {"$in": ["rock", "jazz"]}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, NinOnColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre": {"$nin": ["pop"]}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, MixedTypesInListOnColumnAccepted) {
  // unlike a JSON metadata field, list elements of a column are converted to the
  // declared type of the column, so a mixed-type list is accepted
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre": {"$in": ["rock", 42]}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, QuotedNumbersInListOnColumnAccepted) {
  std::vector<filterable_metadata_key_t> keys = {{"year", FilterableMetadataType::NUMBER, false}};
  auto result = build(R"({"year": {"$in": ["2020", 2021]}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, InvalidNumberInListOnColumnRejected) {
  // a list element that cannot be converted to the column type is still rejected
  std::vector<filterable_metadata_key_t> keys = {{"year", FilterableMetadataType::NUMBER, false}};
  auto result = build(R"({"year": {"$in": [2020, "recent"]}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, InOnJson) {
  auto result = build(R"({"color": {"$in": ["red", "blue"]}})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, InNumericOnJson) {
  auto result = build(R"({"score": {"$in": [1, 2, 3]}})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

// ---- $and ----

TEST_F(S3VectorFilterTest, AndColumnsOnly) {
  std::vector<filterable_metadata_key_t> keys = {
    {"genre", FilterableMetadataType::STRING, false},
    {"year", FilterableMetadataType::NUMBER, false},
  };
  auto result = build(R"({"$and": [{"genre": "rock"}, {"year": {"$gt": 2020}}]})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, AndJsonOnly) {
  auto result = build(R"({"$and": [{"color": "red"}, {"size": {"$gt": 10}}]})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, AndMixedColumnAndJson) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"$and": [{"genre": "rock"}, {"color": "red"}]})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

// ---- implicit AND (top-level fields) ----

TEST_F(S3VectorFilterTest, ImplicitAndMixedColumnAndJson) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre": "rock", "color": "red"})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

// ---- $or ----

TEST_F(S3VectorFilterTest, OrColumnsOnly) {
  std::vector<filterable_metadata_key_t> keys = {
    {"genre", FilterableMetadataType::STRING, false},
    {"year", FilterableMetadataType::NUMBER, false},
  };
  auto result = build(R"({"$or": [{"genre": "rock"}, {"year": {"$gt": 2020}}]})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, OrJsonOnly) {
  auto result = build(R"({"$or": [{"color": "red"}, {"size": {"$gt": 10}}]})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, OrColumnsNestedInAndWithJson) {
  // $or is column-only, combined via top-level $and with a JSON field — valid
  std::vector<filterable_metadata_key_t> keys = {
    {"genre", FilterableMetadataType::STRING, false},
    {"year", FilterableMetadataType::NUMBER, false},
  };
  auto result = build(
      R"({"$and": [{"$or": [{"genre": "rock"}, {"year": {"$gt": 2020}}]}, {"color": "red"}]})",
      keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, OrJsonNestedInAndWithColumn) {
  // $or is JSON-only, combined via top-level $and with a column field — valid
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(
      R"({"$and": [{"$or": [{"color": "red"}, {"size": {"$gt": 10}}]}, {"genre": "rock"}]})",
      keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, OrInsideOrAllColumns) {
  // nested $or within $or, all column fields — valid
  std::vector<filterable_metadata_key_t> keys = {
    {"genre", FilterableMetadataType::STRING, false},
    {"year", FilterableMetadataType::NUMBER, false},
    {"active", FilterableMetadataType::BOOLEAN, false},
  };
  auto result = build(
      R"({"$or": [{"genre": "rock"}, {"$or": [{"year": {"$gt": 2020}}, {"active": true}]}]})",
      keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, OrInsideOrAllJson) {
  // nested $or within $or, all JSON fields — valid
  auto result = build(
      R"({"$or": [{"color": "red"}, {"$or": [{"size": {"$gt": 10}}, {"weight": 5}]}]})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

// ---- complex expressions ----

TEST_F(S3VectorFilterTest, MultipleOperatorsOnSameField) {
  std::vector<filterable_metadata_key_t> keys = {{"year", FilterableMetadataType::NUMBER, false}};
  auto result = build(R"({"year": {"$gte": 2000, "$lte": 2025}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, DeeplyNested) {
  // $and [ $or [ $and [ field, field ], field ], field ]
  // mixes column and JSON at different levels, all connected by $and at the top
  std::vector<filterable_metadata_key_t> keys = {
    {"genre", FilterableMetadataType::STRING, false},
    {"year", FilterableMetadataType::NUMBER, false},
  };
  auto result = build(
      R"({
        "$and": [
          {"$or": [
            {"$and": [
              {"genre": {"$in": ["rock", "jazz"]}},
              {"genre": {"$ne": "blues"}}
            ]},
            {"genre": {"$exists": true}}
          ]},
          {"year": {"$gte": 2000, "$lte": 2025}},
          {"color": {"$eq": "red"}}
        ]
      })",
      keys);
  ASSERT_TRUE(result.has_value());
  // genre and year go to column_expr, color goes to json_expr
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, AllSixComparisonOps) {
  // verify all comparison operators produce valid expressions on JSON fields
  for (const auto& op : {"$eq", "$ne", "$gt", "$gte", "$lt", "$lte"}) {
    std::string json = R"({"score": {")" + std::string(op) + R"(": 42}})";
    auto result = build(json);
    ASSERT_TRUE(result.has_value()) << "failed for operator " << op;
    EXPECT_NE(result->json_expr, nullptr) << "null expr for operator " << op;
    free_exprs(*result);
  }
}

// ---- error cases ----

TEST_F(S3VectorFilterTest, DotInFieldNameRejected) {
  // a metadata key may not contain a '.', so such a field could never be matched
  auto result = build(R"({"user.name": "alice"})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, DotInFieldNameOnColumnRejected) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre.name": {"$eq": "rock"}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, DotInFieldNameInsideLogicalRejected) {
  auto result = build(R"({"$and": [{"color": "red"}, {"user.name": "alice"}]})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, UnderscoreFieldNameRejected) {
  // a metadata key may not contain a '.', so such a field could never be matched
  auto result = build(R"({"_user": "alice"})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, UnderscoreFieldNameOnColumnRejected) {
  std::vector<filterable_metadata_key_t> keys = {{"_genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"_genre": {"$eq": "rock"}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, UnderscoreFieldNameInsideLogicalRejected) {
  auto result = build(R"({"$and": [{"color": "red"}, {"_user": "alice"}]})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}
TEST_F(S3VectorFilterTest, NonfilterableKeyRejected) {
  std::vector<std::string> nonfilterable = {"secret"};
  auto result = build(R"({"secret": "value"})", {}, nonfilterable);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, MixedOrRejected) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"$or": [{"genre": "rock"}, {"color": "red"}]})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, MixedOrNestedViaAndRejected) {
  // $or child is a $and that returns both column_expr and json_expr — makes $or mixed
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(
      R"({"$or": [{"genre": "rock"}, {"$and": [{"genre": "jazz"}, {"color": "blue"}]}]})",
      keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, MixedOrNestedViaOrRejected) {
  // outer $or has one column child and one nested $or with JSON — mix detected across children
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(
      R"({"$or": [{"genre": "rock"}, {"$or": [{"color": "red"}, {"color": "blue"}]}]})",
      keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, MixedOrDeeplyNestedRejected) {
  // mix appears 3 levels deep: $and -> $or -> $and produces mixed FilterExprs for the $or
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(
      R"({"$and": [{"$or": [{"genre": "rock"}, {"$and": [{"color": "red"}, {"genre": "jazz"}]}]}]})",
      keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, UnknownOperatorRejected) {
  auto result = build(R"({"color": {"$regex": "r.*"}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, EmptyOrArrayRejected) {
  auto result = build(R"({"$or": []})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, EmptyAndArrayRejected) {
  auto result = build(R"({"$and": []})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, InvalidBooleanValueRejected) {
  std::vector<filterable_metadata_key_t> keys = {{"active", FilterableMetadataType::BOOLEAN, false}};
  auto result = build(R"({"active": {"$eq": "yes"}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, InvalidNumberValueRejected) {
  std::vector<filterable_metadata_key_t> keys = {{"year", FilterableMetadataType::NUMBER, false}};
  auto result = build(R"({"year": {"$eq": "not_a_number"}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, OrWithObjectValueRejected) {
  // "$or" here is a field name, since its value is not an array of conditions.
  // the filter is rejected because an object is not a valid value for "$eq"
  auto result = build(R"({"$or": {"$eq": {"field": "value"}}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, OrWithScalarValueIsAFieldName) {
  // "$or" is a logical operator only when its value is an array of conditions.
  // with a scalar value it is a metadata key named "$or", matched with implicit
  // equality, so that such a key remains filterable
  auto result = build(R"({"$or": "value"})");
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, OrWithScalarArrayRejected) {
  auto result = build(R"({"$or": [1, 2, 3]})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, AndWithObjectValueRejected) {
  auto result = build(R"({"$and": {"genre": "rock"}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, AndWithScalarValueIsAFieldName) {
  auto result = build(R"({"$and": 42})");
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, InWithObjectValueRejected) {
  auto result = build(R"({"color": {"$in": {"field": "value"}}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, InWithScalarValueRejected) {
  auto result = build(R"({"color": {"$in": "red"}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, NinWithObjectValueRejected) {
  auto result = build(R"({"color": {"$nin": {"field": "value"}}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, EmptyInListRejected) {
  auto result = build(R"({"color": {"$in": []}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, MixedTypesInListRejected) {
  auto result = build(R"({"color": {"$in": ["red", 42]}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, NullImplicitEqRejected) {
  auto result = build(R"({"color": null})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, NullExplicitEqRejected) {
  auto result = build(R"({"color": {"$eq": null}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, NullNeRejected) {
  auto result = build(R"({"color": {"$ne": null}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, NullInListElementRejected) {
  auto result = build(R"({"color": {"$in": [null, "red"]}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, NullGtRejected) {
  auto result = build(R"({"score": {"$gt": null}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ListTypeFilteringRejected) {
  std::vector<filterable_metadata_key_t> keys = {{"tags", FilterableMetadataType::STRING_LIST, false}};
  auto result = build(R"({"tags": {"$eq": "foo"}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ListTypeInListRejected) {
  // $in goes through a different path than the comparison operators, and is
  // rejected on a list-type column as well
  std::vector<filterable_metadata_key_t> keys = {{"tags", FilterableMetadataType::STRING_LIST, false}};
  auto result = build(R"({"tags": {"$in": ["live", "remaster"]}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ArrayValueInJsonEqRejected) {
  // array value in $eq on a JSON field — not supported yet
  auto result = build(R"({"tags": {"$eq": ["a", "b"]}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ImplicitEqWithArrayRejected) {
  // implicit equality with an array value is not permitted
  auto result = build(R"({"tags": ["a", "b"]})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ImplicitEqWithArrayOnColumnRejected) {
  std::vector<filterable_metadata_key_t> keys = {{"genre", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"genre": ["rock", "jazz"]})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ObjectValueInJsonEqRejected) {
  // object value rejected by infer_value_type
  auto result = build(R"({"color": {"$eq": {"nested": "value"}}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ObjectValueInJsonNeRejected) {
  auto result = build(R"({"color": {"$ne": {"nested": "value"}}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ObjectValueInJsonInListRejected) {
  auto result = build(R"({"color": {"$in": [{"nested": "value"}]}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ObjectValueOnEveryColumnTypeRejected) {
  // the check comes before the column type is looked at
  for (const auto type : {FilterableMetadataType::STRING, FilterableMetadataType::NUMBER,
                          FilterableMetadataType::BOOLEAN}) {
    const std::vector<filterable_metadata_key_t> keys = {{"f", type, false}};
    for (const auto op : {"$eq", "$ne", "$gt", "$gte", "$lt", "$lte"}) {
      auto result = build(fmt::format(R"({{"f": {{"{}": {{"nested": 1}}}}}})", op), keys);
      EXPECT_FALSE(result.has_value());
      EXPECT_FALSE(errors.empty());
    }
  }
}


// decode a QueryVectors request. "vectorBucketName", "indexName" and "topK"
// are always supplied, since they  are validated before "queryVector" is decoded
// and the tests below are about
static void decode_query(const std::string& query_vector, query_vectors_t& req) {
  const auto json = fmt::format(
      R"({{"vectorBucketName": "bkt", "indexName": "idx", "topK": 3, "queryVector": {}}})",
      query_vector);
  JSONParser parser;
  ASSERT_TRUE(parser.parse(json.c_str(), json.size()));
  req.decode_json(&parser);
}

TEST(S3VectorDecodeTest, QueryVectorValid) {
  query_vectors_t req;
  ASSERT_NO_THROW(decode_query(R"({"float32": [1.0, 2.0, 3.0]})", req));
  ASSERT_EQ(req.query_vector.size(), 3);
  EXPECT_FLOAT_EQ(req.query_vector[0], 1.0);
  EXPECT_FLOAT_EQ(req.query_vector[2], 3.0);
}

// an empty "queryVector" object leaves the "float32" lookup at the end
// iterator, which used to be dereferenced unconditionally
TEST(S3VectorDecodeTest, QueryVectorMissingFloat32) {
  query_vectors_t req;
  EXPECT_THROW(decode_query("{}", req), JSONDecoder::err);
}

TEST(S3VectorDecodeTest, QueryVectorFloat32NotAnArray) {
  query_vectors_t req;
  EXPECT_THROW(decode_query(R"({"float32": 5})", req), JSONDecoder::err);
}

TEST(S3VectorDecodeTest, QueryVectorEmptyArray) {
  query_vectors_t req;
  EXPECT_THROW(decode_query(R"({"float32": []})", req), JSONDecoder::err);
}

TEST(S3VectorDecodeTest, QueryVectorNonNumericElement) {
  query_vectors_t req;
  EXPECT_THROW(decode_query(R"({"float32": ["abc"]})", req), JSONDecoder::err);
}

TEST(S3VectorDecodeTest, QueryVectorMissingAltogether) {
  query_vectors_t req;
  const std::string json = R"({"vectorBucketName": "bkt", "indexName": "idx", "topK": 3})";
  JSONParser parser;
  ASSERT_TRUE(parser.parse(json.c_str(), json.size()));
  EXPECT_THROW(req.decode_json(&parser), JSONDecoder::err);
}

// ---- metadata key name validation ----
//

TEST(S3VectorKeyNameTest, ValidNames) {
  for (const auto& name : {"genre", "underscore_is_ok", "my key", " genre ", "my-key",
                           "1genre", "select", "café", "日本語", "MyKey",
                           "$eq", "$and", "$or", "'genre'",
                           "my\"key", "\"genre\""}) {
    EXPECT_TRUE(validate_metadata_key_name(name)) << "name: " << name;
    EXPECT_TRUE(validate_declared_metadata_key_name(name)) << "name: " << name;
  }
}

TEST(S3VectorKeyNameTest, EmptyNameRejected) {
  EXPECT_FALSE(validate_metadata_key_name(""));
  EXPECT_FALSE(validate_declared_metadata_key_name(""));
}

TEST(S3VectorKeyNameTest, LengthValidation) {
  const auto too_long = std::string(max_metadata_key_name_length + 1, 'k');
  const auto longest = std::string(max_metadata_key_name_length, 'k');
  EXPECT_FALSE(validate_declared_metadata_key_name(too_long));
  EXPECT_TRUE(validate_metadata_key_name(too_long));
  EXPECT_TRUE(validate_declared_metadata_key_name(longest));
}

TEST(S3VectorKeyNameTest, UnderscorePrefixRejected) {
  for (const auto& name : {"_key", "_data", "_metadata", "_distance", "_", "_anything"}) {
    EXPECT_FALSE(validate_metadata_key_name(name)) << "name: " << name;
    EXPECT_FALSE(validate_declared_metadata_key_name(name)) << "name: " << name;
  }
}

TEST(S3VectorKeyNameTest, DotRejected) {
  EXPECT_FALSE(validate_metadata_key_name("user.name"));
  EXPECT_FALSE(validate_metadata_key_name("."));
  EXPECT_FALSE(validate_declared_metadata_key_name("user.name"));
  EXPECT_FALSE(validate_declared_metadata_key_name("."));
}

// a name holding a backtick is rejected only when declared at CreateIndex,
// since only a declared key may become a column, and lance fails to write a
// column whose name holds a backtick anywhere - wrapped, leading, trailing or
// inside. as a key of a metadata document the name is fine, since that is
// never a column
TEST(S3VectorKeyNameTest, BackticksRejectedForDeclaredNamesOnly) {
  for (const auto& name : {"`genre`", "``", "`my key`", "`a`b`",
                           "my`key", "`lead", "trail`", "`"}) {
    EXPECT_FALSE(validate_declared_metadata_key_name(name)) << "name: " << name;
    EXPECT_TRUE(validate_metadata_key_name(name)) << "name: " << name;
  }
  // the other quote characters are handled by quoting the column name in the
  // filter expression, and need no rule
  for (const auto& name : {"\"genre\"", "'genre'"}) {
    EXPECT_TRUE(validate_declared_metadata_key_name(name)) << "name: " << name;
  }
}

// ---- column name quoting ----

TEST(S3VectorColumnNameTest, QuoteColumnName) {
  EXPECT_EQ(quote_column_name("genre"), "\"genre\"");
  EXPECT_EQ(quote_column_name("Genre"), "\"Genre\"");
  EXPECT_EQ(quote_column_name("my key"), "\"my key\"");
  EXPECT_EQ(quote_column_name(" genre "), "\" genre \"");
  EXPECT_EQ(quote_column_name("`genre`"), "\"`genre`\"");
  EXPECT_EQ(quote_column_name("'genre'"), "\"'genre'\"");
  EXPECT_EQ(quote_column_name("ge`nre"), "\"ge`nre\"");
  EXPECT_EQ(quote_column_name("ge'nre"), "\"ge'nre\"");
  EXPECT_EQ(quote_column_name("'ge'nre'"), "\"'ge'nre'\"");
  EXPECT_EQ(quote_column_name("`ge`nre`"), "\"`ge`nre`\"");
  EXPECT_EQ(quote_column_name(""), "\"\"");
  // an interior double quote is escaped by doubling it
  EXPECT_EQ(quote_column_name("my\"key"), "\"my\"\"key\"");
  EXPECT_EQ(quote_column_name("\"genre\""), "\"\"\"genre\"\"\"");
}

// evaluate '<column> = "x"' over a single row batch whose only column is named
// <name> and holds "x". returns true if datafusion resolved the column
// reference against the schema and the row matched. this is what a filter on a
// filterable metadata key does at query time, minus the table
static bool column_filter_matches(const std::string& name, const std::string& expr_name) {
  auto schema = arrow::schema({arrow::field(name, arrow::utf8())});
  arrow::StringBuilder builder;
  EXPECT_TRUE(builder.Append("x").ok());
  std::shared_ptr<arrow::Array> array;
  EXPECT_TRUE(builder.Finish(&array).ok());
  const auto batch = arrow::RecordBatch::Make(schema, 1, {array});

  struct ArrowArray c_array = {};
  struct ArrowSchema c_schema = {};
  EXPECT_TRUE(arrow::ExportRecordBatch(*batch, &c_array, &c_schema).ok());

  auto* column = lancedb_expr_column(expr_name.c_str());
  auto* value = lancedb_expr_literal_string("x");
  auto* expr = lancedb_expr_binary(column, LANCEDB_BINARY_OP_EQ, value);

  struct ArrowArray* arrays[1] = {&c_array};
  bool* matches = nullptr;
  size_t count = 0;
  char* error_message = nullptr;
  const auto result = lancedb_json_matches(
      reinterpret_cast<FFI_ArrowArray**>(arrays),
      reinterpret_cast<FFI_ArrowSchema*>(&c_schema),
      1, expr, &matches, &count, &error_message);

  const bool matched = (result == LANCEDB_SUCCESS && count == 1 && matches[0]);
  lancedb_free_json_matches(matches);
  lancedb_free_string(error_message);
  if (c_array.release) c_array.release(&c_array);
  if (c_schema.release) c_schema.release(&c_schema);
  return matched;
}

TEST(S3VectorColumnNameTest, QuotingColumnNames) {
  // a name that parses as a SQL identifier is normalized: lowercased, stripped
  // of its surrounding whitespace, or unwrapped when it is quoted with '"' or
  // '`', which are the identifier quote characters of the dialect
  const auto names_that_must_be_quoted = {"Genre", "MyKey", " genre ", "\"genre\"",
                                          "`genre`"};
  for (const auto& name : names_that_must_be_quoted) {
    EXPECT_TRUE(column_filter_matches(name, quote_column_name(name))) << "name: " << name;
    // make sure that quoting is needed
    EXPECT_FALSE(column_filter_matches(name, name)) << "name: " << name;
  }
  // a name that does not parse as an identifier is used as it is. note that a
  // single quote never delimits an identifier, only a string literal, so a name
  // wrapped in single quotes belongs here and not above
  const auto other_names = {"my key", "my\"key", "my'key", "'genre'", "café",
                            "日本語", "my-key", "1genre", "select", "$or"};
  for (const auto& name : other_names) {
    // make sure that quoting does not break names
    EXPECT_TRUE(column_filter_matches(name, quote_column_name(name))) << "name: " << name;
    // make sure that quoting is not needed
    EXPECT_TRUE(column_filter_matches(name, name)) << "name: " << name;
  }
}

// ---- metadata keys named after a filter operator ----
//
// "$and" and "$or" are logical operators only when their value is an array of
// conditions. every other name at a field position is a metadata key name, so
// that a key named after an operator stays filterable

TEST_F(S3VectorFilterTest, EveryOperatorNameWorksAsAFieldName) {
  for (const auto& name : {"$eq", "$ne", "$gt", "$gte", "$lt", "$lte",
                           "$in", "$nin", "$exists", "$and", "$or"}) {
    auto result = build(fmt::format(R"({{"{}": "example"}})", name));
    ASSERT_TRUE(result.has_value()) << "name: " << name;
    EXPECT_NE(result->json_expr, nullptr) << "name: " << name;
    EXPECT_TRUE(errors.empty());
    free_exprs(*result);
  }
}

TEST_F(S3VectorFilterTest, OperatorNameAsAFilterableColumn) {
  std::vector<filterable_metadata_key_t> keys = {{"$or", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"$or": {"$eq": "example"}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, MixedOperatorAndFieldName) {
  // the same name in both roles in one filter: the outer "$or" takes an array
  // so it is the operator, the inner one takes an object so it is a field name
  auto result = build(R"({"$or": [{"$or": {"$eq": "example"}}, {"color": "red"}]})");
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->json_expr, nullptr);
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, SameOperatorAndFieldName) {
  // outer "$eq" is field name and inner "$eq" is operator
  auto result = build(R"({"$eq": {"$eq": "example"}})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, DifferentOperatorAndFieldName) {
  // "$eq" is the field name and "$ne" is the operator
  auto result = build(R"({"$eq": {"$ne": "example"}})");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->column_expr, nullptr);
  EXPECT_NE(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, ObjectValueForAnOperatorRejected) {
  // the value of an operator (inner "$eq") must be a scalar
  // in this case it is an object and therefore rejected
  auto result = build(R"({"$eq": {"$eq": {"$ne": "example"}}})");
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, SameOperatorAndColumnName) {
  // the same, on a filterable metadata key named "$eq"
  const std::vector<filterable_metadata_key_t> keys = {{"$eq", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"$eq": {"$eq": "example"}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);

  // a different operator on the same column
  result = build(R"({"$eq": {"$ne": "example"}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, ObjectValueForAnOperatorOnColumnRejected) {
  const std::vector<filterable_metadata_key_t> keys = {{"$eq", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"$eq": {"$eq": {"$ne": "example"}}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ArrayValueForAnOperatorOnColumnRejected) {
  const std::vector<filterable_metadata_key_t> keys = {{"$in", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"$in": {"$eq": ["rock", "jazz"]}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

TEST_F(S3VectorFilterTest, ElementInListOnColumn) {
  // "$in" as the name of a filterable column, with the "$in" operator applied to it
  const std::vector<filterable_metadata_key_t> keys = {{"$in", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"$in": {"$in": ["rock", "pop"]}})", keys);
  ASSERT_TRUE(result.has_value());
  EXPECT_NE(result->column_expr, nullptr);
  EXPECT_EQ(result->json_expr, nullptr);
  EXPECT_TRUE(errors.empty());
  free_exprs(*result);
}

TEST_F(S3VectorFilterTest, ObjectElementInListOnColumnRejected) {
  const std::vector<filterable_metadata_key_t> keys = {{"$in", FilterableMetadataType::STRING, false}};
  auto result = build(R"({"$in": {"$in": ["rock", {"nested": "value"}]}})", keys);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(errors.empty());
}

int main(int argc, char** argv) {
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                          CODE_ENVIRONMENT_UTILITY,
                          CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
