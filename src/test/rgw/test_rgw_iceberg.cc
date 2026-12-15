// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <algorithm>
#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/split.h"
#include "global/global_context.h"
#include "rgw/iceberg/rgw_iceberg_auth.h"
#include "rgw_iceberg_ffi.h"
#include "rgw/iceberg/rgw_iceberg_io.h"
#include "rgw/iceberg/rgw_iceberg_types.h"
#include "rgw/iceberg/rgw_s3tables_rest.h"
#include "rgw/rgw_auth.h"
#include "rgw/rgw_iam_policy.h"

using namespace rgw::iceberg;

namespace {

class DummyIdentity : public rgw::auth::Identity {
  rgw_owner owner_;
  rgw::ARN caller_arn_;
  bool root_;
  std::string tenant_;
  std::optional<RGWAccountInfo> account_;

public:
  DummyIdentity(rgw_owner owner, rgw::ARN arn, bool root, std::string tenant,
                std::optional<RGWAccountInfo> acct)
      : owner_(std::move(owner)),
        caller_arn_(std::move(arn)),
        root_(root),
        tenant_(std::move(tenant)),
        account_(std::move(acct)) {}

  ACLOwner get_aclowner() const override { return ACLOwner(owner_); }
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider*, const aclspec_t&) const override {
    return 0;
  }
  bool is_admin() const override { return false; }
  bool is_owner_of(const rgw_owner& o) const override { return o == owner_; }
  bool is_root() const override { return root_; }
  uint32_t get_perm_mask() const override { return RGW_PERM_FULL_CONTROL; }
  void to_str(std::ostream& out) const override { out << caller_arn_.to_string(); }
  bool is_identity(const rgw::auth::Principal& p) const override {
    if (p.is_wildcard()) return true;
    if (p.is_account() && account_) return p.get_account() == account_->id;
    if (p.is_user() && account_) {
      return p.get_account() == account_->id &&
             caller_arn_.resource == std::string("user/") + std::string(p.get_id());
    }
    return false;
  }
  uint32_t get_identity_type() const override { return root_ ? TYPE_ROOT : TYPE_RGW; }
  std::optional<rgw::ARN> get_caller_identity() const override { return caller_arn_; }
  std::string get_acct_name() const override { return account_ ? account_->name : ""; }
  std::string get_subuser() const override { return ""; }
  const std::string& get_tenant() const override { return tenant_; }
  const std::optional<RGWAccountInfo>& get_account() const override { return account_; }
};

} // anonymous namespace

TEST(IcebergTypes, RecordEncodeDecodeRoundTrip) {
  {
    TableBucketRecord in;
    in.table_bucket_uuid = "11111111-2222-3333-4444-555555555555";
    in.name = "analytics-prod";
    in.account_id = "RGW12345678901234567";
    in.tenant = "";
    in.owner = rgw_account_id("RGW12345678901234567");
    in.backing_bucket_name = "s3t-11111111-2222-3333-4444-555555555555";
    in.arn = "arn:aws:s3tables:us-east-1:RGW12345678901234567:bucket/analytics-prod";
    in.policy_json = R"({"Version":"2012-10-17","Statement":[]})";
    in.created_at_ms = 1797000000000ULL;
    in.updated_at_ms = 1797000001000ULL;

    std::string raw = serialize_record(in);
    TableBucketRecord out;
    ASSERT_TRUE(deserialize_record(raw, out));
    EXPECT_EQ(out.table_bucket_uuid, in.table_bucket_uuid);
    EXPECT_EQ(out.name, in.name);
    EXPECT_EQ(out.owner, in.owner);
    EXPECT_EQ(out.backing_bucket_name, in.backing_bucket_name);
    EXPECT_EQ(out.policy_json, in.policy_json);
    EXPECT_EQ(out.created_at_ms, in.created_at_ms);
  }
  {
    // Also verify legacy rgw_user owner variant round-trip.
    TableBucketRecord in;
    in.name = "legacy-tb";
    in.owner = rgw_user("tenant1", "alice");
    std::string raw = serialize_record(in);
    TableBucketRecord out;
    ASSERT_TRUE(deserialize_record(raw, out));
    EXPECT_EQ(out.owner, in.owner);
  }
  {
    NamespaceRecord ns;
    ns.levels = {"sales", "2026"};
    ns.namespace_id = "ns-uuid-1234";
    ns.table_bucket_uuid = "tb-uuid-5678";
    ns.owner_account_id = "RGW12345678901234567";
    ns.properties["env"] = "prod";
    ns.created_at_ms = 1797000000000ULL;
    ns.updated_at_ms = 1797000001000ULL;

    std::string raw = serialize_record(ns);
    NamespaceRecord out;
    ASSERT_TRUE(deserialize_record(raw, out));
    EXPECT_EQ(out.levels, ns.levels);
    EXPECT_EQ(out.namespace_id, ns.namespace_id);
    EXPECT_EQ(out.table_bucket_uuid, ns.table_bucket_uuid);
    EXPECT_EQ(out.properties["env"], "prod");
  }
  {
    EntityRecord ent;
    ent.kind = EntityKind::VIEW; // Verify forward-compatible kind serialization
    ent.table_uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    ent.table_arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/tb/table/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    ent.warehouse_location = "s3://s3t-tb/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    ent.metadata_location = "s3://s3t-tb/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee/metadata/00000-x.metadata.json";
    ent.version_token = "deadbeef";
    ent.format_version = 2;
    ent.commit_seq = 42;
    ent.namespace_id = "ns-uuid-1234";
    ent.table_bucket_uuid = "tb-uuid-5678";

    std::string raw = serialize_record(ent);
    EntityRecord out;
    ASSERT_TRUE(deserialize_record(raw, out));
    EXPECT_EQ(out.kind, EntityKind::VIEW);
    EXPECT_EQ(out.table_uuid, ent.table_uuid);
    EXPECT_EQ(out.version_token, ent.version_token);
    EXPECT_EQ(out.commit_seq, 42U);
    EXPECT_EQ(out.namespace_id, ent.namespace_id);
    EXPECT_EQ(out.table_bucket_uuid, ent.table_bucket_uuid);
  }
  {
    GcState gs{987654321ULL, 1797000000000ULL, 1234ULL, 56ULL};
    std::string raw = serialize_record(gs);
    GcState out;
    ASSERT_TRUE(deserialize_record(raw, out));
    EXPECT_EQ(out.safe_point_ts, gs.safe_point_ts);
    EXPECT_EQ(out.total_versions_removed, gs.total_versions_removed);
    EXPECT_EQ(out.last_objects_scanned, gs.last_objects_scanned);
  }
}

TEST(IcebergTypes, ValidationAndArnParsing) {
  EXPECT_TRUE(validate_table_bucket_name("analytics-1"));
  EXPECT_FALSE(validate_table_bucket_name("ab"));
  EXPECT_FALSE(validate_table_bucket_name("-bad"));
  EXPECT_FALSE(validate_table_bucket_name("BadUpper"));
  EXPECT_FALSE(validate_table_bucket_name("xn--reserved"));

  EXPECT_TRUE(validate_namespace_levels({"sales"}));
  EXPECT_TRUE(validate_namespace_levels({"sales", "2026", "q4"}));
  EXPECT_FALSE(validate_namespace_levels({}));
  EXPECT_FALSE(validate_namespace_levels({"bad/slash"}));
  EXPECT_FALSE(validate_namespace_levels({"bad\x1fsep"}));

  auto ns_key = namespace_key({"sales", "2026"});
  EXPECT_EQ(ns_key, std::string("n/sales\x1f") + "2026");
  auto ent_prefix = entity_prefix_for_namespace({"sales"});
  auto child_ent_key = entity_key({"sales", "2026"}, "orders");
  // Prefix scan for ["sales"] MUST NOT match entities in child namespace ["sales", "2026"]!
  EXPECT_FALSE(child_ent_key.starts_with(ent_prefix));
  EXPECT_TRUE(entity_key({"sales"}, "orders").starts_with(ent_prefix));

  auto parsed_tb = parse_s3tables_arn(
      "arn:aws:s3tables:us-east-1:RGW12345678901234567:bucket/my-tb");
  ASSERT_TRUE(parsed_tb);
  EXPECT_EQ(parsed_tb->region, "us-east-1");
  EXPECT_EQ(parsed_tb->account_id, "RGW12345678901234567");
  EXPECT_EQ(parsed_tb->bucket_name, "my-tb");
  EXPECT_FALSE(parsed_tb->table_uuid.has_value());

  auto parsed_tbl = parse_s3tables_arn(
      "arn:aws:s3tables:us-east-1:RGW12345678901234567:bucket/my-tb/table/11111111-2222-3333-4444-555555555555");
  ASSERT_TRUE(parsed_tbl);
  ASSERT_TRUE(parsed_tbl->table_uuid.has_value());
  EXPECT_EQ(*parsed_tbl->table_uuid, "11111111-2222-3333-4444-555555555555");

  EXPECT_FALSE(parse_s3tables_arn("arn:aws:s3:::regular-bucket").has_value());

  std::string b, k;
  ASSERT_TRUE(parse_s3_uri("s3://s3t-uuid/tbl-uuid/metadata/00000-a.metadata.json", b, k));
  EXPECT_EQ(b, "s3t-uuid");
  EXPECT_EQ(k, "tbl-uuid/metadata/00000-a.metadata.json");
}

TEST(IcebergTypes, PageTokenRoundTripAndTamperRejection) {
  PageToken in{12345678901234ULL, "e/sales/orders"};
  std::string tok = encode_page_token(in);
  EXPECT_FALSE(tok.empty());
  EXPECT_EQ(tok.find('+'), std::string::npos);
  EXPECT_EQ(tok.find('/'), std::string::npos);

  auto out = decode_page_token(tok);
  ASSERT_TRUE(out);
  EXPECT_EQ(out->read_ts, in.read_ts);
  EXPECT_EQ(out->last_key, in.last_key);

  EXPECT_FALSE(decode_page_token("!!!not-valid-base64!!!").has_value());
  EXPECT_FALSE(decode_page_token("").has_value());
}

TEST(IcebergTypes, UriSegmentDecodingPreservesEncodedSlash) {
  auto segs = split_and_decode_uri_segments(
      "/buckets/arn%3Aaws%3As3tables%3Aus-east-1%3Aacct1%3Abucket%2Fanalytics/policy?foo=bar");
  ASSERT_EQ(segs.size(), 3U);
  EXPECT_EQ(segs[0], "buckets");
  EXPECT_EQ(segs[1], "arn:aws:s3tables:us-east-1:acct1:bucket/analytics");
  EXPECT_EQ(segs[2], "policy");

  auto ice_segs = split_and_decode_uri_segments(
      "/iceberg/v1/arn%3Aaws%3As3tables%3Aus-east-1%3Aacct1%3Abucket%2Fanalytics/namespaces/sales%1F2026/tables/orders");
  ASSERT_EQ(ice_segs.size(), 7U);
  EXPECT_EQ(ice_segs[2], "arn:aws:s3tables:us-east-1:acct1:bucket/analytics");
  auto levels = decode_iceberg_namespace_segment(ice_segs[4]);
  ASSERT_EQ(levels.size(), 2U);
  EXPECT_EQ(levels[0], "sales");
  EXPECT_EQ(levels[1], "2026");
  EXPECT_EQ(ice_segs[6], "orders");
}

TEST(IcebergIo, MetadataJsonCacheLruEviction) {
  MetadataJsonCache cache(30);
  cache.put("k1", "0123456789"); // 12 bytes
  cache.put("k2", "abcdefghij"); // 12 bytes -> total 24
  EXPECT_TRUE(cache.get("k1").has_value()); // touches k1 -> k2 is LRU
  cache.put("k3", "ABCDEFGHIJ"); // 12 bytes -> total 36 > 30 -> evicts k2
  EXPECT_FALSE(cache.get("k2").has_value());
  EXPECT_TRUE(cache.get("k1").has_value());
  EXPECT_TRUE(cache.get("k3").has_value());
  cache.erase("k1");
  EXPECT_FALSE(cache.get("k1").has_value());
}

TEST(IcebergAuth, S3TablesPolicyConditionsAndCrossAccount) {
  auto cct = g_ceph_context;
  NoDoutPrefix dpp(cct, ceph_subsys_rgw);

  RGWAccountInfo acct_a;
  acct_a.id = "RGW11111111111111111";
  acct_a.name = "acct-a";

  // Same-account IAM user bob (not root)
  rgw::ARN bob_arn(rgw::Partition::aws, rgw::Service::iam, "", acct_a.id, "user/bob");
  DummyIdentity bob_id(acct_a.id, bob_arn, /*root=*/false, "", acct_a);

  CallerContext bob;
  bob.account_id = acct_a.id;
  bob.owner = acct_a.id;
  bob.has_account = true;
  bob.is_root = false;
  bob.identity = &bob_id;

  const std::string tb_policy = R"({
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Principal": {"AWS": "arn:aws:iam::RGW11111111111111111:user/bob"},
        "Action": ["s3tables:GetTable", "s3tables:GetTableData"],
        "Resource": "arn:aws:s3tables:us-east-1:RGW11111111111111111:bucket/analytics/table/*",
        "Condition": {
          "StringEquals": {"s3tables:namespace": "sales"},
          "StringLike": {"s3tables:tableName": "orders_*"}
        }
      }
    ]
  })";
  std::string perr;
  ASSERT_TRUE(validate_resource_policy_json(cct, acct_a.id, tb_policy, &perr)) << perr;
  EXPECT_FALSE(validate_resource_policy_json(cct, acct_a.id, "{not valid json"));

  S3TablesAuthRequest req;
  req.action = rgw::IAM::s3tablesGetTableData;
  req.resource_arn =
      "arn:aws:s3tables:us-east-1:RGW11111111111111111:bucket/analytics/table/11111111-2222-3333-4444-555555555555";
  req.resource_owner_account_id = acct_a.id;
  req.resource_owner = acct_a.id;
  req.ns_name = "sales";
  req.table_name = "orders_2026";
  req.table_bucket_policy_json = tb_policy;

  // Allowed when namespace + tableName match
  EXPECT_TRUE(authorize_s3tables(&dpp, cct, bob, req));

  // Denied for PutTableData
  req.action = rgw::IAM::s3tablesPutTableData;
  EXPECT_FALSE(authorize_s3tables(&dpp, cct, bob, req));

  // Denied for wrong namespace
  req.action = rgw::IAM::s3tablesGetTableData;
  req.ns_name = "hr";
  EXPECT_FALSE(authorize_s3tables(&dpp, cct, bob, req));

  // Explicit Deny in Table resource policy overrides Allow in Table Bucket policy
  req.ns_name = "sales";
  req.table_policy_json = R"({
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Deny",
        "Principal": {"AWS": "*"},
        "Action": "s3tables:GetTableData",
        "Resource": "*"
      }
    ]
  })";
  EXPECT_FALSE(authorize_s3tables(&dpp, cct, bob, req));
}

TEST(IcebergAuth, VendedTablePolicyPrefixScoping) {
  auto cct = g_ceph_context;
  std::string ro_pol = build_vended_table_policy_json("", "s3t-tb1", "tbl-uuid-99", false);
  std::string rw_pol = build_vended_table_policy_json("", "s3t-tb1", "tbl-uuid-99", true);

  rgw::IAM::Policy p_ro(cct, nullptr, ro_pol, false);
  rgw::IAM::Policy p_rw(cct, nullptr, rw_pol, false);

  rgw::IAM::Environment env;
  boost::optional<rgw::auth::Principal> princ;
  rgw::ARN inside_obj(rgw_bucket("", "s3t-tb1"), "tbl-uuid-99/data/part-0.parquet");
  rgw::ARN outside_obj(rgw_bucket("", "s3t-tb1"), "other-uuid/data/secret.parquet");

  // Read-only vended policy allows GetObject inside prefix, denies PutObject and outside prefix
  EXPECT_EQ(p_ro.eval(env, boost::none, rgw::IAM::s3GetObject, inside_obj, princ),
            rgw::IAM::Effect::Allow);
  EXPECT_EQ(p_ro.eval(env, boost::none, rgw::IAM::s3PutObject, inside_obj, princ),
            rgw::IAM::Effect::Pass);
  EXPECT_EQ(p_ro.eval(env, boost::none, rgw::IAM::s3GetObject, outside_obj, princ),
            rgw::IAM::Effect::Pass);

  // Read-write vended policy allows PutObject inside prefix, STILL denies outside prefix
  EXPECT_EQ(p_rw.eval(env, boost::none, rgw::IAM::s3PutObject, inside_obj, princ),
            rgw::IAM::Effect::Allow);
  EXPECT_EQ(p_rw.eval(env, boost::none, rgw::IAM::s3PutObject, outside_obj, princ),
            rgw::IAM::Effect::Pass);
}

TEST(IcebergAuth, FlightBearerTokenRoundTripAndTamperRejection) {
  auto cct = g_ceph_context;
  CallerContext caller;
  caller.account_id = "RGW12345678901234567";
  caller.tenant = "";
  caller.owner = rgw_account_id("RGW12345678901234567");
  caller.principal_arn = "arn:aws:iam::RGW12345678901234567:root";
  caller.is_root = true;
  caller.has_account = true;

  uint64_t exp = 0;
  std::string tok = mint_flight_bearer_token(cct, caller, 600, &exp);
  ASSERT_FALSE(tok.empty());

  auto claims = verify_flight_bearer_token(cct, tok);
  ASSERT_TRUE(claims);
  EXPECT_EQ(claims->account_id, caller.account_id);
  EXPECT_EQ(claims->principal_arn, caller.principal_arn);
  EXPECT_TRUE(claims->is_root);

  // Flip last character -> signature mismatch rejected
  std::string tampered = tok;
  tampered.back() = (tampered.back() == 'A') ? 'B' : 'A';
  EXPECT_FALSE(verify_flight_bearer_token(cct, tampered).has_value());
}

TEST(IcebergFfi, CreateCommitConflictFilterAndSummary) {
  const char* uuid = "11111111-2222-3333-4444-555555555555";
  const char* loc = "s3://s3t-bucket/11111111-2222-3333-4444-555555555555";
  const char* create_json = R"({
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
  })";

  RgwIcebergMetadataResult created{};
  ASSERT_EQ(rgw_iceberg_create_table_metadata(create_json, loc, uuid, 2, &created),
            RGW_ICEBERG_OK);
  ASSERT_NE(created.metadata_json, nullptr);
  EXPECT_STREQ(created.table_uuid, uuid);
  EXPECT_EQ(created.format_version, 2);

  // Verify summary parse
  RgwIcebergSummaryResult summary{};
  ASSERT_EQ(rgw_iceberg_parse_metadata_summary(created.metadata_json, &summary),
            RGW_ICEBERG_OK);
  EXPECT_STREQ(summary.table_uuid, uuid);
  EXPECT_STREQ(summary.location, loc);
  EXPECT_EQ(summary.format_version, 2);
  rgw_iceberg_free_summary_result(&summary);

  // Reject external set-location with 400
  RgwIcebergMetadataResult bad_loc{};
  EXPECT_EQ(rgw_iceberg_commit_table_updates(
                created.metadata_json, nullptr,
                R"({"requirements":[],"updates":[{"action":"set-location","location":"s3://attacker/stolen"}]})",
                loc, nullptr, &bad_loc),
            RGW_ICEBERG_ERR_BAD_REQUEST);
  rgw_iceberg_free_metadata_result(&bad_loc);

  // Reject wrong UUID requirement with 409 Conflict
  RgwIcebergMetadataResult conflict{};
  EXPECT_EQ(rgw_iceberg_commit_table_updates(
                created.metadata_json, nullptr,
                R"({"requirements":[{"type":"assert-table-uuid","uuid":"99999999-9999-9999-9999-999999999999"}],"updates":[]})",
                loc, nullptr, &conflict),
            RGW_ICEBERG_ERR_CONFLICT);
  rgw_iceberg_free_metadata_result(&conflict);

  rgw_iceberg_free_metadata_result(&created);
}

TEST(IcebergConfig, AllOptionsAccessibleWithExpectedTypes) {
  auto& conf = g_ceph_context->_conf;
  const auto apis = ceph::split(conf->rgw_enable_apis);
  EXPECT_NE(std::find(apis.begin(), apis.end(), "s3tables"), apis.end());
  EXPECT_EQ(conf.get_val<std::string>("rgw_iceberg_prefix"), "iceberg");
  EXPECT_EQ(conf.get_val<std::string>("rgw_iceberg_tso_domain"), "default");
  EXPECT_FALSE(conf.get_val<bool>("rgw_iceberg_embedded_tso"));
  EXPECT_EQ(conf.get_val<uint64_t>("rgw_iceberg_default_format_version"), 2U);
  EXPECT_GE(conf.get_val<uint64_t>("rgw_iceberg_commit_retries"), 1U);
  EXPECT_GE(conf.get_val<uint64_t>("rgw_iceberg_lock_ttl_ms"), 100U);
  EXPECT_GE(conf.get_val<uint64_t>("rgw_iceberg_max_concurrent"), 1U);
  EXPECT_GE(conf.get_val<uint64_t>("rgw_iceberg_page_size_max"), 1U);
  EXPECT_EQ(conf.get_val<uint64_t>("rgw_iceberg_gc_interval"), 300U);
  EXPECT_GE(conf.get_val<std::chrono::seconds>("rgw_iceberg_history_retention").count(), 60);
  EXPECT_GT(conf.get_val<uint64_t>("rgw_iceberg_metadata_cache_size"), 0U);
  EXPECT_GE(conf.get_val<uint64_t>("rgw_iceberg_credentials_duration"), 60U);
  EXPECT_FALSE(conf.get_val<std::string>("rgw_iceberg_signing_names").empty());
  EXPECT_GT(static_cast<uint64_t>(conf.get_val<Option::size_t>("rgw_iceberg_max_request_size")), 0U);
  EXPECT_GE(conf.get_val<std::chrono::seconds>("rgw_iceberg_txn_idle_timeout").count(), 5);
  EXPECT_TRUE(conf.get_val<std::string>("rgw_iceberg_flight_bind_addr").empty());
  EXPECT_TRUE(conf.get_val<std::string>("rgw_iceberg_flight_tls_cert").empty());
  EXPECT_TRUE(conf.get_val<std::string>("rgw_iceberg_flight_tls_key").empty());
}

TEST(IcebergCls, EntityRecordV3AndMaskingPolicyRecordRoundTrip) {
  EntityRecord ent;
  ent.kind = EntityKind::TABLE;
  ent.table_uuid = "uuid-cls-1";
  ent.table_arn = "arn:aws:s3tables:us-east-1:RGW111:bucket/b/table/uuid-cls-1";
  ent.cls_policy_json = R"({"version":1,"grants":[{"principal":"PUBLIC","effect":"DENY","field_ids":[4]}]})";

  const std::string enc = serialize_record(ent);
  EntityRecord dec;
  ASSERT_TRUE(deserialize_record(enc, dec));
  EXPECT_EQ(dec.table_uuid, ent.table_uuid);
  EXPECT_EQ(dec.cls_policy_json, ent.cls_policy_json);

  // Backwards-compat: v2 encoded EntityRecord decodes cleanly with empty cls_policy_json
  ceph::buffer::list v2bl;
  {
    ENCODE_START(2, 1, v2bl);
    uint8_t k = static_cast<uint8_t>(EntityKind::TABLE);
    encode(k, v2bl);
    encode(std::string("uuid-v2"), v2bl);
    encode(std::string("arn"), v2bl);
    encode(std::string("s3://b/u"), v2bl);
    encode(std::string("s3://b/u/m.json"), v2bl);
    encode(std::string(), v2bl);
    encode(std::string("vtok"), v2bl);
    encode(std::string("ICEBERG"), v2bl);
    encode(int32_t(2), v2bl);
    encode(std::string(), v2bl);
    encode(uint64_t(1), v2bl);
    encode(uint64_t(2), v2bl);
    encode(uint64_t(3), v2bl);
    encode(std::string("ns1"), v2bl);
    encode(std::string("tb1"), v2bl);
    ENCODE_FINISH(v2bl);
  }
  EntityRecord v2dec;
  ASSERT_TRUE(deserialize_record(v2bl.to_str(), v2dec));
  EXPECT_EQ(v2dec.table_uuid, "uuid-v2");
  EXPECT_TRUE(v2dec.cls_policy_json.empty());

  // MaskingPolicyRecord round-trip + key helper
  MaskingPolicyRecord mp;
  mp.ns_levels = {"hr"};
  mp.name = "mask_ssn";
  mp.param_name = "val";
  mp.param_type = "STRING";
  mp.return_type = "STRING";
  mp.body_expr = "CASE WHEN IS_ADMIN() THEN val ELSE '***' END";
  mp.created_by = "arn:aws:iam::RGW111:root";
  mp.created_at_ms = 100;
  mp.updated_at_ms = 200;

  MaskingPolicyRecord mp_dec;
  ASSERT_TRUE(deserialize_record(serialize_record(mp), mp_dec));
  EXPECT_EQ(mp_dec.ns_levels, mp.ns_levels);
  EXPECT_EQ(mp_dec.name, mp.name);
  EXPECT_EQ(mp_dec.body_expr, mp.body_expr);
  EXPECT_EQ(masking_policy_key({"hr"}, "mask_ssn"), "mp/hr/mask_ssn");
  EXPECT_EQ(masking_policy_key({}, "global_mask"), "mp//global_mask");
}

TEST(IcebergCls, FailClosedVendingCheckAndPrincipalMatching) {
  TableBucketRecord tb;
  tb.account_id = "RGW11111111111111111";
  tb.owner = rgw_account_id(tb.account_id);

  CallerContext root;
  root.account_id = tb.account_id;
  root.owner = tb.owner;
  root.has_account = true;
  root.is_root = true;
  root.principal_arn = "arn:aws:iam::RGW11111111111111111:root";

  CallerContext analyst;
  analyst.account_id = tb.account_id;
  analyst.owner = tb.owner;
  analyst.has_account = true;
  analyst.is_root = false;
  analyst.user_id = "analyst";
  analyst.principal_arn = "arn:aws:iam::RGW11111111111111111:user/analyst";

  EXPECT_TRUE(cls_principal_matches("*", analyst));
  EXPECT_TRUE(cls_principal_matches("PUBLIC", analyst));
  EXPECT_TRUE(cls_principal_matches("arn:aws:iam::RGW11111111111111111:user/analyst", analyst));
  EXPECT_TRUE(cls_principal_matches("arn:aws:iam::RGW11111111111111111:user/ana*", analyst));
  EXPECT_FALSE(cls_principal_matches("arn:aws:iam::RGW11111111111111111:user/other", analyst));

  EntityRecord ent;
  // Unconfigured table => unrestricted
  EXPECT_FALSE(is_caller_column_restricted(analyst, tb, ent));
  EXPECT_FALSE(is_caller_column_restricted(root, tb, ent));

  // Partial column allowlist => analyst restricted, root unrestricted
  ent.cls_policy_json = R"({"version":1,"grants":[{"principal":"arn:aws:iam::RGW11111111111111111:user/analyst","effect":"ALLOW","all_columns":false,"field_ids":[1,2]}]})";
  EXPECT_TRUE(is_caller_column_restricted(analyst, tb, ent));
  EXPECT_FALSE(is_caller_column_restricted(root, tb, ent));

  // Full-column allow without masks => analyst unrestricted
  ent.cls_policy_json = R"({"version":1,"grants":[{"principal":"arn:aws:iam::RGW11111111111111111:user/analyst","effect":"ALLOW","all_columns":true,"field_ids":[]}]})";
  EXPECT_FALSE(is_caller_column_restricted(analyst, tb, ent));

  // Full-column allow + column mask => analyst restricted (cannot bypass mask via S3!)
  ent.cls_policy_json = R"({"version":1,"grants":[{"principal":"*","effect":"ALLOW","all_columns":true,"field_ids":[]}],"column_masks":{"4":{"policy_name":"mask_ssn","namespace":["hr"]}}})";
  EXPECT_TRUE(is_caller_column_restricted(analyst, tb, ent));
  EXPECT_FALSE(is_caller_column_restricted(root, tb, ent));

  // Corrupt JSON => fail-closed true for non-root
  ent.cls_policy_json = "{corrupt";
  EXPECT_TRUE(is_caller_column_restricted(analyst, tb, ent));
}

TEST(IcebergCls, FlightBearerTokenPreservesAccountUserId) {
  auto cct = g_ceph_context;
  CallerContext caller;
  caller.account_id = "RGW11111111111111111";
  caller.user_id = "analyst-uid-42";
  caller.owner = rgw_account_id(caller.account_id);
  caller.principal_arn = "arn:aws:iam::RGW11111111111111111:user/analyst";
  caller.is_root = false;
  caller.has_account = true;

  std::string tok = mint_flight_bearer_token(cct, caller, 600);
  auto claims = verify_flight_bearer_token(cct, tok);
  ASSERT_TRUE(claims);
  EXPECT_EQ(claims->user_id, "analyst-uid-42");
  EXPECT_EQ(claims->account_id, caller.account_id);
  EXPECT_FALSE(claims->is_root);
}
