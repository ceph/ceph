// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstdlib>
#include <filesystem>
#include <memory>

#include "gtest/gtest.h"
#include "driver/dbstore/sqlite/sqliteDB.h"

namespace {

using DB = ::rgw::store::DB;

class DBReadConditions : public ::testing::Test {
protected:
  std::filesystem::path directory;
  std::unique_ptr<SQLiteDB> db;

  void SetUp() override
  {
    char pattern[] = "/tmp/ceph-rgw-dbstore-XXXXXX";
    const char *created = mkdtemp(pattern);
    ASSERT_NE(nullptr, created);
    directory = created;
    db = std::make_unique<SQLiteDB>((directory / "read_conditions").string(), g_ceph_context);
    ASSERT_EQ(0, db->Initialize("", 0));
  }

  void TearDown() override
  {
    if (db) {
      db->Destroy(db->get_def_dpp());
      db.reset();
    }
    if (!directory.empty()) {
      std::error_code error;
      std::filesystem::remove_all(directory, error);
      EXPECT_FALSE(error) << error.message();
    }
  }
};

TEST_F(DBReadConditions, ComparesWholeETagsAndReturnsPreparedFacts)
{
  const DoutPrefixProvider *dpp = db->get_def_dpp();
  DBOpParams params {};
  ASSERT_EQ(0, db->InitializeParams(dpp, &params));
  params.op.user.uinfo.user_id = rgw_user {"condition_owner"};
  params.op.user.uinfo.display_name = "condition owner";
  ASSERT_EQ(0, db->ProcessOp(dpp, "InsertUser", &params));
  params.op.bucket.info.bucket = rgw_bucket {"", "conditional_reads", "condition_instance"};
  params.op.bucket.info.bucket.marker = "condition_marker";
  params.op.bucket.info.owner = params.op.user.uinfo.user_id;
  params.op.bucket.owner = "condition_owner";
  params.op.bucket.bucket_version.ver = 1;
  params.op.bucket.bucket_version.tag = "condition_version";
  params.op.bucket.mtime = ceph::real_clock::now();
  ASSERT_EQ(0, db->ProcessOp(dpp, "InsertBucket", &params));

  const rgw_obj selected {params.op.bucket.info.bucket, rgw_obj_key {"body", "version"}};
  DB::Object target {db.get(), params.op.bucket.info, selected};
  DB::Object::Write writer {&target};
  ASSERT_EQ(0, writer.prepare(dpp));
  bufferlist body;
  body.append("selected bytes");
  ceph::real_time written;
  writer.meta.mtime = &written;
  writer.meta.owner = params.op.user.uinfo.user_id;
  writer.meta.category = RGWObjCategory::Main;
  writer.meta.data = &body;
  std::map<std::string, bufferlist> attrs;
  attrs[RGW_ATTR_ETAG].append("selected-etag");
  ASSERT_EQ(0, writer.write_meta(dpp, body.length(), body.length(), attrs));

  struct condition_case {
    const char *match;
    const char *nomatch;
    int expected;
  };
  for (const auto& condition : {
      condition_case {nullptr, nullptr, 0},
      condition_case {"selected-etag", nullptr, 0},
      condition_case {"\"selected-etag\"", nullptr, 0},
      condition_case {"selected-etag-extra", nullptr, -ERR_PRECONDITION_FAILED},
      condition_case {"\"selected-etag-extra\"", nullptr, -ERR_PRECONDITION_FAILED},
      condition_case {"selected", nullptr, -ERR_PRECONDITION_FAILED},
      condition_case {"other", nullptr, -ERR_PRECONDITION_FAILED},
      condition_case {"", nullptr, -ERR_PRECONDITION_FAILED},
      condition_case {"*", nullptr, 0},
      condition_case {nullptr, "selected-etag", -ERR_NOT_MODIFIED},
      condition_case {nullptr, "\"selected-etag\"", -ERR_NOT_MODIFIED},
      condition_case {nullptr, "selected-etag-extra", 0},
      condition_case {nullptr, "\"selected-etag-extra\"", 0},
      condition_case {nullptr, "selected", 0},
      condition_case {nullptr, "other", 0},
      condition_case {nullptr, "", 0},
      condition_case {nullptr, "*", -ERR_NOT_MODIFIED},
      condition_case {"selected-etag", "selected-etag", -ERR_NOT_MODIFIED},
      condition_case {"selected-etag-extra", "other", -ERR_PRECONDITION_FAILED}
    }) {
    SCOPED_TRACE(::testing::Message() << "match=" << (condition.match ? condition.match : "null")
                 << " nomatch=" << (condition.nomatch ? condition.nomatch : "null"));
    DB::Object::Read reading {&target};
    reading.conds.if_match = condition.match;
    reading.conds.if_nomatch = condition.nomatch;
    ceph::real_time observed;
    uint64_t size = 0;
    reading.params.lastmod = &observed;
    reading.params.obj_size = &size;
    EXPECT_EQ(condition.expected, reading.prepare(dpp));
    if (condition.expected == 0) {
      EXPECT_EQ(written, observed);
      EXPECT_EQ(body.length(), size);
    }
  }
}

} // anonymous namespace
