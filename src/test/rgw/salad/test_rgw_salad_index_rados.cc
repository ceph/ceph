// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/rados_index_mutation.h"
#include "index_mutation_test.h"
#include "include/scope_guard.h"

#include <cstdlib>

namespace integration = rgw::salad::integration;

namespace {

std::atomic<bool> lose_native_ack = false;

} // anonymous namespace

extern "C" int SALAD_INDEX_REAL(librados::IoCtx*, const std::string&,
  librados::ObjectWriteOperation*, int);

extern "C" int SALAD_INDEX_WRAPPER(librados::IoCtx *io, const std::string& object,
  librados::ObjectWriteOperation *write, const int flags)
{
  const auto status = SALAD_INDEX_REAL(io, object, write, flags);
  if (0 == status && lose_native_ack.exchange(false)) {
    return -ETIMEDOUT;
  }
  return status;
}

TEST_CASE("RADOS native index mutation provider", "[.live][salad][index][rados]")
{
  const auto config = std::getenv("SALAD_INDEX_RADOS_CONF");
  const auto pool = std::getenv("SALAD_INDEX_RADOS_POOL");
  if (!config || !pool) {
    SKIP("Select a disposable RADOS configuration and existing pool");
  }
  librados::Rados cluster;
  REQUIRE(0 == cluster.init(nullptr));
  REQUIRE(0 == cluster.conf_read_file(config));
  const char* arguments[] {"--no-mon-config"};
  REQUIRE(0 == cluster.conf_parse_argv(1, arguments));
  REQUIRE(0 == cluster.connect());
  librados::IoCtx io;
  REQUIRE(0 == cluster.ioctx_create(pool, io));
  const auto object = unique_name();
  const auto cleanup = make_scope_guard([&] { CHECK(0 == io.remove(object)); });
  integration::rados_index_mutation provider {io, object};
  CHECK(idx::minimum_native_reply_bytes == idx::pack(idx::native_completion {}).size());
  qualify(provider);

  auto lost = make_batch("lost-ack", {put("lost-ack", "A")}, 18);
  lost.commands[0].expected_revision.reset();
  lose_native_ack = true;
  CHECK_THROWS_AS(provider.apply(lost), std::nested_exception);
  REQUIRE(provider.observe_attempt(lost).has_value());
  auto newer = make_batch("newer", {put("lost-ack", "B", 1)}, 18);
  CHECK_FALSE(provider.apply(newer).replayed);
  CHECK(provider.apply(lost).replayed);
  CHECK(2 == provider.read("lost-ack").revision);
  CHECK("B" == provider.read("lost-ack").current->listing.etag);
  const auto native_index = object + "-native_index";
  librados::ObjectWriteOperation initialize;
  ceph::buffer::list empty;
  initialize.exec(cls::rgw::method::bucket_init_index, empty);
  REQUIRE(0 == io.operate(native_index, &initialize));
  const auto cleanup_native_index = make_scope_guard([&] { CHECK(0 == io.remove(native_index)); });
  integration::rados_index_mutation native_provider {io, native_index};
  CHECK_THROWS_MATCHES(native_provider.initialize(17), std::system_error, has_errno(EEXIST));
}
