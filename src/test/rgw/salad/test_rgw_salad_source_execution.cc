// Exercise the native source adapter against an explicitly selected test cluster
#include "salad/integration/rgw_metadata_source_work.h"
#include "include/scope_guard.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_predicate.hpp>

#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/spawn.hpp>

#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <exception>
#include <functional>
#include <string>
#include <system_error>
#include <variant>

namespace integration = rgw::salad::integration;
namespace operation = rgw::salad::operation;

namespace {

auto has_errno(const int code)
{
  return Catch::Matchers::Predicate<std::system_error>([code](const auto& error) {
    return error.code() == std::error_code {code, std::generic_category()};
  }, "native errno");
}

} // anonymous namespace

TEST_CASE("Native source calls yield while preserving their replies",
          "[.live][rgw][salad][source-execution]")
{
  const auto *config = std::getenv("SALAD_SOURCE_EXECUTION_CONF");
  const auto *pool = std::getenv("SALAD_SOURCE_EXECUTION_POOL");

  if (!config || !pool) {
    SKIP("Select a disposable cluster configuration and an existing index pool");
  }

  librados::Rados cluster;
  REQUIRE(0 == cluster.init(nullptr));
  REQUIRE(0 == cluster.conf_read_file(config));
  const char *arguments[] {"--no-mon-config"};
  REQUIRE(0 == cluster.conf_parse_argv(1, arguments));
  REQUIRE(0 == cluster.connect());

  librados::IoCtx io;
  REQUIRE(0 == cluster.ioctx_create(pool, io));
  const auto object = "salad-source-execution-" + std::to_string(getpid()) + "-" +
    std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
  librados::ObjectWriteOperation initialize;
  cls_rgw_bucket_init_index(initialize);
  REQUIRE(0 == io.operate(object, &initialize));
  const auto cleanup = make_scope_guard([&] { CHECK(0 == io.remove(object)); });

  integration::rgw_metadata_source_partition synchronous {io, object};
  const std::string capture {"source-execution-retention"};
  REQUIRE(synchronous.pin(capture).has_value());

  auto with_yield = [&](auto&& work) {
    boost::asio::io_context executor;
    auto serviced = false;
    auto completed = false;
    std::exception_ptr error;

    boost::asio::spawn(executor, [&](boost::asio::yield_context yield) {
      integration::rgw_metadata_source_partition source {io, object, optional_yield {yield}};
      boost::asio::post(executor, [&] { serviced = true; });
      std::invoke(work, source, optional_yield {yield});
      CHECK(serviced);
      completed = true;
    }, [&](std::exception_ptr caught) { error = caught; });

    REQUIRE(0 < executor.run());

    if (error) {
      std::rethrow_exception(error);
    }

    REQUIRE(completed);
    CHECK(serviced);
  };

  SECTION("foreground reads, retention, and collection release the executor") {
    with_yield([&](auto& source, optional_yield) {
      CHECK(0 == source.observe().event_high_water.value);
    });
    with_yield([&](auto& source, optional_yield) {
      const auto detail = source.read_published_work("missing-work");
      CHECK_FALSE(detail.work.has_value());
      CHECK_FALSE(detail.staged.has_value());
      CHECK_FALSE(detail.event.has_value());
    });
    with_yield([&](auto& source, optional_yield) {
      const auto retained = source.advance_retention(capture, {});
      REQUIRE(retained.has_value());
      CHECK(0 == retained->value);
    });
    with_yield([&](auto& source, optional_yield) {
      CHECK_FALSE(source.advance_retention(capture, {.value = 1}).has_value());
    });
    with_yield([&](auto& source, optional_yield) {
      CHECK_FALSE(source.advance_retention("missing-capture", {}).has_value());
    });
    with_yield([&](auto& source, optional_yield) {
      CHECK_NOTHROW(source.collect({.value = 1}));
    });
    with_yield([&](auto& source, optional_yield) {
      CHECK_THROWS_AS(source.read_events({}, {.value = 1}, {
        .name = "bucket", .instance = "bucket-instance"
      }), std::runtime_error);
    });
    with_yield([&](auto&, optional_yield y) {
      const auto absent = object + "-absent";
      const auto cleanup_absent = make_scope_guard([&] {
        const auto removed = io.remove(absent);
        CHECK((0 == removed || -ENOENT == removed));
      });
      integration::rgw_metadata_source_partition missing {io, absent, y};
      CHECK_THROWS_MATCHES(missing.observe(), std::system_error, has_errno(ENOENT));
      CHECK_FALSE(missing.advance_retention(capture, {}).has_value());
      CHECK_NOTHROW(missing.collect({.value = 1}));
    });
  }

  SECTION("repair retains staged data and foreground lookup omits it") {
    const std::string token {"awaiting-link"};
    const cls_rgw_obj_key key {"object", "version-1"};
    rgw_cls_salad_outbox_entry staged {
      .source = {
        .token = token,
        .bucket_name = "bucket",
        .bucket_instance = "bucket-instance",
        .object_name = key.name,
        .object_instance = key.instance
      },
      .defer_until_link = true
    };
    staged.mutations.append("awaiting-canonical-join");
    librados::ObjectWriteOperation prepare;
    cls_rgw_bucket_prepare_op(prepare, CLS_RGW_OP_ADD, token, key, {}, staged.source);
    REQUIRE(0 == io.operate(object, &prepare));

    rgw_bucket_entry_ver version;
    version.pool = io.get_id();
    version.epoch = 7;
    rgw_bucket_dir_entry_meta metadata;
    metadata.category = RGWObjCategory::Main;
    metadata.size = metadata.accounted_size = 1'024;
    librados::ObjectWriteOperation complete;
    cls_rgw_bucket_complete_op(complete, CLS_RGW_OP_ADD, token, version, key, metadata,
                               nullptr, false, 0, nullptr, {}, &staged);
    REQUIRE(0 == io.operate(object, &complete));

    const auto repair = synchronous.read_work(token);
    REQUIRE(repair.work.has_value());
    REQUIRE(repair.staged.has_value());
    CHECK(repair.staged->defer_until_link);

    with_yield([&](auto& source, optional_yield) {
      const auto published = source.read_published_work(token);
      REQUIRE(published.work.has_value());
      CHECK(std::holds_alternative<operation::metadata_source_work_awaiting_join>(
        published.work->state));
      CHECK_FALSE(published.staged.has_value());
      CHECK_FALSE(published.event.has_value());
    });
  }

  SECTION("background callers keep the synchronous default") {
    CHECK(0 == synchronous.observe().event_high_water.value);
    CHECK_FALSE(synchronous.read_published_work("missing-work").work.has_value());
    REQUIRE(synchronous.advance_retention(capture, {}).has_value());
    CHECK_FALSE(synchronous.advance_retention(capture, {.value = 1}).has_value());
    CHECK_NOTHROW(synchronous.collect({.value = 1}));
  }

  SECTION("collection reports multiple pages and honors a slower retention consumer") {
    const std::string slower {"slower-consumer"};
    REQUIRE(synchronous.pin(slower).has_value());
    constexpr auto count = operation::maximum_metadata_capture_page_records * 2 + 1;
    for (auto index = std::uint32_t {1}; index <= count; ++index) {
      const auto token = "write-" + std::to_string(index);
      const cls_rgw_obj_key key {"object-" + std::to_string(index)};
      rgw_cls_salad_outbox_entry event {
        .source = {.token = token, .bucket_name = "bucket",
                   .bucket_instance = "bucket-instance", .object_name = key.name}
      };
      event.mutations.append("canonical-mutations");
      librados::ObjectWriteOperation prepare;
      cls_rgw_bucket_prepare_op(prepare, CLS_RGW_OP_ADD, token, key, {}, event.source);
      REQUIRE(0 == io.operate(object, &prepare));
      rgw_bucket_entry_ver version;
      version.pool = io.get_id();
      version.epoch = index;
      rgw_bucket_dir_entry_meta metadata;
      metadata.category = RGWObjCategory::Main;
      metadata.size = metadata.accounted_size = 1'024;
      librados::ObjectWriteOperation complete;
      cls_rgw_bucket_complete_op(complete, CLS_RGW_OP_ADD, token, version, key, metadata,
                                 nullptr, false, 0, nullptr, {}, &event);
      REQUIRE(0 == io.operate(object, &complete));
    }
    REQUIRE(synchronous.advance_retention(capture, {count}).has_value());
    CHECK_FALSE(synchronous.collect({count}));
    rgw_cls_salad_outbox_list_ret retained;
    REQUIRE(0 == cls_rgw_bucket_salad_outbox_list(io, object, {}, count, retained));
    REQUIRE(count == retained.records.size());

    synchronous.release(slower);
    for (const bool more : {true, true, false}) {
      with_yield([&](auto& source, optional_yield) {
        CHECK(more == source.collect({count}));
      });
    }
    REQUIRE(0 == cls_rgw_bucket_salad_outbox_list(io, object, {}, count, retained));
    CHECK(retained.records.empty());
  }
}
