// RGW CLS: Compiler and geometry proofs for the private C++26 adapter surface.
// Native record enrollment remains here; Datum's core stays Ceph-independent.
#include "cls/rgw/cls_rgw_datum_views.h"
#include "cls/rgw/cls_rgw_gc_datum_views.h"
#include <catch2/catch_test_macros.hpp>
#include <concepts>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace {
namespace adapter = cls::rgw::datum_adapter;
namespace datum = ceph::salad::datum;

static_assert(std::constructible_from<adapter::bucket_entry_view, const ::rgw_bucket_dir_entry&>);
static_assert(!std::constructible_from<adapter::bucket_entry_view, ::rgw_bucket_dir_entry&&>);
static_assert(!std::constructible_from<adapter::olh_entry_view, const ::rgw_bucket_olh_entry&&>);
static_assert(std::same_as<decltype(std::declval<adapter::bucket_entry_view>().meta),
                           const ::rgw_bucket_dir_entry_meta&>);
static_assert(std::is_nothrow_constructible_v<adapter::bucket_entry_view,
                                              const ::rgw_bucket_dir_entry&>);
static_assert(datum::interval::interval_for<adapter::index_prefix_view,
                                           adapter::index_prefix_view::domain_type>);
static_assert(!std::constructible_from<adapter::index_prefix_view, std::string&&>);
static_assert([] {
    const std::string prefix {"a\0", 2};
    const adapter::index_prefix_view coverage {prefix};
    return datum::interval::contains(coverage, std::string {"a\0\xFF", 3}) &&
           !datum::interval::contains(coverage, std::string {"a\1", 2});
}());

constexpr datum::member_lens<&::rgw_bucket_dir_entry::meta> metadata;
static_assert(std::invocable<decltype(metadata), const adapter::bucket_entry_view&>);
static_assert(!std::invocable<decltype(metadata), adapter::bucket_entry_view&&>);
static_assert(!std::invocable<decltype(metadata), const adapter::olh_entry_view&>);

TEST_CASE("IndexViews.NativeMetadataIsBorrowed", "[cls][datum][view]") {
    const ::rgw_bucket_dir_entry owner;
    const adapter::bucket_entry_view view {owner};
    CHECK(&metadata(view) == &owner.meta);
    CHECK(&view.pending_map == &owner.pending_map);
    CHECK(&view.key == &owner.key);
}

TEST_CASE("IndexViews.PrefixCoverageMatchesNativeByteSelection", "[cls][datum][view]") {
    const std::vector<std::string> keys {
        "", "a", "ab", "b", std::string {"a\0", 2}, std::string {"a\0\xFF", 3},
        "\x80", "\x80" "1000_", "\x80" "1001_", "\x81", "\xFF", "\xFF\xFF"
    };
    for (const auto& prefix : keys) {
        const adapter::index_prefix_view coverage {prefix};
        for (const auto& key : keys) {
            CHECK(datum::interval::contains(coverage, key) == key.starts_with(prefix));
        }
    }
}
} // namespace

namespace {
using gc_view = ::cls::rgw::datum_adapter::gc_info_view;
static_assert(std::same_as<decltype(std::declval<gc_view>().tag), const std::string&>);
static_assert(std::same_as<decltype(std::declval<gc_view>().chain), const ::cls_rgw_obj_chain&>);
static_assert(!std::constructible_from<gc_view, ::cls_rgw_gc_obj_info&&>);
}
TEST_CASE("DatumGCViews.GeneratedMembersBorrowNativeChainAndTime", "[cls][datum][view]") {
    ::cls_rgw_gc_obj_info source;
    const gc_view view {source};
    CHECK(&view.tag == &source.tag);
    CHECK(&view.chain == &source.chain);
    CHECK(&view.time == &source.time);
}
