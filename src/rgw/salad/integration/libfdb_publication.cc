#include "libfdb_publication.h"
#include "libfdb_execution.h"
#include "codec/publication.h"
#include "codec/payload.h"
#include "operation/publication_read.h"

#include <datum/key.h>
#include <tuple>

namespace rgw::salad::integration {
namespace publication_fdb_detail {
namespace {

namespace lfdb = ceph::libfdb;
namespace fdbx = lfdb::experimental;

template <typename T, lfdb::commit_after_op Completion = lfdb::commit_after_op::commit, typename Fn>
stdexec::task<T> transact(const lfdb::database_handle& database,
  const libfdb_transaction_detail::control& budget, Fn body)
{
  auto completed = libfdb_failure::take_result(co_await stdexec::write_env(
    libfdb_async_detail::transaction_sender<Completion>(database, budget, body),
    stdexec::prop {stdexec::get_stop_token, budget.stop}));

  co_return std::get<0>(std::move(completed.value));
}

template <std::size_t... Indexes, std::size_t Count>
requires ((Indexes < Count) and ...)
auto read_group(const lfdb::transaction_handle txn, const std::string& prefix,
  const std::array<std::string, Count>& keys,
  const lfdb::read_mode mode = lfdb::read_mode::serializable)
  -> stdexec::task<std::array<std::optional<fdbx::point_read_result>, Count>>
{
  index::require_success((!keys[Indexes].empty() and ...) ? 0 : -EIO);
  auto rows = co_await stdexec::when_all(
    fdbx::get(lfdb::raw, txn, prefix + keys[Indexes], mode)...);
  std::array<std::optional<fdbx::point_read_result>, Count> result;
  std::apply([&](auto&&... row) {
    (result[Indexes].emplace(std::move(row)), ...);
  }, std::move(rows));

  co_return result;
}

template <std::size_t Count>
requires (4 == Count or 5 == Count)
auto read_rows(const lfdb::transaction_handle txn, const std::string& prefix,
  const std::array<std::string, Count>& keys,
  const lfdb::read_mode mode = lfdb::read_mode::serializable)
  -> stdexec::task<std::array<std::optional<fdbx::point_read_result>, Count>>
{
  if constexpr (4 == Count) {
    return read_group<0, 1, 2, 3>(txn, prefix, keys, mode);
  }
  if constexpr (5 == Count) {
    // G/R/C/I/P observations omit C for preparation or I/P for erase
    if (keys[2].empty()) {
      return read_group<0, 1, 3, 4>(txn, prefix, keys, mode);
    }
    if (keys[3].empty() && keys[4].empty()) {
      return read_group<0, 1, 2>(txn, prefix, keys, mode);
    }

    return read_group<0, 1, 2, 3, 4>(txn, prefix, keys, mode);
  }
}

std::optional<std::string_view> view(const fdbx::point_read_result& row)
{
  return row.bytes().transform([](const auto bytes) {
    return std::string_view {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
  });
}

template <std::size_t Count>
auto views(const std::array<std::optional<fdbx::point_read_result>, Count>& rows)
  -> std::array<std::optional<std::string_view>, Count>
{
  std::array<std::optional<std::string_view>, Count> result;
  for (auto i = 0uz; i < rows.size(); ++i) {
    result[i] = rows[i].and_then(view);
  }

  return result;
}

void write(const lfdb::transaction_handle& txn, const std::string& key, const std::string_view bytes)
{
  lfdb::set(txn, key, lfdb::preencoded(std::span<const std::uint8_t> {
    reinterpret_cast<const std::uint8_t*>(bytes.data()), bytes.size()}));
}

} // anonymous namespace
} // namespace publication_fdb_detail

libfdb_publication::libfdb_publication(ceph::libfdb::database_handle db, std::string catalog,
  libfdb_transaction_detail::control control)
  : database(std::move(db)), budget(control)
{
  if (catalog.empty() || 256 < catalog.size() || catalog.find('\0') != std::string::npos) {
    throw std::invalid_argument {"SALAD direct catalog needs a bounded identity"};
  }
  prefix = ceph::salad::datum::key::take_key(ceph::salad::datum::key::compose(
    "direct-s3-v1", catalog));
  index::require_success(ceph::libfdb::limits::maximum_key_bytes <
    prefix.size() + operation::maximum_index_mutation_name + 1 ? -E2BIG : 0);
}

stdexec::task<int> libfdb_publication::verify(publication::descriptor catalog)
{
  index::require_success(publication::has_valid_fields(catalog) ? 0 : -EINVAL);
  co_return co_await publication_fdb_detail::transact<int, ceph::libfdb::commit_after_op::no_commit>(
    database, budget, [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<int> {
      const auto stored = co_await publication_fdb_detail::fdbx::get(ceph::libfdb::raw,
        txn, prefix + "G", ceph::libfdb::read_mode::snapshot);
      const auto bytes = stored.bytes();
      index::require_success(bytes ? 0 : -ENOENT);
      const auto value = std::string_view {reinterpret_cast<const char*>(bytes->data()), bytes->size()};
      index::require_success(catalog == publication::read_catalog(value) ? 0 : -ESTALE);

      co_return 0;
    });
}

stdexec::task<int> libfdb_publication::retire(const publication::descriptor expected)
{
  co_return co_await publication_fdb_detail::transact<int>(database, budget,
    [this, &expected](ceph::libfdb::transaction_handle txn) -> stdexec::task<int> {
      namespace lfdb = ceph::libfdb;
      namespace fdbx = lfdb::experimental;

      auto [generation, counter] = co_await stdexec::when_all(
        fdbx::get(lfdb::raw, txn, prefix + "G"),
        fdbx::get(lfdb::raw, txn, prefix + index::accounting_key(0)));
      const auto bytes = publication_fdb_detail::view(generation);
      index::require_success(bytes ? 0 : -ENOENT);
      auto empty = publication::is_retired_catalog(*bytes);
      if (!empty && 0 == publication::decode_counter(publication_fdb_detail::view(counter))) {
        lfdb::select selection {prefix + "L", prefix + "M"};
        selection.options.result_limit = 1;
        selection.options.streaming_mode = FDB_STREAMING_MODE_WANT_ALL;
        const auto rows = co_await fdbx::read_window(lfdb::raw, txn,
          fdbx::scan_cursor {std::move(selection)}, lfdb::read_mode::serializable);
        empty = rows.rows().empty();
      }
      const auto planned = publication::retire(bytes, expected, empty);
      index::require_success(planned ? 0 : planned.error());
      if (*planned) { publication_fdb_detail::write(txn, prefix + "G", **planned); }

      co_return 0;
    });
}

stdexec::task<int> libfdb_publication::initialize(publication::descriptor catalog)
{
  index::require_success(publication::has_valid_fields(catalog) ? 0 : -EINVAL);
  co_return co_await publication_fdb_detail::transact<int>(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<int> {
      const auto key = prefix + "G";
      const auto stored = co_await publication_fdb_detail::fdbx::get(ceph::libfdb::raw, txn, key);
      if (const auto bytes = stored.bytes()) {
        const auto value = std::string_view {reinterpret_cast<const char*>(bytes->data()), bytes->size()};
        index::require_success(catalog == publication::read_catalog(value) ? 0 : -EEXIST);
        co_return 0;
      }
      auto selection = ceph::libfdb::query::with_options(
        ceph::libfdb::query::interval {prefix}, {.result_limit = 1});
      auto window = co_await publication_fdb_detail::fdbx::read_window(ceph::libfdb::raw, txn,
        publication_fdb_detail::fdbx::scan_cursor {std::move(selection)});
      index::require_success(std::ranges::empty(window.rows()) ? 0 : -EEXIST);
      publication_fdb_detail::write(txn, key, publication::pack(catalog));
      co_return 0;
    });
}

stdexec::task<publication::reply> libfdb_publication::apply(const publication::prepared& request,
  const std::uint64_t creation_version)
{
  co_return co_await publication_fdb_detail::transact<publication::reply>(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<publication::reply> {
      const auto keys = publication::read_keys(request);
      const auto rows = co_await publication_fdb_detail::read_rows(txn, prefix, keys);
      const auto observed = publication::decode_observation(request, creation_version,
        publication_fdb_detail::views(rows));
      const auto planned = publication::plan(request, creation_version, observed);
      index::require_success(planned ? 0 : planned.error());
      for (const auto& row : publication::puts(request, *planned)) {
        publication_fdb_detail::write(txn, prefix + row.key, row.bytes());
      }
      if (planned->objects) {
        const auto image = request.image();
        for (const auto& key : index::erasures(image, *planned->objects)) {
          ceph::libfdb::erase(txn, prefix + key);
        }
        for (auto i = 0u; i < planned->objects->stats_delta.size(); ++i) {
          if (0 != planned->objects->stats_delta[i]) {
            ceph::libfdb::atomic::add(txn, prefix + index::accounting_key(i),
              planned->objects->stats_delta[i]);
          }
        }
      }
      // A negative durable outcome must return normally so its P/R changes commit:
      co_return planned->result;
    });
}

stdexec::task<publication::reply> libfdb_publication::prepare(const publication::prepared& request)
{
  index::require_success(request.intent() ? 0 : -EINVAL);
  co_return co_await publication_fdb_detail::transact<publication::reply>(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<publication::reply> {
      const auto& intent = *request.intent();
      const auto keys = publication::prepare_keys(intent);
      const auto rows = co_await publication_fdb_detail::read_rows(txn, prefix, keys);
      const auto planned = publication::prepare(intent, publication::decode_preparation(intent,
        publication_fdb_detail::views(rows)));
      index::require_success(planned ? 0 : planned.error());
      for (const auto& row : planned->controls) {
        publication_fdb_detail::write(txn, prefix + row.key, row.bytes());
      }
      co_return planned->result;
    });
}

stdexec::task<publication::reply> libfdb_publication::publish(const publication::prepared& request,
  const payload::creation_receipt& created)
{
  index::require_success(request.intent() && request.intent()->body == created.body &&
    0 != created.version ? 0 : -EINVAL);
  co_return co_await apply(request, created.version);
}

stdexec::task<publication::reply> libfdb_publication::update(
  const publication::prepared_metadata& request)
{
  co_return co_await publication_fdb_detail::transact<publication::reply>(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<publication::reply> {
      const auto keys = publication::read_keys(request);
      const auto rows = co_await publication_fdb_detail::read_group<0, 1, 2>(txn, prefix, keys);
      const auto planned = publication::plan(request, publication_fdb_detail::views(rows));
      index::require_success(planned ? 0 : planned.error());
      for (const auto& row : planned->controls) {
        publication_fdb_detail::write(txn, prefix + row.key, row.bytes());
      }
      co_return planned->result;
    });
}

stdexec::task<publication::reply> libfdb_publication::erase(const publication::prepared& request)
{
  index::require_success(request.intent() ? -EINVAL : 0);
  co_return co_await apply(request, 0);
}

stdexec::task<publication::erase_reply> libfdb_publication::erase(
  const publication::prepared_erase& request)
{
  co_return co_await publication_fdb_detail::transact<publication::erase_reply>(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<publication::erase_reply> {
      namespace fdbx = ceph::libfdb::experimental;
      auto keys = publication::read_keys(request);
      for (auto& key : keys) { key.insert(0, prefix); }
      const auto rows = co_await ceph::libfdb::experimental::get(ceph::libfdb::raw, txn,
        std::move(keys));
      std::vector<std::optional<std::string_view>> views;
      views.reserve(rows.size());
      for (const auto& row : rows) { views.push_back(publication_fdb_detail::view(row)); }
      const auto planned = publication::plan(request, views);
      index::require_success(planned ? 0 : planned.error());
      for (const auto& row : planned->controls) {
        publication_fdb_detail::write(txn, prefix + row.key, row.bytes());
      }
      for (const auto& key : planned->erasures) { ceph::libfdb::erase(txn, prefix + key); }
      for (auto i = 0uz; i < planned->stats_delta.size(); ++i) {
        if (0 != planned->stats_delta[i]) {
          ceph::libfdb::atomic::add(txn, prefix + index::accounting_key(i), planned->stats_delta[i]);
        }
      }
      co_return planned->result;
    });
}

stdexec::task<payload::collection_claim> libfdb_publication::claim(const payload::intent& request)
{
  co_return co_await publication_fdb_detail::transact<payload::collection_claim>(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<payload::collection_claim> {
      const auto keys = publication::claim_keys(request);
      const auto rows = co_await publication_fdb_detail::read_rows(txn, prefix, keys);
      const auto planned = publication::claim(request, publication::decode_claim(request,
        publication_fdb_detail::views(rows)));
      index::require_success(planned ? 0 : planned.error());
      for (const auto& row : planned->controls) {
        publication_fdb_detail::write(txn, prefix + row.key, row.bytes());
      }
      co_return payload::collection_claim {.request = request, .observed = planned->result.observed};
    });
}

stdexec::task<index::cell> libfdb_publication::read(std::string name,
  const publication::descriptor* expected)
{
  index::require_success(name.empty() || operation::maximum_index_mutation_name < name.size() ? -EINVAL : 0);
  co_return co_await publication_fdb_detail::transact<index::cell, ceph::libfdb::commit_after_op::no_commit>(
    database, budget, [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<index::cell> {
      const std::array keys {std::string {"G"}, index::cell_key(name), index::listing_key(name),
        index::metadata_key(name)};
      const auto rows = co_await publication_fdb_detail::read_rows(txn, prefix, keys,
        ceph::libfdb::read_mode::snapshot);
      const auto views = publication_fdb_detail::views(rows);
      co_return publication::decode_head(views, expected);
    });
}


stdexec::task<operation::object_listing_page> libfdb_publication::read_page(
  const data::object_list_query request, const publication::descriptor expected)
{
  co_return co_await publication_fdb_detail::transact<operation::object_listing_page,
    ceph::libfdb::commit_after_op::no_commit>(database, budget,
      [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<operation::object_listing_page> {
    namespace lfdb = ceph::libfdb;
    namespace fdbx = lfdb::experimental;

    const auto generation = co_await fdbx::get(lfdb::raw, txn, prefix + "G", lfdb::read_mode::snapshot);
    publication::verify_descriptor(publication_fdb_detail::view(generation), expected);
    publication::listing page {request};
    while (!page.done()) {
      lfdb::select selection {prefix + std::string {page.lower_bound()},
        prefix + std::string {page.upper_bound()}};
      selection.begin_inclusive = page.lower_inclusive();
      selection.options.result_limit = publication::listing_window_size;
      selection.options.target_bytes = 1024 * 1024;
      selection.options.streaming_mode = FDB_STREAMING_MODE_WANT_ALL;
      auto window = co_await fdbx::read_window(lfdb::raw, txn,
        fdbx::scan_cursor {std::move(selection)}, lfdb::read_mode::snapshot);
      if (window.rows().empty()) { break; }
      for (const auto& row : window.rows()) {
        const auto key = std::string_view {reinterpret_cast<const char*>(row.key.data()), row.key.size()};
        index::require_success(key.starts_with(prefix) ? 0 : -EIO);
        page.offer(key.substr(prefix.size()),
          {reinterpret_cast<const char*>(row.value.data()), row.value.size()});
        if (page.done()) { break; }
      }
    }

    co_return std::move(page).finish();
  });
}

stdexec::task<std::array<std::uint64_t, 4>> libfdb_publication::read_statistics(
  const publication::descriptor expected)
{
  co_return co_await publication_fdb_detail::transact<std::array<std::uint64_t, 4>,
    ceph::libfdb::commit_after_op::no_commit>(database, budget,
      [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<std::array<std::uint64_t, 4>> {
    const std::array keys {std::string {"G"}, index::accounting_key(0), index::accounting_key(1),
      index::accounting_key(2), index::accounting_key(3)};
    const auto stored = co_await publication_fdb_detail::read_rows(txn, prefix, keys,
      ceph::libfdb::read_mode::snapshot);
    const auto rows = publication_fdb_detail::views(stored);
    publication::verify_descriptor(rows[0], expected);
    co_return publication::decode_statistics(std::span {rows}.subspan<1, 4>());
  });
}

} // namespace rgw::salad::integration
