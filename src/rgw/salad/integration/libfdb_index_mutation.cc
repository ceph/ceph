// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "libfdb_index_mutation.h"
#include "codec/index_mutation.h"
#include "libfdb_execution.h"

#include <datum/key.h>
#include <tuple>

namespace rgw::salad::integration {

namespace index_fdb_detail {
namespace {

namespace lfdb = ceph::libfdb;
namespace fdbx = lfdb::experimental;

template <lfdb::commit_after_op Completion = lfdb::commit_after_op::commit, typename Fn>
auto transact(const lfdb::database_handle& database,
  const libfdb_transaction_detail::control& budget, Fn&& fn)
{
  auto result = stdexec::sync_wait(stdexec::write_env(
    libfdb_async_detail::transaction_sender<Completion>(database, budget, fn),
    stdexec::prop {stdexec::get_stop_token, budget.stop}));
  if (!result) {
    throw std::system_error {std::make_error_code(std::errc::operation_canceled)};
  }
  auto completed = libfdb_failure::take_result(std::get<0>(std::move(*result)));
  return libfdb_transaction_detail::transaction_value {
    .value = std::get<0>(std::move(completed.value)),
    .replay_count = completed.status.attempts - 1
  };
}

template <typename T>
struct wire final
{
  T value;

  void operator()(const std::span<const std::uint8_t> input)
  {
    const auto bytes = std::string_view {reinterpret_cast<const char*>(input.data()), input.size()};
    if constexpr (std::same_as<T, std::string>) {
      value.assign(bytes);
    }
    if constexpr (std::same_as<T, std::uint64_t>) {
      index::require_success(8 == bytes.size() ? 0 : -EIO);
      value = 0;
      for (auto i = 0u; i < 8; ++i) {
        value |= static_cast<std::uint64_t>(input[i]) << (8 * i);
      }
    }
    if constexpr (!std::same_as<T, std::string> and !std::same_as<T, std::uint64_t>) {
      value = index::unpack<T>(bytes);
    }
  }

};

inline void write(const lfdb::transaction_handle& txn, const std::string& key, const auto& value)
{
  auto bytes = index::pack(value);
  const auto contiguous = bytes.data();
  lfdb::set(txn, key, lfdb::preencoded(std::span<const std::uint8_t> {
    reinterpret_cast<const std::uint8_t*>(contiguous), bytes.size()}));
}

inline auto read_batch(lfdb::transaction_handle txn, const std::string& prefix,
  const index::batch& requests) -> stdexec::task<index::batch_observation>
{
  std::vector<std::string> keys;
  keys.reserve(requests.commands.size() + 2);
  keys.push_back(prefix + std::string {index::generation_key});
  keys.push_back(prefix + index::receipt_key(requests.generation, requests.token));
  for (const auto& command : requests.commands) {
    keys.push_back(prefix + index::cell_key(command.name));
  }
  const auto stored = co_await fdbx::get(lfdb::raw, txn, std::move(keys));

  // task resumes on the application scheduler before decoding any native metadata:
  if (!stored[0]) {
    index::require_success(-ENOENT);
  }
  wire<index::generation_record> generation;
  generation(*stored[0].bytes());
  index::batch_observation result {.generation = generation.value.generation};
  if (const auto bytes = stored[1].bytes()) {
    wire<index::receipt> attempt;
    attempt(*bytes);
    result.attempt = std::move(attempt.value);
    co_return result;
  }
  result.cells.reserve(requests.commands.size());
  for (auto i = std::size_t {2}; i < stored.size(); ++i) {
    wire<index::mutation_state> decoded;
    if (const auto bytes = stored[i].bytes()) {
      decoded(*bytes);
    }
    result.cells.push_back(std::move(decoded.value));
  }
  co_return result;
}

} // anonymous namespace
} // namespace index_fdb_detail

template <typename T>
std::optional<T> libfdb_index_mutation::read_key(const std::string& key)
{
  return index_fdb_detail::transact<ceph::libfdb::commit_after_op::no_commit>(database,
    budget, [&](ceph::libfdb::transaction_handle txn)
      -> stdexec::task<std::optional<T>> {
      auto [stored] = co_await index_fdb_detail::fdbx::get_all<index_fdb_detail::wire<T>>(
        txn, std::array {prefix + key});
      if (!stored) {
        co_return std::nullopt;
      }
      co_return std::move(stored->value);
    }).value;
}

libfdb_index_mutation::libfdb_index_mutation(ceph::libfdb::database_handle db, std::string catalog,
  libfdb_transaction_detail::control control)
  : database(std::move(db)),
    budget(control)
{
  if (catalog.empty() || 4'096 < catalog.size()) {
    throw std::invalid_argument {"SALAD index needs a bounded catalog identity"};
  }
  // Structured identities are prefix-free and cannot overlap existing catalog keyspaces:
  prefix = ceph::salad::datum::key::take_key(ceph::salad::datum::key::compose(
    "native-index-v6", catalog));
  if (ceph::libfdb::limits::maximum_key_bytes <
      prefix.size() + operation::maximum_index_mutation_name + 1) {
    throw std::invalid_argument {"SALAD catalog identity leaves insufficient key space"};
  }
}

void libfdb_index_mutation::initialize(const std::uint64_t generation)
{
  if (0 == generation) {
    index::require_success(-EINVAL);
  }
  index_fdb_detail::transact(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<int> {
      const auto key = prefix + std::string {index::generation_key};
      auto [stored] = co_await index_fdb_detail::fdbx::get_all<
        index_fdb_detail::wire<index::generation_record>>(txn, std::array {key});
      if (stored) {
        index::require_success(generation == stored->value.generation ? 0 : -EEXIST);
        co_return 0;
      }
      auto selection = ceph::libfdb::query::with_options(
        ceph::libfdb::query::interval {prefix}, {.result_limit = 1});
      auto window = co_await index_fdb_detail::fdbx::read_window(ceph::libfdb::raw, txn,
        index_fdb_detail::fdbx::scan_cursor {std::move(selection)});
      index::require_success(std::ranges::empty(window.rows()) ? 0 : -EEXIST);
      index_fdb_detail::write(txn, key, index::generation_record {.generation = generation});
      co_return 0;
    });
}

void libfdb_index_mutation::fence(const std::uint64_t previous, const std::uint64_t next)
{
  if (next <= previous) {
    index::require_success(-EINVAL);
  }
  index_fdb_detail::transact(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<int> {
      const auto key = prefix + std::string {index::generation_key};
      auto [stored] = co_await index_fdb_detail::fdbx::get_all<
        index_fdb_detail::wire<index::generation_record>>(txn, std::array {key});
      index::require_success(stored ? 0 : -ENOENT);
      if (next == stored->value.generation) {
        co_return 0;
      }
      index::require_success(previous == stored->value.generation ? 0 : -ESTALE);
      index_fdb_detail::write(txn, key, index::generation_record {.generation = next});
      co_return 0;
    });
}

void libfdb_index_mutation::prune_receipts(const std::uint64_t before_generation)
{
  index_fdb_detail::transact(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<int> {
      auto [stored] = co_await index_fdb_detail::fdbx::get_all<
        index_fdb_detail::wire<index::generation_record>>(
          txn, std::array {prefix + std::string {index::generation_key}});
      index::require_success(stored ? 0 : -ENOENT);
      index::require_success(0 != before_generation &&
        before_generation <= stored->value.generation ? 0 : -EINVAL);
      ceph::libfdb::erase(txn, ceph::libfdb::query::interval {
        prefix + "R", prefix + index::receipt_bound(before_generation)});
      co_return 0;
    });
}

std::optional<index::receipt> libfdb_index_mutation::observe_attempt(const index::batch& requests)
{
  auto prepared = index::prepare(requests, prefix.size());
  if (!prepared) {
    index::require_success(prepared.error());
  }
  auto stored = read_key<index::receipt>(index::receipt_key(requests.generation, requests.token));
  if (stored && stored->fingerprint != prepared->fingerprint) {
    index::require_success(-EINVAL);
  }
  return stored;
}

index::reply libfdb_index_mutation::apply(const index::batch& requests)
{
  auto prepared = index::prepare(requests, prefix.size());
  if (!prepared) {
    index::require_success(prepared.error());
  }
  return index_fdb_detail::transact(database, budget,
    [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<index::reply> {
      const auto observed = co_await index_fdb_detail::read_batch(txn, prefix, requests);
      const auto planned = index::plan(observed, *prepared);
      if (!planned) {
        index::require_success(planned.error());
      }
      if (planned->result.replayed) {
        co_return planned->result;
      }
      // The range mutator serializes its values; explicit preencoded writes retain native bytes:
      for (auto&& row : index::puts(*prepared, *planned)) {
        const auto bytes = row.bytes();
        ceph::libfdb::set(txn, prefix + row.key,
          ceph::libfdb::preencoded(std::span<const std::uint8_t> {
            reinterpret_cast<const std::uint8_t*>(bytes.data()), bytes.size()}));
      }
      for (const auto& key : index::erasures(*prepared, *planned)) {
        ceph::libfdb::erase(txn, prefix + key);
      }
      for (auto field = 0u; field < planned->stats_delta.size(); ++field) {
        if (0 != planned->stats_delta[field]) {
          ceph::libfdb::atomic::add(txn, prefix + index::accounting_key(field),
            planned->stats_delta[field]);
        }
      }
      co_return planned->result;
    }).value;
}

index::cell libfdb_index_mutation::read(const std::string_view name)
{
  return index_fdb_detail::transact<ceph::libfdb::commit_after_op::no_commit>(database,
    budget, [&](ceph::libfdb::transaction_handle txn) -> stdexec::task<index::cell> {
      auto [state, entry, metadata] = co_await index_fdb_detail::fdbx::get_all<
        index_fdb_detail::wire<index::mutation_state>, index_fdb_detail::wire<data::object_listing_fields>,
        index_fdb_detail::wire<std::string>>(txn, std::array {
          prefix + index::cell_key(name), prefix + index::listing_key(name),
          prefix + index::metadata_key(name)});
      co_return index::join_head(state ? std::optional {std::move(state->value)} : std::nullopt,
        entry ? std::optional {std::move(entry->value)} : std::nullopt,
        metadata ? std::optional {std::move(metadata->value)} : std::nullopt);
    }).value;
}

std::optional<data::object_listing_fields> libfdb_index_mutation::listing(const std::string_view name)
{
  return read_key<data::object_listing_fields>(index::listing_key(name));
}

std::array<std::uint64_t, 4> libfdb_index_mutation::stats()
{
  return index_fdb_detail::transact<ceph::libfdb::commit_after_op::no_commit>(database,
    budget, [&](ceph::libfdb::transaction_handle txn)
      -> stdexec::task<std::array<std::uint64_t, 4>> {
      auto [count, size, accounted, rounded] = co_await index_fdb_detail::fdbx::get_all<
        index_fdb_detail::wire<std::uint64_t>, index_fdb_detail::wire<std::uint64_t>,
        index_fdb_detail::wire<std::uint64_t>, index_fdb_detail::wire<std::uint64_t>>(txn,
          std::array {prefix + index::accounting_key(0), prefix + index::accounting_key(1),
            prefix + index::accounting_key(2), prefix + index::accounting_key(3)});
      co_return std::array {count ? count->value : 0, size ? size->value : 0,
        accounted ? accounted->value : 0, rounded ? rounded->value : 0};
    }).value;
}

} // namespace rgw::salad::integration
