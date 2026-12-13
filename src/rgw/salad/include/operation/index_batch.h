// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_INDEX_BATCH_H
 #define RGW_SALAD_OPERATION_INDEX_BATCH_H

#include "model/index_mutation.h"
#include "operation/index_mutation.h"

#include <cerrno>
#include <expected>
#include <generator>
#include <string_view>
#include <system_error>
#include <utility>
#include <variant>

namespace rgw::salad::index {

inline constexpr std::uint32_t maximum_value_bytes = 90'000;
inline constexpr std::uint32_t maximum_transaction_bytes = 8'000'000;
inline constexpr std::uint64_t minimum_reply_bytes = 7;
inline constexpr std::string_view accounting_record_key = "A";
inline constexpr std::string_view generation_key = "G";

inline int errno_for(const operation::index_mutation_error error) noexcept
{
  using error_type = operation::index_mutation_error;
  switch (error) {
  case error_type::invalid_request:
    return -EINVAL;
  case error_type::stale_generation:
    return -ESTALE;
  case error_type::revision_conflict:
    return -ECANCELED;
  case error_type::revision_exhausted:
    return -EOVERFLOW;
  case error_type::inconsistent_state:
    return -EIO;
  }
  return -EIO;
}

inline void require_success(const int status)
{
  if (status < 0) {
    throw std::system_error {-status, std::generic_category()};
  }
}

constexpr std::uint64_t rounded_size(const std::uint64_t size) noexcept
{
  return (size + 4095) & ~std::uint64_t {4095};
}

using metadata_fingerprints = std::array<fingerprint, operation::maximum_index_mutation_batch>;

struct prepared_batch final
{
  const batch& request;

  index::fingerprint fingerprint {};

  metadata_fingerprints metadata {};
};

struct batch_observation final
{
  std::uint64_t generation = 0;

  std::optional<receipt> attempt;

  std::vector<mutation_state> cells;
};

struct planned_batch final
{
  reply result;

  std::vector<operation::index_mutation_plan> commands;

  std::array<std::uint64_t, 4> stats_delta {};

  std::uint64_t metadata_writes = 0;
  std::uint64_t metadata_erases = 0;
  std::uint64_t listing_erases = 0;
};

struct write_row final
{
  std::string key;

  std::variant<std::string, std::string_view> value;

  std::string_view bytes() const noexcept
  {
    return std::visit([](const auto& value) { return std::string_view {value}; }, value);
  }

};

operation::index_mutation_view view_of(std::uint64_t generation, const command& request) noexcept;
operation::index_observation_view view_of(const mutation_state& observed) noexcept;
auto validate(std::uint64_t generation, const command& request)
  -> std::expected<void, operation::index_mutation_error>;
fingerprint fingerprint_bytes(std::string_view bytes);
fingerprint metadata_fingerprint(std::string_view bytes);
auto validate_batch(const batch& requests) -> std::expected<void, int>;
auto check_budget(const batch& requests, std::uint64_t wire_bytes, std::size_t key_prefix_bytes)
  -> std::expected<void, int>;
auto receipt_projection(const batch& requests, const metadata_fingerprints& metadata)
  -> std::pair<std::string, std::uint64_t>;
auto prepare_wire(const batch& requests) -> std::expected<std::string, int>;
auto prepare(const batch& requests, std::size_t key_prefix_bytes = 0)
  -> std::expected<prepared_batch, int>;
auto prepare(batch&&, std::size_t = 0) = delete;
auto prepare(const batch&&, std::size_t = 0) = delete;
auto plan(const batch_observation& observed, const prepared_batch& prepared)
  -> std::expected<planned_batch, int>;
std::string named_key(char tag, std::string_view name);
std::string cell_key(std::string_view name);
std::string metadata_key(std::string_view name);
std::string listing_key(std::string_view name);
std::string accounting_key(unsigned char field);
std::string receipt_bound(std::uint64_t generation);
std::string receipt_key(std::uint64_t generation, std::string_view token);
auto object_puts(const prepared_batch& prepared, const planned_batch& planned) -> std::generator<write_row>;
auto puts(const prepared_batch& prepared, const planned_batch& planned) -> std::generator<write_row>;
auto erasures(const prepared_batch& prepared, const planned_batch& planned) -> std::generator<std::string>;
cell join_head(std::optional<mutation_state> state, std::optional<data::object_listing_fields> entry,
  std::optional<std::string> metadata);

} // namespace rgw::salad::index

#endif // RGW_SALAD_OPERATION_INDEX_BATCH_H
