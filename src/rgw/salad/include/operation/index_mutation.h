// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_INDEX_MUTATION_H
 #define RGW_SALAD_OPERATION_INDEX_MUTATION_H

#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <optional>
#include <string_view>

namespace rgw::salad::operation {

inline constexpr std::size_t maximum_index_mutation_batch = 64;
inline constexpr std::size_t maximum_index_mutation_name = 4'096;
inline constexpr std::size_t maximum_index_mutation_token = 256;

enum class index_mutation_error : std::uint8_t {
  invalid_request,
  stale_generation,
  revision_conflict,
  revision_exhausted,
  inconsistent_state
};

// These views borrow the command and the cell owned by their transaction:
struct index_mutation_view final
{
  std::uint64_t generation;
  std::optional<std::uint64_t> expected_revision;
  std::string_view name;
  bool present;
  std::uint64_t size;
  std::uint64_t accounted_size;
};

struct index_observation_view final
{
  std::uint64_t revision = 0;
  std::uint64_t generation = 0;
  bool present = false;
  std::uint64_t size = 0;
  std::uint64_t accounted_size = 0;
};

struct index_mutation_plan final
{
  std::uint64_t revision;
  std::int64_t entries_delta = 0;
  std::int64_t size_delta = 0;
  std::int64_t accounted_size_delta = 0;
};

constexpr auto validate_index_mutation(const index_mutation_view command)
  -> std::expected<void, index_mutation_error>
{
  constexpr auto maximum_size = static_cast<std::uint64_t>(
    std::numeric_limits<std::int64_t>::max());

  if (0 == command.generation || command.name.empty() ||
      maximum_index_mutation_name < command.name.size() ||
      maximum_size < command.size || maximum_size - 4095 < command.accounted_size ||
      (!command.present && (0 != command.size || 0 != command.accounted_size))) {
    return std::unexpected(index_mutation_error::invalid_request);
  }

  return {};
}

// Batch receipt admission owns replay; this function plans one new mutation:
constexpr auto plan_index_mutation(const std::uint64_t active_generation,
  const index_observation_view observed, const index_mutation_view command)
  -> std::expected<index_mutation_plan, index_mutation_error>
{
  if (const auto valid = validate_index_mutation(command); !valid) {
    return std::unexpected(valid.error());
  }

  if (active_generation != command.generation) {
    return std::unexpected(index_mutation_error::stale_generation);
  }

  if ((0 == observed.revision && (0 != observed.generation || observed.present)) ||
      (0 != observed.revision && (0 == observed.generation || active_generation < observed.generation))) {
    return std::unexpected(index_mutation_error::inconsistent_state);
  }

  if (command.expected_revision && *command.expected_revision != observed.revision) {
    return std::unexpected(index_mutation_error::revision_conflict);
  }

  if (std::numeric_limits<std::uint64_t>::max() == observed.revision) {
    return std::unexpected(index_mutation_error::revision_exhausted);
  }

  constexpr auto maximum_size = static_cast<std::uint64_t>(
    std::numeric_limits<std::int64_t>::max());
  if (maximum_size < observed.size || maximum_size - 4095 < observed.accounted_size ||
      (!observed.present && (0 != observed.size || 0 != observed.accounted_size))) {
    return std::unexpected(index_mutation_error::inconsistent_state);
  }

  return index_mutation_plan {
    .revision = observed.revision + 1,
    .entries_delta = static_cast<std::int64_t>(command.present) -
                     static_cast<std::int64_t>(observed.present),
    .size_delta = static_cast<std::int64_t>(command.size) -
                  static_cast<std::int64_t>(observed.size),
    .accounted_size_delta = static_cast<std::int64_t>(command.accounted_size) -
                            static_cast<std::int64_t>(observed.accounted_size)
  };
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_INDEX_MUTATION_H
