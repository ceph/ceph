// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_MUTATION_H
 #define RGW_SALAD_OPERATION_METADATA_MUTATION_H

#include <datum/codec/zpp.h>

#include "keyspace/object.h"
#include "model/data.h"

#include <cstddef>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

inline constexpr std::size_t maximum_metadata_page_records = 1'000;
inline constexpr std::size_t maximum_metadata_transaction_bytes = 8'000'000;

struct metadata_exact_upsert final {
  data::object_metadata_record metadata;

  constexpr bool operator==(const metadata_exact_upsert&) const = default;
};

struct metadata_exact_remove final {
  data::object_identity object;

  constexpr bool operator==(const metadata_exact_remove&) const = default;
};

struct metadata_current_set final {
  data::object_current_pointer current;

  constexpr bool operator==(const metadata_current_set&) const = default;
};

struct metadata_current_clear final {
  data::object_name object;

  constexpr bool operator==(const metadata_current_clear&) const = default;
};

using metadata_mutation =
  std::variant<metadata_exact_upsert,
               metadata_exact_remove,
               metadata_current_set,
               metadata_current_clear>;

auto serialize(const metadata_exact_upsert& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_exact_remove& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_current_set& value)
  -> decltype(datum::checked_members<1>(value));

auto serialize(const metadata_current_clear& value)
  -> decltype(datum::checked_members<1>(value));

constexpr void require_metadata_token(const std::string_view token)
{
  if (token.empty() || 256 < token.size()) {
    throw std::invalid_argument {
      "SALad metadata page and event tokens must contain 1-256 bytes"
    };
  }
}

constexpr void validate_converged_metadata(
  const data::object_metadata_record& metadata)
{
  if (metadata.version.object != metadata.storage.object) {
    throw std::invalid_argument {
      "SALad converged metadata requires matching identities"
    };
  }

  if (data::version_visibility::current != metadata.version.visibility &&
      data::version_visibility::noncurrent != metadata.version.visibility) {
    throw std::invalid_argument {
      "SALad converged metadata requires resolved visibility"
    };
  }

  if (data::object_kind::normal != metadata.version.kind &&
      data::object_kind::delete_marker != metadata.version.kind) {
    throw std::invalid_argument {
      "SALad converged metadata has an invalid object kind"
    };
  }

  if (data::object_kind::normal == metadata.version.kind &&
      !metadata.version.exists) {
    throw std::invalid_argument {
      "SALad converged normal metadata must exist"
    };
  }

  if (data::object_kind::delete_marker == metadata.version.kind &&
      metadata.version.exists) {
    throw std::invalid_argument {
      "SALad converged delete-marker metadata must not exist"
    };
  }
}

constexpr void validate_metadata_mutations(
  const std::span<const metadata_mutation> mutations)
{
  if (maximum_metadata_page_records < mutations.size()) {
    throw std::invalid_argument {
      "SALad metadata mutation event exceeds the mutation limit"
    };
  }

  for (const auto& mutation : mutations) {
    if (const auto *upsert = std::get_if<metadata_exact_upsert>(&mutation)) {
      validate_converged_metadata(upsert->metadata);
    }
  }
}

constexpr void account_metadata_transaction_bytes(std::size_t& total,
                                                   const std::size_t bytes)
{
  if (maximum_metadata_transaction_bytes < total ||
      maximum_metadata_transaction_bytes - total < bytes) {
    throw std::invalid_argument {
      "SALad metadata transaction exceeds its safe byte limit"
    };
  }
  total += bytes;
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_MUTATION_H
