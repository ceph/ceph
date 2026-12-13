// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_RADOS_METADATA_JOURNAL_H
 #define RGW_SALAD_INTEGRATION_RADOS_METADATA_JOURNAL_H

#include "operation/metadata_journal_storage.h"
#include "operation/metadata_source_storage.h"

#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "common/async/yield_context.h"
#include "driver/rados/rgw_tools.h"

#include <ceph-datum.h>

#include <cerrno>
#include <iterator>
#include <map>
#include <optional>
#include <ranges>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

inline std::map<std::string, buffer::list> rados_omap_values_for(
  const std::vector<operation::metadata_journal_write>& writes)
{
  std::map<std::string, buffer::list> values;

  for (const auto& row : writes) {
    if (row.key.empty()) {
      throw std::logic_error {
        "SALad metadata journal commit has an empty OMAP key"
      };
    }
    buffer::list value;
    value.append(reinterpret_cast<const char*>(row.value.data()),
                 row.value.size());

    if (!values.emplace(row.key, std::move(value)).second) {
      throw std::logic_error {
        "SALad metadata journal commit repeats an OMAP key"
      };
    }
  }

  return values;
}

inline void prepare_rados_metadata_journal_commit(
  librados::ObjectWriteOperation& write_operation,
  const operation::metadata_journal_commit& commit)
{
  if (commit.writes.empty() && commit.removals.empty()) {
    throw std::invalid_argument {
      "SALad metadata journal commit contains no writes"
    };
  }
  static_cast<void>(operation::metadata_journal_commit_bytes(
    commit.writes, commit.removals));

  auto values = rados_omap_values_for(commit.writes);

  if (commit.expected_object_version) {
    write_operation.assert_version(*commit.expected_object_version);
  }

  if (!commit.expected_object_version) {
    write_operation.create(true);
  }
  if (!values.empty()) {
    write_operation.omap_set(values);
  }
  if (!commit.removals.empty()) {
    std::set<std::string> keys(std::ranges::begin(commit.removals),
                               std::ranges::end(commit.removals));
    if (keys.size() != commit.removals.size()) {
      throw std::logic_error {
        "SALad metadata journal commit repeats an OMAP removal"
      };
    }
    if (keys.contains(std::string {})) {
      throw std::logic_error {
        "SALad metadata journal commit has an empty OMAP removal"
      };
    }
    if (std::ranges::any_of(keys, [&](const auto& key) {
          return values.contains(key);
        })) {
      throw std::logic_error {
        "SALad metadata journal commit writes and removes the same OMAP key"
      };
    }
    write_operation.omap_rm_keys(keys);
  }
}

inline std::system_error rados_metadata_journal_error(
  const int result,
  const char *operation)
{
  return std::system_error {
    std::error_code { -result, std::generic_category() }, operation
  };
}

inline bool rados_metadata_journal_conflict(const int result) noexcept
{
  return -EEXIST == result || -ENOENT == result || -ERANGE == result ||
         -EOVERFLOW == result;
}

struct rados_metadata_journal_rows final {
  std::optional<std::uint64_t> object_version;
  std::map<std::string, buffer::list> values;
};

inline operation::metadata_source_rows metadata_source_rows_from(
  rados_metadata_journal_rows rows)
{
  operation::metadata_source_rows result {
    .object_version = rows.object_version
  };
  // Extract owned native nodes to move their binary keys into the SALAD map:
  while (!std::empty(rows.values)) {
    auto row = rows.values.extract(std::begin(rows.values));
    datum::binary_buffer bytes(row.mapped().length());
    datum::copy(row.mapped(), bytes);
    result.values.emplace(std::move(row.key()), std::move(bytes));
  }
  return result;
}

inline rados_metadata_journal_rows read_rados_metadata_journal_rows(
  const librados::IoCtx& source,
  const std::string& object,
  const std::set<std::string>& keys,
  optional_yield y = null_yield)
{
  std::map<std::string, buffer::list> values;
  auto omap_result = 0;
  librados::ObjectReadOperation read_operation;
  read_operation.omap_get_vals_by_keys(keys, &values, &omap_result);

  librados::IoCtx io;
  io.dup(source);
  auto object_version = std::uint64_t {0};
  const auto result = rgw_rados_operate(
    nullptr, io, object, std::move(read_operation), nullptr, y, 0, nullptr, &object_version);
  if (-ENOENT == result) {
    return {};
  }
  if (result < 0) {
    throw rados_metadata_journal_error(result,
                                       "read SALad metadata journal");
  }
  if (omap_result < 0) {
    throw rados_metadata_journal_error(
      omap_result, "read SALad metadata journal OMAP rows");
  }

  return {
    .object_version = object_version,
    .values = std::move(values)
  };
}

struct rados_metadata_journal final {
  librados::IoCtx io;
  std::string object;
  optional_yield yield;

  explicit rados_metadata_journal(const librados::IoCtx& source,
                                  std::string object,
                                  optional_yield yield = null_yield)
    : object(std::move(object)), yield(yield)
  {
    if (!source.is_valid() || this->object.empty()) {
      throw std::invalid_argument {
        "SALad RADOS metadata journal requires an I/O context and object"
      };
    }
    io.dup(source);
  }

  operation::metadata_source_rows read_metadata_source_rows(
    const std::set<std::string>& keys) const
  {
    return metadata_source_rows_from(
      read_rados_metadata_journal_rows(io, object, keys, yield));
  }

  operation::metadata_source_scan scan_metadata_source_rows(
    const std::string_view prefix,
    const std::string_view after,
    const std::size_t maximum) const
  {
    if (0 == maximum) {
      throw std::invalid_argument {
        "SALad metadata source scan requires a positive limit"
      };
    }

    std::map<std::string, buffer::list> values;
    auto more = false;
    auto omap_result = 0;
    librados::ObjectReadOperation read_operation;
    read_operation.omap_get_vals2(
      std::string { after }, std::string { prefix }, maximum, &values, &more,
      &omap_result);

    librados::IoCtx source;
    source.dup(io);
    auto object_version = std::uint64_t {0};
    const auto result = rgw_rados_operate(
      nullptr, source, object, std::move(read_operation), nullptr, yield,
      0, nullptr, &object_version);
    if (-ENOENT == result) {
      return {};
    }
    if (result < 0) {
      throw rados_metadata_journal_error(
        result, "scan SALad metadata source rows");
    }
    if (omap_result < 0) {
      throw rados_metadata_journal_error(
        omap_result, "scan SALad metadata source OMAP rows");
    }

    auto converted = metadata_source_rows_from({
      .object_version = object_version,
      .values = std::move(values)
    });
    return {
      .object_version = converted.object_version,
      .values = std::move(converted.values),
      .truncated = more
    };
  }

  bool commit(const operation::metadata_journal_commit& commit)
  {
    librados::ObjectWriteOperation write_operation;
    prepare_rados_metadata_journal_commit(write_operation, commit);

    const auto result = rgw_rados_operate(
      nullptr, io, object, std::move(write_operation), yield);
    if (rados_metadata_journal_conflict(result)) {
      return false;
    }
    if (result < 0) {
      throw rados_metadata_journal_error(result,
                                         "commit SALad metadata journal");
    }
    return true;
  }

};

static_assert(operation::metadata_journal_storage<rados_metadata_journal>);
static_assert(operation::metadata_source_storage<rados_metadata_journal>);

} // namespace rgw::salad::integration

#endif // RGW_SALAD_INTEGRATION_RADOS_METADATA_JOURNAL_H
