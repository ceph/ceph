// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_VALUE_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_VALUE_H

#include <datum/key.h>

#include "fdb/interface.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <span>
#include <stdexcept>
#include <vector>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

// Own the exact stored representation through libfdb's raw conversion sink:
struct libfdb_raw_value final {
  std::vector<std::uint8_t> bytes;

  void operator()(const char* data, const std::size_t size)
  {
    bytes.assign_range(std::span {
      reinterpret_cast<const std::uint8_t*>(data), size
    });
  }

  constexpr bool operator==(const libfdb_raw_value&) const = default;
};

namespace libfdb_value_detail {

// Keep the envelope distinct from the earlier split records' domain schemas:
inline constexpr std::uint16_t paired_record_schema_version = 0x8001;

// Borrow fields only while libfdb's codec produces the owning stored bytes:
template <typename FirstT, typename SecondT>
struct paired_record_view final
{
  const FirstT& first;
  const SecondT* second;

  static auto serialize(auto& archive, const paired_record_view& value) -> zpp::bits::errc
  {
    const auto present = static_cast<std::byte>(nullptr != value.second);

    if (const auto error = archive(paired_record_schema_version, value.first, present);
        zpp::bits::failure(error)) {
      return error;
    }

    if (value.second) {
      return archive(*value.second);
    }

    return {};
  }
};

// The secondary key is retained only for oversized or unavailable inline fields:
template <typename FirstT, typename SecondT>
void write_record_pair(ceph::libfdb::transaction_handle& txn,
  const datum::key::encoded_key& primary, const datum::key::encoded_key& secondary,
  const FirstT& first, const SecondT* second)
{
  auto bytes = ceph::libfdb::to::convert(paired_record_view {first, second});

  if (ceph::libfdb::limits::maximum_value_bytes < bytes.size() && second) {
    const auto secondary_bytes = ceph::libfdb::to::convert(*second);

    if (ceph::libfdb::limits::maximum_value_bytes < secondary_bytes.size()) {
      throw std::invalid_argument {"SALAD FDB paired field exceeds the value limit"};
    }

    ceph::libfdb::set(txn, datum::key::key_view(secondary),
      ceph::libfdb::preencoded(secondary_bytes));
    bytes = ceph::libfdb::to::convert(paired_record_view<FirstT, SecondT> {first, nullptr});
    second = nullptr;
  }

  if (ceph::libfdb::limits::maximum_value_bytes < bytes.size()) {
    throw std::invalid_argument {"SALAD FDB combined record exceeds the value limit"};
  }

  ceph::libfdb::set(txn, datum::key::key_view(primary), ceph::libfdb::preencoded(bytes));

  if (second) {
    ceph::libfdb::erase(txn, datum::key::key_view(secondary));
  }
}

template <typename ValueT>
std::optional<ValueT> read_value(
  ceph::libfdb::transaction_handle& txn,
  const datum::key::encoded_key& storage_key)
{
  auto [value] = ceph::libfdb::get_all<ValueT>(txn, std::array {datum::key::key_view(storage_key)});

  return value;
}

inline void write_value(
  ceph::libfdb::transaction_handle& txn,
  const datum::key::encoded_key& storage_key,
  const auto& value)
{
  ceph::libfdb::set(txn, datum::key::key_view(storage_key), value);
}

} // namespace libfdb_value_detail

} // namespace rgw::salad::integration

#endif // RGW_SALAD_INTEGRATION_LIBFDB_VALUE_H
