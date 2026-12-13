// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <expected>

namespace rgw::salad::operation {

enum struct mutation_failure_kind : std::uint8_t {
  not_committed,
  indeterminate
};

struct mutation_error final {
  int code;
  mutation_failure_kind kind;
};

template <typename ReceiptT>
using mutation_result = std::expected<ReceiptT, mutation_error>;

} // namespace rgw::salad::operation
