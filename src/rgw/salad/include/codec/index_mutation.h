// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_CODEC_INDEX_MUTATION_H
 #define RGW_SALAD_CODEC_INDEX_MUTATION_H

#include "model/index_mutation.h"

#include <concepts>
#include <string_view>
#include <utility>

namespace rgw::salad::index {

template <typename T>
concept wire_value = std::same_as<T, value> or std::same_as<T, command> or
  std::same_as<T, batch> or std::same_as<T, mutation_state> or
  std::same_as<T, generation_record> or std::same_as<T, receipt> or std::same_as<T, reply> or
  std::same_as<T, data::object_listing_fields> or std::same_as<T, std::uint64_t> or
  std::same_as<T, std::array<std::uint64_t, 4>> or
  std::same_as<T, std::pair<std::uint64_t, std::uint64_t>> or
  std::same_as<T, std::pair<std::int32_t, reply>>;

template <wire_value T>
std::string pack(const T& source);

template <wire_value T>
T unpack(std::string_view bytes);

} // namespace rgw::salad::index

#endif // RGW_SALAD_CODEC_INDEX_MUTATION_H
