#ifndef CEPH_RGW_SALAD_CODEC_PAYLOAD_H
 #define CEPH_RGW_SALAD_CODEC_PAYLOAD_H

#include "model/payload.h"

#include <concepts>
#include <string>
#include <string_view>

namespace rgw::salad::payload {

template <typename T>
concept wire_value = std::same_as<T, reference> or std::same_as<T, intent> or
  std::same_as<T, ownership> or std::same_as<T, creation_receipt> or
  std::same_as<T, collection_claim>;

template <wire_value T>
std::string pack(const T& value);

template <wire_value T>
T unpack(std::string_view bytes);

} // namespace rgw::salad::payload

#endif // CEPH_RGW_SALAD_CODEC_PAYLOAD_H
