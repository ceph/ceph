#ifndef CEPH_RGW_SALAD_CODEC_DIRECT_BUCKET_H
 #define CEPH_RGW_SALAD_CODEC_DIRECT_BUCKET_H

#include "model/direct_bucket.h"

#include <concepts>
#include <string_view>

namespace rgw::salad::direct {

template <typename T>
concept wire_value = std::same_as<T, bucket_binding> or std::same_as<T, bucket_envelope>;

template <wire_value T>
std::string pack(const T& value);

// Encode borrowed native bytes directly into the envelope:
std::string pack(const bucket_binding& binding, std::string_view native_info,
  bucket_record_kind kind = bucket_record_kind::instance);

template <wire_value T>
T unpack(std::string_view bytes);

} // namespace rgw::salad::direct

#endif // CEPH_RGW_SALAD_CODEC_DIRECT_BUCKET_H
