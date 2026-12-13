#ifndef CEPH_RGW_SALAD_CODEC_PUBLICATION_H
 #define CEPH_RGW_SALAD_CODEC_PUBLICATION_H

#include "model/publication.h"
#include "model/erase_batch.h"

#include <concepts>
#include <string_view>

namespace rgw::salad::operation {
struct object_listing_page;
}

namespace rgw::salad::publication {

class prepared;

std::string pack_request(const prepared& request, std::uint64_t creation_version);

template <typename T>
concept wire_value = std::same_as<T, descriptor> or std::same_as<T, receipt> or
  std::same_as<T, reply> or std::same_as<T, claim_reply> or std::same_as<T, wire_request> or
  std::same_as<T, listing_request> or std::same_as<T, operation::object_listing_page> or
  std::same_as<T, retired_catalog> or std::same_as<T, metadata_update> or
  std::same_as<T, erase_batch> or std::same_as<T, erase_reply> or std::same_as<T, erase_receipt>;

bool is_retired_catalog(std::string_view bytes) noexcept;

template <wire_value T>
std::string pack(const T& value);

template <wire_value T>
T unpack(std::string_view bytes);

} // namespace rgw::salad::publication

#endif // CEPH_RGW_SALAD_CODEC_PUBLICATION_H
