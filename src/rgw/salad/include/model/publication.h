#ifndef CEPH_RGW_SALAD_MODEL_PUBLICATION_H
 #define CEPH_RGW_SALAD_MODEL_PUBLICATION_H

#include "model/catalog_descriptor.h"
#include "model/payload.h"

#include <cstddef>
#include <cstdint>

namespace rgw::salad::publication {

inline constexpr data::object_count maximum_listing_results = 1000;
inline constexpr std::size_t maximum_listing_reply_bytes = 8'000'000;

struct receipt final
{
  index::fingerprint fingerprint {};

  std::int32_t status = 0;

  std::uint64_t revision = 0;

  bool operator==(const receipt&) const = default;

};

struct retired_catalog final
{
  descriptor catalog;

};

// Domain failure is returned after committing any accompanying ownership changes:
struct reply final
{
  std::int32_t status = 0;

  std::uint64_t revision = 0;

  bool replayed = false;
  bool fresh = false;

};

struct claim_reply final
{
  std::int32_t status = 0;

  payload::ownership observed;

};

struct wire_request final
{
  index::batch mutation;

  std::uint64_t creation_version = 0;

};

struct metadata_update final
{
  std::uint64_t generation = 0;

  std::string token;
  std::string name;

  std::uint64_t expected_revision = 0;

  std::string metadata;

};

struct listing_request final
{
  descriptor catalog;

  data::object_list_query query;

};

} // namespace rgw::salad::publication

#endif // CEPH_RGW_SALAD_MODEL_PUBLICATION_H
