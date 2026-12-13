#ifndef CEPH_RGW_SALAD_MODEL_ERASE_BATCH_H
 #define CEPH_RGW_SALAD_MODEL_ERASE_BATCH_H

#include "model/index_mutation.h"

namespace rgw::salad::publication {

inline constexpr std::size_t maximum_request_bytes = 100'000;

struct erase_command final
{
  std::string name;

  std::optional<std::uint64_t> expected_revision;

};

struct erase_batch final
{
  std::uint64_t generation = 0;

  std::string token;

  std::vector<erase_command> commands;

};

struct erase_reply final
{
  std::uint8_t count = 0;

  std::uint64_t conflicts = 0;
  std::uint64_t exhausted = 0;
  std::uint64_t corrupt = 0;

  std::uint64_t erased_bytes = 0;

  bool replayed = false;

};

struct erase_receipt final
{
  index::fingerprint fingerprint {};

  erase_reply result;

};

} // namespace rgw::salad::publication

#endif // CEPH_RGW_SALAD_MODEL_ERASE_BATCH_H
