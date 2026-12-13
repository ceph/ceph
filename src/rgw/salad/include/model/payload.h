#ifndef CEPH_RGW_SALAD_MODEL_PAYLOAD_H
 #define CEPH_RGW_SALAD_MODEL_PAYLOAD_H

#include "model/index_mutation.h"

#include <cstdint>
#include <string>
#include <string_view>

namespace rgw::salad::payload {

inline constexpr std::uint64_t maximum_body_bytes = 64 * 1024;
inline constexpr std::string_view namespace_prefix = "salad-direct-v1/";

struct reference final
{
  std::int64_t pool = -1;

  std::string ns;
  std::string object;

  std::uint64_t size = 0;

  index::fingerprint digest {};

  bool operator==(const reference&) const = default;

};

// Immutable intent and mutable ownership occupy separate selected-catalog keys:
struct intent final
{
  std::uint64_t generation = 0;

  std::string token;
  std::string name;

  index::fingerprint fingerprint {};

  reference body;

  bool operator==(const intent&) const = default;

};

enum struct state : std::uint8_t { prepared, live, retired, claimed };

struct ownership final
{
  state phase = state::prepared;

  bool creator_quiescent = false;

  std::uint64_t revision = 0;

  bool operator==(const ownership&) const = default;

};

// A positive native completion, never reconstructed from finding body bytes:
struct creation_receipt final
{
  reference body;

  std::uint64_t version = 0;

  bool operator==(const creation_receipt&) const = default;

};

// The collector obtains this observation from its committed catalog transaction
// Decoding a stored value alone does not establish permission to remove bytes
struct collection_claim final
{
  intent request;

  ownership observed;

  bool operator==(const collection_claim&) const = default;

};

enum struct preparation : std::uint8_t { fresh, existing };

// One immutable snapshot supplies the intent digest and the later native write:
class prepared_body final
{
  reference storage;

  std::string data;

 public:
  prepared_body(std::int64_t pool, std::string ns, std::string object, std::string bytes);
  prepared_body(prepared_body&& other) noexcept;
  prepared_body(const prepared_body&) = delete;

 public:
  prepared_body& operator=(prepared_body&& other) noexcept;
  prepared_body& operator=(const prepared_body&) = delete;

 public:
  const reference& description() const& noexcept { return storage; }
  const reference& description() const&& = delete;

  std::string_view bytes() const& noexcept { return data; }
  std::string_view bytes() const&& = delete;

};

} // namespace rgw::salad::payload

#endif // CEPH_RGW_SALAD_MODEL_PAYLOAD_H
