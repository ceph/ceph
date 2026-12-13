#ifndef CEPH_RGW_SALAD_OPERATION_PAYLOAD_H
 #define CEPH_RGW_SALAD_OPERATION_PAYLOAD_H

#include "model/payload.h"

#include <cerrno>
#include <expected>
#include <optional>
#include <string_view>

namespace rgw::salad::payload {

constexpr bool has_valid_namespace(const std::string_view ns) noexcept
{
  return ns.starts_with(namespace_prefix) && namespace_prefix.size() < ns.size() &&
    ns.size() <= 256 && ns.find('\0') == std::string_view::npos;
}

// Field shape does not establish physical existence, a seal, or catalog admission
constexpr bool has_valid_fields(const reference& body) noexcept
{
  return 0 <= body.pool && has_valid_namespace(body.ns) &&
    body.object.starts_with("body/") && 5 < body.object.size() &&
    body.object.size() <= 512 && body.object.find('\0') == std::string::npos &&
    body.size <= maximum_body_bytes;
}

constexpr bool has_valid_fields(const intent& request) noexcept
{
  return 0 != request.generation && !request.token.empty() && request.token.size() <= 256 &&
    !request.name.empty() && request.name.size() <= 4096 && has_valid_fields(request.body);
}

constexpr bool same_location(const reference& lhs, const reference& rhs) noexcept
{
  return lhs.pool == rhs.pool && lhs.ns == rhs.ns && lhs.object == rhs.object;
}

constexpr bool has_valid_fields(const ownership& observed) noexcept
{
  if (state::claimed < observed.phase) {
    return false;
  }
  if (state::prepared == observed.phase) {
    return 0 == observed.revision;
  }
  if (0 == observed.revision) {
    return state::claimed == observed.phase;
  }

  return observed.creator_quiescent;
}

// Only fresh preparation permits one native creation attempt for this identity:
inline auto prepare(const std::uint64_t active_generation, const intent& request,
  const std::optional<intent>& stored, const std::optional<ownership>& observed)
  -> std::expected<preparation, int>
{
  if (!has_valid_fields(request)) {
    return std::unexpected(-EINVAL);
  }
  if (active_generation != request.generation) {
    return std::unexpected(-ESTALE);
  }
  if (stored.has_value() != observed.has_value() ||
      (stored && !has_valid_fields(*stored)) ||
      (observed && !has_valid_fields(*observed))) {
    return std::unexpected(-EIO);
  }
  if (!stored) {
    return preparation::fresh;
  }
  if (*stored != request) {
    return std::unexpected(-EEXIST);
  }

  return preparation::existing;
}

inline auto finish_creation(const intent& request, ownership observed,
  const creation_receipt& completed) -> std::expected<ownership, int>
{
  if (!has_valid_fields(request) || !has_valid_fields(observed)) {
    return std::unexpected(-EIO);
  }
  if (0 == completed.version || completed.body != request.body) {
    return std::unexpected(-EINVAL);
  }
  observed.creator_quiescent = true;

  return observed;
}

// Generation, intent and receipt admission plus creator drain precede this transition:
inline auto publish(const ownership drained, const std::uint64_t revision)
  -> std::expected<ownership, int>
{
  if (!has_valid_fields(drained)) {
    return std::unexpected(-EIO);
  }
  if (0 == revision || !drained.creator_quiescent) {
    return std::unexpected(-EINVAL);
  }
  if (state::live == drained.phase) {
    return std::unexpected(-EIO);
  }
  if (state::prepared != drained.phase) {
    return std::unexpected(-ECANCELED);
  }

  return ownership {.phase = state::live, .creator_quiescent = true, .revision = revision};
}

// The caller proves original creator completion before retiring unreachable ownership:
inline auto retire_published(const std::uint64_t revision) -> std::expected<ownership, int>
{
  if (0 == revision) {
    return std::unexpected(-EIO);
  }

  return ownership {.phase = state::retired, .creator_quiescent = true, .revision = revision};
}

inline auto claim(ownership observed, const bool referenced_by_head)
  -> std::expected<ownership, int>
{
  if (!has_valid_fields(observed)) {
    return std::unexpected(-EIO);
  }
  if (referenced_by_head || state::live == observed.phase) {
    return std::unexpected(-EBUSY);
  }
  observed.phase = state::claimed;

  return observed;
}

constexpr bool permits_reclamation(const ownership& observed) noexcept
{
  return has_valid_fields(observed) && state::claimed == observed.phase &&
    observed.creator_quiescent;
}

} // namespace rgw::salad::payload

#endif // CEPH_RGW_SALAD_OPERATION_PAYLOAD_H
