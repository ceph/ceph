#ifndef CEPH_RGW_READ_RANGE_H
 #define CEPH_RGW_READ_RANGE_H

#include <cerrno>
#include <cstdint>

namespace rgw {

// Normalize inclusive read bounds, including suffix and open-ended ranges.
[[nodiscard]] constexpr int range_to_ofs(
  const std::uint64_t obj_size, std::int64_t& ofs, std::int64_t& end) noexcept
{
  if (ofs < 0) {
    ofs += obj_size;
    if (ofs < 0) { ofs = 0; }
    end = obj_size - 1;
  } else if (end < 0) {
    end = obj_size - 1;
  }
  if (obj_size > 0) {
    if (ofs >= static_cast<std::int64_t>(obj_size)) { return -ERANGE; }
    if (end >= static_cast<std::int64_t>(obj_size)) { end = obj_size - 1; }
  }
  return 0;
}

} // namespace rgw

#endif
