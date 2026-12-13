// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_READ_H
#define RGW_SALAD_ATTACHMENT_RADOS_RGW_OBJECT_READ_H

#include "common/async/yield_context.h"
#include "include/buffer.h"
#include "salad/include/model/data.h"

#include <datum/extent.h>

#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <optional>
#include <string>

class DoutPrefixProvider;
class RGWGetDataCB;

namespace rgw::salad::operation {
struct multipart_part_page;
}

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

namespace detail {
struct rados_object_read_state;
struct rados_object_session_factory;
}

struct rados_object_part_selection final {
  data::byte_count size = 0;
  std::optional<std::map<std::string, ceph::buffer::list>> attrs;
  std::optional<std::uint32_t> parts_count;
  // Logical views retain parent attributes but replace its whole-object checksum.
  std::optional<ceph::buffer::list> checksum;
};

// Bind a metadata observation to its native bytes, layout and mutation tag:
class rados_object_session final {
  std::unique_ptr<detail::rados_object_read_state> state;

  explicit rados_object_session(
    std::unique_ptr<detail::rados_object_read_state> state) noexcept;

  friend struct detail::rados_object_session_factory;

 public:
  rados_object_session(rados_object_session&&) noexcept;

  ~rados_object_session();

  rados_object_session& operator=(rados_object_session&&) noexcept;

  rados_object_session(const rados_object_session&) = delete;
  rados_object_session& operator=(
    const rados_object_session&) = delete;

 public:
  // Consume the observation; return refreshed attrs and an owning session after acknowledgement:
  // A failed attempt leaves no reusable session.
  [[nodiscard]] auto set_attributes(
    const DoutPrefixProvider& dpp,
    std::map<std::string, ceph::buffer::list>& observed_attrs,
    std::map<std::string, ceph::buffer::list> attrs,
    std::map<std::string, ceph::buffer::list> removed_attrs,
    optional_yield y, bool log_op = true) && noexcept
    -> std::expected<rados_object_session, int>;

  [[nodiscard]] int iterate(const DoutPrefixProvider& dpp,
                            datum::byte_extent extent,
                            RGWGetDataCB& consume,
                            optional_yield y) noexcept;

  // Current attributes are already observed. Read legacy head omap under the same epoch.
  [[nodiscard]] auto torrent_info(const DoutPrefixProvider& dpp, optional_yield y) noexcept
    -> std::expected<ceph::buffer::list, int>;

  [[nodiscard]] auto select_part(const DoutPrefixProvider& dpp,
                                 int part_number,
                                 optional_yield y) noexcept
    -> std::expected<rados_object_part_selection, int>;

  [[nodiscard]] auto parts(const DoutPrefixProvider& dpp,
                           std::uint32_t maximum,
                           std::uint32_t marker,
                           operation::multipart_part_page& page,
                           optional_yield y) noexcept
    -> std::expected<std::uint32_t, int>;
};

} // namespace rgw::salad::integration

#endif
