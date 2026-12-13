// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/async/yield_context.h"
#include "include/buffer.h"

#include <cerrno>
#include <expected>
#include <functional>
#include <map>
#include <string>
#include <utility>

class DoutPrefixProvider;
struct RGWBucketInfo;

namespace rgw::salad::integration {

using rados_bucket_attrs = std::map<std::string, ceph::buffer::list>;

namespace detail {

template <typename ValueT>
struct rados_bucket_update final
{
  ValueT value;

  bool write_required = true;
};

inline constexpr unsigned maximum_raced_write_retries = 15;

// Apply, compare-and-write, then reapply after every raced refresh:
template <typename ValueT, typename MutatorT, typename WriterT, typename RefreshT>
[[nodiscard]] auto update_bucket(
  RGWBucketInfo& bucket,
  rados_bucket_attrs& attrs,
  MutatorT&& mutate,
  WriterT&& persist,
  RefreshT&& refresh) noexcept -> std::expected<ValueT, int>
try
{
  for (auto attempt = 0u; ; ++attempt) {
    auto update = std::invoke(mutate, bucket, attrs);

    if (!update) {
      return std::unexpected {update.error()};
    }

    if (!update->write_required) {
      return std::move(update->value);
    }

    const auto ret = std::invoke(persist, bucket, attrs);

    if (0 <= ret) {
      return std::move(update->value);
    }

    if (-ECANCELED != ret || maximum_raced_write_retries == attempt) {
      return std::unexpected {ret};
    }

    if (const auto ret = std::invoke(refresh, bucket, attrs); ret < 0) {
      return std::unexpected {ret};
    }
  }
}
catch (...)
{
  return std::unexpected {-EIO};
}

template <typename ValueT, typename RadosT, typename MutatorT, typename WriterT>
[[nodiscard]] auto update_rados_bucket(const DoutPrefixProvider& dpp, RadosT& rados,
  RGWBucketInfo& bucket, rados_bucket_attrs& attrs, const optional_yield y,
  MutatorT&& mutate, WriterT&& persist) noexcept -> std::expected<ValueT, int>
{
  return update_bucket<ValueT>(bucket, attrs, std::forward<MutatorT>(mutate),
    std::forward<WriterT>(persist), [&dpp, &rados, &y](RGWBucketInfo& current,
      rados_bucket_attrs& current_attrs) {
      return rados.try_refresh_bucket_info(current, nullptr, &dpp, y, &current_attrs,
        rados.ctl.bucket);
    });
}

} // namespace detail

} // namespace rgw::salad::integration
