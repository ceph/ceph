// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_KEYSPACE_METADATA_CAPTURE_H
 #define RGW_SALAD_KEYSPACE_METADATA_CAPTURE_H

#include <datum/key.h>

#include <cstdint>
#include <string_view>

namespace rgw::salad::key {

namespace datum = ceph::salad::datum;

namespace metadata_capture_detail {

inline constexpr std::string_view keyspace_segment = "metadata-capture";
inline constexpr std::string_view epoch_segment = "epoch";
inline constexpr std::string_view frontier_segment = "frontier";
inline constexpr std::string_view manifest_segment = "manifest";
inline constexpr std::string_view partition_segment = "partition";
inline constexpr std::string_view baseline_segment = "baseline";
inline constexpr std::string_view event_segment = "event";

} // namespace metadata_capture_detail

constexpr datum::key::encoded_key metadata_capture_root()
{
  return datum::key::keyspace(metadata_capture_detail::keyspace_segment);
}

constexpr datum::key::encoded_key metadata_capture_root(const std::string_view capture)
{
  return metadata_capture_root() / capture;
}

constexpr datum::key::encoded_key metadata_capture_manifest_key(
  const std::string_view capture)
{
  return metadata_capture_root(capture) /
         metadata_capture_detail::manifest_segment;
}

constexpr datum::key::encoded_key metadata_capture_epoch_key(
  const std::string_view capture)
{
  return metadata_capture_root(capture) /
         metadata_capture_detail::epoch_segment;
}

constexpr datum::key::encoded_key metadata_capture_frontier_key(
  const std::string_view capture)
{
  return metadata_capture_root(capture) /
         metadata_capture_detail::frontier_segment;
}

constexpr datum::key::encoded_key metadata_capture_partition_root(
  const std::string_view capture)
{
  return metadata_capture_root(capture) /
         metadata_capture_detail::partition_segment;
}

constexpr datum::key::encoded_key metadata_capture_partition_key(
  const std::string_view capture,
  const std::uint64_t partition)
{
  return metadata_capture_partition_root(capture) /
         datum::key::fixed_width_hexadecimal_segment(partition);
}

constexpr datum::key::encoded_key metadata_capture_baseline_root(
  const std::string_view capture,
  const std::uint64_t partition)
{
  return metadata_capture_root(capture) /
         metadata_capture_detail::baseline_segment /
         datum::key::fixed_width_hexadecimal_segment(partition);
}

constexpr datum::key::encoded_key metadata_capture_baseline_page_key(
  const std::string_view capture,
  const std::uint64_t partition,
  const std::uint64_t page)
{
  return metadata_capture_baseline_root(capture, partition) /
         datum::key::fixed_width_hexadecimal_segment(page);
}

constexpr datum::key::encoded_key metadata_capture_event_root(
  const std::string_view capture,
  const std::uint64_t partition)
{
  return metadata_capture_root(capture) /
         metadata_capture_detail::event_segment /
         datum::key::fixed_width_hexadecimal_segment(partition);
}

constexpr datum::key::encoded_key metadata_capture_event_page_key(
  const std::string_view capture,
  const std::uint64_t partition,
  const std::uint64_t page)
{
  return metadata_capture_event_root(capture, partition) /
         datum::key::fixed_width_hexadecimal_segment(page);
}

} // namespace rgw::salad::key

#endif // RGW_SALAD_KEYSPACE_METADATA_CAPTURE_H
