// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "model/data.h"

#include <chrono>
#include <cstddef>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace rgw::salad::test {

namespace data = rgw::salad::data;

inline data::owner_identity sample_owner()
{
  return {
    .id = "owner-a",
    .display_name = "Owner A"
  };
}

inline data::bucket_identity sample_bucket()
{
  return {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
}

inline data::object_name sample_object_name()
{
  return {
    .bucket = sample_bucket(),
    .name = "2026/image.jpg",
    .ns = "metadata"
  };
}

inline data::object_identity sample_object()
{
  const auto name = sample_object_name();

  return {
    .bucket = name.bucket,
    .name = name.name,
    .ns = name.ns,
    .instance = "version-1"
  };
}

inline data::bucket_index_entry sample_bucket_index_entry(
  const data::bucket_identity& bucket,
  std::string name,
  std::string ns = "metadata",
  const data::version_visibility visibility = data::version_visibility::current,
  const bool exists = true,
  const data::object_kind kind = data::object_kind::normal,
  const data::version_epoch epoch = 1)
{
  return {
    .object = {
      .bucket = bucket,
      .name = std::move(name),
      .ns = std::move(ns),
      .instance = "version-1"
    },
    .epoch = epoch,
    .exists = exists,
    .visibility = visibility,
    .kind = kind
  };
}

inline data::object_storage_state sample_storage_state()
{
  return {
    .object = sample_object(),
    .storage_version = {
      .pool = 4,
      .epoch = 42
    },
    .version = {
      .read_version = "read-version",
      .write_version = "write-version"
    },
    .tags = {
      .object_tag = { std::byte { 0x6F }, std::byte { 0x31 } },
      .tail_tag = { std::byte { 0x74 } },
      .write_tag = "write-tag",
      .synthetic = true
    },
    .hints = {
      .atomic = true,
      .compressed = true,
      .head_data_bytes = 256
    },
    .source_zone = 7,
    .placement_group_version = 99
  };
}

inline std::vector<std::byte> sample_bytes(const std::string_view value)
{
  std::vector<std::byte> out;
  out.reserve(std::size(value));

  for (const auto ch : value) {
    out.emplace_back(static_cast<std::byte>(ch));
  }

  return out;
}

inline std::vector<data::object_attr> sample_attrs()
{
  return {
    data::object_attr {
      .name = "etag",
      .value = { std::byte { 0x65 }, std::byte { 0x31 } }
    },
    data::object_attr {
      .name = "content-type",
      .value = { std::byte { 0x74 } }
    }
  };
}

inline data::object_metadata_record sample_object_metadata_record()
{
  auto storage = sample_storage_state();

  return {
    .version = {
      .object = storage.object,
      .visibility = data::version_visibility::current,
      .kind = data::object_kind::normal,
      .exists = true,
      .listing = {
        .category = data::object_category::main,
        .size = 256,
        .accounted_size = 256,
        .etag = "etag-a",
        .content_type = "text/plain"
      },
      .epoch = storage.placement_group_version
    },
    .storage = std::move(storage),
    .attrs = sample_attrs()
  };
}

} // namespace rgw::salad::test
