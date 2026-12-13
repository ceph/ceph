// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "include/buffer.h"

#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <optional>
#include <string>

class DoutPrefixProvider;
class RGWGetObj_Filter;
class optional_yield;

namespace rgw {

// A backend-neutral sink for an owning stream of object-data chunks:
struct DataProcessor {
  virtual ~DataProcessor() = default;

  // An empty list flushes buffered data without waiting for its completion.
  virtual int process(buffer::list&& data, std::uint64_t offset) = 0;
};

// Caller-owned copy transforms share the existing read filters and stream sink.
// A false need_copy_data() permits native manifest/refcount cloning without
// binding a writer. Successful binding returns an input filter owned by this
// transform; both the transform and borrowed writer must outlive streaming,
// including yields. Finalizing attrs after flush can also supply a logical-size
// correction; neither operation commits the destination object.
class DataProcessorFactory {
public:
  virtual ~DataProcessorFactory() = default;

  virtual bool need_copy_data() = 0;

  virtual auto set_writer(
    DataProcessor& writer, std::map<std::string, ceph::buffer::list>& attrs,
    const DoutPrefixProvider *dpp, optional_yield y)
    -> std::expected<std::reference_wrapper<RGWGetObj_Filter>, int> = 0;

  virtual auto finalize_attrs(std::map<std::string, ceph::buffer::list>&)
    -> std::optional<std::uint64_t>
  {
    return std::nullopt;
  }
};

} // namespace rgw
