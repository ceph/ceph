// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "cls/rgw/cls_rgw_salad_index.h"
#include "operation/index_batch.h"
#include "include/rados/librados.hpp"

#include <map>
#include <set>

namespace rgw::salad::integration {

// This provider owns a dedicated versioned catalog object, never an existing RGW bucket index:
class rados_index_mutation final
{
  librados::IoCtx io;

  std::string object;

  std::string execute(const auto method, const std::string_view bytes)
  {
    ceph::buffer::list input;
    input.append(bytes.data(), bytes.size());
    librados::ObjectWriteOperation write;
    ceph::buffer::list output;
    auto method_status = 0;
    write.exec(method, input, &output, &method_status);
    index::require_success(io.operate(object, &write, librados::OPERATION_RETURNVEC));
    index::require_success(method_status);
    return output.to_str();
  }

 public:
  rados_index_mutation(librados::IoCtx context, std::string catalog)
    : io(std::move(context)),
      object(std::move(catalog))
  {}

 public:
  void initialize(const std::uint64_t generation)
  {
    execute(index::initialize_method, index::pack(generation));
  }

  void fence(const std::uint64_t previous, const std::uint64_t next)
  {
    execute(index::fence_method, index::pack(std::pair {previous, next}));
  }

  index::reply apply(const index::batch& requests)
  {
    auto prepared = index::prepare_wire(requests);
    if (!prepared) {
      index::require_success(prepared.error());
    }
    const auto completion = [&] {
      try
       {
        return index::unpack<index::native_completion>(
          execute(index::mutate_method, std::move(*prepared)));
       }
      catch (...)
       {
        std::throw_with_nested(std::runtime_error {"SALAD publication outcome needs reconciliation"});
       }
    }();
    index::require_success(completion.first);
    return completion.second;
  }

  void prune_receipts(const std::uint64_t before_generation)
  {
    execute(index::prune_method, index::pack(before_generation));
  }

  std::optional<index::receipt> observe_attempt(const index::batch& requests)
  {
    const auto prepared = index::prepare(requests);
    if (!prepared) {
      index::require_success(prepared.error());
    }
    auto stored = read_key<index::receipt>(index::receipt_key(requests.generation, requests.token));
    if (stored && stored->fingerprint != prepared->fingerprint) {
      index::require_success(-EINVAL);
    }
    return stored;
  }

 private:
  template <typename T>
  std::optional<T> read_key(const std::string& key)
  {
    std::map<std::string, ceph::buffer::list> values;
    librados::ObjectReadOperation read;
    auto status = 0;
    read.omap_get_vals_by_keys(std::set {key}, &values, &status);
    index::require_success(io.operate(object, &read, nullptr));
    index::require_success(status);
    if (values.empty()) {
      return std::nullopt;
    }
    return index::unpack<T>(values.begin()->second.to_str());
  }

 public:
  index::cell read(const std::string_view name)
  {
    const auto state_key = index::cell_key(name);
    const auto listing_key = index::listing_key(name);
    const auto metadata_key = index::metadata_key(name);
    std::map<std::string, ceph::buffer::list> values;
    librados::ObjectReadOperation read;
    auto status = 0;
    read.omap_get_vals_by_keys(std::set {state_key, listing_key, metadata_key}, &values, &status);
    index::require_success(io.operate(object, &read, nullptr));
    index::require_success(status);
    std::optional<index::mutation_state> state;
    std::optional<data::object_listing_fields> entry;
    std::optional<std::string> metadata;
    if (const auto found = values.find(state_key); values.end() != found) {
      state = index::unpack<index::mutation_state>(found->second.to_str());
    }
    if (const auto found = values.find(listing_key); values.end() != found) {
      entry = index::unpack<data::object_listing_fields>(found->second.to_str());
    }
    if (const auto found = values.find(metadata_key); values.end() != found) {
      metadata = found->second.to_str();
    }
    return index::join_head(std::move(state), std::move(entry), std::move(metadata));
  }

  std::optional<data::object_listing_fields> listing(const std::string_view name)
  {
    return read_key<data::object_listing_fields>(index::listing_key(name));
  }

  std::array<std::uint64_t, 4> stats()
  {
    return read_key<std::array<std::uint64_t, 4>>(
      std::string {index::accounting_record_key}).value_or(std::array<std::uint64_t, 4> {});
  }

};

} // namespace rgw::salad::integration
