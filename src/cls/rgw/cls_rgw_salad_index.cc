// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "cls_rgw_salad_index.h"
#include "rgw/salad/include/operation/index_batch.h"
#include "objclass/objclass.h"

#include <algorithm>
#include <map>
#include <set>

namespace rgw::salad::index {
namespace {

ceph::buffer::list native_buffer(const std::string_view bytes)
{
  ceph::buffer::list result;
  result.append(bytes.data(), bytes.size());
  return result;
}

int read_generation(cls_method_context_t context, std::uint64_t& generation)
{
  ceph::buffer::list bytes;
  const auto status = cls_cxx_map_get_val(context, std::string {generation_key}, &bytes);
  if (status < 0) {
    return status;
  }
  generation = unpack<generation_record>(bytes.to_str()).generation;
  return 0;
}

template <typename Fn>
int checked(Fn&& fn)
{
  try
   {
    return fn();
   }
  catch (const ceph::buffer::error&)
   {
    return -EIO;
   }
  catch (const std::system_error& error)
   {
    return -error.code().value();
   }
  catch (const std::exception&)
   {
    return -EIO;
   }
}

int initialize(cls_method_context_t context, ceph::buffer::list* input,
  ceph::buffer::list* output)
{
  return checked([&] {
    const auto requested = unpack<std::uint64_t>(input->to_str());
    if (0 == requested) {
      return -EINVAL;
    }
    std::uint64_t observed = 0;
    const auto status = read_generation(context, observed);
    if (0 == status) {
      return requested == observed ? 0 : -EEXIST;
    }
    if (-ENOENT != status) {
      return status;
    }
    // A new catalog may not adopt a existing RGW index or an object with orphaned rows:
    ceph::buffer::list header;
    const auto header_status = cls_cxx_map_read_header(context, &header);
    if (header_status < 0 && -ENOENT != header_status && -ENODATA != header_status) {
      return header_status;
    }
    if (0 != header.length()) {
      return -EEXIST;
    }
    std::set<std::string> keys;
    auto more = false;
    const auto keys_status = cls_cxx_map_get_keys(context, "", 1, &keys, &more);
    if (keys_status < 0 && -ENOENT != keys_status) {
      return keys_status;
    }
    if (!keys.empty()) {
      return -EEXIST;
    }
    auto bytes = native_buffer(pack(generation_record {.generation = requested}));
    return cls_cxx_map_set_val(context, std::string {generation_key}, &bytes);
  });
}

int fence(cls_method_context_t context, ceph::buffer::list* input, ceph::buffer::list* output)
{
  return checked([&] {
    const auto request = unpack<std::pair<std::uint64_t, std::uint64_t>>(input->to_str());
    if (request.second <= request.first) {
      return -EINVAL;
    }
    std::uint64_t observed = 0;
    require_success(read_generation(context, observed));
    if (request.second == observed) {
      return 0;
    }
    if (request.first != observed) {
      return -ESTALE;
    }
    auto bytes = native_buffer(pack(generation_record {.generation = request.second}));
    return cls_cxx_map_set_val(context, std::string {generation_key}, &bytes);
  });
}

int prune(cls_method_context_t context, ceph::buffer::list* input, ceph::buffer::list* output)
{
  return checked([&] {
    const auto before = unpack<std::uint64_t>(input->to_str());
    std::uint64_t generation = 0;
    require_success(read_generation(context, generation));
    if (0 == before || generation < before) {
      return -EINVAL;
    }
    return cls_cxx_map_remove_range(context, "R", receipt_bound(before));
  });
}

int mutate(cls_method_context_t context, ceph::buffer::list* input,
  ceph::buffer::list* output)
{
  return checked([&] {
    if (maximum_transaction_bytes < input->length()) {
      return -E2BIG;
    }
    const auto requests = unpack<batch>(input->to_str());
    const auto rejected = [&](const int status) {
      *output = native_buffer(pack(native_completion {status, {}}));
      return 0;
    };
    const auto prepared = prepare(requests);
    if (!prepared) {
      return rejected(prepared.error());
    }
    batch_observation observed;
    require_success(read_generation(context, observed.generation));
    const auto attempt_key = receipt_key(requests.generation, requests.token);
    std::set<std::string> keys {attempt_key, std::string {accounting_record_key}};
    for (const auto& request : requests.commands) {
      keys.emplace(cell_key(request.name));
    }
    std::map<std::string, ceph::buffer::list> values;
    require_success(cls_cxx_map_get_vals_by_keys(context, keys, &values));
    if (const auto found = values.find(attempt_key); values.end() != found) {
      observed.attempt = unpack<receipt>(found->second.to_str());
    }
    if (!observed.attempt) {
      observed.cells.reserve(requests.commands.size());
      for (const auto& request : requests.commands) {
        const auto found = values.find(cell_key(request.name));
        observed.cells.push_back(values.end() == found ? mutation_state {} :
          unpack<mutation_state>(found->second.to_str()));
      }
    }
    const auto planned = plan(observed, *prepared);
    if (!planned) {
      return rejected(planned.error());
    }
    if (planned->result.replayed) {
      *output = native_buffer(pack(native_completion {0, planned->result}));
      return 0;
    }

    // Plan every command before producing any writes; conflicts abort the entire batch:
    std::map<std::string, ceph::buffer::list> writes;
    for (auto&& row : puts(*prepared, *planned)) {
      writes.emplace(std::move(row.key), native_buffer(row.bytes()));
    }
    if (std::ranges::any_of(planned->stats_delta, [](const auto value) { return 0 != value; })) {
      const auto found = values.find(std::string {accounting_record_key});
      auto totals = values.end() == found ? std::array<std::uint64_t, 4> {} :
        unpack<std::array<std::uint64_t, 4>>(found->second.to_str());
      for (auto field = 0u; field < totals.size(); ++field) {
        totals[field] += planned->stats_delta[field];
      }
      writes.emplace(std::string {accounting_record_key}, native_buffer(pack(totals)));
    }
    require_success(cls_cxx_map_set_vals(context, &writes));
    for (const auto& key : erasures(*prepared, *planned)) {
      require_success(cls_cxx_map_remove_key(context, key));
    }
    *output = native_buffer(pack(native_completion {0, planned->result}));
    return 0;
  });
}

} // namespace

void register_methods(cls_handle_t handle)
{
  cls_method_handle_t method;
  ClassRegistrar<cls::rgw::ClassId> registrar {handle};
  registrar.register_cxx_method(initialize_method, initialize, &method);
  registrar.register_cxx_method(fence_method, fence, &method);
  registrar.register_cxx_method(mutate_method, mutate, &method);
  registrar.register_cxx_method(prune_method, prune, &method);
}

} // namespace rgw::salad::index
