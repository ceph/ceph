#include "cls_rgw_salad_publication.h"
#include "rgw/salad/include/operation/publication.h"
#include "rgw/salad/include/operation/publication_read.h"
#include "rgw/salad/include/operation/erase_batch.h"
#include "rgw/salad/include/codec/publication.h"
#include "rgw/salad/include/codec/payload.h"
#include "rgw/salad/include/codec/index_mutation.h"
#include "objclass/objclass.h"

#include <map>
#include <set>

namespace rgw::salad::publication {
namespace {

ceph::buffer::list native_buffer(const std::string_view bytes)
{
  ceph::buffer::list result;
  result.append(bytes.data(), bytes.size());
  return result;
}

std::string_view bounded_input(ceph::buffer::list& input)
{
  index::require_success(100'000 < input.length() ? -E2BIG : 0);
  return {input.c_str(), input.length()};
}

template <typename Fn>
int checked(Fn&& fn)
{
  try
   {
    return fn();
   }
  catch (const std::system_error& error)
   {
    return -error.code().value();
   }
  catch (...)
   {
    return -EIO;
   }
}

template <std::size_t Count>
struct rows final
{
  std::map<std::string, ceph::buffer::list> native;

  std::array<std::optional<std::string_view>, Count> views;

  rows(cls_method_context_t context, const std::array<std::string, Count>& keys)
  {
    std::set<std::string> wanted;
    for (const auto& key : keys) {
      if (!key.empty()) { wanted.emplace(key); }
    }
    // A single point group observes G, R, C and both ownership records atomically:
    index::require_success(cls_cxx_map_get_vals_by_keys(context, wanted, &native));
    for (auto i = 0uz; i < keys.size(); ++i) {
      if (const auto found = native.find(keys[i]); native.end() != found) {
        views[i] = std::string_view {found->second.c_str(), found->second.length()};
      }
    }
  }

};

int initialize(cls_method_context_t context, ceph::buffer::list *input, ceph::buffer::list *output)
{
  return checked([&] {
    const auto requested = unpack<descriptor>(bounded_input(*input));
    ceph::buffer::list current;
    const auto found = cls_cxx_map_get_val(context, "G", &current);
    if (0 == found) {
      return requested == read_catalog(current.to_str()) ? 0 : -EEXIST;
    }
    index::require_success(-ENOENT == found ? 0 : found);
    // Even an empty pre-existing object may belong to another format or owner:
    index::require_success(cls_cxx_create(context, true));
    auto bytes = native_buffer(pack(requested));
    return cls_cxx_map_set_val(context, "G", &bytes);
  });
}

int mutate(cls_method_context_t context, ceph::buffer::list *input, ceph::buffer::list *output)
{
  return checked([&] {
    auto wire = unpack<wire_request>(bounded_input(*input));
    const prepared request {std::move(wire.mutation)};
    const auto keys = read_keys(request);
    rows stored {context, keys};
    const auto observed = decode_observation(request, wire.creation_version, stored.views);
    const auto planned = plan(request, wire.creation_version, observed);
    index::require_success(planned ? 0 : planned.error());
    if (!planned->objects && planned->controls.empty()) {
      *output = native_buffer(pack(planned->result));
      return 0;
    }
    std::map<std::string, ceph::buffer::list> writes;
    for (const auto& row : puts(request, *planned)) {
      writes.emplace(row.key, native_buffer(row.bytes()));
    }
    if (planned->objects) {
      // The v6 and direct profiles share object images and accounting semantics:
      const auto& delta = planned->objects->stats_delta;
      if (std::ranges::any_of(delta, [](const auto value) { return 0 != value; })) {
        ceph::buffer::list bytes;
        const auto status = cls_cxx_map_get_val(context, "A", &bytes);
        index::require_success(-ENOENT == status ? 0 : status);
        auto totals = -ENOENT == status ? std::array<std::uint64_t, 4> {} :
          index::unpack<std::array<std::uint64_t, 4>>(bytes.to_str());
        for (auto i = 0u; i < totals.size(); ++i) { totals[i] += delta[i]; }
        writes.emplace("A", native_buffer(index::pack(totals)));
      }
    }
    index::require_success(cls_cxx_map_set_vals(context, &writes));
    if (planned->objects) {
      const auto image = request.image();
      for (const auto& key : index::erasures(image, *planned->objects)) {
        index::require_success(cls_cxx_map_remove_key(context, key));
      }
    }
    *output = native_buffer(pack(planned->result));
    return 0;
  });
}

int update_metadata(cls_method_context_t context, ceph::buffer::list *input, ceph::buffer::list *output)
{
  return checked([&] {
    const prepared_metadata request {unpack<metadata_update>(bounded_input(*input))};
    rows stored {context, read_keys(request)};
    const auto planned = plan(request, stored.views);
    index::require_success(planned ? 0 : planned.error());
    if (!planned->controls.empty()) {
      std::map<std::string, ceph::buffer::list> writes;
      for (const auto& row : planned->controls) {
        writes.emplace(row.key, native_buffer(row.bytes()));
      }
      index::require_success(cls_cxx_map_set_vals(context, &writes));
    }
    *output = native_buffer(pack(planned->result));
    return 0;
  });
}

int erase_objects(cls_method_context_t context, ceph::buffer::list *input, ceph::buffer::list *output)
{
  return checked([&] {
    const prepared_erase request {unpack<erase_batch>(bounded_input(*input))};
    const auto keys = read_keys(request);
    const std::set<std::string> wanted {std::begin(keys), std::end(keys)};
    std::map<std::string, ceph::buffer::list> native;
    index::require_success(cls_cxx_map_get_vals_by_keys(context, wanted, &native));
    std::vector<std::optional<std::string_view>> views(keys.size());
    for (auto i = 0uz; i < keys.size(); ++i) {
      if (const auto found = native.find(keys[i]); std::end(native) != found) {
        views[i] = std::string_view {found->second.c_str(), found->second.length()};
      }
    }
    const auto planned = plan(request, views);
    index::require_success(planned ? 0 : planned.error());
    std::map<std::string, ceph::buffer::list> writes;
    for (const auto& row : planned->controls) { writes.emplace(row.key, native_buffer(row.bytes())); }
    if (std::ranges::any_of(planned->stats_delta, [](const auto delta) { return 0 != delta; })) {
      ceph::buffer::list bytes;
      const auto status = cls_cxx_map_get_val(context, "A", &bytes);
      index::require_success(-ENOENT == status ? 0 : status);
      auto totals = -ENOENT == status ? std::array<std::uint64_t, 4> {} :
        index::unpack<std::array<std::uint64_t, 4>>(bytes.to_str());
      for (auto i = 0uz; i < totals.size(); ++i) { totals[i] += planned->stats_delta[i]; }
      writes.emplace("A", native_buffer(index::pack(totals)));
    }
    if (!writes.empty()) { index::require_success(cls_cxx_map_set_vals(context, &writes)); }
    for (const auto& key : planned->erasures) { index::require_success(cls_cxx_map_remove_key(context, key)); }
    *output = native_buffer(pack(planned->result));
    return 0;
  });
}

int prepare_body(cls_method_context_t context, ceph::buffer::list *input, ceph::buffer::list *output)
{
  return checked([&] {
    const auto request = payload::unpack<payload::intent>(bounded_input(*input));
    rows stored {context, prepare_keys(request)};
    const auto planned = prepare(request, decode_preparation(request, stored.views));
    index::require_success(planned ? 0 : planned.error());
    if (!planned->controls.empty()) {
      std::map<std::string, ceph::buffer::list> writes;
      for (const auto& row : planned->controls) {
        writes.emplace(row.key, native_buffer(row.bytes()));
      }
      index::require_success(cls_cxx_map_set_vals(context, &writes));
    }
    *output = native_buffer(pack(planned->result));
    return 0;
  });
}

int collect(cls_method_context_t context, ceph::buffer::list *input, ceph::buffer::list *output)
{
  return checked([&] {
    const auto request = payload::unpack<payload::intent>(bounded_input(*input));
    rows stored {context, claim_keys(request)};
    const auto planned = claim(request, decode_claim(request, stored.views));
    if (!planned) {
      *output = native_buffer(pack(claim_reply {.status = planned.error()}));
      return 0;
    }
    std::map<std::string, ceph::buffer::list> writes;
    for (const auto& row : planned->controls) {
      writes.emplace(row.key, native_buffer(row.bytes()));
    }
    index::require_success(cls_cxx_map_set_vals(context, &writes));
    *output = native_buffer(pack(planned->result));
    return 0;
  });
}

int retire_catalog(cls_method_context_t context, ceph::buffer::list *input, ceph::buffer::list *output)
{
  return checked([&] {
    const auto requested = unpack<descriptor>(bounded_input(*input));
    std::map<std::string, ceph::buffer::list> stored;
    index::require_success(cls_cxx_map_get_vals_by_keys(context, {"G", "A"}, &stored));
    const auto generation = stored.find("G");
    index::require_success(stored.end() == generation ? -ENOENT : 0);
    const auto bytes = std::string_view {generation->second.c_str(), generation->second.length()};
    auto empty = is_retired_catalog(bytes);
    if (!empty) {
      const auto counters = stored.find("A");
      const auto totals = decode_statistics(stored.end() == counters ? std::nullopt :
        std::optional<std::string_view> {{counters->second.c_str(), counters->second.length()}});
      if (0 == totals[0]) {
        std::map<std::string, ceph::buffer::list> rows;
        auto more = false;
        index::require_success(cls_cxx_map_get_vals(context, "K", "L", 1, &rows, &more));
        empty = rows.empty();
      }
    }
    const auto planned = retire(bytes, requested, empty);
    index::require_success(planned ? 0 : planned.error());
    if (*planned) {
      auto retired = native_buffer(**planned);
      index::require_success(cls_cxx_map_set_val(context, "G", &retired));
    }

    return 0;
  });
}

int list(cls_method_context_t context, ceph::buffer::list *input, ceph::buffer::list *output)
{
  return checked([&] {
    const auto request = unpack<listing_request>(bounded_input(*input));
    ceph::buffer::list generation;
    index::require_success(cls_cxx_map_get_val(context, "G", &generation));
    verify_descriptor(generation.to_str(), request.catalog);
    listing page {request.query};
    while (!page.done()) {
      const auto lower = std::string {page.lower_bound()};
      if (page.lower_inclusive()) {
        ceph::buffer::list exact;
        const auto status = cls_cxx_map_get_val(context, lower, &exact);
        index::require_success(-ENOENT == status ? 0 : status);
        if (0 == status) { page.offer(lower, exact.to_str()); }
      }
      if (page.done()) { break; }
      if (page.lower_inclusive() && page.lower_bound() != lower) { continue; }
      std::map<std::string, ceph::buffer::list> rows;
      auto more = false;
      index::require_success(cls_cxx_map_get_vals(context, lower, "L", listing_window_size, &rows, &more));
      for (auto& [key, bytes] : rows) {
        page.offer(key, std::string_view {bytes.c_str(), bytes.length()});
        if (page.done()) { break; }
      }
      if (!more) { break; }
    }
    *output = native_buffer(pack(std::move(page).finish()));

    return 0;
  });
}

} // anonymous namespace

void register_methods(cls_handle_t handle)
{
  cls_method_handle_t method;
  ClassRegistrar<cls::rgw::ClassId> registrar {handle};
  registrar.register_cxx_method(initialize_method, initialize, &method);
  registrar.register_cxx_method(prepare_method, prepare_body, &method);
  registrar.register_cxx_method(publish_method, mutate, &method);
  registrar.register_cxx_method(erase_batch_method, erase_objects, &method);
  registrar.register_cxx_method(claim_method, collect, &method);
  registrar.register_cxx_method(list_method, list, &method);
  registrar.register_cxx_method(retire_method, retire_catalog, &method);
  registrar.register_cxx_method(metadata_method, update_metadata, &method);
}

} // namespace rgw::salad::publication
