// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEROP_SWIFT_LISTING_H
 #define RGW_SALAD_INTEROP_SWIFT_LISTING_H

#include "model/data.h"

#include <cstdint>
#include <functional>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string_view>

namespace rgw::salad::interop {

inline constexpr std::string_view swift_path_delimiter = "/";

enum struct swift_listing_entry_kind : std::uint8_t {
  object,
  subdir
};

constexpr std::string swift_listing_prefix_for_path(const std::string_view path)
{
  auto prefix = std::string { path };

  // RGW Swift path listing treats a non-empty path as a directory prefix.
  if (!prefix.empty() && '/' != prefix.back()) {
    prefix.push_back('/');
  }

  return prefix;
}

constexpr bool swift_path_conflicts(const data::object_list_request& request) noexcept
{
  return !request.prefix.empty() ||
         !request.delimiter.empty();
}

constexpr bool swift_should_emit_object(const data::bucket_index_entry& entry,
                                        const std::string_view path) noexcept
{
  return entry.object.name != path;
}

constexpr bool swift_should_emit_subdir(const data::common_prefix& prefix) noexcept
{
  return swift_path_delimiter != prefix.prefix;
}

constexpr data::object_list_request
request_with_swift_path(data::object_list_request request,
                        const std::string_view path)
{
  if (swift_path_conflicts(request)) {
    throw std::invalid_argument {
      "swift path cannot be combined with prefix or delimiter"
    };
  }

  request.prefix = swift_listing_prefix_for_path(path);
  request.delimiter = swift_path_delimiter;

  return request;
}

template <typename ObjectFnT, typename SubdirFnT>
constexpr void for_each_swift_listing_entry(const data::object_list_page& page,
                                            const std::string_view path,
                                            ObjectFnT&& object_fn,
                                            SubdirFnT&& subdir_fn)
{
  auto object = std::begin(page.objects);
  auto subdir = std::begin(page.common_prefixes);
  const auto object_end = std::end(page.objects);
  const auto subdir_end = std::end(page.common_prefixes);

  const auto emit_object = [&object, &object_fn, path] {
    if (swift_should_emit_object(*object, path)) {
      std::invoke(object_fn, *object);
    }

    ++object;
  };
  const auto emit_subdir = [&subdir, &subdir_fn] {
    if (swift_should_emit_subdir(*subdir)) {
      std::invoke(subdir_fn, *subdir);
    }

    ++subdir;
  };

  while (object != object_end || subdir != subdir_end) {
    if (object == object_end) {
      emit_subdir();
      continue;
    }

    if (subdir == subdir_end) {
      emit_object();
      continue;
    }

    const std::string_view object_name = object->object.name;

    if (object_name == subdir->prefix) {
      emit_object();
      ++subdir;
      continue;
    }

    if (object_name < subdir->prefix) {
      emit_object();
      continue;
    }

    emit_subdir();
  }
}

} // namespace rgw::salad::interop

#endif // RGW_SALAD_INTEROP_SWIFT_LISTING_H
