// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_METADATA_H
 #define RGW_SALAD_OPERATION_METADATA_H

#include <datum/ownership.h>

#include "model/data.h"

#include <concepts>
#include <cstdint>
#include <functional>
#include <optional>
#include <ranges>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;
namespace op = rgw::salad::operation;

enum struct object_metadata_status : std::uint8_t {
  found,
  current_missing,
  version_missing,
  delete_marker,
  invalid,
  corrupt,
  unsupported_schema
};

struct object_metadata_request final {
  std::variant<data::object_name, data::object_identity> object;
};

// A metadata view is valid only while its owning record remains alive.
struct object_metadata_view final {
  const data::object_version_record& version;
  const data::object_storage_state& storage;
  std::span<const data::object_attr> attrs;
  std::optional<std::uint32_t> multipart_parts_count;
};

constexpr object_metadata_view metadata_view_for(
  const data::object_metadata_record& metadata) noexcept
{
  return {
    .version = metadata.version,
    .storage = metadata.storage,
    .attrs = metadata.attrs,
    .multipart_parts_count = metadata.multipart_parts_count
  };
}

object_metadata_view metadata_view_for(data::object_metadata_record&&) = delete;
object_metadata_view metadata_view_for(
  const data::object_metadata_record&&) = delete;

constexpr data::object_metadata_record metadata_record_for(
  const object_metadata_view metadata)
{
  return {
    .version = metadata.version,
    .storage = metadata.storage,
    .attrs = std::ranges::to<std::vector<data::object_attr>>(metadata.attrs),
    .multipart_parts_count = metadata.multipart_parts_count
  };
}

template <typename MetadataT>
struct metadata_result final {
  object_metadata_status status = object_metadata_status::current_missing;
  std::optional<MetadataT> metadata;

  constexpr bool found() const noexcept
  {
    return object_metadata_status::found == status && metadata.has_value();
  }
};

using object_metadata_result = metadata_result<data::object_metadata_record>;

template <typename SourceT>
concept current_metadata_source =
  requires(SourceT& source, const data::object_name& current) {
    { source.read_current(current) } -> std::same_as<object_metadata_result>;
  };

template <typename SourceT>
concept exact_metadata_source =
  requires(SourceT& source, const data::object_identity& exact) {
    { source.read_exact(exact) } -> std::same_as<object_metadata_result>;
  };

template <typename SourceT>
concept object_metadata_read_source =
  current_metadata_source<SourceT> && exact_metadata_source<SourceT>;

constexpr data::object_identity
current_object_version(const data::object_current_pointer& current)
{
  return {
    .bucket = current.object.bucket,
    .name = current.object.name,
    .ns = current.object.ns,
    .instance = current.current_instance
  };
}

constexpr object_metadata_status metadata_status_for(
  const data::object_version_record& version,
  const data::object_storage_state& storage) noexcept
{
  if (version.object != storage.object) {
    return object_metadata_status::invalid;
  }

  if (data::object_kind::delete_marker == version.kind) {
    return object_metadata_status::delete_marker;
  }

  return version.exists ? object_metadata_status::found : object_metadata_status::invalid;
}

constexpr object_metadata_result metadata_result_for(
  data::object_metadata_record metadata)
{
  const auto status = metadata_status_for(metadata.version, metadata.storage);
  if (object_metadata_status::found != status) {
    return {.status = status};
  }

  return {
    .status = object_metadata_status::found,
    .metadata = std::move(metadata)
  };
}

constexpr object_metadata_result metadata_result_for(
  data::object_metadata_record metadata,
  const data::object_identity& expected)
{
  if (expected != metadata.version.object) {
    return {
      .status = object_metadata_status::invalid
    };
  }

  return metadata_result_for(std::move(metadata));
}

constexpr object_metadata_result metadata_result_for(
  data::object_metadata_record metadata,
  const data::object_current_pointer& current)
{
  if (current.kind != metadata.version.kind ||
      current.epoch != metadata.version.epoch) {
    return {
      .status = object_metadata_status::invalid
    };
  }

  return metadata_result_for(std::move(metadata),
                             current_object_version(current));
}

// The source may disappear immediately after projection, including on the
// native fast path. Returning a reference or nested borrowed payload is unsafe.
template <typename ProjectT, typename InputT = object_metadata_view>
concept owning_metadata_projection =
  std::invocable<ProjectT&, InputT> &&
  datum::owning_value<std::invoke_result_t<ProjectT&, InputT>>;

template <owning_metadata_projection ProjectT>
constexpr auto project_metadata_result(object_metadata_result result,
                                       ProjectT&& project)
{
  using projected_type = std::remove_cvref_t<
    std::invoke_result_t<ProjectT&, object_metadata_view>>;

  if (!result.found()) {
    return metadata_result<projected_type> {
      .status = result.status
    };
  }

  return metadata_result<projected_type> {
    .status = object_metadata_status::found,
    .metadata = std::invoke(project, metadata_view_for(*result.metadata))
  };
}

template <current_metadata_source SourceT>
object_metadata_result read_object_metadata(
  SourceT& source,
  const data::object_name& object)
{
  return source.read_current(object);
}

template <exact_metadata_source SourceT>
object_metadata_result read_object_metadata(
  SourceT& source,
  const data::object_identity& object)
{
  return source.read_exact(object);
}

template <current_metadata_source SourceT, owning_metadata_projection ProjectT>
auto read_object_metadata(SourceT& source, const data::object_name& object, ProjectT&& project)
{
  if constexpr (requires {
      source.read_current(object, std::forward<ProjectT>(project));
    }) {
    return source.read_current(object, std::forward<ProjectT>(project));
  }

  return project_metadata_result(source.read_current(object),
                                 std::forward<ProjectT>(project));
}

template <exact_metadata_source SourceT, owning_metadata_projection ProjectT>
auto read_object_metadata(SourceT& source, const data::object_identity& object, ProjectT&& project)
{
  if constexpr (requires {
      source.read_exact(object, std::forward<ProjectT>(project));
    }) {
    return source.read_exact(object, std::forward<ProjectT>(project));
  }

  return project_metadata_result(source.read_exact(object),
                                 std::forward<ProjectT>(project));
}

template <object_metadata_read_source SourceT>
object_metadata_result read_object_metadata(
  SourceT& source,
  const object_metadata_request& request)
{
  return std::visit([&source](const auto& object) {
    return op::read_object_metadata(source, object);
  }, request.object);
}

template <object_metadata_read_source SourceT, owning_metadata_projection ProjectT>
auto read_object_metadata(SourceT& source,
                          const object_metadata_request& request,
                          ProjectT&& project)
{
  return std::visit(
    [&source, &project](const auto& object) {
      return op::read_object_metadata(source, object, std::forward<ProjectT>(project));
    },
    request.object);
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_METADATA_H
