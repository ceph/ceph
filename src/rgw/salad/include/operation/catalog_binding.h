// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "catalog_authority_types.h"

#include <compare>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

namespace rgw::salad::operation {

inline constexpr std::size_t maximum_catalog_store_id_bytes = 64;

constexpr bool valid_catalog_store_id_character(const char character) noexcept
{
  return ('a' <= character && character <= 'z') ||
         ('0' <= character && character <= '9') ||
         '-' == character || '_' == character || '.' == character;
}

constexpr bool valid_catalog_store_id(const std::string_view store) noexcept
{
  if (std::empty(store) || maximum_catalog_store_id_bytes < std::size(store)) {
    return false;
  }

  for (const auto character : store) {
    if (!valid_catalog_store_id_character(character)) {
      return false;
    }
  }

  return true;
}

// Durable store identities remain data so authority records can name a
// backend that this binary does not know how to execute:
struct catalog_store_id final {
  std::string value;

  constexpr bool operator==(const catalog_store_id&) const = default;

  constexpr bool operator==(const std::string_view other) const noexcept
  {
    return value == other;
  }
};

// An executable store gives its durable identity a compile-time type:
struct rados_catalog_store final {
  static constexpr std::string_view id = "rados";
};

struct foundationdb_catalog_store final {
  static constexpr std::string_view id = "foundationdb";
};

template <typename StoreT>
concept catalog_store =
  requires {
    { StoreT::id } -> std::convertible_to<std::string_view>;
  } && valid_catalog_store_id(std::string_view {StoreT::id});

template <catalog_store StoreT>
constexpr std::string_view catalog_store_name() noexcept
{
  return StoreT::id;
}

template <catalog_store StoreT>
constexpr catalog_store_id catalog_store_id_for()
{
  return {std::string {catalog_store_name<StoreT>()}};
}

template <catalog_store StoreT>
constexpr bool names_catalog_store(const catalog_store_id& store) noexcept
{
  return store == catalog_store_name<StoreT>();
}

struct catalog_authority_generation final {
  std::uint64_t value = 0;

  constexpr auto operator<=>(const catalog_authority_generation&) const =
    default;
};

template <catalog_store StoreT>
struct catalog_authority_binding final {
  using store_type = StoreT;

  catalog_authority_generation generation;

  constexpr bool operator==(const catalog_authority_binding&) const = default;
};

struct catalog_operation_binding final {
  catalog_store_id store;
  catalog_authority_generation generation;

  constexpr bool operator==(const catalog_operation_binding&) const = default;
};

// A cached binding remains only a routing hint. Its version and revision let
// the authoritative backend atomically reject stale work:
struct catalog_binding_hint final {
  catalog_operation_binding binding;
  std::optional<std::uint64_t> authority_version;
  std::optional<catalog_revision> projection_revision;

  constexpr bool operator==(const catalog_binding_hint&) const = default;
};

template <catalog_store StoreT>
constexpr bool names_catalog_store(
  const catalog_operation_binding& binding) noexcept
{
  return names_catalog_store<StoreT>(binding.store);
}

template <catalog_store StoreT>
constexpr catalog_authority_binding<StoreT> bind_catalog_store(
  const catalog_operation_binding& binding)
{
  if (!names_catalog_store<StoreT>(binding)) {
    throw std::invalid_argument {
      "SALad catalog binding names another store"
    };
  }

  return {.generation = binding.generation};
}

// A composition boundary names the backends in this binary once. Dispatch
// turns durable identity into a typed binding; backend work remains static:
template <catalog_store... StoreT>
struct catalog_store_set;

template <catalog_store StoreT, catalog_store... RemainingT>
struct catalog_store_set<StoreT, RemainingT...> final {
 private:
  template <typename ResultT, catalog_store CandidateT,
            catalog_store... RestT>
  static ResultT dispatch_to(
    const catalog_operation_binding& binding,
    auto&& operation)
  {
    if (names_catalog_store<CandidateT>(binding)) {
      return std::forward<decltype(operation)>(operation)(
        bind_catalog_store<CandidateT>(binding));
    }

    if constexpr (0 < sizeof...(RestT)) {
      return dispatch_to<ResultT, RestT...>(
        binding, std::forward<decltype(operation)>(operation));
    }

    throw std::system_error {
      std::make_error_code(std::errc::not_supported),
      "SALad catalog binding names an unavailable store"
    };
  }

 public:
  static consteval bool has_unique_ids()
  {
    return ((!std::same_as<StoreT, RemainingT> && ...) &&
            ((catalog_store_name<StoreT>() !=
              catalog_store_name<RemainingT>()) && ...) &&
            catalog_store_set<RemainingT...>::has_unique_ids());
  }

  static constexpr bool contains(const catalog_store_id& store) noexcept
  {
    return names_catalog_store<StoreT>(store) ||
           catalog_store_set<RemainingT...>::contains(store);
  }

  template <typename OperationT>
  static auto dispatch(
    const catalog_operation_binding& binding,
    OperationT&& operation)
    -> std::invoke_result_t<OperationT,
                            catalog_authority_binding<StoreT>>
  {
    using result_type = std::invoke_result_t<
      OperationT, catalog_authority_binding<StoreT>>;

    static_assert(has_unique_ids());
    static_assert((std::same_as<result_type, std::invoke_result_t<
                     OperationT,
                     catalog_authority_binding<RemainingT>>> && ...));

    return dispatch_to<result_type, StoreT, RemainingT...>(
      binding, std::forward<OperationT>(operation));
  }
};

template <>
struct catalog_store_set<> final {
  static consteval bool has_unique_ids()
  {
    return true;
  }

  static constexpr bool contains(const catalog_store_id&) noexcept
  {
    return false;
  }
};

} // namespace rgw::salad::operation
