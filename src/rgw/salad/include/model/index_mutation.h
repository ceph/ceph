// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_MODEL_INDEX_MUTATION_H
 #define RGW_SALAD_MODEL_INDEX_MUTATION_H

#include "model/data.h"

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace rgw::salad::index {

using fingerprint = std::array<std::uint8_t, 32>;

struct value final
{
  data::object_listing_fields listing;

  std::string payload;
  std::string metadata;
};

struct cell final
{
  std::uint64_t revision = 0;
  std::uint64_t generation = 0;

  std::string token;

  std::optional<value> current;
};

struct mutation_state final
{
  std::uint64_t revision = 0;
  std::uint64_t generation = 0;

  std::string token;

  bool present = false;

  std::uint64_t size = 0;
  std::uint64_t accounted_size = 0;

  std::string payload;

  std::uint32_t metadata_size = 0;

  fingerprint metadata_fingerprint {};
};

struct command final
{
  std::optional<std::uint64_t> expected_revision;

  std::string name;

  std::optional<value> replacement;
};

struct batch final
{
  std::uint64_t generation = 0;

  std::string token;

  std::vector<command> commands;
};

struct generation_record final
{
  std::uint64_t generation = 0;
};

struct receipt final
{
  index::fingerprint fingerprint {};
};

struct reply final
{
  bool replayed = false;
};

} // namespace rgw::salad::index

#endif // RGW_SALAD_MODEL_INDEX_MUTATION_H
