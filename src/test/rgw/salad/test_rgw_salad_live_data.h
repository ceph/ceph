// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "model/data.h"

#include <fmt/format.h>

#include <algorithm>
#include <ranges>
#include <string>
#include <vector>

namespace rgw::salad::test::live_demo {

namespace data = rgw::salad::data;

inline std::vector<std::string> tiny_listing_objects()
{
  return {
    "labels%alpha%one.txt",
    "labels%beta%two.txt",
    "notes/todo.txt",
    "photos/2026/a.jpg",
    "photos/2026/b.jpg",
    "photos/2026/b/preview.jpg",
    "photos/2027/a.jpg",
    "photos/readme.txt"
  };
}

inline std::string generated_listing_object_name(const data::object_count i)
{
  const auto year = 2024 + i % 5;
  const auto month = 1 + i % 12;

  switch (i % 7) {
  case 0:
    return fmt::format("photos/{}/raw/{:02}/image-{:06}.jpg", year, month, i);
  case 1:
    return fmt::format("photos/{}/edited/{:02}/image-{:06}.jpg", year, month, i);
  case 2:
    return fmt::format("photos/{}/image-{:06}.jpg", year, i);
  case 3:
    return fmt::format("logs/{}/{:02}/rgw-{:06}.log", year, month, i);
  case 4:
    return fmt::format("docs/project-{:02}/note-{:06}.txt", i % 11, i);
  case 5:
    return fmt::format("metrics/{}/{:02}/sample-{:06}.json", year, month, i);
  default:
    return fmt::format("labels%group-{:02}%item-{:06}.txt", i % 13, i);
  }
}

inline std::vector<std::string>
generated_listing_objects(const data::object_count count)
{
  if (count <= 0) {
    return {};
  }

  auto out = std::views::indices(count) |
             std::views::transform(generated_listing_object_name) |
             std::ranges::to<std::vector>();

  std::ranges::sort(out);
  return out;
}

} // namespace rgw::salad::test::live_demo
