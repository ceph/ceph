// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/short_version.h"

#include <algorithm>
#include <optional>

namespace {

bool is_digit(char c)
{
  return c >= '0' && c <= '9';
}

bool is_letter(char c)
{
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

bool is_identifier_char(char c)
{
  return is_digit(c) || is_letter(c) || c == '-';
}

bool is_number(std::string_view s)
{
  return !s.empty() && std::all_of(s.begin(), s.end(), is_digit);
}

// Remove the leading digits from s and return them.
std::string_view take_digits(std::string_view& s)
{
  size_t n = 0;
  while (n < s.size() && is_digit(s[n])) {
    ++n;
  }
  auto digits = s.substr(0, n);
  s.remove_prefix(n);
  return digits;
}

// Compare two strings of decimal digits as numbers of any size.
std::strong_ordering compare_numbers(std::string_view a, std::string_view b)
{
  auto strip_zeros = [](std::string_view s) {
    auto pos = s.find_first_not_of('0');
    return pos == std::string_view::npos ? std::string_view{} : s.substr(pos);
  };
  a = strip_zeros(a);
  b = strip_zeros(b);
  if (auto c = a.size() <=> b.size(); c != 0) {
    return c;
  }
  return a <=> b;
}

// The order of the values is the order of the versions with the same core.
enum class suffix_kind {
  unknown,      // X.Y.Z followed by a suffix of no known form
  pre_release,  // X.Y.Z-<letter>...
  release,      // X.Y.Z
  old_scheme,   // X.Y.Z-<digit>...
};

struct parsed_version {
  std::string_view major;
  std::string_view minor;
  std::string_view patch;
  suffix_kind kind = suffix_kind::release;
  std::string_view pre;     // pre-release identifiers, without the '-'
  std::string_view old;     // old-scheme suffix, without the '-'
  bool has_build = false;
  std::string_view build;   // build metadata, without the '+'
};

// Split v into its parts. Return nullopt if v does not start with a
// numeric X.Y.Z core. If the core is not followed by the end, '+',
// '-<letter>' or '-<digit>', the kind is suffix_kind::unknown.
// Do not check the characters of the pre-release and build parts.
std::optional<parsed_version> parse(std::string_view v)
{
  parsed_version p;
  p.major = take_digits(v);
  if (p.major.empty() || !v.starts_with('.')) {
    return std::nullopt;
  }
  v.remove_prefix(1);
  p.minor = take_digits(v);
  if (p.minor.empty() || !v.starts_with('.')) {
    return std::nullopt;
  }
  v.remove_prefix(1);
  p.patch = take_digits(v);
  if (p.patch.empty()) {
    return std::nullopt;
  }
  if (v.empty()) {
    return p;
  }
  if (v.starts_with('+')) {
    p.has_build = true;
    p.build = v.substr(1);
    return p;
  }
  if (!v.starts_with('-') || v.size() < 2) {
    p.kind = suffix_kind::unknown;
    return p;
  }
  v.remove_prefix(1);
  if (is_digit(v[0])) {
    p.kind = suffix_kind::old_scheme;
    p.old = v;
    return p;
  }
  if (!is_letter(v[0])) {
    p.kind = suffix_kind::unknown;
    return p;
  }
  p.kind = suffix_kind::pre_release;
  auto plus = v.find('+');
  p.pre = v.substr(0, plus);
  if (plus != std::string_view::npos) {
    p.has_build = true;
    p.build = v.substr(plus + 1);
  }
  return p;
}

// Return true if s is a non-empty list of non-empty identifiers of
// [0-9A-Za-z-], separated by '.'.
bool identifiers_are_valid(std::string_view s)
{
  for (;;) {
    auto id = s.substr(0, s.find('.'));
    if (id.empty() ||
        !std::all_of(id.begin(), id.end(), is_identifier_char)) {
      return false;
    }
    if (id.size() == s.size()) {
      return true;
    }
    s.remove_prefix(id.size() + 1);
  }
}

// Return true if s is "N-g<hex>" or "N.el<digits><letters>".
bool old_suffix_is_valid(std::string_view s)
{
  if (take_digits(s).empty()) {
    return false;
  }
  if (s.starts_with("-g")) {
    s.remove_prefix(2);
    return !s.empty() && std::all_of(s.begin(), s.end(), [](char c) {
      return is_digit(c) || (c >= 'a' && c <= 'f');
    });
  }
  if (s.starts_with(".el")) {
    s.remove_prefix(3);
    if (take_digits(s).empty()) {
      return false;
    }
    return !s.empty() && std::all_of(s.begin(), s.end(), [](char c) {
      return c >= 'a' && c <= 'z';
    });
  }
  return false;
}

// Compare two identifiers by the rules of Semantic Versioning 2.0:
// numbers compare as numbers and are lower than other identifiers, and
// other identifiers compare as ASCII text.
std::strong_ordering compare_identifier(std::string_view a, std::string_view b)
{
  bool a_is_number = is_number(a);
  bool b_is_number = is_number(b);
  if (a_is_number && b_is_number) {
    return compare_numbers(a, b);
  }
  if (a_is_number != b_is_number) {
    return a_is_number ? std::strong_ordering::less
                       : std::strong_ordering::greater;
  }
  return a <=> b;
}

// Compare two lists of identifiers separated by '.', from left to right.
// If all identifiers of the shorter list are equal, the shorter list is
// lower.
std::strong_ordering compare_identifiers(std::string_view a,
                                         std::string_view b)
{
  for (;;) {
    auto id_a = a.substr(0, a.find('.'));
    auto id_b = b.substr(0, b.find('.'));
    if (auto c = compare_identifier(id_a, id_b); c != 0) {
      return c;
    }
    bool more_a = id_a.size() < a.size();
    bool more_b = id_b.size() < b.size();
    if (!more_a || !more_b) {
      return more_a <=> more_b;
    }
    a.remove_prefix(id_a.size() + 1);
    b.remove_prefix(id_b.size() + 1);
  }
}

// Compare two old-scheme suffixes ("N-g<hex>", "N.el...") by N, then as
// text.
std::strong_ordering compare_old_suffixes(std::string_view a,
                                          std::string_view b)
{
  auto rest_a = a;
  auto rest_b = b;
  if (auto c = compare_numbers(take_digits(rest_a), take_digits(rest_b));
      c != 0) {
    return c;
  }
  return a <=> b;
}

} // anonymous namespace

namespace ceph {

bool short_version_is_valid(std::string_view v)
{
  auto p = parse(v);
  if (!p) {
    return false;
  }
  if (p->has_build && !identifiers_are_valid(p->build)) {
    return false;
  }
  switch (p->kind) {
  case suffix_kind::unknown:
    return false;
  case suffix_kind::pre_release:
    return identifiers_are_valid(p->pre);
  case suffix_kind::release:
    return true;
  case suffix_kind::old_scheme:
    return old_suffix_is_valid(p->old);
  }
  return false;
}

std::strong_ordering compare_short_versions(std::string_view a,
                                            std::string_view b)
{
  auto pa = parse(a);
  auto pb = parse(b);
  if (!pa || !pb) {
    if (pa.has_value() != pb.has_value()) {
      return pa.has_value() <=> pb.has_value();
    }
    return a <=> b;
  }
  if (auto c = compare_numbers(pa->major, pb->major); c != 0) {
    return c;
  }
  if (auto c = compare_numbers(pa->minor, pb->minor); c != 0) {
    return c;
  }
  if (auto c = compare_numbers(pa->patch, pb->patch); c != 0) {
    return c;
  }
  if (auto c = pa->kind <=> pb->kind; c != 0) {
    return c;
  }
  if (pa->kind == suffix_kind::pre_release) {
    if (auto c = compare_identifiers(pa->pre, pb->pre); c != 0) {
      return c;
    }
  } else if (pa->kind == suffix_kind::old_scheme) {
    if (auto c = compare_old_suffixes(pa->old, pb->old); c != 0) {
      return c;
    }
  }
  if (auto c = pa->has_build <=> pb->has_build; c != 0) {
    return c;
  }
  if (pa->has_build) {
    if (auto c = compare_identifiers(pa->build, pb->build); c != 0) {
      return c;
    }
  }
  return a <=> b;
}

} // namespace ceph
