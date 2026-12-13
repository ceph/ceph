// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_IMPLEMENTATION_XML_OUTPUT_H
 #define RGW_SALAD_IMPLEMENTATION_XML_OUTPUT_H

#include "domain.h"

#include "common/escape.h"
#include "rgw_common.h"

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <string>
#include <string_view>

namespace ceph::salad::domain::rgw {

// The synchronous sink may throw; failed output is never retried on destruction.
class xml_output final
{
  using write_function = void (*)(const void *, std::string_view);

  std::string buffer;

  std::string encoded;

  const void *context;

  write_function emit;

  std::size_t flush_target;

public:
  xml_output(const void *context, const write_function emit,
             const std::size_t flush_target = 64 * 1024)
    : context(context),
      emit(emit),
      flush_target(flush_target)
  {
    ceph_assert(6 <= flush_target);
    buffer.reserve(flush_target);
  }

public:
  void append(std::string_view value)
  {
    while (!value.empty()) {
      if (flush_target == std::size(buffer)) {
        flush();
      }

      const auto count = std::min(std::size(value), flush_target - std::size(buffer));
      buffer.append(value.substr(0, count));
      value.remove_prefix(count);
    }
  }

  void append(const char value)
  {
    if (flush_target == std::size(buffer)) {
      flush();
    }

    buffer.push_back(value);
  }

  void escaped(std::string_view value)
  {
    // Ceph's XML escapes expand each input byte to at most six bytes:
    while (!value.empty()) {
      const auto count = std::min(std::size(value), (flush_target - std::size(buffer)) / 6);
      if (0 == count) {
        flush();
        continue;
      }

      append_xml_escaped(buffer, value.substr(0, count));
      value.remove_prefix(count);
    }
  }

  void escaped_url(const std::string& value, const bool encode_slash)
  {
    encoded.clear();
    url_encode(value, encoded, encode_slash);
    escaped(encoded);
  }

  void element(const std::string_view name, const std::string_view value)
  {
    append('<');
    append(name);
    append('>');
    escaped(value);
    append("</");
    append(name);
    append('>');
  }

  void flush()
  {
    if (std::empty(buffer)) {
      return;
    }

    emit(context, buffer);
    buffer.clear();
  }

};

} // namespace ceph::salad::domain::rgw

#endif // RGW_SALAD_IMPLEMENTATION_XML_OUTPUT_H
