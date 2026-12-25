// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string_view>

namespace ceph::common {

// Commands, and the JSON-valued command arguments and inputs the monitor
// parses, are flat: a command is an object of scalars and arrays of
// scalars, two levels. The margin above that keeps the parser's own answer
// for shallow malformed input.
inline constexpr unsigned MAX_COMMAND_JSON_DEPTH = 8;

// Whether JSON text nests arrays and objects deeper than max_depth.
// json_spirit's reader recurses once per level on the stack of the thread
// that parses, so callers check the text they receive with this scan,
// which does not recurse, before handing it to the reader. Brackets inside
// strings do not nest, and a backslash in a string escapes the next
// character, as in json_spirit's string grammar. The text may be fed in
// pieces, as a command arrives.
class JsonNestingScan {
public:
  explicit JsonNestingScan(unsigned max_depth) : max_depth(max_depth) {}

  // Scans the next piece; true once the text so far nests too deeply.
  bool exceeds(std::string_view piece) {
    for (const char c : piece) {
      if (exceeded) {
        break;
      }
      if (in_string) {
        if (escaped) {
          escaped = false;
        } else if (c == '\\') {
          escaped = true;
        } else if (c == '"') {
          in_string = false;
        }
      } else if (c == '"') {
        in_string = true;
      } else if (c == '[' || c == '{') {
        exceeded = ++depth > max_depth;
      } else if ((c == ']' || c == '}') && depth > 0) {
        --depth;
      }
    }
    return exceeded;
  }

private:
  const unsigned max_depth;
  unsigned depth = 0;
  bool in_string = false;
  bool escaped = false;
  bool exceeded = false;
};

inline bool json_nesting_exceeds(std::string_view json, unsigned max_depth)
{
  return JsonNestingScan(max_depth).exceeds(json);
}

} // namespace ceph::common
