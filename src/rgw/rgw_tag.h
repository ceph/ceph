// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <map>
#include <string>

#include "include/encoding.h"

namespace ceph { class Formatter; }

class RGWObjTags
{
public:
  using tag_map_t = std::multimap <std::string, std::string>;

protected:
  tag_map_t tag_map;

  uint32_t max_obj_tags{10};
  static constexpr uint32_t max_tag_key_size{128};
  static constexpr uint32_t max_tag_val_size{256};

 public:
  RGWObjTags() = default;
  RGWObjTags(uint32_t max_obj_tags):max_obj_tags(max_obj_tags) {}

  void encode(bufferlist& bl) const {
    ENCODE_START(1,1,bl);
    encode(tag_map, bl);
    ENCODE_FINISH(bl);
  }

  void decode(bufferlist::const_iterator &bl) {
    // Some older objects may have stored tags as a plain URL-encoded
    // string (e.g. "key=value") rather than binary ENCODE_START format.
    // Try binary decode first, fall back to set_from_string() on failure.
    auto start_pos = bl;
    try {
      DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
      decode(tag_map, bl);
      DECODE_FINISH(bl);
    } catch (buffer::error& e) {
      // Failed binary decode. Try plain-text URL-encoded tag string.
      tag_map.clear();
      bl = start_pos;
      std::string raw;
      try {
        auto remaining = bl.get_remaining();
        if (remaining > 0) {
          bl.copy(remaining, raw);
          // strip trailing null bytes
          while (!raw.empty() && raw.back() == '\0') {
            raw.pop_back();
          }
        }
      } catch (buffer::error&) {
        throw e;
      }
      // These strings were stored verbatim from x-amz-tagging, which may
      // repeat a key: keep such objects readable.
      if (raw.empty() || set_from_string(raw, true) < 0) {
        throw e;
      }
    }
  }

  void dump(Formatter *f) const;
  static std::list<RGWObjTags> generate_test_instances();
  void add_tag(const std::string& key, const std::string& val="");
  void emplace_tag(std::string&& key, std::string&& val);
  int check_and_add_tag(const std::string& key, const std::string& val="",
                        bool allow_duplicate_key=false);
  size_t count() const {return tag_map.size();}
  int set_from_string(const std::string& input,
                      bool allow_duplicate_keys=false);
  void clear() { tag_map.clear(); }
  bool empty() const noexcept { return tag_map.empty(); }
  const tag_map_t& get_tags() const {return tag_map;}
  tag_map_t& get_tags() {return tag_map;}
};
WRITE_CLASS_ENCODER(RGWObjTags)
