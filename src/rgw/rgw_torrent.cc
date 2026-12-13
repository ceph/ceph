// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_torrent.h"
#include <ctime>
#include <limits>
#include <optional>
#include <utility>
#include <fmt/format.h>
#include "common/split.h"
#include "rgw_sal.h"

#define ANNOUNCE           "announce"
#define ANNOUNCE_LIST      "announce-list"
#define COMMENT            "comment"
#define CREATED_BY         "created by"
#define CREATION_DATE      "creation date"
#define ENCODING           "encoding"
#define LENGTH             "length"
#define NAME               "name"
#define PIECE_LENGTH       "piece length"
#define PIECES             "pieces"
#define INFO_PIECES        "info"

namespace {

// Validate the native fragment and repair its historical count prefix without copying hashes.
auto prepare_torrent_info(bufferlist& info) -> std::optional<std::pair<unsigned, bool>>
{
  auto input = info.cbegin();
  const auto literal = [&](std::string_view text) {
    for (const char expected : text) {
      if (input.end() || *input != expected) {
        return false;
      }
      ++input;
    }
    return true;
  };
  const auto number = [&](const char delimiter) -> std::optional<uint64_t> {
    uint64_t value = 0;
    unsigned digits = 0;
    const bool leading_zero = !input.end() && *input == '0';
    while (!input.end() && *input != delimiter) {
      const char c = *input;
      if (c < '0' || c > '9') {
        return std::nullopt;
      }
      const auto digit = static_cast<unsigned>(c - '0');
      if (value > (std::numeric_limits<uint64_t>::max() - digit) / 10) {
        return std::nullopt;
      }
      value = value * 10 + digit;
      ++digits;
      ++input;
    }
    if (input.end() || digits == 0 || (leading_zero && digits > 1)) {
      return std::nullopt;
    }
    ++input;
    return value;
  };

  if (!literal("13:creation datei") || !number('e')) {
    return std::nullopt;
  }
  const unsigned date_end = info.length() - input.get_remaining();
  if (!literal("4:infod6:lengthi")) {
    return std::nullopt;
  }
  const auto length = number('e');
  if (!length || !literal("4:name")) {
    return std::nullopt;
  }
  const auto name_length = number(':');
  if (!name_length || *name_length > input.get_remaining()) {
    return std::nullopt;
  }
  input += static_cast<unsigned>(*name_length);
  if (!literal("12:piece lengthi")) {
    return std::nullopt;
  }
  const auto piece = number('e');
  if (!piece || *piece == 0 || !literal("6:pieces")) {
    return std::nullopt;
  }
  const unsigned length_offset = info.length() - input.get_remaining();
  const auto hashes = number(':');
  const unsigned data_offset = info.length() - input.get_remaining();
  const auto count = *length / *piece + (*length % *piece != 0);
  constexpr auto digest_size = ceph::crypto::SHA1::digest_size;
  if (!hashes || count > std::numeric_limits<uint64_t>::max() / digest_size) {
    return std::nullopt;
  }
  const auto hash_bytes = count * digest_size;
  if ((*hashes != hash_bytes && *hashes != count) || hash_bytes > input.get_remaining()) {
    return std::nullopt;
  }
  input += static_cast<unsigned>(hash_bytes);
  if (!literal("e")) {
    return std::nullopt;
  }
  const bool complete = !input.end();
  if (complete && !literal("e")) {
    return std::nullopt;
  }
  if (!input.end()) {
    return std::nullopt;
  }
  if (*hashes != hash_bytes) {
    bufferlist suffix;
    info.splice(length_offset, info.length() - length_offset, &suffix);
    info.append(std::to_string(hash_bytes));
    info.append(':');
    suffix.splice(0, data_offset - length_offset);
    info.claim_append(suffix);
  }
  return std::pair {date_end, complete};
}

} // anonymous namespace

//control characters
void bencode_dict(bufferlist& bl) { bl.append('d'); }
void bencode_list(bufferlist& bl) { bl.append('l'); }
void bencode_end(bufferlist& bl) { bl.append('e'); }

//key len
void bencode_key(std::string_view key, bufferlist& bl)
{
  bl.append(fmt::format("{}:", key.size()));
  bl.append(key);
}

//single values
void bencode(std::uint64_t value, bufferlist& bl)
{
  bl.append(fmt::format("i{}", value));
  bencode_end(bl);
}

//single values
void bencode(std::string_view str, bufferlist& bl)
{
  bencode_key(str, bl);
}

//dictionary elements
void bencode(std::string_view key, std::uint64_t value, bufferlist& bl)
{
  bencode_key(key, bl);
  bencode(value, bl);
}

//dictionary elements
void bencode(std::string_view key, std::string_view value, bufferlist& bl)
{
  bencode_key(key, bl);
  bencode(value, bl);
}


int rgw_read_torrent_file(const DoutPrefixProvider* dpp,
                          rgw::sal::Object* object,
                          ceph::bufferlist &bl,
                          optional_yield y)
{
  bufferlist infobl;
  int r = object->get_torrent_info(dpp, y, infobl);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: read_torrent_info failed: " << r << dendl;
    return r;
  }

  return rgw_encode_torrent_file(dpp, std::move(infobl), bl);
}

int rgw_encode_torrent_file(const DoutPrefixProvider *dpp, bufferlist&& info, bufferlist& bl)
{
  const auto inspected = prepare_torrent_info(info);
  if (!inspected) {
    return -EIO;
  }

  // add other fields from config
  auto& conf = dpp->get_cct()->_conf;

  bencode_dict(bl);

  auto trackers = ceph::split(conf->rgw_torrent_tracker, ",");
  if (auto i = trackers.begin(); i != trackers.end()) {
    bencode_key(ANNOUNCE, bl);
    bencode_key(*i, bl);

    bencode_key(ANNOUNCE_LIST, bl);
    bencode_list(bl);
    for (; i != trackers.end(); ++i) {
      bencode_list(bl);
      bencode_key(*i, bl);
      bencode_end(bl);
    }
    bencode_end(bl);
  }

  std::string_view comment = conf->rgw_torrent_comment;
  if (!comment.empty()) {
    bencode(COMMENT, comment, bl);
  }
  std::string_view create_by = conf->rgw_torrent_createby;
  if (!create_by.empty()) {
    bencode(CREATED_BY, create_by, bl);
  }
  // Preserve dictionary key order: creation date precedes encoding and info.
  info.splice(0, inspected->first, &bl);

  std::string_view encoding = conf->rgw_torrent_encoding;
  if (!encoding.empty()) {
    bencode(ENCODING, encoding, bl);
  }

  // append the info stored in the object
  bl.append(std::move(info));
  if (!inspected->second) {
    bencode_end(bl);
  }
  return 0;
}


RGWPutObj_Torrent::RGWPutObj_Torrent(rgw::sal::DataProcessor* next,
                                     size_t max_len, size_t piece_len)
  : Pipe(next), max_len(max_len), piece_len(piece_len)
{
}

int RGWPutObj_Torrent::process(bufferlist&& data, uint64_t logical_offset)
{
  if (!data.length()) { // done
    if (piece_offset) { // hash the remainder
      char out[ceph::crypto::SHA1::digest_size];
      digest.Final(reinterpret_cast<unsigned char*>(out));
      piece_hashes.append(out, sizeof(out));
    }
    return Pipe::process(std::move(data), logical_offset);
  }

  len += data.length();
  if (len > max_len) {
    // enforce the maximum object size; stop calculating and buffering hashes
    piece_hashes.clear();
    piece_offset = 0;
    return Pipe::process(std::move(data), logical_offset);
  }

  auto p = data.begin();
  while (!p.end()) {
    // feed each buffer segment through sha1
    const auto want = piece_len - piece_offset;
    const char* buf = nullptr;
    size_t bytes = p.get_ptr_and_advance(want, &buf);
    digest.Update(reinterpret_cast<const unsigned char*>(buf), bytes);
    piece_offset += bytes;

    // record the hash digest at each piece boundary
    if (piece_offset == piece_len) {
      char out[ceph::crypto::SHA1::digest_size];
      digest.Final(reinterpret_cast<unsigned char*>(out));
      digest.Restart();
      piece_hashes.append(out, sizeof(out));
      piece_offset = 0;
    }
  }

  return Pipe::process(std::move(data), logical_offset);
}

bufferlist RGWPutObj_Torrent::bencode_torrent(std::string_view filename) const
{
  bufferlist bl;
  if (len > max_len) {
    return bl;
  }

  // Only encode create_date and sha1 info. Other fields will be added during
  // GetObjectTorrent by rgw_read_torrent_file()
  // issue tracked here: https://tracker.ceph.com/issues/61160
  bencode(CREATION_DATE, std::time(nullptr), bl);

  bencode_key(INFO_PIECES, bl);
  bencode_dict(bl);
  bencode(LENGTH, len, bl);
  bencode(NAME, filename, bl);
  bencode(PIECE_LENGTH, piece_len, bl);

  bencode_key(PIECES, bl);
  bl.append(std::to_string(piece_hashes.length()));
  bl.append(':');
  bl.append(piece_hashes);
  bencode_end(bl);

  return bl;
}
