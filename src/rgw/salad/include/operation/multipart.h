// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "model/data.h"
#include "operation/mutation.h"

namespace rgw::salad::operation {

struct multipart_upload_receipt final {
  data::object_identity object;
  data::object_time mtime;
  std::string upload_id;
  std::optional<int> post_commit_error;
};

struct multipart_part_receipt final {
  data::object_identity object;
  data::object_time mtime;
  std::string upload_id;
  std::string etag;
  data::byte_count size = 0;
  std::uint32_t part_number = 0;
  std::optional<int> post_commit_error;
};

struct multipart_abort_receipt final {
  data::object_identity object;
  std::string upload_id;
  std::optional<int> post_commit_error;
};

struct multipart_complete_receipt final {
  data::object_identity object;
  data::object_time upload_time;
  std::string upload_id;
  std::string etag;
  std::optional<std::string> checksum;
  data::byte_count size = 0;
  std::optional<int> post_commit_error;
};

struct multipart_checksum final {
  std::string element;
  std::string value;
};

struct multipart_part final {
  data::object_time mtime;
  std::string etag;
  std::optional<multipart_checksum> checksum;
  data::byte_count size = 0;
  std::uint32_t number = 0;
};

// Negotiation belongs to the upload; part checksums carry digest values.
struct multipart_checksum_spec final {
  std::string algorithm;
  std::string type;
};

struct multipart_part_page final {
  std::vector<multipart_part> parts;
  std::string storage_class;
  std::optional<multipart_checksum_spec> checksum;
  std::uint32_t next_marker = 0;
  bool truncated = false;
};

using multipart_upload_error = mutation_error;
using multipart_upload_result = mutation_result<multipart_upload_receipt>;
using multipart_part_error = mutation_error;
using multipart_part_result = mutation_result<multipart_part_receipt>;
using multipart_abort_error = mutation_error;
using multipart_abort_result = mutation_result<multipart_abort_receipt>;
using multipart_complete_error = mutation_error;
using multipart_complete_result = mutation_result<multipart_complete_receipt>;

} // namespace rgw::salad::operation
