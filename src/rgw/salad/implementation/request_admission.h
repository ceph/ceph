// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "domain.h"
#include "include/buffer.h"

#include <cstdint>
#include <expected>
#include <span>
#include <string_view>

struct req_state;
struct RGWAccountInfo;

namespace rgw::salad {
struct request_user;
}

namespace ceph::salad::domain::rgw {

enum struct request_payload { empty, buffered };

enum struct request_body { required, optional };

// PUT reuses its own digest for both supplied Content-MD5 validation and ETag:
enum struct content_md5 { verify, consumer };

// The observed user must outlive request state: the local identity borrows it:
int authenticate_request(req_state& state, native::salad::request_user& user,
                         request_payload payload = request_payload::empty);

// Bound input and finish Ceph's payload verification before parsing or effects:
std::expected<ceph::buffer::list, int> read_request_body(req_state& state, std::uint64_t maximum,
  request_body requirement = request_body::required);

std::expected<ceph::buffer::list, int> read_request_body(content_md5 checksum,
  req_state& state, std::uint64_t maximum, request_body requirement = request_body::required);
int verify_content_md5(std::span<const unsigned char, 16> digest, std::string_view supplied);
int verify_content_md5(const ceph::buffer::list& body, std::string_view supplied);

// Only a completed native handoff supplies a verified account observation:
const RGWAccountInfo *retained_account(const req_state& state);

// Decode observed account, user and bucket policies before consuming tokens;
// refund admitted higher levels when a lower level rejects the request:
int admit_request_rate(req_state& state, const native::salad::request_user& user);

} // namespace ceph::salad::domain::rgw
