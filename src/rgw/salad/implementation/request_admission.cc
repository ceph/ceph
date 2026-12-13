// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "request_admission.h"
#include "rate_limit.h"

#include "rgw_auth_s3.h"
#include "common/armor.h"
#include "common/ceph_crypto.h"
#include "rgw_process_env.h"
#include "rgw_ratelimit.h"
#include "rgw_client_io.h"
#include "rgw_op.h"
#include "salad/integration/request_user.h"

#include <array>
#include <cstring>
#include <iterator>
#include <string>
#include <utility>

namespace ceph::salad::domain::rgw {

namespace auth = native::auth;

int authenticate_request(req_state& state, native::salad::request_user& user,
                         const request_payload payload)
{
  auth::s3::AWSGeneralAbstractor abstractor {state.cct};
  const auto credentials = abstractor.get_auth_data(&state);
  if (credentials.access_key_id.empty() || credentials.client_signature.empty() ||
      !credentials.session_token.empty()) {
    return -EINVAL;
  }

  std::string access_key {credentials.access_key_id};
  if (const int ret = state.penv.native_requests.user(
        &state, state.yield, access_key, user); ret < 0) {
    return ret;
  }

  const auto key = user.info.access_keys.find(access_key);
  if (user.info.access_keys.end() == key) {
    return -EPERM;
  }

  const auto signature = credentials.signature_factory(
    state.cct, key->second.key, credentials.string_to_sign);
  if (0 != credentials.client_signature.compare(signature)) {
    return -ERR_SIGNATURE_NO_MATCH;
  }

  auto completer = credentials.completer_factory(key->second.key);
  if (request_payload::empty == payload && completer) {
    return -EINVAL;
  }
  if (completer) {
    completer->modify_request_state(&state, &state);
    state.auth.completer = std::move(completer);
  }

  state.auth.identity = auth::make_local_identity(user.info, user.account, key->second.subuser);
  state.owner = state.auth.identity->get_aclowner();
  state.system_request = user.info.system;
  state.perm_mask = state.auth.identity->get_perm_mask();
  state.iam_identity_policies = std::move(user.policies);
  state.env.emplace("aws:userid", TYPE_ROOT == user.info.type ? user.info.account_id
                                                           : user.info.user_id.id);
  state.env.emplace("aws:username", user.info.user_id.id);
  user.access_key_id = std::move(access_key);
  user.authenticated = true;

  return 0;
}

int verify_content_md5(const std::span<const unsigned char, 16> digest,
  const std::string_view supplied)
{
  std::array<char, CEPH_CRYPTO_MD5_DIGESTSIZE + 1> expected;
  const auto size = ceph_unarmor(std::begin(expected), std::end(expected),
    supplied.data(), supplied.data() + supplied.size());
  if (CEPH_CRYPTO_MD5_DIGESTSIZE != size) { return -ERR_INVALID_DIGEST; }

  return 0 == std::memcmp(digest.data(), expected.data(), digest.size()) ? 0 : -ERR_BAD_DIGEST;
}

int verify_content_md5(const ceph::buffer::list& body, const std::string_view supplied)
{
  std::array<unsigned char, CEPH_CRYPTO_MD5_DIGESTSIZE> digest;
  ceph::crypto::MD5 hash;
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  for (const auto& part : body.buffers()) {
    hash.Update(reinterpret_cast<const unsigned char *>(part.c_str()), part.length());
  }
  hash.Final(digest.data());

  return verify_content_md5(digest, supplied);
}

std::expected<ceph::buffer::list, int> read_request_body(req_state& state,
  const std::uint64_t maximum, const request_body requirement)
{
  return read_request_body(content_md5::verify, state, maximum, requirement);
}

std::expected<ceph::buffer::list, int> read_request_body(const content_md5 checksum,
  req_state& state, const std::uint64_t maximum, const request_body requirement)
try
 {
  auto [status, body] = rgw_rest_read_all_input(&state, maximum);
  if (status < 0) {
    // Header-only ACL updates may omit a body; supplied framing is still binding:
    if (-ERR_LENGTH_REQUIRED != status || request_body::optional != requirement ||
        state.length || state.info.env->exists("HTTP_TRANSFER_ENCODING")) {
      return std::unexpected {status};
    }
  }
  // The underlying reader permits a short successful read. A framed, unchunked
  // control request must be complete before it can authorize a mutation:
  if (state.length && !state.info.env->exists("HTTP_TRANSFER_ENCODING") &&
      body.length() != static_cast<std::uint64_t>(state.content_length)) {
    return std::unexpected {-EINVAL};
  }
  auto completer = std::move(state.auth.completer);
  if (completer && !completer->complete()) {
    return std::unexpected {-ERR_AMZ_CONTENT_SHA256_MISMATCH};
  }
  if (content_md5::verify == checksum) {
    if (const auto supplied = state.info.env->get("HTTP_CONTENT_MD5")) {
      if (const auto status = verify_content_md5(body, supplied); status < 0) {
        return std::unexpected(status);
      }
    }
  }
  return body;
 }
catch (const native::io::Exception& error)
 {
  return std::unexpected {-error.code().value()};
 }

const RGWAccountInfo *retained_account([[maybe_unused]] const req_state& state)
{
   if (state.salad_account_attrs && state.auth.identity) {
     const auto& account = state.auth.identity->get_account();

     return account ? &*account : nullptr;
   }

  return nullptr;
}

int admit_request_rate(req_state& state, const native::salad::request_user& user)
{
  if (state.system_request) {
    return 0;
  }

  RGWRateLimitInfo anonymous;
  state.penv.native_requests.limits(
    state.bucket_ratelimit, state.user_ratelimit, state.account_ratelimit, anonymous);
  if (const auto ret = override_rate_limit(state, user.attrs, state.user_ratelimit);
      ret < 0) {
    return ret;
  }

  if (RGW_USER_ANON_ID == user.info.user_id.id && anonymous.enabled) {
    state.user_ratelimit = anonymous;
  }

  if (user.account) {
    state.account_ratelimit = {};
    if (const auto ret = override_rate_limit(
          state, user.account_attrs, state.account_ratelimit); ret < 0) {
      return ret;
    }
  }

  const auto* bucket = state.get_bucket_info();
  if (bucket) {
    if (const auto ret = override_rate_limit(
          state, state.bucket_attrs, state.bucket_ratelimit); ret < 0) {
      return ret;
    }
  }

  if (!state.user_ratelimit.enabled && (!bucket || !state.bucket_ratelimit.enabled) &&
      (!user.account || !state.account_ratelimit.enabled)) {
    state.ratelimit_retry_after = 0;
    return 0;
  }

  if (bucket) {
    state.ratelimit_bucket_marker = "b" + bucket->bucket.marker;
  }
  state.ratelimit_user_name = "u" + user.info.user_id.to_str();
  const auto account_delay = user.account
    ? state.ratelimit_data->should_rate_limit(
        state.info.method, user.account->id, state.time, &state.account_ratelimit,
        state.info.request_params)
    : 0;
  state.ratelimit_retry_after = account_delay;

  if (!state.ratelimit_retry_after) {
    state.ratelimit_retry_after = state.ratelimit_data->should_rate_limit(
      state.info.method, state.ratelimit_user_name, state.time, &state.user_ratelimit,
      state.info.request_params);
  }

  if (!state.ratelimit_retry_after && bucket) {
    state.ratelimit_retry_after = state.ratelimit_data->should_rate_limit(
      state.info.method, state.ratelimit_bucket_marker, state.time, &state.bucket_ratelimit,
      state.info.request_params);
    if (state.ratelimit_retry_after > 0) {
      state.ratelimit_data->giveback_tokens(state.info.method, state.ratelimit_user_name,
        state.info.request_params, &state.user_ratelimit);
    }
  }

  if (user.account && !account_delay && state.ratelimit_retry_after > 0) {
    state.ratelimit_data->giveback_tokens(state.info.method, user.account->id,
      state.info.request_params, &state.account_ratelimit);
  }

  return state.ratelimit_retry_after > 0 ? -ERR_RATE_LIMITED : 0;
}

} // namespace ceph::salad::domain::rgw
