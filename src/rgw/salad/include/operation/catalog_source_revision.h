// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_OPERATION_CATALOG_SOURCE_REVISION_H
 #define RGW_SALAD_OPERATION_CATALOG_SOURCE_REVISION_H

#include <datum/key.h>

#include "operation/catalog_authority.h"
#include "operation/metadata_capture.h"

#include <expected>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <utility>
#include <variant>

namespace rgw::salad::operation {

namespace datum = ceph::salad::datum;

constexpr metadata_capture_name catalog_source_capture_for(
  data::metadata_source_scope scope,
  data::bucket_identity bucket,
  const catalog_authority_transition& transition)
{
  validate_catalog_authority_transition(transition);

  auto name = std::string {"catalog-source-"} +
              datum::key::decimal_segment(transition.identity.value) + '-' +
              datum::key::decimal_segment(transition.source_generation.value) + '-' +
              datum::key::decimal_segment(transition.target_generation.value);
  metadata_capture_name capture {
    .scope = std::move(scope),
    .bucket = std::move(bucket),
    .name = std::move(name)
  };

  if (!valid_metadata_capture_name(capture)) {
    throw std::invalid_argument {
      "SALad catalog source capture has an invalid identity"
    };
  }

  return capture;
}

// Advance one immutable source capture and return its durable identity only
// after the complete frontier is sealed. A cutover may treat this as the final
// source revision only while its external admission quiescence remains held:
template <metadata_capture_service CaptureT>
auto advance_catalog_source_revision(
  CaptureT& captures,
  const metadata_capture_name& capture,
  const std::stop_token cancellation = {})
  -> std::expected<std::optional<catalog_revision>, metadata_capture_failure>
{
  auto advanced = captures.advance(capture, cancellation);

  if (!advanced) {
    return std::unexpected(std::move(advanced.error()));
  }

  if (advanced->working()) {
    return std::optional<catalog_revision> {};
  }

  if (const auto reason = advanced->invalidation_reason()) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::unsupported_source,
      .reason = std::string {*reason}
    });
  }

  if (!advanced->ready()) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::malformed_state,
      .reason = "metadata source capture is no longer usable"
    });
  }

  auto validation = captures.validate(capture, cancellation);

  if (!validation) {
    return std::unexpected(std::move(validation.error()));
  }

  if (const auto *ineligible =
        std::get_if<metadata_capture_ineligible>(&*validation)) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::unsupported_source,
      .reason = ineligible->reason
    });
  }

  const auto *ready = std::get_if<metadata_capture_ready>(&*validation);

  if (nullptr == ready ||
      capture.scope != ready->epoch()->scope ||
      capture.bucket != ready->epoch()->bucket ||
      capture.name != ready->frontier->token ||
      capture.name != ready->frontier->cut) {
    return std::unexpected(metadata_capture_failure {
      .kind = metadata_capture_failure_kind::malformed_state,
      .reason = "ready metadata source capture has inconsistent evidence"
    });
  }

  catalog_revision revision {
    .bytes = capture.name
  };

  return std::optional {std::move(revision)};
}

} // namespace rgw::salad::operation

#endif // RGW_SALAD_OPERATION_CATALOG_SOURCE_REVISION_H
