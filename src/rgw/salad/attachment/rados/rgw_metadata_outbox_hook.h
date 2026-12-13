// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "cls/rgw/cls_rgw_types.h"
#include "rgw_common.h"

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>

namespace rgw::salad::attachment {

rgw_cls_salad_source_identity metadata_source_identity_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  rgw_cls_salad_source_work_kind kind);

rgw_cls_salad_outbox_entry metadata_no_op_outbox_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  rgw_cls_salad_source_work_kind kind);

rgw_cls_salad_outbox_entry metadata_upsert_outbox_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  const rgw_bucket_dir_entry_meta& listing,
  const std::map<std::string, buffer::list>& attrs,
  std::int64_t pool,
  std::uint64_t storage_epoch,
  std::uint64_t head_data_bytes,
  bool resolve_exact_epoch,
  bool defer_until_link);

rgw_cls_salad_outbox_entry metadata_remove_outbox_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  bool clear_current);

rgw_cls_salad_outbox_entry metadata_link_outbox_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  std::optional<std::reference_wrapper<
    const rgw_bucket_dir_entry_meta>> listing,
  bool delete_marker);

} // namespace rgw::salad::attachment
