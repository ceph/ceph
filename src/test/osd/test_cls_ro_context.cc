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
 */

#include <concepts>
#include <type_traits>

#include <gtest/gtest.h>

#include "objclass/objclass.h"

namespace {

template <typename From, typename To>
concept can_static_cast = requires(From x) {
  static_cast<To>(x);
};

// Context handle convertibility checks.
static_assert(std::is_convertible_v<cls_method_context_t, cls_method_ro_context_t>);
static_assert(!std::is_convertible_v<cls_method_ro_context_t, cls_method_context_t>);
static_assert(!std::is_convertible_v<cls_handle_t, cls_method_ro_context_t>);
static_assert(!std::is_convertible_v<cls_handle_t, cls_method_context_t>);
static_assert(!std::is_convertible_v<cls_method_handle_t, cls_method_ro_context_t>);
static_assert(!std::is_convertible_v<cls_method_handle_t, cls_method_context_t>);
static_assert(!can_static_cast<cls_method_ro_context_t, cls_method_context_t>);

// Read-only objclass APIs: callable with both RO and RW contexts.
template <typename Ctx>
concept can_call_ro_apis = requires(Ctx hctx,
                                    uint64_t *size,
                                    time_t *mtime,
                                    ceph::real_time *rmtime,
                                    ceph::bufferlist *bl,
                                    std::map<std::string, ceph::bufferlist> *kv,
                                    std::set<std::string> *keys,
                                    const std::set<std::string> &ckeys,
                                    bool *more,
                                    entity_inst_t *origin,
                                    obj_list_watch_response_t *watchers,
                                    std::string *s,
                                    uint64_t *snap_seq,
                                    char **outdata,
                                    int *outdatalen) {
  { cls_read(hctx, 0, 10, outdata, outdatalen) } -> std::same_as<int>;
  { cls_getxattr(hctx, "k", outdata, outdatalen) } -> std::same_as<int>;
  { cls_get_request_origin(hctx, origin) } -> std::same_as<int>;
  { cls_cxx_stat(hctx, size, mtime) } -> std::same_as<int>;
  { cls_cxx_stat2(hctx, size, rmtime) } -> std::same_as<int>;
  { cls_cxx_read(hctx, 0, 10, bl) } -> std::same_as<int>;
  { cls_cxx_read2(hctx, 0, 10, bl, 0) } -> std::same_as<int>;
  { cls_cxx_getxattr(hctx, "k", bl) } -> std::same_as<int>;
  { cls_cxx_getxattrs(hctx, kv) } -> std::same_as<int>;
  { cls_cxx_map_get_all_vals(hctx, kv, more) } -> std::same_as<int>;
  { cls_cxx_map_get_keys(hctx, std::string{}, 10, keys, more) } -> std::same_as<int>;
  { cls_cxx_map_get_vals(hctx, std::string{}, std::string{}, 10, kv, more) } -> std::same_as<int>;
  { cls_cxx_map_get_val(hctx, std::string{}, bl) } -> std::same_as<int>;
  { cls_cxx_map_get_vals_by_keys(hctx, ckeys, kv) } -> std::same_as<int>;
  { cls_cxx_map_read_header(hctx, bl) } -> std::same_as<int>;
  { cls_cxx_list_watchers(hctx, watchers) } -> std::same_as<int>;
  { cls_current_version(hctx) } -> std::same_as<uint64_t>;
  { cls_current_subop_num(hctx) } -> std::same_as<int>;
  { cls_get_features(hctx) } -> std::same_as<uint64_t>;
  { cls_get_client_features(hctx) } -> std::same_as<uint64_t>;
  { cls_get_required_osd_release(hctx) } -> std::same_as<ceph_release_t>;
  { cls_get_min_compatible_client(hctx) } -> std::same_as<ceph_release_t>;
  { cls_get_config(hctx) } -> std::same_as<const ConfigProxy&>;
  { cls_get_object_info(hctx) } -> std::same_as<const object_info_t&>;
  { cls_cxx_subop_version(hctx, s) } -> std::same_as<void>;
  { cls_get_snapset_seq(hctx, snap_seq) } -> std::same_as<int>;
  { cls_get_manifest_ref_count(hctx, std::string{}) } -> std::same_as<int>;
  { cls_get_osd_min_alloc_size(hctx) } -> std::same_as<uint64_t>;
  { cls_get_pool_stripe_width(hctx) } -> std::same_as<uint64_t>;
};

static_assert(can_call_ro_apis<cls_method_ro_context_t>);
static_assert(can_call_ro_apis<cls_method_context_t>);

// Mutating objclass APIs: callable ONLY with RW context, rejected for RO context.
template <typename Ctx>
concept can_create = requires(Ctx hctx) { cls_cxx_create(hctx, true); };
template <typename Ctx>
concept can_remove = requires(Ctx hctx) { cls_cxx_remove(hctx); };
template <typename Ctx>
concept can_write = requires(Ctx hctx, ceph::bufferlist *bl) { cls_cxx_write(hctx, 0, 10, bl); };
template <typename Ctx>
concept can_write2 = requires(Ctx hctx, ceph::bufferlist *bl) { cls_cxx_write2(hctx, 0, 10, bl, 0); };
template <typename Ctx>
concept can_write_full = requires(Ctx hctx, ceph::bufferlist *bl) { cls_cxx_write_full(hctx, bl); };
template <typename Ctx>
concept can_replace = requires(Ctx hctx, ceph::bufferlist *bl) { cls_cxx_replace(hctx, 0, 10, bl); };
template <typename Ctx>
concept can_truncate = requires(Ctx hctx) { cls_cxx_truncate(hctx, 0); };
template <typename Ctx>
concept can_write_zero = requires(Ctx hctx) { cls_cxx_write_zero(hctx, 0, 10); };
template <typename Ctx>
concept can_setxattr = requires(Ctx hctx, ceph::bufferlist *bl) { cls_cxx_setxattr(hctx, "k", bl); };
template <typename Ctx>
concept can_c_setxattr = requires(Ctx hctx) { cls_setxattr(hctx, "k", "v", 1); };
template <typename Ctx>
concept can_snap_revert = requires(Ctx hctx, snapid_t snap) { cls_cxx_snap_revert(hctx, snap); };
template <typename Ctx>
concept can_map_set_val = requires(Ctx hctx, ceph::bufferlist *bl) {
  cls_cxx_map_set_val(hctx, std::string{}, bl);
};
template <typename Ctx>
concept can_map_set_vals = requires(Ctx hctx, const std::map<std::string, ceph::bufferlist> *kv) {
  cls_cxx_map_set_vals(hctx, kv);
};
template <typename Ctx>
concept can_map_clear = requires(Ctx hctx) { cls_cxx_map_clear(hctx); };
template <typename Ctx>
concept can_map_write_header = requires(Ctx hctx, ceph::bufferlist *bl) {
  cls_cxx_map_write_header(hctx, bl);
};
template <typename Ctx>
concept can_map_remove_key = requires(Ctx hctx) {
  cls_cxx_map_remove_key(hctx, std::string{});
};
template <typename Ctx>
concept can_map_remove_range = requires(Ctx hctx) {
  cls_cxx_map_remove_range(hctx, std::string{}, std::string{});
};
template <typename Ctx>
concept can_chunk_write_and_set = requires(Ctx hctx, ceph::bufferlist *bl) {
  cls_cxx_chunk_write_and_set(hctx, 0, 0, bl, 0, bl, 0);
};
template <typename Ctx>
concept can_cls_call = requires(Ctx hctx, char *in, char **out, int *outlen) {
  cls_call(hctx, "c", "m", in, 0, out, outlen);
};

static_assert(can_create<cls_method_context_t> && !can_create<cls_method_ro_context_t>);
static_assert(can_remove<cls_method_context_t> && !can_remove<cls_method_ro_context_t>);
static_assert(can_write<cls_method_context_t> && !can_write<cls_method_ro_context_t>);
static_assert(can_write2<cls_method_context_t> && !can_write2<cls_method_ro_context_t>);
static_assert(can_write_full<cls_method_context_t> && !can_write_full<cls_method_ro_context_t>);
static_assert(can_replace<cls_method_context_t> && !can_replace<cls_method_ro_context_t>);
static_assert(can_truncate<cls_method_context_t> && !can_truncate<cls_method_ro_context_t>);
static_assert(can_write_zero<cls_method_context_t> && !can_write_zero<cls_method_ro_context_t>);
static_assert(can_setxattr<cls_method_context_t> && !can_setxattr<cls_method_ro_context_t>);
static_assert(can_c_setxattr<cls_method_context_t> && !can_c_setxattr<cls_method_ro_context_t>);
static_assert(can_snap_revert<cls_method_context_t> && !can_snap_revert<cls_method_ro_context_t>);
static_assert(can_map_set_val<cls_method_context_t> && !can_map_set_val<cls_method_ro_context_t>);
static_assert(can_map_set_vals<cls_method_context_t> && !can_map_set_vals<cls_method_ro_context_t>);
static_assert(can_map_clear<cls_method_context_t> && !can_map_clear<cls_method_ro_context_t>);
static_assert(can_map_write_header<cls_method_context_t> && !can_map_write_header<cls_method_ro_context_t>);
static_assert(can_map_remove_key<cls_method_context_t> && !can_map_remove_key<cls_method_ro_context_t>);
static_assert(can_map_remove_range<cls_method_context_t> && !can_map_remove_range<cls_method_ro_context_t>);
static_assert(can_chunk_write_and_set<cls_method_context_t> && !can_chunk_write_and_set<cls_method_ro_context_t>);
static_assert(can_cls_call<cls_method_context_t> && !can_cls_call<cls_method_ro_context_t>);

// ClassRegistrar::register_cxx_method enforces RO/RW signature matching.
struct TestClassId {
  [[maybe_unused]] static constexpr auto name = "test_ro_ctx";
};

template <typename Tag, typename Fn>
concept can_register = requires(ClassRegistrar<TestClassId> reg,
                                const ClsMethod<Tag, TestClassId> &method_def,
                                Fn fn,
                                cls_method_handle_t *h) {
  reg.register_cxx_method(method_def, fn, h);
};

static_assert(can_register<RdTag, cls_method_ro_cxx_call_t>);
static_assert(can_register<RdPromoteTag, cls_method_ro_cxx_call_t>);
static_assert(can_register<PromoteTag, cls_method_ro_cxx_call_t>);
static_assert(can_register<WrTag, cls_method_cxx_call_t>);
static_assert(can_register<RdWrTag, cls_method_cxx_call_t>);
static_assert(can_register<WrPromoteTag, cls_method_cxx_call_t>);
static_assert(can_register<RdWrPromoteTag, cls_method_cxx_call_t>);

static_assert(!can_register<RdTag, cls_method_cxx_call_t>);
static_assert(!can_register<RdPromoteTag, cls_method_cxx_call_t>);
static_assert(!can_register<PromoteTag, cls_method_cxx_call_t>);
static_assert(!can_register<WrTag, cls_method_ro_cxx_call_t>);
static_assert(!can_register<RdWrTag, cls_method_ro_cxx_call_t>);
static_assert(!can_register<WrPromoteTag, cls_method_ro_cxx_call_t>);
static_assert(!can_register<RdWrPromoteTag, cls_method_ro_cxx_call_t>);

} // namespace

TEST(ClsRoContext, CompileTimeEnforcement)
{
  SUCCEED();
}
