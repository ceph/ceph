// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "sal/filter/next.h"

namespace rgw::sal {

int FilterLCSerializer::try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur,
				 optional_yield y)
{
  return next->try_lock(dpp, dur, y);
}
int FilterLCSerializer::unlock(const DoutPrefixProvider* dpp, optional_yield y)
{
  return next->unlock(dpp, y);
}

int FilterLifecycle::get_entry(const DoutPrefixProvider* dpp, optional_yield y,
                               const std::string& oid, const std::string& marker,
			       LCEntry& entry)
{
  return next->get_entry(dpp, y, oid, marker, entry);
}

int FilterLifecycle::get_next_entry(const DoutPrefixProvider* dpp, optional_yield y,
                                    const std::string& oid, const std::string& marker,
				    LCEntry& entry)
{
  return next->get_next_entry(dpp, y, oid, marker, entry);
}

int FilterLifecycle::set_entry(const DoutPrefixProvider* dpp, optional_yield y,
                               const std::string& oid, const LCEntry& entry)
{
  return next->set_entry(dpp, y, oid, entry);
}

int FilterLifecycle::list_entries(const DoutPrefixProvider* dpp, optional_yield y,
                                  const std::string& oid, const std::string& marker,
				  uint32_t max_entries,
				  std::vector<LCEntry>& entries)
{
  return next->list_entries(dpp, y, oid, marker, max_entries, entries);
}

int FilterLifecycle::rm_entry(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, const LCEntry& entry)
{
  return next->rm_entry(dpp, y, oid, entry);
}

int FilterLifecycle::get_head(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, LCHead& head)
{
  return next->get_head(dpp, y, oid, head);
}

int FilterLifecycle::put_head(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, const LCHead& head)
{
  return next->put_head(dpp, y, oid, head);
}

std::unique_ptr<LCSerializer> FilterLifecycle::get_serializer(
					      const std::string& lock_name,
					      const std::string& oid,
					      const std::string& cookie)
{
  std::unique_ptr<LCSerializer> ns;
  ns = next->get_serializer(lock_name, oid, cookie);

  return std::make_unique<FilterLCSerializer>(std::move(ns));
}

int FilterRestoreSerializer::try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur,
				 optional_yield y)
{
  return next->try_lock(dpp, dur, y);
}

std::unique_ptr<RestoreSerializer> FilterRestore::get_serializer(const std::string& lock_name,
						       const std::string& oid,
						       const std::string& cookie) {
  std::unique_ptr<RestoreSerializer> ns;
  ns = next->get_serializer(lock_name, oid, cookie);
  return std::make_unique<FilterRestoreSerializer>(std::move(ns));
}

int FilterRestore::initialize(const DoutPrefixProvider* dpp, optional_yield y,
		  int n_objs, std::vector<std::string>& obj_names) {
  return next->initialize(dpp, y, n_objs, obj_names);
}

int FilterRestore::add_entries(const DoutPrefixProvider* dpp, optional_yield y,
                               int index,
			       const std::vector<rgw::restore::RestoreEntry>& restore_entries) {
  return next->add_entries(dpp, y, index, restore_entries);
}

/** List all known entries */
int FilterRestore::list(const DoutPrefixProvider *dpp, optional_yield y,
                   int index, const std::string& marker, std::string* out_marker,
		   uint32_t max_entries, std::vector<rgw::restore::RestoreEntry>& entries,
		   bool* truncated) {
  return next->list(dpp, y, index, marker, out_marker, max_entries,
                    entries, truncated);
}

int FilterRestore::trim_entries(const DoutPrefixProvider *dpp, optional_yield y,
                                int index, const std::string_view& marker) {
  return next->trim_entries(dpp, y, index, marker);
}


int FilterNotification::publish_reserve(const DoutPrefixProvider *dpp,
					RGWObjTags* obj_tags)
{
  return next->publish_reserve(dpp, obj_tags);
}

int FilterNotification::publish_commit(const DoutPrefixProvider* dpp, uint64_t size,
				       const ceph::real_time& mtime, const
				       std::string& etag, const std::string& version)
{
  return next->publish_commit(dpp, size, mtime, etag, version);
}

int FilterWriter::process(bufferlist&& data, uint64_t offset)
{
  return next->process(std::move(data), offset);
}

int FilterWriter::complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags)
{
  return next->complete(accounted_size, etag, mtime, set_mtime, attrs, cksum,
			delete_at, if_match, if_nomatch, user_data, zones_trace,
			canceled, rctx, flags);
}

int FilterLuaManager::get_script(const DoutPrefixProvider* dpp, optional_yield y,
				const std::string& key, std::string& script)
{
  return next->get_script(dpp, y, key, script);
}

std::tuple<rgw::lua::LuaCodeType, int> FilterLuaManager::get_script_or_bytecode(const DoutPrefixProvider* dpp, optional_yield y,
				             const std::string& key)
{
  return next->get_script_or_bytecode(dpp, y, key);
}

int FilterLuaManager::put_script(const DoutPrefixProvider* dpp, optional_yield y,
				const std::string& key, const std::string& script)
{
  return next->put_script(dpp, y, key, script);
}

int FilterLuaManager::del_script(const DoutPrefixProvider* dpp, optional_yield y,
				const std::string& key)
{
  return next->del_script(dpp, y, key);
}

int FilterLuaManager::add_package(const DoutPrefixProvider* dpp, optional_yield y,
                                 const std::string& package_name)
{
  return next->add_package(dpp, y, package_name);
}

int FilterLuaManager::remove_package(const DoutPrefixProvider* dpp, optional_yield y,
                                    const std::string& package_name)
{
  return next->remove_package(dpp, y, package_name);
}

int FilterLuaManager::list_packages(const DoutPrefixProvider* dpp, optional_yield y,
                                   rgw::lua::packages_t& packages)
{
  return next->list_packages(dpp, y, packages);
}

int FilterLuaManager::reload_packages(const DoutPrefixProvider* dpp, optional_yield y)
{
  return next->reload_packages(dpp, y);
}

const std::string& FilterLuaManager::luarocks_path() const {
  return next->luarocks_path();
}

void FilterLuaManager::set_luarocks_path(const std::string& path) {
  next->set_luarocks_path(path);
}
void FilterLuaManager::set_lua_background(rgw::lua::Background* background) {
  next->set_lua_background(background);
}

} // namespace rgw::sal
