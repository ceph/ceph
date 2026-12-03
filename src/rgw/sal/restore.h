// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#ifndef CEPH_RGW_SAL_RESTORE_H
 #define CEPH_RGW_SAL_RESTORE_H

#include "sal/common.h"

namespace rgw::sal {

enum class RGWRestoreStatus : uint8_t {
  None  = 0,
  RestoreAlreadyInProgress = 1,
  CloudRestored = 2,
  RestoreFailed = 3
};

std::string_view rgw_restore_status_dump(rgw::sal::RGWRestoreStatus status);

enum class RGWRestoreType : uint8_t {
  None = 0,
  Temporary = 1,
  Permanent = 2
};

std::string_view rgw_restore_type_dump(rgw::sal::RGWRestoreType type);

/** @brief Abstraction of a serializer for Restore
 */
class RestoreSerializer : public Serializer {
public:
  RestoreSerializer() {}
  virtual ~RestoreSerializer() = default;
};

/**
 * @brief Abstraction for restore processing
 *
 * The Restore class is designed to manage the restoration of objects
 * from cloud tier storage back into the Ceph cluster. This is particularly used
 * for objects stored in cold storage solutions like AWS Glacier or Tape-based systems,
 * where retrieval operations are asynchronous and can take a significant amount of time.
 */
class Restore {

public:
  Restore() = default;
  virtual ~Restore() = default;
  virtual int initialize(const DoutPrefixProvider* dpp, optional_yield y,
		  int n_objs, std::vector<std::string>& obj_names) = 0;
  /** Add list of restore entries */
  virtual int add_entries(const DoutPrefixProvider* dpp, optional_yield y,
	       int index, const std::vector<rgw::restore::RestoreEntry>& restore_entries) = 0;
  /** List all known entries given a marker */
  virtual int list(const DoutPrefixProvider *dpp, optional_yield y,
                   int index,
	           const std::string& marker, std::string* out_marker,
		   uint32_t max_entries, std::vector<rgw::restore::RestoreEntry>& entries,
		   bool* truncated) = 0;

  /** Trim restore entries upto the marker */
  virtual int trim_entries(const DoutPrefixProvider *dpp, optional_yield y,
                          int index, const std::string_view& marker) = 0;

  /** Get a serializer for restore processing */
  virtual std::unique_ptr<RestoreSerializer> get_serializer(
                                                const std::string& lock_name,
						const std::string& oid,
						const std::string& cookie) = 0;
};

} // namespace rgw::sal

#endif
