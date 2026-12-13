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

#pragma once

#include <functional>
#include <map>
#include <string>
#include "include/buffer_fwd.h"

namespace rgw {
class DataProcessor;
class DataProcessorFactory;

using AccessListFilter =
  std::function<bool(const std::string&, std::string&)>;

inline auto AccessListFilterPrefix(std::string prefix) {
  return [prefix = std::move(prefix)](const std::string& name,
				      std::string& key) {
    return (prefix.compare(key.substr(0, prefix.size())) == 0);
  };
}

namespace sal {

/** A list of key-value attributes */
using Attrs = std::map<std::string, ceph::buffer::list>;

  class Driver;
  class User;
  struct UserList;
  class Bucket;
  // Vector buckets use a separate entrypoint namespace and the same object API.
  using VectorBucket = Bucket;
  struct BucketList;
  class Object;
  class MultipartUpload;
  class Lifecycle;
  class Restore;
  class Notification;
  class Writer;
  class PlacementTier;
  class ZoneGroup;
  class Zone;
  class LuaManager;
  class RGWRole;
  struct RoleList;
  struct GroupList;
  struct TopicList;
  using DataProcessor = rgw::DataProcessor;
  using DataProcessorFactory = rgw::DataProcessorFactory;
  class ObjectProcessor;
  class ReadStatsCB;

  class ConfigStore;
  class RealmWriter;
  class ZoneGroupWriter;
  class ZoneWriter;

} } // namespace rgw::sal
