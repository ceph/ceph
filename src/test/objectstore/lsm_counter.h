// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <sstream>
#include <string>

#include "common/ceph_json.h"
#include "include/ceph_assert.h"
#include "kv/KeyValueDB.h"
#include "os/ObjectStore.h"

// A counter from the "counters" section of LSM statistics dumped to f.
inline uint64_t lsm_counter_from(JSONFormatter& f, const std::string& name)
{
  std::stringstream ss;
  f.flush(ss);
  JSONParser p;
  ceph_assert(p.parse(ss.str().c_str(), ss.str().size()));
  JSONObj* counters = p.find_obj("counters");
  ceph_assert(counters && counters->find_obj(name));
  return std::stoull(counters->find_obj(name)->get_data());
}

inline uint64_t lsm_counter(KeyValueDB* db, const std::string& name)
{
  JSONFormatter f;
  db->get_lsm_statistics(&f);
  return lsm_counter_from(f, name);
}

inline uint64_t lsm_counter(ObjectStore* store, const std::string& name)
{
  JSONFormatter f;
  store->get_db_lsm_statistics(&f);
  return lsm_counter_from(f, name);
}
