// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: the clients and pools the ops go through.
 *
 * Ops are built with librados' op classes, so that the client functions of
 * the object classes (cls_*_client) can fill them in as RGW and RBD do, but
 * the op vector itself is open: CephFS and the kernel send things that
 * librados has no function for.
 */

#pragma once

#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "include/rados/librados.hpp"
#include "librados/ObjectOperationImpl.h"

#include "Types.h"

class OSDMap;

namespace client_ops {

/// Access to the op vector, with the functions that librados lacks
template <typename Base>
struct VectorOp : Base {
  VectorOp() = default;
  VectorOp(VectorOp&&) = default;
  VectorOp& operator=(VectorOp&&) = default;

  ::ObjectOperation& raw() { return this->impl->o; }
  size_t size() { return raw().ops.size(); }

  /// Let the last extent op carry the truncation the client knows of
  VectorOp& truncated(uint32_t seq, uint64_t size) {
    auto& e = raw().ops.back().op.extent;
    e.truncate_seq = seq;
    e.truncate_size = size;
    return *this;
  }
  /// CEPH_OSD_OP_FLAG_* of the last op
  VectorOp& op_flags(uint32_t flags) {
    auto& op = raw().ops.back().op;
    op.flags = op.flags | flags;
    return *this;
  }
  /// A class method, by name
  VectorOp& call(const char *cls, const char *method, bufferlist in = {}) {
    raw().call(cls, method, in, nullptr, nullptr, nullptr);
    return *this;
  }
  template <typename Req>
  VectorOp& call(const char *cls, const char *method, const Req& req) {
    using ceph::encode;
    bufferlist in;
    encode(req, in);
    return call(cls, method, std::move(in));
  }
};
using WOp = VectorOp<librados::ObjectWriteOperation>;
using ROp = VectorOp<librados::ObjectReadOperation>;

/// One RADOS client: a connection and an identity of its own
class Client {
public:
  Client(int index, std::string name) : index(index), name(std::move(name)) {}

  /// options: name and value pairs, on top of ceph.conf
  int connect(const std::vector<std::pair<std::string, std::string>>& options);
  librados::IoCtx ioctx(const Pool& pool, const std::string& nspace,
                        const std::string& locator);
  /// How many ops it has sent again so far
  uint64_t resends();

  const int index;
  const std::string name;               ///< what is special about it
  librados::Rados rados;
  entity_inst_t inst;                   ///< who the OSD thinks it is
  int read_flags = 0;                   ///< librados::OPERATION_* for its reads
  bool sends_writes_twice = false;      ///< the second time after the first reply

  bool blocklisted = false;
  /// Once set, nothing it sent can take effect after this (Record::start)
  uint64_t fenced_at = 0;
};

/// What the OSD map says about a pool
int describe_pool(librados::Rados& rados, const std::string& name, Pool *pool,
                  struct OsdLimits *limits);

/// The options and the allocation unit that the OSDs really use, wherever they
/// were set. What cannot be found out stays as it is, and is printed.
void ask_osd_limits(librados::Rados& rados, struct OsdLimits *limits);

/// When which pools were full
class FullPools {
  using Time = ceph::real_time;
  struct Span { Time from, to; };
  uint32_t next;                        ///< epoch
  uint32_t missed = 0;
  bool gap = false;                     ///< the one before next was missed
  Time last;                            ///< when the last one was made
  std::map<int64_t, std::vector<Span>> full;    ///< by pool; -1: all of them
  std::vector<Span> gaps;
  void look(const OSDMap& map);
  static bool any(const std::vector<Span>& spans, Time from, Time to);
public:
  explicit FullPools(uint32_t first_epoch) : next(first_epoch) {}
  /// Look at the OSD maps since the last time. The monitors keep only some.
  int update(librados::Rados& rados);
  /// Whether the pool can have been full for an op that ran between these
  bool was_full(int64_t pool, Time from, Time to) const;
  /// Whether nobody has looked at all of the maps of that time
  bool unknown(Time from, Time to) const { return any(gaps, from, to); }
  uint32_t missing() const { return missed; }
};

} // namespace client_ops
