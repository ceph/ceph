// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: what the OSD does with an op vector.
 *
 * Exec follows PrimaryLogPG::do_osd_ops() and what surrounds it
 * (do_op, prepare_transaction, make_writeable, finish_ctx), for one object.
 * Class methods run from the real class libraries, see ClsHost.cc.
 */

#pragma once

#include <functional>
#include <random>
#include <vector>

#include "common/snap_types.h"
#include "msg/msg_types.h"
#include "osd/osd_types.h"

#include "Types.h"

namespace client_ops {

/// Everything besides the op vector and the object that decides the result
struct OpEnv {
  const Pool *pool = nullptr;
  std::string oid;
  SnapContext snapc;                    ///< writes
  snapid_t snap = CEPH_NOSNAP;          ///< reads
  utime_t mtime;                        ///< writes
  bool returnvec = false;
  bool ordersnap = false;
  entity_inst_t client;
  /// What cls_current_version() returns. Only the OSD knows (failed writes to
  /// other objects of the PG use up versions): what depends on it is soft.
  uint64_t cls_version = 0;
  ceph::real_time now;                  ///< the OSD's clock
  uint64_t seed = 0;                    ///< of what the OSD takes at random
  /// How far now and cls_version may be from the real ones
  Slack slack;
  /// State of a COPY_FROM source; null when there is no such object
  std::function<const Obj*(const std::string& oid, snapid_t snap)> source;
  /// It was written between two of the reads that a large COPY_FROM takes
  bool source_changed = false;
};

/// Output of one op, and how to compare it
struct Out {
  enum Kind {
    exact,      ///< the bytes
    sparse,     ///< extent map and data: only the content is defined
    stat,       ///< size and mtime
    snaps,      ///< obj_list_snap_response_t
    watchers,   ///< depends on when watches connect: not compared
  } kind = exact;
  bufferlist bl;
  std::optional<bufferlist> other;      ///< see Value
  std::vector<JoinedTime> joined;       ///< of a read: see Data::joined_times()
};

struct OpResult {
  int rc = 0;
  bool may_write = false;
  bool may_read = false;
  std::vector<int> rvals;
  std::vector<Out> outs;
  bool modified = false;       ///< made a new state
  bool user_modify = false;    ///< and a new user_version
  bool used_clock = false;     ///< a class method asked what time it is
  bool used_version = false;   ///< or for the version of the PG
  bool random_name = false;    ///< a new omap key has random numbers in its name
  /// Set when the model cannot tell the answer to this vector: a shape must
  /// not send it.
  std::string undefined;
};

/// One run of an op vector on one state
class Exec {
public:
  Exec(const World& in, const std::vector<OSDOp>& ops, const OpEnv& env);

  /// Returns the result; out becomes the new state if there is one. version
  /// is the user_version the OSD gave the op, if it modified the object.
  OpResult run(uint64_t version, World *out);

  // --- for class methods (ClsHost.cc) ---
  int do_ops(std::vector<OSDOp>& ops);
  const OpEnv& get_env() const { return env; }
  uint64_t current_version() {
    made_up = result.used_version = true;
    return env.cls_version;
  }
  /// A bit later each time it is asked, as it is on an OSD: what is stored
  /// tells which of the calls it is from
  ceph::real_time clock();
  /// same: in both runs of the model
  void random_bytes(char *buf, size_t len, bool same = false);
  int current_subop_num() const { return processed; }
  int get_snapset_seq(uint64_t *seq) const;
  const object_info_t& get_object_info();
  void undefined(const std::string& why) {
    if (result.undefined.empty()) {
      result.undefined = why;
    }
  }

  /// Turn the bits of random numbers the other way round. The version in env is
  /// another one than this, if there is one.
  void other_run(std::optional<uint64_t> guess) {
    random_mask = other_random;
    guessed_version = guess;
  }
  std::optional<uint64_t> get_guessed_version() const { return guessed_version; }
  /// The result depends on something that only the OSD knows
  bool has_made_up() const { return made_up; }
  bool has_random() const { return used_random; }

  /// What the vector stored, in order
  struct Touched {
    std::string omap_key;      ///< empty: not an omap key
    ValueRef value;
    bool by_class = false;     ///< it is data that a class method wrote
  };
  std::vector<Touched> touched;

private:
  const World& in;
  const std::vector<OSDOp>& orig_ops;
  OpEnv env;
  OpResult result;

  const Obj *pre = nullptr;    ///< what is on disk: reads see this
  Obj now;                     ///< new_obs: existence, size and flags follow the vector
  SnapSet snapset;
  std::set<snapid_t> trimming; ///< see World; with the clone that this op may make
  std::shared_ptr<Obj> rollback_clone;
  interval_set<uint64_t> modified_ranges;
  bool transaction = false;    ///< op_t is not empty
  bool fresh = false;          ///< the vector made the object; deleting it again is no change
  bool deleted_first = false;  ///< and had deleted an older one before
  bool modify = false;         ///< ctx->modify
  bool copied = false;         ///< by COPY_FROM: takes the version of the source
  bool made_up = false;
  bool used_random = false;
  unsigned char random_mask = 0;
  std::optional<uint64_t> guessed_version;
  std::mt19937_64 random;
  unsigned clock_reads = 0;
  int depth = 0;               ///< of do_ops(): above 1 in a class method
  int processed = 0;
  std::unique_ptr<object_info_t> oi;

  int find_object();
  void one_op(OSDOp& osd_op, int& result);
  void op_read(OSDOp& osd_op, int& result);
  void op_sparse_read(OSDOp& osd_op, int& result);
  void op_cmpext(OSDOp& osd_op, int& result);
  void op_checksum(OSDOp& osd_op, int& result);
  void op_call(OSDOp& osd_op, int& result);
  void op_list_snaps(OSDOp& osd_op, int& result);
  void op_write(OSDOp& osd_op, int& result);
  void op_truncate(OSDOp& osd_op, int& result);
  void op_tmapup(OSDOp& osd_op, int& result);
  void op_rollback(OSDOp& osd_op, int& result);
  void op_copy_from(OSDOp& osd_op, int& result);
  void op_omap_read(OSDOp& osd_op, int& result);
  void op_omap_write(OSDOp& osd_op, int& result);
  int delete_head();
  void create_if_missing();
  void make_writeable();
  int get_xattr(const std::string& name, bufferlist *bl);

  ValueRef store(bufferlist bl) {
    auto v = make_value(std::move(bl));
    touched.push_back({{}, v});
    return v;
  }
  bufferlist read_data(uint64_t off, uint64_t len) const {
    return pre->data.read(off, len, random_mask && depth == 1);
  }
  void set_out(OSDOp& osd_op, bufferlist& bl, Out::Kind kind = Out::exact);
  std::map<const OSDOp*, Out::Kind> out_kinds;
  std::map<const OSDOp*, std::vector<JoinedTime>> joined;
};

/// Whether the OSD treats a vector as a write (OpInfo::set_from_op)
bool may_write(const std::vector<OSDOp>& ops);

/// Run a vector on a state, and again with another clock and version and other
/// random numbers: that shows what in the result depends on them. This is what
/// the checker calls.
OpResult run_model(const World& in, const std::vector<OSDOp>& ops,
                   const OpEnv& env, uint64_t version, World *out);

/// Compare the output of one op with what the OSD sent. An empty string if
/// they agree; then learned has what the model had made up in it.
std::string compare_out(const Out& model, const bufferlist& real,
                        const World& state, const OpEnv& env, Learned& learned);

/// Where two buffers differ first, for messages
std::string show_difference(const bufferlist& model, const bufferlist& real,
                            size_t at);

} // namespace client_ops
