// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: the state an OSD keeps for an object, held in memory.
 *
 * States are cheap to copy (content is shared), because the checker keeps
 * one per write while several clients race on an object.
 */

#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "include/buffer.h"
#include "include/utime.h"
#include "osd/osd_types.h"

namespace client_ops {

using ceph::bufferlist;

/// A time of which a class wrote a part in this value, and the rest in the next
/// or the last one, because it did not fit at the end of a ring
struct CutTime {
  int64_t at;                   ///< where it begins, or would
  bool seconds;                 ///< and nanoseconds, or in one number
  uint64_t guess;               ///< all of it, in ns
};

/// The same in something that was read with both parts in it
struct JoinedTime {
  bool seconds;
  uint64_t guess;
  std::array<uint64_t, 8> at;   ///< where each of its bytes is
};

/// Bytes stored in an object. A class method can put things into them that only
/// the OSD knows: its clock, random numbers, the last version of the PG. The
/// model makes those up. Such a value is soft until the real bytes were seen.
struct Value {
  bufferlist bl;
  /// What it would be if the clock, the numbers and the version had been
  /// others: where the two differ is what the model had to make up
  std::optional<bufferlist> other;
  std::optional<CutTime> cut_time;

  bool soft() const { return other.has_value(); }
  /// What the other run reads here, if it does not read the other piece, too.
  /// Nobody can tell that there is a part of a time in it, so that looks like
  /// random bytes.
  bufferlist with_half_a_time() const;
};
using ValueRef = std::shared_ptr<Value>;

inline ValueRef make_value(bufferlist bl, std::optional<bufferlist> other = {})
{
  return std::make_shared<Value>(std::move(bl), std::move(other));
}

inline ValueRef of_other_run(const Value& v)
{
  auto other = make_value(*v.other);
  other->cut_time = v.cut_time;
  return other;
}

/// The other run of the model has a clock that is this much later, random bytes
/// with these bits changed, and another version: one that comes before or after
/// others that were made up, too, where the real one does, also when they are
/// compared as strings.
constexpr std::chrono::nanoseconds other_clock{1237};
constexpr unsigned char other_random = 0x55;
constexpr uint64_t other_version(uint64_t v) { return v ? v * 100 : 10; }
/// What cls_cxx_subop_version() prints for it, before a dot. Compared with any
/// other version, "1/." comes before or after it where "1." does. A number would
/// not when a reply has told the other one, which then is the real one in both
/// runs: nothing with only digits is between "1." and "10.".
inline std::string other_version_text(uint64_t v) { return std::to_string(v) + '/'; }

/// How far a time or a version that the model made up may be from the real one
struct Slack {
  std::chrono::nanoseconds earlier{0}, later{0};
  uint64_t below = 0, above = 0;

  void widen(const Slack& o) {
    earlier = std::max(earlier, o.earlier);
    later = std::max(later, o.later);
    below = std::max(below, o.below);
    above = std::max(above, o.above);
  }
};

/// What the times, versions and random strings that the model made up really
/// are. Each of them is one thing, wherever it was stored.
struct Learned {
  enum Unit : char { ns, us, version };
  std::map<std::pair<Unit, uint64_t>, uint64_t> numbers;
  std::map<std::string, std::string> strings;

  bool empty() const { return numbers.empty() && strings.empty(); }
  std::optional<uint64_t> find(Unit unit, uint64_t guess) const {
    auto p = numbers.find({unit, guess});
    return p == numbers.end() ? std::nullopt : std::optional(p->second);
  }
  void merge(Learned& o) {
    numbers.merge(o.numbers);
    strings.merge(o.strings);
  }
};

/// How far the clock of the OSD is ahead of those of the clients. Each time that
/// it tells says a bit more, as it is known when the op was sent and answered.
struct ClockOffset {
  using ns = std::chrono::nanoseconds;
  bool known = false;
  ns least{0}, most{0};

  ns guess() const { return known ? std::clamp(ns{0}, least, most) : ns{0}; }
  bool agrees(const ClockOffset& o) const {
    return known && o.known && least <= o.most && o.least <= most;
  }
  void learn(const ClockOffset& o) {
    if (agrees(o)) {
      least = std::max(least, o.least);
      most = std::min(most, o.most);
    } else {
      *this = o;                // from another OSD: the PG has moved
    }
  }
};

/// Whether real is what the model has. If there is an other: up to what the
/// model had to make up, which must be as in learned, or is added to it. If
/// not, *where is the offset in real of the first byte that is wrong; its end if
/// no byte is, but it does not fit what the model made up.
bool same(const bufferlist& guess, const std::optional<bufferlist>& other,
          const bufferlist& real, const Slack& slack, Learned& learned,
          size_t *where = nullptr, const std::vector<JoinedTime>& joined = {});
bool same(const std::string& guess, const std::string *other,
          const std::string& real, const Slack& slack, Learned& learned,
          size_t *where = nullptr);

/// A class wrote these one after the other: note if a time is in both
void mark_cut_time(Value& first, Value& second);

/// The value with what was learned in the place of what was made up. A printed
/// version of another length stays as it is.
ValueRef learn(const ValueRef& value, const Learned& learned);
/// The same for a name; false if there is still something made up in it
bool learn(std::string& guess, std::string& other, const Learned& learned);

/// Length of the part that is not the same at the start or the end
size_t difference(const std::string& a, const std::string& b);

/// Copied when written while shared
template <typename T>
class Cow {
  std::shared_ptr<T> p = std::make_shared<T>();
public:
  const T& operator*() const { return *p; }
  const T* operator->() const { return p.get(); }
  T& write() {
    if (p.use_count() > 1) {
      p = std::make_shared<T>(*p);
    }
    return *p;
  }
  void reset() { p = std::make_shared<T>(); }
};

/// The data of an object: extents that share the buffers of the writes that
/// made them. Bytes in no extent are zero.
class Data {
  struct Extent {
    ValueRef value;
    uint64_t off;   ///< of the first byte, within value
    uint64_t len;
  };
  Cow<std::map<uint64_t, Extent>> extents;

  void punch(uint64_t off, uint64_t len);
public:
  void write(uint64_t off, ValueRef value);
  void zero(uint64_t off, uint64_t len) { if (len) punch(off, len); }
  void truncate(uint64_t size) { punch(size, UINT64_MAX - size); }
  void clear() { extents.reset(); }

  /// other_run: of the bytes themselves, not for a class that puts pieces together
  bufferlist read(uint64_t off, uint64_t len, bool other_run = false) const;
  /// The times that were cut, but have both of their parts in there
  std::vector<JoinedTime> joined_times(uint64_t off, uint64_t len) const;
  bool any_soft() const;
  /// Give each soft value another of the same length
  void replace_soft(const std::function<ValueRef(const ValueRef&)>& f);
  /// Take the soft bytes from all of the data, as it was read
  void adopt(const bufferlist& real);
  size_t num_extents() const { return extents->size(); }
};

using ValueMap = std::map<std::string, ValueRef, std::less<>>;

/// object_info_t and the content of one object (a head or a clone)
struct Obj {
  bool exists = false;
  bool whiteout = false;
  uint64_t size = 0;
  Data data;
  Cow<ValueMap> xattrs;
  bool omap_flag = false;
  ValueRef omap_header;                ///< may be null
  Cow<ValueMap> omap;
  /// Omap keys that contain a time or a version, and what the other run of the
  /// model called them
  std::map<std::string, std::string, std::less<>> soft_keys;
  uint32_t truncate_seq = 0;
  uint64_t truncate_size = 0;
  uint64_t user_version = 0;
  bool version_guess = false;          ///< nobody was told it; no less than this
  utime_t mtime;
  /// Of two writes with the same version one changed the object, and then the
  /// other did not have to. When it cannot be told which: the mtime of the other.
  std::set<utime_t> other_mtimes;

  bool visible() const { return exists && !whiteout; }
  bool any_soft() const;
  void replace_soft(const std::function<ValueRef(const ValueRef&)>& value,
                    const std::function<bool(std::string&, std::string&)>& key);
};

/// A head object with its snapshots
struct World {
  Obj head;
  SnapSet ss;
  std::map<snapid_t, std::shared_ptr<Obj>> clones;
  /// The highest user_version so far. Unlike the one in head it survives a
  /// delete, and a COPY_FROM, which brings along the version of its source.
  uint64_t version = 0;
  /// Snapshots deleted since: the OSDs remove their clones when they get to it
  std::set<snapid_t> removed_snaps;
  /// Clones with no other snapshots, which the OSDs may not have removed yet, or
  /// may never have made: they learn some time later that a snapshot was deleted.
  /// While there is one a delete leaves a whiteout with the seq of the snapset.
  std::set<snapid_t> trimming;
  /// No earlier than this did the last write run: a PG's clock goes forward
  ceph::real_time clock;
  ClockOffset ahead;
  /// The ops that made up a time which no reply has told yet: that time, and when
  /// they were sent and answered
  struct Asked { ceph::real_time now, from, to; };
  std::vector<Asked> asked;
  /// Has had a watch, and those set the mtime when they (re)connect
  bool watched = false;

  /// Something in it may be soft; what is, may be this far from the truth
  bool soft = false;
  Slack slack;

  bool any_soft() const;
  /// The world as the other run of the model has it
  const World& other() const;
  /// Replace what the model made up
  void learn(const Learned& learned);
  void learn_clock(const Learned& learned);
  /// What a read at a snapshot sees; null when there was no object
  const Obj *at_snap(snapid_t snap, bool *is_head = nullptr) const;
  /// How many steps an OSD may have taken by now that no reply tells of. First it
  /// removes the last clone of a whiteout, and the whiteout with it. What comes
  /// after that is a new object, but it may begin with the seq of the old one, as
  /// long as the OSD has that in memory. Then the seq is gone, too.
  int trim_steps() const {
    if (!head.exists) {
      return ss.seq ? 1 : 0;
    }
    return !trimming.empty() && head.whiteout && ss.clones.empty() ? 2 : 0;
  }
  void finish_trim(int steps = 2);
  /// The first of them is done. The OSDs still ignore the deleted snapshots in the
  /// context of a write.
  void reset_object();
  /// A snapshot is about to be deleted
  void remove_snap(snapid_t snap);

private:
  mutable std::shared_ptr<const World> other_world;     ///< once other() was called
};

struct Pool {
  int64_t id = -1;
  std::string name;
  bool erasure = false;
  bool ec_optimizations = false;
  bool supports_omap = true;
  bool overwrites = true;              ///< false: aligned append only
  uint64_t required_alignment = 0;
  uint64_t stripe_width = 0;
  uint32_t epoch = 0;                  ///< of the map that says so

  /// Class methods that read data get EOPNOTSUPP elsewhere
  bool class_reads() const { return !erasure || ec_optimizations; }
};

} // namespace client_ops
