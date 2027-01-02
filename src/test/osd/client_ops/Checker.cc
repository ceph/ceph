// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Checker.h"

#include <algorithm>
#include <iostream>
#include <numeric>
#include <ranges>
#include <sstream>

#include "cls/lock/cls_lock_ops.h"
#include "common/errno.h"
#include "include/err.h"

namespace client_ops {

using std::string;
using std::vector;

namespace {

string rc_name(int rc)
{
  if (rc <= -MAX_ERRNO) {
    return "CMPEXT mismatch at " + std::to_string(-rc - MAX_ERRNO);
  }
  return std::to_string(rc) + (rc < 0 ? " (" + cpp_strerror(rc) + ")" : "");
}

string show_time(utime_t t)
{
  return fmt::format("{:02}:{:02}:{:02}.{:03}", t.sec() / 3600 % 24, t.sec() / 60 % 60,
                     t.sec() % 60, t.usec() / 1000);
}

using namespace rados::cls::lock;

/// The locks in the xattrs of an object, without those that cannot be decoded
std::map<string, lock_info_t> read_locks(const auto& xattrs, auto get)
{
  std::map<string, lock_info_t> locks;
  const string prefix = "lock.";
  for (auto& [name, value] : xattrs) {
    if (name.starts_with(prefix)) {
      try {
        auto p = get(value).cbegin();
        decode(locks[name.substr(prefix.size())], p);
      } catch (const ceph::buffer::error&) {
        locks.erase(name.substr(prefix.size()));
      }
    }
  }
  return locks;
}

/// A call of cls_lock that changes who holds a lock
struct LockCall {
  int record;
  string method, lock;
  locker_id_t holder;           ///< who gets it, or has it no longer
  utime_t duration;

  bool is_for(const string& name, const locker_id_t& id) const {
    return lock == name && holder.locker == id.locker && holder.cookie == id.cookie;
  }
};

} // anonymous namespace

std::ostream& operator<<(std::ostream& out, const Record& r)
{
  out << "client " << r.client << " tid " << r.tid << " [" << r.start << "," << r.end << "] "
      << show_time(utime_t(r.start_time)) << "-" << show_time(utime_t(r.end_time)) << " "
      << r.shape << " " << r.ops;
  if (r.may_write) {
    out << " snapc " << r.env.snapc;
  } else if (r.env.snap != CEPH_NOSNAP) {
    out << " snap " << r.env.snap;
  }
  if (r.unknown) {
    return out << (r.refused ? " = blocklisted" : " = unknown");
  }
  out << " = " << rc_name(r.rc) << " v" << r.version;
  if (r.rc < 0 || std::any_of(r.rvals.begin(), r.rvals.end(),
                              [] (int v) { return v != 0; })) {
    out << " rvals " << r.rvals;
  }
  return out;
}

Checker::Checker(const World& base, const vector<Record>& records)
  : base(base), records(records)
{
  // The OSD ran the writes in the order of their versions, so each ran after
  // all with a lower one had been sent, and before any with a higher one was
  // answered.
  for (auto& r : records) {
    auto& w = windows.emplace_back(Window{r.start_time, std::max(r.start_time, r.end_time)});
    if (r.unknown || !r.may_write || r.rc < 0 || !r.version || r.copy) {
      continue;
    }
    for (auto& o : records) {
      if (o.unknown || !o.may_write || o.rc < 0 || !o.version || o.copy) {
        continue;
      }
      if (o.version < r.version) {
        w.from = std::max(w.from, o.start_time);
      } else if (o.version > r.version) {
        w.to = std::min(w.to, o.end_time);
      }
    }
    if (w.to < w.from) {
      w = Window{r.start_time, std::max(r.start_time, r.end_time)};
    }
  }
  for (auto& r : records) {
    has_unknown |= r.unknown && r.may_write && !r.refused;
    // An ENOENT comes with the version of the PG
    if (!r.unknown && r.version && r.head_read() &&
        (r.rc >= 0 || (r.may_write && r.rc != -ENOENT))) {
      reported.insert(r.version);
    }
  }
  // Of two that tell the same version, one made it, and nothing was left to do
  // for the other. The snapshot contexts and the times in them may differ.
  for (auto a = records.begin(); a != records.end(); ++a) {
    auto may_have_made = [&] (const Record& r) {
      return r.may_write && !r.copy && !r.unknown && r.rc >= 0 && r.version > base.version;
    };
    raced |= may_have_made(*a) && std::any_of(a + 1, records.end(), [&] (const Record& b) {
      return may_have_made(b) && b.version == a->version && !a->before(b) && !b.before(*a);
    });
  }
  auto applied = [] (const Record& r) { return r.may_write && (r.unknown || r.rc >= 0); };
  for (auto& copy : records) {
    if (!copy.copy || !applied(copy)) {
      continue;
    }
    reported.erase(copy.version);
    raced |= std::ranges::any_of(records, [&] (const Record& w) {
      return applied(w) && &w != &copy && !w.before(copy) && !copy.before(w);
    });
  }
}

static size_t length_of(const auto& buffers)
{
  size_t length = 0;
  for (auto& bl : buffers) {
    length += bl.length();
  }
  return length;
}

/// The same for two results of an op that differ in no more than what they made
/// up: when something has expired, there is more or less of something
static size_t outline(const OpResult& result, const Obj& next)
{
  size_t all = 0;
  auto add = [&all] (size_t v) { all = (all ^ v) * 0x9e3779b97f4a7c15ull + (all >> 29); };
  add(result.rc);
  add(result.modified);
  for (int v : result.rvals) {
    add(v);
  }
  for (auto& o : result.outs) {
    add(o.bl.length());
  }
  if (result.modified) {
    add(next.exists + 2 * next.whiteout);
    add(next.size);
    for (auto *values : {&*next.xattrs, &*next.omap}) {
      add(values->size());
      for (auto& [name, v] : *values) {
        add(v->bl.length());
      }
    }
  }
  return all;
}

Checker::Match Checker::match(int record, const World& before, const Chance& chance,
                              uint64_t version, World *out, Learned& learned)
{
  std::optional<World> gone;
  if (chance.trimmed) {
    gone = before;
    gone->finish_trim(chance.trimmed);
  }
  const World& state = gone ? *gone : before;
  const Record& r = records[record];
  const Window& window = windows[record];
  OpEnv env = r.env;
  const Time now = env.now = chance.now;
  env.seed = r.start + (chance.random << 40);
  // A read may be given a time from before the last write, for a replica whose
  // clock is behind: see times(). That says what had expired there, but the
  // times that the writes have stored are known no less well for it.
  const Time known = r.may_write || state.asked.empty() ? now
    : std::max(now, state.clock + std::chrono::microseconds(1));
  env.slack.earlier = now - std::min(now, window.from - skew);
  env.slack.later = std::max(known, window.to + skew) - known;
  // Errors use up versions too, so it was perhaps not the one before this one
  const bool made = r.may_write && version && !r.unknown;
  env.cls_version = chance.cls_version.value_or(made ? version - 1 : state.version);
  if (made) {
    env.slack.below = env.cls_version - std::min(env.cls_version, state.version);
  } else {
    env.slack.above = 1ull << 62;
  }

  ++steps;
  Match m;
  World next;
  const auto result = run_model(state, r.ops, env, version, &next);
  m.used_clock = result.used_clock;
  m.used_version = result.used_version;
  m.random_name = result.random_name;
  // prepare_transaction(): only if it makes the object larger, or a new one
  m.needs_space = r.full_try && result.rc >= 0 && result.modified &&
    (next.head.size > state.head.size || (next.head.exists && !state.head.exists));
  std::ostringstream why;
  if (!result.undefined.empty()) {
    why << "the test should not send this: " << result.undefined;
  } else if (r.unknown) {
    // The client was only told that it is blocklisted
    if (result.rc < 0) {
      why << "would have failed with " << rc_name(result.rc);
    }
  } else if (r.full_try && result.rc != r.rc && (r.rc == -ENOSPC || r.rc == -EDQUOT)) {
    if (m.needs_space) {
      m.ok = m.no_space = true;
      return m;
    }
    why << "returned " << rc_name(r.rc) << ", but it needs no space: expected "
        << rc_name(result.rc);
  } else if (result.rc != r.rc) {
    why << "returned " << rc_name(r.rc) << ", expected " << rc_name(result.rc);
  } else {
    // The reply to a resent write that had succeeded comes from the PG log,
    // which only has the results of the ops with RETURNVEC.
    const bool resent = r.may_write && r.rc >= 0 && !r.env.returnvec &&
      std::all_of(r.rvals.begin(), r.rvals.end(), [] (int v) { return v == 0; }) &&
      std::all_of(r.outs.begin(), r.outs.end(), [] (auto& o) { return !o.length(); });
    for (size_t i = 0; !resent && i < result.rvals.size() && i < r.rvals.size(); ++i) {
      if (r.rvals[i] != result.rvals[i]) {
        why << "op " << i << " returned " << rc_name(r.rvals[i])
            << ", expected " << rc_name(result.rvals[i]);
        break;
      }
      if (r.rc < 0) {
        continue;
      }
      auto bad = compare_out(result.outs[i], r.outs[i], state, env, learned);
      if (!bad.empty()) {
        why << "output of op " << i << ": " << bad;
        break;
      }
    }
  }
  m.why = why.str();
  if (m.used_clock) {
    m.outline = outline(result, next.head) * 2 + m.why.empty();
    m.length = length_of(std::views::transform(result.outs, &Out::bl));
  }
  if (m.why.empty()) {
    m.ok = true;
    m.modified = result.modified;
    if (out && result.modified) {
      *out = std::move(next);
      out->head.version_guess = r.unknown && !reported.count(version);
      if (result.used_clock) {
        out->asked.push_back({now, window.from, window.to});
      } else {
        out->clock = std::max(state.clock, window.from + state.ahead.guess());
      }
    }
  }
  return m;
}

// The likely ones first. In between, something may have expired that had not
// at the start, while the effect of another op was not yet over.
vector<Checker::Time> Checker::times(int record, const World& state,
                                     bool latest_first) const
{
  const auto& window = windows[record];
  const auto ahead = state.ahead.guess();
  const auto after = state.clock + std::chrono::microseconds(1);
  const auto from = std::max(window.from + ahead, after);
  const auto to = std::max(window.to + ahead, from);
  const auto span = to - from;
  // The PG may have moved to an OSD with an earlier clock. But if the time of
  // the last write was made up, it can as well have been earlier itself. For a
  // read that is not enough: a replica that answers it has a clock of its own,
  // and what the primary has just stored may not have expired there.
  const auto first = state.asked.empty() || !records[record].may_write
    ? window.from - skew : std::max(window.from - skew, after);
  vector<Time> all{from, to};
  // What the ops around this one say of its time leaves at least twice the skew,
  // so one of these is in there, unless it waited for more than 38 seconds. What
  // failed has no effect on others, and between() finds when it can fit.
  const auto& r = records[record];
  const bool closer = closer_times && r.may_write && (r.unknown || r.rc >= 0);
  const int parts = std::clamp<int64_t>(span / (2 * skew) + 1, 4, closer ? 64 : 4);
  for (int i = 1; i < parts; ++i) {
    all.push_back(from + span * i / parts);
  }
  all.insert(all.end(), {first, window.to + skew});
  if (latest_first) {
    std::swap(all[0], all[1]);
    std::reverse(all.begin() + 2, all.end());
  }
  // The class looks at the clock twice: what is over when it stores its time may
  // not have been when it looked for that. between() finds that moment.
  auto try_at = [&] (size_t place, Time t) {
    all.insert(all.begin() + place, {t, std::max(t, window.from) - skew});
  };
  if (auto t = told.find(record); t != told.end()) {
    try_at(0, t->second);
  }
  // This one may be wrong, so it must not be the first in every pass
  if (auto t = perhaps.find(record); t != perhaps.end()) {
    try_at(latest_first ? 0 : 2, t->second);
  }
  vector<Time> unique;
  for (auto t : all) {
    if (std::ranges::find(unique, t) == unique.end()) {
      unique.push_back(t);
    }
  }
  return unique;
}

// Several things may have expired while the op was under way, one after the
// other, and it ran after some of them had. So between those times where the
// result differs, find those where it changes, and return the times just before
// and after each: the ops around this one may leave only a short time there.
vector<Checker::Time> Checker::between(int record, const World& state, const Chance& chance,
                                       uint64_t version, vector<Time> tried,
                                       const Learned& known, std::map<Time, Look> looks)
{
  constexpr size_t enough = 32;
  auto look_at = [&] (Time now) {
    auto [it, first] = looks.try_emplace(now);
    if (first) {
      Learned learned = known;
      Chance c = chance;
      c.now = now;
      it->second = match(record, state, c, version, nullptr, learned);
    }
    return it->second;
  };
  auto look = [&] (Time now) { return look_at(now).outline; };
  std::ranges::sort(tried);
  vector<Time> found;
  // The later, the longer is a list of what has expired. So the length of the
  // reply tells where to look, however much expires in between.
  const auto& r = records[record];
  if (const size_t length = length_of(r.outs); !r.may_write && !tried.empty() &&
      look_at(tried.front()).length <= length && length <= look_at(tried.back()).length) {
    constexpr std::chrono::nanoseconds resolution{100};
    for (Time from = tried.front(), to = tried.back(); to - from > resolution; ) {
      const Time middle = from + (to - from) / 2;
      const size_t here = look_at(middle).length;
      if (here == length) {
        found.push_back(middle);
        break;
      }
      (here < length ? from : to) = middle;
    }
  }
  std::optional<size_t> last;
  for (size_t i = 0; i < tried.size() && steps < max_steps; ++i) {
    const size_t here = look(tried[i]);
    for (Time start = tried[i - !!i]; last && *last != here && found.size() < enough; ) {
      Time from = start, to = tried[i];
      size_t after = here;
      while (to - from > std::chrono::milliseconds(1)) {
        const Time middle = from + (to - from) / 2;
        if (const size_t m = look(middle); m == *last) {
          from = middle;
        } else {
          to = middle;
          after = m;
        }
      }
      found.push_back(from);
      found.push_back(to);
      start = to;
      last = after;
    }
    last = here;
  }
  if (latest_first) {
    std::ranges::reverse(found);
  }
  return found;
}

/// A read, or a write that changed nothing: nobody can tell later when it ran
Checker::Match Checker::match_reader(int record, const World& state, Learned& learned)
{
  std::optional<Match> first;
  const auto version = records[record].version;
  // Of a write that sets a time and a read right after it that compares, the
  // write was no later than the read
  for (int trimmed = 0; trimmed <= state.trim_steps(); ++trimmed) {
    if (trimmed && first->ok) {
      break;
    }
    const auto all = times(record, state, !records[record].may_write);
    bool more_times = false;
    std::map<Time, Look> looks;
    auto fits = [&] (Time now) {
      Learned more = learned;
      auto m = match(record, state, {now, {}, trimmed}, version, nullptr, more);
      looks[now] = m;
      const bool good = m.ok && !m.modified;
      if (good || !first) {
        first = m;
      }
      if (good) {
        learned = std::move(more);
      }
      more_times = !good && m.used_clock;
      return good || !m.used_clock;
    };
    if (std::ranges::none_of(all, fits) && more_times) {
      for (auto now : between(record, state, {{}, {}, trimmed}, version, all,
                              learned, looks)) {
        if (fits(now)) {
          break;
        }
      }
    }
  }
  if (first->ok && first->modified) {
    first->ok = false;
    first->why = "should have made a new version";
  }
  return *first;
}

// The reads that saw this state tell what the model had to make up in it. The
// ops after them may use that: a client reads a random tag, and says in its next
// op that it must still be the same.
bool Checker::read_back(World& state, Learned& learned)
{
  state.learn(learned);
  if (!state.head.visible()) {
    return true;
  }
  for (size_t i = 0; i < records.size() && state.soft; ++i) {
    auto& r = records[i];
    if (r.may_write || r.unknown || !r.head_read() || r.rc < 0 ||
        r.version != state.head.user_version) {
      continue;
    }
    Learned more;
    auto m = match_reader(i, state, more);
    if (!m.ok) {
      fail(r, "\n  on v", state.version, ": ", m.why);
      return false;
    }
    state.learn(more);
    learned.merge(more);
  }
  return true;
}

template <typename... T>
void Checker::fail(const T&... why)
{
  // Keep the reason of the attempt that explained most
  if (int(states.size()) > best_depth) {
    best_depth = states.size();
    std::ostringstream ss;
    (ss << ... << why);
    best_reason = ss.str();
  }
}

string Checker::learn_times(const Audit& audit)
{
  vector<LockCall> calls;
  bool may_vanish = false;              // a lock can go together with the object
  for (size_t i = 0; i < records.size(); ++i) {
    auto& r = records[i];
    if (!r.may_write || r.refused || (!r.unknown && r.rc < 0)) {
      continue;
    }
    may_vanish |= r.unknown;
    if (r.copy) {
      return {};
    }
    for (auto& op : r.ops) {
      may_vanish |= op.op.op == CEPH_OSD_OP_DELETE;
      if (op.op.op == CEPH_OSD_OP_ROLLBACK) {
        return {};
      }
      if (op.op.op != CEPH_OSD_OP_CALL) {
        continue;
      }
      string cls;
      LockCall call{int(i)};
      auto p = op.indata.cbegin();
      p.copy(op.op.cls.class_len, cls);
      p.copy(op.op.cls.method_len, call.method);
      if (cls != "lock") {
        may_vanish = true;
        continue;
      }
      call.holder.locker = r.env.client.name;
      if (call.method == "lock") {
        cls_lock_lock_op l;
        decode(l, p);
        call.lock = l.name;
        call.holder.cookie = l.cookie;
        call.duration = l.duration;
        may_vanish |= cls_lock_is_ephemeral(l.type);
      } else if (call.method == "unlock") {
        cls_lock_unlock_op u;
        decode(u, p);
        call.lock = u.name;
        call.holder.cookie = u.cookie;
      } else if (call.method == "break_lock") {
        cls_lock_break_op b;
        decode(b, p);
        call.lock = b.name;
        call.holder = {b.locker, b.cookie};
      } else if (call.method == "set_cookie") {
        return {};
      } else {
        continue;
      }
      // Nobody was told whether it failed, or it does not see what the call
      // before it in the same op has done
      if ((op.op.flags & CEPH_OSD_OP_FLAG_FAILOK) ||
          std::ranges::any_of(calls, [&] (auto& c) {
            return c.record == int(i) && c.lock == call.lock &&
              (c.method == "lock" || call.method == "lock");
          })) {
        return {};
      }
      calls.push_back(std::move(call));
    }
  }
  auto head = audit.content.find(CEPH_NOSNAP);
  if (calls.empty() || head == audit.content.end() || head->second.rc < 0) {
    return {};
  }
  const auto locks = read_locks(head->second.xattrs, [] (auto& bl) -> auto& { return bl; });
  const auto old_locks = read_locks(*base.head.xattrs, [] (auto& v) -> auto& { return v->bl; });
  may_vanish |= std::ranges::any_of(old_locks, [] (auto& l) {
    return cls_lock_is_ephemeral(l.second.lock_type);
  });

  constexpr Time never = Time::max();
  auto show = [&] (Time t) { return t == never ? "it is given back" : show_time(utime_t(t)); };
  auto name_of = [] (const string& lock, const locker_id_t& id) {
    return fmt::format("lock {} of {} '{}'", lock, fmt::streamed(id.locker), id.cookie);
  };
  auto version = [&] (const LockCall& c) { return records[c.record].version; };
  std::ostringstream wrong;
  auto what_is_wrong = [&] {
    if (!wrong.str().empty()) {
      wrong << "\nstored:";
      for (auto& [name, lock] : locks) {
        for (auto& [id, info] : lock.lockers) {
          wrong << "\n  " << name_of(name, id) << " until "
                << show(info.expiration.is_zero() ? never : info.expiration.to_real_time());
        }
      }
    }
    return wrong.str();
  };

  // The last call that gave each holder its lock says when it ran
  struct Held { string who, lock; Time over; };
  vector<Held> held;
  for (auto& [name, lock] : locks) {
    for (auto& [id, info] : lock.lockers) {
      if (info.expiration.is_zero()) {
        continue;
      }
      const LockCall *by = nullptr;
      vector<const LockCall*> unknown;
      for (auto& c : calls) {
        if (c.method != "lock" || !c.is_for(name, id)) {
          continue;
        }
        if (records[c.record].unknown) {
          unknown.push_back(&c);
        } else if (!by || version(c) > version(*by)) {
          by = &c;
        }
      }
      if (!unknown.empty()) {
        // Any of them can have stored this
        unknown.push_back(by);
        for (auto *c : unknown) {
          if (!c || c->duration.is_zero()) {
            continue;
          }
          const auto& window = windows[c->record];
          const Time time = (info.expiration - c->duration).to_real_time();
          if (time >= window.from - skew && time <= window.to + skew) {
            perhaps[c->record] = time;
          }
        }
        continue;
      }
      held.push_back({name_of(name, id), name, info.expiration.to_real_time()});
      if (!by || by->duration.is_zero()) {
        continue;
      }
      const int i = by->record;
      const Time time = (info.expiration - by->duration).to_real_time();
      told[i] = time;
      auto old = old_locks.find(name);
      const bool same = old != old_locks.end() && old->second.lockers.count(id) &&
        old->second.lockers.at(id).expiration == info.expiration;
      if (same || time < windows[i].from - skew || time > windows[i].to + skew) {
        wrong << "\n" << records[i] << "\n  took " << name_of(name, id) << " between "
              << show(windows[i].from) << " and " << show(windows[i].to)
              << ", but by what is stored that was at " << show(time)
              << (same ? ", as before the burst" : "");
      }
    }
  }

  // The writes ran in this order. Clocks may differ by the skew.
  for (auto& [i, time] : told) {
    for (auto& [k, other] : told) {
      if (records[k].version > records[i].version && other < time - skew) {
        wrong << "\n" << records[i] << "\n  took a lock at " << show(time)
              << " by what is stored, but this later one at " << show(other) << ":\n"
              << records[k];
      }
    }
  }
  if (!wrong.str().empty()) {
    return what_is_wrong();
  }

  // When a call looked for holders whose time was over, by the clock of its OSD.
  // It looked at the clock again for the time that it stored, and an OSD that has
  // much to do may have been a while about that.
  auto earliest = [&] (const LockCall& c) {
    Time t = windows[c.record].from;
    for (auto& [i, time] : told) {
      if (i == c.record || records[i].version < version(c)) {
        t = std::max(t, time);
      }
    }
    return t - skew;
  };
  auto latest = [&] (const LockCall& c) {
    if (auto t = told.find(c.record); t != told.end()) {
      return t->second;
    }
    Time t = windows[c.record].to;
    for (auto& [i, time] : told) {
      if (records[i].version > version(c)) {
        t = std::min(t, time);
      }
    }
    return t + skew;
  };
  for (auto& h : held) {
    for (auto& c : calls) {
      if (c.lock == h.lock && !records[c.record].unknown && h.over < earliest(c)) {
        wrong << "\n" << records[c.record] << "\n  ran at " << show(earliest(c))
              << " or later, but it left " << h.who << ", which was over at " << show(h.over);
        break;
      }
    }
  }
  if (may_vanish) {
    return what_is_wrong();
  }
  // Nobody has dropped a holder whose time was not over
  auto must_be_there = [&] (const string& name, const locker_id_t& id, Time over,
                            const LockCall *by) {
    auto lock = locks.find(name);
    if ((lock != locks.end() && lock->second.lockers.count(id)) ||
        std::ranges::any_of(calls, [&] (auto& c) {
          return c.lock == name && (!by || version(c) > version(*by)) &&
            (c.is_for(name, id) || latest(c) > over);
        })) {
      return;
    }
    if (by) {
      wrong << "\n" << records[by->record];
    }
    wrong << "\n  " << name_of(name, id) << (by ? "" : " from before the burst")
          << " is not stored any more. It was to stay until " << show(over)
          << (by && over != never ? " or later" : "")
          << ", and nothing that ran after that has dropped it";
  };
  for (auto& [name, lock] : old_locks) {
    for (auto& [id, info] : lock.lockers) {
      must_be_there(name, id, info.expiration.is_zero() ? never : info.expiration.to_real_time(),
                    nullptr);
    }
  }
  for (auto& c : calls) {
    if (c.method == "lock") {
      must_be_there(c.lock, c.holder, c.duration.is_zero() ? never
                    : (utime_t(earliest(c)) + c.duration).to_real_time(), &c);
    }
  }
  return what_is_wrong();
}

std::optional<World> Checker::check(const Accept& a)
{
  accept = a;
  vector<int> writers, unknown, copies;
  for (size_t i = 0; i < records.size(); ++i) {
    auto& r = records[i];
    if (r.unknown) {
      if (r.may_write && !r.refused) {
        unknown.push_back(i);
      }
    } else if (r.may_write && r.rc >= 0 && r.version > 0) {
      (r.copy ? copies : writers).push_back(i);
    }
  }
  std::stable_sort(writers.begin(), writers.end(), [this] (int a, int b) {
    return records[a].version < records[b].version;
  });

  // Only when a pool is full does a client hold back some of its ops, and an OSD
  // refuse a write that it takes when it is sent again. Look for ops that may
  // then run in another order, unless their versions show that they did not.
  bool other_order = false;
  const Record *overtaken = nullptr, *overtook = nullptr;
  for (auto& first : records) {
    for (auto& later : records) {
      if (!first.before(later, false) || first.before(later, true)) {
        continue;
      }
      auto wrote = [] (const Record& r) {
        return r.may_write && !r.copy && !r.unknown && r.rc >= 0 && r.version;
      };
      const bool both = wrote(first) && wrote(later);
      other_order |= !both || first.version >= later.version;
      if (both && first.version > later.version && copies.empty()) {
        overtaken = &first;
        overtook = &later;
      }
    }
  }

  const int all_steps = max_patience * patience, limit = steps + all_steps;
  bool found = false;
  held_back = order_undecided = only_when_full = gave_up = false;
  if (overtaken) {
    fail(*overtaken, "\n  took effect after a later write:\n", *overtook);
  } else {
    // A second search needs some of the time
    found = search(writers, unknown, copies, other_order ? limit - all_steps * 2 / 5 : limit);
  }
  if (!found && other_order) {
    const bool perhaps_in_order = gave_up;
    reason_in_order = best_reason;
    gave_up = false;
    held_back = true;
    found = search(writers, unknown, copies, limit);
    order_undecided = found && perhaps_in_order;
    only_when_full = !perhaps_in_order && (found || gave_up);
  }
  if (!found) {
    no_space.clear();
    return std::nullopt;
  }
  gave_up = false;
  return result();
}

bool Checker::search(const vector<int>& writers, const vector<int>& unknown,
                     const vector<int>& copies, int limit)
{
  // An op that waited for a PG most likely ran just before it was answered. If
  // the reply was lost, long before.
  static const struct { bool latest_first; int changes; } passes[] = {
    {false, 0}, {true, 0}, {true, 1}, {false, 1}, {true, 2}, {false, 2}, {false, 3},
  };
  // The last two are for a PG that did nothing for seconds, more than once. They
  // cost much, and no other burst needs them.
  const bool stalled = std::ranges::any_of(windows, [] (const Window& w) {
    return w.to - w.from > std::chrono::seconds(1);
  });
  vector<ClockOffset> offsets;
  if (base.ahead.known || clocks.empty()) {
    offsets.push_back(base.ahead);
  }
  for (auto& c : clocks) {
    if (!c.agrees(base.ahead)) {
      offsets.push_back(c);
    }
  }
  bool found = false;
  timed = false;
  const int tries = (std::size(passes) - (stalled ? 0 : 2)) * offsets.size();
  for (int n = 0; n < tries; ++n) {
    auto& pass = passes[n / offsets.size()];
    states.assign(1, base);
    auto& start = states[0];
    const auto& offset = offsets[n % offsets.size()];
    // the last write was that much earlier or later by the clock of this OSD
    if (!ceph::real_clock::is_zero(start.clock)) {
      start.clock += offset.guess() - start.ahead.guess();
    }
    start.ahead = offset;
    made_by.assign(1, -1);
    placed.assign(records.size(), -1);
    settled.assign(records.size(), 0);
    seen.assign(1, {});
    latest_first = pass.latest_first;
    changes_left = pass.changes;
    closer_times = pass.changes < 2;    // or there are too many orders
    // This one may also use what those after it cannot need
    const int for_others = (tries - n - 1) * patience;
    max_steps = std::max(std::min(steps + patience, limit), limit - for_others);
    found = solve(writers, unknown, copies);
    gave_up |= !found && steps >= max_steps;
    if (found || !timed || steps >= limit) {
      break;
    }
  }
  return found;
}

World Checker::result() const
{
  World w = states.back();
  if (made_by.back() < 0) {
    return w;
  }
  const Record& maker = records[made_by.back()];
  // If no reply tells the time of an op, the search may have taken any. The next
  // burst should not start from one that is later than it can have been.
  w.clock = std::min(w.clock, windows[made_by.back()].to + w.ahead.guess());
  for (auto& r : records) {
    // Without a time of its own, a write leaves that of the object
    if (&r != &maker && !before(maker, r) && !r.env.mtime.is_zero() &&
        r.may_write && r.rc >= 0 && !r.unknown && r.version == w.head.user_version) {
      w.head.other_mtimes.insert(r.env.mtime);
    }
  }
  return w;
}

/// Make the next state with this write, if it can have made it
bool Checker::apply(int w, uint64_t version, Chance chance, Match *match_out)
{
  const World& cur = states.back();
  const Record& r = records[w];
  auto bad = [&] (auto&&... why) {
    if (!r.unknown) {
      fail(r, "\n  ", why...);
    }
    return false;
  };
  World next;
  // Once more if the replies show what time it was, or the version of the PG:
  // it may matter to what this one did, and the writes after it ran later.
  for (int run = 0; run < 2; ++run) {
    Learned learned;
    auto& m = *match_out = match(w, cur, chance, version, &next, learned);
    timed |= m.used_clock;
    if (!m.ok || !m.modified) {
      return bad("should have made v", version, " from v", cur.version, ": ",
                 m.ok ? "but it changes nothing" : m.why);
    }
    if (r.unknown && next.head.version_guess) {
      break;                    // nobody read this
    }
    if (!read_back(next, learned)) {
      return false;
    }
    const uint64_t guess = chance.cls_version.value_or(version - 1);
    const uint64_t real_version = learned.find(Learned::version, guess).value_or(guess);
    Time real_time = chance.now;
    // Each time that a method asks is a little later
    auto asked = learned.numbers.lower_bound(
      {Learned::ns, uint64_t(chance.now.time_since_epoch().count())});
    if (m.used_clock && asked != learned.numbers.end() && asked->first.first == Learned::ns) {
      const Time then{Time::duration(asked->first.second)};
      if (then < next.clock) {
        real_time = Time(Time::duration(asked->second)) - (then - chance.now);
      }
    }
    if (real_version == guess && real_time == chance.now) {
      break;
    }
    chance.cls_version = real_version;
    chance.now = real_time;
  }
  // writes in the order real time and the client gave them
  for (size_t i = 1; i < made_by.size(); ++i) {
    if (too_late(w, i)) {
      return bad("took effect after a later write:\n", records[made_by[i]]);
    }
  }
  trimming |= cur.trim_steps() > 0;
  states.push_back(std::move(next));
  made_by.push_back(w);
  seen.emplace_back();
  placed[w] = states.size() - 1;
  return true;
}

void Checker::undo()
{
  for (auto& n : settled) {
    if (n == int(states.size())) {
      n = 0;
    }
  }
  placed[made_by.back()] = -1;
  states.pop_back();
  made_by.pop_back();
  seen.pop_back();
}

/// The first of the states before this one on which a full pool can have refused
/// a write that ran once more later; the end if there is none
int Checker::first_refusal(int record, int end)
{
  int s = end - 1;
  while (s > 0 && !before(records[made_by[s]], records[record])) {
    --s;
  }
  for (; s < end; ++s) {
    auto [refused, added] = seen[s].refused.try_emplace(record);
    if (added) {
      for (auto now : times(record, states[s], latest_first)) {
        Learned learned;
        auto m = match(record, states[s], {now, {}}, states[s].version + 1, nullptr, learned);
        refused->second = m.needs_space;
        if (m.needs_space || !m.used_clock) {
          break;
        }
      }
    }
    if (refused->second) {
      return s;
    }
  }
  return end;
}

/// Whether a write cannot have come after the one that made a state
bool Checker::too_late(int record, int state)
{
  auto& r = records[record];
  auto& earlier = records[made_by[state]];
  return before(r, earlier) ||
    (r.before_if_not_refused(earlier, held_back) && first_refusal(record, state) == state);
}

/// Whether what is left can still come after the last write. The search would
/// find that out only once it has placed all the others, in all their orders.
bool Checker::may_go_on(const vector<int>& writers, const vector<int>& copies)
{
  const int n = states.size();
  if (made_by.back() >= 0) {
    for (auto *left : {&writers, &copies}) {
      for (int w : *left) {
        if (too_late(w, n - 1)) {
          fail(records[w], "\n  took effect after a later write:\n", records[made_by.back()]);
          return false;
        }
      }
    }
  }
  // The replies about states of which there will be no more
  for (size_t i = 0; i < records.size(); ++i) {
    auto& r = records[i];
    if (r.unknown || made(i)) {
      continue;
    }
    if (settled[i] && (made_by.back() < 0 || !before(records[made_by.back()], r))) {
      continue;
    }
    const Range in = range(i, true);
    if (in.to == n - 1) {
      const bool all = pinned(r) && (
        r.rc == -ENOENT ? states.back().version > r.version
        : states.back().version >= r.version &&
          std::ranges::none_of(copies, [&] (int c) { return records[c].version == r.version; }));
      if (!all) {
        continue;
      }
    }
    if (find_state(i, in, nullptr) < 0) {
      return false;
    }
    settled[i] = n;
  }
  return true;
}

// Find the write that made each version, lowest first.
bool Checker::solve(vector<int> writers, vector<int> unknown, vector<int> copies)
{
  if (++steps >= max_steps) {
    return false;
  }
  const World& cur = states.back();

  // Those that report a version that already exists changed nothing: they are
  // placed like reads.
  writers.erase(writers.begin(),
                std::find_if(writers.begin(), writers.end(), [&] (int w) {
                  return records[w].version > cur.version;
                }));
  if (!may_go_on(writers, copies)) {
    return false;
  }
  if (writers.empty() && copies.empty() && place_readers()) {
    const string why = accept ? accept(result()) : string();
    if (why.empty()) {
      return true;
    }
    fail(why);
  }

  // Go on after this write
  auto go_on = [&] (int w, uint64_t version, const vector<int>& writers,
                    const vector<int>& unknown, const vector<int>& copies) {
    const Chance likely{times(w, cur, latest_first).front(), {}};
    vector<Chance> chances{likely};
    // Classes compare names with versions in them as strings. What changes their
    // order most is one with fewer digits: 99 for 100. One with as many can do
    // it, too: 11 for 12, if there is a 117. Those are not tried.
    vector<uint64_t> digits;
    bool fits = false;                  // with one of the chances before
    for (size_t i = 0; i < chances.size() && !(fits && !changes_left); ++i) {
      Match m;
      const bool applied = apply(w, version, chances[i], &m);
      if (i == 0) {
        for (uint64_t v = 9; m.used_version && !records[w].unknown && v < version - 1;
             v = v * 10 + 9) {
          if (v >= cur.version) {
            digits.push_back(v);
          }
        }
        timed |= !digits.empty() || m.random_name;
      }
      if (applied) {
        changes_left -= fits;
        if (solve(writers, unknown, copies)) {
          return true;
        }
        changes_left += fits;
        fits = true;
        undo();
      }
      if (steps >= max_steps) {
        return false;
      }
      if (i || (fits && !changes_left)) {
        continue;
      }
      if (m.used_clock) {
        const auto all = times(w, cur, latest_first);
        for (auto& more : {between(w, cur, likely, version, all, {}, {}), all}) {
          for (auto now : more) {
            if (std::ranges::none_of(chances, [&] (auto& c) { return c.now == now; })) {
              chances.push_back({now, {}});
            }
          }
        }
      }
      for (size_t n = chances.size(); uint64_t v : digits) {
        for (size_t c = 0; c < n; ++c) {
          chances.push_back({chances[c].now, v});
        }
      }
      // A list has the keys in the order of their names
      for (uint64_t random = 1; m.random_name && random < 6; ++random) {
        chances.push_back({likely.now, {}, 0, random});
      }
    }
    // From here on nothing is left to be trimmed, so this is not tried again
    for (int trimmed = 1; trimmed <= cur.trim_steps(); ++trimmed) {
      Match m;
      if (apply(w, version, {likely.now, {}, trimmed}, &m)) {
        if (solve(writers, unknown, copies)) {
          return true;
        }
        undo();
      }
    }
    return false;
  };

  if (!writers.empty()) {
    const uint64_t version = records[writers.front()].version;
    for (size_t i = 0; i < writers.size() && records[writers[i]].version == version; ++i) {
      auto rest = writers;
      rest.erase(rest.begin() + i);
      if (go_on(writers[i], version, rest, unknown, copies)) {
        return true;
      }
    }
    // One that changed nothing has the version of the copy that it came after,
    // which may be lower than those of the writes before the copy
    if (std::ranges::any_of(copies, [&] (int c) { return records[c].version == version; }) &&
        solve({writers.begin() + 1, writers.end()}, unknown, copies)) {
      return true;
    }
  }

  // The version of a copy says nothing about when it ran: it can be any next
  for (size_t i = 0; i < copies.size(); ++i) {
    auto rest = copies;
    rest.erase(rest.begin() + i);
    if (go_on(copies[i], records[copies[i]].version, writers, unknown, rest)) {
      return true;
    }
  }

  // Perhaps a write of a blocklisted client got in. Each client's take effect
  // in order, so only its first can be next.
  for (size_t i = 0; i < unknown.size(); ++i) {
    const int w = unknown[i];
    if (std::any_of(unknown.begin(), unknown.begin() + i, [&] (int earlier) {
          return records[earlier].in_order_with(records[w], held_back);
        })) {
      continue;
    }
    auto rest = unknown;
    rest.erase(rest.begin() + i);
    // Its version is between this one and that of the next write: one that a
    // reply has though no other write made it, or one that nobody was told. Or
    // the next one had nothing left to do, and tells the version of this one.
    const uint64_t next = writers.empty() ? UINT64_MAX : records[writers.front()].version;
    const uint64_t first = cur.version + 1;
    for (auto told = reported.lower_bound(first);
         told != reported.end() && *told <= next; ++told) {
      if (go_on(w, *told, writers, rest, copies)) {
        return true;
      }
    }
    if (first < next && !reported.count(first) && go_on(w, first, writers, rest, copies)) {
      return true;
    }
    // or it failed, and changed nothing
    Learned learned;
    auto m = match(w, cur, {times(w, cur, latest_first).front(), {}}, 0, nullptr, learned);
    if (!m.modified && solve(writers, std::move(rest), copies)) {
      return true;
    }
  }
  return false;
}

// The reply to a write has the version of the object it was judged on when it
// failed, too. That of a read that failed has none, except for ENOENT. But a
// replica may already count a write that is not complete, and of a split read
// one part may find the object that another part did not.
bool Checker::pinned(const Record& r)
{
  return r.head_read() && r.version &&
    (r.rc >= 0 || (r.rc == -ENOENT ? !r.any_replica : r.may_write));
}

/// The states that a reply can be about, by the version in it. Empty when there
/// is none.
vector<int> Checker::pinned_to(const Record& r) const
{
  const int n = states.size();
  vector<int> found;
  if (r.rc == -ENOENT) {
    // The last version of the PG at that moment. That of a state which an
    // unknown write made may be higher than the guess.
    for (int s = 0; s < n && states[s].version <= r.version; ++s) {
      // The PG had that version once the write was done, except for a copy: its
      // version is that of its source, and perhaps lower than the one of the PG
      if (s && !is_guess(s) && states[s].version > states[s - 1].version &&
          !records[made_by[s]].copy) {
        found.clear();
      }
      found.push_back(s);
    }
    return found;
  }
  for (int s = 0; s < n; ++s) {
    if (!is_guess(s) && states[s].head.user_version == r.version) {
      found.push_back(s);
    }
  }
  return found;
}

/// The states that a record can be about, by the order of all that are placed
Checker::Range Checker::range(int record, bool writes_only)
{
  auto& r = records[record];
  Range in{0, int(states.size()) - 1};
  for (size_t i = 0; i < records.size(); ++i) {
    const bool wrote = made(i);
    if (int(i) == record || placed[i] < 0 || (writes_only && !wrote)) {
      continue;
    }
    if (before(records[i], r)) {
      in.from = std::max(in.from, placed[i]);
    } else if (records[i].before_if_not_refused(r, held_back)) {
      // One that made no state may have been refused on the one that it saw, too
      in.from = std::max(in.from, std::min(placed[i], first_refusal(i, placed[i] + !wrote)));
    } else if (wrote && too_late(record, placed[i])) {
      in.to = std::min(in.to, placed[i] - 1);
    }
  }
  return in;
}

/// The first state in the range that explains a reply, or -1. *full: only that
/// a pool was full does.
int Checker::find_state(int record, Range in, bool *full)
{
  auto& r = records[record];
  vector<int> candidates;
  if (pinned(r)) {
    candidates = pinned_to(r);
    if (candidates.empty()) {
      // The search has perhaps not come to the write that did
      const bool later = std::ranges::any_of(records, [&] (auto& w) {
        return w.may_write && w.rc >= 0 && w.version == r.version;
      });
      if (later) {
        fail(r, "\n  saw v", r.version, ", but when it ran the object was not yet beyond v",
             states[std::max(in.to, 0)].version);
      } else {
        fail(r, "\n  no write made v", r.version);
      }
      return -1;
    }
    const int s = candidates.front();
    std::erase_if(candidates, [&] (int s) { return s < in.from || s > in.to; });
    if (candidates.empty()) {
      const bool stale = s < in.from;
      fail(r, "\n  saw v", states[s].version, ", but when it ran the object was ",
           stale ? "already past that, at v" : "not yet beyond v",
           states[stale ? in.from : std::max(in.to, 0)].version, stale ? " (stale read)" : "");
      return -1;
    }
  } else {
    for (int s = in.from; s <= in.to; ++s) {
      candidates.push_back(s);
    }
  }

  string why = "it ran before a write that it came after";
  int only_full = -1;
  for (int s : candidates) {
    auto [m, added] = seen[s].by.try_emplace(record);
    if (added) {
      Learned learned;
      m->second = match_reader(record, states[s], learned);
    }
    auto& match = m->second;
    if (match.ok && !match.no_space) {
      return s;
    }
    if (match.ok && only_full < 0) {
      only_full = s;
    }
    if (s == candidates.front() || s == candidates.back()) {
      why = "on v" + std::to_string(states[s].version) + ": " + match.why;
    }
  }
  if (only_full >= 0) {
    if (full) {
      *full = true;
    }
    return only_full;
  }
  if (candidates.size() > 1) {
    fail(r, "\n  matches none of v", states[candidates.front()].version, "..v",
         states[candidates.back()].version, "; ", why);
  } else {
    fail(r, "\n  ", why);
  }
  return -1;
}

bool Checker::place_readers()
{
  placed_by_result = 0;
  no_space.clear();
  vector<int> order;
  for (size_t i = 0; i < records.size(); ++i) {
    if (!made(i)) {
      placed[i] = -1;
      if (!records[i].unknown) {
        order.push_back(i);
      }
    }
  }
  // records are in the order they started, so all that finished before one
  // started have been placed when its turn comes
  for (int i : order) {
    bool full = false;
    placed[i] = find_state(i, range(i, false), &full);
    if (placed[i] < 0) {
      return false;
    }
    placed_by_result += !pinned(records[i]);
    if (full) {
      no_space.push_back(i);
    }
  }
  return true;
}

string Checker::explain(const string& reason) const
{
  std::ostringstream ss;
  if (gave_up && &reason == &best_reason) {
    ss << "gave up after " << steps << " steps: there are too many orders. The one that explained "
          "most:\n";
  }
  ss << reason << "\n\nthe burst, from v" << base.version << " ("
     << (base.head.visible() ? "size " + std::to_string(base.head.size)
         : base.head.whiteout ? string("whiteout") : string("does not exist"))
     << ", snapset " << base.ss << "):\n";
  for (auto& r : records) {
    ss << "  " << r << "\n";
  }
  return ss.str();
}

namespace {

string show(const string& s)
{
  std::ostringstream out;
  for (unsigned char c : s.substr(0, 100)) {
    if (isprint(c)) {
      out << c;
    } else {
      char hex[8];
      snprintf(hex, sizeof(hex), "\\x%02x", c);
      out << hex;
    }
  }
  return out.str();
}

string wrong_value(const char *what, const string& name, const Value& model,
                   const bufferlist& real, size_t where)
{
  return what + (" " + show(name)) + ": " + show_difference(model.bl, real, where);
}

/// Find out which real key is which of those that the model had to name: the
/// name and the value must both fit, and all have to agree on what was made up.
string pair_keys(const ValueMap& model,
                 const std::map<string, string, std::less<>>& soft_keys,
                 const std::map<string, bufferlist>& real,
                 const vector<string>& found, const Slack& slack, Learned& learned)
{
  struct Guess { const string *name; string all, other; };
  vector<Guess> guesses;
  vector<string> reals;
  for (auto& [name, other_name] : soft_keys) {
    auto& v = *model.find(name)->second;
    guesses.push_back({&name, name + '\0' + v.bl.to_str(),
                       other_name + '\0' + (v.other ? *v.other : v.bl).to_str()});
  }
  for (auto& k : found) {
    reals.push_back(k + '\0' + real.at(k).to_str());
  }
  auto fits = [&] (size_t g, size_t k, Learned& l) {
    return same(guesses[g].all, &guesses[g].other, reals[k], slack, l);
  };
  const size_t n = found.size();
  auto in_order = learned;
  size_t k = 0;
  while (k < n && fits(k, k, in_order)) {
    ++k;
  }
  if (k == n) {
    learned = std::move(in_order);
    return {};
  }

  std::ostringstream ss;
  vector<vector<size_t>> possible(n);   // guesses for each key
  for (k = 0; k < n; ++k) {
    for (size_t g = 0; g < n; ++g) {
      auto l = learned;
      if (fits(g, k, l)) {
        possible[k].push_back(g);
      }
    }
    if (!possible[k].empty()) {
      continue;
    }
    // Say what is wrong with the one that is most like it
    size_t best = 0, least = SIZE_MAX;
    for (size_t g = 0; g < n; ++g) {
      Learned l;
      const size_t d = difference(guesses[g].all, reals[k]) +
        (same(*guesses[g].name, &soft_keys.find(*guesses[g].name)->second, found[k], slack, l)
         ? 0 : reals[k].size());
      if (d < least) {
        least = d;
        best = g;
      }
    }
    auto& v = *model.find(*guesses[best].name)->second;
    size_t where = 0;
    ss << "omap key " << show(found[k]) << " should not exist; the one most like it is "
       << show(*guesses[best].name);
    if (auto l = learned; !same(v.bl, v.other, real.at(found[k]), slack, l, &where)) {
      ss << ", with this value: " << show_difference(v.bl, real.at(found[k]), where);
    }
    return ss.str();
  }
  vector<size_t> order(n);
  std::iota(order.begin(), order.end(), 0);
  std::ranges::stable_sort(order, {}, [&] (size_t k) { return possible[k].size(); });
  vector<bool> used(n);
  int steps = 0;
  auto assign = [&] (auto& self, size_t i, const Learned& known) {
    if (i == n) {
      learned = known;
      return true;
    }
    for (size_t g : possible[order[i]]) {
      auto l = known;
      if (used[g] || ++steps > 100000 || !fits(g, order[i], l)) {
        continue;
      }
      used[g] = true;
      if (self(self, i + 1, l)) {
        return true;
      }
      used[g] = false;
    }
    return false;
  };
  if (!assign(assign, 0, learned)) {
    ss << "the omap keys that a class method named do not fit together:";
    for (size_t k = 0; k < std::min<size_t>(n, 20); ++k) {
      ss << "\n  " << show(found[k]) << " can be";
      for (size_t g : possible[k]) {
        ss << " " << show(*guesses[g].name);
      }
    }
  }
  return ss.str();
}

string compare_map(const ValueMap& model,
                   const std::map<string, string, std::less<>>& soft_keys,
                   const std::map<string, bufferlist>& real, const char *what,
                   const Slack& slack, Learned& learned)
{
  std::ostringstream ss;
  for (auto& [k, v] : model) {
    if (soft_keys.count(k)) {
      continue;
    }
    auto p = real.find(k);
    if (p == real.end()) {
      ss << what << " " << show(k) << " is missing";
      return ss.str();
    }
    size_t where;
    if (!same(v->bl, v->other, p->second, slack, learned, &where)) {
      return wrong_value(what, k, *v, p->second, where);
    }
  }
  vector<string> found;
  for (auto& [k, v] : real) {
    if (!model.count(k) || soft_keys.count(k)) {
      found.push_back(k);
    }
  }
  if (found.size() != soft_keys.size()) {
    if (soft_keys.empty()) {
      ss << what << " " << show(found.front()) << " should not exist";
      return ss.str();
    }
    ss << what << " has " << found.size()
       << " keys that a class method named, expected " << soft_keys.size() << ":";
    auto list = [&ss] (const auto& keys, auto name) {
      size_t n = 0;
      for (auto& k : keys) {
        if (++n > 20) {
          ss << "\n    ...";
          break;
        }
        ss << "\n    " << show(name(k));
      }
    };
    list(found, [] (auto& k) { return k; });
    ss << "\n  like these:";
    list(soft_keys, [] (auto& k) { return k.first; });
    return ss.str();
  }
  return found.empty() ? string() :
    pair_keys(model, soft_keys, real, found, slack, learned);
}

void adopt_map(Cow<ValueMap>& model, const std::map<string, bufferlist>& real)
{
  ValueMap all;
  for (auto& [k, v] : real) {
    auto p = model->find(k);
    all[k] = p != model->end() && !p->second->soft() && p->second->bl.contents_equal(v)
      ? p->second : make_value(v);
  }
  model.write() = std::move(all);
}

} // anonymous namespace

/// Compare with the reply to a LIST_SNAPS that nothing else ran with, and take
/// from it which clones have been trimmed
static string compare_snaps(World& state, const Record& list)
{
  string why;
  for (int trimmed = 0, steps = state.trim_steps(); trimmed <= steps; ++trimmed) {
    if (trimmed) {
      state.finish_trim(1);
    }
    const auto result = run_model(state, list.ops, list.env, 0, nullptr);
    Learned learned;
    const string bad = result.rc != list.rc
      ? "returned " + rc_name(list.rc) + ", expected " + rc_name(result.rc)
      : result.rc < 0 ? string()
      : compare_out(result.outs[0], list.outs[0], state, list.env, learned);
    if (bad.empty()) {
      state.trimming.clear();
      if (list.rc >= 0) {
        obj_list_snap_response_t reply;
        auto p = list.outs[0].cbegin();
        reply.decode(p);
        for (auto& c : reply.clones) {
          if (c.cloneid != CEPH_NOSNAP && !state.clones.count(c.cloneid)) {
            state.trimming.insert(c.cloneid);
          }
        }
      }
      return {};
    }
    if (why.empty()) {
      why = "list-snaps: " + bad;
    }
  }
  return why;
}

string compare(const Obj& model, const ObjContent& real, const AuditOptions& options,
               const Slack& slack, Learned& learned)
{
  std::ostringstream ss;
  if (!model.visible()) {
    if (real.rc != -ENOENT) {
      ss << "read returned " << rc_name(real.rc) << ", but the object is deleted";
    }
    return ss.str();
  }
  if (real.rc < 0) {
    ss << "read returned " << rc_name(real.rc);
    return ss.str();
  }
  if (model.version_guess ? real.version < model.user_version
      : real.version != model.user_version) {
    ss << "version " << real.version << ", expected " << model.user_version
       << (model.version_guess ? " or more" : "");
    return ss.str();
  }
  if (real.size != model.size) {
    ss << "size " << real.size << ", expected " << model.size;
    return ss.str();
  }
  if (options.mtime && real.mtime != model.mtime && !model.other_mtimes.count(real.mtime)) {
    ss << "mtime " << real.mtime << ", expected " << model.mtime;
    return ss.str();
  }
  if (real.data.length() != model.size) {
    ss << "read " << real.data.length() << " bytes of " << model.size;
    return ss.str();
  }
  const bufferlist data = model.data.read(0, model.size);
  std::optional<bufferlist> other;
  if (model.data.any_soft()) {
    Data d = model.data;
    d.replace_soft([] (const ValueRef& v) { return of_other_run(*v); });
    other = d.read(0, model.size, true);
  }
  size_t where;
  if (!same(data, other, real.data, slack, learned, &where,
            model.data.joined_times(0, model.size))) {
    ss << "data at " << where << ": " << show_difference(data, real.data, where);
    return ss.str();
  }
  if (auto bad = compare_map(*model.xattrs, {}, real.xattrs, "xattr", slack, learned);
      !bad.empty()) {
    return bad;
  }
  if (!options.omap) {
    return {};
  }
  if (model.omap_header) {
    auto& h = *model.omap_header;
    if (!same(h.bl, h.other, real.omap_header, slack, learned, &where)) {
      return "omap header: " + show_difference(h.bl, real.omap_header, where);
    }
  } else if (real.omap_header.length()) {
    ss << "omap header of " << real.omap_header.length() << " bytes, expected none";
    return ss.str();
  }
  return compare_map(*model.omap, model.soft_keys, real.omap, "omap key", slack, learned);
}

void adopt(Obj& model, const ObjContent& real, const AuditOptions& options)
{
  if (!model.visible()) {
    return;
  }
  model.user_version = real.version;
  model.version_guess = false;
  if (options.mtime) {
    model.mtime = real.mtime;
    model.other_mtimes.clear();
  }
  if (!model.any_soft()) {
    return;
  }
  model.data.adopt(real.data);
  adopt_map(model.xattrs, real.xattrs);
  if (options.omap) {
    if (model.omap_header && model.omap_header->soft()) {
      model.omap_header = make_value(real.omap_header);
    }
    adopt_map(model.omap, real.omap);
    model.soft_keys.clear();
  }
}

string Audit::compare(const World& model) const
{
  Learned learned;
  return compare(model, learned);
}

string Audit::compare(const World& model, Learned& learned) const
{
  World w = model;
  if (auto why = compare_snaps(w, snaps); !why.empty()) {
    return ": " + why;
  }
  static const Obj none;
  for (auto& [snap, real] : content) {
    const Obj *obj = snap == CEPH_NOSNAP ? &w.head : w.at_snap(snap);
    auto why = client_ops::compare(obj ? *obj : none, real, options, w.slack, learned);
    if (!why.empty()) {
      return (snap == CEPH_NOSNAP ? "" : " at snapshot " + std::to_string(snap)) +
        ": " + why;
    }
  }
  return {};
}

void Audit::adopt(World& model) const
{
  if (!model.asked.empty()) {
    Learned learned;
    compare(model, learned);
    model.learn_clock(learned);
    model.asked.clear();
  }
  compare_snaps(model, snaps);
  for (auto& [snap, real] : content) {
    if (snap == CEPH_NOSNAP) {
      client_ops::adopt(model.head, real, options);
      continue;
    }
    for (auto& [clone, of] : model.ss.clone_snaps) {
      if (std::ranges::find(of, snap) != of.end()) {
        client_ops::adopt(*model.clones.at(clone), real, options);
      }
    }
  }
  ceph_assert(!model.any_soft());
  model.soft = false;
  model.slack = {};
  model.version = std::max(model.version, model.head.user_version);
}

} // namespace client_ops
