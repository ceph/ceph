// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <cstdlib>
#include <deque>
#include <functional>
#include <initializer_list>
#include <iostream>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <string>

#include <boost/statechart/event_base.hpp>
#include <fmt/format.h>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "common/hobject.h"
#include "crimson/osd/backfill_state.h"
#include "osd/recovery_types.h"


// The sole purpose is to convert from the string representation.
// An alternative approach could use boost::range in FakeStore's
// constructor.
struct improved_hobject_t : hobject_t {
  improved_hobject_t(const char parsable_name[]) {
    this->parse(parsable_name);
  }
  improved_hobject_t(const hobject_t& obj)
    : hobject_t(obj) {
  }
  bool operator==(const improved_hobject_t& rhs) const {
    return static_cast<const hobject_t&>(*this) == \
           static_cast<const hobject_t&>(rhs);
  }
};


struct FakeStore {
  using objs_t = std::map<improved_hobject_t, eversion_t>;

  objs_t objs;

  void push(const hobject_t& obj, eversion_t version) {
    objs[obj] = version;
  }

  void drop(const hobject_t& obj, const eversion_t version) {
    auto it = objs.find(obj);
    ceph_assert(it != std::end(objs));
    ceph_assert(it->second == version);
    objs.erase(it);
  }

  static constexpr auto no_limit = std::numeric_limits<std::uint64_t>::max();

  template <class Func>
  hobject_t list(const hobject_t& start,
                 Func&& per_entry,
                 std::uint64_t max = no_limit) const {
    auto it = objs.lower_bound(start);
    for (;
         it != std::end(objs) && max > 0;
         ++it, --max) {
      per_entry(*it);
    }
    return it != std::end(objs) ? static_cast<const hobject_t&>(it->first)
                                : hobject_t::get_max();
  }

  // Permit rhs (reference) objects to be the same version or 1 version older
  bool looks_like(const FakeStore& rhs) const {
    if (std::size(objs) != std::size(rhs.objs)) {
      return false;
    }
    for (auto &[obj, version] : objs) {
      if (!rhs.objs.contains(obj)) {
	return false;
      }
      auto version_r = rhs.objs.at(obj);
      if ((version.epoch != version_r.epoch) ||
	  ((version.version != version_r.version) &&
	   (version.version != version_r.version + 1)))
      {
	return false;
      }
    }
    return true;
  }

  bool operator==(const FakeStore& rhs) const {
    return std::size(objs) == std::size(rhs.objs) && \
           std::equal(std::begin(objs), std::end(objs), std::begin(rhs.objs));
  }

  bool operator!=(const FakeStore& rhs) const {
    return !(*this == rhs);
  }
};


// what an object adds to the stats of a PG that has it
constexpr int64_t object_bytes = 100;
static object_stat_sum_t stats_of(const hobject_t& obj) {
  object_stat_sum_t stats;
  stats.num_objects = 1;
  stats.num_object_clones = obj.is_snap();
  stats.num_bytes = object_bytes;
  return stats;
}

struct FakeReplica {
  FakeStore store;
  hobject_t last_backfill;
  // what the primary knows about this target: PeeringState::peer_info
  object_stat_sum_t stats;

  FakeReplica(FakeStore&& store)
    : store(std::move(store)) {
  }
};

// PGLog::trim() needs a CephContext, this does not
struct FakePGLog : PGLog {
  FakePGLog() : PGLog(nullptr) {
  }

  void trim_to(const eversion_t& version) {
    IndexedLog rest;
    for (const auto& e : log.log) {
      if (e.version > version) {
        rest.add(e);
      }
    }
    log = rest;
  }
};

struct FakePrimary {
  FakeStore store;
  eversion_t last_update;
  eversion_t projected_last_update;
  eversion_t log_tail;
  FakePGLog pg_log;
  pg_pool_t pool;
  PGLog::IndexedLog projected_log;

  FakePrimary(FakeStore&& store)
    : store(std::move(store)) {
  }
};

class BackfillFixture : public crimson::osd::BackfillState::BackfillListener {
  friend class BackfillFixtureBuilder;

  FakePrimary backfill_source;
  std::map<pg_shard_t, FakeReplica> backfill_targets;
  std::map<pg_shard_t,
           std::vector<std::pair<hobject_t, eversion_t>>> enqueued_drops;
  std::deque<
    boost::intrusive_ptr<
      const boost::statechart::event_base>> events_to_dispatch;
  // how many times budget_available() returns true before it returns false
  // until the backfill asks for a retry. Always true if not set.
  mutable std::optional<std::size_t> budget;
  // enqueue_drop() refuses to remove this one
  std::optional<hobject_t> kept_object;
  // how many objects a scan of a replica returns at most
  std::uint64_t replica_scan_max = FakeStore::no_limit;
  std::size_t primary_scans = 0;
  // as sent to the targets. The facade does not know it.
  hobject_t last_backfill;
  crimson::osd::BackfillState backfill_state;

  BackfillFixture(FakePrimary&& backfill_source,
                  std::map<pg_shard_t, FakeReplica>&& backfill_targets);

  template <class EventT>
  void schedule_event(const EventT& event) {
    events_to_dispatch.emplace_back(event.intrusive_from_this());
  }

  template <class EventT>
  void schedule_event_immediate(const EventT& event) {
    events_to_dispatch.emplace_front(event.intrusive_from_this());
  }

  // BackfillListener {
  void request_replica_scan(
    const pg_shard_t& target,
    const hobject_t& begin,
    const hobject_t& end) override;

  void request_primary_scan(
    const hobject_t& begin) override;

  void enqueue_push(
    const hobject_t& obj,
    const eversion_t& v,
    const std::vector<pg_shard_t> &peers) override;

  bool enqueue_drop(
    const pg_shard_t& target,
    const hobject_t& obj,
    const eversion_t& v) override;

  void maybe_flush() override;

  void update_peers_last_backfill(
    const hobject_t& new_last_backfill) override;

  bool budget_available() const override;
  void request_budget_retry() override;

public:
  MOCK_METHOD(void, backfilled, (), (override));
  // }

  void next_round(std::size_t how_many=1) {
    ceph_assert(events_to_dispatch.size() >= how_many);
    while (how_many-- > 0) {
      backfill_state.process_event(std::move(events_to_dispatch.front()));
      events_to_dispatch.pop_front();
    }
  }

  template <class EventT>
  void next_round2() {
    ceph_assert(events_to_dispatch.size());
    // workaround for Clang's `-Wpotentially-evaluated-expression`. See:
    //   * https://gitlab.cern.ch/gaudi/Gaudi/-/merge_requests/970
    //   * https://stackoverflow.com/q/46494928
    const auto& front_event = *events_to_dispatch.front();
    ceph_assert(typeid(front_event) == typeid(EventT));
    backfill_state.process_event(std::move(events_to_dispatch.front()));
    events_to_dispatch.pop_front();
  }

  template <class EventT>
  bool next_is() const {
    if (events_to_dispatch.empty()) {
      return false;
    }
    const auto& front_event = *events_to_dispatch.front();
    return typeid(front_event) == typeid(EventT);
  }

  // the next event never comes
  template <class EventT>
  void lose_event() {
    ceph_assert(events_to_dispatch.size());
    const auto& front_event = *events_to_dispatch.front();
    ceph_assert(typeid(front_event) == typeid(EventT));
    events_to_dispatch.pop_front();
  }

  // the next event comes after those that are scheduled behind it
  template <class EventT>
  void delay_event() {
    ceph_assert(next_is<EventT>());
    auto event = std::move(events_to_dispatch.front());
    events_to_dispatch.pop_front();
    events_to_dispatch.push_back(std::move(event));
  }

  void limit_budget(std::size_t checks) {
    budget = checks;
  }

  void keep_object(const hobject_t& obj) {
    kept_object = obj;
  }

  void limit_replica_scan(std::uint64_t max) {
    replica_scan_max = max;
  }

  // how many scans of the primary were requested so far
  std::size_t count_primary_scans() const {
    return primary_scans;
  }

  // A client creates an object that backfill has not come to yet, so the
  // targets do not get it. The log is trimmed up to there.
  void create_and_trim_log(const hobject_t& obj, eversion_t version) {
    backfill_source.store.push(obj, version);
    backfill_source.last_update = version;
    backfill_source.projected_last_update = version;
    backfill_source.log_tail = version;
  }

  // A client creates, changes or deletes an object that backfill has not come
  // to yet. The entry is in the projected log only.
  void submit_write(const improved_hobject_t& obj,
                    eversion_t version,
                    bool is_delete = false) {
    if (is_delete) {
      backfill_source.store.objs.erase(obj);
    } else {
      backfill_source.store.push(obj, version);
    }
    pg_log_entry_t e;
    e.op = is_delete ? pg_log_entry_t::DELETE : pg_log_entry_t::MODIFY;
    e.soid = obj;
    e.version = version;
    backfill_source.projected_log.add(e);
    backfill_source.projected_last_update = version;
  }

  void trim_log(const eversion_t& trim_to) {
    backfill_source.pg_log.trim_to(trim_to);
    backfill_source.log_tail = trim_to;
  }

  // The writes are logged, and the log is trimmed: see PG::log_operation()
  void log_writes(eversion_t trim_to) {
    backfill_state.on_log_trim(trim_to);
    for (const auto& e : backfill_source.projected_log.log) {
      backfill_source.pg_log.add(e);
      backfill_source.last_update = e.version;
    }
    backfill_source.projected_log = PGLog::IndexedLog();
    trim_log(trim_to);
  }

  // As before, but the log is so short that the entry is trimmed already.
  void write_with_short_log(const improved_hobject_t& obj,
                            eversion_t version,
                            bool is_delete = false) {
    submit_write(obj, version, is_delete);
    log_writes(version);
  }

  // A client write to an object that the targets have already, or that is
  // being pushed: see PG::apply_stats()
  void apply_stats(const hobject_t& obj, const object_stat_sum_t& delta) {
    if (obj <= last_backfill) {
      for (auto& [ _, bt ] : backfill_targets) {
        bt.stats.add(delta);
      }
    } else {
      backfill_state.apply_stats(obj, delta);
    }
  }

  const object_stat_sum_t& get_target_stats(const pg_shard_t& target) const {
    return backfill_targets.at(target).stats;
  }

  // Do the stats of all targets have each object of the primary once?
  bool all_targets_count_all_objects() const {
    object_stat_sum_t expected;
    for (const auto& [obj, _] : backfill_source.store.objs) {
      expected.add(stats_of(obj));
    }
    return std::all_of(
      std::begin(backfill_targets), std::end(backfill_targets),
      [&expected] (const auto& kv) {
        const auto& stats = kv.second.stats;
        return stats.num_objects == expected.num_objects &&
               stats.num_object_clones == expected.num_object_clones;
      });
  }

  bool last_backfill_is_before(const hobject_t& obj) const {
    return last_backfill < obj;
  }

  // The primary makes an entry that does not come from a write. It raises the
  // version, but is in no log yet: see PG::submit_log_entries()
  pg_log_entry_t submit_entry(int op,
                              const improved_hobject_t& obj,
                              eversion_t version) {
    pg_log_entry_t e;
    e.op = op;
    e.soid = obj;
    e.version = version;
    backfill_source.projected_last_update = version;
    if (op == pg_log_entry_t::LOST_DELETE) {
      backfill_state.expect_lost_delete(obj);
    }
    return e;
  }

  // The entry is logged, and the log is trimmed: see PG::log_error_locally()
  void log_entry(const pg_log_entry_t& e, eversion_t trim_to) {
    backfill_state.on_log_trim(trim_to);
    if (e.is_delete()) {
      backfill_source.store.objs.erase(e.soid);
    }
    backfill_source.pg_log.add(e);
    backfill_source.last_update = e.version;
    trim_log(trim_to);
    if (e.op == pg_log_entry_t::LOST_DELETE) {
      backfill_state.on_lost_delete_logged(e.soid, e.version);
    }
  }

  bool has_next_round() const {
    return !events_to_dispatch.empty();
  }

  void next_till_done() {
    while (!events_to_dispatch.empty()) {
      next_round();
    }
  }

  bool target_store_is(const pg_shard_t& target,
                       const FakeStore& reference) const {
    return backfill_targets.at(target).store == reference;
  }

  bool all_stores_look_like(const FakeStore& reference) const {
    const bool all_replica_match = std::all_of(
      std::begin(backfill_targets), std::end(backfill_targets),
      [&reference] (const auto kv) {
        return kv.second.store.looks_like(reference);
      });
    return backfill_source.store == reference && all_replica_match;
  }

  struct PeeringFacade;
  struct PGFacade;

  void cancel() {
    schedule_event_immediate(crimson::osd::BackfillState::SuspendBackfill{});
  }

  void resume() {
    schedule_event_immediate(crimson::osd::BackfillState::Triggered{});
  }
};

struct BackfillFixture::PeeringFacade
  : public crimson::osd::BackfillState::PeeringFacade {
  FakePrimary& backfill_source;
  std::map<pg_shard_t, FakeReplica>& backfill_targets;
  // sorry, this is duplicative but that's the interface
  std::set<pg_shard_t> backfill_targets_as_set;

  PeeringFacade(FakePrimary& backfill_source,
                std::map<pg_shard_t, FakeReplica>& backfill_targets)
    : backfill_source(backfill_source),
      backfill_targets(backfill_targets) {
    std::transform(
      std::begin(backfill_targets), std::end(backfill_targets),
      std::inserter(backfill_targets_as_set, std::end(backfill_targets_as_set)),
      [](auto pair) {
        return pair.first;
      });
  }

  hobject_t earliest_backfill() const override {
    hobject_t e = hobject_t::get_max();
    for (const auto& kv : backfill_targets) {
      e = std::min(kv.second.last_backfill, e);
    }
    return e;
  }
  const std::set<pg_shard_t>& get_backfill_targets() const override {
    return backfill_targets_as_set;
  }
  const hobject_t& get_peer_last_backfill(pg_shard_t peer) const override {
    return backfill_targets.at(peer).last_backfill;
  }
  eversion_t get_pg_committed_to() const override {
    return backfill_source.last_update;
  }
  const eversion_t& get_log_tail() const override {
    return backfill_source.log_tail;
  }

  const pg_pool_t& get_pool() const override {
    return backfill_source.pool;
  }

  void scan_log_after(eversion_t v, scan_log_func_t f) const override {
    backfill_source.pg_log.get_log().scan_log_after(v, std::move(f));
  }

  bool is_backfill_target(pg_shard_t peer) const override {
    return backfill_targets.count(peer) == 1;
  }
  void update_complete_backfill_object_stats(const hobject_t &hoid,
                                             const pg_stat_t &stats) override {
    for (auto& [ _, bt ] : backfill_targets) {
      if (hoid > bt.last_backfill) {
        bt.stats.add(stats.stats.sum);
      }
    }
  }
  void prepare_backfill_for_missing(
    const hobject_t &soid,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers) override {}
  bool is_backfilling() const override {
    return true;
  }
};

struct BackfillFixture::PGFacade : public crimson::osd::BackfillState::PGFacade {
  FakePrimary& backfill_source;

  PGFacade(FakePrimary& backfill_source)
    : backfill_source(backfill_source) {
  }

  const eversion_t& get_projected_last_update() const override {
    return backfill_source.projected_last_update;
  }

  const PGLog::IndexedLog& get_projected_log() const override {
    return backfill_source.projected_log;
  }

  std::ostream &print(std::ostream &out) const override {
    return out << "FakePGFacade";
  }
};

BackfillFixture::BackfillFixture(
  FakePrimary&& backfill_source,
  std::map<pg_shard_t, FakeReplica>&& backfill_targets)
  : backfill_source(std::move(backfill_source)),
    backfill_targets(std::move(backfill_targets)),
    backfill_state(*this,
                   std::make_unique<PeeringFacade>(this->backfill_source,
                                                   this->backfill_targets),
                   std::make_unique<PGFacade>(this->backfill_source))
{
  seastar::global_logger_registry().set_all_loggers_level(
    seastar::log_level::debug
  );
  backfill_state.process_event(crimson::osd::BackfillState::Triggered{}.intrusive_from_this());
}

void BackfillFixture::request_replica_scan(
  const pg_shard_t& target,
  const hobject_t& begin,
  const hobject_t& end)
{
  ReplicaBackfillInterval bi;
  bi.end = backfill_targets.at(target).store.list(begin, [&bi](auto kv) {
    bi.objects.insert(std::move(kv));
  }, replica_scan_max);
  bi.begin = begin;
  bi.version = backfill_source.last_update;

  schedule_event(crimson::osd::BackfillState::ReplicaScanned{ target, std::move(bi) });
}

void BackfillFixture::request_primary_scan(
  const hobject_t& begin)
{
  ++primary_scans;
  PrimaryBackfillInterval bi;
  bi.end = backfill_source.store.list(begin, [&bi](auto kv) {
    auto && [hoid,version] = kv;
    eversion_t version_zero;
    eversion_t version_next = eversion_t(version.epoch, version.version + 1);
    switch (std::rand() % 4) {
    case 0:
      // All shards at same version (Replica, EC, optimized EC after full-stripe write)
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t::NO_SHARD, version)));
      break;
    case 1:
      // Optimized EC partial write - Shard 3 at an earlier version
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t(3), version_zero)));
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t::NO_SHARD, version)));
      break;
    case 2:
      // Optimized EC partial write - Shard 1 and 2 at an earlier version
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t::NO_SHARD, version_next)));
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t(1), version)));
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t(2), version)));
      break;
    case 3:
      // Optimized EC partial write - Shard 1, 2 and 3 at different earlier versions
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t::NO_SHARD, version_next)));
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t(1), version)));
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t(2), version)));
      bi.objects.insert(std::make_pair(hoid, std::make_pair(shard_id_t(3), version_zero)));
      break;
    }
  });
  bi.begin = begin;
  bi.version = backfill_source.last_update;

  schedule_event(crimson::osd::BackfillState::PrimaryScanned{ std::move(bi) });
}

void BackfillFixture::enqueue_push(
  const hobject_t& obj,
  const eversion_t& v,
  const std::vector<pg_shard_t> &)
{
  // The push of an object that has been deleted removes it from the targets,
  // see PGRecovery::push_for_backfill()
  const bool exists = backfill_source.store.objs.contains(obj);
  for (auto& [ _, bt ] : backfill_targets) {
    if (exists) {
      bt.store.push(obj, v);
    } else {
      bt.store.objs.erase(obj);
    }
  }
  schedule_event(crimson::osd::BackfillState::ObjectPushed{
    obj, exists ? stats_of(obj) : object_stat_sum_t{} });
}

bool BackfillFixture::enqueue_drop(
  const pg_shard_t& target,
  const hobject_t& obj,
  const eversion_t& v)
{
  if (kept_object && obj == *kept_object) {
    return false;
  }
  enqueued_drops[target].emplace_back(obj, v);
  return true;
}

void BackfillFixture::maybe_flush()
{
  for (const auto& [target, versioned_objs] : enqueued_drops) {
    for (const auto& [obj, v] : versioned_objs) {
      backfill_targets.at(target).store.drop(obj, v);
    }
  }
  enqueued_drops.clear();
}

void BackfillFixture::update_peers_last_backfill(
  const hobject_t& new_last_backfill)
{
  last_backfill = std::max(last_backfill, new_last_backfill);
  if (new_last_backfill.is_max()) {
    schedule_event(crimson::osd::BackfillState::RequestDone{});
  }
}

bool BackfillFixture::budget_available() const
{
  if (!budget) {
    return true;
  }
  if (*budget == 0) {
    return false;
  }
  --*budget;
  return true;
}

void BackfillFixture::request_budget_retry()
{
  // BudgetBlocked must only be entered when there is no budget
  ceph_assert(budget && *budget == 0);
  budget.reset();
  schedule_event(crimson::osd::BackfillState::BudgetAvailable{});
}

struct BackfillFixtureBuilder {
  FakeStore backfill_source;
  std::map<pg_shard_t, FakeReplica> backfill_targets;

  static BackfillFixtureBuilder add_source(FakeStore::objs_t objs) {
    BackfillFixtureBuilder bfb;
    bfb.backfill_source = FakeStore{ std::move(objs) };
    return bfb;
  }

  BackfillFixtureBuilder&& add_target(FakeStore::objs_t objs) && {
    const auto new_osd_num = std::size(backfill_targets);
    return std::move(*this).add_target_on_shard(
      shard_id_t(1 + new_osd_num), std::move(objs));
  }

  BackfillFixtureBuilder&& add_target_on_shard(shard_id_t shard,
                                               FakeStore::objs_t objs) && {
    const auto new_osd_num = std::size(backfill_targets);
    const auto [ _, inserted ] = backfill_targets.emplace(
      pg_shard_t(new_osd_num, shard),
      FakeReplica{ FakeStore{std::move(objs)} });
    ceph_assert(inserted);
    return std::move(*this);
  }

  // for the target that was added last
  BackfillFixtureBuilder&& set_last_backfill(const hobject_t& obj) && {
    std::prev(std::end(backfill_targets))->second.last_backfill = obj;
    return std::move(*this);
  }

  // to set the primary's pool, versions and logs
  BackfillFixtureBuilder&& set_up_primary(
    std::function<void(FakePrimary&)> set_up) && {
    set_up_source = std::move(set_up);
    return std::move(*this);
  }

  BackfillFixture get_result() && {
    FakePrimary primary{ std::move(backfill_source) };
    if (set_up_source) {
      set_up_source(primary);
    }
    return BackfillFixture{ std::move(primary),
                            std::move(backfill_targets) };
  }

private:
  std::function<void(FakePrimary&)> set_up_source;
};

// The straightest case: single primary, single replica. All have the same
// content in their object stores, so the entire backfill boils into just
// `request_primary_scan()` and `request_replica_scan()`.
TEST(backfill, same_primary_same_replica)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    reference_store.objs
  ).get_result();

  cluster_fixture.next_round();
  cluster_fixture.next_round();
  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round();
  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, one_empty_replica)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing */ }
  ).get_result();

  cluster_fixture.next_round();
  cluster_fixture.next_round();
  cluster_fixture.next_round(2);
  cluster_fixture.next_round();
  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round();
  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, one_same_one_empty_replica)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    reference_store.objs
  ).add_target(
    { /* nothing 2 */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, two_empty_replicas)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing 1 */ }
  ).add_target(
    { /* nothing 2 */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, one_behind_one_empty_replica)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {8, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 250} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 247} },
    //"1:0256710c:::rbd_data.1018ac3e755.00000000000000b1:head", deleted
  }};
  const auto behind_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {8, 234} },
    //"1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"  missing
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {8, 165} },
    { "1:0256710c:::rbd_data.1018ac3e755.00000000000000b1:head", {8, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing 1 */ }
  ).add_target(
    behind_store.objs
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// Neither the primary nor the replica can read the object info of its copy.
// That is no reason to take the copies for the same.
TEST(backfill, one_object_damaged_everywhere)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", eversion_t{} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    reference_store.objs
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  // the only one
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::RequestDone>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// The budget runs out when the backfill has removed an object from the
// replica but has not pushed anything yet, so there is no push to wait for.
TEST(backfill, no_budget_after_drop)
{
  const auto reference_store = FakeStore{ {
    //"1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", deleted
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  const auto behind_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {8, 234} },
    //"1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"  missing
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    behind_store.objs
  ).get_result();

  // one for the scan of the replica, one for the removal
  cluster_fixture.limit_budget(2);
  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::BudgetAvailable>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// The replica has to keep an object that the primary does not list, see
// PGRecovery::enqueue_drop(). last_backfill does not pass it before a later
// object is done, and the backfill does not wait for it.
TEST(backfill, kept_object_is_not_done)
{
  const improved_hobject_t kept{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"};
  auto cluster_fixture = BackfillFixtureBuilder::add_source({
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }).add_target({
    { kept, {8, 196} },
  }).get_result();

  cluster_fixture.keep_object(kept);
  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  // of the first object. The other one is still on its way.
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  EXPECT_TRUE(cluster_fixture.last_backfill_is_before(kept));
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  EXPECT_FALSE(cluster_fixture.last_backfill_is_before(kept));
  cluster_fixture.next_till_done();
}

// The replica has more objects behind the last one of the primary than one
// scan returns. All of them are to be removed, and nothing is pushed.
TEST(backfill, removals_in_more_than_one_scan)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    //"1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", deleted
    //"1:0256710c:::rbd_data.1018ac3e755.00000000000000b1:head", deleted
  }};
  const auto behind_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {8, 165} },
    { "1:0256710c:::rbd_data.1018ac3e755.00000000000000b1:head", {8, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    behind_store.objs
  ).get_result();

  cluster_fixture.limit_replica_scan(3);
  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// While the last objects are pushed, a client creates one behind them, and the
// log does not go back to the scan of the primary any more. It is scanned
// again, and the last push completes before the result is there.
TEST(backfill, created_and_log_trimmed_during_last_pushes)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 300} },
  }};
  const auto earlier_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    //"1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head"  not yet
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    earlier_store.objs
  ).add_target(
    { /* nothing */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.create_and_trim_log(
    improved_hobject_t{
      "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head"},
    eversion_t{10, 300});
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::RequestDone>();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// Clients write all the time, and the log never goes back to the start of the
// scan of the primary. One scan has to do nevertheless, or the backfill would
// scan for ever. The scan does not see what is written after its start.
TEST(backfill, log_trimmed_during_primaryscan)
{
  const improved_hobject_t kept{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const improved_hobject_t changed{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"};
  const improved_hobject_t deleted{
    "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head"};
  const improved_hobject_t created{
    "1:0256710c:::rbd_data.1018ac3e755.00000000000000b1:head"};
  const improved_hobject_t created_later{
    "1:03a1b2c4:::rbd_data.1018ac3e755.00000000000000c7:head"};
  const improved_hobject_t created_last{
    "1:04a1b2c4:::rbd_data.1018ac3e755.00000000000000c8:head"};
  const auto earlier_store = FakeStore{ {
    { kept, {10, 234} },
    { changed, {10, 196} },
    { deleted, {10, 169} },
  }};
  const auto reference_store = FakeStore{ {
    { kept, {10, 234} },
    { changed, {10, 300} },
    { created, {10, 302} },
    { created_later, {10, 303} },
    { created_last, {10, 304} },
  }};
  // The target has all that is there when the backfill starts.
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    earlier_store.objs
  ).add_target(
    earlier_store.objs
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  // the primary is being scanned
  cluster_fixture.write_with_short_log(changed, {10, 300});
  cluster_fixture.write_with_short_log(deleted, {10, 301}, true);
  cluster_fixture.write_with_short_log(created, {10, 302});
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  // the target is being scanned
  cluster_fixture.write_with_short_log(created_later, {10, 303});
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  // the last objects of the list are being pushed
  cluster_fixture.write_with_short_log(created_last, {10, 304});
  while (cluster_fixture.next_is<crimson::osd::BackfillState::ObjectPushed>()) {
    cluster_fixture.next_round();
  }
  // no other scan was needed
  cluster_fixture.next_round2<crimson::osd::BackfillState::RequestDone>();
  cluster_fixture.next_till_done();

  EXPECT_EQ(cluster_fixture.count_primary_scans(), 1u);
  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// Clients create more objects than one scan returns (osd_backfill_scan_max is
// 512 by default). They come after all that store has.
static void create_many_with_short_log(BackfillFixture& cluster_fixture,
                                       FakeStore& store)
{
  for (unsigned i = 0; i < 600; ++i) {
    const improved_hobject_t created{
      fmt::format("1:{:08x}:::created.{}:head", 0x10000000 + i, i).c_str()};
    const eversion_t version{10, 300 + i};
    cluster_fixture.write_with_short_log(created, version);
    store.push(created, version);
  }
}

// A suspended backfill does not keep its list up to date. It scans the primary
// again when it is resumed, but only once.
TEST(backfill, log_trimmed_while_suspended)
{
  auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  create_many_with_short_log(cluster_fixture, reference_store);
  EXPECT_EQ(cluster_fixture.count_primary_scans(), 1u);
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  EXPECT_EQ(cluster_fixture.count_primary_scans(), 2u);
  cluster_fixture.next_till_done();

  EXPECT_EQ(cluster_fixture.count_primary_scans(), 2u);
  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// As before, but a push is still in flight when the backfill is resumed, so it
// goes on waiting. What is written then must not make the list look current.
TEST(backfill, log_trimmed_while_suspended_and_after_resume)
{
  const improved_hobject_t created_last{
    "1:20000000:::rbd_data.1018ac3e755.00000000000000c8:head"};
  auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  create_many_with_short_log(cluster_fixture, reference_store);
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  cluster_fixture.write_with_short_log(created_last, {10, 1000});
  reference_store.push(created_last, {10, 1000});
  EXPECT_EQ(cluster_fixture.count_primary_scans(), 1u);
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  EXPECT_EQ(cluster_fixture.count_primary_scans(), 2u);
  cluster_fixture.next_till_done();

  EXPECT_EQ(cluster_fixture.count_primary_scans(), 2u);
  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// A scan goes on while the backfill is suspended. Its result can be used.
TEST(backfill, log_trimmed_while_suspended_during_primaryscan)
{
  const improved_hobject_t created{
    "1:0256710c:::rbd_data.1018ac3e755.00000000000000b1:head"};
  auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  cluster_fixture.write_with_short_log(created, {10, 300});
  reference_store.push(created, {10, 300});
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  cluster_fixture.next_till_done();

  EXPECT_EQ(cluster_fixture.count_primary_scans(), 1u);
  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// The entry that marks an unfound object as lost and deleted has a version
// before it is in a log. A list that is brought up to date in between must not
// count as current, or the object would stay on it.
static void test_lost_delete_not_logged_yet(bool empty_log)
{
  const improved_hobject_t changed{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const improved_hobject_t lost{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"};
  const auto earlier_store = FakeStore{ {
    { changed, {10, 234} },
    { lost, {10, 196} },
  }};
  auto reference_store = FakeStore{ {
    { changed, {10, 234} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    earlier_store.objs
  ).add_target(
    earlier_store.objs
  ).set_up_primary([](FakePrimary& primary) {
    primary.last_update = {10, 298};
    primary.projected_last_update = {10, 298};
    primary.log_tail = {10, 298};
  }).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  if (!empty_log) {
    cluster_fixture.submit_write(changed, {10, 299});
    cluster_fixture.log_writes({10, 298});
    reference_store.push(changed, {10, 299});
  }
  const auto entry = cluster_fixture.submit_entry(
    pg_log_entry_t::LOST_DELETE, lost, {10, 300});
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.log_entry(entry, {10, 298});
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_till_done();

  EXPECT_EQ(cluster_fixture.count_primary_scans(), 1u);
  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, lost_delete_not_logged_yet)
{
  test_lost_delete_not_logged_yet(false);
}

// as after a split
TEST(backfill, lost_delete_not_logged_yet_and_empty_log)
{
  test_lost_delete_not_logged_yet(true);
}

// The backfill comes to the lost object before the entry is logged, and finds
// that the target has the version that the primary misses.
TEST(backfill, lost_delete_logged_after_enqueuing)
{
  const improved_hobject_t kept{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const improved_hobject_t lost{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"};
  const auto earlier_store = FakeStore{ {
    { kept, {10, 234} },
    { lost, {10, 196} },
  }};
  const auto reference_store = FakeStore{ {
    { kept, {10, 234} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    earlier_store.objs
  ).add_target(
    earlier_store.objs
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  const auto entry = cluster_fixture.submit_entry(
    pg_log_entry_t::LOST_DELETE, lost, {10, 300});
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  // the backfill has to wait
  EXPECT_FALSE(cluster_fixture.has_next_round());
  EXPECT_TRUE(cluster_fixture.last_backfill_is_before(lost));
  cluster_fixture.log_entry(entry, {});
  EXPECT_TRUE(cluster_fixture.last_backfill_is_before(lost));
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// The backfill has been past the lost object before anybody gave it up, but
// the push of an earlier object is still in flight.
TEST(backfill, lost_delete_behind_push_in_flight)
{
  const improved_hobject_t pushed{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const improved_hobject_t lost{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"};
  const auto reference_store = FakeStore{ {
    { pushed, {10, 234} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    { { pushed, {10, 234} }, { lost, {10, 196} } }
  ).add_target(
    { { lost, {10, 196} } }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  const auto entry = cluster_fixture.submit_entry(
    pg_log_entry_t::LOST_DELETE, lost, {10, 300});
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  EXPECT_FALSE(cluster_fixture.has_next_round());
  EXPECT_TRUE(cluster_fixture.last_backfill_is_before(lost));
  cluster_fixture.log_entry(entry, {});
  EXPECT_TRUE(cluster_fixture.last_backfill_is_before(lost));
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// The same, but no push is in flight, and the backfill has no budget to start
// one. The push that deletes the lost object does not wait for that budget, so
// it can end first.
TEST(backfill, lost_delete_while_there_is_no_budget)
{
  const improved_hobject_t removed{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const improved_hobject_t lost{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"};
  const improved_hobject_t pushed{
    "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head"};
  const auto reference_store = FakeStore{ {
    { pushed, {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    { { lost, {10, 196} }, { pushed, {10, 169} } }
  ).add_target(
    { { removed, {8, 234} }, { lost, {10, 196} } }
  ).get_result();

  // one for the scan of the replica, one for the removal, and one for the
  // lost object, which the replica has
  cluster_fixture.limit_budget(3);
  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  ASSERT_TRUE(
    cluster_fixture.next_is<crimson::osd::BackfillState::BudgetAvailable>());
  const auto entry = cluster_fixture.submit_entry(
    pg_log_entry_t::LOST_DELETE, lost, {10, 300});
  cluster_fixture.log_entry(entry, {});
  cluster_fixture.delay_event<crimson::osd::BackfillState::BudgetAvailable>();
  EXPECT_TRUE(cluster_fixture.last_backfill_is_before(lost));
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  EXPECT_FALSE(cluster_fixture.last_backfill_is_before(lost));
  cluster_fixture.next_round2<crimson::osd::BackfillState::BudgetAvailable>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// Entries of failed writes change no object. The list is not too old if the
// log is trimmed up to one of them.
TEST(backfill, log_trimmed_to_error)
{
  const improved_hobject_t obj{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"};
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { obj, {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing */ }
  ).set_up_primary([](FakePrimary& primary) {
    primary.last_update = {10, 299};
    primary.projected_last_update = {10, 299};
    primary.log_tail = {10, 299};
  }).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  // If each error led to another scan, there would be no end.
  for (version_t v = 300;
       cluster_fixture.has_next_round() && v < 400;
       v += 2) {
    const auto first = cluster_fixture.submit_entry(
      pg_log_entry_t::ERROR, obj, {10, v});
    cluster_fixture.next_round();
    cluster_fixture.log_entry(first, {10, v - 1});
    const auto second = cluster_fixture.submit_entry(
      pg_log_entry_t::ERROR, obj, {10, v + 1});
    cluster_fixture.log_entry(second, {10, v});
  }

  EXPECT_FALSE(cluster_fixture.has_next_round());
  EXPECT_EQ(cluster_fixture.count_primary_scans(), 1u);
  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, cancel_resume_middle_of_primaryscan)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing 1 */ }
  ).add_target(
    { /* nothing 2 */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, cancel_resume_middle_of_replicascan1)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing 1 */ }
  ).add_target(
    { /* nothing 2 */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  // the answers to the requests that were repeated on resume
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, cancel_resume_middle_of_replicascan2)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing 1 */ }
  ).add_target(
    { /* nothing 2 */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  // the answer to the request that was repeated on resume
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// A target that is too full gives its reservation back, which suspends the
// backfill, instead of answering.
TEST(backfill, cancel_resume_without_answer_to_replicascan)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing 1 */ }
  ).add_target(
    { /* nothing 2 */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.lose_event<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  // the other target answers late
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// A target answers both the request from before the backfill was suspended and
// the one that was repeated on resume. The second answer comes when it is
// asked for the next range already, and must not be taken for that.
TEST(backfill, cancel_resume_two_answers_to_replicascan)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
    { "1:0256710c:::rbd_data.1018ac3e755.00000000000000b1:head", {10, 171} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    reference_store.objs
  ).get_result();

  cluster_fixture.limit_replica_scan(2);
  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  // two answers for the first two objects, and one for the others
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  // no other scan was needed
  cluster_fixture.next_round2<crimson::osd::BackfillState::RequestDone>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, cancel_resume_middle_of_push1)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing 1 */ }
  ).add_target(
    { /* nothing 2 */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, cancel_resume_middle_of_push2)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing 1 */ }
  ).add_target(
    { /* nothing 2 */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, cancel_resume_middle_of_push3)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
    { "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head", {10, 196} },
    { "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head", {10, 169} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing 1 */ }
  ).add_target(
    { /* nothing 2 */ }
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::RequestDone>();
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// A target gives its reservation back when it already has everything. The PG
// is not backfilling when we say that we are done, and so does not listen. We
// have to say it again when the PG has the reservations once more.
TEST(backfill, cancel_resume_after_the_end)
{
  const auto reference_store = FakeStore{ {
    { "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head", {10, 234} },
  }};
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    { /* nothing */ }
  ).get_result();

  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  cluster_fixture.cancel();
  cluster_fixture.next_round2<crimson::osd::BackfillState::SuspendBackfill>();
  EXPECT_CALL(cluster_fixture, backfilled).Times(2);
  cluster_fixture.next_round2<crimson::osd::BackfillState::RequestDone>();
  cluster_fixture.resume();
  cluster_fixture.next_round2<crimson::osd::BackfillState::Triggered>();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

namespace StoreRandomizer {
  // FIXME: copied & pasted from test/test_snap_mapper.cc. We need to
  // find a way to avoid code duplication in test. A static library?
  std::string random_string(std::size_t size) {
    std::string name;
    for (size_t j = 0; j < size; ++j) {
      name.push_back('a' + (std::rand() % 26));
    }
    return name;
  }

  hobject_t random_hobject() {
    uint32_t mask{0};
    uint32_t bits{0};
    return hobject_t(
      random_string(1+(std::rand() % 16)),
      random_string(1+(std::rand() % 16)),
      snapid_t(std::rand() % 1000),
      (std::rand() & ((~0)<<bits)) | (mask & ~((~0)<<bits)),
      0, random_string(std::rand() % 16));
  }

  eversion_t random_eversion() {
    return eversion_t{ std::rand() % 512U, std::rand() % 256UL };
  }

  FakeStore create() {
    FakeStore store;
    for (std::size_t i = std::rand() % 2048; i > 0; --i) {
      store.push(random_hobject(), random_eversion());
    }
    return store;
  }

  template <class... Args>
  void execute_random(Args&&... args) {
    std::array<std::function<void()>, sizeof...(Args)> funcs = {
      std::forward<Args>(args)...
    };
    return std::move(funcs[std::rand() % std::size(funcs)])();
  }

  FakeStore mutate(const FakeStore& source_store) {
    FakeStore mutated_store;
    source_store.list(hobject_t{}, [&] (const auto& kv) {
      const auto &oid = kv.first;
      const auto &version = kv.second;
      execute_random(
        []  { /* just drop the entry */ },
        [&] { mutated_store.push(oid, version); },
        [&] { mutated_store.push(oid, random_eversion()); },
        [&] { mutated_store.push(random_hobject(), version); },
        [&] {
          for (auto how_many = std::rand() % 8; how_many > 0; --how_many) {
            mutated_store.push(random_hobject(), random_eversion());
          }
        }
      );
    });
    return mutated_store;
  }
}

// The name might suggest randomness is involved here. Well, that's true
// but till we know the seed the test still is repeatable.
TEST(backfill, one_pseudorandomized_replica)
{
  const auto reference_store = StoreRandomizer::create();
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    StoreRandomizer::mutate(reference_store).objs
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, two_pseudorandomized_replicas)
{
  const auto reference_store = StoreRandomizer::create();
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    reference_store.objs
  ).add_target(
    StoreRandomizer::mutate(reference_store).objs
  ).add_target(
    StoreRandomizer::mutate(reference_store).objs
  ).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_till_done();

  EXPECT_TRUE(cluster_fixture.all_stores_look_like(reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// An EC pool over two zones of k + m = 3 shards: absolute shard 4 is
// relative shard 1 of the second zone. written_shards holds relative shard
// ids, so a partial write of relative shard 1, which the primary scanned
// before it and finds in one of its logs, must reach the backfill target
// on shard 4.
static void test_partial_write_of_second_zone_shard(
  std::function<void(BackfillFixture&)> log_it)
{
  const auto obj = improved_hobject_t{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const eversion_t scanned_v{10, 100};
  const eversion_t written_v{10, 110};
  const auto old_store = FakeStore{ { { obj, scanned_v } } };
  const auto reference_store = FakeStore{ { { obj, written_v } } };
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    old_store.objs
  ).add_target_on_shard(
    shard_id_t(4), old_store.objs
  ).set_up_primary([&](FakePrimary& primary) {
    primary.pool.size = 6;
    primary.pool.num_zones = 2;
    primary.last_update = scanned_v;
    primary.log_tail = scanned_v;
    primary.projected_last_update = written_v;
    pg_log_entry_t e;
    e.op = pg_log_entry_t::MODIFY;
    e.soid = obj;
    e.version = written_v;
    e.prior_version = scanned_v;
    e.written_shards.insert(shard_id_t(1));
    primary.projected_log.add(e);
  }).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  log_it(cluster_fixture);
  cluster_fixture.next_till_done();

  EXPECT_EQ(cluster_fixture.count_primary_scans(), 1u);
  EXPECT_TRUE(cluster_fixture.target_store_is(
    pg_shard_t(0, shard_id_t(4)), reference_store));
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

TEST(backfill, partial_write_of_second_zone_shard)
{
  // the entry stays in the projected log
  test_partial_write_of_second_zone_shard([](BackfillFixture&) {});
}

TEST(backfill, partial_write_of_second_zone_shard_in_pg_log)
{
  test_partial_write_of_second_zone_shard([](BackfillFixture& cluster_fixture) {
    cluster_fixture.log_writes({10, 100});
  });
}

TEST(backfill, partial_write_of_second_zone_shard_trimmed)
{
  test_partial_write_of_second_zone_shard([](BackfillFixture& cluster_fixture) {
    cluster_fixture.log_writes({10, 110});
  });
}

// The number of objects that a target has is what "ceph status" gets the
// degraded objects from. It grows with each push.
TEST(backfill, pushed_objects_are_counted)
{
  const improved_hobject_t first{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const improved_hobject_t second{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:5"};
  const improved_hobject_t third{
    "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head"};
  auto cluster_fixture = BackfillFixtureBuilder::add_source({
    { first, {10, 234} }, { second, {10, 196} }, { third, {10, 169} },
  }).add_target({ /* nothing */ }).get_result();
  const auto& stats = cluster_fixture.get_target_stats(
    pg_shard_t(0, shard_id_t(1)));

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  EXPECT_EQ(stats.num_objects, 0);
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  EXPECT_EQ(stats.num_objects, 1);
  EXPECT_EQ(stats.num_object_clones, 0);
  EXPECT_EQ(stats.num_bytes, object_bytes);
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  EXPECT_EQ(stats.num_objects, 2);
  EXPECT_EQ(stats.num_object_clones, 1);
  EXPECT_EQ(stats.num_bytes, 2 * object_bytes);
  cluster_fixture.next_till_done();
  EXPECT_EQ(stats.num_objects, 3);
  EXPECT_EQ(stats.num_bytes, 3 * object_bytes);
}

// Objects that the target has already are counted with the next push that
// ends. Their bytes are in the stats of the target from the start.
TEST(backfill, objects_that_need_no_push_are_counted)
{
  const improved_hobject_t first{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const improved_hobject_t second{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:5"};
  const improved_hobject_t pushed{
    "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head"};
  const improved_hobject_t last{
    "1:0256710c:::rbd_data.1018ac3e755.00000000000000b1:head"};
  auto cluster_fixture = BackfillFixtureBuilder::add_source({
    { first, {10, 234} }, { second, {10, 196} }, { pushed, {10, 169} },
    { last, {10, 170} },
  }).add_target({
    { first, {10, 234} }, { second, {10, 196} }, { last, {10, 170} },
  }).get_result();
  const auto& stats = cluster_fixture.get_target_stats(
    pg_shard_t(0, shard_id_t(1)));

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  EXPECT_EQ(stats.num_objects, 0);
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  EXPECT_EQ(stats.num_objects, 4);
  EXPECT_EQ(stats.num_object_clones, 1);
  EXPECT_EQ(stats.num_bytes, object_bytes);
  cluster_fixture.next_till_done();
  EXPECT_TRUE(cluster_fixture.all_targets_count_all_objects());
}

// One target is further than the other one, from an earlier backfill. It
// counts the objects up to there already.
TEST(backfill, objects_before_last_backfill_are_not_counted_again)
{
  const improved_hobject_t first{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const improved_hobject_t second{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"};
  const improved_hobject_t third{
    "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head"};
  const FakeStore::objs_t objs = {
    { first, {10, 234} }, { second, {10, 196} }, { third, {10, 169} },
  };
  auto cluster_fixture = BackfillFixtureBuilder::add_source(
    objs
  ).add_target(
    objs
  ).add_target(
    objs
  ).set_last_backfill(second).get_result();

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_till_done();
  EXPECT_EQ(cluster_fixture.get_target_stats(
    pg_shard_t(0, shard_id_t(1))).num_objects, 3);
  EXPECT_EQ(cluster_fixture.get_target_stats(
    pg_shard_t(1, shard_id_t(2))).num_objects, 1);
}

// Clients write while the first push has not ended, so last_backfill is
// before all of these objects.
TEST(backfill, client_writes_are_counted_once)
{
  const improved_hobject_t slow{
    "1:00058bcc:::rbd_data.1018ac3e755.00000000000000d5:head"};
  const improved_hobject_t created{
    "1:0009aaaa:::rbd_data.1018ac3e755.00000000000000d6:head"};
  const improved_hobject_t kept{
    "1:00ed7f8e:::rbd_data.1018ac3e755.00000000000000af:head"};
  const improved_hobject_t kept_too{
    "1:01483aea:::rbd_data.1018ac3e755.0000000000000095:head"};
  const improved_hobject_t pushed{
    "1:0256710c:::rbd_data.1018ac3e755.00000000000000b1:head"};
  auto cluster_fixture = BackfillFixtureBuilder::add_source({
    { slow, {10, 234} }, { kept, {10, 196} }, { kept_too, {10, 169} },
    { pushed, {10, 170} },
  }).add_target({
    { kept, {10, 196} }, { kept_too, {10, 169} },
  }).get_result();
  const auto& stats = cluster_fixture.get_target_stats(
    pg_shard_t(0, shard_id_t(1)));

  EXPECT_CALL(cluster_fixture, backfilled);
  cluster_fixture.next_round2<crimson::osd::BackfillState::PrimaryScanned>();
  cluster_fixture.next_round2<crimson::osd::BackfillState::ReplicaScanned>();
  cluster_fixture.delay_event<crimson::osd::BackfillState::ObjectPushed>();

  object_stat_sum_t append;
  append.num_bytes = 7;
  object_stat_sum_t removal;
  removal.sub(stats_of(kept));
  object_stat_sum_t read;
  read.num_rd = 1;
  // the push that is on its way has this already
  cluster_fixture.apply_stats(pushed, append);
  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  // the push has ended
  cluster_fixture.apply_stats(pushed, append);
  cluster_fixture.apply_stats(created, stats_of(created));
  cluster_fixture.apply_stats(created, append);
  cluster_fixture.apply_stats(kept, removal);
  cluster_fixture.apply_stats(kept_too, append);
  cluster_fixture.apply_stats(kept_too, read);
  EXPECT_EQ(stats.num_objects, 0);

  cluster_fixture.next_round2<crimson::osd::BackfillState::ObjectPushed>();
  EXPECT_FALSE(cluster_fixture.last_backfill_is_before(pushed));
  // slow, created, kept_too and pushed
  EXPECT_EQ(stats.num_objects, 4);
  // slow, created and pushed, less kept, and three times 7 more bytes
  EXPECT_EQ(stats.num_bytes, 2 * object_bytes + 21);
  EXPECT_EQ(stats.num_rd, 0);
  cluster_fixture.next_till_done();
  EXPECT_EQ(stats.num_objects, 4);
}
