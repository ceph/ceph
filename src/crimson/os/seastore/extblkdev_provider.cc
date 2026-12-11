// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <limits>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include <seastar/core/alien.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/reactor.hh>

#include "common/ceph_context.h"
#include "extblkdev/ExtBlkDevPlugin.h"
#include "include/str_list.h"

#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/extblkdev_provider.h"
#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

namespace {

/// Alert class grouping every ExtBlkDev-related health warning. The
/// individual message texts match the classic OSD's EXTBLKDEV class wherever
/// the condition is the same, so existing runbooks carry over.
constexpr const char *ALERT_CLASS = "SEASTORE_DEVICE";

void append_alert(osd_alert_list_t &alerts, std::string_view msg)
{
  std::string &v = alerts[ALERT_CLASS];
  if (!v.empty()) {
    v += "; ";
  }
  v.append(msg);
}

/**
 * The process-wide CephContext handed to plugins.
 *
 * Plugins are a C ABI keyed on CephContext, so one has to exist. It is
 * created on a reactor (its constructor binds shard-local references) and
 * then only used for its plugin registry.
 */
CephContext &plugin_cct()
{
  static CephContext cct;
  return cct;
}

/**
 * Sample the config settings the loaded plugins asked for.
 *
 * Must run on a reactor: crimson's ConfigProxy is shard-local.
 */
std::map<std::string, std::string> sample_tunables()
{
  std::map<std::string, std::string> out;
  for (const auto &key : ceph::extblkdev::collect_tunable_keys(&plugin_cct())) {
    std::string value;
    if (crimson::common::local_conf().get_val(key, &value) == 0) {
      out.emplace(key, std::move(value));
    }
  }
  return out;
}

/**
 * ExtBlkDevPoller
 *
 * The single process-wide thread on which every ExtBlkDev plugin call runs.
 *
 * Plugin methods block on device ioctls, so they cannot run on a reactor.
 * They also need CAP_SYS_ADMIN for NVMe admin passthrough, and Linux
 * capabilities are per-thread: confining the calls to one thread means that
 * thread is the only place in the process where the privilege is ever
 * effective -- strictly less exposure than the classic OSD, which raises it
 * on whichever thread happens to call statfs().
 *
 * One thread serves every device and every shard. At the default 15s cadence
 * even a 16-shard OSD issues a couple of ioctls per second, so there is no
 * reason to spend a thread per device.
 *
 * Nothing here may call into Seastar beyond seastar::alien. In particular it
 * must not read the config or log through dout: both resolve through the
 * calling shard, and this thread is not a shard. Config the plugins need is
 * pushed in from a reactor as `tunables`; diagnostics come back as error
 * codes that the owning shard logs.
 */
class ExtBlkDevPoller {
public:
  static ExtBlkDevPoller &get() {
    static ExtBlkDevPoller instance;
    return instance;
  }

  /// Run `fn` on the poller thread and resolve on the calling shard.
  template <typename Fn>
  auto submit(Fn &&fn) -> seastar::future<std::invoke_result_t<Fn>> {
    using result_t = std::invoke_result_t<Fn>;
    auto pr = std::make_unique<seastar::promise<result_t>>();
    auto fut = pr->get_future();
    auto shard = seastar::this_shard_id();
    auto &alien = seastar::engine().alien();
    {
      std::lock_guard l(lock);
      ensure_thread_started();
      work.emplace_back(
        [&alien, shard, fn = std::forward<Fn>(fn), pr = pr.release()]() mutable {
          auto result = fn();
          seastar::alien::run_on(
            alien, shard,
            [pr, result = std::move(result)]() mutable noexcept {
              // run_on() demands noexcept. Nothing here is expected to
              // throw, but swallowing beats std::terminate if it does.
              try {
                pr->set_value(std::move(result));
              } catch (...) {
              }
              delete pr;
            });
        });
    }
    cv.notify_all();
    return fut;
  }

  /**
   * Hand a plugin instance to the poller.
   *
   * Ownership moves here. The provider on the shard keeps only a token, so
   * destroying it can never race with a poll already in flight.
   */
  uint64_t add(ceph::ExtBlkDevInterfaceRef impl,
               unsigned shard,
               std::map<std::string, std::string> tunables) {
    std::lock_guard l(lock);
    ensure_thread_started();
    uint64_t token = ++next_token;
    entries.push_back(entry_t{token, std::move(impl), shard, std::move(tunables)});
    return token;
  }

  /// Refresh the config snapshot a plugin will see on its next poll. Called
  /// from the owning shard after each result, which paces it naturally.
  void update_tunables(uint64_t token, std::map<std::string, std::string> kv) {
    std::lock_guard l(lock);
    for (auto &e : entries) {
      if (e.token == token) {
        e.tunables = std::move(kv);
        return;
      }
    }
  }

  /**
   * Drop a plugin instance.
   *
   * Waits until the poller is not inside a call on this entry, then releases
   * it on the poller thread: the destructor closes device fds, itself a
   * blocking operation that must stay off a reactor. Call it from submit().
   */
  void remove(uint64_t token) {
    std::unique_lock l(lock);
    drained.wait(l, [this, token] { return in_flight_token != token; });
    auto it = std::find_if(entries.begin(), entries.end(),
                           [token](const entry_t &e) { return e.token == token; });
    if (it == entries.end()) {
      return;
    }
    auto impl = std::move(it->impl);
    entries.erase(it);
    l.unlock();
    impl.reset();
  }

  void set_interval(std::chrono::seconds s) {
    interval_seconds.store(s.count() > 0 ? (uint64_t)s.count() : 1);
  }

  void shutdown() {
    {
      std::lock_guard l(lock);
      if (!thread.joinable()) {
        return;
      }
      stopping = true;
    }
    cv.notify_all();
    thread.join();
  }

private:
  ExtBlkDevPoller() = default;
  ~ExtBlkDevPoller() { shutdown(); }

  struct entry_t {
    uint64_t token;
    ceph::ExtBlkDevInterfaceRef impl;
    unsigned shard;
    std::map<std::string, std::string> tunables;
  };

  // Caller must hold `lock`, and must be on a reactor.
  void ensure_thread_started() {
    if (thread.joinable()) {
      return;
    }
    alien_for_thread = &seastar::engine().alien();
    thread = std::thread([this] { run(); });
  }

  void run() {
    std::unique_lock l(lock);
    auto next_poll = std::chrono::steady_clock::now();
    while (!stopping) {
      // One-shot work (detection, teardown) takes priority, so a mount is
      // never delayed behind a poll cycle.
      if (!work.empty()) {
        auto fn = std::move(work.front());
        work.pop_front();
        l.unlock();
        fn();
        l.lock();
        continue;
      }

      auto now = std::chrono::steady_clock::now();
      if (now < next_poll) {
        cv.wait_until(l, next_poll);
        continue;
      }
      next_poll = now + std::chrono::seconds(interval_seconds.load());

      // Iterate by token so that entries mutating under the dropped lock
      // cannot invalidate the iteration.
      std::vector<uint64_t> tokens;
      tokens.reserve(entries.size());
      for (const auto &e : entries) {
        tokens.push_back(e.token);
      }
      for (uint64_t token : tokens) {
        if (stopping) {
          break;
        }
        auto it = std::find_if(entries.begin(), entries.end(),
                               [token](const entry_t &e) { return e.token == token; });
        if (it == entries.end()) {
          continue;
        }
        auto impl = it->impl;
        unsigned shard = it->shard;
        auto tunables = it->tunables;
        in_flight_token = token;
        l.unlock();

        ceph::ExtBlkDevState state;
        osd_alert_list_t alerts;
        impl->set_tunables(tunables);
        int rc = impl->get_state(state);
        impl->collect_alerts(alerts);

        seastar::alien::run_on(
          *alien_for_thread, shard,
          [token, rc, state, alerts = std::move(alerts)]() mutable noexcept {
            // run_on() demands noexcept. Dropping a capacity sample is
            // survivable -- the next poll supersedes it -- so swallow
            // rather than terminate the OSD.
            try {
              ExtBlkDevProvider::dispatch_poll_result(
                token, rc, state, std::move(alerts));
            } catch (...) {
            }
          });

        l.lock();
        in_flight_token = 0;
        drained.notify_all();
      }
    }
  }

  std::thread thread;
  std::mutex lock;
  std::condition_variable cv;
  std::condition_variable drained;
  bool stopping = false;
  uint64_t next_token = 0;
  uint64_t in_flight_token = 0;
  std::deque<std::function<void()>> work;
  std::vector<entry_t> entries;
  std::atomic<uint64_t> interval_seconds{15};
  seastar::alien::instance *alien_for_thread = nullptr;
};

/// Shard-local registry mapping poller tokens to live providers. Only ever
/// touched on the owning shard, which is what makes the poller's
/// fire-and-forget result delivery safe against provider destruction.
thread_local std::unordered_map<uint64_t, ExtBlkDevProvider *> live_providers;

bool plugins_preloaded = false;

} // anonymous namespace

seastar::future<int> preload_extblkdev_plugins()
{
  LOG_PREFIX(preload_extblkdev_plugins);
  if (plugins_preloaded) {
    co_return 0;
  }
  auto plugins = crimson::common::local_conf().get_val<std::string>(
    "seastore_extblkdev_plugins");
  if (plugins.empty()) {
    DEBUG("no extblkdev plugins configured");
    plugins_preloaded = true;
    co_return 0;
  }

  // Runs on this reactor rather than the poller thread: PluginRegistry::load()
  // logs through ldout, which under Crimson needs a shard. dlopen() plus the
  // plugins' static initialisers is a bounded, one-off cost at mount, unlike
  // the per-poll device ioctls.
  //
  // Must therefore be called once, from the primary core, before the shard
  // mounts fan out; there is no cross-shard serialisation here.
  plugins_preloaded = true;
  auto registry = plugin_cct().get_plugin_registry();
  std::list<std::string> names;
  get_str_list(plugins, names);
  int rc = 0;
  {
    std::lock_guard l(registry->lock);
    for (const auto &name : names) {
      rc = registry->load("extblkdev", std::string("ebd_") + name);
      if (rc != 0) {
        ERROR("failed loading extblkdev plugin \"{}\": {}", name, rc);
        break;
      }
    }
  }
  if (rc == 0) {
    INFO("loaded extblkdev plugins: {}", plugins);
  }
  co_return rc;
}

seastar::future<ExtBlkDevProviderRef> ExtBlkDevProvider::detect(
  std::string path,
  double partition_frac,
  device_id_t device_id)
{
  LOG_PREFIX(ExtBlkDevProvider::detect);
  auto plugins = crimson::common::local_conf().get_val<std::string>(
    "seastore_extblkdev_plugins");
  if (plugins.empty()) {
    co_return ExtBlkDevProviderRef{};
  }

  ExtBlkDevPoller::get().set_interval(
    crimson::common::local_conf().get_val<std::chrono::seconds>(
      "seastore_extblkdev_query_interval"));

  auto tunables = sample_tunables();

  struct detect_result_t {
    int rc = -ENODEV;
    ceph::ExtBlkDevInterfaceRef impl;
    std::string plugin_name;
    std::string plugin_id;
    std::map<std::string, std::string> metadata;
  };

  // init() opens the device and issues ioctls, so it has to be off-reactor.
  auto result = co_await ExtBlkDevPoller::get().submit(
    [path, tunables]() -> detect_result_t {
      detect_result_t out;
      out.rc = ceph::extblkdev::detect_device_quiet(
        &plugin_cct(), path, tunables, out.impl, out.plugin_name);
      if (out.rc != 0 || !out.impl) {
        return out;
      }
      out.impl->get_plugin_id(out.plugin_id);
      // Collected once: these are fixed properties of the drive, and
      // re-reading them every poll would be wasted ioctls.
      out.impl->collect_metadata("seastore_", &out.metadata);
      return out;
    });

  if (result.rc == -ENOTSUP) {
    ERROR("{} registered plugin \"{}\" is not an extblkdev plugin",
          path, result.plugin_name);
    co_return ExtBlkDevProviderRef{};
  }
  if (result.rc != 0 || !result.impl) {
    DEBUG("{} no extblkdev plugin claims the device (rc={})", path, result.rc);
    co_return ExtBlkDevProviderRef{};
  }

  auto shard = seastar::this_shard_id();
  auto token = ExtBlkDevPoller::get().add(
    std::move(result.impl), shard, std::move(tunables));

  auto provider = ExtBlkDevProviderRef(
    new ExtBlkDevProvider(token, std::move(result.plugin_id),
                          partition_frac, device_id));
  provider->metadata = std::move(result.metadata);
  live_providers[token] = provider.get();
  provider->register_metrics();

  INFO("{} extblkdev plugin \"{}\" (library {}) attached, partition_frac={:.4f}",
       path, provider->plugin_id, result.plugin_name, partition_frac);
  co_return provider;
}

ExtBlkDevProvider::ExtBlkDevProvider(
  uint64_t token,
  std::string plugin_id,
  double partition_frac,
  device_id_t device_id)
  : token(token),
    plugin_id(std::move(plugin_id)),
    partition_frac(partition_frac),
    device_id(device_id)
{
}

ExtBlkDevProvider::~ExtBlkDevProvider()
{
  // stop() is the supported path; this only covers error unwinding, where
  // blocking briefly on the reactor is preferable to leaking the plugin.
  if (!stopped) {
    live_providers.erase(token);
    ExtBlkDevPoller::get().remove(token);
  }
}

seastar::future<> ExtBlkDevProvider::stop()
{
  if (stopped) {
    co_return;
  }
  stopped = true;
  metrics.clear();
  live_providers.erase(token);
  // remove() waits for any poll already inside the plugin and then runs the
  // plugin's destructor, so it must not run on a reactor.
  co_await ExtBlkDevPoller::get().submit([token = this->token]() -> int {
    ExtBlkDevPoller::get().remove(token);
    return 0;
  });
}

void ExtBlkDevProvider::dispatch_poll_result(
  uint64_t token,
  int rc,
  ceph::ExtBlkDevState state,
  osd_alert_list_t alerts)
{
  auto it = live_providers.find(token);
  if (it == live_providers.end()) {
    // Provider destroyed while this poll was in flight; nothing to do.
    return;
  }
  it->second->on_poll_result(rc, state, std::move(alerts));
}

uint64_t ExtBlkDevProvider::apply_delete_reserve(uint64_t physical_avail,
                                                 uint64_t physical_total)
{
  auto &conf = crimson::common::local_conf();
  const double ratio =
    conf.get_val<double>("seastore_extblkdev_delete_reserve_ratio");
  const uint64_t floor =
    conf.get_val<Option::size_t>("seastore_extblkdev_delete_reserve_min").value;

  uint64_t reserve = std::max<uint64_t>(
    floor, static_cast<uint64_t>(physical_total * ratio));
  // A reserve bigger than the device would report permanent fullness and make
  // the OSD useless, so cap it: a misconfiguration should degrade, not brick.
  reserve = std::min(reserve, physical_total / 2);

  return physical_avail > reserve ? physical_avail - reserve : 0;
}

void ExtBlkDevProvider::on_poll_result(int rc,
                                       ceph::ExtBlkDevState state,
                                       osd_alert_list_t alerts)
{
  LOG_PREFIX(ExtBlkDevProvider::on_poll_result);
  cached_alerts = std::move(alerts);

  // Give the plugin a fresh config snapshot for the next cycle. Doing it here
  // rather than on a timer paces it with the poll itself.
  ExtBlkDevPoller::get().update_tunables(token, sample_tunables());

  if (rc != 0) {
    if (!query_error) {
      ERROR("{} extblkdev plugin \"{}\" capacity query failed: {}",
            device_id_printer_t{device_id}, plugin_id, rc);
    }
    query_error = true;
    ++query_error_count;
    return;
  }

  const uint64_t dev_logical_total = state.get_logical_total();
  const uint64_t dev_physical_total = state.get_physical_total();
  if (dev_physical_total == 0 || dev_logical_total == 0) {
    // A device reporting zero capacity has not answered meaningfully.
    // Believing it would mean reporting the OSD as full, so treat it as a
    // failed query instead.
    if (!query_error) {
      ERROR("{} extblkdev plugin \"{}\" reported zero capacity, ignoring",
            device_id_printer_t{device_id}, plugin_id);
    }
    query_error = true;
    ++query_error_count;
    return;
  }

  if (query_error) {
    INFO("{} extblkdev plugin \"{}\" capacity query recovered",
         device_id_printer_t{device_id}, plugin_id);
  }
  query_error = false;

  auto scale = [this](uint64_t v) {
    return static_cast<uint64_t>(static_cast<double>(v) * partition_frac);
  };

  device_capability_t cap;
  cap.device_logical_total = dev_logical_total;
  cap.device_physical_total = dev_physical_total;
  cap.logical_total = scale(dev_logical_total);
  cap.logical_avail = scale(state.get_logical_avail());
  cap.physical_total = scale(dev_physical_total);
  cap.physical_avail = apply_delete_reserve(scale(state.get_physical_avail()),
                                            cap.physical_total);
  cap.has_dedup = state.get_has_dedup();
  if (cap.has_dedup) {
    // Deliberately NOT apportioned: whole-drive hardware totals.
    cap.dedup_active_slots = state.get_dedup_active_slots();
    cap.dedup_mapped_lbas = state.get_dedup_mapped_lbas();
    cap.dedup_overwritten_lbas = state.get_dedup_overwritten_lbas();
    cap.dedup_nand_bytes = state.get_dedup_nand_bytes();
  }

  cached = cap;
  last_success = seastar::lowres_clock::now();
  ever_succeeded = true;
  DEBUG("{} physical={}/{} logical={}/{}",
        device_id_printer_t{device_id},
        cap.physical_avail, cap.physical_total,
        cap.logical_avail, cap.logical_total);
}

std::optional<device_capability_t> ExtBlkDevProvider::get_state() const
{
  if (!cached || !ever_succeeded) {
    return std::nullopt;
  }
  const auto timeout =
    crimson::common::local_conf().get_val<std::chrono::seconds>(
      "seastore_extblkdev_stale_timeout");
  if (seastar::lowres_clock::now() - last_success >= timeout) {
    // Report nothing rather than a stale figure: a frozen number that happens
    // to say "plenty of room" would let the OSD write until the drive hard
    // fails, whereas falling back to logical capacity is merely wrong in a
    // way the accompanying health warning makes visible.
    return std::nullopt;
  }
  return cached;
}

uint64_t ExtBlkDevProvider::get_staleness_seconds() const
{
  if (!ever_succeeded) {
    return std::numeric_limits<uint64_t>::max();
  }
  auto age = seastar::lowres_clock::now() - last_success;
  return std::chrono::duration_cast<std::chrono::seconds>(age).count();
}

void ExtBlkDevProvider::collect_alerts(osd_alert_list_t &alerts) const
{
  // What the plugin says about the hardware.
  for (const auto &[cls, msg] : cached_alerts) {
    std::string &v = alerts[cls];
    if (!v.empty()) {
      v += "; ";
    }
    v.append(msg);
  }

  // What SeaStore says about its use of the plugin.
  if (!ever_succeeded) {
    append_alert(alerts, "never read device capacity - "
                         "falling back to logical capacity");
  } else if (!get_state().has_value()) {
    append_alert(alerts, "device capacity report is stale - "
                         "falling back to logical capacity");
  }
  if (!crimson::common::local_conf().get_val<bool>("seastore_enable_discard")) {
    // On a compressing drive this is not a performance footnote: space freed
    // and never discarded is physical capacity lost for good.
    append_alert(alerts, "discard not enabled - free space will leak");
  }
}

void ExtBlkDevProvider::register_metrics()
{
  namespace sm = seastar::metrics;
  std::vector<sm::label_instance> labels{
    sm::label_instance("device", std::to_string(device_id))};

  metrics.add_group("seastore_extblkdev", {
    sm::make_counter(
      "query_errors", [this] { return query_error_count; },
      sm::description("failed device capacity queries"), labels),
    sm::make_gauge(
      "query_stale_seconds",
      [this] {
        auto s = get_staleness_seconds();
        // Saturate rather than export UINT64_MAX, which renders as noise.
        return s == std::numeric_limits<uint64_t>::max() ? -1.0 : double(s);
      },
      sm::description("age of the newest successful capacity query"), labels),
    sm::make_gauge(
      "dev_phy_size",
      [this]() -> double { return cached ? cached->device_physical_total : 0; },
      sm::description("device physical (NAND) size"), labels),
    sm::make_gauge(
      "dev_log_size",
      [this]() -> double { return cached ? cached->device_logical_total : 0; },
      sm::description("device logical size"), labels),
    sm::make_gauge(
      "part_phy_size", [this]() -> double { return cached ? cached->physical_total : 0; },
      sm::description("partition physical size"), labels),
    sm::make_gauge(
      "part_log_size", [this]() -> double { return cached ? cached->logical_total : 0; },
      sm::description("partition logical size"), labels),
    sm::make_gauge(
      "part_phy_avail", [this]() -> double { return cached ? cached->physical_avail : 0; },
      sm::description("partition physical available, net of delete reserve"),
      labels),
    sm::make_gauge(
      "part_log_avail", [this]() -> double { return cached ? cached->logical_avail : 0; },
      sm::description("partition logical available"), labels),
    sm::make_gauge(
      "dev_dedup_nas",
      [this]() -> double { return cached ? double(cached->dedup_active_slots) : 0.0; },
      sm::description("dedup active slots (16 kB units, whole device)"), labels),
    sm::make_gauge(
      "dev_dedup_nml",
      [this]() -> double { return cached ? double(cached->dedup_mapped_lbas) : 0.0; },
      sm::description("dedup mapped LBAs (16 kB units, whole device)"), labels),
    sm::make_counter(
      "dev_dedup_nlo",
      [this]() -> uint64_t {
        return cached ? cached->dedup_overwritten_lbas : 0;
      },
      sm::description("dedup LBAs overwritten (whole device)"), labels),
    sm::make_gauge(
      "dev_dedup_spu",
      [this]() -> double { return cached ? double(cached->dedup_nand_bytes) : 0.0; },
      sm::description("NAND bytes used by the dedup engine (whole device)"),
      labels),
  });
}

}
