// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_notify.h"
#include "rgw_percolator_notify.h"
#include "cls/2pc_queue/cls_2pc_queue_client.h"
#include "cls/lock/cls_lock_client.h"
#include <algorithm>
#include <memory>
#include <boost/algorithm/hex.hpp>
#include <boost/asio/basic_waitable_timer.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/context/protected_fixedsize_stack.hpp>
#include "include/function2.hpp"
#include "rgw_sal_rados.h"
#include "rgw_pubsub.h"
#include "rgw_pubsub_push.h"
#include "rgw_zone_features.h"
#include "rgw_perf_counters.h"
#include "services/svc_zone.h"
#include "common/dout.h"
#include "rgw_url.h"
#include <chrono>
#include <fmt/format.h>
#include "librados/AioCompletionImpl.h"
#include "common/async/yield_waiter.h"
#include <future>

#include <unordered_map>

#define dout_subsys ceph_subsys_rgw_notification

namespace rgw::notify {

static inline std::ostream& operator<<(std::ostream& out,
                                       const event_entry_t& e) {
  std::string host;
  std::string user;
  std::string password;
  parse_url_authority(e.push_endpoint, host, user, password);
  return out << "notification id=" << e.event.configurationId
             << " topic=" << e.arn_topic << " endpoint=" << host
             << " endpoint_user=" << user
             << " bucket_owner=" << e.event.bucket_ownerIdentity
             << " bucket=" << e.event.bucket_name
             << " object=" << e.event.object_key
             << " object_versionId=" << e.event.object_versionId
             << " x_amz_request_id=" << e.event.x_amz_request_id
             << " event type=" << e.event.eventName;
}

struct persistency_tracker {
  ceph::coarse_real_time last_retry_time {ceph::coarse_real_clock::zero()};
  uint32_t retries_num {0};
};

using queues_t = std::set<std::string>;
using entries_persistency_tracker = std::unordered_map<std::string, persistency_tracker>;
using queues_persistency_tracker = std::unordered_map<std::string, entries_persistency_tracker>;
using rgw::persistent_topic_counters::CountersManager;

// use mmap/mprotect to allocate 128k coroutine stacks
auto make_stack_allocator() {
  return boost::context::protected_fixedsize_stack{128*1024};
}

const std::string Q_LIST_OBJECT_NAME = "queues_list_object";
constexpr auto stale_reservations_period = std::chrono::seconds(120); // 120s
constexpr size_t MAX_QUEUE_SIZE = 128*1000*1000; // 128MB

static bool is_percolator_notify_enabled(CephContext* cct) {
  return cct && cct->_conf.get_val<bool>("rgw_percolator_notify");
}

static uint64_t get_notify_reservation_ttl_sec(CephContext* cct) {
  if (!cct) {
    return static_cast<uint64_t>(stale_reservations_period.count());
  }
  const uint64_t v = cct->_conf.get_val<uint64_t>(
      "rgw_percolator_notify_reservation_ttl_sec");
  return (v > 0) ? v : static_cast<uint64_t>(stale_reservations_period.count());
}

static uint64_t get_notify_max_queue_size(CephContext* cct) {
  if (!cct) {
    return MAX_QUEUE_SIZE;
  }
  const uint64_t v = cct->_conf.get_val<uint64_t>(
      "rgw_percolator_notify_max_queue_size");
  return (v > 0) ? v : MAX_QUEUE_SIZE;
}

static int reserve_2pc_queue(
    const DoutPrefixProvider* dpp,
    librados::IoCtx& io_ctx,
    const std::string& shard_name,
    uint64_t size,
    uint32_t entries,
    optional_yield y,
    bool retry_expire_on_enospc,
    std::chrono::seconds stale_period,
    cls_2pc_reservation::id_t& res_id_out) {
  for (int attempt = 0; attempt < 2; ++attempt) {
    librados::ObjectWriteOperation op;
    bufferlist obl;
    int rval = 0;
    cls_2pc_queue_reserve(op, size, entries, &obl, &rval);
    int ret = rgw_rados_operate(
        dpp, io_ctx, shard_name, std::move(op), y,
        librados::OPERATION_RETURNVEC);
    if (ret == -ENOSPC && retry_expire_on_enospc && attempt == 0) {
      const auto stale_time = ceph::coarse_real_time::clock::now() - stale_period;
      librados::ObjectWriteOperation expire_op;
      cls_2pc_queue_expire_reservations(expire_op, stale_time);
      (void)rgw_rados_operate(dpp, io_ctx, shard_name, std::move(expire_op), y);
      continue;
    }
    if (ret < 0) {
      return ret;
    }
    return cls_2pc_queue_reserve_result(obl, res_id_out);
  }
  return -ENOSPC;
}

struct PublishCommitCompleteArg {
    PublishCommitCompleteArg(const std::string& _queue_name, CephContext* _cct)
            : queue_name{_queue_name}, cct{_cct} {}

    const std::string queue_name;
    CephContext* const cct;
};

void publish_commit_completion(rados_completion_t completion, void* arg) {
  std::unique_ptr<PublishCommitCompleteArg> pcc_args{reinterpret_cast<PublishCommitCompleteArg*>(arg)};
  if (const auto rc = rados_aio_get_return_value(completion); rc < 0) {
    ldout(pcc_args->cct, 1) << "ERROR: failed to commit reservation to queue: "
      << pcc_args->queue_name << ". error: " << rc << dendl;
  }
};

class Manager : public DoutPrefixProvider {
  using Executor = boost::asio::io_context::executor_type;
  bool shutdown = false;
  static constexpr auto queues_update_retry = std::chrono::milliseconds(1000); // 1s
  static constexpr auto queue_idle_sleep = std::chrono::milliseconds(100); // 100ms
  CephContext* const cct;
  static constexpr auto COOKIE_LEN = 16;
  const std::string lock_cookie;
  // stored in the lock so that the owner of a queue can be identified
  const std::string lock_description;
  boost::asio::io_context io_context;
  boost::asio::executor_work_guard<Executor> work_guard;
  std::thread worker;
  static constexpr auto reservations_cleanup_period = std::chrono::seconds(30); // 30s
  queues_persistency_tracker topics_persistency_tracker;
  const SiteConfig& site;
  rgw::sal::RadosStore* const rados_store;

private:

  CephContext *get_cct() const override { return cct; }
  unsigned get_subsys() const override { return dout_subsys; }
  std::ostream& gen_prefix(std::ostream& out) const override { return out << "rgw notify: "; }

  // read the list of queues from the queue list object
  int read_queue_list(queues_t& queues, optional_yield y) {
    constexpr auto max_chunk = 1024U;
    std::string start_after;
    bool more = true;
    int rval;
    while (more) {
      librados::ObjectReadOperation op;
      queues_t queues_chunk;
      op.omap_get_keys2(start_after, max_chunk, &queues_chunk, &more, &rval);
      const auto ret = rgw_rados_operate(this, rados_store->getRados()->get_notif_pool_ctx(), Q_LIST_OBJECT_NAME, std::move(op), nullptr, y);
      if (ret == -ENOENT) {
        // queue list object was not created - nothing to do
        return 0;
      }
      if (ret < 0) {
        // TODO: do we need to check on rval as well as ret?
        ldpp_dout(this, 1) << "ERROR: failed to read queue list. error: " << ret << dendl;
        return ret;
      }
      queues.merge(queues_chunk);
      if (more) {
        start_after = *queues.rbegin();
      }
    }
    return 0;
  }

  // set m1 to be the minimum between m1 and m2
  static int set_min_marker(std::string& m1, const std::string m2) {
    cls_queue_marker mr1;
    cls_queue_marker mr2;
    if (mr1.from_str(m1.c_str()) < 0 || mr2.from_str(m2.c_str()) < 0) {
      return -EINVAL;
    }
    if (mr2.gen <= mr1.gen && mr2.offset < mr1.offset) {
      m1 = m2;
    }
    return 0;
  }

  class tokens_waiter {
    size_t pending_tokens = 0;
    DoutPrefixProvider* const dpp;
    ceph::async::yield_waiter<void> waiter;

  public:
    class token{
      tokens_waiter* tw;
    public:
      token(const token& other) = delete;
      token(token&& other) : tw(other.tw) {
        other.tw = nullptr; // mark as moved
      }
      token& operator=(const token& other) = delete;
      token(tokens_waiter* _tw) : tw(_tw) {
        ++tw->pending_tokens;
      }

      ~token() {
        if (!tw) {
          return; // already moved
        }
        --tw->pending_tokens;
        if (tw->pending_tokens == 0 && tw->waiter) {
          tw->waiter.complete(boost::system::error_code{});
        }
      }
    };

    tokens_waiter(DoutPrefixProvider* _dpp) : dpp(_dpp) {}
    tokens_waiter(const tokens_waiter& other) = delete;
    tokens_waiter& operator=(const tokens_waiter& other) = delete;

    void async_wait(boost::asio::yield_context yield) {
      if (pending_tokens == 0) {
        return;
      }
      ldpp_dout(dpp, 20) << "INFO: tokens waiter is waiting on " <<
        pending_tokens << " tokens" << dendl;
      boost::system::error_code ec;
      waiter.async_wait(yield[ec]);
      ldpp_dout(dpp, 20) << "INFO: tokens waiter finished waiting for all tokens" << dendl;
    }
  };

  enum class EntryProcessingResult {
    Failure, Successful, Sleeping, Expired, Migrating
  };
  std::vector<std::string> entryProcessingResultString = {"Failure", "Successful", "Sleeping", "Expired", "Migrating"};

  // processing of a specific entry
  // return whether processing was successful (true) or not (false)
  EntryProcessingResult process_entry(
      const ConfigProxy& conf,
      persistency_tracker& entry_persistency_tracker,
      const cls_queue_entry& entry,
      RGWPubSubEndpoint* const push_endpoint,
      const rgw_pubsub_topic& topic,
      boost::asio::yield_context yield,
      int& ret) {
    ret = 0;
    event_entry_t event_entry;
    auto iter = entry.data.cbegin();
    try {
      decode(event_entry, iter);
    } catch (buffer::error& err) {
      ldpp_dout(this, 1) << "WARNING: failed to decode entry marker: " << entry.marker
        << ". error: " << err.what() << dendl;
      return EntryProcessingResult::Expired;
    }

    if (event_entry.creation_time == ceph::coarse_real_clock::zero()) {
      return EntryProcessingResult::Migrating;
    }
    // overwrite the event entry values from the topics object fetched.
    event_entry.event.opaque_data = topic.opaque_data;
    event_entry.arn_topic = topic.dest.arn_topic;
    event_entry.time_to_live = topic.dest.time_to_live;
    event_entry.max_retries = topic.dest.max_retries;
    event_entry.retry_sleep_duration = topic.dest.retry_sleep_duration;
    const auto topic_persistency_ttl = event_entry.time_to_live != DEFAULT_GLOBAL_VALUE ?
        event_entry.time_to_live : conf->rgw_topic_persistency_time_to_live;
    const auto topic_persistency_max_retries = event_entry.max_retries != DEFAULT_GLOBAL_VALUE ?
        event_entry.max_retries : conf->rgw_topic_persistency_max_retries;
    const auto topic_persistency_sleep_duration = event_entry.retry_sleep_duration != DEFAULT_GLOBAL_VALUE ?
        event_entry.retry_sleep_duration : conf->rgw_topic_persistency_sleep_duration;
    const auto time_now = ceph::coarse_real_clock::now();
    if ( (topic_persistency_ttl != 0 && event_entry.creation_time != ceph::coarse_real_clock::zero() &&
         time_now - event_entry.creation_time > std::chrono::seconds(topic_persistency_ttl))
         || ( topic_persistency_max_retries != 0 && entry_persistency_tracker.retries_num >  topic_persistency_max_retries) ) {
      ldpp_dout(this, 1) << "WARNING: Expiring entry marker: " << entry.marker
                         << " for event with " << event_entry
                         << " entry retry_number: "
                         << entry_persistency_tracker.retries_num
                         << " creation_time: " << event_entry.creation_time
                         << " time_now: " << time_now << dendl;
      return EntryProcessingResult::Expired;
    }
    if (time_now - entry_persistency_tracker.last_retry_time < std::chrono::seconds(topic_persistency_sleep_duration) ) {
      return EntryProcessingResult::Sleeping;
    }

    ++entry_persistency_tracker.retries_num;
    entry_persistency_tracker.last_retry_time = time_now;
    ldpp_dout(this, 20) << "Processing event entry with " << event_entry
                        << " retry_number: "
                        << entry_persistency_tracker.retries_num
                        << " current time: " << time_now << dendl;
    ret = push_endpoint->send(this, event_entry.event, yield);
    if (ret < 0) {
      ldpp_dout(this, 5) << "WARNING: push entry marker: " << entry.marker
                         << " failed."
                         << " (will retry) for event with " << event_entry
                         << " ret=" << ret << dendl;
      return EntryProcessingResult::Failure;
    }
    ldpp_dout(this, 5) << "INFO: push entry marker: " << entry.marker
                       << " ok for event with " << event_entry << " ret=" << ret
                       << dendl;
    if (perfcounter)
      perfcounter->inc(l_rgw_pubsub_push_ok);
    return EntryProcessingResult::Successful;
  }

  void async_sleep(boost::asio::yield_context yield, const std::chrono::milliseconds& duration) {
    using Clock = ceph::coarse_mono_clock;
    using Timer = boost::asio::basic_waitable_timer<Clock,
        boost::asio::wait_traits<Clock>, Executor>;
    Timer timer(io_context);
    timer.expires_after(duration);
    boost::system::error_code ec;
    timer.async_wait(yield[ec]);
    if (ec) {
      ldpp_dout(this, 1) << "ERROR: async_sleep failed with error: " << ec.message() << dendl;
    }
  }

  // clean stale reservation from queue
  void cleanup_queue(const std::string& queue_name, boost::asio::yield_context yield) {
    auto next_check_time = ceph::coarse_real_clock::zero();
    while (!shutdown) {
      const bool perc_enabled = is_percolator_notify_enabled(cct);
      const auto effective_stale_period = perc_enabled
          ? std::chrono::seconds(get_notify_reservation_ttl_sec(cct))
          : stale_reservations_period;
      const auto effective_cleanup_period = perc_enabled
          ? std::min<std::chrono::seconds>(
                reservations_cleanup_period,
                std::max<std::chrono::seconds>(std::chrono::seconds(1),
                                               effective_stale_period))
          : reservations_cleanup_period;
      // check if it is time for queue cleanup
      if (ceph::coarse_real_clock::now() > next_check_time) {
        next_check_time = ceph::coarse_real_clock::now() + effective_cleanup_period;
      } else {
        // short sleep duration to prevent busy wait when doing queue cleanup
        async_sleep(yield, queues_update_retry);
        continue;
      }
      const auto tp = ceph::coarse_real_time::clock::to_time_t(next_check_time);
      ldpp_dout(this, 20) << "INFO: performing stale reservation cleanup for queue: " << queue_name <<
        ". next cleanup will happen at: " << std::ctime(&tp) << dendl;
      const auto stale_time = ceph::coarse_real_time::clock::now() - effective_stale_period;
      librados::ObjectWriteOperation op;
      op.assert_exists();
      rados::cls::lock::assert_locked(&op, queue_name+"_lock",
        ClsLockType::EXCLUSIVE,
        lock_cookie,
        "" /*no tag*/);
      cls_2pc_queue_expire_reservations(op, stale_time);
      // check ownership and do reservation cleanup in one batch
      auto ret = rgw_rados_operate(this, rados_store->getRados()->get_notif_pool_ctx(), queue_name, std::move(op), yield);
      if (ret == -ENOENT) {
        // queue was deleted
        ldpp_dout(this, 10) << "INFO: queue: " << queue_name
                            << ". was removed. cleanup will stop" << dendl;
        return;
      }
      if (ret == -EBUSY) {
        ldpp_dout(this, 10)
            << "WARNING: queue: " << queue_name
            << " ownership moved to another daemon. processing will stop"
            << dendl;
        return;
      }
      if (ret < 0) {
        ldpp_dout(this, 5) << "WARNING: failed to cleanup stale reservation from queue and/or lock queue: " << queue_name
          << ". error: " << ret << dendl;
      } else if (perc_enabled) {
        std::shared_ptr<rgw::percolator::NotifyCoordinator> perc_coord;
        const int pr = rados_store->getRados()->get_percolator_notify(this, perc_coord);
        if (pr < 0) {
          ldpp_dout(this, 5) << "WARNING: failed to get percolator notify coordinator while reaping queue: "
                             << queue_name << ". error: " << pr << dendl;
        } else if (perc_coord) {
          uint64_t reaped = 0;
          const int pret = perc_coord->reap_expired(queue_name, &reaped);
          if (pret < 0) {
            ldpp_dout(this, 5) << "WARNING: failed to reap expired percolator reservations for queue: "
                               << queue_name << ". error: " << pret << dendl;
          } else if (reaped > 0) {
            ldpp_dout(this, 10) << "INFO: reaped " << reaped
                                << " expired percolator reservations from queue: "
                                << queue_name << dendl;
          }
        }
      }
    }
    ldpp_dout(this, 5) << "INFO: manager stopped. done cleanup for queue: " << queue_name << dendl;
  }

  // unlock (lose ownership) queue
  int unlock_queue(const std::string& queue_name, boost::asio::yield_context yield) {
    librados::ObjectWriteOperation op;
    op.assert_exists();
    rados::cls::lock::unlock(&op, queue_name+"_lock", lock_cookie);
    auto& rados_ioctx = rados_store->getRados()->get_notif_pool_ctx();
    const auto ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield);
    if (ret == -ENOENT) {
      ldpp_dout(this, 10) << "INFO: queue: " << queue_name
        << ". was removed. nothing to unlock" << dendl;
      return 0;
    }
    if (ret == -EBUSY) {
      ldpp_dout(this, 10) << "INFO: queue: " << queue_name
        << ". already owned by another RGW. no need to unlock" << dendl;
      return 0;
    }
    return ret;
  }

  int get_topic_info(const std::string& queue_name,
                     const cls_queue_entry& queue_entry,
                     rgw_pubsub_topic& topic,
                     boost::asio::yield_context yield) {
    std::string queue_topic_tenant;
    std::string queue_topic_name;
    parse_topic_metadata_key(queue_name, queue_topic_tenant, queue_topic_name);
    rgw_pubsub_topic topic_info;
    RGWPubSub ps(rados_store, queue_topic_tenant, site);
    int ret = ps.get_topic(this, queue_topic_name, topic_info, yield, nullptr);
    if (ret < 0) {
      ldpp_dout(this, 1) << "WARNING: failed to fetch topic: "
                         << queue_topic_name << " error: " << ret
                         << ". using cached topic attributes!" << dendl;
      event_entry_t event_entry;
      auto iter = queue_entry.data.cbegin();
      try {
        decode(event_entry, iter);
      } catch (buffer::error& err) {
        ldpp_dout(this, 1) << "ERROR: failed to decode entry. error: "
                           << err.what() << dendl;
        return -EIO;
      }
      topic_info.dest.push_endpoint = event_entry.push_endpoint;
      topic_info.dest.push_endpoint_args = event_entry.push_endpoint_args;
      topic_info.dest.arn_topic = event_entry.arn_topic;
      topic_info.dest.arn_topic = event_entry.arn_topic;
      topic_info.dest.time_to_live = event_entry.time_to_live;
      topic_info.dest.max_retries = event_entry.max_retries;
      topic_info.dest.retry_sleep_duration = event_entry.retry_sleep_duration;
      topic_info.opaque_data = event_entry.event.opaque_data;
    }
    topic = std::move(topic_info);
    return 0;
  }

  // processing of a specific queue
  void process_queue(const std::string& queue_name, boost::asio::yield_context yield) {
    constexpr auto max_elements = 1024;
    auto is_idle = false;
    const std::string start_marker;

    // start a the cleanup coroutine for the queue
    boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
            [this, queue_name](boost::asio::yield_context yield) {
              cleanup_queue(queue_name, yield);
            }, [] (std::exception_ptr eptr) {
              if (eptr) std::rethrow_exception(eptr);
            });

    CountersManager queue_counters_container(queue_name, this->get_cct());

    while (!shutdown) {
      // if queue was empty the last time, sleep for idle timeout
      if (is_idle) {
        async_sleep(yield, queue_idle_sleep);
      }

      // get list of entries in the queue
      auto& rados_ioctx = rados_store->getRados()->get_notif_pool_ctx();
      is_idle = true;
      bool truncated = false;
      std::string end_marker;
      std::vector<cls_queue_entry> entries;
      auto total_entries = 0U;
      {
        librados::ObjectReadOperation op;
        op.assert_exists();
        bufferlist obl;
        int rval;
        rados::cls::lock::assert_locked(&op, queue_name+"_lock", 
          ClsLockType::EXCLUSIVE,
          lock_cookie, 
          "" /*no tag*/);
        cls_2pc_queue_list_entries(op, start_marker, max_elements, &obl, &rval);
        // check ownership and list entries in one batch
        auto ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), nullptr, yield);
        if (ret == -ENOENT) {
          // queue was deleted
          topics_persistency_tracker.erase(queue_name);
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name
                              << ". was removed. processing will stop" << dendl;
          return;
        }
        if (ret == -EBUSY) {
          topics_persistency_tracker.erase(queue_name);
          ldpp_dout(this, 10)
              << "WARNING: queue: " << queue_name
              << " ownership moved to another daemon. processing will stop"
              << dendl;
          return;
        }
        if (ret < 0) {
          ldpp_dout(this, 5) << "WARNING: failed to get list of entries in queue and/or lock queue: " 
            << queue_name << ". error: " << ret << " (will retry)" << dendl;
          continue;
        }
        ret = cls_2pc_queue_list_entries_result(obl, entries, &truncated, end_marker);
        if (ret < 0) {
          ldpp_dout(this, 5) << "WARNING: failed to parse list of entries in queue: " 
            << queue_name << ". error: " << ret << " (will retry)" << dendl;
          continue;
        }
      }
      total_entries = entries.size();
      if (total_entries == 0) {
        // nothing in the queue
        continue;
      }
      // log when queue is not idle
      ldpp_dout(this, 20) << "INFO: found: " << total_entries << " entries in: " << queue_name <<
        ". end marker is: " << end_marker << dendl;
      rgw_pubsub_topic topic_info;
      if (get_topic_info(queue_name, entries.front(), topic_info, yield) < 0) {
        continue;
      }
      RGWPubSubEndpoint::Ptr push_endpoint;
      try {
        push_endpoint = RGWPubSubEndpoint::create(
            topic_info.dest.push_endpoint, topic_info.dest.arn_topic,
            RGWHTTPArgs(topic_info.dest.push_endpoint_args, this), cct);
        ldpp_dout(this, 20)
            << "INFO: push endpoint created: " << topic_info.dest.push_endpoint
            << dendl;
      } catch (const RGWPubSubEndpoint::configuration_error& e) {
        ldpp_dout(this, 5) << "WARNING: failed to create push endpoint: "
                           << topic_info.dest.push_endpoint
                           << ". error: " << e.what()
                           << " (will retry sending events) " << dendl;
        continue;
      }
      auto stop_processing = false;
      auto remove_entries = false;
      auto entry_idx = 1U;
      tokens_waiter tw(this);
      std::vector<bool> needs_migration_vector(entries.size(), false);
      for (auto& entry : entries) {
        if (stop_processing) {
          break;
        }

        entries_persistency_tracker& notifs_persistency_tracker = topics_persistency_tracker[queue_name];
        tokens_waiter::token token(&tw);
        boost::asio::spawn(yield, std::allocator_arg, make_stack_allocator(),
          [this, &is_idle, &notifs_persistency_tracker, &queue_name, entry_idx,
           total_entries, &end_marker, &remove_entries, &stop_processing,
           token = std::move(token), &entry, &needs_migration_vector,
           push_endpoint = push_endpoint.get(),
           &topic_info](boost::asio::yield_context yield) {
            auto& persistency_tracker = notifs_persistency_tracker[entry.marker];
            int result_code;
            auto result =
                process_entry(this->get_cct()->_conf, persistency_tracker,
                              entry, push_endpoint, topic_info, yield, result_code);
            if (result == EntryProcessingResult::Successful || result == EntryProcessingResult::Expired
                || result == EntryProcessingResult::Migrating) {
              ldpp_dout(this, 20) << "INFO: processing of entry: " << entry.marker
                << " (" << entry_idx << "/" << total_entries << ") from: " << queue_name << " "
                << entryProcessingResultString[static_cast<unsigned int>(result)] << dendl;
              remove_entries = true;
              needs_migration_vector[entry_idx - 1] = (result == EntryProcessingResult::Migrating);
              notifs_persistency_tracker.erase(entry.marker);
              is_idle = false;
              if (result == EntryProcessingResult::Expired && perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
              return;
            }
            if (set_min_marker(end_marker, entry.marker) < 0) {
              ldpp_dout(this, 1) << "ERROR: cannot determine minimum between malformed markers: " << end_marker << ", " << entry.marker << dendl;
            } else {
              ldpp_dout(this, 20) << "INFO: new end marker for removal: " << end_marker << " from: " << queue_name << dendl;
            }
            if (result == EntryProcessingResult::Sleeping) {
              ldpp_dout(this, 20) << "INFO: skipped processing of entry: " << entry.marker
                << " (" << entry_idx << "/" << total_entries << ") from: " << queue_name << dendl;
            } else {
              is_idle = (result_code == -EBUSY);
              ldpp_dout(this, 20) << "INFO: failed processing of entry: " <<
                entry.marker << " (" << entry_idx << "/" << total_entries << ") from: " << queue_name <<
                " result code: " << cpp_strerror(-result_code) << dendl;
            }
            stop_processing = true;
        }, [] (std::exception_ptr eptr) {
          if (eptr) std::rethrow_exception(eptr);
        });
        ++entry_idx;
      }

      if (!entries.empty()) {
        // wait for all pending work to finish
        tw.async_wait(yield);
      }

      // delete all published entries from queue
      if (remove_entries) {
        std::vector<cls_queue_entry> entries_to_migrate;
        uint64_t index = 0;
        uint64_t dequeued_bytes = 0;

        for (const auto& entry: entries) {
          if (end_marker == entry.marker) {
            break;
          }
          dequeued_bytes += entry.data.length();
          if (needs_migration_vector[index]) {
            ldpp_dout(this, 20) << "INFO: migrating entry " << entry.marker << " from: " << queue_name  << dendl;
            entries_to_migrate.push_back(entry);
          }
          index++;
        }

        uint64_t entries_to_remove = index;
        librados::ObjectWriteOperation op;
        op.assert_exists();
        rados::cls::lock::assert_locked(&op, queue_name+"_lock", 
          ClsLockType::EXCLUSIVE,
          lock_cookie, 
          "" /*no tag*/);
        cls_2pc_queue_remove_entries(op, end_marker, entries_to_remove);
        // check ownership and deleted entries in one batch
        auto ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield);
        if (ret == -ENOENT) {
          // queue was deleted
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name
                              << ". was removed. processing will stop" << dendl;
          return;
        }
        if (ret == -EBUSY) {
          ldpp_dout(this, 10)
              << "WARNING: queue: " << queue_name
              << " ownership moved to another daemon. processing will stop"
              << dendl;
          return;
        }
        if (ret < 0) {
          ldpp_dout(this, 1) << "ERROR: failed to remove entries and/or lock queue up to: " << end_marker <<  " from queue: " 
            << queue_name << ". error: " << ret << dendl;
          return;
        } else {
          ldpp_dout(this, 20) << "INFO: removed entries up to: " << end_marker <<  " from queue: " << queue_name << dendl;
          if (dequeued_bytes > 0 && is_percolator_notify_enabled(cct)) {
            std::shared_ptr<rgw::percolator::NotifyCoordinator> perc_coord;
            const int pr = rados_store->getRados()->get_percolator_notify(this, perc_coord);
            if (pr < 0) {
              ldpp_dout(this, 5) << "WARNING: failed to get percolator notify coordinator on dequeue for queue: "
                                 << queue_name << ". error: " << pr << dendl;
            } else if (perc_coord) {
              const int pret = perc_coord->dequeue(queue_name, dequeued_bytes);
              if (pret < 0) {
                ldpp_dout(this, 5) << "WARNING: failed to update percolator dequeue accounting for queue: "
                                   << queue_name << ". error: " << pret << dendl;
              }
            }
          }
        }

        // reserving and committing the migrating entries
        if (!entries_to_migrate.empty()) {
          std::vector<bufferlist> migration_vector;
          std::string tenant_name;
          // TODO: extract tenant name from queue_name once it is fixed
          uint64_t size_to_migrate = 0;
          uint64_t migrated_encoded_bytes = 0;
          RGWPubSub ps(rados_store, tenant_name, site);

          rgw_pubsub_topic topic;
          auto ret_of_get_topic = ps.get_topic(this, queue_name, topic,
                                               yield, nullptr);
          if (ret_of_get_topic < 0) {
            // we can't migrate entries without topic info
            ldpp_dout(this, 1) << "ERROR: failed to fetch topic: " << queue_name << " error: "
              << ret_of_get_topic << ". Aborting migration!" << dendl;
            return;
          }

          for (auto entry: entries_to_migrate) {
            event_entry_t event_entry;
            auto iter = entry.data.cbegin();
            try {
              decode(event_entry, iter);
            } catch (buffer::error& err) {
              ldpp_dout(this, 5) << "WARNING: failed to decode entry. error: " << err.what() << dendl;
              continue;
            }
            size_to_migrate += entry.data.length();
            event_entry.creation_time = ceph::coarse_real_clock::now();
            event_entry.time_to_live = topic.dest.time_to_live;
            event_entry.max_retries = topic.dest.max_retries;
            event_entry.retry_sleep_duration = topic.dest.retry_sleep_duration;

            bufferlist bl;
            encode(event_entry, bl);
            migrated_encoded_bytes += bl.length();
            migration_vector.push_back(bl);
          }

          cls_2pc_reservation::id_t reservation_id;
          buffer::list obl;
          int rval;
          op = librados::ObjectWriteOperation();
          cls_2pc_queue_reserve(op, size_to_migrate, migration_vector.size(), &obl, &rval);
          ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield, librados::OPERATION_RETURNVEC);
          if (ret < 0) {
            ldpp_dout(this, 1) << "ERROR: failed to reserve migration space on queue: " << queue_name << ". error: " << ret << dendl;
            return;
          }
          ret = cls_2pc_queue_reserve_result(obl, reservation_id);
          if (ret < 0) {
            ldpp_dout(this, 1) << "ERROR: failed to parse reservation id for migration. error: " << ret << dendl;
            return;
          }

          op = librados::ObjectWriteOperation();
          cls_2pc_queue_commit(op, migration_vector, reservation_id);
          ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield);
          reservation_id = cls_2pc_reservation::NO_ID;
          if (ret < 0) {
            ldpp_dout(this, 1) << "ERROR: failed to commit reservation to queue: " << queue_name << ". error: " << ret << dendl;
          } else if (migrated_encoded_bytes > 0 && is_percolator_notify_enabled(cct)) {
            std::shared_ptr<rgw::percolator::NotifyCoordinator> perc_coord;
            const int pr = rados_store->getRados()->get_percolator_notify(this, perc_coord);
            if (pr == 0 && perc_coord) {
              const uint64_t ttl_sec = get_notify_reservation_ttl_sec(cct);
              const uint64_t max_q_size = get_notify_max_queue_size(cct);
              (void)perc_coord->commit(
                  queue_name, /*res_id=*/0, migrated_encoded_bytes,
                  max_q_size, ttl_sec, queue_name);
            }
          }
        }
      }

      // updating perfcounters with topic stats
      uint64_t entries_size;
      uint32_t entries_number;
      const auto ret = cls_2pc_queue_get_topic_stats(rados_ioctx, queue_name, entries_number, entries_size);
      if (ret < 0) {
        ldpp_dout(this, 1) << "ERROR: topic stats for topic: " << queue_name << ". error: " << ret << dendl;
      } else {
        queue_counters_container.set(l_rgw_persistent_topic_len, entries_number);
        queue_counters_container.set(l_rgw_persistent_topic_size, entries_size);
      }
    }
    ldpp_dout(this, 5) << "INFO: manager stopped. done processing for queue: " << queue_name << dendl;
  }

  // lits of owned queues
  using owned_queues_t = std::unordered_set<std::string>;

  // process all queues
  // find which of the queues is owned by this daemon and process it
  void process_queues(boost::asio::yield_context yield) {
    auto has_error = false;
    owned_queues_t owned_queues;
    size_t processed_queue_count = 0;

    std::vector<std::string> queue_gc;
    std::mutex queue_gc_lock;
    auto& rados_ioctx = rados_store->getRados()->get_notif_pool_ctx();
    auto next_check_time = ceph::coarse_real_clock::zero();
    while (!shutdown) {
      // both the refresh period and the ownership timeout are derived from the
      // same read, so the renewal cadence always stays shorter than the lock
      // duration, even if the option is changed at runtime
      const auto queues_update_period = std::chrono::seconds(
          cct->_conf.get_val<uint64_t>("rgw_topic_ownership_update_period"));
      const utime_t failover_time = utime_t(queues_update_period*3);
      // check if queue list needs to be refreshed
      if (ceph::coarse_real_clock::now() > next_check_time) {
        next_check_time = ceph::coarse_real_clock::now() + queues_update_period;
        const auto tp = ceph::coarse_real_time::clock::to_time_t(next_check_time);
        ldpp_dout(this, 20) << "INFO: processing queue list. next queues processing will happen at: " << std::ctime(&tp) << dendl;
      } else {
        // short sleep duration to prevent busy wait when refreshing queue list
        // or retrying after error
        async_sleep(yield, queues_update_retry);
        if (!has_error) {
          // in case of error we will retry
          continue;
        }
      }

      queues_t queues;
      auto ret = read_queue_list(queues, yield);
      if (ret < 0) {
        has_error = true;
        continue;
      }

      for (const auto& queue_name : queues) {
        // try to lock the queue to check if it is owned by this rgw
        // or if ownership needs to be taken
        librados::ObjectWriteOperation op;
        op.assert_exists();
        rados::cls::lock::lock(&op, queue_name+"_lock",
              ClsLockType::EXCLUSIVE,
              lock_cookie,
              "" /*no tag*/,
              lock_description,
              failover_time,
              LOCK_FLAG_MAY_RENEW);

        ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield);
        if (ret == -EBUSY) {
          // lock is already taken by another RGW
          ldpp_dout(this, 20) << "INFO: queue: " << queue_name << " owned (locked) by another daemon" << dendl;
          // if queue was owned by this RGW, processing should be stopped, queue would be deleted from list afterwards
          continue;
        }
        if (ret == -ENOENT) {
          // queue is deleted - processing will stop the next time we try to read from the queue
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " should not be locked - already deleted" << dendl;
          continue;
        }
        if (ret < 0) {
          // failed to lock for another reason, continue to process other queues
          ldpp_dout(this, 1) << "ERROR: failed to lock queue: " << queue_name << ". error: " << ret << dendl;
          has_error = true;
          continue;
        }
        // add queue to list of owned queues
        if (owned_queues.insert(queue_name).second) {
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " now owned (locked) by this daemon" << dendl;
          // start processing this queue
          boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
                             [this, &queue_gc, &queue_gc_lock, queue_name, &processed_queue_count](boost::asio::yield_context yield) {
            ++processed_queue_count;
            process_queue(queue_name, yield);
            // if queue processing ended, it means that the queue was removed or not owned anymore
            const auto ret = unlock_queue(queue_name, yield);
            if (ret < 0) {
              ldpp_dout(this, 5) << "WARNING: failed to unlock queue: " << queue_name << " with error: " <<
                ret << " (ownership would still move if not renewed)" << dendl;
            } else {
              ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " not locked (ownership can move)" << dendl;
            }
            // mark it for deletion
            std::lock_guard lock_guard(queue_gc_lock);
            queue_gc.push_back(queue_name);
            --processed_queue_count;
            ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " marked for removal" << dendl;
          }, [] (std::exception_ptr eptr) {
            if (eptr) std::rethrow_exception(eptr);
          });
        } else {
          ldpp_dout(this, 20) << "INFO: queue: " << queue_name << " ownership (lock) renewed" << dendl;
        }
      }
      // erase all queue that were deleted
      {
        std::lock_guard lock_guard(queue_gc_lock);
        std::for_each(queue_gc.begin(), queue_gc.end(), [this, &owned_queues](const std::string& queue_name) {
          topics_persistency_tracker.erase(queue_name);
          owned_queues.erase(queue_name);
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " was removed" << dendl;
        });
        queue_gc.clear();
      }
    }
    while (processed_queue_count > 0) {
      ldpp_dout(this, 20) << "INFO: manager stopped. " << processed_queue_count << " queues are still being processed" << dendl;
      async_sleep(yield, queues_update_retry);
    }
    ldpp_dout(this, 5) << "INFO: manager stopped. done processing all queues" << dendl;
  }

public:

  ~Manager() = default;

  void stop() {
    ldpp_dout(this, 5) << "INFO: manager received stop signal. shutting down..." << dendl;
    shutdown = true;
    work_guard.reset();
    if (worker.joinable()) {
      // try graceful shutdown first
      auto future = std::async(std::launch::async, [this]() {worker.join();});
      if (future.wait_for(queues_update_retry*2) == std::future_status::timeout) {
        // force stop if graceful shutdown takes too long
        if (!io_context.stopped()) {
          ldpp_dout(this, 5) << "INFO: force shutdown of manager" << dendl;
          io_context.stop();
        }
        worker.join();
      }
    }
    ldpp_dout(this, 5) << "INFO: manager shutdown ended" << dendl;
  }

  void init() {
    boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
        [this](boost::asio::yield_context yield) {
          process_queues(yield);
        }, [] (std::exception_ptr eptr) {
          if (eptr) std::rethrow_exception(eptr);
        });

    // start the worker threads to do the actual queue processing
    worker = std::thread([this]() {
      ceph_pthread_setname("notif-worker");
      try {
        ldpp_dout(this, 10) << "INFO: notification worker started" << dendl;
        io_context.run();
        ldpp_dout(this, 10) << "INFO: notification worker ended" << dendl;
      } catch (const std::exception& err) {
        ldpp_dout(this, 1) << "ERROR: notification worker failed with error: " << err.what() << dendl;
        throw err;
      }
    });
    ldpp_dout(this, 10) << "INfO: started notification manager" << dendl;
  }

  RGWRados* get_rados() const {
    return rados_store ? rados_store->getRados() : nullptr;
  }

  Manager(CephContext* _cct, rgw::sal::RadosStore* store, const SiteConfig& site) :
    cct(_cct),
    lock_cookie(gen_rand_alphanumeric(cct, COOKIE_LEN)),
    lock_description(cct->_conf->name.to_str()),
    work_guard(boost::asio::make_work_guard(io_context)),
    site(site),
    rados_store(store)
    {}
};

std::unique_ptr<Manager> s_manager;

bool init(const DoutPrefixProvider* dpp, rgw::sal::RadosStore* store,
          const SiteConfig& site) {
  if (s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to init notification manager: already exists" << dendl;
    return false;
  }
  if (!RGWPubSubEndpoint::init_all(dpp->get_cct())) {
    return false;
  }
  // TODO: take conf from CephContext
  s_manager = std::make_unique<Manager>(dpp->get_cct(), store, site);
  s_manager->init();
  return true;
}

void shutdown() {
  if (!s_manager) return;
  RGWPubSubEndpoint::shutdown_all();
  s_manager->stop();
  s_manager.reset();
}

int add_persistent_topic(const DoutPrefixProvider* dpp, librados::IoCtx& rados_ioctx,
                         const std::string& topic_queue, optional_yield y)
{
  if (topic_queue == Q_LIST_OBJECT_NAME) {
    ldpp_dout(dpp, 1) << "ERROR: topic name cannot be: " << Q_LIST_OBJECT_NAME << " (conflict with queue list object name)" << dendl;
    return -EINVAL;
  }
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_2pc_queue_init(op, topic_queue, MAX_QUEUE_SIZE);
  auto ret = rgw_rados_operate(dpp, rados_ioctx, topic_queue, std::move(op), y);
  if (ret == -EEXIST) {
    // queue already exists - nothing to do
    ldpp_dout(dpp, 20) << "INFO: queue for topic: " << topic_queue << " already exists. nothing to do" << dendl;
    return 0;
  }
  if (ret < 0) {
    // failed to create queue
    ldpp_dout(dpp, 1) << "ERROR: failed to create queue for topic: " << topic_queue << ". error: " << ret << dendl;
    return ret;
  }

  bufferlist empty_bl;
  std::map<std::string, bufferlist> new_topic{{topic_queue, empty_bl}};
  op = librados::ObjectWriteOperation();
  op.omap_set(new_topic);
  ret = rgw_rados_operate(dpp, rados_ioctx, Q_LIST_OBJECT_NAME, std::move(op), y);
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to add queue: " << topic_queue << " to queue list. error: " << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "INFO: queue: " << topic_queue << " added to queue list"  << dendl;
  return 0;
}

int remove_persistent_topic(const DoutPrefixProvider* dpp, librados::IoCtx& rados_ioctx, const std::string& topic_queue, optional_yield y, RGWRados* rados_store) {
  auto cleanup_percolator_queue = [&]() {
    CephContext* const cct = dpp ? dpp->get_cct() : nullptr;
    if (!is_percolator_notify_enabled(cct)) {
      return;
    }
    RGWRados* rados = rados_store ? rados_store
                                  : (s_manager ? s_manager->get_rados() : nullptr);
    if (!rados) {
      return;
    }
    std::shared_ptr<rgw::percolator::NotifyCoordinator> perc_coord;
    const int pr = rados->get_percolator_notify(dpp, perc_coord);
    if (pr < 0) {
      ldpp_dout(dpp, 5) << "WARNING: failed to get percolator notify coordinator while cleaning queue: "
                        << topic_queue << ". error: " << pr << dendl;
      return;
    }
    if (perc_coord) {
      const int pret = perc_coord->delete_queue(topic_queue);
      if (pret < 0) {
        ldpp_dout(dpp, 5) << "WARNING: failed to clean percolator notify state for queue: "
                          << topic_queue << ". error: " << pret << dendl;
      }
    }
  };

  librados::ObjectWriteOperation op;
  op.remove();
  auto ret = rgw_rados_operate(dpp, rados_ioctx, topic_queue, std::move(op), y);
  if (ret == -ENOENT) {
    cleanup_percolator_queue();
    // queue already removed - nothing to do
    ldpp_dout(dpp, 20) << "INFO: queue for topic: " << topic_queue << " already removed. nothing to do" << dendl;
    return 0;
  }
  if (ret < 0) {
    // failed to remove queue
    ldpp_dout(dpp, 1) << "ERROR: failed to remove queue for topic: " << topic_queue << ". error: " << ret << dendl;
    return ret;
  }

  cleanup_percolator_queue();

  std::set<std::string> topic_to_remove{{topic_queue}};
  op = librados::ObjectWriteOperation();
  op.omap_rm_keys(topic_to_remove);
  ret = rgw_rados_operate(dpp, rados_ioctx, Q_LIST_OBJECT_NAME, std::move(op), y);
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to remove queue: " << topic_queue << " from queue list. error: " << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "INFO: queue: " << topic_queue << " removed from queue list"  << dendl;
  return 0;
}

rgw::sal::Object* get_object_with_attributes(
  const reservation_t& res, rgw::sal::Object* obj) {
  // in case of copy obj, the tags and metadata are taken from source
  const auto src_obj = res.src_object ? res.src_object : obj;
  if (src_obj->get_attrs().empty()) {
    if (!src_obj->get_bucket()) {
      src_obj->set_bucket(res.bucket);
    }
    const auto ret = src_obj->get_obj_attrs(res.yield, res.dpp);
    if (ret < 0) {
      ldpp_dout(res.dpp, 20) << "failed to get attributes from object: " << 
        src_obj->get_key() << ". ret = " << ret << dendl;
      return nullptr;
    }
  }
  return src_obj;
}

static inline void filter_amz_meta(meta_map_t& dest, const meta_map_t& src) {
  std::copy_if(src.cbegin(), src.cend(),
               std::inserter(dest, dest.end()),
               [](const auto& m) {
                 return (boost::algorithm::starts_with(m.first, RGW_AMZ_META_PREFIX));
               });
}


static inline void metadata_from_attributes(
  reservation_t& res, rgw::sal::Object* obj) {
  auto& metadata = res.x_meta_map;
  const auto src_obj = get_object_with_attributes(res, obj);
  if (!src_obj) {
    return;
  }
  res.metadata_fetched_from_attributes = true;
  for (auto& attr : src_obj->get_attrs()) {
    if (boost::algorithm::starts_with(attr.first, RGW_ATTR_META_PREFIX)) {
      std::string_view key(attr.first);
      key.remove_prefix(sizeof(RGW_ATTR_PREFIX)-1);
      // we want to pass a null terminated version
      // of the bufferlist, hence "to_str().c_str()"
      metadata.emplace(key, attr.second.to_str().c_str());
    }
  }
}

static inline void tags_from_attributes(
  const reservation_t& res, rgw::sal::Object* obj, KeyMultiValueMap& tags) {
  const auto src_obj = get_object_with_attributes(res, obj);
  if (!src_obj) {
    return;
  }
  const auto& attrs = src_obj->get_attrs();
  const auto attr_iter = attrs.find(RGW_ATTR_TAGS);
  if (attr_iter != attrs.end()) {
    auto bliter = attr_iter->second.cbegin();
    RGWObjTags obj_tags;
    try {
      ::decode(obj_tags, bliter);
    } catch(buffer::error&) {
      // not able to decode tags
      return;
    }
    tags = std::move(obj_tags.get_tags());
  }
}

// populate event from request
static inline void populate_event(reservation_t& res,
        rgw::sal::Object* obj,
        uint64_t size,
        const ceph::real_time& mtime, 
        const std::string& etag, 
        const std::string& version, 
        EventType event_type,
        rgw_pubsub_s3_event& event) {
  event.eventTime = mtime;
  event.eventName = to_event_string(event_type);
  event.userIdentity = res.user_id;    // user that triggered the change
  event.x_amz_request_id = res.req_id; // request ID of the original change
  event.x_amz_id_2 = res.store->getRados()->host_id; // RGW on which the change was made
  // configurationId is filled from notification configuration
  event.bucket_name = res.bucket->get_name();
  event.bucket_ownerIdentity = to_string(res.bucket->get_owner());
  const auto region = res.store->get_zone()->get_zonegroup().get_api_name();
  rgw::ARN bucket_arn(res.bucket->get_key());
  bucket_arn.region = region; 
  event.bucket_arn = to_string(bucket_arn);
  event.object_key = res.object_name ? *res.object_name : obj->get_name();
  event.object_size = size;
  event.object_etag = etag;
  event.object_versionId = version;
  event.awsRegion = region;
  // use timestamp as per key sequence id (hex encoded)
  const utime_t ts(real_clock::now());
  boost::algorithm::hex((const char*)&ts, (const char*)&ts + sizeof(utime_t), 
          std::back_inserter(event.object_sequencer));
  set_event_id(event.id, etag, ts);
  event.bucket_id = res.bucket->get_bucket_id();
  // pass meta data
  if (!res.metadata_fetched_from_attributes) {
    // either no metadata exist or no metadata filter was used
    metadata_from_attributes(res, obj);
  }
  event.x_meta_map = res.x_meta_map;
  // pass tags
  if (!res.tagset ||
      (*res.tagset).get_tags().empty()) {
    // try to fetch the tags from the attributes
    tags_from_attributes(res, obj, event.tags);
  } else {
    event.tags = (*res.tagset).get_tags();
  }
  // opaque data will be filled from topic configuration
}

static inline bool notification_match(reservation_t& res,
				      const rgw_pubsub_topic_filter& filter,
				      EventType event,
				      const RGWObjTags* req_tags) {
  if (!match(filter.events, event)) { 
    return false;
  }
  const auto obj = res.object;
  if (!match(filter.s3_filter.key_filter, 
        res.object_name ? *res.object_name : obj->get_name())) {
    return false;
  }

  if (!filter.s3_filter.metadata_filter.kv.empty()) {
    // metadata filter exists
    if (res.s) {
      filter_amz_meta(res.x_meta_map, res.s->info.x_meta_map);
    }
    metadata_from_attributes(res, obj);
    if (!match(filter.s3_filter.metadata_filter, res.x_meta_map)) {
      return false;
    }
  }

  if (!filter.s3_filter.tag_filter.kv.empty()) {
    // tag filter exists
    if (req_tags) {
      // tags in the request
      if (!match(filter.s3_filter.tag_filter, req_tags->get_tags())) {
        return false;
      }
    } else if (res.tagset && !(*res.tagset).get_tags().empty()) {
      // tags were cached in req_state
      if (!match(filter.s3_filter.tag_filter, (*res.tagset).get_tags())) {
        return false;
      }
    } else {
      // try to fetch tags from the attributes
      KeyMultiValueMap tags;
      tags_from_attributes(res, obj, tags);
      if (!match(filter.s3_filter.tag_filter, tags)) {
        return false;
      }
    }
  }

  return true;
}


static inline uint64_t get_target_shard(const DoutPrefixProvider* dpp, const std::string& bucket_name, const std::string& object_key, const uint64_t num_shards) {
  std::hash<std::string> hash_fn; 
  std::string hash_key = fmt::format("{}:{}", bucket_name, object_key);
  size_t hash = hash_fn(hash_key); 
  ldpp_dout(dpp, 20) << "INFO: Hash Value (hash) is:  " << hash << ". Hash Key: " << bucket_name << ":" << object_key << dendl; 
  return hash % num_shards; 
}

static inline std::string get_shard_name(const std::string& topic_name, const uint64_t& shard_id) {
  return (shard_id == 0) ? topic_name : fmt::format("{}.{}", topic_name, shard_id);
}

int publish_reserve(const DoutPrefixProvider* dpp,
                    const SiteConfig& site,
                    const EventTypeList& event_types,
                    reservation_t& res,
                    const RGWObjTags* req_tags) {
  res.reserve_time = ceph::coarse_mono_clock::now();
  rgw_pubsub_bucket_topics bucket_topics;
  if (all_zonegroups_support(site, zone_features::notification_v2) &&
      res.store->stat_topics_v1(res.user_tenant, res.yield, res.dpp) == -ENOENT) {
    auto ret = get_bucket_notifications(dpp, res.bucket, bucket_topics);
    if (ret < 0) {
      return ret;
    }
  } else {
    const RGWPubSub ps(res.store, res.user_tenant, site);
    const RGWPubSub::Bucket ps_bucket(ps, res.bucket);
    auto rc = ps_bucket.get_topics(res.dpp, bucket_topics, res.yield);
    if (rc < 0) {
      // failed to fetch bucket topics
      return rc;
    }
  }

  CephContext* const cct = dpp ? dpp->get_cct()
                               : (res.dpp ? res.dpp->get_cct()
                                          : (res.store ? res.store->ctx() : nullptr));
  const bool perc_enabled = is_percolator_notify_enabled(cct);
  std::shared_ptr<rgw::percolator::NotifyCoordinator> perc_coord;
  const uint64_t perc_ttl_sec = perc_enabled
      ? get_notify_reservation_ttl_sec(cct)
      : static_cast<uint64_t>(stale_reservations_period.count());
  const uint64_t perc_max_queue_size = perc_enabled
      ? get_notify_max_queue_size(cct)
      : MAX_QUEUE_SIZE;
  const auto effective_stale_period = std::chrono::seconds(perc_ttl_sec);

  for (auto& bucket_topic : bucket_topics.topics) {
    rgw_pubsub_topic_filter& topic_filter = bucket_topic.second;
    rgw_pubsub_topic& topic_cfg = topic_filter.topic;
    for (auto& event_type : event_types) {
      if (!notification_match(res, topic_filter, event_type, req_tags)) {
        // notification does not apply to req_state
        continue;
      }
      ldpp_dout(res.dpp, 20)
          << "INFO: notification: '" << topic_filter.s3_id << "' on topic: '"
          << topic_cfg.dest.arn_topic << "' and bucket: '"
          << res.bucket->get_name() << "' (unique topic: '" << topic_cfg.name
          << "') apply to event of type: '" << to_string(event_type) << "'"
          << dendl;

      // reload the topic in case it changed since the notification was added
      const std::string& topic_tenant = std::visit(fu2::overload(
          [] (const rgw_user& u) -> std::string { return u.tenant; },
          [] (const rgw_account_id& a) -> std::string { return a; }
          ), topic_cfg.owner);
      const RGWPubSub ps(res.store, topic_tenant, site);
      int ret = ps.get_topic(res.dpp, topic_cfg.dest.arn_topic,
                             topic_cfg, res.yield, nullptr);
      if (ret < 0) {
        ldpp_dout(res.dpp, 1)
            << "INFO: failed to load topic: " << topic_cfg.dest.arn_topic
            << ". error: " << ret
            << " while reserving persistent notification event" << dendl;
        if (ret == -ENOENT) {
          // either the topic is deleted but the corresponding notification
          // still exist or in v2 mode the notification could have synced first
          // but topic is not synced yet.
          continue;
        }
        ldpp_dout(res.dpp, 1)
            << "WARN: Using the stored topic from bucket notification struct."
            << dendl;
      }

      cls_2pc_reservation::id_t res_id = cls_2pc_reservation::NO_ID;
      uint64_t perc_res_id = 0;
      uint64_t target_shard = 0; 
      if (topic_cfg.dest.persistent) {
        // TODO: take default reservation size from conf
        constexpr auto DEFAULT_RESERVATION = 4 * 1024U;  // 4K
        res.size = DEFAULT_RESERVATION;
        const std::string bucket_name = res.bucket->get_name(); 
        const std::string object_key = res.object_name ? *res.object_name : res.object->get_name();
        const uint64_t num_shards = topic_cfg.dest.num_shards; 
        target_shard = get_target_shard(
            dpp, bucket_name, object_key, num_shards); 
        const auto shard_name = get_shard_name(topic_cfg.dest.persistent_queue, target_shard);
        ldpp_dout(res.dpp, 1) << "INFO: target_shard: " << shard_name << dendl;

        if (perc_enabled) {
          if (!perc_coord) {
            if (!res.store || !res.store->getRados()) {
              ldpp_dout(res.dpp, 0)
                  << "ERROR: rgw_percolator_notify enabled but RADOS store unavailable"
                  << dendl;
              return -ERR_SERVICE_UNAVAILABLE;
            }
            const int pr = res.store->getRados()->get_percolator_notify(res.dpp, perc_coord);
            if (pr < 0 || !perc_coord) {
              ldpp_dout(res.dpp, 0)
                  << "ERROR: failed to initialize Percolator notify coordinator on reserve: "
                  << pr << dendl;
              return (pr < 0) ? pr : -ERR_SERVICE_UNAVAILABLE;
            }
          }
          const int pret = perc_coord->reserve(
              shard_name, res.size, perc_max_queue_size, perc_ttl_sec,
              topic_cfg.dest.arn_topic, perc_res_id);
          if (pret < 0) {
            ldpp_dout(res.dpp, 1)
                << "ERROR: failed to reserve notification in percolator on queue: "
                << shard_name << ". error: " << pret << dendl;
            return (pret == -ENOSPC) ? -ERR_RATE_LIMITED : pret;
          }
        }

        auto qret = reserve_2pc_queue(
            res.dpp, res.store->getRados()->get_notif_pool_ctx(), shard_name,
            res.size, 1, res.yield, perc_enabled, effective_stale_period, res_id);
        if (qret < 0) {
          if (perc_coord && perc_res_id != 0) {
            (void)perc_coord->abort(shard_name, perc_res_id);
          }
          ldpp_dout(res.dpp, 1)
              << "ERROR: failed to reserve notification on queue: "
              << shard_name << ". error: " << qret << dendl;
          // if no space is left in queue we ask client to slow down
          return (qret == -ENOSPC) ? -ERR_RATE_LIMITED : qret;
        }
      }

      res.topics.emplace_back(topic_filter.s3_id, topic_cfg, res_id, event_type,
                              target_shard, perc_res_id);
    }
  }
  return 0;
}

int publish_commit(rgw::sal::Object* obj,
		   uint64_t size,
		   const ceph::real_time& mtime,
		   const std::string& etag,
		   const std::string& version,
		   reservation_t& res,
		   const DoutPrefixProvider* dpp)
{
  CephContext* const cct = dpp ? dpp->get_cct()
                               : (res.dpp ? res.dpp->get_cct()
                                          : (res.store ? res.store->ctx() : nullptr));
  const bool perc_enabled = is_percolator_notify_enabled(cct);
  std::shared_ptr<rgw::percolator::NotifyCoordinator> perc_coord;
  const uint64_t perc_ttl_sec = perc_enabled
      ? get_notify_reservation_ttl_sec(cct)
      : static_cast<uint64_t>(stale_reservations_period.count());
  const uint64_t perc_max_queue_size = perc_enabled
      ? get_notify_max_queue_size(cct)
      : MAX_QUEUE_SIZE;
  const auto effective_stale_period = std::chrono::seconds(perc_ttl_sec);

  for (auto& topic : res.topics) {
    if (topic.cfg.dest.persistent &&
        topic.res_id == cls_2pc_reservation::NO_ID &&
        topic.perc_res_id == 0) {
      // nothing to commit or already committed/aborted
      continue;
    }
    event_entry_t event_entry;
    populate_event(res, obj, size, mtime, etag, version, topic.event_type,
                   event_entry.event);
    event_entry.event.configurationId = topic.configurationId;
    event_entry.event.opaque_data = topic.cfg.opaque_data;
    if (topic.cfg.dest.persistent) { 
      event_entry.push_endpoint = std::move(topic.cfg.dest.push_endpoint);
      event_entry.push_endpoint_args =
	std::move(topic.cfg.dest.push_endpoint_args);
      event_entry.arn_topic = topic.cfg.dest.arn_topic;
      event_entry.creation_time = ceph::coarse_real_clock::now();
      event_entry.time_to_live = topic.cfg.dest.time_to_live;
      event_entry.max_retries = topic.cfg.dest.max_retries;
      event_entry.retry_sleep_duration = topic.cfg.dest.retry_sleep_duration;
      bufferlist bl;
      encode(event_entry, bl);
      uint64_t target_shard = topic.shard_id;
      const auto shard_name = get_shard_name(topic.cfg.dest.persistent_queue, target_shard);  
      ldpp_dout(res.dpp, 1) << "INFO: target_shard: " << shard_name << dendl;

      const uint64_t actual_bytes = bl.length();
      bool perc_committed = false;
      bool perc_was_reaped = false;
      if (perc_enabled) {
        if (!perc_coord) {
          if (!res.store || !res.store->getRados()) {
            ldpp_dout(dpp, 0)
                << "ERROR: rgw_percolator_notify enabled but RADOS store unavailable"
                << dendl;
            return -ERR_SERVICE_UNAVAILABLE;
          }
          const int pr = res.store->getRados()->get_percolator_notify(dpp, perc_coord);
          if (pr < 0 || !perc_coord) {
            ldpp_dout(dpp, 0)
                << "ERROR: failed to initialize Percolator notify coordinator on commit: "
                << pr << dendl;
            return (pr < 0) ? pr : -ERR_SERVICE_UNAVAILABLE;
          }
        }
        const int pret = perc_coord->commit(
            shard_name, topic.perc_res_id, actual_bytes,
            perc_max_queue_size, perc_ttl_sec, topic.cfg.dest.arn_topic,
            &perc_was_reaped);
        if (pret < 0) {
          ldpp_dout(dpp, 1)
              << "ERROR: failed to commit notification in percolator on queue: "
              << shard_name << ". error: " << pret << dendl;
          return (pret == -ENOSPC) ? -ERR_RATE_LIMITED : pret;
        }
        topic.perc_res_id = 0;
        perc_committed = true;
      }

      auto compensate_perc = [&]() {
        if (perc_committed && perc_coord) {
          (void)perc_coord->dequeue(shard_name, actual_bytes);
          perc_committed = false;
        }
      };

      // Re-reserve safeguard (#74862) for aged or already-reaped reservations
      // when Percolator notification coordination is enabled.
      if (perc_committed && bl.length() <= res.size) {
        const auto age = ceph::coarse_mono_clock::is_zero(res.reserve_time)
            ? ceph::coarse_mono_clock::duration::zero()
            : (ceph::coarse_mono_clock::now() - res.reserve_time);
        const auto half_stale_period =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                effective_stale_period) / 2;
        if (age > half_stale_period || perc_was_reaped) {
          int ret = -ENOENT;
          if (topic.res_id != cls_2pc_reservation::NO_ID) {
            librados::ObjectWriteOperation op;
            cls_2pc_queue_commit(op, {bl}, topic.res_id);
            ret = rgw_rados_operate(
                dpp, res.store->getRados()->get_notif_pool_ctx(),
                shard_name, std::move(op), res.yield);
            if (ret == 0) {
              topic.res_id = cls_2pc_reservation::NO_ID;
              continue;
            }
          }
          if (ret == -ENOENT) {
            ret = reserve_2pc_queue(
                dpp, res.store->getRados()->get_notif_pool_ctx(), shard_name,
                bl.length(), 1, res.yield, perc_committed,
                effective_stale_period, topic.res_id);
            if (ret < 0) {
              ldpp_dout(dpp, 1) << "ERROR: failed to reserve again on queue: "
                                << shard_name << ". error: " << ret << dendl;
              topic.res_id = cls_2pc_reservation::NO_ID;
              compensate_perc();
              continue;
            }
          }
        }
      }

      if (bl.length() > res.size) {
        // try to make a larger reservation, fail only if this is not possible
        ldpp_dout(dpp, 5) << "WARNING: committed size: " << bl.length()
			  << " exceeded reserved size: " << res.size
			  <<
          " . trying to make a larger reservation on queue:" << shard_name
			  << dendl;
        // first cancel the existing reservation
        if (topic.res_id != cls_2pc_reservation::NO_ID) {
          librados::ObjectWriteOperation op;
          cls_2pc_queue_abort(op, topic.res_id);
          auto ret = rgw_rados_operate(
            dpp, res.store->getRados()->get_notif_pool_ctx(),
            shard_name, std::move(op),
            res.yield);
          if (ret < 0) {
            ldpp_dout(dpp, 1) << "ERROR: failed to abort reservation: "
                              << topic.res_id <<
              " when trying to make a larger reservation on queue: " << shard_name
                              << ". error: " << ret << dendl;
            compensate_perc();
            return ret;
          }
          topic.res_id = cls_2pc_reservation::NO_ID;
        }
        // now try to make a bigger one
        auto ret = reserve_2pc_queue(
            dpp, res.store->getRados()->get_notif_pool_ctx(), shard_name,
            bl.length(), 1, res.yield, perc_committed,
            effective_stale_period, topic.res_id);
        if (ret < 0) {
          ldpp_dout(dpp, 1) << "ERROR: failed to reserve extra space on queue: "
			    << shard_name
			    << ". error: " << ret << dendl;
          compensate_perc();
          return (ret == -ENOSPC) ? -ERR_RATE_LIMITED : ret;
        }
      } else if (topic.res_id == cls_2pc_reservation::NO_ID) {
        auto ret = reserve_2pc_queue(
            dpp, res.store->getRados()->get_notif_pool_ctx(), shard_name,
            bl.length(), 1, res.yield, perc_committed,
            effective_stale_period, topic.res_id);
        if (ret < 0) {
          ldpp_dout(dpp, 1) << "ERROR: failed to re-reserve space on queue: "
                            << shard_name << ". error: " << ret << dendl;
          compensate_perc();
          return (ret == -ENOSPC) ? -ERR_RATE_LIMITED : ret;
        }
      }
      std::vector<buffer::list> bl_data_vec{std::move(bl)};
      librados::ObjectWriteOperation op;
      cls_2pc_queue_commit(op, bl_data_vec, topic.res_id);
      topic.res_id = cls_2pc_reservation::NO_ID;
      auto pcc_arg = make_unique<PublishCommitCompleteArg>(shard_name, dpp->get_cct());
      aio_completion_ptr completion{librados::Rados::aio_create_completion(pcc_arg.get(), publish_commit_completion)};
      auto& io_ctx = res.store->getRados()->get_notif_pool_ctx();
      if (const int ret = io_ctx.aio_operate(shard_name, completion.get(), &op); ret < 0) {
        ldpp_dout(dpp, 1) << "ERROR: failed to commit reservation to queue: "
                          << shard_name << ". error: " << ret << dendl;
        compensate_perc();
        return ret;
      }
      // args will be released inside the callback
      pcc_arg.release();
    } else {
      try {
        // TODO add endpoint LRU cache
        const auto push_endpoint = RGWPubSubEndpoint::create(
	  topic.cfg.dest.push_endpoint,
	  topic.cfg.dest.arn_topic,
	  RGWHTTPArgs(topic.cfg.dest.push_endpoint_args, dpp),
	  dpp->get_cct());
        ldpp_dout(res.dpp, 20) << "INFO: push endpoint created: "
			       << topic.cfg.dest.push_endpoint << dendl;
        const auto ret = push_endpoint->send(dpp, event_entry.event, res.yield);
        if (ret < 0) {
          ldpp_dout(dpp, 1)
              << "ERROR: failed to push sync notification event with error: "
              << ret << " for event with " << event_entry << dendl;
          if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
          return ret;
        }
        if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_ok);
      } catch (const RGWPubSubEndpoint::configuration_error& e) {
        ldpp_dout(dpp, 1) << "ERROR: failed to create push endpoint for sync "
                             "notification event  with  error: "
                          << e.what() << " event with " << event_entry << dendl;
        if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
        return -EINVAL;
      }
    }
  }
  return 0;
}

int publish_abort(reservation_t& res) {
  CephContext* const cct = res.dpp ? res.dpp->get_cct()
                                   : (res.store ? res.store->ctx() : nullptr);
  const bool perc_enabled = is_percolator_notify_enabled(cct);
  std::shared_ptr<rgw::percolator::NotifyCoordinator> perc_coord;

  for (auto& topic : res.topics) {
    if (!topic.cfg.dest.persistent ||
        (topic.res_id == cls_2pc_reservation::NO_ID && topic.perc_res_id == 0)) {
      // nothing to abort or already committed/aborted
      continue;
    }
    uint64_t target_shard = topic.shard_id;   
    const auto shard_name = get_shard_name(topic.cfg.dest.persistent_queue, target_shard);   
    ldpp_dout(res.dpp, 1) << "INFO: target_shard: " << shard_name << dendl;

    if (perc_enabled && topic.perc_res_id != 0) {
      if (!perc_coord && res.store && res.store->getRados()) {
        const int pr = res.store->getRados()->get_percolator_notify(res.dpp, perc_coord);
        if (pr < 0) {
          ldpp_dout(res.dpp, 1) << "ERROR: failed to get percolator notify coordinator on abort for queue: "
                                << shard_name << ". error: " << pr << dendl;
        }
      }
      if (perc_coord) {
        const int pret = perc_coord->abort(shard_name, topic.perc_res_id);
        if (pret < 0) {
          ldpp_dout(res.dpp, 1) << "ERROR: failed to abort percolator reservation: "
                                << topic.perc_res_id << " from queue: " << shard_name
                                << ". error: " << pret << dendl;
        } else {
          topic.perc_res_id = 0;
        }
      }
    }

    if (topic.res_id != cls_2pc_reservation::NO_ID) {
      librados::ObjectWriteOperation op;
      cls_2pc_queue_abort(op, topic.res_id);
      const auto ret = rgw_rados_operate(
        res.dpp, res.store->getRados()->get_notif_pool_ctx(),
        shard_name, std::move(op), res.yield);
      if (ret < 0) {
        ldpp_dout(res.dpp, 1) << "ERROR: failed to abort reservation: "
                              << topic.res_id <<
          " from queue: " << shard_name << ". error: " << ret << dendl;
        return ret;
      }
      topic.res_id = cls_2pc_reservation::NO_ID;
    }
  }
  return 0;
}

int get_persistent_queue_stats(const DoutPrefixProvider *dpp, librados::IoCtx &rados_ioctx,
                               ShardNamesView shards, rgw_topic_stats &stats, optional_yield y)
{
  // TODO: use optional_yield instead calling rados_ioctx.operate() synchronously
  cls_2pc_reservations reservations;
  uint32_t shard_entries; 
  uint64_t shard_size;

  stats.queue_reservations = 0; 
  stats.queue_size = 0; 
  stats.queue_entries = 0; 
  stats.shard_owners.clear();
  for(const auto& shard_name: shards){
    auto ret = cls_2pc_queue_list_reservations(rados_ioctx, shard_name, reservations);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to read shard: "<< shard_name << "'s list reservation: " << ret << dendl;
      return ret;
    }
    stats.queue_reservations += reservations.size();
    shard_entries = 0; 
    shard_size = 0; 
    ret = cls_2pc_queue_get_topic_stats(rados_ioctx, shard_name, shard_entries, shard_size);
    stats.queue_size += shard_size; 
    stats.queue_entries += shard_entries;
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to get the size or number of entries for queue shard: " << shard_name << ret << dendl;
      return ret;
    }

    // the owner of the shard is the holder of its lock. a shard which is not
    // owned by any gateway has no locker, and is reported without an owner
    rgw_topic_shard_owner owner;
    owner.shard_name = shard_name;
    std::map<rados::cls::lock::locker_id_t, rados::cls::lock::locker_info_t> lockers;
    ClsLockType lock_type = ClsLockType::NONE;
    std::string tag;
    ret = rados::cls::lock::get_lock_info(&rados_ioctx, shard_name,
                                          shard_name + "_lock", &lockers,
                                          &lock_type, &tag);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to get lock info for queue shard: " << shard_name << ". error: " << ret << dendl;
      return ret;
    }
    if (!lockers.empty()) {
      // the lock is exclusive, so there is at most one locker
      const auto& info = lockers.begin()->second;
      owner.lock = rgw_topic_shard_lock{info.description,
                                        info.addr.get_legacy_str(),
                                        info.expiration};
    }
    stats.shard_owners.push_back(std::move(owner));
  }
  return 0;
}

reservation_t::reservation_t(const DoutPrefixProvider* _dpp,
			     rgw::sal::RadosStore* _store,
			     const req_state* _s,
			     rgw::sal::Object* _object,
			     rgw::sal::Object* _src_object,
			     const std::string* _object_name,
			     optional_yield y) :
  dpp(_s), store(_store), s(_s), size(0) /* XXX */,
  object(_object), src_object(_src_object), bucket(_s->bucket.get()),
  object_name(_object_name),
  tagset(_s->tagset),
  metadata_fetched_from_attributes(false),
  user_id(to_string(_s->owner.id)),
  user_tenant(_s->user->get_id().tenant),
  req_id(_s->trans_id),
  yield(y)
{
  filter_amz_meta(x_meta_map, _s->info.x_meta_map);
}

reservation_t::reservation_t(const DoutPrefixProvider* _dpp,
			     rgw::sal::RadosStore* _store,
			     rgw::sal::Object* _object,
			     rgw::sal::Object* _src_object,
			     rgw::sal::Bucket* _bucket,
			     const std::string& _user_id,
			     const std::string& _user_tenant,
			     const std::string& _req_id,
			     optional_yield y) :
    dpp(_dpp), store(_store), s(nullptr), size(0) /* XXX */,
    object(_object), src_object(_src_object), bucket(_bucket),
    object_name(nullptr),
    metadata_fetched_from_attributes(false),
    user_id(_user_id),
    user_tenant(_user_tenant),
    req_id(_req_id),
    yield(y)
{}

reservation_t::~reservation_t() {
  publish_abort(*this);
}

void rgw_topic_stats::dump(Formatter *f) const {
  f->open_object_section("Topic Stats");
  f->dump_int("Reservations", queue_reservations);
  f->dump_int("Size", queue_size);
  f->dump_int("Entries", queue_entries);
  f->open_array_section("Shards");
  for (const auto& shard : shard_owners) {
    f->open_object_section("Shard");
    f->dump_string("Name", shard.shard_name);
    if (shard.lock) {
      f->dump_string("Owner", shard.lock->owner);
      f->dump_string("Owner Address", shard.lock->owner_addr);
      f->dump_stream("Ownership Expiration") << shard.lock->expiration;
    }
    f->close_section();
  }
  f->close_section();
  f->close_section();
}

} // namespace rgw::notify
