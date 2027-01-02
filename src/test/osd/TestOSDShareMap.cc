// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "common/async/context_pool.h"
#include "common/ceph_time.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "os/ObjectStore.h"
#include "osd/OSD.h"
#include "osd/Session.h"

class TestOSDShareMap : public OSD {
public:
  using OSD::OSD;

  void share_map(Connection *con, const OSDMapRef &osdmap) {
    service.maybe_share_map(con, osdmap, osdmap->get_epoch());
  }
};

// The heartbeat dispatch threads and the op threads share maps with the same
// peer at the same time. Neither may keep the other from running, also when
// only one thread can run at a time (valgrind).
TEST(TestOSDShareMap, concurrent_share_map) {
  // as in QA, but keep the log in memory
  g_ceph_context->_conf.set_val("debug_osd", "0/20");
  g_ceph_context->_conf.apply_changes(nullptr);

  ceph::async::io_context_pool icp(1);
  auto store = ObjectStore::create(g_ceph_context, g_conf()->osd_objectstore,
                                   g_conf()->osd_data, g_conf()->osd_journal);
  Messenger *ms = Messenger::create(g_ceph_context, "async+posix",
                                    entity_name_t::OSD(0), "share_map",
                                    getpid());
  ms->set_cluster_protocol(CEPH_OSD_PROTOCOL);
  ms->set_default_policy(Messenger::Policy::stateless_server(0));
  ms->bind(g_conf()->public_addr);
  MonClient mc(g_ceph_context, icp);
  mc.build_initial_monmap();
  auto osd = new TestOSDShareMap(g_ceph_context, std::move(store), 0,
                                 ms, ms, ms, ms, ms, ms, ms, &mc, "", "", icp);

  auto osdmap = std::make_shared<OSDMap>();
  osdmap->set_epoch(1);
  ConnectionRef con = ms->get_loopback_connection();
  con->set_priv(ceph::make_ref<Session>(g_ceph_context, con.get()));

  auto start = ceph::coarse_mono_clock::now();
  std::vector<std::thread> threads;
  for (int i = 0; i < 2; ++i) {
    threads.emplace_back([&] {
      for (int round = 0; round < 1000; ++round)
        osd->share_map(con.get(), osdmap);
    });
  }
  for (auto &t : threads)
    t.join();
  EXPECT_LT(ceph::coarse_mono_clock::now() - start, std::chrono::seconds(20));
  con->set_priv(nullptr);
}
