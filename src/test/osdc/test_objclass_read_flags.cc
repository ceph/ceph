#include <gtest/gtest.h>

#include <functional>

#include <boost/asio/io_context.hpp>

#include "cls/lock/cls_lock_client.h"
#include "cls/lock/cls_lock_ops.h"
#include "crush/CrushWrapper.h"
#include "global/global_context.h"
#include "include/rados.h"
#include "include/rados/librados.hpp"
#include "librados/AioCompletionImpl.h"
#include "librados/IoCtxImpl.h"
#include "librados/RadosClient.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"
#include "osdc/Objecter.h"
#include "test/osdc/RecordingConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

struct ObjclassReadParam {
  const char *read_policy;
  bool on_objclass;
  const char *min_split_size;

  int policy_flag() const
  {
    return std::string_view(read_policy) == "localize"
             ? CEPH_OSD_FLAG_LOCALIZE_READS
             : CEPH_OSD_FLAG_BALANCE_READS;
  }
};

std::ostream& operator<<(std::ostream& os, const ObjclassReadParam& p)
{
  return os << p.read_policy << "/on_objclass=" << p.on_objclass
            << "/min_split_size=" << p.min_split_size;
}

class ObjclassReadFlags
  : public ::testing::TestWithParam<ObjclassReadParam> {
protected:
  static constexpr int num_osds = 3;
  static constexpr int64_t pool_id = 1;
  static constexpr int primary = 0;
  static constexpr int local_replica = 2;
  const pg_t pgid{0, pool_id};
  const std::vector<int> acting = {0, 1, 2};

  boost::asio::io_context ioc;
  MonClient monc{g_ceph_context, ioc};
  std::unique_ptr<Messenger> msgr{
    Messenger::create_client_messenger(g_ceph_context, "client")};
  std::unique_ptr<Objecter> objecter;
  std::unique_ptr<librados::RadosClient> rados;
  librados::IoCtx io;
  std::map<int, ceph::ref_t<RecordingConnection>> cons;

  void SetUp() override
  {
    set_conf("rados_replica_read_policy", GetParam().read_policy);
    set_conf("rados_replica_read_policy_on_objclass",
             GetParam().on_objclass ? "true" : "false");
    set_conf("osd_min_split_replica_read_size", GetParam().min_split_size);

    rados = std::make_unique<librados::RadosClient>(g_ceph_context);
    objecter =
      std::make_unique<Objecter>(g_ceph_context, msgr.get(), &monc, ioc);
    objecter->init();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, num_osds) == 0);
    for (int i = 0; i < num_osds; i++) {
      map.set_state(i, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    }

    // One host per OSD, so that a localized read has somewhere to go.
    CrushWrapper crush;
    crush.create();
    OSDMap::_build_crush_types(crush);
    int rootid = 0;
    ceph_assert(crush.add_bucket(0, CRUSH_BUCKET_STRAW2, CRUSH_HASH_DEFAULT,
                                 crush.get_type_id("root"), 0, nullptr,
                                 nullptr, &rootid) == 0);
    crush.set_item_name(rootid, "default");
    for (int osd = 0; osd < num_osds; osd++) {
      std::map<std::string, std::string> loc = {
        {"root", "default"},
        {"host", "host" + std::to_string(osd)}};
      crush.insert_item(g_ceph_context, osd, 1.0, "osd." + std::to_string(osd),
                        loc);
    }
    crush.finalize();
    OSDMap::Incremental crush_inc(map.get_epoch() + 1);
    crush_inc.fsid = map.get_fsid();
    crush.encode(crush_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
    map.apply_incremental(crush_inc);

    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = num_osds;
    pool.min_size = 1;
    pool.set_flag(pg_pool_t::FLAG_CLIENT_SPLIT_READS);
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, pool_id, pool);
    OSDMapTestHelpers::set_pg_acting(map, pgid, acting);

    objecter->start(&map);
    objecter->crush_location =
      {{"host", "host" + std::to_string(local_replica)}};

    monc.sub_want("osdmap", map.get_epoch() + 100, CEPH_SUBSCRIBE_ONETIME);

    for (int osd = 0; osd < num_osds; osd++) {
      auto s = new Objecter::OSDSession(g_ceph_context, osd, ioc.get_executor());
      cons[osd] = ceph::make_ref<RecordingConnection>(osd);
      s->con = cons[osd];
      s->con->set_priv(RefCountedPtr{s});
      objecter->osd_sessions[osd] = s;
    }

    librados::IoCtx::from_rados_ioctx_t(
      new librados::IoCtxImpl(rados.get(), objecter.get(), pool_id,
                              CEPH_NOSNAP),
      io);
  }

  void TearDown() override
  {
    io.close();
    objecter->shutdown();
    objecter.reset();
    rados.reset();
    set_conf("rados_replica_read_policy", "default");
    set_conf("rados_replica_read_policy_on_objclass", "false");
    set_conf("osd_min_split_replica_read_size", "0");
  }

  static void set_conf(const char *key, const char *value)
  {
    ceph_assert(g_ceph_context->_conf.set_val(key, value) == 0);
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  void poll()
  {
    ioc.restart();
    ioc.poll();
  }

  void advance_map(const std::function<void(OSDMap::Incremental&)>& change)
  {
    auto [epoch, fsid] = objecter->with_osdmap([](const OSDMap& o) {
      return std::make_pair(o.get_epoch(), o.get_fsid());
    });
    OSDMap::Incremental inc(epoch + 1);
    inc.fsid = fsid;
    change(inc);
    auto m = ceph::make_message<MOSDMap>(monc.get_fsid(),
                                         CEPH_FEATURES_SUPPORTED_DEFAULT);
    inc.encode(m->incremental_maps[inc.epoch],
               CEPH_FEATURES_SUPPORTED_DEFAULT | CEPH_FEATURE_RESERVED);
    // An op left without an OSD makes the Objecter ask for the next map;
    // wanting it already stops the unconnected MonClient opening a session.
    monc.sub_want("osdmap", inc.epoch + 1, CEPH_SUBSCRIBE_ONETIME);
    objecter->handle_osd_map(m.get());
    poll();
  }

  std::vector<ceph::ref_t<_mosdop::MOSDOp<osdc_opvec>>> sent_to(int osd)
  {
    std::vector<ceph::ref_t<_mosdop::MOSDOp<osdc_opvec>>> ops;
    for (auto& m : cons[osd]->sent) {
      ceph_assert(m->get_type() == CEPH_MSG_OSD_OP);
      ops.push_back(
        boost::static_pointer_cast<_mosdop::MOSDOp<osdc_opvec>>(m));
    }
    return ops;
  }

  ceph::ref_t<_mosdop::MOSDOp<osdc_opvec>>
  get_single_sent_op(int *osd_out = nullptr)
  {
    std::vector<std::pair<int, ceph::ref_t<_mosdop::MOSDOp<osdc_opvec>>>> sent;
    for (int osd = 0; osd < num_osds; osd++) {
      for (auto& m : sent_to(osd)) {
        sent.emplace_back(osd, m);
      }
    }
    EXPECT_EQ(1u, sent.size()) << "expected exactly one op to be sent";
    if (sent.size() != 1) {
      return nullptr;
    }
    if (osd_out) {
      *osd_out = sent.front().first;
    }
    return sent.front().second;
  }

  void reply(int osd, int rc)
  {
    auto op = sent_to(osd).back();
    auto r = ceph::make_message<MOSDOpReply>();
    r->set_tid(op->get_tid());
    r->set_result(rc);
    r->set_op_returns(std::vector<pg_log_op_return_item_t>(op->ops.size()));
    r->set_connection(cons[osd]);
    objecter->ms_fast_dispatch2(r);
    poll();
  }

  static void add_call(librados::ObjectReadOperation *op)
  {
    rados::cls::lock::get_lock_info_start(op, "testlock");
  }

  int expect_call_followed_policy()
  {
    int osd = -1;
    auto op = get_single_sent_op(&osd);
    if (!op) {
      return -1;
    }

    const int policy_flags =
      CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS;
    if (GetParam().on_objclass) {
      EXPECT_EQ(GetParam().policy_flag(), op->get_flags() & policy_flags);
      if (GetParam().policy_flag() == CEPH_OSD_FLAG_LOCALIZE_READS) {
        EXPECT_EQ(local_replica, osd);
      }
    } else {
      EXPECT_EQ(0, op->get_flags() & policy_flags);
      EXPECT_EQ(primary, osd);
    }
    return osd;
  }
};

INSTANTIATE_TEST_SUITE_P(
  ReadPolicies, ObjclassReadFlags,
  ::testing::Values(
    // Splitting off, which is the default.
    ObjclassReadParam{"balance", false, "0"},
    ObjclassReadParam{"localize", false, "0"},
    // Splitting on.  A call must not reach a replica through the split path
    // either, whether or not the op holds a read large enough to split.
    ObjclassReadParam{"balance", false, "65536"},
    ObjclassReadParam{"localize", false, "65536"},
    // Opted in, so the call follows the policy like any other read.
    ObjclassReadParam{"balance", true, "0"},
    ObjclassReadParam{"localize", true, "0"}));

TEST_P(ObjclassReadFlags, ExecFollowsTheObjclassPolicy)
{
  bufferlist in, out;
  cls_lock_get_info_op call;
  call.name = "testlock";
  encode(call, in);
  auto *c = librados::Rados::aio_create_completion();
  ASSERT_EQ(0, io.aio_exec("obj", c, rados::cls::lock::method::get_info, in,
                           &out));
  poll();

  int osd = expect_call_followed_policy();
  ASSERT_NE(-1, osd);

  reply(osd, 0);
  ASSERT_EQ(0, c->wait_for_complete());
  c->release();
}

TEST_P(ObjclassReadFlags, ReadOperationFollowsTheObjclassPolicy)
{
  bufferlist out;
  librados::ObjectReadOperation op;
  add_call(&op);
  auto *c = librados::Rados::aio_create_completion();
  ASSERT_EQ(0, io.aio_operate("obj", c, &op, &out));
  poll();

  int osd = expect_call_followed_policy();
  ASSERT_NE(-1, osd);

  reply(osd, 0);
  ASSERT_EQ(0, c->wait_for_complete());
  c->release();
}

// A call next to a read that is long enough to split is the case that reaches
// SplitOp::create() with splitting enabled.
TEST_P(ObjclassReadFlags, SplittableReadOperationFollowsTheObjclassPolicy)
{
  bufferlist out, read_out;
  librados::ObjectReadOperation op;
  add_call(&op);
  op.read(0, 4 * 65536, &read_out, nullptr);
  auto *c = librados::Rados::aio_create_completion();
  ASSERT_EQ(0, io.aio_operate("obj", c, &op, &out));
  poll();

  int osd = expect_call_followed_policy();
  ASSERT_NE(-1, osd);

  reply(osd, 0);
  ASSERT_EQ(0, c->wait_for_complete());
  c->release();
}

// A call on a pool the client's map does not have yet waits for a map with
// the pool, and is then sent without going back through SplitOp::create().
TEST_P(ObjclassReadFlags, ReadOperationOnUnknownPoolFollowsTheObjclassPolicy)
{
  static constexpr int64_t new_pool_id = pool_id + 1;
  librados::IoCtx new_io;
  librados::IoCtx::from_rados_ioctx_t(
    new librados::IoCtxImpl(rados.get(), objecter.get(), new_pool_id,
                            CEPH_NOSNAP),
    new_io);

  // An op without a pool makes the Objecter ask for the next map; wanting it
  // already stops the unconnected MonClient opening a session.
  epoch_t epoch = objecter->with_osdmap(std::mem_fn(&OSDMap::get_epoch));
  monc.sub_want("osdmap", epoch + 1, CEPH_SUBSCRIBE_ONETIME);

  bufferlist out;
  librados::ObjectReadOperation op;
  add_call(&op);
  auto *c = librados::Rados::aio_create_completion();
  ASSERT_EQ(0, new_io.aio_operate("obj", c, &op, &out));
  poll();
  for (int osd = 0; osd < num_osds; osd++) {
    ASSERT_TRUE(sent_to(osd).empty()) << "sent to osd." << osd;
  }

  advance_map([&](OSDMap::Incremental& inc) {
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = num_osds;
    pool.min_size = 1;
    pool.set_flag(pg_pool_t::FLAG_CLIENT_SPLIT_READS);
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    inc.new_pools[new_pool_id] = pool;
    inc.new_pool_names[new_pool_id] = "new_pool";
    inc.new_pg_temp[pg_t(0, new_pool_id)] =
      mempool::osdmap::vector<int32_t>(acting.begin(), acting.end());
  });

  int osd = expect_call_followed_policy();
  ASSERT_NE(-1, osd);

  reply(osd, 0);
  ASSERT_EQ(0, c->wait_for_complete());
  c->release();
  new_io.close();
}

TEST_P(ObjclassReadFlags, ObjecterReadFollowsTheObjclassPolicy)
{
  bufferlist out;
  ::ObjectOperation op;
  bufferlist in;
  op.call("cls_hello", "say_hello", in);
  C_SaferCond onack;
  objecter->read(object_t("obj"), object_locator_t(pool_id), op, CEPH_NOSNAP,
                 &out, 0, &onack);
  poll();

  expect_call_followed_policy();

  objecter->op_cancel_writes(-ECANCELED);
}
