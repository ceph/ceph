// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/rbd_mirror/test_mock_fixture.h"
#include "test/librados_test_stub/MockTestMemIoCtxImpl.h"
#include "test/librados_test_stub/MockTestMemRadosClient.h"
#include "test/librbd/mock/MockImageCtx.h"
#include "test/rbd_mirror/mock/MockContextWQ.h"
#include "test/rbd_mirror/mock/MockSafeTimer.h"
#include "librbd/MirroringWatcher.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/ImageMap.h"
#include "tools/rbd_mirror/image_map/LoadRequest.h"
#include "tools/rbd_mirror/image_map/UpdateRequest.h"
#include "tools/rbd_mirror/image_map/Types.h"
#include "include/stringify.h"

namespace librbd {
namespace {

struct MockTestImageCtx : public librbd::MockImageCtx {
  MockTestImageCtx(librbd::ImageCtx &image_ctx)
    : librbd::MockImageCtx(image_ctx) {
  }
};

} // anonymous namespace

} // namespace librbd

namespace rbd {
namespace mirror {

template <>
struct Threads<librbd::MockTestImageCtx> {
  MockSafeTimer *timer;
  ceph::mutex &timer_lock;

  MockContextWQ *work_queue;

  Threads(Threads<librbd::ImageCtx> *threads)
    : timer(new MockSafeTimer()),
      timer_lock(threads->timer_lock),
      work_queue(new MockContextWQ()) {
  }
  ~Threads() {
    delete timer;
    delete work_queue;
  }
};

namespace image_map {

template <>
struct LoadRequest<librbd::MockTestImageCtx> {
  std::map<GlobalId, cls::rbd::MirrorImageMap> *image_map;
  Context *on_finish = nullptr;

  static LoadRequest *s_instance;
  static LoadRequest *create(librados::IoCtx &ioctx,
                             std::map<GlobalId, cls::rbd::MirrorImageMap> *image_map,
                             Context *on_finish) {
    ceph_assert(s_instance != nullptr);
    s_instance->image_map = image_map;
    s_instance->on_finish = on_finish;
    return s_instance;
  }

  MOCK_METHOD0(send, void());

  LoadRequest() {
    s_instance = this;
  }
};

template <>
struct UpdateRequest<librbd::MockTestImageCtx> {
  Context *on_finish = nullptr;
  static UpdateRequest *s_instance;
  static UpdateRequest *create(librados::IoCtx &ioctx,
                               std::map<GlobalId, cls::rbd::MirrorImageMap> &&update_mapping,
                               GlobalIds &&removed_global_ids,
                               Context *on_finish) {
    ceph_assert(s_instance != nullptr);
    s_instance->on_finish = on_finish;
    return s_instance;
  }

  MOCK_METHOD0(send, void());

  UpdateRequest() {
    s_instance = this;
  }
};

LoadRequest<librbd::MockTestImageCtx> *
LoadRequest<librbd::MockTestImageCtx>::s_instance = nullptr;
UpdateRequest<librbd::MockTestImageCtx> *
UpdateRequest<librbd::MockTestImageCtx>::s_instance = nullptr;

} // namespace image_map

} // namespace mirror
} // namespace rbd

// template definitions
#include "tools/rbd_mirror/ImageMap.cc"

namespace rbd {
namespace mirror {

using ::testing::_;
using ::testing::DoAll;
using ::testing::WithArg;
using ::testing::AtLeast;
using ::testing::InSequence;
using ::testing::Invoke;
using ::testing::ReturnArg;
using ::testing::StrEq;

using image_map::Listener;
using image_map::LoadRequest;
using image_map::UpdateRequest;

using ::rbd::mirror::Threads;

class TestMockImageMap : public TestMockFixture {
public:
  typedef Threads<librbd::MockTestImageCtx> MockThreads;
  typedef ImageMap<librbd::MockTestImageCtx> MockImageMap;
  typedef LoadRequest<librbd::MockTestImageCtx> MockLoadRequest;
  typedef UpdateRequest<librbd::MockTestImageCtx> MockUpdateRequest;

  struct MockListener : Listener {
    TestMockImageMap *test_mock_image_map;

    MockListener(TestMockImageMap *test_mock_image_map)
      : test_mock_image_map(test_mock_image_map) {
    }

    MOCK_METHOD2(mock_acquire_image, void(const std::string &, Context*));
    MOCK_METHOD2(mock_release_image, void(const std::string &, Context*));
    MOCK_METHOD3(mock_remove_image, void(const std::string &,
                                         const std::string &, Context*));
    MOCK_METHOD2(mock_acquire_group, void(const std::string &, Context*));
    MOCK_METHOD2(mock_release_group, void(const std::string &, Context*));
    MOCK_METHOD3(mock_remove_group, void(const std::string &,
                                         const std::string &, Context*));

    void acquire_image(const std::string &global_image_id,
                       const std::string &instance_id, Context* on_finish) {
      mock_acquire_image(global_image_id, on_finish);
    }

    void release_image(const std::string &global_image_id,
                       const std::string &instance_id, Context* on_finish) {
      mock_release_image(global_image_id, on_finish);
    }

    void remove_image(const std::string &mirror_uuid,
                      const std::string &global_image_id,
                      const std::string &instance_id, Context* on_finish) {
      mock_remove_image(mirror_uuid, global_image_id, on_finish);
    }

    void acquire_group(const std::string &global_group_id,
                       const std::string &instance_id, Context* on_finish) {
      mock_acquire_group(global_group_id, on_finish);
    }

    void release_group(const std::string &global_group_id,
                       const std::string &instance_id, Context* on_finish) {
      mock_release_group(global_group_id, on_finish);
    }

    void remove_group(const std::string &mirror_uuid,
                      const std::string &global_group_id,
                      const std::string &instance_id, Context* on_finish) {
      mock_remove_group(mirror_uuid, global_group_id, on_finish);
    }
  };

  TestMockImageMap() = default;

  void SetUp() override {
    TestFixture::SetUp();

    m_local_instance_id = stringify(m_local_io_ctx.get_instance_id());

    EXPECT_EQ(0, _rados->conf_set("rbd_mirror_image_policy_migration_throttle",
                                  "0"));
    EXPECT_EQ(0, _rados->conf_set("rbd_mirror_image_policy_type", "simple"));
  }

  void TearDown() override {
    EXPECT_EQ(0, _rados->conf_set("rbd_mirror_image_policy_type", "none"));

    TestFixture::TearDown();
  }

  void expect_work_queue(MockThreads &mock_threads) {
    EXPECT_CALL(*mock_threads.work_queue, queue(_, _))
      .WillRepeatedly(Invoke([this](Context *ctx, int r) {
            m_threads->work_queue->queue(ctx, r);
          }));
  }

  void expect_add_event(MockThreads &mock_threads) {
    EXPECT_CALL(*mock_threads.timer, add_event_after(_,_))
      .WillOnce(DoAll(WithArg<1>(Invoke([this](Context *ctx) {
             auto wrapped_ctx = new LambdaContext([this, ctx](int r) {
                    std::lock_guard timer_locker{m_threads->timer_lock};
                    ctx->complete(r);
                  });
                m_threads->work_queue->queue(wrapped_ctx, 0);
              })), ReturnArg<1>()));
  }

  void expect_rebalance_event(MockThreads &mock_threads) {
    EXPECT_CALL(*mock_threads.timer, add_event_after(_,_))
      .WillOnce(DoAll(WithArg<1>(Invoke([this](Context *ctx) {
                // disable rebalance so as to not reschedule it again
                CephContext *cct = reinterpret_cast<CephContext *>(m_local_io_ctx.cct());
                cct->_conf.set_val("rbd_mirror_image_policy_rebalance_timeout", "0");

                auto wrapped_ctx = new LambdaContext([this, ctx](int r) {
                    std::lock_guard timer_locker{m_threads->timer_lock};
                    ctx->complete(r);
                  });
                m_threads->work_queue->queue(wrapped_ctx, 0);
              })), ReturnArg<1>()));
  }

  void expect_load_request(MockLoadRequest &request, int r) {
    EXPECT_CALL(request, send())
      .WillOnce(Invoke([&request, r]() {
            request.on_finish->complete(r);
          }));
  }

  void expect_update_request(MockUpdateRequest &request, int r) {
    EXPECT_CALL(request, send())
      .WillOnce(Invoke([this, &request, r]() {
            request.on_finish->complete(r);
            if (r == 0) {
              std::lock_guard locker{m_lock};
              ++m_map_update_count;
              m_cond.notify_all();
            }
          }));
  }

  void expect_listener_acquire_image(MockListener &mock_listener,
                                     const std::string &global_image_id,
                                     std::map<std::string, Context*> *peer_ack_ctxs) {
    EXPECT_CALL(mock_listener, mock_acquire_image(global_image_id, _))
      .WillOnce(WithArg<1>(Invoke([this, global_image_id, peer_ack_ctxs](Context* ctx) {
              std::lock_guard locker{m_lock};
              peer_ack_ctxs->insert({global_image_id, ctx});
              ++m_notify_update_count;
              m_cond.notify_all();
            })));
  }

  void expect_listener_release_image(MockListener &mock_listener,
                                     const std::string &global_image_id,
                                     std::map<std::string, Context*> *peer_ack_ctxs) {
    EXPECT_CALL(mock_listener, mock_release_image(global_image_id, _))
      .WillOnce(WithArg<1>(Invoke([this, global_image_id, peer_ack_ctxs](Context* ctx) {
              std::lock_guard locker{m_lock};
              peer_ack_ctxs->insert({global_image_id, ctx});
              ++m_notify_update_count;
              m_cond.notify_all();
            })));
  }

  void expect_listener_remove_image(MockListener &mock_listener,
                                    const std::string &mirror_uuid,
                                    const std::string &global_image_id,
                                    std::map<std::string, Context*> *peer_ack_ctxs) {
    EXPECT_CALL(mock_listener,
                mock_remove_image(mirror_uuid, global_image_id, _))
      .WillOnce(WithArg<2>(Invoke([this, global_image_id, peer_ack_ctxs](Context* ctx) {
              std::lock_guard locker{m_lock};
              peer_ack_ctxs->insert({global_image_id, ctx});
              ++m_notify_update_count;
              m_cond.notify_all();
            })));
  }

  void expect_listener_acquire_group(MockListener &mock_listener,
                                     const std::string &global_group_id,
                                     std::map<std::string, Context*> *peer_ack_ctxs) {
    EXPECT_CALL(mock_listener, mock_acquire_group(global_group_id, _))
      .WillOnce(WithArg<1>(Invoke([this, global_group_id,
                                  peer_ack_ctxs](Context* ctx) {
              std::lock_guard locker{m_lock};
              peer_ack_ctxs->insert({global_group_id, ctx});
              ++m_notify_update_count;
              m_cond.notify_all();
            })));
  }

  void expect_listener_release_group(MockListener &mock_listener,
                                     const std::string &global_group_id,
                                     std::map<std::string, Context*> *peer_ack_ctxs) {
    EXPECT_CALL(mock_listener, mock_release_group(global_group_id, _))
      .WillOnce(WithArg<1>(Invoke([this, global_group_id,
                                  peer_ack_ctxs](Context* ctx) {
              std::lock_guard locker{m_lock};
              peer_ack_ctxs->insert({global_group_id, ctx});
              ++m_notify_update_count;
              m_cond.notify_all();
            })));
  }

  void expect_listener_images_unmapped(MockListener &mock_listener, size_t count,
                                       std::set<std::string> *global_image_ids,
                                       std::map<std::string, Context*> *peer_ack_ctxs) {
    EXPECT_CALL(mock_listener, mock_release_image(_, _))
      .Times(count)
      .WillRepeatedly(Invoke([this, global_image_ids, peer_ack_ctxs](std::string global_image_id, Context* ctx) {
              std::lock_guard locker{m_lock};
              global_image_ids->emplace(global_image_id);
              peer_ack_ctxs->insert({global_image_id, ctx});
              ++m_notify_update_count;
              m_cond.notify_all();
            }));
  }

  void remote_peer_ack_nowait(MockImageMap *image_map,
                              const std::set<std::string> &global_image_ids,
                              int ret,
                              std::map<std::string, Context*> *peer_ack_ctxs) {
    for (auto& global_image_id : global_image_ids) {
      auto it = peer_ack_ctxs->find(global_image_id);
      ASSERT_TRUE(it != peer_ack_ctxs->end());
      auto ack_ctx = it->second;
      peer_ack_ctxs->erase(it);
      ack_ctx->complete(ret);
      wait_for_scheduled_task();
    }
  }

  void remote_peer_ack_wait(MockImageMap *image_map,
                            const std::set<std::string> &global_image_ids,
                            int ret,
                            std::map<std::string, Context*> *peer_ack_ctxs) {
    for (auto& global_image_id : global_image_ids) {
      auto it = peer_ack_ctxs->find(global_image_id);
      ASSERT_TRUE(it != peer_ack_ctxs->end());
      auto ack_ctx = it->second;
      peer_ack_ctxs->erase(it);
      ack_ctx->complete(ret);
      wait_for_scheduled_task();
      ASSERT_TRUE(wait_for_map_update(1));
    }
  }

  void remote_peer_ack_listener_wait(MockImageMap *image_map,
                                     const std::set<std::string> &global_image_ids,
                                     int ret,
                                     std::map<std::string, Context*> *peer_ack_ctxs) {
    for (auto& global_image_id : global_image_ids) {
      auto it = peer_ack_ctxs->find(global_image_id);
      ASSERT_TRUE(it != peer_ack_ctxs->end());
      auto ack_ctx = it->second;
      peer_ack_ctxs->erase(it);
      ack_ctx->complete(ret);
      ASSERT_TRUE(wait_for_map_update(1));
      ASSERT_TRUE(wait_for_listener_notify(1));
    }
  }

  void update_map_and_acquire(MockThreads &mock_threads,
                              MockUpdateRequest &mock_update_request,
                              MockListener &mock_listener,
                              const std::set<std::string> &global_image_ids,
                              int ret,
                              std::map<std::string, Context*> *peer_ack_ctxs) {
    for (auto const &global_image_id : global_image_ids) {
      expect_add_event(mock_threads);
      expect_update_request(mock_update_request, ret);
      expect_add_event(mock_threads);
      expect_listener_acquire_image(mock_listener, global_image_id,
                                    peer_ack_ctxs);
    }
  }

  void update_map_request(MockThreads &mock_threads,
                          MockUpdateRequest &mock_update_request,
                          const std::set<std::string> &global_image_ids, int ret) {
    for (uint32_t i = 0; i < global_image_ids.size(); ++i) {
      expect_add_event(mock_threads);
      expect_update_request(mock_update_request, ret);
    }
  }

  void wait_for_scheduled_task() {
    m_threads->work_queue->drain();
  }

  bool wait_for_listener_notify(uint32_t count) {
    std::unique_lock locker{m_lock};
    while (m_notify_update_count < count) {
      if (m_cond.wait_for(locker, 10s) == std::cv_status::timeout) {
        break;
      }
    }

    if (m_notify_update_count < count) {
      return false;
    }

    m_notify_update_count -= count;
    return true;
  }

  bool wait_for_map_update(uint32_t count) {
    std::unique_lock locker{m_lock};
    while (m_map_update_count < count) {
      if (m_cond.wait_for(locker, 10s) == std::cv_status::timeout) {
        break;
      }
    }

    if (m_map_update_count < count) {
      return false;
    }

    m_map_update_count -= count;
    return true;
  }

  int when_shut_down(MockImageMap *image_map) {
    C_SaferCond ctx;
    image_map->shut_down(&ctx);
    return ctx.wait();
  }

  void listener_acquire_images(MockListener &mock_listener,
                               const std::set<std::string> &global_image_ids,
                               std::map<std::string, Context*> *peer_ack_ctxs) {
    for (auto const &global_image_id : global_image_ids) {
      expect_listener_acquire_image(mock_listener, global_image_id,
                                    peer_ack_ctxs);
    }
  }

  void listener_release_images(MockListener &mock_listener,
                               const std::set<std::string> &global_image_ids,
                               std::map<std::string, Context*> *peer_ack_ctxs) {
    for (auto const &global_image_id : global_image_ids) {
      expect_listener_release_image(mock_listener, global_image_id,
                                    peer_ack_ctxs);
    }
  }

  void listener_remove_images(MockListener &mock_listener,
                              const std::string &mirror_uuid,
                              std::set<std::string> &global_image_ids,
                              std::map<std::string, Context*> *peer_ack_ctxs) {
    for (auto const &global_image_id : global_image_ids) {
      expect_listener_remove_image(mock_listener, mirror_uuid, global_image_id,
                                   peer_ack_ctxs);
    }
  }

  MirrorEntities make_image_entities(const std::set<std::string> &global_image_ids) {
    MirrorEntities entities;
    for (auto &global_image_id : global_image_ids) {
      entities.emplace(MIRROR_ENTITY_TYPE_IMAGE, global_image_id, 1);
    }
    return entities;
  }

  ceph::mutex m_lock = ceph::make_mutex("TestMockImageMap::m_lock");
  ceph::condition_variable m_cond;
  uint32_t m_notify_update_count = 0;
  uint32_t m_map_update_count = 0;
  std::string m_local_instance_id;
};

// Test sequence:
// 1. Initialize an empty ImageMap.
// 2. Add the initial local images and acknowledge their acquire requests.
// Expected: Mappings are saved, acquire notifications arrive, and shutdown
//   succeeds.
TEST_F(TestMockImageMap, SetLocalImages) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> global_image_ids{
    "global id 1", "global id 2"
  };

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, global_image_ids, &peer_ack_ctxs);

  // initial image list
  auto entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map and acquire an initial set of local images.
// 2. Remove some local images.
// Expected: The affected replayers are released and their mappings are
//   removed.
TEST_F(TestMockImageMap, AddRemoveLocalImage) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> initial_global_image_ids{
    "global id 1", "global id 2"
  };
  std::set<std::string> remove_global_image_ids{
    "global id 1", "global id 2"
  };

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, initial_global_image_ids,
                          &peer_ack_ctxs);

  // initial image list
  auto entities = make_image_entities(initial_global_image_ids);
  mock_image_map->update_entities("", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(initial_global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), initial_global_image_ids, 0,
                         &peer_ack_ctxs);

  // RELEASE+REMOVE_MAPPING
  expect_add_event(mock_threads);
  listener_release_images(mock_listener, remove_global_image_ids,
                          &peer_ack_ctxs);
  update_map_request(mock_threads, mock_update_request, remove_global_image_ids,
                     0);

  // remove images
  entities = make_image_entities(remove_global_image_ids);
  mock_image_map->update_entities("", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(remove_global_image_ids.size()));

  remote_peer_ack_wait(mock_image_map.get(), remove_global_image_ids, 0,
                       &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map and acquire images from a remote peer.
// 2. Remove some remote images.
// Expected: The expected peer-removal and release notifications arrive.
TEST_F(TestMockImageMap, AddRemoveRemoteImage) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> initial_global_image_ids{
    "global id 1", "global id 2"
  };
  std::set<std::string> remove_global_image_ids{
    "global id 1", "global id 2"
  };

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, initial_global_image_ids,
                          &peer_ack_ctxs);

  // initial image list
  auto entities = make_image_entities(initial_global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(initial_global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), initial_global_image_ids, 0,
                         &peer_ack_ctxs);

  // RELEASE+REMOVE_MAPPING
  std::map<std::string, Context*> peer_remove_ack_ctxs;
  listener_remove_images(mock_listener, "uuid1", remove_global_image_ids,
                         &peer_remove_ack_ctxs);
  expect_add_event(mock_threads);
  listener_release_images(mock_listener, remove_global_image_ids,
                          &peer_ack_ctxs);
  update_map_request(mock_threads, mock_update_request, remove_global_image_ids,
                     0);

  // remove images
  entities = make_image_entities(remove_global_image_ids);
  mock_image_map->update_entities("uuid1", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(remove_global_image_ids.size() * 2));

  remote_peer_ack_nowait(mock_image_map.get(), remove_global_image_ids, 0,
                         &peer_remove_ack_ctxs);
  remote_peer_ack_wait(mock_image_map.get(), remove_global_image_ids, 0,
                       &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map remote images and acknowledge their acquisition.
// 2. Repeat add notifications, then remove images and repeat the removals.
// Expected: Duplicate notifications do not cause extra acquire or release
//   actions.
TEST_F(TestMockImageMap, AddRemoveRemoteImageDuplicateNotification) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> initial_global_image_ids{
    "global id 1", "global id 2"
  };

  std::set<std::string> remove_global_image_ids{
    "global id 1", "global id 2"
  };

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, initial_global_image_ids,
                          &peer_ack_ctxs);

  // initial image list
  auto entities = make_image_entities(initial_global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(initial_global_image_ids.size()));

  // trigger duplicate "add" event
  wait_for_scheduled_task();
  entities = make_image_entities(initial_global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), initial_global_image_ids, 0,
                         &peer_ack_ctxs);

  // RELEASE+REMOVE_MAPPING
  std::map<std::string, Context*> peer_remove_ack_ctxs;
  listener_remove_images(mock_listener, "uuid1", remove_global_image_ids,
                         &peer_remove_ack_ctxs);
  expect_add_event(mock_threads);
  listener_release_images(mock_listener, remove_global_image_ids,
                          &peer_ack_ctxs);
  update_map_request(mock_threads, mock_update_request, remove_global_image_ids, 0);

  // remove images
  entities = make_image_entities(remove_global_image_ids);
  mock_image_map->update_entities("uuid1", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(remove_global_image_ids.size() * 2));

  remote_peer_ack_nowait(mock_image_map.get(), remove_global_image_ids, 0,
                         &peer_remove_ack_ctxs);
  remote_peer_ack_wait(mock_image_map.get(), remove_global_image_ids, 0,
                       &peer_ack_ctxs);

  // trigger duplicate "remove" notification
  entities = make_image_entities(remove_global_image_ids);
  mock_image_map->update_entities("uuid1", {}, std::move(entities), {});

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map a standalone image and acquire its replayer.
// 2. Change its weight to zero for attach, then back to one for detach.
// Expected: Attach releases standalone ownership and detach reacquires it.
TEST_F(TestMockImageMap, GroupMembershipUpdatesImageWeight) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> global_image_ids{"global image id"};
  MockUpdateRequest mock_update_request;
  std::map<std::string, Context*> image_acquire_ack_ctxs;
  std::map<std::string, Context*> image_release_ack_ctxs;

  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  listener_acquire_images(mock_listener, global_image_ids,
                          &image_acquire_ack_ctxs);

  MirrorEntities entities{
    {MIRROR_ENTITY_TYPE_IMAGE, "global image id", 1}};
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &image_acquire_ack_ctxs);

  expect_add_event(mock_threads);
  listener_release_images(mock_listener, global_image_ids,
                          &image_release_ack_ctxs);

  MirrorEntities modified_entities{
    {MIRROR_ENTITY_TYPE_IMAGE, "global image id", 0}};
  mock_image_map->update_entities("uuid1", {}, {},
                                  std::move(modified_entities));
  ASSERT_TRUE(wait_for_listener_notify(1));

  update_map_request(mock_threads, mock_update_request, global_image_ids, 0);
  remote_peer_ack_wait(mock_image_map.get(), global_image_ids, 0,
                       &image_release_ack_ctxs);

  update_map_and_acquire(mock_threads, mock_update_request, mock_listener,
                         global_image_ids, 0, &image_acquire_ack_ctxs);

  modified_entities = {
    {MIRROR_ENTITY_TYPE_IMAGE, "global image id", 1}};
  mock_image_map->update_entities("uuid1", {}, {},
                                  std::move(modified_entities));
  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &image_acquire_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Discover a local group member and a remote standalone image.
// 2. Report the remote image's standalone weight as a membership update.
// 3. Report the local image's standalone weight as a membership update.
// Expected: The local update triggers image acquisition.
TEST_F(TestMockImageMap, RemoteDetachWaitsForLocalDetach) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);
  InSequence seq;
  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);
  MockListener mock_listener(this);
  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};
  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());
  MockUpdateRequest mock_update_request;
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  MirrorEntities entities{{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 0}};
  mock_image_map->update_entities("", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_map_update(1));
  wait_for_scheduled_task();

  EXPECT_CALL(mock_listener, mock_acquire_image(_, _)).Times(0);
  entities = {{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 1}};
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});
  entities = {{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 1}};
  mock_image_map->update_entities("uuid1", {}, {}, std::move(entities));
  wait_for_scheduled_task();
  ASSERT_TRUE(::testing::Mock::VerifyAndClearExpectations(&mock_listener));

  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::set<std::string> ids{"global image id"};
  std::map<std::string, Context*> ack_ctxs;
  listener_acquire_images(mock_listener, ids, &ack_ctxs);
  entities = {{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 1}};
  mock_image_map->update_entities("", {}, {}, std::move(entities));
  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), ids, 0, &ack_ctxs);
  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Discover a remote group member, then its local standalone image.
// 2. Report another remote group membership update.
// Expected: The remote update leaves the local standalone replayer acquired.
TEST_F(TestMockImageMap, LocalStandaloneImageOverridesRemoteGroupMember) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);
  InSequence seq;
  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);
  MockListener mock_listener(this);
  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};
  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());
  MockUpdateRequest mock_update_request;
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  MirrorEntities entities{{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 0}};
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_map_update(1));
  wait_for_scheduled_task();

  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::set<std::string> ids{"global image id"};
  std::map<std::string, Context*> ack_ctxs;
  listener_acquire_images(mock_listener, ids, &ack_ctxs);
  entities = {{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 1}};
  mock_image_map->update_entities("", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), ids, 0, &ack_ctxs);
  entities = {{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 0}};
  mock_image_map->update_entities("uuid1", {}, {}, std::move(entities));
  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map and acquire a group.
// 2. Increase its member weight, then decrease it.
// 3. Discover the local group, then report different remote weights.
// Expected: Increase restarts ownership through release and acquire; decrease
//   updates the saved weight.
TEST_F(TestMockImageMap, GroupModifiedUpdatesWeight) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> global_group_ids{"global group id"};
  MockUpdateRequest mock_update_request;
  std::map<std::string, Context*> group_acquire_ack_ctxs;
  std::map<std::string, Context*> group_release_ack_ctxs;

  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  expect_listener_acquire_group(mock_listener, "global group id",
                                &group_acquire_ack_ctxs);

  MirrorEntities entities{
    {MIRROR_ENTITY_TYPE_GROUP, "global group id", 1}};
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_group_ids, 0,
                         &group_acquire_ack_ctxs);

  expect_add_event(mock_threads);
  expect_listener_release_group(mock_listener, "global group id",
                                &group_release_ack_ctxs);
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  expect_listener_acquire_group(mock_listener, "global group id",
                                &group_acquire_ack_ctxs);

  MirrorEntities modified_entities{
    {MIRROR_ENTITY_TYPE_GROUP, "global group id", 2}};
  mock_image_map->update_entities("uuid1", {}, {},
                                  std::move(modified_entities));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_wait(mock_image_map.get(), global_group_ids, 0,
                       &group_release_ack_ctxs);
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_group_ids, 0,
                         &group_acquire_ack_ctxs);

  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);

  modified_entities = {
    {MIRROR_ENTITY_TYPE_GROUP, "global group id", 1}};
  mock_image_map->update_entities("uuid1", {}, {},
                                  std::move(modified_entities));
  ASSERT_TRUE(wait_for_map_update(1));

  // Once the local group is known, neither peer discovery nor a remote
  // membership change should update its weight.
  entities = {{MIRROR_ENTITY_TYPE_GROUP, "global group id", 1}};
  mock_image_map->update_entities("", std::move(entities), {}, {});
  entities = {{MIRROR_ENTITY_TYPE_GROUP, "global group id", 3}};
  mock_image_map->update_entities("uuid2", std::move(entities), {}, {});
  modified_entities = {{MIRROR_ENTITY_TYPE_GROUP, "global group id", 2}};
  mock_image_map->update_entities("uuid1", {}, {},
                                  std::move(modified_entities));

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Discover a remote group member and its local standalone copy.
// 2. Remove the remote copy while the local image still exists.
// 3. Report that the remaining local image joins a group.
// Expected: Restore standalone replay, then accept the local ownership update.
TEST_F(TestMockImageMap, RemoteRemovalRestoresLocalStandaloneWeight) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;
  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);
  MockListener mock_listener(this);
  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};
  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  MockUpdateRequest mock_update_request;
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  MirrorEntities entities{
    {MIRROR_ENTITY_TYPE_IMAGE, "global image id", 0}};
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_map_update(1));
  wait_for_scheduled_task();

  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::set<std::string> global_image_ids{"global image id"};
  std::map<std::string, Context*> image_acquire_ack_ctxs;
  listener_acquire_images(mock_listener, global_image_ids,
                          &image_acquire_ack_ctxs);
  entities = {{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 1}};
  mock_image_map->update_entities("", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &image_acquire_ack_ctxs);
  wait_for_scheduled_task();

  EXPECT_CALL(mock_listener,
              mock_remove_image("uuid1", "global image id", _))
    .WillOnce(WithArg<2>(Invoke([](Context* ctx) { ctx->complete(0); })));
  entities = {{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 0}};
  mock_image_map->update_entities("uuid1", {}, std::move(entities), {});

  wait_for_scheduled_task();
  std::map<std::string, Context*> image_release_ack_ctxs;
  expect_add_event(mock_threads);
  listener_release_images(mock_listener, global_image_ids,
                          &image_release_ack_ctxs);
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  entities = {{MIRROR_ENTITY_TYPE_IMAGE, "global image id", 0}};
  mock_image_map->update_entities("", {}, {}, std::move(entities));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &image_release_ack_ctxs);
  ASSERT_TRUE(wait_for_map_update(1));
  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Discover a remote group with weight two and a local group with weight three.
// 2. Make the local weight current, then delete only the local group.
// Expected: Restore the remote weight and release and reacquire the replayer.
TEST_F(TestMockImageMap, RemoveLocalGroupWithSmallerRemoteWeight) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> global_group_ids{"global group id"};
  MockUpdateRequest mock_update_request;
  std::map<std::string, Context*> group_acquire_ack_ctxs;
  std::map<std::string, Context*> group_release_ack_ctxs;

  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  expect_listener_acquire_group(mock_listener, "global group id",
                                &group_acquire_ack_ctxs);

  MirrorEntities entities{
    {MIRROR_ENTITY_TYPE_GROUP, "global group id", 2}};
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_group_ids, 0,
                         &group_acquire_ack_ctxs);

  expect_add_event(mock_threads);
  expect_listener_release_group(mock_listener, "global group id",
                                &group_release_ack_ctxs);
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  expect_listener_acquire_group(mock_listener, "global group id",
                                &group_acquire_ack_ctxs);

  entities = {{MIRROR_ENTITY_TYPE_GROUP, "global group id", 3}};
  mock_image_map->update_entities("", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_wait(mock_image_map.get(), global_group_ids, 0,
                       &group_release_ack_ctxs);
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_group_ids, 0,
                         &group_acquire_ack_ctxs);

  expect_add_event(mock_threads);
  expect_listener_release_group(mock_listener, "global group id",
                                &group_release_ack_ctxs);
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  expect_listener_acquire_group(mock_listener, "global group id",
                                &group_acquire_ack_ctxs);

  entities = {{MIRROR_ENTITY_TYPE_GROUP, "global group id", 3}};
  mock_image_map->update_entities("", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_wait(mock_image_map.get(), global_group_ids, 0,
                       &group_release_ack_ctxs);
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_group_ids, 0,
                         &group_acquire_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Initialize an ImageMap and fail the first mapping update with -EIO.
// 2. Add remote images and let the mapping update retry successfully.
// Expected: The images are eventually mapped and acquired.
TEST_F(TestMockImageMap, AcquireImageErrorRetry) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> initial_global_image_ids{
    "global id 1", "global id 2"
  };

  // UPDATE_MAPPING failure
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, -EIO);

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, initial_global_image_ids,
                          &peer_ack_ctxs);

  // initial image list
  auto entities = make_image_entities(initial_global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(initial_global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), initial_global_image_ids, 0,
                         &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Discover matching remote and local image entries.
// 2. Remove the remote entries first, then the local entries.
// Expected: Local copies keep their mappings until local removal triggers
//   release.
TEST_F(TestMockImageMap, RemoveRemoteAndLocalImage) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  // remote image set
  std::set<std::string> initial_remote_global_image_ids{
    "global id 1"
  };

  // local image set
  std::set<std::string> initial_local_global_image_ids{
    "global id 1"
  };

  // remote/local images to remove
  std::set<std::string> remote_remove_global_image_ids{
    "global id 1"
  };
  std::set<std::string> local_remove_global_image_ids{
    "global id 1"
  };

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, initial_remote_global_image_ids,
                          &peer_ack_ctxs);

  // initial remote image list
  auto entities = make_image_entities(initial_remote_global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(initial_remote_global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), initial_remote_global_image_ids,
                         0, &peer_ack_ctxs);

  // set initial local image list -- this is a no-op from policy pov
  entities = make_image_entities(initial_local_global_image_ids);
  mock_image_map->update_entities("", std::move(entities), {}, {});

  // remove remote images -- this should be a no-op from policy pov
  // except the listener notification
  std::map<std::string, Context*> peer_ack_remove_ctxs;
  listener_remove_images(mock_listener, "uuid1", remote_remove_global_image_ids,
                         &peer_ack_remove_ctxs);

  entities = make_image_entities(remote_remove_global_image_ids);
  mock_image_map->update_entities("uuid1", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(remote_remove_global_image_ids.size()));

  // RELEASE+REMOVE_MAPPING
  expect_add_event(mock_threads);
  listener_release_images(mock_listener, local_remove_global_image_ids,
                          &peer_ack_ctxs);
  update_map_request(mock_threads, mock_update_request, local_remove_global_image_ids, 0);

  // remove local images
  entities = make_image_entities(local_remove_global_image_ids);
  mock_image_map->update_entities("", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(local_remove_global_image_ids.size()));

  remote_peer_ack_nowait(mock_image_map.get(), local_remove_global_image_ids,
                         0,  &peer_ack_remove_ctxs);
  remote_peer_ack_wait(mock_image_map.get(), local_remove_global_image_ids,
                       0, &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Discover a remote image, then its local copy.
// 2. Remove only the local copy.
// Expected: Release and reacquire the replayer so the remote image can
//   recreate the copy.
TEST_F(TestMockImageMap, RemoveLocalImageWithRemotePeer) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> global_image_ids{"global image id"};
  MockUpdateRequest mock_update_request;
  std::map<std::string, Context*> image_ack_ctxs;

  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  listener_acquire_images(mock_listener, global_image_ids, &image_ack_ctxs);

  auto entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});
  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(1));
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &image_ack_ctxs);

  // The local copy is discovered after the remote copy.
  entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("", std::move(entities), {}, {});

  expect_add_event(mock_threads);
  listener_release_images(mock_listener, global_image_ids, &image_ack_ctxs);

  // Removing only the local copy should release and reacquire the replayer.
  entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(1));

  update_map_and_acquire(mock_threads, mock_update_request, mock_listener,
                         global_image_ids, 0, &image_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), global_image_ids, 0,
                                &image_ack_ctxs);
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &image_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map images to the current mirror instances.
// 2. Add another instance and complete the resulting ownership changes.
// Expected: Selected images move through release, map update, and acquire.
TEST_F(TestMockImageMap, AddInstance) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> global_image_ids{
    "global id 1", "global id 2", "global id 3", "global id 4", "global id 5"
  };

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, global_image_ids,
                          &peer_ack_ctxs);

  // initial image list
  auto entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  mock_image_map->update_instances_added({m_local_instance_id});

  std::set<std::string> shuffled_global_image_ids;

  // RELEASE+UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 3, &shuffled_global_image_ids,
                                  &peer_ack_ctxs);

  mock_image_map->update_instances_added({"9876"});

  wait_for_scheduled_task();
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                0, &peer_ack_ctxs);

  // completion shuffle action for now (re)mapped images
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map images across mirror instances.
// 2. Remove one instance and complete ownership changes.
// Expected: Its images are released and reassigned to surviving instances.
TEST_F(TestMockImageMap, RemoveInstance) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> global_image_ids{
    "global id 1", "global id 2", "global id 3", "global id 4", "global id 5"
  };

  expect_add_event(mock_threads);

  // UPDATE_MAPPING+ACQUIRE
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, global_image_ids,
                          &peer_ack_ctxs);

  // set initial image list
  auto entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(global_image_ids.size()));

  // remote peer ACKs image acquire request -- completing action
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  mock_image_map->update_instances_added({m_local_instance_id});

  std::set<std::string> shuffled_global_image_ids;

  // RELEASE+UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 3, &shuffled_global_image_ids,
                                  &peer_ack_ctxs);

  mock_image_map->update_instances_added({"9876"});

  wait_for_scheduled_task();
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                0, &peer_ack_ctxs);

  // completion shuffle action for now (re)mapped images
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  shuffled_global_image_ids.clear();

  // remove added instance
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 2, &shuffled_global_image_ids,
                                  &peer_ack_ctxs);

  mock_image_map->update_instances_removed({"9876"});

  wait_for_scheduled_task();
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                0, &peer_ack_ctxs);

  // completion shuffle action for now (re)mapped images
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Load mapped images and add another mirror instance.
// 2. Complete redistribution, then add a further instance.
// Expected: The next redistribution does not move the same images back again.
TEST_F(TestMockImageMap, AddInstancePingPongImageTest) {
  EXPECT_EQ(0, _rados->conf_set("rbd_mirror_image_policy_migration_throttle", "600"));

  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  std::set<std::string> global_image_ids{
    "global id 1", "global id 2", "global id 3", "global id 4", "global id 5",
    "global id 6", "global id 7", "global id 8", "global id 9", "global id 10",
    "global id 11", "global id 12", "global id 13", "global id 14"
  };

  std::map<GlobalId, cls::rbd::MirrorImageMap> image_mapping;
  bufferlist bl;
  image_map::PolicyMetaNone policy_meta;
  encode(image_map::PolicyData(1, policy_meta), bl);
  for (auto& global_image_id : global_image_ids) {
    GlobalId global_id{MIRROR_ENTITY_TYPE_IMAGE, global_image_id};
    image_mapping[global_id] = {m_local_instance_id, {}, bl};
  }

  // ACQUIRE
  MockLoadRequest mock_load_request;
  EXPECT_CALL(mock_load_request, send()).WillOnce(
    Invoke([&mock_load_request, &image_mapping]() {
      *mock_load_request.image_map = image_mapping;
      mock_load_request.on_finish->complete(0);
    }));

  expect_add_event(mock_threads);
  MockListener mock_listener(this);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, global_image_ids,
                          &peer_ack_ctxs);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  mock_image_map->update_instances_added({m_local_instance_id});

  // remote peer ACKs image acquire request -- completing action
  ASSERT_TRUE(wait_for_listener_notify(global_image_ids.size()));
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  // RELEASE+UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  listener_acquire_images(mock_listener, global_image_ids,
                          &peer_ack_ctxs);

  // set initial image list
  auto entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(global_image_ids.size()));

  // remote peer ACKs image acquire request -- completing action
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  std::set<std::string> shuffled_global_image_ids;

  // RELEASE+UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 7, &shuffled_global_image_ids,
                                  &peer_ack_ctxs);

  mock_image_map->update_instances_added({"9876"});

  wait_for_scheduled_task();
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                0, &peer_ack_ctxs);

  // completion shuffle action for now (re)mapped images
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  std::set<std::string> migrated_global_image_ids(shuffled_global_image_ids);
  shuffled_global_image_ids.clear();

  // RELEASE+UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 3, &shuffled_global_image_ids,
                                  &peer_ack_ctxs);

  // add another instance
  mock_image_map->update_instances_added({"5432"});

  wait_for_scheduled_task();
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                0, &peer_ack_ctxs);

  // completion shuffle action for now (re)mapped images
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);

  // shuffle set should be distinct
  std::set<std::string> reshuffled;
  std::set_intersection(migrated_global_image_ids.begin(), migrated_global_image_ids.end(),
                        shuffled_global_image_ids.begin(), shuffled_global_image_ids.end(),
                        std::inserter(reshuffled, reshuffled.begin()));
  ASSERT_TRUE(reshuffled.empty());

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Redistribute mapped images to another instance.
// 2. Remove images while their owning instance is also being removed.
// Expected: The pending releases and mapping changes finish without retaining
//   removed images.
TEST_F(TestMockImageMap, RemoveInstanceWithRemoveImage) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> global_image_ids{
    "global id 1", "global id 2", "global id 3", "remote id 4",
  };

  expect_add_event(mock_threads);
  // UPDATE_MAPPING+ACQUIRE
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, global_image_ids,
                          &peer_ack_ctxs);

  // initial image list
  auto entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(global_image_ids.size()));

  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  mock_image_map->update_instances_added({m_local_instance_id});

  std::set<std::string> shuffled_global_image_ids;

  // RELEASE+UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 2, &shuffled_global_image_ids,
                                  &peer_ack_ctxs);

  mock_image_map->update_instances_added({"9876"});

  wait_for_scheduled_task();
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                0, &peer_ack_ctxs);

  // completion shuffle action for now (re)mapped images
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  // RELEASE

  std::map<std::string, Context*> peer_ack_remove_ctxs;
  listener_remove_images(mock_listener, "uuid1", shuffled_global_image_ids,
                         &peer_ack_remove_ctxs);
  expect_add_event(mock_threads);
  listener_release_images(mock_listener, shuffled_global_image_ids,
                          &peer_ack_ctxs);
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);

  entities = make_image_entities(shuffled_global_image_ids);
  mock_image_map->update_entities("uuid1", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size() * 2));

  // instance failed -- update policy for instance removal
  mock_image_map->update_instances_removed({"9876"});

  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids,
                         -ENOENT, &peer_ack_remove_ctxs);
  remote_peer_ack_wait(mock_image_map.get(), shuffled_global_image_ids,
                       -EBLOCKLISTED, &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map images and begin redistribution to another instance.
// 2. Fail acquire and release when an instance is blocklisted, then remove
//   affected images.
// Expected: Notifications and cleanup finish after the ownership errors.
TEST_F(TestMockImageMap, AddErrorAndRemoveImage) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  mock_image_map->update_instances_added({m_local_instance_id});

  std::set<std::string> global_image_ids{
    "global id 1", "global id 2", "global id 3", "remote id 4",
  };

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, global_image_ids,
                          &peer_ack_ctxs);

  // initial image list
  auto entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  std::set<std::string> shuffled_global_image_ids;

  // RELEASE+UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 2, &shuffled_global_image_ids,
                                  &peer_ack_ctxs);

  mock_image_map->update_instances_added({"9876"});

  wait_for_scheduled_task();
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                0, &peer_ack_ctxs);
  wait_for_scheduled_task();

  mock_image_map->update_instances_removed({"9876"});

  std::set<std::string> released_global_image_ids;
  std::map<std::string, Context*> release_peer_ack_ctxs;
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 1, &released_global_image_ids,
                                  &release_peer_ack_ctxs);
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 1, &released_global_image_ids,
                                  &release_peer_ack_ctxs);

  // instance blocklisted -- ACQUIRE request fails
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids,
                         -EBLOCKLISTED, &peer_ack_ctxs);
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  std::map<std::string, Context*> remap_peer_ack_ctxs;
  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &remap_peer_ack_ctxs);

  // instance blocklisted -- RELEASE request fails
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                -ENOENT, &release_peer_ack_ctxs);
  wait_for_scheduled_task();

  // new peer acks acquire request
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &remap_peer_ack_ctxs);
  wait_for_scheduled_task();

  // remove image
  std::map<std::string, Context*> peer_ack_remove_ctxs;
  listener_remove_images(mock_listener, "uuid1", shuffled_global_image_ids,
                         &peer_ack_remove_ctxs);
  expect_add_event(mock_threads);
  listener_release_images(mock_listener, shuffled_global_image_ids,
                          &peer_ack_ctxs);
  update_map_request(mock_threads, mock_update_request, shuffled_global_image_ids, 0);

  entities = make_image_entities(shuffled_global_image_ids);
  mock_image_map->update_entities("uuid1", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size() * 2));

  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &peer_ack_remove_ctxs);
  remote_peer_ack_wait(mock_image_map.get(), shuffled_global_image_ids, 0,
                       &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map images reported by one remote mirror UUID.
// 2. Remove that remote image set and add the replacement set under a new
//   UUID.
// Expected: Old ownership is released and the new image set is acquired.
TEST_F(TestMockImageMap, MirrorUUIDUpdated) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  // remote image set
  std::set<std::string> initial_remote_global_image_ids{
    "global id 1", "global id 2", "global id 3"
  };

  // remote/local images to remove
  std::set<std::string> remote_removed_global_image_ids{
    "global id 1", "global id 2", "global id 3"
  };

  std::set<std::string> remote_added_global_image_ids{
    "global id 1", "global id 2", "global id 3"
  };

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, initial_remote_global_image_ids,
                          &peer_ack_ctxs);

  // initial remote image list
  auto entities = make_image_entities(initial_remote_global_image_ids);
  mock_image_map->update_entities("uuid1", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(initial_remote_global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(),
                         initial_remote_global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  // RELEASE+REMOVE_MAPPING
  std::map<std::string, Context*> peer_remove_ack_ctxs;
  listener_remove_images(mock_listener, "uuid1", remote_removed_global_image_ids,
                         &peer_remove_ack_ctxs);
  expect_add_event(mock_threads);
  listener_release_images(mock_listener, remote_removed_global_image_ids,
                          &peer_ack_ctxs);
  update_map_request(mock_threads, mock_update_request, remote_removed_global_image_ids, 0);

  entities = make_image_entities(remote_removed_global_image_ids);
  mock_image_map->update_entities("uuid1", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(remote_removed_global_image_ids.size() * 2));

  remote_peer_ack_nowait(mock_image_map.get(),
                         remote_removed_global_image_ids, 0,
                         &peer_remove_ack_ctxs);
  remote_peer_ack_wait(mock_image_map.get(),
                       remote_removed_global_image_ids, 0,
                       &peer_ack_ctxs);

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  listener_acquire_images(mock_listener, remote_added_global_image_ids,
                          &peer_ack_ctxs);

  entities = make_image_entities(remote_added_global_image_ids);
  mock_image_map->update_entities("uuid2", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(remote_added_global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), remote_added_global_image_ids, 0,
                         &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

// Test sequence:
// 1. Map local images and distribute them across instances.
// 2. Remove redistributed images, add another set, and run periodic
//   rebalancing.
// Expected: The expected images are released, remapped, and acquired
//   successfully.
TEST_F(TestMockImageMap, RebalanceImageMap) {
  MockThreads mock_threads(m_threads);
  expect_work_queue(mock_threads);

  InSequence seq;

  MockLoadRequest mock_load_request;
  expect_load_request(mock_load_request, 0);

  MockListener mock_listener(this);

  std::unique_ptr<MockImageMap> mock_image_map{
    MockImageMap::create(m_local_io_ctx, &mock_threads, m_local_instance_id,
                         mock_listener)};

  C_SaferCond cond;
  mock_image_map->init(&cond);
  ASSERT_EQ(0, cond.wait());

  std::set<std::string> global_image_ids{
    "global id 1", "global id 2", "global id 3", "global id 4", "global id 5",
    "global id 6", "global id 7", "global id 8", "global id 9", "global id 10",
  };

  // UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  std::map<std::string, Context*> peer_ack_ctxs;
  listener_acquire_images(mock_listener, global_image_ids,
                          &peer_ack_ctxs);

  // initial image list
  auto entities = make_image_entities(global_image_ids);
  mock_image_map->update_entities("", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(global_image_ids.size()));

  // remote peer ACKs image acquire request
  remote_peer_ack_nowait(mock_image_map.get(), global_image_ids, 0,
                         &peer_ack_ctxs);
  wait_for_scheduled_task();

  mock_image_map->update_instances_added({m_local_instance_id});

  std::set<std::string> shuffled_global_image_ids;

  // RELEASE+UPDATE_MAPPING+ACQUIRE
  expect_add_event(mock_threads);
  expect_listener_images_unmapped(mock_listener, 5, &shuffled_global_image_ids,
                                  &peer_ack_ctxs);

  mock_image_map->update_instances_added({"9876"});

  wait_for_scheduled_task();
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                0, &peer_ack_ctxs);

  // completion shuffle action for now (re)mapped images
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);

  wait_for_scheduled_task();

  // remove all shuffled images -- make way for rebalance

  // RELEASE+REMOVE_MAPPING
  expect_add_event(mock_threads);
  listener_release_images(mock_listener, shuffled_global_image_ids,
                          &peer_ack_ctxs);
  update_map_request(mock_threads, mock_update_request, shuffled_global_image_ids,
                     0);

  entities = make_image_entities(shuffled_global_image_ids);
  mock_image_map->update_entities("", {}, std::move(entities), {});
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  remote_peer_ack_wait(mock_image_map.get(), shuffled_global_image_ids, 0,
                       &peer_ack_ctxs);
  wait_for_scheduled_task();

  shuffled_global_image_ids.clear();

  std::set<std::string> new_global_image_ids = {
    "global id 11"
  };

  expect_add_event(mock_threads);
  expect_update_request(mock_update_request, 0);
  expect_add_event(mock_threads);
  listener_acquire_images(mock_listener, new_global_image_ids, &peer_ack_ctxs);

  expect_rebalance_event(mock_threads); // rebalance task
  expect_add_event(mock_threads);       // update task scheduled by
                                        // rebalance task
  expect_listener_images_unmapped(mock_listener, 2, &shuffled_global_image_ids,
                                  &peer_ack_ctxs);

  entities = make_image_entities(new_global_image_ids);
  mock_image_map->update_entities("", std::move(entities), {}, {});

  ASSERT_TRUE(wait_for_map_update(1));
  ASSERT_TRUE(wait_for_listener_notify(new_global_image_ids.size()));

  // set rebalance interval
  CephContext *cct = reinterpret_cast<CephContext *>(m_local_io_ctx.cct());
  cct->_conf.set_val("rbd_mirror_image_policy_rebalance_timeout", "5");
  remote_peer_ack_nowait(mock_image_map.get(), new_global_image_ids, 0,
                         &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_TRUE(wait_for_listener_notify(shuffled_global_image_ids.size()));

  update_map_and_acquire(mock_threads, mock_update_request,
                         mock_listener, shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);
  remote_peer_ack_listener_wait(mock_image_map.get(), shuffled_global_image_ids,
                                0, &peer_ack_ctxs);

  // completion shuffle action for now (re)mapped images
  remote_peer_ack_nowait(mock_image_map.get(), shuffled_global_image_ids, 0,
                         &peer_ack_ctxs);

  wait_for_scheduled_task();
  ASSERT_EQ(0, when_shut_down(mock_image_map.get()));
}

} // namespace mirror
} // namespace rbd
