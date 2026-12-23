// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/librbd/test_mock_fixture.h"
#include "test/librbd/test_support.h"
#include "test/librbd/mock/MockImageCtx.h"
#include "test/librbd/mock/MockOperations.h"
#include "test/librados_test_stub/MockTestMemIoCtxImpl.h"
#include "common/Cond.h"
#include "librbd/Utils.h"
#include "librbd/group/RemoveGroupUserSnapshotRequest.h"

namespace librbd {

namespace {

struct MockTestImageCtx : public MockImageCtx {
  static MockTestImageCtx* s_instance;
  static MockTestImageCtx* create(const std::string &image_name,
                                  const std::string &image_id,
                                  const char *snap, librados::IoCtx& p,
                                  bool read_only) {
    ceph_assert(s_instance != nullptr);
    return s_instance;
  }

  explicit MockTestImageCtx(librbd::ImageCtx& image_ctx)
    : MockImageCtx(image_ctx) {
    s_instance = this;
  }
};

MockTestImageCtx* MockTestImageCtx::s_instance = nullptr;

} // anonymous namespace
} // namespace librbd

#include "librbd/group/RemoveGroupUserSnapshotRequest.cc"
template class librbd::group::RemoveGroupUserSnapshotRequest<
  librbd::MockTestImageCtx>;

namespace librbd {
namespace group {

using ::testing::_;
using ::testing::InSequence;
using ::testing::Invoke;
using ::testing::Return;
using ::testing::StrEq;
using ::testing::WithArg;

class TestMockGroupRemoveGroupUserSnapshotRequest : public TestMockFixture {
public:
  typedef RemoveGroupUserSnapshotRequest<MockTestImageCtx> MockRemoveRequest;

  const std::string m_group_id = "group id";
  const std::string m_group_snap_id = "group snap id";
  // snap id recorded in the group snapshot that does not exist in the image
  const uint64_t m_stale_snap_id = 0x3ade68b1;
  uint64_t m_snap_seq = 0;

  // Adds a snapshot to the (mock) image and returns its snap id.
  uint64_t snap_create(MockTestImageCtx &mock_image_ctx,
                       const cls::rbd::SnapshotNamespace &ns,
                       const std::string &snap_name) {
    EXPECT_TRUE(mock_image_ctx.snap_info.insert(
                  {++m_snap_seq,
                   SnapInfo{snap_name, ns, 0, {}, 0, 0, {}}}).second);
    return m_snap_seq;
  }

  cls::rbd::ImageSnapshotNamespaceGroup group_ns(
      const std::string &group_snap_id) {
    return {m_ioctx.get_id(), m_group_id, group_snap_id};
  }

  cls::rbd::GroupSnapshot group_snap(
      const MockTestImageCtx &mock_image_ctx,
      cls::rbd::GroupSnapshotState state, uint64_t recorded_snap_id,
      const cls::rbd::GroupSnapshotNamespace &ns =
        cls::rbd::GroupSnapshotNamespaceUser{}) {
    cls::rbd::GroupSnapshot snap{m_group_snap_id, ns, "snap name", state};
    snap.snaps.emplace_back(m_ioctx.get_id(), mock_image_ctx.id,
                            recorded_snap_id);
    return snap;
  }

  void expect_open_image(MockTestImageCtx &mock_image_ctx, int r) {
    EXPECT_CALL(*mock_image_ctx.state, open(_, _))
      .WillOnce(WithArg<1>(CompleteContext(
        r, mock_image_ctx.image_ctx->op_work_queue)));
  }

  void expect_close_image(MockTestImageCtx &mock_image_ctx, int r = 0) {
    EXPECT_CALL(*mock_image_ctx.state, close(_))
      .WillOnce(CompleteContext(r, mock_image_ctx.image_ctx->op_work_queue));
  }

  void expect_remove_snapshot(MockTestImageCtx &mock_image_ctx,
                              uint64_t snap_id, int r) {
    EXPECT_CALL(*mock_image_ctx.operations, snap_remove(_, _, _))
      .WillOnce(Invoke([&mock_image_ctx, snap_id, r](
                           const cls::rbd::SnapshotNamespace &snap_namespace,
                           const std::string &snap_name, Context *on_finish) {
                         auto it = mock_image_ctx.snap_info.find(snap_id);
                         EXPECT_NE(it, mock_image_ctx.snap_info.end());
                         if (it != mock_image_ctx.snap_info.end()) {
                           EXPECT_EQ(it->second.snap_namespace, snap_namespace);
                           EXPECT_EQ(it->second.name, snap_name);
                           if (r == 0) {
                             mock_image_ctx.snap_info.erase(it);
                           }
                         }
                         mock_image_ctx.image_ctx->op_work_queue->queue(
                           on_finish, r);
                       }));
  }

  void expect_remove_group_snapshot(int r) {
    using ceph::encode;
    bufferlist bl;
    encode(m_group_snap_id, bl);
    EXPECT_CALL(get_mock_io_ctx(m_ioctx),
                exec_internal(StrEq(librbd::util::group_header_name(m_group_id)),
                              _, StrEq("rbd"), StrEq("group_snap_remove"),
                              ContentsEqual(bl), _, _, _))
      .WillOnce(Return(r));
  }

  void remove_group_snapshot(int expected_r,
                             const cls::rbd::GroupSnapshot &snap) {
    C_SaferCond ctx;
    auto req = MockRemoveRequest::create(m_ioctx, m_group_id, snap, &ctx);
    req->send();
    ASSERT_EQ(expected_r, ctx.wait());
  }
};

// Test sequence:
// Remove user group snapshot whose recorded image snap id is
// stale. The image also has snapshots of another group snapshot and a
// plain user snapshot.
// Expected result: The image snapshot is found by its group namespace and removed,
// then the group record is removed and the image is closed. The other
// snapshots are not touched
TEST_F(TestMockGroupRemoveGroupUserSnapshotRequest, RemoveGroupUserSnapshot) {
  REQUIRE_FORMAT_V2();

  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));
  MockTestImageCtx mock_image_ctx(*ictx);

  auto image_snap_id = snap_create(mock_image_ctx, group_ns(m_group_snap_id),
                                   "image snap");
  snap_create(mock_image_ctx, group_ns("other group snap id"), "other group");
  snap_create(mock_image_ctx, cls::rbd::UserSnapshotNamespace{}, "user");
  auto snap = group_snap(mock_image_ctx, cls::rbd::GROUP_SNAPSHOT_STATE_CREATED,
                         m_stale_snap_id);

  InSequence sequence;
  expect_open_image(mock_image_ctx, 0);
  expect_remove_snapshot(mock_image_ctx, image_snap_id, 0);
  expect_remove_group_snapshot(0);
  expect_close_image(mock_image_ctx);

  remove_group_snapshot(0, snap);
  ASSERT_EQ(2U, mock_image_ctx.snap_info.size());
}

// Test sequence:
// 1. Remove a CREATING user group snapshot, which has no recorded snap id.
// Expected: Its image snapshot is found by the group namespace and removed.
TEST_F(TestMockGroupRemoveGroupUserSnapshotRequest, Creating) {
  REQUIRE_FORMAT_V2();

  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));
  MockTestImageCtx mock_image_ctx(*ictx);

  auto image_snap_id = snap_create(mock_image_ctx, group_ns(m_group_snap_id),
                                   "image snap");
  snap_create(mock_image_ctx, group_ns("other group snap id"), "other group");
  auto snap = group_snap(mock_image_ctx,
                         cls::rbd::GROUP_SNAPSHOT_STATE_CREATING, CEPH_NOSNAP);

  InSequence sequence;
  expect_open_image(mock_image_ctx, 0);
  expect_remove_snapshot(mock_image_ctx, image_snap_id, 0);
  expect_remove_group_snapshot(0);
  expect_close_image(mock_image_ctx);

  remove_group_snapshot(0, snap);
  ASSERT_EQ(1U, mock_image_ctx.snap_info.size());
}

// Test sequence:
// 1. Remove a CREATING snapshot for which no image snapshot was created yet.
// Expected: Nothing is removed from the image. The group snap is removed.
TEST_F(TestMockGroupRemoveGroupUserSnapshotRequest,
       CreatingWithoutImageSnapshots) {
  REQUIRE_FORMAT_V2();

  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));
  MockTestImageCtx mock_image_ctx(*ictx);

  snap_create(mock_image_ctx, group_ns("other group snap id"), "other group");
  auto snap = group_snap(mock_image_ctx,
                         cls::rbd::GROUP_SNAPSHOT_STATE_CREATING, CEPH_NOSNAP);

  InSequence sequence;
  expect_open_image(mock_image_ctx, 0);
  expect_remove_group_snapshot(0);
  expect_close_image(mock_image_ctx);

  remove_group_snapshot(0, snap);
  ASSERT_EQ(1U, mock_image_ctx.snap_info.size());
}

// Test sequence:
// 1. Remove a snapshot whose image no longer exists (open returns -ENOENT).
// Expected: The image's snapshot is gone with it, so this is not an error.
// The snapshot record is removed and there is no image to close.
TEST_F(TestMockGroupRemoveGroupUserSnapshotRequest, ImageMissing) {
  REQUIRE_FORMAT_V2();

  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));
  MockTestImageCtx mock_image_ctx(*ictx);
  auto snap = group_snap(mock_image_ctx, cls::rbd::GROUP_SNAPSHOT_STATE_CREATED,
                         m_stale_snap_id);

  InSequence sequence;
  expect_open_image(mock_image_ctx, -ENOENT);
  expect_remove_group_snapshot(0);

  remove_group_snapshot(0, snap);
}

// Test sequence:
// 1. Remove a snapshot whose image snapshot is already gone when it is removed
//    (snap_remove returns -ENOENT).
// Expected: Not an error. The snapshot is removed.
TEST_F(TestMockGroupRemoveGroupUserSnapshotRequest, ImageSnapshotMissing) {
  REQUIRE_FORMAT_V2();

  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));
  MockTestImageCtx mock_image_ctx(*ictx);

  auto image_snap_id = snap_create(mock_image_ctx, group_ns(m_group_snap_id),
                                   "image snap");
  auto snap = group_snap(mock_image_ctx, cls::rbd::GROUP_SNAPSHOT_STATE_CREATED,
                         image_snap_id);

  InSequence sequence;
  expect_open_image(mock_image_ctx, 0);
  expect_remove_snapshot(mock_image_ctx, image_snap_id, -ENOENT);
  expect_remove_group_snapshot(0);
  expect_close_image(mock_image_ctx);

  remove_group_snapshot(0, snap);
}

// Test sequence:
// 1. Remove a snapshot whose image cannot be opened (-EPERM).
// Expected: The error is returned and nothing is removed.
TEST_F(TestMockGroupRemoveGroupUserSnapshotRequest, OpenImageError) {
  REQUIRE_FORMAT_V2();

  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));
  MockTestImageCtx mock_image_ctx(*ictx);

  snap_create(mock_image_ctx, group_ns(m_group_snap_id), "image snap");
  auto snap = group_snap(mock_image_ctx, cls::rbd::GROUP_SNAPSHOT_STATE_CREATED,
                         m_stale_snap_id);

  InSequence sequence;
  expect_open_image(mock_image_ctx, -EPERM);

  remove_group_snapshot(-EPERM, snap);
  ASSERT_EQ(1U, mock_image_ctx.snap_info.size());
}

// Test sequence:
// 1. Remove a snapshot whose image snapshot cannot be removed (-EBUSY).
// Expected: The error is returned and the group record is kept so the
// removal can be retried.
TEST_F(TestMockGroupRemoveGroupUserSnapshotRequest, RemoveImageSnapshotError) {
  REQUIRE_FORMAT_V2();

  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));
  MockTestImageCtx mock_image_ctx(*ictx);

  auto image_snap_id = snap_create(mock_image_ctx, group_ns(m_group_snap_id),
                                   "image snap");
  auto snap = group_snap(mock_image_ctx, cls::rbd::GROUP_SNAPSHOT_STATE_CREATED,
                         image_snap_id);

  InSequence sequence;
  expect_open_image(mock_image_ctx, 0);
  expect_remove_snapshot(mock_image_ctx, image_snap_id, -EBUSY);
  expect_close_image(mock_image_ctx);

  remove_group_snapshot(-EBUSY, snap);
  ASSERT_EQ(1U, mock_image_ctx.snap_info.size());
}

// Test sequence:
// 1. Called the state machine with an mirror group snapshot.
// Expected: returns -EINVAL and no image or group snapshot is touched.
TEST_F(TestMockGroupRemoveGroupUserSnapshotRequest, NotUserSnapshot) {
  REQUIRE_FORMAT_V2();

  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));
  MockTestImageCtx mock_image_ctx(*ictx);
  auto snap = group_snap(mock_image_ctx, cls::rbd::GROUP_SNAPSHOT_STATE_CREATED,
                         m_stale_snap_id,
                         cls::rbd::GroupSnapshotNamespaceMirror{});

  remove_group_snapshot(-EINVAL, snap);
}

} // namespace group
} // namespace librbd
