// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/rbd_mirror/test_mock_fixture.h"
#include "test/librados_test_stub/MockTestMemIoCtxImpl.h"
#include "test/librbd/mock/MockImageCtx.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/image_map/LoadRequest.h"
#include "tools/rbd_mirror/image_map/UpdateRequest.h"
#include "include/rbd_types.h"
#include "include/stringify.h"

namespace librbd {
namespace {

struct MockTestImageCtx : public librbd::MockImageCtx {
  explicit MockTestImageCtx(librbd::ImageCtx &image_ctx)
    : librbd::MockImageCtx(image_ctx) {
  }
};

} // anonymous namespace
} // namespace librbd

namespace rbd {
namespace mirror {
namespace image_map {

template <>
struct UpdateRequest<librbd::MockTestImageCtx> {
  static UpdateRequest* s_instance;
  std::set<std::string> remove_global_image_ids;
  Context *on_finish = nullptr;

  static UpdateRequest *create(
      librados::IoCtx &ioctx,
      std::map<std::string, cls::rbd::MirrorImageMap> &&update_mapping,
      std::set<std::string> &&remove_global_image_ids,
      Context *on_finish) {
    ceph_assert(s_instance != nullptr);
    s_instance->remove_global_image_ids = std::move(remove_global_image_ids);
    s_instance->on_finish = on_finish;
    return s_instance;
  }

  MOCK_METHOD0(send, void());

  UpdateRequest() {
    s_instance = this;
  }
};

UpdateRequest<librbd::MockTestImageCtx>* UpdateRequest<librbd::MockTestImageCtx>::s_instance = nullptr;

} // namespace image_map
} // namespace mirror
} // namespace rbd

// template definitions
#include "tools/rbd_mirror/image_map/LoadRequest.cc"
template class rbd::mirror::image_map::LoadRequest<librbd::MockTestImageCtx>;

namespace rbd {
namespace mirror {
namespace image_map {

using ::testing::_;
using ::testing::DoAll;
using ::testing::InSequence;
using ::testing::Invoke;
using ::testing::Return;
using ::testing::StrEq;
using ::testing::WithArg;
using ::testing::WithArgs;

class TestMockImageMapLoadRequest : public TestMockFixture {
public:
  typedef LoadRequest<librbd::MockTestImageCtx> MockLoadRequest;
  typedef UpdateRequest<librbd::MockTestImageCtx> MockUpdateRequest;
  typedef std::map<std::string, cls::rbd::MirrorImageMap> ImageMapping;

  // both listing methods take (start_after, max_return) as input, so check
  // where each page starts as well as what it returns
  void expect_list(librados::IoCtx &io_ctx, const std::string &oid,
                   const std::string &method,
                   const std::string &expected_start_after,
                   const bufferlist &out_bl, int r) {
    EXPECT_CALL(get_mock_io_ctx(io_ctx),
                exec_internal(StrEq(oid), _, StrEq("rbd"), StrEq(method),
                              _, _, _, _))
      .WillOnce(WithArgs<4, 5>(Invoke(
        [expected_start_after, out_bl, r](bufferlist& in_bl,
                                           bufferlist *out) {
          std::string start_after;
          auto it = in_bl.cbegin();
          decode(start_after, it);
          EXPECT_EQ(expected_start_after, start_after);
          *out = out_bl;
          return r;
        })));
  }

  void expect_image_map_list(librados::IoCtx &io_ctx,
                             const std::string &expected_start_after,
                             const ImageMapping &image_mapping, int r) {
    bufferlist bl;
    encode(image_mapping, bl);
    expect_list(io_ctx, RBD_MIRROR_LEADER, "mirror_image_map_list",
                expected_start_after, bl, r);
  }

  void expect_mirror_image_list(librados::IoCtx &io_ctx,
                                const std::string &expected_start_after,
                                const std::map<std::string, std::string> &ids,
                                int r) {
    bufferlist bl;
    encode(ids, bl);
    expect_list(io_ctx, RBD_MIRRORING, "mirror_image_list",
                expected_start_after, bl, r);
  }

  void expect_update_request(MockUpdateRequest &mock_update_request, int r) {
    EXPECT_CALL(mock_update_request, send())
      .WillOnce(Invoke([this, &mock_update_request, r]() {
          m_threads->work_queue->queue(mock_update_request.on_finish, r);
        }));
  }
};

TEST_F(TestMockImageMapLoadRequest, Success) {
  InSequence seq;
  expect_image_map_list(m_local_io_ctx, "",
                        {{"global id 1", {}}, {"global id 2", {}}}, 0);
  expect_mirror_image_list(m_local_io_ctx, "",
                           {{"local id 1", "global id 1"}}, 0);
  MockUpdateRequest mock_update_request;
  expect_update_request(mock_update_request, 0);

  C_SaferCond ctx;
  ImageMapping image_mapping;
  auto req = MockLoadRequest::create(m_local_io_ctx, &image_mapping, &ctx);
  req->send();
  ASSERT_EQ(0, ctx.wait());

  ASSERT_EQ(std::set<std::string>{"global id 2"},
            mock_update_request.remove_global_image_ids);
  ASSERT_EQ(1U, image_mapping.size());
  ASSERT_EQ(1U, image_mapping.count("global id 1"));
}

TEST_F(TestMockImageMapLoadRequest, LargeImageMap) {
  // a full first page of the image map must not make the directory
  // listing skip images: every mapped image below is still mirrored
  ImageMapping image_mapping_page;
  std::map<std::string, std::string> mirror_list;
  for (uint32_t idx = 1; idx <= 1024; ++idx) {
    auto global_id = "global id " + stringify(1000 + idx);
    image_mapping_page[global_id] = {};
    mirror_list["local id " + stringify(1000 + idx)] = global_id;
  }
  mirror_list["local id 9999"] = "global id 9999";
  auto last_global_id = image_mapping_page.rbegin()->first;
  auto last_local_id = std::prev(mirror_list.end(), 2)->first;
  auto mirror_list_page = mirror_list;
  mirror_list_page.erase("local id 9999");

  InSequence seq;
  expect_image_map_list(m_local_io_ctx, "", image_mapping_page, 0);
  expect_image_map_list(m_local_io_ctx, last_global_id,
                        {{"global id 9999", {}}}, 0);
  expect_mirror_image_list(m_local_io_ctx, "", mirror_list_page, 0);
  expect_mirror_image_list(m_local_io_ctx, last_local_id,
                           {{"local id 9999", "global id 9999"}}, 0);

  C_SaferCond ctx;
  ImageMapping image_mapping;
  auto req = MockLoadRequest::create(m_local_io_ctx, &image_mapping, &ctx);
  req->send();
  ASSERT_EQ(0, ctx.wait());

  ASSERT_EQ(1025U, image_mapping.size());
}

TEST_F(TestMockImageMapLoadRequest, ImageMapListError) {
  InSequence seq;
  expect_image_map_list(m_local_io_ctx, "", {}, -EINVAL);

  C_SaferCond ctx;
  ImageMapping image_mapping;
  auto req = MockLoadRequest::create(m_local_io_ctx, &image_mapping, &ctx);
  req->send();
  ASSERT_EQ(-EINVAL, ctx.wait());
}

TEST_F(TestMockImageMapLoadRequest, MirrorImageListError) {
  InSequence seq;
  expect_image_map_list(m_local_io_ctx, "", {{"global id 1", {}}}, 0);
  expect_mirror_image_list(m_local_io_ctx, "", {}, -EINVAL);

  C_SaferCond ctx;
  ImageMapping image_mapping;
  auto req = MockLoadRequest::create(m_local_io_ctx, &image_mapping, &ctx);
  req->send();
  ASSERT_EQ(-EINVAL, ctx.wait());
}

} // namespace image_map
} // namespace mirror
} // namespace rbd
