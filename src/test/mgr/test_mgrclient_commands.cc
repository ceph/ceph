// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

// How MgrClient finishes the commands that never get a reply. There is no mgr
// session in these tests, so every command stays pending in the command table.

#include <cerrno>
#include <string>
#include <vector>

#include "TestMgr.h"
#include "common/Cond.h"
#include "mgr/MgrClient.h"

namespace {

class CommandMgrClient : public MgrClient {
public:
  using MgrClient::MgrClient;

  size_t
  num_pending()
  {
    std::lock_guard l(lock);
    return command_table.get_commands().size();
  }
};

// Records every completion. Like C_SaferCond it is not deleted by complete(),
// so it can live on the stack and notice being completed twice.
struct RecordingContext : public Context {
  std::vector<int> results;

  void finish(int r) override { results.push_back(r); }
  void complete(int r) override { finish(r); }
};

} // anonymous namespace

class MgrClientCommands : public TestMgr {
public:
  void
  SetUp() override
  {
    TestMgr::SetUp();
    client = std::make_unique<CommandMgrClient>(
        cct.get(), messenger.get(), &monmap);
    client->init();
  }

  void
  TearDown() override
  {
    // shutdown() can be called again after a test has already done it
    client->shutdown();
    client.reset();
    TestMgr::TearDown();
  }

protected:
  int
  start(Context* on_finish, ceph_tid_t* ptid = nullptr)
  {
    return client->start_command({"cmd"}, {}, &outbl, &outs, on_finish, ptid);
  }

  int
  start_tell(Context* on_finish, ceph_tid_t* ptid = nullptr)
  {
    return client->start_tell_command(
        "x", {"cmd"}, {}, &outbl, &outs, on_finish, ptid);
  }

  MonMap monmap;
  std::unique_ptr<CommandMgrClient> client;
  bufferlist outbl;
  std::string outs;
};

TEST_F(MgrClientCommands, ShutdownCancelsPendingCommands) {
  RecordingContext cli, tell;
  ASSERT_EQ(0, start(&cli));
  ASSERT_EQ(0, start_tell(&tell));
  ASSERT_EQ(2u, client->num_pending());

  client->shutdown();
  EXPECT_EQ(std::vector<int>{-ECANCELED}, cli.results);
  EXPECT_EQ(std::vector<int>{-ECANCELED}, tell.results);
  EXPECT_EQ(0u, client->num_pending());

  // a second shutdown must not complete them again
  client->shutdown();
  EXPECT_EQ(1u, cli.results.size());
  EXPECT_EQ(1u, tell.results.size());
}

TEST_F(MgrClientCommands, ShutdownHandlesNullOnFinish) {
  RecordingContext ctx;
  ASSERT_EQ(0, start(nullptr));
  ASSERT_EQ(0, start(&ctx));
  ASSERT_EQ(2u, client->num_pending());

  client->shutdown();
  EXPECT_EQ(std::vector<int>{-ECANCELED}, ctx.results);
  EXPECT_EQ(0u, client->num_pending());
}

TEST_F(MgrClientCommands, ShutdownWakesWaiter) {
  C_SaferCond cond;
  ASSERT_EQ(0, start(&cond));
  client->shutdown();
  EXPECT_EQ(-ECANCELED, cond.wait_for(10.0));
}

TEST_F(MgrClientCommands, CancelledCommandIsNotCompleted) {
  RecordingContext cancelled, cancelled_tell, pending;
  ceph_tid_t tid = 0, tell_tid = 0;
  ASSERT_EQ(0, start(&pending));
  ASSERT_EQ(0, start(&cancelled, &tid));
  ASSERT_EQ(0, start_tell(&cancelled_tell, &tell_tid));
  ASSERT_NE(tid, tell_tid);

  EXPECT_TRUE(client->cancel_command(tid));
  EXPECT_TRUE(client->cancel_command(tell_tid));
  EXPECT_EQ(1u, client->num_pending());
  EXPECT_FALSE(client->cancel_command(tid));

  // a late reply and a shutdown must both leave the cancelled command alone
  bufferlist data;
  data.append("late");
  EXPECT_TRUE(client->handle_command_reply(tid, data, "late", 0));
  client->shutdown();
  EXPECT_TRUE(cancelled.results.empty());
  EXPECT_TRUE(cancelled_tell.results.empty());
  EXPECT_EQ(0u, outbl.length());
  EXPECT_TRUE(outs.empty());
  EXPECT_EQ(std::vector<int>{-ECANCELED}, pending.results);
}

TEST_F(MgrClientCommands, CancelAfterReplyReportsCompleted) {
  RecordingContext ctx;
  ceph_tid_t tid = 0;
  ASSERT_EQ(0, start(&ctx, &tid));

  bufferlist data;
  data.append("out");
  EXPECT_TRUE(client->handle_command_reply(tid, data, "status", -EINVAL));
  EXPECT_FALSE(client->cancel_command(tid));
  EXPECT_EQ(std::vector<int>{-EINVAL}, ctx.results);
  EXPECT_EQ("out", outbl.to_str());
  EXPECT_EQ("status", outs);
}
