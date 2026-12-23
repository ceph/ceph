// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <vector>

#include "common/LogClient.h"
#include "global/global_context.h"
#include "messages/MLog.h"
#include "messages/MLogAck.h"
#include "mon/MonMap.h"

#include "gtest/gtest.h"

using seqs_t = std::vector<uint64_t>;

class LogClientTest : public ::testing::Test {
protected:
  MonMap monmap;
  // only entries that are made by a channel need the messenger
  LogClient client{g_ceph_context, nullptr, &monmap, LogClient::NO_FLAGS};

  void queue() {
    LogEntry entry;
    client.queue(entry);
  }

  // the entries that are sent
  seqs_t sent(bool flush) {
    seqs_t seqs;
    if (auto m = client.get_mon_log_message(flush); m) {
      for (const auto& entry : static_cast<MLog&>(*m).entries) {
        seqs.push_back(entry.seq);
      }
    }
    return seqs;
  }

  void ack(version_t last) {
    auto m = ceph::make_message<MLogAck>(monmap.fsid, last);
    client.handle_log_ack(m.get());
  }
};

TEST_F(LogClientTest, sends_once_in_a_session)
{
  EXPECT_EQ(seqs_t{}, sent(false));
  queue();
  queue();
  EXPECT_EQ((seqs_t{1, 2}), sent(false));
  EXPECT_EQ(seqs_t{}, sent(false));
  queue();
  EXPECT_EQ((seqs_t{3}), sent(false));
}

TEST_F(LogClientTest, sends_again_in_a_new_session)
{
  queue();
  queue();
  queue();
  EXPECT_EQ((seqs_t{1, 2, 3}), sent(false));
  ack(1);
  EXPECT_EQ((seqs_t{2, 3}), sent(true));
  ack(2);
  EXPECT_EQ((seqs_t{3}), sent(true));
  ack(3);
  EXPECT_EQ(seqs_t{}, sent(true));
}

TEST_F(LogClientTest, first_session)
{
  queue();
  EXPECT_EQ((seqs_t{1}), sent(true));
}
