// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <vector>

#include <gtest/gtest.h>

#include "crimson/common/logclient.h"
#include "messages/MLog.h"
#include "messages/MLogAck.h"
#include "test/crimson/gtest_seastar.h"

using seqs_t = std::vector<uint64_t>;

struct logclient_test_t : public seastar_test_suite_t {
  // only entries that are made by a channel need the messenger
  LogClient client{nullptr, LogClient::NO_FLAGS};
  uuid_d fsid;

  logclient_test_t() {
    fsid.parse("d9b2a1c4-5c5e-4a57-9d0d-3f0c0a6b7e11");
  }

  void queue() {
    LogEntry entry;
    client.queue(entry);
  }

  // the entries that are sent
  seqs_t sent(log_flushing_t flush) {
    seqs_t seqs;
    if (auto m = client.get_mon_log_message(flush); m) {
      for (const auto& entry : static_cast<MLog&>(*m).entries) {
        seqs.push_back(entry.seq);
      }
    }
    return seqs;
  }

  void ack(version_t last) {
    client.handle_log_ack(ceph::make_message<MLogAck>(fsid, last)).get();
  }
};

TEST_F(logclient_test_t, sends_once_in_a_session)
{
  run_async([this] {
    client.set_fsid(fsid).get();
    EXPECT_EQ(seqs_t{}, sent(log_flushing_t::NO_FLUSH));
    queue();
    queue();
    EXPECT_EQ((seqs_t{1, 2}), sent(log_flushing_t::NO_FLUSH));
    EXPECT_FALSE(client.are_pending());
    EXPECT_EQ(seqs_t{}, sent(log_flushing_t::NO_FLUSH));
    queue();
    EXPECT_TRUE(client.are_pending());
    EXPECT_EQ((seqs_t{3}), sent(log_flushing_t::NO_FLUSH));
  });
}

TEST_F(logclient_test_t, sends_again_in_a_new_session)
{
  run_async([this] {
    client.set_fsid(fsid).get();
    queue();
    queue();
    queue();
    EXPECT_EQ((seqs_t{1, 2, 3}), sent(log_flushing_t::NO_FLUSH));
    ack(1);
    EXPECT_EQ((seqs_t{2, 3}), sent(log_flushing_t::FLUSH));
    ack(2);
    EXPECT_EQ((seqs_t{3}), sent(log_flushing_t::FLUSH));
    ack(3);
    EXPECT_EQ(seqs_t{}, sent(log_flushing_t::FLUSH));
  });
}

TEST_F(logclient_test_t, waits_for_the_fsid)
{
  run_async([this] {
    queue();
    EXPECT_EQ(seqs_t{}, sent(log_flushing_t::FLUSH));
    client.set_fsid(fsid).get();
    EXPECT_EQ((seqs_t{1}), sent(log_flushing_t::NO_FLUSH));
  });
}
