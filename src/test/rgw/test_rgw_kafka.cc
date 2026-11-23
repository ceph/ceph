// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// Unit tests for the RGW Kafka notification endpoint (rgw_kafka.{h,cc}).
//
// Unlike a hand-rolled mock of the librdkafka C API, these tests drive the
// *real* librdkafka linked into RGW against librdkafka's own in-process
// mock cluster (rdkafka_mock.h). The mock cluster speaks the Kafka wire
// protocol on localhost sockets, so rgw_kafka.cc exercises its real
// producer-creation / topic-handle / produce / delivery-report paths.
//
// This covers the regression scenario from tracker #68033 / #69566: a
// topic that the broker refuses (e.g. already created with conflicting
// ACLs). The mock cluster's rd_kafka_mock_topic_set_error() makes the
// broker return that error in Metadata responses; librdkafka surfaces it
// as a produce delivery failure; rgw_kafka's post-#59741 code invokes the
// user callback with a negative errno instead of crashing.

#include "rgw_kafka.h"

#include "common/ceph_context.h"

#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafka_mock.h>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <thread>

using namespace rgw;

namespace {

const std::chrono::milliseconds wait_time(10);

// RAII handle to the real librdkafka producer that *hosts* the mock
// cluster, plus the mock cluster itself. The host producer is not used
// to publish; it only provides the rd_kafka_t* the mock cluster needs
// for internal bookkeeping. RGW's own producer (created inside
// rgw_kafka::connect) connects to the cluster's localhost bootstraps.
struct MockCluster {
  rd_kafka_t* host = nullptr;
  rd_kafka_mock_cluster_t* cluster = nullptr;

  ~MockCluster() {
    if (cluster) rd_kafka_mock_cluster_destroy(cluster);
    if (host) rd_kafka_destroy(host);
  }

  // Bootstrap servers (e.g. "127.0.0.1:54321,127.0.0.1:54322,...") that
  // rgw_kafka::connect should be pointed at to reach this mock cluster.
  const char* bootstraps() const {
    return rd_kafka_mock_cluster_bootstraps(cluster);
  }
};

bool create_mock_cluster(MockCluster& mc) {
  rd_kafka_conf_t* conf = rd_kafka_conf_new();
  if (!conf) return false;
  char errstr[512];
  mc.host = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
  // rd_kafka_new() takes ownership of conf on both success and failure.
  if (!mc.host) {
    rd_kafka_conf_destroy(conf);
    return false;
  }
  mc.cluster = rd_kafka_mock_cluster_new(mc.host, 3);
  return mc.cluster != nullptr;
}

}  // namespace

class CctCleaner {
  CephContext* cct;
public:
  explicit CctCleaner(CephContext* _cct) : cct(_cct) {}
  ~CctCleaner() {
#ifdef WITH_CRIMSON
    delete cct;
#else
    cct->put();
#endif
  }
};

auto cct = new CephContext(CEPH_ENTITY_TYPE_CLIENT);
CctCleaner cleaner(cct);

class TestKafka : public ::testing::Test {
protected:
  kafka::connection_id_t conn_id;
  unsigned current_dequeued = 0U;

  // Set in SetUp(). connect() uses this URL.
  std::string broker_url;

  std::unique_ptr<MockCluster> mc;

  void SetUp() override {
    ASSERT_TRUE(kafka::init(cct));
    current_dequeued = kafka::get_dequeued();

    mc = std::make_unique<MockCluster>();
    ASSERT_TRUE(create_mock_cluster(*mc)) << "failed to create mock cluster";
    ASSERT_NE(mc->bootstraps(), nullptr);
    // librdkafka URLs need a scheme; "kafka://" is what rgw_kafka expects.
    broker_url = std::string("kafka://") + mc->bootstraps();
  }

  void TearDown() override {
    kafka::shutdown();
  }

  // Connect to the mock cluster.
  bool connect() {
    return kafka::connect(conn_id, broker_url, false /*ssl*/, false /*verify*/,
                          boost::none, boost::none, boost::none,
                          boost::none, boost::none, boost::none,
                          boost::none, boost::none, boost::none,
                          boost::none, boost::none, boost::none);
  }

  // Wait for at least one new message to be dequeued since the last drain
  // and then for all in-flight callbacks to fire.
  void wait_until_drained() {
    const auto deadline = std::chrono::steady_clock::now()
                          + std::chrono::seconds(30);
    while (kafka::get_dequeued() == current_dequeued) {
      ASSERT_LT(std::chrono::steady_clock::now(), deadline)
          << "timed out waiting for a message to be dequeued";
      std::this_thread::sleep_for(wait_time);
    }
    while (kafka::get_inflight() > 0) {
      ASSERT_LT(std::chrono::steady_clock::now(), deadline)
          << "timed out waiting for inflight messages to clear";
      std::this_thread::sleep_for(wait_time);
    }
    current_dequeued = kafka::get_dequeued();
  }
};

std::atomic<bool> callback_invoked(false);
std::atomic<int> callback_rc(0);

void my_callback(int rc) {
  callback_rc = rc;
  callback_invoked = true;
}

// ---------------------------------------------------------------------------
// Regression coverage for tracker #68033 / #69566.
//
// The broker rejects the topic rgw tries to produce to -- the scenario
// described in #69566 ("a topic being used by the RGW is already created
// with ACL"). rd_kafka_mock_topic_set_error() makes the mock broker return
// RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED in Metadata responses for
// that topic. librdkafka can't resolve partitions for the produce and
// surfaces the broker error as a delivery failure; rgw_kafka's post-#59741
// code (which keys its topic cache on the topic name string and invokes
// the publish callback with a negative errno on delivery failure rather
// than dereferencing a NULL rd_kafka_topic_t*) must fire the callback with
// rc < 0 and not crash.
// ---------------------------------------------------------------------------
TEST_F(TestKafka, TopicAuthorizationFailed) {
  ASSERT_TRUE(connect());

  // Make the broker refuse the topic -- "already created with ACL" maps
  // to TOPIC_AUTHORIZATION_FAILED in the Kafka protocol.
  rd_kafka_mock_topic_set_error(mc->cluster, "topic-with-acl",
                                RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED);

  callback_invoked = false;
  callback_rc = 0;

  auto rc = kafka::publish_with_confirm(conn_id, "topic-with-acl", "message",
                                        my_callback);
  EXPECT_EQ(rc, 0);
  wait_until_drained();
  EXPECT_TRUE(callback_invoked)
      << "callback was not invoked on broker topic rejection";
  EXPECT_LT(callback_rc.load(), 0)
      << "expected negative errno on broker topic rejection, got "
      << callback_rc.load();
}

// Same scenario with TOPIC_ALREADY_EXISTS -- the literal error code named
// in tracker #68033's crash description.
TEST_F(TestKafka, TopicAlreadyExists) {
  ASSERT_TRUE(connect());

  rd_kafka_mock_topic_set_error(mc->cluster, "topic-exists",
                                RD_KAFKA_RESP_ERR_TOPIC_ALREADY_EXISTS);

  callback_invoked = false;
  callback_rc = 0;

  auto rc = kafka::publish_with_confirm(conn_id, "topic-exists", "message",
                                        my_callback);
  EXPECT_EQ(rc, 0);
  wait_until_drained();
  EXPECT_TRUE(callback_invoked);
  EXPECT_LT(callback_rc.load(), 0);
}

// Happy path: no error injected, the broker accepts the produce and the
// delivery callback fires with rc == 0.
TEST_F(TestKafka, PublishAck) {
  ASSERT_TRUE(connect());

  callback_invoked = false;
  callback_rc = 0;

  auto rc = kafka::publish_with_confirm(conn_id, "topic-ok", "message",
                                        my_callback);
  EXPECT_EQ(rc, 0);
  wait_until_drained();
  EXPECT_TRUE(callback_invoked);
  EXPECT_EQ(callback_rc.load(), 0);
}

// Produce-level failure: the broker accepts the topic but rejects the
// produce request itself (e.g. timed out). rd_kafka_mock_push_request_errors
// with ApiKey 0 (ProduceRequest) makes the next produce return an error,
// which librdkafka surfaces as a delivery failure -> callback rc < 0.
TEST_F(TestKafka, ProduceFailure) {
  ASSERT_TRUE(connect());

  rd_kafka_resp_err_t err = RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE;
  rd_kafka_mock_push_request_errors(mc->cluster, 0 /*ProduceRequest*/, 1, err);

  callback_invoked = false;
  callback_rc = 0;

  auto rc = kafka::publish_with_confirm(conn_id, "topic-produce-fail",
                                        "message", my_callback);
  EXPECT_EQ(rc, 0);
  wait_until_drained();
  EXPECT_TRUE(callback_invoked);
  EXPECT_LT(callback_rc.load(), 0);
}
