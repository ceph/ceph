// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Reads an object as a client older than Tentacle, or the kernel, does it:
 *
 *   ceph_test_crimson_old_client <osdmap> <pool> <object> [<osd>]
 *
 * <osdmap> is a file that `ceph osd getmap` wrote. The data goes to stdout.
 *
 * Such a client takes the position of the primary in the acting set for its
 * shard. In an EC pool with allow_ec_optimizations that is wrong if the PG has
 * a pg_temp, and the OSD has to correct it. It knows from the features of the
 * connection that it has to. The Messenger always says that it has all
 * features, so this has its own connection. It needs a cluster without
 * authentication.
 *
 * With <osd>, this asks that OSD instead for a read that any replica may serve,
 * but that must keep its order with the writes. An older librados sends such
 * requests. The OSD has to refuse them with EINVAL. The pool must be replicated.
 *
 * Exits with 1 if the OSD does not answer as it has to, and with 2 if this is no
 * test: the shard that is sent is right, or the arguments are wrong.
 * qa/standalone/crimson/client-requests.sh uses it.
 */

#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

#include "auth/none/AuthNoneProtocol.h"
#include "common/ceph_argparse.h"
#include "common/errno.h"
#include "common/safe_io.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "include/ceph_features.h"
#include "include/msgr.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "msg/Message.h"
#include "msg/async/compression_onwire.h"
#include "msg/async/crypto_onwire.h"
#include "msg/async/frames_v2.h"
#include "osd/OSDMap.h"

using namespace ceph::msgr::v2;

namespace {

constexpr uint64_t OLD_FEATURES = CEPH_FEATURES_SUPPORTED_DEFAULT &
  ~(CEPH_FEATURE_SERVER_TENTACLE |
    CEPH_FEATURE_SERVER_UMBRELLA |
    CEPH_FEATURE_OSD_STRETCH_ZONES);

constexpr int REPLY_TIMEOUT_SEC = 30;

class OldClient {
  int fd = -1;
  // no encryption, no compression
  ceph::crypto::onwire::rxtx_t crypto;
  ceph::compression::onwire::rxtx_t compression;
  FrameAssembler tx{&crypto, true, true, &compression};
  FrameAssembler rx{&crypto, true, true, &compression};
  uint64_t features = 0;

  struct frame_t {
    Tag tag;
    segment_bls_t segments;
  };

  void send(const bufferlist& bl) {
    if (int r = bl.write_fd(fd); r < 0) {
      throw std::system_error(-r, std::generic_category(), "cannot send");
    }
  }

  bufferlist receive(size_t len) {
    bufferlist bl;
    if (len > 0) {
      ceph::bufferptr bp(len);
      if (ssize_t r = safe_read_exact(fd, bp.c_str(), len); r < 0) {
        throw std::system_error(-r, std::generic_category(), "no answer");
      }
      bl.push_back(std::move(bp));
    }
    return bl;
  }

  template <typename F>
  void send_frame(F frame) {
    send(frame.get_buffer(tx));
  }

  frame_t receive_frame() {
    frame_t frame;
    auto preamble = receive(rx.get_preamble_onwire_len());
    frame.tag = rx.disassemble_preamble(preamble);
    for (size_t i = 0; i < rx.get_num_segments(); ++i) {
      frame.segments.push_back(receive(rx.get_segment_onwire_len(i)));
    }
    auto epilogue = receive(rx.get_epilogue_onwire_len());
    if (!rx.disassemble_segments(preamble, frame.segments.data(), epilogue)) {
      throw std::runtime_error("the OSD aborted a frame");
    }
    return frame;
  }

  template <typename F>
  F expect_frame() {
    auto frame = receive_frame();
    if (frame.tag != F::tag) {
      throw std::runtime_error(
        "got a frame with tag " + std::to_string(int(frame.tag)) +
        " and not " + std::to_string(int(F::tag)));
    }
    return F::Decode(frame.segments.back());
  }

public:
  ~OldClient() {
    if (fd >= 0) {
      ::close(fd);
    }
  }

  void connect(const entity_addr_t& osd_addr) {
    fd = ::socket(osd_addr.get_family(), SOCK_STREAM, 0);
    const timeval timeout{REPLY_TIMEOUT_SEC, 0};
    if (fd < 0 ||
        ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO,
                     &timeout, sizeof(timeout)) < 0 ||
        ::connect(fd, osd_addr.get_sockaddr(),
                  osd_addr.get_sockaddr_len()) < 0) {
      throw std::system_error(errno, std::generic_category(), "cannot connect");
    }

    using ceph::encode;
    using ceph::decode;
    bufferlist msgr_features;
    encode(uint64_t{CEPH_MSGR2_FEATURE_REVISION_1}, msgr_features);
    encode(uint64_t{0}, msgr_features);
    bufferlist banner;
    banner.append(CEPH_BANNER_V2_PREFIX, strlen(CEPH_BANNER_V2_PREFIX));
    encode(static_cast<uint16_t>(msgr_features.length()), banner);
    banner.claim_append(msgr_features);
    send(banner);
    const auto osd_banner = receive(
      strlen(CEPH_BANNER_V2_PREFIX) + sizeof(uint16_t));
    auto p = osd_banner.cbegin(strlen(CEPH_BANNER_V2_PREFIX));
    uint16_t len = 0;
    decode(len, p);
    receive(len);

    send_frame(HelloFrame::Encode(CEPH_ENTITY_TYPE_CLIENT, osd_addr));
    auto hello = expect_frame<HelloFrame>();

    EntityName name;
    name.from_str("client.admin");
    AuthNoneAuthorizer authorizer;
    authorizer.build_authorizer(name, ::getpid());
    send_frame(AuthRequestFrame::Encode(
      CEPH_AUTH_NONE, std::vector<uint32_t>{CEPH_CON_MODE_CRC},
      authorizer.bl));
    auto auth_done = expect_frame<AuthDoneFrame>();
    // there is no key to sign with
    send_frame(AuthSignatureFrame::Encode(sha256_digest_t()));
    expect_frame<AuthSignatureFrame>();

    auto my_addr = hello.peer_addr();
    my_addr.set_type(entity_addr_t::TYPE_MSGR2);
    my_addr.set_nonce(::getpid());
    send_frame(ClientIdentFrame::Encode(
      entity_addrvec_t(my_addr), osd_addr, auth_done.global_id(),
      1, OLD_FEATURES, msgr2_required, CEPH_MSG_CONNECT_LOSSY, 0));
    auto osd_ident = expect_frame<ServerIdentFrame>();
    features = osd_ident.supported_features() & OLD_FEATURES;
  }

  void send_message(Message& m) {
    m.set_seq(1);
    m.encode(features, MSG_CRC_ALL);
    const ceph_msg_header& header = m.get_header();
    const ceph_msg_footer& footer = m.get_footer();
    const ceph_msg_header2 header2{
      header.seq, header.tid,
      header.type, header.priority, header.version,
      ceph_le32(0), header.data_off,
      ceph_le64(0),
      footer.flags, header.compat_version, header.reserved};
    send_frame(MessageFrame::Encode(
      header2, m.get_payload(), m.get_middle(), m.get_data()));
  }

  ceph::ref_t<MOSDOpReply> receive_reply(int osd) {
    while (true) {
      auto frame = receive_frame();
      if (frame.tag != Tag::MESSAGE) {
        continue;
      }
      auto message = MessageFrame::Decode(frame.segments);
      const ceph_msg_header2 header2 = message.header();
      if (header2.type != CEPH_MSG_OSD_OPREPLY) {
        // such as a newer map
        continue;
      }
      ceph_msg_header header{
        header2.seq, header2.tid,
        header2.type, header2.priority, header2.version,
        ceph_le32(message.front_len()),
        ceph_le32(message.middle_len()),
        ceph_le32(message.data_len()),
        header2.data_off,
        entity_name_t::OSD(osd),
        header2.compat_version, header2.reserved,
        ceph_le32(0)};
      ceph_msg_footer footer{
        ceph_le32(0), ceph_le32(0), ceph_le32(0), ceph_le64(0), header2.flags};
      Message* m = decode_message(
        g_ceph_context, 0, header, footer,
        message.front(), message.middle(), message.data(), nullptr);
      if (!m) {
        throw std::runtime_error("cannot decode the reply");
      }
      return ceph::ref_t<MOSDOpReply>(static_cast<MOSDOpReply*>(m), false);
    }
  }
};

ceph::ref_t<MOSDOpReply> send_read(
  const OSDMap& osdmap, int osd, spg_t pgid, uint32_t hash,
  const std::string& oid, int more_flags)
{
  OldClient client;
  client.connect(osdmap.get_addrs(osd).msgr2_addr());

  const int flags = CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_ONDISK |
    CEPH_OSD_FLAG_KNOWN_REDIR | CEPH_OSD_FLAG_SUPPORTSPOOLEIO | more_flags;
  ceph::ref_t<MOSDOp> m(
    new MOSDOp(
      0, 1,
      hobject_t(object_t(oid), "", CEPH_NOSNAP, hash, pgid.pool(), ""),
      pgid, osdmap.get_epoch(), flags, OLD_FEATURES),
    false);
  m->set_snapid(CEPH_NOSNAP);
  m->set_retry_attempt(0);
  // the whole object
  m->read(0, 0);
  client.send_message(*m);
  return client.receive_reply(osd);
}

int ordered_balanced_read(
  const OSDMap& osdmap, const std::string& pool_name, const std::string& oid,
  const std::string& osd_name)
{
  const int64_t pool = osdmap.lookup_pg_pool_name(pool_name);
  if (pool < 0 || !osdmap.get_pg_pool(pool)->is_replicated()) {
    std::cerr << "there is no replicated pool " << pool_name << std::endl;
    return 2;
  }
  const int osd = std::atoi(osd_name.c_str());
  if (!osdmap.is_up(osd)) {
    std::cerr << "osd." << osd << " is not up" << std::endl;
    return 2;
  }
  const pg_t raw = osdmap.object_locator_to_pg(
    object_t(oid), object_locator_t(pool));
  const auto reply = send_read(
    osdmap, osd, spg_t(osdmap.raw_pg_to_pg(raw)), raw.ps(), oid,
    CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_RWORDERED);
  const int r = reply->get_result();
  std::cerr << "osd." << osd << " replied " << cpp_strerror(r) << std::endl;
  return r == -EINVAL ? 0 : 1;
}

int read_object(
  const OSDMap& osdmap, const std::string& pool_name, const std::string& oid)
{
  const int64_t pool = osdmap.lookup_pg_pool_name(pool_name);
  if (pool < 0) {
    std::cerr << "there is no pool " << pool_name << std::endl;
    return 2;
  }
  const pg_t raw = osdmap.object_locator_to_pg(
    object_t(oid), object_locator_t(pool));
  const pg_t pgid = osdmap.raw_pg_to_pg(raw);
  std::vector<int> acting;
  int primary = -1;
  spg_t correct;
  osdmap.pg_to_acting_osds(pgid, &acting, &primary);
  if (primary < 0 || !osdmap.get_primary_shard(pgid, &correct)) {
    std::cerr << pgid << " has no primary" << std::endl;
    return 2;
  }
  // the order of the pg_temp, which such a client takes for that of the shards
  if (osdmap.has_pgtemp(pgid)) {
    acting = osdmap.pgtemp_primaryfirst(*osdmap.get_pg_pool(pool), acting);
  }
  const auto position =
    std::find(acting.begin(), acting.end(), primary) - acting.begin();
  spg_t sent(pgid, shard_id_t(position));
  std::cerr << "osd." << primary << " has " << correct
            << ", an old client sends " << sent << std::endl;
  if (sent == correct) {
    return 2;
  }

  auto reply = send_read(osdmap, primary, sent, raw.ps(), oid, 0);
  if (int r = reply->get_result(); r < 0) {
    std::cerr << "the read failed: " << cpp_strerror(r) << std::endl;
    return 1;
  }
  std::vector<OSDOp> ops;
  reply->claim_ops(ops);
  if (ops.size() != 1) {
    std::cerr << "the reply has " << ops.size() << " ops" << std::endl;
    return 1;
  }
  return ops[0].outdata.write_fd(STDOUT_FILENO) < 0 ? 1 : 0;
}

}

int main(int argc, char** argv)
{
  if (argc != 4 && argc != 5) {
    std::cerr << "usage: " << argv[0] << " <osdmap> <pool> <object> [<osd>]"
              << std::endl;
    return 2;
  }
  std::vector<const char*> no_args;
  auto cct = global_init(
    nullptr, no_args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
    CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG);
  common_init_finish(g_ceph_context);

  OSDMap osdmap;
  try {
    bufferlist bl;
    std::string error;
    if (bl.read_file(argv[1], &error) < 0) {
      std::cerr << error << std::endl;
      return 2;
    }
    osdmap.decode(bl);
  } catch (const ceph::buffer::error& e) {
    std::cerr << argv[1] << " is no OSD map: " << e.what() << std::endl;
    return 2;
  }
  try {
    if (argc == 5) {
      return ordered_balanced_read(osdmap, argv[2], argv[3], argv[4]);
    }
    return read_object(osdmap, argv[2], argv[3]);
  } catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
  }
}
