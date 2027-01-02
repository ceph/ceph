// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "FrameAssemblerV2.h"

#include <bit>
#include <optional>

#include "include/rados_encoder.h"
#include "msg/Message.h"
#include "osd/osd_types.h"
#include "Errors.h"
#include "SocketConnection.h"

using ceph::msgr::v2::FrameAssembler;
using ceph::msgr::v2::FrameError;
using ceph::msgr::v2::preamble_block_t;
using ceph::msgr::v2::SegmentIndex;
using ceph::msgr::v2::segment_t;
using ceph::msgr::v2::Tag;

namespace {

seastar::logger& logger() {
  return crimson::get_logger(ceph_subsys_ms);
}

struct write_span_t {
  uint32_t head_len = 0;
  uint32_t bulk_len = 0;
};

// Inspect a v8/v9 MOSDOp FRONT segment to find a large (>= min_bulk_len),
// page-aligned WRITE / WRITEFULL op inside the DATA segment.
// For compound writes such as RGW head-object PUTs (which prepend small
// setxattr/cmpxattr ops like RGW_ATTR_ID_TAG before a 4 MiB WRITEFULL),
// splitting off the small prefix keeps the write payload page-aligned and
// contiguous for zero-copy SeaStore adoption, zero-rebuild EC parity encoding,
// and O(1) buffer::raw CRC32C cache hits.
std::optional<write_span_t> find_osdop_large_write_span(
    const ceph::bufferlist& front_bl,
    uint16_t version,
    uint32_t data_len,
    uint32_t min_bulk_len,
    uint32_t page_size)
{
  if (version < 8 || version > 9) {
    return std::nullopt;
  }
  try {
    using ceph::decode;
    // NOTE: Called on RX FRONT before msgr2 verifies segment CRCs in
    // disassemble_segments(). Skip header fields strictly by wire-length with
    // bounds checks (no struct decoders that may ceph_assert on corrupted wire
    // bytes, and no heap allocations).
    auto skip_bytes = [](ceph::bufferlist::const_iterator& p,
                         uint64_t n) -> bool {
      if (p.get_remaining() < n) {
        return false;
      }
      p += static_cast<unsigned>(n);
      return true;
    };
    auto skip_struct = [&](ceph::bufferlist::const_iterator& p,
                           uint8_t min_v = 1) -> bool {
      if (p.get_remaining() < 6) {
        return false;
      }
      uint8_t struct_v = 0;
      uint8_t struct_compat = 0;
      uint32_t struct_len = 0;
      decode(struct_v, p);
      decode(struct_compat, p);
      decode(struct_len, p);
      if (struct_v < min_v) {
        return false;
      }
      return skip_bytes(p, struct_len);
    };
    auto skip_string = [&](ceph::bufferlist::const_iterator& p) -> bool {
      if (p.get_remaining() < 4) {
        return false;
      }
      uint32_t slen = 0;
      decode(slen, p);
      return skip_bytes(p, slen);
    };

    auto p = front_bl.cbegin();
    // spg_t pgid (ENCODE_START(1, 1))
    if (!skip_struct(p)) {
      return std::nullopt;
    }
    // uint32_t hash + epoch_t osdmap_epoch + uint32_t flags (12 bytes)
    if (!skip_bytes(p, sizeof(uint32_t) + sizeof(epoch_t) + sizeof(uint32_t))) {
      return std::nullopt;
    }
    // osd_reqid_t reqid (DENC_START_OSD_REQID(2, 2))
    if (!skip_struct(p)) {
      return std::nullopt;
    }
    // blkin_trace_info (3 x int64_t = 24 bytes)
    if (!skip_bytes(p, 3 * sizeof(int64_t))) {
      return std::nullopt;
    }
    // v9: opentelemetry jspan_context (ENCODE_START / DECODE_START)
    if (version >= 9 && !skip_struct(p)) {
      return std::nullopt;
    }
    // int32_t client_inc + utime_t mtime (4 + 8 = 12 bytes)
    if (!skip_bytes(p, sizeof(int32_t) + 2 * sizeof(uint32_t))) {
      return std::nullopt;
    }
    // object_locator_t (ENCODE_START(6, 3); legacy struct_v < 3 has no len)
    if (!skip_struct(p, 3)) {
      return std::nullopt;
    }
    // object_t oid (length-prefixed name)
    if (!skip_string(p)) {
      return std::nullopt;
    }
    if (p.get_remaining() < sizeof(uint16_t)) {
      return std::nullopt;
    }
    uint16_t num_ops = 0;
    decode(num_ops, p);
    uint64_t cur_off = 0;
    for (uint16_t i = 0; i < num_ops; ++i) {
      ceph_osd_op op;
      decode(op, p);
      const uint32_t plen = op.payload_len;
      if ((op.op == CEPH_OSD_OP_WRITE || op.op == CEPH_OSD_OP_WRITEFULL) &&
          plen >= min_bulk_len &&
          (plen & (page_size - 1)) == 0 &&
          cur_off + plen <= data_len) {
        return write_span_t{static_cast<uint32_t>(cur_off), plen};
      }
      cur_off += plen;
      if (cur_off > data_len) {
        return std::nullopt;
      }
    }
  } catch (const ceph::buffer::error&) {
    return std::nullopt;
  }
  return std::nullopt;
}

} // namespace anonymous

namespace crimson::net {

FrameAssemblerV2::FrameAssemblerV2(SocketConnection &_conn)
  : conn{_conn}, sid{seastar::this_shard_id()}
{
  assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
}

FrameAssemblerV2::~FrameAssemblerV2()
{
  assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
  assert(seastar::this_shard_id() == sid);
  if (has_socket()) {
    std::ignore = move_socket();
  }
}

#ifdef UNIT_TESTS_BUILT
// should be consistent to intercept() in ProtocolV2.cc
seastar::future<> FrameAssemblerV2::intercept_frames(
    std::vector<Breakpoint> bps,
    bp_type_t type)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  if (!conn.interceptor) {
    return seastar::now();
  }
  return conn.interceptor->intercept(conn, bps
  ).then([this, type](bp_action_t action) {
    return seastar::smp::submit_to(
        socket->get_shard_id(),
        [this, type, action] {
      socket->set_trap(type, action, &conn.interceptor->blocker);
    });
  });
}
#endif

void FrameAssemblerV2::set_is_rev1(bool _is_rev1)
{
  assert(seastar::this_shard_id() == sid);
  is_rev1 = _is_rev1;
  tx_frame_asm.set_is_rev1(_is_rev1);
  rx_frame_asm.set_is_rev1(_is_rev1);
}

void FrameAssemblerV2::create_session_stream_handlers(
  const AuthConnectionMeta &auth_meta,
  bool crossed)
{
  assert(seastar::this_shard_id() == sid);
  session_stream_handlers = ceph::crypto::onwire::rxtx_t::create_handler_pair(
      nullptr, auth_meta, is_rev1, crossed);
}

void FrameAssemblerV2::reset_handlers()
{
  assert(seastar::this_shard_id() == sid);
  session_stream_handlers = { nullptr, nullptr };
  session_comp_handlers = { nullptr, nullptr };
}

FrameAssemblerV2::mover_t
FrameAssemblerV2::to_replace()
{
  assert(seastar::this_shard_id() == sid);
  assert(is_socket_valid());

  clear();

  return mover_t{
      move_socket(),
      std::move(session_stream_handlers),
      std::move(session_comp_handlers)};
}

seastar::future<> FrameAssemblerV2::replace_by(FrameAssemblerV2::mover_t &&mover)
{
  assert(seastar::this_shard_id() == sid);

  clear();

  session_stream_handlers = std::move(mover.session_stream_handlers);
  session_comp_handlers = std::move(mover.session_comp_handlers);
  if (has_socket()) {
    return replace_shutdown_socket(std::move(mover.socket));
  } else {
    set_socket(std::move(mover.socket));
    return seastar::now();
  }
}

void FrameAssemblerV2::start_recording()
{
  assert(seastar::this_shard_id() == sid);
  record_io = true;
  rxbuf.clear();
  txbuf.clear();
}

FrameAssemblerV2::record_bufs_t
FrameAssemblerV2::stop_recording()
{
  assert(seastar::this_shard_id() == sid);
  ceph_assert_always(record_io == true);
  record_io = false;
  return record_bufs_t{std::move(rxbuf), std::move(txbuf)};
}

bool FrameAssemblerV2::has_socket() const
{
  assert((socket && conn.socket) || (!socket && !conn.socket));
  return bool(socket);
}

bool FrameAssemblerV2::is_socket_valid() const
{
  assert(seastar::this_shard_id() == sid);
#ifndef NDEBUG
  if (has_socket() && socket->get_shard_id() == sid) {
    assert(socket->is_shutdown() == is_socket_shutdown);
  }
#endif
  return has_socket() && !is_socket_shutdown;
}

seastar::shard_id
FrameAssemblerV2::get_socket_shard_id() const
{
  assert(seastar::this_shard_id() == sid);
  assert(is_socket_valid());
  return socket->get_shard_id();
}

SocketFRef FrameAssemblerV2::move_socket()
{
  assert(has_socket());
  conn.set_socket(nullptr);
  return std::move(socket);
}

void FrameAssemblerV2::set_socket(SocketFRef &&new_socket)
{
  assert(seastar::this_shard_id() == sid);
  assert(!has_socket());
  assert(new_socket);
  socket = std::move(new_socket);
  conn.set_socket(socket.get());
  is_socket_shutdown = false;
  assert(is_socket_valid());
}

void FrameAssemblerV2::learn_socket_ephemeral_port_as_connector(uint16_t port)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  // Note: may not invoke on the socket core
  socket->learn_ephemeral_port_as_connector(port);
}

template <bool may_cross_core>
void FrameAssemblerV2::shutdown_socket(crimson::common::Gated *gate)
{
  assert(seastar::this_shard_id() == sid);
  assert(is_socket_valid());
  is_socket_shutdown = true;
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    assert(gate);
    gate->dispatch_in_background("shutdown_socket", conn, [this] {
      return seastar::smp::submit_to(
          socket->get_shard_id(), [this] {
        socket->shutdown();
      });
    });
  } else {
    assert(socket->get_shard_id() == sid);
    assert(!gate);
    socket->shutdown();
  }
}
template void FrameAssemblerV2::shutdown_socket<true>(crimson::common::Gated *);
template void FrameAssemblerV2::shutdown_socket<false>(crimson::common::Gated *);

seastar::future<> FrameAssemblerV2::replace_shutdown_socket(SocketFRef &&new_socket)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  assert(!is_socket_valid());
  auto old_socket = move_socket();
  auto old_socket_shard_id = old_socket->get_shard_id();
  set_socket(std::move(new_socket));
  return seastar::smp::submit_to(
      old_socket_shard_id,
      [old_socket = std::move(old_socket)]() mutable {
    return old_socket->close(
    ).then([sock = std::move(old_socket)] {});
  });
}

seastar::future<> FrameAssemblerV2::close_shutdown_socket()
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  assert(!is_socket_valid());
  return seastar::smp::submit_to(
      socket->get_shard_id(), [this] {
    return socket->close();
  });
}

template <bool may_cross_core>
seastar::future<ceph::bufferptr>
FrameAssemblerV2::read_exactly(std::size_t bytes)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this, bytes] {
      return socket->read_exactly(bytes);
    }).then([this](auto bptr) {
      if (record_io) {
        rxbuf.append(bptr);
      }
      return bptr;
    });
  } else {
    assert(socket->get_shard_id() == sid);
    return socket->read_exactly(bytes);
  }
}
template seastar::future<ceph::bufferptr> FrameAssemblerV2::read_exactly<true>(std::size_t);
template seastar::future<ceph::bufferptr> FrameAssemblerV2::read_exactly<false>(std::size_t);

template <bool may_cross_core>
seastar::future<ceph::bufferlist>
FrameAssemblerV2::read(std::size_t bytes)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this, bytes] {
      return socket->read(bytes);
    }).then([this](auto buf) {
      if (record_io) {
        rxbuf.append(buf);
      }
      return buf;
    });
  } else {
    assert(socket->get_shard_id() == sid);
    return socket->read(bytes);
  }
}
template seastar::future<ceph::bufferlist> FrameAssemblerV2::read<true>(std::size_t);
template seastar::future<ceph::bufferlist> FrameAssemblerV2::read<false>(std::size_t);

template <bool may_cross_core>
seastar::future<>
FrameAssemblerV2::write(ceph::bufferlist buf)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    if (record_io) {
      txbuf.append(buf);
    }
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this, buf = std::move(buf)]() mutable {
      return socket->write(std::move(buf));
    });
  } else {
    assert(socket->get_shard_id() == sid);
    return socket->write(std::move(buf));
  }
}
template seastar::future<> FrameAssemblerV2::write<true>(ceph::bufferlist);
template seastar::future<> FrameAssemblerV2::write<false>(ceph::bufferlist);

template <bool may_cross_core>
seastar::future<>
FrameAssemblerV2::flush()
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this] {
      return socket->flush();
    });
  } else {
    assert(socket->get_shard_id() == sid);
    return socket->flush();
  }
}
template seastar::future<> FrameAssemblerV2::flush<true>();
template seastar::future<> FrameAssemblerV2::flush<false>();

template <bool may_cross_core>
seastar::future<>
FrameAssemblerV2::write_flush(ceph::bufferlist buf)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    if (unlikely(record_io)) {
      txbuf.append(buf);
    }
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this, buf = std::move(buf)]() mutable {
      return socket->write_flush(std::move(buf));
    });
  } else {
    assert(socket->get_shard_id() == sid);
    return socket->write_flush(std::move(buf));
  }
}
template seastar::future<> FrameAssemblerV2::write_flush<true>(ceph::bufferlist);
template seastar::future<> FrameAssemblerV2::write_flush<false>(ceph::bufferlist);

template <bool may_cross_core>
seastar::future<FrameAssemblerV2::read_main_t>
FrameAssemblerV2::read_main_preamble()
{
  assert(seastar::this_shard_id() == sid);
  rx_preamble.clear();
  rx_tag.reset();
  return read_exactly<may_cross_core>(
    rx_frame_asm.get_preamble_onwire_len()
  ).then([this](auto bptr) {
    rx_preamble.append(std::move(bptr));
    Tag tag;
    try {
      tag = rx_frame_asm.disassemble_preamble(rx_preamble);
    } catch (FrameError& e) {
      logger().warn("{} read_main_preamble: {}", conn, e.what());
      throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
    }
    rx_tag = tag;
#ifdef UNIT_TESTS_BUILT
    return intercept_frame(tag, false
    ).then([this, tag] {
      return read_main_t{tag, &rx_frame_asm};
    });
#else
    return read_main_t{tag, &rx_frame_asm};
#endif
  });
}
template seastar::future<FrameAssemblerV2::read_main_t> FrameAssemblerV2::read_main_preamble<true>();
template seastar::future<FrameAssemblerV2::read_main_t> FrameAssemblerV2::read_main_preamble<false>();

template <bool may_cross_core>
seastar::future<FrameAssemblerV2::read_payload_t*>
FrameAssemblerV2::read_frame_payload(bool allow_aborted)
{
  assert(seastar::this_shard_id() == sid);
  rx_segments_data.clear();
  return seastar::do_until(
    [this] {
      return rx_frame_asm.get_num_segments() == rx_segments_data.size();
    },
    [this] {
      // TODO: create aligned and contiguous buffer from socket
      const size_t seg_idx = rx_segments_data.size();
      if (uint16_t alignment = rx_frame_asm.get_segment_align(seg_idx);
          alignment != segment_t::DEFAULT_ALIGNMENT) {
        logger().trace("{} cannot allocate {} aligned buffer at segment desc index {}",
                       conn, alignment, rx_segments_data.size());
      }
      uint32_t onwire_len = rx_frame_asm.get_segment_onwire_len(seg_idx);
      constexpr uint32_t SEASTAR_PAGE_SIZE = 4096;
      constexpr uint32_t SEASTAR_SMALL_POOL_MAX = 16384;
      bool need_aligned_contiguous = false;
      std::optional<write_span_t> osdop_span;
      const size_t min_hdr_len = sizeof(ceph_msg_header2) +
        (is_rev1 ? ceph::msgr::v2::FRAME_CRC_SIZE : 0);
      if (onwire_len >= SEASTAR_SMALL_POOL_MAX + SEASTAR_PAGE_SIZE &&
          rx_tag == Tag::MESSAGE &&
          seg_idx == SegmentIndex::Msg::DATA &&
          !session_stream_handlers.rx &&
          !session_comp_handlers.rx &&
          rx_segments_data.size() > SegmentIndex::Msg::HEADER &&
          rx_segments_data[SegmentIndex::Msg::HEADER].length() >= min_hdr_len) {
        ceph_msg_header2 hdr;
        auto hdr_it = rx_segments_data[SegmentIndex::Msg::HEADER].cbegin();
        hdr_it.copy(sizeof(hdr), reinterpret_cast<char*>(&hdr));
        const uint16_t type = hdr.type;
        if (type == CEPH_MSG_OSD_OP ||
            type == MSG_OSD_REPOP ||
            type == MSG_OSD_EC_WRITE) {
          // Keep large (>= 20 KiB, so the page-aligned bulk prefix exceeds
          // Seastar's 16 KiB small_pool and uses the page allocator) OSD write
          // DATA segments contiguous and page-aligned so SeaStore
          // ObjectDataHandler::do_write() can adopt them zero-copy for
          // O_DIRECT DMA without allocating or copying a second buffer, and so
          // Socket's recvfrom() buffer stays L2/L3-hot.
          need_aligned_contiguous = true;
          if (type == CEPH_MSG_OSD_OP &&
              rx_segments_data.size() > SegmentIndex::Msg::FRONT) {
            osdop_span = find_osdop_large_write_span(
              rx_segments_data[SegmentIndex::Msg::FRONT],
              hdr.version,
              onwire_len,
              SEASTAR_SMALL_POOL_MAX + SEASTAR_PAGE_SIZE,
              SEASTAR_PAGE_SIZE);
          }
        }
      }
      if (need_aligned_contiguous) {
        // Split off any small prefix (e.g. RGW_ATTR_ID_TAG setxattr before a
        // 4 MiB WRITEFULL) and any sub-page tail / small overshoot past a
        // power-of-two boundary (e.g. trailing SETXATTRs or
        // Transaction::data_misaligned_bl). This keeps the bulk write payload
        // page-aligned and contiguous while preventing buddy-allocator
        // rounding and small cached xattrs from pinning multi-MiB buffers.
        uint32_t head_len = 0;
        uint32_t aligned_len = 0;
        if (osdop_span) {
          head_len = osdop_span->head_len;
          aligned_len = osdop_span->bulk_len;
        } else {
          aligned_len = onwire_len & ~(SEASTAR_PAGE_SIZE - 1);
          if (aligned_len > SEASTAR_SMALL_POOL_MAX) {
            const uint32_t pow2 = std::bit_floor(aligned_len);
            if (aligned_len > pow2 && (aligned_len - pow2) <= (pow2 >> 4)) {
              aligned_len = pow2;
            }
          }
        }
        const uint32_t tail_len = onwire_len - head_len - aligned_len;
        if (head_len > 0 || tail_len > 0) {
          auto read_head = head_len == 0
            ? seastar::make_ready_future<bufferlist>()
            : (head_len > SEASTAR_PAGE_SIZE
               ? read<may_cross_core>(head_len)
               : read_exactly<may_cross_core>(head_len).then([](auto bptr) {
                   bufferlist bl;
                   bl.append(std::move(bptr));
                   return bl;
                 }));
          return std::move(read_head).then(
            [this, aligned_len, tail_len](auto head_bl) mutable {
            return read_exactly<may_cross_core>(aligned_len
            ).then([this, head_bl = std::move(head_bl), tail_len](auto bulk_bptr) mutable {
              bufferlist segment = std::move(head_bl);
              segment.append(std::move(bulk_bptr));
              if (tail_len == 0) {
                logger().trace("{} RECV({}) frame segment[{}]",
                               conn, segment.length(), rx_segments_data.size());
                rx_segments_data.emplace_back(std::move(segment));
                return seastar::now();
              }
              if (tail_len > SEASTAR_PAGE_SIZE) {
                return read<may_cross_core>(tail_len
                ).then([this, segment = std::move(segment)](auto tail_bl) mutable {
                  segment.claim_append(tail_bl);
                  logger().trace("{} RECV({}) frame segment[{}]",
                                 conn, segment.length(), rx_segments_data.size());
                  rx_segments_data.emplace_back(std::move(segment));
                });
              }
              return read_exactly<may_cross_core>(tail_len
              ).then([this, segment = std::move(segment)](auto tail_bptr) mutable {
                segment.append(std::move(tail_bptr));
                logger().trace("{} RECV({}) frame segment[{}]",
                               conn, segment.length(), rx_segments_data.size());
                rx_segments_data.emplace_back(std::move(segment));
              });
            });
          });
        }
      }
      if (onwire_len > 4096 && !need_aligned_contiguous) {
        // Use Socket::read() for large non-write segments (e.g. EC sub-read
        // replies) so Seastar's input_stream::read_exactly_part() does not
        // allocate a contiguous buffer and copy every byte off the stream.
        return read<may_cross_core>(onwire_len
        ).then([this](auto segment) {
          logger().trace("{} RECV({}) frame segment[{}]",
                         conn, segment.length(), rx_segments_data.size());
          rx_segments_data.emplace_back(std::move(segment));
        });
      }
      // TODO: create aligned and contiguous buffer from socket
      return read_exactly<may_cross_core>(onwire_len
      ).then([this](auto bptr) {
        logger().trace("{} RECV({}) frame segment[{}]",
                       conn, bptr.length(), rx_segments_data.size());
        bufferlist segment;
        segment.append(std::move(bptr));
        rx_segments_data.emplace_back(std::move(segment));
      });
    }
  ).then([this] {
    rx_tag.reset();
    return read_exactly<may_cross_core>(rx_frame_asm.get_epilogue_onwire_len());
  }).then([this, allow_aborted](auto bptr) -> read_payload_t* {
    logger().trace("{} RECV({}) frame epilogue", conn, bptr.length());
    bool ok = false;
    try {
      bufferlist rx_epilogue;
      rx_epilogue.append(std::move(bptr));
      ok = rx_frame_asm.disassemble_segments(rx_preamble, rx_segments_data.data(), rx_epilogue);
    } catch (FrameError& e) {
      logger().error("read_frame_payload: {} {}", conn, e.what());
      throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
    } catch (ceph::crypto::onwire::MsgAuthError&) {
      logger().error("read_frame_payload: {} bad auth tag", conn);
      throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
    }
    // we do have a mechanism that allows transmitter to start sending message
    // and abort after putting entire data field on wire. This will be used by
    // the kernel client to avoid unnecessary buffering.
    if (!ok) {
      // The sender aborted the frame late (FRAME_LATE_STATUS_ABORTED).
      // The full frame including the epilogue has already been read off
      // the wire (the sender zero-pads the remainder), so the stream is
      // positioned at the next frame and the aborted frame can simply be
      // dropped -- see ProtocolV2::_handle_read_frame_epilogue_main() for
      // the classic messenger equivalent.
      if (allow_aborted) {
        logger().debug("{} read_frame_payload: late frame abort from the"
                       " sender, dropping the frame", conn);
        return nullptr;
      }
      logger().warn("{} read_frame_payload: unexpected late frame abort",
                    conn);
      throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
    }
    return &rx_segments_data;
  });
}
template seastar::future<FrameAssemblerV2::read_payload_t*> FrameAssemblerV2::read_frame_payload<true>(bool);
template seastar::future<FrameAssemblerV2::read_payload_t*> FrameAssemblerV2::read_frame_payload<false>(bool);

void FrameAssemblerV2::log_main_preamble(const ceph::bufferlist &bl)
{
  const auto main_preamble =
    reinterpret_cast<const preamble_block_t*>(bl.front().c_str());
  logger().trace("{} SEND({}) frame: tag={}, num_segments={}, crc={}",
                 conn, bl.length(), (int)main_preamble->tag,
                 (int)main_preamble->num_segments, (uint32_t)main_preamble->crc);
}

FrameAssemblerV2Ref FrameAssemblerV2::create(SocketConnection &conn)
{
  return std::make_unique<FrameAssemblerV2>(conn);
}

void FrameAssemblerV2::clear()
{
  record_io = false;
  rxbuf.clear();
  txbuf.clear();
  rx_preamble.clear();
  rx_tag.reset();
  rx_segments_data.clear();
}

} // namespace crimson::net
