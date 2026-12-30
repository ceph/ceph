// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_argparse.h"
#include <atomic>
#include <fmt/os.h>
#include <fmt/std.h>
#include <seastar/core/app-template.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/when_all.hh>
#include <seastar/util/later.hh>

#include "crimson/common/config_proxy.h" // for local_conf()
#include "crimson/common/log.h"
#include "crimson/net/Errors.h"
#include "crimson/net/Fwd.h"
#include "crimson/net/Socket.h"
#include "test/crimson/ctest_utils.h"

using crimson::common::local_conf;

namespace {

using namespace std::chrono_literals;

using seastar::engine;
using seastar::future;
using crimson::net::error;
using crimson::net::listen_ertr;
using crimson::net::ShardedServerSocket;
using crimson::net::Socket;
using crimson::net::SocketRef;
using crimson::net::stop_t;

using SocketFRef = seastar::foreign_ptr<SocketRef>;

seastar::logger &logger() {
  return crimson::get_logger(ceph_subsys_test);
}

entity_addr_t get_server_addr() {
  entity_addr_t saddr;
  saddr.parse("127.0.0.1", nullptr);
  saddr.set_port(9020);
  return saddr;
}

future<SocketRef> socket_connect(const entity_addr_t& saddr) {
  logger().debug("socket_connect() to {} ...", saddr);
  return Socket::connect(saddr).then([](auto socket) {
    logger().debug("socket_connect() connected");
    return socket;
  });
}

future<> test_refused() {
  logger().info("test_refused()...");
  auto saddr = get_server_addr();
  return socket_connect(saddr).discard_result().then([saddr] {
    logger().error("test_refused(): connection to {} is not refused", saddr);
    ceph_abort();
  }).handle_exception_type([](const std::system_error& e) {
    if (e.code() != std::errc::connection_refused) {
      logger().error("test_refused() got unexpeted error {}", e);
      ceph_abort();
    } else {
      logger().info("test_refused() ok\n");
    }
  }).handle_exception([](auto eptr) {
    logger().error("test_refused() got unexpeted exception {}", eptr);
    ceph_abort();
  });
}

future<> test_bind_same(bool is_fixed_cpu) {
  logger().info("test_bind_same()...");
  return ShardedServerSocket::create(is_fixed_cpu
  ).then([is_fixed_cpu](auto pss1) {
    auto saddr = get_server_addr();
    return pss1->listen(saddr).safe_then([saddr, is_fixed_cpu] {
      // try to bind the same address
      return ShardedServerSocket::create(is_fixed_cpu
      ).then([saddr](auto pss2) {
        return pss2->listen(saddr).safe_then([] {
          logger().error("test_bind_same() should raise address_in_use");
          ceph_abort();
        }, listen_ertr::all_same_way(
            [](const std::error_code& e) {
          if (e == std::errc::address_in_use) {
            // successful!
            logger().info("test_bind_same() ok\n");
          } else {
            logger().error("test_bind_same() got unexpected error {}", e);
            ceph_abort();
          }
          // Note: need to return a explicit ready future, or there will be a
          // runtime error: member access within null pointer of type 'struct promise_base'
          return seastar::now();
        })).then([pss2] {
          return pss2->shutdown_destroy();
        });
      });
    }, listen_ertr::assert_all_func(
        [saddr](const std::error_code& e) {
      logger().error("test_bind_same(): there is another instance running at {}",
                     saddr);
    })).then([pss1] {
      return pss1->shutdown_destroy();
    }).handle_exception([](auto eptr) {
      logger().error("test_bind_same() got unexpeted exception {}", eptr);
      ceph_abort();
    });
  });
}

future<> test_accept(bool is_fixed_cpu) {
  logger().info("test_accept()");
  return ShardedServerSocket::create(is_fixed_cpu
  ).then([](auto pss) {
    auto saddr = get_server_addr();
    return pss->listen(saddr
    ).safe_then([pss] {
      return pss->accept([](auto socket, auto paddr) {
        logger().info("test_accept(): accepted at shard {}", seastar::this_shard_id());
        // simple accept
        return seastar::sleep(100ms
        ).then([socket = std::move(socket)]() mutable {
          return socket->close(
          ).finally([cleanup = std::move(socket)] {});
        });
      });
    }, listen_ertr::assert_all_func(
        [saddr](const std::error_code& e) {
      logger().error("test_accept(): there is another instance running at {}",
                     saddr);
    })).then([saddr] {
      return seastar::when_all(
        socket_connect(saddr).then([](auto socket) {
          return socket->close().finally([cleanup = std::move(socket)] {}); }),
        socket_connect(saddr).then([](auto socket) {
          return socket->close().finally([cleanup = std::move(socket)] {}); }),
        socket_connect(saddr).then([](auto socket) {
          return socket->close().finally([cleanup = std::move(socket)] {}); })
      ).discard_result();
    }).then([] {
      // should be enough to be connected locally
      return seastar::sleep(50ms);
    }).then([] {
      logger().info("test_accept() ok\n");
    }).then([pss] {
      return pss->shutdown_destroy();
    }).handle_exception([](auto eptr) {
      logger().error("test_accept() got unexpeted exception {}", eptr);
      ceph_abort();
    });
  });
}

class SocketFactory {
  static constexpr seastar::shard_id CLIENT_CPU = 0u;
  SocketRef client_socket;
  seastar::promise<> server_connected;

  static constexpr seastar::shard_id SERVER_CPU = 1u;
  ShardedServerSocket *pss = nullptr;

  seastar::shard_id server_socket_CPU;
  SocketFRef server_socket;

 public:
  template <typename FuncC, typename FuncS>
  static future<> dispatch_sockets(
      bool is_fixed_cpu,
      FuncC&& cb_client,
      FuncS&& cb_server) {
    ceph_assert_always(seastar::this_shard_id() == CLIENT_CPU);
    auto owner = std::make_unique<SocketFactory>();
    auto psf = owner.get();
    auto saddr = get_server_addr();
    return seastar::smp::submit_to(SERVER_CPU, [psf, saddr, is_fixed_cpu] {
      return ShardedServerSocket::create(is_fixed_cpu
      ).then([psf, saddr](auto pss) {
        psf->pss = pss;
        return pss->listen(saddr
        ).safe_then([] {
        }, listen_ertr::assert_all_func(
	  [saddr](const std::error_code& e) {
          logger().error("dispatch_sockets(): there is another instance running at {}",
                         saddr);
        }));
      });
    }).then([psf, saddr] {
      return seastar::when_all_succeed(
        seastar::smp::submit_to(CLIENT_CPU, [psf, saddr] {
          return socket_connect(saddr).then([psf](auto socket) {
            ceph_assert_always(seastar::this_shard_id() == CLIENT_CPU);
            psf->client_socket = std::move(socket);
          });
        }),
        seastar::smp::submit_to(SERVER_CPU, [psf] {
          return psf->pss->accept([psf](auto _socket, auto paddr) {
            logger().info("dispatch_sockets(): accepted at shard {}",
                          seastar::this_shard_id());
            psf->server_socket_CPU = seastar::this_shard_id();
            if (psf->pss->is_fixed_shard_dispatching()) {
              ceph_assert_always(SERVER_CPU == seastar::this_shard_id());
            }
            SocketFRef socket = seastar::make_foreign(std::move(_socket));
            psf->server_socket = std::move(socket);
            return seastar::smp::submit_to(CLIENT_CPU, [psf] {
              psf->server_connected.set_value();
            });
          });
        })
      );
    }).then_unpack([] {
      return seastar::now();
    }).then([psf] {
      return psf->server_connected.get_future();
    }).then([psf] {
      if (psf->pss) {
        return seastar::smp::submit_to(SERVER_CPU, [psf] {
          return psf->pss->shutdown_destroy();
        });
      }
      return seastar::now();
    }).then([psf,
             cb_client = std::move(cb_client),
             cb_server = std::move(cb_server)]() mutable {
      logger().debug("dispatch_sockets(): client/server socket are ready");
      return seastar::when_all_succeed(
        seastar::smp::submit_to(CLIENT_CPU,
            [socket = psf->client_socket.get(), cb_client = std::move(cb_client)] {
          return cb_client(socket).then([socket] {
            logger().debug("closing client socket...");
            return socket->close();
          }).handle_exception([](auto eptr) {
            logger().error("dispatch_sockets():"
                           " cb_client() got unexpeted exception {}", eptr);
            ceph_abort();
          });
        }),
        seastar::smp::submit_to(psf->server_socket_CPU,
            [socket = psf->server_socket.get(), cb_server = std::move(cb_server)] {
          return cb_server(socket).then([socket] {
            logger().debug("closing server socket...");
            return socket->close();
          }).handle_exception([](auto eptr) {
            logger().error("dispatch_sockets():"
                           " cb_server() got unexpeted exception {}", eptr);
            ceph_abort();
          });
        })
      );
    }).then_unpack([] {
      return seastar::now();
    }).finally([cleanup = std::move(owner)] {});
  }
};

class Connection {
  static const uint64_t DATA_TAIL = 5327;
  static const unsigned DATA_SIZE = 4096;
  std::array<uint64_t, DATA_SIZE> data = {0};

  void verify_data_read(const uint64_t read_data[]) {
    ceph_assert(read_data[0] == read_count);
    ceph_assert(data[DATA_SIZE - 1] = DATA_TAIL);
  }

  Socket* socket = nullptr;
  uint64_t write_count = 0;
  uint64_t read_count = 0;

  Connection(Socket* socket) : socket{socket} {
    assert(socket);
    data[DATA_SIZE - 1] = DATA_TAIL;
  }

  future<> dispatch_write(unsigned round = 0, bool force_shut = false) {
    logger().debug("dispatch_write(round={}, force_shut={})...", round, force_shut);
    return seastar::repeat([this, round, force_shut] {
      if (round != 0 && round <= write_count) {
        return seastar::futurize_invoke([this, force_shut] {
          if (force_shut) {
            logger().debug("dispatch_write() done, force shutdown output");
            socket->force_shutdown_out();
          } else {
            logger().debug("dispatch_write() done");
          }
        }).then([] {
          return seastar::make_ready_future<stop_t>(stop_t::yes);
        });
      } else {
        data[0] = write_count;
        bufferlist bl;
        bl.append(buffer::copy(
          reinterpret_cast<const char*>(&data), sizeof(data)));
        return socket->write(bl
        ).then([this] {
          return socket->flush();
        }).then([this] {
          write_count += 1;
          return seastar::make_ready_future<stop_t>(stop_t::no);
        });
      }
    });
  }

  future<> dispatch_write_unbounded() {
    return dispatch_write(
    ).then([] {
      ceph_abort();
    }).handle_exception_type([this](const std::system_error& e) {
      if (e.code() != std::errc::broken_pipe &&
          e.code() != std::errc::connection_reset) {
        logger().error("dispatch_write_unbounded(): "
                       "unexpected error {}", e);
        throw;
      }
      // successful
      logger().debug("dispatch_write_unbounded(): "
                     "expected error {}", e);
      shutdown();
    });
  }

  future<> dispatch_read(unsigned round = 0, bool force_shut = false) {
    logger().debug("dispatch_read(round={}, force_shut={})...", round, force_shut);
    return seastar::repeat([this, round, force_shut] {
      if (round != 0 && round <= read_count) {
        return seastar::futurize_invoke([this, force_shut] {
          if (force_shut) {
            logger().debug("dispatch_read() done, force shutdown input");
            socket->force_shutdown_in();
          } else {
            logger().debug("dispatch_read() done");
          }
        }).then([] {
          return seastar::make_ready_future<stop_t>(stop_t::yes);
        });
      } else {
        return seastar::futurize_invoke([this] {
          // we want to test both Socket::read() and Socket::read_exactly()
          if (read_count % 2) {
            return socket->read(DATA_SIZE * sizeof(uint64_t)
            ).then([this](ceph::bufferlist bl) {
              uint64_t read_data[DATA_SIZE];
              auto p = bl.cbegin();
              ::ceph::decode_raw(read_data, p);
              verify_data_read(read_data);
            });
          } else {
            return socket->read_exactly(DATA_SIZE * sizeof(uint64_t)
            ).then([this](auto bptr) {
              uint64_t read_data[DATA_SIZE];
              std::memcpy(read_data, bptr.c_str(), DATA_SIZE * sizeof(uint64_t));
              verify_data_read(read_data);
            });
          }
        }).then([this] {
          ++read_count;
          return seastar::make_ready_future<stop_t>(stop_t::no);
        });
      }
    });
  }

  future<> dispatch_read_unbounded() {
    return dispatch_read(
    ).then([] {
      ceph_abort();
    }).handle_exception_type([this](const std::system_error& e) {
      if (e.code() != error::read_eof
       && e.code() != std::errc::connection_reset) {
        logger().error("dispatch_read_unbounded(): "
                       "unexpected error {}", e);
        throw;
      }
      // successful
      logger().debug("dispatch_read_unbounded(): "
                     "expected error {}", e);
      shutdown();
    });
  }

  void shutdown() {
    socket->shutdown();
  }

 public:
  static future<> dispatch_rw_bounded(Socket* socket, unsigned round,
                                      bool force_shut = false) {
    logger().debug("dispatch_rw_bounded(round={}, force_shut={})...",
                   round, force_shut);
    return seastar::do_with(Connection{socket},
                            [round, force_shut](auto& conn) {
      ceph_assert(round != 0);
      return seastar::when_all_succeed(
        conn.dispatch_write(round, force_shut),
        conn.dispatch_read(round, force_shut)
      ).then_unpack([] {
        return seastar::now();
      });
    });
  }

  static future<> dispatch_rw_unbounded(Socket* socket, bool preemptive_shut = false) {
    logger().debug("dispatch_rw_unbounded(preemptive_shut={})...", preemptive_shut);
    return seastar::do_with(Connection{socket}, [preemptive_shut](auto& conn) {
      return seastar::when_all_succeed(
        conn.dispatch_write_unbounded(),
        conn.dispatch_read_unbounded(),
        seastar::futurize_invoke([&conn, preemptive_shut] {
          if (preemptive_shut) {
            return seastar::sleep(100ms).then([&conn] {
              logger().debug("dispatch_rw_unbounded() shutdown socket preemptively(100ms)");
              conn.shutdown();
            });
          } else {
            return seastar::now();
          }
        })
      ).then_unpack([] {
        return seastar::now();
      });
    });
  }
};

future<> test_read_write(bool is_fixed_cpu) {
  logger().info("test_read_write()...");
  return SocketFactory::dispatch_sockets(
    is_fixed_cpu,
    [](auto cs) { return Connection::dispatch_rw_bounded(cs, 128); },
    [](auto ss) { return Connection::dispatch_rw_bounded(ss, 128); }
  ).then([] {
    logger().info("test_read_write() ok\n");
  }).handle_exception([](auto eptr) {
    logger().error("test_read_write() got unexpeted exception {}", eptr);
    ceph_abort();
  });
}

future<> test_unexpected_down(bool is_fixed_cpu) {
  logger().info("test_unexpected_down()...");
  return SocketFactory::dispatch_sockets(
    is_fixed_cpu,
    [](auto cs) {
      return Connection::dispatch_rw_bounded(cs, 128, true
        ).handle_exception_type([](const std::system_error& e) {
        logger().error("test_unexpected_down(): client get error {}", e);
        // union of errors from both read and write
        // also see dispatch_write_unbounded() and dispatch_read_unbounded()
        ceph_assert(e.code() == error::read_eof ||
		    e.code() == std::errc::connection_reset ||
                    e.code() == std::errc::broken_pipe);
      });
    },
    [](auto ss) { return Connection::dispatch_rw_unbounded(ss); }
  ).then([] {
    logger().info("test_unexpected_down() ok\n");
  }).handle_exception([](auto eptr) {
    logger().error("test_unexpected_down() got unexpeted exception {}", eptr);
    ceph_abort();
  });
}

future<> test_shutdown_propagated(bool is_fixed_cpu) {
  logger().info("test_shutdown_propagated()...");
  return SocketFactory::dispatch_sockets(
    is_fixed_cpu,
    [](auto cs) {
      logger().debug("test_shutdown_propagated() shutdown client socket");
      cs->shutdown();
      return seastar::now();
    },
    [](auto ss) { return Connection::dispatch_rw_unbounded(ss); }
  ).then([] {
    logger().info("test_shutdown_propagated() ok\n");
  }).handle_exception([](auto eptr) {
    logger().error("test_shutdown_propagated() got unexpeted exception {}", eptr);
    ceph_abort();
  });
}

future<> test_preemptive_down(bool is_fixed_cpu) {
  logger().info("test_preemptive_down()...");
  return SocketFactory::dispatch_sockets(
    is_fixed_cpu,
    [](auto cs) { return Connection::dispatch_rw_unbounded(cs, true); },
    [](auto ss) { return Connection::dispatch_rw_unbounded(ss); }
  ).then([] {
    logger().info("test_preemptive_down() ok\n");
  }).handle_exception([](auto eptr) {
    logger().error("test_preemptive_down() got unexpeted exception {}", eptr);
    ceph_abort();
  });
}

// OSD::start_cluster_lanes binds one dispatch-only socket per reactor at the
// same time. Reactor 0 owns the kernel socket; the connection is delivered
// to the reactor that bound the lane. All four lanes must come up, on
// distinct ports, and each must accept on its own reactor.
std::atomic<uint16_t> lane_ports[16];
thread_local ShardedServerSocket* lane_socket = nullptr;
thread_local bool lane_accepted = false;

future<> test_per_reactor_listen() {
  logger().info("test_per_reactor_listen()...");
  const unsigned nshards = seastar::this_smp_shard_count();
  ceph_assert_always(nshards >= 4 && nshards <= 16);
  return seastar::do_with(0, [nshards](int& round) {
    return seastar::do_until([&round] { return round >= 4; }, [&round, nshards] {
      const uint16_t base = static_cast<uint16_t>(20000 + round * 64);
      ++round;
      return seastar::smp::invoke_on_all([base] {
        lane_socket = nullptr;
        lane_accepted = false;
        return ShardedServerSocket::create(true, true).then([base](auto pss) {
          return seastar::do_with(base, [pss](uint16_t& port) {
            const uint16_t last = port + 63;
            return seastar::repeat_until_value([pss, &port, last] {
              entity_addr_t addr;
              addr.parse("127.0.0.1", nullptr);
              addr.set_port(port);
              return pss->listen(addr).safe_then([&port] {
                return seastar::make_ready_future<std::optional<uint16_t>>(port);
              }, listen_ertr::all_same_way([&port, last](const std::error_code& e)
                                           -> seastar::future<std::optional<uint16_t>> {
                if (e != std::errc::address_in_use || port == last) {
                  logger().error("shard {} bind {} failed: {}",
                                 seastar::this_shard_id(), port, e);
                  ceph_abort();
                }
                ++port;
                return seastar::make_ready_future<std::optional<uint16_t>>(
                  std::nullopt);
              }));
            }).then([pss](uint16_t bound) {
              lane_socket = pss;
              lane_ports[seastar::this_shard_id()].store(
                bound, std::memory_order_release);
              logger().info("test_per_reactor_listen() shard {} listening on {}",
                            seastar::this_shard_id(), bound);
              return pss->accept([](auto socket, auto) {
                lane_accepted = true;
                return socket->close().finally([socket = std::move(socket)] {});
              });
            });
          });
        });
      }).then([nshards] {
        for (unsigned i = 0; i < nshards; ++i) {
          const auto port = lane_ports[i].load(std::memory_order_acquire);
          ceph_assert_always(port != 0);
          for (unsigned j = 0; j < i; ++j) {
            ceph_assert_always(
              port != lane_ports[j].load(std::memory_order_acquire));
          }
        }
        return seastar::smp::invoke_on_all([] {
          entity_addr_t addr;
          addr.parse("127.0.0.1", nullptr);
          addr.set_port(lane_ports[seastar::this_shard_id()].load(
            std::memory_order_acquire));
          return socket_connect(addr).then([](auto socket) {
            return socket->close().finally([socket = std::move(socket)] {});
          }).then([] {
            return seastar::do_with(0, [](int& spins) {
              return seastar::repeat([&spins] {
                if (lane_accepted) {
                  return seastar::make_ready_future<seastar::stop_iteration>(
                    seastar::stop_iteration::yes);
                }
                if (++spins > 1000) {
                  logger().error("shard {} accepted nothing",
                                 seastar::this_shard_id());
                  ceph_abort();
                }
                return seastar::sleep(1ms).then([] {
                  return seastar::stop_iteration::no;
                });
              });
            });
          });
        });
      }).then([] {
        return seastar::smp::invoke_on_all([] {
          auto pss = lane_socket;
          lane_socket = nullptr;
          return pss->shutdown_destroy();
        });
      });
    });
  }).then([] {
    logger().info("test_per_reactor_listen() ok\n");
  }).handle_exception([](auto eptr) {
    logger().error("test_per_reactor_listen() got unexpected exception {}", eptr);
    ceph_abort();
  });
}

future<> test_large_fragmented_rw(bool is_fixed_cpu) {
  logger().info("test_large_fragmented_rw()...");
  // 1. Interleaved read_exactly(small) + read(large > 4096) + read_exactly(small)
  //    plus a >65535-fragment write_flush (exercises O(1) deleter & no uint16_t cap)
  //    and trickled small-chunk coalescing in bufferlist_consumer.
  constexpr size_t SMALL_HDR = 32;
  constexpr size_t LARGE_LEN = 128 * 1024 + 37;
  constexpr size_t SMALL_TRL = 17;
  constexpr size_t TRICKLE_CHUNKS = 64;
  constexpr size_t TRICKLE_SZ = 64; // 4 KiB total in 64B trickled chunks
  constexpr size_t MANY_FRAGS = 70000;
  constexpr size_t FRAG_SZ = 2; // 140,000 bytes across 70,000 bufferptrs

  return SocketFactory::dispatch_sockets(
    is_fixed_cpu,
    [](auto cs) {
      // Client writes:
      // (a) header + large payload + trailer in one write_flush
      ceph::bufferlist frame;
      frame.append(std::string(SMALL_HDR, 'H'));
      std::string large_str(LARGE_LEN, '\0');
      for (size_t i = 0; i < LARGE_LEN; ++i) {
        large_str[i] = static_cast<char>((i * 31 + 7) & 0xff);
      }
      frame.append(large_str);
      frame.append(std::string(SMALL_TRL, 'T'));
      return cs->write_flush(std::move(frame)).then([cs] {
        // (b) 70,000 distinct bufferptr fragments (> uint16_t max 65535)
        ceph::bufferlist many;
        for (size_t i = 0; i < MANY_FRAGS; ++i) {
          char b[FRAG_SZ] = {
            static_cast<char>(i & 0xff),
            static_cast<char>((i >> 8) & 0xff)
          };
          many.push_back(ceph::buffer::copy(b, FRAG_SZ));
        }
        ceph_assert_always(many.get_num_buffers() == MANY_FRAGS);
        return cs->write_flush(std::move(many));
      }).then([cs] {
        // (c) trickled 64B writes, sleeping briefly so batch_flushes dispatches
        // individual small TCP segments to exercise bufferlist_consumer coalescing
        return seastar::do_with(size_t{0}, [cs](size_t& idx) {
          return seastar::do_until(
            [&idx] { return idx == TRICKLE_CHUNKS; },
            [cs, &idx] {
              ceph::bufferlist chunk;
              chunk.append(std::string(TRICKLE_SZ, static_cast<char>('a' + (idx % 26))));
              ++idx;
              return cs->write_flush(std::move(chunk)).then([] {
                return seastar::sleep(100us);
              });
            });
        });
      }).then([cs] {
        // (c2) empty write_flush + boundary sizes around 512B coalescing and 4KiB
        return cs->write_flush(ceph::bufferlist{}).then([cs] {
          ceph::bufferlist b;
          for (size_t sz : {size_t{511}, size_t{512}, size_t{513},
                            size_t{4095}, size_t{4096}, size_t{4097}}) {
            b.append(std::string(sz, static_cast<char>('0' + (sz % 10))));
          }
          return cs->write_flush(std::move(b));
        });
      }).then([cs] {
        // (d) partial payload then clean close (via dispatch_sockets -> cs->close(),
        // which flushes _zc_bufs before SHUT_WR) to test mid-stream EOF in Socket::read()
        ceph::bufferlist partial;
        partial.append(std::string(1000, 'Z'));
        return cs->write_flush(std::move(partial));
      });
    },
    [](auto ss) {
      // Server reads & verifies (a), (b), (c), (c2), (d)
      return ss->read(0).then([ss](ceph::bufferlist empty_bl) {
        ceph_assert_always(empty_bl.length() == 0);
        return ss->read_exactly(0);
      }).then([ss](auto empty_bp) {
        ceph_assert_always(empty_bp.length() == 0);
        return ss->read_exactly(SMALL_HDR);
      }).then([ss](auto hdr) {
        ceph_assert_always(hdr.length() == SMALL_HDR);
        for (size_t i = 0; i < SMALL_HDR; ++i) {
          ceph_assert_always(hdr[i] == 'H');
        }
        return ss->read(LARGE_LEN);
      }).then([ss](ceph::bufferlist large) {
        ceph_assert_always(large.length() == LARGE_LEN);
        std::string got = large.to_str();
        for (size_t i = 0; i < LARGE_LEN; ++i) {
          ceph_assert_always(got[i] == static_cast<char>((i * 31 + 7) & 0xff));
        }
        return ss->read_exactly(SMALL_TRL);
      }).then([ss](auto trl) {
        ceph_assert_always(trl.length() == SMALL_TRL);
        for (size_t i = 0; i < SMALL_TRL; ++i) {
          ceph_assert_always(trl[i] == 'T');
        }
        return ss->read(MANY_FRAGS * FRAG_SZ);
      }).then([ss](ceph::bufferlist many) {
        ceph_assert_always(many.length() == MANY_FRAGS * FRAG_SZ);
        std::string got = many.to_str();
        for (size_t i = 0; i < MANY_FRAGS; ++i) {
          ceph_assert_always(got[i * 2] == static_cast<char>(i & 0xff));
          ceph_assert_always(got[i * 2 + 1] == static_cast<char>((i >> 8) & 0xff));
        }
        return ss->read(TRICKLE_CHUNKS * TRICKLE_SZ);
      }).then([ss](ceph::bufferlist trickled) {
        ceph_assert_always(trickled.length() == TRICKLE_CHUNKS * TRICKLE_SZ);
        // Verify coalescing prevented 256 tiny ptr_nodes
        ceph_assert_always(trickled.get_num_buffers() < TRICKLE_CHUNKS / 2);
        std::string got = trickled.to_str();
        for (size_t i = 0; i < TRICKLE_CHUNKS; ++i) {
          char expected = static_cast<char>('a' + (i % 26));
          for (size_t j = 0; j < TRICKLE_SZ; ++j) {
            ceph_assert_always(got[i * TRICKLE_SZ + j] == expected);
          }
        }
        // Verify boundary sizes (511, 512, 513, 4095, 4096, 4097) via Socket::read()
        static constexpr size_t BOUNDARY_SIZES[] = {511, 512, 513, 4095, 4096, 4097};
        return seastar::do_with(size_t{0}, [ss](size_t& idx) {
          return seastar::do_until(
            [&idx] { return idx == std::size(BOUNDARY_SIZES); },
            [ss, &idx] {
              const size_t sz = BOUNDARY_SIZES[idx++];
              return ss->read(sz).then([sz](ceph::bufferlist bl) {
                ceph_assert_always(bl.length() == sz);
                const char expected = static_cast<char>('0' + (sz % 10));
                std::string s = bl.to_str();
                for (char c : s) {
                  ceph_assert_always(c == expected);
                }
              });
            });
        });
      }).then([ss] {
        // Mid-stream EOF must throw read_eof cleanly
        return ss->read(8192).then([](ceph::bufferlist) {
          ceph_abort_msg("expected read_eof");
        }).handle_exception_type([](const std::system_error& e) {
          ceph_assert_always(e.code() == error::read_eof);
        });
      });
    }
  ).then([] {
    logger().info("test_large_fragmented_rw() ok\n");
  }).handle_exception([](auto eptr) {
    logger().error("test_large_fragmented_rw() got unexpected exception {}", eptr);
    ceph_abort();
  });
}

// Exercises input_stream::read_exactly() direct read_into() paths:
//  - empty-buffer large read_exactly(4 MiB) shortcut
//  - non-empty-buffer leftover (small header followed by large payload + epilogue)
//  - boundary sizes around 4 KiB / 8 KiB / 16 KiB / 128 KiB / 1 MiB
//  - partial mid-stream EOF during large read_exactly()
future<> test_large_read_exactly(bool is_fixed_cpu) {
  logger().info("test_large_read_exactly(fixed_cpu={})...", is_fixed_cpu);
  static constexpr size_t SIZES[] = {
    4096 * 1024, // 4 MiB with empty _buf -> read_exactly shortcut + read_into
    32,          // small header -> populates _buf
    1024 * 1024, // 1 MiB with leftover in _buf -> read_exactly_part + read_into
    16,          // small epilogue
    4096,
    4097,
    8192,
    16384,
    16385,
    131072,
    33,
  };
  static constexpr size_t PARTIAL_EOF_SEND = 65536;
  static constexpr size_t PARTIAL_EOF_EXPECT = 262144;

  return SocketFactory::dispatch_sockets(
    is_fixed_cpu,
    [](auto cs) {
      return seastar::do_with(size_t{0}, [cs](size_t& idx) {
        return seastar::do_until(
          [&idx] { return idx == std::size(SIZES); },
          [cs, &idx] {
            const size_t i = idx++;
            const size_t sz = SIZES[i];
            ceph::bufferptr bp = ceph::buffer::create(sz);
            char* p = bp.c_str();
            for (size_t k = 0; k < sz; ++k) {
              p[k] = static_cast<char>(((k * 17) + (i * 53) + 11) & 0xff);
            }
            ceph::bufferlist bl;
            bl.push_back(std::move(bp));
            return cs->write_flush(std::move(bl));
          });
      }).then([cs] {
        ceph::bufferlist bl;
        bl.append(std::string(PARTIAL_EOF_SEND, 'E'));
        return cs->write_flush(std::move(bl));
      }).then([cs] {
        cs->shutdown();
        return seastar::now();
      });
    },
    [](auto ss) {
      return seastar::do_with(size_t{0}, [ss](size_t& idx) {
        return seastar::do_until(
          [&idx] { return idx == std::size(SIZES); },
          [ss, &idx] {
            const size_t i = idx++;
            const size_t sz = SIZES[i];
            return ss->read_exactly(sz).then([i, sz](ceph::bufferptr bp) {
              ceph_assert_always(bp.length() == sz);
              const char* p = bp.c_str();
              for (size_t k = 0; k < sz; ++k) {
                char expected = static_cast<char>(((k * 17) + (i * 53) + 11) & 0xff);
                ceph_assert_always(p[k] == expected);
              }
            });
          });
      }).then([ss] {
        // Mid-stream EOF during large read_exactly() must throw read_eof cleanly
        return ss->read_exactly(PARTIAL_EOF_EXPECT).then([](ceph::bufferptr) {
          ceph_abort_msg("expected read_eof");
        }).handle_exception_type([](const std::system_error& e) {
          ceph_assert_always(e.code() == error::read_eof);
        }).then([ss] {
          // Subsequent read_exactly() at immediate EOF must also throw read_eof
          return ss->read_exactly(65536).then([](ceph::bufferptr) {
            ceph_abort_msg("expected immediate read_eof");
          }).handle_exception_type([](const std::system_error& e) {
            ceph_assert_always(e.code() == error::read_eof);
          });
        });
      });
    }
  ).then([] {
    logger().info("test_large_read_exactly() ok\n");
  }).handle_exception([](auto eptr) {
    logger().error("test_large_read_exactly() got unexpected exception {}", eptr);
    ceph_abort();
  });
}

future<> do_test_with_type(bool is_fixed_cpu) {
  return test_bind_same(is_fixed_cpu
  ).then([is_fixed_cpu] {
    return test_accept(is_fixed_cpu);
  }).then([is_fixed_cpu] {
    return test_read_write(is_fixed_cpu);
  }).then([is_fixed_cpu] {
    return test_large_fragmented_rw(is_fixed_cpu);
  }).then([is_fixed_cpu] {
    return test_large_read_exactly(is_fixed_cpu);
  }).then([is_fixed_cpu] {
    return test_unexpected_down(is_fixed_cpu);
  }).then([is_fixed_cpu] {
    return test_shutdown_propagated(is_fixed_cpu);
  }).then([is_fixed_cpu] {
    return test_preemptive_down(is_fixed_cpu);
  });
}

}

seastar::future<int> do_test(seastar::app_template& app)
{
  std::vector<const char*> args;
  std::string cluster;
  std::string conf_file_list;
  auto init_params = ceph_argparse_early_args(args,
                                              CEPH_ENTITY_TYPE_CLIENT,
                                              &cluster,
                                              &conf_file_list);
  return crimson::common::sharded_conf().start(
    init_params.name, cluster
  ).then([] {
    return local_conf().start();
  }).then([conf_file_list] {
    return local_conf().parse_config_files(conf_file_list);
  }).then([] {
    return local_conf().set_val("ms_inject_internal_delays", "0");
  }).then([] {
    return test_refused();
  }).then([] {
    return test_per_reactor_listen();
  }).then([] {
    return do_test_with_type(true);
  }).then([] {
    return do_test_with_type(false);
  }).then([] {
    logger().info("All tests succeeded");
    // Seastar has bugs to have events undispatched during shutdown,
    // which will result in memory leak and thus fail LeakSanitizer.
    return seastar::sleep(100ms);
  }).then([] {
    return crimson::common::sharded_conf().stop();
  }).then([] {
    return 0;
  }).handle_exception([](auto eptr) {
    logger().error("Test failed: got exception {}", eptr);
    return 1;
  });
}

int main(int argc, char** argv)
{
  seastar::app_template app{get_smp_opts_from_ctest()};
  return app.run(argc, argv, [&app] {
    return do_test(app);
  });
}
