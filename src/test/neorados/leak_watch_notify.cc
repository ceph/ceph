// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Contributors to the Ceph Project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <iostream>
#include <optional>
#include <string_view>

#include <boost/asio.hpp>
#include <boost/system/error_code.hpp>

#include "include/neorados/RADOS.hpp"

#include "common_tests.h"

namespace asio = boost::asio;

using boost::system::error_code;

// Intentionally get a watch and don't unwatch it to make sure we call
// `linger_cancel` and don't leak.

// The watched object must exist: otherwise the watch fails (ENOENT), and
// there is no linger operation left to clean up.

static bool failed(std::string_view what, error_code ec)
{
  if (ec) {
    std::cerr << what << " failed: " << ec.message() << std::endl;
  }
  return !!ec;
}

int main()
{
  asio::io_context c;
  std::string_view oid = "obj";
  int ret = 1; // cleared only once the watch is established

  std::optional<neorados::RADOS> rados;
  neorados::IOContext pool;
  auto b = create_test_builder();
  b.build(c, [&](error_code ec, neorados::RADOS r_) {
    if (failed("build", ec)) {
      return;
    }
    rados = std::move(r_);
    create_pool(*rados, get_temp_pool_name(),
                [&](error_code ec, int64_t poolid) {
      if (failed("create_pool", ec)) {
        return;
      }
      pool.set_pool(poolid);
      create_obj(*rados, oid, pool, [&](error_code ec) {
        if (failed("create_obj", ec)) {
          return;
        }
        rados->watch(oid, pool, [&](error_code ec, std::uint64_t cookie) {
          if (failed("watch", ec)) {
            return;
          }
          std::cout << "Got watch: " << cookie << std::endl;
          ret = 0;
        });
      });
    });
  });
  c.run();
  return ret;
}
