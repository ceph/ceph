// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

// ceph-percolator-tool: administration of librados-percolator data.
//
//   ceph-percolator-tool gc --pool A [--pool B ...] [--domain D]
//                           [--safe-point TS] [--dry-run] [--keep-empty]
//                           [--format plain|json] [-c CONF] [--id NAME]
//
// `gc` runs Client::gc_run() once over the given pools, which must be EVERY
// pool transactions may span (see librados_percolator.hpp).

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include "rados/librados.hpp"
#include "rados/librados_percolator.hpp"

namespace {

void usage(std::ostream& os) {
  os << "usage: ceph-percolator-tool gc --pool POOL [--pool POOL ...] [options]\n"
        "\n"
        "Garbage-collects MVCC versions and removes emptied objects of\n"
        "librados-percolator transactions. List EVERY pool any transaction may\n"
        "span: a transaction whose locks sit in a pool that is not listed can be\n"
        "left unrecoverable.\n"
        "\n"
        "options:\n"
        "  --pool POOL          pool to collect (repeat for each pool)\n"
        "  --domain D           TSO domain (default: default)\n"
        "  --safe-point TS      collect at TS instead of the newest safe point the\n"
        "                       OSDs accept\n"
        "  --dry-run            report what would be done, change nothing\n"
        "  --keep-empty         do not remove emptied objects\n"
        "  --format plain|json  output format (default: plain)\n"
        "  -c, --conf FILE      ceph.conf to read\n"
        "  -i, --id NAME        client id (default: admin)\n"
        "  -k, --keyring FILE   keyring\n";
}

std::string json_str(const std::string& s) {
  std::ostringstream os;
  os << '"';
  for (char c : s) {
    switch (c) {
      case '"': os << "\\\""; break;
      case '\\': os << "\\\\"; break;
      case '\n': os << "\\n"; break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          char buf[8];
          std::snprintf(buf, sizeof(buf), "\\u%04x", c);
          os << buf;
        } else {
          os << c;
        }
    }
  }
  os << '"';
  return os.str();
}

void print_report(const rados::percolator::GcRunReport& r, int rc, bool json) {
  if (json) {
    std::cout << "{\"result\":" << rc
              << ",\"dry_run\":" << (r.dry_run ? "true" : "false")
              << ",\"requested_safe_point\":" << r.requested_safe_point
              << ",\"effective_safe_point\":" << r.effective_safe_point
              << ",\"pass1_complete\":" << (r.pass1_complete ? "true" : "false")
              << ",\"pass2_ran\":" << (r.pass2_ran ? "true" : "false")
              << ",\"objects_examined\":" << r.objects_examined
              << ",\"locks_found\":" << r.locks_found
              << ",\"locks_resolved\":" << r.locks_resolved
              << ",\"locks_unresolved\":" << r.locks_unresolved
              << ",\"min_unresolved_start_ts\":" << r.min_unresolved_start_ts
              << ",\"objects_collected\":" << r.objects_collected
              << ",\"objects_not_percolator\":" << r.objects_not_percolator
              << ",\"objects_removed\":" << r.objects_removed
              << ",\"objects_kept_foreign\":" << r.objects_kept_foreign
              << ",\"objects_kept_recent\":" << r.objects_kept_recent
              << ",\"keys_examined\":" << r.keys_examined
              << ",\"keys_locked\":" << r.keys_locked
              << ",\"versions_removed\":" << r.versions_removed
              << ",\"data_removed\":" << r.data_removed
              << ",\"objects_failed\":" << r.objects_failed
              << ",\"notes\":[";
    for (size_t i = 0; i < r.notes.size(); ++i) {
      std::cout << (i ? "," : "") << json_str(r.notes[i]);
    }
    std::cout << "]}\n";
    return;
  }
  std::cout << (r.dry_run ? "DRY RUN: nothing was changed\n" : "")
            << "safe point:            " << r.requested_safe_point << " (requested), "
            << r.effective_safe_point << " (effective)\n"
            << "pass 1:                " << (r.pass1_complete ? "complete" : "INCOMPLETE")
            << ", " << r.objects_examined << " objects, " << r.locks_found << " locks ("
            << r.locks_resolved << " resolved, " << r.locks_unresolved << " unresolved)\n"
            << "pass 2:                " << (r.pass2_ran ? "ran" : "did not run") << ", "
            << r.objects_collected << " objects collected, " << r.keys_examined
            << " keys, " << r.keys_locked << " locked keys skipped\n"
            << "versions removed:      " << r.versions_removed << " (+" << r.data_removed
            << " large values)\n"
            << "objects removed:       " << r.objects_removed << " (" << r.objects_kept_recent
            << " more emptied, kept until their last collection is older than the removal horizon)\n"
            << "objects left alone:    " << r.objects_not_percolator
            << " without Percolator state, " << r.objects_kept_foreign
            << " emptied but holding other content\n"
            << "objects failed:        " << r.objects_failed << "\n";
  for (const auto& n : r.notes) {
    std::cout << "  note: " << n << "\n";
  }
  if (rc < 0) {
    std::cout << "result: error " << rc << " (" << std::strerror(-rc) << ")\n";
  }
}

} // anonymous namespace

int main(int argc, char** argv) {
  if (argc < 2 || std::string(argv[1]) == "-h" || std::string(argv[1]) == "--help") {
    usage(argc < 2 ? std::cerr : std::cout);
    return argc < 2 ? 2 : 0;
  }
  const std::string cmd = argv[1];
  if (cmd != "gc") {
    std::cerr << "unknown command '" << cmd << "'\n";
    usage(std::cerr);
    return 2;
  }

  rados::percolator::GcRunOptions opts;
  std::string conf, id = "admin", keyring, domain = "default", format = "plain";
  for (int i = 2; i < argc; ++i) {
    const std::string k = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) {
        std::cerr << "missing value for " << k << "\n";
        std::exit(2);
      }
      return argv[++i];
    };
    if (k == "--pool") {
      opts.pools.push_back(next());
    } else if (k == "--domain") {
      domain = next();
    } else if (k == "--safe-point") {
      const std::string v = next();
      char* end = nullptr;
      errno = 0;
      opts.safe_point = std::strtoull(v.c_str(), &end, 10);
      if (errno != 0 || end == v.c_str() || *end != '\0' || opts.safe_point == 0) {
        std::cerr << "bad --safe-point '" << v << "'\n";
        return 2;
      }
    } else if (k == "--dry-run") {
      opts.dry_run = true;
    } else if (k == "--keep-empty") {
      opts.remove_empty_objects = false;
    } else if (k == "--format") {
      format = next();
      if (format != "plain" && format != "json") {
        std::cerr << "bad --format '" << format << "'\n";
        return 2;
      }
    } else if (k == "-c" || k == "--conf") {
      conf = next();
    } else if (k == "-i" || k == "--id") {
      id = next();
    } else if (k == "-k" || k == "--keyring") {
      keyring = next();
    } else if (k == "-h" || k == "--help") {
      usage(std::cout);
      return 0;
    } else {
      std::cerr << "unknown option '" << k << "'\n";
      usage(std::cerr);
      return 2;
    }
  }
  if (opts.pools.empty()) {
    std::cerr << "at least one --pool is required\n";
    usage(std::cerr);
    return 2;
  }

  librados::Rados rados;
  int r = rados.init(id.c_str());
  if (r == 0) r = rados.conf_read_file(conf.empty() ? nullptr : conf.c_str());
  if (r == 0 && !keyring.empty()) r = rados.conf_set("keyring", keyring.c_str());
  if (r == 0) r = rados.conf_parse_env(nullptr);
  if (r == 0) r = rados.connect();
  if (r < 0) {
    std::cerr << "cannot connect to the cluster: " << std::strerror(-r) << "\n";
    return 1;
  }

  rados::percolator::ClientConfig cfg;
  cfg.tso_domain = domain;
  rados::percolator::Client cli(&rados, cfg);
  rados::percolator::GcRunReport rep;
  r = cli.gc_run(opts, &rep);
  print_report(rep, r, format == "json");
  rados.shutdown();
  return r < 0 ? 1 : 0;
}
