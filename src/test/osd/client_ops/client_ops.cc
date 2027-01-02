// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: sends the requests that RGW, CephFS and RBD
 * send, as they send them, and checks every reply and all that is stored.
 *
 * See doc/dev/osd_internals/ceph_test_rados_client_ops.rst.
 */

#include <algorithm>
#include <iostream>
#include <string_view>

#include <boost/algorithm/string.hpp>
#include <boost/program_options.hpp>

#include "common/ceph_argparse.h"
#include "common/errno.h"
#include "global/global_context.h"
#include "global/global_init.h"

#include "ClsHost.h"
#include "Runner.h"

namespace po = boost::program_options;
using namespace client_ops;

int main(int argc, const char **argv)
{
  Options options;
  std::string pool, meta_pool, actors, require, class_dir;
  int runtime = 60, stuck_limit = 600;
  po::options_description desc("ceph_test_rados_client_ops options");
  desc.add_options()
    ("help,h", "show this")
    ("pool", po::value(&pool), "pool for data objects")
    ("meta-pool", po::value(&meta_pool),
     "pool for objects with omap, when --pool has none (default: --pool)")
    ("runtime", po::value(&runtime), "seconds to run (60)")
    ("max-ops", po::value(&options.max_ops), "stop after this many ops")
    ("seed", po::value(&options.seed), "for the choice of ops (default: the time)")
    ("workers", po::value(&options.workers), "client activities at a time (16)")
    ("clients", po::value(&options.clients), "RADOS clients (4)")
    ("actors", po::value(&actors), "only these kinds of activity, comma separated")
    ("list-actors", "list the kinds of activity, and their weights")
    ("max-burst", po::value(&options.max_burst),
     "check an object after at most about this many ops (64)")
    ("audit-chance", po::value(&options.audit_chance),
     "how often to read back a whole object once it is idle (0.1)")
    ("require-coverage",
     "fail unless each activity that the pools allow was completed, and each shape "
     "that was sent often enough has succeeded")
    ("require-shapes", po::value(&require),
     "fail unless each of these has succeeded, comma separated")
    ("stuck-limit", po::value(&stuck_limit),
     "fail when there is no reply for so many seconds, 0: never (600)")
    ("max-failures", po::value(&options.max_failures), "stop after this many (1)")
    ("no-cleanup", "leave the objects")
    ("class-dir", po::value(&class_dir), "where libcls_*.so are (osd_class_dir)")
    ("verbose", "print every op");

  auto args = argv_to_vec(argc, argv);
  // These need no cluster: do not wait for a monitor
  const bool only_text = std::ranges::any_of(args, [] (std::string_view arg) {
    return arg == "--help" || arg == "-h" || arg == "--list-actors";
  });
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         only_text ? CINIT_FLAG_NO_MON_CONFIG : 0);

  po::variables_map vm;
  try {
    std::vector<std::string> rest(args.begin(), args.end());
    po::store(po::command_line_parser(rest).options(desc).run(), vm);
    po::notify(vm);
  } catch (const po::error& e) {
    std::cerr << e.what() << "\n" << desc << std::endl;
    return 1;
  }
  if (vm.count("help")) {
    std::cout << desc << std::endl;
    return 0;
  }
  if (vm.count("list-actors")) {
    for (auto& t : actor_types()) {
      std::cout << t.name << " " << t.weight << std::endl;
    }
    return 0;
  }
  if (pool.empty()) {
    std::cerr << "--pool is required\n" << desc << std::endl;
    return 1;
  }
  if (!actors.empty()) {
    boost::split(options.only, actors, boost::is_any_of(","));
    for (auto& name : options.only) {
      if (std::none_of(actor_types().begin(), actor_types().end(),
                       [&] (auto& t) { return t.name == name; })) {
        std::cerr << "there is no activity called " << name << std::endl;
        return 1;
      }
    }
  }
  options.runtime = std::chrono::seconds(runtime);
  options.stuck_limit = std::chrono::seconds(stuck_limit);
  options.verbose = vm.count("verbose");
  options.cleanup = !vm.count("no-cleanup");
  if (!vm.count("seed")) {
    options.seed = ceph_clock_now().to_nsec() / 1000 % 1000000000;
  }
  options.prefix = "client_ops." + std::to_string(getpid()) + "." +
    std::to_string(options.seed) + ".";

  int r = init_classes(class_dir);
  if (r < 0) {
    std::cerr << "cannot load the object classes: " << cpp_strerror(r) << std::endl;
    return 1;
  }
  common_init_finish(g_ceph_context);
  Client admin(-1, "admin");
  r = admin.connect({});
  if (r < 0) {
    std::cerr << "cannot connect: " << cpp_strerror(r) << std::endl;
    return 1;
  }
  auto limits = get_osd_limits();
  Pool data, meta;
  r = describe_pool(admin.rados, pool, &data, &limits);
  if (r == 0) {
    r = describe_pool(admin.rados, meta_pool.empty() ? pool : meta_pool, &meta, &limits);
  }
  if (r < 0) {
    return 1;
  }
  ask_osd_limits(admin.rados, &limits);
  set_osd_limits(limits);
  if (auto policy = g_conf().get_val<std::string>("rados_replica_read_policy");
      policy != "default") {
    std::cout << "rados_replica_read_policy = " << policy
              << " is not used: each client says where it reads" << std::endl;
  }
  for (auto p : {&data, &meta}) {
    std::cout << "pool " << p->name << (p->erasure ? ": erasure coded" : ": replicated")
              << (p->ec_optimizations ? ", optimized" : "")
              << (p->overwrites ? "" : ", append only")
              << (p->supports_omap ? ", omap" : ", no omap") << std::endl;
  }
  std::cout << "seed " << options.seed << std::endl;

  Runner runner(options, data, meta);
  if (runner.connect() < 0) {
    return 1;
  }
  int failures = runner.run();
  if (!require.empty()) {
    std::vector<std::string> shapes;
    boost::split(shapes, require, boost::is_any_of(","));
    failures += runner.missing_shapes(shapes);
  }
  if (vm.count("require-coverage")) {
    failures += runner.missing_coverage();
  }
  std::cout << (failures ? "FAILED" : "OK") << std::endl;
  return failures ? 1 : 0;
}
