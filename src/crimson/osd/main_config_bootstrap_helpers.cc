// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/main_config_bootstrap_helpers.h"

#include <fcntl.h>
#include <fmt/ranges.h>
#include <seastar/core/app-template.hh>
#include <seastar/core/print.hh>
#include <seastar/core/prometheus.hh>
#include <seastar/core/thread.hh>
#include <seastar/http/httpd.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/std-compat.hh>
#include <sys/wait.h>

#include "common/ceph_argparse.h"
#include "common/config_tracker.h"
#include "common/cpu_placement.h"
#include "common/errno.h"
#include "crimson/common/buffer_io.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/fatal_signal.h"
#include "crimson/common/perf_counters_collection.h"
#include "crimson/mon/MonClient.h"
#include "crimson/net/Messenger.h"

using namespace std::literals;
using crimson::common::local_conf;
using crimson::common::sharded_conf;
using crimson::common::sharded_perf_coll;

static seastar::logger& logger()
{
  return crimson::get_logger(ceph_subsys_osd);
}

namespace crimson::osd {

void usage(const char* prog)
{
  std::cout << "crimson osd usage: " << prog << " -i <ID> [flags...]" << std::endl;
  generic_server_usage();
}


seastar::future<> populate_config_from_mon()
{
  logger().info("populating config from monitor");
  // i don't have any client before joining the cluster, so no need to have
  // a proper auth handler
  class DummyAuthHandler : public crimson::common::AuthHandler {
  public:
    void handle_authentication(const EntityName& name,
                               const AuthCapsInfo& caps)
    {}
  };
  return seastar::async([] {
    auto auth_handler = std::make_unique<DummyAuthHandler>();
    auto msgr = crimson::net::Messenger::create(entity_name_t::CLIENT(),
                                                "temp_mon_client",
                                                get_nonce(),
                                                true);
    crimson::mon::Client monc{*msgr, *auth_handler};
    msgr->set_auth_client(&monc);
    msgr->start({&monc}).get();
    auto stop_msgr = seastar::defer([&] {
      msgr->stop();
      msgr->shutdown().get();
    });
    monc.start().handle_exception([] (auto ep) {
      fmt::print(std::cerr, "FATAL: unable to connect to cluster: {}\n", ep);
      return seastar::make_exception_future<>(ep);
    }).get();
    auto stop_monc = seastar::defer([&] {
      monc.stop().get();
    });
    monc.sub_want("config", 0, 0);
    monc.renew_subs().get();
    // wait for monmap and config
    monc.wait_for_config().get();
    auto fsid = monc.get_fsid().to_string();
    local_conf().set_val("fsid", fsid).get();
    logger().debug("{}: got config from monitor, fsid {}", __func__, fsid);
  });
}

struct SeastarOption {
  std::string option_name;
  std::string config_key;
  Option::type_t value_type;
};

const std::vector<SeastarOption> seastar_options = {
  {"--task-quota-ms", "crimson_reactor_task_quota_ms", Option::TYPE_FLOAT},
  {"--io-latency-goal-ms", "crimson_reactor_io_latency_goal_ms", Option::TYPE_FLOAT},
  {"--idle-poll-time-us", "crimson_reactor_idle_poll_time_us", Option::TYPE_UINT},
  {"--poll-mode", "crimson_poll_mode", Option::TYPE_BOOL},
  {"--reactor-backend", "crimson_reactor_backend", Option::TYPE_STR},
  {"--memory", "crimson_memory", Option::TYPE_SIZE}
};

std::optional<std::string> get_option_value(const SeastarOption& option) {
  switch (option.value_type) {
    case Option::TYPE_FLOAT: {
      if (auto value = crimson::common::get_conf<double>(option.config_key)) {
        return std::to_string(value);
      }
      break;
    }
    case Option::TYPE_UINT: {
      if (auto value = crimson::common::get_conf<uint64_t>(option.config_key)) {
        return std::to_string(value);
      }
      break;
    }
    case Option::TYPE_SIZE: {
      if (auto value = crimson::common::get_conf<Option::size_t>(option.config_key)) {
        return std::to_string(value);
      }
      break;
    }
    case Option::TYPE_BOOL: {
     if (crimson::common::get_conf<bool>(option.config_key)) {
        return "true";
      }
      break;
    }
    case Option::TYPE_STR: {
      auto value = crimson::common::get_conf<std::string>(option.config_key);
      if (!value.empty()) {
        return value;
      }
      break;
    }
    default:
      logger().warn("get_option_value: {} has unknown type {}", option.option_name,
                    static_cast<int>(option.value_type));
      return std::nullopt;
  }
  return std::nullopt;
}

static tl::expected<early_config_t, int>
_get_early_config(
  int argc,
  const char *argv[],
  std::vector<const char *> &extra_args)
{
  early_config_t ret;

  // pull off ceph configs the stuff from early_args
  std::vector<const char *> early_args;
  early_args.insert(
    std::end(early_args),
    argv, argv + argc);
  early_args.insert(std::end(early_args), extra_args.begin(), extra_args.end());

  ret.init_params = ceph_argparse_early_args(
    early_args,
    CEPH_ENTITY_TYPE_OSD,
    &ret.cluster_name,
    &ret.conf_file_list);

  seastar::app_template::config app_cfg;
  app_cfg.name = "Crimson-startup";
  app_cfg.auto_handle_sigint_sigterm = false;
  seastar::app_template app(std::move(app_cfg));
  const char *bootstrap_args[] = { argv[0], "--smp", "1" };
  int r = app.run(
    sizeof(bootstrap_args) / sizeof(bootstrap_args[0]),
    const_cast<char**>(bootstrap_args),
    [argc, argv, &ret, &early_args] {
      return seastar::async([argc, argv, &ret, &early_args] {
	seastar::global_logger_registry().set_all_loggers_level(
	  seastar::log_level::debug);
	sharded_conf().start(
	  ret.init_params.name, ret.cluster_name).get();
	local_conf().start().get();
	auto stop_conf = seastar::deferred_stop(sharded_conf());

	sharded_perf_coll().start().get();
	auto stop_perf_coll = seastar::deferred_stop(sharded_perf_coll());

	local_conf().parse_env().get();
	auto remaining_args = local_conf().parse_argv(
	  std::vector<std::string>(early_args.begin(), early_args.end())).get();
	auto next = remaining_args.begin();
	std::erase_if(early_args, [&next, &remaining_args](const char* arg) {
	  if (next != remaining_args.end() && *next == arg) {
	    ++next;
	    return false;
	  }
	  return true;
	});
	local_conf().parse_config_files(ret.conf_file_list).get();

	if (local_conf()->no_mon_config) {
	  logger().info("bypassing the config fetch due to --no-mon-config");
	} else {
	  populate_config_from_mon().get();
	}

	// get ceph configs
	std::set_difference(
	  argv, argv + argc,
	  std::begin(early_args),
	  std::end(early_args),
	  std::back_inserter(ret.ceph_args));

	ret.early_args.insert(
	  std::end(ret.early_args),
	  std::begin(early_args),
	  std::end(early_args));

        for (const auto& option : seastar_options) {
          std::optional<std::string> option_value;
          try {
            option_value = get_option_value(option);
          } catch (const std::exception& e) {
            logger().error("get_option_value failed for {} (config_key={}): {}",
                           option.option_name, option.config_key, e.what());
            throw;
          }
          if (option_value) {
            logger().info("configure {} with value: {}", option.option_name, option_value);
            ret.early_args.emplace_back(option.option_name);
            if (option.value_type != Option::TYPE_BOOL) {
              ret.early_args.emplace_back(*option_value);
            }
          }
        }
	if (auto found = std::find_if(
	      std::begin(early_args),
	      std::end(early_args),
	      [](auto* arg) { return "--cpuset"sv == arg; });
	    found == std::end(early_args)) {
	  auto cpu_cores = crimson::common::get_conf<std::string>("crimson_cpu_set");
	  if (!cpu_cores.empty()) {
	    // Set --cpuset based on crimson_cpu_set config option
	    // --smp default is one per CPU
	    ret.early_args.emplace_back("--cpuset");
	    ret.early_args.emplace_back(cpu_cores);
	    ret.early_args.emplace_back("--thread-affinity");
	    ret.early_args.emplace_back("1");
	    logger().info("get_early_config: set --thread-affinity 1 --cpuset {}",
	                  cpu_cores);
	  } else {
	    auto reactor_num = crimson::common::get_conf<uint64_t>("crimson_cpu_num");
	    if (!reactor_num) {
	      // We would like to avoid seastar using all available cores.
	      logger().error("get_early_config: crimson_cpu_set"
	                     " or crimson_cpu_num must be set");
	      ceph_abort();
	    }
	    ret.early_args.emplace_back("--smp");
	    ret.early_args.emplace_back(fmt::format("{}", reactor_num));
	    ret.early_args.emplace_back("--thread-affinity");
	    ret.early_args.emplace_back("0");
	    if (const auto placement =
		  crimson::common::get_conf<std::string>("crimson_cpu_placement");
		placement != "none") {
	      // placed by the parent, which holds the core locks
	      ret.auto_cpu_num = reactor_num;
	      ret.auto_whole_cores = placement == "auto_whole_cores";
	      ret.run_dir = crimson::common::get_conf<std::string>("run_dir");
	    }
	    logger().info("get_early_config: set --thread-affinity 0 --smp {}",
	                  reactor_num);

	  }
	} else {
	  logger().error("get_early_config: --cpuset can be "
	                 "set only using crimson_cpu_set");
	  ceph_abort();
	}
	logger().info("get_early_config: early_args: {}",
	              fmt::join(ret.early_args, " "));
	return 0;
      });
    });
  if (r != 0) {
    logger().error("get_early_config: bootstrap app.run() returned {}", r);
    return tl::unexpected(r);
  }
  return ret;
}

/* get_early_config handles obtaining config parameters required prior
 * to reactor startup.  Most deployment mechanisms (cephadm for one)
 * rely on pulling configs from the monitor rather than shipping around
 * config files, so this process needs to support pulling config options
 * from the monitors.
 *
 * Of particular interest are config params related to the seastar
 * reactor itself which can't be modified after the reactor has been
 * started -- like the number of cores to use (smp::count).  Contacting
 * the monitors, however, requires a MonClient, which in turn needs a
 * running reactor.
 *
 * Unfortunately, seastar doesn't clean up thread local state
 * associated with seastar::smp task queues etc, so we can't
 * start a reactor, stop it, and restart it in the same thread
 * without an impractical amount of cleanup in seastar.
 *
 * More unfortunately, starting a reactor in a seperate thread
 * and then joining the thread still doesn't avoid all global state,
 * I observed tasks from the previous reactor incarnation nevertheless
 * continuing to run in the new one resulting in a crash as they access
 * freed memory.
 *
 * The approach taken here, therefore, is to actually fork, start a
 * reactor in the child process, encode the resulting early_config_t,
 * and send it back to the parent process.
 */
tl::expected<early_config_t, int>
get_early_config(
  int argc,
  const char *argv[],
  std::vector<const char*> extra_args)
{
  auto args = argv_to_vec(argc, argv);
  if (args.empty()) {
    std::cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage(argv[0]);
    exit(0);
  }
  int pipes[2];
  int r = pipe2(pipes, O_CLOEXEC);
  if (r < 0) {
    std::cerr << "get_early_config: failed to create pipes: "
	      << -errno << std::endl;
    return tl::unexpected(-errno);
  }

  pid_t worker = fork();
  if (worker < 0) {
    close(pipes[0]);
    close(pipes[1]);
    std::cerr << "get_early_config: failed to fork: "
	      << -errno << std::endl;
    return tl::unexpected(-errno);
  } else if (worker == 0) { // child
    close(pipes[0]);
    auto ret = _get_early_config(argc, argv, extra_args);
    if (ret.has_value()) {
      bufferlist bl;
      ::encode(ret.value(), bl);
      r = bl.write_fd(pipes[1]);
      close(pipes[1]);
      if (r < 0) {
	std::cerr << "get_early_config: child failed to write_fd: "
		  << r << std::endl;
	exit(-r);
      } else {
	exit(0);
      }
    } else {
      std::cerr << "get_early_config: child failed: "
		<< -ret.error() << std::endl;
      exit(-ret.error());
    }
    return tl::unexpected(-1);
  } else { // parent
    close(pipes[1]);

    bufferlist bl;
    early_config_t ret;
    bool have_data = false;
    while ((r = bl.read_fd(pipes[0], 1024)) > 0) {
      have_data = true;
    }
    close(pipes[0]);

    int status;
    waitpid(worker, &status, 0);

    // child exited via exit(0) for early-exit paths (e.g. --help, --version)
    if (!have_data && WIFEXITED(status) && WEXITSTATUS(status) == 0) {
      exit(0);
    }
    if (r < 0) {
      std::cerr << "get_early_config: parent failed to read from pipe: "
		<< r << std::endl;
      return tl::unexpected(r);
    }
    try {
      auto bliter = bl.cbegin();
      ::decode(ret, bliter);
      return ret;
    } catch (...) {
      std::cerr << "get_early_config: parent failed to decode" << std::endl;
      return tl::unexpected(-EINVAL);
    }
  }
}


void apply_cpu_placement(early_config_t& config)
{
  namespace cp = ceph::cpu_placement;
  std::set<int> allowed;
  std::vector<cp::Cpu> cpus;
  if (int r = cp::get_allowed_cpus(&allowed); r < 0) {
    logger().warn("cpu placement: cannot read the affinity mask: {}", r);
    return;
  }
  if (int r = cp::load_topology("/sys/devices/system/cpu", allowed, &cpus); r < 0) {
    logger().warn("cpu placement: cannot read the cpu topology: {}", r);
    return;
  }
  std::vector<int> chosen;
  static std::vector<int> held_fds;
  if (int r = cp::claim(cp::group_domains(cpus, -1), config.auto_cpu_num,
                        config.run_dir, &chosen, &held_fds,
                        config.auto_whole_cores ? cp::Fill::whole_cores
                                                : cp::Fill::pack); r < 0) {
    if (r == -ERANGE) {
      logger().warn("cpu placement: the affinity mask has {} cpus, fewer than "
                    "crimson_cpu_num {}", allowed.size(), config.auto_cpu_num);
    } else {
      logger().warn("cpu placement: cannot lock cores in {}: {}; reactors stay "
                    "unpinned", config.run_dir, cpp_strerror(r));
    }
    return;
  }
  auto& args = config.early_args;
  for (auto opt : {"--smp", "--thread-affinity"}) {
    if (auto it = std::find(args.begin(), args.end(), opt);
        it != args.end() && std::next(it) != args.end()) {
      args.erase(it, std::next(it, 2));
    }
  }
  const auto cpuset = fmt::format("{}", fmt::join(chosen, ","));
  args.insert(args.end(), {"--cpuset", cpuset, "--thread-affinity", "1"});
  logger().info("cpu placement: reactors on cpus {} ({} core lock(s) held)",
                cpuset, held_fds.size());
}

}
