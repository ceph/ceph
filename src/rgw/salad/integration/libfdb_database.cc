#include "libfdb_database.h"
#include "fdb/interface.h"

#include <filesystem>
#include <iterator>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>

namespace rgw::salad::integration {
namespace {

struct database_owner final
{
  std::mutex mutex;
  ceph::libfdb::database_handle database;
  std::string cluster_file;
  bool stopped = false;
};

database_owner metadata_runtime;

} // anonymous namespace

void initialize_fdb_metadata_runtime(const std::string_view cluster_file)
{
  const std::scoped_lock lock {metadata_runtime.mutex};

  if (metadata_runtime.database) {
    if (cluster_file != metadata_runtime.cluster_file) {
      throw std::invalid_argument {
        "SALad FoundationDB metadata runtime is already initialized "
        "with another cluster file"
      };
    }

    return;
  }

  if (metadata_runtime.stopped) {
    throw std::logic_error {
      "SALad FoundationDB metadata runtime cannot be restarted"
    };
  }

  auto selected_cluster_file = std::string {cluster_file};
  // Sparse RGW reads need fresh versions without waiting for a client batch
  // This changes scheduling only; transaction consistency remains unchanged
  const ceph::libfdb::network_options network_options {
    {FDB_NET_OPTION_KNOB, std::string {"grv_batch_timeout=0"}},
    // RGW does not enable FDB's slow-task sampler; disable the signal masking that
    // its positive default interval otherwise performs in every loop:
    {FDB_NET_OPTION_KNOB, std::string {"run_loop_profiling_interval=0"}}
  };
  auto database = std::empty(cluster_file)
    ? ceph::libfdb::create_database(network_options)
    : ceph::libfdb::create_database(ceph::libfdb::connection_source {
        std::filesystem::path {cluster_file}
      }, {}, network_options);
  metadata_runtime.cluster_file = std::move(selected_cluster_file);
  metadata_runtime.database = std::move(database);
}

void shutdown_fdb_metadata_runtime()
{
  ceph::libfdb::database_handle database;

  {
    const std::scoped_lock lock {metadata_runtime.mutex};

    if (!metadata_runtime.database) {
      return;
    }

    metadata_runtime.stopped = true;
    database = std::exchange(metadata_runtime.database, {});
  }

  // In-flight operations retain their own shared database handle. Only the
  // process owner may stop FoundationDB's process-global network:
  database.reset();
}

std::shared_ptr<ceph::libfdb::database> fdb_metadata_database()
{
  const std::scoped_lock lock {metadata_runtime.mutex};

  return metadata_runtime.database;
}

} // namespace rgw::salad::integration
