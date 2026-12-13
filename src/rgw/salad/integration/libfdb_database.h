#ifndef CEPH_RGW_SALAD_INTEGRATION_LIBFDB_DATABASE_H
 #define CEPH_RGW_SALAD_INTEGRATION_LIBFDB_DATABASE_H

#include <memory>
#include <string_view>

namespace ceph::libfdb {
class database;
}

namespace rgw::salad::integration {

void initialize_fdb_metadata_runtime(std::string_view cluster_file);
void shutdown_fdb_metadata_runtime();
std::shared_ptr<ceph::libfdb::database> fdb_metadata_database();

} // namespace rgw::salad::integration

#endif // CEPH_RGW_SALAD_INTEGRATION_LIBFDB_DATABASE_H
