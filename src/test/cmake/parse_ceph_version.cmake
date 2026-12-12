# Helper for test_ceph_version.cmake. Parse one version string, or the
# version string of one VERSION file.
# Run with: cmake -DCEPH_SOURCE_DIR=<top> -DVERSION=<string> -P parse_ceph_version.cmake
#       or: cmake -DCEPH_SOURCE_DIR=<top> -DVERSION_FILE=<path> -P parse_ceph_version.cmake
list(APPEND CMAKE_MODULE_PATH "${CEPH_SOURCE_DIR}/cmake/modules")
include(CephVersion)
if(DEFINED VERSION_FILE)
  ceph_read_version_file(VERSION "${VERSION_FILE}")
endif()
ceph_parse_version("${VERSION}" core pre)
message(STATUS "core=${core} pre=${pre}")
