# Helper for test_ceph_version.cmake. Look up one release name.
# Run with: cmake -DCEPH_SOURCE_DIR=<top> -DMAJOR=<n> -DHEADER=<path> -P release_name.cmake
list(APPEND CMAKE_MODULE_PATH "${CEPH_SOURCE_DIR}/cmake/modules")
include(CephVersion)
ceph_release_name(name ${MAJOR} ${HEADER})
message(STATUS "name=${name}")
