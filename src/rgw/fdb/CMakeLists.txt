cmake_minimum_required(VERSION 3.22.1)
project(libfdb VERSION 0.0.0 LANGUAGES CXX)
include(GNUInstallDirs)

option(LIBFDB_BUILD_TESTS "Build the database-independent libfdb tests" OFF)
option(LIBFDB_BUILD_PROPERTY_TESTS "Add RapidCheck properties to the libfdb tests" OFF)
option(LIBFDB_BUILD_EXAMPLES "Build the libfdb transaction example" OFF)
option(LIBFDB_INSTALL "Install libfdb headers and CMake package files" ${PROJECT_IS_TOP_LEVEL})
option(LIBFDB_FETCH_DEPENDENCIES "Fetch missing dependencies with CPM" ON)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
include(cmake/Dependencies.cmake)

if(NOT TARGET FoundationDB::FoundationDB)
 find_package(FoundationDB REQUIRED)
endif()
if(NOT TARGET Threads::Threads)
 find_package(Threads REQUIRED)
endif()
if(NOT TARGET Boost::headers)
 find_package(Boost REQUIRED CONFIG)
endif()
if(NOT TARGET fmt::fmt)
 find_package(fmt 8.1.1 REQUIRED CONFIG)
endif()
find_package(zpp_bits QUIET)
if(NOT zpp_bits_FOUND AND LIBFDB_FETCH_DEPENDENCIES)
 libfdb_use_cpm()
 CPMAddPackage(NAME zpp_bits GITHUB_REPOSITORY eyalz800/zpp_bits VERSION 4.5.1 DOWNLOAD_ONLY YES)
 find_package(zpp_bits REQUIRED)
endif()
if(NOT zpp_bits_FOUND)
 message(FATAL_ERROR "zpp_bits.h was not found; set zpp_bits_ROOT or enable LIBFDB_FETCH_DEPENDENCIES")
endif()

add_library(libfdb INTERFACE)
add_library(libfdb::libfdb ALIAS libfdb)
target_compile_features(libfdb INTERFACE cxx_std_23)
target_include_directories(libfdb INTERFACE
 "$<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}/include>"
 "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>")
set(libfdb_fmt_target fmt::fmt)
if(DEFINED FMT_LIB AND TARGET "${FMT_LIB}")
 set(libfdb_fmt_target "${FMT_LIB}")
endif()
target_link_libraries(libfdb INTERFACE
 FoundationDB::FoundationDB Threads::Threads Boost::headers ${libfdb_fmt_target} zpp_bits::zpp_bits)

# Preserve the public include layout without exposing the surrounding Ceph source tree:
file(GLOB libfdb_headers CONFIGURE_DEPENDS "*.h" "experimental/*.h")
foreach(header IN LISTS libfdb_headers)
 if(header MATCHES "/(asio_adapter|stdexec_adapter)\\.h$")
  continue()
 endif()
 file(RELATIVE_PATH relative_header "${CMAKE_CURRENT_SOURCE_DIR}" "${header}")
 configure_file("${header}" "include/rgw/fdb/${relative_header}" COPYONLY)
endforeach()

include(cmake/SourcePackage.cmake)
configure_file("${libfdb_container_header}" "include/common/container_concepts.h" COPYONLY)

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/experimental/CMakeLists.txt")
 add_subdirectory(experimental)
endif()

if(LIBFDB_BUILD_EXAMPLES)
 add_executable(libfdb_example "${libfdb_example_source}")
 target_link_libraries(libfdb_example PRIVATE libfdb::libfdb)
endif()

if(LIBFDB_BUILD_TESTS)
 enable_testing()
 add_subdirectory(tests)
endif()

if(LIBFDB_INSTALL)
 include(CMakePackageConfigHelpers)
 install(TARGETS libfdb EXPORT libfdbTargets)
 install(DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/include/" DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}")
 install(FILES "${libfdb_license}" DESTINATION "${CMAKE_INSTALL_DATADIR}/licenses/libfdb"
  RENAME COPYING)
 set(libfdb_package_dir "${CMAKE_INSTALL_LIBDIR}/cmake/libfdb")
 configure_package_config_file(cmake/libfdbConfig.cmake.in libfdbConfig.cmake
  INSTALL_DESTINATION "${libfdb_package_dir}")
 write_basic_package_version_file(libfdbConfigVersion.cmake
  VERSION "${PROJECT_VERSION}" COMPATIBILITY ExactVersion)
 install(EXPORT libfdbTargets NAMESPACE libfdb:: DESTINATION "${libfdb_package_dir}")
 install(FILES "${CMAKE_CURRENT_BINARY_DIR}/libfdbConfig.cmake"
  "${CMAKE_CURRENT_BINARY_DIR}/libfdbConfigVersion.cmake"
  cmake/FindFoundationDB.cmake cmake/Findzpp_bits.cmake
  DESTINATION "${libfdb_package_dir}")
endif()

set(CPACK_PACKAGE_NAME libfdb)
set(CPACK_PACKAGE_VERSION "${PROJECT_VERSION}")
set(CPACK_SOURCE_GENERATOR TGZ)
set(CPACK_SOURCE_PACKAGE_FILE_NAME "libfdb-${PROJECT_VERSION}")
set(CPACK_SOURCE_INSTALLED_DIRECTORIES "${CMAKE_CURRENT_BINARY_DIR}/source-package;/")
set(CPACK_SOURCE_IGNORE_FILES "")
if(PROJECT_IS_TOP_LEVEL)
 include(CPack)
endif()
