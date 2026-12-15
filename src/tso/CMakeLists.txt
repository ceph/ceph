set(librados_tso_srcs
  TsoServer.cc
  TsoClient.cc
  librados_tso_c.cc)

add_library(rados-tso ${CEPH_SHARED}
  ${librados_tso_srcs})
target_include_directories(rados-tso
  PUBLIC
    ${CMAKE_SOURCE_DIR}/src/include)
target_link_libraries(rados-tso
  PUBLIC
    librados
    Threads::Threads
  PRIVATE
    # SHA-256 for the packet tags (tso/auth.h): librados does not export
    # ceph-common's crypto, so the library uses libcrypto directly.
    OpenSSL::Crypto)
set_target_properties(rados-tso PROPERTIES
  OUTPUT_NAME rados-tso
  VERSION 1.0.0
  SOVERSION 1)

install(TARGETS rados-tso DESTINATION ${CMAKE_INSTALL_LIBDIR})

add_executable(ceph-tso
  ceph_tso.cc
  TsoDaemonMetrics.cc)
target_link_libraries(ceph-tso
  rados-tso
  librados
  global-static
  ceph-common)

install(TARGETS ceph-tso DESTINATION bin)

if(WITH_TESTS)
  add_executable(ceph_test_radostso
    test_radostso.cc)
  target_link_libraries(ceph_test_radostso
    rados-tso
    librados
    OpenSSL::Crypto
    Threads::Threads)

  # The majority lease as pure logic (tso/lease.h), no cluster needed.
  add_executable(unittest_tso_lease
    test_lease.cc)
  add_ceph_unittest(unittest_tso_lease)
  # UNITTEST_LIBS is set in src/test, which is added after this directory.
  target_link_libraries(unittest_tso_lease
    GMock::Main GMock::GMock GTest::GTest Threads::Threads)
endif()
