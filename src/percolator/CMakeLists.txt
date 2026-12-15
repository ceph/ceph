set(librados_percolator_srcs
  PercolatorClient.cc
  PercolatorAsync.cc
  librados_percolator_c.cc)

add_library(rados-percolator ${CEPH_SHARED}
  ${librados_percolator_srcs})
target_include_directories(rados-percolator
  PUBLIC
    ${CMAKE_SOURCE_DIR}/src/include
  PRIVATE
    ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(rados-percolator
  PUBLIC
    librados
    rados-tso
    Threads::Threads)
set_target_properties(rados-percolator PROPERTIES
  OUTPUT_NAME rados-percolator
  VERSION 1.0.0
  SOVERSION 1
  CXX_VISIBILITY_PRESET hidden
  C_VISIBILITY_PRESET hidden
  VISIBILITY_INLINES_HIDDEN ON)

install(TARGETS rados-percolator DESTINATION ${CMAKE_INSTALL_LIBDIR})

add_executable(ceph-percolator-tool
  ceph_percolator_tool.cc)
target_link_libraries(ceph-percolator-tool
  rados-percolator
  rados-tso
  librados
  Threads::Threads)
install(TARGETS ceph-percolator-tool DESTINATION ${CMAKE_INSTALL_BINDIR})

if(WITH_TESTS)
  add_executable(ceph_test_rados_percolator
    test_rados_percolator.cc)
  target_include_directories(ceph_test_rados_percolator
    PRIVATE
      ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(ceph_test_rados_percolator
    rados-percolator
    rados-tso
    librados
    Threads::Threads)

  add_executable(ceph_test_rados_percolator_bank
    test_rados_percolator_bank.cc)
  target_link_libraries(ceph_test_rados_percolator_bank
    rados-percolator
    rados-tso
    librados
    Threads::Threads)

  # Non-blocking API and the optional_yield adapter (percolator_async.h).
  add_executable(ceph_test_rados_percolator_async
    test_rados_percolator_async.cc)
  target_include_directories(ceph_test_rados_percolator_async
    PRIVATE
      ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(ceph_test_rados_percolator_async
    rados-percolator
    rados-tso
    librados
    Boost::context
    Threads::Threads)

  install(TARGETS
    ceph_test_rados_percolator
    ceph_test_rados_percolator_bank
    ceph_test_rados_percolator_async
    DESTINATION ${CMAKE_INSTALL_BINDIR})

  if(TARGET tests)
    add_dependencies(tests
      ceph_test_rados_percolator
      ceph_test_rados_percolator_bank
      ceph_test_rados_percolator_async)
  endif()
endif()
