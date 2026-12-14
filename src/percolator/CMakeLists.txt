set(librados_percolator_srcs
  PercolatorClient.cc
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

