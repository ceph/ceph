add_executable(ceph_test_objectcacher_stress
  object_cacher_stress.cc
  FakeWriteback.cc
  MemWriteback.cc
  )
target_link_libraries(ceph_test_objectcacher_stress
  osdc
  global
  ${EXTRALIBS}
  ${CMAKE_DL_LIBS}
  )
install(TARGETS ceph_test_objectcacher_stress
  DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(ceph_test_objectcacher_misc
  object_cacher_misc.cc
  MemWriteback.cc
  )
target_link_libraries(ceph_test_objectcacher_misc
  osdc
  global
  ${EXTRALIBS}
  ${CMAKE_DL_LIBS}
  )
install(TARGETS ceph_test_objectcacher_misc
  DESTINATION ${CMAKE_INSTALL_BINDIR})

# unittest_splitop
# SplitOp.cc is compiled into libcommon (see src/CMakeLists.txt), which global
# pulls in, so this needs no further libraries.
add_executable(unittest_splitop
  test_splitop.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_splitop)
target_link_libraries(unittest_splitop global ${BLKID_LIBRARIES})

# unittest_objecter_direct_reads
add_executable(unittest_objecter_direct_reads
  test_objecter_direct_reads.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_objecter_direct_reads)
target_link_libraries(unittest_objecter_direct_reads osdc global ${BLKID_LIBRARIES})

# unittest_objecter_core_routes
add_executable(unittest_objecter_core_routes
  test_objecter_core_routes.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_objecter_core_routes)
target_link_libraries(unittest_objecter_core_routes osdc global ${BLKID_LIBRARIES})

# unittest_crimson_core_route
# SessionRoutes on its own; crimson_core_route/session_routes.cc is
# compiled into libcommon (see src/CMakeLists.txt)
add_executable(unittest_crimson_core_route
  test_crimson_core_route.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_crimson_core_route)
target_link_libraries(unittest_crimson_core_route global ${BLKID_LIBRARIES})

# unittest_sparse_read_reply
# Pure unit tests for CB_ObjectOperation_sparse_read (split vs legacy format,
# flag plumbing).  No cluster or I/O needed.
add_executable(unittest_sparse_read_reply
  test_sparse_read_reply.cc
  )
add_ceph_unittest(unittest_sparse_read_reply)
target_link_libraries(unittest_sparse_read_reply global ${BLKID_LIBRARIES})
