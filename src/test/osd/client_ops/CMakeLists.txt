# ceph_test_rados_client_ops: the requests of RGW, CephFS and RBD clients.
#
# The tool has a model of the OSD that runs the real class methods, so it has
# the class API and the handler that loads the classes. Nothing in the tool
# calls most of that API, so a static library would leave it out.
add_library(client_ops_model OBJECT
  Checker.cc
  ClsHost.cc
  Model.cc
  Types.cc
  ${CMAKE_SOURCE_DIR}/src/objclass/class_api.cc
  ${CMAKE_SOURCE_DIR}/src/osd/ClassHandler.cc
  )
# ClsHost.cc has a function with this name, which calls the one of the OSD
set_property(SOURCE ${CMAKE_SOURCE_DIR}/src/objclass/class_api.cc
  APPEND PROPERTY COMPILE_DEFINITIONS
  cls_cxx_subop_version=cls_cxx_subop_version_of_osd)
target_link_libraries(client_ops_model
  librados
  global
  ${CMAKE_DL_LIBS}
  )
# sanitizers and new expressions of coroutine frames: GCC warns without reason
target_compile_options(client_ops_model PUBLIC
  $<$<CXX_COMPILER_ID:GNU>:-Wno-mismatched-new-delete>)

add_executable(ceph_test_rados_client_ops
  Cluster.cc
  Runner.cc
  actors_cephfs.cc
  actors_data.cc
  actors_misc.cc
  actors_omap.cc
  actors_rbd.cc
  actors_rbd_meta.cc
  actors_rgw.cc
  actors_rgw_index.cc
  actors_rgw_queue.cc
  actors_watch.cc
  client_ops.cc
  )
target_include_directories(ceph_test_rados_client_ops PRIVATE
  ${CMAKE_SOURCE_DIR}/src/rgw
  ${CMAKE_SOURCE_DIR}/src/rgw/driver/rados
  )
target_link_libraries(ceph_test_rados_client_ops
  client_ops_model
  json_structures
  cls_2pc_queue_client
  cls_cmpomap_client
  cls_journal_client
  cls_lock_client
  cls_log_client
  cls_otp_client
  cls_queue_client
  cls_rbd_client
  cls_refcount_client
  cls_rgw_client
  cls_rgw_gc_client
  cls_timeindex_client
  cls_user_client
  cls_version_client
  libneorados  # after cls_rbd_client, which needs it
  librados
  global
  ${BLKID_LIBRARIES}
  ${CMAKE_DL_LIBS}
  ${EXTRALIBS}
  )
install(TARGETS ceph_test_rados_client_ops
  DESTINATION ${CMAKE_INSTALL_BINDIR})

# unittest_client_ops_model
add_executable(unittest_client_ops_model
  ../test_client_ops_model.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_client_ops_model)
add_dependencies(unittest_client_ops_model
  cls_2pc_queue
  cls_fifo
  cls_lock
  cls_log
  cls_otp
  cls_rbd
  cls_refcount
  cls_rgw
  cls_rgw_gc
  cls_sem_set
  cls_version
  )
target_include_directories(unittest_client_ops_model PRIVATE
  ${CMAKE_SOURCE_DIR}/src/rgw
  ${CMAKE_SOURCE_DIR}/src/rgw/driver/rados
  )
target_link_libraries(unittest_client_ops_model
  client_ops_model
  cls_refcount_client
  librados
  global
  )
