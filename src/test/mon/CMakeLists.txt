# ceph_test_mon_workloadgen
add_executable(ceph_test_mon_workloadgen
  test_mon_workloadgen.cc
  )
target_link_libraries(ceph_test_mon_workloadgen
  os
  osdc
  global
  ${EXTRALIBS}
  ${CMAKE_DL_LIBS}
  )
install(TARGETS ceph_test_mon_workloadgen
  DESTINATION ${CMAKE_INSTALL_BINDIR})

# ceph_test_mon_msg
add_executable(ceph_test_mon_msg 
  test-mon-msg.cc
  )
target_link_libraries(ceph_test_mon_msg os osdc global ${UNITTEST_LIBS})
install(TARGETS ceph_test_mon_msg DESTINATION ${CMAKE_INSTALL_BINDIR})

# unittest_config_map
add_executable(unittest_config_map
  test_config_map.cc
  )
add_ceph_unittest(unittest_config_map)
target_link_libraries(unittest_config_map mon global)

# unittest_mon_moncap
add_executable(unittest_mon_moncap
  moncap.cc
  )
add_ceph_unittest(unittest_mon_moncap)
target_link_libraries(unittest_mon_moncap mon global)

# unittest_mon_peer_feature_gate
add_executable(unittest_mon_peer_feature_gate
  test_peer_feature_gate.cc
  )
add_ceph_unittest(unittest_mon_peer_feature_gate)
target_link_libraries(unittest_mon_peer_feature_gate mon global)

# unittest_mon_map
add_executable(unittest_mon_monmap
  MonMap.cc
  )
add_ceph_unittest(unittest_mon_monmap)
target_link_libraries(unittest_mon_monmap mon global)

# unittest_mon_client_shutdown
add_executable(unittest_mon_client_shutdown
  test_mon_client_shutdown.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_mon_client_shutdown)
target_link_libraries(unittest_mon_client_shutdown global)

# unittest_cephx_pending_key
add_executable(unittest_cephx_pending_key
  test_cephx_pending_key.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_cephx_pending_key)
target_link_libraries(unittest_cephx_pending_key mon global)

# unittest_mon_client
add_executable(unittest_mon_client
  test_mon_client.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_mon_client)
target_link_libraries(unittest_mon_client global)

# unittest_mon_client_authenticate
add_executable(unittest_mon_client_authenticate
  test_mon_client_authenticate.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_mon_client_authenticate)
target_link_libraries(unittest_mon_client_authenticate global)

# unittest_mon_pgmap
add_executable(unittest_mon_pgmap
  PGMap.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_mon_pgmap)
target_link_libraries(unittest_mon_pgmap mon global)

# unittest_mon_montypes
add_executable(unittest_mon_montypes
  test_mon_types.cc
  )
add_ceph_unittest(unittest_mon_montypes)
target_link_libraries(unittest_mon_montypes mon global)

# ceph_test_mon_memory_target
add_executable(ceph_test_mon_memory_target
  test_mon_memory_target.cc)
target_link_libraries(ceph_test_mon_memory_target Boost::boost Threads::Threads)
set_target_properties(ceph_test_mon_memory_target PROPERTIES
  SKIP_RPATH TRUE
  INSTALL_RPATH "")
install(TARGETS ceph_test_mon_memory_target
  DESTINATION ${CMAKE_INSTALL_BINDIR})

# ceph_test_mon_log_rss_usage
add_executable(ceph_test_log_rss_usage
  test_log_rss_usage.cc)
set_target_properties(ceph_test_log_rss_usage PROPERTIES
  SKIP_RPATH TRUE
  INSTALL_RPATH "")
install(TARGETS ceph_test_log_rss_usage
  DESTINATION ${CMAKE_INSTALL_BINDIR})

# ceph_test_mon_rss_usage
add_executable(ceph_test_mon_rss_usage
  test_mon_rss_usage.cc)
set_target_properties(ceph_test_mon_rss_usage PROPERTIES
  SKIP_RPATH TRUE
  INSTALL_RPATH "")
install(TARGETS ceph_test_mon_rss_usage
  DESTINATION ${CMAKE_INSTALL_BINDIR})

#unittest_mon_election
add_executable(unittest_mon_election
  test_election.cc
  )
add_ceph_unittest(unittest_mon_election)
target_link_libraries(unittest_mon_election mon global)

# unittest_monmap_monitor
add_executable(unittest_monmap_monitor
  test_monmap_monitor.cc
  )
add_ceph_unittest(unittest_monmap_monitor)
target_link_libraries(unittest_monmap_monitor mon global)
# unittest_osd_monitor
add_executable(unittest_osd_monitor
  test_osd_monitor.cc
  )
add_ceph_unittest(unittest_osd_monitor)
target_link_libraries(unittest_osd_monitor mon global)

# unittest_mon_health_monitor
add_executable(unittest_mon_health_monitor
  test_health_monitor.cc
  )
add_ceph_unittest(unittest_mon_health_monitor)
target_link_libraries(unittest_mon_health_monitor mon global)

# unittest_pool_defaults
add_executable(unittest_pool_defaults
  test_pool_defaults.cc
  )
add_ceph_unittest(unittest_pool_defaults)
target_link_libraries(unittest_pool_defaults global)

# unittest_pool_create_params
add_executable(unittest_pool_create_params
  test_pool_create_params.cc
  ${CMAKE_SOURCE_DIR}/src/mon/ConfigMap.cc
  ${CMAKE_SOURCE_DIR}/src/mon/PoolCreateParams.cc
  )
add_ceph_unittest(unittest_pool_create_params)
target_link_libraries(unittest_pool_create_params global)
