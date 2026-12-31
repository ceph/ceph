# unittest_mds_authcap
add_executable(unittest_mds_authcap
  TestMDSAuthCaps.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_mds_authcap)
target_link_libraries(unittest_mds_authcap mds global ${BLKID_LIBRARIES})

# unittest_mds_sessionfilter
add_executable(unittest_mds_sessionfilter
  TestSessionFilter.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_mds_sessionfilter)
target_link_libraries(unittest_mds_sessionfilter mds osdc ceph-common global ${BLKID_LIBRARIES})

# unittest_mds_capability
add_executable(unittest_mds_capability
  TestCapability.cc
  $<TARGET_OBJECTS:unit-main>
  )
add_ceph_unittest(unittest_mds_capability)
target_link_libraries(unittest_mds_capability mds osdc ceph-common global ${BLKID_LIBRARIES})

# unittest_mds_quiesce_db
add_executable(unittest_mds_quiesce_db
  TestQuiesceDb.cc
  ../../../src/mds/QuiesceDbManager.cc
  $<TARGET_OBJECTS:unit-main>
)
add_ceph_unittest(unittest_mds_quiesce_db)
target_link_libraries(unittest_mds_quiesce_db ceph-common global Boost::url)

# unittest_mds_quiesce_agent
add_executable(unittest_mds_quiesce_agent
  TestQuiesceAgent.cc
  ../../../src/mds/QuiesceAgent.cc
  $<TARGET_OBJECTS:unit-main>
)
add_ceph_unittest(unittest_mds_quiesce_agent)
target_link_libraries(unittest_mds_quiesce_agent ceph-common global)

# unittest_mds_fsmap
add_executable(unittest_mds_fsmap
  TestFSMap.cc
  $<TARGET_OBJECTS:unit-main>
)
add_ceph_unittest(unittest_mds_fsmap)
target_link_libraries(unittest_mds_fsmap mds ceph-common global ${BLKID_LIBRARIES})

# unittest_mds_standby_affinity
add_executable(unittest_mds_standby_affinity
  TestStandbyAffinity.cc
  $<TARGET_OBJECTS:unit-main>
)
add_ceph_unittest(unittest_mds_standby_affinity)
target_link_libraries(unittest_mds_standby_affinity mds ceph-common global ${BLKID_LIBRARIES})

# unittest_mds_quiesce_cluster
add_executable(unittest_mds_quiesce_cluster
  TestMDSQuiesceCluster.cc
  $<TARGET_OBJECTS:unit-main>
)
add_ceph_unittest(unittest_mds_quiesce_cluster)
target_link_libraries(unittest_mds_quiesce_cluster mds ceph-common global ${BLKID_LIBRARIES})

# unittest_mds_mdsmap
add_executable(unittest_mds_mdsmap
  TestMDSMap.cc
  $<TARGET_OBJECTS:unit-main>
)
add_ceph_unittest(unittest_mds_mdsmap)
target_link_libraries(unittest_mds_mdsmap mds ceph-common global ${BLKID_LIBRARIES})

# unittest_mds_root_dirfrags
add_executable(unittest_mds_root_dirfrags
  TestMDSRootDirfrags.cc
  $<TARGET_OBJECTS:unit-main>
)
add_ceph_unittest(unittest_mds_root_dirfrags)
target_link_libraries(unittest_mds_root_dirfrags mds ceph-common global ${BLKID_LIBRARIES})

# unittest_mds_drain
add_executable(unittest_mds_drain
  TestMDSDrain.cc
  $<TARGET_OBJECTS:unit-main>
)
add_ceph_unittest(unittest_mds_drain)
target_link_libraries(unittest_mds_drain mds ceph-common global ${BLKID_LIBRARIES})
