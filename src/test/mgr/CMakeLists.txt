# Compile the src/mgr sources that several tests need only once. The tests take
# the objects with $<TARGET_OBJECTS:...>, so the usage requirements of the
# libraries below (glaze, fmt, Python) only apply to the objects themselves.
function(add_mgr_test_objs name)
  list(TRANSFORM ARGN PREPEND ${CMAKE_SOURCE_DIR}/src/mgr/)
  add_library(${name} OBJECT ${ARGN})
  target_link_libraries(${name} ceph-common Python3::Python)
endfunction()

add_mgr_test_objs(unittest_mgr_clusterstate_obj ClusterState.cc)
add_mgr_test_objs(unittest_mgr_daemonkey_obj DaemonKey.cc)
add_mgr_test_objs(unittest_mgr_daemonstate_obj
  DaemonState.cc
  DaemonPerfCounters.cc
  PerfCounterInstance.cc)
add_mgr_test_objs(unittest_mgr_map_cache_obj PyObjectRef.cc MgrMapCache.cc)
add_mgr_test_objs(unittest_mgr_mgroprequest_obj MgrOpRequest.cc)
if(WITH_LTTNG)
  add_dependencies(unittest_mgr_mgroprequest_obj mgr_op_tp)
endif()
add_mgr_test_objs(unittest_mgr_pyformatter_obj PyFormatter.cc)
add_mgr_test_objs(unittest_mgr_pyutil_obj PyUtil.cc)
add_mgr_test_objs(unittest_mgr_metriccollector_obj
  MetricCollector.cc
  OSDPerfMetricCollector.cc
  OSDPerfMetricTypes.cc
  MDSPerfMetricCollector.cc
  MDSPerfMetricTypes.cc)
add_mgr_test_objs(unittest_mgr_daemonhealthmetric_obj
  DaemonHealthMetricCollector.cc)

# the rest of ceph-mgr, for the tests that need (nearly) all of it
add_mgr_test_objs(unittest_mgr_common_obj
  ActivePyModule.cc
  ActivePyModules.cc
  BaseMgrModule.cc
  BaseMgrStandbyModule.cc
  DaemonServer.cc
  Gil.cc
  Mgr.cc
  PyModule.cc
  PyModuleRegistry.cc
  PyModuleRunner.cc
  PyOSDMap.cc
  StandbyPyModules.cc
  ThreadMonitor.cc
  mgr_perf_counters.cc)
# match ceph-mgr: ActivePyModule.cc's "s#" format needs Py_ssize_t lengths
target_compile_definitions(unittest_mgr_common_obj PRIVATE PY_SSIZE_T_CLEAN)
target_include_directories(unittest_mgr_common_obj PRIVATE
  $<TARGET_PROPERTY:RocksDB::RocksDB,INTERFACE_INCLUDE_DIRECTORIES>)
if(WITH_LIBCEPHSQLITE)
  # Mgr.cc includes <sqlite3.h>
  target_link_libraries(unittest_mgr_common_obj SQLite3::SQLite3)
endif()

# ServiceMap.cc comes from ceph-common; MgrCap.cc, mgr_commands.cc and PGMap.cc
# from mon
function(add_mgr_full_unittest name)
  add_executable(${name} ${ARGN}
    $<TARGET_OBJECTS:unittest_mgr_clusterstate_obj>
    $<TARGET_OBJECTS:unittest_mgr_common_obj>
    $<TARGET_OBJECTS:unittest_mgr_daemonhealthmetric_obj>
    $<TARGET_OBJECTS:unittest_mgr_daemonkey_obj>
    $<TARGET_OBJECTS:unittest_mgr_daemonstate_obj>
    $<TARGET_OBJECTS:unittest_mgr_map_cache_obj>
    $<TARGET_OBJECTS:unittest_mgr_metriccollector_obj>
    $<TARGET_OBJECTS:unittest_mgr_mgroprequest_obj>
    $<TARGET_OBJECTS:unittest_mgr_pyformatter_obj>
    $<TARGET_OBJECTS:unittest_mgr_pyutil_obj>)
  add_ceph_unittest(${name})
  target_include_directories(${name} PRIVATE
    $<TARGET_PROPERTY:RocksDB::RocksDB,INTERFACE_INCLUDE_DIRECTORIES>)
  target_link_libraries(${name}
    ceph-common
    osdc
    mon
    global
    Boost::python${MGR_PYTHON_VERSION_MAJOR}${MGR_PYTHON_VERSION_MINOR}
    Python3::Python
    ${CMAKE_DL_LIBS})
  if(WITH_LIBCEPHSQLITE)
    target_link_libraries(${name} cephsqlite SQLite3::SQLite3)
  endif()
endfunction()

# unittest_mgr_clusterstate
add_executable(unittest_mgr_clusterstate
  test_clusterstate.cc
  $<TARGET_OBJECTS:unittest_mgr_clusterstate_obj>
)
add_ceph_unittest(unittest_mgr_clusterstate)
target_link_libraries(unittest_mgr_clusterstate
  ceph-common
  global
  Python3::Python
)

# unittest_mgr_daemonkey
add_executable(unittest_mgr_daemonkey
  test_daemonkey.cc
  $<TARGET_OBJECTS:unittest_mgr_daemonkey_obj>
)
add_ceph_unittest(unittest_mgr_daemonkey)
target_link_libraries(unittest_mgr_daemonkey
  ceph-common
)

# unittest_mgr_daemonstate
add_executable(unittest_mgr_daemonstate
  test_daemonstate.cc
  $<TARGET_OBJECTS:unittest_mgr_daemonstate_obj>
  $<TARGET_OBJECTS:unittest_mgr_daemonkey_obj>
)
add_ceph_unittest(unittest_mgr_daemonstate)
target_link_libraries(unittest_mgr_daemonstate
  ceph-common
  Python3::Python
)

# unittest_mgr_mgrcap
add_executable(unittest_mgr_mgrcap
  test_mgrcap.cc
  $<TARGET_OBJECTS:mgr_cap_obj>)
add_ceph_unittest(unittest_mgr_mgrcap)
target_link_libraries(unittest_mgr_mgrcap global)

# unittest_mgr_pyformatter
add_executable(unittest_mgr_pyformatter
  test_pyformatter.cc
  $<TARGET_OBJECTS:unittest_mgr_pyformatter_obj>
)
add_ceph_unittest(unittest_mgr_pyformatter)
target_link_libraries(unittest_mgr_pyformatter
  ceph-common
  Python3::Python
)

# unittest_mgr_pyutil
add_executable(unittest_mgr_pyutil
  test_pyutil.cc
  $<TARGET_OBJECTS:unittest_mgr_pyutil_obj>
)
add_ceph_unittest(unittest_mgr_pyutil)
target_link_libraries(unittest_mgr_pyutil
  ceph-common
  Python3::Python
)

# unittest_mgr_servicemap
add_executable(unittest_mgr_servicemap
  test_servicemap.cc
  ${CMAKE_SOURCE_DIR}/src/mgr/ServiceMap.cc
)
add_ceph_unittest(unittest_mgr_servicemap)
target_link_libraries(unittest_mgr_servicemap
  ceph-common
)

# unittest_mgr_map_cache
add_executable(unittest_mgr_map_cache
  test_mgrmapcache.cc
  $<TARGET_OBJECTS:unittest_mgr_map_cache_obj>)
add_ceph_unittest(unittest_mgr_map_cache)
target_link_libraries(unittest_mgr_map_cache ceph-common global
  Python3::Python ${CMAKE_DL_LIBS} ${GSSAPI_LIBRARIES})

# unittest_mgr_mgroprequest
add_executable(unittest_mgr_mgroprequest
  test_mgroprequest.cc
  $<TARGET_OBJECTS:unittest_mgr_mgroprequest_obj>
)
add_ceph_unittest(unittest_mgr_mgroprequest)
target_link_libraries(unittest_mgr_mgroprequest
  ceph-common
  global
  Python3::Python
)

# unittest_mgr_perfcounterinstance
add_executable(unittest_mgr_perfcounterinstance
  test_perfcounterinstance.cc
  $<TARGET_OBJECTS:unittest_mgr_daemonstate_obj>
  $<TARGET_OBJECTS:unittest_mgr_daemonkey_obj>
)
add_ceph_unittest(unittest_mgr_perfcounterinstance)
target_link_libraries(unittest_mgr_perfcounterinstance
  ceph-common
)

# unittest_mgr_daemonperfcounters
add_executable(unittest_mgr_daemonperfcounters
  test_daemonperfcounters.cc
  $<TARGET_OBJECTS:unittest_mgr_clusterstate_obj>
  $<TARGET_OBJECTS:unittest_mgr_daemonstate_obj>
  $<TARGET_OBJECTS:unittest_mgr_daemonkey_obj>
)
add_ceph_unittest(unittest_mgr_daemonperfcounters)
target_link_libraries(unittest_mgr_daemonperfcounters
  ceph-common
  global
  Python3::Python
)

# unittest_mgr_metriccollector
add_executable(unittest_mgr_metriccollector
  test_metriccollector.cc
  $<TARGET_OBJECTS:unittest_mgr_metriccollector_obj>
)
add_ceph_unittest(unittest_mgr_metriccollector)
target_link_libraries(unittest_mgr_metriccollector
  ceph-common
  global
  Python3::Python
)

# unittest_mgr_daemonhealthmetriccollector
add_executable(unittest_mgr_daemonhealthmetriccollector
  test_daemonhealthmetriccollector.cc
  $<TARGET_OBJECTS:unittest_mgr_daemonhealthmetric_obj>
  $<TARGET_OBJECTS:unittest_mgr_daemonkey_obj>
)
add_ceph_unittest(unittest_mgr_daemonhealthmetriccollector)
target_link_libraries(unittest_mgr_daemonhealthmetriccollector
  ceph-common
)

# unittest_mgr_mgrclient
add_executable(unittest_mgr_mgrclient
  test_mgrclient.cc
  $<TARGET_OBJECTS:unittest_mgr_clusterstate_obj>
)
add_ceph_unittest(unittest_mgr_mgrclient)
target_link_libraries(unittest_mgr_mgrclient
  ceph-common
  global
  Python3::Python
)

add_mgr_full_unittest(unittest_mgr_mgr test_mgr.cc)
add_mgr_full_unittest(unittest_mgr_daemonserver test_daemonserver.cc)
add_mgr_full_unittest(unittest_mgr_pymoduleregistry test_pymoduleregistry.cc)
add_mgr_full_unittest(unittest_mgr_threadmonitor test_threadmonitor.cc)
add_mgr_full_unittest(unittest_mgr_pymodulerunner test_pymodulerunner.cc)
add_mgr_full_unittest(unittest_mgr_standbypymodules test_standbypymodules.cc)
add_mgr_full_unittest(unittest_mgr_pyosdmap test_pyosdmap.cc)

#scripts
if(WITH_MGR_DASHBOARD_FRONTEND)
  if(NOT CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|AARCH64|arm|ARM")
    add_ceph_test(mgr-dashboard-frontend-unittests ${CMAKE_SOURCE_DIR}/src/pybind/mgr/dashboard/run-frontend-unittests.sh)
  endif(NOT CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|AARCH64|arm|ARM")

  add_ceph_test(mgr-dashboard-smoke.sh ${CMAKE_CURRENT_SOURCE_DIR}/mgr-dashboard-smoke.sh)
endif(WITH_MGR_DASHBOARD_FRONTEND)

# ceph_test_mgr_fake_osd
add_executable(ceph_test_mgr_fake_osd
  test_mgr_fake_osd.cc
  )
target_link_libraries(ceph_test_mgr_fake_osd
  ceph-common
  global
  ${EXTRALIBS}
  ${CMAKE_DL_LIBS}
  )
