set(mgr_module_install_excludes
  PATTERN "CMakeLists.txt" EXCLUDE
  PATTERN ".gitignore" EXCLUDE
  PATTERN "tox.ini" EXCLUDE
  PATTERN "requirements*.txt" EXCLUDE
  PATTERN "constraints*.txt" EXCLUDE
  PATTERN "tests" EXCLUDE
  PATTERN "ci" EXCLUDE)

add_subdirectory(dashboard)

if(WITH_MGR_ROOK_CLIENT)
  add_subdirectory(rook)
endif()
if(WITH_TESTS)
  include(AddCephTest)
  add_tox_test(mgr ${CMAKE_CURRENT_SOURCE_DIR} TOX_ENVS __tox_defaults__)
endif()

# Location needs to match default setting for mgr_module_path, currently:
# OPTION(mgr_module_path, OPT_STR, CEPH_INSTALL_DATADIR "/mgr")
set(mgr_modules
  alerts
  balancer
  cephadm
  ceph_secrets
  cli_api
  crash
  # dashboard (optional)
  devicehealth
  diskprediction_local
  # hello is an example for developers, not for user
  nvmeof
  influx
  insights
  iostat
  k8sevents
  localpool
  mds_autoscaler
  mds_partitioner
  mirroring
  nfs
  orchestrator
  osd_perf_query
  osd_support
  pg_autoscaler
  progress
  prometheus
  rbd_support
  rgw
  # rook (optional)
  selftest
  smb
  snap_schedule
  stats
  status
  telegraf
  telemetry
  # tests (for testing purpose only)
  test_orchestrator
  volumes)

install(DIRECTORY ${mgr_modules}
  DESTINATION ${CEPH_INSTALL_DATADIR}/mgr
  ${mgr_module_install_excludes})
install(FILES mgr_module.py mgr_util.py object_format.py cherrypy_mgr.py ceph_secrets_client.py ceph_secrets_types.py
  DESTINATION ${CEPH_INSTALL_DATADIR}/mgr)
