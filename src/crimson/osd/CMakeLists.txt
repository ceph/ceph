add_executable(crimson-osd
  attr_cache_update.cc
  backfill_state.cc
  ec_backend.cc
  ec_recovery_backend.cc
  heartbeat.cc
  lsan_suppressions.cc
  main.cc
  main_config_bootstrap_helpers.cc
  pgo_dump.cc
  osd.cc
  osd_meta.cc
  pg.cc
  pg_backend.cc
  pg_meta.cc
  replicated_backend.cc
  shard_services.cc
  pg_shard_manager.cc
  object_context.cc
  object_context_loader.cc
  object_metadata_helper.cc
  ops_executer.cc
  osd_operation.cc
  operation_throttler.cc
  osd_operations/ecrep_request.cc
  osd_operations/client_request.cc
  osd_operations/internal_client_request.cc
  osd_operations/peering_event.cc
  osd_operations/pg_advance_map.cc
  osd_operations/replicated_request.cc
  osd_operations/replicated_request_reply.cc
  osd_operations/logmissing_request.cc
  osd_operations/logmissing_request_reply.cc
  osd_operations/backoff_request.cc
  osd_operations/background_recovery.cc
  osd_operations/recovery_subrequest.cc
  osd_operations/pgpct_request.cc
  osd_operations/snaptrim_event.cc
  osd_operations/scrub_events.cc
  pg_recovery.cc
  recovery_backend.cc
  replicated_recovery_backend.cc
  scheduler/scheduler.cc
  scheduler/mclock_scheduler.cc
  scrub/scrub_machine.cc
  scrub/scrub_metrics.cc
  scrub/scrub_validator.cc
  scrub/pg_scrubber.cc
  ${PROJECT_SOURCE_DIR}/src/osd/scrubber/scrub_job.cc
  scrub/scrub_queue.cc
  scrub/scrub_scheduler.cc
  ${PROJECT_SOURCE_DIR}/src/osd/scrubber/scrub_resources.cc
  scrub/scrub_reservations.cc
  osdmap_gate.cc
  pg_activation_blocker.cc
  pg_map.cc
  pg_interval_interrupt_condition.cc
  objclass.cc
  ${PROJECT_SOURCE_DIR}/src/objclass/class_api.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ClassHandler.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ECCommon.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ECReadReply.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ECExtentCache.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ECUtil.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ECUtilL.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ECTransaction.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ECOmapJournal.cc
  ${PROJECT_SOURCE_DIR}/src/osd/osd_op_util.cc
  ${PROJECT_SOURCE_DIR}/src/osd/OSDCap.cc
  ${PROJECT_SOURCE_DIR}/src/osd/PeeringState.cc
  ${PROJECT_SOURCE_DIR}/src/osd/PGPeeringEvent.cc
  ${PROJECT_SOURCE_DIR}/src/osd/PGStateUtils.cc
  ${PROJECT_SOURCE_DIR}/src/osd/MissingLoc.cc
  ${PROJECT_SOURCE_DIR}/src/osd/PGLog.cc
  ${PROJECT_SOURCE_DIR}/src/osd/SnapMapper.cc
  ${PROJECT_SOURCE_DIR}/src/osd/osd_perf_counters.cc
  ${PROJECT_SOURCE_DIR}/src/mgr/OSDPerfMetricTypes.cc
  watch.cc
  watch_conn.cc
  watch_timeout_request.cc
  )
if(HAS_VTA)
  set_source_files_properties(main.cc
    PROPERTIES COMPILE_FLAGS -fno-var-tracking-assignments)
endif()
string(TOUPPER "${WITH_CRIMSON_PGO}" _crimson_pgo_mode)
if(_crimson_pgo_mode STREQUAL "GENERATE")
  set_property(SOURCE pgo_dump.cc APPEND PROPERTY
    COMPILE_DEFINITIONS "CRIMSON_PGO_GENERATE=1")
  if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    set_property(SOURCE pgo_dump.cc APPEND PROPERTY
      COMPILE_OPTIONS "-fno-profile-generate")
  elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    set_property(SOURCE pgo_dump.cc APPEND PROPERTY
      COMPILE_OPTIONS "-fno-profile-instr-generate")
  endif()
elseif(_crimson_pgo_mode STREQUAL "USE")
  if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    set_property(SOURCE pgo_dump.cc APPEND PROPERTY
      COMPILE_OPTIONS "-fno-profile-use")
  elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    set_property(SOURCE pgo_dump.cc APPEND PROPERTY
      COMPILE_OPTIONS "-fno-profile-instr-use")
  endif()
endif()
unset(_crimson_pgo_mode)
target_link_libraries(crimson-osd
  legacy-option-headers
  crimson-admin
  crimson-common
  crimson-os
  crimson
  erasure_code
  ${FMT_LIB}
  Boost::MPL
  dmclock::dmclock)
set_target_properties(crimson-osd PROPERTIES
  POSITION_INDEPENDENT_CODE ${EXE_LINKER_USE_PIE}
  JOB_POOL_LINK heavy_link_job_pool)
install(TARGETS crimson-osd DESTINATION bin)
if(WITH_TESTS)
  add_dependencies(tests crimson-osd)
endif()
