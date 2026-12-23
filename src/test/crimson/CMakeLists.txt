set(CMAKE_JOB_POOL_LINK heavy_link_job_pool)

# the crimson's backfill doesn't need nor use seastar
include_directories(${CMAKE_SOURCE_DIR}/src/dmclock/support/src)
add_executable(unittest-crimson-backfill
  test_backfill.cc
  ${PROJECT_SOURCE_DIR}/src/auth/Crypto.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/backfill_state.cc)
add_ceph_unittest(unittest-crimson-backfill
  --memory 256M --smp 1)
target_link_libraries(unittest-crimson-backfill crimson GTest::Main Boost::MPL)

add_executable(unittest-crimson-cyan-object
  test_cyan_object.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/os/cyanstore/cyan_object.cc)
add_ceph_unittest(unittest-crimson-cyan-object)
target_link_libraries(unittest-crimson-cyan-object crimson GTest::Main)

add_executable(unittest-seastar-buffer
  test_buffer.cc)
add_ceph_unittest(unittest-seastar-buffer
  --memory 256M --smp 1)
target_link_libraries(unittest-seastar-buffer crimson)

add_executable(unittest-seastar-denc
  test_denc.cc)
add_ceph_unittest(unittest-seastar-denc --memory 256M --smp 1)
target_link_libraries(unittest-seastar-denc crimson GTest::Main)

add_executable(unittest-seastar-socket test_socket.cc)
add_ceph_unittest(unittest-seastar-socket
  --memory 256M --smp 4)
target_link_libraries(unittest-seastar-socket crimson)

add_executable(unittest-seastar-messenger test_messenger.cc)
add_ceph_unittest(unittest-seastar-messenger
  --memory 256M --smp 4)
target_link_libraries(unittest-seastar-messenger crimson)

add_executable(test-seastar-messenger-peer test_messenger_peer.cc)
target_link_libraries(test-seastar-messenger-peer ceph-common global ${ALLOC_LIBS})

add_executable(test-seastar-echo
  test_alien_echo.cc)
target_link_libraries(test-seastar-echo crimson)

add_executable(test-async-echo
  test_async_echo.cc)
target_link_libraries(test-async-echo ceph-common global)

add_executable(unittest-seastar-alienstore-thread-pool
  test_alienstore_thread_pool.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/lsan_suppressions.cc)
add_ceph_unittest(unittest-seastar-alienstore-thread-pool
  --memory 256M --smp 1)
target_link_libraries(unittest-seastar-alienstore-thread-pool
  crimson-alienstore
  crimson)

add_executable(unittest-seastar-config
  test_config.cc)
add_ceph_unittest(unittest-seastar-config
  --memory 256M --smp 4)
target_link_libraries(unittest-seastar-config crimson)

add_executable(unittest-crimson-monc-config
  test_monc_config.cc)
target_link_libraries(
  unittest-crimson-monc-config
  crimson
  crimson-common
  crimson::gtest)
add_ceph_unittest(unittest-crimson-monc-config
  --memory 256M --smp 1)

add_executable(unittest-seastar-perfcounters
  test_perfcounters.cc)
add_ceph_unittest(unittest-seastar-perfcounters
  --memory 256M --smp 1)
target_link_libraries(unittest-seastar-perfcounters crimson)

add_executable(unittest-seastar-lru
  test_lru.cc)
add_ceph_unittest(unittest-seastar-lru
  --memory 256M --smp 1)
target_link_libraries(unittest-seastar-lru crimson GTest::Main)

add_executable(unittest-seastar-calc-subsets
    ${PROJECT_SOURCE_DIR}/src/crimson/osd/object_metadata_helper.cc
  test_calc_subsets.cc)
add_ceph_unittest(unittest-seastar-calc-subsets
  --memory 256M --smp 1)
target_link_libraries(unittest-seastar-calc-subsets crimson GTest::Main)

add_executable(unittest-crimson-attr-cache-update
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/attr_cache_update.cc
  ${PROJECT_SOURCE_DIR}/src/os/Transaction.cc
  test_attr_cache_update.cc)
add_ceph_unittest(unittest-crimson-attr-cache-update)
target_link_libraries(unittest-crimson-attr-cache-update crimson GTest::Main)

add_executable(unittest-fixed-kv-node-layout
  test_fixed_kv_node_layout.cc)
add_ceph_unittest(unittest-fixed-kv-node-layout)

add_executable(unittest-interruptible-future
  test_interruptible_future.cc
  gtest_seastar.cc)
add_ceph_unittest(unittest-interruptible-future
  --memory 256M --smp 1)
target_link_libraries(
  unittest-interruptible-future
  crimson-common)

add_executable(unittest-seastar-messenger-thrash test_messenger_thrash.cc)
add_ceph_unittest(unittest-seastar-messenger-thrash
  --memory 256M --smp 1)
target_link_libraries(unittest-seastar-messenger-thrash crimson)

add_subdirectory(seastore)

add_library(crimson-gtest STATIC
  gtest_seastar.cc)
target_link_libraries(crimson-gtest crimson-common GTest::GTest)
add_library(crimson::gtest ALIAS crimson-gtest)

add_executable(unittest-seastar-errorator
  test_errorator.cc)
target_link_libraries(
  unittest-seastar-errorator
  crimson::gtest)
add_ceph_unittest(unittest-seastar-errorator
  --memory 256M --smp 1)

add_executable(unittest-seastar-errorator-abort
  test_errorator_abort.cc)
target_link_libraries(
  unittest-seastar-errorator-abort
  crimson::gtest)

add_executable(unittest-crimson-cyan-store
  test_cyan_store.cc)
target_link_libraries(
  unittest-crimson-cyan-store
  crimson-cyanstore
  crimson-os
  crimson-common
  crimson::gtest)
add_ceph_unittest(unittest-crimson-cyan-store
  --memory 256M --smp 1)

add_executable(unittest-crimson-send-in-order
  test_send_in_order.cc)
target_link_libraries(
  unittest-crimson-send-in-order
  crimson::gtest)
add_ceph_unittest(unittest-crimson-send-in-order
  --memory 256M --smp 1)

add_executable(unittest-crimson-pipeline
  test_pipeline.cc)
target_link_libraries(
  unittest-crimson-pipeline
  crimson::gtest)
add_ceph_unittest(unittest-crimson-pipeline
  --memory 256M --smp 1)

add_executable(unittest-seastar-monc
  test_monc.cc)
target_link_libraries(
  unittest-seastar-monc
  crimson
  crimson::gtest)
add_ceph_unittest(unittest-seastar-monc
  --memory 256M --smp 1)

add_executable(unittest-crimson-object-context
  test_object_context.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/object_context.cc)
target_link_libraries(
  unittest-crimson-object-context
  crimson
  crimson-common
  crimson::gtest)
add_ceph_unittest(unittest-crimson-object-context
  --memory 256M --smp 1)

add_executable(unittest-crimson-coroutine
  test_crimson_coroutine.cc)
target_link_libraries(
  unittest-crimson-coroutine
  crimson::gtest)
add_ceph_unittest(unittest-crimson-coroutine
  --memory 256M --smp 1)

add_executable(unittest-crimson-scrub
  test_crimson_scrub.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/scrub/scrub_validator.cc
  # for ECUtil::stripe_info_t
  ${PROJECT_SOURCE_DIR}/src/osd/ECUtil.cc)
target_link_libraries(
  unittest-crimson-scrub
  crimson
  crimson-common
  crimson::gtest)
add_ceph_unittest(unittest-crimson-scrub
  --memory 256M --smp 1)

add_executable(unittest-crimson-store-space
  test_store_space.cc)
target_link_libraries(
  unittest-crimson-store-space
  crimson
  GTest::Main)
add_ceph_unittest(unittest-crimson-store-space)

add_executable(unittest-crimson-writes-in-flight
  test_writes_in_flight.cc)
target_link_libraries(
  unittest-crimson-writes-in-flight
  crimson
  GTest::Main)
add_ceph_unittest(unittest-crimson-writes-in-flight)

add_executable(unittest-crimson-logclient
  test_logclient.cc)
target_link_libraries(
  unittest-crimson-logclient
  crimson
  crimson-common
  crimson::gtest)
add_ceph_unittest(unittest-crimson-logclient
  --memory 256M --smp 1)

add_executable(unittest-crimson-ec-read-reply
  test_ec_read_reply.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ECReadReply.cc
  ${PROJECT_SOURCE_DIR}/src/osd/ECUtil.cc)
target_link_libraries(
  unittest-crimson-ec-read-reply
  crimson
  crimson-common
  crimson::gtest)
add_ceph_unittest(unittest-crimson-ec-read-reply
  --memory 256M --smp 1)

add_executable(unittest-crimson-watch-notify
  test_watch_notify.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/watch.cc)
target_link_libraries(
  unittest-crimson-watch-notify
  crimson
  crimson::gtest
  # watch.h pulls in osd/PeeringState.h (via crimson/osd/pg.h); Boost::MPL sets
  # the enlarged BOOST_MPL_LIMIT_LIST_SIZE it needs.
  Boost::MPL)
# Compile the code-under-test with assertions enabled regardless of the build
# type. The pre-fix cancel_notify() bug is an `assert()` followed by a
# dereference of a not-found iterator; under -DNDEBUG the assert vanishes and the
# regression degrades into undefined behaviour
target_compile_options(unittest-crimson-watch-notify PRIVATE -UNDEBUG)
add_ceph_unittest(unittest-crimson-watch-notify
  --memory 256M --smp 1)

add_executable(unittest-crimson-mclock-scheduler
  test_mclock_scheduler.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/scheduler/mclock_scheduler.cc)
target_link_libraries(unittest-crimson-mclock-scheduler
  crimson::gtest crimson-common Boost::MPL dmclock::dmclock)
add_ceph_unittest(unittest-crimson-mclock-scheduler
  --memory 256M --smp 1)

add_executable(ceph_test_crimson_scrub_scheduling
  test_crimson_scrub_scheduling.cc
)
target_link_libraries(ceph_test_crimson_scrub_scheduling
  librados
)
install(TARGETS ceph_test_crimson_scrub_scheduling DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(ceph_test_crimson_copy_from
  test_copy_from.cc
)
target_link_libraries(ceph_test_crimson_copy_from
  librados
  ceph-common
)
install(TARGETS ceph_test_crimson_copy_from DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(ceph_test_crimson_old_client
  test_old_client.cc
)
target_link_libraries(ceph_test_crimson_old_client
  global
  ceph-common
)
install(TARGETS ceph_test_crimson_old_client DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(unittest-crimson-pg-shard-mapping
  test_pg_shard_mapping.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/pg_map.cc)
target_link_libraries(
  unittest-crimson-pg-shard-mapping
  crimson
  crimson::gtest
  Boost::MPL)
add_ceph_unittest(unittest-crimson-pg-shard-mapping
  --memory 256M --smp 4)

add_subdirectory(cbt)

add_executable(unittest-crimson-operation-throttler
  test_operation_throttler.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/operation_throttler.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/scheduler/scheduler.cc
  ${PROJECT_SOURCE_DIR}/src/crimson/osd/scheduler/mclock_scheduler.cc)
target_link_libraries(unittest-crimson-operation-throttler
  crimson::gtest crimson-common Boost::MPL dmclock::dmclock)
add_ceph_unittest(unittest-crimson-operation-throttler --memory 256M --smp 1)

if(WITH_EC_ISA_PLUGIN)
  add_executable(unittest-crimson-isa-table-cache
    test_isa_table_cache.cc)
  target_link_libraries(unittest-crimson-isa-table-cache
    ec_isa_crimson
    crimson::gtest)
  add_ceph_unittest(unittest-crimson-isa-table-cache
    --memory 256M --smp 4)
endif()
