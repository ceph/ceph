set(CMAKE_JOB_POOL_LINK heavy_link_job_pool)

#
# Helper for adding RGW tests built with Catch2:
# Note: to define a test that does not use Catch2::main(), use:
#   add_catch2_test_rgw(my_test_name NO_CATCH2_MAIN)
# ...your test should be in a file called "test_<my_test_name>.cc (ex. "test_foo.cc")
# and the output will be called "unittest_my_test_name".
#
function(add_catch2_test_rgw test_name)
add_catch2_test(${test_name}
 ${ARGV1}
 EXTRA_LIBS rgw_common ${rgw_libs}
 EXTRA_INCS ${rgw_incs}
 EXTRA_INCS "SYSTEM PRIVATE ${CMAKE_SOURCE_DIR}/src/rgw")
endfunction()

if(WITH_RADOSGW_AMQP_ENDPOINT)
  # amqp mock library
  set(amqp_mock_src
    amqp_mock.cc amqp_url.c)
  add_library(amqp_mock STATIC ${amqp_mock_src})
endif()

if(WITH_RADOSGW_KAFKA_ENDPOINT)
  # kafka stub library — built whenever RGW links against a dynamic
  # system librdkafka (WITH_SYSTEM_RDKAFKA=ON, or the fallback path
  # when the bundled submodule is not checked out).
  if(WITH_SYSTEM_RDKAFKA OR NOT EXISTS "${CMAKE_SOURCE_DIR}/src/librdkafka/CMakeLists.txt")
    set(kafka_stub_src
      kafka_stub.cc)
    add_library(kafka_stub STATIC ${kafka_stub_src})
  endif()
endif()

if(WITH_JAEGER)
  list(APPEND rgw_libs ${jaeger_base})
endif()

if(WITH_RADOSGW_D4N)
add_executable(ceph_test_rgw_d4n_filter
  test_d4n_filter.cc
  )
target_include_directories(ceph_test_rgw_d4n_filter
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/driver/d4n")
target_link_libraries(ceph_test_rgw_d4n_filter PRIVATE
  rgw_common
  librados
  ceph-common
  ${rgw_libs}
  ${UNITTEST_LIBS}
  ${EXTRALIBS}
  )
install(TARGETS ceph_test_rgw_d4n_filter DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(ceph_test_rgw_d4n_directory
  test_d4n_directory.cc
  )
target_include_directories(ceph_test_rgw_d4n_directory
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/driver/d4n")
target_link_libraries(ceph_test_rgw_d4n_directory PRIVATE
  rgw_common
  librados
  ceph-common
  ${rgw_libs}
  ${UNITTEST_LIBS}
  ${EXTRALIBS}
  )
install(TARGETS ceph_test_rgw_d4n_directory DESTINATION ${CMAKE_INSTALL_BINDIR})
  
add_executable(ceph_test_rgw_d4n_policy
  test_d4n_policy.cc
  )
target_include_directories(ceph_test_rgw_d4n_policy
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/")
target_link_libraries(ceph_test_rgw_d4n_policy PRIVATE
  rgw_common
  librados
  ceph-common
  ${rgw_libs}
  ${UNITTEST_LIBS}
  ${EXTRALIBS}
  )
install(TARGETS ceph_test_rgw_d4n_policy DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(ceph_test_rgw_redis_driver
  test_redis_driver.cc
  )
target_include_directories(ceph_test_rgw_redis_driver
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/")
target_link_libraries(ceph_test_rgw_redis_driver PRIVATE
  rgw_common
  librados
  ceph-common
  ${rgw_libs}
  ${UNITTEST_LIBS}
  ${EXTRALIBS}
  )
install(TARGETS ceph_test_rgw_redis_driver DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(ceph_test_rgw_ssd_driver
  test_ssd_driver.cc
  )
target_include_directories(ceph_test_rgw_ssd_driver
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/")
target_link_libraries(ceph_test_rgw_ssd_driver PRIVATE
  rgw_common
  librados
  ceph-common
  ${rgw_libs}
  ${UNITTEST_LIBS}
  ${EXTRALIBS}
  )
install(TARGETS ceph_test_rgw_ssd_driver DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()

#unittest_rgw_bencode
add_executable(unittest_rgw_bencode test_rgw_bencode.cc)
add_ceph_unittest(unittest_rgw_bencode)
target_link_libraries(unittest_rgw_bencode ${rgw_libs})

# unittest_rgw_cors
add_executable(unittest_rgw_cors
  test_rgw_cors.cc
  $<TARGET_OBJECTS:unit-main>)
add_ceph_unittest(unittest_rgw_cors)
target_link_libraries(unittest_rgw_cors ${rgw_libs})


# unittest_rgw_frontend_type
add_executable(unittest_rgw_frontend_type
  test_rgw_frontend_type.cc
  $<TARGET_OBJECTS:unit-main>)
add_ceph_unittest(unittest_rgw_frontend_type)
target_link_libraries(unittest_rgw_frontend_type ${rgw_libs} heap_profiler)


# unittest_rgw_bucket_sync_cache
add_executable(unittest_rgw_bucket_sync_cache test_rgw_bucket_sync_cache.cc)
add_ceph_unittest(unittest_rgw_bucket_sync_cache)
target_link_libraries(unittest_rgw_bucket_sync_cache ${rgw_libs})

#unittest_rgw_period_history
add_executable(unittest_rgw_period_history test_rgw_period_history.cc)
add_ceph_unittest(unittest_rgw_period_history)
target_link_libraries(unittest_rgw_period_history ${rgw_libs})

# unittest_rgw_zone
add_executable(unittest_rgw_zone test_rgw_zone.cc)
add_ceph_unittest(unittest_rgw_zone)
target_link_libraries(unittest_rgw_zone ${rgw_libs})

# unittest_rgw_compression
add_executable(unittest_rgw_compression
  test_rgw_compression.cc
  $<TARGET_OBJECTS:unit-main>)
add_ceph_unittest(unittest_rgw_compression)
target_link_libraries(unittest_rgw_compression ${rgw_libs})

# unittest_rgw_cache
add_executable(unittest_rgw_cache
  test_rgw_cache.cc
  $<TARGET_OBJECTS:unit-main>)
add_ceph_unittest(unittest_rgw_cache)
target_link_libraries(unittest_rgw_cache ${rgw_libs})

# unittest_http_manager
add_executable(unittest_http_manager test_http_manager.cc)
add_ceph_unittest(unittest_http_manager)
target_link_libraries(unittest_http_manager ${rgw_libs})

if(WITH_RADOSGW_RADOS)
# unittest_rgw_bucket_metadata
add_executable(unittest_rgw_bucket_metadata test_rgw_bucket_metadata.cc)
add_ceph_unittest(unittest_rgw_bucket_metadata)
target_link_libraries(unittest_rgw_bucket_metadata unit-main ${rgw_libs})

# unittest_rgw_reshard_wait
add_executable(unittest_rgw_reshard_wait test_rgw_reshard_wait.cc)
add_ceph_unittest(unittest_rgw_reshard_wait)
target_link_libraries(unittest_rgw_reshard_wait ${rgw_libs})
endif()

set(test_rgw_a_src test_rgw_common.cc)
add_library(test_rgw_a STATIC ${test_rgw_a_src})
target_link_libraries(test_rgw_a ${rgw_libs})

add_executable(bench_rgw_ratelimit bench_rgw_ratelimit.cc)
target_link_libraries(bench_rgw_ratelimit ${rgw_libs})

add_executable(bench_rgw_ratelimit_gc bench_rgw_ratelimit_gc.cc )
target_link_libraries(bench_rgw_ratelimit_gc ${rgw_libs})

# Crypto benchmark through the BlockCrypt interface (full RGW encrypt path).
# Uses the plugin system to load the configured accelerator (ISA-L or OpenSSL).
# Run with --accel crypto_isal or --accel crypto_openssl to compare backends.
add_executable(bench_rgw_crypto_accel bench_rgw_crypto_accel.cc)
target_link_libraries(bench_rgw_crypto_accel
  ${rgw_libs}
  global
  ${CURL_LIBRARIES}
  ${EXPAT_LIBRARIES}
  ${CMAKE_DL_LIBS}
  ${CRYPTO_LIBS})
add_dependencies(bench_rgw_crypto_accel crypto_plugins)

add_executable(unittest_rgw_ratelimit test_rgw_ratelimit.cc $<TARGET_OBJECTS:unit-main>)
target_link_libraries(unittest_rgw_ratelimit ${rgw_libs})
add_ceph_unittest(unittest_rgw_ratelimit)

if(WITH_RADOSGW_RADOS)
# ceph_test_rgw_manifest
set(test_rgw_manifest_srcs test_rgw_manifest.cc)
add_executable(ceph_test_rgw_manifest
  ${test_rgw_manifest_srcs}
  )
target_link_libraries(ceph_test_rgw_manifest
  test_rgw_a
  cls_rgw_client
  cls_lock_client
  cls_refcount_client
  cls_log_client
  cls_timeindex_client
  cls_version_client
  cls_user_client
  librados
  global
  ${BLKID_LIBRARIES}
  ${CURL_LIBRARIES}
  ${EXPAT_LIBRARIES}
  ${CMAKE_DL_LIBS}
  ${UNITTEST_LIBS}
  ${CRYPTO_LIBS})
endif()

set(test_rgw_obj_srcs test_rgw_obj.cc)
if(WITH_RADOSGW_RADOS)
add_executable(ceph_test_rgw_obj
  ${test_rgw_obj_srcs}
  )
target_link_libraries(ceph_test_rgw_obj
  test_rgw_a
  cls_rgw_client
  cls_lock_client
  cls_refcount_client
  cls_log_client
  cls_version_client
  cls_user_client
  librados
  global
  ceph-common
  ${CURL_LIBRARIES}
  ${EXPAT_LIBRARIES}
  ${CMAKE_DL_LIBS}
  ${UNITTEST_LIBS}
  ${CRYPTO_LIBS}
  )
install(TARGETS ceph_test_rgw_obj DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()

set(test_rgw_crypto_srcs test_rgw_crypto.cc)
add_executable(unittest_rgw_crypto
  ${test_rgw_crypto_srcs}
  )
add_ceph_unittest(unittest_rgw_crypto)
target_link_libraries(unittest_rgw_crypto
  ${rgw_libs}
  cls_rgw_client
  cls_lock_client
  cls_refcount_client
  cls_log_client
  cls_version_client
  cls_user_client
  librados
  global
  ${CURL_LIBRARIES}
  ${EXPAT_LIBRARIES}
  ${CMAKE_DL_LIBS}
  ${UNITTEST_LIBS}
  ${CRYPTO_LIBS}
  )

add_executable(unittest_rgw_range_projection test_rgw_range_projection.cc)
add_ceph_unittest(unittest_rgw_range_projection)
target_link_libraries(unittest_rgw_range_projection
  ${rgw_libs}
  ${UNITTEST_LIBS}
  )

if(WITH_RADOSGW_RADOS)
set(test_rgw_reshard_srcs test_rgw_reshard.cc)
add_executable(unittest_rgw_reshard
  ${test_rgw_reshard_srcs}
  )
add_ceph_unittest(unittest_rgw_reshard)
target_link_libraries(unittest_rgw_reshard
  ${rgw_libs}
  )
endif()

add_executable(unittest_rgw_putobj test_rgw_putobj.cc)
add_ceph_unittest(unittest_rgw_putobj)
target_link_libraries(unittest_rgw_putobj ${rgw_libs} ${UNITTEST_LIBS})

add_executable(unittest_rgw_throttle test_rgw_throttle.cc)
add_ceph_unittest(unittest_rgw_throttle)
target_link_libraries(unittest_rgw_throttle ${rgw_libs} ${UNITTEST_LIBS})

if(WITH_RADOSGW_RADOS)
add_executable(unittest_rgw_iam_policy test_rgw_iam_policy.cc)
add_ceph_unittest(unittest_rgw_iam_policy)
target_link_libraries(unittest_rgw_iam_policy
  ${rgw_libs}
  cls_rgw_client
  cls_lock_client
  cls_refcount_client
  cls_log_client
  cls_version_client
  cls_user_client
  librados
  global
  ${CURL_LIBRARIES}
  ${EXPAT_LIBRARIES}
  ${CMAKE_DL_LIBS}
  ${UNITTEST_LIBS}
  ${CRYPTO_LIBS}
  )

add_executable(unittest_rgw_keystone test_rgw_keystone.cc)
add_ceph_unittest(unittest_rgw_keystone)
target_link_libraries(unittest_rgw_keystone ${rgw_libs})
endif()

add_executable(unittest_rgw_string test_rgw_string.cc)
add_ceph_unittest(unittest_rgw_string)
target_include_directories(unittest_rgw_string
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")

add_executable(unittest_rgw_http_errors test_rgw_http_errors.cc)
add_ceph_unittest(unittest_rgw_http_errors)
target_include_directories(unittest_rgw_http_errors
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_http_errors rgw_common ${UNITTEST_LIBS})

# unittest_rgw_dmclock_queue
add_executable(unittest_rgw_dmclock_scheduler test_rgw_dmclock_scheduler.cc $<TARGET_OBJECTS:unit-main>)
add_ceph_unittest(unittest_rgw_dmclock_scheduler)
target_include_directories(unittest_rgw_dmclock_scheduler
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")

target_link_libraries(unittest_rgw_dmclock_scheduler rgw_schedulers global ${UNITTEST_LIBS})

if(WITH_RADOSGW_AMQP_ENDPOINT)
  add_executable(unittest_rgw_amqp test_rgw_amqp.cc)
  add_ceph_unittest(unittest_rgw_amqp)
  target_include_directories(unittest_rgw_amqp
    SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(unittest_rgw_amqp ${rgw_libs})
endif()

# unittest_rgw_xml
add_executable(unittest_rgw_xml test_rgw_xml.cc)
add_ceph_unittest(unittest_rgw_xml)
target_include_directories(unittest_rgw_xml
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_xml ${rgw_libs} ${EXPAT_LIBRARIES})

# unittest_rgw_lc
add_executable(unittest_rgw_lc test_rgw_lc.cc)
add_ceph_unittest(unittest_rgw_lc)
target_include_directories(unittest_rgw_lc
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_lc
  rgw_common ${rgw_libs} ${EXPAT_LIBRARIES})

# unittest_rgw_object_lock
add_executable(unittest_rgw_object_lock test_rgw_object_lock.cc)
add_ceph_unittest(unittest_rgw_object_lock)
target_include_directories(unittest_rgw_object_lock
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_object_lock
  rgw_common ${rgw_libs} ${EXPAT_LIBRARIES})

# unittest_rgw_cksum
add_executable(unittest_rgw_cksum test_rgw_cksum.cc)
add_ceph_unittest(unittest_rgw_cksum)
target_include_directories(unittest_rgw_cksum
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_cksum
  rgw_common ${rgw_libs})

# unittest_rgw_arn
add_executable(unittest_rgw_arn test_rgw_arn.cc)
add_ceph_unittest(unittest_rgw_arn)
target_include_directories(unittest_rgw_arn
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_arn ${rgw_libs})

# unittest_rgw_kms
add_executable(unittest_rgw_kms test_rgw_kms.cc)
add_ceph_unittest(unittest_rgw_kms)
target_include_directories(unittest_rgw_kms
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_kms ${rgw_libs})

# unittest_rgw_kms_cache
add_executable(unittest_rgw_kms_cache test_rgw_kms_cache.cc)
add_ceph_unittest(unittest_rgw_kms_cache)
target_include_directories(unittest_rgw_kms_cache
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_kms_cache ${rgw_libs})

# unittest_rgw_url
add_executable(unittest_rgw_url test_rgw_url.cc)
add_ceph_unittest(unittest_rgw_url)
target_include_directories(unittest_rgw_url
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_url ${rgw_libs})

# unittest_rgw_sync_trace
add_executable(unittest_rgw_sync_trace test_rgw_sync_trace.cc)
add_ceph_unittest(unittest_rgw_sync_trace)
target_include_directories(unittest_rgw_sync_trace
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_sync_trace rgw_common ${rgw_libs})

if(WITH_RADOSGW_RADOS)
add_executable(ceph_test_rgw_gc_log test_rgw_gc_log.cc $<TARGET_OBJECTS:unit-main>)
target_include_directories(ceph_test_rgw_gc_log
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(ceph_test_rgw_gc_log ${rgw_libs} rgw radostest-cxx)
install(TARGETS ceph_test_rgw_gc_log DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()

add_executable(unittest_rgw_shard_io test_rgw_shard_io.cc)
add_ceph_unittest(unittest_rgw_shard_io)
target_link_libraries(unittest_rgw_shard_io ${rgw_libs} unit-main ${UNITTEST_LIBS})

# unittest_rgw_object_ctx
add_executable(unittest_rgw_object_ctx test_rgw_object_ctx.cc)
add_ceph_unittest(unittest_rgw_object_ctx)
target_include_directories(unittest_rgw_object_ctx
  SYSTEM PRIVATE
    ${CMAKE_SOURCE_DIR}/src/rgw
    ${CMAKE_SOURCE_DIR}/src/rgw/driver/rados
    ${CMAKE_SOURCE_DIR}/src/s3select/rapidjson/include
)
target_link_libraries(unittest_rgw_object_ctx ${rgw_libs})

add_ceph_test(test-ceph-diff-sorted.sh
  ${CMAKE_CURRENT_SOURCE_DIR}/test-ceph-diff-sorted.sh)

if(WITH_RADOSGW_RADOS)
# unittest_log_backing
add_executable(unittest_log_backing test_log_backing.cc)
target_include_directories(unittest_log_backing
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw"
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/store/rados")
target_link_libraries(unittest_log_backing
  libneorados
  neoradostest-support
  ${UNITTEST_LIBS}
  ${rgw_libs})
endif()

if(WITH_RADOSGW_RADOS)
add_executable(unittest_rgw_lua test_rgw_lua.cc)
add_ceph_unittest(unittest_rgw_lua)
target_include_directories(unittest_rgw_lua
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_lua unit-main ${rgw_libs})
endif()

if(WITH_RADOSGW_RADOS)
add_executable(radosgw-cr-test rgw_cr_test.cc)
target_link_libraries(radosgw-cr-test ${rgw_libs} librados
  cls_rgw_client cls_otp_client cls_lock_client cls_refcount_client
  cls_log_client cls_timeindex_client
  cls_version_client cls_user_client
  global ${LIB_RESOLV}
  OATH::OATH
  ${CURL_LIBRARIES} ${EXPAT_LIBRARIES} ${BLKID_LIBRARIES}
  GTest::GTest)
endif()

if(WITH_RADOSGW_POSIX)
  # unittest_posix_bucket_cache
  add_executable(unittest_posix_bucket_cache
          test_posix_bucket_cache.cc)
  add_ceph_unittest(unittest_posix_bucket_cache)
  target_compile_definitions(unittest_posix_bucket_cache PUBLIC LMDB_SAFE_NO_CPP_UTILITIES)
  target_include_directories(unittest_posix_bucket_cache
    SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw"
    SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/driver/posix")
  target_link_libraries(unittest_posix_bucket_cache  ${UNITTEST_LIBS}
    ${rgw_libs} ${LMDB_LIBRARIES})

# unittest_rgw_posix_driver
add_executable(unittest_rgw_posix_driver
	test_rgw_posix_driver.cc)
add_ceph_unittest(unittest_rgw_posix_driver)
target_compile_definitions(unittest_rgw_posix_driver PUBLIC LMDB_SAFE_NO_CPP_UTILITIES)
target_include_directories(unittest_rgw_posix_driver
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw"
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/driver/posix")
target_link_libraries(unittest_rgw_posix_driver
  ${UNITTEST_LIBS}
  ${rgw_libs}
  ${LMDB_LIBRARIES})
endif(WITH_RADOSGW_POSIX)

if(WITH_RADOSGW_RADOS)
# ceph_test_datalog
add_executable(ceph_test_datalog test_datalog.cc)
target_include_directories(ceph_test_datalog
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw"
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/store/rados")
target_link_libraries(ceph_test_datalog
  libneorados
  neoradostest-support
  ${UNITTEST_LIBS}
  ${rgw_libs})
install(TARGETS ceph_test_datalog DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()

if(WITH_RADOSGW_RADOS)
# ceph_test_bilog
add_executable(ceph_test_bilog test_bilog.cc)
target_include_directories(ceph_test_bilog
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw"
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw/services")
target_link_libraries(ceph_test_bilog
  libneorados
  neoradostest-support
  ${UNITTEST_LIBS}
  ${rgw_libs})
install(TARGETS ceph_test_bilog DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()

add_executable(unittest_rgw_async_utils test_rgw_async_utils.cc)
add_ceph_unittest(unittest_rgw_async_utils)
target_link_libraries(unittest_rgw_async_utils ${rgw_libs} ${UNITTEST_LIBS})

add_executable(unittest_rgw_asio_frontend_connection test_rgw_asio_frontend_connection.cc)
add_ceph_unittest(unittest_rgw_asio_frontend_connection)
target_link_libraries(unittest_rgw_asio_frontend_connection ${rgw_libs} ${UNITTEST_LIBS})

add_executable(unittest_rgw_tag test_rgw_tag.cc)
add_ceph_unittest(unittest_rgw_tag)
target_link_libraries(unittest_rgw_tag ${rgw_libs} ${UNITTEST_LIBS})

# unittest_rgw_auth_sigv4
add_executable(unittest_rgw_auth_sigv4 test_rgw_auth_sigv4.cc)
add_ceph_unittest(unittest_rgw_auth_sigv4)
target_link_libraries(unittest_rgw_auth_sigv4 ${rgw_libs} ${UNITTEST_LIBS})

# unittest_rgw_http_client
add_executable(unittest_rgw_http_client test_rgw_http_client.cc)
add_ceph_unittest(unittest_rgw_http_client)
target_link_libraries(unittest_rgw_http_client
  rgw_common ${rgw_libs} ${UNITTEST_LIBS})


# unittest_rgw_rest_conn
add_executable(unittest_rgw_rest_conn test_rgw_rest_conn.cc)
add_ceph_unittest(unittest_rgw_rest_conn)
target_link_libraries(unittest_rgw_rest_conn
  rgw_common ${rgw_libs} ${UNITTEST_LIBS})

# unittest_yield_completion
add_executable(unittest_yield_completion test_yield_completion.cc)
add_ceph_unittest(unittest_yield_completion)
target_link_libraries(unittest_yield_completion
  rgw_common ${rgw_libs} ${UNITTEST_LIBS})

if(WITH_RADOSGW_FDB)
 list(APPEND rgw_incs "${CMAKE_BINARY_DIR}/_deps/zpp_bits-src/")
 add_catch2_test_rgw(rgw_hex)
 add_catch2_test_rgw(fdb NO_CATCH2_MAIN)
 add_catch2_test_rgw(fdb_query)
 add_catch2_test_rgw(fdb_ceph NO_CATCH2_MAIN)
 add_catch2_test_rgw(fdb_content)
endif()

# RGWRandomAccessFile / RGWOutputStream (arrow::io streams over SAL) against
# a live cluster; needs the arrow/parquet libraries rgw_common was built with
if(WITH_RADOSGW_SELECT_PARQUET OR WITH_RADOSGW_ARROW_FLIGHT)
add_executable(ceph_test_rgw_random_access_file test_rgw_random_access_file.cc)
target_link_libraries(ceph_test_rgw_random_access_file
  rgw_common
  ${rgw_libs}
  ${UNITTEST_LIBS})
if(WITH_SYSTEM_ARROW)
  target_include_directories(ceph_test_rgw_random_access_file PRIVATE ${ARROW_INCLUDE_DIR})
else()
  target_include_directories(ceph_test_rgw_random_access_file PRIVATE ${CMAKE_BINARY_DIR}/src/arrow/include)
endif()
install(TARGETS ceph_test_rgw_random_access_file DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()

if(WITH_RADOSGW_LANCEDB)
add_executable(unittest_rgw_s3vector test_rgw_s3vector.cc)
add_ceph_unittest(unittest_rgw_s3vector)
target_link_libraries(unittest_rgw_s3vector ${rgw_libs} ${UNITTEST_LIBS})
if(WITH_SYSTEM_ARROW)
  target_include_directories(unittest_rgw_s3vector PRIVATE ${ARROW_INCLUDE_DIR})
else()
  target_include_directories(unittest_rgw_s3vector PRIVATE ${CMAKE_BINARY_DIR}/src/arrow/include)
endif()

add_executable(ceph_test_rgw_sal_wrapper test_rgw_sal_wrapper.cc)
target_link_libraries(ceph_test_rgw_sal_wrapper
  rgw_common
  ${rgw_libs}
  ${UNITTEST_LIBS})
install(TARGETS ceph_test_rgw_sal_wrapper DESTINATION ${CMAKE_INSTALL_BINDIR})

# libtest (used by the LanceDB ObjectStore cargo tests) owns main(), so the
# ceph context and SAL driver are brought up in this shared library instead.
# Linking rgw_common also makes it re-export the rgw_sal_wrapper API, so the
# cargo test binary links this one .so rather than the full RGW link line.
add_library(ceph_rgw_sal_test_env SHARED rgw_sal_test_env.cc)
target_link_libraries(ceph_rgw_sal_test_env
  rgw_common
  ${rgw_libs})
target_include_directories(ceph_rgw_sal_test_env PRIVATE
  ${CMAKE_SOURCE_DIR}/src/rgw)
install(TARGETS ceph_rgw_sal_test_env DESTINATION ${CMAKE_INSTALL_LIBDIR})

# The LanceDB ObjectStore tests are Rust `cargo test` functions
# (lancedb-rgw-store/tests/object_store.rs).  They link against
# libceph_rgw_sal_test_env.so for driver bring-up and the rgw_sal_wrapper API.
include(${CMAKE_CURRENT_SOURCE_DIR}/cargo_test_binary.cmake)
add_rgw_cargo_test_binary(
  NAME    ceph_test_rgw_lancedb_object_store
  PACKAGE lancedb-rgw-store
  TEST    object_store
  DEPENDS ceph_rgw_sal_test_env)

# The crate's own #[cfg(test)] unit tests (errno mapping in store.rs, FFI struct
# defaults in ffi.rs).  They need no cluster, so they run under `make check`
# rather than being installed.  They still link libceph_rgw_sal_test_env.so,
# since the FFI reaches through it to rgw_sal_wrapper_version().
add_rgw_cargo_test_binary(
  NAME      unittest_rgw_lancedb_store
  PACKAGE   lancedb-rgw-store
  UNIT_TEST
  DEPENDS   ceph_rgw_sal_test_env)
endif()

# cuObject tests need no NVIDIA SDK, RDMA hardware or cluster.
add_executable(unittest_rgw_cuobj
  test_rgw_cuobj.cc
  $<TARGET_OBJECTS:unit-main>)
add_ceph_unittest(unittest_rgw_cuobj --no-config-file)
target_link_libraries(unittest_rgw_cuobj rgw_common ${rgw_libs} global)
# Inject loader failures without making the production library name configurable.
target_link_options(unittest_rgw_cuobj PRIVATE "LINKER:--wrap=dlopen")

if(WITH_RADOSGW_RADOS)
  # S3 operations use link-time fake transports and in-memory storage writers.
  foreach(test_name IN ITEMS get put log)
    add_executable(unittest_rgw_cuobj_${test_name}
      test_rgw_cuobj_${test_name}.cc
      $<TARGET_OBJECTS:unit-main>)
    add_ceph_unittest(unittest_rgw_cuobj_${test_name} --no-config-file)
    target_link_libraries(unittest_rgw_cuobj_${test_name}
      rgw_common ${rgw_libs} global)
  endforeach()
endif()

# unittest_rgw_sts_jwks
add_executable(unittest_rgw_sts_jwks test_rgw_sts_jwks.cc)
add_ceph_unittest(unittest_rgw_sts_jwks)
target_include_directories(unittest_rgw_sts_jwks
  SYSTEM PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(unittest_rgw_sts_jwks
  ceph-common ${UNITTEST_LIBS})

# s3 inventory core tests (CSV, manifest, S3 config, metadata helpers) work with or without Arrow
foreach(t unittest_rgw_inventory_s3 unittest_rgw_inventory_manifest
          unittest_rgw_inventory_csv unittest_rgw_inventory)
  string(REPLACE "unittest_" "test_" src ${t})
  add_executable(${t} ${src}.cc)
  target_include_directories(${t}
    SYSTEM PRIVATE
      "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(${t} rgw_common ${rgw_libs} ceph-common Catch2::Catch2WithMain)
  add_test(NAME ${t} COMMAND ${t}
           WORKING_DIRECTORY ${CMAKE_RUNTIME_OUTPUT_DIRECTORY})
endforeach()
target_link_libraries(unittest_rgw_inventory_csv ZLIB::ZLIB)

# Parquet inventory writer test requires Arrow (use in-tree arrow headers)
if(WITH_RADOSGW_SELECT_PARQUET OR WITH_RADOSGW_ARROW_FLIGHT)
  add_executable(unittest_rgw_inventory_parquet test_rgw_inventory_parquet.cc)
  target_include_directories(unittest_rgw_inventory_parquet
    SYSTEM PRIVATE
      "${CMAKE_SOURCE_DIR}/src/rgw"
      "${CMAKE_BINARY_DIR}/src/arrow/include")
  target_link_libraries(unittest_rgw_inventory_parquet
    rgw_common ${rgw_libs} ceph-common Catch2::Catch2WithMain)
  add_test(NAME unittest_rgw_inventory_parquet COMMAND unittest_rgw_inventory_parquet
           WORKING_DIRECTORY ${CMAKE_RUNTIME_OUTPUT_DIRECTORY})
endif()
