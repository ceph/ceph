if(WITH_RADOSGW_FDB AND NOT LIBFDB_EXPERIMENTAL_CONCURRENCY STREQUAL "NVIDIA_STDEXEC")
  message(FATAL_ERROR "SALAD FDB request paths require LIBFDB_EXPERIMENTAL_CONCURRENCY=NVIDIA_STDEXEC")
endif()

# Request values cross the existing RGW C++23 boundary without importing Datum's
# implementation requirements into ordinary callers:
add_library(rgw_salad_request INTERFACE)
target_include_directories(rgw_salad_request INTERFACE
  "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(rgw_salad_request INTERFACE datum::core)

# The mutation contract and codec are independent of native RGW and storage providers:
add_library(rgw_salad_index STATIC implementation/index_mutation.cc)
target_link_libraries(rgw_salad_index PUBLIC rgw_salad_request
  PRIVATE datum::zpp datum::reflection OpenSSL::Crypto)
set_target_properties(rgw_salad_index PROPERTIES
  CXX_STANDARD 26 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

add_library(rgw_salad_payload STATIC implementation/payload.cc)
target_link_libraries(rgw_salad_payload PUBLIC rgw_salad_index
  PRIVATE datum::zpp datum::reflection)
set_target_properties(rgw_salad_payload PROPERTIES
  CXX_STANDARD 26 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

add_library(rgw_salad_publication STATIC
  implementation/publication.cc implementation/publication_wire.cc implementation/erase_batch.cc)
target_link_libraries(rgw_salad_publication PUBLIC rgw_salad_payload
  PRIVATE datum::zpp datum::reflection)
set_target_properties(rgw_salad_publication PROPERTIES
  CXX_STANDARD 26 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

add_library(rgw_salad_direct_bucket STATIC implementation/direct_bucket.cc)
target_link_libraries(rgw_salad_direct_bucket PUBLIC rgw_salad_publication
  PRIVATE datum::zpp datum::reflection)
set_target_properties(rgw_salad_direct_bucket PROPERTIES
  CXX_STANDARD 26 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

# SALAD's private domain implementation composes Datum. Its targets supply the
# C++26, reflection and codec requirements rather than duplicating those flags:
add_library(rgw_salad_core INTERFACE)
target_link_libraries(rgw_salad_core INTERFACE
  rgw_salad_request datum::reflection datum::zpp datum::ceph datum::fmt datum::std_format)

# Shared RGW-edge policy contains no SAL or backend dependency:
add_library(rgw_salad_attachment OBJECT
  attachment/serve.cc
  attachment/s3/rgw_list_objects_response.cc)
target_include_directories(rgw_salad_attachment PRIVATE
  "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(rgw_salad_attachment PRIVATE rgw_salad_core)

add_library(rgw_salad_runtime OBJECT attachment/fdb_metadata_runtime.cc)
target_include_directories(rgw_salad_runtime PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(rgw_salad_runtime PRIVATE rgw_salad_request ceph-common ${FMT_LIB})
set_target_properties(rgw_salad_runtime PROPERTIES
  CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)
if(WITH_RADOSGW_FDB)
  target_compile_definitions(rgw_salad_runtime PRIVATE WITH_RADOSGW_FDB)
  target_link_libraries(rgw_salad_runtime PRIVATE rgw_fdb)
endif()

add_library(rgw_salad_direct_object STATIC integration/direct_object.cc)
target_include_directories(rgw_salad_direct_object PUBLIC "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(rgw_salad_direct_object PUBLIC rgw_salad_payload ceph-common)
set_target_properties(rgw_salad_direct_object PROPERTIES
  CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

# This disposable attachment is the only module which may depend on SAL:
add_library(rgw_salad_sal_attachment OBJECT
  attachment/sal/bucket_configuration.cc
  attachment/sal/bucket_metadata.cc
  attachment/sal/rgw_attachment.cc)
target_include_directories(rgw_salad_sal_attachment PRIVATE
  "${CMAKE_SOURCE_DIR}/src/rgw")
target_link_libraries(rgw_salad_sal_attachment PRIVATE
  rgw_salad_core dmclock::dmclock ${FMT_LIB})
if(WITH_RADOSGW_RADOS)
  add_library(rgw_salad_direct_s3 OBJECT attachment/s3/direct_object.cc)
  target_include_directories(rgw_salad_direct_s3 PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(rgw_salad_direct_s3 PRIVATE
    rgw_salad_direct_object librados ceph-common dmclock::dmclock)
  target_compile_definitions(rgw_salad_direct_s3 PRIVATE WITH_RADOSGW_RADOS)
  set_target_properties(rgw_salad_direct_s3 PROPERTIES
    CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

  add_library(rgw_salad_payload_rados STATIC integration/rados_payload.cc)
  target_include_directories(rgw_salad_payload_rados PUBLIC "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(rgw_salad_payload_rados PUBLIC
    rgw_salad_payload librados ceph-common Boost::context Boost::coroutine)
  set_target_properties(rgw_salad_payload_rados PROPERTIES
    CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

  add_library(rgw_salad_publication_rados STATIC integration/rados_publication.cc)
  target_include_directories(rgw_salad_publication_rados PUBLIC "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(rgw_salad_publication_rados PUBLIC
    rgw_salad_publication librados ceph-common Boost::context Boost::coroutine)
  set_target_properties(rgw_salad_publication_rados PROPERTIES
    CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

  add_library(rgw_salad_direct_bucket_rados OBJECT
    integration/direct_bucket_profile.cc
    attachment/rados/direct_bucket.cc
    attachment/rados/direct_object.cc)
  target_link_libraries(rgw_salad_direct_bucket_rados PRIVATE
    rgw_salad_direct_bucket rgw_salad_direct_object rgw_salad_payload_rados
    rgw_salad_publication_rados)
  target_compile_definitions(rgw_salad_direct_bucket_rados PRIVATE WITH_RADOSGW_RADOS)
  set_target_properties(rgw_salad_direct_bucket_rados PROPERTIES
    CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)
  if(WITH_RADOSGW_FDB)
    target_compile_definitions(rgw_salad_direct_bucket_rados PRIVATE WITH_RADOSGW_FDB)
    target_link_libraries(rgw_salad_direct_bucket_rados PRIVATE rgw_salad_publication_fdb)
  endif()

  target_compile_definitions(rgw_salad_sal_attachment PRIVATE
    WITH_RADOSGW_RADOS)
endif()

if(WITH_RADOSGW_FDB)
  target_compile_definitions(rgw_salad_sal_attachment PRIVATE
    WITH_RADOSGW_FDB)
endif()

if(WITH_RADOSGW_RADOS)
  # Native source machinery compiles without the SAL attachment:
  add_library(rgw_salad_native_rados OBJECT
    integration/rados_catalog_authority.cc
    integration/rados_catalog_guard.cc
    integration/rados_bucket_listing.cc
    integration/rados_object_listing.cc
    integration/rados_metadata_capture.cc
    integration/rados_metadata_source_lifecycle.cc)
  target_include_directories(rgw_salad_native_rados PRIVATE
    "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(rgw_salad_native_rados PRIVATE rgw_salad_core)
  target_compile_definitions(rgw_salad_native_rados PRIVATE
    WITH_RADOSGW_RADOS)

  # Existing RGW call sites meet the native SALAD pipeline here:
  add_library(rgw_salad_rados_attachment OBJECT
    implementation/lua_scripts.cc
    attachment/rados/catalog_authority_admin.cc
    attachment/rados/fdb_object_metadata.cc
    attachment/rados/metadata_projection_background.cc
    attachment/rados/rados_catalog_generation.cc
    attachment/rados/rados_catalog_transition.cc
    attachment/rados/rados_metadata_source_change.cc
    attachment/rados/rgw_catalog_mutation.cc
    attachment/rados/rgw_bucket_create.cc
    attachment/rados/rgw_bucket_configuration.cc
    attachment/rados/rgw_bucket_delete.cc
    attachment/rados/rgw_bucket_public_access.cc
    attachment/rados/rgw_bucket_tags.cc
    attachment/rados/rgw_bucket_versioning.cc
    attachment/rados/rgw_list_objects.cc
    attachment/rados/rgw_metadata_outbox_hook.cc
    attachment/rados/rgw_object_layout.cc
    attachment/rados/rgw_object_acl.cc
    attachment/rados/rgw_object_read.cc
    attachment/rados/rgw_object_copy.cc
    attachment/rados/rgw_object_delete.cc
    attachment/rados/rgw_multipart.cc
    attachment/rados/rgw_object_write.cc
    attachment/rados/rgw_object_metadata.cc
    implementation/rados_resources.cc)
  target_include_directories(rgw_salad_rados_attachment PRIVATE
    "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(rgw_salad_rados_attachment PRIVATE rgw_salad_core)
  target_compile_definitions(rgw_salad_rados_attachment PRIVATE
    WITH_RADOSGW_RADOS)

  if(WITH_RADOSGW_FDB)
    target_compile_definitions(rgw_salad_rados_attachment PRIVATE
      WITH_RADOSGW_FDB)
    target_link_libraries(rgw_salad_rados_attachment PRIVATE rgw_fdb_execution)
  endif()
  if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND
     CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 17)
    # Contracts stay in the private implementation and retain fatal enforcement:
    set_source_files_properties(attachment/rados/rgw_multipart.cc
      attachment/rados/rgw_object_write.cc
      attachment/rados/rgw_object_read.cc
      attachment/rados/rgw_object_copy.cc PROPERTIES
      COMPILE_OPTIONS "-fcontracts;-fcontract-evaluation-semantic=enforce")
    # The private object files are incorporated directly into this archive:
    target_link_libraries(rgw_common PRIVATE stdc++exp)
  endif()
endif()

if(WITH_RADOSGW_FDB)
  add_library(rgw_salad_database OBJECT integration/libfdb_database.cc)
  target_link_libraries(rgw_salad_database PRIVATE rgw_salad_request rgw_fdb)
  target_include_directories(rgw_salad_database PRIVATE "${CMAKE_SOURCE_DIR}/src/rgw")
  set_target_properties(rgw_salad_database PROPERTIES
    CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

  # Native FDB machinery is independent of the SAL attachment:
  add_library(rgw_salad_native_fdb OBJECT
    integration/libfdb_metadata_runtime.cc)
  target_include_directories(rgw_salad_native_fdb PRIVATE
    "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(rgw_salad_native_fdb PRIVATE
    rgw_salad_core rgw_fdb_execution)

  # The direct mutation boundary stays in C++23 and compiles its native owner once:
  add_library(rgw_salad_index_fdb STATIC integration/libfdb_index_mutation.cc)
  target_include_directories(rgw_salad_index_fdb PUBLIC "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(rgw_salad_index_fdb PUBLIC
    rgw_salad_index rgw_fdb_execution)
  set_target_properties(rgw_salad_index_fdb PROPERTIES
    CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)

  add_library(rgw_salad_publication_fdb STATIC integration/libfdb_publication.cc)
  target_include_directories(rgw_salad_publication_fdb PUBLIC "${CMAKE_SOURCE_DIR}/src/rgw")
  target_link_libraries(rgw_salad_publication_fdb PUBLIC
    rgw_salad_publication rgw_fdb_execution)
  set_target_properties(rgw_salad_publication_fdb PROPERTIES
    CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)
endif()
