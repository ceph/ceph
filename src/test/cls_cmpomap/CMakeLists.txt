add_executable(ceph_test_cls_cmpomap test_cls_cmpomap.cc)
target_link_libraries(ceph_test_cls_cmpomap cls_cmpomap_client librados radostest-cxx ${UNITTEST_LIBS})
install(TARGETS ceph_test_cls_cmpomap DESTINATION ${CMAKE_INSTALL_BINDIR})

# Observe actual client staging without requiring an OSD.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND WITH_CATCH2)
  add_executable(unittest_cls_cmpomap_protocol test_protocol.cc
    "${CMAKE_SOURCE_DIR}/src/test/catch2_compat_main.cc")
  target_link_libraries(unittest_cls_cmpomap_protocol PRIVATE
    cls_cmpomap_client librados ceph-common Catch2::Catch2)
  set(cls_cmpomap_exec_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listE)
  target_compile_definitions(unittest_cls_cmpomap_protocol PRIVATE
    CLS_CMPOMAP_EXEC_WRAPPER=__wrap_${cls_cmpomap_exec_symbol})
  target_link_options(unittest_cls_cmpomap_protocol PRIVATE
    "-Wl,--wrap=${cls_cmpomap_exec_symbol}")
  add_test(NAME unittest_cls_cmpomap_protocol COMMAND unittest_cls_cmpomap_protocol)
endif()
