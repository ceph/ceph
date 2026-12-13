add_executable(ceph_test_cls_rgw
  test_cls_rgw.cc
  "${CMAKE_SOURCE_DIR}/src/test/rgw/salad/test_rgw_salad_cls.cc"
  )
target_link_libraries(ceph_test_cls_rgw
  cls_rgw_client
  librados
  global
  ${UNITTEST_LIBS}
  ${EXTRALIBS}
  ${BLKID_LIBRARIES}
  ${CMAKE_DL_LIBS}
  radostest-cxx)
install(TARGETS
  ceph_test_cls_rgw
  DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(ceph_test_cls_rgw_stats test_cls_rgw_stats.cc
  $<TARGET_OBJECTS:unit-main>)
target_link_libraries(ceph_test_cls_rgw_stats cls_rgw_client global
  librados ${UNITTEST_LIBS} radostest-cxx)
install(TARGETS ceph_test_cls_rgw_stats DESTINATION ${CMAKE_INSTALL_BINDIR})

if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND WITH_CATCH2)
  add_executable(unittest_cls_rgw_datum test_cls_rgw_datum.cc
    "${CMAKE_SOURCE_DIR}/src/test/catch2_compat_main.cc")
  target_link_libraries(unittest_cls_rgw_datum PRIVATE
    cls_rgw_client rgw_multipart_index_data librados ceph-common Catch2::Catch2 ${CMAKE_DL_LIBS})
  add_dependencies(unittest_cls_rgw_datum cls_rgw)
  set_target_properties(unittest_cls_rgw_datum PROPERTIES ENABLE_EXPORTS ON)
  target_compile_definitions(unittest_cls_rgw_datum PRIVATE
    CLS_RGW_PLUGIN_PATH="$<TARGET_FILE:cls_rgw>")
  set(cls_rgw_exec_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listEPNS0_25ObjectOperationCompletionE)
  set(cls_rgw_output_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listEPS7_Pi)
  set(cls_rgw_write_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listE)
  target_compile_definitions(unittest_cls_rgw_datum PRIVATE
    CLS_RGW_EXEC_WRAPPER=__wrap_${cls_rgw_exec_symbol}
    CLS_RGW_OUTPUT_WRAPPER=__wrap_${cls_rgw_output_symbol}
    CLS_RGW_WRITE_WRAPPER=__wrap_${cls_rgw_write_symbol})
  target_link_options(unittest_cls_rgw_datum PRIVATE
    "-Wl,--wrap=${cls_rgw_exec_symbol}" "-Wl,--wrap=${cls_rgw_output_symbol}"
    "-Wl,--wrap=${cls_rgw_write_symbol}")
  add_library(cls_rgw_datum_view_tests OBJECT test_cls_rgw_datum_views.cc)
  target_link_libraries(cls_rgw_datum_view_tests PRIVATE
    cls_rgw_client datum::reflection Catch2::Catch2)
  set_target_properties(cls_rgw_datum_view_tests PROPERTIES CXX_SCAN_FOR_MODULES OFF)
  target_link_libraries(unittest_cls_rgw_datum PRIVATE cls_rgw_datum_view_tests)
  add_test(NAME unittest_cls_rgw_datum COMMAND unittest_cls_rgw_datum)
  if(CMAKE_READELF)
    add_test(NAME unittest_cls_rgw_linkage
      COMMAND "${CMAKE_READELF}" --dynamic "$<TARGET_FILE:cls_rgw>")
    set_tests_properties(unittest_cls_rgw_linkage PROPERTIES
      FAIL_REGULAR_EXPRESSION "NEEDED[^\n]*libceph-common")
  endif()
endif()

# Borrowed GC/queue wire and raw librados boundaries, independent of live OSDs.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND WITH_CATCH2)
  add_executable(unittest_cls_data_protocol test_cls_data_protocol.cc
    "${CMAKE_SOURCE_DIR}/src/test/catch2_compat_main.cc")
  target_link_libraries(unittest_cls_data_protocol PRIVATE
    cls_rgw_client cls_rgw_gc_client cls_queue_client cls_2pc_queue_client
    librados ceph-common Catch2::Catch2)
  set(cls_data_write_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listE)
  set(cls_data_raw_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listEPS7_Pi)
  set(cls_data_io_exec_symbol
    _ZN8librados7v14_2_05IoCtx9exec_implERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEPKcSB_RN4ceph6buffer7v15_2_04listESG_)
  set(cls_data_operate_symbol
    _ZN8librados7v14_2_05IoCtx7operateERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEPNS0_20ObjectWriteOperationEi)
  target_compile_definitions(unittest_cls_data_protocol PRIVATE
    CLS_DATA_WRITE_WRAPPER=__wrap_${cls_data_write_symbol}
    CLS_DATA_RAW_WRAPPER=__wrap_${cls_data_raw_symbol}
    CLS_DATA_IO_EXEC_WRAPPER=__wrap_${cls_data_io_exec_symbol}
    CLS_DATA_OPERATE_WRAPPER=__wrap_${cls_data_operate_symbol})
  target_link_options(unittest_cls_data_protocol PRIVATE
    "-Wl,--wrap=${cls_data_write_symbol}" "-Wl,--wrap=${cls_data_raw_symbol}"
    "-Wl,--wrap=${cls_data_io_exec_symbol}" "-Wl,--wrap=${cls_data_operate_symbol}")
  add_test(NAME unittest_cls_data_protocol COMMAND unittest_cls_data_protocol)
endif()
