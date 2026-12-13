add_executable(ceph_test_cls_log
  test_cls_log.cc)
target_link_libraries(ceph_test_cls_log
  librados
  cls_log_client
  global
  radostest-cxx
  ${UNITTEST_LIBS}
  ${BLKID_LIBRARIES}
  ${CMAKE_DL_LIBS}
  ${CRYPTO_LIBS}
  ${EXTRALIBS}
  )
install(TARGETS
  ceph_test_cls_log
  DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(ceph_test_neocls_log
  test_neocls_log.cc
  )
target_link_libraries(ceph_test_neocls_log
  libneorados
  ${BLKID_LIBRARIES}
  ${CMAKE_DL_LIBS}
  ${CRYPTO_LIBS}
  ${EXTRALIBS}
  neoradostest-support
  ${UNITTEST_LIBS}
  )
install(TARGETS
  ceph_test_neocls_log
  DESTINATION ${CMAKE_INSTALL_BINDIR})

# Exercise both native ordered-page plugins and their staged clients without an OSD.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND WITH_CATCH2)
  add_executable(unittest_cls_ordered_protocol test_cls_ordered_protocol.cc
    "${CMAKE_SOURCE_DIR}/src/test/catch2_compat_main.cc")
  target_link_libraries(unittest_cls_ordered_protocol PRIVATE
    cls_log_client cls_timeindex_client librados ceph-common Catch2::Catch2 ${CMAKE_DL_LIBS})
  add_dependencies(unittest_cls_ordered_protocol cls_log cls_timeindex)
  set_target_properties(unittest_cls_ordered_protocol PROPERTIES ENABLE_EXPORTS ON)
  set(cls_ordered_exec_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listEPNS0_25ObjectOperationCompletionE)
  set(cls_ordered_write_exec_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listE)
  target_compile_definitions(unittest_cls_ordered_protocol PRIVATE
    LOG_PLUGIN="$<TARGET_FILE:cls_log>"
    TIME_PLUGIN="$<TARGET_FILE:cls_timeindex>"
    CLS_ORDERED_EXEC_WRAPPER=__wrap_${cls_ordered_exec_symbol}
    CLS_ORDERED_WRITE_EXEC_WRAPPER=__wrap_${cls_ordered_write_exec_symbol})
  target_link_options(unittest_cls_ordered_protocol PRIVATE
    "-Wl,--wrap=${cls_ordered_exec_symbol}" "-Wl,--wrap=${cls_ordered_write_exec_symbol}")
  add_test(NAME unittest_cls_ordered_protocol COMMAND unittest_cls_ordered_protocol)
endif()
