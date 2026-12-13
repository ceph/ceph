add_executable(ceph_test_cls_user test_cls_user.cc
  $<TARGET_OBJECTS:unit-main>)
target_link_libraries(ceph_test_cls_user cls_user_client global
  librados ${UNITTEST_LIBS} radostest-cxx)
install(TARGETS ceph_test_cls_user DESTINATION ${CMAKE_INSTALL_BINDIR})

# Exercise the actual plugin ABI and staged client without requiring an OSD.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND WITH_CATCH2)
  add_executable(unittest_cls_user_protocol test_cls_user_protocol.cc
    "${CMAKE_SOURCE_DIR}/src/test/catch2_compat_main.cc")
  target_link_libraries(unittest_cls_user_protocol PRIVATE
    cls_user_client librados ceph-common Catch2::Catch2 ${CMAKE_DL_LIBS})
  add_dependencies(unittest_cls_user_protocol cls_user)
  set_target_properties(unittest_cls_user_protocol PROPERTIES ENABLE_EXPORTS ON)
  set(cls_user_exec_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listEPNS0_25ObjectOperationCompletionE)
  set(cls_user_write_exec_symbol
    _ZN8librados7v14_2_015ObjectOperation9exec_implEPKcS3_RN4ceph6buffer7v15_2_04listE)
  target_compile_definitions(unittest_cls_user_protocol PRIVATE
    CLS_USER_PLUGIN_PATH="$<TARGET_FILE:cls_user>"
    CLS_USER_EXEC_WRAPPER=__wrap_${cls_user_exec_symbol}
    CLS_USER_WRITE_EXEC_WRAPPER=__wrap_${cls_user_write_exec_symbol})
  target_link_options(unittest_cls_user_protocol PRIVATE
    "-Wl,--wrap=${cls_user_exec_symbol}" "-Wl,--wrap=${cls_user_write_exec_symbol}")
  add_test(NAME unittest_cls_user_protocol COMMAND unittest_cls_user_protocol)
endif()
