if(${WITH_CEPHFS})
  add_executable(ceph_test_client
    main.cc
    alternate_name.cc
    ll_api.cc
    ops.cc
    nonblocking.cc
    commands.cc
    syncio.cc
    fscrypt_conf.cc
    subs.cc
    snapdiff.cc
    )
  target_link_libraries(ceph_test_client
    client
    global
    ceph-common
    ${UNITTEST_LIBS}
    ${EXTRALIBS}
    ${CMAKE_DL_LIBS}
    )
  install(TARGETS ceph_test_client
    DESTINATION ${CMAKE_INSTALL_BINDIR})

  add_executable(ceph_test_client_fscrypt
    main_fscrypt.cc
    alternate_name.cc
    ops.cc
    nonblocking.cc
    fscrypt_conf.cc
    syncio.cc
    )
  target_link_libraries(ceph_test_client_fscrypt
    client
    global
    ceph-common
    cephfs
    ${UNITTEST_LIBS}
    ${EXTRALIBS}
    ${CMAKE_DL_LIBS}
    )
  install(TARGETS ceph_test_client_fscrypt
    DESTINATION ${CMAKE_INSTALL_BINDIR})

  add_executable(ceph_test_client_async_full
    main.cc
    fscrypt_conf.cc
    nonblocking_full.cc
    threads_full.cc
    )
  target_link_libraries(ceph_test_client_async_full
    client
    global
    ceph-common
    cephfs
    ${UNITTEST_LIBS}
    ${EXTRALIBS}
    ${CMAKE_DL_LIBS}
    )
  install(TARGETS ceph_test_client_async_full
    DESTINATION ${CMAKE_INSTALL_BINDIR})

  add_executable(unittest_client_inode_lock
    inode_lock.cc
    $<TARGET_OBJECTS:unit-main>
    )
  add_ceph_unittest(unittest_client_inode_lock)
  target_link_libraries(unittest_client_inode_lock
    client
    global
    ceph-common
    ${UNITTEST_LIBS}
    ${EXTRALIBS}
    ${CMAKE_DL_LIBS}
    )

  add_executable(unittest_client_command_reset
    command_reset.cc
    $<TARGET_OBJECTS:unit-main>
    )
  add_ceph_unittest(unittest_client_command_reset)
  target_link_libraries(unittest_client_command_reset
    client
    global
    ceph-common
    )

  if(LINUX)
    add_executable(unittest_client_fscrypt_denc
      fscrypt_denc.cc
      $<TARGET_OBJECTS:unit-main>
      )
    target_link_libraries(unittest_client_fscrypt_denc
      client
      global
      ceph-common
      ${UNITTEST_LIBS}
      ${EXTRALIBS}
      ${CMAKE_DL_LIBS}
      )
    add_ceph_unittest(unittest_client_fscrypt_denc)
  endif(LINUX)
endif(${WITH_CEPHFS})
