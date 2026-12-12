# fcm plugin

set(fcm_srcs
  ExtBlkDevPluginFcm.cc
)

add_library(ceph_ebd_fcm SHARED ${fcm_srcs})
install(TARGETS ceph_ebd_fcm DESTINATION ${extblkdev_plugin_dir})

if(WITH_CRIMSON)
  # Crimson builds of the FCM plugin, plus a simulator used for CI and for lab
  # testing where no FCM hardware is available.
  #
  # These must be separate shared objects from ceph_ebd_fcm above: under
  # WITH_CRIMSON, `CephContext` names crimson::common::CephContext, an
  # unrelated type to ceph::common::CephContext. A single .so cannot be loaded
  # by both ceph-osd and crimson-osd.
  #
  # They are compiled against Seastar's headers (reached transitively through
  # crimson/common/config_proxy.h) but deliberately NOT linked against Seastar
  # or crimson-common: a plugin that statically linked Seastar would get its
  # own copies of the reactor's globals. Undefined symbols are instead resolved
  # from crimson-osd at dlopen() time, which is how every other Ceph plugin
  # works.
  # blkdev.cc (device topology: get_raw_devices(), BlkDev::get_size()) is
  # compiled *into* each plugin rather than resolved from crimson-osd. It is
  # not currently referenced by crimson-osd, so with static archives it would
  # simply not be linked in and the dlopen() would fail at runtime with an
  # undefined symbol. These helpers are stateless sysfs/ioctl wrappers, so a
  # second copy inside the plugin is harmless -- unlike Seastar, which must
  # never be duplicated.
  set(crimson_ebd_support_srcs
    ${PROJECT_SOURCE_DIR}/src/common/blkdev.cc
    ${PROJECT_SOURCE_DIR}/src/common/SubProcess.cc)

  function(add_crimson_ebd_plugin target)
    add_library(${target} SHARED ${ARGN} ${crimson_ebd_support_srcs})
    target_compile_definitions(${target} PRIVATE
      WITH_CRIMSON=1
      $<TARGET_PROPERTY:Seastar::seastar,INTERFACE_COMPILE_DEFINITIONS>)
    target_compile_options(${target} PRIVATE
      $<TARGET_PROPERTY:Seastar::seastar,INTERFACE_COMPILE_OPTIONS>)
    target_include_directories(${target} SYSTEM PRIVATE
      $<TARGET_PROPERTY:Seastar::seastar,INTERFACE_INCLUDE_DIRECTORIES>)
    target_link_libraries(${target}
      json_spirit
      ${BLKID_LIBRARIES}
      ${UDEV_LIBRARIES})
    install(TARGETS ${target} DESTINATION ${extblkdev_plugin_dir})
    # A plugin that picks up a Seastar reference still builds, and then fails
    # to dlopen() at OSD mount. Catch it here instead.
    add_custom_command(TARGET ${target} POST_BUILD
      COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/check_no_seastar_syms.sh
              $<TARGET_FILE:${target}>
      VERBATIM
      COMMENT "Checking ${target} has no unresolvable Seastar references")
  endfunction()

  add_crimson_ebd_plugin(ceph_ebd_fcm_crimson ExtBlkDevPluginFcmCrimson.cc)
  add_crimson_ebd_plugin(ceph_ebd_fcm_fake ExtBlkDevPluginFcmFake.cc)
endif()
