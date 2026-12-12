# unittest_fcm_log_page
#
# Covers the shared FCM wire-format decoder used by both the classic and the
# Crimson plugin. Pure arithmetic over byte buffers: no device, no ioctl, so
# it runs everywhere including CI without FCM hardware.
add_executable(unittest_fcm_log_page
  test_fcm_log_page.cc)
add_ceph_unittest(unittest_fcm_log_page)
target_link_libraries(unittest_fcm_log_page global)
