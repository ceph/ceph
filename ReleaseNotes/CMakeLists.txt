# Run the check of the note files and the tests of this directory in
# "make check". ReleaseNotes/requirements.txt needs Python 3.10 or later.
if(WITH_TESTS)
  if(Python3_VERSION VERSION_LESS 3.10)
    message(STATUS "ReleaseNotes: no tests: requirements.txt needs Python 3.10 or later")
  else()
    set(CEPH_BUILD_VIRTUALENV $ENV{TMPDIR})
    if(NOT CEPH_BUILD_VIRTUALENV)
      set(CEPH_BUILD_VIRTUALENV ${CMAKE_BINARY_DIR})
    endif()
    include(AddCephTest)
    add_tox_test(release-notes TOX_PATH ${CMAKE_CURRENT_SOURCE_DIR}/tox)
  endif()
endif()
