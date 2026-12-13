# Native Ceph and standalone Datum use the same focused test registrations.
if(WITH_CATCH2)
  include("${CMAKE_CURRENT_LIST_DIR}/../datum.cmake")
endif()
