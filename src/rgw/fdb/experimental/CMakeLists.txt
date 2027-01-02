include(Options.cmake)

if(LIBFDB_EXPERIMENTAL_CONCURRENCY STREQUAL "OFF")
 return()
endif()

if(LIBFDB_EXPERIMENTAL_CONCURRENCY STREQUAL "ASIO" AND
   DEFINED Boost_VERSION AND Boost_VERSION VERSION_LESS 1.86)
 message(FATAL_ERROR "The libfdb ASIO backend requires Boost 1.86 or newer (co_composed.hpp)")
endif()

if(LIBFDB_EXPERIMENTAL_CONCURRENCY STREQUAL "NVIDIA_STDEXEC")
 if(NOT TARGET STDEXEC::stdexec)
  find_package(stdexec QUIET)
 endif()
 if(NOT TARGET STDEXEC::stdexec AND LIBFDB_FETCH_DEPENDENCIES)
  libfdb_use_cpm()
  CPMAddPackage(NAME stdexec GITHUB_REPOSITORY NVIDIA/stdexec
   GIT_TAG 6d7ad689f4d4831c5136e4abe1c601f9a3b64e43 DOWNLOAD_ONLY YES)
  find_package(stdexec REQUIRED)
 endif()
 if(NOT TARGET STDEXEC::stdexec)
  find_package(stdexec REQUIRED)
 endif()
endif()

message(STATUS "Experimental libfdb concurrency: ${LIBFDB_EXPERIMENTAL_CONCURRENCY}")

add_library(libfdb_execution INTERFACE)
add_library(libfdb::execution ALIAS libfdb_execution)
set_target_properties(libfdb_execution PROPERTIES EXPORT_NAME execution)
target_compile_features(libfdb_execution INTERFACE cxx_std_23)
target_compile_definitions(libfdb_execution INTERFACE
 CEPH_LIBFDB_EXPERIMENTAL_${LIBFDB_EXPERIMENTAL_CONCURRENCY})
target_link_libraries(libfdb_execution INTERFACE libfdb::libfdb)

if(LIBFDB_EXPERIMENTAL_CONCURRENCY STREQUAL "NVIDIA_STDEXEC")
 target_link_libraries(libfdb_execution INTERFACE STDEXEC::stdexec)
endif()

if(LIBFDB_INSTALL)
 install(TARGETS libfdb_execution EXPORT libfdbTargets)
 install(FILES "${CMAKE_CURRENT_SOURCE_DIR}/../cmake/Findstdexec.cmake"
  DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/libfdb")
endif()
