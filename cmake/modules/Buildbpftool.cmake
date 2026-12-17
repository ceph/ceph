# Build bpftool from source
function(build_bpftool)
  include(ExternalProject)

  set(bpftool_SOURCE_DIR "${PROJECT_SOURCE_DIR}/src/tools/CephBPF/bpftool")
  set(bpftool_BINARY_DIR "${CMAKE_CURRENT_BINARY_DIR}/bpftool")
  set(bpftool_EXECUTABLE "${bpftool_BINARY_DIR}/bootstrap/bpftool")

  if(NOT EXISTS "${bpftool_SOURCE_DIR}/src/Makefile" OR
     NOT EXISTS "${bpftool_SOURCE_DIR}/libbpf/src/Makefile")
    message(FATAL_ERROR
      "bpftool submodule not initialized (${bpftool_SOURCE_DIR}/src/Makefile or "
      "${bpftool_SOURCE_DIR}/libbpf/src/Makefile missing). "
      "Run 'git submodule update --init --recursive src/tools/CephBPF/bpftool' or disable WITH_EBPF_TRACE.")
  endif()

  if(CMAKE_MAKE_PROGRAM MATCHES "make")
    set(make_cmd $(MAKE))
  else()
    set(make_cmd make)
  endif()

  file(MAKE_DIRECTORY "${bpftool_BINARY_DIR}")

  ExternalProject_Add(bpftool_ext
    SOURCE_DIR "${bpftool_SOURCE_DIR}/src"
    CONFIGURE_COMMAND ""
    BUILD_COMMAND ${make_cmd}
      CC=${CMAKE_C_COMPILER}
      HOSTCC=${CMAKE_C_COMPILER}
      CLANG=${CLANG_EXECUTABLE}
      OUTPUT=${bpftool_BINARY_DIR}/
      bootstrap
    BUILD_IN_SOURCE 1
    BUILD_BYPRODUCTS "${bpftool_EXECUTABLE}"
    INSTALL_COMMAND ""
    UPDATE_COMMAND ""
    LOG_BUILD ON
    LOG_MERGED_STDOUTERR ON
    LOG_OUTPUT_ON_FAILURE ON)

  # Export variable to parent scope
  set(BPFTOOL_EXECUTABLE "${bpftool_EXECUTABLE}" PARENT_SCOPE)
endfunction()
