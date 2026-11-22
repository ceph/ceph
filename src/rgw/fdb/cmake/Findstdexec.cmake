find_path(stdexec_INCLUDE_DIR NAMES stdexec/execution.hpp HINTS "${stdexec_SOURCE_DIR}/include")

include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(stdexec REQUIRED_VARS stdexec_INCLUDE_DIR)
mark_as_advanced(stdexec_INCLUDE_DIR)

if(stdexec_FOUND AND NOT TARGET STDEXEC::stdexec)
 add_library(STDEXEC::stdexec INTERFACE IMPORTED)
 set_target_properties(STDEXEC::stdexec PROPERTIES
  INTERFACE_INCLUDE_DIRECTORIES "${stdexec_INCLUDE_DIR}"
  INTERFACE_LINK_LIBRARIES Threads::Threads
  INTERFACE_COMPILE_OPTIONS
   "$<$<COMPILE_LANG_AND_ID:CXX,GNU>:-fcoroutines>;$<$<COMPILE_LANG_AND_ID:CXX,GNU>:-fconcepts-diagnostics-depth=10>")
endif()
