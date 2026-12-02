if(TARGET zpp_bits::zpp_bits)
 set(zpp_bits_FOUND TRUE)
 return()
endif()

find_path(zpp_bits_INCLUDE_DIR NAMES zpp_bits.h HINTS "${zpp_bits_SOURCE_DIR}" "${ZPP_BITS_SOURCE_DIR}")

include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(zpp_bits REQUIRED_VARS zpp_bits_INCLUDE_DIR)
mark_as_advanced(zpp_bits_INCLUDE_DIR)

if(zpp_bits_FOUND AND NOT TARGET zpp_bits::zpp_bits)
 add_library(zpp_bits::zpp_bits INTERFACE IMPORTED)
 set_target_properties(zpp_bits::zpp_bits PROPERTIES
  INTERFACE_INCLUDE_DIRECTORIES "${zpp_bits_INCLUDE_DIR}")
endif()
