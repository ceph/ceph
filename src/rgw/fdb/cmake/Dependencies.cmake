macro(libfdb_use_cpm)
 if(NOT COMMAND CPMAddPackage)
  set(libfdb_cpm "${libfdb_BINARY_DIR}/cmake/CPM_0.40.8_release.cmake")
  if(NOT EXISTS "${libfdb_cpm}")
   file(DOWNLOAD
    "https://github.com/cpm-cmake/CPM.cmake/releases/download/v0.40.8/CPM.cmake"
    "${libfdb_cpm}"
    EXPECTED_HASH SHA256=78ba32abdf798bc616bab7c73aac32a17bbd7b06ad9e26a6add69de8f3ae4791
    TLS_VERIFY ON)
  endif()
  include("${libfdb_cpm}")
 endif()
endmacro()

function(libfdb_use_rapidcheck)
 if(TARGET rapidcheck)
  return()
 endif()
 if(NOT LIBFDB_FETCH_DEPENDENCIES)
  find_package(rapidcheck REQUIRED CONFIG)
  return()
 endif()

 libfdb_use_cpm()
 CPMAddPackage(
  NAME rapidcheck
  GITHUB_REPOSITORY emil-e/rapidcheck
  GIT_TAG 2c3c4365aca21ef4e612768fdc95b1ce8b39a651
  EXCLUDE_FROM_ALL YES
  SYSTEM YES
  OPTIONS "RC_ENABLE_TESTS OFF" "RC_ENABLE_EXAMPLES OFF" "RC_ENABLE_CATCH OFF")
endfunction()
