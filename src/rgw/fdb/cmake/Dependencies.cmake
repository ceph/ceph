macro(libfdb_use_cpm)
 if(NOT COMMAND CPMAddPackage)
  set(libfdb_cpm "${libfdb_BINARY_DIR}/cmake/CPM_0.43.2_release.cmake")
  if(NOT EXISTS "${libfdb_cpm}")
   file(DOWNLOAD
    "https://github.com/cpm-cmake/CPM.cmake/releases/download/v0.43.2/CPM.cmake"
    "${libfdb_cpm}"
    EXPECTED_HASH SHA256=49a3bef91ceb65bb66d57255e12d1ffd22abc2f6408fa9fe4534c544a2f232aa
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
