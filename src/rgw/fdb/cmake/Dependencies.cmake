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
