# Source archives carry the existing shared helper, example, and pure tests:
function(libfdb_source_file packaged_path checkout_path output_name)
 set(source "${CMAKE_CURRENT_SOURCE_DIR}/${packaged_path}")
 if(NOT EXISTS "${source}")
  set(source "${CMAKE_CURRENT_SOURCE_DIR}/${checkout_path}")
 endif()
 if(NOT EXISTS "${source}")
  message(FATAL_ERROR "libfdb source package is missing ${packaged_path}")
 endif()
 configure_file("${source}" "source-package/${packaged_path}" COPYONLY)
 set(${output_name} "${source}" PARENT_SCOPE)
endfunction()

file(REMOVE_RECURSE "${CMAKE_CURRENT_BINARY_DIR}/source-package")
libfdb_source_file(support/common/container_concepts.h ../../common/container_concepts.h
 libfdb_container_header)
libfdb_source_file(support/examples/mini_example.cc ../../../examples/libfdb/mini_example.cc
 libfdb_example_source)
libfdb_source_file(support/tests/test_fdb_query.cc ../../test/rgw/test_fdb_query.cc libfdb_test_query_source)
libfdb_source_file(support/tests/test_fdb_query_algebra.cc ../../test/rgw/test_fdb_query_algebra.cc
 libfdb_test_query_algebra_source)
libfdb_source_file(support/tests/test_fdb_properties.cc ../../test/rgw/test_fdb_properties.cc
 libfdb_test_properties_source)
libfdb_source_file(COPYING ../../../COPYING-LGPL2.1 libfdb_license)

file(GLOB libfdb_package_files CONFIGURE_DEPENDS
 "CMakeLists.txt" "*.h" "*.md" "*.txt" "cmake/*.cmake" "cmake/*.in"
 "experimental/*.h" "experimental/*.cmake" "experimental/CMakeLists.txt" "experimental/*.md"
 "tests/CMakeLists.txt")
foreach(source IN LISTS libfdb_package_files)
 if(source MATCHES "/(asio_adapter|stdexec_adapter)\\.h$")
  continue()
 endif()
 file(RELATIVE_PATH relative_source "${CMAKE_CURRENT_SOURCE_DIR}" "${source}")
 configure_file("${source}" "source-package/${relative_source}" COPYONLY)
endforeach()
