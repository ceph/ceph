# Run with: cmake -DCEPH_SOURCE_DIR=<top> -P test_ceph_version.cmake
list(APPEND CMAKE_MODULE_PATH "${CEPH_SOURCE_DIR}/cmake/modules")
include(CephVersion)

function(expect_eq actual expected what)
  if(NOT "${actual}" STREQUAL "${expected}")
    message(FATAL_ERROR "${what}: expected '${expected}', got '${actual}'")
  endif()
endfunction()

# Write the test files into a new directory that this test owns, and
# remove the directory at the end. ctest can give the parent directory
# with -DTEST_WORK_DIR=<dir>. Else use the temporary directory.
if(TEST_WORK_DIR)
  set(work_parent "${TEST_WORK_DIR}")
elseif(DEFINED ENV{TMPDIR} AND IS_DIRECTORY "$ENV{TMPDIR}")
  set(work_parent "$ENV{TMPDIR}")
else()
  set(work_parent "/tmp")
endif()
string(RANDOM LENGTH 12 work_suffix)
set(work "${work_parent}/ceph_version_test.${work_suffix}")
file(MAKE_DIRECTORY "${work}")

ceph_parse_version("22.0.0-dev" core pre)
expect_eq("${core}" "22.0.0" "core")
expect_eq("${pre}" "-dev" "prerelease")

ceph_parse_version("23.1.0-rc.2" core pre)
expect_eq("${core}" "23.1.0" "core of rc")
expect_eq("${pre}" "-rc.2" "prerelease of rc")

ceph_parse_version("23.1.0" core pre)
expect_eq("${core}" "23.1.0" "core of release")
expect_eq("${pre}" "" "empty prerelease")

# A numeric pre-release identifier can have leading zeros.
ceph_parse_version("23.1.0-rc.01" core pre)
expect_eq("${pre}" "-rc.01" "numeric identifier with a leading zero")

set(sha 0123456789abcdef0123456789abcdef01234567)
ceph_nice_version(v "22.0.0-dev" "${sha}" "170123" FALSE)
expect_eq("${v}" "22.0.0-dev+170123.g012345678" "untagged build")
ceph_nice_version(v "23.1.0" "${sha}" "170123" FALSE)
expect_eq("${v}" "23.1.0+170123.g012345678" "untagged build of a release")
ceph_nice_version(v "22.0.0-dev" "${sha}" "" FALSE)
expect_eq("${v}" "22.0.0-dev+g012345678" "untagged build without a count")
ceph_nice_version(v "22.0.0-dev" "${sha}" "0" FALSE)
expect_eq("${v}" "22.0.0-dev+0.g012345678" "count of zero")
ceph_nice_version(v "22.0.0-dev" "${sha}" "170123" TRUE)
expect_eq("${v}" "22.0.0-dev" "tagged build")
ceph_nice_version(v "23.1.0" "${sha}" "" TRUE)
expect_eq("${v}" "23.1.0" "tagged build without a count")
ceph_nice_version(v "23.1.0" "" "170123" FALSE)
expect_eq("${v}" "23.1.0" "no sha")
ceph_nice_version(v "23.1.0" "" "" FALSE)
expect_eq("${v}" "23.1.0" "no sha and no count")

# A short sha is not an error.
ceph_nice_version(v "22.0.0-dev" "abc" "5" FALSE)
expect_eq("${v}" "22.0.0-dev+5.gabc" "short sha")

# Build metadata, a "v" prefix and other malformed strings must fail.
function(expect_invalid text)
  execute_process(
    COMMAND ${CMAKE_COMMAND} -DCEPH_SOURCE_DIR=${CEPH_SOURCE_DIR}
      "-DVERSION=${text}"
      -P ${CMAKE_CURRENT_LIST_DIR}/parse_ceph_version.cmake
    RESULT_VARIABLE rc
    OUTPUT_QUIET ERROR_QUIET)
  if(rc EQUAL 0)
    message(FATAL_ERROR "'${text}' was accepted as a version")
  endif()
endfunction()

expect_invalid("")
expect_invalid("v22.0.0")
expect_invalid("22.0")
expect_invalid("22.0.0.1")
expect_invalid("22.0.0-")
expect_invalid("22.0.0-dev+build")
expect_invalid("01.0.0")
expect_invalid("22.0.0-a..b")
expect_invalid("22.0.x")
expect_invalid("22.00.0")
expect_invalid("22.0.00")
expect_invalid("22.0.0-a-b")
expect_invalid("22.0.0-.a")
expect_invalid("22.0.0-a.")
expect_invalid(" 22.0.0")

# Read a VERSION file: the first line, without trailing spaces, tabs and
# carriage returns. Keep these cases in sync with test_ceph_version.py.
set(read_cases
  "23.1.0-rc.2\n" "23.1.0-rc.2"
  "23.1.0-rc.2\r\n" "23.1.0-rc.2"
  "23.1.0-rc.2 \t\r\n" "23.1.0-rc.2"
  "23.1.0" "23.1.0"
  "23.1.0\nsecond line\n" "23.1.0"
  "23.1.0\n\n" "23.1.0")
set(i 0)
list(LENGTH read_cases n)
while(i LESS n)
  list(GET read_cases ${i} text)
  math(EXPR j "${i} + 1")
  list(GET read_cases ${j} expected)
  file(WRITE "${work}/VERSION" "${text}")
  ceph_read_version_file(read "${work}/VERSION")
  expect_eq("${read}" "${expected}" "VERSION file ${i}")
  ceph_parse_version("${read}" core pre)
  math(EXPR i "${i} + 2")
endwhile()

# A VERSION file that is not valid must fail.
function(expect_invalid_file text)
  file(WRITE "${work}/VERSION" "${text}")
  execute_process(
    COMMAND ${CMAKE_COMMAND} -DCEPH_SOURCE_DIR=${CEPH_SOURCE_DIR}
      "-DVERSION_FILE=${work}/VERSION"
      -P ${CMAKE_CURRENT_LIST_DIR}/parse_ceph_version.cmake
    RESULT_VARIABLE rc
    OUTPUT_QUIET ERROR_QUIET)
  if(rc EQUAL 0)
    message(FATAL_ERROR "VERSION file '${text}' was accepted")
  endif()
endfunction()

expect_invalid_file("")
expect_invalid_file("\n")
expect_invalid_file("\n23.1.0\n")
expect_invalid_file(" 23.1.0\n")
expect_invalid_file("\t23.1.0\n")
expect_invalid_file("23.1.0\rfoo\n")
expect_invalid_file("23.1.0+build\n")
expect_invalid_file("v23.1.0\n")

# The VERSION file in the tree must be valid.
ceph_read_version_file(full ${CEPH_SOURCE_DIR}/VERSION)
ceph_parse_version("${full}" core pre)

file(REMOVE_RECURSE "${work}")
message(STATUS "ceph_version cmake test passed (${full})")
