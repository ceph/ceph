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

# The first pre-release identifier starts with a letter. A later identifier
# can be a number. Keep these cases in sync with test_ceph_version.py.
foreach(pre_case "-dev" "-rc.1" "-stream" "-pre.ibm.1" "-rc1" "-r.1.2")
  ceph_parse_version("23.0.0${pre_case}" core pre)
  expect_eq("${core}" "23.0.0" "core of 23.0.0${pre_case}")
  expect_eq("${pre}" "${pre_case}" "prerelease of 23.0.0${pre_case}")
endforeach()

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

# Release type
ceph_release_type(t "-dev")
expect_eq("${t}" "dev" "type of dev")
ceph_release_type(t "-dev.2")
expect_eq("${t}" "dev" "type of dev.2")
ceph_release_type(t "-rc.1")
expect_eq("${t}" "rc" "type of rc")
ceph_release_type(t "-stream")
expect_eq("${t}" "rc" "type of stream")
ceph_release_type(t "-devel")
expect_eq("${t}" "rc" "type of a name that starts with dev")
ceph_release_type(t "")
expect_eq("${t}" "stable" "type of release")

# Release name, from a generated header in the work directory
set(header ${work}/ceph_releases_test.h)
file(WRITE ${header} "
enum class ceph_release_t : std::uint8_t {
  unknown = 0,
  argonaut, // the first
  bobtail,
  cuttlefish,
  max,
};
")
ceph_release_name(n 1 ${header})
expect_eq("${n}" "argonaut" "name 1")
ceph_release_name(n 3 ${header})
expect_eq("${n}" "cuttlefish" "name 3")

# A release that is not in the enum must fail.
function(expect_name_fails major)
  execute_process(
    COMMAND ${CMAKE_COMMAND} -DCEPH_SOURCE_DIR=${CEPH_SOURCE_DIR}
      -DMAJOR=${major} -DHEADER=${header}
      -P ${CMAKE_CURRENT_LIST_DIR}/release_name.cmake
    RESULT_VARIABLE rc
    OUTPUT_QUIET ERROR_QUIET)
  if(rc EQUAL 0)
    message(FATAL_ERROR "release ${major} was found in the enum")
  endif()
endfunction()
expect_name_fails(0)  # unknown
expect_name_fails(4)  # max
expect_name_fails(5)
expect_name_fails(99)
file(REMOVE ${header})

# An explicit value later in the enum is not part of the name.
file(WRITE ${header} "
enum class ceph_release_t : std::uint8_t {
  unknown = 0,
  argonaut,
  bobtail = 2, // a value
  cuttlefish,
  max
};
")
ceph_release_name(n 2 ${header})
expect_eq("${n}" "bobtail" "name with a value")
ceph_release_name(n 3 ${header})
expect_eq("${n}" "cuttlefish" "name after a value")
expect_name_fails(0)  # unknown
expect_name_fails(4)  # max
file(REMOVE ${header})

# The release of VERSION in the tree must have a name.
ceph_read_version_file(tree_version ${CEPH_SOURCE_DIR}/VERSION)
ceph_parse_version("${tree_version}" tree_core tree_pre)
string(REGEX MATCH "^[0-9]+" tree_major "${tree_core}")
ceph_release_name(tree_name ${tree_major} ${CEPH_SOURCE_DIR}/src/common/ceph_releases.h)
message(STATUS "release ${tree_major} is ${tree_name}")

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
# A number at the start of the pre-release part is not a Ceph pre-release.
expect_invalid("23.0.0-1")
expect_invalid("23.0.0-1.rc")
expect_invalid("23.0.0-0rc")
expect_invalid("23.0.0-01")
expect_invalid("19.3.0-7462")
expect_invalid("18.2.1-123.el9")

# The error tells the user that the pre-release part needs a letter.
function(expect_invalid_message text expected)
  execute_process(
    COMMAND ${CMAKE_COMMAND} -DCEPH_SOURCE_DIR=${CEPH_SOURCE_DIR}
      "-DVERSION=${text}"
      -P ${CMAKE_CURRENT_LIST_DIR}/parse_ceph_version.cmake
    RESULT_VARIABLE rc
    OUTPUT_QUIET
    ERROR_VARIABLE err)
  if(rc EQUAL 0)
    message(FATAL_ERROR "'${text}' was accepted as a version")
  endif()
  string(REGEX REPLACE "[ \t\r\n]+" " " err "${err}")
  string(FIND "${err}" "${expected}" pos)
  if(pos LESS 0)
    message(FATAL_ERROR "the error for '${text}' does not contain '${expected}': ${err}")
  endif()
endfunction()

expect_invalid_message("23.0.0-1" "must start with a letter")
expect_invalid_message("23.0.0-0rc" "must start with a letter")
expect_invalid_message("22.0.0-a-b" "invalid version string in VERSION file")

# The hint is only for a valid core. In "023.0.0-1", the leading zero is
# the first error.
function(expect_invalid_without_message text unexpected)
  execute_process(
    COMMAND ${CMAKE_COMMAND} -DCEPH_SOURCE_DIR=${CEPH_SOURCE_DIR}
      "-DVERSION=${text}"
      -P ${CMAKE_CURRENT_LIST_DIR}/parse_ceph_version.cmake
    RESULT_VARIABLE rc
    OUTPUT_QUIET
    ERROR_VARIABLE err)
  if(rc EQUAL 0)
    message(FATAL_ERROR "'${text}' was accepted as a version")
  endif()
  string(REGEX REPLACE "[ \t\r\n]+" " " err "${err}")
  string(FIND "${err}" "${unexpected}" pos)
  if(pos GREATER_EQUAL 0)
    message(FATAL_ERROR "the error for '${text}' contains '${unexpected}': ${err}")
  endif()
endfunction()

expect_invalid_without_message("023.0.0-1" "must start with a letter")
expect_invalid_without_message("23.00.0-1" "must start with a letter")

# The release tag. A development version gets no release tag, so its
# build keeps the build metadata. Keep these cases in sync with
# test_ceph_version.py.
set(tag_cases
  "23.1.0" "v23.1.0" TRUE
  "23.1.0-rc.1" "v23.1.0-rc.1" TRUE
  "24.0.0-devel" "v24.0.0-devel" TRUE
  "24.0.0-dev" "v24.0.0-dev" FALSE
  "24.0.0-dev.2" "v24.0.0-dev.2" FALSE
  "23.1.0" "-" FALSE
  "23.1.0" "23.1.0" FALSE
  "23.1.0" "v23.1.0-rc.1" FALSE)
set(i 0)
list(LENGTH tag_cases n)
while(i LESS n)
  list(GET tag_cases ${i} full)
  math(EXPR j "${i} + 1")
  list(GET tag_cases ${j} tag)
  if("${tag}" STREQUAL "-")
    set(tag "")  # no tag on HEAD
  endif()
  math(EXPR j "${i} + 2")
  list(GET tag_cases ${j} expected)
  ceph_is_release_tag(tagged "${full}" "${tag}")
  expect_eq("${tagged}" "${expected}" "release tag '${tag}' of ${full}")
  math(EXPR i "${i} + 3")
endwhile()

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
expect_invalid_file("23.0.0-1\n")

# A NUL byte in the first line. file(WRITE) cannot write a NUL byte, so
# printf writes these files. Keep these cases in sync with
# test_ceph_version.py.
function(write_printf path format)
  execute_process(COMMAND printf "${format}" OUTPUT_FILE "${path}"
    RESULT_VARIABLE rc)
  if(NOT rc EQUAL 0)
    message(FATAL_ERROR "printf failed for '${format}'")
  endif()
endfunction()

function(expect_invalid_file_printf format)
  write_printf("${work}/VERSION" "${format}")
  execute_process(
    COMMAND ${CMAKE_COMMAND} -DCEPH_SOURCE_DIR=${CEPH_SOURCE_DIR}
      "-DVERSION_FILE=${work}/VERSION"
      -P ${CMAKE_CURRENT_LIST_DIR}/parse_ceph_version.cmake
    RESULT_VARIABLE rc
    OUTPUT_QUIET ERROR_QUIET)
  if(rc EQUAL 0)
    message(FATAL_ERROR "VERSION file '${format}' (printf) was accepted")
  endif()
endfunction()

expect_invalid_file_printf("23.0.0\\000-1\\n")
expect_invalid_file_printf("23.0.0-dev\\000\\n")
expect_invalid_file_printf("\\00023.0.0\\n")
expect_invalid_file_printf("23.0.0-dev\\000")

# A NUL byte after the first line is ignored, as the other lines.
write_printf("${work}/VERSION" "23.1.0\\n\\000\\n")
ceph_read_version_file(read "${work}/VERSION")
expect_eq("${read}" "23.1.0" "NUL byte in the second line")
write_printf("${work}/VERSION" "23.1.0\\r\\n\\000")
ceph_read_version_file(read "${work}/VERSION")
expect_eq("${read}" "23.1.0" "CRLF, then a NUL byte")

# The VERSION file in the tree must be valid.
ceph_read_version_file(full ${CEPH_SOURCE_DIR}/VERSION)
ceph_parse_version("${full}" core pre)

file(REMOVE_RECURSE "${work}")
message(STATUS "ceph_version cmake test passed (${full})")
