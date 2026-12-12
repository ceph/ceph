# Helpers that derive Ceph version strings from the top-level VERSION file.
#
# Grammar of the VERSION file. The first line holds one version string,
# for example "22.0.0-dev":
#   X.Y.Z[-P1[.P2]...]
# - X, Y and Z are decimal numbers without leading zeros.
# - Each pre-release identifier Pn is one or more characters of
#   [0-9A-Za-z]. An identifier cannot contain "-". A numeric identifier
#   can have leading zeros.
# - The first pre-release identifier P1 starts with an ASCII letter, for
#   example "dev", "rc.1" or "stream". A later identifier can be a number.
#   In "23.0.0-1" or "19.3.0-7462", the number after "-" is a package
#   release or an old "git describe" commit count, not a Ceph pre-release.
# - Build metadata ("+...") is not permitted.
# - Trailing spaces, tabs and carriage returns are ignored. Leading
#   whitespace is not permitted. The lines after the first line are ignored.
# This grammar is close to SemVer 2.0, but it is not the same: it is
# stricter for identifiers, it requires a letter at the start of the
# pre-release part and it permits leading zeros in numeric pre-release
# identifiers.
# Keep this grammar in sync with src/script/ceph_version.py.

# ceph_read_version_file(<var> <path>)
#
# Read the version string from the VERSION file at <path>: the text before
# the first line feed, without trailing spaces, tabs and carriage returns.
# Stop with a fatal error if the first line has a NUL byte. A CMake string
# ends at a NUL byte, so a text read would ignore the rest of the line.
# Thus read the file as hex digits, and make the string from the bytes.
function(ceph_read_version_file var path)
  file(READ "${path}" hex HEX)
  # One list element for each byte, without an empty element
  string(REGEX REPLACE "(..)" "\\1;" bytes "${hex}")
  string(REGEX REPLACE ";$" "" bytes "${bytes}")
  list(FIND bytes "0a" eol)
  if(eol GREATER_EQUAL 0)
    list(SUBLIST bytes 0 ${eol} bytes)
  endif()
  list(FIND bytes "00" nul)
  if(nul GREATER_EQUAL 0)
    message(FATAL_ERROR
      "invalid version string in VERSION file ${path}: the first line has a NUL byte")
  endif()
  set(content "")
  foreach(byte IN LISTS bytes)
    math(EXPR code "0x${byte}")
    string(ASCII ${code} char)
    string(APPEND content "${char}")
  endforeach()
  string(REGEX REPLACE "[ \t\r]+$" "" content "${content}")
  set(${var} "${content}" PARENT_SCOPE)
endfunction()

# ceph_parse_version(<full> <core_var> <prerelease_var>)
#
# Split a version string of the VERSION file grammar into the numeric
# "X.Y.Z" core and the pre-release part (including the leading "-", or
# empty). Stop with a fatal error if the string is invalid.
function(ceph_parse_version full core_var prerelease_var)
  string(REGEX MATCH
    "^(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)(-[A-Za-z][0-9A-Za-z]*(\\.[0-9A-Za-z]+)*)?$"
    matched "${full}")
  if(NOT matched)
    if("${full}" MATCHES "^(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)-[0-9]")
      message(FATAL_ERROR "invalid version string in VERSION file: '${full}': "
        "the pre-release part must start with a letter, for example -dev or -rc.1")
    endif()
    message(FATAL_ERROR "invalid version string in VERSION file: '${full}'")
  endif()
  set(${core_var} "${CMAKE_MATCH_1}.${CMAKE_MATCH_2}.${CMAKE_MATCH_3}" PARENT_SCOPE)
  set(${prerelease_var} "${CMAKE_MATCH_4}" PARENT_SCOPE)
endfunction()

# ceph_is_release_tag(<var> <full> <tag>)
#
# Set <var> to TRUE if <tag> is the release tag "v<full>" of the version
# <full>, else to FALSE. A development version, with the pre-release part
# "-dev" or "-dev.<N>", gets no release tag. Thus a tag such as
# "v24.0.0-dev" is not a release tag, and the build keeps its build
# metadata. Keep this in sync with git_state() in src/script/ceph_version.py.
function(ceph_is_release_tag var full tag)
  if("${tag}" STREQUAL "v${full}" AND
     NOT "${full}" MATCHES "^[0-9]+\\.[0-9]+\\.[0-9]+-dev(\\.|$)")
    set(${var} TRUE PARENT_SCOPE)
  else()
    set(${var} FALSE PARENT_SCOPE)
  endif()
endfunction()

# ceph_nice_version(<var> <full> <sha> <count> <tagged>)
#
# Compute the version string shown by "ceph --version".
# <count> is the number of commits of HEAD ("git rev-list --count HEAD"),
# or empty if it is not known.
# - For a build of a commit that has the release tag "v<full>", return <full>.
# - If <sha> is empty, return <full>.
# - If <count> is empty, return "<full>+g<short sha>".
# - For any other build, return "<full>+<count>.g<short sha>", for example
#   "22.0.0-dev+170123.g0123456ab".
# SemVer treats the part after "+" as build metadata, so it does not change
# the precedence. The short sha has 9 characters.
function(ceph_nice_version var full sha count tagged)
  if(tagged OR "${sha}" STREQUAL "")
    set(${var} "${full}" PARENT_SCOPE)
  else()
    string(SUBSTRING "${sha}" 0 9 short)
    if("${count}" STREQUAL "")
      set(${var} "${full}+g${short}" PARENT_SCOPE)
    else()
      set(${var} "${full}+${count}.g${short}" PARENT_SCOPE)
    endif()
  endif()
endfunction()

# ceph_release_type(<var> <prerelease>)
#
# Compute the release type from the pre-release part of VERSION
# (including the leading "-", or empty):
# - "-dev" is "dev".
# - Any other pre-release, such as "-rc.1", is "rc".
# - A version without a pre-release is "stable".
function(ceph_release_type var prerelease)
  if("${prerelease}" STREQUAL "")
    set(${var} "stable" PARENT_SCOPE)
  elseif("${prerelease}" MATCHES "^-dev(\\.|$)")
    set(${var} "dev" PARENT_SCOPE)
  else()
    set(${var} "rc" PARENT_SCOPE)
  endif()
endfunction()

# ceph_release_name(<var> <major> <header>)
#
# Find the release name for the major version in the ceph_release_t enum of
# <header> (src/common/ceph_releases.h). The enum starts with "unknown = 0",
# so the position of a name is its release number. Ignore the value after
# "=" in an entry. Stop with a fatal error for release 0 ("unknown") and if
# the enum has no release with that number.
function(ceph_release_name var major header)
  if(major EQUAL 0)
    message(FATAL_ERROR
      "release 0 is the \"unknown\" entry of ceph_release_t in ${header}, not a release")
  endif()
  file(READ "${header}" content)
  string(REGEX MATCH "enum class ceph_release_t[^{]*{([^}]*)}" matched "${content}")
  if(NOT matched)
    message(FATAL_ERROR "cannot find ceph_release_t in ${header}")
  endif()
  set(body "${CMAKE_MATCH_1}")
  string(REGEX REPLACE "//[^\n]*" "" body "${body}")
  string(REGEX REPLACE "[ \t\r\n]" "" body "${body}")
  string(REGEX REPLACE "=[^,;]*" "" body "${body}")
  string(REGEX REPLACE ",$" "" body "${body}")
  string(REPLACE "," ";" names "${body}")
  list(LENGTH names count)
  if(major GREATER_EQUAL count)
    message(FATAL_ERROR
      "release ${major} is not in ceph_release_t in ${header}; add the new release name")
  endif()
  list(GET names ${major} name)
  if("${name}" STREQUAL "max")
    message(FATAL_ERROR
      "release ${major} is not in ceph_release_t in ${header}; add the new release name")
  endif()
  set(${var} "${name}" PARENT_SCOPE)
endfunction()
