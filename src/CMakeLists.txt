include(GetGitRevisionDescription)
include(CheckCXXCompilerFlag)
include(CheckLinkerFlag)

# for erasure and compressor plugins
set(CEPH_INSTALL_PKGLIBDIR ${CMAKE_INSTALL_LIBDIR}/${PROJECT_NAME})
set(CEPH_INSTALL_FULL_PKGLIBDIR ${CMAKE_INSTALL_FULL_LIBDIR}/${PROJECT_NAME})
# for mgr plugins
set(CEPH_INSTALL_DATADIR ${CMAKE_INSTALL_FULL_DATADIR}/${PROJECT_NAME})
# so libceph-common can be found
set(CMAKE_INSTALL_RPATH_USE_LINK_PATH TRUE)
if(NOT CMAKE_INSTALL_RPATH)
  set(CMAKE_INSTALL_RPATH "${CEPH_INSTALL_FULL_PKGLIBDIR}")
endif()

# to be compatible with configure_files shared with autoconfig
set(bindir ${CMAKE_INSTALL_FULL_BINDIR})
set(sbindir ${CMAKE_INSTALL_FULL_SBINDIR})
set(libdir ${CMAKE_INSTALL_FULL_LIBDIR})
set(includedir ${CMAKE_INSTALL_FULL_INCLUDEDIR})
set(sysconfdir ${CMAKE_INSTALL_FULL_SYSCONFDIR})
set(libexecdir ${CMAKE_INSTALL_FULL_LIBEXECDIR})
set(pkgdatadir ${CMAKE_INSTALL_FULL_DATADIR})
set(datadir ${CEPH_INSTALL_DATADIR})
set(prefix ${CMAKE_INSTALL_PREFIX})

configure_file(${CMAKE_SOURCE_DIR}/src/init-ceph.in
  ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/init-ceph @ONLY)

configure_file(ceph-post-file.in
  ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph-post-file @ONLY)

configure_file(ceph-crash.in
  ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph-crash @ONLY)

if(WITH_LIBCEPHFS)
  configure_file(
    ${CMAKE_SOURCE_DIR}/src/cephfs.pc.in
    ${CMAKE_BINARY_DIR}/src/cephfs.pc @ONLY)
endif(WITH_LIBCEPHFS)

# the src/.git_version file may be written out by make-dist; otherwise
# we pull the git version from .git
option(ENABLE_GIT_VERSION "build Ceph with git version string" ON)
if(ENABLE_GIT_VERSION)
  get_git_head_revision(GIT_REFSPEC CEPH_GIT_VER)
  git_describe(CEPH_GIT_NICE_VER_WITH_V --always)
  # remove leading 'v'
  string(SUBSTRING ${CEPH_GIT_NICE_VER_WITH_V} 1 -1 CEPH_GIT_NICE_VER)
  #if building from a source tarball via make-dist
  if(${CEPH_GIT_VER} STREQUAL "GITDIR-NOTFOUND")
    message(STATUS "Ceph/.git directory not found, parsing ${CMAKE_CURRENT_SOURCE_DIR}/.git_version for CEPH_GIT_VER and CEPH_GIT_NICE_VER")
    file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/.git_version CEPH_GIT_SHA_AND_TAG)
    list(GET CEPH_GIT_SHA_AND_TAG 0 CEPH_GIT_VER)
    list(GET CEPH_GIT_SHA_AND_TAG 1 CEPH_GIT_NICE_VER)
  endif(${CEPH_GIT_VER} STREQUAL "GITDIR-NOTFOUND")
else(ENABLE_GIT_VERSION)
  set(CEPH_GIT_VER "no_version")
  set(CEPH_GIT_NICE_VER "Development")
endif(ENABLE_GIT_VERSION)

# the src/ceph_release file is 3 lines,
#   <release number, e.g. '12' for luminous>
#   <release name, e.g. 'luminous'>
#   <release type: 'dev' for x.0.z, 'rc' or x.1.z, or 'stable' or x.2.z>
# note that the release name is semi-redundant and must match CEPH_RELEASE_*
# definitions in include/rados.h and common/ceph_strings.c.
file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/ceph_release CEPH_RELEASE_FILE)
list(GET CEPH_RELEASE_FILE 0 CEPH_RELEASE)
list(GET CEPH_RELEASE_FILE 1 CEPH_RELEASE_NAME)
list(GET CEPH_RELEASE_FILE 2 CEPH_RELEASE_TYPE)

configure_file(${CMAKE_SOURCE_DIR}/src/ceph.in
  ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph @ONLY)

# Common infrastructure
configure_file(
  ${CMAKE_SOURCE_DIR}/src/ceph_ver.h.in.cmake
  ${CMAKE_BINARY_DIR}/src/include/ceph_ver.h
  @ONLY)
configure_file(
  ${CMAKE_SOURCE_DIR}/src/ceph_release.h.in.cmake
  ${CMAKE_BINARY_DIR}/src/include/ceph_release.h
  @ONLY)

add_definitions(
  -DHAVE_CONFIG_H
  -D__CEPH__
  -D_REENTRANT
  -D_THREAD_SAFE
  -D__STDC_FORMAT_MACROS
  -D_FILE_OFFSET_BITS=64
  -DBOOST_ASIO_DISABLE_THREAD_KEYWORD_EXTENSION
  -DBOOST_ASIO_NO_TS_EXECUTORS)

if(LINUX)
  add_definitions("-D_GNU_SOURCE")
endif()

add_compile_options(
  -Wall
  -fno-strict-aliasing
  -fsigned-char)

if(NOT MSVC)
  add_compile_options(
    -Wtype-limits
    -Wignored-qualifiers
    -Wpointer-arith
    -Werror=format-security
    -Winit-self
    -Wno-unknown-pragmas)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wnon-virtual-dtor>)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wno-ignored-qualifiers>)
endif()

if (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wsign-compare>)
endif()

add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-ftemplate-depth-1024>)

# Because Boost can't be bothered to not include its own deprecated headers
add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-DBOOST_ALLOW_DEPRECATED_HEADERS>)

CHECK_CXX_COMPILER_FLAG("-Wpessimizing-move" COMPILER_SUPPORTS_PESSIMIZING_MOVE)
if(COMPILER_SUPPORTS_PESSIMIZING_MOVE)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wpessimizing-move>)
endif()
CHECK_CXX_COMPILER_FLAG("-Wredundant-move" COMPILER_SUPPORTS_REDUNDANT_MOVE)
if(COMPILER_SUPPORTS_REDUNDANT_MOVE)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wredundant-move>)
endif()
CHECK_CXX_COMPILER_FLAG("-Werror=vla" COMPILER_SUPPORTS_VLA_ERROR)
if(CMAKE_CXX_COMPILER_ID STREQUAL GNU)
  if(WIN32)
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS 10)
      message(FATAL_ERROR "C++20 support for win32 requires a minimum GCC version of 10.")
    endif()
  elseif(WITH_CRIMSON)
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS 13)
      # see https://tracker.ceph.com/issues/64375 for details
      message(FATAL_ERROR "crimson/seastar require minimum GCC version of 13 for C++20 and coroutine support")
    endif()
  else()
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS 11)
      message(FATAL_ERROR "C++20 support requires a minimum GCC version of 11.")
    endif()
  endif()
  if(MINGW)
    # The MINGW headers are missing some "const" qualifiers.
    add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-fpermissive>)
  else()
    string(APPEND CMAKE_EXE_LINKER_FLAGS " -rdynamic")
  endif()
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wstrict-null-sentinel>)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Woverloaded-virtual>)
  # cmake does not add '-pie' for executables even if
  # CMAKE_POSITION_INDEPENDENT_CODE is TRUE.
  if(EXE_LINKER_USE_PIE)
    if (NOT WITH_OSD_INSTRUMENT_FUNCTIONS AND NOT WITH_CRIMSON)
      string(APPEND CMAKE_EXE_LINKER_FLAGS " -pie")
    endif()
  endif()
elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS 16)
    message(FATAL_ERROR "C++20 support requires a minimum Clang version of 16.")
  endif()
  string(APPEND CMAKE_EXE_LINKER_FLAGS " ${CMAKE_EXE_EXPORTS_C_FLAG}")
  string(APPEND CMAKE_LINKER_FLAGS " -rdynamic -export-dynamic ${CMAKE_EXE_EXPORTS_C_FLAG}")
  string(PREPEND CMAKE_CXX_FLAGS_DEBUG "-g ")
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wno-inconsistent-missing-override>)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wno-mismatched-tags>)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wno-unused-private-field>)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wno-address-of-packed-member>)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wno-unknown-warning-option>)
  # might reach a GCC C compiler, which ignores unknown -Wno- but not -W options
  add_compile_options(
    -Wno-unused-function
    -Wno-unused-local-typedef
    -Wno-varargs
    -Wno-gnu-designator
    -Wno-missing-braces
    -Wno-parentheses)
  if(CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 18)
    add_compile_options(
    -Wno-vla-cxx-extension)
  endif()
  if(FREEBSD AND NOT CMAKE_LINKER_TYPE)
    # Need to use the GNU binutils linker to get versioning right.
    string(APPEND CMAKE_EXE_LINKER_FLAGS " -fuse-ld=/usr/local/bin/ld -Wno-unused-command-line-argument")
    string(APPEND CMAKE_SHARED_LINKER_FLAGS " -fuse-ld=/usr/local/bin/ld -Wno-unused-command-line-argument")
  endif()
  if(APPLE)
    string(APPEND CMAKE_SHARED_LINKER_FLAGS " -undefined dynamic_lookup")
  endif()
endif(CMAKE_CXX_COMPILER_ID STREQUAL GNU)

# checked per language, since the C and C++ compilers may differ
add_compile_options($<$<COMPILE_LANG_AND_ID:C,AppleClang,Clang>:-Wconditional-uninitialized>)
add_compile_options($<$<COMPILE_LANG_AND_ID:CXX,AppleClang,Clang>:-Wconditional-uninitialized>)

# --copy-dt-needed-entries is a GNU ld option; lld, Apple's ld64 and
# lld in MinGW mode reject it. Test the linker instead of the OS or
# the compiler, since clang on Linux uses GNU ld by default.
# Recheck on each configure, as the linker may have changed.
unset(HAVE_LINK_COPY_DT_NEEDED_ENTRIES CACHE)
check_linker_flag(CXX "-Wl,--copy-dt-needed-entries" HAVE_LINK_COPY_DT_NEEDED_ENTRIES)

if(WITH_CEPH_DEBUG_MUTEX)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-DCEPH_DEBUG_MUTEX>)
endif()

if(WITH_CPUTRACE)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-DWITH_CPUTRACE>)
endif()

include(CheckCCompilerFlag)
if(CMAKE_CXX_COMPILER_ID STREQUAL GNU)
    CHECK_C_COMPILER_FLAG(-fstack-protector-strong HAS_STACK_PROTECT)
    if (HAS_STACK_PROTECT)
      add_compile_options(-fstack-protector-strong)
      if(WIN32)
        add_link_options(-fstack-protector-strong)
      endif(WIN32)
    endif()
endif(CMAKE_CXX_COMPILER_ID STREQUAL GNU)

CHECK_C_COMPILER_FLAG("-D_GLIBCXX_ASSERTIONS" HAS_GLIBCXX_ASSERTIONS)
if(HAS_GLIBCXX_ASSERTIONS AND CMAKE_BUILD_TYPE STREQUAL Debug)
  add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-D_GLIBCXX_ASSERTIONS>)
endif()

foreach(lang C CXX)
  # Before Clang 21, -Og was a bare alias for -O1: no debuggability gain to
  # justify the build time. AppleClang 21 (Xcode 26.4) is LLVM 21 based too.
  if(CMAKE_${lang}_COMPILER_ID STREQUAL GNU OR
     (CMAKE_${lang}_COMPILER_ID MATCHES "Clang" AND CMAKE_${lang}_COMPILER_VERSION VERSION_GREATER_EQUAL 21))
    string(PREPEND CMAKE_${lang}_FLAGS_DEBUG "-Og ")
  endif()
endforeach()

# add BLAKE3 before we clobber CMAKE_ASM_COMPILER
add_subdirectory(BLAKE3/c EXCLUDE_FROM_ALL)

include(SIMDExt)
if(HAVE_INTEL)
  if(APPLE)
    set(object_format "macho64")
  else()
    set(object_format "elf64")
  endif()
  set(CMAKE_ASM_FLAGS "-f ${object_format}")
  set(CMAKE_ASM_COMPILER ${PROJECT_SOURCE_DIR}/src/nasm-wrapper)
  if(NOT WIN32)
    # The native tools might be located even when cross compiling, which
    # might not work in this case (especially when targeting Windows).
    include(CheckNasm)
    check_nasm_support(${object_format}
      HAVE_NASM_X64
      HAVE_NASM_X64_AVX2
      HAVE_NASM_X64_AVX512
      HAVE_NASM_X64_AVX512_VPCLMUL)
  endif()
endif()

# Set WITH_EC_ISA_PLUGIN early so it's available when processing common/options
# This must be set before add_subdirectory(common) is called
if(HAVE_NASM_X64_AVX2 OR HAVE_ARMV8_SIMD OR HAS_ALTIVEC OR HAVE_RISCV_RVV OR HAVE_S390X)
  set(WITH_EC_ISA_PLUGIN TRUE CACHE BOOL "")
endif()

# require c++23
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_C_STANDARD 11)
# we use `asm()` to inline assembly, so enable the GNU extension
set(CMAKE_C_EXTENSIONS ON)
set(C_STANDARD_REQUIRED ON)

include(CheckCXXSourceCompiles)
CHECK_CXX_SOURCE_COMPILES("
#include <map>
using Map = std::map<int, int>;
int main() {
  Map m;
  m.merge(Map{});
}
" HAVE_STDLIB_MAP_SPLICING)

## Handle diagnostics color if compiler supports them.
CHECK_C_COMPILER_FLAG("-fdiagnostics-color=always"
  COMPILER_SUPPORTS_DIAGNOSTICS_COLOR)

set(DIAGNOSTICS_COLOR "auto"
  CACHE STRING "Used if the C/C++ compiler supports the -fdiagnostics-color option. May have one of three values -- 'auto' (default), 'always', or 'never'. If set to 'always' and the compiler supports the option, 'make [...] | less -R' will make visible diagnostics colorization of compiler output.")

if(COMPILER_SUPPORTS_DIAGNOSTICS_COLOR)
  add_compile_options(
    "$<$<COMPILE_LANGUAGE:C>:-fdiagnostics-color=${DIAGNOSTICS_COLOR}>"
    "$<$<COMPILE_LANGUAGE:CXX>:-fdiagnostics-color=${DIAGNOSTICS_COLOR}>")
endif()

if(MINGW)
  # Fedora and RHEL set CMAKE_DL_LIBS on MINGW, which we must un-set here.
  # Details at https://bugzilla.redhat.com/show_bug.cgi?id=2127529
  set(CMAKE_DL_LIBS "")
endif()

set(EXTRALIBS ${CMAKE_DL_LIBS})
if(HAVE_POSIX_TIMERS)
  list(APPEND EXTRALIBS ${RT_LIBRARY})
endif()
if(LINUX OR APPLE)
  set(LIB_RESOLV resolv)
  list(APPEND EXTRALIBS ${LIB_RESOLV})
endif()

option(ENABLE_COVERAGE "Coverage is enabled" OFF)
if(${ENABLE_COVERAGE})
  find_program(HAVE_GCOV gcov
    REQUIRED)
  add_compile_options(
    --coverage
    -O0)
  add_link_options(
    --coverage
  )
  list(APPEND EXTRALIBS gcov)
endif(${ENABLE_COVERAGE})

if(WITH_TESTS)
  set(GCOV_PREFIX_STRIP 4)
  configure_file(${CMAKE_SOURCE_DIR}/src/ceph-coverage.in
    ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph-coverage @ONLY)
  configure_file(${CMAKE_SOURCE_DIR}/src/ceph-debugpack.in
    ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph-debugpack @ONLY)
endif()

option(WITH_OCF "build OCF-compliant cluster resource agent" OFF)
if(WITH_OCF)
  add_subdirectory(ocf)
endif()

option(WITH_CEPHFS_JAVA "build libcephfs Java bindings" OFF)
if(WITH_CEPHFS_JAVA)
  add_subdirectory(java)
endif()

if (WITH_BLKIN)
  add_subdirectory(blkin/blkin-lib)
endif(WITH_BLKIN)

## breakpad
if(WITH_BREAKPAD)
  include(FindMake)
  find_make("MAKE_EXECUTABLE" "make_cmd")

  set(breakpad_SOURCE_DIR ${CMAKE_SOURCE_DIR}/src/breakpad)
  set(lss_SOURCE_DIR ${CMAKE_SOURCE_DIR}/src/lss)

  ExternalProject_Add(
    breakpad_project
    SOURCE_DIR "${breakpad_SOURCE_DIR}"
    PATCH_COMMAND ${CMAKE_COMMAND} -E create_symlink ${lss_SOURCE_DIR} ${breakpad_SOURCE_DIR}/src/third_party/lss
    # the minidump processor is used when processing the minidump, we only
    # use the breakpad's client for generating the minidump at this moment.
    #
    # also cancel the -Werror used by breakpad, as new compilers are more
    # picky, and might fail the build because of warnings.
    CONFIGURE_COMMAND ${breakpad_SOURCE_DIR}/configure --disable-processor --disable-tools --prefix=<INSTALL_DIR>
            "CC=${CMAKE_C_COMPILER}"
            "CFLAGS=${CMAKE_C_FLAGS} -fPIC"
            "CXX=${CMAKE_CXX_COMPILER}"
            "CXXFLAGS=${CMAKE_CXX_FLAGS} -fPIC -Wno-error"
    BUILD_COMMAND ${make_cmd}
    # Install this library to ensure headers are included with proper prefixed paths
    # (e.g., "breakpad/client/linux/handler/minidump_descriptor.h") rather than
    # unprefixed paths (e.g., "client/linux/handler/minidump_descriptor.h").
    # Prefixed paths make the library dependency explicit and avoid ambiguity.
    #
    # Note: DESTDIR is unset to prevent Debian packaging from overriding install
    # paths, which would break header/library discovery during build. This is safe
    # since breakpad artifacts are not redistributed in the final package.
    INSTALL_COMMAND ${CMAKE_COMMAND} -E env --unset=DESTDIR ${make_cmd} install
    UPDATE_DISCONNECTED ON
    BUILD_BYPRODUCTS "<INSTALL_DIR>/lib/libbreakpad_client.a")

  ExternalProject_Get_Property(breakpad_project INSTALL_DIR)
  # create the directory so cmake won't complain when looking at the imported
  # target
  file(MAKE_DIRECTORY ${INSTALL_DIR}/include/breakpad)

  add_library(Breakpad::client STATIC IMPORTED GLOBAL)
  add_dependencies(Breakpad::client breakpad_project)
  set_target_properties(Breakpad::client PROPERTIES
    # unfortunately, breakpad's public headers use internal include paths
    # (e.g., "client/linux/..." rather than the installed include path
    # (e.g., "breakpad/client/linux/..."), because the library's source
    # structure differs between build time and install time. so we have to
    # add ${INSTALL_DIR}/include/breakpad as well.
    INTERFACE_INCLUDE_DIRECTORIES "${INSTALL_DIR}/include;${INSTALL_DIR}/include/breakpad"
    IMPORTED_LINK_INTERFACE_LANGUAGES "CXX"
    IMPORTED_LOCATION "${INSTALL_DIR}/lib/libbreakpad_client.a")

  # for header-only library
  add_library(Breakpad::breakpad INTERFACE IMPORTED GLOBAL)
  add_dependencies(Breakpad::breakpad breakpad_project)
  set_target_properties(Breakpad::breakpad PROPERTIES
    INTERFACE_INCLUDE_DIRECTORIES "${INSTALL_DIR}/include"
    IMPORTED_LINK_INTERFACE_LANGUAGES "CXX")
endif(WITH_BREAKPAD)

if(WITH_JAEGER)
  include(BuildOpentelemetry)
  build_opentelemetry()
  add_library(jaeger_base INTERFACE)
  add_dependencies(jaeger_base opentelemetry-cpp)
  target_link_libraries(jaeger_base INTERFACE libopentelemetry)
endif()

set(mds_files)
list(APPEND mds_files
  mds/MDSMap.cc
  mds/MDSAuthCaps.cc
  mds/FSMap.cc
  mds/FSMapUser.cc
  mds/inode_backtrace.cc
  mds/mdstypes.cc
  mds/flock.cc
  mds/cephfs_features.cc)

add_subdirectory(json_spirit)

include_directories(SYSTEM "${CMAKE_SOURCE_DIR}/src/xxHash")

# use the rapidjson headers from s3select's submodule
if(NOT TARGET RapidJSON::RapidJSON)
  add_library(RapidJSON::RapidJSON INTERFACE IMPORTED)
  set_target_properties(RapidJSON::RapidJSON PROPERTIES
    INTERFACE_INCLUDE_DIRECTORIES "${CMAKE_CURRENT_SOURCE_DIR}/s3select/rapidjson/include")
endif()

option(WITH_FMT_HEADER_ONLY "use header-only version of fmt library" OFF)
option(WITH_SYSTEM_FMT "build against system fmt" OFF)
if(WITH_SYSTEM_FMT)
  find_package(fmt 8.1.1...11.1.4 REQUIRED)
endif()
if (WITH_FMT_HEADER_ONLY)
  message(STATUS "Using fmt header-only.")
  set(FMT_LIB fmt::fmt-header-only)
else()
  message(STATUS "Linking to fmt library.")
  set(FMT_LIB fmt::fmt)
endif()
if(fmt_FOUND)
  message(STATUS "Building with system fmt.")
else()
  message(STATUS "Building fmt as submodule")
  set(old_BUILD_SHARED_LIBS ${BUILD_SHARED_LIBS})
  set(BUILD_SHARED_LIBS FALSE)
  set(FMT_INSTALL OFF)
  add_subdirectory(fmt)
  set(BUILD_SHARED_LIBS ${old_BUILD_SHARED_LIBS})
  unset(old_BUILD_SHARED_LIBS)
  include_directories(SYSTEM "${CMAKE_SOURCE_DIR}/src/fmt/include")
  get_target_property(FMT_VERSION fmt VERSION)
  set(fmt_VERSION "${FMT_VERSION}")
endif()

add_library(ceph-json-headers INTERFACE)
target_link_libraries(ceph-json-headers INTERFACE
  glaze::glaze
  ${FMT_LIB})

# in osd/PeeringState.h, the number of elements in PeeringState::Active::reactions
# now exceeds the default value of BOOST_MPL_LIMIT_LIST_SIZE, which is 20, so we
# override it. The limit must be a multiple of 10, and
# BOOST_MPL_CFG_NO_PREPROCESSED_HEADERS forces the preprocessor to regenerate the
# mpl::list machinery for the requested size. see
# https://www.boost.org/doc/libs/1_74_0/libs/mpl/doc/refmanual/limit-list-size.html
# link with this library, if your code includes osd/PeeringState.h (indirectly)
add_library(Boost::MPL INTERFACE IMPORTED)
set_target_properties(Boost::MPL PROPERTIES
  INTERFACE_COMPILE_DEFINITIONS
    "BOOST_MPL_CFG_NO_PREPROCESSED_HEADERS;BOOST_MPL_LIMIT_LIST_SIZE=40")

if(WITH_CRIMSON)
  find_package(c-ares 1.13.0 QUIET)
  if(NOT c-ares_FOUND)
    message(STATUS "Could not find c-ares, will build it")
    include(Buildc-ares)
    build_c_ares()
  endif()
  macro(find_package name)
    if(NOT TARGET ${name})
      _find_package(${ARGV})
    endif()
  endmacro ()
  set(Seastar_API_LEVEL "10" CACHE STRING "" FORCE)
  set(Seastar_IO_URING ${HAVE_LIBURING} CACHE BOOL "" FORCE)
  set(Seastar_DEPRECATED_OSTREAM_FORMATTERS OFF CACHE BOOL "" FORCE)
  if(WITH_ASAN)
    set(Seastar_SANITIZE "ON" CACHE STRING "" FORCE)
  else()
    set(Seastar_SANITIZE "OFF" CACHE STRING "" FORCE)
  endif()
  if(Seastar_DPDK)
    if(WITH_CRIMSON_SPDK OR WITH_SPDK)
      message(FATAL_ERROR "Seastar_DPDK cannot be enabled together with SPDK: "
        "SPDK links its own bundled DPDK. "
        "Set WITH_CRIMSON_SPDK=OFF and WITH_SPDK=OFF")
    endif()
    find_package(DPDK REQUIRED)
  endif()
  set(old_BUILD_SHARED_LIBS ${BUILD_SHARED_LIBS})
  if(NOT CMAKE_BUILD_TYPE STREQUAL "Debug")
    # - Debug: shared seastar for faster development iteration
    #   shared seastar is allowed for faster linking and smaller executables during
    #   development.
    #   Note: shared seastar won't be packaged, so this is for developers only
    # - RelWithDebInfo/Release/MinSizeRel: static seastar for production packages
    #   This ensures packages don't depend on libseastar.so, and avoids the performance penalty
    #   of calling functions in shared library.
    set(BUILD_SHARED_LIBS FALSE)
  endif()
  add_subdirectory(seastar)
  set(BUILD_SHARED_LIBS ${old_BUILD_SHARED_LIBS})
  unset(old_BUILD_SHARED_LIBS)

  # create the directory so cmake won't complain when looking at the imported
  # target: Seastar exports this directory created at build-time
  file(MAKE_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/seastar/gen/include")
  file(MAKE_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/seastar/gen/src")
  target_compile_options(seastar
  PUBLIC
    # required by any target that links to seastar
    "$<$<COMPILE_LANGUAGE:CXX>:-Wno-non-virtual-dtor>"
  PRIVATE
    "-DSEASTAR_NO_EXCEPTION_HACK"
    "-Wno-error"
    "-Wno-sign-compare"
    "-Wno-attributes"
    "-Wno-pessimizing-move"
    "$<$<CXX_COMPILER_ID:Clang>:-Wno-conditional-uninitialized>"
    "-Wno-address-of-packed-member")
  if(WITH_ASAN)
    # As built here (RelWithDebInfo) seastar keeps its own allocator, which
    # ASan calls via dlsym before init, crashing every test before main().
    target_compile_definitions(seastar PUBLIC SEASTAR_DEFAULT_ALLOCATOR)
  endif()
  if(CRIMSON_OPT_COMPILE_OPTIONS)
    target_compile_options(seastar PRIVATE ${CRIMSON_OPT_COMPILE_OPTIONS})
  endif()
  if(CRIMSON_OPT_LINK_OPTIONS)
    get_target_property(_seastar_type seastar TYPE)
    if(_seastar_type STREQUAL "SHARED_LIBRARY")
      target_link_options(seastar PRIVATE ${CRIMSON_OPT_LINK_OPTIONS})
    endif()
    unset(_seastar_type)
  endif()
  add_subdirectory(crimson)
  add_dependencies(crimson-osd erasure_code)
endif()

include(CheckTypeSize)
set(CMAKE_EXTRA_INCLUDE_FILES "sys/time.h")
CHECK_TYPE_SIZE(suseconds_t SUSECONDS_T)
unset(CMAKE_EXTRA_INCLUDE_FILES)

set(libcommon_files
  ${CMAKE_BINARY_DIR}/src/include/ceph_ver.h
  ceph_ver.c
  global/global_context.cc
  include/invoke_date.cc
  include/object.cc
  include/client_t.cc
  include/errorcode32.cc
  include/shard_id.cc
  include/types.cc
  include/utime.cc
  include/uuid.cc
  common/error_code.cc
  common/frag.cc
  common/tracer.cc
  log/Log.cc
  mon/MonCap.cc
  mon/MonClient.cc
  mon/MonMap.cc
  mon/MonSub.cc
  mon/error_code.cc
  mgr/DaemonHealthMetric.cc
  mgr/MgrClient.cc
  mon/MgrMap.cc
  mon/PGMap.cc
  mgr/ServiceMap.cc
  osd/ECMsgTypes.cc
  osd/HitSet.cc
  osd/OSDMap.cc
  osd/OSDMapMapping.cc
  osd/osd_types.cc
  osd/error_code.cc
  osd/PGPeeringEvent.cc
  osd/OpRequest.cc
  osd/ClassHandler.cc
  osd/osd_op_util.cc
  osd/osd_types.cc
  osdc/Striper.cc
  osdc/Objecter.cc
  osdc/crimson_core_route/session_routes.cc
  osdc/error_code.cc
  osdc/SplitOp.cc
  librbd/Features.cc
  librbd/io/IoOperations.cc
  ${mds_files})

set_source_files_properties(ceph_ver.c
  APPEND PROPERTY OBJECT_DEPENDS ${CMAKE_BINARY_DIR}/src/include/ceph_ver.h)
add_library(common-objs OBJECT ${libcommon_files})
target_link_libraries(common-objs
  PUBLIC legacy-option-headers
  PRIVATE ceph-json-headers)

if(WITH_JAEGER)
  add_dependencies(common-objs jaeger_base)
  target_link_libraries(common-objs PUBLIC jaeger_base)
endif()

# GCC can't honor xxHash's always_inline hints at -Og (xxHash issue 943).
add_library(xxhash_objs OBJECT xxHash/xxhash.c)
target_compile_definitions(xxhash_objs PRIVATE
  $<$<CONFIG:Debug>:XXH_NO_INLINE_HINTS=1>)

CHECK_C_COMPILER_FLAG("-fvar-tracking-assignments" HAS_VTA)
add_subdirectory(auth)
add_subdirectory(common)

# tracer.h is a public src/ header (included by Message.h and others) that
# unconditionally includes opentelemetry headers.  Attach the otel include
# dirs to legacy-option-headers — linked by every target in the tree — so
# any TU that transitively pulls in tracer.h can find those headers without
# each individual target needing to know about jaeger_base.
if(WITH_JAEGER)
  target_include_directories(legacy-option-headers SYSTEM INTERFACE
    $<TARGET_PROPERTY:libopentelemetry,INTERFACE_INCLUDE_DIRECTORIES>)
endif()

add_subdirectory(crush)
add_subdirectory(msg)
add_subdirectory(arch)
add_subdirectory(extblkdev)

set(ceph_common_objs
  $<TARGET_OBJECTS:common-auth-objs>
  $<TARGET_OBJECTS:common-common-objs>
  $<TARGET_OBJECTS:common-options-objs>
  $<TARGET_OBJECTS:common-msg-objs>
  $<TARGET_OBJECTS:common_buffer_obj>
  $<TARGET_OBJECTS:common_texttable_obj>
  $<TARGET_OBJECTS:compressor_objs>
  $<TARGET_OBJECTS:common-objs>
  $<TARGET_OBJECTS:common_mountcephfs_objs>
  $<TARGET_OBJECTS:xxhash_objs>
  $<TARGET_OBJECTS:crush_objs>
  $<TARGET_OBJECTS:json_spirit>
  $<TARGET_OBJECTS:erasure_code>)
set(ceph_common_deps
  common_utf8 extblkdev arch crc32
  ceph-json
  ${LIB_RESOLV}
  Boost::thread
  Boost::context
  Boost::random
  Boost::program_options
  Boost::date_time
  Boost::iostreams
  ${FMT_LIB}
  ${BLKID_LIBRARIES}
  ${Backtrace_LIBRARIES}
  ${BLKIN_LIBRARIES}
  ${CRYPTO_LIBS}
  ${GSSAPI_LIBRARIES}
  ${CMAKE_THREAD_LIBS_INIT}
  ${CMAKE_DL_LIBS})
if(HAVE_UDEV)
  list(APPEND ceph_common_deps ${UDEV_LIBRARIES})
endif()

if(HAVE_VERBS)
  list(APPEND ceph_common_deps IBVerbs::verbs)
endif()

if(HAVE_RDMACM)
  list(APPEND ceph_common_deps RDMA::RDMAcm)
endif()

if(NOT WITH_SYSTEM_BOOST)
  list(APPEND ceph_common_deps ${ZLIB_LIBRARIES})
endif()

if(WITH_DPDK)
  list(APPEND ceph_common_deps common_async_dpdk)
endif()

if(WITH_JAEGER)
  list(APPEND ceph_common_deps jaeger_base)
endif()

if(WIN32)
  list(APPEND ceph_common_deps ws2_32 mswsock iphlpapi bcrypt)
  list(APPEND ceph_common_deps dlfcn_win32)
endif()

if(WITH_BREAKPAD)
  list(APPEND ceph_common_deps Breakpad::client)
endif()

add_library(common STATIC ${ceph_common_objs})
target_link_libraries(common
  ${ceph_common_deps}
  legacy-option-headers)
if(WITH_JAEGER)
  add_dependencies(common jaeger_base)
endif()

if (WIN32)
  # Statically building ceph-common on Windows fails. We're temporarily
  # reverting this: 22fefb2338cfc4fcb03ece3cbf77aa964a7f17f2
  add_library(ceph-common SHARED ${ceph_common_objs})
else()
  add_library(ceph-common ${CEPH_SHARED} ${ceph_common_objs})
endif()

target_link_libraries(ceph-common ${ceph_common_deps})
if(ENABLE_COVERAGE)
  target_link_libraries(ceph-common gcov)
endif(ENABLE_COVERAGE)

target_link_libraries(ceph-common legacy-option-headers)

if(WITH_JAEGER)
  add_dependencies(ceph-common jaeger_base)
endif()

if(WITH_BREAKPAD)
add_dependencies(ceph-common breakpad_project)
endif()

# appease dpkg-shlibdeps
set_target_properties(ceph-common PROPERTIES
  SOVERSION 2
  SKIP_RPATH TRUE)
if(NOT APPLE AND NOT FREEBSD AND NOT WIN32)
  # Apple uses Mach-O, not ELF. so this option does not apply to APPLE.
  #
  # prefer the local symbol definitions when binding references to global
  # symbols. otherwise we could reference the symbols defined by the application
  # with the same name, instead of using the one defined in libceph-common.
  # in other words, we require libceph-common to use local symbols, even if redefined
  # in application".
  set_property(
    TARGET ceph-common
    APPEND APPEND_STRING
    PROPERTY LINK_FLAGS "-Wl,-Bsymbolic -Wl,-Bsymbolic-functions")
endif()

if(MINGW)
  install(
    TARGETS ceph-common
    RUNTIME
    DESTINATION ${CEPH_INSTALL_PKGLIBDIR})
else()
  install(
    TARGETS ceph-common
    LIBRARY
    DESTINATION ${CEPH_INSTALL_PKGLIBDIR}
    NAMELINK_SKIP)
endif()

if(${WITH_LTTNG})
  add_subdirectory(tracing)
  add_dependencies(common-objs oprequest-tp)
endif(${WITH_LTTNG})

add_subdirectory(global)

# RGW also support Lua scripting
if(WITH_CEPHFS OR WITH_RADOSGW)
  find_package(Lua 5.3 REQUIRED)
endif()

# rados object classes
add_subdirectory(cls)

# RADOS client/library
add_subdirectory(osdc)

# heal_profiler
add_subdirectory(perfglue)

add_library(rados_snap_set_diff_obj OBJECT librados/snap_set_diff.cc)
target_link_libraries(rados_snap_set_diff_obj
  PRIVATE legacy-option-headers)

option(WITH_LIBRADOSSTRIPER "build with libradosstriper support" ON)

add_subdirectory(include)
add_subdirectory(librados)
add_subdirectory(neorados)

if(WITH_LIBRADOSSTRIPER)
  add_subdirectory(libradosstriper)
endif()

# make rocksdb statically

if(NOT WITH_SYSTEM_ROCKSDB)
  include(BuildRocksDB)
  build_rocksdb()
endif(NOT WITH_SYSTEM_ROCKSDB)

if(WITH_MGR)
  add_subdirectory(mgr)
  add_subdirectory(exporter)
endif()

set(librados_config_srcs
  librados-config.cc)
add_executable(librados-config ${librados_config_srcs})
target_link_libraries(librados-config librados Boost::program_options)

install(TARGETS librados-config DESTINATION bin)

# virtualenv base directory for ceph-disk and ceph-detect-init
set(CEPH_BUILD_VIRTUALENV $ENV{TMPDIR})
if(NOT CEPH_BUILD_VIRTUALENV)
  set(CEPH_BUILD_VIRTUALENV ${CMAKE_BINARY_DIR})
endif()

option(WITH_CEPHADM "Flag to determine if cephadm should be built" ON)
option(WITH_PYPKG "Build using PEP517 & PEP518 packaging when possible" OFF)

if(NOT WIN32)
add_subdirectory(pybind)
add_subdirectory(ceph-volume)
add_subdirectory(ceph-node-proxy)
add_subdirectory(python-common)
  if(WITH_CEPHADM)
    add_subdirectory(cephadm)
  endif()
endif(NOT WIN32)

# Monitor
add_subdirectory(mon)
set(ceph_mon_srcs
  ceph_mon.cc)
add_executable(ceph-mon ${ceph_mon_srcs}
  $<TARGET_OBJECTS:common_texttable_obj>)
add_dependencies(ceph-mon erasure_code_plugins)
target_link_libraries(ceph-mon mon os global-static ceph-common
  ${ALLOC_LIBS}
  ${EXTRALIBS}
  ${CMAKE_DL_LIBS}
  ${GSSAPI_LIBRARIES})
install(TARGETS ceph-mon DESTINATION bin)

# OSD/ObjectStore

include(TestBigEndian)
test_big_endian(CEPH_BIG_ENDIAN)
if(NOT CEPH_BIG_ENDIAN)
  set(CEPH_LITTLE_ENDIAN 1)
endif()

add_subdirectory(kv)
add_subdirectory(os)

if(NOT WIN32)
add_subdirectory(blk)
add_subdirectory(osd)

set(ceph_osd_srcs
  # Link the Object Class API implementation directly as intermediary
  # static library (like libosd.a) nullifies the effect of `-rdynamic`.
  osd/objclass.cc
  objclass/class_api.cc
  ceph_osd.cc)

add_executable(ceph-osd ${ceph_osd_srcs})
set_target_properties(ceph-osd PROPERTIES
  JOB_POOL_LINK heavy_link_job_pool)
add_dependencies(ceph-osd erasure_code_plugins extblkdev_plugins)
target_link_libraries(ceph-osd osd os global-static common
  ${ALLOC_LIBS}
  ${BLKID_LIBRARIES})
if(WITH_FUSE)
  target_link_libraries(ceph-osd FUSE::FUSE)
endif()
set_target_properties(ceph-osd PROPERTIES
  POSITION_INDEPENDENT_CODE ${EXE_LINKER_USE_PIE}
  INSTALL_RPATH "")
install(TARGETS ceph-osd DESTINATION bin)

endif(NOT WIN32)

if (WITH_CEPHFS)
  add_subdirectory(mds)
  set(ceph_mds_srcs
    ceph_mds.cc)
  add_executable(ceph-mds ${ceph_mds_srcs})
  target_link_libraries(ceph-mds mds ${CMAKE_DL_LIBS} global-static ceph-common
    Boost::thread
    ${ALLOC_LIBS})
  install(TARGETS ceph-mds DESTINATION bin)
endif()

add_subdirectory(erasure-code)

# Support/Tools
if(WITH_TESTS)
  option(WITH_SYSTEM_GTEST "require and build with system gtest and gmock" OFF)
  if(WITH_SYSTEM_GTEST)
    find_package(GTest 1.13.0 REQUIRED)
    find_package(GMock REQUIRED)
  else()
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    add_subdirectory(googletest)
    add_library(GMock::GMock ALIAS gmock)
    add_library(GMock::Main ALIAS gmock_main)
    target_include_directories(gmock INTERFACE
      $<TARGET_PROPERTY:gtest,INTERFACE_INCLUDE_DIRECTORIES>)
    target_include_directories(gmock_main INTERFACE
      $<TARGET_PROPERTY:gtest,INTERFACE_INCLUDE_DIRECTORIES>)
    if(NOT COMPILER_IGNORES_DEPRECATED_DECL_IN_SYSTEM_HEADERS)
      # See https://github.com/llvm/llvm-project/issues/76515
      target_compile_options(gtest
        PRIVATE "-Wno-deprecated-declarations")
    endif()
    add_library(GTest::GTest ALIAS gtest)
    add_library(GTest::Main ALIAS gtest_main)
  endif()
endif(WITH_TESTS)

# dmClock (after gmock)
option(WITH_DMCLOCK_TESTS
  "enable the build of dmclock-tests and dmclock-data-struct tests binaries"
  OFF)
if(WITH_TESTS AND WITH_DMCLOCK_TESTS)
  # note: add_test is not being called, so dmclock tests aren't part
  # of ceph tests
  set(dmclock_TEST ON CACHE BOOL "" FORCE)
endif()
add_subdirectory(dmclock)

add_subdirectory(compressor)

add_subdirectory(tools)

if(WITH_TESTS)
  add_subdirectory(test)
endif()

if(WITH_TESTS)
  install(PROGRAMS
    ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph-debugpack
    ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph-coverage
    DESTINATION bin)
endif()

install(PROGRAMS
  ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph
  ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph-post-file
  ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/ceph-crash
  ceph-run
  ceph-clsinfo
  DESTINATION bin)
install(PROGRAMS
  ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/init-ceph
  DESTINATION ${CMAKE_INSTALL_SYSCONFDIR}/init.d
  RENAME ceph)

install(FILES
  ${CMAKE_SOURCE_DIR}/share/id_rsa_drop.ceph.com
  ${CMAKE_SOURCE_DIR}/share/id_rsa_drop.ceph.com.pub
  ${CMAKE_SOURCE_DIR}/share/known_hosts_drop.ceph.com
  DESTINATION ${CMAKE_INSTALL_DATADIR}/ceph)

install(PROGRAMS
  ceph_common.sh
  ceph-osd-prestart.sh
  block-device-health
  DESTINATION ${CMAKE_INSTALL_LIBEXECDIR}/ceph)

install(PROGRAMS
  ceph-create-keys
  DESTINATION sbin)

add_subdirectory(bash_completion)

if(WITH_LIBCEPHFS OR WITH_FUSE)
  add_subdirectory(client)
endif()

if(WITH_LIBCEPHFS)
  set(libcephfs_srcs libcephfs.cc)
  add_library(cephfs ${CEPH_SHARED} ${libcephfs_srcs})
  target_link_libraries(cephfs PRIVATE client ceph-common
    ${CRYPTO_LIBS} ${EXTRALIBS})
  if(ENABLE_SHARED)
    set(libcephfs_version 2.0.0)
    set(libcephfs_soversion 2)
    set_target_properties(cephfs PROPERTIES
      OUTPUT_NAME cephfs
      VERSION ${libcephfs_version}
      SOVERSION ${libcephfs_soversion})
    if(NOT APPLE AND NOT
        (WIN32 AND CMAKE_CXX_COMPILER_ID STREQUAL Clang))
      foreach(name ceph-common client osdc)
        set_property(TARGET cephfs APPEND_STRING PROPERTY
          LINK_FLAGS " -Wl,--exclude-libs,lib${name}.a")
      endforeach()
    endif()
  endif(ENABLE_SHARED)
  install(TARGETS cephfs DESTINATION ${CMAKE_INSTALL_LIBDIR})
  install(DIRECTORY
    "include/cephfs"
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  install(FILES
    ${CMAKE_BINARY_DIR}/src/cephfs.pc
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig)
  set(ceph_syn_srcs
    ceph_syn.cc
    client/SyntheticClient.cc)
  add_executable(ceph-syn ${ceph_syn_srcs})
  target_link_libraries(ceph-syn client global-static ceph-common)
  install(TARGETS ceph-syn DESTINATION bin)
  if(LINUX)
    add_subdirectory(mount)
  endif()
  add_subdirectory(libcephfs_proxy)
endif(WITH_LIBCEPHFS)

if(WITH_LIBCEPHSQLITE)
  set(cephsqlite_srcs libcephsqlite.cc SimpleRADOSStriper.cc)
  add_library(cephsqlite ${CEPH_SHARED} ${cephsqlite_srcs})
  target_link_libraries(cephsqlite PRIVATE cls_lock_client librados ceph-common SQLite3::SQLite3 ${EXTRALIBS})
  set_target_properties(cephsqlite PROPERTIES
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON)
  if(NOT APPLE AND NOT WIN32)
    set_property(TARGET cephsqlite APPEND_STRING PROPERTY
      LINK_FLAGS " -Wl,--exclude-libs,ALL")
  endif()
  install(TARGETS cephsqlite DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif(WITH_LIBCEPHSQLITE)

if(WITH_FUSE)
  set(ceph_fuse_srcs
    ceph_fuse.cc
    client/fuse_ll.cc)
  add_executable(ceph-fuse ${ceph_fuse_srcs})
  target_link_libraries(ceph-fuse FUSE::FUSE
    ${GSSAPI_LIBRARIES} client ceph-common global-static ${EXTRALIBS})
  set_target_properties(ceph-fuse PROPERTIES
    POSITION_INDEPENDENT_CODE ${EXE_LINKER_USE_PIE})
  install(TARGETS ceph-fuse DESTINATION bin)
  install(PROGRAMS mount.fuse.ceph DESTINATION ${CMAKE_INSTALL_SBINDIR})
endif(WITH_FUSE)

# NVMEOF GATEWAY MONITOR CLIENT
option(WITH_NVMEOF_GATEWAY_MONITOR_CLIENT "build nvmeof gateway monitor client" ON)

if(WITH_NVMEOF_GATEWAY_MONITOR_CLIENT)

  if(_otel_bundled_grpc)
    # OpenTelemetry was built with its own bundled gRPC and protobuf
    # (set by build_opentelemetry() when no system gRPC was found).
    # Re-use those targets directly to avoid linking two incompatible versions
    # of protobuf/gRPC into the same executable.
    message(STATUS "nvmeof: using bundled gRPC/protobuf from OpenTelemetry build")
    set(_GRPC_GRPCPP gRPC::grpc++)
    set(_PROTOBUF_PROTOC $<TARGET_FILE:protobuf::protoc>)
    if(CMAKE_CROSSCOMPILING)
      find_program(_GRPC_CPP_PLUGIN_EXECUTABLE grpc_cpp_plugin REQUIRED)
    else()
      set(_GRPC_CPP_PLUGIN_EXECUTABLE $<TARGET_FILE:gRPC::grpc_cpp_plugin>)
    endif()
    # Bundled gRPC always uses absl.
    set(_HAVE_ABSEIL OFF)
  else()
    # Prefer config mode so gRPC sees protobuf's full target set
    # (incl. upb); fall back to module mode.
    find_package(Protobuf CONFIG QUIET)
    if(NOT Protobuf_FOUND)
      find_package(Protobuf MODULE REQUIRED)
    endif()

    if(CMAKE_CROSSCOMPILING)
      find_program(_PROTOBUF_PROTOC protoc REQUIRED)
    else()
      set(_PROTOBUF_PROTOC $<TARGET_FILE:protobuf::protoc>)
    endif()

    # Find gRPC - try cmake config first (gRPC >= 1.50 and RHEL/Rocky packages),
    # fall back to pkg-config for distros without cmake config files (e.g. Ubuntu 22.04).
    find_package(gRPC CONFIG QUIET)
    if(gRPC_FOUND)
      message(STATUS "nvmeof: using system gRPC ${gRPC_VERSION}")
      set(_GRPC_GRPCPP gRPC::grpc++)
      if(CMAKE_CROSSCOMPILING)
        find_program(_GRPC_CPP_PLUGIN_EXECUTABLE grpc_cpp_plugin REQUIRED)
      else()
        set(_GRPC_CPP_PLUGIN_EXECUTABLE $<TARGET_FILE:gRPC::grpc_cpp_plugin>)
      endif()
      # Modern gRPC links system absl; HAVE_ABSEIL makes opentelemetry-cpp do the
      # same so their two absl inline namespaces don't collide in shared TUs.
      set(_HAVE_ABSEIL ON)
    else()
      find_package(PkgConfig REQUIRED)
      pkg_check_modules(GRPCPP REQUIRED IMPORTED_TARGET grpc++)
      message(STATUS "nvmeof: using system gRPC ${GRPCPP_VERSION} (via pkg-config)")
      set(_GRPC_GRPCPP PkgConfig::GRPCPP)
      find_program(_GRPC_CPP_PLUGIN_EXECUTABLE grpc_cpp_plugin REQUIRED)
      # Older gRPC (e.g. Jammy's 1.30.2) uses bundled absl; libabsl-dev not required.
      set(_HAVE_ABSEIL OFF)
      # grpc++.pc omits protobuf from Requires; add it so PkgConfig::GRPCPP
      # carries the same transitive dependency as the cmake-config gRPC::grpc++.
      target_link_libraries(PkgConfig::GRPCPP INTERFACE protobuf::libprotobuf)
    endif()
  endif()

  set(_REFLECTION grpc++_reflection)

  # Gateway Proto file
  get_filename_component(nvmeof_gateway_proto "nvmeof/gateway/control/proto/gateway.proto" ABSOLUTE)
  get_filename_component(nvmeof_gateway_proto_path "${nvmeof_gateway_proto}" PATH)

  # Generated sources
  set(nvmeof_gateway_proto_srcs "${CMAKE_CURRENT_BINARY_DIR}/gateway.pb.cc")
  set(nvmeof_gateway_proto_hdrs "${CMAKE_CURRENT_BINARY_DIR}/gateway.pb.h")
  set(nvmeof_gateway_grpc_srcs "${CMAKE_CURRENT_BINARY_DIR}/gateway.grpc.pb.cc")
  set(nvmeof_gateway_grpc_hdrs "${CMAKE_CURRENT_BINARY_DIR}/gateway.grpc.pb.h")

  add_custom_command(
        OUTPUT "${nvmeof_gateway_proto_srcs}" "${nvmeof_gateway_proto_hdrs}" "${nvmeof_gateway_grpc_srcs}" "${nvmeof_gateway_grpc_hdrs}"
        COMMAND ${_PROTOBUF_PROTOC}
        ARGS --grpc_out "${CMAKE_CURRENT_BINARY_DIR}"
          --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
          -I "${nvmeof_gateway_proto_path}"
          --experimental_allow_proto3_optional
          --plugin=protoc-gen-grpc="${_GRPC_CPP_PLUGIN_EXECUTABLE}"
          "${nvmeof_gateway_proto}"
        DEPENDS "${nvmeof_gateway_proto}")


  # Monitor Proto file
  get_filename_component(nvmeof_monitor_proto "nvmeof/gateway/control/proto/monitor.proto" ABSOLUTE)
  get_filename_component(nvmeof_monitor_proto_path "${nvmeof_monitor_proto}" PATH)

  # Generated sources
  set(nvmeof_monitor_proto_srcs "${CMAKE_CURRENT_BINARY_DIR}/monitor.pb.cc")
  set(nvmeof_monitor_proto_hdrs "${CMAKE_CURRENT_BINARY_DIR}/monitor.pb.h")
  set(nvmeof_monitor_grpc_srcs "${CMAKE_CURRENT_BINARY_DIR}/monitor.grpc.pb.cc")
  set(nvmeof_monitor_grpc_hdrs "${CMAKE_CURRENT_BINARY_DIR}/monitor.grpc.pb.h")

  add_custom_command(
        OUTPUT "${nvmeof_monitor_proto_srcs}" "${nvmeof_monitor_proto_hdrs}" "${nvmeof_monitor_grpc_srcs}" "${nvmeof_monitor_grpc_hdrs}"
        COMMAND ${_PROTOBUF_PROTOC}
        ARGS --grpc_out "${CMAKE_CURRENT_BINARY_DIR}"
          --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
          -I "${nvmeof_monitor_proto_path}"
          --experimental_allow_proto3_optional
          --plugin=protoc-gen-grpc="${_GRPC_CPP_PLUGIN_EXECUTABLE}"
          "${nvmeof_monitor_proto}"
        DEPENDS "${nvmeof_monitor_proto}")

  # Include generated *.pb.h files
  include_directories("${CMAKE_CURRENT_BINARY_DIR}")

  set(ceph_nvmeof_monitor_client_srcs
    ${nvmeof_gateway_proto_srcs}
    ${nvmeof_gateway_proto_hdrs}
    ${nvmeof_gateway_grpc_srcs}
    ${nvmeof_gateway_grpc_hdrs}
    ${nvmeof_monitor_proto_srcs}
    ${nvmeof_monitor_proto_hdrs}
    ${nvmeof_monitor_grpc_srcs}
    ${nvmeof_monitor_grpc_hdrs}
    ceph_nvmeof_monitor_client.cc
    nvmeof/NVMeofGwClient.cc
    nvmeof/NVMeofGwUtils.cc
    nvmeof/NVMeofGwMonitorGroupClient.cc
    nvmeof/NVMeofGwMonitorClient.cc)
  add_executable(ceph-nvmeof-monitor-client ${ceph_nvmeof_monitor_client_srcs})
  # Own target: Ninja runs protoc without waiting for the client's deps.
  add_custom_target(nvmeof_protos
    DEPENDS ${nvmeof_gateway_proto_srcs} ${nvmeof_monitor_proto_srcs})
  add_dependencies(ceph-nvmeof-monitor-client nvmeof_protos)
  if(_HAVE_ABSEIL)
    target_compile_definitions(ceph-nvmeof-monitor-client PRIVATE HAVE_ABSEIL)
    target_compile_definitions(ceph-mon PRIVATE HAVE_ABSEIL)
  endif()
  target_link_libraries(ceph-nvmeof-monitor-client
    client
    mon
    global-static
    ceph-common
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    )
  install(TARGETS ceph-nvmeof-monitor-client DESTINATION bin)
endif()
# END OF NVMEOF GATEWAY MONITOR CLIENT

if(WITH_DOKAN)
  add_subdirectory(dokan)
endif(WITH_DOKAN)

add_subdirectory(journal)

if(WITH_RBD)
  if(WITH_KRBD)
    add_library(krbd STATIC krbd.cc
      $<TARGET_OBJECTS:parse_secret_objs>)
    target_link_libraries(krbd
      keyutils::keyutils
      legacy-option-headers)
  endif()
  add_subdirectory(librbd)
  if(WITH_FUSE)
    add_subdirectory(rbd_fuse)
  endif()

  install(PROGRAMS
    ceph-rbdnamer
    rbd-replay-many
    rbdmap
    DESTINATION ${CMAKE_INSTALL_BINDIR})
  add_subdirectory(rbd_replay)
endif(WITH_RBD)

# RadosGW
if(WITH_RADOSGW)
  # s3select parquet, arrow flight and s3vectors (lancedb) use the Arrow C++ API
  if(WITH_RADOSGW_SELECT_PARQUET OR WITH_RADOSGW_ARROW_FLIGHT OR WITH_RADOSGW_LANCEDB)
    if(WITH_SYSTEM_ARROW)
      find_package(Arrow 9 REQUIRED QUIET)
      if(WITH_RADOSGW_SELECT_PARQUET OR WITH_RADOSGW_ARROW_FLIGHT)
        find_package(Parquet 9 REQUIRED QUIET)
      endif()
    else()
      # find arrow's dependencies
      if (WITH_SYSTEM_UTF8PROC)
        find_package(utf8proc 2.2.0 REQUIRED)
      else()
        include(BuildUtf8proc)
        build_utf8proc()
      endif()
      find_package(thrift 0.13 REQUIRED)

      include(BuildArrow)
      build_arrow()
    endif(WITH_SYSTEM_ARROW)
  endif(WITH_RADOSGW_SELECT_PARQUET OR WITH_RADOSGW_ARROW_FLIGHT OR WITH_RADOSGW_LANCEDB)

  add_subdirectory(crypto)
  add_subdirectory(libkmip)
  add_subdirectory(rgw)
endif(WITH_RADOSGW)

install(FILES
  sample.ceph.conf
  DESTINATION ${CMAKE_INSTALL_DOCDIR})

# Now create a usable config.h
configure_file(
  ${CMAKE_SOURCE_DIR}/src/include/config-h.in.cmake
  ${CMAKE_BINARY_DIR}/include/acconfig.h
)

# Everything you need to spin up a cluster with vstart.sh
add_custom_target(vstart-base DEPENDS
    ceph-osd
    ceph-mon
    ceph-authtool
    ceph-conf
    monmaptool
    crushtool
    rados)
foreach(dep
    cython_rados
    ceph-mgr
    ceph-exporter)
  if(TARGET ${dep})
    add_dependencies(vstart-base ${dep})
  endif()
endforeach()

add_custom_target(vstart DEPENDS vstart-base)
foreach(dep
    cython_rbd
    cephfs
    cython_cephfs
    ceph-mds
    mgr-dashboard-frontend-build
    radosgw
    radosgw-admin
    tracepoint_libraries
    ceph-volume-venv-setup
    cephadm)
  if(TARGET ${dep})
    add_dependencies(vstart ${dep})
  endif()
endforeach()

# Everything you need to run CephFS tests
add_custom_target(cephfs_testing DEPENDS
    vstart
    rados
    cython_modules
    cephfs
    cls_cephfs
    ceph-fuse
    ceph-dencoder
    ceph-dencoder-modules
    cephfs-journal-tool
    cephfs-meta-injection
    cephfs-data-scan
    cephfs-table-tool)

if (IS_DIRECTORY "${PROJECT_SOURCE_DIR}/.git")
  add_custom_target(
    git-update
    COMMAND git submodule sync
    COMMAND git submodule update --force --init --recursive
    WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}")
endif()

add_subdirectory(script)

# add doxygen target
find_package(Doxygen)
if(DOXYGEN_FOUND)
  set(DOXYGEN_FILE_PATTERNS *.cc *.c *.cpp *.C *.cxx *.c++ *.CC *.H *.h *.hh *.hpp)
  set(DOXYGEN_SOURCE_BROWSER YES)
  set(DOXYGEN_WARN_IF_UNDOCUMENTED NO)
  # enabling clang slows down doxygen significantly
  set(DOXYGEN_CLANG_ASSISTED_PARSING NO)
  set(DOXYGEN_CLANG_DATABASE_PATH "${PROJECT_BINARY_DIR}")
  set(DOXYGEN_BUILTIN_STL_SUPPORT YES)
  set(DOXYGEN_RECURSIVE YES)
  set(DOXYGEN_QUIET YES)
  set(DOXYGEN_GENERATE_LATEX NO)
  set(DOXYGEN_GENERATE_XML NO)
  set(DOXYGEN_GENERATE_HTML YES)
  set(DOXYGEN_PROJECT_NAME Ceph)
  set(DOXYGEN_OUTPUT_DIRECTORY "${PROJECT_SOURCE_DIR}/build-doc/doxygen")
  set(DOXYGEN_STRIP_FROM_PATH "src/")
  set(DOXYGEN_STRIP_FROM_INC_PATH "src/include")
  set(DOXYGEN_JAVADOC_AUTOBRIEF YES)
  set(DOXYGEN_HAVE_DOT NO)
  set(DOXYGEN_VERBATIM_HEADERS YES)
  doxygen_add_docs(doxygen
    auth
    client
    cls
    common
    compressor
    crimson
    crush
    crypto
    erasure-code
    global
    include
    journal
    json_spirit
    kv
    librados
    libradosstriper
    librbd
    log
    mds
    messages
    mgr
    mon
    mount
    msg
    objclass
    objsync
    os
    osd
    osdc
    perfglue
    rbd_fuse
    rbd_replay
    rgw
    COMMENT "Generate C++ documentation")
endif()

# Precompiled headers (WITH_PCH), for the targets measured to benefit.
# Compile CPU per target with vs. without PCH, PCH build included, Debug:
#
#                            Clang    GCC
#   common-common-objs        -69%   -27%
#   rbd                       -67%   -21%
#   common-objs               -48%   -23%
#   bluestore                 -39%   -28%
#   common-msg-objs           -39%   -26%
#   ceph-mgr                  -28%   -12%
#
# Group payloads add a target's own entry headers to the core one.  With the
# core payload alone, rgw, osd, mon, mds, unittest_librbd and
# unittest_rbd_mirror saved only 8 to 29% with Clang.
#
#                            Clang    GCC
#   librbd_plugin_pwl_cache   -67%   -34%
#   rgw_common                -65%    -9%
#   rbd_mirror_internal       -63%   -41%
#   rgw_a                     -62%   -21%
#   rbd_internal              -56%   -40%
#   unittest_librbd           -55%   -24%
#   rbd_mirror_test           -55%   -20%
#   rbd_test                  -51%   -15%
#   mon                       -51%   -16%
#   osd                       -48%   -19%
#   mds                       -47%   -22%
#   unittest_rbd_mirror       -39%   -14%
#
# rgw_a_standalone and rgw_common_standalone build the same sources as rgw_a
# and rgw_common.  With Clang, Release builds gained 11 to 74%.
#
# A change to a group header rebuilds all of the target's TUs.  That pays off
# only if more of them include it than the share of cost they keep with the
# payload: Monitor.h is in 64% of mon's TUs, which keep 49% of their cost.
# BlueStore.h, MDCache.h and Objecter.h failed this.
#
# A target's size and per-file cost do not predict its gain, so measure before
# adding one.  The payload hides a missing #include; builds without WITH_PCH
# catch it.
if(WITH_PCH)
  # With ccache from WITH_CCACHE, the PCH targets compile through a script:
  # - It appends pch_defines and time_macros, without which objects built
  #   against a PCH never hit, to CCACHE_SLOPPINESS.  That replaces the
  #   ccache.conf value, so it starts from the variable if set when building,
  #   else from the ccache.conf value read here; ccache drops duplicates.
  # - It deletes GCC's old .gch first: ccache hashes it as an input of the
  #   compile replacing it, so that compile never hits, and GCC's output
  #   differs on every run, so the objects using it miss too.  No other
  #   compile names a .gch.
  if(WITH_CCACHE AND CMAKE_CXX_COMPILER_LAUNCHER STREQUAL CCACHE_EXECUTABLE)
    execute_process(
      COMMAND ${CCACHE_EXECUTABLE} --get-config sloppiness
      OUTPUT_VARIABLE ccache_sloppiness
      OUTPUT_STRIP_TRAILING_WHITESPACE
      ERROR_QUIET)
    string(CONFIGURE [=[
      for a; do case $a in *.gch) rm -f "$a" ;; esac; done
      s=${CCACHE_SLOPPINESS:-@ccache_sloppiness@}
      CCACHE_SLOPPINESS="$s,pch_defines,time_macros" \
        exec "@CCACHE_EXECUTABLE@" "$@"
    ]=] script @ONLY)
    file(WRITE ${CMAKE_BINARY_DIR}/ccache-pch.sh "${script}")
    set(pch_launcher sh ${CMAKE_BINARY_DIR}/ccache-pch.sh)
  endif()

  # Gives each of <targets> a precompiled header of the headers in <payload>:
  # <system> headers, or paths relative to src/.
  function(ceph_pch_apply payload)
    list(TRANSFORM payload PREPEND "${CMAKE_CURRENT_SOURCE_DIR}/" REGEX "^[^<]")
    # A ">" would end the generator expression.
    list(TRANSFORM payload REPLACE ">$" "$<ANGLE-R>")
    list(TRANSFORM payload PREPEND "$<$<COMPILE_LANGUAGE:CXX>:")
    list(TRANSFORM payload APPEND ">")
    # Clang stores input mtimes in the PCH, so with ccache a rebuilt one
    # differs and every object built against it misses.  Only with
    # WITH_CCACHE, so that otherwise Clang keeps checking them.  With GCC,
    # ccache and sccache can hash a PCH's preprocessed source, which lacks
    # #defines, and return a stale PCH after a macro changed; -dD keeps them,
    # and doesn't change objects.
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
      set(pch_option -dD)
    elseif(WITH_CCACHE)
      set(pch_option "SHELL:-Xclang -fno-pch-timestamp")
    endif()
    foreach(tgt IN LISTS ARGN)
      # Some targets exist only with certain build options.
      if(NOT TARGET ${tgt})
        continue()
      endif()
      # fmt is not on the tree-wide include path with WITH_SYSTEM_FMT.  Not
      # target_link_libraries(): CMake forbids mixing its plain signature,
      # which several of these targets use, with the keyword one.
      target_include_directories(${tgt} SYSTEM PRIVATE
        $<TARGET_PROPERTY:${FMT_LIB},INTERFACE_INCLUDE_DIRECTORIES>)
      target_compile_definitions(${tgt} PRIVATE
        $<TARGET_PROPERTY:${FMT_LIB},INTERFACE_COMPILE_DEFINITIONS>)
      target_compile_options(${tgt} PRIVATE
        "$<$<COMPILE_LANGUAGE:CXX>:${pch_option}>")
      if(pch_launcher)
        set_property(TARGET ${tgt}
          PROPERTY CXX_COMPILER_LAUNCHER ${pch_launcher})
      endif()
      target_precompile_headers(${tgt} PRIVATE ${payload})
      # A PCH is built with its target's settings, and the compiler may use it
      # without a warning even where a source's own settings differ.  Such
      # sources are compiled without it.
      get_target_property(dir ${tgt} SOURCE_DIR)
      get_target_property(sources ${tgt} SOURCES)
      list(FILTER sources EXCLUDE REGEX "\\$<")
      list(TRANSFORM sources PREPEND "${dir}/" REGEX "^[^/]")
      foreach(src IN LISTS sources)
        foreach(prop COMPILE_FLAGS COMPILE_OPTIONS COMPILE_DEFINITIONS
            INCLUDE_DIRECTORIES)
          get_source_file_property(value ${src} TARGET_DIRECTORY ${tgt} ${prop})
          if(value)
            set_source_files_properties(${src} TARGET_DIRECTORY ${tgt}
              PROPERTIES SKIP_PRECOMPILE_HEADERS ON)
          endif()
        endforeach()
      endforeach()
    endforeach()
  endfunction()

  # Core payload: std, fmt, boost and Ceph headers frequent and expensive
  # across these targets; target-specific ones go into the groups below, or
  # every target would rebuild when they change.  Core changes, mostly to the
  # generated option headers, rebuild these targets in most weeks anyway.
  # dout.h is safe: dout_subsys and dout_prefix expand at the use site.  A TU
  # that #undefs dout_prefix must define it again.
  set(core
    <algorithm>
    <atomic>
    <chrono>
    <functional>
    <iostream>
    <map>
    <memory>
    <mutex>
    <optional>
    <regex>
    <set>
    <shared_mutex>
    <sstream>
    <string>
    <string_view>
    <thread>
    <unordered_map>
    <variant>
    <vector>
    <boost/variant.hpp>
    <fmt/chrono.h>
    <fmt/format.h>
    <fmt/ostream.h>
    common/ceph_context.h
    common/ceph_mutex.h
    common/ceph_time.h
    common/cmdparse.h
    common/config_proxy.h
    common/dout.h
    include/buffer.h
    include/Context.h
    include/denc.h
    include/encoding.h
    include/types.h
    include/uuid.h
    msg/msg_types.h)
  ceph_pch_apply("${core}"
    bluestore
    ceph-mgr
    common-common-objs
    common-msg-objs
    common-objs
    rbd)
  # Group payloads: the core one plus a group's own headers.
  ceph_pch_apply("${core};librbd/ImageCtx.h"
    librbd_plugin_pwl_cache
    rbd_internal
    rbd_mirror_internal
    rbd_mirror_test
    rbd_test)
  ceph_pch_apply("${core};test/librbd/mock/MockImageCtx.h"
    unittest_librbd
    unittest_rbd_mirror)
  ceph_pch_apply("${core};mds/MDSRank.h"
    mds)
  ceph_pch_apply("${core};mon/Monitor.h"
    mon)
  ceph_pch_apply("${core};osd/osd_types.h;osd/PG.h"
    osd)
  ceph_pch_apply("${core};rgw/rgw_common.h;rgw/rgw_sal.h"
    rgw_a
    rgw_a_standalone
    rgw_common
    rgw_common_standalone)
endif()
