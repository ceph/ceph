cmake_minimum_required(VERSION 3.22.1)

project(ceph
  VERSION 22.0.0
  LANGUAGES CXX C ASM)

foreach(policy CMP0127 CMP0135
  CMP0144 # Ensure taking `BOOST_ROOT` keeps working. Otherwise,
	  # config-based `find_package` will take `Boost_ROOT`.
  CMP0167 # Use Boost's own CMake config files instead of FindBoost module.
  CMP0175)
  if(POLICY ${policy})
    cmake_policy(SET ${policy} NEW)
  endif()
endforeach()

list(APPEND CMAKE_MODULE_PATH "${CMAKE_SOURCE_DIR}/cmake/modules/")

if(NOT CMAKE_BUILD_TYPE)
  if (EXISTS "${CMAKE_SOURCE_DIR}/.git")
    message(WARNING "CMAKE_BUILD_TYPE not specified, assuming CMAKE_BUILD_TYPE=Debug because .git exists.")
    set(default_build_type "Debug")
  else()
    message(WARNING "CMAKE_BUILD_TYPE not specified, setting to RelWithDebInfo because .git does NOT exist.")
    set(default_build_type "RelWithDebInfo")
  endif()
  set(CMAKE_BUILD_TYPE "${default_build_type}" CACHE
  STRING "BUILD_TYPE is ${default_build_type}, other options are: RelWithDebInfo, Release, and MinSizeRel." FORCE)
endif()
message(STATUS "BUILD_TYPE is ${CMAKE_BUILD_TYPE}")
set(CEPH_BUILD_TYPE ${CMAKE_BUILD_TYPE})

if(CMAKE_SYSTEM_NAME MATCHES "Linux")
  set(LINUX ON)
  FIND_PACKAGE(Threads)
elseif(CMAKE_SYSTEM_NAME MATCHES "FreeBSD")
  set(FREEBSD ON)
  FIND_PACKAGE(Threads)
endif(CMAKE_SYSTEM_NAME MATCHES "Linux")

if(WIN32)
  # The Windows headers (e.g. coming from mingw or the Windows SDK) check
  # the targeted Windows version. The availability of certain functions and
  # structures will depend on it.
  set(WIN32_WINNT "0x0A00" CACHE STRING "Targeted Windows version.")
  add_definitions(
    -D_WIN32_WINNT=${WIN32_WINNT}
    -DFMT_USE_TZSET=0
  )
  # In order to avoid known winpthread issues, we're using the Boost
  # shared mutex implementation. This isn't required with llvm/libc++.
  # https://github.com/msys2/MINGW-packages/issues/3319
  if(CMAKE_CXX_COMPILER_ID STREQUAL GNU)
    add_definitions(
      -DBOOST_THREAD_PROVIDES_GENERIC_SHARED_MUTEX_ON_WIN
      -DBOOST_THREAD_V2_SHARED_MUTEX
    )
  endif()
  set(Boost_THREADAPI "win32")
endif()

if(MINGW)
  string(APPEND CMAKE_SHARED_LINKER_FLAGS " -Wl,-allow-multiple-definition")
  string(APPEND CMAKE_EXE_LINKER_FLAGS " -Wl,-allow-multiple-definition")

  # By default, cmake generates import libs for executables. The issue is that
  # for rados and rbd, the executable import lib overrides the library import lib.
  # For example, for rados.exe, it will end up generating a librados.dll.a import lib.
  # We're providing custom rules to disable import libs for executables.
  set(CMAKE_C_LINK_EXECUTABLE
    "<CMAKE_C_COMPILER> <FLAGS> <CMAKE_C_LINK_FLAGS> <LINK_FLAGS> <OBJECTS> -o <TARGET> ${CMAKE_GNULD_IMAGE_VERSION} <LINK_LIBRARIES>")
  set(CMAKE_CXX_LINK_EXECUTABLE
    "<CMAKE_CXX_COMPILER> <FLAGS> <CMAKE_CXX_LINK_FLAGS> <LINK_FLAGS> <OBJECTS> -o <TARGET> ${CMAKE_GNULD_IMAGE_VERSION} <LINK_LIBRARIES>")

  link_directories(${MINGW_LINK_DIRECTORIES})
endif()

# Select the linker with -DCMAKE_LINKER_TYPE=BFD|LLD|MOLD.
# CMake 3.29+ handles it directly, older versions use -fuse-ld.
if(CMAKE_VERSION VERSION_LESS 3.29
   AND CMAKE_LINKER_TYPE
   AND NOT CMAKE_LINKER_TYPE MATCHES "^(DEFAULT|SYSTEM)$")
  string(TOLOWER "${CMAKE_LINKER_TYPE}" CEPH_LINKER)
  include(CheckLinkerFlag)
  check_linker_flag(CXX -fuse-ld=${CEPH_LINKER} HAVE_LINKER_${CEPH_LINKER})
  if(NOT HAVE_LINKER_${CEPH_LINKER})
    # Re-check on the next run, e.g. after installing the linker.
    unset(HAVE_LINKER_${CEPH_LINKER} CACHE)
    message(FATAL_ERROR "Linker ${CEPH_LINKER} not usable: "
      "${CMAKE_CXX_COMPILER} rejects -fuse-ld=${CEPH_LINKER}")
  endif()
  foreach(_flags CMAKE_EXE_LINKER_FLAGS CMAKE_SHARED_LINKER_FLAGS CMAKE_MODULE_LINKER_FLAGS)
    string(APPEND ${_flags} " -fuse-ld=${CEPH_LINKER}")
  endforeach()
  unset(CEPH_LINKER)
endif()

option(WITH_CCACHE "Build with ccache.")
if(WITH_CCACHE)
  if(CMAKE_C_COMPILER_LAUNCHER OR CMAKE_CXX_COMPILER_LAUNCHER)
    message(WARNING "Compiler launcher already set. stop configuring ccache")
  else()
    find_program(CCACHE_EXECUTABLE ccache
      REQUIRED)
    message(STATUS "Building with ccache: ${CCACHE_EXECUTABLE}, CCACHE_DIR=$ENV{CCACHE_DIR}")
    set(CMAKE_C_COMPILER_LAUNCHER ${CCACHE_EXECUTABLE})
    set(CMAKE_CXX_COMPILER_LAUNCHER ${CCACHE_EXECUTABLE})
  endif()
endif(WITH_CCACHE)

set(CEPH_VENDOR_RELEASE "" CACHE STRING
  "Vendor release string appended to the ceph version string")

option(WITH_SCCACHE "Build with sccache.")
if(WITH_SCCACHE)
  find_program(SCCACHE_EXECUTABLE sccache
    REQUIRED)
  if(NOT NINJA_MAX_COMPILE_JOBS)
    if(CMAKE_VERSION VERSION_GREATER_EQUAL "3.19")
      execute_process(
        COMMAND "sccache" "--dist-status"
        OUTPUT_VARIABLE sccache_dist_status
      )
      string(
        JSON sccache_cores
        ERROR_VARIABLE sccache_dist_status_error
        GET "${sccache_dist_status}" SchedulerStatus 1 num_cpus
      )
      if(sccache_dist_status_error)
        message(WARNING "Using sccache, but it is not configured for distributed "
          "compilation: ${sccache_dist_status_error}")
      else()
        message(STATUS "Using sccache with distributed compilation. Effective cores: ${sccache_cores}")
        set(NINJA_MAX_COMPILE_JOBS ${sccache_cores})
        set(NINJA_MAX_LINK_JOBS ${sccache_cores})
      endif()
    else()
      message(WARNING "Using sccache, but cannot determine maximum job value since cmake version is <3.19")
    endif()
  endif()
  message(STATUS "Building with sccache: ${SCCACHE_EXECUTABLE}, SCCACHE_CONF=$ENV{SCCACHE_CONF}")
  set(CMAKE_C_COMPILER_LAUNCHER ${SCCACHE_EXECUTABLE})
  set(CMAKE_CXX_COMPILER_LAUNCHER ${SCCACHE_EXECUTABLE})
endif(WITH_SCCACHE)

set(CEPH_EXTERNAL_PROJECT_CMAKE_ARGS)
foreach(language C CXX)
  if(CMAKE_${language}_COMPILER_LAUNCHER)
    string(REPLACE ";" "!" compiler_launcher
      "${CMAKE_${language}_COMPILER_LAUNCHER}")
    list(APPEND CEPH_EXTERNAL_PROJECT_CMAKE_ARGS
      -DCMAKE_${language}_COMPILER_LAUNCHER=${compiler_launcher})
  endif()
endforeach()
unset(compiler_launcher)
unset(language)

option(WITH_MANPAGE "Build man pages." ON)
option(WITH_CEPH_NEWS "Build the man page ceph-news(7). It needs markdown-it-py." ON)
if(WITH_MANPAGE)
  find_program(SPHINX_BUILD
    NAMES sphinx-build sphinx-build-3
    REQUIRED)
  # The man page ceph-news(7) needs the Python modules of the Sphinx
  # extension ceph_release_notes. Examine the Python interpreter that
  # runs sphinx-build: it is in the first line of the script. For a long
  # path or a path with a space, pip writes "#!/bin/sh" in the first line,
  # and the line '''exec' <python> "$0" "$@" below it. The path of a
  # <python> with a space has double quotes.
  file(STRINGS ${SPHINX_BUILD} sphinx_build_lines LIMIT_COUNT 2)
  list(LENGTH sphinx_build_lines sphinx_build_line_count)
  set(sphinx_build_python)
  if(sphinx_build_line_count GREATER 0)
    list(GET sphinx_build_lines 0 sphinx_build_shebang)
  else()
    set(sphinx_build_shebang)
  endif()
  if(sphinx_build_shebang MATCHES "^#!(.+)$")
    string(STRIP "${CMAKE_MATCH_1}" sphinx_build_interpreter)
    separate_arguments(sphinx_build_python UNIX_COMMAND "${sphinx_build_interpreter}")
    # For "#!/usr/bin/env <program>", examine the program.
    list(GET sphinx_build_python 0 sphinx_build_program)
    get_filename_component(sphinx_build_program "${sphinx_build_program}" NAME)
    list(LENGTH sphinx_build_python sphinx_build_word_count)
    if(sphinx_build_program STREQUAL "env" AND sphinx_build_word_count GREATER 1)
      list(GET sphinx_build_python 1 sphinx_build_program)
      get_filename_component(sphinx_build_program "${sphinx_build_program}" NAME)
    endif()
    if(sphinx_build_program MATCHES "^(sh|bash|dash|ksh|zsh)$")
      set(sphinx_build_python)
      if(sphinx_build_line_count GREATER 1)
        list(GET sphinx_build_lines 1 sphinx_build_exec)
        # Do not join the two tests with OR: CMake evaluates both, and a
        # test that does not match clears CMAKE_MATCH_1.
        if(sphinx_build_exec MATCHES "^'''exec' \"([^\"]+)\" ")
          set(sphinx_build_python "${CMAKE_MATCH_1}")
        elseif(sphinx_build_exec MATCHES "^'''exec' ([^ \"]+) ")
          set(sphinx_build_python "${CMAKE_MATCH_1}")
        endif()
        set(sphinx_build_interpreter "${sphinx_build_python}")
      endif()
    endif()
  endif()
  if(NOT WITH_CEPH_NEWS)
    message(STATUS "The man page ceph-news(7) is not built")
  elseif(NOT sphinx_build_python)
    message(WARNING
      "Cannot find the Python interpreter of ${SPHINX_BUILD}. Thus the "
      "configuration does not check the Python modules of the man page "
      "ceph-news(7). The man page needs the packages markdown-it-py and "
      "PyYAML for the Python interpreter of sphinx-build.")
  else()
    execute_process(
      COMMAND ${sphinx_build_python} -c "import markdown_it, yaml"
      RESULT_VARIABLE sphinx_build_import_result
      OUTPUT_QUIET
      ERROR_QUIET)
    if(NOT sphinx_build_import_result EQUAL 0)
      message(FATAL_ERROR
        "The Python interpreter of ${SPHINX_BUILD} (${sphinx_build_interpreter}) "
        "cannot import the modules markdown_it and yaml. The man page "
        "ceph-news(7) needs them. Install the packages markdown-it-py and "
        "PyYAML for that interpreter, or set WITH_CEPH_NEWS=OFF.")
    endif()
  endif()
endif(WITH_MANPAGE)

include_directories(
  ${PROJECT_BINARY_DIR}/src/include
  ${PROJECT_SOURCE_DIR}/src)

if(WIN32)
  include_directories(
    ${PROJECT_SOURCE_DIR}/src/include/win32)
  # Boost complains if winsock2.h (or windows.h) is included before asio.hpp.
  add_compile_options("SHELL:-include winsock_wrapper.h")
  # Boost is also defining some of the errno values, we'll have
  # to avoid mismatches.
  add_compile_options("SHELL:-include win32_errno.h")
endif()

if(FREEBSD)
  include_directories(SYSTEM /usr/local/include)
  link_directories(/usr/local/lib)
  list(APPEND CMAKE_REQUIRED_INCLUDES /usr/local/include)
endif(FREEBSD)

#put all the libs and binaries in one place
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

include(GNUInstallDirs)
include(CephChecks)
if(CMAKE_GENERATOR MATCHES Ninja)
  include(LimitJobs)
endif()

set(CEPH_MAN_DIR "share/man" CACHE STRING "Install location for man pages (relative to prefix).")

option(ENABLE_SHARED "build shared libraries" ON)
if(ENABLE_SHARED)
  set(CEPH_SHARED SHARED)
else(ENABLE_SHARED)
  set(CEPH_SHARED STATIC)
endif(ENABLE_SHARED)
set(CMAKE_POSITION_INDEPENDENT_CODE ${ENABLE_SHARED})

option(WITH_STATIC_LIBSTDCXX "Link against libstdc++ statically" OFF)
if(WITH_STATIC_LIBSTDCXX)
  if(NOT CMAKE_COMPILER_IS_GNUCXX)
    message(FATAL_ERROR "Please use GCC to enable WITH_STATIC_LIBSTDCXX")
  endif()
  set(static_linker_flags "-static-libstdc++ -static-libgcc")
  string(APPEND CMAKE_SHARED_LINKER_FLAGS " ${static_linker_flags}")
  string(APPEND CMAKE_EXE_LINKER_FLAGS " ${static_linker_flags}")
  unset(static_linker_flags)
  set(GPERFTOOLS_USE_STATIC_LIBS TRUE)
endif()
include(CheckCxxAtomic)
if(NOT HAVE_CXX11_ATOMIC)
  string(APPEND CMAKE_CXX_STANDARD_LIBRARIES
    " ${LIBATOMIC_LINK_FLAGS}")
endif()

set(CPM_DONT_UPDATE_MODULE_PATH ON)
include(CPM)

# Read the version and checksum shared with source-tarball packaging:
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
  "${CMAKE_SOURCE_DIR}/cmake/modules/Glaze.release")
file(STRINGS "${CMAKE_SOURCE_DIR}/cmake/modules/Glaze.release" glaze_release)
separate_arguments(glaze_release UNIX_COMMAND "${glaze_release}")
list(GET glaze_release 0 glaze_version)
list(GET glaze_release 1 glaze_sha256)
unset(glaze_release)

# Use Glaze bundled in release tarballs, or fetch the pinned archive:
set(glaze_source_args
  URL "https://github.com/stephenberry/glaze/archive/refs/tags/v${glaze_version}.tar.gz"
  URL_HASH SHA256=${glaze_sha256})
if(EXISTS "${CMAKE_SOURCE_DIR}/src/glaze/CMakeLists.txt")
  set(glaze_source_args SOURCE_DIR "${CMAKE_SOURCE_DIR}/src/glaze")
endif()
# Acquire sources before applying compatibility fixes and configuring Glaze:
CPMAddPackage(
  NAME glaze
  VERSION ${glaze_version}
  ${glaze_source_args}
  DOWNLOAD_ONLY YES
  FIND_PACKAGE_ARGUMENTS EXACT)
unset(glaze_source_args)

# Configure upstream targets unless CPM found an installed Glaze package:
if(NOT TARGET glaze::glaze AND EXISTS "${glaze_SOURCE_DIR}/CMakeLists.txt")
  set(GLAZE_PATCH_SOURCE_DIR "${glaze_SOURCE_DIR}")
  include(PatchGlaze)
  unset(GLAZE_PATCH_SOURCE_DIR)
  add_subdirectory("${glaze_SOURCE_DIR}" "${glaze_BINARY_DIR}" EXCLUDE_FROM_ALL)
endif()

# Set Ceph's formatting policy on the real target behind the alias, or the imported target:
get_target_property(glaze_target glaze::glaze ALIASED_TARGET)
if(NOT glaze_target)
  set(glaze_target glaze::glaze)
endif()
target_compile_definitions(${glaze_target} INTERFACE GLZ_USE_STD_FORMAT_FLOAT=0)
unset(glaze_target)

option(WITH_RDMA "Enable RDMA in async messenger" ON)
if(WITH_RDMA)
  find_package(verbs REQUIRED)
  set(HAVE_VERBS ${VERBS_FOUND})
  find_package(rdmacm REQUIRED)
  set(HAVE_RDMACM ${RDMACM_FOUND})
  set(HAVE_RDMA TRUE)
endif()

find_package(Backtrace)

option(WITH_RBD "Enable RADOS Block Device related targets" ON)

if(LINUX)
  find_package(udev REQUIRED)
  set(HAVE_UDEV ${UDEV_FOUND})
  find_package(blkid REQUIRED)
  set(HAVE_BLKID ${BLKID_FOUND})
  find_package(keyutils REQUIRED)
  set(HAVE_KEYUTILS ${KEYUTILS_FOUND})
elseif(FREEBSD)
  set(HAVE_UDEV OFF)
  set(HAVE_LIBAIO OFF)
  set(HAVE_BLKID OFF)
  set(HAVE_KEYUTILS OFF)
else()
  set(HAVE_UDEV OFF)
  set(HAVE_BLKID OFF)
endif(LINUX)

option(WITH_OPENLDAP "OPENLDAP is here" ON)
if(WITH_OPENLDAP)
  find_package(OpenLDAP REQUIRED)
  set(HAVE_OPENLDAP ${OpenLDAP_FOUND})
endif()

option(WITH_GSSAPI "GSSAPI/KRB5 is here" OFF)
if(WITH_GSSAPI)
  find_package(GSSApi REQUIRED)
  set(HAVE_GSSAPI ${GSSApi_FOUND})
endif()

option(WITH_FUSE "Fuse is here" ON)
if(WITH_FUSE)
  find_package(FUSE REQUIRED)
  set(HAVE_LIBFUSE ${FUSE_FOUND})
endif()

option(WITH_DOKAN "Dokan is here" OFF)

option(WITH_XFS "XFS is here" ON)
if(WITH_XFS)
  find_package(xfs)
  set(HAVE_LIBXFS ${XFS_FOUND})
endif()

option(WITH_BLUESTORE "Bluestore OSD backend" ON)
if(WITH_BLUESTORE)
  if(FREEBSD)
    # POSIX AIO is integrated into FreeBSD kernel, and exposed by libc.
    set(HAVE_POSIXAIO ON)
  endif()
endif()

option(WITH_CRIMSON "Build Crimson components" OFF)

if(WITH_BLUESTORE OR WITH_CRIMSON)
  if(LINUX)
    find_package(aio)
    set(HAVE_LIBAIO ${AIO_FOUND})
  endif()
endif()

# libcryptsetup is only available on linux
if(WITH_RBD AND LINUX)
  find_package(libcryptsetup 2.0.5 REQUIRED)
  set(HAVE_LIBCRYPTSETUP ${LIBCRYPTSETUP_FOUND})
endif()

# libnbd
if(WITH_RBD AND NOT WIN32 AND NOT APPLE AND NOT FREEBSD)
  find_package(libnbd 1.0 REQUIRED)
  set(HAVE_LIBNBD ${LIBNBD_FOUND})
endif()

include(CMakeDependentOption)

CMAKE_DEPENDENT_OPTION(WITH_LIBURING "Enable io_uring for bluestore backend or crimson" ON
  "HAVE_LIBAIO" OFF)
set(HAVE_LIBURING ${WITH_LIBURING})

CMAKE_DEPENDENT_OPTION(WITH_SYSTEM_LIBURING "Require and build with system liburing" OFF
  "HAVE_LIBAIO" OFF)

if(WITH_LIBURING)
  if(WITH_SYSTEM_LIBURING)
    find_package(uring REQUIRED)
  else()
    include(Builduring)
    build_uring()
  endif()
endif()

CMAKE_DEPENDENT_OPTION(WITH_RBD_MIRROR "Enable build for rbd-mirror daemon executable" OFF
    "WITH_RBD" OFF)

CMAKE_DEPENDENT_OPTION(WITH_RBD_MIGRATION_FORMAT_QCOW_V1
  "Enable librbd QCOW v1 migration format support" ON
  "WITH_RBD" OFF)

CMAKE_DEPENDENT_OPTION(WITH_RBD_SSD_CACHE "Enable librbd persistent write back cache for SSDs" OFF
    "WITH_RBD" OFF)

CMAKE_DEPENDENT_OPTION(WITH_RBD_UBBD "Enable ubbd support for rbd device utility" OFF
    "WITH_RBD" OFF)

if(WITH_RBD_UBBD)
  include(BuildUBBD)
  build_ubbd()
endif()

CMAKE_DEPENDENT_OPTION(WITH_SPDK "Enable SPDK" OFF
  "CMAKE_SYSTEM_PROCESSOR MATCHES i386|i686|amd64|x86_64|AMD64|aarch64|riscv64" OFF)
CMAKE_DEPENDENT_OPTION(WITH_CRIMSON_SPDK "Enable SPDK for crimson SeaStore" ON
  "WITH_CRIMSON;CMAKE_SYSTEM_PROCESSOR MATCHES amd64|x86_64|AMD64|aarch64" OFF)
option(WITH_SYSTEM_SPDK "Require a system SPDK instead of building bundled src/spdk" OFF)
if(WITH_SPDK AND NOT WITH_BLUESTORE)
  message(SEND_ERROR "Please enable WITH_BLUESTORE for using WITH_SPDK")
endif()
if(WITH_SPDK OR WITH_CRIMSON_SPDK)
  if(WITH_SYSTEM_SPDK)
    find_package(spdk REQUIRED)
  else()
    include(BuildSPDK)
    build_spdk()
  endif()
endif()
if(WITH_SPDK)
  set(HAVE_SPDK TRUE)
endif()
if(WITH_CRIMSON_SPDK)
  set(HAVE_CRIMSON_SPDK TRUE)
endif()

if(WITH_BLUESTORE)
  if(NOT AIO_FOUND AND NOT HAVE_POSIXAIO AND NOT WITH_SPDK)
    message(SEND_ERROR "WITH_BLUESTORE is ON, "
      "but none of the bluestore backends is enabled. "
      "Please install libaio, or enable WITH_SPDK")
  endif()
endif()

option(WITH_BLUEFS "libbluefs library" OFF)

option(WITH_SYSTEM_ZSTD "use prebuilt libzstd in system" OFF)

if(WITH_SYSTEM_ZSTD)
  find_package(Zstd 1.4.4 REQUIRED)
else()
  include(BuildZstd)
  build_Zstd()
endif()

CMAKE_DEPENDENT_OPTION(WITH_QATLIB "Enable QAT with qatlib" ON
  "CMAKE_SYSTEM_PROCESSOR MATCHES amd64|x86_64|AMD64" OFF)
option(WITH_SYSTEM_QATLIB "Use system packages for qatlib" OFF)
option(WITH_QATDRV "Enable QAT with out-of-tree driver" OFF)
CMAKE_DEPENDENT_OPTION(WITH_QATZIP "Enable QATzip" ON
  "CMAKE_SYSTEM_PROCESSOR MATCHES amd64|x86_64|AMD64" OFF)
option(WITH_SYSTEM_QATZIP "Use system packages for QATzip" OFF)

if(WITH_QATDRV)
  find_package(QatDrv REQUIRED COMPONENTS qat_s usdm_drv_s)
  set(HAVE_QAT TRUE)
elseif(WITH_QATLIB)
  if(NOT WITH_SYSTEM_QATLIB)
    include(BuildQAT)
    build_qat()
  endif()
  find_package(QAT REQUIRED)
  if(NOT WITH_SYSTEM_QATLIB)
    add_dependencies(QAT::qat qatlib_ext)
    add_dependencies(QAT::usdm qatlib_ext)
    target_link_libraries(QAT::qat INTERFACE numa)
  endif()
  set(HAVE_QAT TRUE)
endif()

if(WITH_QATZIP)
  if(NOT HAVE_QAT)
    message(FATAL_ERROR "WITH_QATZIP requires WITH_QATLIB or WITH_QATDRV")
  endif()
  if(NOT WITH_SYSTEM_QATZIP)
    include(BuildQATzip)
    build_qatzip()
    # qatzip build depends on qatlib
    add_dependencies(qatzip_ext QAT::qat)
  endif()
  find_package(QATzip REQUIRED)
  if(NOT WITH_SYSTEM_QATZIP)
    add_dependencies(QAT::zip qatzip_ext)
    target_link_libraries(QAT::zip INTERFACE Zstd::Zstd numa)
  endif()
  set(HAVE_QATZIP TRUE)
endif(WITH_QATZIP)

CMAKE_DEPENDENT_OPTION(WITH_UADK "Enable UADK" ON
        "CMAKE_SYSTEM_PROCESSOR MATCHES aarch64" OFF)
if(WITH_UADK)
  include(Builduadk)
  build_uadk()
  set(HAVE_UADK TRUE)
  message("HAVE_UADK " ${HAVE_UADK})
endif(WITH_UADK)

# needs mds and? XXX
option(WITH_LIBCEPHFS "libcephfs client library" ON)

option(WITH_LIBCEPHSQLITE "libcephsqlite client library" ON)
if(WITH_LIBCEPHSQLITE)
  find_package(SQLite3 REQUIRED)
endif()

# key-value store
option(WITH_KVS "Key value store is here" OFF)

option(WITH_KRBD "Enable Linux krbd support of 'rbd' utility" ON)

if(WITH_KRBD AND NOT WITH_RBD)
  message(FATAL_ERROR "Cannot have WITH_KRBD without WITH_RBD.")
endif()
if(LINUX)
  if(WITH_LIBCEPHFS OR WITH_KRBD)
    # keyutils is only used when talking to the Linux Kernel key store 
    find_package(keyutils REQUIRED)
    set(HAVE_KEYUTILS ${KEYUTILS_FOUND})
  endif()
endif()

find_package(snappy REQUIRED)

option(WITH_BROTLI "Brotli compression support" OFF)
if(WITH_BROTLI)
  set(HAVE_BROTLI TRUE)
endif()

option(WITH_LZ4 "LZ4 compression support" ON)
if(WITH_LZ4)
  find_package(LZ4 1.7 REQUIRED)
  set(HAVE_LZ4 ${LZ4_FOUND})
endif(WITH_LZ4)

CMAKE_DEPENDENT_OPTION(WITH_CEPH_DEBUG_MUTEX "Use debug ceph::mutex with lockdep" ON
  "CMAKE_BUILD_TYPE STREQUAL Debug" OFF)

option(WITH_CPUTRACE "Enable Cputrace support via the admin socket" OFF)

# Determine default for WITH_CEPH_LOCKSTAT based on OS/arch/compiler.
# Lockstat defaults ON only for Linux x86 with a supported toolchain.
set(_lockstat_default OFF)

# if(CMAKE_SYSTEM_NAME STREQUAL "Linux"
#     AND CMAKE_SYSTEM_PROCESSOR MATCHES "i386|i686|amd64|x86_64|AMD64")
#   foreach(_lang IN ITEMS C CXX)
#     if(DEFINED CMAKE_${_lang}_COMPILER_ID AND DEFINED CMAKE_${_lang}_COMPILER_VERSION)
#       if(CMAKE_${_lang}_COMPILER_ID STREQUAL "GNU"
#               AND CMAKE_${_lang}_COMPILER_VERSION VERSION_GREATER_EQUAL "11")
#         set(_lockstat_default ON)
#       elseif(CMAKE_${_lang}_COMPILER_ID STREQUAL "Clang"
#               AND CMAKE_${_lang}_COMPILER_VERSION VERSION_GREATER_EQUAL "18")
#         set(_lockstat_default ON)
#       endif()
#     endif()
#   endforeach()
# endif()

option(WITH_CEPH_LOCKSTAT "Enable LockStat collection" ${_lockstat_default})

#if allocator is set on command line make sure it matches below strings
set(ALLOCATOR "" CACHE STRING
  "specify memory allocator to use. currently tcmalloc, tcmalloc_minimal, \
jemalloc, and libc is supported. if not specified, will try to find tcmalloc, \
and then jemalloc. If neither of then is found. use the one in libc.")
if(ALLOCATOR)
  if(${ALLOCATOR} MATCHES "tcmalloc(_minimal)?")
    find_package(gperftools 2.6.2 REQUIRED)
    set(ALLOC_LIBS gperftools::${ALLOCATOR})
    set(HAVE_LIBTCMALLOC ON)
  elseif(${ALLOCATOR} STREQUAL "jemalloc")
    find_package(JeMalloc REQUIRED)
    set(ALLOC_LIBS JeMalloc::JeMalloc)
    set(HAVE_JEMALLOC 1)
  elseif(NOT ALLOCATOR STREQUAL "libc")
    message(FATAL_ERROR "Unsupported allocator selected: ${ALLOCATOR}")
  endif()
elseif(WITH_ASAN)
  # Force libc: tcmalloc/jemalloc still export operator new/delete even when the
  # sanitizer shadows malloc, so sanitizer-allocated memory is freed via tcmalloc and SIGSEGVs.
  set(ALLOCATOR "libc")
else(ALLOCATOR)
  find_package(gperftools 2.6.2)
  set(HAVE_LIBTCMALLOC ${gperftools_FOUND})
  if(NOT gperftools_FOUND)
    find_package(JeMalloc)
  endif()
  if(gperftools_FOUND)
    set(ALLOCATOR tcmalloc)
    set(ALLOC_LIBS gperftools::tcmalloc)
  elseif(JeMalloc_FOUND)
    set(ALLOCATOR jemalloc)
    set(ALLOC_LIBS JeMalloc::JeMalloc)
  else()
    if(NOT FREEBSD)
      # FreeBSD already has jemalloc as its default allocator
      message(WARNING "tcmalloc and jemalloc not found, falling back to libc")
    endif()
    set(ALLOCATOR "libc")
  endif(gperftools_FOUND)
endif(ALLOCATOR)
if(NOT ALLOCATOR STREQUAL "libc")
  add_compile_options(
    $<$<COMPILE_LANGUAGE:CXX>:-fno-builtin-malloc>
    $<$<COMPILE_LANGUAGE:CXX>:-fno-builtin-calloc>
    $<$<COMPILE_LANGUAGE:CXX>:-fno-builtin-realloc>
    $<$<COMPILE_LANGUAGE:CXX>:-fno-builtin-free>)
endif()
message(STATUS "allocator selected: ${ALLOCATOR}")

# Mingw generates incorrect entry points when using "-pie".
if(WIN32 OR (HAVE_LIBTCMALLOC AND WITH_STATIC_LIBSTDCXX))
  set(EXE_LINKER_USE_PIE FALSE)
else()
  set(EXE_LINKER_USE_PIE ${ENABLE_SHARED})
endif()

if(NOT WIN32)
  # require libcurl with good curl_multi_wait(), see https://tracker.ceph.com/issues/15915
  find_package(CURL 7.32 REQUIRED)
endif()

find_package(OpenSSL REQUIRED)
set(CRYPTO_LIBS OpenSSL::Crypto)

option(WITH_DPDK "Enable DPDK messaging" OFF)
if(WITH_DPDK)
  find_package(DPDK REQUIRED)
  set(HAVE_DPDK TRUE)
endif()

option(WITH_BLKIN "Use blkin to emit LTTng tracepoints for Zipkin" OFF)
if(WITH_BLKIN)
  find_package(LTTngUST REQUIRED)
  set(BLKIN_LIBRARIES blkin ${LTTNGUST_LIBRARIES} lttng-ust-fork)
  include_directories(SYSTEM src/blkin/blkin-lib)
endif(WITH_BLKIN)

option(WITH_JAEGER "Enable jaegertracing and it's dependent libraries" ON)
if(WITH_JAEGER)
  set(HAVE_JAEGER TRUE)
endif()

# Catch2 C++ Unit Test support:
# This needs to come before any tests using Catch2.
option(WITH_CATCH2 "Enable Catch2 unit tests" ON)
option(WITH_SYSTEM_CATCH2 "Enable Catch2 unit tests (require system packages)" OFF)

if(WITH_CATCH2)
  # Save pre-existing definitions (if any):
  set(ORIG_CPM_LOCAL_PACKAGES_ONLY ${CPM_LOCAL_PACKAGES_ONLY})

  if(WITH_SYSTEM_CATCH2)
    set(CPM_LOCAL_PACKAGES_ONLY ON)
  endif()

  CPMAddPackage("gh:catchorg/Catch2@3.8.1")

  # Restore the original CPM settings in case someone else wants to use the module:
  set(CPM_LOCAL_PACKAGES_ONLY ${ORIG_CPM_LOCAL_PACKAGES_ONLY})

  # CPM skips the fetch silently if downloads are disabled,
  # e.g. with FETCHCONTENT_FULLY_DISCONNECTED=ON on deb builds
  if(NOT TARGET Catch2::Catch2WithMain)
    message(WARNING "Catch2 unavailable, disabling Catch2 tests")
    set(WITH_CATCH2 OFF)
  else()
    message(STATUS "Enabled Catch2 support")
  endif()
endif()

# enable breakpad unless win32 or power
# ppc64le port tracked in https://issues.chromium.org/issues/41479970
CMAKE_DEPENDENT_OPTION(WITH_BREAKPAD "Build with Google Breakpad crash reporter" ON
  "NOT (WIN32 OR CMAKE_SYSTEM_PROCESSOR MATCHES ppc64le)" OFF)
if(WITH_BREAKPAD)
  set(HAVE_BREAKPAD ON)
  message("-- Enabled Google Breakpad crash reporter")
endif()

#option for RGW
option(WITH_RADOSGW "RADOS Gateway is enabled" ON)
option(WITH_RADOSGW_BEAST_OPENSSL "RADOS Gateway's Beast frontend uses OpenSSL" ON)
option(WITH_RADOSGW_AMQP_ENDPOINT "RADOS Gateway's pubsub support for AMQP push endpoint" ON)
option(WITH_RADOSGW_KAFKA_ENDPOINT "RADOS Gateway's pubsub support for Kafka push endpoint" ON)
option(WITH_SYSTEM_RDKAFKA "build against system librdkafka instead of the bundled submodule" OFF)
option(WITH_RADOSGW_LUA_PACKAGES "RADOS Gateway's support for dynamically adding lua packagess" ON)
option(WITH_RADOSGW_FDB "FoundationDB support for RADOS Gateway (experimental)" OFF)
option(WITH_RADOSGW_DBSTORE "DBStore backend for RADOS Gateway" ON)
option(WITH_RADOSGW_DAOS "DAOS backend for RADOS Gateway" OFF)
if(WITH_RADOSGW_DAOS)
    message(WARNING "The DAOS SAL has been unmaintained and does not compile against DAOS libraries.")
endif(WITH_RADOSGW_DAOS)
option(WITH_RADOSGW_D4N "D4N wrapper for RADOS Gateway" ON)
option(WITH_RADOSGW_POSIX "POSIX backend for RADOS Gateway" ON)
cmake_dependent_option(WITH_RADOSGW_STANDALONE "Standalone RADOS Gateway" ON WITH_RADOSGW_POSIX OFF)
option(WITH_RADOSGW_RADOS "RADOS backend for Rados Gateway" ON)
option(WITH_RADOSGW_SELECT_PARQUET "Support for s3 select on parquet objects" ON)
option(WITH_RADOSGW_ARROW_FLIGHT "Build arrow flight when not using system-provided arrow" OFF)
option(WITH_RADOSGW_BACKTRACE_LOGGING "Enable backtraces in rgw logs" OFF)
if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|AMD64|aarch64|arm64|ARM64|loongarch64)$")
  set(WITH_RADOSGW_LANCEDB_DEFAULT ON)
else()
  set(WITH_RADOSGW_LANCEDB_DEFAULT OFF)
endif()
option(WITH_RADOSGW_LANCEDB "Enable lancedb support in RADOS Gateway" ${WITH_RADOSGW_LANCEDB_DEFAULT})

option(WITH_SYSTEM_ARROW "Use system-provided arrow" OFF)
option(WITH_SYSTEM_UTF8PROC "Use system-provided utf8proc" OFF)

# POSIX depends on DBStore:
cmake_dependent_option(WITH_RADOSGW_POSIX "POSIX backend for RADOS Gateway" ON WITH_RADOSGW_DBSTORE OFF) 

if(WITH_RADOSGW)
  find_package(EXPAT REQUIRED)
  find_package(OATH REQUIRED)

# https://curl.haxx.se/docs/install.html mentions the
# configure flags for various ssl backends
  execute_process(
    COMMAND
  "sh" "-c"
  "curl-config --configure | grep with-ssl"
  RESULT_VARIABLE NO_CURL_SSL_LINK
  ERROR_VARIABLE CURL_CONFIG_ERRORS
  )
  if (CURL_CONFIG_ERRORS)
    message(WARNING "unable to run curl-config; rgw cannot make ssl requests to external systems reliably")
  endif()

  if (NOT NO_CURL_SSL_LINK)
    message(STATUS "libcurl is linked with openssl: explicitly setting locks")
    set(WITH_CURL_OPENSSL ON)
  endif() # CURL_SSL_LINK
  execute_process(
    COMMAND
      "sh" "-c"
      "objdump -p ${OPENSSL_SSL_LIBRARY} | sed -n 's/^  SONAME  *//p'"
    OUTPUT_VARIABLE LIBSSL_SONAME
    ERROR_VARIABLE OBJDUMP_ERRORS
    RESULT_VARIABLE OBJDUMP_RESULTS
    OUTPUT_STRIP_TRAILING_WHITESPACE)
  if (OBJDUMP_RESULTS)
    message(FATAL_ERROR "can't run objdump: ${OBJDUMP_RESULTS}")
  endif()
  if (NOT OBJDUMP_ERRORS STREQUAL "")
    message(WARNING "message from objdump: ${OBJDUMP_ERRORS}")
  endif()
  execute_process(
    COMMAND
      "sh" "-c"
      "objdump -p ${OPENSSL_CRYPTO_LIBRARY} | sed -n 's/^  SONAME  *//p'"
    OUTPUT_VARIABLE LIBCRYPTO_SONAME
    ERROR_VARIABLE OBJDUMP_ERRORS
    RESULT_VARIABLE OBJDUMP_RESULTS
    OUTPUT_STRIP_TRAILING_WHITESPACE)
  if (OBJDUMP_RESULTS)
    message(FATAL_ERROR "can't run objdump: ${OBJDUMP_RESULTS}")
  endif()
  if (NOT OBJDUMP_ERRORS STREQUAL "")
    message(WARNING "message from objdump: ${OBJDUMP_ERRORS}")
  endif()
  message(STATUS "ssl soname: ${LIBSSL_SONAME}")
  message(STATUS "crypto soname: ${LIBCRYPTO_SONAME}")
  if(WITH_RADOSGW_LANCEDB)
    find_package(Cargo 1.91)
    if(NOT Cargo_FOUND)
      message(FATAL_ERROR "lancedb requires cargo >= 1.91. run install-deps.sh to install it, "
        "or build with -DWITH_RADOSGW_LANCEDB=OFF")
    endif()
  endif(WITH_RADOSGW_LANCEDB)
endif (WITH_RADOSGW)

if(WITH_RADOSGW_FDB)
 find_package(FoundationDB REQUIRED)
 include(CPM)

 CPMAddPackage("gh:eyalz800/zpp_bits@4.5.1")
 message("-- enabled zpp_bits")

endif()

#option for CephFS
option(WITH_CEPHFS "CephFS is enabled" ON)

if(NOT WIN32)
# Please specify 3.x if you want to build with a certain version of python3.
set(WITH_PYTHON3 "3" CACHE STRING "build with specified python3 version")
find_package(Python3 ${WITH_PYTHON3} EXACT REQUIRED
  COMPONENTS Interpreter Development)
if(Python3_VERSION VERSION_LESS 3.9)
  message(FATAL_ERROR "${Python3_VERSION} is not supported, please use Python 3.9 and up")
endif()

option(WITH_MGR "ceph-mgr is enabled" ON)
if(WITH_MGR)
  set(MGR_PYTHON_EXECUTABLE ${Python3_EXECUTABLE})
  set(MGR_PYTHON_LIBRARIES ${Python3_LIBRARIES})
  set(MGR_PYTHON_VERSION_MAJOR ${Python3_VERSION_MAJOR})
  set(MGR_PYTHON_VERSION_MINOR ${Python3_VERSION_MINOR})
  # Boost dependency check deferred to Boost section
endif(WITH_MGR)
endif(NOT WIN32)

option(WITH_THREAD_SAFE_RES_QUERY "res_query is thread safe" OFF)
if(WITH_THREAD_SAFE_RES_QUERY)
  set(HAVE_THREAD_SAFE_RES_QUERY 1 CACHE INTERNAL "Thread safe res_query supported.")
endif()

option(WITH_REENTRANT_STRSIGNAL "strsignal is reentrant" OFF)
if(WITH_REENTRANT_STRSIGNAL)
  set(HAVE_REENTRANT_STRSIGNAL 1 CACHE INTERNAL "Reentrant strsignal is supported.")
endif()

# -lz link into kv
find_package(ZLIB REQUIRED)

#option for EventTrace
CMAKE_DEPENDENT_OPTION(
  WITH_EVENTTRACE "Event tracing support, requires WITH_LTTNG"
  OFF "USE_LTTNG" OFF)

#option for LTTng
option(WITH_LTTNG "LTTng tracing is enabled" ON)
if(${WITH_LTTNG})
  find_package(LTTngUST REQUIRED)
  find_program(LTTNG_GEN_TP
    lttng-gen-tp
    REQUIRED)
endif(${WITH_LTTNG})

option(WITH_OSD_INSTRUMENT_FUNCTIONS OFF)

#option for Babeltrace
option(WITH_BABELTRACE "Babeltrace libraries are enabled" ON)
if(WITH_BABELTRACE)
  set(HAVE_BABELTRACE ON)
  find_package(babeltrace REQUIRED)
  set(HAVE_BABELTRACE_BABELTRACE_H ${BABELTRACE_FOUND})
  set(HAVE_BABELTRACE_CTF_EVENTS_H ${BABELTRACE_FOUND})
  set(HAVE_BABELTRACE_CTF_ITERATOR_H ${BABELTRACE_FOUND})
endif(WITH_BABELTRACE)

option(DEBUG_GATHER "C_Gather debugging is enabled" ON)
option(PG_DEBUG_REFS "PG Ref debugging is enabled" OFF)

option(WITH_TESTS "enable the build of ceph-test package scripts/binaries" ON)
set(UNIT_TESTS_BUILT ${WITH_TESTS})
set(CEPH_TEST_TIMEOUT 7200 CACHE STRING
  "Maximum time before a CTest gets killed" )

# fio
option(WITH_FIO "build with fio plugin enabled" OFF)
if(WITH_FIO)
  include(BuildFIO)
  build_fio()
endif()

if(LINUX)
  add_definitions(-D__linux__)
endif(LINUX)

# ASAN and friends
option(WITH_ASAN "build with ASAN" OFF)
if(WITH_ASAN)
  list(APPEND sanitizers "address")
  # Shared ASan/LSan runtime options: the in-tree suppression files plus the
  # flags our tests need.  Consumed by add_ceph_test() and baked into bin/ceph
  # so both ignore the same still-reachable third-party leaks.
  set(CEPH_ASAN_OPTIONS "suppressions=${CMAKE_SOURCE_DIR}/qa/asan.supp,detect_odr_violation=0"
      CACHE INTERNAL "ASAN_OPTIONS for ceph tests and the ceph CLI")
  set(CEPH_LSAN_OPTIONS "suppressions=${CMAKE_SOURCE_DIR}/qa/lsan.supp,print_suppressions=0"
      CACHE INTERNAL "LSAN_OPTIONS for ceph tests and the ceph CLI")
endif()

option(WITH_ASAN_LEAK "explicitly enable ASAN leak detection" OFF)
if(WITH_ASAN_LEAK)
  list(APPEND sanitizers "leak")
endif()

option(WITH_TSAN "build with TSAN" OFF)
if(WITH_TSAN)
  if(WITH_ASAN OR WITH_ASAN_LEAK)
    message(FATAL_ERROR "WITH_TSAN cannot be combined with WITH_ASAN or WITH_ASAN_LEAK")
  endif()
  list(APPEND sanitizers "thread")
endif()

option(WITH_UBSAN "build with UBSAN" OFF)
if(WITH_UBSAN)
  list(APPEND sanitizers "undefined_behavior")
endif()

if(sanitizers)
  find_package(Sanitizers REQUIRED ${sanitizers})
  add_compile_options(${Sanitizers_COMPILE_OPTIONS})
  # UBSan has no compiler macro like __SANITIZE_THREAD__, so tell the code
  # ourselves that a sanitizer is enabled.
  add_compile_definitions(CEPH_SANITIZED)
  string(REPLACE ";" " " sanitiers_compile_flags "${Sanitizers_COMPILE_OPTIONS}")
  string(APPEND CMAKE_EXE_LINKER_FLAGS " ${sanitiers_compile_flags}")
  string(APPEND CMAKE_SHARED_LINKER_FLAGS " ${sanitiers_compile_flags}")
endif()

# Frame pointers: cheap and reliable stack walking for profilers (perf, eBPF)
# and debuggers. Off by default for release build types, to keep production
# packages unchanged; CI/QA package builds enable it explicitly.
# (crimson always builds with frame pointers; see src/crimson/CMakeLists.txt)
if(CMAKE_BUILD_TYPE STREQUAL Debug)
  set(frame_pointers_default ON)
else()
  set(frame_pointers_default OFF)
endif()
option(WITH_FRAME_POINTERS "build with -fno-omit-frame-pointer"
  ${frame_pointers_default})
include(CheckCXXCompilerFlag)
check_cxx_compiler_flag("-mno-omit-leaf-frame-pointer"
  HAS_NO_OMIT_LEAF_FRAME_POINTER)
set(FRAME_POINTER_COMPILE_OPTIONS
  $<$<COMPILE_LANGUAGE:C,CXX>:-fno-omit-frame-pointer>)
if(HAS_NO_OMIT_LEAF_FRAME_POINTER)
  list(APPEND FRAME_POINTER_COMPILE_OPTIONS
    $<$<COMPILE_LANGUAGE:C,CXX>:-mno-omit-leaf-frame-pointer>)
endif()
if(WITH_FRAME_POINTERS)
  add_compile_options(${FRAME_POINTER_COMPILE_OPTIONS})
endif()
message(STATUS "frame pointers: ${WITH_FRAME_POINTERS}")

CMAKE_DEPENDENT_OPTION(WITH_CRIMSON_O3 "Build Crimson and Seastar with -O3" OFF
  "WITH_CRIMSON" OFF)
CMAKE_DEPENDENT_OPTION(WITH_CRIMSON_LTO "Build Crimson and Seastar with LTO" OFF
  "WITH_CRIMSON" OFF)
set(WITH_CRIMSON_PGO "OFF" CACHE STRING
  "Crimson PGO mode: OFF, GENERATE, or USE")
set_property(CACHE WITH_CRIMSON_PGO PROPERTY STRINGS OFF GENERATE USE)
set(CRIMSON_PGO_DIR "${CMAKE_BINARY_DIR}/crimson-pgo-data" CACHE PATH
  "Directory for Crimson PGO profile data")

string(TOUPPER "${WITH_CRIMSON_PGO}" _crimson_pgo_mode)
if(NOT _crimson_pgo_mode MATCHES "^(OFF|GENERATE|USE)$")
  message(FATAL_ERROR
    "Invalid WITH_CRIMSON_PGO='${WITH_CRIMSON_PGO}'; expected OFF, GENERATE, or USE")
endif()
if(NOT WITH_CRIMSON AND NOT _crimson_pgo_mode STREQUAL "OFF")
  message(WARNING
    "WITH_CRIMSON_PGO=${WITH_CRIMSON_PGO} ignored because WITH_CRIMSON is OFF")
  set(_crimson_pgo_mode "OFF")
endif()

set(CRIMSON_OPT_COMPILE_OPTIONS "")
set(CRIMSON_OPT_LINK_OPTIONS "")
if(WITH_CRIMSON)
  set(_crimson_opt_flags "")
  if(WITH_CRIMSON_O3)
    list(APPEND _crimson_opt_flags -O3)
    list(APPEND CRIMSON_OPT_LINK_OPTIONS -O3)
  endif()
  if(WITH_CRIMSON_LTO)
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
      list(APPEND _crimson_opt_flags -flto=auto)
      list(APPEND CRIMSON_OPT_LINK_OPTIONS -flto=auto)
    elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
      list(APPEND _crimson_opt_flags -flto=thin)
      list(APPEND CRIMSON_OPT_LINK_OPTIONS -flto=thin)
    else()
      message(FATAL_ERROR
        "WITH_CRIMSON_LTO is only supported with GNU or Clang compilers")
    endif()
  endif()
  if(_crimson_pgo_mode STREQUAL "GENERATE")
    file(MAKE_DIRECTORY "${CRIMSON_PGO_DIR}")
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
      list(APPEND _crimson_opt_flags
        "-fprofile-generate=${CRIMSON_PGO_DIR}"
        "-fprofile-update=atomic")
      if(CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL "12.0")
        list(APPEND _crimson_opt_flags
          "-fprofile-prefix-path=${CMAKE_BINARY_DIR}")
      endif()
      list(APPEND CRIMSON_OPT_LINK_OPTIONS
        "-fprofile-generate=${CRIMSON_PGO_DIR}")
    elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
      list(APPEND _crimson_opt_flags
        "-fprofile-instr-generate=${CRIMSON_PGO_DIR}/crimson-%p.profraw")
      list(APPEND CRIMSON_OPT_LINK_OPTIONS
        "-fprofile-instr-generate=${CRIMSON_PGO_DIR}/crimson-%p.profraw")
    else()
      message(FATAL_ERROR
        "WITH_CRIMSON_PGO is only supported with GNU or Clang compilers")
    endif()
  elseif(_crimson_pgo_mode STREQUAL "USE")
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
      if(NOT IS_DIRECTORY "${CRIMSON_PGO_DIR}")
        message(FATAL_ERROR
          "WITH_CRIMSON_PGO=USE requires existing CRIMSON_PGO_DIR directory: ${CRIMSON_PGO_DIR}")
      endif()
      list(APPEND _crimson_opt_flags
        "-fprofile-use=${CRIMSON_PGO_DIR}"
        "-fprofile-correction"
        "-Wno-error=coverage-mismatch")
      if(CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL "12.0")
        list(APPEND _crimson_opt_flags
          "-fprofile-prefix-path=${CMAKE_BINARY_DIR}")
      endif()
      list(APPEND CRIMSON_OPT_LINK_OPTIONS
        "-fprofile-use=${CRIMSON_PGO_DIR}")
    elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
      if(NOT EXISTS "${CRIMSON_PGO_DIR}/crimson.profdata")
        message(FATAL_ERROR
          "WITH_CRIMSON_PGO=USE requires merged profile data file: ${CRIMSON_PGO_DIR}/crimson.profdata")
      endif()
      list(APPEND _crimson_opt_flags
        "-fprofile-instr-use=${CRIMSON_PGO_DIR}/crimson.profdata")
      list(APPEND CRIMSON_OPT_LINK_OPTIONS
        "-fprofile-instr-use=${CRIMSON_PGO_DIR}/crimson.profdata")
    else()
      message(FATAL_ERROR
        "WITH_CRIMSON_PGO is only supported with GNU or Clang compilers")
    endif()
  endif()
  foreach(_flag IN LISTS _crimson_opt_flags)
    list(APPEND CRIMSON_OPT_COMPILE_OPTIONS "$<$<COMPILE_LANGUAGE:C,CXX>:${_flag}>")
  endforeach()
  unset(_crimson_opt_flags)
  unset(_flag)
  message(STATUS "crimson optimization flags: O3=${WITH_CRIMSON_O3} LTO=${WITH_CRIMSON_LTO} PGO=${_crimson_pgo_mode} (dir=${CRIMSON_PGO_DIR})")
endif()
unset(_crimson_pgo_mode)

# Jerasure & GF-Complete
option(WITH_SYSTEM_JERASURE "require and build with system jerasure and gf-complete" OFF)
if(WITH_SYSTEM_JERASURE)
  find_package(Jerasure REQUIRED)
endif()

# Rocksdb
option(WITH_SYSTEM_ROCKSDB "require and build with system rocksdb" OFF)
if (WITH_SYSTEM_ROCKSDB)
  find_package(RocksDB 9.10 REQUIRED)
else()
  # westmere is the oldest microarchitecture with the SSE4.2 and PCLMULQDQ
  # that RocksDB's CRC32C needs. set to ON to target the x86-64 baseline.
  if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|AMD64)$")
    set(ROCKSDB_PORTABLE "westmere" CACHE STRING
      "oldest CPU microarchitecture targeted by the bundled RocksDB")
  else()
    set(ROCKSDB_PORTABLE "ON" CACHE STRING
      "oldest CPU microarchitecture targeted by the bundled RocksDB")
  endif()
endif()

# Boost
option(WITH_SYSTEM_BOOST "require and build with system Boost" OFF)

# Boost::thread depends on Boost::atomic, so list it explicitly.
set(BOOST_COMPONENTS
  atomic chrono headers thread regex random program_options date_time
  iostreams context coroutine url)
set(BOOST_HEADER_COMPONENTS container)

if(WITH_MGR)
  list(APPEND BOOST_COMPONENTS
    python${MGR_PYTHON_VERSION_MAJOR}${MGR_PYTHON_VERSION_MINOR})
endif()
if(WITH_CRIMSON)
  list(APPEND BOOST_COMPONENTS timer)
endif()

if(WITH_LIBCEPHFS OR WITH_FUSE)
  find_package(ICU REQUIRED COMPONENTS uc i18n)
  list(APPEND BOOST_COMPONENTS locale)
endif()

set(Boost_USE_MULTITHREADED ON)

CMAKE_DEPENDENT_OPTION(WITH_BOOST_VALGRIND "Boost support for valgrind" OFF
  "NOT WITH_SYSTEM_BOOST" OFF)
# require minimally the bundled version
if(WITH_SYSTEM_BOOST)
  if(ENABLE_SHARED)
    set(Boost_USE_STATIC_LIBS OFF)
  else()
    set(Boost_USE_STATIC_LIBS ON)
  endif()
  if(BOOST_ROOT AND CMAKE_LIBRARY_ARCHITECTURE)
    set(BOOST_LIBRARYDIR "${BOOST_ROOT}/lib/${CMAKE_LIBRARY_ARCHITECTURE}")
  endif()
  find_package(Boost 1.87 COMPONENTS ${BOOST_COMPONENTS} REQUIRED)
  if(NOT ENABLE_SHARED)
    set_property(TARGET Boost::iostreams APPEND PROPERTY
      INTERFACE_LINK_LIBRARIES ZLIB::ZLIB)
  endif()
else()
  include(ProcessorCount)
  ProcessorCount(DEFAULT_BOOST_J)
  if(DEFAULT_BOOST_J EQUAL 0)
    set(DEFAULT_BOOST_J 1)
  endif()
  set(BOOST_J ${DEFAULT_BOOST_J} CACHE STRING "max jobs for Boost build") # override w/-DBOOST_J=<n>
  set(Boost_USE_STATIC_LIBS ON)
  include(BuildBoost)
  build_boost(1.87
    COMPONENTS ${BOOST_COMPONENTS} ${BOOST_HEADER_COMPONENTS})
endif()
# Set tree-wide: the macro changes the type of bp::filesystem::path in inline
# code, so a binary mixing both settings would be an ODR violation.
add_compile_definitions(BOOST_PROCESS_USE_STD_FS)
include_directories(BEFORE SYSTEM ${Boost_INCLUDE_DIRS})
if(WIN32 AND WITH_CATCH2)
  foreach(catch2_target Catch2 Catch2WithMain)
    if(TARGET ${catch2_target})
      target_include_directories(${catch2_target} SYSTEM PRIVATE
        ${PROJECT_BINARY_DIR}/include
        ${Boost_INCLUDE_DIRS})
    endif()
  endforeach()
endif()
add_library(Boost::asio INTERFACE IMPORTED)
if(WITH_LIBURING AND CMAKE_SYSTEM_VERSION VERSION_GREATER_EQUAL "5.10")
  # enable uring in boost::asio
  set_target_properties(Boost::asio PROPERTIES
    INTERFACE_COMPILE_DEFINITIONS "BOOST_ASIO_HAS_IO_URING"
    INTERFACE_LINK_LIBRARIES "Boost::headers;uring::uring")
endif()

# dashboard angular2 frontend
option(WITH_MGR_DASHBOARD_FRONTEND "Build the mgr/dashboard frontend using `npm`" ON)
CMAKE_DEPENDENT_OPTION(WITH_SYSTEM_NPM
  "Assume that dashboard build tools already installed through packages" OFF
  "WITH_MGR_DASHBOARD_FRONTEND" OFF)
if(WITH_SYSTEM_NPM)
  find_program(NPM_EXECUTABLE npm
    REQUIRED)
endif()
set(DASHBOARD_FRONTEND_LANGS "ALL" CACHE STRING
  "List of comma separated ceph-dashboard frontend languages to build. \
  Use value `ALL` to build all languages")
CMAKE_DEPENDENT_OPTION(WITH_MGR_ROOK_CLIENT "Enable the mgr's Rook support" ON
  "WITH_MGR" OFF)

include_directories(SYSTEM ${PROJECT_BINARY_DIR}/include)

find_package(Threads REQUIRED)

option(WITH_SELINUX "build SELinux policy" OFF)
if(WITH_SELINUX)
  find_file(SELINUX_MAKEFILE selinux/devel/Makefile
    PATH /usr/share)
  if(NOT SELINUX_MAKEFILE)
    message(FATAL_ERROR "Can't find selinux's Makefile")
  endif()
  add_subdirectory(selinux)
endif(WITH_SELINUX)

# enables testing and creates Make check command
add_custom_target(tests
  COMMENT "Building tests")
enable_testing()
set(CMAKE_CTEST_COMMAND ctest)
add_custom_target(check
  COMMAND ${CMAKE_CTEST_COMMAND}
  DEPENDS tests)

option(WITH_SYSTEMD "build with systemd support" ON)

add_subdirectory(src)

add_subdirectory(qa)
add_subdirectory(doc)
add_subdirectory(ReleaseNotes)
if(WITH_MANPAGE)
  add_subdirectory(man)
endif(WITH_MANPAGE)

if(WITH_SYSTEMD)
  add_subdirectory(systemd)
endif()

if(LINUX)
  add_subdirectory(etc/sysctl)
endif()

option(WITH_GRAFANA "install grafana dashboards" OFF)
add_subdirectory(monitoring/ceph-mixin)

include(CTags)
option(CTAG_EXCLUDES "Exclude files/directories when running ctag.")
add_tags(ctags
  SRC_DIR src
  TAG_FILE tags
  EXCLUDE_OPTS ${CTAG_EXCLUDES}
  EXCLUDES "*.js" "*.css" ".tox" "python-common/build")
add_custom_target(tags DEPENDS ctags)
