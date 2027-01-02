include(CMakeParseArguments)

# ensure that we are using the exact python version specified by
# 'WITH_PYTHON3', in case some included 3rd party libraries call
# 'find_package(Python3 ...) without specifying the exact version number. if
# the building host happens to have a higher version of python3, that version
# would be picked up instead by find_package(Python3). and that is not want we
# expect.
find_package(Python3 ${WITH_PYTHON3} EXACT
  QUIET
  REQUIRED
  COMPONENTS Interpreter)

function(distutils_install_module name)
  set(py_srcs setup.py README.rst requirements.txt test-requirements.txt bin ${name})
  foreach(src ${py_srcs})
    if(EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/${src})
      list(APPEND py_clone ${CMAKE_CURRENT_BINARY_DIR}/${src})
      add_custom_command(
        OUTPUT ${src}
        DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/${src}
        COMMAND ${CMAKE_COMMAND} -E create_symlink ${CMAKE_CURRENT_SOURCE_DIR}/${src} ${src})
    endif()
  endforeach()
  if(NOT TARGET ${name}-clone)
    add_custom_target(${name}-clone ALL
      DEPENDS ${py_clone})
  endif()
  cmake_parse_arguments(DU "" "INSTALL_SCRIPT" "" ${ARGN})
  install(CODE "
    set(options --prefix=${CMAKE_INSTALL_PREFIX})
    if(DEFINED ENV{DESTDIR})
      if(EXISTS /etc/debian_version)
        list(APPEND options --install-layout=deb)
      endif()
      list(APPEND options
        --root=\$ENV{DESTDIR}
        --single-version-externally-managed)
    endif()
    if(NOT \"${DU_INSTALL_SCRIPT}\" STREQUAL \"\")
      list(APPEND options --install-script=${DU_INSTALL_SCRIPT})
    endif()
    execute_process(
    COMMAND ${Python3_EXECUTABLE}
        setup.py install \${options}
    WORKING_DIRECTORY \"${CMAKE_CURRENT_BINARY_DIR}\")")
endfunction(distutils_install_module)

# Set PY_CC, PY_CXX, PY_CPPFLAGS, PY_LDSHARED and PY_LDFLAGS for setuptools.
# They are lists: add_custom_command() would quote a string like "ccache gcc"
# as one word.
macro(distutils_set_env)
  # setuptools runs the compiler itself, so CMake can't add RULE_LAUNCH_*.
  get_property(compiler_launcher GLOBAL PROPERTY RULE_LAUNCH_COMPILE)
  get_property(link_launcher GLOBAL PROPERTY RULE_LAUNCH_LINK)
  # CC="ccache gcc" sets CMAKE_C_COMPILER to ccache and *_ARG1 to " gcc".
  string(STRIP "${CMAKE_C_COMPILER_ARG1}" c_compiler_arg1)
  string(STRIP "${CMAKE_CXX_COMPILER_ARG1}" cxx_compiler_arg1)
  set(PY_CC ${compiler_launcher} ${CMAKE_C_COMPILER} ${c_compiler_arg1})
  set(PY_CXX ${compiler_launcher} ${CMAKE_CXX_COMPILER} ${cxx_compiler_arg1})
  # The defines wipe out __Pyx_check_single_interpreter().
  set(PY_CPPFLAGS -iquote${CMAKE_SOURCE_DIR}/src/include
    -D'void0=dead_function\(void\)'
    -D'__Pyx_check_single_interpreter\(ARG\)=ARG\#\#0')
  cmake_parse_arguments(DU "DISABLE_VTA" "" "" ${ARGN})
  if(DU_DISABLE_VTA AND HAS_VTA)
    list(APPEND PY_CPPFLAGS -fno-var-tracking-assignments)
  endif()
  set(PY_LDSHARED ${link_launcher} ${CMAKE_C_COMPILER} ${c_compiler_arg1} -shared)
  # CMake 3.29+ applies CMAKE_LINKER_TYPE to its own targets only.
  if(DEFINED CMAKE_C_USING_LINKER_${CMAKE_LINKER_TYPE})
    list(APPEND PY_LDSHARED ${CMAKE_C_USING_LINKER_${CMAKE_LINKER_TYPE}})
  endif()
  string(REPLACE " " ";" PY_LDFLAGS "${CMAKE_SHARED_LINKER_FLAGS}")
  list(APPEND PY_LDFLAGS -L${CMAKE_LIBRARY_OUTPUT_DIRECTORY})
endmacro(distutils_set_env)

function(distutils_add_cython_module target name src)
  distutils_set_env(${ARGN})
  list(APPEND PY_CPPFLAGS -w)

  execute_process(COMMAND "${Python3_EXECUTABLE}" -c
    "import sysconfig; print(sysconfig.get_config_var('EXT_SUFFIX'))"
    RESULT_VARIABLE result
    OUTPUT_VARIABLE ext_suffix
    ERROR_VARIABLE error
    OUTPUT_STRIP_TRAILING_WHITESPACE)
  if(NOT result EQUAL 0)
    message(FATAL_ERROR "Unable to tell python extension's suffix: ${error}")
  endif()
  set(output_dir "${CYTHON_MODULE_DIR}/lib.3")
  set(setup_py ${CMAKE_CURRENT_SOURCE_DIR}/setup.py)
  if(DEFINED ENV{VERBOSE})
    set(maybe_verbose --verbose)
  endif()
  add_custom_command(
    OUTPUT ${output_dir}/${name}${ext_suffix}
    COMMAND
    env
    CC="${PY_CC}"
    CXX="${PY_CXX}"
    # Set but empty: keeps an exported CFLAGS out of setuptools.
    CFLAGS=""
    CPPFLAGS="${PY_CPPFLAGS}"
    LDSHARED="${PY_LDSHARED}"
    LDFLAGS="${PY_LDFLAGS}"
    CYTHON_BUILD_DIR=${CMAKE_CURRENT_BINARY_DIR}
    CEPH_LIBDIR=${CMAKE_LIBRARY_OUTPUT_DIRECTORY}
    ${Python3_EXECUTABLE} ${setup_py}
    build ${maybe_verbose} --build-base ${CYTHON_MODULE_DIR}
    --build-platlib ${output_dir}
    MAIN_DEPENDENCY ${src}
    DEPENDS ${setup_py}
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
  add_custom_target(${target} ALL
    DEPENDS ${output_dir}/${name}${ext_suffix})
endfunction(distutils_add_cython_module)

function(distutils_install_cython_module name)
  distutils_set_env(${ARGN})
  # set(ENV) below needs strings; a list would put ';' into the environment.
  foreach(var PY_CC PY_CXX PY_CPPFLAGS PY_LDSHARED PY_LDFLAGS)
    list(JOIN ${var} " " ${var})
  endforeach()
  if(DEFINED ENV{VERBOSE})
    set(maybe_verbose --verbose)
  endif()
  install(CODE "
    set(ENV{CC} \"${PY_CC}\")
    set(ENV{CXX} \"${PY_CXX}\")
    set(ENV{CPPFLAGS} \"${PY_CPPFLAGS}\")
    set(ENV{LDSHARED} \"${PY_LDSHARED}\")
    set(ENV{LDFLAGS} \"${PY_LDFLAGS}\")
    set(ENV{CYTHON_BUILD_DIR} \"${CMAKE_CURRENT_BINARY_DIR}\")
    set(ENV{CEPH_LIBDIR} \"${CMAKE_LIBRARY_OUTPUT_DIRECTORY}\")

    set(options
      --prefix=${CMAKE_INSTALL_PREFIX}
      --use-pep517
      --no-build-isolation
      --no-deps
      --ignore-installed)
    if(DEFINED ENV{DESTDIR})
      if(EXISTS /etc/debian_version)
        list(APPEND env_vars \"DEB_PYTHON_INSTALL_LAYOUT=deb\")
      endif()
      list(APPEND options --root=\$ENV{DESTDIR})
    else()
      list(APPEND options --root=/)
    endif()
    execute_process(
       COMMAND env \${env_vars}
           ${Python3_EXECUTABLE} -m pip install
           \${options}
           ${maybe_verbose}
           ${CMAKE_CURRENT_SOURCE_DIR}
       WORKING_DIRECTORY \"${CMAKE_CURRENT_BINARY_DIR}\"
       RESULT_VARIABLE install_res)
    if(NOT \"\${install_res}\" STREQUAL 0)
      message(FATAL_ERROR \"Failed to build and install ${name} python module\")
    endif()
  ")
endfunction(distutils_install_cython_module)
