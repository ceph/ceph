include(Distutils)

set(CYTHON_MODULE_DIR ${CMAKE_LIBRARY_OUTPUT_DIRECTORY}/cython_modules)

find_package(Cython REQUIRED)

add_subdirectory(rados)
add_custom_target(cython_modules ALL
  DEPENDS cython_rados)

if(WITH_RBD)
  add_subdirectory(rbd)
  add_dependencies(cython_modules cython_rbd)
endif()
if(WITH_LIBCEPHFS)
  add_subdirectory(cephfs)
  add_dependencies(cython_modules cython_cephfs)
endif()
if(WITH_RADOSGW)
  add_subdirectory(rgw)
  add_dependencies(cython_modules cython_rgw)
endif()

# if CMAKE_INSTALL_PREFIX is an empty string, must replace
# it with "/" to make PYTHON_INSTALL_TEMPLATE an absolute path to be
# consistent with all other installation paths.
if(CMAKE_INSTALL_PREFIX)
  set(PYTHON_INSTALL_TEMPLATE "${CMAKE_INSTALL_PREFIX}")
else(CMAKE_INSTALL_PREFIX)
  set(PYTHON_INSTALL_TEMPLATE "/")
endif(CMAKE_INSTALL_PREFIX)

execute_process(
  COMMAND
  ${Python3_EXECUTABLE} -c
    "import sysconfig;\
     print(\
     sysconfig.get_path(\
     scheme='deb_system' in sysconfig.get_scheme_names() and 'deb_system' or 'posix_prefix',\
     name='purelib',\
     vars=\
     {'base': '${PYTHON_INSTALL_TEMPLATE}',\
      'py_version_short': sysconfig.get_config_var('py_version_short')}))"
  OUTPUT_VARIABLE "PYTHON3_INSTDIR"
  OUTPUT_STRIP_TRAILING_WHITESPACE)

install(FILES
  ceph_argparse.py
  ceph_daemon.py
  DESTINATION ${PYTHON3_INSTDIR})

if(WITH_MGR)
  # ceph-mgr loads libcrypto before embedded Python imports ssl.
  if(NOT CMAKE_CROSSCOMPILING AND NOT OPENSSL_CRYPTO_LIBRARY MATCHES "\\.a$")
    include(CheckCSourceRuns)
    include(CMakePushCheckState)
    cmake_push_check_state(RESET)
    set(CMAKE_REQUIRED_LIBRARIES OpenSSL::Crypto Python3::Python)
    unset(MGR_SSL_WORKS CACHE)
    check_c_source_runs([[
      #include <Python.h>
      #include <openssl/crypto.h>

      int main(void) {
        /* Keep libcrypto linked even with --as-needed. */
        if (!OpenSSL_version_num())
          return 1;
        Py_Initialize();
        return PyRun_SimpleString("import ssl; ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)");
      }
    ]] MGR_SSL_WORKS)
    cmake_pop_check_state()
    if(NOT MGR_SSL_WORKS)
      message(FATAL_ERROR "Embedded Python SSL check failed with ${OPENSSL_CRYPTO_LIBRARY}")
    endif()
  endif()
  add_subdirectory(mgr)
endif(WITH_MGR)
