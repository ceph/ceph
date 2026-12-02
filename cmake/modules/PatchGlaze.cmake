function(glaze_compat_replace path before after)
  file(READ "${GLAZE_PATCH_SOURCE_DIR}/${path}" original)
  string(REPLACE "${before}" "${after}" patched "${original}")
  if(NOT "${original}" STREQUAL "${patched}")
    file(WRITE "${GLAZE_PATCH_SOURCE_DIR}/${path}" "${patched}")
  endif()
endfunction()

# Retain Ceph's CMake minimum after Glaze's upstream ut test dependency bump:
# https://github.com/stephenberry/glaze/pull/2757
glaze_compat_replace(CMakeLists.txt
  "cmake_minimum_required(VERSION 3.31)"
  "cmake_minimum_required(VERSION 3.22.1)")

# Use trailing constraints so Clang 16 matches the assignment declaration and definition:
glaze_compat_replace(include/glaze/json/generic_fwd.hpp
  [=[      template <class T>
         requires(assignable_generic_type<generic_json<Mode, MapType>, T>)
      generic_json& operator=(T&& value);]=]
  [=[      template <class T>
      generic_json& operator=(T&& value)
         requires(assignable_generic_type<generic_json<Mode, MapType>, T>);]=])
glaze_compat_replace(include/glaze/json/generic.hpp
  [=[   template <class T>
      requires(assignable_generic_type<generic_json<Mode, MapType>, T>)
   generic_json<Mode, MapType>& generic_json<Mode, MapType>::operator=(T&& value)]=]
  [=[   template <class T>
   generic_json<Mode, MapType>& generic_json<Mode, MapType>::operator=(T&& value)
      requires(assignable_generic_type<generic_json<Mode, MapType>, T>)]=])
