set(sphinx_input)
set(sphinx_output)
set(sphinx_output_dir ${CMAKE_BINARY_DIR}/doc/man)

if(WITH_CEPH_NEWS)
  add_subdirectory(7)
else()
  # man/conf.py reads this tag.
  set(sphinx_tags -t no_ceph_news)
endif()
add_subdirectory(8)

# ceph-news(7) shows the release notes with the Sphinx extension
# ceph_release_notes. Build the man pages again when a note file, the
# script or the extension changes. CONFIGURE_DEPENDS finds a new note file.
# The modification time of a directory changes when a file is added or
# removed. Thus the directories are also inputs.
file(GLOB release_notes CONFIGURE_DEPENDS
  ${CMAKE_SOURCE_DIR}/ReleaseNotes/next/*.yaml
  ${CMAKE_SOURCE_DIR}/ReleaseNotes/release/*.yaml)
list(APPEND sphinx_input
  ${release_notes}
  ${CMAKE_SOURCE_DIR}/ReleaseNotes/next
  ${CMAKE_SOURCE_DIR}/ReleaseNotes/release
  ${CMAKE_SOURCE_DIR}/ReleaseNotes/sections.yaml
  ${CMAKE_SOURCE_DIR}/ReleaseNotes/generate-release-doc.py
  ${CMAKE_SOURCE_DIR}/doc/_ext/ceph_release_notes.py
  ${CMAKE_SOURCE_DIR}/man/conf.py)

add_custom_command(
  OUTPUT ${sphinx_output}
  COMMAND ${SPHINX_BUILD} -b man -t man ${sphinx_tags} -d ${CMAKE_BINARY_DIR}/doc/doctrees -c ${CMAKE_SOURCE_DIR}/man ${CMAKE_CURRENT_SOURCE_DIR} ${sphinx_output_dir}
  DEPENDS ${sphinx_input})

add_custom_target(
  manpages ALL
  DEPENDS ${sphinx_output}
  COMMENT "manpages building")
