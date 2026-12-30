#!/bin/sh -ex

relpath=$(dirname $0)/../../../src/test/pybind

if [ -n "${VALGRIND}" ]; then
  # librbd is unloaded before the leak check: keep the symbols of unloaded
  # libraries, the suppressions need them
  valgrind ${VALGRIND} --suppressions=${TESTDIR}/valgrind.supp \
    --keep-debuginfo=yes \
    --errors-for-leak-kinds=definite --error-exitcode=1 \
    python3 -m pytest -v $relpath/test_rbd.py "$@"
else
    python3 -m pytest -v $relpath/test_rbd.py "$@"
fi
exit 0
