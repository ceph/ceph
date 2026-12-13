#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
  cat >&2 <<'EOF'
Usage: run-rgw-salad-checks.sh [options]

Run SALad unit tests and optional milestone diagnostics. The optional tools are
not build dependencies; each mode fails clearly when its tool is unavailable.

Options:
  --build DIR       Ceph build directory, default ./build
  --output DIR      diagnostic output directory, default BUILD/salad-checks
  --trace-test NAME test suffix for strace/heaptrack, default operation
  --unit            run the standalone unit tests (the default)
  --fdb             include the live FoundationDB unit test
  --model           model-check the authority protocols with TLC
  --strace          record a syscall summary for the operation tests
  --heaptrack       record allocations for the operation tests
  --coverage        render existing coverage data with gcovr
  --all             run unit, strace, and heaptrack modes
  -h, --help        show this help

Coverage mode expects a build configured with coverage instrumentation. It
does not silently rebuild Ceph with different compiler flags.

Optional environment:
  SALAD_RUNTIME_LIBRARY_PATH  prepend compiler runtime directories, such as
                              /opt/gcc-latest/lib64 for an experimental GCC
  SALAD_GCOV                  gcov command matching the instrumenting compiler
  SALAD_TLA2TOOLS_JAR         path to the official TLA+ tools jar
EOF
}

build_dir=build
output_dir=
trace_test_name=operation
run_unit=0
run_fdb=0
run_model=0
run_strace=0
run_heaptrack=0
run_coverage=0
selected=0

while [[ $# -ne 0 ]]; do
  case "$1" in
    --build)
      [[ $# -ge 2 ]] || { usage; exit 2; }
      build_dir=$2
      shift 2
      ;;
    --output)
      [[ $# -ge 2 ]] || { usage; exit 2; }
      output_dir=$2
      shift 2
      ;;
    --trace-test)
      [[ $# -ge 2 ]] || { usage; exit 2; }
      trace_test_name=$2
      shift 2
      ;;
    --unit)
      run_unit=1
      selected=1
      shift
      ;;
    --fdb)
      run_fdb=1
      selected=1
      shift
      ;;
    --model)
      run_model=1
      selected=1
      shift
      ;;
    --strace)
      run_strace=1
      selected=1
      shift
      ;;
    --heaptrack)
      run_heaptrack=1
      selected=1
      shift
      ;;
    --coverage)
      run_coverage=1
      selected=1
      shift
      ;;
    --all)
      run_unit=1
      run_strace=1
      run_heaptrack=1
      selected=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown option: $1" >&2
      usage
      exit 2
      ;;
  esac
done

if [[ "${selected}" -eq 0 ]]; then
  run_unit=1
fi

if [[ -z "${output_dir}" ]]; then
  output_dir="${build_dir}/salad-checks"
fi

bin_dir="${build_dir}/bin"
trace_test="${bin_dir}/unittest_rgw_salad_${trace_test_name}"

if [[ -n "${SALAD_RUNTIME_LIBRARY_PATH:-}" ]]; then
  export LD_LIBRARY_PATH="${SALAD_RUNTIME_LIBRARY_PATH}:${LD_LIBRARY_PATH:-}"
fi

require_command() {
  if ! command -v "$1" > /dev/null; then
    echo "error: $1 is required for this check" >&2
    exit 1
  fi
}

require_executable() {
  if [[ ! -x "$1" ]]; then
    echo "error: missing test executable: $1" >&2
    echo "hint: build the corresponding test target" >&2
    exit 1
  fi
}

mkdir -p "${output_dir}"
source_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)

if [[ "${run_unit}" -eq 1 ]]; then
  manifest="${build_dir}/src/test/rgw/salad/unit-tests.txt"
  if [[ ! -r "${manifest}" ]]; then
    echo "error: missing configured test manifest: ${manifest}" >&2
    echo "hint: configure the build with SALAD and Catch2 enabled" >&2
    exit 1
  fi

  while IFS= read -r test_name; do
    test="${bin_dir}/${test_name}"
    require_executable "${test}"
    "${test}"
  done < "${manifest}"
fi

if [[ "${run_fdb}" -eq 1 ]]; then
  fdb_tests=(fdb fdb_runtime)

  for test_name in "${fdb_tests[@]}"; do
    test="${bin_dir}/unittest_rgw_salad_${test_name}"
    require_executable "${test}"
    "${test}"
  done
fi

if [[ "${run_model}" -eq 1 ]]; then
  require_command java

  if [[ -z "${SALAD_TLA2TOOLS_JAR:-}" ||
        ! -r "${SALAD_TLA2TOOLS_JAR}" ]]; then
    echo "error: --model requires a readable SALAD_TLA2TOOLS_JAR" >&2
    exit 1
  fi

  model_dir="${source_dir}/src/rgw/salad/model"
  models=(MetadataAuthority CatalogExecutionFence CatalogShardTransition)

  for model in "${models[@]}"; do
    model_output="${output_dir}/${model}-states"
    mkdir -p "${model_output}"

    java -XX:+UseParallelGC -jar "${SALAD_TLA2TOOLS_JAR}" \
      -workers 6 -metadir "${model_output}" \
      -config "${model_dir}/${model}.cfg" \
      "${model_dir}/${model}.tla"
  done
fi


if [[ "${run_strace}" -eq 1 ]]; then
  require_command strace
  require_executable "${trace_test}"
  strace -f -c -o "${output_dir}/strace-summary.txt" \
    "${trace_test}"
fi

if [[ "${run_heaptrack}" -eq 1 ]]; then
  require_command heaptrack
  require_command heaptrack_print
  require_executable "${trace_test}"
  heaptrack --record-only -o "${output_dir}/heaptrack" "${trace_test}" \
    > "${output_dir}/heaptrack.log" 2>&1
  heaptrack_print "${output_dir}/heaptrack.zst" \
    > "${output_dir}/heaptrack-summary.txt"
fi

if [[ "${run_coverage}" -eq 1 ]]; then
  require_command gcovr

  if ! find "${build_dir}" -name '*.gcda' -print -quit | grep -q .; then
    echo "error: ${build_dir} has no coverage data (.gcda files)" >&2
    echo "hint: run the tests in a coverage-instrumented build first" >&2
    exit 1
  fi

  gcov_command=${SALAD_GCOV:-gcov}
  if [[ -z "${SALAD_GCOV:-}" ]]; then
    cxx_compiler=$(sed -n \
      's/^CMAKE_CXX_COMPILER:[^=]*=//p' "${build_dir}/CMakeCache.txt")
    compiler_gcov="$(dirname "${cxx_compiler}")/gcov"

    if [[ -x "${compiler_gcov}" ]]; then
      gcov_command=${compiler_gcov}
    fi
  fi

  gcovr --root "${source_dir}" \
    --object-directory "${build_dir}" \
    --gcov-executable "${gcov_command}" \
    --filter 'src/rgw/salad/' \
    --filter 'src/test/rgw/salad/' \
    --html-details "${output_dir}/coverage.html" \
    --json "${output_dir}/coverage.json" \
    --print-summary
fi
