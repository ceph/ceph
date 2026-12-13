#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
  cat >&2 <<'EOF'
Usage: run-rgw-salad-live.sh -- command [args...]

Starts a local RGW with vstart.sh, waits for the RGW endpoint, runs the
specified command, and then stops the cluster with stop.sh.

The command after -- performs the live check. The wrapper only manages RGW
startup, readiness, and shutdown.

Run from a Ceph build directory where ../src points at the source tree, or set:
  CEPH_SOURCE_DIR=/path/to/ceph

Optional environment:
  SALAD_RUNTIME_LIBRARY_PATH  prepend compiler runtime directories, such as
                              /opt/gcc-latest/lib64 for an experimental GCC
  RGW_SALAD_ENDPOINT       endpoint to wait for, default http://127.0.0.1:8000
  RGW_SALAD_WAIT_SECONDS   readiness timeout, default 60
  RGW_SALAD_RGWS           number of RGW processes, default 1
  RGW_SALAD_OSDS           number of OSD processes, default 1
  RGW_SALAD_VSTART_DEBUG   pass vstart --debug, default 1
  RGW_SALAD_VSTART_CONFIGS semicolon-separated vstart -o config values
  RGW_SALAD_VSTART_COMPRESSION
                          vstart RGW placement compression plugin

Example:
  ../src/test/rgw/salad/run-rgw-salad-live.sh -- \
    curl --fail --silent --show-error http://127.0.0.1:8000/
EOF
}

if [[ "${1:-}" != "--" ]]; then
  usage
  exit 2
fi

shift

if [[ $# -eq 0 ]]; then
  usage
  exit 2
fi

if [[ -n "${SALAD_RUNTIME_LIBRARY_PATH:-}" ]]; then
  export LD_LIBRARY_PATH="${SALAD_RUNTIME_LIBRARY_PATH}:${LD_LIBRARY_PATH:-}"
fi

source_dir="${CEPH_SOURCE_DIR:-../src}"
src_dir="${source_dir}"

if [[ ! -x "${src_dir}/vstart.sh" && -x "${source_dir}/src/vstart.sh" ]]; then
  src_dir="${source_dir}/src"
fi

vstart="${src_dir}/vstart.sh"
stop="${src_dir}/stop.sh"
endpoint="${RGW_SALAD_ENDPOINT:-http://127.0.0.1:8000}"
wait_seconds="${RGW_SALAD_WAIT_SECONDS:-60}"
rgws="${RGW_SALAD_RGWS:-1}"
osds="${RGW_SALAD_OSDS:-1}"
vstart_debug="${RGW_SALAD_VSTART_DEBUG:-1}"

if [[ ! "${endpoint}" =~ ^https?://[^/:]+:([0-9]+)(/.*)?$ ]]; then
  echo "error: RGW_SALAD_ENDPOINT must name an explicit local port" >&2
  exit 2
fi

rgw_port="${BASH_REMATCH[1]}"
rgw_pid_file="out/radosgw.${rgw_port}.pid"
rgw_admin_socket="out/radosgw.${rgw_port}.asok"

if [[ ! -x "${vstart}" ]]; then
  echo "error: vstart.sh is not executable at ${vstart}" >&2
  echo "hint: run from a build directory or set CEPH_SOURCE_DIR" >&2
  exit 1
fi

if [[ ! -x "${stop}" ]]; then
  echo "error: stop.sh is not executable at ${stop}" >&2
  echo "hint: run from a build directory or set CEPH_SOURCE_DIR" >&2
  exit 1
fi

if ! [[ "${wait_seconds}" =~ ^[0-9]+$ ]] || [[ "${wait_seconds}" -eq 0 ]]; then
  echo "error: RGW_SALAD_WAIT_SECONDS must be a positive integer" >&2
  exit 2
fi

if ! [[ "${rgws}" =~ ^[0-9]+$ ]] || [[ "${rgws}" -eq 0 ]]; then
  echo "error: RGW_SALAD_RGWS must be a positive integer" >&2
  exit 2
fi

if ! [[ "${osds}" =~ ^[0-9]+$ ]] || [[ "${osds}" -eq 0 ]]; then
  echo "error: RGW_SALAD_OSDS must be a positive integer" >&2
  exit 2
fi

case "${vstart_debug}" in
  0|false|False|FALSE|no|No|NO)
    vstart_debug=0
    ;;
  1|true|True|TRUE|yes|Yes|YES)
    vstart_debug=1
    ;;
  *)
    echo "error: RGW_SALAD_VSTART_DEBUG must be a boolean" >&2
    exit 2
    ;;
esac

if ! command -v curl > /dev/null; then
  echo "error: curl is required to wait for ${endpoint}" >&2
  exit 1
fi

if curl --silent --max-time 1 --output /dev/null "${endpoint}"; then
  echo "error: RGW_SALAD_ENDPOINT is already serving: ${endpoint}" >&2
  exit 1
fi

if [[ -s "${rgw_pid_file}" ]] &&
   kill -0 "$(< "${rgw_pid_file}")" 2> /dev/null; then
  echo "error: an RGW process already owns ${rgw_pid_file}" >&2
  exit 1
fi

rm -f -- "${rgw_pid_file}" "${rgw_admin_socket}"

missing_build_binaries=()
required_build_binaries=(
  bin/ceph
  bin/ceph-authtool
  bin/ceph-conf
  bin/ceph-mon
  bin/ceph-osd
  bin/crushtool
  bin/monmaptool
  bin/osdmaptool
  bin/radosgw-admin
  bin/radosgw
)

for binary in "${required_build_binaries[@]}"; do
  if [[ ! -x "${binary}" ]]; then
    missing_build_binaries+=("${binary}")
  fi
done

if [[ "${#missing_build_binaries[@]}" -ne 0 ]]; then
  echo "error: live RGW tests require vstart runtime binaries in this build" >&2
  printf 'missing: %s\n' "${missing_build_binaries[@]}" >&2
  echo "hint: use a build directory that already has RGW/vstart targets built" >&2
  exit 1
fi

ceph_python="$(sed -n '1s/^#!//p' bin/ceph)"
if [[ -z "${ceph_python}" || ! -x "${ceph_python}" ]]; then
  ceph_python=python3
fi

if ! PYTHONPATH="${PWD}/lib/cython_modules/lib.3:${PYTHONPATH:-}" \
     LD_LIBRARY_PATH="${PWD}/lib:${LD_LIBRARY_PATH:-}" \
     "${ceph_python}" -c 'import rados; rados.Rados' > /dev/null 2>&1; then
  echo "error: live RGW tests require the built Python rados binding" >&2
  echo "hint: build cython_rados in this build directory" >&2
  exit 1
fi

started=0

cleanup() {
  local status=$?
  trap - EXIT INT TERM

  if [[ "${started}" -eq 1 ]]; then
    "${stop}" rgw osd mon || echo "warning: ${stop} failed" >&2
  fi

  exit "${status}"
}

trap cleanup EXIT INT TERM

started=1
vstart_args=(--new -x --localhost --bluestore)
vstart_args+=(--rgw_port "${rgw_port}")
if [[ -n "${RGW_SALAD_VSTART_COMPRESSION:-}" ]]; then
  vstart_args+=(--rgw_compression "${RGW_SALAD_VSTART_COMPRESSION}")
fi
if [[ "${vstart_debug}" -eq 1 ]]; then
  vstart_args=(--debug "${vstart_args[@]}")
fi
if [[ -n "${RGW_SALAD_VSTART_CONFIGS:-}" ]]; then
  IFS=';' read -r -a vstart_configs <<< "${RGW_SALAD_VSTART_CONFIGS}"
  for config in "${vstart_configs[@]}"; do
    if [[ -n "${config}" ]]; then
      vstart_args+=(-o "${config}")
    fi
  done
fi

MGR=0 MDS=0 OSD="${osds}" RGW="${rgws}" \
  "${vstart}" "${vstart_args[@]}"

if [[ ! -s "${rgw_pid_file}" ]] ||
   ! kill -0 "$(< "${rgw_pid_file}")" 2> /dev/null; then
  echo "error: vstart did not leave a live RGW for ${endpoint}" >&2
  exit 1
fi

deadline=$((SECONDS + wait_seconds))
until curl --silent --max-time 2 --output /dev/null "${endpoint}"; do
  if [[ "${SECONDS}" -ge "${deadline}" ]]; then
    echo "error: RGW endpoint did not become ready: ${endpoint}" >&2
    exit 1
  fi
  sleep 1
done

"$@"
