#!/usr/bin/env bash
#
# Ceph - scalable distributed file system
#
# Author: Gabriel BenHanokh <gbenhano@redhat.com>
#
# This is free software; you can redistribute it and/or
# modify it under the terms of the GNU Lesser General Public
# License version 2.1, as published by the Free Software
# Foundation.  See file COPYING.
#

set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/kvrgw-common.sh
source "${ROOT}/scripts/kvrgw-common.sh"
CLEAN=0
PERF=0
INSTANCES="${KVRGW_INSTANCES}"
usage() {
  cat <<EOF
Usage: $(basename "$0") [OPTIONS] [N]
  N  frontend instances (default 1). GW :9080, frontends :9081+
Options: --clean|-c  --perf  --instances N  --help|-h
EOF
}
while [[ $# -gt 0 ]]; do
  case "$1" in
    --clean|-c) CLEAN=1; shift ;;
    --perf) PERF=1; shift ;;
    --instances) INSTANCES="$2"; shift 2 ;;
    --help|-h) usage; exit 0 ;;
    *)
      if [[ "$1" =~ ^[0-9]+$ ]]; then INSTANCES="$1"; shift
      else echo "Unknown: $1" >&2; exit 1; fi ;;
  esac
done
[[ "${INSTANCES}" -ge 1 ]] || { echo "N>=1 required" >&2; exit 1; }
kvrgw_register_instances "${INSTANCES}"
kvrgw_ensure_dirs
kvrgw_stop_servers "${INSTANCES}"
if [[ "${CLEAN}" -eq 1 ]]; then
  kvrgw_clean_fdb
  rm -rf "${DATA_ROOT}" && mkdir -p "${DATA_ROOT}"
fi
kvrgw_start_fdb
if [[ "${CLEAN}" -eq 1 ]]; then
  # A clean install has no [P] lane ranges: kvrgw_clean_fdb wiped the cluster.
  # The lane count is lane_count of the FDB-Config (no default).
  RC_LANES="$(kvrgw_lane_count)"
  RC_LOG="${ROOT}/.logs/rangeconfig.log"
  mkdir -p "${ROOT}/.logs"
  echo "=== $(date -u +%FT%TZ) reload.sh --clean: applying P: lane ranges ===" >>"${RC_LOG}"
  echo -e "${BLUE}=================================================================${NC}"
  echo -e "${BLUE}>>> RANGECONFIG: applying P: lane ranges (log: ${RC_LOG})${NC}"
  echo -e "${BLUE}=================================================================${NC}"
  bash "${ROOT}/scripts/set_p_lanes.sh" --lanes "${RC_LANES}" 2>&1 \
    | tee >(sed -u 's/\x1b\[[0-9;]*m//g' >>"${RC_LOG}")
  # The config is stored at once, but data distribution relocates the lane
  # shards in the background: wait (bounded) so the load does not overlap it.
  echo ">>> RANGECONFIG: waiting for data distribution to settle (max 120s)"
  rc_settled=0
  for _ in $(seq 1 60); do
    if kvrgw_fdbcli "status json" 2>/dev/null | python3 -c '
import json, sys
m = json.load(sys.stdin)["cluster"]["data"]["moving_data"]
sys.exit(0 if m["in_flight_bytes"] == 0 and m["in_queue_bytes"] == 0 else 1)
' 2>/dev/null; then
      rc_settled=1
      break
    fi
    sleep 2
  done
  if [[ "${rc_settled}" -eq 1 ]]; then
    echo -e "${GREEN}>>> RANGECONFIG: done, data distribution settled${NC}" \
      | tee >(sed -u 's/\x1b\[[0-9;]*m//g' >>"${RC_LOG}")
  else
    echo -e "${BLUE}>>> RANGECONFIG: done, data distribution still moving after 120s (continuing)${NC}" \
      | tee >(sed -u 's/\x1b\[[0-9;]*m//g' >>"${RC_LOG}")
  fi
fi
kvrgw_build
if [[ "${PERF}" -eq 1 ]]; then
  echo "Perf mode: FDB healthy, binary ready at ${ROOT}/build/kv-rgw-backend"
  exit 0
fi
kvrgw_start_servers "${INSTANCES}"
kvrgw_add_tenant
kvrgw_verify
kvrgw_run_fast_tests
kvrgw_print_report
