#!/bin/bash
#
# Ceph - scalable distributed file system
#
# Author: Gabriel BenHanokh <gbenhano@ibm.com>
#
# This is free software; you can redistribute it and/or
# modify it under the terms of the GNU Lesser General Public
# License version 2.1, as published by the Free Software
# Foundation.  See file COPYING.
#
# set_p_lanes.sh -- pre-split the transient P: range into lanes with FDB
# `rangeconfig` (plans/P_and_G_refactor.md, plans/P_and_G_discussion.md §8).
#
# The P: keys are [P][shard_count 2B][shard_id 2B][lane 1B][ts 4B][type]...
# The POC has one shard (shard_count 1, shard_id 0), so the P prefix of every
# key is 50 00 01 00 00 and [prefix][lane] .. [prefix][lane+1] is one
# contiguous range per lane. One `rangeconfig set` per lane, each with a
# distinct `teamID` (the lane number) so adjacent lanes keep their boundary.
# No `replication` is set (a value other than the cluster's marks shards
# unhealthy). Lane bytes are written as \xNN escapes: they include space,
# ", ', ; and \, which fdbcli would otherwise treat as separators.
#
# Usage:
#   bash scripts/set_p_lanes.sh [OPTIONS]
#
# Options:
#   --lanes N     number of lanes, 1..255. Required, no default: it must equal
#                 lane_count of the FDB-Config (also the backend's
#                 KVRGW_LANE_COUNT).
#   --clean       first remove the existing [P] lane ranges, then apply. It
#                 only resets placement and cannot check that the cluster is
#                 empty: use it on a fresh install.
#   --dry-run     print the fdbcli commands, change nothing
#   -h, --help    show this text
#
# Without --clean: applies the lanes when none exist, does nothing when the
# existing lane count matches, and fails when it differs.
#
# Requires a healthy FDB cluster (.fdb/fdb.cluster, see scripts/start_fdb.sh).
# Each `rangeconfig set` makes data distribution re-initialize: run it on an
# empty or idle cluster, before load.

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=kvrgw-common.sh
source "${SCRIPT_DIR}/kvrgw-common.sh"

FDBCLI="${FDB_ROOT}/usr/bin/fdbcli"

LANES=""
CLEAN=0
DRY_RUN=0

print_help() { sed -n '12,/^# empty or idle cluster/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --lanes)
      [[ $# -ge 2 && "$2" =~ ^[0-9]+$ ]] || { echo "--lanes needs a number" >&2; exit 2; }
      LANES="$2"; shift 2 ;;
    --clean)   CLEAN=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) print_help; exit 0 ;;
    *) echo "Unknown option: $1" >&2; exit 2 ;;
  esac
done

if [[ -z "${LANES}" ]]; then
  echo -e "${RED}FAIL:${NC} --lanes N is required (lane_count of the FDB-Config)" >&2
  exit 2
fi
if (( 10#${LANES} < 1 || 10#${LANES} > 255 )); then
  echo -e "${RED}FAIL:${NC} lanes must be 1..255 (got ${LANES})" >&2
  exit 2
fi
LANES=$(( 10#${LANES} ))

if [[ ! -x "${FDBCLI}" ]]; then
  echo -e "${RED}FAIL:${NC} fdbcli not found: ${FDBCLI}" >&2
  exit 1
fi
if [[ ! -f "${FDB_CLUSTER_FILE}" ]]; then
  echo -e "${RED}FAIL:${NC} FDB cluster file not found: ${FDB_CLUSTER_FILE}" >&2
  echo "  Run:  bash scripts/start_fdb.sh" >&2
  exit 1
fi

run_fdbcli() { "${FDBCLI}" -C "${FDB_CLUSTER_FILE}" --exec "$1"; }

# \xNN escape of one byte.
esc() { printf '\\x%02x' "$1"; }

# [P][shard_count 1][shard_id 0]: shard_count and shard_id are big-endian
# (kShardCount, kShardId in constants.hpp).
P_PREFIX="$(esc 80)$(esc 0)$(esc 1)$(esc 0)$(esc 0)"

# Begin / end key of lane $1: [P][sc][sid][lane] .. [P][sc][sid][lane+1]. The
# lane count is at most 255, so the last lane is 254 and lane+1 never
# overflows the byte.
lane_begin() { printf '%s%s' "${P_PREFIX}" "$(esc "$1")"; }
lane_end() { printf '%s%s' "${P_PREFIX}" "$(esc $(( $1 + 1 )))"; }

# Prints the lane number of every configured [P][sc][sid][lane] range, one per
# line.
existing_lanes() {
  local out
  out="$(run_fdbcli 'rangeconfig show')" || return 1
  printf '%s' "${out}" | python3 -c '
import json, sys
raw = sys.stdin.buffer.read().decode("latin-1")
doc = json.loads(raw[raw.index("{"):])
for r in doc["ranges"]:
    b = r["begin"].encode("latin-1")
    e = r["end"].encode("latin-1")
    pre = b"\x50\x00\x01\x00\x00"
    if len(b) == 6 and b.startswith(pre) and len(e) == 6 and e.startswith(pre):
        print(b[5])
'
}

EXISTING="$(existing_lanes)" || {
  echo -e "${RED}FAIL:${NC} cannot read the range config" >&2
  exit 1
}
mapfile -t EXISTING_ARR < <(printf '%s\n' "${EXISTING}" | sed '/^$/d' | sort -n)
N_EXISTING=${#EXISTING_ARR[@]}

CMDS=()
if (( CLEAN )) && (( N_EXISTING > 0 )); then
  for l in "${EXISTING_ARR[@]}"; do
    CMDS+=("rangeconfig set $(lane_begin "$l") $(lane_end "$l") default")
  done
  echo "Removing ${N_EXISTING} existing [P] lane range(s)"
elif (( ! CLEAN )) && (( N_EXISTING > 0 )); then
  if (( N_EXISTING == LANES )); then
    echo -e "${GREEN}OK:${NC} ${LANES} [P] lane ranges already configured, nothing to do"
    exit 0
  fi
  echo -e "${RED}FAIL:${NC} ${N_EXISTING} [P] lane ranges exist, ${LANES} requested." >&2
  echo "  Changing the lane count needs a clean install: rerun with --clean." >&2
  exit 1
fi

for (( l = 0; l < LANES; ++l )); do
  CMDS+=("rangeconfig set $(lane_begin "$l") $(lane_end "$l") teamID ${l}")
done

if (( DRY_RUN )); then
  printf '%s\n' "${CMDS[@]}"
  exit 0
fi

echo "Applying ${LANES} lane range(s); each command re-initializes data distribution"
for c in "${CMDS[@]}"; do
  if ! run_fdbcli "${c}"; then
    echo -e "${RED}FAIL:${NC} fdbcli command failed: ${c}" >&2
    exit 1
  fi
done

# Verify: exactly lanes 0..LANES-1 are configured (this also proves fdbcli
# read the \xNN escapes as the intended bytes).
mapfile -t AFTER < <(existing_lanes | sed '/^$/d' | sort -n)
EXPECT="$(seq 0 $(( LANES - 1 )))"
if [[ "$(printf '%s\n' "${AFTER[@]}")" != "${EXPECT}" ]]; then
  echo -e "${RED}FAIL:${NC} configured [P] lanes differ from 0..$(( LANES - 1 ))" >&2
  echo "  found ${#AFTER[@]} lane range(s)" >&2
  exit 1
fi
echo -e "${GREEN}OK:${NC} ${LANES} [P] lane ranges configured"
