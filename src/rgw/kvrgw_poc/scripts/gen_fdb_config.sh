#!/bin/bash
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
#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -f "${ROOT}/System-Resources.md" ]]; then
  RESOURCES="${ROOT}/System-Resources.md"
elif [[ -f "${ROOT}/docs/System-Resources.md" ]]; then
  RESOURCES="${ROOT}/docs/System-Resources.md"
else
  echo "ERROR: System-Resources.md not found (tried ${ROOT}/ and ${ROOT}/docs/)" >&2
  exit 1
fi
CONFIG="${1:-${ROOT}/FDB-Default-Config.txt}"
OUTPUT_NAME="$(basename "${CONFIG}" .txt).md"
OUTPUT="${ROOT}/${OUTPUT_NAME}"
if [[ ! -f "${CONFIG}" ]]; then
  echo "ERROR: ${CONFIG} not found" >&2; exit 1
fi

MAX_CPU=$(grep -oP 'Max CPU cores for FDB:\s*\K[0-9]+' "${RESOURCES}")
MAX_MEM=$(grep -oP 'Max DRAM for FDB:\s*\K[0-9]+' "${RESOURCES}")

# #15: Parse AVAIL_CORES from System-Resources.md NUMA lines
# Order: node0 physical, node1 physical, node0 HT, node1 HT
# (all physical cores are used before any hyperthread sibling)
# Each NUMA line is "<physical range>, <HT range>"; the first range is physical.
AVAIL_CORES=()
HT_CORES=()
expand_range() {
  local spec="$1" target="$2"
  local lo hi c
  if [[ "$spec" == *-* ]]; then
    lo=${spec%-*}; hi=${spec#*-}
  else
    lo=$spec; hi=$spec
  fi
  for (( c=lo; c<=hi; c++ )); do
    if [[ "$target" == "ht" ]]; then HT_CORES+=("$c"); else AVAIL_CORES+=("$c"); fi
  done
}
add_node() {
  local spec="$1"
  [[ -z "$spec" ]] && return 0
  expand_range "${spec%%,*}" phys
  if [[ "$spec" == *,* ]]; then expand_range "${spec#*,}" ht; fi
}
node0=$(grep -oP 'NUMA node0.*cores \K[0-9,\- ]+' "${RESOURCES}" | head -1 | tr -d ' ' || true)
node1=$(grep -oP 'NUMA node1.*cores \K[0-9,\- ]+' "${RESOURCES}" | head -1 | tr -d ' ' || true)
add_node "$node0"
add_node "$node1"
AVAIL_CORES+=("${HT_CORES[@]}")
if [[ ${#AVAIL_CORES[@]} -eq 0 ]]; then
  echo "ERROR: could not parse NUMA core list from ${RESOURCES}" >&2; exit 1
fi

parse_line() {
  local line="$1"
  local count cpu mem
  count=$(echo "$line" | grep -oP 'count=\K[0-9]+')
  cpu=$(echo "$line" | grep -oP 'CPU-Cores=\K[0-9]+')
  mem=$(echo "$line" | grep -oP 'MEM-GB=\K[0-9]+')
  echo "$count $cpu $mem"
}

ss_line=$(grep -i '^storage-servers:' "${CONFIG}")
log_line=$(grep -i '^Log-server:' "${CONFIG}")
stateless_line=$(grep -i '^stateless-servers:' "${CONFIG}")

read ss_count ss_cpu ss_mem <<< "$(parse_line "$ss_line")"
read log_count log_cpu log_mem <<< "$(parse_line "$log_line")"
read sl_count sl_cpu sl_mem <<< "$(parse_line "$stateless_line")"

# Parse throttle, storage_hard_limit_mb, engine
throttle=$(grep -i '^throttle:' "${CONFIG}" | awk '{print $2}' || echo "disable")
storage_hard_limit_mb=$(grep -i '^storage_hard_limit_mb:' "${CONFIG}" | awk '{print $2}' || echo "1500")
# Optional role counts passed to "configure" at cluster init (logs defaults to the log server count, others to auto)
cfg_logs=$(grep -i '^logs:' "${CONFIG}" | awk '{print $2}' || true)
cfg_commit_proxies=$(grep -i '^commit_proxies:' "${CONFIG}" | awk '{print $2}' || true)
cfg_grv_proxies=$(grep -i '^grv_proxies:' "${CONFIG}" | awk '{print $2}' || true)
cfg_resolvers=$(grep -i '^resolvers:' "${CONFIG}" | awk '{print $2}' || true)
engine=$(grep -i '^engine:' "${CONFIG}" | awk '{print $2}' || true)
# Optional: pin kv-rgw-backend processes to a fixed core range (enable, default) or let them use any free core (disable)
backend_pinning=$(grep -i '^backend_pinning:' "${CONFIG}" | awk '{print $2}' || true)
backend_pinning="${backend_pinning:-enable}"
if [[ "$backend_pinning" != "enable" && "$backend_pinning" != "disable" ]]; then
  echo "ERROR: 'backend_pinning' must be 'enable' or 'disable', got '${backend_pinning}'" >&2; exit 1
fi
# Number of P: lanes: pre-split into rangeconfig ranges and also the backend's
# KVRGW_LANE_COUNT. Required, 1..255 (no default).
lane_count=$(grep -i '^lane_count:' "${CONFIG}" | awk '{print $2}' || true)
if ! [[ "${lane_count}" =~ ^[0-9]+$ ]] || (( 10#${lane_count} < 1 || 10#${lane_count} > 255 )); then
  echo "ERROR: lane_count: is required and must be an integer 1..255, got '${lane_count}'" >&2; exit 1
fi
lane_count=$(( 10#${lane_count} ))
if [[ -z "${engine}" ]]; then
  echo "ERROR: engine: is required (ssd2, ssd-redwood-1, or rocksdb)" >&2; exit 1
fi
case "${engine}" in
  ssd2) fdbcli_engine="ssd" ;;
  ssd-redwood-1) fdbcli_engine="ssd-redwood-1" ;;
  rocksdb) fdbcli_engine="ssd-rocksdb-v1" ;;
  *) echo "ERROR: engine: must be ssd2, ssd-redwood-1, or rocksdb, got '${engine}'" >&2; exit 1 ;;
esac

if [[ "$throttle" != "enable" && "$throttle" != "disable" ]]; then
  echo "ERROR: 'throttle' must be 'enable' or 'disable', got '${throttle}'" >&2; exit 1
fi
if ! [[ "$storage_hard_limit_mb" =~ ^[0-9]+$ ]] || (( storage_hard_limit_mb <= 0 )); then
  echo "ERROR: 'storage_hard_limit_mb' must be a positive integer, got '${storage_hard_limit_mb}'" >&2; exit 1
fi
storage_hard_limit_bytes=$(( storage_hard_limit_mb * 1048576 ))

cfg_logs="${cfg_logs:-${log_count}}"
cfg_commit_proxies="${cfg_commit_proxies:-auto}"
cfg_grv_proxies="${cfg_grv_proxies:-auto}"
cfg_resolvers="${cfg_resolvers:-auto}"
for kv in "logs:${cfg_logs}" "commit_proxies:${cfg_commit_proxies}" "grv_proxies:${cfg_grv_proxies}" "resolvers:${cfg_resolvers}"; do
  k="${kv%%:*}"; v="${kv#*:}"
  if [[ "$v" != "auto" ]] && { ! [[ "$v" =~ ^[0-9]+$ ]] || (( v <= 0 )); }; then
    echo "ERROR: '${k}' must be a positive integer or 'auto', got '${v}'" >&2; exit 1
  fi
done
if [[ "$cfg_logs" != "auto" ]] && (( cfg_logs > log_count )); then
  echo "ERROR: 'logs' (${cfg_logs}) exceeds the log server count (${log_count})" >&2; exit 1
fi
_sl_roles=0
for v in "$cfg_commit_proxies" "$cfg_grv_proxies" "$cfg_resolvers"; do
  if [[ "$v" != "auto" ]]; then _sl_roles=$(( _sl_roles + v )); fi
done
if (( _sl_roles > sl_count )); then
  echo "WARNING: commit_proxies + grv_proxies + resolvers = ${_sl_roles} exceeds stateless server count ${sl_count}; other process classes may host the extra roles" >&2
fi

total_cpu=$(( ss_count * ss_cpu + log_count * log_cpu + sl_count * sl_cpu ))
total_mem=$(( ss_count * ss_mem + log_count * log_mem + sl_count * sl_mem ))

if (( total_cpu > MAX_CPU )); then
  echo "ERROR: FDB config requests ${total_cpu} cores, limit is ${MAX_CPU}" >&2; exit 1
fi
if (( total_mem > MAX_MEM )); then
  echo "ERROR: FDB config requests ${total_mem} GB DRAM, limit is ${MAX_MEM} GB" >&2; exit 1
fi

VALID_SS_COUNTS="1 3 6 9 12 15 18"
ss_valid=0
for v in $VALID_SS_COUNTS; do
  if (( ss_count == v )); then ss_valid=1; break; fi
done
if (( ss_valid == 0 )); then
  echo "ERROR: storage-server count must be one of {1, 3, 6, 9, 12, 15, 18} (round-robin across 3 NVMe drives), got ${ss_count}" >&2; exit 1
fi
if (( log_count != 3 && log_count != 6 )); then
  echo "ERROR: log-server count must be one of {3, 6} (round-robin across 3 log partitions), got ${log_count}" >&2; exit 1
fi
if (( sl_count != 3 && sl_count != 6 && sl_count != 9 )); then
  echo "ERROR: stateless-server count must be one of {3, 6, 9} (round-robin across 3 log partitions), got ${sl_count}" >&2; exit 1
fi

SS_DRIVE_MOUNTS=(/mnt/fdb0 /mnt/fdb1 /mnt/fdb2)
SS_DRIVE_ZONES=(zone0 zone1 zone2)
SS_DRIVE_MACHINES=(fdb-storage0 fdb-storage1 fdb-storage2)
SS_BASE_PORT=4500

SS_PORTS=()
SS_MOUNTS=()
SS_ZONES=()
SS_MACHINES=()
SS_NAMES=()
for (( i=0; i<ss_count; i++ )); do
  drive_idx=$(( i % 3 ))
  slot=$(( i / 3 ))
  SS_MOUNTS+=("${SS_DRIVE_MOUNTS[$drive_idx]}")
  SS_ZONES+=("${SS_DRIVE_ZONES[$drive_idx]}")
  SS_MACHINES+=("${SS_DRIVE_MACHINES[$drive_idx]}")
  SS_PORTS+=( $(( SS_BASE_PORT + i )) )
  SS_NAMES+=("fdb-storage${drive_idx}${slot}")
done

# #20: Separate port ranges to avoid collision
# Log and stateless processes are distributed round-robin over the 3 log partitions (like SS over the SS drives)
LOG_DRIVE_MOUNTS=(/mnt/fdb-log0 /mnt/fdb-log1 /mnt/fdb-log2)
LOG_DRIVE_ZONES=(zone3 zone4 zone5)
LOG_DRIVE_MACHINES=(fdb-log0 fdb-log1 fdb-log2)
LOG_BASE_PORT=4520
SL_BASE_PORT=4530

LOG_PORTS=()
LOG_MOUNTS=()
LOG_ZONES=()
LOG_MACHINES=()
LOG_NAMES=()
for (( i=0; i<log_count; i++ )); do
  drive_idx=$(( i % 3 ))
  slot=$(( i / 3 ))
  LOG_MOUNTS+=("${LOG_DRIVE_MOUNTS[$drive_idx]}")
  LOG_ZONES+=("${LOG_DRIVE_ZONES[$drive_idx]}")
  LOG_MACHINES+=("${LOG_DRIVE_MACHINES[$drive_idx]}")
  LOG_PORTS+=( $(( LOG_BASE_PORT + i )) )
  LOG_NAMES+=("fdb-log${drive_idx}${slot}")
done

SL_PORTS=()
SL_MOUNTS=()
SL_ZONES=()
SL_MACHINES=()
SL_NAMES=()
for (( i=0; i<sl_count; i++ )); do
  drive_idx=$(( i % 3 ))
  slot=$(( i / 3 ))
  SL_MOUNTS+=("${LOG_DRIVE_MOUNTS[$drive_idx]}")
  SL_ZONES+=("${LOG_DRIVE_ZONES[$drive_idx]}")
  SL_MACHINES+=("${LOG_DRIVE_MACHINES[$drive_idx]}")
  SL_PORTS+=( $(( SL_BASE_PORT + i )) )
  SL_NAMES+=("fdb-stateless${drive_idx}${slot}")
done

# #24: Use global variable instead of subshell to preserve core_idx
core_idx=0
_cpuset_result=""

next_cores() {
  local need=$1
  local _nc_j
  _cpuset_result=""
  for (( _nc_j=0; _nc_j<need; _nc_j++ )); do
    if (( core_idx >= ${#AVAIL_CORES[@]} )); then
      echo "ERROR: ran out of available CPU cores (need ${need}, used ${core_idx}/${#AVAIL_CORES[@]})" >&2; exit 1
    fi
    if [[ -n "$_cpuset_result" ]]; then _cpuset_result+=","; fi
    _cpuset_result+="${AVAIL_CORES[$core_idx]}"
    (( core_idx++ )) || true
  done
}

# #17: cache_memory = 50% of MEM-GB
compute_cache() {
  local mem_gb=$1
  local cache_mb=$(( mem_gb * 1024 / 2 ))
  if (( cache_mb >= 1024 )); then
    echo "$(( cache_mb / 1024 ))GiB"
  else
    echo "${cache_mb}MiB"
  fi
}

ss_cache=$(compute_cache "$ss_mem")
log_cache=$(compute_cache "$log_mem")
sl_cache=$(compute_cache "$sl_mem")

# #18: Container mem_limit = MEM-GB * 2
ss_mem_limit="$(( ss_mem * 2 ))g"
log_mem_limit="$(( log_mem * 2 ))g"
sl_mem_limit="$(( sl_mem * 2 ))g"

{
cat <<EOF
# FDB Cluster Configuration

Generated from: $(basename "${CONFIG}")
Generated at: $(date -u +%Y-%m-%dT%H:%M:%SZ)

## Resource Budget

| Resource | Requested | Limit |
|----------|-----------|-------|
| CPU cores | ${total_cpu} | ${MAX_CPU} |
| DRAM (GB) | ${total_mem} | ${MAX_MEM} |

## Storage Servers (${ss_count})

| Container      | Port | CPUset | Cores | MEM |      Mount     | Zone  | Machine ID   |
|----------------|------|--------|-------|-----|----------------|-------|--------------|
EOF

for (( i=0; i<ss_count; i++ )); do
  next_cores "$ss_cpu"
  printf "| %-14s | %4d | %6s | %5d | %2dG | %-14s | %-5s | %-12s |\n" \
         "${SS_NAMES[$i]}" "${SS_PORTS[$i]}" "$_cpuset_result" "$ss_cpu" "$ss_mem" \
         "${SS_MOUNTS[$i]}" "${SS_ZONES[$i]}" "${SS_MACHINES[$i]}"
done

cat <<EOF

## Log Servers (${log_count})

| Container      | Port | CPUset | Cores | MEM |      Mount     | Zone  | Machine ID |
|----------------|------|--------|-------|-----|----------------|-------|------------|
EOF

for (( i=0; i<log_count; i++ )); do
  next_cores "$log_cpu"
  printf "| %-14s | %4d | %6s | %5d | %2dG | %-14s | %-5s | %-10s |\n" \
    "${LOG_NAMES[$i]}" "${LOG_PORTS[$i]}" "$_cpuset_result" "$log_cpu" "$log_mem" \
    "${LOG_MOUNTS[$i]}" "${LOG_ZONES[$i]}" "${LOG_MACHINES[$i]}"
done

cat <<EOF

## Stateless Servers (${sl_count})

| Container      | Port | CPUset | Cores | MEM |      Mount     | Zone  | Machine ID |
|----------------|------|--------|-------|-----|----------------|-------|------------|
EOF

for (( i=0; i<sl_count; i++ )); do
  next_cores "$sl_cpu"
  printf "| %-14s | %4d | %6s | %5d | %2dG | %-14s | %-5s | %-10s |\n" \
    "${SL_NAMES[$i]}" "${SL_PORTS[$i]}" "$_cpuset_result" "$sl_cpu" "$sl_mem" \
    "${SL_MOUNTS[$i]}" "${SL_ZONES[$i]}" "${SL_MACHINES[$i]}"
done

# #16: Per-role FDB memory
cat <<EOF

## FDB Command Line

SS: \`-m ${ss_mem}GiB --cache_memory ${ss_cache} --knob_storage_hard_limit_bytes=${storage_hard_limit_bytes}\`
LOG: \`-m ${log_mem}GiB --cache_memory ${log_cache}\`
SL: \`-m ${sl_mem}GiB --cache_memory ${sl_cache}\`

Container mem_limit: SS=${ss_mem_limit} LOG=${log_mem_limit} SL=${sl_mem_limit}

## FDB Cluster Settings

| Setting | Value |
|---------|-------|
| throttle | ${throttle} |
| storage_hard_limit_mb | ${storage_hard_limit_mb} |
| lane_count | ${lane_count} |
| engine | ${engine} |
| fdbcli_engine | ${fdbcli_engine} |
| logs | ${cfg_logs} |
| commit_proxies | ${cfg_commit_proxies} |
| grv_proxies | ${cfg_grv_proxies} |
| resolvers | ${cfg_resolvers} |
| backend_pinning | ${backend_pinning} |
EOF
} > "${OUTPUT}"

echo "Generated: ${OUTPUT}"
echo "  Total: $((ss_count + log_count + sl_count)) containers, ${total_cpu} cores, ${total_mem} GB DRAM"
