#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
  echo "Usage: $0 <build_dir> <pgo_dir> [work_dir]" >&2
  exit 2
fi

BUILD_DIR="$(cd "$1" && pwd)"
mkdir -p "$2"
PGO_DIR="$(cd "$2" && pwd)"
WORK_DIR="${3:-$BUILD_DIR/crimson-pgo-train-tmp}"

rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR/out"
WORK_DIR="$(cd "$WORK_DIR" && pwd)"

BIN="$BUILD_DIR/bin"
LIB="$BUILD_DIR/lib"

for tool in ceph-mon ceph-authtool monmaptool crimson-osd rados ceph-conf; do
  if [ ! -x "$BIN/$tool" ]; then
    echo "ERROR: missing required executable $BIN/$tool" >&2
    exit 1
  fi
done

SRC_DIR=""
if [ -f "$BUILD_DIR/CMakeCache.txt" ]; then
  SRC_DIR=$(grep -E '^ceph_SOURCE_DIR:' "$BUILD_DIR/CMakeCache.txt" | head -n1 | cut -d= -f2- || true)
fi
if [ -z "$SRC_DIR" ] || [ ! -d "$SRC_DIR/src/pybind" ]; then
  SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
fi

export LD_LIBRARY_PATH="$LIB${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PYTHONPATH="$SRC_DIR/src/pybind:$LIB/cython_modules/lib.3${PYTHONPATH:+:$PYTHONPATH}"
export CEPH_DEV=1
CONF="$WORK_DIR/ceph.conf"
export CEPH_CONF="$CONF"

MON_PID=""
OSD_PIDS=()

cleanup() {
  set +e
  for pid in "${OSD_PIDS[@]:-}"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  if [ -n "$MON_PID" ] && kill -0 "$MON_PID" 2>/dev/null; then
    kill -TERM "$MON_PID" 2>/dev/null || true
  fi
  sleep 1
  for pid in "${OSD_PIDS[@]:-}"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
  done
  if [ -n "$MON_PID" ] && kill -0 "$MON_PID" 2>/dev/null; then
    kill -KILL "$MON_PID" 2>/dev/null || true
  fi
  wait 2>/dev/null || true
  if [ "${CRIMSON_PGO_KEEP_TMP:-0}" != "1" ]; then
    rm -rf "$WORK_DIR"
  fi
}
trap cleanup EXIT

FSID=$(python3 -c 'import uuid; print(uuid.uuid4())')
MON_PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')

# SeaStore preallocates seastore_device_size per OSD; use 4G when >=14 GiB free,
# otherwise 2G so constrained CI containers do not hit ENOSPC.
# Keep seastore_cbjournal_size well below seastore_device_size (default is 5G,
# which asserts in RBMDevice::do_primary_mkfs on smaller devices).
SEASTORE_DEV_SIZE="4G"
SEASTORE_CBJ_SIZE="512M"
AVAIL_KB=$(df -Pk "$WORK_DIR" | awk 'NR==2 {print $4}')
if [ -n "$AVAIL_KB" ] && [ "$AVAIL_KB" -lt 14680064 ]; then
  SEASTORE_DEV_SIZE="2G"
  SEASTORE_CBJ_SIZE="256M"
fi

# Use 2 reactors per OSD when enough CPUs and memory are available so PGO
# also exercises cross-shard dispatch paths; fall back to 1 on small builders.
CRIMSON_CPU_NUM=1
CRIMSON_MEMORY="512M"
SEASTORE_CACHEPIN=134217728
NPROC=$(nproc 2>/dev/null || echo 1)
AVAIL_MEM_MB=$(awk '/^MemAvailable:/ {print int($2/1024)}' /proc/meminfo 2>/dev/null || echo 0)
if [ -r /sys/fs/cgroup/memory.max ]; then
  CG_MAX=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo max)
  if [ "$CG_MAX" != "max" ] && [ "$CG_MAX" -gt 0 ] 2>/dev/null; then
    CG_MB=$((CG_MAX / 1048576))
    if [ "$AVAIL_MEM_MB" -eq 0 ] || [ "$CG_MB" -lt "$AVAIL_MEM_MB" ]; then
      AVAIL_MEM_MB="$CG_MB"
    fi
  fi
fi
if [ "$NPROC" -ge 6 ] && [ "$AVAIL_MEM_MB" -ge 4096 ]; then
  CRIMSON_CPU_NUM=2
  CRIMSON_MEMORY="768M"
  SEASTORE_CACHEPIN=67108864
fi

write_conf() {
  local backend="$1"
  cat > "$CONF" <<EOF
[global]
	fsid = $FSID
	mon host = v2:127.0.0.1:$MON_PORT
	ms bind msgr2 = true
	ms bind msgr1 = false
	erasure code dir = $LIB
	plugin dir = $LIB
	osd class dir = $LIB
	run dir = $WORK_DIR/out
	crash dir = $WORK_DIR/out
	osd pool default size = 3
	osd pool default min size = 2
	osd pool default pg autoscale mode = off
	osd pool default crimson = true
	osd crush chooseleaf type = 0
	mon max pg per osd = 1000
	osd failsafe full ratio = .99
	mon osd full ratio = .99
	mon osd nearfull ratio = .99
	mon osd backfillfull ratio = .99
	mon allow pool delete = true
	mon debug no require bluestore for ec overwrites = true
	auth cluster required = cephx
	auth service required = cephx
	auth client required = cephx
	enable experimental unrecoverable data corrupting features = *
	crimson_reactor_backend = $backend
	crimson_cpu_num = $CRIMSON_CPU_NUM
	crimson_memory = $CRIMSON_MEMORY
	osd objectstore = seastore
	seastore device size = $SEASTORE_DEV_SIZE
	seastore cbjournal size = $SEASTORE_CBJ_SIZE
	seastore cachepin size pershard = $SEASTORE_CACHEPIN
	osd_snap_trim_sleep = 0
	osd_scrub_sleep = 0
	osd_max_scrubs = 4

[client]
	keyring = $WORK_DIR/keyring
	log file = $WORK_DIR/out/\$name.\$pid.log
	admin socket = $WORK_DIR/out/\$name.\$pid.asok

[mon]
	mon data avail crit = 1
	auth allow insecure global id reclaim = false
	log file = $WORK_DIR/out/mon.\$id.log
	admin socket = $WORK_DIR/out/mon.\$id.asok

[mon.a]
	host = localhost
	mon data = $WORK_DIR/mon.a

[osd]
	osd data = $WORK_DIR/osd.\$id
	keyring = $WORK_DIR/osd.\$id/keyring
	log file = $WORK_DIR/out/osd.\$id.log
	admin socket = $WORK_DIR/out/osd.\$id.asok
	pid file = $WORK_DIR/out/osd.\$id.pid
	osd check max object name len on startup = false
	osd class load list = *
	osd class default list = *
EOF
}

REACTOR_BACKEND="linux-aio"
write_conf "$REACTOR_BACKEND"
mkdir -p "$WORK_DIR/probe-osd"
if ! "$BIN/crimson-osd" -c "$CONF" -i 0 --no-mon-config --mkkey \
     --osd-data "$WORK_DIR/probe-osd" --keyring "$WORK_DIR/probe-osd/keyring" \
     --pid-file "$WORK_DIR/out/probe.pid" \
     > "$WORK_DIR/out/probe-backend.log" 2>&1; then
  echo "crimson-pgo-train: linux-aio reactor backend unavailable, falling back to epoll" >&2
  REACTOR_BACKEND="epoll"
  write_conf "$REACTOR_BACKEND"
fi
rm -rf "$WORK_DIR/probe-osd" "$WORK_DIR/out/probe.pid"

"$BIN/ceph-authtool" --create-keyring --gen-key --name=mon. \
  "$WORK_DIR/keyring" --cap mon 'allow *'
"$BIN/ceph-authtool" --gen-key --name=client.admin \
  --cap mon 'allow *' --cap osd 'allow *' --cap mds 'allow *' --cap mgr 'allow *' \
  "$WORK_DIR/keyring"
"$BIN/monmaptool" --create --clobber --fsid "$FSID" \
  --addv a "v2:127.0.0.1:$MON_PORT" "$WORK_DIR/monmap"
mkdir -p "$WORK_DIR/mon.a"
"$BIN/ceph-mon" --mkfs -c "$CONF" -i a \
  --monmap="$WORK_DIR/monmap" --keyring="$WORK_DIR/keyring"
rm -f "$WORK_DIR/monmap"

"$BIN/ceph-mon" -c "$CONF" -i a -f > "$WORK_DIR/out/mon.a.stdout.log" 2>&1 &
MON_PID=$!

# Execute a monitor command directly via the in-tree cython_rados binding so
# training does not depend on bin/ceph (which imports ceph_daemon -> prettytable,
# an optional <pkg.ceph.check> Build-Depends absent in Debian/Ubuntu deb builds).
mon_cmd() {
  local cmd_json="$1"
  local inbuf="${2:-}"
  python3 - "$CONF" "$cmd_json" "$inbuf" <<'PYMON'
import sys
import rados

conf_path, cmd_json, inbuf = sys.argv[1], sys.argv[2], sys.argv[3].encode()
cluster = rados.Rados(conffile=conf_path)
cluster.connect(timeout=10)
try:
    ret, outbuf, outs = cluster.mon_command(cmd_json, inbuf, timeout=10)
finally:
    cluster.shutdown()
if outbuf:
    sys.stdout.buffer.write(outbuf)
    if not outbuf.endswith(b"\n"):
        sys.stdout.buffer.write(b"\n")
if ret != 0:
    if outs:
        sys.stderr.write(outs + ("\n" if not outs.endswith("\n") else ""))
    sys.exit(1)
PYMON
}

mon_ready=0
for _ in $(seq 1 60); do
  if ! kill -0 "$MON_PID" 2>/dev/null; then
    echo "ERROR: ceph-mon exited unexpectedly" >&2
    cat "$WORK_DIR/out/mon.a.stdout.log" >&2 || true
    tail -n 40 "$WORK_DIR/out/mon.a.log" >&2 || true
    exit 1
  fi
  if mon_cmd '{"prefix": "mon stat", "format": "json"}' >/dev/null 2>"$WORK_DIR/out/mon-probe.err"; then
    mon_ready=1
    break
  fi
  sleep 0.5
done
if [ "$mon_ready" -ne 1 ]; then
  echo "ERROR: timed out waiting for ceph-mon" >&2
  cat "$WORK_DIR/out/mon-probe.err" >&2 || true
  cat "$WORK_DIR/out/mon.a.stdout.log" >&2 || true
  tail -n 40 "$WORK_DIR/out/mon.a.log" >&2 || true
  exit 1
fi

mon_cmd '{"prefix": "osd set-allow-crimson", "yes_i_really_mean_it": true}'

for id in 0 1 2; do
  mkdir -p "$WORK_DIR/osd.$id"
  osd_uuid=$(python3 -c 'import uuid; print(uuid.uuid4())')
  osd_secret=$("$BIN/ceph-authtool" --gen-print-key)
  osd_new_inbuf=$(printf '{"cephx_secret": "%s"}' "$osd_secret")
  mon_cmd "$(printf '{"prefix": "osd new", "uuid": "%s"}' "$osd_uuid")" "$osd_new_inbuf"
  cat > "$WORK_DIR/osd.$id/keyring" <<EOF
[osd.$id]
	key = $osd_secret
EOF
  "$BIN/crimson-osd" -c "$CONF" -i "$id" --mkfs --osd-uuid "$osd_uuid" \
    > "$WORK_DIR/out/osd-mkfs.$id.log" 2>&1
  if [ ! -f "$WORK_DIR/osd.$id/type" ]; then
    echo "ERROR: crimson-osd.$id --mkfs did not write $WORK_DIR/osd.$id/type" >&2
    cat "$WORK_DIR/out/osd-mkfs.$id.log" >&2 || true
    exit 1
  fi
  "$BIN/crimson-osd" -c "$CONF" -i "$id" -f \
    > "$WORK_DIR/out/osd.$id.stdout.log" 2>&1 &
  OSD_PIDS+=($!)
done

osds_up=0
for _ in $(seq 1 120); do
  for pid in "${OSD_PIDS[@]}"; do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "ERROR: a crimson-osd process exited prematurely" >&2
      tail -n 50 "$WORK_DIR"/out/osd.*.log >&2 || true
      exit 1
    fi
  done
  up_cnt=$(mon_cmd '{"prefix": "osd stat", "format": "json"}' 2>/dev/null | \
    python3 -c 'import json,sys; d=json.load(sys.stdin); print(d.get("num_up_osds", 0))' 2>/dev/null || echo 0)
  if [ "$up_cnt" -eq 3 ]; then
    osds_up=1
    break
  fi
  sleep 0.5
done
if [ "$osds_up" -ne 1 ]; then
  echo "ERROR: timed out waiting for 3 crimson-osds to come up" >&2
  mon_cmd '{"prefix": "status"}' >&2 || true
  tail -n 40 "$WORK_DIR"/out/osd.*.log >&2 || true
  exit 1
fi

wait_pool_active_clean() {
  local pool="$1"
  # Avoid ceph-mgr commands (e.g. pg ls-by-pool / pgmap) since this hermetic
  # cluster intentionally runs without ceph-mgr. Wait until a real RADOS
  # write/remove probe succeeds on the target pool.
  for _ in $(seq 1 30); do
    if timeout 10 "$BIN/rados" -c "$CONF" -p "$pool" put __pgo_probe /dev/null >/dev/null 2>&1; then
      timeout 10 "$BIN/rados" -c "$CONF" -p "$pool" rm __pgo_probe >/dev/null 2>&1 || true
      return 0
    fi
    sleep 1
  done
  echo "ERROR: pool $pool did not accept RADOS writes within timeout" >&2
  exit 1
}

# Workload 1: Replicated 4K random writes and reads
mon_cmd '{"prefix": "osd pool create", "pool": "rep_pool", "pg_num": 16, "pgp_num": 16, "pool_type": "replicated"}'
mon_cmd '{"prefix": "osd pool set", "pool": "rep_pool", "var": "size", "val": "3"}'
mon_cmd '{"prefix": "osd pool set", "pool": "rep_pool", "var": "min_size", "val": "2"}'
mon_cmd '{"prefix": "osd pool application enable", "pool": "rep_pool", "app": "rbd"}'
wait_pool_active_clean rep_pool
"$BIN/rados" -c "$CONF" -p rep_pool bench 20 write -b 4096 -t 32 --max-objects 16000 --no-cleanup
"$BIN/rados" -c "$CONF" -p rep_pool bench 10 rand -t 32

# Workload 2: 4K random overwrite + multi-shard OMAP workload
# (models RBD-style overwrites/PGLog trim and RGW bucket index operations)
python3 - "$CONF" <<'PYEOF'
import random
import sys
from concurrent.futures import ThreadPoolExecutor
import rados

conf_path = sys.argv[1]
cluster = rados.Rados(conffile=conf_path)
cluster.connect()
try:
    ioctx = cluster.open_ioctx("rep_pool")
    try:
        def train_overwrite(obj_idx):
            oid = f"pgo_ow_{obj_idx}"
            ioctx.write_full(oid, bytes([0xA5]) * (256 * 1024))
            rng = random.Random(1000 + obj_idx)
            payload = bytes([0x5A ^ (obj_idx & 0xFF)]) * 4096
            for step in range(400):
                off = rng.randrange(0, 64) * 4096
                ioctx.write(oid, payload, offset=off)
                if (step & 15) == 0:
                    ioctx.read(oid, 4096, offset=off)

        def train_shard(shard_idx):
            oid = f"pgo_omap_shard_{shard_idx}"
            val_a = b"v" * 128
            val_b = b"w" * 256
            for batch in range(8):
                keys = [f"k_{batch:02d}_{i:03d}" for i in range(50)]
                vals = [val_a] * len(keys)
                with rados.WriteOpCtx() as op:
                    ioctx.set_omap(op, keys, vals)
                    ioctx.operate_write_op(op, oid)
            for rnd in range(4):
                ow_keys = [f"k_{rnd:02d}_{i:03d}" for i in range(0, 50, 2)]
                with rados.WriteOpCtx() as op:
                    ioctx.set_omap(op, ow_keys, [val_b] * len(ow_keys))
                    ioctx.operate_write_op(op, oid)
                with rados.ReadOpCtx() as op:
                    it, _ = ioctx.get_omap_vals_by_keys(op, ow_keys)
                    ioctx.operate_read_op(op, oid)
                    list(it)
                start_after = ""
                while True:
                    with rados.ReadOpCtx() as op:
                        it, _ = ioctx.get_omap_vals(op, start_after, "", 100)
                        ioctx.operate_read_op(op, oid)
                        entries = list(it)
                    if len(entries) < 100:
                        break
                    start_after = entries[-1][0]
                rm_keys = [f"k_{rnd:02d}_{i:03d}" for i in range(1, 30, 3)]
                with rados.WriteOpCtx() as op:
                    ioctx.remove_omap_keys(op, rm_keys)
                    ioctx.operate_write_op(op, oid)

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(train_overwrite, range(16)))
            list(pool.map(train_shard, range(8)))
    finally:
        ioctx.close()
finally:
    cluster.shutdown()
PYEOF

# Workload 3: Recovery on rep_pool (stop osd.2, write while degraded, restart
# osd.2 to exercise replicated recovery + peering before creating ec_pool)
wait_pid_exit() {
  local pid="$1"
  local timeout_s="$2"
  local waited=0
  while kill -0 "$pid" 2>/dev/null && [ "$waited" -lt "$timeout_s" ]; do
    sleep 1
    waited=$((waited + 1))
  done
  ! kill -0 "$pid" 2>/dev/null
}

stop_osd_flush_pgo() {
  local pid="$1"
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    # Prefer SIGUSR2 first: in CRIMSON_PGO_GENERATE builds crimson-osd handles
    # SIGUSR2 on the live shard-0 reactor to call __gcov_dump()/_Exit(0)
    # cleanly without entering osd.stop() or requiring gdb/ptrace.
    kill -USR2 "$pid" 2>/dev/null || true
    if ! wait_pid_exit "$pid" 15; then
      echo "crimson-pgo-train: crimson-osd pid $pid did not exit within 15s on SIGUSR2; trying SIGTERM" >&2
      kill -TERM "$pid" 2>/dev/null || true
      if ! wait_pid_exit "$pid" 20; then
        echo "crimson-pgo-train: crimson-osd pid $pid did not exit within 20s on SIGTERM" >&2
        if command -v gdb >/dev/null 2>&1; then
          gdb -batch -p "$pid" -ex "call (void)__gcov_dump()" >/dev/null 2>&1 || true
        fi
        kill -KILL "$pid" 2>/dev/null || true
      fi
    fi
    wait "$pid" 2>/dev/null || true
  fi
}

stop_osd_flush_pgo "${OSD_PIDS[2]}"
OSD_PIDS[2]=""
mon_cmd '{"prefix": "osd down", "ids": ["2"]}' || true
"$BIN/rados" -c "$CONF" -p rep_pool bench 5 write -b 4096 -t 16 --max-objects 200 --no-cleanup
"$BIN/crimson-osd" -c "$CONF" -i 2 -f \
  > "$WORK_DIR/out/osd.2.restart.stdout.log" 2>&1 &
OSD_PIDS[2]=$!
osds_up=0
for _ in $(seq 1 120); do
  if ! kill -0 "${OSD_PIDS[2]}" 2>/dev/null; then
    echo "ERROR: restarted crimson-osd.2 exited prematurely" >&2
    tail -n 50 "$WORK_DIR/out/osd.2.log" >&2 || true
    exit 1
  fi
  up_cnt=$(mon_cmd '{"prefix": "osd stat", "format": "json"}' 2>/dev/null | \
    python3 -c 'import json,sys; d=json.load(sys.stdin); print(d.get("num_up_osds", 0))' 2>/dev/null || echo 0)
  if [ "$up_cnt" -eq 3 ]; then
    osds_up=1
    break
  fi
  sleep 0.5
done
if [ "$osds_up" -ne 1 ]; then
  echo "ERROR: timed out waiting for restarted crimson-osd.2 to come up" >&2
  exit 1
fi
wait_pool_active_clean rep_pool
# Allow peering + recovery of the 200 degraded 4K objects to complete
sleep 5

# Workload 4: Erasure-coded k=2, m=1 (isa with jerasure fallback) writes, reads & RMW overwrites
if ! mon_cmd '{"prefix": "osd erasure-code-profile set", "name": "pgo-ec", "profile": ["plugin=isa", "technique=reed_sol_van", "k=2", "m=1", "crush-failure-domain=osd"]}' 2>/dev/null; then
  echo "crimson-pgo-train: isa EC plugin unavailable, falling back to jerasure" >&2
  mon_cmd '{"prefix": "osd erasure-code-profile set", "name": "pgo-ec", "profile": ["plugin=jerasure", "technique=reed_sol_van", "k=2", "m=1", "crush-failure-domain=osd"]}'
fi
mon_cmd '{"prefix": "osd pool create", "pool": "ec_pool", "pg_num": 16, "pgp_num": 16, "pool_type": "erasure", "erasure_code_profile": "pgo-ec"}'
mon_cmd '{"prefix": "osd pool set", "pool": "ec_pool", "var": "allow_ec_overwrites", "val": "true"}'
mon_cmd '{"prefix": "osd pool application enable", "pool": "ec_pool", "app": "rbd"}'
wait_pool_active_clean ec_pool
"$BIN/rados" -c "$CONF" -p ec_pool bench 20 write -b 4096 -t 32 --max-objects 8000 --no-cleanup
"$BIN/rados" -c "$CONF" -p ec_pool bench 20 write -b 65536 -t 32 --max-objects 2000 --no-cleanup
"$BIN/rados" -c "$CONF" -p ec_pool bench 10 rand -t 32

# EC partial/aligned RMW overwrites and reads (exercises ECExtentCache + ReadPipeline)
python3 - "$CONF" <<'PYEOF'
import random
import sys
from concurrent.futures import ThreadPoolExecutor
import rados

conf_path = sys.argv[1]
cluster = rados.Rados(conffile=conf_path)
cluster.connect()
try:
    ioctx = cluster.open_ioctx("ec_pool")
    try:
        def train_ec_ow(obj_idx):
            oid = f"pgo_ec_ow_{obj_idx}"
            ioctx.write_full(oid, bytes([0x3C]) * (128 * 1024))
            rng = random.Random(2000 + obj_idx)
            payload_4k = bytes([0xC3 ^ (obj_idx & 0xFF)]) * 4096
            payload_16k = bytes([0x55 ^ (obj_idx & 0xFF)]) * 16384
            for step in range(80):
                off = rng.randrange(0, 28) * 4096
                ioctx.write(oid, payload_4k if (step & 1) else payload_16k, offset=off)
                if (step & 7) == 0:
                    ioctx.read(oid, 8192, offset=off)

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(train_ec_ow, range(8)))
    finally:
        ioctx.close()
finally:
    cluster.shutdown()
PYEOF

# Workload 5: Snapshots + clones + snaptrim, plus scrub & deep-scrub on rep_pool and ec_pool
timeout 90 python3 - "$CONF" <<'PYEOF'
import json
import sys
import time
import rados

conf_path = sys.argv[1]
cluster = rados.Rados(conffile=conf_path)
cluster.connect()
try:
    for pool_name in ("rep_pool", "ec_pool"):
        ioctx = cluster.open_ioctx(pool_name)
        try:
            payload_a = b"A" * 8192
            payload_b = b"B" * 8192
            for i in range(64):
                ioctx.write_full(f"pgo_snap_{i}", payload_a)
            ioctx.create_snap("pgo_snap_1")
            for i in range(32):
                ioctx.write(f"pgo_snap_{i}", payload_b, offset=0)
            for i in range(32, 64):
                ioctx.remove_object(f"pgo_snap_{i}")
            ioctx.remove_snap("pgo_snap_1")
        finally:
            ioctx.close()

    # Trigger scrub (and deep-scrub on the first 4 PGs) directly via pg_command
    # on both replicated and EC pools so we do not require ceph-mgr.
    for pool_name in ("rep_pool", "ec_pool"):
        pool_id = cluster.pool_lookup(pool_name)
        for pg_idx in range(16):
            pgid = f"{pool_id}.{pg_idx:x}"
            prefix = "deep-scrub" if pg_idx < 4 else "scrub"
            cmd = json.dumps({"prefix": prefix, "pgid": pgid})
            try:
                cluster.pg_command(pgid, cmd, b"")
            except Exception as e:
                sys.stderr.write(f"crimson-pgo-train: pg_command {prefix} {pgid} warning: {e}\n")

    # Let snaptrim and scrub events execute across shards
    time.sleep(10)
finally:
    cluster.shutdown()
PYEOF

for pid in "${OSD_PIDS[@]}"; do
  stop_osd_flush_pgo "$pid"
done
OSD_PIDS=()

if [ -n "$MON_PID" ] && kill -0 "$MON_PID" 2>/dev/null; then
  kill -TERM "$MON_PID"
  wait "$MON_PID" 2>/dev/null || true
fi
MON_PID=""

shopt -s nullglob
profraw_files=("$PGO_DIR"/*.profraw)
shopt -u nullglob
if [ "${#profraw_files[@]}" -gt 0 ]; then
  if ! command -v llvm-profdata >/dev/null 2>&1; then
    echo "ERROR: found .profraw files in $PGO_DIR but llvm-profdata is not in PATH" >&2
    exit 1
  fi
  llvm-profdata merge -output="$PGO_DIR/crimson.profdata" "${profraw_files[@]}"
  if [ ! -s "$PGO_DIR/crimson.profdata" ]; then
    echo "ERROR: llvm-profdata produced empty $PGO_DIR/crimson.profdata" >&2
    exit 1
  fi
  echo "crimson-pgo-train: merged ${#profraw_files[@]} profraw files into $PGO_DIR/crimson.profdata"
else
  gcda_count=$(find "$PGO_DIR" -type f -name '*.gcda' -size +0c | wc -l)
  if [ "$gcda_count" -lt 50 ]; then
    echo "ERROR: expected >= 50 non-zero .gcda files in $PGO_DIR, found $gcda_count" >&2
    ls -la "$PGO_DIR" >&2 || true
    exit 1
  fi
  echo "crimson-pgo-train: collected $gcda_count non-zero .gcda profile files in $PGO_DIR"
fi
