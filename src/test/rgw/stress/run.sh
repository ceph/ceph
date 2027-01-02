#!/usr/bin/env bash
# Set up two zones from a build and run stress.py against them. See README.md.
# usage: run.sh [-b build-dir] [-t sets] [-m minutes] [-r seconds] [-s steps] [-k]
#   -b  build directory (default: the build directory of this source tree)
#   -t  bucket sets to run, one after the other (default plain,versioned)
#   -m  minutes for each of the reload and restart steps (default 10)
#   -r  seconds between reloads (default 60)
#   -s  steps to run, comma-separated (default reload,restart,reshard,stop)
#   -k  keep the two zones running afterwards (default: stop them)
set -u

here=$(cd "$(dirname "$0")" && pwd)
src=$(cd "$here/../../../.." && pwd)
build=$(cd "$src/build" 2>/dev/null && pwd)
sets=plain,versioned
minutes=10
reload_every=60
steps=reload,restart,reshard,stop
keep=0
while getopts "b:t:m:r:s:k" opt; do
  case $opt in
    b) build=$(cd "$OPTARG" && pwd) ;;
    t) sets=$OPTARG ;;
    m) minutes=$OPTARG ;;
    r) reload_every=$OPTARG ;;
    s) steps=$OPTARG ;;
    k) keep=1 ;;
    *) sed -n '3,9p' "$0"; exit 2 ;;
  esac
done
[ -f "$build/CMakeCache.txt" ] || { echo "no build found at '$build' (use -b)"; exit 2; }

results=$build/stress-results/$(date +%Y%m%d-%H%M%S)
mkdir -p "$results"
cd "$build"
export PATH=$build/bin:$PATH
export BUILD=$build
export CEPH_BASE_PORT=${CEPH_BASE_PORT:-7800}

# ASAN build: leak checks on zone 1's gateway only
if grep -q '^WITH_ASAN:BOOL=ON' CMakeCache.txt; then
  asan=1
  export SLOW_BUILD=1
  export ASAN_OPTIONS="suppressions=$src/qa/asan.supp,detect_odr_violation=0,detect_leaks=0"
  export GATEWAY_ENV="ASAN_OPTIONS=suppressions=$src/qa/asan.supp,detect_odr_violation=0,detect_leaks=1,log_path=$results/asan-zone1 LSAN_OPTIONS=suppressions=$src/qa/lsan.supp,print_suppressions=0"
  zone2_env="ASAN_OPTIONS=$ASAN_OPTIONS,log_path=$results/asan-zone2"
else
  asan=0
  export GATEWAY_ENV=""
  zone2_env=""
fi

echo "build: $build ($([ $asan = 1 ] && echo ASAN || echo normal)), results: $results"

stop_zones() {
  for c in c1 c2; do ../src/mstop.sh $c >/dev/null 2>&1; done
}

echo "$(date +%T) setting up two zones (log: $results/setup.log)"
stop_zones
MON=1 OSD=1 MGR=0 MDS=0 RGW=0 ../src/test/rgw/test-rgw-multisite.sh 2 1 > "$results/setup.log" 2>&1 \
  || { echo "setup failed, see $results/setup.log"; exit 1; }
env $zone2_env ../src/mrgw.sh c2 8201 0 --debug-rgw=10 --debug-ms=0 >> "$results/setup.log" 2>&1
for i in $(seq 60); do
  ../src/mrun c2 radosgw-admin sync status 2>/dev/null | grep -q 'metadata is caught up' && break
  sleep 5
done

result=0
for set in ${sets//,/ }; do
  python3 "$here/stress.py" --set "$set" --steps "$steps" --minutes "$minutes" \
    --reload-every "$reload_every" 2>&1 \
    | tee "$results/stress-$set.log"
  [ ${PIPESTATUS[0]} = 0 ] || result=1
  echo
done

# cleanly exits. so an ASAN build checks zone 1's gateway for leaks
pid=$(cat run/c1/out/radosgw.8101.pid 2>/dev/null)
if [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null; then
  for i in $(seq 600); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
fi

if [ $asan = 1 ]; then
  echo
  echo "ASAN reports (one file per gateway process):"
  problems=0
  for f in "$results"/asan-zone*; do
    [ -e "$f" ] || continue
    what=$(grep -m1 -oE 'ERROR: (AddressSanitizer|LeakSanitizer): [a-z-]+' "$f")
    if [ -n "$what" ]; then
      problems=$((problems + 1))
      echo "  $(basename $f): $what | $(grep -m1 -oE 'SUMMARY: [^.]*' "$f" | cut -c1-120)"
    fi
  done
  echo "  $problems with problems, $(ls "$results"/asan-zone* 2>/dev/null | wc -l) files"
  [ $problems -gt 0 ] && result=1
fi

# keep crash backtraces. the next run replaces the gateway logs
for z in 1 2; do
  grep -h -A60 'Caught signal' run/c$z/out/radosgw.8${z}01.log > "$results/zone$z-crashes.txt" 2>/dev/null
  [ -s "$results/zone$z-crashes.txt" ] && echo "zone $z gateway crashed: see $results/zone$z-crashes.txt" \
    || rm -f "$results/zone$z-crashes.txt"
done
echo "gateway logs (replaced by the next run): $build/run/c1/out, $build/run/c2/out"
if [ $keep = 1 ]; then
  ../src/mrgw.sh c1 8101 0 --debug-rgw=10 --debug-ms=0 >> "$results/setup.log" 2>&1
  echo "zones left running: zone 1 gateway http://localhost:8101, zone 2 gateway http://localhost:8201"
else
  stop_zones
fi
echo
grep -h 'RESULT' "$results"/stress-*.log | cut -c10-
echo "$([ $result = 0 ] && echo PASS || echo FAIL) - results in $results"
exit $result
