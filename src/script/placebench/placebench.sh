#!/usr/bin/env bash
#
# Copyright (C) 2026 Clyso Technologies Inc.
# SPDX-License-Identifier: LGPL-2.1-or-later
#
# Does cpu placement matter for OSD-like threads? Four hypotheses, each an
# A/B on the same machine, alternated and repeated:
#
#   H1 SMT:       two busy threads on one core's two hardware threads do less
#                 work than on two physical cores
#   H2 hand-off:  passing work between threads costs more across L3 domains
#   H3 neighbours: two daemons sharing one L3 domain do less in total than
#                 on separate domains
#   H4 packing:   a daemon of 2K threads that hand work to each other, K =
#                 cores per L3 domain (at most 4): K cores + K SMT siblings
#                 in one domain vs 2K whole cores over two domains (same
#                 NUMA node, and two nodes)
# and H1b: a thread beside an SMT sibling that busy-polls an empty queue,
# as an idle reactor does.
#
# Needs: Linux, g++, two or more L3 domains (sockets or chiplets) for H2-H4.
# No root; writes only to $OUT (default ./placebench-<host>-<time>). Keeps
# up to 8 cpus busy for about 30 s: run it on an idle machine.
#
#   bash placebench.sh [run_secs=1] [repeats=2]
#   PB_BIN=./placebench bash placebench.sh     (binary built elsewhere)
set -euo pipefail
RUN=${1:-1}
REP=${2:-2}
OUT=${OUT:-$PWD/placebench-$(hostname -s)-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$OUT"
BIN=$OUT/placebench
SRC=$(cd "$(dirname "$0")" && pwd)/placebench.cc
if [[ -n ${PB_BIN:-} ]]; then
  cp "$PB_BIN" "$BIN"        # built elsewhere: g++ -O2 -msse4.2 -pthread
elif command -v g++ >/dev/null; then
  g++ -O2 -msse4.2 -pthread -o "$BIN" "$SRC"
else
  echo "no g++: build $SRC on another x86_64 host with" >&2
  echo "  g++ -O2 -msse4.2 -pthread -o placebench placebench.cc" >&2
  echo "and rerun with PB_BIN=/path/to/placebench" >&2
  exit 1
fi

# --- topology -------------------------------------------------------------
declare -A CORE L3 NODE
for d in ${PB_SYSFS:-/sys/devices/system/cpu}/cpu[0-9]*; do
  c=${d##*cpu}
  [[ -r $d/topology/thread_siblings_list ]] || continue
  CORE[$c]=$(cut -d, -f1 < $d/topology/thread_siblings_list | cut -d- -f1)
  L3[$c]=-1
  n=$(ls -d $d/node[0-9]* 2>/dev/null | head -1 || true)
  NODE[$c]=${n##*node}; NODE[$c]=${NODE[$c]:-0}
  for i in $d/cache/index*; do
    if [[ $(cat $i/level) == 3 ]]; then
      L3[$c]=$(cut -d, -f1 < $i/shared_cpu_list | cut -d- -f1)
    fi
  done
done
# domains, each with its primaries (first thread of each core) and siblings
mapfile -t DOMS < <(for c in "${!L3[@]}"; do echo ${L3[$c]}; done | sort -n -u)
declare -A PRIM SIB
for dom in "${DOMS[@]}"; do
  PRIM[$dom]=""; SIB[$dom]=""
  for c in $(for c in "${!L3[@]}"; do [[ ${L3[$c]} == $dom ]] && echo $c; done | sort -n); do
    if [[ ${CORE[$c]} == $c ]]; then PRIM[$dom]+="$c "; else SIB[$dom]+="$c "; fi
  done
done
sib_of() { # first sibling thread of core $1
  for c in "${!CORE[@]}"; do [[ ${CORE[$c]} == $1 && $c != $1 ]] && { echo $c; return; }; done
  echo ""
}
take() { { echo $1 | tr ' ' '\n' | grep -v '^$' || true; } | head -n $2 | paste -sd, -; }
skip_take() { { echo $1 | tr ' ' '\n' | grep -v '^$' || true; } | tail -n +$(( $2 + 1 )) | head -n $3 | paste -sd, -; }
interleave() { paste -d, <(echo $1 | tr ',' '\n') <(echo $2 | tr ',' '\n') | paste -sd, -; }

L3_BYTES=$(( $(cat ${PB_SYSFS:-/sys/devices/system/cpu}/cpu0/cache/index3/size 2>/dev/null | tr -d K) * 1024 ))
{
  echo "host: $(hostname -s)  $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2)"
  echo "kernel: $(uname -r)  load: $(cut -d' ' -f1-3 /proc/loadavg)"
  echo "L3 domains: ${#DOMS[@]}  L3 size: $(( L3_BYTES / 1024 / 1024 )) MiB"
  for dom in "${DOMS[@]}"; do
    echo "  domain $dom (node ${NODE[$dom]}): cores [${PRIM[$dom]}] siblings [${SIB[$dom]}]"
  done
  echo "run ${RUN}s x ${REP} repeats, alternating"
} | tee "$OUT/topology.txt"

D0=${DOMS[0]}
D1=""   # another L3 domain on D0's numa node
DN=""   # an L3 domain on another numa node
for dom in "${DOMS[@]:1}"; do
  if [[ ${NODE[$dom]} == ${NODE[$D0]} ]]; then [[ -n $D1 ]] || D1=$dom
  else [[ -n $DN ]] || DN=$dom; fi
done
A=$(take "${PRIM[$D0]}" 1)
B=$(skip_take "${PRIM[$D0]}" 1 1)
SA=$(sib_of $A)
# a second physical core for the H1 cells: in D0 if it has one, else nearby
B2=${B:-$( [[ -n ${D1:-$DN} ]] && take "${PRIM[${D1:-$DN}]}" 1 || true)}
[[ -n $SA ]] || echo "no SMT: H1 sibling cells are skipped"
[[ -n $D1 || -n $DN ]] || echo "one L3 domain: H2-H4 cross-domain cells are skipped"

cell() { # name mode cpus [bytes]
  local name=$1 mode=$2 cpus=$3 bytes=${4:-}
  [[ -n $cpus ]] || return 0
  [[ -z ${PB_DRY:-} ]] || { echo "DRY $name [$cpus]"; return 0; }
  local line
  line=$(PB_CPUS=$cpus taskset -c "$cpus" "$BIN" "$mode" "$RUN" $bytes)
  echo "RESULT $name cpus=$cpus $line" | tee -a "$OUT/results.txt"
}
pair() { # name mode cpusA cpusB [bytes]: two daemons at once, summed
  local name=$1 mode=$2 ca=$3 cb=$4 bytes=${5:-}
  [[ -n $ca && -n $cb ]] || return 0
  [[ -z ${PB_DRY:-} ]] || { echo "DRY $name [$ca] [$cb] bytes=$bytes"; return 0; }
  local fa fb
  fa=$(mktemp); fb=$(mktemp)
  PB_CPUS=$ca taskset -c "$ca" "$BIN" "$mode" "$RUN" $bytes > $fa &
  PB_CPUS=$cb taskset -c "$cb" "$BIN" "$mode" "$RUN" $bytes > $fb &
  wait
  echo "RESULT $name a=[$ca] $(cat $fa) | b=[$cb] $(cat $fb)" | tee -a "$OUT/results.txt"
  rm -f $fa $fb
}

ncores() { echo ${PRIM[$1]} | wc -w; }
NC0=$(ncores $D0)
SPLIT=${D1:-$DN}
# H3: two daemons of H threads that fit together in one L3 domain; each
# works on ~30% of the L3
H=$(( NC0 / 2 > 4 ? 4 : NC0 / 2 ))
H3_SAME_A=""; H3_SAME_B=""; H3_SPLIT_B=""; H3_BYTES=0
if (( H >= 1 )); then
  H3_SAME_A=$(take "${PRIM[$D0]}" $H)
  H3_SAME_B=$(skip_take "${PRIM[$D0]}" $H $H)
  [[ -n $SPLIT ]] && (( $(ncores $SPLIT) >= H )) && H3_SPLIT_B=$(take "${PRIM[$SPLIT]}" $H)
  H3_BYTES=$(( L3_BYTES * 3 / 10 / H ))
fi
# H4: a 2K-thread hand-off ring, K = cores per L3 domain (at most 4):
#   one_l3_cores+smt   K cores and their K siblings in one domain
#   one_l3_cores       2K whole cores in one domain (needs a big domain)
#   two_l3_same_node   K whole cores in each of two domains of one node
#   two_l3_other_node  K whole cores in two domains on two nodes
K=$(( NC0 > 4 ? 4 : NC0 ))
ONE_SMT=""
for c in $(take "${PRIM[$D0]}" $K | tr ',' ' '); do
  sb=$(sib_of $c); [[ -n $sb ]] && ONE_SMT+="$c,$sb,"
done
ONE_SMT=${ONE_SMT%,}
(( $(echo $ONE_SMT | tr ',' '\n' | grep -c .) == 2 * K )) || ONE_SMT=""
ONE_CORES=$( (( NC0 >= 2 * K )) && take "${PRIM[$D0]}" $(( 2 * K )) || true)
TWO_NODE=$( [[ -n $D1 ]] && (( $(ncores $D1) >= K )) && echo "$(take "${PRIM[$D0]}" $K),$(take "${PRIM[$D1]}" $K)" || true)
TWO_OTHER=$( [[ -n $DN ]] && (( $(ncores $DN) >= K )) && echo "$(take "${PRIM[$D0]}" $K),$(take "${PRIM[$DN]}" $K)" || true)

for r in $(seq 1 $REP); do
  echo "== round $r" | tee -a "$OUT/results.txt"
  # H1
  cell H1.smallops.one_thread       smallops "$A"
  cell H1.smallops.two_cores        smallops "$( [[ -n $B2 ]] && echo $A,$B2 )"
  cell H1.smallops.two_smt_threads  smallops "$( [[ -n $SA ]] && echo $A,$SA )"
  # H1b: a working thread next to a busy-polling idle thread
  cell H1.poll.sibling_spins        pollwork "$( [[ -n $SA ]] && echo $A,$SA )" 0
  cell H1.poll.sibling_spins_pause  pollwork "$( [[ -n $SA ]] && echo $A,$SA )" 1
  cell H1.poll.other_core_spins     pollwork "$( [[ -n $B2 ]] && echo $A,$B2 )" 0
  # H2
  cell H2.pingpong.same_l3          pingpong "$( [[ -n $B ]] && echo $A,$B )"
  cell H2.pingpong.other_l3_same_node pingpong "$( [[ -n $D1 ]] && echo $A,$(take "${PRIM[$D1]}" 1) )"
  cell H2.pingpong.other_node       pingpong "$( [[ -n $DN ]] && echo $A,$(take "${PRIM[$DN]}" 1) )"
  # H3
  pair H3.l3set.two_daemons_same_l3  copycrc "$H3_SAME_A" "$H3_SAME_B"  $H3_BYTES
  pair H3.l3set.two_daemons_split_l3 copycrc "$H3_SAME_A" "$H3_SPLIT_B" $H3_BYTES
  # H4
  cell H4.pipeline.one_l3_cores+smt   pipeline "$ONE_SMT" 4096
  cell H4.pipeline.one_l3_cores       pipeline "$ONE_CORES" 4096
  cell H4.pipeline.two_l3_same_node   pipeline "$TWO_NODE" 4096
  cell H4.pipeline.two_l3_other_node  pipeline "$TWO_OTHER" 4096
done

python3 - "$OUT/results.txt" <<'PY' | tee "$OUT/summary.txt"
import re, sys, statistics as st
vals = {}
for line in open(sys.argv[1]):
    if not line.startswith("RESULT "):
        continue
    name = line.split()[1]
    rates = [float(x) for x in re.findall(r"rate=([0-9.]+)", line)]
    vals.setdefault(name, []).append(sum(rates))
def med(n): return st.median(vals[n]) if n in vals else None
print(f"{'cell':45} {'median':>10} {'min':>10} {'max':>10}")
for n, v in vals.items():
    print(f"{n:45} {st.median(v):10.2f} {min(v):10.2f} {max(v):10.2f}")
def ratio(label, a, b, unit=""):
    x, y = med(a), med(b)
    if x and y:
        print(f"{label:60} {x / y:6.2f}x")
print()
print("ratios (medians):")
ratio("H1 small ops: two SMT threads / two cores", "H1.smallops.two_smt_threads", "H1.smallops.two_cores")
ratio("H1 small ops: two cores / one thread", "H1.smallops.two_cores", "H1.smallops.one_thread")
ratio("H1b worker beside a polling SMT sibling / alone", "H1.poll.sibling_spins", "H1.smallops.one_thread")
ratio("H1b worker beside a polling SMT sibling with pause / alone", "H1.poll.sibling_spins_pause", "H1.smallops.one_thread")
ratio("H1b worker beside a poller on another core / alone", "H1.poll.other_core_spins", "H1.smallops.one_thread")
ratio("H2 hand-off: other L3, same node / same L3 (higher = slower)", "H2.pingpong.other_l3_same_node", "H2.pingpong.same_l3")
ratio("H2 hand-off: other node / same L3 (higher = slower)", "H2.pingpong.other_node", "H2.pingpong.same_l3")
ratio("H3 two daemons: same L3 / split", "H3.l3set.two_daemons_same_l3", "H3.l3set.two_daemons_split_l3")
ratio("H4 ring: one L3 whole cores / one L3 cores+SMT", "H4.pipeline.one_l3_cores", "H4.pipeline.one_l3_cores+smt")
ratio("H4 ring: two L3 same node / one L3 cores+SMT", "H4.pipeline.two_l3_same_node", "H4.pipeline.one_l3_cores+smt")
ratio("H4 ring: two L3 other node / one L3 cores+SMT", "H4.pipeline.two_l3_other_node", "H4.pipeline.one_l3_cores+smt")
ratio("H4 ring: two L3 other node / two L3 same node", "H4.pipeline.two_l3_other_node", "H4.pipeline.two_l3_same_node")
PY
echo "results in $OUT"
