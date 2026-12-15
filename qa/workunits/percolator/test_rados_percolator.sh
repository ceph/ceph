#!/usr/bin/env bash
set -ex

DOMAIN="${PERCOLATOR_TSO_DOMAIN:-percolator_proto}"
POOL_REP="${PERCOLATOR_TEST_POOL:-percolator_test_rep}"
POOL_EC="${PERCOLATOR_TEST_EC_POOL:-percolator_test_ec21}"
EC_PROFILE="${PERCOLATOR_EC_PROFILE:-percolator_ec21}"

TSO_PIDS=()
TSO_TMPDIR=""
cleanup() {
  for pid in "${TSO_PIDS[@]}"; do
    kill -TERM "${pid}" 2>/dev/null || true
    wait "${pid}" 2>/dev/null || true
  done
  if [ -n "${TSO_TMPDIR}" ] && [ -d "${TSO_TMPDIR}" ]; then
    rm -rf "${TSO_TMPDIR}"
  fi
}
trap cleanup EXIT

ensure_tso_leader() {
  if ceph tso status "${DOMAIN}" -f json 2>/dev/null | grep -q '"active_id":[[:space:]]*"[^"]\+"'; then
    return 0
  fi
  TSO_TMPDIR=$(mktemp -d "${TMPDIR:-/tmp}/ceph_tso_wu.XXXXXX")
  for idx in a b; do
    ceph-tso \
      --id admin \
      --domain "${DOMAIN}" \
      --member-id "wu-${DOMAIN}-${idx}-$$" \
      --bind-addr "127.0.0.1:0" \
      --lease-ttl-ms 5000 \
      --window-ms 15000 \
      --heartbeat-ms 500 \
      --udp-threads 4 \
      --admin-socket "${TSO_TMPDIR}/tso-${idx}.asok" \
      --log-file "${TSO_TMPDIR}/tso-${idx}.log" \
      -f &
    TSO_PIDS+=("$!")
  done
  for _ in $(seq 1 60); do
    if ceph tso status "${DOMAIN}" -f json 2>/dev/null | grep -q '"active_id":[[:space:]]*"[^"]\+"'; then
      return 0
    fi
    sleep 0.25
  done
  echo "Timed out waiting for ceph-tso leader in domain ${DOMAIN}" >&2
  return 1
}

ensure_tso_leader

# The GC cases (T8, T13, T16, T18-T27) need a transaction age limit and GC
# safety margin of a few seconds (defaults: 3600 s / 300 s); the test refuses
# to run otherwise. The suite yamls set them in ceph.conf as well. At the
# global scope: the test client reads them too.
ceph config set global osd_percolator_max_txn_age "${PERCOLATOR_MAX_TXN_AGE:-10}"
ceph config set global osd_percolator_gc_safety_margin "${PERCOLATOR_GC_MARGIN:-3}"
# Test-only override of the 24 h object removal horizon (T22-T27 expect
# emptied objects to be removed).
ceph config set global osd_percolator_debug_removal_horizon "${PERCOLATOR_REMOVAL_HORIZON:-5}"

# 1. Replicated pool
ceph osd pool create "${POOL_REP}" 32 32 replicated || true
ceph osd pool application enable "${POOL_REP}" rados --yes-i-really-mean-it || true
ceph_test_rados_percolator --pool "${POOL_REP}" --domain "${DOMAIN}" --no-create-pool

# 2. 2+1 Erasure-Coded pool with EC OMAP support (allow_ec_overwrites + allow_ec_optimizations)
ceph osd erasure-code-profile set "${EC_PROFILE}" k=2 m=1 crush-failure-domain=osd --force
ceph osd pool create "${POOL_EC}" 32 32 erasure "${EC_PROFILE}" || true
ceph osd pool set "${POOL_EC}" allow_ec_overwrites true
ceph osd pool set "${POOL_EC}" allow_ec_optimizations true
ceph osd pool application enable "${POOL_EC}" rados --yes-i-really-mean-it || true
ceph osd pool get "${POOL_EC}" supports_omap | grep -q "true"
ceph_test_rados_percolator --pool "${POOL_EC}" --domain "${DOMAIN}" --no-create-pool

exit 0
