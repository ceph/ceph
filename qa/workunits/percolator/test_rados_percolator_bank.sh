#!/usr/bin/env bash
set -ex

POOL_TYPE="${PERCOLATOR_POOL_TYPE:-replicated}"
DOMAIN="${PERCOLATOR_TSO_DOMAIN:-percolator_bank}"
ACCOUNTS="${PERCOLATOR_ACCOUNTS:-256}"
WRITERS="${PERCOLATOR_WRITERS:-8}"
READERS="${PERCOLATOR_READERS:-4}"
DURATION="${PERCOLATOR_DURATION:-180}"
PG_NUM="${PERCOLATOR_PG_NUM:-32}"
SEED="${PERCOLATOR_BANK_SEED:-}"
TTL_MS="${PERCOLATOR_TTL_MS:-2000}"

while [ $# -gt 0 ]; do
  case "$1" in
    --pool-type) POOL_TYPE="$2"; shift 2 ;;
    --domain)    DOMAIN="$2"; shift 2 ;;
    --accounts)  ACCOUNTS="$2"; shift 2 ;;
    --writers)   WRITERS="$2"; shift 2 ;;
    --readers)   READERS="$2"; shift 2 ;;
    --duration)  DURATION="$2"; shift 2 ;;
    --pg-num)    PG_NUM="$2"; shift 2 ;;
    --seed)      SEED="$2"; shift 2 ;;
    --ttl-ms)    TTL_MS="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [ -z "${SEED}" ]; then
  SEED=$(od -An -N8 -tu8 /dev/urandom | tr -d '[:space:]')
fi

# Archive seed + JSONL history directly into teuthology's job archive directory
if [ -n "${TESTDIR:-}" ]; then
  ARCHIVE_DIR="${TESTDIR}/archive/percolator_bank_${POOL_TYPE}"
else
  ARCHIVE_DIR="${PERCOLATOR_ARCHIVE_DIR:-/tmp/percolator_bank_${POOL_TYPE}_archive}"
fi
mkdir -p "${ARCHIVE_DIR}"

POOL="percolator_bank_${POOL_TYPE}"
HISTORY_FILE="${ARCHIVE_DIR}/bank_history.jsonl"
SEED_FILE="${ARCHIVE_DIR}/seed.txt"
printf '%s\n' "${SEED}" > "${SEED_FILE}"

TSO_PIDS=()
TSO_TMPDIR=""

dump_cluster_state() {
  local out="$1"
  {
    echo "=== date: $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
    ceph status || true
    echo "--- tso status ---"
    ceph tso status "${DOMAIN}" || true
    echo "--- pg stat ---"
    ceph pg stat || true
    echo "--- pool detail ---"
    ceph osd pool ls detail || true
  } > "${out}" 2>&1
}

cleanup() {
  dump_cluster_state "${ARCHIVE_DIR}/cluster_after.txt"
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
  TSO_TMPDIR=$(mktemp -d "${TMPDIR:-/tmp}/ceph_tso_bank.XXXXXX")
  for idx in a b; do
    ceph-tso \
      --id admin \
      --domain "${DOMAIN}" \
      --member-id "bank-${DOMAIN}-${idx}-$$" \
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

if [ "${POOL_TYPE}" = "ec21" ]; then
  EC_PROFILE="percolator_bank_ec21"
  ceph osd erasure-code-profile set "${EC_PROFILE}" k=2 m=1 crush-failure-domain=osd --force
  ceph osd pool create "${POOL}" "${PG_NUM}" "${PG_NUM}" erasure "${EC_PROFILE}" || true
  ceph osd pool set "${POOL}" allow_ec_overwrites true
  ceph osd pool set "${POOL}" allow_ec_optimizations true
  ceph osd pool get "${POOL}" supports_omap | grep -q "true"
elif [ "${POOL_TYPE}" = "replicated" ]; then
  ceph osd pool create "${POOL}" "${PG_NUM}" "${PG_NUM}" replicated || true
else
  echo "Unsupported --pool-type: ${POOL_TYPE} (expected replicated or ec21)" >&2
  exit 2
fi
ceph osd pool application enable "${POOL}" rados --yes-i-really-mean-it || true

dump_cluster_state "${ARCHIVE_DIR}/cluster_before.txt"

cat > "${ARCHIVE_DIR}/replay.sh" <<EOF
#!/usr/bin/env bash
set -ex
ceph_test_rados_percolator_bank \\
  --pool "${POOL}" \\
  --domain "${DOMAIN}" \\
  --no-create-pool \\
  --accounts "${ACCOUNTS}" \\
  --writers "${WRITERS}" \\
  --readers "${READERS}" \\
  --duration "${DURATION}" \\
  --ttl-ms "${TTL_MS}" \\
  --seed "${SEED}" \\
  --history "${HISTORY_FILE}" \\
  --seed-file "${SEED_FILE}"
EOF
chmod +x "${ARCHIVE_DIR}/replay.sh"

ceph_test_rados_percolator_bank \
  --pool "${POOL}" \
  --domain "${DOMAIN}" \
  --no-create-pool \
  --accounts "${ACCOUNTS}" \
  --writers "${WRITERS}" \
  --readers "${READERS}" \
  --duration "${DURATION}" \
  --ttl-ms "${TTL_MS}" \
  --seed "${SEED}" \
  --history "${HISTORY_FILE}" \
  --seed-file "${SEED_FILE}"

exit 0
