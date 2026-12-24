#!/usr/bin/env bash
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

_cmp_json_field() {
    local a=$1
    local b=$2
    local field=$3
    local name=$4
    local av
    local bv
    av=$(echo "$a" | jq -c "$field") || return 1
    bv=$(echo "$b" | jq -c "$field") || return 1
    if [ "$av" != "$bv" ]; then
        echo "Mismatch for $name at $field: classic=$av vs crimson=$bv"
        return 1
    fi
}

_assert_pg_json_sane() {
    local pgid=$1
    local json=$2
    local kind=$3

    echo "$json" | jq -e . >/dev/null || {
        echo "Invalid JSON output ($kind): $json"
        return 1
    }

    if [ "$kind" = "query" ]; then
        echo "$json" | jq -e --arg pgid "$pgid" '(.pgid == $pgid) or (.pg.pgid == $pgid) or (.info.pgid == $pgid)' >/dev/null || {
            echo "Query output missing pgid ($pgid): $json"
            return 1
        }
    fi
}

_wait_for_pg_query_ok() {
    local pgid=$1
    local timeout=${2:-60}
    local deadline=$(( $(date +%s) + timeout ))
    local had_xtrace=0
    case "$-" in
      *x*) had_xtrace=1; set +x ;;
    esac
    while [ $(date +%s) -lt $deadline ]; do
        local q
        q=$(_run_pg_json "$pgid" query 2>/dev/null || true)
        if [ -n "$q" ]; then
          if _assert_pg_json_sane "$pgid" "$q" query >/dev/null 2>&1; then
            if [ $had_xtrace -eq 1 ]; then
              set -x
            fi
            return 0
          fi
        fi
        sleep 1
    done
    if [ $had_xtrace -eq 1 ]; then
      set -x
    fi
    echo "Timed out waiting for pg $pgid query to succeed"
    ceph -s || true
    return 1
}

# Run a subcommand and return JSON
# Usage: _run_pg_json <pgid> <subcmd> [offset_json]
_run_pg_json() {
    local pgid=$1
    local subcmd=$2
    local offset_json=$3
    if [ -n "$offset_json" ]; then
        ceph --format json pg $pgid $subcmd "$offset_json" | awk 'BEGIN{p=0} /^[[:space:]]*[\[{]/{p=1} p{print}'
    else
        ceph --format json pg $pgid $subcmd | awk 'BEGIN{p=0} /^[[:space:]]*[\[{]/{p=1} p{print}'
    fi
}

# Save JSON outputs for a given OSD type
_save_outputs() {
    local pgid=$1
    local outdir=$2
    local qjson ljson ujson ujson_offset
    qjson=$(_run_pg_json $pgid query) || return 1
    _assert_pg_json_sane "$pgid" "$qjson" query || return 1
    ljson=$(_run_pg_json $pgid log) || return 1
    _assert_pg_json_sane "$pgid" "$ljson" log || return 1
    ujson=$(_run_pg_json $pgid list_unfound) || return 1
    _assert_pg_json_sane "$pgid" "$ujson" list_unfound || return 1
    # Test offset parameter with a valid json-encoded hobject_t.
    # '{}' decodes as a default hobject_t and should behave like no offset.
    ujson_offset=$(_run_pg_json $pgid list_unfound '{}') || return 1
    _assert_pg_json_sane "$pgid" "$ujson_offset" list_unfound || return 1
    echo "$qjson" > "$outdir/query.json"
    echo "$ljson" > "$outdir/log.json"
    echo "$ujson" > "$outdir/list_unfound.json"
    echo "$ujson_offset" > "$outdir/list_unfound_offset.json"
}

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7195" # git grep '\<7195\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--crimson_cpu_num=2 "

    export OUTDIR=${TMPDIR:-/tmp}/pg-subcommands-$$
    rm -rf "$OUTDIR"
    mkdir -p "$OUTDIR"
    trap 'rm -rf "$OUTDIR"' EXIT

    local funcs
    if [ $# -gt 0 ]; then
        funcs="$*"
    elif [ -n "$PG_SUBCOMMANDS_FUNCS" ]; then
        funcs="$PG_SUBCOMMANDS_FUNCS"
    else
        funcs="TEST_a_classic_save_outputs TEST_b_crimson_save_and_compare TEST_c_crimson_tell_pg TEST_d_crimson_query_while_peering"
    fi
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function TEST_a_classic_save_outputs() {
    local dir=$1

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true \
      --osd_pool_default_crimson=false || return 1
    run_mgr $dir x || return 1

    # Run classic OSD first
    echo "=== Running Classic OSD ==="
    run_osd $dir 0 || return 1

    local poolname=foo
    create_pool $poolname 1 1 || return 1

    local objname=obj-$$
    local pgid
    pgid=$(get_pg $poolname $objname) || return 1

    _wait_for_pg_query_ok $pgid 60 || return 1

    mkdir -p "$OUTDIR/classic"
    _save_outputs $pgid "$OUTDIR/classic" || return 1

    delete_pool $poolname
}

function TEST_b_crimson_save_and_compare() {
    local dir=$1

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true \
      --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1

    echo "=== Running Crimson OSD ==="
    run_crimson_osd $dir 0 || return 1

    local poolname=foo
    create_pool $poolname 1 1 || return 1
    ceph osd pool ls detail --format json |
      jq -e --arg pool "$poolname" '.[] | select(.pool_name == $pool) | (.flags_names // [] | index("crimson"))' >/dev/null || return 1

    local objname=obj-$$
    local pgid
    pgid=$(get_pg $poolname $objname) || return 1

    _wait_for_pg_query_ok $pgid 60 || return 1

    mkdir -p "$OUTDIR/crimson"
    _save_outputs $pgid "$OUTDIR/crimson" || return 1

    if [ -f "$OUTDIR/classic/query.json" ]; then
        echo "=== Comparing Classic vs Crimson Outputs ==="
        local classic_query crimson_query classic_unfound crimson_unfound
        classic_query=$(cat "$OUTDIR/classic/query.json")
        crimson_query=$(cat "$OUTDIR/crimson/query.json")
        classic_unfound=$(cat "$OUTDIR/classic/list_unfound.json")
        crimson_unfound=$(cat "$OUTDIR/crimson/list_unfound.json")

        _cmp_json_field "$classic_query" "$crimson_query" '(.pgid // .pg.pgid // .info.pgid)' "query.pgid" || return 1
        _cmp_json_field "$classic_unfound" "$crimson_unfound" '(.missing.num_missing // .num_missing // 0)' "list_unfound.num_missing" || return 1
        _cmp_json_field "$classic_unfound" "$crimson_unfound" '(.missing.num_unfound // .num_unfound // 0)' "list_unfound.num_unfound" || return 1
    fi

    # Verify list_unfound with offset behaves same as no offset
    local t base off
    for t in classic crimson; do
      if [ ! -f "$OUTDIR/$t/list_unfound.json" ]; then
          continue
      fi
      base=$(cat "$OUTDIR/$t/list_unfound.json") || return 1
      off=$(cat "$OUTDIR/$t/list_unfound_offset.json") || return 1
      _cmp_json_field "$base" "$off" '(.missing.num_missing // .num_missing // 0)' "list_unfound offset vs no offset ($t).num_missing" || return 1
      _cmp_json_field "$base" "$off" '(.missing.num_unfound // .num_unfound // 0)' "list_unfound offset vs no offset ($t).num_unfound" || return 1
    done

    delete_pool $poolname
}

# "ceph tell <pgid> <command>": the client checks the command with the
# description from the OSD, and adds the PG id only after that
function TEST_c_crimson_tell_pg() {
    local dir=$1

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true \
      --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    run_crimson_osd $dir 0 || return 1

    create_pool foo 1 1 || return 1
    wait_for_clean || return 1
    local pgid
    pgid=$(get_pg foo obj) || return 1

    local result=0
    local cmd
    for cmd in query log list_unfound scrub_metrics \
            scrub deep-scrub schedule-scrub schedule-deep-scrub; do
        if ! ceph --format json tell $pgid $cmd > $dir/out 2> $dir/err; then
            echo "WRONG $cmd: $(tail -1 $dir/err)"
            result=1
        fi
    done
    ceph --format json tell $pgid query |
        jq -e --arg pgid $pgid '.info.pgid == $pgid or .pgid == $pgid' || result=1
    return $result
}

# write_many <pool> <prefix> <number>: small objects, many at a time
function write_many() {
    timeout 300 python3 - "$@" << 'EOF'
import os
import sys
import rados

pool, prefix, number = sys.argv[1], sys.argv[2], int(sys.argv[3])
cluster = rados.Rados(conffile='', name='client.admin')
cluster.conf_parse_env('CEPH_ARGS')
cluster.connect()
with cluster.open_ioctx(pool) as ioctx:
    for start in range(0, number, 50):
        writes = [ioctx.aio_write_full('%s%d' % (prefix, i), os.urandom(100))
                  for i in range(start, min(start + 50, number))]
        for write in writes:
            write.wait_for_complete_and_cb()
            if write.get_return_value() < 0:
                sys.exit('a write failed: %d' % write.get_return_value())
cluster.shutdown()
EOF
}

# query_all_the_time <admin socket> <pgid> <file>: from before the OSD starts,
# until the file exists. Prints the number of answers. Not with 'ceph tell',
# which takes longer to start than the OSD to peer.
function query_all_the_time() {
    python3 - "$@" << 'EOF'
import json
import os
import socket
import struct
import sys

asok, pgid, stop = sys.argv[1:]

def ask(prefix):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(30)
        s.connect(asok)
        s.sendall(json.dumps({'prefix': prefix, 'pgid': pgid}).encode() + b'\0')
        answer = s.makefile('rb')
        size, = struct.unpack('>I', answer.read(4))
        return json.loads(answer.read(size))

answers = {'query': 0, 'list_unfound': 0}
while not os.path.exists(stop):
    for prefix in answers:
        try:
            ask(prefix)
            answers[prefix] += 1
        except (OSError, ValueError, struct.error):
            # not started yet, or not the primary
            pass
print('answers: %s' % answers)
sys.exit(0 if all(answers.values()) else 1)
EOF
}

# An OSD has clones that the others have never heard of. When it is back, it
# removes them while it handles a peering event, and each of them needs a read
# of the snap mapper. The PG cannot tell its state in the middle of that.
function TEST_d_crimson_query_while_peering() {
    local dir=$1
    local objects=1000

    run_mon $dir a --osd_pool_default_size=2 --osd_pool_default_min_size=1 \
      --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1; do
        # An OSD that misses many objects is not made the primary, or not kept in
        # the acting set, before it has recovered. This one has to merge the log
        # as the primary: only that answers the queries.
        run_crimson_osd $dir $id --osd-objectstore=bluestore --debug-osd=10 \
            --osd-force-auth-primary-missing-objects=100000 \
            --osd-async-recovery-min-cost=100000 || return 1
    done
    ceph osd set noout || return 1
    create_pool foo 1 1 || return 1
    wait_for_clean || return 1
    write_many foo obj $objects || return 1

    local pgid
    pgid=$(get_pg foo obj0) || return 1
    local primary other
    primary=$(get_primary foo obj0) || return 1
    other=$((1 - primary))
    local -a primary_cmd other_cmd
    mapfile -d '' -t primary_cmd < /proc/$(cat $dir/osd.$primary.pid)/cmdline
    mapfile -d '' -t other_cmd < /proc/$(cat $dir/osd.$other.pid)/cmdline

    echo "osd.$primary makes the clones alone"
    kill_daemons $dir TERM osd.$other || return 1
    ceph osd down $other || return 1
    wait_for_osd down $other || return 1
    rados -p foo mksnap snap || return 1
    write_many foo obj $objects || return 1

    echo "osd.$other goes on without them"
    kill_daemons $dir TERM osd.$primary || return 1
    ceph osd down $primary || return 1
    wait_for_osd down $primary || return 1
    ceph osd lost $primary --yes-i-really-mean-it || return 1
    "${other_cmd[@]}" &
    wait_for_osd up $other || return 1
    timeout 120 rados -p foo put later $dir/osd.$other.pid || return 1

    echo "osd.$primary is back, and gets queries"
    local -a clients=()
    local i
    for i in 1 2 3; do
        query_all_the_time $(get_asok_path osd.$primary) $pgid $dir/enough &
        clients+=($!)
    done
    "${primary_cmd[@]}" &
    local result=0
    wait_for_osd up $primary || result=1
    # wait_for_clean goes on for minutes if the OSD has crashed
    for i in $(seq 1 300); do
        is_clean && break
        grep -q 'Stopping all shards' $dir/osd.$primary.log && break
        sleep 1
    done
    is_clean || result=1
    touch $dir/enough
    local client
    for client in ${clients[@]}; do
        if ! wait $client; then
            echo "WRONG: no answer to a query"
            result=1
        fi
    done
    if grep 'Stopping all shards' $dir/osd.$primary.log; then
        echo "WRONG: osd.$primary crashed"
        return 1
    fi
    if ! grep -q 'op type indicates creation' $dir/osd.$primary.log; then
        echo "SETUP FAILED: osd.$primary had no clone to remove"
        return 1
    fi
    return $result
}

# Run cd build && ../qa/run-standalone.sh crimson/pg-subcommands.sh
main pg-subcommands "$@"
