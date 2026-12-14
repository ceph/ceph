#!/usr/bin/env bash
#
# Raising require_osd_release from tentacle straight to vampire commits the
# upgrade to pools over zones and is the first umbrella+ epoch, in one
# OSDMap update. The commit moves the erasure coded pools on profile
# 'default' to copies of it, which are only pending in that update; the
# first umbrella+ epoch must still give those pools their EC shard counts
# and the split_reads flag.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7664" # git grep '\<7664\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--mon-debug-no-require-vampire --mon-debug-no-require-umbrella "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function pool_json() {
    ceph osd pool ls detail -f json | jq -c --arg p $1 '.[]|select(.pool_name==$p)'
}

# expect pool $1 to have the split_reads flag and EC shard counts $2 and $3
function expect_upgraded_pool() {
    local pool=$1 k=$2 m=$3
    local json=$(pool_json $pool)
    echo "pool $pool: $json"
    echo "$json" | jq -r .flags_names | tr , '\n' | grep -qx split_reads || return 1
    test "$(echo "$json" | jq .ec_data_shard_count)" = $k || return 1
    test "$(echo "$json" | jq .ec_coding_shard_count)" = $m || return 1
}

function TEST_first_umbrella_epoch_reads_pending_profile() {
    local dir=$1
    run_mon $dir a || return 1
    test "$(ceph osd dump -f json | jq -r .require_osd_release)" = tentacle || return 1

    # a FastEC pool on profile 'default', the commit moves it to a copy
    ceph osd pool create ecdefault 8 8 erasure || return 1
    ceph osd pool set ecdefault allow_ec_optimizations true || return 1
    # a FastEC pool on a profile that is no one's copy
    ceph osd erasure-code-profile set named plugin=isa technique=reed_sol_van \
        k=2 m=1 crush-failure-domain=osd || return 1
    ceph osd pool create ecnamed 8 8 erasure named || return 1
    ceph osd pool set ecnamed allow_ec_optimizations true || return 1
    # tentacle encodes pools without the EC shard counts or split_reads
    test "$(pool_json ecdefault | jq .ec_data_shard_count)" = 0 || return 1

    ceph osd require-osd-release vampire --yes-i-really-mean-it || return 1
    test "$(ceph osd dump -f json | jq -r .require_osd_release)" = vampire || return 1
    test "$(pool_json ecdefault | jq -r .erasure_code_profile)" = ecdefault-k2-m2 || return 1

    expect_upgraded_pool ecnamed 2 1 || return 1
    expect_upgraded_pool ecdefault 2 2 || return 1
    ! grep -q 'could not parse erasure code profile' $dir/mon.a.log || return 1
}

main mon-upgrade-ec-profile-copy "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh mon-upgrade-ec-profile-copy.sh"
# End:
