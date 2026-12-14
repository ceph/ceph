#!/usr/bin/env bash
# A crimson OSD on BlueStore reports the devices it runs on in its boot
# metadata, as a classic OSD does, so that "ceph device ls" can map it to
# them: https://tracker.ceph.com/issues/84435
# Run from build/:
#   ../qa/run-standalone.sh crimson/boot-metadata.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7203" # git grep '\<7203\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function TEST_device_metadata() {
    local dir=$1

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true \
        --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    run_crimson_osd $dir 0 --osd-objectstore=bluestore || return 1

    local metadata
    metadata=$(ceph osd metadata 0 --format=json) || return 1
    jq . <<< "$metadata"
    jq -e '.osd_objectstore == "bluestore"' <<< "$metadata" > /dev/null || return 1
    # get_device_metadata() always sets the three, empty when the store's
    # devices have no id or path
    local key
    for key in devices device_ids device_paths; do
        if ! jq -e --arg k $key 'has($k)' <<< "$metadata" > /dev/null; then
            echo "osd.0 metadata has no $key"
            return 1
        fi
    done

    # where the device has an id, the mgr maps the OSD to it
    if [ -z "$(jq -r .device_ids <<< "$metadata")" ]; then
        echo "the device of $dir has no id here: not checking ceph device ls"
        return 0
    fi
    local i
    for i in $(seq 1 30); do
        if ceph device ls --format=json |
                jq -e 'any(.[]; .daemons | index("osd.0"))' > /dev/null; then
            ceph device ls
            return 0
        fi
        sleep 2
    done
    ceph device ls
    echo "ceph device ls does not list osd.0"
    return 1
}

main boot-metadata "$@"
