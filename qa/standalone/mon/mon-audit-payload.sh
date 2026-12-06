#!/usr/bin/env bash
#
# The audit log entries of a mon command carry a JSON payload of type
# "mon_command" along with their text (see LogEntry::payload). Check
# that the dispatch, access denied and finished entries of a command
# carry it, that the entries of one command share an event id, also when
# a peon forwards the command to the leader, that the entries of
# read-only commands, logged at debug, carry none, and that the arguments
# of config-key set and config-key put stay out of it as they do out of
# the text, while the prefix is in it.
#
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7162" # git grep '\<7162\>' : there must be only one
    export CEPH_MON_B="127.0.0.1:7163" # git grep '\<7163\>' : there must be only one
    export CEPH_MON_C="127.0.0.1:7164" # git grep '\<7164\>' : there must be only one
    export CEPH_ARGS

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# Run mon.a, or with $2 = 3 mon.a, mon.b and mon.c, with cephx (access
# denied needs it: with auth none every command is allowed); the keys of
# mon. and client.admin are in $dir/keyring. CLUSTER_ARGS has what a
# client needs but the mon addresses, BASE_ARGS has those as well.
function run_mon_cephx() {
    local dir=$1
    local count=${2:-1}
    local hosts=$CEPH_MON

    ceph-authtool --create-keyring $dir/keyring --gen-key -n mon. \
        --cap mon 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n client.admin \
        --cap mon 'allow *' || return 1

    if [ $count -eq 3 ]; then
        hosts+=",$CEPH_MON_B,$CEPH_MON_C"
    fi
    CLUSTER_ARGS="--fsid=$(uuidgen) "
    CLUSTER_ARGS+="--auth_cluster_required=cephx --auth_service_required=cephx "
    CLUSTER_ARGS+="--auth_client_required=cephx "
    BASE_ARGS="$CLUSTER_ARGS --mon-host=$hosts "
    CEPH_ARGS="$BASE_ARGS --keyring=$dir/keyring "
    run_mon $dir a --public-addr=$CEPH_MON || return 1
    if [ $count -eq 3 ]; then
        run_mon $dir b --public-addr=$CEPH_MON_B || return 1
        run_mon $dir c --public-addr=$CEPH_MON_C || return 1
        wait_for_quorum 60 3 || return 1
    fi
}

# event ids are name-based (version 5) uuids
UUID5_RE='^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'

# The entries of the audit channel, one JSON object per line: the mon
# that logged the entry, its priority and message, and the data of its
# mon_command payload, null if it has none.
function audit_entries() {
    ceph log last 10000 debug audit --format=json |
        jq -c '.[] | {mon: .name, priority, message,
                      data: (if .payload.type == "mon_command"
                             then .payload.data else null end)}'
}

# Wait for the last entry of audit_entries for which jq filter $1 holds;
# print it.
function wait_for_audit() {
    local filter=$1
    local entry i

    for ((i = 0; i < 60; i++)); do
        entry=$(audit_entries | jq -c "select($filter)" | tail -1)
        if [ -n "$entry" ]; then
            echo "$entry"
            return 0
        fi
        sleep 1
    done
    echo "no audit entry for which $filter holds:" >&2
    audit_entries >&2
    return 1
}

# Check that jq filter $1 holds for JSON $2.
function check_entry() {
    jq -e "$1" <<< "$2" > /dev/null && return 0
    echo "$1 does not hold for $2" >&2
    return 1
}

function TEST_command_payload() {
    local dir=$1

    run_mon_cephx $dir || return 1

    ceph osd set noout || return 1

    local cmd='.data.cmd.prefix == "osd set" and .data.cmd.key == "noout"'
    local dispatch finished
    dispatch=$(wait_for_audit "$cmd and .data.cmd_state == \"dispatch\"") || return 1
    finished=$(wait_for_audit "$cmd and .data.cmd_state == \"finished\"") || return 1

    # one event, with a result only once the command finished
    local id
    id=$(jq -r .data.event_id <<< "$dispatch")
    [[ "$id" =~ $UUID5_RE ]] || return 1
    check_entry ".data.event_id == \"$id\"" "$finished" || return 1
    check_entry '.data | has("cmd_retval") | not' "$dispatch" || return 1
    check_entry '.data.cmd_retval == 0' "$finished" || return 1
    check_entry '.priority == "[INF]"' "$dispatch" || return 1
    check_entry '.priority == "[INF]"' "$finished" || return 1

    # the payload names the client as the text does, and the text is as
    # it always was
    local name addrs text
    check_entry '.data.entity_name == "client.admin"' "$dispatch" || return 1
    name=$(jq -r .data.name <<< "$dispatch")
    addrs=$(jq -r .data.addrs <<< "$dispatch")
    [[ "$name" == client.* ]] || return 1
    [ -n "$addrs" ] || return 1
    local from="from='$name $addrs' entity='client.admin' "
    text=$(jq -r .message <<< "$dispatch")
    [[ "$text" == "${from}cmd=[{"*"}]: dispatch" ]] || return 1
    text=$(jq -r .message <<< "$finished")
    [[ "$text" == "${from}cmd='[{"*"}]': finished" ]] || return 1

    # a read-only command is logged at debug, without a payload
    ceph osd dump > /dev/null || return 1
    local ro
    ro=$(wait_for_audit '.message | test("cmd=\\[\\{\"prefix\": ?\"osd dump\".*: dispatch$")') || return 1
    check_entry '.priority == "[DBG]"' "$ro" || return 1
    check_entry '.data == null' "$ro" || return 1

    # every payload the mon made is dumped as an object
    ceph log last 10000 debug audit --format=json |
        jq -e 'all(.[]; has("payload_raw") | not)' > /dev/null || return 1
}

# A peon logs a dispatch entry for a command it forwards to the leader,
# which logs its own dispatch entry and the finished one. All three share
# the command's event id.
function TEST_forwarded_command_payload() {
    local dir=$1

    run_mon_cephx $dir 3 || return 1

    local status leader peon
    status=$(ceph quorum_status --format=json) || return 1
    leader=$(jq -r .quorum_leader_name <<< "$status")
    peon=$(jq -r --arg leader "$leader" \
              '[.quorum_names[] | select(. != $leader)][0]' <<< "$status")
    local peon_addr
    case $peon in
        a) peon_addr=$CEPH_MON ;;
        b) peon_addr=$CEPH_MON_B ;;
        c) peon_addr=$CEPH_MON_C ;;
    esac
    [[ "$leader" =~ ^[abc]$ && -n "$peon_addr" ]] || return 1

    # talk only to the peon
    CEPH_ARGS="$CLUSTER_ARGS --mon-host=$peon_addr --keyring=$dir/keyring " \
        ceph osd set noout || return 1

    local cmd='.data.cmd.prefix == "osd set" and .data.cmd.key == "noout"'
    local finished id
    finished=$(wait_for_audit "$cmd and .data.cmd_state == \"finished\"") || return 1
    check_entry ".mon == \"mon.$leader\"" "$finished" || return 1
    id=$(jq -r .data.event_id <<< "$finished")
    [[ "$id" =~ $UUID5_RE ]] || return 1

    local m
    for m in $peon $leader; do
        wait_for_audit "$cmd and .data.cmd_state == \"dispatch\" and .mon == \"mon.$m\"" \
            > /dev/null || return 1
    done
    local ids
    ids=$(audit_entries | jq -r "select($cmd) | .data.event_id" | sort -u)
    if [ "$ids" != "$id" ]; then
        echo "the entries of the command have event ids $ids, not only $id:" >&2
        audit_entries | jq -c "select($cmd)" >&2
        return 1
    fi
}

function TEST_access_denied_payload() {
    local dir=$1

    run_mon_cephx $dir || return 1
    ceph auth get-or-create client.ro mon 'allow r' > $dir/ro.keyring || return 1

    # client.ro may not set flags
    if CEPH_ARGS="$BASE_ARGS" ceph --name client.ro --keyring $dir/ro.keyring \
           osd set noup ; then
        return 1
    fi

    local cmd='.data.cmd.prefix == "osd set" and .data.cmd.key == "noup"'
    local denied
    denied=$(wait_for_audit "$cmd") || return 1
    check_entry '.data.cmd_state == "access denied"' "$denied" || return 1
    check_entry '.data.cmd_retval == -13' "$denied" || return 1
    check_entry '.data.entity_name == "client.ro"' "$denied" || return 1
    check_entry '.priority == "[INF]"' "$denied" || return 1
    check_entry '.message | endswith(":  access denied")' "$denied" || return 1

    # it was never dispatched
    [ $(audit_entries | jq -c "select($cmd)" | wc -l) -eq 1 ] || return 1
}

function TEST_config_key_set_payload() {
    local dir=$1

    run_mon_cephx $dir || return 1

    # put is the deprecated name of set
    local verb
    for verb in set put ; do
        local key=audit-test/$verb
        local secret=$(uuidgen)
        ceph config-key $verb $key $secret || return 1

        # only its finished entry is logged, with the prefix of the command
        # and none of its arguments
        local cmd=".data.cmd == {\"prefix\": \"config-key $verb\"}"
        local finished
        finished=$(wait_for_audit "$cmd") || return 1
        check_entry '.data.cmd_state == "finished"' "$finished" || return 1
        check_entry '.data.cmd_retval == 0' "$finished" || return 1
        check_entry '.data.entity_name == "client.admin"' "$finished" || return 1
        [ $(audit_entries | jq -c "select($cmd)" | wc -l) -eq 1 ] || return 1
        if ceph log last 10000 debug audit --format=json |
                grep -q -e "$secret" -e "$key" ; then
            echo "config-key $verb arguments are in the audit log" >&2
            return 1
        fi

        # the mon's own log has the key, but not the value
        grep -q -F "handle_command mon_command([{prefix=config-key $verb, key=$key}]" \
            $dir/mon.a.log || return 1
        if grep mon_command $dir/mon.a.log | grep -q -e "$secret" ; then
            echo "the config-key $verb value is in the mon log" >&2
            return 1
        fi
    done
}

main mon-audit-payload "$@"

# Local Variables:
# compile-command: "cd ../../../build ; ninja ceph-mon ceph-authtool && ../qa/run-standalone.sh mon-audit-payload.sh"
# End:
