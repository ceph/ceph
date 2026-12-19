#!/usr/bin/env bash
#
# The audit log entries of a mon command carry a JSON payload of type
# "mon_command" along with their text (see LogEntry::payload). Check
# that the dispatch, access denied and finished entries of a command
# carry it, that the entries of one command share an event id, that the
# entries of read-only commands, logged at debug, carry none, and that
# the arguments of config-key set stay out of it as they do out of the
# text, while its prefix is in it.
#
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7162" # git grep '\<7162\>' : there must be only one
    export CEPH_ARGS

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# Run mon.a with cephx (access denied needs it: with auth none every
# command is allowed); the keys of mon. and client.admin are in
# $dir/keyring.
function run_mon_cephx() {
    local dir=$1

    ceph-authtool --create-keyring $dir/keyring --gen-key -n mon. \
        --cap mon 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n client.admin \
        --cap mon 'allow *' || return 1

    BASE_ARGS="--fsid=$(uuidgen) --mon-host=$CEPH_MON "
    BASE_ARGS+="--auth_cluster_required=cephx --auth_service_required=cephx "
    BASE_ARGS+="--auth_client_required=cephx "
    CEPH_ARGS="$BASE_ARGS --keyring=$dir/keyring "
    run_mon $dir a || return 1
}

# The entries of the audit channel, one JSON object per line: the entry's
# priority and message, and the data of its mon_command payload, null if it
# has none.
function audit_entries() {
    ceph log last 10000 debug audit --format=json |
        jq -c '.[] | {priority, message,
                      data: (if .payload == null then null
                             else (.payload | fromjson
                                   | if .type == "mon_command" then .data
                                     else null end)
                             end)}'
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
    [[ "$id" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] || return 1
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

    local secret=$(uuidgen)
    ceph config-key set audit-test/key $secret || return 1

    # only its finished entry is logged, with the prefix of the command
    # and none of its arguments
    local cmd='.data.cmd == {"prefix": "config-key set"}'
    local finished
    finished=$(wait_for_audit "$cmd") || return 1
    check_entry '.data.cmd_state == "finished"' "$finished" || return 1
    check_entry '.data.cmd_retval == 0' "$finished" || return 1
    check_entry '.data.entity_name == "client.admin"' "$finished" || return 1
    [ $(audit_entries | jq -c "select($cmd)" | wc -l) -eq 1 ] || return 1
    if ceph log last 10000 debug audit --format=json |
            grep -q -e "$secret" -e audit-test/key ; then
        echo "config-key set arguments are in the audit log" >&2
        return 1
    fi
}

main mon-audit-payload "$@"

# Local Variables:
# compile-command: "cd ../../../build ; ninja ceph-mon ceph-authtool && ../qa/run-standalone.sh mon-audit-payload.sh"
# End:
