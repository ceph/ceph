#!/usr/bin/env bash
set -ex

# Test the osd_perf_query module: add each type of query, run client IO, and
# check that the counters the OSDs report for it reach the mgr.

POOL=osd_perf_query_test
OBJ=client_obj
IMAGE_OBJ=rbd_data.7.abc123.0000
NUM_WRITES=5
NUM_READS=3
TIMEOUT=120

function expect_false() {
  if "$@"; then return 1; else return 0; fi
}

# wait_for <command...>: retry until the command succeeds
function wait_for() {
  local deadline=$((SECONDS + TIMEOUT))
  until "$@"; do
    if [ $SECONDS -ge $deadline ]; then
      echo "timed out waiting for: $*"
      return 1
    fi
    sleep 1
  done
}

# print the values of a column, in the rows that contain a string
function column() {
  local table=$1 name=$2 match=$3
  awk -F'|' -v name="$name" -v match_str="$match" '
    !/^\|/ { next }
    !col { for (i = 2; i < NF; i++) { h = $i; gsub(/ /, "", h); if (h == name) col = i }; next }
    index($0, match_str) { v = $col; gsub(/ /, "", v); print v }' <<< "$table"
}

# Reading the counters resets them, so add up what each read returns.
writes=0
reads=0
function read_counters() {
  local id=$1 match=$2 table n
  table=$(ceph osd perf counters get $id)
  for n in $(column "$table" WRITE_OPS "$match"); do writes=$((writes + n)); done
  for n in $(column "$table" READ_OPS "$match"); do reads=$((reads + n)); done
}

function saw_all_ops() {
  read_counters "$1" "$2"
  [ $writes -ge $NUM_WRITES ] && [ $reads -ge $NUM_READS ]
}

# The OSD gets the query some time after "query add" returns.
function query_is_active() {
  rados -p $POOL put $2 /etc/hostname
  read_counters $1 $2
  [ $writes -gt 0 ]
}

# check_io <query id> <object>: do IO on a new object, and check its counters
function check_io() {
  local i
  for ((i = 0; i < NUM_WRITES; i++)); do
    rados -p $POOL put $2 /etc/hostname
  done
  for ((i = 0; i < NUM_READS; i++)); do
    rados -p $POOL get $2 /dev/null
  done
  writes=0
  reads=0
  wait_for saw_all_ops $1 $2
  [ $writes -eq $NUM_WRITES ]
  [ $reads -eq $NUM_READS ]
}

function remove_query() {
  ceph osd perf query remove $1
  expect_false ceph osd perf counters get $1
  expect_false ceph osd perf query remove $1
}

function cleanup() {
  ceph osd pool rm $POOL $POOL --yes-i-really-really-mean-it || true
  ceph mgr module disable osd_perf_query || true
}
trap cleanup EXIT

# a single PG, so that a single OSD serves all the IO
ceph osd pool create $POOL 1 1 --autoscale-mode=off
ceph osd pool application enable $POOL rados
pool_id=$(ceph osd pool ls detail --format=json |
  jq ".[] | select(.pool_name == \"$POOL\") | .pool_id")

ceph mgr module enable osd_perf_query
# fails until the mgr has restarted with the module
function add_client_query() {
  client_id=$(ceph osd perf query add client_id)
}
wait_for add_client_query

expect_false ceph osd perf query add no_such_query
expect_false ceph osd perf counters get 123456
expect_false ceph osd perf query remove 123456

# client_id: each rados command is a new client
function client_reported() {
  rados -p $POOL put $OBJ /etc/hostname
  rados -p $POOL get $OBJ /dev/null
  read_counters $client_id client.
  [ $writes -gt 0 ] && [ $reads -gt 0 ]
}
wait_for client_reported

# all_subkeys: the counters are per object, so they are exact
all_id=$(ceph osd perf query add all_subkeys)
writes=0
wait_for query_is_active $all_id warmup_obj
check_io $all_id obj1

# rbd_image_id: the pool id and the image id come from the object name
image_id=$(ceph osd perf query add rbd_image_id)
function image_reported() {
  local table
  rados -p $POOL put $IMAGE_OBJ /etc/hostname
  rados -p $POOL put rbd_data.def456.0000 /etc/hostname
  table=$(ceph osd perf counters get $image_id)
  [ "$(column "$table" POOL_ID abc123)" = 7 ] &&
    [ "$(column "$table" POOL_ID def456)" = "$pool_id" ]
}
wait_for image_reported
remove_query $image_id

# all_subkeys still works after the other queries are removed
remove_query $client_id
check_io $all_id obj2
remove_query $all_id

echo OK
