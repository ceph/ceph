#!/usr/bin/env bash
#
# rbd_mirror_group_simple.sh
#
# This script has a set of tests that should pass when run.
# It may repeat some of the tests from rbd_mirror_group.sh, but only those that are known to work
# It has a number of extra tests that imclude multiple images in a group
#
# shellcheck disable=SC2034  # Don't warn about unused variables and functions
# shellcheck disable=SC2317  # Don't warn about unreachable commands
#
# -------------------------------------------------
# INSTRUCTIONS FOR RUNNING
# 
# This script contains many tests.  They can be all be run together (in sequence) or run individually.
# Run existing tests in their original order, followed by the additional
# dynamic group tests.
# The full suite covers both static and dynamic membership scenarios.
# Static mode changes membership with group mirroring disabled.
# Dynamic mode changes membership while group mirroring stays enabled.
# To run all tests the script can be run without any arguments
#
#    ../qa/workunits/rbd/rbd_mirror_group_simple.sh 
#
# Alternatively the script takes a number of optional arguments:
#  -d <filename>  Save debug info for a test+scenario to $TEMPDIR/filename.  After a successful test completion the contents of this file
#                 are deleted prior to running the next test to free up disk space.
#  -m <multiplier> Some tests can be run with a variable number of images.  The multiplier value can be specified
#                  to increase the default number of images. (image_count = default_count * multiplier)                          
#  -r <repeat_count> repeat_count is a number that sets the number of times each test should be run. 
#                    If not specified then the tests are run once
#  -t <test_name> test_name is a string that specifies the name of a single test to run ie the name of the function containing the test
#                 If not specifed then all tests are run.
#  -s <scenario_number> scenario_number sets the number of the scenario to use for the specified test.  Each test has one or more scenarios
#                       declared before the test function.  The declaration defines the argments that the test function is called with.
#                       (only valid if -t attribute is also specified)   
# For the four tests with mode scenarios, -s 1 selects static and -s 2 dynamic.
# Other tests keep their own scenario numbering. With -t and no -s, run all
# scenarios for the selected test.
#  -f <feature_set> feature_set is a number that defines the features to use when creating any images during the tests.
#                   Default value is 0
#                     0 - "layering,exclusive-lock,object-map,fast-diff,deep-flatten"
#                     1 - "layering,exclusive-lock,object-map,fast-diff" 
#                     2 - "layering,exclusive-lock" 
#                     3 - "layering" 
#
#  For example, to run the single test called test_create_group_with_images_then_mirror() with the values in the second defined scenario 
#
#    ../qa/workunits/rbd/rbd_mirror_group_simple.sh -t test_create_group_with_images_then_mirror -s 2

export RBD_MIRROR_NOCLEANUP=1
export RBD_MIRROR_TEMDIR=/tmp/tmp.rbd_mirror

# Run shared tests with dynamic groups enabled. Static membership scenarios
# select their own disable/change/re-enable workflow.
RBD_MIRROR_SUPPORT_DYNAMIC_GROUPS=1

dynamic_groups_enabled()
{
  [ -n "${RBD_MIRROR_SUPPORT_DYNAMIC_GROUPS:-}" ] &&
    [ "${RBD_MIRROR_SUPPORT_DYNAMIC_GROUPS}" != '0' ]
}

skip_without_dynamic_groups()
{
  local test_name=$1

  if dynamic_groups_enabled; then
    return 1
  fi

  testlog "SKIP:${test_name} requires dynamic mirror group support"
  return 0
}

group0=test-group0
group1=test-group1
pool0=mirror
pool1=mirror_parent
image_prefix=test-image

image_multiplier=1
repeat_count=1
feature=0

while getopts ":d:f:m:pr:s:t:" opt; do
  case $opt in
    d)
      RBD_MIRROR_SAVE_CLI_OUTPUT=$OPTARG
      ;;
    f)
      feature=$OPTARG
      ;;
    m)
      image_multiplier=$OPTARG
      ;;
    p)
      RBD_MIRROR_PRINT_TESTS='true'
      ;;
    r)
      repeat_count=$OPTARG
      ;;
    s)
      scenario_number=$OPTARG
      ;;
    t)
      test_name=$OPTARG
      ;;
    \?)
      echo "Invalid option: -$OPTARG" >&2
      exit 1
      ;;
    :)
      echo "Option -$OPTARG requires an argument." >&2
      exit 1
      ;;
  esac
done

features=(
  "layering,exclusive-lock,object-map,fast-diff,deep-flatten"
  "layering,exclusive-lock,object-map,fast-diff" 
  "layering,exclusive-lock" 
  "layering" 
)

if [ -z "${RBD_IMAGE_FEATURES}" ]; then 
  echo "RBD_IMAGE_FEATURES=${features[${feature}]}"
  RBD_IMAGE_FEATURES=${features[${feature}]}
fi

if [ -n "${scenario_number}" ] && [ -z "${test_name}" ]; then
  echo "Option -s requires -t to be specifed"; exit 1;
fi

if [ "${RBD_MIRROR_PRINT_TESTS}" != 'true' ]; then
  echo "Repeat count: $repeat_count"
  echo "Scenario number: $scenario_number"
  echo "Test name: $test_name"
  echo "Features: $RBD_IMAGE_FEATURES"
  echo "Membership coverage: static and dynamic scenarios"
fi

RBD_MIRROR_INSTANCES=${RBD_MIRROR_INSTANCES:-1}
RBD_MIRROR_MODE=snapshot

# save and clear the cli args (can't call rbd_mirror_helpers with these defined)
args=("$@")
set --

. $(dirname $0)/rbd_mirror_helpers.sh

# create group with images then enable mirroring.  Remove group without disabling mirroring
declare -a test_create_group_with_images_then_mirror_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 'false' 5)
# create group with images then enable mirroring.  Disable mirroring then remove group
declare -a test_create_group_with_images_then_mirror_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 'true' 5)
declare -a test_create_group_with_images_then_mirror_3=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 'true' 30)

test_create_group_with_images_then_mirror_scenarios=3

test_create_group_with_images_then_mirror()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local disable_before_remove=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift
  if [ -n "$1" ]; then
    local get_times='true'
    local -n _times_result_arr=$1
  fi

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${image_count}"

  # write to every image in the group
  local io_count=10240
  local io_size=4096
  for loop_instance in $(seq 0 $(("${image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" "${io_count}" "${io_size}"
  done
  
  local start_time enabled_time synced_time
  start_time=$(date +%s)
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  enabled_time=$(date +%s)

  # rbd group list poolName  (check groupname appears in output list)
  # do this before checking for replay_started because queries directed at the daemon fail with an unhelpful
  # error message before the group appears on the remote cluster
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${image_count}"
  check_daemon_running "${secondary_cluster}"

  # ceph --daemon mirror group status groupName
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${image_count}"
  check_daemon_running "${secondary_cluster}"

  # rbd mirror group status groupName
  #sleep 10
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}"/"${group}"
  synced_time=$(date +%s)
  if [ -n "$get_times" ]; then
    _times_result_arr+=($((enabled_time-start_time)))
    _times_result_arr+=($((synced_time-enabled_time)))
  fi  

  check_daemon_running "${secondary_cluster}"
  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi
  check_daemon_running "${secondary_cluster}"

  if [ 'false' != "${disable_before_remove}" ]; then
    mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  fi

  group_remove "${primary_cluster}" "${pool}/${group}"
  check_daemon_running "${secondary_cluster}"

  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  check_daemon_running "${secondary_cluster}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"
  check_daemon_running "${secondary_cluster}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
}

# create mirrored group with images then try some invalid actions
declare -a test_invalid_actions_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 5)

test_invalid_actions_scenarios=1

test_invalid_actions()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${image_count}"

  # write to every image in the group
  local io_count=10240
  local io_size=4096
  for loop_instance in $(seq 0 $(("${image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" "${io_count}" "${io_size}"
  done
  
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}"/"${group}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  #TODO next command does not fail.  Fix is not MVP
  expect_failure "group is readonly" rbd --cluster="${secondary_cluster}" group rename "${pool}/${group}" "${pool}/${group}_renamed"

  group_remove "${primary_cluster}" "${pool}/${group}"
  check_daemon_running "${secondary_cluster}"

  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  check_daemon_running "${secondary_cluster}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"
  check_daemon_running "${secondary_cluster}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
}

# Create a group and enable mirroring.
# Rename the group on the primary and confirm that the group is renamed on the primary, but not on the secondary
# Do some more rename testing with a second group - this time checking the new name appears on the secondary
# Delete the second group
# Check that the original group still has the expected names on each cluster
# (All with mirror daemon running on both clusters)
declare -a test_group_rename_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${group1}" "${image_prefix}" "${image_prefix}_1" 2)

test_group_rename_scenarios=1

test_group_rename()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local group1=$1 ; shift
  local image_prefix=$1 ; shift
  local image_prefix1=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${image_count}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group}" 'up+replaying' "${image_count}"

  group_rename "${primary_cluster}" "${pool}/${group}" "${pool}/${group}_renamed"

  # check that the group has the expected names on both clusters - rename shouldn't be mirrored
  test_group_present "${primary_cluster}" "${pool}" "${group}" 0
  test_group_present "${primary_cluster}" "${pool}" "${group}_renamed" 1 "${image_count}"
  # TODO deferred task #8 means that it is possible for the group to be renamed on the secondary cluster at
  # any point - disable the next 2 lines until this task is done
  # test_group_present "${secondary_cluster}" "${pool}" "${group}" 1 "${image_count}"
  # test_group_present "${secondary_cluster}" "${pool}" "${group}_renamed" 0

  # Test that rename on secondary only happens on snapshot sync
  # Create another group with images, rename the group, check that it is only renamed locally
  # Then do a mirror igroup snapshot and check that the new name is mirrored to the secondary.
  # Do another rename on the primary and without another mirror group snapshot, delete it all 
  group_create "${primary_cluster}" "${pool}/${group1}"
  images_create "${primary_cluster}" "${pool}/${image_prefix1}" "${image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix1}" "${image_count}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group1}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group1}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group1}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group1}" 'up+replaying' "${image_count}"

  group_rename "${primary_cluster}" "${pool}/${group1}" "${pool}/${group1}_renamed"

  # check that the group has the expected names on both clusters - rename shouldn't be mirrored
  test_group_present "${primary_cluster}" "${pool}" "${group1}" 0
  test_group_present "${primary_cluster}" "${pool}" "${group1}_renamed" 1 "${image_count}"
  # TODO deferred task #8 means that it is possible for the group to be renamed on the secondary cluster at
  # any point - disable the next 2 lines until this task is done
  # test_group_present "${secondary_cluster}" "${pool}" "${group1}" 1 "${image_count}"
  # test_group_present "${secondary_cluster}" "${pool}" "${group1}_renamed" 0

  # write to every image in the group
  local io_count=10240
  local io_size=4096
  for loop_instance in $(seq 0 $(("${image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix1}${loop_instance}" "${io_count}" "${io_size}"
  done

  #mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group1}_renamed"

  # TODO temp workaround waiting for deferred task #8.  When that is delivered the following 4 lines can be deleted and the above 
  # line uncommented instead
  local group_snap_id
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group1}_renamed" group_snap_id
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group1}_renamed" "${image_count}"
  wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group1}_renamed" "${group_snap_id}"
  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group1}_renamed" "${group_snap_id}"

  test_group_present "${primary_cluster}" "${pool}" "${group1}" 0
  test_group_present "${primary_cluster}" "${pool}" "${group1}_renamed" 1 "${image_count}"
  test_group_present "${secondary_cluster}" "${pool}" "${group1}" 0
  test_group_present "${secondary_cluster}" "${pool}" "${group1}_renamed" 1 "${image_count}"

  # set name back to original and then remove
  group_rename "${primary_cluster}" "${pool}/${group1}_renamed" "${pool}/${group1}"

  group_remove "${primary_cluster}" "${pool}/${group1}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group1}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group1}"
  images_remove "${primary_cluster}" "${pool}/${image_prefix1}" "${image_count}"

  test_group_present "${primary_cluster}" "${pool}" "${group1}" 0
  test_group_present "${primary_cluster}" "${pool}" "${group1}_renamed" 0
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group1}" 

  # TODO temp workaround waiting for deferred task #8.  When that is delivered the following line can be deleted
  test_group_present "${secondary_cluster}" "${pool}" "${group1}_renamed" 0 || group_remove "${secondary_cluster}" "${pool}/${group1}_renamed"

  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group1}_renamed" 

  # check that the original group has the expected names on both clusters
  test_group_present "${primary_cluster}" "${pool}" "${group}" 0 || fail "Group rename was undone on primary"
  test_group_present "${primary_cluster}" "${pool}" "${group}_renamed" 1 "${image_count}" || fail "Group rename is missing on primary"
  # TODO deferred task #8 means that it is possible for the group to be renamed on the secondary cluster at
  # any point - disable the next 2 lines until this task is done
  # test_group_present "${secondary_cluster}" "${pool}" "${group}_renamed" 0 || fail "Group name was incorrectly modified on secondary"
  # test_group_present "${secondary_cluster}" "${pool}" "${group}" 1 "${image_count}" || fail "Group is missing on secondary"

  group_remove "${primary_cluster}" "${pool}/${group}_renamed"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}_renamed"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"

  stop_mirrors "${primary_cluster}"
}

declare -a test_enable_mirroring_when_duplicate_group_exists_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" 'remove')
declare -a test_enable_mirroring_when_duplicate_group_exists_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" 'rename_secondary')
declare -a test_enable_mirroring_when_duplicate_group_exists_3=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" 'rename_primary')
declare -a test_enable_mirroring_when_duplicate_group_exists_4=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" 'disable_then_rename_primary')

# scenario 3 fails see TODO below
test_enable_mirroring_when_duplicate_group_exists_scenarios='1 2 4'

# This test does the following
# 1. create a group on primary site
# 2. create a group with the same name on the secondary site
# 3. enable mirroring on the primary site 
# 4. take different actions to allow mirroring to proceed
#    scenario 1 - delete the duplicate named group on the secondary
#    scenario 2 - rename the duplicate named group on the secondary
#    scenario 3 - rename the duplicate named group on the primary without disabling mirroring
#    scenario 4 - disable mirroing then rename the duplicate named group on the primary and re-enable mirroring
# 5. check that group is successfully mirrored to secondary - apart from scenario 3
test_enable_mirroring_when_duplicate_group_exists()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local scenario=$1 ; shift

  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group}"
  group_create "${secondary_cluster}" "${pool}/${group}"
  
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"

  # group will be present on secondary, but won't be mirrored
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+stopped' 0 'local group is primary'
  test_fields_in_group_info "${primary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'true'

  # Look at the "state" and "description" fields for the peer site in the group status output.
  # Can't look at the state directly on the secondary because mirroring should have failed to be enabled

  if [ "${scenario}" = 'remove' ]; then
    wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+error' 'split-brain detected'
    # remove the non-mirrored group on the secondary
    group_remove "${secondary_cluster}" "${pool}/${group}"
  elif  [ "${scenario}" = 'rename_secondary' ]; then
    wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+error' 'split-brain detected'
    group_rename "${secondary_cluster}" "${pool}/${group}" "${pool}/${group}_renamed"
  elif  [ "${scenario}" = 'rename_primary' ]; then
    wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+error' 'split-brain detected'
    group_rename "${primary_cluster}" "${pool}/${group}" "${pool}/${group}_renamed"
    group_orig="${group}"
    group="${group}_renamed"
  elif  [ "${scenario}" = 'disable_then_rename_primary' ]; then
    wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+error' 'split-brain detected'
    mirror_group_disable "${primary_cluster}" "${pool}/${group}"
    group_rename "${primary_cluster}" "${pool}/${group}" "${pool}/${group}_renamed"
    group_orig="${group}"
    group="${group}_renamed"
    mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  fi

  if [ "${scenario}" = 'remove' ]; then
    wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+replaying'
    test_fields_in_group_info "${secondary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'false'
  elif  [ "${scenario}" = 'rename_secondary' ]; then
    wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+replaying'
    test_fields_in_group_info "${secondary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'false'
  elif  [ "${scenario}" = 'rename_primary' ]; then
    # Group should still not be mirrored in this case - need to disable, rename and renable to fix
    # TODO sometimes fails on next line with group mirrored -
    # Groups do not currently behave like images - see this thread
    # https://ibm-systems-storage.slack.com/archives/C07J9Q2E268/p1745320514846339?thread_ts=1745293182.701399&cid=C07J9Q2E268
    wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+error' 'split-brain detected'
  elif  [ "${scenario}" = 'disable_then_rename_primary' ]; then
    wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+replaying'
    test_fields_in_group_info "${secondary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'false'
  fi

  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  if [ "${scenario}" = 'rename_secondary' ]; then
    group_remove "${secondary_cluster}" "${pool}/${group}_renamed"
  elif  [ "${scenario}" = 'rename_primary' ]; then
    group_remove "${secondary_cluster}" "${pool}/${group_orig}"
  elif  [ "${scenario}" = 'disable_then_rename_primary' ]; then
    group_remove "${secondary_cluster}" "${pool}/${group_orig}"
  fi

  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
}

declare -a test_enable_mirroring_when_duplicate_image_exists_1=("${CLUSTER2}" "${CLUSTER1}" 'remove')
declare -a test_enable_mirroring_when_duplicate_image_exists_2=("${CLUSTER2}" "${CLUSTER1}" 'rename_secondary')
declare -a test_enable_mirroring_when_duplicate_image_exists_3=("${CLUSTER2}" "${CLUSTER1}" 'rename_primary')
declare -a test_enable_mirroring_when_duplicate_image_exists_4=("${CLUSTER2}" "${CLUSTER1}" 'disable_then_rename_primary')

test_enable_mirroring_when_duplicate_image_exists_scenarios=4

# This test does the following 
# 1. create a group with an image on primary site
# 2. create an image with the same name on the secondary site
# 3. enable mirroring for the group on the primary site 
# 4. take different actions to allow mirroring to proceed
#    scenario 1 - delete the duplicate image on the secondary
#    scenario 2 - rename the duplicate image on the secondary
#    scenario 3 - rename the duplicate image on the primary without disabling mirroring
#    scenario 4 - disable mirroing then rename the duplicate named image on the primary and re-enable mirroring
# 5. check that group and all images are successfully mirrored to secondary - apart from scenario 3
test_enable_mirroring_when_duplicate_image_exists()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local scenario=$1 ; shift
  local image_count=1
  local pool="${pool0}"
  local group="${group0}"

  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${image_count}"

  images_create "${secondary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"

  # group will be present on secondary, but image won't be mirrored
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+stopped' 1 'local group is primary'
  test_fields_in_group_info "${primary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'true'
  wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+error' 'failed to start image replayers'

  # group should be mirrored, but image can't be
  # TODO fails on next line with"rbd: mirroring not enabled on the group" rc= 22
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+error' 0 'failed to start image replayers'
  test_fields_in_group_info "${secondary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'false'

  if [ "${scenario}" = 'remove' ]; then
    # remove the non-mirrored image on the secondary
    images_remove "${secondary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  elif  [ "${scenario}" = 'rename_secondary' ]; then
    image_rename "${secondary_cluster}" "${pool}/${image_prefix}0" "${pool}/${image_prefix}_renamed0"
  elif  [ "${scenario}" = 'rename_primary' ]; then
    image_rename "${primary_cluster}" "${pool}/${image_prefix}0" "${pool}/${image_prefix}_renamed0"
    image_prefix_orig="${image_prefix}"
    image_prefix="${image_prefix}_renamed"
  elif  [ "${scenario}" = 'disable_then_rename_primary' ]; then
    mirror_group_disable "${primary_cluster}" "${pool}/${group}"
    image_rename "${primary_cluster}" "${pool}/${image_prefix}0" "${pool}/${image_prefix}_renamed0"
    image_prefix_orig="${image_prefix}"
    image_prefix="${image_prefix}_renamed"
    mirror_group_enable "${primary_cluster}" "${pool}/${group}"
    wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${image_count}"
  fi

  if [ "${scenario}" = 'rename_primary' ]; then
    # Group should still not be mirrored in this case - need to disable, rename and renable to fix
    # TODO scenario 3 fails on the next line - description is blank'
    wait_for_peer_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+stopped' 'local group is primary'
  else
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${image_count}"
    wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}"/"${group}"
    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${image_count}"
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+stopped' "${image_count}"
  fi

  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"

  if [ "${scenario}" = 'rename_secondary' ]; then
    images_remove "${secondary_cluster}" "${pool}/${image_prefix}_renamed" "${image_count}"
  elif  [ "${scenario}" = 'rename_primary' ]; then
    images_remove "${secondary_cluster}" "${pool}/${image_prefix_orig}" "${image_count}"
  fi

  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
}

# record the time taken to enable and sync for a group with increasing number of images.
# Line item 13 in coding leftovers tab - should be near constant time after that is fixed
declare -a test_group_enable_times_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}")

test_group_enable_times_scenarios=1

test_group_enable_times()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool=$3
  local group=$4
  local image_prefix=$5
  local disable_before_remove='true'
  local image_count
  local results=()
  local times=()

  for image_count in {0,10,20,30}; do
    times=()
    test_create_group_with_images_then_mirror "${primary_cluster}" "${secondary_cluster}" "${pool}" "${group}" "${image_prefix}" 'true' "${image_count}" times
    results+=("image count:$image_count enable time:${times[0]} sync_time:${times[1]}")
  done

  for result in "${results[@]}"; do
    echo -e "${RED}${result}${NO_COLOUR}"
  done

#results:
#image count:0 enable time:0 sync_time:6
#image count:10 enable time:9 sync_time:9
#image count:20 enable time:20 sync_time:13
#image count:30 enable time:30 sync_time:22

}

# create group with images then enable mirroring.  Remove group without disabling mirroring
declare -a test_create_group_with_image_remove_then_repeat_1=("${CLUSTER2}" "${CLUSTER1}" )

test_create_group_with_image_remove_then_repeat_scenarios=1

test_create_group_with_image_remove_then_repeat()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool="${pool0}"
  local group="${group0}"

  images_create "${primary_cluster}" "${pool}/${image_prefix}" 1
  group_create "${primary_cluster}" "${pool}/${group}"

  local loop_instance
  for loop_instance in $(seq 0 5); do
    testlog "test_create_group_with_image_remove_then_repeat ${loop_instance}"

    group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}0" 
    mirror_group_enable "${primary_cluster}" "${pool}/${group}"

    wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 1
    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 1
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 1

    if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
      wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
    fi

    mirror_group_disable "${primary_cluster}" "${pool}/${group}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

    group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}0" 

    mirror_group_enable "${primary_cluster}" "${pool}/${group}"
    wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0
    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 0
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0

    mirror_group_disable "${primary_cluster}" "${pool}/${group}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

    check_daemon_running "${secondary_cluster}"
  done
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" 1
}

# create group with images and sync.  Restart daemon then recreate group on primary
declare -a test_create_group_stop_daemon_then_recreate_1=("${CLUSTER2}" "${CLUSTER1}" 'no_stop')
declare -a test_create_group_stop_daemon_then_recreate_2=("${CLUSTER2}" "${CLUSTER1}" 'stop_restart_before_recreate')
declare -a test_create_group_stop_daemon_then_recreate_3=("${CLUSTER2}" "${CLUSTER1}" 'stop_restart_after_recreate')

test_create_group_stop_daemon_then_recreate_scenarios=3

# Test sequence:
# 1. Mirror a group with one image and check its ImageMap entries.
# 2. Recreate the group, with the daemon restart timing chosen by the scenario.
# Expected: The new empty group replays and stale image entries are removed.
test_create_group_stop_daemon_then_recreate()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local scenario=$1 ; shift

  local pool="${pool0}"
  local group="${group0}"

  images_create "${primary_cluster}" "${pool}/${image_prefix}" 1
  group_create "${primary_cluster}" "${pool}/${group}"

  group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}0" 
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 1
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 1
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 1

  local key_count
  count_omap_keys_with_filter "${secondary_cluster}" "${pool}" "rbd_mirror_leader" "image_map" key_count
  test "${key_count}" = 2 || fail "unexpected key count:${key_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  if [ "${scenario}" = 'no_stop' ]; then
    # remove and recreate group without stopping daemon
    group_remove "${primary_cluster}" "${pool}/${group}"
    group_create "${primary_cluster}" "${pool}/${group}"
    mirror_group_enable "${primary_cluster}" "${pool}/${group}"
    
    wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0
    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 0
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0

    count_omap_keys_with_filter "${secondary_cluster}" "${pool}" "rbd_mirror_leader" "image_map" key_count
    test "${key_count}" = 1 || fail "unexpected key count:${key_count}"
  elif  [ "${scenario}" = 'stop_restart_before_recreate' ]; then
    # restart daemon
    echo "stopping daemon on secondary"
    stop_mirrors "${secondary_cluster}"
    sleep 5
    echo "restarting daemon on secondary"
    start_mirrors "${secondary_cluster}"

    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 1
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 1

    group_remove "${primary_cluster}" "${pool}/${group}"
    group_create "${primary_cluster}" "${pool}/${group}"
    mirror_group_enable "${primary_cluster}" "${pool}/${group}"
    
    wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0
    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 0
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0

    count_omap_keys_with_filter "${secondary_cluster}" "${pool}" "rbd_mirror_leader" "image_map" key_count
    test "${key_count}" = 1 || fail "unexpected key count:${key_count}"
  elif  [ "${scenario}" = 'stop_restart_after_recreate' ]; then
    echo "stopping daemon on secondary"
    stop_mirrors "${secondary_cluster}"

    group_remove "${primary_cluster}" "${pool}/${group}"
    group_create "${primary_cluster}" "${pool}/${group}"
    mirror_group_enable "${primary_cluster}" "${pool}/${group}"
    
    echo "restarting daemon on secondary"
    start_mirrors "${secondary_cluster}"

    wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0
    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 0
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0

    count_omap_keys_with_filter "${secondary_cluster}" "${pool}" "rbd_mirror_leader" "image_map" key_count
    test "${key_count}" = 1 || fail "unexpected key count:${key_count}"
  fi

  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  # Wait for rbd_mirror_leader to be empty
  for s in 0.1 1 2 4 8 8 8 8 8 8 8 8 16 16; do
    sleep "${s}"
    count_omap_keys_with_filter "${secondary_cluster}" "${pool}" "rbd_mirror_leader" "image_map" key_count
    test "${key_count}" = 0 && break
  done
  test "${key_count}" = 0 || fail "unexpected key count:${key_count}"

  check_daemon_running "${secondary_cluster}"

  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" 1
}

# create group with images then enable mirroring.  Disable and re-enable repeatedly
declare -a test_enable_disable_repeat_1=("${CLUSTER2}" "${CLUSTER1}" )

test_enable_disable_repeat_scenarios=1

test_enable_disable_repeat()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool="${pool0}"
  local group="group"

  local group_instance
  for group_instance in $(seq 0 9); do
    group_create "${primary_cluster}" "${pool}/${group}${group_instance}"
  done

  stop_mirrors "${primary_cluster}"
  stop_mirrors "${secondary_cluster}"
  start_mirrors "${secondary_cluster}"

  local loop_instance
  for loop_instance in $(seq 0 9); do
    testlog "test_enable_disable_repeat ${loop_instance}"

    for group_instance in $(seq 0 9); do
      mirror_group_enable "${primary_cluster}" "${pool}/${group}${group_instance}"
    done

    for group_instance in $(seq 0 9); do
      mirror_group_disable "${primary_cluster}" "${pool}/${group}${group_instance}"
    done
  done

  check_daemon_running "${secondary_cluster}"

  for group_instance in $(seq 0 9); do
    group_remove "${primary_cluster}" "${pool}/${group}${group_instance}"
    wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}${group_instance}"
  done
}

# add and remove images to/from a mirrored group
declare -a test_mirrored_group_add_and_remove_images_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 5)

test_mirrored_group_add_and_remove_images_scenarios=1

# Test sequence:
# 1. Mirror a group, add an enabled image, and retry the same add.
# 2. Reject detach with a user snapshot before and after sync, then remove it.
# 3. Detach with mirror snapshots pending, allow same-group reattach and reject
#   attachment to another group. Check disable while peers are pending.
# 4. Remove from a non-mirrored group with user snapshots and check re-enable.
# 5. Sync detached standalone images before deletion and wait for their
#   secondary copies to disappear before the next test reuses the names.
# Expected: User snapshots block mirrored detach. Mirror snapshots block moves
#   to another group until removed, and pending peers block disable. Removal
#   from a non-mirrored group stays allowed, and the final empty group replays.
test_mirrored_group_add_and_remove_images()
{
  if skip_without_dynamic_groups test_mirrored_group_add_and_remove_images; then
    return 0
  fi

  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local group_image_count=$(($1*"${image_multiplier}")) ; shift


  group_create "${primary_cluster}" "${pool}/${group}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0

  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
  for loop_instance in $(seq 0 $((group_image_count - 1))); do
    enable_mirror "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" snapshot
  done
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${group_image_count}"

  if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
    # check secondary cluster sees 0 images
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  fi

  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi
  # create another image and populate it with some data
  local image_name="test_image"
  local other_group="${group}-attach-target"
  image_create "${primary_cluster}" "${pool}/${image_name}" 
  enable_mirror "${primary_cluster}" "${pool}" "${image_name}" snapshot
  local io_count=10240
  local io_size=4096
  write_image "${primary_cluster}" "${pool}" "${image_name}" "${io_count}" "${io_size}"

  # add, wait for stable and then remove the image from the group
  group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}" 
  # Retrying a completed add must preserve the existing membership and mirror
  # identity instead of failing on the already-written image link.
  group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"

  if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  fi

  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' $((1+"${group_image_count}"))
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  stop_mirrors "${secondary_cluster}"
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  group_snap_create "${primary_cluster}" "${pool}/${group}" "membership-before-detach"
  expect_failure "user group snapshot" rbd --cluster="${primary_cluster}" group image remove "${pool}/${group}" "${pool}/${image_name}"
  # The rejected detach creates no checkpoint. Include the new user snapshot
  # in an explicit mirror snapshot before waiting for it on the secondary.
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  start_mirrors "${secondary_cluster}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  local saved_image_snap_id
  get_image_snap_id_from_group_snap_info "${secondary_cluster}" "${pool}/${group}@membership-before-detach" "${pool}/${image_name}" saved_image_snap_id
  test -n "${saved_image_snap_id}" || fail "saved group snapshot is missing its member"
  # Syncing the snapshot does not remove its membership dependency.
  expect_failure "user group snapshot" rbd --cluster="${primary_cluster}" group image remove "${pool}/${group}" "${pool}/${image_name}"
  group_snap_remove "${primary_cluster}" "${pool}/${group}" "membership-before-detach"
  stop_mirrors "${secondary_cluster}"
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"
  group_create "${primary_cluster}" "${pool}/${other_group}"
  mirror_group_enable "${primary_cluster}" "${pool}/${other_group}"
  expect_failure "cannot attach image with existing mirror group snapshots from another group" rbd --cluster="${primary_cluster}" group image add "${pool}/${other_group}" "${pool}/${image_name}"
  # Reattaching to the same group keeps these snapshots in that group's history.
  group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"
  group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"
  expect_failure "this image still have pending mirror peers" rbd --cluster="${primary_cluster}" mirror image disable "${pool}/${image_name}"
  expect_failure "this image still have pending mirror peers" rbd --cluster="${primary_cluster}" mirror image disable --force "${pool}/${image_name}"

  start_mirrors "${secondary_cluster}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  disable_mirror "${primary_cluster}" "${pool}" "${image_name}"
  wait_for_image_present "${secondary_cluster}" "${pool}" "${image_name}" deleted
  enable_mirror "${primary_cluster}" "${pool}" "${image_name}" snapshot

  # A non-mirrored group still permits removal with retained user snapshots.
  # Enabling it again must fail until that old membership dependency is gone.
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  wait_for_group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"
  group_snap_create "${primary_cluster}" "${pool}/${group}" "membership-before-detach"
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"
  group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"
  expect_failure "Invalid argument" rbd --cluster="${primary_cluster}" mirror group enable "${pool}/${group}" snapshot
  group_snap_remove "${primary_cluster}" "${pool}/${group}" "membership-before-detach"
  enable_mirror "${primary_cluster}" "${pool}" "${image_name}" snapshot
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"

  # Re-add the image and check detach after its user group snapshot is removed.
  wait_for_group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"
  group_snap_create "${primary_cluster}" "${pool}/${group}" "membership-before-remove"
  group_snap_remove "${primary_cluster}" "${pool}/${group}" "membership-before-remove"
  group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"

  if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' $((1+"${group_image_count}"))
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"
  fi

  # re-add and immediately remove
  # With no snapshot schedule, create a checkpoint to prune acknowledged snaps.
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  wait_for_group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"
  group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}" 

  # check that expected number of images exist on secondary  
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"

  # Re-add a different image after its old group snapshots have been removed.
  group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}2"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  wait_for_group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}2"

  # check that expected number of images exist on secondary  
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"

  # remove all images from the group
  group_images_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${group_image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"

  wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image_name}"
  for loop_instance in $(seq 0 $((group_image_count - 1))); do
    wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image_prefix}${loop_instance}"
  done
  image_remove "${primary_cluster}" "${pool}/${image_name}"
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"

  if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  fi

  # An empty mirrored group remains active and ready for future membership.
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  mirror_group_disable "${primary_cluster}" "${pool}/${other_group}"
  group_remove "${primary_cluster}" "${pool}/${other_group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${other_group}"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  wait_for_image_present "${secondary_cluster}" "${pool}" "${image_name}" deleted
  for loop_instance in $(seq 0 $((group_image_count - 1))); do
    wait_for_image_present "${secondary_cluster}" "${pool}" "${image_prefix}${loop_instance}" deleted
  done

  check_daemon_running "${secondary_cluster}"
}

# create group with images then enable mirroring.  Remove all images from group and check state matches initial empty group state
declare -a test_mirrored_group_remove_all_images_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 2)

test_mirrored_group_remove_all_images_scenarios=1

# Test sequence:
# 1. Mirror several images as a group.
# 2. Remove all members, wait for snapshot cleanup, add them back, and remove
#   them again.
# 3. Wait for detached images to sync as standalone images, then delete them
#   and wait for their secondary copies to disappear before reusing the names.
# Expected: The empty group remains active and accepts later attachments.
test_mirrored_group_remove_all_images()
{
  if skip_without_dynamic_groups test_mirrored_group_remove_all_images; then
    return 0
  fi

  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local group_image_count=$(($1*"${image_multiplier}")) ; shift

  group_create "${primary_cluster}" "${pool}/${group}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 0

  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
  for loop_instance in $(seq 0 $((group_image_count - 1))); do
    enable_mirror "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" snapshot
  done
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${group_image_count}"

  if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
    # check secondary cluster sees 0 images
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  fi

  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  # remove all images from the group
  group_images_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${group_image_count}"

  if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
    # check secondary cluster sees 0 images
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  fi

  # Empty groups stay in replaying state, matching a newly enabled empty group.
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0

  # Sync the detach checkpoint, then prune the old group-image snapshots.
  # An empty secondary group alone does not mean those snapshots are gone.
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  for loop_instance in $(seq 0 $((group_image_count - 1))); do
    wait_for_group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}${loop_instance}"
  done

  if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
    # check secondary cluster sees 0 images
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  fi
  
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"

  # remove all images from the group again
  group_images_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${group_image_count}"

  if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  fi

  # check that expected number of images exist on secondary  
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0

  # Let the final detach checkpoint finish before deleting the images.
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  for loop_instance in $(seq 0 $((group_image_count - 1))); do
    wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image_prefix}${loop_instance}"
  done
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  for loop_instance in $(seq 0 $((group_image_count - 1))); do
    wait_for_image_present "${secondary_cluster}" "${pool}" "${image_prefix}${loop_instance}" deleted
  done

  check_daemon_running "${secondary_cluster}"
}

# create group then enable mirroring before adding images to the group.
declare -a test_create_group_mirror_then_add_images_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 5)
declare -a test_create_group_mirror_then_add_images_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 5)

# Scenario 1: static mode. Scenario 2: dynamic mode.
test_create_group_mirror_then_add_images_1_group_mode=1
test_create_group_mirror_then_add_images_2_group_mode=2
test_create_group_mirror_then_add_images_scenarios=2

# Test sequence:
# 1. Enable an empty mirror group and copy a standalone image to the peer.
#   In dynamic mode, also leave one standalone image snapshot pending.
# 2. Attach enabled images, restart the replayer, and check membership and
#   image IDs.
# 3. Disable mirroring; check primary membership and replica removal.
# Expected: Replay handles standalone snapshots before group snapshots and
#   keeps the global image IDs. Disable keeps primary membership and removes
#   the adopted replicas.
test_create_group_mirror_then_add_images()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  check_daemon_running "${primary_cluster}" true
  check_daemon_running "${secondary_cluster}" true

  group_create "${primary_cluster}" "${pool}/${group}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 0
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+stopped' 0

  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"

  local standalone_global_id standalone_snap_id
  enable_mirror "${primary_cluster}" "${pool}" "${image_prefix}0" snapshot
  wait_for_image_present "${secondary_cluster}" "${pool}" "${image_prefix}0" present
  if dynamic_groups_enabled; then
    # Preserve a standalone image's existing global ID and snapshot history
    # when it joins the mirrored group.
    stop_mirrors "${secondary_cluster}"
    write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 16 4096
    mirror_image_snapshot "${primary_cluster}" "${pool}" "${image_prefix}0"
    get_image_mirroring_global_id "${primary_cluster}" "${pool}/${image_prefix}0" standalone_global_id
    get_newest_mirror_snapshot_id_on_primary "${primary_cluster}" "${pool}/${image_prefix}0" standalone_snap_id
  fi

  for loop_instance in $(seq 1 $((image_count - 1))); do
    enable_mirror "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" snapshot
  done

  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${image_count}"
  if dynamic_groups_enabled; then
    test_snap_present "${primary_cluster}" "${pool}/${image_prefix}0" "${standalone_snap_id}" 1
    start_mirrors "${secondary_cluster}"
  fi

  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group}" group_snap_id
  wait_for_test_group_snap_present "${secondary_cluster}" "${pool}/${group}" "${group_snap_id}" 1
  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group}" "${group_snap_id}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+stopped' "${image_count}"
  if dynamic_groups_enabled; then
    wait_for_snap_not_present "${primary_cluster}" "${pool}" "${image_prefix}0" "${standalone_snap_id}" || fail "standalone snapshot ${standalone_snap_id} was not removed after group replay"
    test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${image_prefix}0" "${standalone_global_id}"
  fi

  # tidy up
  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  test_group_present "${primary_cluster}" "${pool}" "${group}" 1 "${image_count}" || fail "group disable changed primary membership"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"
  for loop_instance in $(seq 0 $((image_count - 1))); do
    wait_for_image_present "${secondary_cluster}" "${pool}" "${image_prefix}${loop_instance}" deleted || fail "group disable left an adopted replica behind"
  done
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
}

#test remote namespace with different name
declare -a test_remote_namespace_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 'true' 5 'both')
declare -a test_remote_namespace_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 'true' 5 'neither')
declare -a test_remote_namespace_3=("${CLUSTER2}" "${CLUSTER1}" 'new_pool' 'true' 5 'primary')
declare -a test_remote_namespace_4=("${CLUSTER2}" "${CLUSTER1}" 'new_pool' 'true' 5 'secondary')
declare -a test_remote_namespace_5=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 'false' 5 'both')
declare -a test_remote_namespace_6=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 'false' 5 'neither')
declare -a test_remote_namespace_7=("${CLUSTER2}" "${CLUSTER1}" 'new_pool' 'false' 5 'primary')
declare -a test_remote_namespace_8=("${CLUSTER2}" "${CLUSTER1}" 'new_pool' 'false' 5 'secondary')

test_remote_namespace_scenarios=8

test_remote_namespace()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local test_group=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift
  local scenario=$1 ; shift

  local group="${group0}"

  # configure primary namespace mirrored to secondary namespace with a different name 
  local primary_namespace
  primary_namespace='ns3'
  local secondary_namespace
  secondary_namespace='ns3_remote'

  local primary_pool_spec
  local secondary_pool_spec

  start_mirrors "${primary_cluster}"

  # mirror pool default namespace is already enabled for mirroring - need a new pool when testing with default namespace
  if [ "${scenario}" = 'primary' ] || [ "${scenario}" = 'secondary' ]; then
    run_admin_cmd "ceph --cluster ${secondary_cluster} osd pool create ${pool} 64 64"
    run_admin_cmd "rbd --cluster ${secondary_cluster} pool init ${pool}"
    run_admin_cmd "ceph --cluster ${primary_cluster} osd pool create ${pool} 64 64"
    run_admin_cmd "rbd --cluster ${primary_cluster} pool init ${pool}"
  fi

  if [ "${scenario}" = 'primary' ]; then
    primary_pool_spec="${pool}/${primary_namespace}"
    secondary_pool_spec="${pool}"
  elif [ "${scenario}" = 'secondary' ]; then
    primary_pool_spec="${pool}"
    secondary_pool_spec="${pool}/${secondary_namespace}"
  elif [ "${scenario}" = 'both' ]; then
    primary_pool_spec="${pool}/${primary_namespace}"
    secondary_pool_spec="${pool}/${secondary_namespace}"
  elif [ "${scenario}" = 'neither' ]; then
    primary_pool_spec="${pool}"
    secondary_pool_spec="${pool}"
  fi

  if [ "${scenario}" = 'both' ] || [ "${scenario}" = 'primary' ]; then
    namespace_create "${primary_cluster}" "${primary_pool_spec}"
  fi
  if [ "${scenario}" = 'both' ] || [ "${scenario}" = 'secondary' ]; then
    namespace_create "${secondary_cluster}" "${secondary_pool_spec}"
  fi

  if [ "${scenario}" = 'both' ]; then
    run_cmd "rbd --cluster ${primary_cluster} mirror pool enable ${primary_pool_spec} image --remote-namespace ${secondary_namespace}"
    run_cmd "rbd --cluster ${secondary_cluster} mirror pool enable ${secondary_pool_spec} image --remote-namespace ${primary_namespace}"
  elif [ "${scenario}" = 'neither' ]; then
    run_cmd "rbd --cluster ${primary_cluster} mirror pool enable ${primary_pool_spec} image"
    run_cmd "rbd --cluster ${secondary_cluster} mirror pool enable ${secondary_pool_spec} image"
  elif [ "${scenario}" = 'primary' ]; then
    # primary_namespace on primary, default namespace on secondary 
    run_cmd "rbd --cluster ${secondary_cluster} mirror pool enable ${secondary_pool_spec} image --remote-namespace ${primary_namespace}"
    run_cmd "rbd --cluster ${primary_cluster} mirror pool enable ${pool} init-only"
    run_cmd "rbd --cluster ${primary_cluster} mirror pool enable ${primary_pool_spec} image --remote-namespace ''"
    peer_add "${secondary_cluster}" "${pool}" "${primary_cluster}"
    peer_add "${primary_cluster}" "${pool}" "${secondary_cluster}"
  elif [ "${scenario}" = 'secondary' ]; then
    run_cmd "rbd --cluster ${primary_cluster} mirror pool enable ${primary_pool_spec} image --remote-namespace ${secondary_namespace}"
    run_cmd "rbd --cluster ${secondary_cluster} mirror pool enable ${pool} init-only"
    run_cmd "rbd --cluster ${secondary_cluster} mirror pool enable ${secondary_pool_spec} image --remote-namespace ''"
    peer_add "${secondary_cluster}" "${pool}" "${primary_cluster}"
    peer_add "${primary_cluster}" "${pool}" "${secondary_cluster}"
  fi

  if [ "${test_group}" = 'true' ]; then
    group_create "${primary_cluster}" "${primary_pool_spec}/${group}"
    mirror_group_enable "${primary_cluster}" "${primary_pool_spec}/${group}"
    wait_for_group_present "${secondary_cluster}" "${secondary_pool_spec}" "${group}" 0 
    wait_for_group_replay_started "${secondary_cluster}" "${secondary_pool_spec}"/"${group}" 0
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}"/"${group}" 'up+replaying' 0
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${primary_pool_spec}"/"${group}" 'up+stopped' 0

    mirror_group_disable "${primary_cluster}" "${primary_pool_spec}/${group}"

    group_remove "${primary_cluster}" "${primary_pool_spec}/${group}"
    wait_for_group_not_present "${primary_cluster}" "${primary_pool_spec}" "${group}"
    wait_for_group_not_present "${secondary_cluster}" "${secondary_pool_spec}" "${group}"
    check_daemon_running "${secondary_cluster}"
  fi  

  # repeat the test - this time with some images
  if [ "${test_group}" = 'true' ]; then
    group_create "${primary_cluster}" "${primary_pool_spec}/${group}"
    images_create "${primary_cluster}" "${primary_pool_spec}/${image_prefix}" "${image_count}"
    group_images_add "${primary_cluster}" "${primary_pool_spec}/${group}" "${primary_pool_spec}/${image_prefix}" "${image_count}"

    mirror_group_enable "${primary_cluster}" "${primary_pool_spec}/${group}"
    wait_for_group_present "${secondary_cluster}" "${secondary_pool_spec}" "${group}" "${image_count}"
    wait_for_group_replay_started "${secondary_cluster}" "${secondary_pool_spec}"/"${group}" "${image_count}"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}"/"${group}" 'up+replaying' "${image_count}"
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${primary_pool_spec}"/"${group}" 'up+stopped' "${image_count}"
  else
    standalone_image='standalone_image0'
    images_create "${primary_cluster}" "${primary_pool_spec}/standalone_image" 1
    enable_mirror "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}"
    wait_for_image_replay_started  "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}"
    wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${secondary_pool_spec}" "${primary_pool_spec}" "${standalone_image}"
    wait_for_replaying_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}"
  fi

  # try a manual snapshot and check that it syncs
  if [ "${test_group}" = 'true' ]; then
    write_image "${primary_cluster}" "${primary_pool_spec}" "${image_prefix}0" 10 4096
    local group_snap_id
    mirror_group_snapshot "${primary_cluster}" "${primary_pool_spec}/${group}" group_snap_id
    wait_for_group_snap_present "${secondary_cluster}" "${secondary_pool_spec}/${group}" "${group_snap_id}"
    wait_for_group_snap_sync_complete "${secondary_cluster}" "${secondary_pool_spec}/${group}" "${group_snap_id}"

    # Check all images in the group and confirms that they are synced
    test_group_synced_image_status "${secondary_cluster}" "${secondary_pool_spec}/${group}" "${group_snap_id}" "${image_count}"
  else
    # try a standalone image
    mirror_image_snapshot "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}"
    wait_for_snapshot_sync_complete "${secondary_cluster}" "${primary_cluster}" "${secondary_pool_spec}" "${primary_pool_spec}" "${standalone_image}"
  fi  

  # try demote
  if [ "${test_group}" = 'true' ]; then
    mirror_group_demote "${primary_cluster}" "${primary_pool_spec}/${group}"
    test_fields_in_group_info "${primary_cluster}" "${primary_pool_spec}/${group}" 'snapshot' 'enabled' 'false'
    wait_for_group_replay_stopped "${secondary_cluster}" "${secondary_pool_spec}/${group}"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}/${group}" 'up+unknown' 0
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${primary_pool_spec}/${group}" 'up+unknown' 0
  else
    demote_image "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}"
    wait_for_image_replay_stopped "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}"
    wait_for_status_in_pool_dir "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}" 'up+unknown'
    wait_for_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}" 'up+unknown'
  fi

  # try promote (of original secondary), modify image and check new snapshot syncs 
  if [ "${test_group}" = 'true' ]; then
    mirror_group_promote "${secondary_cluster}" "${secondary_pool_spec}/${group}"
    test_fields_in_group_info "${secondary_cluster}" "${secondary_pool_spec}/${group}" 'snapshot' 'enabled' 'true'
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${primary_pool_spec}"/"${group}" 'up+replaying' "${image_count}"

    write_image "${secondary_cluster}" "${secondary_pool_spec}" "${image_prefix}0" 10 4096
    mirror_group_snapshot "${secondary_cluster}" "${secondary_pool_spec}/${group}" group_snap_id
    wait_for_group_snap_present "${primary_cluster}" "${primary_pool_spec}/${group}" "${group_snap_id}"
    wait_for_group_snap_sync_complete "${primary_cluster}" "${primary_pool_spec}/${group}" "${group_snap_id}"
  else
    promote_image "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}" 
    wait_for_image_replay_started "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}"

    write_image "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}" 10 4096
    mirror_image_snapshot "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}"
    wait_for_snapshot_sync_complete "${primary_cluster}" "${secondary_cluster}" "${primary_pool_spec}" "${secondary_pool_spec}" "${standalone_image}"
  fi  

  # try demote, promote (of original primary) and resync
  if [ "${test_group}" = 'true' ]; then
    mirror_group_demote "${secondary_cluster}" "${secondary_pool_spec}/${group}"
    test_fields_in_group_info "${secondary_cluster}" "${secondary_pool_spec}/${group}" 'snapshot' 'enabled' 'false'
    wait_for_group_replay_stopped "${secondary_cluster}" "${secondary_pool_spec}/${group}"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}/${group}" 'up+unknown' 0
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${primary_pool_spec}/${group}" 'up+unknown' 0
    mirror_group_promote "${primary_cluster}" "${primary_pool_spec}/${group}"
    test_fields_in_group_info "${primary_cluster}" "${primary_pool_spec}/${group}" 'snapshot' 'enabled' 'true'
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}"/"${group}" 'up+replaying' "${image_count}"

    local group_id_before
    get_id_from_group_info "${secondary_cluster}" "${secondary_pool_spec}/${group}" group_id_before
    mirror_group_resync "${secondary_cluster}" "${secondary_pool_spec}/${group}"
    wait_for_group_id_changed "${secondary_cluster}" "${secondary_pool_spec}/${group}" "${group_id_before}"

    wait_for_group_synced "${primary_cluster}" "${primary_pool_spec}/${group}" "${secondary_cluster}" "${secondary_pool_spec}/${group}"

    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}"/"${group}" 'up+replaying' "${image_count}"
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${primary_pool_spec}"/"${group}" 'up+stopped' "${image_count}"
  else
    demote_image "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}"  
    wait_for_image_replay_stopped "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}"
    wait_for_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}" 'up+unknown'
    wait_for_status_in_pool_dir "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}" 'up+unknown'
    promote_image "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}" 
    wait_for_image_replay_started "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}"

    image_id=$(get_image_id "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}")
    request_resync_image "${secondary_cluster}" "${secondary_pool_spec}"  "${standalone_image}" image_id

    wait_for_status_in_pool_dir "${secondary_cluster}" "${secondary_pool_spec}" "${standalone_image}" 'up+replaying'
    wait_for_status_in_pool_dir "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}" 'up+stopped'
    wait_for_snapshot_sync_complete "${secondary_cluster}" "${primary_cluster}" "${secondary_pool_spec}" "${primary_pool_spec}" "${standalone_image}"
  fi    

  # try another manual snapshot and check that it still syncs OK
  if [ "${test_group}" = 'true' ]; then
    write_image "${primary_cluster}" "${primary_pool_spec}" "${image_prefix}0" 10 4096
    local group_snap_id
    mirror_group_snapshot "${primary_cluster}" "${primary_pool_spec}/${group}" group_snap_id
    wait_for_group_snap_present "${secondary_cluster}" "${secondary_pool_spec}/${group}" "${group_snap_id}"
    wait_for_group_snap_sync_complete "${secondary_cluster}" "${secondary_pool_spec}/${group}" "${group_snap_id}"

    # Check all images in the group and confirms that they are synced
    test_group_synced_image_status "${secondary_cluster}" "${secondary_pool_spec}/${group}" "${group_snap_id}" "${image_count}"
  else
    # try a standalone image
    mirror_image_snapshot "${primary_cluster}" "${primary_pool_spec}" "${standalone_image}"
    wait_for_snapshot_sync_complete "${secondary_cluster}" "${primary_cluster}" "${secondary_pool_spec}" "${primary_pool_spec}" "${standalone_image}"
  fi  

  if [ "${test_group}" = 'true' ]; then
    group_remove "${primary_cluster}" "${primary_pool_spec}/${group}"
    wait_for_group_not_present "${primary_cluster}" "${primary_pool_spec}" "${group}"
    wait_for_group_not_present "${secondary_cluster}" "${secondary_pool_spec}" "${group}"

    images_remove "${primary_cluster}" "${primary_pool_spec}/${image_prefix}" "${image_count}"
  else
    images_remove "${primary_cluster}" "${primary_pool_spec}/standalone_image" 1
  fi  

  if [ "${scenario}" = 'both' ] || [ "${scenario}" = 'primary' ]; then
    namespace_remove "${primary_cluster}" "${pool}/${primary_namespace}"
  fi
  if [ "${scenario}" = 'both' ] || [ "${scenario}" = 'secondary' ]; then
    # can't delete the namespace on the secondary until all images have gone so need to retry until cmd succeeds
    namespace_remove_retry "${secondary_cluster}" "${pool}/${secondary_namespace}"
  fi

  if [ "${scenario}" = 'primary' ] || [ "${scenario}" = 'secondary' ]; then
    run_admin_cmd "ceph --cluster ${primary_cluster} osd pool delete ${pool} ${pool} --yes-i-really-really-mean-it"
    run_admin_cmd "ceph --cluster ${secondary_cluster} osd pool delete ${pool} ${pool} --yes-i-really-really-mean-it"
  fi

  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

#test empty group
declare -a test_empty_group_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}")
#test empty group with namespace
declare -a test_empty_group_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}/${NS1}" "${group0}")

test_empty_group_scenarios=2

test_empty_group()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool=$3
  local group=$4

  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 0
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" 0
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+stopped' 0

  # try a snapshot and check that it syncs
  local group_snap_id
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}" group_snap_id
  wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group}" "${group_snap_id}"
  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group}" "${group_snap_id}"

  # try demote
  mirror_group_demote "${primary_cluster}" "${pool}/${group}"
  test_fields_in_group_info "${primary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'false'
  wait_for_group_replay_stopped "${secondary_cluster}" "${pool}/${group}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group}" 'up+unknown' 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group}" 'up+unknown' 0

  # try promote, modify image and check new snapshot syncs 
  mirror_group_promote "${secondary_cluster}" "${pool}/${group}"
  test_fields_in_group_info "${secondary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'true'
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+replaying'
  mirror_group_snapshot "${secondary_cluster}" "${pool}/${group}" group_snap_id
  wait_for_group_snap_present "${primary_cluster}" "${pool}/${group}" "${group_snap_id}"
  wait_for_group_snap_sync_complete "${primary_cluster}" "${pool}/${group}" "${group_snap_id}"

  # try demote, promote and resync
  mirror_group_demote "${secondary_cluster}" "${pool}/${group}"
  test_fields_in_group_info "${secondary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'false'
  wait_for_group_replay_stopped "${secondary_cluster}" "${pool}/${group}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group}" 'up+unknown' 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group}" 'up+unknown' 0

  mirror_group_promote "${primary_cluster}" "${pool}/${group}"
  test_fields_in_group_info "${primary_cluster}" "${pool}/${group}" 'snapshot' 'enabled' 'true'
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying'

  local group_id_before
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group}" group_id_before
  mirror_group_resync "${secondary_cluster}" "${pool}/${group}"
  wait_for_group_id_changed "${secondary_cluster}" "${pool}/${group}" "${group_id_before}"

  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"

  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying'
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'up+stopped'

  # tidy up
  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

# test removal of a non existing group
declare -a test_remove_non_existing_group_1=("${CLUSTER2}" ${pool0} "group_blabla")

test_remove_non_existing_group_scenarios=1

test_remove_non_existing_group()
{
  local primary_cluster=$1
  local pool=$2
  local non_existing_group=$3

  # command fails with the following message now
  # rbd: remove error: (2) No such file or directory
  # 2025-09-26T14:21:54.194+0530 7f94208f3d00 -1 librbd::api::Group: remove: error getting the group id: (2) No such file or directory
  expect_failure "error getting the group id" rbd --cluster=${primary_cluster} group remove ${pool}/${non_existing_group}
}

#check that omap keys have been correctly deleted
declare -a test_empty_group_omap_keys_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}")

test_empty_group_omap_keys_scenarios=1

test_empty_group_omap_keys()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool=$3

  wait_for_omap_keys "${primary_cluster}" "${pool}" "rbd_mirroring" "gremote_status"
  wait_for_omap_keys "${primary_cluster}" "${pool}" "rbd_mirroring" "gstatus_global"
  wait_for_omap_keys "${secondary_cluster}" "${pool}" "rbd_mirroring" "gremote_status"
  wait_for_omap_keys "${secondary_cluster}" "${pool}" "rbd_mirroring" "gstatus_global"

  run_test test_empty_group 1

  wait_for_omap_keys "${primary_cluster}" "${pool}" "rbd_mirroring" "gremote_status"
  wait_for_omap_keys "${primary_cluster}" "${pool}" "rbd_mirroring" "gstatus_global"
  wait_for_omap_keys "${secondary_cluster}" "${pool}" "rbd_mirroring" "gremote_status"
  wait_for_omap_keys "${secondary_cluster}" "${pool}" "rbd_mirroring" "gstatus_global"
}

#check that pool doesn't get in strange state
declare -a test_group_with_clone_image_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}")

test_group_with_clone_image_scenarios=1

# Test sequence:
# 1. Create a protected parent snapshot and add its clone to a group.
# 2. Verify that group mirroring rejects the cloned image.
# 3. Remove the group, child, parent snapshot and parent for the next run.
test_group_with_clone_image()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool=$3
  local group=$4

  group_create "${primary_cluster}" "${pool}/${group}"

  # create an image and then clone it
  image_create "${primary_cluster}" "${pool}/parent_image"
  create_snapshot "${primary_cluster}" "${pool}" "parent_image" "snap1"
  protect_snapshot "${primary_cluster}" "${pool}" "parent_image" "snap1"
  clone_image "${primary_cluster}" "${pool}" "parent_image" "snap1" "${pool}" "child_image"

  # create some other images
  image_create "${primary_cluster}" "${pool}/other_image0"
  image_create "${primary_cluster}" "${pool}/other_image1"

  # add the other images and the clone to the group
  group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/other_image0"
  group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/other_image1"
  group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/child_image"

  # command fails with the following message now
  #  2025-07-29T11:09:54.666-0400 7f06696006c0 -1 librbd::mirror::GroupEnableRequest: 0x5622625a6240 validate_images: cannot enable mirroring: cloned images are not supported
  #  2025-07-29T11:09:54.673-0400 7f0671958d00 -1 librbd::api::Mirror: group_enable: failed to mirror enable group: (22) Invalid argument
  expect_failure "cloned images are not supported" rbd --cluster=${primary_cluster} mirror group enable ${pool}/${group}

  # tidy up
  group_remove "${primary_cluster}" "${pool}/${group}"

  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  image_remove "${primary_cluster}" "${pool}/other_image0"
  image_remove "${primary_cluster}" "${pool}/other_image1"
  image_remove "${primary_cluster}" "${pool}/child_image"
  unprotect_snapshot "${primary_cluster}" "${pool}" "parent_image" "snap1"
  remove_snapshot "${primary_cluster}" "${pool}" "parent_image" "snap1"
  image_remove "${primary_cluster}" "${pool}/parent_image"
}

# test two empty groups
declare -a test_empty_groups_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${group1}")

test_empty_groups_scenarios=1

test_empty_groups()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool=$3
  local group0=$4
  local group1=$5

  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" 0
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" 0
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' 0

  group_create "${primary_cluster}" "${pool}/${group1}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group1}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group1}" 0
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group1}" 0

  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' 0
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group1}" 'up+replaying' 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group1}" 'up+stopped' 0

  # try a snapshot and check that it syncs
  local group_snap_id
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group1}" group_snap_id
  wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group1}" "${group_snap_id}"
  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group1}" "${group_snap_id}"

  # try demote
  mirror_group_demote "${primary_cluster}" "${pool}/${group1}"
  test_fields_in_group_info "${primary_cluster}" "${pool}/${group1}" 'snapshot' 'enabled' 'false'
  wait_for_group_replay_stopped "${secondary_cluster}" "${pool}/${group1}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group1}" 'up+unknown' 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group1}" 'up+unknown' 0

  # try promote, modify image and check new snapshot syncs 
  mirror_group_promote "${secondary_cluster}" "${pool}/${group1}"
  test_fields_in_group_info "${secondary_cluster}" "${pool}/${group1}" 'snapshot' 'enabled' 'true'
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group1}" 'up+replaying'
  mirror_group_snapshot "${secondary_cluster}" "${pool}/${group1}" group_snap_id
  wait_for_group_snap_present "${primary_cluster}" "${pool}/${group1}" "${group_snap_id}"
  wait_for_group_snap_sync_complete "${primary_cluster}" "${pool}/${group1}" "${group_snap_id}"

  # try demote, promote and resync
  mirror_group_demote "${secondary_cluster}" "${pool}/${group1}"
  test_fields_in_group_info "${secondary_cluster}" "${pool}/${group1}" 'snapshot' 'enabled' 'false'
  wait_for_group_replay_stopped "${secondary_cluster}" "${pool}/${group1}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group1}" 'up+unknown' 0
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group1}" 'up+unknown' 0

  mirror_group_promote "${primary_cluster}" "${pool}/${group1}"
  test_fields_in_group_info "${primary_cluster}" "${pool}/${group1}" 'snapshot' 'enabled' 'true'
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group1}" 'up+replaying'

  local group_id_before
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group1}" group_id_before
  mirror_group_resync "${secondary_cluster}" "${pool}/${group1}"
  wait_for_group_id_changed "${secondary_cluster}" "${pool}/${group1}" "${group_id_before}"

  wait_for_group_synced "${primary_cluster}" "${pool}/${group1}" "${secondary_cluster}" "${pool}/${group1}"

  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group1}" 'up+replaying'
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group1}" 'up+stopped'

  # tidy up
  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  mirror_group_disable "${primary_cluster}" "${pool}/${group1}"

  group_remove "${primary_cluster}" "${pool}/${group1}"
  group_remove "${primary_cluster}" "${pool}/${group0}"

  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group1}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group1}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"

  check_daemon_running "${secondary_cluster}"
}

# add image from a different pool to group and test replay
declare -a test_images_different_pools_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${pool1}" "${group0}" "${image_prefix}")

test_images_different_pools_scenarios=1

# This test is not MVP
test_images_different_pools()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool0=$3
  local pool1=$4
  local group=$5
  local image_prefix=$6

  group_create "${primary_cluster}" "${pool0}/${group}"
  image_create "${primary_cluster}" "${pool0}/${image_prefix}0"
  group_image_add "${primary_cluster}" "${pool0}/${group}" "${pool0}/${image_prefix}0"
  image_create "${primary_cluster}" "${pool1}/${image_prefix}1"
  group_image_add "${primary_cluster}" "${pool0}/${group}" "${pool1}/${image_prefix}1"

  # command fails with the following message now
  # 2025-07-29T11:16:24.690-0400 7ff66b4006c0 -1 librbd::mirror::GroupEnableRequest: 0x55c172e13ec0 validate_images: cannot enable mirroring: image in a different pool
  # 2025-07-29T11:16:24.693-0400 7ff6778b3d00 -1 librbd::api::Mirror: group_enable: failed to mirror enable group: (22) Invalid argument
  expect_failure "image in a different pool" rbd --cluster=${primary_cluster} mirror group enable ${pool0}/${group}

  # tidy up
  group_remove "${primary_cluster}" "${pool0}/${group}"

  wait_for_group_not_present "${primary_cluster}" "${pool0}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool0}" "${group}"

  image_remove "${primary_cluster}" "${pool0}/${image_prefix}0"
  image_remove "${primary_cluster}" "${pool1}/${image_prefix}1"
}

# create regular group snapshots and test replay
declare -a test_create_group_with_images_then_mirror_with_regular_snapshots_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 2 'remove_snap')
declare -a test_create_group_with_images_then_mirror_with_regular_snapshots_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 2 'leave_snap')
declare -a test_create_group_with_images_then_mirror_with_regular_snapshots_3=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 2 'force_disable')

test_create_group_with_images_then_mirror_with_regular_snapshots_scenarios=3

test_create_group_with_images_then_mirror_with_regular_snapshots()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift
  local scenario=$1 ; shift

  local snap='regular_snap'

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  check_group_snap_doesnt_exist "${primary_cluster}" "${pool}/${group}" "${snap}"
  check_group_snap_doesnt_exist "${secondary_cluster}" "${pool}/${group}" "${snap}"

  group_snap_create "${primary_cluster}" "${pool}/${group}" "${snap}"
  check_group_snap_exists "${primary_cluster}" "${pool}/${group}" "${snap}"
  check_group_snap_doesnt_exist "${secondary_cluster}" "${pool}/${group}" "${snap}"

  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  check_group_snap_exists "${secondary_cluster}" "${pool}/${group}" "${snap}"

  if [ "${scenario}" = 'remove_snap' ]; then
    group_snap_remove "${primary_cluster}" "${pool}/${group}" "${snap}"
    check_group_snap_doesnt_exist "${primary_cluster}" "${pool}/${group}" "${snap}"
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
    check_group_snap_doesnt_exist "${secondary_cluster}" "${pool}/${group}" "${snap}"
  else
    check_group_snap_exists "${primary_cluster}" "${pool}/${group}" "${snap}"
    check_group_snap_exists "${secondary_cluster}" "${pool}/${group}" "${snap}"
  fi

  if [ "${scenario}" = 'force_disable' ]; then
    # need to stop the mirror daemon to prevent it from just resyncing the group
    stop_mirrors "${secondary_cluster}"
    # Force disable mirroring on the secondary and check that everything can be cleaned up
    mirror_group_disable "${secondary_cluster}" "${pool}/${group}" '--force'
    group_remove "${secondary_cluster}" "${pool}/${group}"
    wait_for_group_present "${primary_cluster}" "${pool}" "${group}" "${image_count}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"
    images_remove "${secondary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  fi  

  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"

  if [ "${scenario}" = 'force_disable' ]; then
    start_mirrors "${secondary_cluster}"
  fi
}

# create regular group snapshots before enable mirroring
declare -a test_create_group_with_regular_snapshots_then_mirror_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 12)

test_create_group_with_regular_snapshots_then_mirror_scenarios=1

test_create_group_with_regular_snapshots_then_mirror()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local group_image_count=$(($1*"${image_multiplier}")) ; shift
  local snap='regular_snap'

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${group_image_count}"

  group_snap_create "${primary_cluster}" "${pool}/${group}" "${snap}"
  check_group_snap_exists "${primary_cluster}" "${pool}/${group}" "${snap}"
  local group_snap_id
  get_newest_created_group_snapshot_id "${primary_cluster}" "${pool}/${group}" group_snap_id

  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${group_image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${group_image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  check_group_snap_exists "${secondary_cluster}" "${pool}/${group}" "${snap}"

  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"

  group_snap_remove "${primary_cluster}" "${pool}/${group}" "${snap}"
  check_group_snap_doesnt_exist "${primary_cluster}" "${pool}/${group}" "${snap}"
  # this next extra mirror_group_snapshot should not be needed - waiting for fix  - coding leftover 38

  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  check_group_snap_doesnt_exist "${secondary_cluster}" "${pool}/${group}" "${snap}"

  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
}

# create regular image snapshots and enable group mirroring
declare -a test_image_snapshots_with_group_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 2)

test_image_snapshots_with_group_scenarios=1

test_image_snapshots_with_group()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local group_image_count=$(($1*"${image_multiplier}")) ; shift
  local snap0='image_snap0'
  local snap1='image_snap1'

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
  create_snapshot "${primary_cluster}" "${pool}" "${image_prefix}0" "${snap0}"
  check_snap_exists "${primary_cluster}" "${pool}/${image_prefix}0" "${snap0}"

  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${group_image_count}"

  create_snapshot "${primary_cluster}" "${pool}" "${image_prefix}0" "${snap1}"
  check_snap_exists "${primary_cluster}" "${pool}/${image_prefix}0" "${snap1}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${group_image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${group_image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  check_snap_exists "${secondary_cluster}" "${pool}/${image_prefix}0" "${snap0}"
  check_snap_exists "${secondary_cluster}" "${pool}/${image_prefix}0" "${snap1}"

  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}"/"${group}" 

  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"

  remove_snapshot "${primary_cluster}" "${pool}" "${image_prefix}0" "${snap0}"
  check_snap_doesnt_exist "${primary_cluster}" "${pool}/${image_prefix}0" "${snap0}"

  # check that the snap is deleted on the secondary too after a mirror group snapshot
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  check_snap_doesnt_exist "${secondary_cluster}" "${pool}/${image_prefix}0" "${snap0}"

  # check that the other image snapshot is still present
  check_snap_exists "${secondary_cluster}" "${pool}/${image_prefix}0" "${snap1}"

  # disable and tidy up - check that other image snapshot does not cause problems
  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
}

# add a large image to group and test replay
declare -a test_create_group_with_large_image_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}")
declare -a test_create_group_with_large_image_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}")

# Scenario 1: static mode. Scenario 2: dynamic mode.
test_create_group_with_large_image_1_group_mode=1
test_create_group_with_large_image_2_group_mode=2
test_create_group_with_large_image_scenarios=2

# Test sequence:
# 1. Mirror a group containing a small image.
# 2. Add a 4 GiB image, write across it, and sync a group snapshot.
#   Static mode disables and re-enables mirroring around membership changes.
#   Dynamic mode adds and removes the image while mirroring stays enabled.
# Expected: Both secondary images match the primary data.
test_create_group_with_large_image()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool0=$3
  local group=$4
  local image_prefix=$5

  group_create "${primary_cluster}" "${pool0}/${group}"
  image_create "${primary_cluster}" "${pool0}/${image_prefix}"
  group_image_add "${primary_cluster}" "${pool0}/${group}" "${pool0}/${image_prefix}"

  mirror_group_enable "${primary_cluster}" "${pool0}/${group}"
  wait_for_group_present "${secondary_cluster}" "${pool0}" "${group}" 1
  wait_for_group_replay_started "${secondary_cluster}" "${pool0}"/"${group}" 1
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool0}"/"${group}" 'up+replaying' 1

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool0}"/"${group}" 'down+unknown' 0
  fi

  big_image=test-image-big
  image_create "${primary_cluster}" "${pool0}/${big_image}" 4G

  if dynamic_groups_enabled; then
    enable_mirror "${primary_cluster}" "${pool0}" "${big_image}" snapshot
    group_image_add "${primary_cluster}" "${pool0}/${group}" "${pool0}/${big_image}"

    if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
      mirror_group_snapshot_and_wait_for_sync_complete "${primary_cluster}" "${secondary_cluster}" "${pool0}/${group}"
      wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool0}/${group}" 'up+replaying' 2
    fi
  else
    mirror_group_disable "${primary_cluster}" "${pool0}/${group}"
    wait_for_group_not_present "${secondary_cluster}" "${pool0}" "${group}"
    group_image_add "${primary_cluster}" "${pool0}/${group}" "${pool0}/${big_image}"
    mirror_group_enable "${primary_cluster}" "${pool0}/${group}"
    wait_for_group_present "${secondary_cluster}" "${pool0}" "${group}" 2
  fi

  write_image "${primary_cluster}" "${pool0}" "${big_image}" 1024 4194304
  local group_snap_id
  mirror_group_snapshot "${primary_cluster}" "${pool0}/${group}" group_snap_id
  wait_for_group_snap_present "${secondary_cluster}" "${pool0}/${group}" "${group_snap_id}"

  # TODO if the sync process could be controlled then we could check that test-image is synced before test-image-big
  # and that the group is only marked as synced once both images have completed their sync
  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool0}/${group}" "${group_snap_id}"

  # Check all images in the group and confirms that they are synced
  test_group_synced_image_status "${secondary_cluster}" "${pool0}/${group}" "${group_snap_id}" 2

  if dynamic_groups_enabled; then
    group_image_remove "${primary_cluster}" "${pool0}/${group}" "${pool0}/${big_image}"

    if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
      wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool0}"/"${group}" 'up+replaying' 1
      mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool0}"/"${group}"
    fi
  else
    mirror_group_disable "${primary_cluster}" "${pool0}/${group}"
    wait_for_group_not_present "${secondary_cluster}" "${pool0}" "${group}"
    group_image_remove "${primary_cluster}" "${pool0}/${group}" "${pool0}/${big_image}"
    mirror_group_enable "${primary_cluster}" "${pool0}/${group}"
    wait_for_group_present "${secondary_cluster}" "${pool0}" "${group}" 1
  fi

  remove_image_retry "${primary_cluster}" "${pool0}" "${big_image}"
  wait_for_image_present "${secondary_cluster}" "${pool0}" "${big_image}" deleted

  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool0}/${group}"
  test_images_in_latest_synced_group "${secondary_cluster}" "${pool0}/${group}" 1

  mirror_group_disable "${primary_cluster}" "${pool0}/${group}"
  group_remove "${primary_cluster}" "${pool0}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool0}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool0}" "${group}"

  image_remove "${primary_cluster}" "${pool0}/${image_prefix}"
}

# multiple images in group with io
declare -a test_create_group_with_multiple_images_do_io_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 5)

test_create_group_with_multiple_images_do_io_scenarios=1

test_create_group_with_multiple_images_do_io()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${image_count}"

  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  local io_count=1024
  local io_size=4096

  local loop_instance
  for loop_instance in $(seq 0 $(("${image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" "${io_count}" "${io_size}"
  done

  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group}"
  test_images_in_latest_synced_group "${secondary_cluster}" "${pool}/${group}" "${image_count}"

  for loop_instance in $(seq 0 $(("${image_count}"-1))); do
      compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}${loop_instance}"
  done

  for loop_instance in $(seq 0 $(("${image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" "${io_count}" "${io_size}"
  done

  snap='regular_snap'
  group_snap_create "${primary_cluster}" "${pool}/${group}" "${snap}"
  check_group_snap_exists "${primary_cluster}" "${pool}/${group}" "${snap}"

  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  check_group_snap_exists "${secondary_cluster}" "${pool}/${group}" "${snap}"
  test_images_in_latest_synced_group "${secondary_cluster}" "${pool}/${group}" "${image_count}"

  for loop_instance in $(seq 0 $(("${image_count}"-1))); do
      compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}${loop_instance}"
  done

  group_snap_remove "${primary_cluster}" "${pool}/${group}" "${snap}"
  check_group_snap_doesnt_exist "${primary_cluster}" "${pool}/${group}" "${snap}"
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group}"
  check_group_snap_doesnt_exist "${secondary_cluster}" "${pool}/${group}" "${snap}"

  for loop_instance in $(seq 0 $(("${image_count}"-1))); do
      compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}${loop_instance}"
  done

  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
}

# multiple images in group with io
declare -a test_stopped_daemon_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 3)
declare -a test_stopped_daemon_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}" 3)

# Scenario 1: static mode. Scenario 2: dynamic mode.
test_stopped_daemon_1_group_mode=1
test_stopped_daemon_2_group_mode=2
test_stopped_daemon_scenarios=2

# Test sequence:
# 1. Fully sync a mirrored group, then stop the secondary daemon.
# 2. In dynamic mode, queue an add and a remove while the daemon is stopped.
#   Restart and check the saved membership, including image names.
# 3. Queue the reverse changes in the next stopped cycle. Also detach and
#   reattach to the same group while mirror snapshots remain, then detach again.
# 4. In static mode, disable and re-enable mirroring around membership changes.
# 5. Disable the group while the daemon is stopped, restart, and check removal.
# Expected: Replay processes the saved snapshots in order and reaches the final
#   membership.
test_stopped_daemon()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=$1 ; shift
  local image_prefix=$1 ; shift
  local group_image_count=$(($1*"${image_multiplier}")) ; shift

  check_daemon_running "${secondary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${group_image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${group_image_count}"

  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${group_image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group}" "${secondary_cluster}" "${pool}"/"${group}" 

  local primary_group_snap_id
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}"/"${group}" primary_group_snap_id
  local secondary_group_snap_id
  get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}"/"${group}" secondary_group_snap_id
  test "${primary_group_snap_id}" = "${secondary_group_snap_id}" ||  { fail "mismatched ids"; return 1; }

  # Add image to synced group (whilst daemon is stopped)
  echo "stopping daemon"
  stop_mirrors "${secondary_cluster}"

  local image_name="test_image"
  local first_cycle_image_count=$((group_image_count + 1))
  image_create "${primary_cluster}" "${pool}/${image_name}" 

  if dynamic_groups_enabled; then
    enable_mirror "${primary_cluster}" "${pool}" "${image_name}" snapshot
    group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}" 
    group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}0"
    first_cycle_image_count=$group_image_count

    if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
      mirror_group_snapshot_and_wait_for_sync_complete "${primary_cluster}" "${secondary_cluster}" "${pool}/${group}"
      wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group}" 'up+replaying' "${first_cycle_image_count}"
    fi
  else
    mirror_group_disable "${primary_cluster}" "${pool}/${group}"
    group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}" 
    mirror_group_enable "${primary_cluster}" "${pool}/${group}"
    # group on secondary cluster should still have the original number of images
    wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${group_image_count}"
  fi

  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}"/"${group}" primary_group_snap_id
  test "${primary_group_snap_id}" != "${secondary_group_snap_id}" ||  { fail "matched ids"; return 1; }

  echo "starting daemon"
  start_mirrors "${secondary_cluster}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${first_cycle_image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${first_cycle_image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group}" "${secondary_cluster}" "${pool}"/"${group}" 

  get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}"/"${group}" secondary_group_snap_id
  test "${primary_group_snap_id}" = "${secondary_group_snap_id}" ||  { fail "mismatched ids"; return 1; }
  if dynamic_groups_enabled; then
    run_cmd "rbd --cluster ${secondary_cluster} group image list ${pool}/${group} --format xml"
    test "$(xmlstarlet sel -t -v "count(/images/image[image='${image_name}'])" "${CMD_STDOUT}")" = 1 || fail "queued image addition was not replayed"
    test "$(xmlstarlet sel -t -v "count(/images/image[image='${image_prefix}0'])" "${CMD_STDOUT}")" = 0 || fail "queued image removal was not replayed"
  fi

  # removed image from synced group (whilst daemon is stopped)
  echo "stopping daemon"
  stop_mirrors "${secondary_cluster}"

  if dynamic_groups_enabled; then
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
    group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}" 
    group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}0"

    # The same group can replay its saved snapshots after reattachment.
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
    group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"
    start_mirrors "${secondary_cluster}"
    wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
    stop_mirrors "${secondary_cluster}"
    group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}"

    if [ -n "${RBD_MIRROR_NEW_IMPLICIT_BEHAVIOUR}" ]; then
      mirror_group_snapshot_and_wait_for_sync_complete "${primary_cluster}" "${secondary_cluster}" "${pool}/${group}"
      wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group}" 'up+replaying' $(("${group_image_count}"))
    fi
  else
    mirror_group_disable "${primary_cluster}" "${pool}/${group}"
    group_image_remove "${primary_cluster}" "${pool}/${group}" "${pool}/${image_name}" 
    mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  fi

  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}"/"${group}" primary_group_snap_id
  test "${primary_group_snap_id}" != "${secondary_group_snap_id}" ||  { fail "matched ids"; return 1; }

  echo "starting daemon"
  start_mirrors "${secondary_cluster}"

  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${group_image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group}" "${secondary_cluster}" "${pool}"/"${group}" 

  get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}"/"${group}" secondary_group_snap_id
  test "${primary_group_snap_id}" = "${secondary_group_snap_id}" ||  { fail "mismatched ids"; return 1; }

  if dynamic_groups_enabled; then
    run_cmd "rbd --cluster ${secondary_cluster} group image list ${pool}/${group} --format xml"
    test "$(xmlstarlet sel -t -v "count(/images/image[image='${image_prefix}0'])" "${CMD_STDOUT}")" = 1 || fail "queued image reattachment was not replayed"
    test "$(xmlstarlet sel -t -v "count(/images/image[image='${image_name}'])" "${CMD_STDOUT}")" = 0 || fail "queued image removal was not replayed"
  fi

  # Disable mirroring for synced group (whilst daemon is stopped)
  echo "stopping daemon"
  stop_mirrors "${secondary_cluster}"

  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  test_group_present "${secondary_cluster}" "${pool}" "${group}" 1 "${group_image_count}"

  # restart daemon and confirm that group is removed from secondary
  echo "starting daemon"
  start_mirrors "${secondary_cluster}"

  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
  image_remove "${primary_cluster}" "${pool}/${image_name}"
}

# multiple images in group and standalone images too with io
declare -a test_group_and_standalone_images_do_io_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${group0}" "${image_prefix}")

test_group_and_standalone_images_do_io_scenarios=1 

test_group_and_standalone_images_do_io()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool=$3
  local group=$4
  local image_prefix=$5

  local standalone_image_prefix=standalone-image
  local standalone_image_count=4
  local group_image_count=2

  images_create "${primary_cluster}" "${pool}/${standalone_image_prefix}" "${standalone_image_count}"

  group_create "${primary_cluster}" "${pool}/${group}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image_prefix}" "${group_image_count}"

  local fields=(//status/images/image/name //status/groups/group/name)
  local pool_fields_count_arr=()
  count_fields_in_mirror_pool_status "${primary_cluster}" "${pool}" pool_fields_count_arr "${fields[@]}"
  # Check count of images and groups in the command output
  test 0 = "${pool_fields_count_arr[0]}" || fail "unexpected count of images : ${pool_fields_count_arr[0]}"
  test 0 = "${pool_fields_count_arr[1]}" || fail "unexpected count of groups : ${pool_fields_count_arr[1]}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group}"

  pool_fields_count_arr=()
  count_fields_in_mirror_pool_status "${primary_cluster}" "${pool}" pool_fields_count_arr "${fields[@]}"
  # Check count of images and groups in the command output
  test $((${group_image_count})) = "${pool_fields_count_arr[0]}" || fail "unexpected count of images : ${pool_fields_count_arr[0]}"
  test 1 = "${pool_fields_count_arr[1]}" || fail "unexpected count of groups : ${pool_fields_count_arr[1]}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" "${group_image_count}"

  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group}" "${group_image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group}" 'up+replaying' "${group_image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group}" 'down+unknown' 0
  fi

  # enable mirroring for standalone images
  local loop_instance
  for loop_instance in $(seq 0 $(("${standalone_image_count}"-1))); do
    enable_mirror "${primary_cluster}" "${pool}" "${standalone_image_prefix}${loop_instance}"
    wait_for_image_replay_started  "${secondary_cluster}" "${pool}" "${standalone_image_prefix}${loop_instance}"
    wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${standalone_image_prefix}${loop_instance}"
    wait_for_replaying_status_in_pool_dir "${secondary_cluster}" "${pool}" "${standalone_image_prefix}${loop_instance}"
    compare_images "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${standalone_image_prefix}${loop_instance}"
  done

  pool_fields_count_arr=()
  count_fields_in_mirror_pool_status "${primary_cluster}" "${pool}" pool_fields_count_arr "${fields[@]}"
  # Check count of images and groups in the command output
  test $((${standalone_image_count}+${group_image_count})) = "${pool_fields_count_arr[0]}" || fail "unexpected count of images : ${pool_fields_count_arr[0]}"
  test 1 = "${pool_fields_count_arr[1]}" || fail "unexpected count of groups : ${pool_fields_count_arr[1]}"

  local io_count=1024
  local io_size=4096

  # write to all of the images
  for loop_instance in $(seq 0 $(("${group_image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" "${io_count}" "${io_size}"
  done
  for loop_instance in $(seq 0 $(("${standalone_image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${standalone_image_prefix}${loop_instance}" "${io_count}" "${io_size}"
  done

  # snapshot the group
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group}"
  test_images_in_latest_synced_group "${secondary_cluster}" "${pool}/${group}" "${group_image_count}"

  for loop_instance in $(seq 0 $(("${group_image_count}"-1))); do
    compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}${loop_instance}"
  done

  # snapshot the individual images too, wait for sync and compare
  for loop_instance in $(seq 0 $(("${standalone_image_count}"-1))); do
    mirror_image_snapshot "${primary_cluster}" "${pool}" "${standalone_image_prefix}${loop_instance}"
    wait_for_snapshot_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${standalone_image_prefix}${loop_instance}"
    compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${standalone_image_prefix}${loop_instance}"
  done

  # do more IO
  for loop_instance in $(seq 0 $(("${group_image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" "${io_count}" "${io_size}"
  done
  for loop_instance in $(seq 0 $(("${standalone_image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${standalone_image_prefix}${loop_instance}" "${io_count}" "${io_size}"
  done

  # Snapshot the group and images.  Sync both in parallel
  local group_snap_id
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}" group_snap_id
  for loop_instance in $(seq 0 $(("${standalone_image_count}"-1))); do
    mirror_image_snapshot "${primary_cluster}" "${pool}" "${standalone_image_prefix}${loop_instance}"
  done

  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group}" "${group_snap_id}"
  for loop_instance in $(seq 0 $(("${group_image_count}"-1))); do
    compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}${loop_instance}"
  done

  for loop_instance in $(seq 0 $(("${standalone_image_count}"-1))); do
    wait_for_snapshot_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${standalone_image_prefix}${loop_instance}"
    compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${standalone_image_prefix}${loop_instance}"
  done

  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"

  # re-check images
  for loop_instance in $(seq 0 $(("${standalone_image_count}"-1))); do
    compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${standalone_image_prefix}${loop_instance}"
  done

  # disable mirroring for standalone images
  local loop_instance
  for loop_instance in $(seq 0 $(("${standalone_image_count}"-1))); do
    disable_mirror "${primary_cluster}" "${pool}" "${standalone_image_prefix}${loop_instance}"
    wait_for_image_present "${secondary_cluster}" "${pool}" "${standalone_image_prefix}${loop_instance}" 'deleted'
  done

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${group_image_count}"
  images_remove "${primary_cluster}" "${pool}/${standalone_image_prefix}" "${standalone_image_count}"
}

# multiple groups with images in each with io
# mismatched size groups (same size images)
declare -a test_create_multiple_groups_do_io_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 1 10 128 5 2 128)
declare -a test_create_multiple_groups_do_io_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 1 10 128 1 1 128)
# mismatched size groups (mismatched size images)
declare -a test_create_multiple_groups_do_io_3=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 1 10 4 5 2 128)
declare -a test_create_multiple_groups_do_io_4=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 1 10 4 1 1 128)
# equal size groups
declare -a test_create_multiple_groups_do_io_5=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 2 5 128 2 5 128)

test_create_multiple_groups_do_io_scenarios=5

test_create_multiple_groups_do_io()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool=$3
  local group_a_count=$4
  local group_a_image_count=$5
  local group_a_image_size=$6
  local group_b_count=$7
  local group_b_image_count=$8
  local group_b_image_size=$9

  local image_count=$(("${group_a_count}"*"${group_a_image_count}" + "${group_b_count}"*"${group_b_image_count}"))
  local image_prefix='test-image'
  local group_prefix='test-group'
  local loop_instance
  local group_instance

  for loop_instance in $(seq 0 $(("${group_a_count}"-1))); do
    group_create "${primary_cluster}" "${pool}/${group_prefix}-a${loop_instance}"
    images_create "${primary_cluster}" "${pool}/${image_prefix}-a${loop_instance}-" "${group_a_image_count}" "${group_a_image_size}"
    group_images_add "${primary_cluster}" "${pool}/${group_prefix}-a${loop_instance}" "${pool}/${image_prefix}-a${loop_instance}-" "${group_a_image_count}"
  done
  for loop_instance in $(seq 0 $(("${group_b_count}"-1))); do
    group_create "${primary_cluster}" "${pool}/${group_prefix}-b${loop_instance}"
    images_create "${primary_cluster}" "${pool}/${image_prefix}-b${loop_instance}-" "${group_b_image_count}" "${group_b_image_size}"
    group_images_add "${primary_cluster}" "${pool}/${group_prefix}-b${loop_instance}" "${pool}/${image_prefix}-b${loop_instance}-" "${group_b_image_count}"
  done

  # enable mirroring for every group
  for loop_instance in $(seq 0 $(("${group_a_count}"-1))); do
    mirror_group_enable "${primary_cluster}" "${pool}/${group_prefix}-a${loop_instance}"
  done
  for loop_instance in $(seq 0 $(("${group_b_count}"-1))); do
    mirror_group_enable "${primary_cluster}" "${pool}/${group_prefix}-b${loop_instance}"
  done

  # check that every group appears on the secondary
  for loop_instance in $(seq 0 $(("${group_a_count}"-1))); do
    wait_for_group_present "${secondary_cluster}" "${pool}" "${group_prefix}-a${loop_instance}" "${group_a_image_count}"
  done
  for loop_instance in $(seq 0 $(("${group_b_count}"-1))); do
    wait_for_group_present "${secondary_cluster}" "${pool}" "${group_prefix}-b${loop_instance}" "${group_b_image_count}"
  done

  # export RBD_MIRROR_INSTANCES=X and rerun the test to check assignment
  # image size appears not to influence the distribution of group replayers
  # number of images in a group does influence the distribution
  # FUTURE - implement some checking on the assignment rather than just printing it
  #        - also maybe change image count in groups and check rebalancing
  local group_arr
  local image_arr
  for instance in $(seq 0 "${LAST_MIRROR_INSTANCE}"); do
    local result
    query_replayer_assignment "${secondary_cluster}" "${instance}" result
    group_arr+=("${result[0]}")
    image_arr+=("${result[1]}")
    group_count_arr+=("${result[2]}")
    image_count_arr+=("${result[3]}")
  done
  for instance in $(seq 0 "${LAST_MIRROR_INSTANCE}"); do
      echo -e "${RED}MIRROR DAEMON INSTANCE:${instance}${NO_COLOUR}";
      echo -e "${RED}GROUP_REPLAYERS:${group_count_arr[$instance]}${NO_COLOUR}";
      echo -e "${RED}${group_arr[$instance]}${NO_COLOUR}";
      echo -e "${RED}IMAGE_REPLAYERS:${image_count_arr[$instance]}${NO_COLOUR}";
      echo -e "${RED}${image_arr[$instance]}${NO_COLOUR}";
  done  

  # check that every group and image are in the correct state on the secondary
  for loop_instance in $(seq 0 $(("${group_a_count}"-1))); do
    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group_prefix}-a${loop_instance}" "${group_a_image_count}"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group_prefix}-a${loop_instance}" 'up+replaying' "${group_a_image_count}"

    if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
      wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group_prefix}-a${loop_instance}" 'down+unknown' 0
    fi
  done  
  for loop_instance in $(seq 0 $(("${group_b_count}"-1))); do
    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group_prefix}-b${loop_instance}" "${group_b_image_count}"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group_prefix}-b${loop_instance}" 'up+replaying' "${group_b_image_count}"

    if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
      wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group_prefix}-b${loop_instance}" 'down+unknown' 0
    fi
  done  

  local io_count=10240
  local io_size=4096
  local group_to_mirror='-a0'

  # write to every image in one a group, mirror group and compare images
  for loop_instance in $(seq 0 $(("${group_a_image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${group_to_mirror}-${loop_instance}" "${io_count}" "${io_size}"
  done

  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group_prefix}${group_to_mirror}"

  for loop_instance in $(seq 0 $(("${group_a_image_count}"-1))); do
    compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}${group_to_mirror}-${loop_instance}"
  done

  group_to_mirror='-b0'

  # write to every image in one b group, mirror group and compare images
  for loop_instance in $(seq 0 $(("${group_b_image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${group_to_mirror}-${loop_instance}" "${io_count}" "${io_size}"
  done

  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group_prefix}${group_to_mirror}"

  for loop_instance in $(seq 0 $(("${group_b_image_count}"-1))); do
    compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}${group_to_mirror}-${loop_instance}"
  done

  # write to one image in every group, mirror groups and compare images
  for loop_instance in $(seq 0 $(("${group_a_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}-a${loop_instance}-0" "${io_count}" "${io_size}"
  done
  for loop_instance in $(seq 0 $(("${group_b_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}-b${loop_instance}-0" "${io_count}" "${io_size}"
  done

  for loop_instance in $(seq 0 $(("${group_a_count}"-1))); do
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group_prefix}-a${loop_instance}" 
  done
  for loop_instance in $(seq 0 $(("${group_b_count}"-1))); do
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group_prefix}-b${loop_instance}" 
  done

  for group_instance in $(seq 0 $(("${group_a_count}"-1))); do
    for loop_instance in $(seq 0 $(("${group_a_image_count}"-1))); do
      compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}-a${group_instance}-${loop_instance}"
    done
  done
  for group_instance in $(seq 0 $(("${group_b_count}"-1))); do
    for loop_instance in $(seq 0 $(("${group_b_image_count}"-1))); do
      compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}-b${group_instance}-${loop_instance}"
    done
  done

  # write to every image in every group, mirror groups and compare images
  for group_instance in $(seq 0 $(("${group_a_count}"-1))); do
    for loop_instance in $(seq 0 $(("${group_a_image_count}"-1))); do
      write_image "${primary_cluster}" "${pool}" "${image_prefix}-a${group_instance}-${loop_instance}" "${io_count}" "${io_size}"
    done
  done
  for group_instance in $(seq 0 $(("${group_b_count}"-1))); do
    for loop_instance in $(seq 0 $(("${group_b_image_count}"-1))); do
      write_image "${primary_cluster}" "${pool}" "${image_prefix}-b${group_instance}-${loop_instance}" "${io_count}" "${io_size}"
    done
  done

  for loop_instance in $(seq 0 $(("${group_a_count}"-1))); do
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group_prefix}-a${loop_instance}" 
  done
  for loop_instance in $(seq 0 $(("${group_b_count}"-1))); do
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group_prefix}-b${loop_instance}" 
  done

  for group_instance in $(seq 0 $(("${group_a_count}"-1))); do
    for loop_instance in $(seq 0 $(("${group_a_image_count}"-1))); do
      compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}-a${group_instance}-${loop_instance}"
    done
  done
  for group_instance in $(seq 0 $(("${group_b_count}"-1))); do
    for loop_instance in $(seq 0 $(("${group_b_image_count}"-1))); do
      compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}-b${group_instance}-${loop_instance}"
    done
  done

  # disable and remove all groups
  for loop_instance in $(seq 0 $(("${group_a_count}"-1))); do
    mirror_group_disable "${primary_cluster}" "${pool}/${group_prefix}-a${loop_instance}"
    group_remove "${primary_cluster}" "${pool}/${group_prefix}-a${loop_instance}"
  done
  for loop_instance in $(seq 0 $(("${group_b_count}"-1))); do
    mirror_group_disable "${primary_cluster}" "${pool}/${group_prefix}-b${loop_instance}"
    group_remove "${primary_cluster}" "${pool}/${group_prefix}-b${loop_instance}"
  done

  # check all groups have been deleted and remove images
  for loop_instance in $(seq 0 $(("${group_a_count}"-1))); do
    wait_for_group_not_present "${primary_cluster}" "${pool}" "${group_prefix}-a${loop_instance}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group_prefix}-a${loop_instance}"
    images_remove "${primary_cluster}" "${pool}/${image_prefix}-a${loop_instance}-" "${group_a_image_count}"
  done
  for loop_instance in $(seq 0 $(("${group_b_count}"-1))); do
    wait_for_group_not_present "${primary_cluster}" "${pool}" "${group_prefix}-b${loop_instance}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group_prefix}-b${loop_instance}"
    images_remove "${primary_cluster}" "${pool}/${image_prefix}-b${loop_instance}-" "${group_b_image_count}"
  done
}

declare -a test_prune_snapshot_after_group_move_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" false)
declare -a test_prune_snapshot_after_group_move_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" true)
test_prune_snapshot_after_group_move_scenarios=2

# Test sequence:
# 1. Create grp1 with two images and an empty grp2 on the primary, sync both.
# 2. Gate the moved image's old snapshot pruning on the secondary.
# 3. Detach on the primary and complete the DETACH snapshot on the secondary.
# 4. Keep the image in secondary grp1 while old snapshot references remain.
#    Scenario 2 also kills and restarts the secondary daemon during this wait.
# 5. Attach to primary grp2, secondary grp2 must wait for grp1's cleanup.
# 6. Release pruning, wait for membership to move, then compare image data.
# Expected: grp1 retains cleanup ownership until all its references are gone.
#   grp2 then syncs without forwarding snapshot removal to another owner.
test_prune_snapshot_after_group_move()
{
  skip_without_dynamic_groups "${FUNCNAME[0]}" && return 0
  if [ -n "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    echo "Skipping ${FUNCNAME[0]}: requires a daemon started with the test gate"
    return 0
  fi

  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local restart_secondary=$1 ; shift
  local old_group=prune-group1 new_group=prune-group2
  local moved_image=prune-moved keeper_image=prune-keeper
  local image_id old_snap_id image
  local -x RBD_MIRROR_TEST_GROUP_SNAPSHOT_PRUNE_FILE="${TEMPDIR}/group-snapshot-prune-gate"

  # Restart the secondary so only this test's daemon inherits the gate path.
  stop_mirrors "${secondary_cluster}"
  rm -f "${RBD_MIRROR_TEST_GROUP_SNAPSHOT_PRUNE_FILE}"
  start_mirrors "${secondary_cluster}"
  start_mirrors "${primary_cluster}"
  group_create "${primary_cluster}" "${pool}/${old_group}"
  group_create "${primary_cluster}" "${pool}/${new_group}"
  for image in "${keeper_image}" "${moved_image}"; do
    image_create "${primary_cluster}" "${pool}/${image}" 32M
    write_image "${primary_cluster}" "${pool}" "${image}" 8 4096
    group_image_add "${primary_cluster}" "${pool}/${old_group}" "${pool}/${image}"
  done
  mirror_group_enable "${primary_cluster}" "${pool}/${old_group}"
  mirror_group_enable "${primary_cluster}" "${pool}/${new_group}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${old_group}" "${secondary_cluster}" "${pool}/${old_group}"
  get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}/${old_group}" old_snap_id
  get_image_id2 "${secondary_cluster}" "${pool}/${moved_image}" image_id
  printf '%s\n' "${image_id}" > "${RBD_MIRROR_TEST_GROUP_SNAPSHOT_PRUNE_FILE}"

  group_image_remove "${primary_cluster}" "${pool}/${old_group}" "${pool}/${moved_image}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${old_group}" "${secondary_cluster}" "${pool}/${old_group}"
  test_group_present "${secondary_cluster}" "${pool}" "${old_group}" 1 2
  if [ "${restart_secondary}" = true ]; then
    stop_mirrors "${secondary_cluster}" -9
    start_mirrors "${secondary_cluster}"
    wait_for_group_replay_started "${secondary_cluster}" "${pool}/${old_group}" 2
    test_group_present "${secondary_cluster}" "${pool}" "${old_group}" 1 2
    test_group_snap_present "${secondary_cluster}" "${pool}/${old_group}" "${old_snap_id}" 1
  fi
  mirror_group_snapshot "${primary_cluster}" "${pool}/${old_group}"
  wait_for_group_image_add "${primary_cluster}" "${pool}/${new_group}" "${pool}/${moved_image}"
  # The secondary's old group keeps the image until its snapshots are pruned.
  # The new group's replayer waits for the old group to release the image.
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${new_group}" 'up+error' "" "waiting for another group to release an image"
  test_group_present "${secondary_cluster}" "${pool}" "${old_group}" 1 2
  test_group_present "${secondary_cluster}" "${pool}" "${new_group}" 1 0
  test_group_snap_present "${secondary_cluster}" "${pool}/${old_group}" "${old_snap_id}" 1
  rm "${RBD_MIRROR_TEST_GROUP_SNAPSHOT_PRUNE_FILE}"
  wait_for_group_snap_not_present "${secondary_cluster}" "${pool}/${old_group}" "${old_snap_id}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${old_group}" 1
  wait_for_group_present "${secondary_cluster}" "${pool}" "${new_group}" 1
  wait_for_group_synced "${primary_cluster}" "${pool}/${new_group}" "${secondary_cluster}" "${pool}/${new_group}"
  compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${moved_image}"

  for image in "${old_group}" "${new_group}"; do
    mirror_group_disable "${primary_cluster}" "${pool}/${image}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${image}"
    group_remove "${primary_cluster}" "${pool}/${image}"
  done
  image_remove "${primary_cluster}" "${pool}/${keeper_image}"
  image_remove "${primary_cluster}" "${pool}/${moved_image}"
  wait_for_no_keys "${primary_cluster}"
  wait_for_no_keys "${secondary_cluster}"
  stop_mirrors "${primary_cluster}"
  stop_mirrors "${secondary_cluster}"
}

# mirror a group then remove an image from that group and add to a different mirrored group.
declare -a test_image_move_group_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 5)
declare -a test_image_move_group_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 5)

# Scenario 1: static mode. Scenario 2: dynamic mode.
test_image_move_group_1_group_mode=1
test_image_move_group_2_group_mode=2
test_image_move_group_scenarios=2

# Test sequence:
# 1. Mirror the source group. In dynamic mode, also mirror destination groups.
# 2. Move images between groups, including while the secondary is stopped.
#   Static mode disables and re-enables group mirroring around the moves.
#   Dynamic mode retries attach after the old mirror snapshots are removed.
# Expected: Each image has one group owner and the secondary reaches the
#   expected membership.
test_image_move_group()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  local group0=test-group0
  local group1=test-group1
  local group2=test-group2

  group_create "${primary_cluster}" "${pool}/${group0}"
  group_create "${primary_cluster}" "${pool}/${group1}"
  if dynamic_groups_enabled; then
    group_create "${primary_cluster}" "${pool}/${group2}"
    mirror_group_enable "${primary_cluster}" "${pool}/${group1}"
    mirror_group_enable "${primary_cluster}" "${pool}/${group2}"
  fi
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"

  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'down+unknown' 0
  fi

  local io_count=10240
  local io_size=4096

  # write to every image in the group, mirror group
  for loop_instance in $(seq 0 $(("${image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${loop_instance}" "${io_count}" "${io_size}"
  done
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group0}"

  # remove an image from the group and add to a different group
  if dynamic_groups_enabled; then
    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}4" 
  else
    mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"
    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}4" 
    mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  fi

  if dynamic_groups_enabled; then
    wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
    wait_for_group_image_add "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix}4"
  else
    group_image_add "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix}4"
  fi
  if ! dynamic_groups_enabled; then
    mirror_group_enable "${primary_cluster}" "${pool}/${group1}"
  fi
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group1}" 1

  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group1}" 1
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group1}" 'up+replaying' 1
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" $(("${image_count}"-1))
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' $(("${image_count}"-1))

  # remove another image from group0 - add to group 1 (add to a group that is already mirror enabled)
  if dynamic_groups_enabled; then
    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}2" 
    wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
    wait_for_group_image_add "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix}2"
  else
    mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
    mirror_group_disable "${primary_cluster}" "${pool}/${group1}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group1}"
    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}2" 
    mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
    group_image_add "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix}2"
    mirror_group_enable "${primary_cluster}" "${pool}/${group1}"
  fi

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group1}" 2
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group1}" 2
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group1}" 'up+replaying' 2
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" $(("${image_count}"-2))
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' $(("${image_count}"-2))

  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group1}" "${secondary_cluster}" "${pool}/${group1}"
  echo "stopping daemon"
  stop_mirrors "${secondary_cluster}"

  # remove another image from group0 - add to group 1 (add to a group that is already mirror enabled) with the mirror daemon stopped
  if dynamic_groups_enabled; then
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}0" 
    expect_failure "cannot attach image with existing mirror group snapshots from another group" rbd --cluster="${primary_cluster}" group image add "${pool}/${group1}" "${pool}/${image_prefix}0"
  else
    mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
    mirror_group_disable "${primary_cluster}" "${pool}/${group1}"
    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}0" 
    group_image_add "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix}0"
    mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
    mirror_group_enable "${primary_cluster}" "${pool}/${group1}"
  fi

  echo "starting daemon"
  start_mirrors "${secondary_cluster}"

  if dynamic_groups_enabled; then
    wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
    wait_for_group_image_add "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix}0"
  fi
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group1}" 3
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group1}" 3
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group1}" 'up+replaying' 3
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" $(("${image_count}"-3))
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' $(("${image_count}"-3))

  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group1}" "${secondary_cluster}" "${pool}/${group1}"
  echo "stopping daemon"
  stop_mirrors "${secondary_cluster}"

  # Check each move is blocked while the old group's snapshot needs syncing.
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
  
  if dynamic_groups_enabled; then
    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}1" 
    expect_failure "cannot attach image with existing mirror group snapshots from another group" rbd --cluster="${primary_cluster}" group image add "${pool}/${group1}" "${pool}/${image_prefix}1"
  else
    mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
    mirror_group_disable "${primary_cluster}" "${pool}/${group1}"
    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}1" 
    group_image_add "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix}1"
    mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
    mirror_group_enable "${primary_cluster}" "${pool}/${group1}"
  fi

  echo "starting daemon"
  start_mirrors "${secondary_cluster}"

  if dynamic_groups_enabled; then
    wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
    wait_for_group_image_add "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix}1"
    wait_for_group_synced "${primary_cluster}" "${pool}/${group1}" "${secondary_cluster}" "${pool}/${group1}"
    stop_mirrors "${secondary_cluster}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group1}"
    group_image_remove "${primary_cluster}" "${pool}/${group1}" "${pool}/${image_prefix}1"
    expect_failure "cannot attach image with existing mirror group snapshots from another group" rbd --cluster="${primary_cluster}" group image add "${pool}/${group2}" "${pool}/${image_prefix}1"
    start_mirrors "${secondary_cluster}"
    wait_for_group_synced "${primary_cluster}" "${pool}/${group1}" "${secondary_cluster}" "${pool}/${group1}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group1}"
    wait_for_group_image_add "${primary_cluster}" "${pool}/${group2}" "${pool}/${image_prefix}1"
  fi
  local group1_image_count=4
  if dynamic_groups_enabled; then
    group1_image_count=3
  fi
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group1}" "${group1_image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}/${group1}" "${group1_image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group1}" 'up+replaying' "${group1_image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" $(("${image_count}"-4))
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' $(("${image_count}"-4))

  if dynamic_groups_enabled; then
    wait_for_group_present "${secondary_cluster}" "${pool}" "${group2}" 1
    wait_for_group_replay_started "${secondary_cluster}" "${pool}/${group2}" 1
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group2}" 'up+replaying' 1
  fi

  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  mirror_group_disable "${primary_cluster}" "${pool}/${group1}"
  group_remove "${primary_cluster}" "${pool}/${group1}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group1}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group1}"

  if dynamic_groups_enabled; then
    mirror_group_disable "${primary_cluster}" "${pool}/${group2}"
    group_remove "${primary_cluster}" "${pool}/${group2}"
    wait_for_group_not_present "${primary_cluster}" "${pool}" "${group2}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group2}"
  fi

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
}

# test force promote scenarios
declare -a test_force_promote_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'image_add' 5)
declare -a test_force_promote_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'image_remove' 5)
declare -a test_force_promote_3=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'no_change' 5)
declare -a test_force_promote_4=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'image_expand' 5)
declare -a test_force_promote_5=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'image_shrink' 5)
declare -a test_force_promote_6=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'image_rename' 5)
declare -a test_force_promote_7=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'no_change_primary_up' 5)

# The image rename scenario remains disabled for an unrelated failure.
test_force_promote_scenarios='1 2 3 4 5 7'

# Test sequence:
# 1. Sync a group and save a complete rollback point.
# 2. Change data or membership, interrupt replay, force-promote the secondary,
#   and resync the old primary.
# 3. For image_remove, verify resync preserves the standalone primary and
#   clears old group references. Disable and remove that image, then retry.
# Expected: Rollback restores saved data and membership. Resync reports the
#   standalone conflict and completes after the user removes that copy.
test_force_promote()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local scenario=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  if ! dynamic_groups_enabled &&
      { [ "${scenario}" = 'image_add' ] ||
        [ "${scenario}" = 'image_remove' ]; }; then
    testlog "SKIP:test_force_promote ${scenario} requires dynamic groups"
    return 0
  fi

  local group0=test-group0
  local snap0='snap_0'
  local snap1='snap_1'

  if [ "${scenario}" = 'no_change_primary_up' ]; then
    start_mirrors "${primary_cluster}"
  fi

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" $(("${image_count}"-1))
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" $(("${image_count}"-1))
  create_snapshot "${primary_cluster}" "${pool}" "${image_prefix}0" "${snap0}"
  compare_image_with_snapshot "${primary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"

  big_image=test-image-big
  image_create "${primary_cluster}" "${pool}/${big_image}" 4G
  write_image "${primary_cluster}" "${pool}" "${big_image}" 1024 4096
  group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${big_image}"
  create_snapshot "${primary_cluster}" "${pool}" "${big_image}" "${snap0}"
  compare_image_with_snapshot "${primary_cluster}" "${pool}/${big_image}" "${primary_cluster}" "${pool}/${big_image}@${snap0}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"

  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    if [ "${scenario}" = 'no_change_primary_up' ]; then
      wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' "${image_count}"
    else
      wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'down+unknown' 0
    fi
  fi

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"
  compare_image_with_snapshot "${secondary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"
  compare_image_with_snapshot "${secondary_cluster}" "${pool}/${big_image}" "${primary_cluster}" "${pool}/${big_image}@${snap0}"

  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  create_snapshot "${primary_cluster}" "${pool}" "${image_prefix}0" "${snap1}"

  # make some changes to the big image so that the next sync will take a long time
  write_image "${primary_cluster}" "${pool}" "${big_image}" 1024 4194304
  create_snapshot "${primary_cluster}" "${pool}" "${big_image}" "${snap1}"

  local global_id
  local image_size
  local test_image_size
  if [ "${scenario}" = 'image_add' ]; then
    new_image=test-image-new
    image_create "${primary_cluster}" "${pool}/${new_image}" 
    enable_mirror "${primary_cluster}" "${pool}" "${new_image}" snapshot
    wait_for_image_replay_started "${secondary_cluster}" "${pool}" "${new_image}"
    wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${new_image}"
    get_image_mirroring_global_id "${primary_cluster}" "${pool}/${new_image}" global_id
    group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${new_image}"
    test_image_with_global_id_present "${primary_cluster}" "${pool}" "${new_image}" "${global_id}"
    test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${new_image}" "${global_id}"
  elif [ "${scenario}" = 'image_remove' ]; then
    get_image_mirroring_global_id "${primary_cluster}" "${pool}/${image_prefix}0" global_id
    test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${image_prefix}0" "${global_id}"
    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}0"
    test_image_with_global_id_present "${primary_cluster}" "${pool}" "${image_prefix}0" "${global_id}"
  elif [ "${scenario}" = 'image_rename' ]; then
    get_image_mirroring_global_id "${primary_cluster}" "${pool}/${image_prefix}0" global_id
    image_rename "${primary_cluster}" "${pool}/${image_prefix}0" "${pool}/${image_prefix}_renamed_0"
    test_image_with_global_id_present "${primary_cluster}" "${pool}" "${image_prefix}_renamed_0" "${global_id}"
    test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${image_prefix}0" "${global_id}"
    test_image_with_global_id_not_present "${secondary_cluster}" "${pool}" "${image_prefix}_renamed_0" "${global_id}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
  elif [ "${scenario}" = 'image_expand' ]; then
    get_image_size "${primary_cluster}" "${pool}/${image_prefix}2" image_size
    image_resize "${primary_cluster}" "${pool}/${image_prefix}2" $((("${image_size}"/1024/1024)+4))
    test_image_size_matches "${primary_cluster}" "${pool}/${image_prefix}2" $(("${image_size}"+4*1024*1024))
    test_image_size_matches "${secondary_cluster}" "${pool}/${image_prefix}2" "${image_size}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
  elif [ "${scenario}" = 'image_shrink' ]; then
    get_image_size "${primary_cluster}" "${pool}/${image_prefix}3" image_size
    image_resize "${primary_cluster}" "${pool}/${image_prefix}3" $((("${image_size}"/1024/1024)-4)) '--allow-shrink'
    test_image_size_matches "${primary_cluster}" "${pool}/${image_prefix}3" $(("${image_size}"-4*1024*1024))
    test_image_size_matches "${secondary_cluster}" "${pool}/${image_prefix}3" "${image_size}"
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
  elif [ "${scenario}" = 'no_change' ] || [ "${scenario}" = 'no_change_primary_up' ]; then
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
  fi

  local group_snap_id
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" group_snap_id
  echo "id = ${group_snap_id}"
  wait_for_test_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}" 1

  if [ "${scenario}" = 'image_add' ]; then
    wait_for_image_present "${secondary_cluster}" "${pool}" "${new_image}" 'present' 
    test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${new_image}" "${global_id}"
  elif [ "${scenario}" = 'image_remove' ]; then
    wait_for_image_present "${secondary_cluster}" "${pool}" "${image_prefix}0" 'present'
    test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${image_prefix}0" "${global_id}"
    # Bootstrap can remove the member before this snapshot finishes syncing.
    # Keep the snapshot incomplete so force promotion must restore that member.
  elif [ "${scenario}" = 'image_rename' ]; then
    wait_for_image_present "${secondary_cluster}" "${pool}" "${image_prefix}_renamed_0" 'present' 
    test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${image_prefix}_renamed_0" "${global_id}"
  elif [ "${scenario}" = 'image_expand' ]; then
    wait_for_image_size_matches "${secondary_cluster}" "${pool}/${image_prefix}2" $(("${image_size}"+4*1024*1024))
  elif [ "${scenario}" = 'image_shrink' ]; then
    wait_for_image_size_matches "${secondary_cluster}" "${pool}/${image_prefix}3" $(("${image_size}"-4*1024*1024))
  elif [ "${scenario}" = 'no_change' ] || [ "${scenario}" = 'no_change_primary_up' ]; then
    # ensure that a small image has completed its sync
    local snap_id
    get_newest_mirror_snapshot_id_on_primary "${primary_cluster}" "${pool}/${image_prefix}0" snap_id
    wait_for_snap_id_present "${secondary_cluster}" "${pool}/${image_prefix}0" "${snap_id}"
    wait_for_snapshot_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image_prefix}0" "${snap_id}"
  fi


  # stop the daemon to prevent further syncing of snapshots
  stop_mirrors "${secondary_cluster}" '-9'

  # check that latest snap is incomplete
  test_group_snap_sync_incomplete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}" 

  if [ "${scenario}" = 'no_change' ] || [ "${scenario}" = 'no_change_primary_up' ]; then
    # if we waited for a small image to complete its sync then the big image should still be mid-sync
    # if we didn't wait for the small image to sync then its possible that the big image hasn't even started syncing the latest image yet
    local big_image_snap_id
    get_newest_mirror_snapshot_id_on_primary "${primary_cluster}" "${pool}/${big_image}" big_image_snap_id
    test_snap_complete "${secondary_cluster}" "${pool}/${big_image}" "${big_image_snap_id}" 'false' || fail "big image is synced"
  fi

  # force promote the group on the secondary - should rollback to the last complete snapshot
  local old_primary_cluster
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" '--force'

  old_primary_cluster="${primary_cluster}"
  primary_cluster="${secondary_cluster}"

  mirror_group_demote "${old_primary_cluster}" "${pool}/${group0}"

  secondary_cluster="${old_primary_cluster}"

  # check that we rolled back to snap0 state
  compare_image_with_snapshot "${primary_cluster}" "${pool}/${image_prefix}0" "${secondary_cluster}" "${pool}/${image_prefix}0@${snap0}"
  compare_image_with_snapshot "${primary_cluster}" "${pool}/${big_image}" "${secondary_cluster}" "${pool}/${big_image}@${snap0}"

  # Check that the rollback reverted the state 
  if [ "${scenario}" = 'image_add' ]; then
    # Rollback detaches the image and preserves its standalone mirroring state.
    test_image_with_global_id_present "${primary_cluster}" "${pool}" "${new_image}" "${global_id}"
    test_group_present "${primary_cluster}" "${pool}" "${group0}" 1 "${image_count}"
  elif [ "${scenario}" = 'image_remove' ]; then
    test_image_with_global_id_present "${primary_cluster}" "${pool}" "${image_prefix}0" "${global_id}"
    test_group_present "${primary_cluster}" "${pool}" "${group0}" 1 "${image_count}"
  elif [ "${scenario}" = 'image_rename' ]; then
    # check that the image is back with the original name
    test_image_with_global_id_not_present "${primary_cluster}" "${pool}" "${image_prefix}_renamed_0" "${global_id}"
    test_image_with_global_id_present "${primary_cluster}" "${pool}" "${image_prefix}0" "${global_id}"
  elif [ "${scenario}" = 'image_expand' ]; then
    test_image_size_matches "${primary_cluster}" "${pool}/${image_prefix}2" "${image_size}" || fail "size mismatch"
  elif [ "${scenario}" = 'image_shrink' ]; then
    test_image_size_matches "${primary_cluster}" "${pool}/${image_prefix}3" "${image_size}" || fail "size mismatch"
  fi

  local group_id_before
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before

  local detached_image_id
  if [ "${scenario}" = 'image_remove' ]; then
    detached_image_id=$(get_image_id "${secondary_cluster}" "${pool}" "${image_prefix}0")
    create_snapshot "${secondary_cluster}" "${pool}" "${image_prefix}0" resync-conflict
    expect_failure 'this image still have pending mirror peers' rbd --cluster "${secondary_cluster}" mirror image disable "${pool}/${image_prefix}0"
  fi

  mirror_group_resync "${secondary_cluster}" "${pool}/${group0}"

  if [ "${scenario}" != 'no_change_primary_up' ]; then
    start_mirrors "${secondary_cluster}"
    sleep 5
  fi  

  if [ "${scenario}" = 'image_remove' ]; then
    # Clear old group references, but preserve the standalone image and
    # report the conflict until the user explicitly removes that copy.
    local remaining_group_snaps
    for s in 0.1 1 2 4 8 8 8 16; do
      sleep "${s}"
      count_mirror_group_snaps "${secondary_cluster}" "${pool}/${group0}" remaining_group_snaps
      test "${remaining_group_snaps}" = 0 && break
    done
    test "${remaining_group_snaps}" = 0 || fail "resync did not clear old group snapshots"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group0}" 'up+error' 0 'split-brain'
    test "$(get_image_id "${secondary_cluster}" "${pool}" "${image_prefix}0")" = "${detached_image_id}" || fail "resync replaced the standalone image"
    test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${image_prefix}0" "${global_id}"
    test_group_present "${secondary_cluster}" "${pool}" "${group0}" 1 "$((image_count - 1))"
    compare_image_with_snapshot "${secondary_cluster}" "${pool}/${image_prefix}0" "${secondary_cluster}" "${pool}/${image_prefix}0@resync-conflict"
    run_cmd "rbd --cluster ${secondary_cluster} info ${pool}/${image_prefix}0 --format xml"
    test "$(xmlstarlet sel -t -v '//mirroring/state' "${CMD_STDOUT}")" = enabled || fail "resync disabled standalone mirroring"
    test "$(xmlstarlet sel -t -v '//mirroring/primary' "${CMD_STDOUT}")" = true || fail "resync demoted the standalone image"

    # Pause automatic retries while the user removes the conflicting copy.
    stop_mirrors "${secondary_cluster}"
    mirror_image_disable "${secondary_cluster}" "${pool}/${image_prefix}0"
    image_remove "${secondary_cluster}" "${pool}/${image_prefix}0"
    mirror_group_resync "${secondary_cluster}" "${pool}/${group0}"
    start_mirrors "${secondary_cluster}"
  fi

  wait_for_group_id_changed "${secondary_cluster}" "${pool}/${group0}" "${group_id_before}"

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}/${group0}"

  compare_image_with_snapshot "${secondary_cluster}" "${pool}/${image_prefix}0" "${secondary_cluster}" "${pool}/${image_prefix}0@${snap0}"
  compare_image_with_snapshot "${secondary_cluster}" "${pool}/${big_image}" "${secondary_cluster}" "${pool}/${big_image}@${snap0}"

  # Check that snapshots work on the new primary
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}" group_snap_id
  wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"
  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"

  # tidy up
  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"

  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  if [ "${scenario}" = 'image_add' ]; then
    mirror_image_disable "${primary_cluster}" "${pool}/${new_image}" --force
    wait_for_image_present "${secondary_cluster}" "${pool}" "${new_image}" 'deleted'
    image_remove "${primary_cluster}" "${pool}/${new_image}"
  fi

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" $(("${image_count}"-1))
  image_remove "${primary_cluster}" "${pool}/${big_image}"

  # Note: we altered primary and secondary cluster, so reset and restart daemon
  old_primary_cluster="${primary_cluster}"
  primary_cluster="${secondary_cluster}"
  secondary_cluster="${old_primary_cluster}"
  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"
}

declare -a test_mirror_group_snapshot_unlink_peer_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 3 '')

test_mirror_group_snapshot_unlink_peer_scenarios=1

# Test sequence:
# 1. Sync group snapshots and check their image snapshot references.
# 2. Unlink a peer, then detach a member and advance replay and snapshot
#   cleanup. Disable the former member without --force after its references clear.
# Expected: Peer removal reaches the image snapshots, old snapshots from
#   former members are pruned, and normal mirror disable succeeds.
test_mirror_group_snapshot_unlink_peer()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  local group0=test-group-unlink
  start_mirrors "${primary_cluster}"

  local mirror_peer_uuid
  get_remote_peer_uuid "${primary_cluster}" "${pool}" "${secondary_cluster}" mirror_peer_uuid
  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  for ((i = 0; i < image_count; i++)); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}${i}" 10 4096
  done
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  local group_snap_id group_id_before secondary_group_snap_id
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" group_snap_id
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' "${image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group0}"
  wait_for_group_snapshot_peer_uuid_removed "${primary_cluster}" "${pool}/${group0}" "${group_snap_id}" "${mirror_peer_uuid}"
  test_group_image_snapshots_peer_uuid_removed "${primary_cluster}" "${pool}/${group0}" "${group_snap_id}" "${mirror_peer_uuid}"
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before
  mirror_group_resync "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_id_changed "${secondary_cluster}" "${pool}/${group0}" "${group_id_before}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}/${group0}"
  get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}/${group0}" secondary_group_snap_id
  local count
  count_mirror_group_snaps "${secondary_cluster}" "${pool}"/"${group0}" count
  test "${count}" -eq 1 || { fail "mirror snap count = ${count}"; return 1; }
  for ((i = 0; i < image_count; i++)); do
    # verify that there are no orphan image snapshots present without a associated group snapshot
    test "$(count_mirror_snaps ${secondary_cluster} ${pool} ${image_prefix}${i})" -eq 1
    assert_image_snap_present_in_group_snap "${secondary_cluster}" "${pool}" "${group0}" "${image_prefix}${i}" "${secondary_group_snap_id}"
  done

  if dynamic_groups_enabled; then
    local former_image="${image_prefix}$((image_count - 1))"
    local former_group_snap_id former_image_snap_id detach_group_snap_id
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group0}"
    get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" former_group_snap_id
    get_image_snapshot_with_group_snap_info "${primary_cluster}" "${pool}" "${former_image}" "${former_group_snap_id}" former_image_snap_id || fail "group snapshot ${former_group_snap_id} is not linked to ${former_image}"

    group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${former_image}"
    get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" detach_group_snap_id
    wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${detach_group_snap_id}"
    wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group0}" "${detach_group_snap_id}"

    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group0}"
    wait_for_group_snap_not_present "${primary_cluster}" "${pool}/${group0}" "${former_group_snap_id}"
    wait_for_snap_not_present "${primary_cluster}" "${pool}" "${former_image}" "${former_image_snap_id}" || fail "snapshot ${former_image_snap_id} from former member ${former_image} was not removed"
  fi

  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"
  if dynamic_groups_enabled; then
    mirror_image_disable "${primary_cluster}" "${pool}/${former_image}"
  fi
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
}

declare -a test_force_promote_delete_group_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 5 '')
declare -a test_force_promote_delete_group_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 5 'disable_reenable_primary')

test_force_promote_delete_group_scenarios=2

# Test sequence:
# 1. Sync a group and force-promote the secondary.
# 2. Disable, change, and delete the promoted group; restart replay using the
#   selected recovery scenario.
# 3. Disable and remove the remaining primary group with normal cleanup.
# Expected: The original primary restores the secondary group and replay can
#   resume before final cleanup.
test_force_promote_delete_group()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift
  local scenario=$1 ; shift

  local group0=test-group0

  start_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' "${image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  # force promote the group on the secondary 
  # disable mirror daemon here - see slack thread https://ibm-systems-storage.slack.com/archives/C07J9Q2E268/p1739856204809159
  stop_mirrors "${secondary_cluster}" '-9'
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" '--force'
  start_mirrors "${secondary_cluster}"
  wait_for_group_replay_stopped "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_replay_stopped "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group0}" 'up+stopped' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group0}" 'up+stopped' "${image_count}"

  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"

  mirror_group_disable "${secondary_cluster}" "${pool}/${group0}"

  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"

  # group still exists on original primary
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group0}" 'up+stopped' "${image_count}"

  group_image_remove "${secondary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}0"

  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" $(("${image_count}"-1))
  test_fields_in_group_info "${primary_cluster}" "${pool}/${group0}" 'snapshot' 'enabled' 'true'
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group0}" 'up+stopped' "${image_count}"

  mirror_group_enable "${secondary_cluster}" "${pool}/${group0}"
  test_fields_in_group_info "${primary_cluster}" "${pool}/${group0}" 'snapshot' 'enabled' 'true'
  test_fields_in_group_info "${secondary_cluster}" "${pool}/${group0}" 'snapshot' 'enabled' 'true'

  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group0}" 'up+stopped' "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group0}" 'up+stopped' $(("${image_count}"-1))

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" $(("${image_count}"-1))
  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" "${image_count}"

  group_remove "${secondary_cluster}" "${pool}/${group0}"
  images_remove "${secondary_cluster}" "${pool}/${image_prefix}" "${image_count}"

  if [ "${scenario}" = 'disable_reenable_primary' ]; then
    # disable and re-enable on original primary
    mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
    mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  fi

  # confirm that group is mirrored back to secondary
  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" "${image_count}"
  # TODO: Both scenarios 1 and 2 fail in the below step sometimes when the
  # primary group does not get fully mirrored to the secondary.
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' "${image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  # tidy up
  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"

  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"

  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
}

declare -a test_force_promote_before_initial_sync_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 5)

test_force_promote_before_initial_sync_scenarios=1

test_force_promote_before_initial_sync()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  local group0=test-group0

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" $(("${image_count}"-1))
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" $(("${image_count}"-1))

  big_image=test-image-big
  local sync_incomplete=false

  multiplier=1
  while [ "${sync_incomplete}" = false ]; do
    image_size=$((multiplier*1024))
    io_count=$((multiplier*256))

    image_create "${primary_cluster}" "${pool}/${big_image}" "${image_size}M"
    # make some changes to the big image so that the sync will take a long time count,size 
    # io-total = count*size 1K, 4M (1024, 4M writes)
    write_image "${primary_cluster}" "${pool}" "${big_image}" "${io_count}" 4194304
    group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${big_image}"

    mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
    wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
    local group_snap_id
    get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" group_snap_id
    wait_for_test_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}" 1

    # stop the daemon to prevent further syncing of snapshots
    stop_mirrors "${secondary_cluster}" '-9'

    # see if the latest snap is incomplete
    test_group_snap_sync_incomplete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}" && sync_incomplete=true

    # If the sync for the last snapshot is already complete then we need to repeat with a larger image and write more data.
    # Disable mirroring, delete the image and go round the loop again
    if [ "${sync_incomplete}" = false ]; then
      start_mirrors "${secondary_cluster}"
      # wait for daemon to restart
      wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
      mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
      group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${big_image}"
      image_remove "${primary_cluster}" "${pool}/${big_image}"
      wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

      multiplier=$((multiplier*2))
    fi

  done

  # force promote the group on the secondary - this should fail with a sensible error message
  expect_failure "cannot rollback, no complete mirror group snapshot available on group" rbd --cluster=${secondary_cluster} mirror group promote ${pool}/${group0} --force

  local group_id_before
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before
  mirror_group_resync "${secondary_cluster}" "${pool}/${group0}"
  group_resync_marker_exists "${secondary_cluster}" "${pool}/${group0}"
  start_mirrors "${secondary_cluster}"
  wait_for_group_id_changed "${secondary_cluster}" "${pool}/${group0}" "${group_id_before}"

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}/${group0}"

  # try another force promote - this time it should work
  stop_mirrors "${secondary_cluster}" '-9'
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" '--force'

  # demote and try to resync again
  mirror_group_demote "${secondary_cluster}" "${pool}/${group0}"

  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before
  mirror_group_resync "${secondary_cluster}" "${pool}/${group0}"
  group_resync_marker_exists "${secondary_cluster}" "${pool}/${group0}"
  start_mirrors "${secondary_cluster}"
  wait_for_group_id_changed "${secondary_cluster}" "${pool}/${group0}" "${group_id_before}"

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}/${group0}"

  # tidy up
  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"

  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" $(("${image_count}"-1))
  image_remove "${primary_cluster}" "${pool}/${big_image}"

  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"
}

# test group snapshot resync after relocate and force promote of primary
declare -a test_resync_after_relocate_and_force_promote_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 2 128)

test_resync_after_relocate_and_force_promote_scenarios=1

# Test sequence:
# 1. Sync a group and relocate it to the peer.
# 2. Stop the old primary's daemon, force-promote its group, then restart it.
# 3. Demote the peer, request resync, and verify the recreated group syncs.
# Expected: Relocation and resync complete with the promotion daemon stopped.
test_resync_after_relocate_and_force_promote()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_count=$1 ; shift
  local image_size=$1 ; shift

  local group_snap_id
  local group0=test-group0
  local image_prefix="test_image"

  start_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}" "${image_size}"
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"

  # relocation: demote primary and promote secondary
  mirror_group_demote "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+unknown'
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+unknown'
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+stopped' ${image_count}
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+replaying' ${image_count}

  # force promote old primary and demote old secondary
  # Stop replay on the target before force promotion.
  stop_mirrors "${primary_cluster}"
  mirror_group_promote "${primary_cluster}" "${pool}/${group0}" '--force'
  start_mirrors "${primary_cluster}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+stopped' ${image_count}
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' ${image_count}
  # demote and wait for split-brain to follow
  mirror_group_demote "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+error' "${image_count}" 'split-brain'

  mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}" group_snap_id

  # resync and verify status of mirror group snapshot
  local group_id_before_resync
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before_resync
  mirror_group_resync "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_id_changed  "${secondary_cluster}" "${pool}/${group0}" "${group_id_before_resync}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' ${image_count}
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' ${image_count}

  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"

  # cleanup
  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
}

# test snapshot sync when rbd-mirror daemon on secondary cluster is interrupted
declare -a test_interrupted_sync_restarted_daemon_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 3 2048)

test_interrupted_sync_restarted_daemon_scenarios=1

test_interrupted_sync_restarted_daemon()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_count=$1 ; shift
  local image_size=$1 ; shift
  local io_count=256
  local io_size=4096
  local group_snap_id

  local group0=test-group0
  local image_prefix="test_image"

  start_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}" "${image_size}"
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  for i in $(seq 0 $(("${image_count}"-1))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}$i" "${io_count}" "${io_size}"
  done;

  mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}" group_snap_id

  # make sure snapshot is present on secondary cluster
  wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"

  stop_mirrors "${secondary_cluster}" '-9'
  # make sure the snapshot remains in an incomplete state after the daemon is stopped
  test_group_snap_sync_incomplete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"
  start_mirrors "${secondary_cluster}"

  # Finally, after restarting the daemon, make sure the snapshot sync has resumed and progressed to completion
  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"

  # cleanup
  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
}

# Scenario 1: Restart while the secondary group snapshot is CREATING.
declare -a test_interrupted_sync_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'snap_creating' 2)
# Scenario 2: Restart while the secondary group snapshot is CREATED but incomplete.
declare -a test_interrupted_sync_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'snap_created' 2)

test_interrupted_sync_scenarios=2

# Test sequence:
# 1. Sync a group containing a small image and a large image.
# 2. Write to the large image and create another mirror group snapshot.
# 3. Stop the secondary daemon while that snapshot is CREATING or CREATED
#    but still incomplete.
# 4. Restart the daemon and wait for the group snapshot to finish syncing.
# 5. Verify that CREATING snapshots get a new image snap-id after pruning,
#    while CREATED snapshots keep their original image snap-id.
test_interrupted_sync()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local scenario=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift
  local group0=test-group0

  start_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  image_create "${primary_cluster}" "${pool}/${image_prefix}1" 1G

  big_image=test-image-big
  image_create "${primary_cluster}" "${pool}/${big_image}" 4G
  group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}1"
  group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${big_image}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' "${image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  write_image "${primary_cluster}" "${pool}" "${big_image}" 1024 4194304

  local group_snap_id
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}" group_snap_id

  local image_snap_id
  wait_for_image_snapshot_with_group_snap_info "${secondary_cluster}" "${pool}" "${image_prefix}1" "${group_snap_id}" image_snap_id
  if [ "${scenario}" = 'snap_creating' ]; then
    stop_mirror_while_group_snapshot_incomplete "${secondary_cluster}" "${pool}" "${group0}" "${group_snap_id}" "creating"
    test_group_snap_state "${secondary_cluster}" "${pool}" "${group0}" "${group_snap_id}" "creating"
  elif [ "${scenario}" = 'snap_created' ]; then
    stop_mirror_while_group_snapshot_incomplete "${secondary_cluster}" "${pool}" "${group0}" "${group_snap_id}" "created"
    test_group_snap_state "${secondary_cluster}" "${pool}" "${group0}" "${group_snap_id}" "created"
    test_group_snap_sync_incomplete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"
  fi

  start_mirrors "${secondary_cluster}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"
  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"

  local new_image_snap_id
  get_image_snapshot_with_group_snap_info "${secondary_cluster}" "${pool}" "${image_prefix}1" "${group_snap_id}" new_image_snap_id ||
    fail "failed to find image snapshot associated with group snap ${group_snap_id}"
  if [ "${scenario}" = 'snap_creating' ]; then
    test "${image_snap_id}" != "${new_image_snap_id}" || { fail "image snapshot was not pruned after group replayer restart"; return 1; }
  else
    test "${image_snap_id}" = "${new_image_snap_id}" || { fail "image snapshot was recreated with a new snap-id after restart"; return 1; }
  fi

  # tidy up
  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"

  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  image_remove "${primary_cluster}" "${pool}/${image_prefix}1"
  image_remove "${primary_cluster}" "${pool}/${big_image}"
}

# test force unlink time
declare -a test_multiple_mirror_group_snapshot_unlink_time_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}")

test_multiple_mirror_group_snapshot_unlink_time_scenarios=1

test_multiple_mirror_group_snapshot_unlink_time()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local pool=$3
  
  local image_count
  local image_counts=(2 16)
  local results=()
  local time

  for image_count in "${image_counts[@]}"; do
    test_multiple_mirror_group_snapshot_whilst_stopped "${primary_cluster}" "${secondary_cluster}" "${pool}" "${image_count}" time
    results+=(${time})
  done

  for i in $(seq 0 "${#results[@]}"); do
    echo -e "${RED}image count:${image_counts[$i]} snapshot time:${results[$i]}${NO_COLOUR}"
  done

  if [ ${results[1]} -gt $((${results[0]}+3)) ]; then
    fail "Snapshot time isn't independent of the group image count" 
  fi
}

declare -a test_group_snap_sync_after_user_snap_removal_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 8)

test_group_snap_sync_after_user_snap_removal_scenarios=1

# Test sequence:
# 1. Start syncing a group snapshot that includes a user snapshot and a large
#   image.
# 2. Remove the user snapshot on the primary while replay is still in progress.
# Expected: Replay removes the secondary user snapshot and completes the mirror
#   snapshot.
test_group_snap_sync_after_user_snap_removal()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  local group0=test-group0
  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" $(("${image_count}"-1))
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" $(("${image_count}"-1))

  big_image=test-image-big
  image_create "${primary_cluster}" "${pool}/${big_image}" 1G
  group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${big_image}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' "${image_count}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"
  for i in $(seq 0 $(("${image_count}"-2))); do
    write_image "${primary_cluster}" "${pool}" "${image_prefix}$i" 10 4096
  done;
  write_image "${primary_cluster}" "${pool}" "${big_image}" 256 4194304
  snap='regular_snap'
  group_snap_create "${primary_cluster}" "${pool}/${group0}" "${snap}"
  check_group_snap_exists "${primary_cluster}" "${pool}/${group0}" "${snap}"
  local group_snap_id
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}" group_snap_id
  wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"
  # if mirror snapshot is present => user snapshot must be present
  check_group_snap_exists "${secondary_cluster}" "${pool}/${group0}" "${snap}"
  group_snap_remove "${primary_cluster}" "${pool}/${group0}" "${snap}"
  # user group snapshot removed during sync
  test_group_snap_sync_incomplete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"
  # snapshot sync can be completed only after removal of user snapshot
  wait_for_group_snap_doesnt_exist "${secondary_cluster}" "${pool}/${group0}" "${snap}"

  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" $(("${image_count}"-1))
  image_remove "${primary_cluster}" "${pool}/${big_image}"
  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
}

# test force promote scenarios
declare -a test_multiple_mirror_group_snapshot_whilst_stopped_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" 5)

test_multiple_mirror_group_snapshot_whilst_stopped_scenarios=1

test_multiple_mirror_group_snapshot_whilst_stopped()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift
  if [ -n "$1" ]; then
    local get_average='true'
    local -n _average_snapshot_time=$1 ; shift
  fi  

  local group0=test-group0
  local image_prefix="test_image"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}" 12M
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}" 

  echo "stopping daemon on secondary"
  stop_mirrors "${secondary_cluster}"

  local count
  get_group_snap_count "${secondary_cluster}" "${pool}"/"${group0}" '*' count
  test "${count}" = 1 || { fail "snap count = ${count}"; return 1; }

  local start_time end_time
  local times_result_arr=()
  for i in {0..9}; do  
    start_time=$(date +%s)
    mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}"
    end_time=$(date +%s)
    echo -e "mirror group snapshot time ="$((end_time-start_time))
    times_result_arr+=($((end_time-start_time)))
  done;

  if [ -n "$get_average" ]; then
    local cnt total
    total=0
    cnt=0
    # ignore the times of the first 5 snapshots then determine the average of the rest
    for i in {5..9}; do  
      total=$((total + times_result_arr[$i]))
      cnt=$((cnt + 1))
    done;
    echo "average=$((total/cnt))"
    _average_snapshot_time=$((total/cnt))
  fi

  get_group_snap_count "${primary_cluster}" "${pool}"/"${group0}" '*' count
  test "${count}" -gt 3 || { fail "snap count = ${count}"; return 1; }

  get_group_snap_count "${secondary_cluster}" "${pool}"/"${group0}" '*' count
  test "${count}" -eq 1 || { fail "snap count = ${count}"; return 1; }

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  echo "starting daemon on secondary"
  start_mirrors "${secondary_cluster}"

  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}"/"${group0}" 
  max_image=$((image_count-1))
  for i in $(seq 0 "${max_image}"); do  
      wait_for_status_in_pool_dir "${secondary_cluster}" "${pool}" "${image_prefix}$i" 'up+replaying'
  done;

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" "${image_count}"

  # tidy up
  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
}

# test ODF failover/failback sequence
declare -a test_odf_failover_failback_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'wait_before_promote' 3)
declare -a test_odf_failover_failback_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'retry_promote' 3)
declare -a test_odf_failover_failback_3=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'resync_on_failback' 1)

test_odf_failover_failback_scenarios=3

# ODF takes the following steps in failover/failback.  This test does the same.
# Failover:
# rbd --cluster=site-b mirror group promote test_pool/test_group --force
#
# When site-a comes alive again request a resync
# rbd --cluster=site-a mirror group demote test_pool/test_group
# rbd --cluster=site-a mirror group resync test_pool/test_group
#
# Failback:
# rbd --cluster=site-b mirror group demote test_pool/test_group
#  (scenario 3 requests a resync on site-b here)
# rbd --cluster=site-a mirror group promote test_pool/test_group
test_odf_failover_failback()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local scenario=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  local snap0='snap_0'
  local snap1='snap_1'

  # Start both daemons before the failover and failback sequence.
  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  create_snapshot "${primary_cluster}" "${pool}" "${image_prefix}0" "${snap0}"
  compare_image_with_snapshot "${primary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' 

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}" 
  compare_image_with_snapshot "${secondary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"

  # promote secondary (cluster1), demote original primary (cluster2) and request resync
  stop_mirrors "${secondary_cluster}" '-9'
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" '--force'
  start_mirrors "${secondary_cluster}"
  # original site comes alive again
  mirror_group_demote "${primary_cluster}" "${pool}/${group0}"

  local group_id_before
  get_id_from_group_info "${primary_cluster}" "${pool}/${group0}" group_id_before
  mirror_group_resync "${primary_cluster}" "${pool}/${group0}" 
  wait_for_group_id_changed "${primary_cluster}" "${pool}/${group0}" "${group_id_before}"
  wait_for_group_synced "${secondary_cluster}" "${pool}"/"${group0}" "${primary_cluster}" "${pool}/${group0}" 

  compare_image_with_snapshot "${primary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"

  write_image "${secondary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  compare_image_with_snapshot_expect_difference "${secondary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"
  mirror_group_snapshot_and_wait_for_sync_complete "${primary_cluster}" "${secondary_cluster}" "${pool}"/"${group0}"
  compare_images "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image_prefix}0"

  write_image "${secondary_cluster}" "${pool}" "${image_prefix}0" 10 4096

  # failback to original primary (cluster2)
  local group_snap_id_a group_snap_id_b
  get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}"/"${group0}" group_snap_id_a
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}"/"${group0}" group_snap_id_b
  test "${group_snap_id_a}" = "${group_snap_id_b}" || fail "group not synced"

  # demote - neither site is primary
  mirror_group_demote "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+unknown'

  # confirm that a new snapshot was taken by the demote operation
  local group_snap_id_c
  get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}"/"${group0}" group_snap_id_c
  test "${group_snap_id_a}" != "${group_snap_id_c}" || fail "new snap not taken by demote"

  local group_id_before group_id_after
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before
  local image_id_before image_id_after
  get_image_id2 "${secondary_cluster}" "${pool}/${image_prefix}0" image_id_before
  
  if [ "${scenario}" = 'resync_on_failback' ]; then
    # request resync - won't happen until other site is marked as primary
    mirror_group_resync "${secondary_cluster}" "${pool}/${group0}" 
    group_resync_marker_exists "${secondary_cluster}" "${pool}/${group0}"
  fi  

  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_after
  test "${group_id_before}" = "${group_id_after}" || fail "group recreated with no primary"
  get_image_id2 "${secondary_cluster}" "${pool}/${image_prefix}0" image_id_after
  test "${image_id_before}" = "${image_id_after}" || fail "image recreated with no primary"

  if [ "${scenario}" != 'retry_promote' ]; then
    # wait for the demote snapshot to be synced before promoting the other site
    wait_for_group_synced "${secondary_cluster}" "${pool}"/"${group0}" "${primary_cluster}" "${pool}/${group0}" 

    local group_snap_id_e group_snap_id_f
    get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}"/"${group0}" group_snap_id_e
    get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}"/"${group0}" group_snap_id_f
    test "${group_snap_id_c}" = "${group_snap_id_e}" || fail "new snap on original secondary"
    test "${group_snap_id_c}" = "${group_snap_id_f}" || fail "group not synced"

    # Waiting for demote snapshot to be synced is not a sufficient check on its own.  
    # Must wait for up+unknown state to be reported.
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+unknown'
  fi

  # promote original primary again
  if [ "${scenario}" = 'retry_promote' ]; then
    local i=0
    while true; do
      { mirror_group_promote_try "${primary_cluster}" "${pool}/${group0}" && break; } || :
      if [ "$i" -lt 10000 ]; then 
        i=$((i+1))
      else
        fail "promote command failed after $i attempts"
      fi  
    done
    echo "promote command succeeded after $i attempts"
  else
    mirror_group_promote "${primary_cluster}" "${pool}/${group0}"
  fi  

  if [ "${scenario}" = 'resync_on_failback' ]; then
    # check that group and images were deleted and recreated on secondary cluster (as a result of the resync request)
    wait_for_group_id_changed "${secondary_cluster}" "${pool}/${group0}" "${group_id_before}"
    get_image_id2 "${secondary_cluster}" "${pool}/${image_prefix}0" image_id_after
    test "${image_id_before}" != "${image_id_after}" || fail "image not recreated by resync"
  fi  

  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped'

  # Write some data, take a regular mirror snapshot, wait for it to sync on secondary cluster
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group0}"

  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

# test failover/failback loop with snapshot removal checks
declare -a test_failover_failback_loop_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 2 5)

test_failover_failback_loop_scenarios=1

# Test sequence:
# 1) Create a two-image group, write data, enable mirroring and wait for sync.
# 2) Demote the primary, sync its demotion snapshot and promote the other site.
# 3) Wait for sync and check that the old primary and demotion snapshots are gone.
# 4) Move the group back and repeat these checks for five full cycles.
# 5) Check that the secondary retains one non-primary snapshot and the primary
#    retains one demotion snapshot and one primary snapshot, then clean up.
test_failover_failback_loop()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift
  local loop_count=$1 ; shift

  local snap_id_1=""
  local demote_snap_id_1=""
  local snap_id_2=""
  local demote_snap_id_2=""
  local group_snap_count

  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped'

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" snap_id_2

  local loop_instance
  for loop_instance in $(seq 1 "${loop_count}"); do
    mirror_group_demote "${primary_cluster}" "${pool}/${group0}"
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+unknown'
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+unknown'
    wait_for_latest_group_snap_complete "${primary_cluster}" "${pool}/${group0}"
    get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" demote_snap_id_2
    test "${snap_id_2}" != "${demote_snap_id_2}" || { fail "no new snapshot after demote on ${primary_cluster}"; return 1; }
    wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${demote_snap_id_2}"
    wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group0}" "${demote_snap_id_2}"
    # TO DO: non-primary snapshot on secondary should get removed when remote is demoted.
    # deviation from image_replayer. Need to fix this.
    #wait_for_group_snap_not_present "${secondary_cluster}" "${pool}/${group0}" "${snap_id_2}"

    mirror_group_promote "${secondary_cluster}" "${pool}/${group0}"
    wait_for_group_replay_started "${primary_cluster}" "${pool}"/"${group0}" "${image_count}"
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+stopped'
    wait_for_latest_group_snap_complete "${secondary_cluster}" "${pool}/${group0}"
    get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}/${group0}" snap_id_1
    test "${demote_snap_id_2}" != "${snap_id_1}" || { fail "no new snapshot after promote on ${secondary_cluster}"; return 1; }
    wait_for_group_snap_present "${primary_cluster}" "${pool}/${group0}" "${snap_id_1}"
    wait_for_group_snap_sync_complete "${primary_cluster}" "${pool}/${group0}" "${snap_id_1}"
    wait_for_group_snap_not_present "${primary_cluster}" "${pool}/${group0}" "${snap_id_2}"
    wait_for_group_snap_not_present "${primary_cluster}" "${pool}/${group0}" "${demote_snap_id_2}"

    # failback to the original primary cluster
    mirror_group_demote "${secondary_cluster}" "${pool}/${group0}"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+unknown'
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+unknown'
    wait_for_latest_group_snap_complete "${secondary_cluster}" "${pool}/${group0}"
    get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}/${group0}" demote_snap_id_1
    test "${snap_id_1}" != "${demote_snap_id_1}" || { fail "no new snapshot after demote on ${secondary_cluster}"; return 1; }
    wait_for_group_snap_not_present "${secondary_cluster}" "${pool}/${group0}" "${demote_snap_id_2}"
    wait_for_group_snap_present "${primary_cluster}" "${pool}/${group0}" "${demote_snap_id_1}"
    wait_for_group_snap_sync_complete "${primary_cluster}" "${pool}/${group0}" "${demote_snap_id_1}"
    # TO DO: non-primary snapshot snap_id_1 should get deleted here when remote is demoted.
    # deviation from image_replayer. Need to fix this.
    #wait_for_group_snap_not_present "${primary_cluster}" "${pool}/${group0}" "${snap_id_1}"

    mirror_group_promote "${primary_cluster}" "${pool}/${group0}"
    wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
    wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped'
    wait_for_latest_group_snap_complete "${primary_cluster}" "${pool}/${group0}"
    get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" snap_id_2
    test "${demote_snap_id_1}" != "${snap_id_2}" || { fail "no new snapshot after promote on ${primary_cluster}"; return 1; }
    wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${snap_id_2}"
    wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group0}" "${snap_id_2}"
    wait_for_group_snap_not_present "${secondary_cluster}" "${pool}/${group0}" "${snap_id_1}"
    wait_for_group_snap_not_present "${secondary_cluster}" "${pool}/${group0}" "${demote_snap_id_1}"
  done

  # expected snapshot in the non-primary group: non-primary
  wait_for_group_snap_mirror_state_count "${secondary_cluster}" "${pool}/${group0}" 'non-primary' 1
  get_group_snap_count "${secondary_cluster}" "${pool}/${group0}" '*' group_snap_count
  test "${group_snap_count}" = 1 || { fail "unexpected group snap count ${group_snap_count} on ${secondary_cluster}"; return 1; }

  # expected snapshots in the primary group: non-primary demoted, primary
  wait_for_group_snap_mirror_state_count "${primary_cluster}" "${pool}/${group0}" 'demoted' 1
  wait_for_group_snap_mirror_state_count "${primary_cluster}" "${pool}/${group0}" 'primary' 1
  get_group_snap_count "${primary_cluster}" "${pool}/${group0}" '*' group_snap_count
  test "${group_snap_count}" = 2 || { fail "unexpected group snap count ${group_snap_count} on ${primary_cluster}"; return 1; }

  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

# test ODF failover/failback sequence
declare -a test_resync_marker_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'no_change' 3)

test_resync_marker_scenarios=1

# This test does the following:
# 1) setup a nothing-fancy group, write some data, let it sync from site-a to site-b
# 2) demote site-a
# 3) execute rbd mirror group resync command on site-b
# 4) assert that nothing happens at this point (on a bad build the group on site-b would be removed after some time, note that rbd-mirror daemons must be running for that to happen)
# 5) promote site-b
# 6) write some more data, let it sync from site-b to site-a
# 7) demote site-b
# 8) promote site-a
# 9) ensure that the group on site-b doesnt get resynced at this point 
# 10) write some data on site-a and let it sync to site-b
# 11) check that site-b group id has not changed again -  since just after step 5
test_resync_marker()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local scenario=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  local snap0='snap_0'
  local snap1='snap_1'

  # Start both daemons before the failover and failback sequence.
  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' 

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  local group_id_before group_id_after
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before
  local image_id_before image_id_after
  get_image_id2 "${secondary_cluster}" "${pool}/${image_prefix}0" image_id_before

  # demote primary and request resync on secondary - check that group does not get deleted (due to resync request flag)
  mirror_group_demote "${primary_cluster}" "${pool}/${group0}" 
  mirror_group_resync "${secondary_cluster}" "${pool}/${group0}" 
  group_resync_marker_exists "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+unknown'

  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_after
  test "${group_id_before}" = "${group_id_after}" || fail "group recreated with no primary"
  get_image_id2 "${secondary_cluster}" "${pool}/${image_prefix}0" image_id_after
  test "${image_id_before}" = "${image_id_after}" || fail "image recreated with no primary"

  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}"
  group_resync_marker_removed "${secondary_cluster}" "${pool}/${group0}"

  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_after
  test "${group_id_before}" = "${group_id_after}" || fail "group recreated"
  get_image_id2 "${secondary_cluster}" "${pool}/${image_prefix}0" image_id_after
  test "${image_id_before}" = "${image_id_after}" || fail "image recreated"

  write_image "${secondary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  mirror_group_snapshot_and_wait_for_sync_complete "${primary_cluster}" "${secondary_cluster}" "${pool}"/"${group0}"

  # demote - neither site is primary
  mirror_group_demote "${secondary_cluster}" "${pool}/${group0}" 

  # Must wait for the demote snapshot to be synced before promoting the other site.
  # This is done by waiting for 'up+unknown' state to be reached.  
  # It is then safe to issue a promote.
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+unknown'

  # promote original primary again
  mirror_group_promote "${primary_cluster}" "${pool}/${group0}"

  # confirm that group and image are not recreated - resync flag was cleared
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_after
  test "${group_id_before}" = "${group_id_after}" || fail "group recreated"
  get_image_id2 "${secondary_cluster}" "${pool}/${image_prefix}0" image_id_after
  test "${image_id_before}" = "${image_id_after}" || fail "image recreated"

  # write some data, take a snapshot and wait for sync to complete
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group0}"
  
  # check that group and image ids still not changed on secondary
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_after
  test "${group_id_before}" = "${group_id_after}" || fail "group recreated"
  get_image_id2 "${secondary_cluster}" "${pool}/${image_prefix}0" image_id_after
  test "${image_id_before}" = "${image_id_after}" || fail "image recreated"

  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

# test resync scenarios
declare -a test_resync_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'no_change' 3)

test_resync_scenarios=1

test_resync()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local scenario=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  local group0=test-group0
  local snap0='snap_0'
  local snap1='snap_1'

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  create_snapshot "${primary_cluster}" "${pool}" "${image_prefix}0" "${snap0}"
  compare_image_with_snapshot "${primary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"

  if [ -z "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
    wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'down+unknown' 0
  fi

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"
  compare_image_with_snapshot "${secondary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"

  local group_snap_id secondary_group_snap_id primary_group_snap_id
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" primary_group_snap_id
  echo "id = ${primary_group_snap_id}"

  # stop the daemon to prevent further syncing of snapshots
  stop_mirrors "${secondary_cluster}" '-9'

  # promote secondary and change data on image
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" '--force'
  write_image "${secondary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  compare_image_with_snapshot_expect_difference "${secondary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"

  # demote secondary again
  mirror_group_demote "${secondary_cluster}" "${pool}/${group0}"
  
  # restart daemon and request a resync from primary
  start_mirrors "${secondary_cluster}"
  local group_id_before
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before
  mirror_group_resync "${secondary_cluster}" "${pool}"/"${group0}"
  wait_for_group_id_changed  "${secondary_cluster}" "${pool}/${group0}" "${group_id_before}"

  # confirm that data on secondary again matches initial snapshot on primary
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"
  compare_image_with_snapshot "${secondary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"

  # Repeat the test this time changing the data on the primary too.

  # stop the daemon to prevent further syncing of snapshots
  stop_mirrors "${secondary_cluster}" '-9'

  # promote secondary and change data on image
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" '--force'
  write_image "${secondary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  compare_image_with_snapshot_expect_difference "${secondary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"

  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group0}" group_snap_id

  # demote secondary again
  mirror_group_demote "${secondary_cluster}" "${pool}/${group0}"
  
  # restart daemon and request a resync from primary
  start_mirrors "${secondary_cluster}"
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before
  mirror_group_resync "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_id_changed  "${secondary_cluster}" "${pool}/${group0}" "${group_id_before}"

  # confirm that data on secondary again matches latest snapshot on primary
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}"  "${secondary_cluster}" "${pool}"/"${group0}"
  wait_for_test_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}" 1
  compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}0"

  # Repeat the test this time swapping the primary and secondary and resyncing back to the new secondary.
 
  # stop the daemon to prevent further syncing of snapshots
  stop_mirrors "${secondary_cluster}" '-9'

  # promote secondary
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" '--force'
  write_image "${secondary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  mirror_group_snapshot "${secondary_cluster}" "${pool}/${group0}" group_snap_id

  # change data on old primary too
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096

  # demote old primary
  mirror_group_demote "${primary_cluster}" "${pool}/${group0}"

  # restart daemon and request a resync from primary
  start_mirrors "${primary_cluster}"
  
  get_id_from_group_info "${primary_cluster}" "${pool}/${group0}" group_id_before
  mirror_group_resync "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_id_changed  "${primary_cluster}" "${pool}/${group0}" "${group_id_before}"

  # confirm that data on secondary again matches latest snapshot on primary
  wait_for_group_synced "${secondary_cluster}" "${pool}"/"${group0}" "${primary_cluster}" "${pool}"/"${group0}"
  wait_for_test_group_snap_present "${primary_cluster}" "${pool}/${group0}" "${group_snap_id}" 1
  compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}0"

  mirror_group_disable "${secondary_cluster}" "${pool}/${group0}"
  group_remove "${secondary_cluster}" "${pool}/${group0}"

  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"

  images_remove "${secondary_cluster}" "${pool}/${image_prefix}" "${image_count}"

  # reset: start the right daemons for the next test
  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"
}

# test ODF failover/failback sequence
declare -a test_demote_snap_sync_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'wait_before_promote' 3)

test_demote_snap_sync_scenarios=1

# 1. Create and mirror enable a group. Wait until it syncs to the secondary
# 2. Kill the rbd-mirror daemon on the secondary
# 3. Demote the primary group
# 4. Start the rbd-mirror daemon on the secondary
# 5. Check that the demote snap is synced to the secondary
# 6. promote the group on the secondary

# Test sequence:
# 1. Sync a mirrored group, then stop the secondary daemon.
# 2. Demote the primary, restart replay, and promote the secondary after sync.
# 3. Wait for the promoted primary's snapshot to finish syncing before removal.
# 4. Remove the group and its original member images, then check cleanup.
# Expected: The demotion creates a new snapshot that reaches the secondary
#   before promotion.
test_demote_snap_sync()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local scenario=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"

  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' 

  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}" 

  # stop daemon on secondary (cluster1), demote original primary (cluster2) and restart daemon on secondary
  stop_mirrors "${secondary_cluster}" 
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'down+stopped'
  local group_snap_id
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" group_snap_id

  mirror_group_demote "${primary_cluster}" "${pool}/${group0}"

  local primary_demote_snap_id
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" primary_demote_snap_id

  test "${group_snap_id}" != "${primary_demote_snap_id}" ||  { fail "no new snapshot after demote"; return 1; }

  start_mirrors "${secondary_cluster}"

  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group0}" 'up+unknown'
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group0}" 'up+unknown'

  local secondary_snap_id
  get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}/${group0}" secondary_snap_id

  test "${primary_demote_snap_id}" = "${secondary_snap_id}" ||  { fail "demote snapshot ${primary_demote_snap_id} not synced"; return 1; }

  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" 
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+stopped' 
  wait_for_group_synced "${secondary_cluster}" "${pool}/${group0}" "${primary_cluster}" "${pool}/${group0}"

  group_remove "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  images_remove "${secondary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  wait_for_no_keys "${primary_cluster}"
  stop_mirrors "${primary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

declare -a test_resync_after_standalone_attach_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}")

test_resync_after_standalone_attach_scenarios=1

# Test sequence:
# 1. Sync a mirrored group with two images.
# 2. Mirror standalone_image outside the group and wait for its copy to sync.
# 3. Attach standalone_image and wait for the membership snapshot to sync.
# 4. Stop the secondary daemon, force-promote, restart it, then demote and
#   resync the old primary.
# Expected: Resync recreates all three images under group ownership and
#   preserves their data without starting a standalone owner for standalone_image.
test_resync_after_standalone_attach()
{
  skip_without_dynamic_groups "${FUNCNAME[0]}" && return 0

  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image group_id_before_resync

  start_mirrors "${primary_cluster}"
  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" 2
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" 2
  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"

  image_create "${primary_cluster}" "${pool}/standalone_image"
  write_image "${primary_cluster}" "${pool}" standalone_image 256 4096
  enable_mirror "${primary_cluster}" "${pool}" standalone_image snapshot
  wait_for_image_present "${secondary_cluster}" "${pool}" standalone_image present
  wait_for_snapshot_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" standalone_image
  group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/standalone_image"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" 3
  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"

  stop_mirrors "${secondary_cluster}"
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" --force
  start_mirrors "${secondary_cluster}"
  mirror_group_demote "${primary_cluster}" "${pool}/${group0}"
  get_id_from_group_info "${primary_cluster}" "${pool}/${group0}" group_id_before_resync
  mirror_group_resync "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_id_changed "${primary_cluster}" "${pool}/${group0}" "${group_id_before_resync}"
  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" 3
  wait_for_group_synced "${secondary_cluster}" "${pool}/${group0}" "${primary_cluster}" "${pool}/${group0}"
  for image in "${image_prefix}0" "${image_prefix}1" standalone_image; do
    compare_images "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image}"
  done

  mirror_group_disable "${secondary_cluster}" "${pool}/${group0}"
  group_remove "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  images_remove "${secondary_cluster}" "${pool}/${image_prefix}" 2
  image_remove "${secondary_cluster}" "${pool}/standalone_image"
  wait_for_no_keys "${primary_cluster}"
  wait_for_no_keys "${secondary_cluster}"
  stop_mirrors "${primary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

declare -a test_image_detach_before_image_creation_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}")

test_image_detach_before_image_creation_scenarios=1

# Test sequence:
# 1. Stop the secondary, enable a three-image group, and detach an image.
# 2. Confirm that the detached image is absent on the secondary, then start it.
#    Delay ImageMap updates so ownership release can overlap image preparation.
# 3. Check the two-member group and standalone image sync, then reattach it.
# 4. Stop the secondary daemon for force promotion, then restart and detach
#    another image before old-primary resync recreates the images. Check the
#    final saved membership and data.
# Expected: Both group and standalone mirroring finish without a creation loop
#   or an image left in DISABLING. Reattachment restores group ownership.
test_image_detach_before_image_creation()
{
  skip_without_dynamic_groups "${FUNCNAME[0]}" && return 0

  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local new_image=detach-image
  local group_id_before_resync old_image_id group_snap_id group_snap_name
  local actual_members expected_members image
  local saved_mirror_args="${RBD_MIRROR_ARGS:-}"
  local RBD_MIRROR_ARGS="${saved_mirror_args} --rbd-mirror-image-policy-update-throttle-interval=3"

  stop_mirrors "${secondary_cluster}"
  start_mirrors "${primary_cluster}"
  group_create "${primary_cluster}" "${pool}/${group0}"
  image_create "${primary_cluster}" "${pool}/${new_image}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" 2
  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 64 4096
  write_image "${primary_cluster}" "${pool}" "${new_image}" 64 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" 2
  group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${new_image}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}0"
  test_image_present "${secondary_cluster}" "${pool}" "${image_prefix}0" deleted || { fail "detached image was already created on the secondary"; return 1; }
  start_mirrors "${secondary_cluster}"

  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" 2
  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"
  wait_for_image_present "${secondary_cluster}" "${pool}" "${image_prefix}0" present
  wait_for_snapshot_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image_prefix}0"
  compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}0"
  group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}0"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" 3
  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"

  stop_mirrors "${secondary_cluster}"
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" --force
  start_mirrors "${secondary_cluster}"
  group_image_remove "${secondary_cluster}" "${pool}/${group0}" "${pool}/${new_image}"
  get_newest_complete_mirror_group_snapshot_id "${secondary_cluster}" "${pool}/${group0}" group_snap_id
  mirror_group_demote "${primary_cluster}" "${pool}/${group0}"
  get_id_from_group_info "${primary_cluster}" "${pool}/${group0}" group_id_before_resync
  old_image_id=$(get_image_id "${primary_cluster}" "${pool}" "${new_image}")
  mirror_group_resync "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_id_changed "${primary_cluster}" "${pool}/${group0}" "${group_id_before_resync}"
  wait_for_image_present "${primary_cluster}" "${pool}" "${new_image}" deleted "${old_image_id}"
  wait_for_group_snap_sync_complete "${primary_cluster}" "${pool}/${group0}" "${group_snap_id}"
  # DETACH completes before historical image snapshot cleanup releases membership.
  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" 2
  get_group_snap_name "${primary_cluster}" "${pool}/${group0}" "${group_snap_id}" group_snap_name
  get_images_from_group_snap_info "${primary_cluster}" "${pool}/${group0}@${group_snap_name}" actual_members
  actual_members=$(tr ' ' '\n' <<< "${actual_members}" | sed '/^$/d' | LC_ALL=C sort)
  expected_members=$(printf '%s\n' "${pool}/${image_prefix}0" "${pool}/${image_prefix}1" | LC_ALL=C sort)
  test "${actual_members}" = "${expected_members}" || { fail "resynced snapshot has the wrong members"; return 1; }
  wait_for_image_present "${primary_cluster}" "${pool}" "${new_image}" present
  wait_for_snapshot_sync_complete "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${new_image}"
  for image in "${image_prefix}0" "${image_prefix}1" "${new_image}"; do
    compare_images "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image}"
  done

  mirror_group_disable "${secondary_cluster}" "${pool}/${group0}"
  mirror_image_disable "${secondary_cluster}" "${pool}/${new_image}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_image_present "${primary_cluster}" "${pool}" "${new_image}" deleted
  group_remove "${secondary_cluster}" "${pool}/${group0}"
  images_remove "${secondary_cluster}" "${pool}/${image_prefix}" 2
  image_remove "${secondary_cluster}" "${pool}/${new_image}"
  wait_for_no_keys "${primary_cluster}"
  wait_for_no_keys "${secondary_cluster}"
  stop_mirrors "${primary_cluster}"
  stop_mirrors "${secondary_cluster}"
  RBD_MIRROR_ARGS="${saved_mirror_args}" start_mirrors "${secondary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

declare -a test_detach_with_user_group_snapshot_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" resync)
declare -a test_detach_with_user_group_snapshot_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" relocate)

test_detach_with_user_group_snapshot_scenarios=2

# Test sequence:
# 1. Create grp1 with img1 and img2, create snap1, then enable and sync mirroring.
# 2. Reject detaching img2 while snap1 references it and keep both members.
# 3. Resync the secondary, or stop its daemon for force promotion, restart it,
#   demote the old primary and resync.
# 4. Verify snap1 is complete with both images after recreation.
# 5. Remove snap1, detach img2, and disable its standalone mirroring.
# Expected: The invalid detach is rejected before ownership changes. Both
#   resync paths complete, and detach succeeds once its user snapshot is gone.
test_detach_with_user_group_snapshot()
{
  if skip_without_dynamic_groups test_detach_with_user_group_snapshot; then
    return 0
  fi
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local scenario=$1 ; shift
  local group=detach-user-snapshot
  local group_id_before
  local replay_source="${primary_cluster}"
  local replay_destination="${secondary_cluster}"

  start_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"
  group_create "${primary_cluster}" "${pool}/${group}"
  for image in img1 img2; do
    image_create "${primary_cluster}" "${pool}/${image}"
    write_image "${primary_cluster}" "${pool}" "${image}" 256 4096
    group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image}"
  done
  group_snap_create "${primary_cluster}" "${pool}/${group}" snap1
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 2
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  expect_failure "user group snapshot" rbd --cluster="${primary_cluster}" group image remove "${pool}/${group}" "${pool}/img2"
  expect_failure "Invalid argument" rbd --cluster="${primary_cluster}" mirror image disable "${pool}/img2"

  if [ "${scenario}" = relocate ]; then
    stop_mirrors "${secondary_cluster}"
    mirror_group_promote "${secondary_cluster}" "${pool}/${group}" --force
    start_mirrors "${secondary_cluster}"
    mirror_group_demote "${primary_cluster}" "${pool}/${group}"
    replay_source="${secondary_cluster}"
    replay_destination="${primary_cluster}"
  fi
  get_id_from_group_info "${replay_destination}" "${pool}/${group}" group_id_before
  mirror_group_resync "${replay_destination}" "${pool}/${group}"
  wait_for_group_id_changed "${replay_destination}" "${pool}/${group}" "${group_id_before}"
  wait_for_group_present "${replay_destination}" "${pool}" "${group}" 2
  wait_for_group_synced "${replay_source}" "${pool}/${group}" "${replay_destination}" "${pool}/${group}"
  run_cmd "rbd --cluster ${replay_destination} group snap info ${pool}/${group}@snap1 --format xml"
  test "$(xmlstarlet sel -t -v '//group_snapshot/state' "${CMD_STDOUT}")" = created || fail "user group snapshot did not finish after resync"
  test "$(xmlstarlet sel -t -v 'count(//group_snapshot/images/image)' "${CMD_STDOUT}")" = 2 || fail "user group snapshot lost a member after resync"

  group_snap_remove "${replay_source}" "${pool}/${group}" snap1
  mirror_group_snapshot "${replay_source}" "${pool}/${group}"
  wait_for_group_synced "${replay_source}" "${pool}/${group}" "${replay_destination}" "${pool}/${group}"
  group_image_remove "${replay_source}" "${pool}/${group}" "${pool}/img2"
  wait_for_group_synced "${replay_source}" "${pool}/${group}" "${replay_destination}" "${pool}/${group}"
  disable_mirror "${replay_source}" "${pool}" img2
  wait_for_image_present "${replay_destination}" "${pool}" img2 deleted
  mirror_group_disable "${replay_source}" "${pool}/${group}"
  group_remove "${replay_source}" "${pool}/${group}"
  wait_for_group_not_present "${replay_destination}" "${pool}" "${group}"
  for image in img1 img2; do
    image_remove "${replay_source}" "${pool}/${image}"
  done
  stop_mirrors "${primary_cluster}"
  stop_mirrors "${secondary_cluster}"
}

declare -a test_user_group_snapshot_membership_after_attach_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}")

test_user_group_snapshot_membership_after_attach_scenarios=1

# Test sequence:
# 1. Create snap1 with img1 and img2, then add img3 and create snap2.
# 2. Enable group mirroring and wait for both user snapshots to sync.
# 3. Attach standalone-mirrored img4, create snap3, and sync a mirror snapshot.
# 4. Wait for the first secondary mirror snapshot to be pruned.
# 5. Check all three user snapshots, resync the secondary, and check again.
# Expected: All user snapshots are CREATED before and after resync. snap1 has
#   img1 and img2, snap2 also has img3, and snap3 also has img4.
test_user_group_snapshot_membership_after_attach()
{
  skip_without_dynamic_groups "${FUNCNAME[0]}" && return 0

  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group=user-snapshot-membership
  local first_mirror_snap_id group_id_before image phase snap_index members
  local -a expected_members=("img1 img2" "img1 img2 img3" "img1 img2 img3 img4")

  start_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"
  group_create "${primary_cluster}" "${pool}/${group}"
  for image in img1 img2; do
    image_create "${primary_cluster}" "${pool}/${image}"
    write_image "${primary_cluster}" "${pool}" "${image}" 256 4096
    group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image}"
  done
  group_snap_create "${primary_cluster}" "${pool}/${group}" snap1
  image_create "${primary_cluster}" "${pool}/img3"
  write_image "${primary_cluster}" "${pool}" img3 256 4096
  group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/img3"
  group_snap_create "${primary_cluster}" "${pool}/${group}" snap2
  mirror_group_enable "${primary_cluster}" "${pool}/${group}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group}" first_mirror_snap_id

  image_create "${primary_cluster}" "${pool}/img4"
  write_image "${primary_cluster}" "${pool}" img4 256 4096
  enable_mirror "${primary_cluster}" "${pool}" img4 snapshot
  wait_for_image_present "${secondary_cluster}" "${pool}" img4 present
  wait_for_snapshot_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" img4
  group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/img4"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  group_snap_create "${primary_cluster}" "${pool}/${group}" snap3
  mirror_group_snapshot "${primary_cluster}" "${pool}/${group}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  wait_for_group_snap_not_present "${secondary_cluster}" "${pool}/${group}" "${first_mirror_snap_id}"

  for phase in before-resync after-resync; do
    if [ "${phase}" = after-resync ]; then
      get_id_from_group_info "${secondary_cluster}" "${pool}/${group}" group_id_before
      mirror_group_resync "${secondary_cluster}" "${pool}/${group}"
      wait_for_group_id_changed "${secondary_cluster}" "${pool}/${group}" "${group_id_before}"
      wait_for_group_present "${secondary_cluster}" "${pool}" "${group}" 4
      wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
    fi
    for snap_index in 1 2 3; do
      run_cmd "rbd --cluster ${secondary_cluster} group snap info ${pool}/${group}@snap${snap_index} --format xml"
      test "$(xmlstarlet sel -t -v '//group_snapshot/state' "${CMD_STDOUT}")" = created || fail "snap${snap_index} is incomplete ${phase}"
      members=$(xmlstarlet sel -t -m '//group_snapshot/images/image' -v image_name -n "${CMD_STDOUT}" | sort | xargs)
      test "${members}" = "${expected_members[$((snap_index - 1))]}" || fail "snap${snap_index} has incorrect members ${phase}: ${members}"
    done
  done
  for image in img1 img2 img3 img4; do
    compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image}"
  done

  mirror_group_disable "${primary_cluster}" "${pool}/${group}"
  group_remove "${primary_cluster}" "${pool}/${group}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"
  for image in img1 img2 img3 img4; do
    image_remove "${primary_cluster}" "${pool}/${image}"
  done
  stop_mirrors "${primary_cluster}"
  stop_mirrors "${secondary_cluster}"
}

declare -a test_resync_after_standalone_detach_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}")

test_resync_after_standalone_detach_scenarios=1

# Test sequence:
# 1. Sync a mirrored group with one regular member and detached_image.
# 2. Detach detached_image and wait for the new membership to sync.
# 3. Resync the secondary while the old membership snapshot has no peer UUIDs.
#    Check that it selects the newer one-member snapshot and completes.
# 4. Stop the secondary daemon, force-promote, restart it, then demote and
#   resync the old primary.
# 5. Force-promote detached_image on the secondary and demote its old primary.
# 6. Resync detached_image and compare its recreated copy with the new primary.
# Expected: The group keeps one member. detached_image has standalone ownership
#   on both sites, and image resync recreates it with matching data.
test_resync_after_standalone_detach()
{
  skip_without_dynamic_groups "${FUNCNAME[0]}" && return 0

  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local group_id_before_resync old_image_id initial_group_snap_id

  start_mirrors "${primary_cluster}"
  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" 1
  image_create "${primary_cluster}" "${pool}/detached_image"
  write_image "${primary_cluster}" "${pool}" detached_image 256 4096
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" 1
  group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/detached_image"
  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"

  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" initial_group_snap_id
  group_image_remove "${primary_cluster}" "${pool}/${group0}" "${pool}/detached_image"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" 1
  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"

  # Keep the old snapshot present but unlinked, so bootstrap must skip it.
  run_cmd "rbd --cluster ${primary_cluster} group snap ls --format xml ${pool}/${group0}"
  test "$(xmlstarlet sel -t -v "count(//group_snap[id='${initial_group_snap_id}'])" "${CMD_STDOUT}")" = 1 || { fail "old membership snapshot is missing"; return 1; }
  test "$(xmlstarlet sel -t -v "count(//group_snap[id='${initial_group_snap_id}']/namespace/mirror_peer_uuids/peer_uuid)" "${CMD_STDOUT}")" = 0 || { fail "old membership snapshot still has mirror peers"; return 1; }
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before_resync
  mirror_group_resync "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_id_changed "${secondary_cluster}" "${pool}/${group0}" "${group_id_before_resync}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" 1
  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"

  stop_mirrors "${secondary_cluster}"
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" --force
  start_mirrors "${secondary_cluster}"
  mirror_group_demote "${primary_cluster}" "${pool}/${group0}"
  get_id_from_group_info "${primary_cluster}" "${pool}/${group0}" group_id_before_resync
  mirror_group_resync "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_id_changed "${primary_cluster}" "${pool}/${group0}" "${group_id_before_resync}"
  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" 1
  wait_for_group_synced "${secondary_cluster}" "${pool}/${group0}" "${primary_cluster}" "${pool}/${group0}"

  old_image_id=$(get_image_id "${primary_cluster}" "${pool}" detached_image)
  promote_image "${secondary_cluster}" "${pool}" detached_image --force
  demote_image "${primary_cluster}" "${pool}" detached_image
  write_image "${secondary_cluster}" "${pool}" detached_image 256 4096
  run_cmd "rbd --cluster ${secondary_cluster} mirror image snapshot ${pool}/detached_image"
  run_cmd "rbd --cluster ${primary_cluster} mirror image resync ${pool}/detached_image"
  wait_for_image_present "${primary_cluster}" "${pool}" detached_image deleted "${old_image_id}"
  wait_for_image_present "${primary_cluster}" "${pool}" detached_image present
  wait_for_replay_complete "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" detached_image
  compare_images "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" detached_image

  mirror_group_disable "${secondary_cluster}" "${pool}/${group0}"
  group_remove "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  images_remove "${secondary_cluster}" "${pool}/${image_prefix}" 1
  mirror_image_disable "${secondary_cluster}" "${pool}/detached_image"
  wait_for_image_present "${primary_cluster}" "${pool}" detached_image deleted
  image_remove "${secondary_cluster}" "${pool}/detached_image"
  wait_for_no_keys "${primary_cluster}"
  wait_for_no_keys "${secondary_cluster}"
  stop_mirrors "${primary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

declare -a test_demote_snap_sync_after_restart_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 'wait_after_restart' 2)

test_demote_snap_sync_after_restart_scenarios=1

# Test sequence:
# 1. Sync a mirrored group, write more data and demote the primary.
# 2. Kill the secondary daemon while copying the demotion snapshot, then restart.
# 3. Wait for that snapshot to finish and compare the image data before promotion.
# 4. Promote the secondary and wait for its snapshot to sync before group removal.
# Expected: The interrupted copy resumes correctly and both sites finish cleanup.
test_demote_snap_sync_after_restart()
{
  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local scenario=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift

  start_mirrors "${primary_cluster}"

  group_create "${primary_cluster}" "${pool}/${group0}"
  images_create "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}" 1G
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped'
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  write_image "${primary_cluster}" "${pool}" "${image_prefix}1" 256 4194304
  mirror_group_demote "${primary_cluster}" "${pool}/${group0}"
  local group_snap_id
  get_newest_complete_mirror_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" group_snap_id
  wait_for_test_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}" 1

  stop_mirrors "${secondary_cluster}" '-9'
  # check that demote snap is incomplete
  test_group_snap_sync_incomplete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"
  start_mirrors "${secondary_cluster}"

  wait_for_group_snap_sync_complete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}/${group0}" 'up+unknown'
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}/${group0}" 'up+unknown'
  compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image_prefix}1"
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_replay_started "${primary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+stopped'
  wait_for_group_synced "${secondary_cluster}" "${pool}/${group0}" "${primary_cluster}" "${pool}/${group0}"
  group_remove "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"

  images_remove "${secondary_cluster}" "${pool}/${image_prefix}" "${image_count}"
  wait_for_no_keys "${primary_cluster}"
  wait_for_no_keys "${secondary_cluster}"
  stop_mirrors "${primary_cluster}"
  check_daemon_running "${secondary_cluster}"
}

declare -a test_resync_after_incremental_attach_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}")

test_resync_after_incremental_attach_scenarios=1

# Test sequence:
# 1. Sync a two-image group with both mirror daemons running.
# 2. Attach two enabled images without waiting. Stop the peer daemon for force
#   promotion, restart it, and resync the old primary while standalone primary
#   snapshots remain.
# 3. Check recreated membership before waiting for sync, then disable the
#   group and let detached images follow remote deletion.
# Expected: Resync creates a new local group and restores the promoted group
#   membership without losing original members.
test_resync_after_incremental_attach()
{
  skip_without_dynamic_groups "${FUNCNAME[0]}" && return 0

  local primary_cluster=$1
  local secondary_cluster=$2
  local pool=$3
  local image group_id_before_resync expected_members actual_members expected_image_count
  local -A standalone_snap_ids
  local retained_standalone_snapshots=0

  # Run both daemons for attach and resync. Stop the target for promotion.
  start_mirrors "${primary_cluster}"
  group_create "${primary_cluster}" "${pool}/${group0}"
  RBD_IMAGE_FEATURES=layering images_create "${primary_cluster}" "${pool}/${image_prefix}" 2 6G
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" 2
  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" 2
  wait_for_group_synced "${primary_cluster}" "${pool}/${group0}" "${secondary_cluster}" "${pool}/${group0}"
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group0}"

  # Create and enable both images first, then attach them without waiting for sync.
  for image in img_a img_b; do
    image_create "${primary_cluster}" "${pool}/${image}"
  done
  for image in img_a img_b; do
    enable_mirror "${primary_cluster}" "${pool}" "${image}" snapshot
  done
  for image in img_a img_b; do
    run_cmd "rbd --cluster ${primary_cluster} snap list --all ${pool}/${image} --format xml --debug-rbd=0"
    standalone_snap_ids[${image}]=$(xmlstarlet sel -t -v "(//snapshots/snapshot[namespace/type='mirror' and namespace/state='primary']/id)[last()]" "${CMD_STDOUT}")
    test -n "${standalone_snap_ids[${image}]}" || fail "no standalone primary snapshot found for ${image}"
  done
  for image in img_a img_b; do
    group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image}"
  done

  stop_mirrors "${secondary_cluster}"
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" --force
  start_mirrors "${secondary_cluster}"
  mirror_group_demote "${primary_cluster}" "${pool}/${group0}"
  # Check the failure condition before resync starts deleting group snapshots.
  # Otherwise this test could pass without exercising standalone cleanup.
  for image in img_a img_b; do
    run_cmd "rbd --cluster ${primary_cluster} snap list --all ${pool}/${image} --format xml --debug-rbd=0"
    if [ "$(xmlstarlet sel -t -v "count(//snapshots/snapshot[id='${standalone_snap_ids[${image}]}' and namespace/type='mirror' and namespace/state='primary'])" "${CMD_STDOUT}")" != 0 ]; then
      retained_standalone_snapshots=$((retained_standalone_snapshots + 1))
    fi
  done
  test "${retained_standalone_snapshots}" -gt 0 || fail "standalone snapshots were already pruned; the resync cleanup failure was not reproduced"
  get_id_from_group_info "${primary_cluster}" "${pool}/${group0}" group_id_before_resync
  mirror_group_resync "${primary_cluster}" "${pool}/${group0}"

  # The latest complete snapshot decides which added images remain.
  # Resync must restore that membership on the old primary.
  run_cmd "rbd --cluster ${secondary_cluster} group image list ${pool}/${group0} --format xml"
  expected_members=$(xmlstarlet sel -t -m '//images/image' -v pool -o / -v image -n "${CMD_STDOUT}" | LC_ALL=C sort)
  test -n "${expected_members}" || fail "the promoted group has no members"
  for image in "${image_prefix}0" "${image_prefix}1"; do
    grep -Fxq "${pool}/${image}" <<< "${expected_members}" || fail "promotion lost an original member: ${image}"
  done
  expected_image_count=$(grep -c . <<< "${expected_members}")
  wait_for_group_id_changed "${primary_cluster}" "${pool}/${group0}" "${group_id_before_resync}"
  wait_for_group_present "${primary_cluster}" "${pool}" "${group0}" "${expected_image_count}"
  wait_for_group_synced "${secondary_cluster}" "${pool}/${group0}" "${primary_cluster}" "${pool}/${group0}"
  run_cmd "rbd --cluster ${primary_cluster} group image list ${pool}/${group0} --format xml"
  actual_members=$(xmlstarlet sel -t -m '//images/image' -v pool -o / -v image -n "${CMD_STDOUT}" | LC_ALL=C sort)
  test "${actual_members}" = "${expected_members}" || fail "resynced group membership differs from the promoted group"

  mirror_group_disable "${secondary_cluster}" "${pool}/${group0}"
  group_remove "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  for image in "${image_prefix}0" "${image_prefix}1" img_a img_b; do
    if try_cmd "rbd --cluster ${secondary_cluster} info ${pool}/${image} --format xml"; then
      # Rollback can leave an added image standalone on the promoted site.
      if [ "$(xmlstarlet sel -t -v "count(//mirroring[state='enabled'])" "${CMD_STDOUT}")" != 0 ]; then
        if [ "$(xmlstarlet sel -t -v '//mirroring/primary' "${CMD_STDOUT}")" = false ]; then
          wait_for_image_present "${secondary_cluster}" "${pool}" "${image}" 'deleted'
          continue
        fi
        mirror_image_disable "${secondary_cluster}" "${pool}/${image}" --force
        wait_for_image_present "${primary_cluster}" "${pool}" "${image}" 'deleted'
      fi
      image_remove "${secondary_cluster}" "${pool}/${image}"
    fi
  done
}

declare -a test_rollback_after_add_image_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 2 'keep_attached')
declare -a test_rollback_after_add_image_2=("${CLUSTER2}" "${CLUSTER1}" "${pool0}" "${image_prefix}" 2 'detach_old_primary')

test_rollback_after_add_image_scenarios='1 2'

# Test sequence:
# 1. Sync a group and a standalone image, write new data to that image, attach
#   it and interrupt its membership snapshot.
# 2. Force-promote the peer, check incomplete snapshots on all three images
#   are removed, and promote its detached image as standalone.
# 3. Keep the image attached on the old primary, or detach it there and remove
#   the new primary's standalone copy. Demote and resync the old group.
# Expected: Resync replaces an old group-owned copy and preserves an outside
#   standalone copy. Verify standalone snapshot replay and data in both cases.
test_rollback_after_add_image()
{
  skip_without_dynamic_groups "${FUNCNAME[0]}" && return 0

  local primary_cluster=$1 ; shift
  local secondary_cluster=$1 ; shift
  local pool=$1 ; shift
  local image_prefix=$1 ; shift
  local image_count=$(($1*"${image_multiplier}")) ; shift
  local scenario=$1 ; shift

  local snap0='snap_0'
  check_daemon_running "${primary_cluster}" true
  check_daemon_running "${secondary_cluster}" true

  group_create "${primary_cluster}" "${pool}/${group0}"
  image_create "${primary_cluster}" "${pool}/${image_prefix}0" 1G
  image_create "${primary_cluster}" "${pool}/${image_prefix}1" 4G
  group_images_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${image_prefix}" "${image_count}"
  mirror_group_enable "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_present "${secondary_cluster}" "${pool}" "${group0}" "${image_count}"
  wait_for_group_replay_started "${secondary_cluster}" "${pool}"/"${group0}" "${image_count}"
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' "${image_count}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped'
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  write_image "${primary_cluster}" "${pool}" "${image_prefix}0" 10 4096
  write_image "${primary_cluster}" "${pool}" "${image_prefix}1" 10 4096

  create_snapshot "${primary_cluster}" "${pool}" "${image_prefix}0" "${snap0}"
  create_snapshot "${primary_cluster}" "${pool}" "${image_prefix}1" "${snap0}"
  mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}"/"${group0}"
  write_image "${primary_cluster}" "${pool}" "${image_prefix}1" 1024 4194304

  # add image to already enabled group for mirroring
  new_image=test-image-new
  image_create "${primary_cluster}" "${pool}/${new_image}" 1G
  enable_mirror "${primary_cluster}" "${pool}" "${new_image}" snapshot
  wait_for_image_replay_started "${secondary_cluster}" "${pool}" "${new_image}"
  wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${new_image}"
  local standalone_snap_id
  run_cmd "rbd --cluster ${primary_cluster} snap list --all ${pool}/${new_image} --format xml --pretty-format"
  standalone_snap_id=$(xmlstarlet sel -t -v "(//snapshots/snapshot[namespace/type='mirror' and count(namespace/mirror_peer_uuids/peer_uuid)=0]/id)[last()]" "${CMD_STDOUT}")
  test -n "${standalone_snap_id}" || fail "no standalone snapshot without peers found for ${new_image}"
  get_image_mirroring_global_id "${primary_cluster}" "${pool}/${new_image}" global_id
  write_image "${primary_cluster}" "${pool}" "${new_image}" 256 4194304
  group_image_add "${primary_cluster}" "${pool}/${group0}" "${pool}/${new_image}"
  wait_for_snap_not_present "${primary_cluster}" "${pool}" "${new_image}" "${standalone_snap_id}" || fail "standalone snapshot ${standalone_snap_id} was not removed after attaching ${new_image}"
  wait_for_image_present "${secondary_cluster}" "${pool}" "${new_image}" 'present'
  test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${new_image}" "${global_id}"
  local group_snap_id
  get_newest_created_group_snapshot_id "${primary_cluster}" "${pool}/${group0}" group_snap_id
  # make sure snapshot is present on secondary cluster
  wait_for_group_snap_present "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"

  # stop the daemon to prevent further syncing of snapshots
  stop_mirrors "${secondary_cluster}" '-9'
  # make sure the snapshot remains in an incomplete state after the daemon is stopped
  test_group_snap_sync_incomplete "${secondary_cluster}" "${pool}/${group0}" "${group_snap_id}"

  # force promote the group on the secondary - should rollback to the last complete snapshot with only two images in it.
  local old_primary_cluster
  mirror_group_promote "${secondary_cluster}" "${pool}/${group0}" '--force'

  old_primary_cluster="${primary_cluster}"
  primary_cluster="${secondary_cluster}"
  secondary_cluster="${old_primary_cluster}"

  # verify incomplete group snapshot was removed
  wait_for_group_snap_not_present "${primary_cluster}" "${pool}/${group0}" "${group_snap_id}"

  # verify incomplete per-image snapshots are removed
  local image_snap_id0
  if get_image_snapshot_with_group_snap_info "${primary_cluster}" "${pool}" "${image_prefix}0" "${group_snap_id}" image_snap_id0; then
    fail "image snapshot ${image_snap_id0} associated with group snap ${group_snap_id} still exists after force promote"
  fi

  local image_snap_id1
  if get_image_snapshot_with_group_snap_info "${primary_cluster}" "${pool}" "${image_prefix}1" "${group_snap_id}" image_snap_id1; then
    fail "image snapshot ${image_snap_id1} associated with group snap ${group_snap_id} still exists after force promote"
  fi

  local new_image_snap_id
  if get_image_snapshot_with_group_snap_info "${primary_cluster}" "${pool}" "${new_image}" "${group_snap_id}" new_image_snap_id; then
    fail "image snapshot ${new_image_snap_id} associated with group snap ${group_snap_id} still exists on ${new_image} after force promote"
  fi

  # check that we rolled back to snap0 state
  compare_image_with_snapshot "${primary_cluster}" "${pool}/${image_prefix}0" "${primary_cluster}" "${pool}/${image_prefix}0@${snap0}"
  compare_image_with_snapshot "${primary_cluster}" "${pool}/${image_prefix}1" "${primary_cluster}" "${pool}/${image_prefix}1@${snap0}"
  # The rollback only undoes the group attachment. The image remains enabled
  # for standalone mirroring with its original global image ID.
  test_image_with_global_id_present "${primary_cluster}" "${pool}" "${new_image}" "${global_id}"
  test_group_present "${primary_cluster}" "${pool}" "${group0}" 1 "${image_count}"

  # restart daemon and wait for the right status to reflect
  start_mirrors "${primary_cluster}"
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped'
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+stopped'

  # The ImageMap contains the group, its zero-weight member image entries,
  # and the detached standalone image.
  local expected_key_count=$((image_count + 2))
  local key_count
  for s in 0.1 1 2 4 8 8 16; do
    sleep "${s}"
    count_omap_keys_with_filter "${primary_cluster}" "${pool}" "rbd_mirror_leader" "image_map" key_count
    test "${key_count}" = "${expected_key_count}" && break
  done
  test "${key_count}" = "${expected_key_count}" || fail "unexpected ImageMap key count: ${key_count}"

  # Save the old image ID to distinguish replacement from preservation.
  local old_image_id
  old_image_id=$(get_image_id "${secondary_cluster}" "${pool}" "${new_image}")
  test -n "${old_image_id}" || fail "failed to get the old image ID for ${new_image}"

  # The force-promoted group left the image enabled for standalone mirroring
  # on the new primary. Promote it so it can be replayed back to the old site.
  promote_image "${primary_cluster}" "${pool}" "${new_image}" '--force'
  write_image "${primary_cluster}" "${pool}" "${new_image}" 10 4096
  local standalone_primary="${primary_cluster}"
  local standalone_secondary="${secondary_cluster}"
  if [ "${scenario}" = 'detach_old_primary' ]; then
    # Detach while the old group is primary. Discard the other standalone
    # copy explicitly; resync must preserve this site's outside image.
    group_image_remove "${secondary_cluster}" "${pool}/${group0}" "${pool}/${new_image}"
    write_image "${secondary_cluster}" "${pool}" "${new_image}" 10 4096
    mirror_image_disable "${primary_cluster}" "${pool}/${new_image}"
    image_remove "${primary_cluster}" "${pool}/${new_image}"
    standalone_primary="${secondary_cluster}"
    standalone_secondary="${primary_cluster}"
  fi

  # demote and wait for split-brain to follow
  mirror_group_demote "${secondary_cluster}" "${pool}/${group0}"
  # The two groups still have different snapshot histories.
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+error' "${image_count}" 'split-brain'

  # resync and verify status of mirror group snapshot
  local group_id_before_resync
  get_id_from_group_info "${secondary_cluster}" "${pool}/${group0}" group_id_before_resync
  mirror_group_resync "${secondary_cluster}" "${pool}/${group0}"
  wait_for_group_id_changed  "${secondary_cluster}" "${pool}/${group0}" "${group_id_before_resync}"
  wait_for_group_synced "${primary_cluster}" "${pool}"/"${group0}" "${secondary_cluster}" "${pool}"/"${group0}"

  if [ "${scenario}" = 'keep_attached' ]; then
    # Group resync replaces its old member, then standalone replay recreates it.
    wait_for_image_present "${secondary_cluster}" "${pool}" "${new_image}" 'deleted' "${old_image_id}" || fail "old group-owned image was not removed"
    wait_for_image_present "${secondary_cluster}" "${pool}" "${new_image}" 'present' || fail "standalone image was not recreated"
    test "$(get_image_id "${secondary_cluster}" "${pool}" "${new_image}")" != "${old_image_id}" || fail "old group-owned image ID was reused"
  else
    test "$(get_image_id "${secondary_cluster}" "${pool}" "${new_image}")" = "${old_image_id}" || fail "resync replaced the outside standalone image"
    run_cmd "rbd --cluster ${secondary_cluster} snap ls --all ${pool}/${new_image} --format xml"
    test "$(xmlstarlet sel -t -v "count(//snapshot/namespace[group_snap_id!=''])" "${CMD_STDOUT}")" = 0 || fail "old mirror group snapshots remain on the standalone image"
  fi
  test_image_with_global_id_present "${standalone_primary}" "${pool}" "${new_image}" "${global_id}"
  wait_for_replay_complete "${standalone_secondary}" "${standalone_primary}" "${pool}" "${pool}" "${new_image}"
  test_image_with_global_id_present "${standalone_secondary}" "${pool}" "${new_image}" "${global_id}"
  compare_images "${standalone_secondary}" "${standalone_primary}" "${pool}" "${pool}" "${new_image}"

  # TEST group membership has 2 images only and the respective groups reflect right mirror status
  wait_for_group_status_in_pool_dir "${primary_cluster}" "${pool}"/"${group0}" 'up+stopped' ${image_count}
  wait_for_group_status_in_pool_dir "${secondary_cluster}" "${pool}"/"${group0}" 'up+replaying' ${image_count}

  # cleanup
  mirror_group_disable "${primary_cluster}" "${pool}/${group0}"
  group_remove "${primary_cluster}" "${pool}/${group0}"
  wait_for_group_not_present "${primary_cluster}" "${pool}" "${group0}"
  wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group0}"
  mirror_image_disable "${standalone_primary}" "${pool}/${new_image}"
  wait_for_image_present "${standalone_secondary}" "${pool}" "${new_image}" 'deleted'
  image_remove "${standalone_primary}" "${pool}/${new_image}"
  images_remove "${primary_cluster}" "${pool}/${image_prefix}" "${image_count}"
}

declare -a test_combined_membership_failover_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}")

test_combined_membership_failover_scenarios=1

# Test sequence:
# 1. Sync img1-img3 as a group and img4-img5 as standalone images on Site A.
# 2. Attach img4 and detach img3, syncing each membership change to Site B.
# 3. Stop Site B's mirror daemon, attach img5 on Site A, then force-promote
#    the older group and standalone img5 on Site B. Demote and resync Site A.
# 4. Attach img5 on Site B. Detach img1, force-promote it on Site A, demote
#    its Site B copy and resync that standalone image.
# 5. Demote the group on Site B, promote it on Site A, and attach img3/img1.
# 6. Detach img2, demote the group on Site A and promote it on Site B.
#    Demote standalone img2 on Site A and wait for up+unknown on both sites.
#    Site B may report a demoted source or a source that is not primary.
#    Then promote img2 on Site B and reattach it.
# Expected: Both sites reach each exact membership, retain all five global
#   image-ids and matching data, and finish with all five images in the group.
test_combined_membership_failover()
{
  skip_without_dynamic_groups "${FUNCNAME[0]}" && return 0

  local site_a=$1 ; shift
  local site_b=$1 ; shift
  local pool=$1 ; shift
  local group=combined-membership
  local group_primary="${site_a}" group_secondary="${site_b}"
  local image cluster phase expected_members actual_members global_id
  local group_id_before unsynced_snap_id old_img5_id old_img1_id outside_img3_id
  local source destination
  local -a expected_images
  local -A global_ids standalone_primary

  start_mirrors "${site_a}"
  start_mirrors "${site_b}"
  group_create "${site_a}" "${pool}/${group}"
  for image in img1 img2 img3; do
    image_create "${site_a}" "${pool}/${image}"
    write_image "${site_a}" "${pool}" "${image}" 256 4096
    group_image_add "${site_a}" "${pool}/${group}" "${pool}/${image}"
  done
  mirror_group_enable "${site_a}" "${pool}/${group}"
  wait_for_group_synced "${site_a}" "${pool}/${group}" "${site_b}" "${pool}/${group}"
  for image in img4 img5; do
    image_create "${site_a}" "${pool}/${image}"
    write_image "${site_a}" "${pool}" "${image}" 256 4096
    enable_mirror "${site_a}" "${pool}" "${image}" snapshot
    wait_for_image_present "${site_b}" "${pool}" "${image}" present
    wait_for_replay_complete "${site_b}" "${site_a}" "${pool}" "${pool}" "${image}"
  done
  for image in img1 img2 img3 img4 img5; do
    get_image_mirroring_global_id "${site_a}" "${pool}/${image}" global_id
    global_ids[${image}]="${global_id}"
  done
  standalone_primary[img5]="${site_a}"

  for phase in synced_changes unsynced_attach standalone_failover group_failback second_detach final_reattach; do
    testlog "Combined membership phase: ${phase}"
    case "${phase}" in
      synced_changes)
        group_image_add "${site_a}" "${pool}/${group}" "${pool}/img4"
        wait_for_group_synced "${site_a}" "${pool}/${group}" "${site_b}" "${pool}/${group}"
        group_image_remove "${site_a}" "${pool}/${group}" "${pool}/img3"
        standalone_primary[img3]="${site_a}"
        expected_members='img1 img2 img4'
        ;;
      unsynced_attach)
        # img5 already exists as standalone on Site B. Keep its attach snapshot
        # off that site so force promotion must retain the older membership.
        stop_mirrors "${site_b}"
        group_image_add "${site_a}" "${pool}/${group}" "${pool}/img5"
        get_newest_complete_mirror_group_snapshot_id "${site_a}" "${pool}/${group}" unsynced_snap_id
        test_group_snap_present "${site_b}" "${pool}/${group}" "${unsynced_snap_id}" 0
        old_img5_id=$(get_image_id "${site_a}" "${pool}" img5)
        outside_img3_id=$(get_image_id "${site_a}" "${pool}" img3)
        mirror_group_promote "${site_b}" "${pool}/${group}" --force
        promote_image "${site_b}" "${pool}" img5 --force
        write_image "${site_b}" "${pool}" img5 256 4096
        mirror_image_snapshot "${site_b}" "${pool}" img5
        start_mirrors "${site_b}"
        wait_for_group_present "${site_b}" "${pool}" "${group}" 3
        mirror_group_demote "${site_a}" "${pool}/${group}"
        get_id_from_group_info "${site_a}" "${pool}/${group}" group_id_before
        mirror_group_resync "${site_a}" "${pool}/${group}"
        wait_for_group_id_changed "${site_a}" "${pool}/${group}" "${group_id_before}"
        wait_for_group_synced "${site_b}" "${pool}/${group}" "${site_a}" "${pool}/${group}"
        wait_for_image_present "${site_a}" "${pool}" img5 deleted "${old_img5_id}"
        wait_for_image_present "${site_a}" "${pool}" img5 present
        test "$(get_image_id "${site_a}" "${pool}" img5)" != "${old_img5_id}" || { fail "img5's old group-owned copy was not replaced"; return 1; }
        test "$(get_image_id "${site_a}" "${pool}" img3)" = "${outside_img3_id}" || { fail "group resync replaced standalone img3"; return 1; }
        wait_for_replay_complete "${site_a}" "${site_b}" "${pool}" "${pool}" img5
        compare_images "${site_b}" "${site_a}" "${pool}" "${pool}" img5
        wait_for_group_image_add "${site_b}" "${pool}/${group}" "${pool}/img5"
        unset 'standalone_primary[img5]'
        group_primary="${site_b}"
        group_secondary="${site_a}"
        expected_members='img1 img2 img4 img5'
        ;;
      standalone_failover)
        group_image_remove "${site_b}" "${pool}/${group}" "${pool}/img1"
        mirror_group_snapshot_and_wait_for_sync_complete "${site_a}" "${site_b}" "${pool}/${group}"
        wait_for_group_present "${site_a}" "${pool}" "${group}" 3
        wait_for_replay_complete "${site_a}" "${site_b}" "${pool}" "${pool}" img1
        old_img1_id=$(get_image_id "${site_b}" "${pool}" img1)
        stop_mirrors "${site_a}"
        promote_image "${site_a}" "${pool}" img1 --force
        write_image "${site_a}" "${pool}" img1 256 4096
        mirror_image_snapshot "${site_a}" "${pool}" img1
        demote_image "${site_b}" "${pool}" img1
        start_mirrors "${site_a}"
        run_cmd "rbd --cluster ${site_b} mirror image resync ${pool}/img1"
        wait_for_image_present "${site_b}" "${pool}" img1 deleted "${old_img1_id}"
        wait_for_image_present "${site_b}" "${pool}" img1 present
        standalone_primary[img1]="${site_a}"
        expected_members='img2 img4 img5'
        ;;
      group_failback)
        mirror_group_demote "${site_b}" "${pool}/${group}"
        wait_for_group_synced "${site_b}" "${pool}/${group}" "${site_a}" "${pool}/${group}"
        mirror_group_promote "${site_a}" "${pool}/${group}"
        wait_for_group_image_add "${site_a}" "${pool}/${group}" "${pool}/img3"
        wait_for_group_image_add "${site_a}" "${pool}/${group}" "${pool}/img1"
        unset 'standalone_primary[img3]' 'standalone_primary[img1]'
        group_primary="${site_a}"
        group_secondary="${site_b}"
        expected_members='img1 img2 img3 img4 img5'
        ;;
      second_detach)
        group_image_remove "${site_a}" "${pool}/${group}" "${pool}/img2"
        mirror_group_snapshot_and_wait_for_sync_complete "${site_b}" "${site_a}" "${pool}/${group}"
        wait_for_group_present "${site_b}" "${pool}" "${group}" 4
        wait_for_replay_complete "${site_b}" "${site_a}" "${pool}" "${pool}" img2
        # Site A is the current group primary here, so demote it before
        # promoting the group on Site B.
        mirror_group_demote "${site_a}" "${pool}/${group}"
        wait_for_group_synced "${site_a}" "${pool}/${group}" "${site_b}" "${pool}/${group}"
        mirror_group_promote "${site_b}" "${pool}/${group}"
        demote_image "${site_a}" "${pool}" img2
        wait_for_snapshot_sync_complete "${site_b}" "${site_a}" "${pool}" "${pool}" img2
        wait_for_status_in_pool_dir "${site_a}" "${pool}" img2 'up+unknown'
        wait_for_status_in_pool_dir "${site_b}" "${pool}" img2 'up+unknown' 'remote image \(demoted\|is not primary\)'
        promote_image "${site_b}" "${pool}" img2 ''
        write_image "${site_b}" "${pool}" img2 256 4096
        standalone_primary[img2]="${site_b}"
        group_primary="${site_b}"
        group_secondary="${site_a}"
        expected_members='img1 img3 img4 img5'
        ;;
      final_reattach)
        wait_for_group_image_add "${site_b}" "${pool}/${group}" "${pool}/img2"
        unset 'standalone_primary[img2]'
        expected_members='img1 img2 img3 img4 img5'
        ;;
    esac

    wait_for_group_synced "${group_primary}" "${pool}/${group}" "${group_secondary}" "${pool}/${group}"
    read -r -a expected_images <<< "${expected_members}"
    for cluster in "${site_a}" "${site_b}"; do
      wait_for_group_present "${cluster}" "${pool}" "${group}" "${#expected_images[@]}"
      run_cmd "rbd --cluster ${cluster} group image list ${pool}/${group} --format xml"
      actual_members=$(xmlstarlet sel -t -m '//images/image' -v image -n "${CMD_STDOUT}" | LC_ALL=C sort | xargs)
      test "${actual_members}" = "${expected_members}" || { fail "unexpected membership on ${cluster} after ${phase}: ${actual_members}"; return 1; }
      for image in img1 img2 img3 img4 img5; do
        test_image_with_global_id_present "${cluster}" "${pool}" "${image}" "${global_ids[${image}]}"
      done
    done
    for image in img1 img2 img3 img4 img5; do
      source="${standalone_primary[${image}]:-${group_primary}}"
      destination="${site_a}"
      test "${source}" = "${site_a}" && destination="${site_b}"
      if [ -n "${standalone_primary[${image}]:-}" ]; then
        wait_for_replay_complete "${destination}" "${source}" "${pool}" "${pool}" "${image}"
      fi
      compare_images "${source}" "${destination}" "${pool}" "${pool}" "${image}"
    done
  done

  mirror_group_disable "${group_primary}" "${pool}/${group}"
  group_remove "${group_primary}" "${pool}/${group}"
  wait_for_group_not_present "${group_secondary}" "${pool}" "${group}"
  for image in img1 img2 img3 img4 img5; do
    image_remove "${group_primary}" "${pool}/${image}"
    wait_for_image_present "${group_secondary}" "${pool}" "${image}" deleted
  done
  wait_for_no_keys "${site_a}"
  wait_for_no_keys "${site_b}"
  stop_mirrors "${site_a}"
  stop_mirrors "${site_b}"
}

declare -a test_multi_daemon_group_moves_1=("${CLUSTER2}" "${CLUSTER1}" "${pool0}")
test_multi_daemon_group_moves_scenarios=1

# Test sequence:
# 1. Start three daemons per cluster. Create three groups with two images each,
#    plus three standalone mirrored images. Sync all nine images and check that
#    at least two daemons own groups. Save each image's global ID.
# 2. Find a standalone image whose daemon differs from a destination group's
#    daemon. Attach it and require its replayer to move to that group's daemon.
# 3. Move two images through all three groups. For each move, check the standalone
#    replayer after detach and wait for old group snapshots to be removed on both
#    sites. Attach and check the image replayer on the destination group's daemon.
# 4. Kill a daemon that owns a group. Check that the group and all its members
#    recover together on a surviving daemon. Restart the killed daemon and
#    check all assignments again.
# 5. Restart every daemon on both clusters. Check recovered assignments, then
#    move an image to another group and detach it to a standalone replayer again.
# 6. Write new data to all images, sync it, compare both copies, and check that
#    group moves and restarts preserved the images' original global IDs.
# 7. Disable mirroring for a standalone image and check that its secondary copy
#    and replayer disappear. Write more data, enable mirroring again, and verify
#    a running standalone replayer and matching data. Remove all test objects.
#
# After every attach, detach, failover, and restart, check all live secondary
# daemons: each group and enabled image has exactly one running replayer, and
# every attached image runs on its group's daemon. Detached images may stay on
# their old daemon or move to another live daemon according to load balancing.
#
# The runner uses three daemons when RBD_MIRROR_INSTANCES is less than two.
# Set RBD_MIRROR_INSTANCES to two or more to choose a different instance count.
test_multi_daemon_group_moves()
{
  skip_without_dynamic_groups "${FUNCNAME[0]}" && return 0
  local primary_cluster=$1 secondary_cluster=$2 pool=$3
  local group image target_group daemon_instance candidate_group image_daemon target_group_daemon global_id
  local image_index=0
  local -a groups=(test-group0 test-group1 test-group2)
  # Track expected membership, actual daemon assignments, and original global IDs.
  local -A image_membership=() expected_groups=() replayer_daemons=() image_global_ids=()
  # Remove the default 300-second wait before normal load balancing can move
  # a group or standalone image again. Daemon failover bypasses this wait.
  local RBD_MIRROR_ARGS="${RBD_MIRROR_ARGS} --rbd-mirror-image-policy-migration-throttle=0"

  # Restart both clusters' daemons with the test settings.
  stop_mirrors "${primary_cluster}"
  stop_mirrors "${secondary_cluster}"
  start_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"

  # Create and sync three mirrored groups with two images each.
  for group in "${groups[@]}"; do
    expected_groups["$group"]=1
    group_create "${primary_cluster}" "${pool}/${group}"
    for image in "test-image${image_index}" "test-image$((image_index + 1))"; do
      image_create "${primary_cluster}" "${pool}/${image}" 32M
      write_image "${primary_cluster}" "${pool}" "${image}" 8 4096
      group_image_add "${primary_cluster}" "${pool}/${group}" "${pool}/${image}"
      image_membership[${image}]=${group}
    done
    image_index=$((image_index + 2))
    mirror_group_enable "${primary_cluster}" "${pool}/${group}"
    wait_for_group_synced "${primary_cluster}" "${pool}/${group}" "${secondary_cluster}" "${pool}/${group}"
  done
  # Create and sync three standalone mirrored images.
  for image in standalone-image0 standalone-image1 standalone-image2; do
    image_create "${primary_cluster}" "${pool}/${image}" 32M
    write_image "${primary_cluster}" "${pool}" "${image}" 8 4096
    enable_mirror "${primary_cluster}" "${pool}" "${image}" snapshot
    wait_for_image_present "${secondary_cluster}" "${pool}" "${image}" present
    wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image}"
    image_membership[${image}]=standalone
  done

  # Check that groups are spread across at least two daemons.
  wait_for_group_replayer_assignment "${secondary_cluster}" "${pool}" expected_groups image_membership replayer_daemons -1 2

  # Save image IDs to check that moves and restarts keep the same images.
  for image in "${!image_membership[@]}"; do
    get_image_mirroring_global_id "${primary_cluster}" "${pool}/${image}" global_id
    image_global_ids[${image}]=${global_id}
  done

  # Choose a destination group on a different daemon from the image.
  image=standalone-image0
  image_daemon=${replayer_daemons[image:${image}]}
  target_group=
  for candidate_group in "${groups[@]}"; do
    if [ "${replayer_daemons[group:${candidate_group}]}" != "${image_daemon}" ]; then
      target_group=${candidate_group}
      break
    fi
  done
  test -n "${target_group}" || { fail "no cross-daemon attach candidate"; return 1; }
  # Attach the image and check that its replayer moves to the group's daemon.
  target_group_daemon=${replayer_daemons[group:${target_group}]}
  testlog "Attach ${image} from instance ${image_daemon} to ${target_group} on instance ${target_group_daemon}"
  group_image_move "${primary_cluster}" "${secondary_cluster}" "${pool}" "${image}" "${target_group}" expected_groups image_membership replayer_daemons
  test "${replayer_daemons[image:${image}]}" = "${target_group_daemon}" || {
    fail "cross-daemon attach did not move ${image} to instance ${target_group_daemon}"; return 1;
  }

  # Move two images through all groups, checking detach and attach each time.
  for image in standalone-image0 test-image0; do
    for target_group in "${groups[@]}"; do
      group_image_move "${primary_cluster}" "${secondary_cluster}" "${pool}" "${image}" "${target_group}" expected_groups image_membership replayer_daemons
    done
  done

  # Kill a group owner and check recovery on the remaining daemons.
  daemon_instance=${replayer_daemons[group:${target_group}]}
  stop_mirror "${secondary_cluster}:${daemon_instance}" -9
  wait_for_group_replayer_assignment "${secondary_cluster}" "${pool}" expected_groups image_membership replayer_daemons "${daemon_instance}"

  # Restart the failed daemon and check for duplicate replayers.
  start_mirror "${secondary_cluster}:${daemon_instance}"
  wait_for_group_replayer_assignment "${secondary_cluster}" "${pool}" expected_groups image_membership replayer_daemons

  # Restart all daemons and check group and image ownership.
  stop_mirrors "${secondary_cluster}"
  stop_mirrors "${primary_cluster}"
  start_mirrors "${primary_cluster}"
  start_mirrors "${secondary_cluster}"
  wait_for_group_replayer_assignment "${secondary_cluster}" "${pool}" expected_groups image_membership replayer_daemons

  # Check group moves and standalone detach after restart.
  group_image_move "${primary_cluster}" "${secondary_cluster}" "${pool}" standalone-image0 "${groups[0]}" expected_groups image_membership replayer_daemons
  group_image_move "${primary_cluster}" "${secondary_cluster}" "${pool}" standalone-image0 standalone expected_groups image_membership replayer_daemons

  # Write new data to all images and sync standalone images.
  for image in "${!image_membership[@]}"; do
    write_image "${primary_cluster}" "${pool}" "${image}" 8 4096
    if [ "${image_membership[${image}]}" = standalone ]; then
      wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image}"
    fi
  done

  # Sync the new data in all groups.
  for group in "${groups[@]}"; do
    mirror_group_snapshot_and_wait_for_sync_complete "${secondary_cluster}" "${primary_cluster}" "${pool}/${group}"
  done

  # Check image IDs and data on both clusters.
  for image in "${!image_membership[@]}"; do
    test_image_with_global_id_present "${primary_cluster}" "${pool}" "${image}" "${image_global_ids[${image}]}"
    test_image_with_global_id_present "${secondary_cluster}" "${pool}" "${image}" "${image_global_ids[${image}]}"
    compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image}"
  done

  # Disable standalone mirroring and check that its secondary copy is removed.
  image=standalone-image0
  mirror_image_disable "${primary_cluster}" "${pool}/${image}"
  image_membership[${image}]=disabled
  wait_for_image_present "${secondary_cluster}" "${pool}" "${image}" deleted
  wait_for_group_replayer_assignment "${secondary_cluster}" "${pool}" expected_groups image_membership replayer_daemons

  # Re-enable mirroring and check that new data reaches the secondary.
  write_image "${primary_cluster}" "${pool}" "${image}" 8 4096
  enable_mirror "${primary_cluster}" "${pool}" "${image}" snapshot
  image_membership[${image}]=standalone
  wait_for_image_present "${secondary_cluster}" "${pool}" "${image}" present
  wait_for_replay_complete "${secondary_cluster}" "${primary_cluster}" "${pool}" "${pool}" "${image}"
  wait_for_group_replayer_assignment "${secondary_cluster}" "${pool}" expected_groups image_membership replayer_daemons
  compare_images "${primary_cluster}" "${secondary_cluster}" "${pool}" "${pool}" "${image}"

  # Disable group mirroring and remove the groups.
  for group in "${groups[@]}"; do
    mirror_group_disable "${primary_cluster}" "${pool}/${group}"
    wait_for_group_not_present "${secondary_cluster}" "${pool}" "${group}"
    group_remove "${primary_cluster}" "${pool}/${group}"
  done

  # Remove all images and wait for their secondary copies to disappear.
  for image in "${!image_membership[@]}"; do
    if [ "${image_membership[${image}]}" = standalone ]; then
      mirror_image_disable "${primary_cluster}" "${pool}/${image}"
    fi
    image_remove "${primary_cluster}" "${pool}/${image}"
    wait_for_image_present "${secondary_cluster}" "${pool}" "${image}" deleted
  done

  # Wait for image-map cleanup and stop all daemons.
  wait_for_no_keys "${primary_cluster}"
  wait_for_no_keys "${secondary_cluster}"
  stop_mirrors "${primary_cluster}"
  stop_mirrors "${secondary_cluster}"
}

check_for_no_keys()
{
  local primary_cluster=$1
  local secondary_cluster=$2
  local cluster pools pool key_count obj_count

  for cluster in ${primary_cluster} ${secondary_cluster}; do
    local pools
    pools=$(CEPH_ARGS='' ceph --cluster "${cluster}" osd pool ls  | grep -v "^\." | xargs)

    for pool in ${pools}; do
      # see if the rbd_mirror_leader object exists in the pool
      get_pool_obj_count "${cluster}" "${pool}" "rbd_mirror_leader" obj_count

      # if it does then check that there are no entries left in it
      if [ "$obj_count" -gt 0 ]; then
        count_omap_keys_with_filter "${cluster}" "${pool}" "rbd_mirror_leader" "image_map" key_count
        test "${key_count}" = 0 || testlog "last test left keys" 
      fi
    done
  done    
}

wait_for_no_keys()
{
  local cluster=$1
  local pools pool key_count obj_count

  local pools
  pools=$(CEPH_ARGS='' ceph --cluster "${cluster}" osd pool ls  | grep -v "^\." | xargs)

  for pool in ${pools}; do
    # see if the rbd_mirror_leader object exists in the pool
    get_pool_obj_count "${cluster}" "${pool}" "rbd_mirror_leader" obj_count

    # if it does then wait until there are no entries left in it
    if [ "${obj_count}" -gt 0 ]; then
      count_omap_keys_with_filter "${cluster}" "${pool}" "rbd_mirror_leader" "image_map" key_count
      if [ "${key_count}" -gt 0 ]; then
        for s in 0.1 1 2 4 8 8 8 8 8 8 8 8 16 16; do
          sleep "${s}"
          count_omap_keys_with_filter "${cluster}" "${pool}" "rbd_mirror_leader" "image_map" key_count
          test "${key_count}" = 0 && break
        done
        test "${key_count}" = 0 || testlog "waiting did not clear leftover entries"
      fi
    fi
  done
}

run_test()
{
  local test_name=$1
  local test_scenario=$2

  declare -n test_parameters="$test_name"_"$test_scenario"

  local primary_cluster=cluster2
  local secondary_cluster=cluster1

  if [ "${RBD_MIRROR_PRINT_TESTS}" = 'true' ]; then
    echo "${test_name}" "${test_scenario}"
    return 0;
  fi

  # Limit extra daemons to this test, existing scenarios keep their instance
  # count. Dynamic scope also makes setup create the necessary credentials.
  local RBD_MIRROR_INSTANCES=${RBD_MIRROR_INSTANCES}
  local LAST_MIRROR_INSTANCE=${LAST_MIRROR_INSTANCE}
  if [ "${test_name}" = test_multi_daemon_group_moves ]; then
    if [ -n "${RBD_MIRROR_USE_RBD_MIRROR}" ]; then
      fail "test_multi_daemon_group_moves requires managed daemons"
      return 1
    fi
    if [ "${RBD_MIRROR_INSTANCES}" -lt 2 ]; then
      RBD_MIRROR_INSTANCES=3
    fi
    LAST_MIRROR_INSTANCE=$((RBD_MIRROR_INSTANCES - 1))
  fi

  # If the tmpdir and cluster conf file exist then reuse the existing cluster 
  # but stop the daemon on the primary if it was left running by the last test
  # and check that there are no unexpected objects left
  if [ -d "${RBD_MIRROR_TEMDIR}" ] && [ -f "${RBD_MIRROR_TEMDIR}"'/cluster1.conf' ]
  then
    export RBD_MIRROR_USE_EXISTING_CLUSTER=1

    # need to call this before checking the current state
    setup_tempdir

    if [ -n "${RBD_MIRROR_SAVE_CLI_OUTPUT}" ]; then 
      # Record the test name and scenario and clear any old output in the file
      echo "Test:${test_name} Scenario:${test_scenario}" > "${TEMPDIR}/${RBD_MIRROR_SAVE_CLI_OUTPUT}"
    fi

     # if the "mirror" pool doesn't exist then call setup to recreate all the required pools
    local pool_count
    get_pool_count "${primary_cluster}" 'mirror' pool_count
    if [ 0 = "${pool_count}" ]; then
      setup
    fi
  else
    setup  
  fi

  if [ -n "${RBD_MIRROR_GLOBAL_DEBUG}" ]; then
    run_admin_cmd "ceph --cluster ${primary_cluster} config set global ${RBD_MIRROR_GLOBAL_DEBUG}" 
    run_admin_cmd "ceph --cluster ${secondary_cluster} config set global ${RBD_MIRROR_GLOBAL_DEBUG}" 
  fi  

  # A reused single-daemon cluster also needs credentials and socket paths
  # for the additional instances. Keep their keyrings in the test directory.
  if [ "${test_name}" = test_multi_daemon_group_moves ]; then
    local cluster instance keyring
    for cluster in "${primary_cluster}" "${secondary_cluster}"; do
      for instance in $(seq 0 "${LAST_MIRROR_INSTANCE}"); do
        if ! grep -Fqx "[client.${MIRROR_USER_ID_PREFIX}${instance}]" "${TEMPDIR}/${cluster}.conf"; then
          keyring="${TEMPDIR}/rbd-mirror-${cluster}-${instance}.keyring"
          CEPH_ARGS='' ceph --cluster "${cluster}" auth get-or-create \
            "client.${MIRROR_USER_ID_PREFIX}${instance}" \
            mon 'profile rbd-mirror' osd 'profile rbd' mgr 'profile rbd' \
            -o "${keyring}"
          cat >> "${TEMPDIR}/${cluster}.conf" <<EOF
[client.${MIRROR_USER_ID_PREFIX}${instance}]
    keyring = ${keyring}
    admin socket = ${TEMPDIR}/rbd-mirror.\$cluster-\$name.asok
    pid file = ${TEMPDIR}/rbd-mirror.\$cluster-\$name.pid
    log file = ${TEMPDIR}/rbd-mirror.${cluster}_daemon.${instance}.log
EOF
        fi
      done
    done
  fi

  # stop mirror daemon if it has been left running on the primary cluster
  stop_mirrors "${primary_cluster}"
  # restart mirror daemon if it has been stopped on the secondary cluster
  start_mirrors "${secondary_cluster}"

  testlog "TEST:$test_name scenario:$test_scenario parameters:" "${test_parameters[@]}"
  "$test_name" "${test_parameters[@]}"

  sleep 5

  # look at every pool on both clusters and check that there are no entries leftover in rbd_image_leader
  check_for_no_keys "${primary_cluster}" "${secondary_cluster}"
}

# exercise all scenarios that are defined for the specified test 
# optional second argument can be a list of scenarios to run
run_test_all_scenarios()
{
  local test_name=$1

  declare -n test_scenarios="$test_name"_scenarios

  # test_scenarios can either be a number or a sequence of numbers
  # in the former case it should be the number of the maximum valid scenario
  # in the later case it should be a sequence of valid scenario numbers
  # The later case is required when a non-contiguous sequnence of scenario numbers is valid
  local working_test_scenarios 
  if [[ $test_scenarios =~ ^[0-9]+$ ]]
  then
    working_test_scenarios=$(seq 1 "$test_scenarios")
  else
    working_test_scenarios=$test_scenarios
  fi

  if [ "$#" -gt 1 ]
  then
    working_test_scenarios=$2
  fi

  local loop scenario_mode_var scenario_mode
  for loop in $working_test_scenarios; do
    scenario_mode_var="${test_name}_${loop}_group_mode"
    scenario_mode=${!scenario_mode_var:-}
    if [ -n "$scenario_mode" ]; then
      # Each explicit mode scenario sets its own workflow for this call only.
      RBD_MIRROR_SUPPORT_DYNAMIC_GROUPS=$((scenario_mode - 1)) run_test "$test_name" "$loop"
    else
      run_test "$test_name" "$loop"
    fi
  done
}

# Keep existing tests in their original order, then run added dynamic coverage.
# Shared tests run once. Membership tests run both static and dynamic scenarios.
run_all_tests()
{
  run_test_all_scenarios test_empty_group
  run_test_all_scenarios test_empty_groups
  run_test_all_scenarios test_remove_non_existing_group
  run_test_all_scenarios test_create_group_mirror_then_add_images
  run_test_all_scenarios test_rollback_after_add_image
  run_test_all_scenarios test_create_group_with_images_then_mirror
  # TODO: add the capabilty to have image from different pool in the mirror group
  run_test_all_scenarios test_images_different_pools
  run_test_all_scenarios test_create_group_with_images_then_mirror_with_regular_snapshots
  run_test_all_scenarios test_create_group_with_large_image
  run_test_all_scenarios test_create_group_with_multiple_images_do_io
  run_test_all_scenarios test_mirror_group_snapshot_unlink_peer
  run_test_all_scenarios test_group_and_standalone_images_do_io
  run_test_all_scenarios test_stopped_daemon
  run_test_all_scenarios test_create_group_with_regular_snapshots_then_mirror
  run_test_all_scenarios test_image_move_group
  run_test_all_scenarios test_prune_snapshot_after_group_move
  run_test_all_scenarios test_force_promote
  run_test_all_scenarios test_resync
  run_test_all_scenarios test_multiple_mirror_group_snapshot_whilst_stopped
  run_test_all_scenarios test_create_group_with_image_remove_then_repeat
  run_test_all_scenarios test_enable_disable_repeat
  run_test_all_scenarios test_empty_group_omap_keys
  # TODO: add the capabilty to have clone images support in the mirror group
  run_test_all_scenarios test_group_with_clone_image
  run_test_all_scenarios test_interrupted_sync_restarted_daemon
  run_test_all_scenarios test_interrupted_sync
  run_test_all_scenarios test_group_snap_sync_after_user_snap_removal
  run_test_all_scenarios test_resync_after_relocate_and_force_promote
  run_test_all_scenarios test_multiple_mirror_group_snapshot_unlink_time
  run_test_all_scenarios test_force_promote_delete_group
  run_test_all_scenarios test_create_group_stop_daemon_then_recreate
  run_test_all_scenarios test_enable_mirroring_when_duplicate_group_exists
  # TODO this next test is disabled as it fails with incorrect state/description in mirror group status - issue 50
  #run_test_all_scenarios test_enable_mirroring_when_duplicate_image_exists
  run_test_all_scenarios test_odf_failover_failback
  run_test_all_scenarios test_failover_failback_loop
  run_test_all_scenarios test_resync_marker
  run_test_all_scenarios test_force_promote_before_initial_sync
  run_test_all_scenarios test_image_snapshots_with_group
  run_test_all_scenarios test_group_rename
  run_test_all_scenarios test_demote_snap_sync
  run_test_all_scenarios test_demote_snap_sync_after_restart
  # TODO this test is disabled - policing is missing for actions against groups on the secondary - not MVP
  #run_test_all_scenarios test_invalid_actions
  run_test_all_scenarios test_remote_namespace
  run_test_all_scenarios test_create_multiple_groups_do_io

  run_test_all_scenarios test_mirrored_group_add_and_remove_images
  run_test_all_scenarios test_mirrored_group_remove_all_images
  run_test_all_scenarios test_user_group_snapshot_membership_after_attach
  run_test_all_scenarios test_detach_with_user_group_snapshot
  run_test_all_scenarios test_resync_after_standalone_attach
  run_test_all_scenarios test_image_detach_before_image_creation
  run_test_all_scenarios test_resync_after_standalone_detach
  run_test_all_scenarios test_resync_after_incremental_attach
  run_test_all_scenarios test_combined_membership_failover
  run_test_all_scenarios test_multi_daemon_group_moves
}

if [ -n "${RBD_MIRROR_HIDE_BASH_DEBUGGING}" ]; then
  set -e
else  
  set -ex
fi  

# restore the arguments from the cli
set -- "${args[@]}"

for loop in $(seq 1 "${repeat_count}"); do
  if [ "${RBD_MIRROR_PRINT_TESTS}" != 'true' ]; then
    echo "run number ${loop} of ${repeat_count}"
  fi
  if [ -n "${test_name}" ]; then
    run_test_all_scenarios "$test_name" ${scenario_number:+"$scenario_number"}
  else
    run_all_tests
  fi
done

exit 0
