# Helpers sourced by nvmeof workunits.

# https://tracker.ceph.com/issues/76988
# Retry a command (12 attempts, 5s apart) to give services time to settle.
retry() {
    local attempt rc=0
    for ((attempt=1; attempt<=12; attempt++)); do
        "$@" && return 0
        rc=$?
        if [ "$attempt" -lt 12 ]; then
            echo "[nvmeof.retry] '$*' failed (rc=$rc, attempt $attempt/12)," \
                 "retrying in 5s..."
            sleep 5
        fi
    done
    echo "[nvmeof.retry] '$*' still failing after 12 attempts (rc=$rc)"
    return $rc
}

# Run a command that is expected to fail (non-zero exit).
assert_fails() {
    local rc=0
    set +e
    "$@"
    rc=$?
    set -e
    if [ "$rc" -eq 0 ]; then
        echo "[nvmeof.assert_fails] ERROR: expected '$*' to fail, but it succeeded"
        return 1
    fi
    echo "[nvmeof.assert_fails] '$*' failed as expected (rc=$rc)"
}

ensure_hostnqn_file() {
    local nqn
    if [ ! -s /etc/nvme/hostnqn ]; then
        nqn=$(sudo nvme gen-hostnqn)
        echo "$nqn" | sudo tee /etc/nvme/hostnqn
    fi
}

# Keep in sync with redeploy_and_wait() in qa/tasks/nvmeof.py
redeploy_and_wait() {
    local service=$1 before total redeployed i
    before=$(ceph orch ps --service-name "$service" --refresh --format json |
        jq -c 'map({(.daemon_name): .started}) | add')
    total=$(echo "$before" | jq 'length')

    echo "[nvmeof.redeploy_and_wait] redeploying $total gateways in $service"
    ceph orch redeploy "$service"

    for ((i=1; i<=180; i++)); do
        redeployed=$(ceph orch ps --service-name "$service" --refresh --format json |
            jq --argjson before "$before" '[.[] | .daemon_name as $name | select(
                ($before | has($name))
                and .started != $before[$name]
                and .status_desc == "running")] | length')
        echo "[nvmeof.redeploy_and_wait] redeployed $redeployed/$total in $service"
        if [ "$redeployed" -eq "$total" ]; then
            return 0
        fi
        sleep 10
    done
    echo "[nvmeof.redeploy_and_wait] timed out waiting for $service"
    ceph orch ps --service-name "$service"
    return 1
}
