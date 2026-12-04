#!/usr/bin/env bash
#
# Shared helper for rgw workunits: resolve a single radosgw endpoint URL.
#
# Precedence (same idea as common.py rgw_endpoints()):
#   1. AWS_ENDPOINT_URL, if set
#   2. RGW_HOST, if set  -> http://${RGW_HOST}:80
#   3. ${TESTDIR}/url_file (written by the teuthology rgw task)
#
# Prints the URL to stdout. Returns 0 on success, 1 if nothing is available.

rgw_resolve_endpoint() {
  if [ -n "${AWS_ENDPOINT_URL:-}" ]; then
    printf '%s' "$AWS_ENDPOINT_URL"
    return 0
  fi
  if [ -n "${RGW_HOST:-}" ]; then
    printf 'http://%s:80' "$RGW_HOST"
    return 0
  fi
  if [ -n "${TESTDIR:-}" ] && [ -f "${TESTDIR}/url_file" ]; then
    # url_file may contain a trailing newline; strip it
    tr -d '\n' < "${TESTDIR}/url_file"
    return 0
  fi
  return 1
}
