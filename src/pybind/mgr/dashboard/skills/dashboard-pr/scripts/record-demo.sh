#!/usr/bin/env bash
# Record a PR demo of a dashboard feature against Cephalobox using Cypress.
#
# Usage:
#   record-demo.sh [--spec <demo-file>] [--skip-build] [--skip-restart] [--pause <ms>]
#
# Without --spec, the most recently modified cypress/demo/*.demo.ts is used.
#
# Output (git-ignored, under frontend/cypress/videos/):
#   <name>.mp4   Cypress recording (kept even when the run passes)
#   <name>.gif   Lightweight copy for a PR description (if ffmpeg is available)
#
# Environment:
#   CEPH_DEV_DIR   Path to the ceph-dev checkout (default: <ceph repo>/../ceph-dev)
#   DASHBOARD_URL  Dashboard base URL (default: https://localhost:8443/)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FRONTEND_DIR="$(cd "${SCRIPT_DIR}/../../../frontend" && pwd)"
REPO_ROOT="$(git -C "${SCRIPT_DIR}" rev-parse --show-toplevel)"

SPEC=""
SKIP_BUILD=false
SKIP_RESTART=false
PAUSE_MS=2500
DASHBOARD_URL="${DASHBOARD_URL:-https://localhost:8443/}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --spec) SPEC="$2"; shift 2 ;;
    --skip-build) SKIP_BUILD=true; shift ;;
    --skip-restart) SKIP_RESTART=true; shift ;;
    --pause) PAUSE_MS="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

# 1. Locate ceph-dev
CEPH_DEV="${CEPH_DEV_DIR:-${REPO_ROOT}/../ceph-dev}"
if [[ ! -f "${CEPH_DEV}/docker-compose.yml" ]]; then
  echo "ceph-dev not found at '${CEPH_DEV}'. Set CEPH_DEV_DIR." >&2
  exit 1
fi
compose() {
  podman compose -f "${CEPH_DEV}/docker-compose.yml" --project-directory "${CEPH_DEV}" "$@"
}

# IDE terminals may export ELECTRON_RUN_AS_NODE=1, which makes Cypress's Electron exit immediately.
unset ELECTRON_RUN_AS_NODE

cd "${FRONTEND_DIR}"

# Default to the newest demo spec when --spec was not given
if [[ -z "${SPEC}" ]]; then
  SPEC="$(ls -t cypress/demo/*.demo.ts 2>/dev/null | head -n 1 || true)"
  if [[ -z "${SPEC}" ]]; then
    echo "No demo spec found in ${FRONTEND_DIR}/cypress/demo/. Create one or pass --spec." >&2
    exit 1
  fi
  echo "Using demo spec: ${SPEC}"
fi

# 2. Build UI assets
if [[ "${SKIP_BUILD}" == false ]]; then
  npm ci
  npm run build
fi

# 3. Restart Cephalobox so it serves the new assets
if [[ "${SKIP_RESTART}" == false ]]; then
  compose down
  compose up -d cephalobox
fi

# 4. Wait for the dashboard (max ~10 min)
echo "Waiting for ${DASHBOARD_URL} ..."
READY=false
for _ in $(seq 1 120); do
  if curl -sk -o /dev/null --max-time 5 -w '%{http_code}' "${DASHBOARD_URL}" | grep -q '^200$'; then
    READY=true
    break
  fi
  sleep 5
done
if [[ "${READY}" != true ]]; then
  echo "Dashboard did not become ready." >&2
  exit 1
fi

# 5. Record. KEEP_VIDEO stops cypress.config.ts from deleting the video of a passing spec.
rm -f "cypress/videos/$(basename "${SPEC}")."*
npx cypress run -b electron --headless \
  --config "baseUrl=${DASHBOARD_URL},specPattern=${SPEC},retries=0" \
  --env "KEEP_VIDEO=true,DEMO_PAUSE=${PAUSE_MS}" \
  --spec "${SPEC}"

# 6. Convert for the PR (GitHub accepts MP4 up to 10 MB; a GIF is a fallback)
VIDEO="cypress/videos/$(basename "${SPEC}").mp4"
if [[ ! -f "${VIDEO}" ]]; then
  echo "No video was produced at ${VIDEO}." >&2
  exit 1
fi
if command -v ffmpeg >/dev/null 2>&1; then
  ffmpeg -y -loglevel error -i "${VIDEO}" -vf "fps=10,scale=960:-1:flags=lanczos" "${VIDEO%.mp4}.gif"
fi

echo
echo "Demo recorded:"
ls -lh "${VIDEO}" "${VIDEO%.mp4}.gif" 2>/dev/null || true
