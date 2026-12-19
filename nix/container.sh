#!/usr/bin/env bash
# Podman/docker helpers for Nix packaging thin images.
#
# Sourced by nix/build-driver.sh alongside nix/on-host.sh (not a phase script).
# This module builds/runs nested ceph-*-thin:<distro> images; on-host.sh runs the
# same nix/rpm-inner.sh / nix/deb-inner.sh phases on the current node.
# Recipes: nix/containerfiles/Containerfile.{rpm,deb}-thin.
#
# Requires (from the driver):
#   CEPH_ROOT, DISTRO, BUILD_DIR, CEPH_VERSION, MOCK_BUILDHOST, …
#   resolve_source_date_epoch, deb_inner_env (call-time; WITH_CRIMSON for deb)
#
# shellcheck shell=bash

# Canonical RPM distro step names (build-with-container.py DistroKind).

normalize_rpm_distro() {
  local raw="${1:-}"
  case "$raw" in
    centos8|centos9|centos10|fedora43|fedora44|rocky9|rocky10)
      echo "$raw"
      ;;
    *)
      echo "error: unknown RPM distro '$raw'" >&2
      echo "valid: centos8 centos9 centos10 fedora43 fedora44 rocky9 rocky10" >&2
      exit 1
      ;;
  esac
}

normalize_deb_distro() {
  local raw="${1:-}"
  case "$raw" in
    ubuntu-noble|ubuntu-jammy)
      echo "$raw"
      ;;
    *)
      echo "error: unknown deb distro '$raw'" >&2
      echo "valid: ubuntu-noble ubuntu-jammy" >&2
      exit 1
      ;;
  esac
}

deb_codename_for() {
  case "$1" in
    ubuntu-noble) echo noble ;;
    ubuntu-jammy) echo jammy ;;
    *)
      echo "error: no codename for deb distro '$1'" >&2
      exit 1
      ;;
  esac
}

# Fixed thin-image FROM values (same as build-with-container.py DefaultImage).
rpm_base_image_for() {
  case "$1" in
    centos10) echo "quay.io/centos/centos:stream10" ;;
    centos8) echo "quay.io/centos/centos:stream8" ;;
    centos9) echo "quay.io/centos/centos:stream9" ;;
    rocky9) echo "docker.io/rockylinux/rockylinux:9" ;;
    rocky10) echo "docker.io/rockylinux/rockylinux:10" ;;
    fedora43) echo "registry.fedoraproject.org/fedora:43" ;;
    fedora44) echo "registry.fedoraproject.org/fedora:44" ;;
    *)
      echo "error: no base image for distro '$1'" >&2
      exit 1
      ;;
  esac
}

# Same bases as build-with-container.py DefaultImage.
deb_base_image_for() {
  case "$1" in
    ubuntu-noble) echo "docker.io/ubuntu:24.04" ;;
    ubuntu-jammy) echo "docker.io/ubuntu:22.04" ;;
    *)
      echo "error: no base image for deb distro '$1'" >&2
      exit 1
      ;;
  esac
}

# Apply DISTRO → thin image FROM (RPM_BASE_IMAGE) and local tag (CEPH_RPM_IMAGE).
apply_rpm_distro() {
  if [ -z "${DISTRO:-}" ]; then
    echo "error: DISTRO is not set (use a distro step, e.g. centos9)" >&2
    exit 1
  fi
  DISTRO="$(normalize_rpm_distro "$DISTRO")"
  RPM_BASE_IMAGE="$(rpm_base_image_for "$DISTRO")"
  # Distinct from legacy fat ceph-rpm:<distro> images that baked install-deps.sh.
  CEPH_RPM_IMAGE="ceph-rpm-thin:${DISTRO}"
  export DISTRO RPM_BASE_IMAGE CEPH_RPM_IMAGE
}

# Local thin packaging image tag (always ceph-rpm-thin:<distro>).
resolve_packaging_image() {
  apply_rpm_distro
  echo "$CEPH_RPM_IMAGE"
}

# DISTRO -> CODENAME, DEB_BASE_IMAGE, CEPH_DEB_IMAGE (ceph-deb-thin:<distro>).
apply_deb_distro() {
  if [ -z "${DISTRO:-}" ]; then
    echo "error: DISTRO is not set (use a deb step, e.g. ubuntu-noble)" >&2
    exit 1
  fi
  DISTRO="$(normalize_deb_distro "$DISTRO")"
  CODENAME="$(deb_codename_for "$DISTRO")"
  DEB_BASE_IMAGE="$(deb_base_image_for "$DISTRO")"
  CEPH_DEB_IMAGE="ceph-deb-thin:${DISTRO}"
  export DISTRO CODENAME DEB_BASE_IMAGE CEPH_DEB_IMAGE
}

container_runtime() {
  if [ -n "${CONTAINER_RUNTIME:-}" ]; then
    if ! command -v "$CONTAINER_RUNTIME" >/dev/null 2>&1; then
      echo "error: CONTAINER_RUNTIME='$CONTAINER_RUNTIME' not found on PATH" >&2
      exit 1
    fi
    echo "$CONTAINER_RUNTIME"
    return
  fi
  if command -v podman >/dev/null 2>&1; then
    echo podman
  elif command -v docker >/dev/null 2>&1; then
    echo docker
  else
    echo "error: packaging requires podman or docker on PATH" >&2
    exit 1
  fi
}

container_image_exists() {
  local runtime="$1" image="$2"
  "$runtime" image exists "$image" 2>/dev/null \
    || "$runtime" image inspect "$image" >/dev/null 2>&1
}

# Thin-image packaging runs as root and writes into the bind-mounted tree.
# Reclaim ownership so the invoking user can remove/rebuild outputs without sudo.
reclaim_packaging_outputs() {
  local -a paths=("$@")
  local p existing=()
  [ "$(id -u)" = 0 ] && return 0
  for p in "${paths[@]}"; do
    [ -e "$p" ] && existing+=("$p")
  done
  [ "${#existing[@]}" -eq 0 ] && return 0
  if command -v sudo >/dev/null 2>&1; then
    sudo -n chown -R "$(id -u):$(id -g)" "${existing[@]}" 2>/dev/null || true
  fi
}

# Build a thin packaging image: packaging tools only (no install-deps.sh /
# buildcontainer-setup.sh). Ceph BuildRequires are resolved later by mock.
run_packaging_image() {
  local runtime base image
  apply_rpm_distro
  runtime="$(container_runtime)"
  base="$RPM_BASE_IMAGE"
  image="$CEPH_RPM_IMAGE"

  echo "Building thin packaging image (no install-deps.sh)"
  echo "  distro: $DISTRO"
  echo "  FROM:   $base"
  echo "  tag:    $image"
  echo "  packages: git rpm-build python3 wget make mock createrepo_c podman skopeo (+ repo enablement)"

  # Empty build context under BUILD_DIR/tmp (not /tmp); tree must not be sent.
  # Recipe: nix/containerfiles/Containerfile.rpm-thin (independent of Dockerfile.build).
  local ctx
  mkdir -p "${CEPH_ROOT}/${BUILD_DIR:-build}/tmp"
  ctx="$(mktemp -d "${CEPH_ROOT}/${BUILD_DIR:-build}/tmp/ctx.XXXXXX")"
  "$runtime" build --pull \
    -t "$image" \
    --build-arg "BASE=$base" \
    -f "$CEPH_ROOT/nix/containerfiles/Containerfile.rpm-thin" "$ctx"
  rmdir "$ctx"

  if ! container_image_exists "$runtime" "$image"; then
    echo "error: image $image not found after build" >&2
    "$runtime" images >&2 || true
    exit 1
  fi
  echo "$image ready (thin packaging tools; Ceph deps via mock BuildRequires)"
}

# Build/reuse thin RPM packaging image, then callers produce SRPM/binary RPMs.
# Usage: ensure_packaging_image [force]   # force=1 rebuilds even if the tag exists
ensure_packaging_image() {
  local force="${1:-0}"
  local runtime image
  apply_rpm_distro
  runtime="$(container_runtime)"
  image="$CEPH_RPM_IMAGE"

  if [ "$force" = 1 ] || ! container_image_exists "$runtime" "$image"; then
    run_packaging_image
  else
    echo "Using existing image $image (pass force-image to rebuild)"
  fi
}

# Nested thin-image path: require mock >= 5.7 hermetic tooling in
# ceph-rpm-thin:<distro>; probe/rebuild if the image is stale.
# (On-host callers use require_host_hermetic_tools directly.)
ensure_hermetic_image_tools() {
  local runtime image
  apply_rpm_distro

  runtime="$(container_runtime)"
  image="$CEPH_RPM_IMAGE"
  if ! "$runtime" run --rm "$image" bash -lc '
    command -v mock-hermetic-repo >/dev/null &&
    command -v createrepo_c >/dev/null &&
    command -v skopeo >/dev/null &&
    command -v podman >/dev/null &&
    mock --help 2>&1 | grep -q -- --hermetic-build
  '; then
    echo "Thin image $image lacks mock hermetic tools (need mock>=5.7); rebuilding"
    run_packaging_image
  fi
}

# run_in_packaging_image [extra container args...] <phase>
# Runs nix/rpm-inner.sh <phase> inside the thin packaging image with the Ceph
# tree mounted at /src. Extra args (e.g. --privileged) go to the container runtime.
run_in_packaging_image() {
  local phase="${*: -1}"
  local runtime run_args=() image
  apply_rpm_distro
  runtime="$(container_runtime)"
  if [ "$#" -gt 1 ]; then
    run_args=("${@:1:$#-1}")
  fi

  image="$(resolve_packaging_image)"
  local sde
  sde="$(resolve_source_date_epoch)"

  echo "Using $runtime with image $image (distro=$DISTRO) for RPM packaging, phase=$phase"
  if [ -n "${MOCK_CONFIG:-}" ]; then
    echo "mock config: $MOCK_CONFIG (override)"
  else
    echo "mock config: default from DISTRO inside rpm-inner"
  fi

  # :Z is required on SELinux hosts (Fedora) so the container can write
  # dist/ and rpms/ outputs into the bind mount.
  # MOCK_CONFIG is optional; rpm-inner defaults it from DISTRO when unset/empty.
  "$runtime" run --rm -i \
    "${run_args[@]}" \
    -v "$CEPH_ROOT:/src:Z" \
    -w /src \
    -e "CEPH_VERSION=${CEPH_VERSION:?CEPH_VERSION must be set for container RPM builds}" \
    -e "DISTRO=$DISTRO" \
    -e "MOCK_CONFIG=${MOCK_CONFIG:-}" \
    -e "SOURCE_DATE_EPOCH=$sde" \
    -e "MOCK_BUILDHOST=$MOCK_BUILDHOST" \
    -e "BUILD_DIR=${BUILD_DIR:-build}" \
    -e "FOR_MAKE_CHECK=0" \
    -e "WITH_CRIMSON=${WITH_CRIMSON:-}" \
    -e "RPM_IN_CONTAINER=1" \
    "$image" \
    bash -lc "bash /src/nix/rpm-inner.sh $phase"
}

# Thin packaging image: sbuild + mmdebstrap + source-package tools. Ceph
# Build-Depends are installed by sbuild into its own chroot, not into this image.
# Each distro keeps its own distro-native sbuild (jammy ships 0.81, noble 0.85);
# both support --chroot-mode=unshare.
run_deb_packaging_image() {
  local runtime
  apply_deb_distro
  runtime="$(container_runtime)"

  echo "Building thin deb packaging image (sbuild + mmdebstrap)"
  echo "  distro: $DISTRO ($CODENAME)"
  echo "  FROM:   $DEB_BASE_IMAGE"
  echo "  tag:    $CEPH_DEB_IMAGE"

  # Empty build context under BUILD_DIR/tmp (not /tmp); tree must not be sent.
  # Recipe: nix/containerfiles/Containerfile.deb-thin.
  local ctx
  mkdir -p "${CEPH_ROOT}/${BUILD_DIR:-build}/tmp"
  ctx="$(mktemp -d "${CEPH_ROOT}/${BUILD_DIR:-build}/tmp/ctx.XXXXXX")"
  "$runtime" build --pull \
    -t "$CEPH_DEB_IMAGE" \
    --build-arg "BASE=$DEB_BASE_IMAGE" \
    --build-arg "MIRROR=${UBUNTU_MIRROR:-}" \
    -f "$CEPH_ROOT/nix/containerfiles/Containerfile.deb-thin" "$ctx"
  rmdir "$ctx"

  if ! container_image_exists "$runtime" "$CEPH_DEB_IMAGE"; then
    echo "error: image $CEPH_DEB_IMAGE not found after build" >&2
    exit 1
  fi
  echo "$CEPH_DEB_IMAGE ready (sbuild/mmdebstrap; Ceph Build-Depends via sbuild chroot)"
}

# Build/reuse ceph-deb-thin:<distro>.
# Usage: ensure_deb_packaging_image [force]   # force=1 rebuilds even if the tag exists
ensure_deb_packaging_image() {
  local force="${1:-0}"
  local runtime
  apply_deb_distro
  runtime="$(container_runtime)"
  if [ "$force" = 1 ] || ! container_image_exists "$runtime" "$CEPH_DEB_IMAGE"; then
    run_deb_packaging_image
  else
    echo "Using existing image $CEPH_DEB_IMAGE (pass force-image to rebuild)"
  fi
}

# run_in_deb_image [extra container args...] <phase>
# --privileged is required: mmdebstrap/sbuild unshare mode creates user+mount namespaces.
run_in_deb_image() {
  local phase="${*: -1}"
  local runtime
  local -a run_args=()
  apply_deb_distro
  runtime="$(container_runtime)"
  if [ "$#" -gt 1 ]; then
    run_args=("${@:1:$#-1}")
  fi
  deb_inner_env

  echo "Using $runtime with image $CEPH_DEB_IMAGE (distro=$DISTRO) for deb packaging, phase=$phase"

  "$runtime" run --rm -i --privileged \
    "${run_args[@]}" \
    -v "$CEPH_ROOT:/src:Z" \
    -w /src \
    -e "CEPH_VERSION=$CEPH_VERSION" \
    -e "DISTRO=$DISTRO" \
    -e "CODENAME=$CODENAME" \
    -e "SOURCE_DATE_EPOCH=$SOURCE_DATE_EPOCH" \
    -e "WITH_CRIMSON=${WITH_CRIMSON:-}" \
    -e "UBUNTU_MIRROR=${UBUNTU_MIRROR:-}" \
    -e "DEB_FORCE_CHROOT=${DEB_FORCE_CHROOT:-0}" \
    -e "SKIP_DEBUG_PACKAGES=${SKIP_DEBUG_PACKAGES:-}" \
    -e "BUILD_DIR=${BUILD_DIR:-build}" \
    -e "DEB_IN_CONTAINER=1" \
    "$CEPH_DEB_IMAGE" \
    bash /src/nix/deb-inner.sh "$phase"
}
