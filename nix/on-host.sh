#!/usr/bin/env bash
# On-host packaging helpers for Nix packaging (no nested thin image).
#
# Sourced by nix/build-driver.sh alongside nix/container.sh (not a phase script).
# Counterpart of nix/container.sh: that module builds/runs ceph-*-thin images;
# this module runs the same rpm-inner / deb-inner phases on the current node.
#
# Requires (call-time):
#   From driver: CEPH_ROOT, DISTRO, BUILD_DIR, MOCK_BUILDHOST, WITH_CRIMSON, …
#                rpm_inner_env / deb_inner_env
#                require_rpm_hermetic_artifacts (caller gates hermetic)
#   From container.sh: apply_rpm_distro / apply_deb_distro
#
# shellcheck shell=bash

# True if current node has mock hermetic tooling.

host_has_hermetic_tools() {
  command -v mock >/dev/null 2>&1 &&
    command -v mock-hermetic-repo >/dev/null 2>&1 &&
    command -v createrepo_c >/dev/null 2>&1 &&
    command -v skopeo >/dev/null 2>&1 &&
    command -v podman >/dev/null 2>&1 &&
    mock --help 2>&1 | grep -q -- --hermetic-build
}

require_host_hermetic_tools() {
  if ! host_has_hermetic_tools; then
    echo "error: on-host hermetic needs mock>=5.7, mock-hermetic-repo, createrepo_c, podman, skopeo on this node" >&2
    exit 1
  fi
}

# Mock runs host podman with HOME set to chroothome (/builddir). That path
# lives inside the chroot, so rootless podman cannot see images built under
# the real home and treats localhost/* as a registry. The chroot copy of
# /builddir is under /var/lib/mock, so the host path can point at the real home.
# Only needed for on-host hermetic-lock / hermetic (rpm-inner creates the link
# inside the thin image when RPM_IN_CONTAINER=1).
link_mock_home_for_podman() {
  local home
  home="$(getent passwd "$(id -u)" | cut -d: -f6)"
  if [ -z "$home" ] || [ ! -d "$home" ]; then
    echo "error: cannot resolve home directory for rootless podman" >&2
    exit 1
  fi
  if [ -L /builddir ]; then
    return 0
  fi
  if [ -e /builddir ]; then
    echo "error: /builddir exists and is not a symlink to ${home}" >&2
    exit 1
  fi
  sudo -n ln -sfn "$home" /builddir
}

# Same rpm-inner phase on the current node (no nested thin image / podman).
run_rpm_on_host() {
  local phase="$1"
  apply_rpm_distro
  rpm_inner_env
  MOCK_BUILDHOST="$MOCK_BUILDHOST" \
    BUILD_DIR="$BUILD_DIR" \
    RPM_IN_CONTAINER=0 \
    bash "$CEPH_ROOT/nix/rpm-inner.sh" "$phase"
}

# Tools the on-host node must provide (the thin image installs the same set).
# source phase only needs the Debian source-package toolchain.
require_host_deb_tools() {
  local phase="${1:-build}"
  local -a need=(dpkg-source dch bzip2 gzip git python3)
  case "$phase" in
    source) ;;
    hermetic-lock) need+=(sbuild mmdebstrap apt-ftparchive) ;;
    *) need+=(sbuild mmdebstrap) ;;
  esac
  local c missing=()
  for c in "${need[@]}"; do
    command -v "$c" >/dev/null 2>&1 || missing+=("$c")
  done
  if [ "${#missing[@]}" -gt 0 ]; then
    echo "error: on-host deb packaging needs: ${missing[*]}" >&2
    exit 1
  fi
  if [ "$phase" != source ]; then
    if ! sbuild --help 2>&1 | grep -q -- --chroot-mode; then
      echo "error: sbuild on this node lacks --chroot-mode (need sbuild with unshare support)" >&2
      exit 1
    fi
  fi
}

# Same deb-inner phase on the current node (no nested thin image).
run_deb_on_host() {
  local phase="$1"
  apply_deb_distro
  # Sanitize before probing tools: nix develop private TMPDIR, PERL5LIB, and
  # CC/CXX leak into mmdebstrap/sbuild/cmake (see nix/deb-inner.sh header).
  deb_inner_env
  unset PERL5LIB PERLLIB || true
  unset CC CXX CPP FC AR RANLIB \
    CFLAGS CXXFLAGS CPPFLAGS FFLAGS LDFLAGS \
    CMAKE_C_COMPILER CMAKE_CXX_COMPILER CMAKE_C_FLAGS CMAKE_CXX_FLAGS \
    CMAKE_PREFIX_PATH CMAKE_INCLUDE_PATH CMAKE_LIBRARY_PATH \
    CMAKE_BUILD_RPATH_USE_ORIGIN \
    OPENSSL_ROOT_DIR PKG_CONFIG_PATH \
    LIBRARY_PATH CPATH C_INCLUDE_PATH CPLUS_INCLUDE_PATH LD_LIBRARY_PATH \
    NIX_CFLAGS_COMPILE NIX_CXXFLAGS_COMPILE NIX_LDFLAGS \
    CEPH_NIX_DEPS CONFIGURE_ARGS \
    || true
  export PATH="/usr/bin:/usr/sbin:/bin:/sbin:${PATH:-/usr/bin}"
  require_host_deb_tools "$phase"
  # Match the container -e list so unset vars do not silently drop out when
  # the parent only assigned them without exporting. Re-assert sanitization on
  # the child in case the parent env is restored.
  WITH_CRIMSON="${WITH_CRIMSON-}" \
    UBUNTU_MIRROR="${UBUNTU_MIRROR:-}" \
    DEB_FORCE_CHROOT="${DEB_FORCE_CHROOT:-0}" \
    SKIP_DEBUG_PACKAGES="${SKIP_DEBUG_PACKAGES:-}" \
    BUILD_DIR="$BUILD_DIR" \
    DEB_IN_CONTAINER=0 \
    TMPDIR="$TMPDIR" TEMP="$TEMP" TMP="$TMP" \
    PERL5LIB= PERLLIB= \
    CC= CXX= CPP= CFLAGS= CXXFLAGS= CPPFLAGS= LDFLAGS= \
    CMAKE_C_COMPILER= CMAKE_CXX_COMPILER= \
    OPENSSL_ROOT_DIR= PKG_CONFIG_PATH= \
    CEPH_NIX_DEPS= \
    PATH="/usr/bin:/usr/sbin:/bin:/sbin:${PATH}" \
    bash "$CEPH_ROOT/nix/deb-inner.sh" "$phase"
}
