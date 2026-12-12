#!/usr/bin/env bash
# Ceph build driver used by flake apps.
# Packaging helpers: nix/rpm-inner.sh, nix/deb-inner.sh, nix/container.sh, nix/on-host.sh.
set -euo pipefail

# Compile / configure (user env)
BUILD_DIR="${BUILD_DIR:-build}"

# ${VAR-default}: unset → 1; empty (nix minimal shell) stays empty → crimson off.
WITH_CRIMSON="${WITH_CRIMSON-1}"
CONFIGURE_ARGS="${CONFIGURE_ARGS:-}"

# Packaging overrides (user env; DISTRO is set from the step name in main)
MOCK_CONFIG="${MOCK_CONFIG:-}"                          # empty → rpm-inner default from DISTRO
MOCK_BUILDHOST="${MOCK_BUILDHOST:-ceph-nix-mock}"       # fixed %%_buildhost / hostname
UBUNTU_MIRROR="${UBUNTU_MIRROR:-}"                      # empty → archive.ubuntu.com in deb-inner

usage() {
  cat <<'EOF'
Usage: build-driver.sh <step> [options...]

Must run inside a Nix shell (nix develop / nix develop -c / flake app).

Steps
  shell       Interactive shell (already in nix develop)
  configure   CMake configure for the Nix environment
  build       Configure if needed, then build (default target: vstart)
  debs        Debian packages via make-debs.sh (host /etc/os-release)

Build options (build step only)
  tests       ninja tests
  check       run-make-check.sh

RPM distros  (thin image ceph-rpm-thin:<distro>; mock BuildRequires in chroot)
  centos8 centos9 centos10
  fedora43 fedora44
  rocky9 rocky10

Deb distros  (thin image ceph-deb-thin:<distro>; sbuild --chroot-mode=unshare)
  ubuntu-noble   Ubuntu 24.04
  ubuntu-jammy   Ubuntu 22.04

Output layout (under BUILD_DIR, default: build/)
  dist/                      Source tarball + SRPM (shared by RPM/deb)
  rpms/                      Binary RPMs (mock --resultdir)
  rpms/hermetic/<distro>/    RPM hermetic lock + local repo
  debs/<distro>/             Binary .deb / .dsc / .changes
  debs/hermetic/<distro>/    Deb hermetic lock + local apt repo
  debs/chroots/              Cached mmdebstrap base chroots
  tmp/                       Host scratch (TMPDIR / mktemp; not /tmp)

Packaging options (RPM and deb distro steps)
  source-only     Source package only (SRPM or .dsc); skip binary rebuild
  hermetic-lock   Online: lock BuildRequires/Build-Depends + local repo
  hermetic        Offline package rebuild against that lock/repo
  on-host         Run on this node; skip nested thin-image podman
  force-image     Rebuild ceph-*-thin:<distro> even if the tag exists
                  (no-op with on-host)

  Deb-only:
  force-chroot    Recreate cached mmdebstrap base chroot (BUILD_DIR/debs/chroots/)
  skip-debug      Drop *-dbg packages from the Debian source

  source-only, hermetic-lock, and hermetic are mutually exclusive.
  Each may be combined with on-host / force-image / force-chroot / skip-debug.

Environment
  BUILD_DIR           Output root (default: build): cmake, dist/, rpms/, debs/, tmp/
  WITH_CRIMSON        Crimson profile (default: 1; empty disables)
  CONFIGURE_ARGS      Extra cmake args for configure
  CEPH_VERSION        Package version (default: git describe)
  SOURCE_DATE_EPOCH   Reproducible timestamps (default: flake/git)
  CONTAINER_RUNTIME   podman or docker (default: auto)
  MOCK_CONFIG         Mock chroot override (default: from distro in rpm-inner)
  MOCK_BUILDHOST      Fixed %%_buildhost (default: ceph-nix-mock)
  UBUNTU_MIRROR       Apt mirror for deb thin image / chroot / hermetic

Examples
  nix develop -c ./nix/build-driver.sh build[ tests|check]
  nix develop .#packages -c ./nix/build-driver.sh <distro> [source-only|hermetic-lock|hermetic] [on-host] …
EOF
}

# Resolve the Ceph tree from this script's location, export it, and cd there.
# Called from main after help (so --help does not need the tree).
setup_ceph_root() {
  CEPH_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  export CEPH_ROOT
  cd "$CEPH_ROOT"
}

require_nix_shell() {
  if [ -z "${IN_NIX_SHELL:-}" ]; then
    echo "error: run inside the Nix development environment (nix develop)" >&2
    exit 1
  fi
}

has_build_dir() {
  [ -d "$BUILD_DIR" ] && [ -f "$BUILD_DIR/build.ninja" ]
}

nix_pkg_cflags() {
  local flags="" pkg
  for pkg in openssl snappy lz4 libzstd zlib; do
    if pkg-config --exists "$pkg" 2>/dev/null; then
      flags+=" $(pkg-config --cflags-only-I "$pkg" 2>/dev/null)"
    fi
  done
  echo "$flags"
}

nix_cmake_prefix_path() {
  local paths=() pkg
  for pkg in openssl snappy lz4 libzstd zlib rocksdb boost; do
    if pkg-config --exists "$pkg" 2>/dev/null; then
      paths+=("$(pkg-config --variable=prefix "$pkg")")
    fi
  done
  local IFS=:
  echo "${paths[*]}"
}

run_configure() {
  if has_build_dir; then
    echo "Build directory '$BUILD_DIR' already configured"
    return 0
  fi

  if [ -d .git ]; then
    git submodule update --init --recursive --recommend-shallow
  fi

  local build_type=RelWithDebInfo
  if [ -d .git ]; then
    build_type=Debug
  fi

  local cmake_args=(
    -GNinja
    -DWITH_PYTHON3=3
    -DCMAKE_BUILD_TYPE="$build_type"
    -DCMAKE_C_COMPILER="${CC:-gcc}"
    -DCMAKE_CXX_COMPILER="${CXX:-g++}"
    -DPython3_EXECUTABLE="$(command -v python3)"
  )

  if pkg-config --exists openssl 2>/dev/null; then
    cmake_args+=(-DOPENSSL_ROOT_DIR="$(pkg-config --variable=prefix openssl)")
  elif [ -n "${OPENSSL_ROOT_DIR:-}" ]; then
    cmake_args+=(-DOPENSSL_ROOT_DIR="$OPENSSL_ROOT_DIR")
  fi

  if type ccache >/dev/null 2>&1; then
    cmake_args+=(-DWITH_CCACHE=ON)
  elif type sccache >/dev/null 2>&1; then
    cmake_args+=(-DWITH_SCCACHE=ON)
  fi

  if [ -n "$WITH_CRIMSON" ]; then
    cmake_args+=(-DWITH_CRIMSON=ON)
  fi

  # Prefer nixpkgs libraries over bundled submodules where the bundled
  # build cannot see isolated Nix include paths. Keep bundled Boost: the
  # system package must match Python for boost_python, which is fragile.
  cmake_args+=(
    -DWITH_SYSTEM_ROCKSDB=ON
    -DWITH_QATLIB=OFF
    -DWITH_QATZIP=OFF
  )

  local pkg_cflags
  pkg_cflags="$(nix_pkg_cflags)"
  export CFLAGS="${CFLAGS:-}${pkg_cflags}"
  export CXXFLAGS="${CXXFLAGS:-}${pkg_cflags}"

  local prefix_path
  prefix_path="$(nix_cmake_prefix_path)"
  if [ -n "$prefix_path" ]; then
    cmake_args+=(-DCMAKE_PREFIX_PATH="$prefix_path")
  fi

  if [ -n "$CONFIGURE_ARGS" ]; then
    # shellcheck disable=SC2206
    local extra_args=( $CONFIGURE_ARGS )
    cmake_args+=("${extra_args[@]}")
  fi

  mkdir -p "$BUILD_DIR"
  (
    cd "$BUILD_DIR"
    cmake "${cmake_args[@]}" ..
    cp "$CEPH_ROOT/nix/templates/ceph.conf" ceph.conf
  )

  echo "Configured Ceph in '$BUILD_DIR'"
}

run_build() {
  local mode=vstart
  while [ $# -gt 0 ]; do
    case "$1" in
      tests)
        mode=tests
        shift
        ;;
      check)
        mode=check
        shift
        ;;
      -h|--help|help)
        usage
        return 0
        ;;
      *)
        echo "error: unknown build argument: $1" >&2
        echo "usage: build-driver.sh build [tests|check]" >&2
        exit 1
        ;;
    esac
  done

  case "$mode" in
    vstart)
      run_configure
      cd "$BUILD_DIR"
      ninja vstart
      ;;
    tests)
      export FOR_MAKE_CHECK=1
      run_configure
      cd "$BUILD_DIR"
      ninja tests
      ;;
    check)
      export FOR_MAKE_CHECK=1
      ./run-make-check.sh
      ;;
  esac
}

run_debs() {
  # make-debs.sh sources the host /etc/os-release for ID / VERSION_CODENAME.
  local outdir="${1:-$BUILD_DIR/debs}"
  local version="${CEPH_VERSION:-}"
  mkdir -p "$outdir"
  if [ -n "$version" ]; then
    ./make-debs.sh "$outdir" "$version"
  else
    ./make-debs.sh "$outdir"
  fi
}

ceph_rpm_version() {
  if [ -n "${CEPH_VERSION:-}" ]; then
    echo "$CEPH_VERSION"
  else
    git describe --match 'v*' | sed 's/^v//'
  fi
}

# Prefer flake/shell SOURCE_DATE_EPOCH; else last git commit time.
resolve_source_date_epoch() {
  if [ -n "${SOURCE_DATE_EPOCH:-}" ]; then
    echo "$SOURCE_DATE_EPOCH"
  elif [ -d .git ]; then
    git log -1 --pretty=%ct
  else
    echo "error: SOURCE_DATE_EPOCH is unset and no .git tree is available" >&2
    exit 1
  fi
}

# Hermetic lock/repo layout: $BUILD_DIR/rpms/hermetic/<distro>/{buildroot_lock.json,repo/}
hermetic_dir() {
  apply_rpm_distro
  echo "$CEPH_ROOT/$BUILD_DIR/rpms/hermetic/$DISTRO"
}

hermetic_lockfile() {
  echo "$(hermetic_dir)/buildroot_lock.json"
}

hermetic_repo_dir() {
  echo "$(hermetic_dir)/repo"
}

# Host temp under BUILD_DIR (avoids nix-shell private TMPDIR and keeps artifacts local).
ensure_packaging_tmpdir() {
  local d="$CEPH_ROOT/$BUILD_DIR/tmp"
  mkdir -p "$d"
  export TMPDIR="$d" TEMP="$d" TMP="$d"
}

# Env passed to nix/rpm-inner.sh: container (-e flags in run_in_packaging_image)
# and on-host (exported here). MOCK_CONFIG default comes from rpm-inner (DISTRO).
rpm_inner_env() {
  CEPH_VERSION="$(ceph_rpm_version)"
  SOURCE_DATE_EPOCH="$(resolve_source_date_epoch)"
  export CEPH_VERSION SOURCE_DATE_EPOCH BUILD_DIR
  ensure_packaging_tmpdir
  # Optional override; empty/unset → rpm-inner default_mock_config from DISTRO.
  # Use if/fi (not `test && export`): under set -e a failing test would exit the function.
  if [ -n "${MOCK_CONFIG:-}" ]; then
    export MOCK_CONFIG
  fi
}

# Offline hermetic needs the lock + repo from a previous hermetic-lock.
require_rpm_hermetic_artifacts() {
  local lockfile repodir
  lockfile="$(hermetic_lockfile)"
  repodir="$(hermetic_repo_dir)"
  if [ ! -f "$lockfile" ] || [ ! -d "$repodir" ]; then
    echo "error: hermetic lock/repo missing for $DISTRO" >&2
    echo "  expected lock: $lockfile" >&2
    echo "  expected repo: $repodir" >&2
    echo "run: ./nix/build-driver.sh $DISTRO hermetic-lock" >&2
    exit 1
  fi
}

# Ubuntu .deb packaging with sbuild (ubuntu-noble, ubuntu-jammy).
# Nested image: nix/container.sh. On-host: nix/on-host.sh. Work: nix/deb-inner.sh.

# Hermetic layout: $BUILD_DIR/debs/hermetic/<distro>/{buildroot_lock.txt,repo/}
deb_hermetic_dir() {
  apply_deb_distro
  echo "$CEPH_ROOT/$BUILD_DIR/debs/hermetic/$DISTRO"
}

deb_hermetic_lockfile() {
  echo "$(deb_hermetic_dir)/buildroot_lock.txt"
}

deb_hermetic_repo_dir() {
  echo "$(deb_hermetic_dir)/repo"
}

# Env passed to nix/deb-inner.sh, in container (-e flags) and on-host (exported).
deb_inner_env() {
  CEPH_VERSION="$(ceph_rpm_version)"
  SOURCE_DATE_EPOCH="$(resolve_source_date_epoch)"
  export CEPH_VERSION SOURCE_DATE_EPOCH BUILD_DIR
  ensure_packaging_tmpdir
}

# Offline hermetic needs the lock + repo from a previous hermetic-lock.
require_deb_hermetic_artifacts() {
  local lockfile repodir
  lockfile="$(deb_hermetic_lockfile)"
  repodir="$(deb_hermetic_repo_dir)"
  if [ ! -f "$lockfile" ] || [ ! -d "$repodir" ]; then
    echo "error: hermetic lock/repo missing for $DISTRO" >&2
    echo "  expected lock: $lockfile" >&2
    echo "  expected repo: $repodir" >&2
    echo "run: ./nix/build-driver.sh $DISTRO hermetic-lock" >&2
    exit 1
  fi
}

# Ubuntu deb step: nested thin image (default) or on-host.
# Modes: source-only | hermetic-lock | hermetic | on-host | force-image |
#        force-chroot | skip-debug.
run_distro_deb() {
  local source_only=0 hermetic_lock=0 hermetic=0 on_host=0
  local force_image=0 force_chroot=0 skip_debug=0
  while [ $# -gt 0 ]; do
    case "$1" in
      source-only) source_only=1; shift ;;
      hermetic-lock) hermetic_lock=1; shift ;;
      hermetic) hermetic=1; shift ;;
      on-host) on_host=1; shift ;;
      force-image) force_image=1; shift ;;
      force-chroot) force_chroot=1; shift ;;
      skip-debug) skip_debug=1; shift ;;
      -h|--help|help)
        usage
        return 0
        ;;
      *)
        echo "error: unknown argument: $1" >&2
        echo "usage: build-driver.sh <ubuntu-noble|ubuntu-jammy> [source-only|hermetic-lock|hermetic|on-host|force-image|force-chroot|skip-debug]" >&2
        exit 1
        ;;
    esac
  done

  local mode_count=0
  [ "$source_only" = 1 ] && mode_count=$((mode_count + 1))
  [ "$hermetic_lock" = 1 ] && mode_count=$((mode_count + 1))
  [ "$hermetic" = 1 ] && mode_count=$((mode_count + 1))
  if [ "$mode_count" -gt 1 ]; then
    echo "error: source-only, hermetic-lock, and hermetic are mutually exclusive" >&2
    exit 1
  fi

  if [ ! -d "$CEPH_ROOT/.git" ]; then
    echo "error: deb steps need a git checkout (found no .git under $CEPH_ROOT)" >&2
    echo "run from the tree: nix develop .#packages -c ./nix/build-driver.sh <distro>" >&2
    echo "(nix run .#<distro> executes from the flake store copy without .git)" >&2
    exit 1
  fi

  apply_deb_distro
  [ "$hermetic" = 1 ] && require_deb_hermetic_artifacts

  # CLI → env for deb-inner (container -e and on-host child env).
  export DEB_FORCE_CHROOT="$force_chroot"
  if [ "$skip_debug" = 1 ]; then
    export SKIP_DEBUG_PACKAGES=1
  else
    unset SKIP_DEBUG_PACKAGES || true
  fi

  local phase="build"
  if [ "$source_only" = 1 ]; then
    phase="source"
  elif [ "$hermetic_lock" = 1 ]; then
    phase="hermetic-lock"
  elif [ "$hermetic" = 1 ]; then
    phase="hermetic"
  fi

  if [ "$on_host" = 1 ]; then
    echo "on-host: deb phase '$phase' with sbuild on current node (distro=$DISTRO)"
    run_deb_on_host "$phase"
    return 0
  fi

  ensure_deb_packaging_image "$force_image"
  echo "Deb phase '$phase' inside $CEPH_DEB_IMAGE"
  if [ "$phase" = hermetic ]; then
    # Offline: no network at all inside the packaging container.
    run_in_deb_image --network=none "$phase"
  else
    run_in_deb_image "$phase"
  fi
  reclaim_packaging_outputs \
    "$CEPH_ROOT/$BUILD_DIR/debs/$DISTRO" \
    "$CEPH_ROOT/$BUILD_DIR/debs/hermetic/$DISTRO" \
    "$CEPH_ROOT/$BUILD_DIR/debs/chroots" \
    "$CEPH_ROOT/$BUILD_DIR/dist" \
    "$CEPH_ROOT/$BUILD_DIR/tmp"
}

# Ensure thin packaging image + SRPM/binary RPMs for DISTRO.
# With on-host: skip packaging image and run on the current node.
run_distro_rpm() {
  local source_only=0 hermetic_lock=0 hermetic=0 on_host=0 force_image=0
  while [ $# -gt 0 ]; do
    case "$1" in
      source-only)
        source_only=1
        shift
        ;;
      hermetic-lock)
        hermetic_lock=1
        shift
        ;;
      hermetic)
        hermetic=1
        shift
        ;;
      on-host)
        on_host=1
        shift
        ;;
      force-image)
        force_image=1
        shift
        ;;
      -h|--help|help)
        usage
        return 0
        ;;
      *)
        echo "error: unknown argument: $1" >&2
        echo "usage: build-driver.sh <distro> [source-only|hermetic-lock|hermetic|on-host|force-image]" >&2
        exit 1
        ;;
    esac
  done

  local mode_count=0
  [ "$source_only" = 1 ] && mode_count=$((mode_count + 1))
  [ "$hermetic_lock" = 1 ] && mode_count=$((mode_count + 1))
  [ "$hermetic" = 1 ] && mode_count=$((mode_count + 1))
  if [ "$mode_count" -gt 1 ]; then
    echo "error: source-only, hermetic-lock, and hermetic are mutually exclusive" >&2
    exit 1
  fi

  if [ ! -d "$CEPH_ROOT/.git" ]; then
    echo "error: RPM steps need a git checkout (found no .git under $CEPH_ROOT)" >&2
    echo "run from the tree: nix develop .#packages -c ./nix/build-driver.sh <distro>" >&2
    echo "(nix run .#<distro> executes from the flake store copy without .git)" >&2
    exit 1
  fi

  apply_rpm_distro

  # Already in a packaging environment; do not nest thin-image podman.
  if [ "$on_host" = 1 ]; then
    if [ "$source_only" = 1 ]; then
      echo "on-host+source-only: building SRPM on current node (distro hint=$DISTRO)"
      run_rpm_on_host source
    elif [ "$hermetic_lock" = 1 ]; then
      echo "on-host+hermetic-lock: locking BuildRequires on current node (distro hint=$DISTRO)"
      require_host_hermetic_tools
      link_mock_home_for_podman
      run_rpm_on_host hermetic-lock
    elif [ "$hermetic" = 1 ]; then
      echo "on-host+hermetic: offline hermetic package rebuild on current node (distro hint=$DISTRO)"
      require_rpm_hermetic_artifacts
      require_host_hermetic_tools
      link_mock_home_for_podman
      run_rpm_on_host hermetic
    else
      echo "on-host: building binary RPMs with mock on current node (distro hint=$DISTRO)"
      run_rpm_on_host build
    fi
    return 0
  fi

  ensure_packaging_image "$force_image"
  rpm_inner_env

  if [ "$source_only" = 1 ]; then
    echo "source-only: building SRPM inside $DISTRO image ($CEPH_RPM_IMAGE)"
    run_in_packaging_image source
  elif [ "$hermetic_lock" = 1 ]; then
    echo "hermetic-lock: locking BuildRequires for $DISTRO ($CEPH_RPM_IMAGE)"
    mkdir -p "$(hermetic_dir)"
    ensure_hermetic_image_tools
    run_in_packaging_image --privileged hermetic-lock
  elif [ "$hermetic" = 1 ]; then
    echo "hermetic: offline mock package rebuild for $DISTRO ($CEPH_RPM_IMAGE)"
    require_rpm_hermetic_artifacts
    ensure_hermetic_image_tools
    run_in_packaging_image --privileged --network=none hermetic
  else
    echo "Building binary RPMs with mock inside $DISTRO image ($CEPH_RPM_IMAGE)"
    run_in_packaging_image --privileged build
  fi
  reclaim_packaging_outputs \
    "$CEPH_ROOT/$BUILD_DIR/rpms" \
    "$CEPH_ROOT/$BUILD_DIR/dist" \
    "$CEPH_ROOT/$BUILD_DIR/tmp"
}

main() {
  local step="${1:-build}"
  shift || true

  case "$step" in
    -h|--help|help)
      usage
      return 0
      ;;
  esac

  require_nix_shell
  setup_ceph_root
  export BUILD_DIR
  mkdir -p "$CEPH_ROOT/$BUILD_DIR"
  # Distro→image maps + nested thin-image build/run; on-host packaging runners.
  # shellcheck source=nix/container.sh
  source "$CEPH_ROOT/nix/container.sh"
  # shellcheck source=nix/on-host.sh
  source "$CEPH_ROOT/nix/on-host.sh"

  case "$step" in
    configure) run_configure ;;
    build) run_build "$@" ;;
    debs) run_debs "$@" ;;
    centos8|centos9|centos10|fedora43|fedora44|rocky9|rocky10)
      DISTRO="$step"
      run_distro_rpm "$@"
      ;;
    ubuntu-noble|ubuntu-jammy)
      DISTRO="$step"
      run_distro_deb "$@"
      ;;
    shell) exec "${SHELL:-bash}" ;;
    *)
      echo "error: unknown step: $step" >&2
      usage >&2
      exit 1
      ;;
  esac
}

main "$@"
