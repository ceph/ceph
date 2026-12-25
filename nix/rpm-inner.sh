#!/usr/bin/env bash
# Ceph RPM packaging with mock (counterpart of nix/deb-inner.sh).
#
# Invoked by nix/build-driver.sh either inside the ceph-rpm-thin:<distro>
# container (default) or directly on the current node (on-host).
#
#   rpm-inner.sh <phase>
#
# Phases:
#   source        make-srpm.sh -> ceph-*.src.rpm
#   build         source + mock --rebuild (online, BuildRequires from distro repos)
#   hermetic-lock source + online resolve of BuildRequires -> buildroot_lock.json
#                 + local RPM repo + exported bootstrap image
#   hermetic      source + offline mock --hermetic-build against that lock/repo
#
# Environment (set by the driver):
#   CEPH_VERSION       upstream version (git describe without leading v)
#   DISTRO             centos9 | rocky9 | fedora43 | ...  (hermetic layout key)
#   MOCK_CONFIG        mock config under /etc/mock (optional; default from DISTRO)
#   SOURCE_DATE_EPOCH  reproducible timestamp
#   MOCK_BUILDHOST     fixed %_buildhost / hostname (default: ceph-nix-mock)
#   RPM_IN_CONTAINER   1 = running in the thin container (root, no sudo, /src mount)
#   BUILD_DIR          output root relative to the tree (default: build)
#
# Assets: nix/templates/mock-knobs.cfg.in; hermetic helpers under nix/scripts/
# (stock-bootstrap-image, rewrite-controliq-urls, export-bootstrap-image);
# nix/containerfiles/Containerfile.mock-bootstrap when stock lacks builddep.
#
# Run from the Ceph tree root (the driver does `cd "$CEPH_ROOT"`; the container
# uses `-w /src`). Layout under $BUILD_DIR/:
#   dist/   source tarball + SRPM
#   rpms/   binary RPMs (mock --resultdir) + hermetic/<distro>/
#   tmp/    host scratch (TMPDIR / mktemp)

set -euo pipefail

phase="${1:-}"
: "${CEPH_VERSION:?CEPH_VERSION must be set}"
IN_CONTAINER="${RPM_IN_CONTAINER:-0}"
MOCK_BUILDHOST="${MOCK_BUILDHOST:-ceph-nix-mock}"
BUILD_DIR="${BUILD_DIR:-build}"

ROOT="$PWD"
OUT_ROOT="$ROOT/$BUILD_DIR"
DIST_DIR="$OUT_ROOT/dist"
RPMS_DIR="$OUT_ROOT/rpms"
WORKDIR_TMP="$OUT_ROOT/tmp"

log() { echo "[rpm-inner:${DISTRO:-?}] $*"; }
die() { echo "error: $*" >&2; exit 1; }

# Packaging dirs + host temp under BUILD_DIR (not /tmp or tree root).
ensure_out_dirs() {
  mkdir -p "$DIST_DIR" "$RPMS_DIR" "$WORKDIR_TMP"
  export TMPDIR="$WORKDIR_TMP" TEMP="$WORKDIR_TMP" TMP="$WORKDIR_TMP"
}

# Path to the versioned source tarball under dist/.
dist_tarball() {
  echo "$DIST_DIR/ceph-${CEPH_VERSION}.tar.bz2"
}

# Expose dist/ tarball at the tree root for make-srpm.sh / make-dist checks.
link_dist_tarball() {
  local tb dest
  tb="$(dist_tarball)"
  dest="$ROOT/ceph-${CEPH_VERSION}.tar.bz2"
  [ -f "$tb" ] || return 0
  if [ -L "$dest" ] || [ ! -e "$dest" ]; then
    ln -sfn "$tb" "$dest"
  fi
}

host_rpm_arch() {
  local arch
  arch="$(uname -m)"
  case "$arch" in
    x86_64|aarch64|ppc64le|s390x) echo "$arch" ;;
    armv7l) echo armhfp ;;
    *) echo x86_64 ;;
  esac
}

# Derive mock config for DISTRO when MOCK_CONFIG is unset.
default_mock_config() {
  local arch
  arch="$(host_rpm_arch)"
  case "${DISTRO:-fedora43}" in
    fedora43) echo "fedora-43-${arch}" ;;
    fedora44) echo "fedora-44-${arch}" ;;
    # +epel configs also enable CRB/PowerTools needed for Ceph BuildRequires.
    centos8) echo "centos-stream+epel-8-${arch}" ;;
    centos9) echo "centos-stream+epel-9-${arch}" ;;
    centos10) echo "centos-stream+epel-10-${arch}" ;;
    rocky9) echo "rocky+epel-9-${arch}" ;;
    rocky10) echo "rocky+epel-10-${arch}" ;;
    *) echo "fedora-43-${arch}" ;;
  esac
}

require_cmds() {
  local c missing=()
  for c in "$@"; do
    command -v "$c" >/dev/null 2>&1 || missing+=("$c")
  done
  if [ "${#missing[@]}" -gt 0 ]; then
    die "missing required tools: ${missing[*]}"
  fi
}

require_env() {
  : "${SOURCE_DATE_EPOCH:?SOURCE_DATE_EPOCH must be set}"
  : "${DISTRO:?DISTRO must be set}"
  MOCK_CONFIG="${MOCK_CONFIG:-$(default_mock_config)}"
  export SOURCE_DATE_EPOCH MOCK_CONFIG DISTRO
}

# mock defaults rpmbuild_networking=False; WITH_CATCH2 defaults ON and CPM clones
# github.com. Disable Catch2 (tests already off in RPM) and block FetchContent.
# Seastar defaults CMAKE_CXX_STANDARD=26; el9 gcc-toolset-13 cannot enable CXX26
# (CMake try_compile for LinuxMembarrier fails). Cap at 23 for toolset-13 RPMs.
ceph_extra_cmake_args() {
  echo '-DWITH_CATCH2:BOOL=OFF -DFETCHCONTENT_FULLY_DISCONNECTED:BOOL=ON -DCMAKE_CXX_STANDARD=23'
}

# Render nix/templates/mock-knobs.cfg.in with current SOURCE_DATE_EPOCH /
# CEPH_EXTRA_CMAKE_ARGS / MOCK_BUILDHOST (shared by ceph-nix-mock.cfg and
# hermetic-build.cfg inject).
render_ceph_nix_mock_knobs() {
  local cmake_args content
  cmake_args="$(ceph_extra_cmake_args)"
  content="$(<"$ROOT/nix/templates/mock-knobs.cfg.in")"
  content="${content//@SOURCE_DATE_EPOCH@/${SOURCE_DATE_EPOCH}}"
  content="${content//@CEPH_EXTRA_CMAKE_ARGS@/${cmake_args}}"
  content="${content//@MOCK_BUILDHOST@/${MOCK_BUILDHOST}}"
  printf '%s\n' "$content"
}

# write_ceph_nix_mock_cfg <file> <mock_cfg> [extra_lines]
write_ceph_nix_mock_cfg() {
  local mock_cfg_file="$1"
  local mock_cfg="$2"
  local extra_lines="${3:-}"
  {
    echo "include(\"/etc/mock/${mock_cfg}.cfg\")"
    render_ceph_nix_mock_knobs
    if [ -n "$extra_lines" ]; then
      printf '%s\n' "$extra_lines"
    fi
  } > "$mock_cfg_file"
}

# make-dist maps git describe X-Y-Z → RPM Version=X Release=Y.Z (dashes→dots).
# SRPM basename is then ceph-$Version-$Release%{?dist}.src.rpm, e.g.
#   CEPH_VERSION=22.0.0-1677-gbaaa… → ceph-22.0.0-1677.gbaaa….el9.src.rpm
rpm_srpm_prefix() {
  local v="${CEPH_VERSION:?}"
  if [[ "$v" == *-* ]]; then
    printf 'ceph-%s-%s' "${v%%-*}" "$(printf '%s' "${v#*-}" | tr '-' '.')"
  else
    printf 'ceph-%s-0' "$v"
  fi
}

# Newest SRPM by mtime under dist/ (the one just built), not lexicographic
# order: a stale g462... would otherwise beat ge669....
# Empty when none exist (do not fail under set -e / pipefail — callers die()).
latest_srpm() {
  ensure_out_dirs
  # shellcheck disable=SC2012
  (ls -1t "$DIST_DIR"/ceph-*.src.rpm 2>/dev/null || true) | head -n1
}

# Mock's bootstrap path sets HOME=/builddir inside the chroot. On the host that
# path is under /var/lib/mock, so rootless podman cannot see images built under
# the real home unless /builddir → $HOME. Inside the thin image, create the same
# link when missing so localhost/* bootstrap tags resolve.
ensure_mock_podman_home() {
  local home
  home="$(getent passwd "$(id -u)" | cut -d: -f6)"
  home="${home:-${HOME:-/root}}"
  if [ -L /builddir ]; then
    return 0
  fi
  if [ -e /builddir ]; then
    die "/builddir exists and is not a symlink to ${home}"
  fi
  if [ "$IN_CONTAINER" = 1 ]; then
    ln -sfn "$home" /builddir
  elif [ -w / ] || [ -w /builddir ] 2>/dev/null; then
    ln -sfn "$home" /builddir
  else
    sudo -n ln -sfn "$home" /builddir
  fi
}

# Idempotently inject Ceph hermetic rebuild knobs into hermetic-build.cfg.
# --hermetic-build loads that file (not our ceph-nix-mock.cfg). On-host the
# file is system-owned; rewriting the marked block avoids unbounded appends.
inject_hermetic_build_cfg() {
  local cfg=/etc/mock/hermetic-build.cfg
  local begin="# BEGIN ceph-nix-rpm-inner"
  local end="# END ceph-nix-rpm-inner"
  local tmp block
  ensure_out_dirs
  tmp="$(mktemp)"
  block="$(
    printf '%s\n' "$begin" "# Injected by nix/rpm-inner.sh for Ceph hermetic rebuilds"
    render_ceph_nix_mock_knobs
    printf '%s\n' "$end"
  )"
  if [ -f "$cfg" ]; then
    awk -v b="$begin" -v e="$end" '
      $0 == b { skip=1; next }
      $0 == e { skip=0; next }
      !skip { print }
    ' "$cfg" > "$tmp"
  else
    : > "$tmp"
  fi
  printf '%s\n' "$block" >> "$tmp"
  if [ -w "$cfg" ] 2>/dev/null || { [ ! -e "$cfg" ] && [ -w "$(dirname "$cfg")" ]; }; then
    cat "$tmp" > "$cfg"
  else
    sudo -n cp "$tmp" "$cfg"
  fi
  rm -f "$tmp"
}

# Build the SRPM and set SRPM to its path under dist/.
build_srpm() {
  local tb root_tb f base
  require_cmds git rpmbuild python3
  ensure_out_dirs
  log "Building SRPM for version $CEPH_VERSION (in_container=$IN_CONTAINER dist=$DIST_DIR)"

  tb="$(dist_tarball)"
  root_tb="$ROOT/ceph-${CEPH_VERSION}.tar.bz2"
  # Reuse dist/ tarball when present; make-srpm.sh looks in the tree root.
  if [ -f "$tb" ]; then
    ln -sfn "$tb" "$root_tb"
  fi

  ./make-srpm.sh "$CEPH_VERSION"

  # Relocate real tree-root artifacts into dist/; keep root symlinks for tools.
  if [ -f "$root_tb" ] && [ ! -L "$root_tb" ]; then
    mv -f "$root_tb" "$tb"
    ln -sfn "$tb" "$root_tb"
  fi
  # Glob by RPM NVR prefix (dash→dot release), not CEPH_VERSION (git dashes).
  local prefix f base
  prefix="$(rpm_srpm_prefix)"
  shopt -s nullglob
  for f in "$ROOT"/"$prefix"*.src.rpm; do
    if [ -f "$f" ] && [ ! -L "$f" ]; then
      base="$(basename "$f")"
      mv -f "$f" "$DIST_DIR/$base"
      ln -sfn "$DIST_DIR/$base" "$f"
    fi
  done
  shopt -u nullglob

  SRPM="$(latest_srpm)"
  [ -n "$SRPM" ] || die "make-srpm.sh produced no ${prefix}*.src.rpm under $DIST_DIR"
  link_dist_tarball
}

phase_source() {
  build_srpm
}

phase_build() {
  require_env
  require_cmds mock
  build_srpm
  mkdir -p "$RPMS_DIR"

  local mock_cfg_file="$RPMS_DIR/ceph-nix-mock.cfg"
  write_ceph_nix_mock_cfg "$mock_cfg_file" "$MOCK_CONFIG"

  echo "SOURCE_DATE_EPOCH=$SOURCE_DATE_EPOCH MOCK_BUILDHOST=$MOCK_BUILDHOST"
  echo "Rebuilding $SRPM with mock -r $mock_cfg_file"
  echo "Ceph BuildRequires will be installed by mock into its chroot from distro repos"
  mock -r "$mock_cfg_file" --resultdir="$RPMS_DIR" --rebuild "$SRPM"
}

# Print the bootstrap_image mock would use for $MOCK_CONFIG (follows includes).
stock_bootstrap_image() {
  MOCK_CONFIG="$MOCK_CONFIG" python3 "$ROOT/nix/scripts/stock-bootstrap-image.py"
}

phase_hermetic_lock() {
  require_env
  require_cmds mock mock-hermetic-repo createrepo_c podman skopeo
  mock --help 2>&1 | grep -q -- --calculate-build-dependencies \
    || die "mock lacks --calculate-build-dependencies (need mock>=5.7)"

  # Mock inspects and imports bootstrap images as root, even when invoked by Jenkins.
  local -a as_root=()
  if (( EUID != 0 )); then
    as_root=(sudo -n --)
  fi

  ensure_mock_podman_home
  build_srpm

  local hdir="$RPMS_DIR/hermetic/$DISTRO"
  local calcdir="$RPMS_DIR/hermetic-calc-$DISTRO"
  rm -rf "$calcdir"
  mkdir -p "$hdir" "$calcdir"

  # Hermetic builds require bootstrap_image_ready=True, which means the image must
  # already provide dnf builddep (python3-dnf-plugins-core / dnf5-plugins). Rocky
  # stock images do not; Alma/CS/Fedora usually do. Build a local ready image when
  # needed so lock + offline rebuild both see the same bootstrap.
  local stock_bootstrap bootstrap_image
  stock_bootstrap="$(stock_bootstrap_image)"
  bootstrap_image="$stock_bootstrap"
  if [ "$IN_CONTAINER" = 1 ]; then
    # A failed pull is tolerated here; the image may already be local.
    "${as_root[@]}" podman pull "$stock_bootstrap" >/dev/null || true
  else
    "${as_root[@]}" podman pull "$stock_bootstrap" >/dev/null
  fi
  if "${as_root[@]}" podman run --rm "$stock_bootstrap" bash -lc \
      'rpm -q python3-dnf-plugins-core >/dev/null 2>&1 || rpm -q dnf5-plugins >/dev/null 2>&1'; then
    echo "Bootstrap image already ready: $stock_bootstrap"
  else
    bootstrap_image="localhost/ceph-mock-bootstrap:${DISTRO}"
    echo "Stock bootstrap lacks builddep plugins; building ready image $bootstrap_image"
    local ctx
    mkdir -p "$WORKDIR_TMP"
    ctx="$(mktemp -d "$WORKDIR_TMP/ctx.XXXXXX")"
    "${as_root[@]}" podman build -t "$bootstrap_image" \
      --build-arg "BASE=$stock_bootstrap" \
      -f "$ROOT/nix/containerfiles/Containerfile.mock-bootstrap" "$ctx"
    rmdir "$ctx"
  fi

  local mock_cfg_file="$calcdir/ceph-nix-mock.cfg"
  local skip_pull=""
  if [ "$IN_CONTAINER" != 1 ]; then
    skip_pull="config_opts['bootstrap_image_skip_pull'] = True
"
  fi
  write_ceph_nix_mock_cfg "$mock_cfg_file" "$MOCK_CONFIG" \
"config_opts['use_bootstrap_image'] = True
config_opts['bootstrap_image'] = '${bootstrap_image}'
${skip_pull}config_opts['bootstrap_image_ready'] = True"

  echo "Calculating build deps for $SRPM (online) bootstrap=$bootstrap_image"
  mock -r "$mock_cfg_file" --resultdir="$calcdir" --calculate-build-dependencies "$SRPM"

  local lockfile="$calcdir/buildroot_lock.json"
  if [ ! -f "$lockfile" ]; then
    echo "error: expected $lockfile after --calculate-build-dependencies" >&2
    ls -la "$calcdir" >&2 || true
    exit 1
  fi

  # Metalink can pin RPM urls to incomplete ControliQ GCP mirrors (404 on some NEVRAs).
  # Rewrite those rocky hosts to dl.rockylinux.org before mock-hermetic-repo.
  python3 "$ROOT/nix/scripts/rewrite-controliq-urls.py" "$lockfile"

  echo "Fetching hermetic repo into $hdir/repo"
  rm -f "$hdir/buildroot_lock.json"
  rm -rf "$hdir/repo"
  mkdir -p "$hdir/repo"
  # mock-hermetic-repo's prepare_image uses skopeo --src docker, which fails for
  # localhost/* images. Download RPMs first; always export bootstrap ourselves.
  local repo_rc
  set +e
  mock-hermetic-repo --lockfile "$lockfile" --output-repo "$hdir/repo"
  repo_rc=$?
  set -e
  if [ ! -d "$hdir/repo/repodata" ]; then
    die "mock-hermetic-repo failed (rc=$repo_rc) and RPM repodata is missing"
  fi

  # Export the bootstrap image into the path mock --hermetic-build expects:
  #   <repo>/<name-without-tag>@<pull_digest>/
  # On-host: export by image id, then import it back exactly as mock will and
  # verify the image config (root filesystem layer IDs) still matches the lock.
  # Container: export by name, no verification step.
  local verify=0
  [ "$IN_CONTAINER" = 1 ] || verify=1
  python3 "$ROOT/nix/scripts/export-bootstrap-image.py" \
    "$lockfile" "$hdir/repo" "$verify" "${as_root[@]}"
  cp -f "$lockfile" "$hdir/buildroot_lock.json"

  echo "Hermetic lock ready:"
  echo "  lock: $hdir/buildroot_lock.json"
  echo "  repo: $hdir/repo"
}

phase_hermetic() {
  require_env
  require_cmds mock
  mock --help 2>&1 | grep -q -- --hermetic-build \
    || die "mock lacks --hermetic-build (need mock>=5.7)"

  local hdir="$RPMS_DIR/hermetic/$DISTRO"
  local lockfile="$hdir/buildroot_lock.json"
  local repo="$hdir/repo"
  if [ ! -f "$lockfile" ] || [ ! -d "$repo" ]; then
    echo "error: hermetic lock/repo missing for $DISTRO" >&2
    echo "  expected lock: $lockfile" >&2
    echo "  expected repo: $repo" >&2
    echo "run: ./nix/build-driver.sh $DISTRO hermetic-lock" >&2
    exit 1
  fi

  # make-dist needs network (submodules/boost/liburing). Under --network=none the
  # tarball must already exist from hermetic-lock / make-dist / source-only.
  ensure_out_dirs
  if [ ! -f "$(dist_tarball)" ] && [ ! -f "ceph-${CEPH_VERSION}.tar.bz2" ]; then
    die "$(dist_tarball) not found and the offline phase cannot run make-dist; run hermetic-lock (online) for this version first"
  fi
  link_dist_tarball

  ensure_mock_podman_home
  build_srpm
  mkdir -p "$RPMS_DIR"

  # --hermetic-build loads /etc/mock/hermetic-build.cfg (not our ceph-nix-mock.cfg).
  # Inject offline cmake knobs + disable features that fetch from the network
  # during %build (Catch2 CPM, lancedb crates.io; cephadm_bundling+pip_deps: PyPI).
  inject_hermetic_build_cfg

  echo "SOURCE_DATE_EPOCH=$SOURCE_DATE_EPOCH hermetic rebuild of $SRPM"
  echo "  lock: $lockfile"
  echo "  repo: $repo"
  local -a mock_args=()
  if [ "$IN_CONTAINER" != 1 ]; then
    # Place the chroots on the workspace volume along with the RPM outputs.
    mock_args+=(--config-opts "basedir=$RPMS_DIR/mock")
  fi
  mock "${mock_args[@]}" --resultdir="$RPMS_DIR" --hermetic-build "$lockfile" "$repo" "$SRPM"
}

case "$phase" in
  source) phase_source ;;
  build) phase_build ;;
  hermetic-lock) phase_hermetic_lock ;;
  hermetic) phase_hermetic ;;
  *) die "usage: rpm-inner.sh <source|build|hermetic-lock|hermetic> (got '$phase')" ;;
esac
