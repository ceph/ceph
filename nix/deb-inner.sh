#!/usr/bin/env bash
# Ubuntu .deb packaging with sbuild (counterpart of the mock RPM flow).
#
# Invoked by nix/build-driver.sh either inside the ceph-deb-thin:<distro>
# container (default) or directly on the current node (on-host).
#
#   deb-inner.sh <phase>
#
# Phases:
#   source        make-dist tarball -> .orig.tar.gz -> Debian source package (.dsc)
#   build         source + mmdebstrap base chroot + sbuild (online)
#   hermetic-lock source + online resolve of Build-Depends -> lock + local apt repo
#   hermetic      offline sbuild against only the local repo from hermetic-lock
#
# Environment (set by the driver):
#   DISTRO            ubuntu-noble | ubuntu-jammy
#   CODENAME          noble | jammy
#   CEPH_VERSION      upstream version (git describe without leading v)
#   SOURCE_DATE_EPOCH reproducible timestamp
#   WITH_CRIMSON      1/on/auto/0/off (noble only; jammy lacks GCC >= 13)
#   UBUNTU_MIRROR     apt mirror (default: http://archive.ubuntu.com/ubuntu)
#   DEB_DSC           use an existing .dsc instead of running the source phase
#   DEB_FORCE_CHROOT  1 = recreate the cached base chroot tarball (CLI: force-chroot)
#   DEB_IN_CONTAINER  1 = running in the thin container (creates subuid/subgid)
#   SKIP_DEBUG_PACKAGES  non-empty = drop -dbg packages (CLI: skip-debug)
#   BUILD_DIR         output root relative to the tree (default: build)
#
# Clears PERL5LIB / nix compiler vars and prefers /usr/bin on PATH so
# `nix develop` on-host runs do not break mmdebstrap unshare / host sbuild /
# chroot cmake. Config: nix/templates/sbuild.conf.in.
# Layout under $BUILD_DIR/:
#   dist/                     shared source tarball (with RPM path)
#   debs/<distro>/            binary .deb / .dsc / .changes
#   debs/hermetic/<distro>/   lock + local apt repo + offline chroot
#   debs/chroots/             cached mmdebstrap base chroots
#   tmp/                      host scratch (TMPDIR / mktemp)

set -euo pipefail

phase="${1:-}"
: "${DISTRO:?DISTRO must be set (ubuntu-noble|ubuntu-jammy)}"
: "${CODENAME:?CODENAME must be set (noble|jammy)}"
: "${SOURCE_DATE_EPOCH:?SOURCE_DATE_EPOCH must be set}"
export SOURCE_DATE_EPOCH
BUILD_DIR="${BUILD_DIR:-build}"

ROOT="$PWD"
OUT_ROOT="$ROOT/$BUILD_DIR"
DIST_DIR="$OUT_ROOT/dist"
DEBS_DIR="$OUT_ROOT/debs"
WORKDIR_TMP="$OUT_ROOT/tmp"
ARCH="$(dpkg --print-architecture)"
MIRROR="${UBUNTU_MIRROR:-http://archive.ubuntu.com/ubuntu}"
OUT="$DEBS_DIR/$DISTRO"
HDIR="$DEBS_DIR/hermetic/$DISTRO"
CHROOT_CACHE="$DEBS_DIR/chroots"
LOCKFILE="$HDIR/buildroot_lock.txt"
REPODIR="$HDIR/repo"
DSC=""

# Drop nix-shell leakage that breaks distro packaging:
# - private 0700 TMPDIR → mmdebstrap unshare "Permission denied"
# - nixpkgs PERL5LIB → host sbuild/dpkg-source load wrong Dpkg.pm
# - CC/CXX/CFLAGS/… → sbuild environment_filter forwards them into the
#   build chroot; cmake then tries /nix/store/.../gcc (missing in chroot)
# Prefer /usr/bin packagers over nix-shell PATH entries.
mkdir -p "$DIST_DIR" "$OUT" "$CHROOT_CACHE" "$WORKDIR_TMP"
export TMPDIR="$WORKDIR_TMP" TEMP="$WORKDIR_TMP" TMP="$WORKDIR_TMP"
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

# Shared mmdebstrap flags. ForceIPv4: many CI agents have no IPv6 route while
# Ubuntu mirrors publish AAAA records ("Network is unreachable" in the chroot).
declare -a MMDEBSTRAP_OPTS=(
  --mode=unshare
  --aptopt='Acquire::ForceIPv4 "true"'
)

# Same offline-safe cmake knobs as the RPM flow (ceph_extra_cmake_args).
# -DCMAKE_CXX_STANDARD=23 is added only for crimson builds (seastar defaults to
# C++26, which noble's gcc 13 cannot enable); jammy never builds crimson.
# Always disable LanceDB: Ubuntu cargo is 1.75 and CMake requires >= 1.91; the
# hermetic path also cannot reach crates.io.
cmake_extra_args() {
  local args='-DWITH_CATCH2:BOOL=OFF -DFETCHCONTENT_FULLY_DISCONNECTED:BOOL=ON -DWITH_RADOSGW_LANCEDB:BOOL=OFF'
  if [ "$(crimson_enabled)" = yes ]; then
    args+=' -DCMAKE_CXX_STANDARD=23'
  fi
  echo "$args"
}

log() { echo "[deb-inner:$DISTRO] $*"; }
die() { echo "error: $*" >&2; exit 1; }

require_cmds() {
  local c missing=()
  for c in "$@"; do
    command -v "$c" >/dev/null 2>&1 || missing+=("$c")
  done
  if [ "${#missing[@]}" -gt 0 ]; then
    die "missing required tools: ${missing[*]}"
  fi
}

mirror_lines() {
  # Prefer security.ubuntu.com for the security pocket when using the default
  # archive host. Custom UBUNTU_MIRROR values are used as-is for all pockets
  # (the operator's mirror is expected to publish *-security).
  local security_mirror="$MIRROR"
  case "$MIRROR" in
    http://archive.ubuntu.com/ubuntu|https://archive.ubuntu.com/ubuntu)
      security_mirror="${MIRROR/archive.ubuntu.com/security.ubuntu.com}"
      ;;
  esac
  printf 'deb %s %s main universe\n' "$MIRROR" "$CODENAME"
  printf 'deb %s %s-updates main universe\n' "$MIRROR" "$CODENAME"
  printf 'deb %s %s-security main universe\n' "$security_mirror" "$CODENAME"
}

# Include mirror identity in the cached base-chroot name so changing
# UBUNTU_MIRROR does not reuse a tarball with stale sources.list entries.
chroot_cache_key() {
  printf '%s' "$MIRROR" | sha256sum | awk '{print substr($1, 1, 12)}'
}

# sbuild --chroot-mode=unshare / mmdebstrap --mode=unshare need user namespaces
# and a subuid/subgid range that covers uid 65534 (apt's _apt user).
setup_unshare() {
  require_cmds sbuild mmdebstrap dpkg-source
  if [ "${DEB_IN_CONTAINER:-0}" = 1 ]; then
    [ -e /dev/console ] || touch /dev/console
    echo "root:1:65535" > /etc/subuid
    echo "root:1:65535" > /etc/subgid
  else
    local user
    user="$(id -un)"
    if ! grep -q "^${user}:" /etc/subuid 2>/dev/null \
      || ! grep -q "^${user}:" /etc/subgid 2>/dev/null; then
      die "on-host sbuild unshare needs /etc/subuid and /etc/subgid entries for '$user'"
    fi
  fi
}

phase_source() {
  if [ -n "${DEB_DSC:-}" ]; then
    [ -f "$DEB_DSC" ] || die "DEB_DSC=$DEB_DSC not found"
    DSC="$(readlink -f "$DEB_DSC")"
    log "using existing source package $DSC"
    return 0
  fi

  require_cmds dpkg-source dch bzip2 gzip tar perl
  local vers="${CEPH_VERSION:?CEPH_VERSION must be set}"
  local dvers="${vers}-1${CODENAME}"
  local tarball="$DIST_DIR/ceph-${vers}.tar.bz2"
  local root_tb="$ROOT/ceph-${vers}.tar.bz2"
  local work="$OUT/.work"
  local orig="ceph_${vers}.orig.tar.gz"

  mkdir -p "$OUT" "$DIST_DIR"
  if [ ! -f "$tarball" ]; then
    if [ -f "$root_tb" ] && [ ! -L "$root_tb" ]; then
      mv -f "$root_tb" "$tarball"
    else
      log "no $tarball; running make-dist (needs network)"
      ./make-dist "$vers"
      [ -f "$root_tb" ] || die "make-dist did not produce $root_tb"
      if [ -L "$root_tb" ]; then
        # already points at dist/
        :
      else
        mv -f "$root_tb" "$tarball"
      fi
    fi
  fi
  if [ -L "$root_tb" ] || [ ! -e "$root_tb" ]; then
    ln -sfn "$tarball" "$root_tb"
  fi

  rm -rf "$work"
  mkdir -p "$work"
  # debian/source/format is 1.0: the orig tarball must be gzip, make-dist makes bzip2.
  # gzip -n keeps the output reproducible (no name/mtime in the header).
  log "repacking $tarball -> $orig"
  bzip2 -dc "$tarball" | gzip -9n > "$work/$orig"
  tar -C "$work" --no-same-owner -xzf "$work/$orig"

  rm -rf "$work/ceph-$vers/debian"
  cp -a debian "$work/ceph-$vers/debian"
  if [ -n "${SKIP_DEBUG_PACKAGES:-}" ]; then
    perl -ni -e 'print if(!(/^Package: .*-dbg$/../^$/))' "$work/ceph-$vers/debian/control"
    perl -pi -e 's/--dbg-package.*//' "$work/ceph-$vers/debian/rules"
  fi

  # LanceDB is always disabled in cmake_extra_args (Ubuntu cargo is too old /
  # offline cannot reach crates.io), so drop install lines that would fail
  # dh_install when those artifacts are absent.
  sed -i '/librgw_lancedb/d' "$work/ceph-$vers/debian/librgw2.install"
  sed -i '/libceph_rgw_sal_test_env/d' "$work/ceph-$vers/debian/ceph-test.install"

  (
    cd "$work/ceph-$vers"
    local chvers
    chvers=$(head -1 debian/changelog | perl -ne 's/.*\(//; s/\).*//; print')
    if [ "$chvers" != "$dvers" ]; then
      DEBEMAIL="contact@ceph.com" dch -D "$CODENAME" --force-distribution -b -v "$dvers" "new version"
    fi
  )

  log "dpkg-source -b ceph-$vers (version $dvers)"
  (cd "$work" && dpkg-source -b "ceph-$vers")
  rm -f "$OUT"/ceph_*"${CODENAME}".dsc "$OUT"/ceph_*"${CODENAME}".diff.gz
  mv "$work"/ceph_"${dvers}".dsc "$work"/ceph_"${dvers}".diff.gz "$work/$orig" "$OUT/"
  rm -rf "$work"
  DSC="$OUT/ceph_${dvers}.dsc"
  log "source package: $DSC"
}

# mmdebstrap tarball used as the sbuild unshare chroot.
# jammy's mmdebstrap/sbuild also need adduser+apt in the tarball (buildd variant lacks them).
make_base_chroot() {
  local tarball="$CHROOT_CACHE/${CODENAME}-${ARCH}-$(chroot_cache_key).tar.gz"
  BASE_CHROOT="$tarball"
  if [ -f "$tarball" ] && [ "${DEB_FORCE_CHROOT:-0}" != 1 ]; then
    log "reusing base chroot $tarball (pass force-chroot to recreate)"
    return 0
  fi
  mkdir -p "$CHROOT_CACHE"
  local -a lines
  mapfile -t lines < <(mirror_lines)
  log "creating base chroot $tarball from $MIRROR"
  # mmdebstrap picks the compression from the file suffix, so keep .tar.gz on the temp name.
  local tmp="${tarball%.tar.gz}.tmp.tar.gz"
  rm -f "$tmp"
  mmdebstrap "${MMDEBSTRAP_OPTS[@]}" --variant=buildd --include=adduser,apt \
    --format=tar "$CODENAME" "$tmp" "${lines[@]}"
  mv "$tmp" "$tarball"
}

crimson_enabled() {
  local supported=no
  [ "$CODENAME" = noble ] && supported=yes
  # No colon: empty WITH_CRIMSON (nix minimal shell) stays empty → off.
  # Unset defaults to auto (enable when the distro supports it).
  case "${WITH_CRIMSON-auto}" in
    ""|OFF|off|0|false) echo no ;;
    ON|on|1|true)
      if [ "$supported" = yes ]; then
        echo yes
      else
        echo "WITH_CRIMSON=$WITH_CRIMSON ignored: $CODENAME lacks GCC >= 13" >&2
        echo no
      fi
      ;;
    *) echo "$supported" ;;
  esac
}

parallel_jobs() {
  local nproc_n ram_mb max
  nproc_n="${NPROC:-$(nproc)}"
  ram_mb="$(awk '/^MemTotal:/ {print int($2 / 1024)}' /proc/meminfo)"
  if [ "$nproc_n" -gt 50 ]; then
    max=$((ram_mb / 4000))
  else
    max=$((ram_mb / 3000))
  fi
  [ "$max" -ge 1 ] || max=1
  if [ "$nproc_n" -gt "$max" ]; then echo "$max"; else echo "$nproc_n"; fi
}

# Render nix/templates/sbuild.conf.in for SBUILD_CONFIG.
# Pin distro compilers inside the chroot even if a parent re-exports nix CC/CXX
# (sbuild's environment_filter can forward host CC/CXX into the build).
# Also pin $unshare_tmpdir_template under WORKDIR_TMP: noble/jammy sbuild still
# default that to /tmp/tmp.sbuild.XXXXXXXXXX and ignore $TMPDIR (fixed upstream
# only in 0.88.4+). Unshare needs world-traversable parents and a writable
# template dir for the mapped uid (hence 1777 on the sbuild/ subdir).
render_sbuild_conf() {
  local cmake_args content sbuild_tmp
  cmake_args="$(cmake_extra_args)"
  sbuild_tmp="$WORKDIR_TMP/sbuild"
  mkdir -p "$sbuild_tmp"
  chmod 1777 "$sbuild_tmp"
  content="$(<"$ROOT/nix/templates/sbuild.conf.in")"
  content="${content//@SOURCE_DATE_EPOCH@/${SOURCE_DATE_EPOCH}}"
  content="${content//@CEPH_EXTRA_CMAKE_ARGS@/${cmake_args}}"
  content="${content//@UNSHARE_TMPDIR_TEMPLATE@/${sbuild_tmp}/tmp.sbuild.XXXXXXXXXX}"
  printf '%s\n' "$content"
}

# run_sbuild <chroot-tarball> [extra sbuild args...]; build-dir is $OUT.
run_sbuild() {
  local chroot="$1"
  shift
  local cfg
  cfg="$(mktemp)"
  render_sbuild_conf > "$cfg"
  local -a args=(
    --chroot-mode=unshare "--chroot=$chroot"
    "--dist=$CODENAME" "--arch=$ARCH"
    --no-run-lintian --no-run-autopkgtest
    "--build-dir=$OUT" "-j$(parallel_jobs)"
  )
  if [ "$(crimson_enabled)" = yes ]; then
    args+=(--profiles=pkg.ceph.crimson)
  fi
  mkdir -p "$OUT"
  local rc=0
  SBUILD_CONFIG="$cfg" sbuild "${args[@]}" "$@" "$DSC" || rc=$?
  rm -f "$cfg"
  return "$rc"
}

phase_build() {
  setup_unshare
  phase_source
  make_base_chroot
  log "sbuild (online) $DSC"
  run_sbuild "$BASE_CHROOT"
  log "binary packages in $OUT"
}

phase_hermetic_lock() {
  export DEB_OFFLINE=1
  setup_unshare
  require_cmds apt-ftparchive
  phase_source
  make_base_chroot

  mkdir -p "$HDIR"
  local calc="$HDIR/calc"
  rm -rf "$calc"
  mkdir -p "$calc"

  # Install Build-Depends in the chroot, dump every installed package, then abort
  # the build: only the resolved set is needed, not a ceph compile.
  log "resolving Build-Depends (online) and dumping installed packages"
  rm -f "$OUT"/*.build
  run_sbuild "$BASE_CHROOT" \
    --starting-build-commands='echo HLOCK-BEGIN' \
    --starting-build-commands='dpkg-query -W' \
    --starting-build-commands='echo HLOCK-END' \
    --starting-build-commands='false' >"$calc/sbuild.log" 2>&1 || true

  # Hook output lands in sbuild's .build log; dpkg-query -W prints "package<TAB>version".
  local buildlog
  buildlog="$OUT/$(basename "${DSC%.dsc}")_${ARCH}.build"
  [ -f "$buildlog" ] || die "sbuild log $buildlog not found; see $calc/sbuild.log"
  cp "$buildlog" "$calc/build.log"
  awk '$0 == "HLOCK-END" {on=0} on {print} $0 == "HLOCK-BEGIN" {on=1}' "$buildlog" \
    | awk -F'\t' 'NF == 2 && $1 !~ /^sbuild-build-depends-.*-dummy/ {print $1 "=" $2}' \
    | sort -u > "$calc/lock.raw"
  if [ ! -s "$calc/lock.raw" ]; then
    die "no packages recorded; see $calc/build.log"
  fi
  {
    echo "# ceph sbuild buildroot lock: distro=$DISTRO arch=$ARCH"
    echo "# format: package[:arch]=version"
    cat "$calc/lock.raw"
  } > "$LOCKFILE"
  log "lock: $LOCKFILE ($(grep -vc '^#' "$LOCKFILE") packages)"

  # Download the exact locked versions inside a throwaway chroot of the same suite.
  local -a lines
  mapfile -t lines < <(mirror_lines)
  rm -rf "$REPODIR"
  mkdir -p "$REPODIR"
  cp "$calc/lock.raw" "$calc/pins"
  log "downloading locked packages into $REPODIR"
  # $1 in the hook strings is mmdebstrap's chroot dir, expanded by mmdebstrap, not here.
  # shellcheck disable=SC2016
  mmdebstrap "${MMDEBSTRAP_OPTS[@]}" --variant=apt --format=null "$CODENAME" /dev/null "${lines[@]}" \
    --customize-hook="copy-in $calc/pins /var/tmp" \
    --customize-hook='chroot "$1" sh -c "mkdir -p /var/tmp/dl && cd /var/tmp/dl && xargs -a /var/tmp/pins apt-get download -qq"' \
    --customize-hook="sync-out /var/tmp/dl $REPODIR"

  (
    cd "$REPODIR"
    apt-ftparchive packages . > Packages
    gzip -9nk Packages
    apt-ftparchive release . > Release
  )
  rm -rf "$calc/pins"
  log "hermetic repo ready: $REPODIR ($(find "$REPODIR" -name '*.deb' | wc -l) debs)"
}

phase_hermetic() {
  export DEB_OFFLINE=1
  setup_unshare
  [ -f "$LOCKFILE" ] && [ -d "$REPODIR" ] \
    || die "hermetic lock/repo missing for $DISTRO (expected $LOCKFILE and $REPODIR); run hermetic-lock first"
  # make-dist downloads boost/liburing, which cannot work with --network=none.
  # The tarball is named after the git version, so a new commit invalidates it.
  if [ -z "${DEB_DSC:-}" ] && \
     [ ! -f "$DIST_DIR/ceph-${CEPH_VERSION:?}.tar.bz2" ] && \
     [ ! -f "ceph-${CEPH_VERSION}.tar.bz2" ]; then
    die "$DIST_DIR/ceph-${CEPH_VERSION}.tar.bz2 not found and the offline phase cannot run make-dist; run hermetic-lock (online) for this version first"
  fi
  phase_source

  # Chroot is built offline from the local repo only. The repo is copied into the
  # chroot (sbuild 0.81 on jammy has no bind-mount option) and sources.list points
  # only at it, so sbuild's own 'apt-get update' cannot reach anything else.
  local names
  names="$(grep -v '^#' "$LOCKFILE" | cut -d= -f1 | paste -sd, -)"
  local hchroot="$HDIR/chroot-${CODENAME}-${ARCH}.tar.gz"
  log "creating offline chroot $hchroot from $REPODIR"
  rm -f "$hchroot"
  # shellcheck disable=SC2016
  mmdebstrap "${MMDEBSTRAP_OPTS[@]}" --variant=custom "--include=$names" --format=tar \
    --aptopt='Acquire::AllowInsecureRepositories "true"' \
    --aptopt='APT::Get::AllowUnauthenticated "true"' \
    --customize-hook='mkdir -p "$1/srv/ceph-hermetic-repo"' \
    --customize-hook="sync-in $REPODIR /srv/ceph-hermetic-repo" \
    --customize-hook='chroot "$1" sh -c "rm -f /etc/apt/sources.list /etc/apt/sources.list.d/*; echo \"deb [trusted=yes] file:/srv/ceph-hermetic-repo ./\" > /etc/apt/sources.list"' \
    "$CODENAME" "$hchroot" "deb [trusted=yes] copy://$REPODIR ./"

  log "sbuild (offline, local repo only) $DSC"
  run_sbuild "$hchroot"
  log "binary packages in $OUT"
}

case "$phase" in
  source)        phase_source ;;
  build)         phase_build ;;
  hermetic-lock) phase_hermetic_lock ;;
  hermetic)      phase_hermetic ;;
  *) die "unknown phase '$phase' (source|build|hermetic-lock|hermetic)" ;;
esac
