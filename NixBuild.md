# Build Ceph with Nix

The Ceph project includes a Nix flake that provides a hermetic, reproducible build environment for compiling Ceph on Linux without installing distribution packages on the host. Day-to-day compiles stay in the Nix shell; RPM packaging has two modes:

* **Default (nested thin image):** build-driver starts a distro OCI image (`ceph-rpm-thin:<distro>`, git / rpm-build / mock) via podman and runs `make-srpm` + `mock --rebuild` inside it.
* **On-host (`on-host`):** skip nested thin-image podman; run the same packaging steps on the **current node**. Use when already inside a packaging environment that provides mock (and hermetic tools when needed). Supports `source-only`, online mock, `hermetic-lock`, and `hermetic` (offline **package** rebuild).

Ubuntu `.deb` packaging for `noble` (24.04) and `jammy` (22.04) follows the same pattern with `sbuild` in place of `mock`: a nested thin image (`ceph-deb-thin:<distro>`) by default, or `on-host`. See [Ubuntu packages with sbuild](#ubuntu-packages-with-sbuild).

The flake pins compilers, libraries, and tools via `nixpkgs`, so builds are less sensitive to the host distribution. Dependencies are declared in `nix/deps.nix` and mirror the build profiles defined in `debian/control` (`pkg.ceph.check`, `pkg.ceph.crimson`, and packaging tools).

# Prerequisites

* [Nix](https://nixos.org/download.html) with flakes enabled
* Git (flake inputs are resolved from the git tree)
* A Linux system (`x86_64-linux` is the primary target)
* `podman` or `docker` on PATH for the **default nested thin-image** path; also needed **on-host** for hermetic bootstrap export (`podman`/`skopeo` on the packaging host)
* For `on-host` RPM: packaging tools on the node (`git`, `rpm-build`, `mock`; hermetic also needs `mock-hermetic-repo`, `createrepo_c`, `podman`, `skopeo`)
* For `on-host` deb: `dpkg-dev`, `devscripts`, `git`, `python3` for `source-only`; binary/hermetic phases also need `sbuild` (with `--chroot-mode=unshare`), `mmdebstrap`, and `apt-ftparchive` (`hermetic-lock`; from `apt-utils`), plus `/etc/subuid` and `/etc/subgid` entries for the build user

On first use, generate the lock file:

```
nix flake update
```

If your Nix installation does not enable flakes globally, pass `--extra-experimental-features 'nix-command flakes'` to every `nix` command below, or add that setting to `~/.config/nix/nix.conf`.

# flake.nix Introduction

The flake lives at the root of the ceph.git tree in `flake.nix`. Supporting files are under `nix/`:

| Path | Role |
|------|------|
| `flake.nix` | Flake entry point: dev shells, apps, and packages |
| `nix/deps.nix` | Ceph build dependency lists and profile composition |
| `nix/build-driver.sh` | Build step driver (configure, build, debs, RPM/deb distros) |
| `nix/container.sh` | Nested thin-image build/run (`ceph-*-thin:<distro>`) |
| `nix/on-host.sh` | On-host runners (same phases, no nested image) |
| `nix/rpm-inner.sh` / `nix/deb-inner.sh` | Packaging phases (`source` / `build` / `hermetic-lock` / `hermetic`) |
| `nix/containerfiles/` | Thin-image and mock-bootstrap Containerfiles |
| `nix/templates/` | Mock knobs, sbuild config, default `ceph.conf` |
| `nix/scripts/` | Hermetic helpers (bootstrap image resolve/export, ControliQ URL rewrite) |

To enter the default development shell:

```
nix develop
```

This drops you into a shell with GCC 14, CMake, Ninja, Boost, RocksDB, and the rest of the dependencies needed for a full developer build (including make-check and crimson profiles).

At any time, `nix flake show` lists available outputs, and `./nix/build-driver.sh --help` lists build steps.

# Development Shells

The flake defines several `devShell` variants. Select one with `nix develop .#<name>`:

| Shell | Description |
|-------|-------------|
| `default` | Full developer environment: base + make-check + crimson + packaging tools |
| `minimal` | Core compile dependencies only (no make-check, crimson, or packaging extras) |
| `crimson` | Base + crimson dependencies, without make-check extras |
| `packages` | Base + crimson + packaging helpers (`dpkg`, `rpm`, `fakeroot`, …); distro mock/sbuild tools come from the thin image or on-host node |

Examples:

```
nix develop
nix develop .#minimal
nix develop .#packages
```

Inside a dev shell, the environment sets:

* `CC` / `CXX` to GCC 14
* `FOR_MAKE_CHECK` and `WITH_CRIMSON` according to the selected shell
* `SOURCE_DATE_EPOCH` set from the flake's last git commit time
* `CEPH_NIX_DEPS=1` to mark the Nix-provided environment

# build-driver.sh Introduction

The script `nix/build-driver.sh` orchestrates common Ceph build tasks. It must be run inside a Nix development shell (or via `nix develop -c` / `nix run`).

Default build (configure if needed, then `ninja vstart`):

```
nix develop -c ./nix/build-driver.sh build
```

Pattern: `./nix/build-driver.sh <step> [options…]`. Examples:

```
nix develop -c ./nix/build-driver.sh build          # or: build tests|check
nix develop .#packages -c ./nix/build-driver.sh debs
nix develop .#packages -c ./nix/build-driver.sh <distro> [source-only|hermetic-lock|hermetic] [on-host] …
# <distro> = centos{8,9,10} | fedora{43,44} | rocky{9,10} | ubuntu-{noble,jammy}
# Deb-only extras: force-image | force-chroot | skip-debug
```

Override with env when needed (`BUILD_DIR=…`, `CONFIGURE_ARGS=…`). Full option list: `./nix/build-driver.sh --help`.

RPM and deb steps need a real git checkout (for `git describe` / `make-srpm.sh`). Prefer `nix develop … -c ./nix/build-driver.sh <distro>` over `nix run .#<distro>` (the latter runs from the flake store copy without `.git`). With `nix develop -c`, pass options directly (no `--`); reserve `--` for `nix run .#… -- …`.

## Common Steps

* `configure` / `build` / `debs` / `shell` — cmake, compile (`vstart` | `tests` | `check`), host `make-debs.sh`, or an interactive shell
* RPM distros: `centos{8,9,10}` | `fedora{43,44}` | `rocky{9,10}` — thin `ceph-rpm-thin:<distro>` + mock (or `on-host`)
* Deb distros: `ubuntu-{noble,jammy}` — thin `ceph-deb-thin:<distro>` + sbuild (or `on-host`)
* Shared packaging options: `source-only` | `hermetic-lock` | `hermetic` | `on-host` | `force-image`  
  Deb-only: `force-chroot` | `skip-debug`  
  (`source-only` / `hermetic-lock` / `hermetic` are mutually exclusive; details in the packaging sections below and `./nix/build-driver.sh --help`)

### Custom Commands

Any command can be run inside the Nix development shell without using `build-driver.sh`:

```
nix develop -c shellcheck nix/build-driver.sh
```

Or enter the shell interactively and run commands by hand:

```
nix develop
./nix/build-driver.sh configure
cd build && ninja vstart
```

## Nix Apps

The flake also exposes steps as Nix apps:

```
nix run .#configure|#build|#debs
nix run .#build -- tests|check          # -- required for app args
```

Distro apps (`.#centos9`, `.#ubuntu-noble`, …) exist, but prefer the git tree so `.git` is available:

```
nix develop .#packages -c ./nix/build-driver.sh <distro> [options…]
# or: nix run .#<distro> -- [options…]
```

Apps bundle the required packages and environment variables. They are convenient for one-shot CI jobs; for iterative development, `nix develop` is usually more flexible.

# Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `BUILD_DIR` | `build` | CMake/Ninja **and** packaging output root (see [Output layout](#output-layout)) |
| `WITH_CRIMSON` | `1` in default shell | Enable crimson build profile |
| `CONFIGURE_ARGS` | (empty) | Extra cmake arguments for `build-driver.sh configure` |
| `CEPH_VERSION` | (from git) | Version string for package builds |
| `UBUNTU_MIRROR` | `http://archive.ubuntu.com/ubuntu` | apt mirror for the thin image, base chroot, and hermetic downloads |
| `DEB_DSC` | (empty) | Use an existing `.dsc` and skip the deb source phase |
| `MOCK_CONFIG` | from `DISTRO` in `rpm-inner` | optional mock chroot config override |
| `MOCK_BUILDHOST` | `ceph-nix-mock` | Fixed RPM `%_buildhost` |
| `SOURCE_DATE_EPOCH` | flake `lastModified` (or git) | Reproducible timestamps |
| `CONTAINER_RUNTIME` | (auto: podman, else docker) | Override container CLI (nested thin-image path) |

Example disabling crimson for a minimal configure:

```
WITH_CRIMSON= nix develop .#minimal -c ./nix/build-driver.sh configure
```

# Output layout

All cmake and packaging outputs go under `BUILD_DIR` (default `build/`, already gitignored via `/build`). Override with `BUILD_DIR=…` if needed.

```
$BUILD_DIR/                          # cmake / ninja (configure + build)
$BUILD_DIR/dist/                     # shared source artifacts
  ceph-<version>.tar.bz2             # make-dist / make-srpm source tarball
  ceph-<version>-*.src.rpm           # SRPM
$BUILD_DIR/rpms/                     # binary RPMs (mock --resultdir)
$BUILD_DIR/rpms/hermetic/<distro>/   # RPM hermetic lock + offline repo
  buildroot_lock.json
  repo/                              # RPMs + exported bootstrap image
$BUILD_DIR/rpms/mock/                # on-host hermetic mock basedir (chroots)
$BUILD_DIR/debs/<distro>/            # binary .deb / .dsc / .changes (+ build logs)
$BUILD_DIR/debs/hermetic/<distro>/   # deb hermetic lock + offline apt repo
  buildroot_lock.txt
  repo/
  chroot-<codename>-<arch>.tar.gz    # offline hermetic chroot (hermetic phase)
$BUILD_DIR/debs/chroots/             # cached online mmdebstrap base chroots
  <codename>-<arch>-<mirror-hash>.tar.gz
$BUILD_DIR/tmp/                      # host scratch (TMPDIR / mktemp; not /tmp)
$BUILD_DIR/tmp/sbuild/               # sbuild unshare chroot unpack (not pod /tmp)
```

Notes:

* Tree-root `ceph-*.tar.bz2` / `ceph-*.src.rpm` may appear as **symlinks** into `$BUILD_DIR/dist/` so `make-dist` / `make-srpm.sh` keep working.
* Host temp for packaging is `$BUILD_DIR/tmp/`, not `/tmp` (avoids nix-shell private `TMPDIR`).
* sbuild unshare unpack uses `$BUILD_DIR/tmp/sbuild/` via `$unshare_tmpdir_template` (do not rely on `$TMPDIR` alone on jammy/noble).
* Mock’s `/builddir` and `/etc/mock/` paths are host tooling conventions, not packaging outputs.

# Package Builds

## Debian packages

`build-driver.sh debs` calls `make-debs.sh`, which reads the host `/etc/os-release` for `ID` / `VERSION_CODENAME`.

```
nix develop .#packages -c ./nix/build-driver.sh debs
# or: nix run .#debs
```

Default output is `$BUILD_DIR/debs/` (or a path passed as the first argument).

## Packaging modes (RPM and Ubuntu deb)

Same CLI modes for both; RPM uses mock, Ubuntu uses sbuild:

| Mode | Invoke | Nested thin image? | Result |
|------|--------|--------------------|--------|
| Default | `… <distro>` | yes (`ceph-{rpm,deb}-thin:<distro>`) | binary packages in the image |
| On-host | `… <distro> on-host` | **no** | same phases on the current node |
| Source-only | `… <distro> source-only` (+ optional `on-host`) | yes unless `on-host` | SRPM or `.dsc` only |
| Hermetic | `hermetic-lock` then `hermetic` (+ optional `on-host`) | yes unless `on-host` | offline rebuild from locked local repo |

## RPM packages

### Default: thin packaging image

Packaging uses a **thin** image (no `Dockerfile.build` / `install-deps.sh`). Local tag `ceph-rpm-thin:<distro>`; `FROM` values match `build-with-container.py` `DefaultImage` / `nix/container.sh` (centos stream, fedora, rockylinux). Recipe: `nix/containerfiles/Containerfile.rpm-thin`.

```
nix develop .#packages -c ./nix/build-driver.sh <distro> [source-only|force-image|…]
```

#### What a distro step does (default / online mock)

1. Map the step name → fixed base image; tag local image as `ceph-rpm-thin:<distro>`
2. Ensure that thin image exists (skip if present unless `force-image`)
3. Resolve `CEPH_VERSION` / `SOURCE_DATE_EPOCH` on the host (requires `.git`)
4. `podman run` with the image and `/src` bind-mount, executing `nix/rpm-inner.sh <phase>` (`RPM_IN_CONTAINER=1`). Nested `source-only` runs without `--privileged`; `build` / `hermetic-lock` / `hermetic` use `--privileged`.
5. Inside that phase: `./make-srpm.sh`, then (unless `source-only`) `mock --rebuild` with reproducible-timestamp macros (BuildRequires from live distro repos; knobs from `nix/templates/mock-knobs.cfg.in`, including `--without lancedb --without cephadm_bundling`)

All mock/rpmbuild logic (cfg generation, bootstrap detection, lock/repo/export, offline cfg injection) lives in `nix/rpm-inner.sh`. Nested thin-image build/run lives in `nix/container.sh`; on-host tool checks and runners live in `nix/on-host.sh`. The driver only dispatches. The same inner script runs on-host with `RPM_IN_CONTAINER=0`.

### On-host RPM packaging

Use this when the **current node already provides** the packaging toolchain (`mock` for online builds; mock≥5.7 plus hermetic extras for `hermetic-lock` / `hermetic`). Nix still provides the packaging shell / flake entrypoint; build-driver does **not** start a nested `ceph-rpm-thin` container.

```
nix develop .#packages -c ./nix/build-driver.sh <distro> on-host [source-only|hermetic-lock|hermetic]
```

#### What `on-host` does

1. Skip `ensure_packaging_image` / nested thin-image podman
2. Resolve `CEPH_VERSION` / `SOURCE_DATE_EPOCH` (set `CEPH_VERSION` explicitly if a prior step already ran `make-dist`)
3. `./make-srpm.sh` on the current node (reuses `$BUILD_DIR/dist/ceph-${CEPH_VERSION}.tar.bz2` if present)
4. Then, depending on mode:
   * **default:** `mock --rebuild` on this node (BuildRequires into mock chroot)
   * **source-only:** stop after SRPM
   * **hermetic-lock:** calculate deps + local repo under `$BUILD_DIR/rpms/hermetic/<distro>/`
   * **hermetic:** `mock --hermetic-build` offline **binary RPM** rebuild (requires prior lock/repo)

`source-only`, `hermetic-lock`, and `hermetic` remain mutually exclusive. Each may be combined with `on-host`.

#### Shared source then per-distro packaging

A common workflow is to produce the source tarball once, then package on matching environments:

1. **Once:** produce the source tarball under `$BUILD_DIR/dist/` (for example via `source-only`, or `make-dist` then move/symlink into `dist/`).
2. **Per distro:** on a node that already matches that distro’s packaging environment:

```
export CEPH_VERSION=…   # same string used for make-dist
nix develop .#packages -c ./nix/build-driver.sh centos9 on-host
# or: … hermetic-lock on-host ; … hermetic on-host
```

Distro authenticity comes from the **host OS / packaging environment**, not from a nested Stream9/Rocky container started by build-driver.

### Hermetic mock (locked repos, mock >= 5.7)

Opt-in two-phase flow; default distro builds stay online.

```
# 1) online lock+repo, then 2) offline rebuild (optional: add on-host)
nix develop .#packages -c ./nix/build-driver.sh <distro> hermetic-lock
nix develop .#packages -c ./nix/build-driver.sh <distro> hermetic
```

Artifacts under `$BUILD_DIR/rpms/hermetic/<distro>/` (under `/build`, already gitignored; CI can cache):

* `buildroot_lock.json` — Mock buildroot lockfile
* `repo/` — RPMs + createrepo metadata from `mock-hermetic-repo`, plus the exported bootstrap image

`hermetic-lock` also probes/builds a ready bootstrap image when needed (`nix/containerfiles/Containerfile.mock-bootstrap`) and uses helpers under `nix/scripts/` (resolve stock `bootstrap_image`, ControliQ URL rewrite, export/verify into `repo/`).

`hermetic` fails if lock/repo are missing; run `hermetic-lock` first. `source-only`, `hermetic-lock`, and `hermetic` are mutually exclusive among themselves; each may be paired with `on-host`.

**Where Ceph build deps come from:**

* **Nested thin-image / on-host online mock:** mock installs SRPM **BuildRequires** from CentOS/Fedora/Rocky repos into the chroot.
* **Hermetic mock (nested or on-host):** installs them from the locked local repo under `$BUILD_DIR/rpms/hermetic/<distro>/`.

Nix does not supply those distro BuildRequires; `install-deps.sh` is not used on these RPM paths.

Source tarball and SRPM land under `$BUILD_DIR/dist/`; binary RPMs under `$BUILD_DIR/rpms/`.

## Ubuntu packages with sbuild

`ubuntu-{noble,jammy}` (24.04 / 22.04) are the Debian-side counterpart of the mock RPM steps (same [packaging modes](#packaging-modes-rpm-and-ubuntu-deb); sbuild instead of mock). The existing `debs` step (`make-debs.sh` on the host) is unchanged; these steps build in a clean chroot per distro.

```
nix develop .#packages -c ./nix/build-driver.sh ubuntu-{noble,jammy} [source-only|hermetic-lock|hermetic] [on-host|force-image|force-chroot|skip-debug]…
```

### Thin deb image

Local tag `ceph-deb-thin:<distro>`; `FROM` is `docker.io/ubuntu:24.04` (noble) or `22.04` (jammy), matching `build-with-container.py` / `nix/container.sh`. Recipe: `nix/containerfiles/Containerfile.deb-thin` (distro-native sbuild/mmdebstrap; jammy 0.81, noble 0.85; both support `--chroot-mode=unshare`). Ceph Build-Depends go into the sbuild chroot, not this image.

### What a deb distro step does

`nix/build-driver.sh` resolves `CEPH_VERSION` and `SOURCE_DATE_EPOCH` on the host (requires `.git`), then runs `nix/deb-inner.sh <phase>` via `nix/container.sh` (`podman run --privileged -v <tree>:/src`) or via `nix/on-host.sh` on the node. The phases are:

1. **source** — `make-dist` (skipped if `ceph-<version>.tar.bz2` exists), then repack to `ceph_<version>.orig.tar.gz` (the tree uses `debian/source/format` 1.0, which requires gzip; `gzip -n` keeps it reproducible), copy `debian/`, set the changelog version to `<version>-1<codename>` with `dch -D <codename>`, and run `dpkg-source -b`.
2. **build** — create (or reuse) the mmdebstrap base chroot `$BUILD_DIR/debs/chroots/<codename>-<arch>-<mirror-hash>.tar.gz`, then `sbuild --chroot-mode=unshare` with `--build-dir $BUILD_DIR/debs/<distro>/`.

sbuild receives (via `nix/templates/sbuild.conf.in`):

* `SOURCE_DATE_EPOCH` and `CEPH_EXTRA_CMAKE_ARGS` (`-DWITH_CATCH2=OFF -DFETCHCONTENT_FULLY_DISCONNECTED=ON -DWITH_RADOSGW_LANCEDB=OFF`, plus `-DCMAKE_CXX_STANDARD=23` for crimson builds) through `$build_environment`.
* `--profiles=pkg.ceph.crimson` on noble only (GCC >= 13). `WITH_CRIMSON=off` (or empty) disables it; on jammy it is ignored, as in `make-debs.sh`.
* Parallelism computed from CPU count and RAM, with the same rule as `make-debs.sh`.

LanceDB is always disabled for these sbuild paths: Ubuntu’s distro `cargo` is far below the CMake requirement (≥ 1.91), and the generated source package drops the corresponding `dh_install` lines.

Outputs land in `$BUILD_DIR/debs/<distro>/` (`.deb`, `.dsc`, `.changes`, build logs). The `<mirror-hash>` in the cached online chroot name is a hash of `UBUNTU_MIRROR`, so changing the mirror does not reuse a stale tarball (`force-chroot` forces recreation).

### On-host deb packaging

Use this when the current node already provides the packaging tools. `source-only` needs the Debian source toolchain (`dpkg-source`, `dch`, …); binary and hermetic phases also need `sbuild` with `--chroot-mode`, `mmdebstrap`, and (for `hermetic-lock`) `apt-ftparchive`. The driver checks for the phase-appropriate set and fails with a list of what is missing. Binary/hermetic builds need `/etc/subuid` and `/etc/subgid` ranges that cover uid 65534 for `unshare` mode. No nested `ceph-deb-thin` container is started.

On-host under `nix develop`, the driver and `deb-inner.sh` set `TMPDIR`/`TEMP`/`TMP` to `$BUILD_DIR/tmp`, clear `PERL5LIB`, unset nix-leaked `CC`/`CXX`/`CFLAGS`/cmake prefix vars, and prefer `/usr/bin` packagers so mmdebstrap unshare is not blocked by the private nix-shell tempdir, host sbuild is not broken by nixpkgs Perl modules, and chroot cmake does not try `/nix/store/.../gcc`. sbuild’s `$build_environment` also pins `CC=gcc` / `CXX=g++`. `nix/templates/sbuild.conf.in` sets `$unshare_tmpdir_template` under `$BUILD_DIR/tmp/sbuild/` so the unshare chroot unpack lands on the packaging volume (jammy/noble sbuild ignore `$TMPDIR` for that path; fixed upstream only in 0.88.4+). All mmdebstrap calls pass `Acquire::ForceIPv4` for agents without an IPv6 route.

```
nix develop .#packages -c ./nix/build-driver.sh ubuntu-{noble,jammy} on-host [source-only|hermetic-lock|hermetic]
```

The target distro comes from the step name, not from the host OS: a noble host can build jammy packages because the build happens in the sbuild chroot.

### Hermetic deb builds (locked repo, offline)

Opt-in two-phase flow; default builds stay online.

```
# 1) online lock+repo, then 2) offline rebuild (optional: add on-host)
nix develop .#packages -c ./nix/build-driver.sh ubuntu-{noble,jammy} hermetic-lock
nix develop .#packages -c ./nix/build-driver.sh ubuntu-{noble,jammy} hermetic
```

Artifacts under `$BUILD_DIR/debs/hermetic/<distro>/` (under `/build`, already gitignored; CI can cache):

* `buildroot_lock.txt` — exact `package=version` list of the resolved build environment
* `repo/` — those `.deb` files plus `Packages` / `Release` indexes (flat apt repo)

`hermetic-lock` installs Build-Depends in the sbuild chroot, records the installed set with `dpkg-query`, stops before compiling, and downloads exactly those versions into `repo/`.

`hermetic` fails if the lock or repo is missing. Otherwise it builds a fresh chroot from the local repo only and runs sbuild against it. The repo is copied into the chroot, and its `sources.list` points only at that copy. In the nested path the container runs with `--network=none`. On-host, offline-ness comes from that restricted `sources.list` and sbuild's unshare network isolation (the build itself runs without network); the node is not itself cut off from the network.

As with online builds, hermetic sbuild passes `-DWITH_RADOSGW_LANCEDB=OFF` and drops the LanceDB-related install lines (crates.io is unreachable offline, and Ubuntu `cargo` is too old anyway).

`make-dist` needs the network (submodules, boost, liburing), so the source tarball must exist under `$BUILD_DIR/dist/` before the offline phase. If it is missing, `hermetic` exits immediately with an error instead of attempting `make-dist`. Run `hermetic-lock` or `source-only` first, as in [Shared source then per-distro packaging](#shared-source-then-per-distro-packaging). The RPM hermetic path uses the same preflight.

See [Output layout](#output-layout) for the full path map (`debs/`, `debs/hermetic/`, `debs/chroots/`, `tmp/`).

# Nix Package Output

The flake defines a `packages.ceph` derivation that builds Ceph inside the Nix sandbox and installs binaries into the Nix store:

```
nix build .#ceph
```

This is experimental. It uses a minimal dependency set and may require additional CMake flags or bundled submodules for a complete build. The recommended workflow for day-to-day development is `nix develop` plus `build-driver.sh`.

# Dependency Profiles

Dependencies in `nix/deps.nix` are grouped to match `debian/control` build profiles:

* **base** / **makeCheck** / **crimson** / **packaging** — core compile deps, `make check` extras, crimson libs, and light packaging helpers (`dpkg`/`rpm`/…); full lists in `nix/deps.nix`. Distro mock/sbuild tools come from the thin image or on-host node, not the packaging set.

`ceph.spec.in` is **not** used by the Nix flake to discover host dependencies. For RPM packaging (nested thin image or `on-host`), mock consumes the generated spec’s BuildRequires inside its chroot.
