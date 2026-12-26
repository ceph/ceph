#!/usr/bin/python3
"""build-with-container.py - Build Ceph in a Containerized environment.

build-with-container.py is a self-contained python script meant to assist
with building and testing the Ceph Project source in a (OCI) container.

Benefits of building ceph in a container:
* you do not need ceph dependencies installed on your personal system(s)
* you can build for other distributions than the on you are running
* you can cache the image and save time downloading dependencies
* you can build for multiple different distros on the same build hardware
* you can make experiemental changes to the build scripts, dependency
  packages, compilers, etc. and test them before submitting the changes
  to a real CI job
* it's cool!

This script requires python3 and either podman or docker.

Currently we assume our audience is developers wishing to build and test ceph
locally. As such there are a number of predefined execution steps that loosely
map to a number of development tasks. You can specify one or more execution
steps with the `--execution/-e <step>` option. Other commonly needed options
may include:
* --distro/-d <distro> - Abbreviated name for base distribution & container image
* --build-dir/-b <dir> - Relative path to output directory for builds

For example:
  build-with-container.py -d centos9 -e build
  # the same as running build-with-container.py without any arguments

  Selects CentOS (stream) 9 as the base image and will automatically (if
  needed) build a new container image with the ceph dependencies. It will then
  run a configure and build step to compile the ceph sources.

Example 2:
  build-with-container.py -d ubuntu22.04 -e test -b build.ub2204

  Selects Ubuntu 22.04 as the base image and then automatically (if needed)
  builds a container image with the ceph dependencies. It then will configure
  and make the "make test" dependencies and run the "make test" suite.

Example 3:
  build-with-container.py -d centos9 -e rpm

  Again, will build a new container image with dependencies if needed.
  Then it will create a source rpm and then build binary rpms from
  that source RPM.

Example 4:
  build-with-container.py -d ubuntu24.04 -e debs

  If needed, build a new container image with ubuntu24.04 and ceph dependencies.
  Then build ceph deb packages.

Example 5:
  build-with-container.py -d centos9 --no-container -e rpm

  For a CI system that already runs the job inside the build image: run the
  same steps directly in the current environment, without podman or docker.

Example 6:
  $EDITOR ./my-cool-script.sh && chmod +x ./my-cool-script.sh
  build-with-container.py -d centos9 -b build.hacks -e build -e custom -- /ceph/my-cool-script.sh

  If needed, build a new container image with centos 9 stream and ceph dependencies.
  Then build ceph sources. Then run a custom script from the ceph source dir
  in the container.


The command comes with built-in help. Specify the --help option to print
general command help. Specify the --help-build-steps option to list all
the executable build steps with short descriptions of what they do.
"""

import argparse
import contextlib
import enum
import glob
import hashlib
import json
import logging
import os
import pathlib
import re
import shlex
import shutil
import subprocess
import sys
import time

log = logging.getLogger()


try:
    from enum import StrEnum
except ImportError:

    class StrEnum(str, enum.Enum):
        def __str__(self):
            return self.value


try:
    from functools import cache as ftcache
except ImportError:
    ftcache = lambda f: f


class DistroKind(StrEnum):
    CENTOS10 = "centos10"
    CENTOS8 = "centos8"
    CENTOS9 = "centos9"
    FEDORA43 = "fedora43"
    FEDORA44 = "fedora44"
    ROCKY9 = "rocky9"
    ROCKY10 = "rocky10"
    UBUNTU2004 = "ubuntu20.04"
    UBUNTU2204 = "ubuntu22.04"
    UBUNTU2404 = "ubuntu24.04"
    UBUNTU2604 = "ubuntu26.04"
    DEBIAN12 = "debian12"
    DEBIAN13 = "debian13"
    OPENRUYI = "openruyi"

    @classmethod
    def uses_dnf(cls):
        return {
            cls.CENTOS10,
            cls.CENTOS8,
            cls.CENTOS9,
            cls.FEDORA43,
            cls.FEDORA44,
            cls.ROCKY9,
            cls.ROCKY10,
            cls.OPENRUYI,
        }

    @classmethod
    def uses_rpmbuild(cls):
        # right now this is the same as uses_dnf, but perhaps not always
        # let's be specific in our interface
        return cls.uses_dnf()  # but lazy in the implementation

    @classmethod
    def aliases(cls):
        return {
            # EL distros
            str(cls.CENTOS10): cls.CENTOS10,
            "centos10stream": cls.CENTOS10,
            str(cls.CENTOS8): cls.CENTOS8,
            str(cls.CENTOS9): cls.CENTOS9,
            "centos9stream": cls.CENTOS9,
            str(cls.ROCKY9): cls.ROCKY9,
            'rockylinux9': cls.ROCKY9,
            str(cls.ROCKY10): cls.ROCKY10,
            'rockylinux10': cls.ROCKY10,
            # fedora
            str(cls.FEDORA43): cls.FEDORA43,
            "fc43": cls.FEDORA43,
            str(cls.FEDORA44): cls.FEDORA44,
            "fc44": cls.FEDORA44,
            # ubuntu
            str(cls.UBUNTU2004): cls.UBUNTU2004,
            "ubuntu-focal": cls.UBUNTU2004,
            "focal": cls.UBUNTU2004,
            str(cls.UBUNTU2204): cls.UBUNTU2204,
            "ubuntu-jammy": cls.UBUNTU2204,
            "jammy": cls.UBUNTU2204,
            str(cls.UBUNTU2404): cls.UBUNTU2404,
            "ubuntu-noble": cls.UBUNTU2404,
            "noble": cls.UBUNTU2404,
            str(cls.UBUNTU2604): cls.UBUNTU2604,
            "ubuntu-resolute": cls.UBUNTU2604,
            "resolute": cls.UBUNTU2604,
            # debian
            str(cls.DEBIAN12): cls.DEBIAN12,
            "debian-bookworm": cls.DEBIAN12,
            "bookworm": cls.DEBIAN12,
            str(cls.DEBIAN13): cls.DEBIAN13,
            "debian-trixie": cls.DEBIAN13,
            "trixie": cls.DEBIAN13,
            # openruyi
            str(cls.OPENRUYI): cls.OPENRUYI,
            "openruyi-creek": cls.OPENRUYI,
        }

    @classmethod
    def from_alias(cls, value):
        try:
            return cls.aliases()[value]
        except KeyError:
            valid = ", ".join(sorted(cls.aliases()))
            msg = f"unknown distro: {value!r} not in {valid}"
            raise argparse.ArgumentTypeError(msg)


class DefaultImage(StrEnum):
    # EL distros
    CENTOS10 = "quay.io/centos/centos:stream10"
    CENTOS8 = "quay.io/centos/centos:stream8"
    CENTOS9 = "quay.io/centos/centos:stream9"
    ROCKY9 = "docker.io/rockylinux/rockylinux:9"
    ROCKY10 = "docker.io/rockylinux/rockylinux:10"
    # fedora
    FEDORA43 = "registry.fedoraproject.org/fedora:43"
    FEDORA44 = "registry.fedoraproject.org/fedora:44"
    # ubuntu
    UBUNTU2004 = "docker.io/ubuntu:20.04"
    UBUNTU2204 = "docker.io/ubuntu:22.04"
    UBUNTU2404 = "docker.io/ubuntu:24.04"
    UBUNTU2604 = "docker.io/ubuntu:26.04"
    # debian
    DEBIAN12 = "docker.io/debian:bookworm"
    DEBIAN13 = "docker.io/debian:trixie"
    # openruyi
    OPENRUYI = "community-ci.openruyi.cn/openruyi-oci:riscv64"


class CommandFailed(Exception):
    pass


class DidNotExecute(Exception):
    pass


# Everything Dockerfile.build copies into the image.  A directory entry
# covers every file under it.
_CONTAINER_SOURCES = [
    "Dockerfile.build",
    "debian",
    "src/script/lib-build.sh",
    "src/script/run-make.sh",
    "ceph.spec.in",
    "do_cmake.sh",
    "install-deps.sh",
    "run-make-check.sh",
    "src/script/buildcontainer-setup.sh",
]


def _cmdstr(cmd):
    return " ".join(shlex.quote(c) for c in cmd)


def _podman_requires_system_migrate(output):
    text = output.lower()
    return (
        "invalid internal status" in text
        and "podman system migrate" in text
    )


def _podman_preflight(ctx):
    """Detect and self-heal a known podman failure mode where an
    interrupted or version-skewed store reports an invalid internal
    status until `podman system migrate` is run.
    """
    if ctx._podman_preflight_done:
        return
    if "podman" not in ctx.container_engine:
        ctx._podman_preflight_done = True
        return

    ctx._podman_preflight_done = True
    info_cmd = [ctx.container_engine, "info"]
    res = subprocess.run(info_cmd, capture_output=True, text=True)
    if res.returncode == 0:
        return

    output = f"{res.stdout}\n{res.stderr}"
    if not _podman_requires_system_migrate(output):
        log.warning("podman runtime preflight failed: %s", res.stderr.strip())
        return

    log.warning(
        "podman reported invalid internal status; attempting self-heal with 'podman system migrate'"
    )
    migrate_cmd = [ctx.container_engine, "system", "migrate"]
    mig = subprocess.run(migrate_cmd, capture_output=True, text=True)
    if mig.returncode != 0:
        log.warning("podman system migrate failed: %s", mig.stderr.strip())
        return

    res2 = subprocess.run(info_cmd, capture_output=True, text=True)
    if res2.returncode == 0:
        log.info("podman runtime preflight recovered after system migrate")
    else:
        log.warning("podman info still failing after migrate: %s", res2.stderr.strip())


def _run(cmd, *args, **kwargs):
    ctx = kwargs.pop("ctx", None)
    if ctx and ctx.dry_run:
        log.info("(dry-run) Not Executing command: %s", _cmdstr(cmd))
        # because we can not return a result (as we did nothing)
        # raise a specific exception to be caught by higher layer
        raise DidNotExecute(cmd)

    cmd0 = str(cmd[0]) if cmd else ""
    if ctx and "podman" in cmd0:
        _podman_preflight(ctx)

    log.info("Executing command: %s", _cmdstr(cmd))
    return subprocess.run(cmd, *args, **kwargs)


def _ccache_dir(ctx):
    return str(ctx.cli.ccache_dir).format(
        homedir=ctx.cli.homedir or "",
        build_dir=ctx.cli.build_dir or "",
        distro=ctx.cli.distro or "",
    )


def _host_env(ctx):
    """Return the variables a container would get from --env-file and -e,
    for running a step without a container.
    """
    env = {}
    for line in ctx._env_file() or []:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        # a bare name means "pass it through", which a child process of
        # this script gets anyway
        if sep:
            env[key] = value
    env["HOMEDIR"] = ctx.cli.homedir
    if ctx.cli.build_dir:
        env["BUILD_DIR"] = ctx.cli.build_dir
    if ctx.cli.ccache_dir:
        env["CCACHE_DIR"] = _ccache_dir(ctx)
        env["CCACHE_BASEDIR"] = ctx.cli.homedir
    if ctx.npm_cache_dir:
        env["NPM_CACHEDIR"] = str(ctx.npm_cache_dir)
    return env


def _host_cmd(ctx, args, *, workdir=None):
    """Return a command that runs a build step in the current environment.
    Used with --no-container, when this script already runs inside the
    build image.
    """
    os.environ.update(_host_env(ctx))
    cmd = list(args)
    if workdir:
        cmd = ["sh", "-c", 'cd "$0" && exec "$@"', str(workdir)] + cmd
    return cmd


def _container_cmd(
    ctx, args, *, workdir=None, interactive=False, extra_args=None
):
    if ctx.cli.no_container:
        return _host_cmd(ctx, args, workdir=workdir)
    rm_container = not ctx.cli.keep_container
    cmd = [
        ctx.container_engine,
        "run",
        "--name=ceph_build",
    ]
    if interactive:
        cmd.append("-it")
    if rm_container:
        cmd.append("--rm")
    if "podman" in ctx.container_engine:
        cmd.append("--pids-limit=-1")
    if ctx.map_user:
        cmd.append("--user=0")
    if ctx.cli.env_file:
        cmd.append(f"--env-file={ctx.cli.env_file.absolute()}")
    if workdir:
        cmd.append(f"--workdir={workdir}")
    cwd = pathlib.Path(".").absolute()
    overlay = ctx.overlay()
    if overlay and overlay.temporary:
        cmd.append(f"--volume={cwd}:{ctx.cli.homedir}:O")
    elif overlay:
        cmd.append(
            f"--volume={cwd}:{ctx.cli.homedir}:O,upperdir={overlay.upper},workdir={overlay.work}"
        )
    else:
        cmd.append(f"--volume={cwd}:{ctx.cli.homedir}:Z")
    cmd.append(f"-eHOMEDIR={ctx.cli.homedir}")
    if ctx.cli.build_dir:
        cmd.append(f"-eBUILD_DIR={ctx.cli.build_dir}")
    if ctx.cli.ccache_dir:
        cmd.append(f"-eCCACHE_DIR={_ccache_dir(ctx)}")
        cmd.append(f"-eCCACHE_BASEDIR={ctx.cli.homedir}")
    token_handling = ctx.github_token_handling()
    if token_handling is not GitHubTokenHandling.DISABLED:
        if token_handling is GitHubTokenHandling.ENABLED_IN_ENVIRON:
            # Forward GITHUB_TOKEN from this script's own environment
            # into the container. A bare `-e NAME` (no `=value`) is
            # resolved by the container engine from its own calling
            # environment, so the secret value never appears as a
            # command line argument, in _cmdstr() output, or in logs.
            # If the token instead only came from --env-file, the
            # engine's existing --env-file handling above already
            # supplies it and nothing further is needed here.
            cmd.append("-eGITHUB_TOKEN")
        # Configure Git (inside the container) to authenticate
        # HTTPS requests to github.com using GITHUB_TOKEN, via a
        # credential helper that reads the token from the container's
        # own environment only when Git asks for credentials. This
        # only affects Git-over-HTTPS to github.com (e.g. CMake
        # FetchContent/ExternalProject_Add dependency fetches); it
        # does not authenticate curl, the GitHub API, or container
        # registries. None of the values below contain the token
        # itself, only a reference to the GITHUB_TOKEN variable name.
        cmd.append("-eGIT_CONFIG_COUNT=1")
        cmd.append(
            "-eGIT_CONFIG_KEY_0=credential.https://github.com.helper"
        )
        cmd.append(
            "-eGIT_CONFIG_VALUE_0="
            '!f() { echo "username=x-access-token"; '
            'echo "password=$GITHUB_TOKEN"; }; f'
        )
    cmd.extend(extra_args or [])
    cmd.extend(ctx.cli.extra or [])
    if ctx.npm_cache_dir:
        # use :z so that other builds can use the cache
        cmd.extend([
            f'--volume={ctx.npm_cache_dir}:/npmcache:z',
            '--env=NPM_CACHEDIR=/npmcache'
        ])
    cmd.append(ctx.image_name)
    cmd.extend(args)
    return cmd


def _git_command(ctx, args):
    cmd = ["git"]
    cmd.extend(args)
    return cmd


# Assume that the git version will not be changing after the 1st time
# the command is run.
@ftcache
def _git_current_branch(ctx):
    cmd = _git_command(ctx, ["rev-parse", "--abbrev-ref", "HEAD"])
    res = _run(cmd, check=True, capture_output=True)
    return res.stdout.decode("utf8").strip()


def _git_current_sha(ctx, short=True):
    args = ["rev-parse"]
    if short:
        args.append("--short")
    args.append("HEAD")
    cmd = _git_command(ctx, args)
    res = _run(cmd, check=True, capture_output=True)
    return res.stdout.decode("utf8").strip()


def _sanitize_for_oci_tag(branch_name):
    """Sanitize a git branch name to be OCI tag compliant.

    OCI tags must match: [a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}
    """
    sanitized = branch_name.replace("/", "-")
    sanitized = re.sub(r"[^a-zA-Z0-9._-]", "_", sanitized)
    sanitized = re.sub(r"^[^a-zA-Z0-9_]+", "", sanitized)
    result = sanitized[:128] if sanitized else "UNKNOWN"

    if result != branch_name:
        log.warning(
            "Branch name '%s' was sanitized to '%s' for OCI tag compliance",
            branch_name,
            result
        )

    return result


def _source_files():
    for path in sorted(_CONTAINER_SOURCES):
        path = pathlib.Path(path)
        if path.is_dir():
            yield from sorted(p for p in path.rglob("*") if p.is_file())
        else:
            yield path


@ftcache
def _hash_sources(ctx, bsize=4096):
    hh = hashlib.sha256()
    buf = bytearray(bsize)
    for path in _source_files():
        # The name as well as the contents: a file added to, removed from
        # or renamed within a directory must change the hash too.
        hh.update(f"{path}\0".encode("utf8"))
        with open(path, "rb") as fh:
            while True:
                rlen = fh.readinto(buf)
                hh.update(buf[:rlen])
                if rlen < len(buf):
                    break
    for cmd in ctx.cli.custom_image_build_commands or []:
        hh.update(cmd.encode("utf8"))
    return f"sha256:{hh.hexdigest()}"


class Steps(StrEnum):
    DNF_CACHE = "dnfcache"
    BUILD_CONTAINER = "build-container"
    CONTAINER = "container"
    CONFIGURE = "configure"
    NPM_CACHE = "npmcache"
    BUILD = "build"
    BUILD_TESTS = "buildtests"
    TESTS = "tests"
    CUSTOM = "custom"
    SOURCE_RPM = "source-rpm"
    FIND_SRPM = "find-srpm"
    RPM = "rpm"
    DEBS = "debs"
    PACKAGES = "packages"
    INTERACTIVE = "interactive"


class ImageSource(StrEnum):
    CACHE = "cache"
    PULL = "pull"
    BUILD = "build"

    @classmethod
    def argument(cls, value):
        try:
            return {cls(v) for v in value.split(",")}
        except Exception:
            raise argparse.ArgumentTypeError(
                f"the argument must be one of {cls.hint()}"
                " or a comma delimited list of those values"
            )

    @classmethod
    def hint(cls):
        return ", ".join(s.value for s in cls)


class GitHubTokenHandling(enum.Enum):
    # No GITHUB_TOKEN is available (from either the environment or an
    # --env-file); nothing should be forwarded into the container.
    DISABLED = enum.auto()
    # A GITHUB_TOKEN is available, but only via --env-file. The
    # container engine's own --env-file handling already supplies it;
    # no extra `-e` argument is needed.
    ENABLED = enum.auto()
    # A GITHUB_TOKEN is available in this process's own environment
    # (regardless of whether it's also in the --env-file). It must be
    # forwarded explicitly with a bare `-e GITHUB_TOKEN` so the
    # container engine copies the value from its own calling
    # environment rather than the command line.
    ENABLED_IN_ENVIRON = enum.auto()


class ImageVariant(StrEnum):
    DEFAULT = 'default'  # build everything + make check
    # test dependencies will not be instaled, other parameters
    # are automatically pulled from the environment (etc)
    PACKAGES_AUTO = 'packages'
    # test dependencies will not be installed nor crimson deps
    PACKAGES_MINIMAL = 'packages.minimal'
    # test dependencies skipped but crimson deps are included
    PACKAGES_AND_CRIMSON = 'packages.crimson'


class Context:
    """Command context."""

    def __init__(self, cli):
        self.cli = cli
        self._engine = None
        self._podman_preflight_done = False
        self.distro_cache_name = ""
        self.current_srpm = None

    @property
    def container_engine(self):
        if self._engine is not None:
            return self._engine
        if self.cli.container_engine:
            return self.cli.container_engine

        for ctr_eng in ["podman", "docker"]:
            if shutil.which(ctr_eng):
                break
        else:
            raise RuntimeError("no container engine found")
        log.debug("found container engine: %r", ctr_eng)
        self._engine = ctr_eng
        return self._engine

    @property
    def image_name(self):
        base = self.cli.image_repo or "ceph-build"
        return f"{base}:{self.target_tag()}"

    @ftcache
    def _env_file(self):
        if not self.cli.env_file:
            return None
        with open(self.cli.env_file) as fh:
            return fh.readlines()

    @ftcache
    def lookup_env_file(self, key):
        """Simplistic env file parser/key lookup function.
        Finds a value assignment in the env file, returns str unless
        the env file parameter is not set or the key is not present,
        in that case None will be returned.
        """
        # This script has minimal dependencies and so we avoid using
        # a 3rd party "env file parser" library.
        lines = self._env_file()
        if not lines:
            return None
        prefix = f'{key}='
        found = None
        for line in lines:
            if line.startswith(prefix):
                found = line
        if not found:
            return None
        temp_value = found.strip().split('=', 1)[-1]
        # ensure there's only one value on this line, otherwise we could be
        # reading garbage, or an arbitary shell command
        values = shlex.split(temp_value)
        if len(values) != 1:
            raise ValueError(f"unexpected value in env file: {found!r}")
        return values[0]

    @ftcache
    def github_token_handling(self):
        """Return a GitHubTokenHandling value describing whether and how
        a GITHUB_TOKEN should be forwarded into the container. The
        secret value itself is only held transiently (for this presence
        check and, if sourced from the environment, for the container
        engine's own env-passthrough) and is never written into any
        generated command, exception, or log message.
        """
        from_env = os.environ.get('GITHUB_TOKEN')
        from_file = self.lookup_env_file('GITHUB_TOKEN')
        log.debug("Environment GITHUB_TOKEN present=%r", from_env is not None)
        log.debug(
            "Env file GITHUB_TOKEN present=%r", from_file is not None
        )
        if (
            from_env != from_file
            and from_env is not None
            and from_file is not None
        ):
            raise ValueError(
                'conflicting GITHUB_TOKEN values in env and env file'
            )
        if from_env is not None:
            return GitHubTokenHandling.ENABLED_IN_ENVIRON
        if from_file is not None:
            return GitHubTokenHandling.ENABLED
        return GitHubTokenHandling.DISABLED

    def packages_build(self):
        """Return true if only packages will be build (not make check)."""
        return self.cli.image_variant in {
            ImageVariant.PACKAGES_AUTO,
            ImageVariant.PACKAGES_MINIMAL,
            ImageVariant.PACKAGES_AND_CRIMSON,
        }

    @ftcache
    def _with_crimson(self):
        with_crimson = os.environ.get('WITH_CRIMSON')
        log.debug("Environment WITH_CRIMSON=%r", with_crimson)
        with_crimson2 = self.lookup_env_file('WITH_CRIMSON')
        log.debug("Env file WITH_CRIMSON=%r", with_crimson2)
        if (
            with_crimson != with_crimson2
            and (with_crimson is not None)
            and (with_crimson2 is not None)
        ):
            raise ValueError(
                'conflicting WITH_CRIMSON values in env and env file'
            )
        elif with_crimson2 is not None:
            with_crimson = with_crimson2
        return with_crimson

    def variant(self):
        """Return calculated variant. Checks env vars to select between
        packages with or without crimson.
        """
        with_crimson = self._with_crimson()
        if (
            self.cli.image_variant is ImageVariant.PACKAGES_AUTO
            and with_crimson
        ):
            return ImageVariant.PACKAGES_AND_CRIMSON
        elif self.cli.image_variant is ImageVariant.PACKAGES_AUTO:
            return ImageVariant.PACKAGES_MINIMAL
        return self.cli.image_variant

    def crimson_build(self):
        """Detects if crimson deps should be installed in the build image.
        Returns True/False if build flag is known or None for default.
        """
        if self.variant() is ImageVariant.PACKAGES_AND_CRIMSON:
            return True
        if self.variant() is ImageVariant.DEFAULT:
            with_crimson = self._with_crimson()
            return None if with_crimson is None else bool(with_crimson)
        return False

    def target_tag(self):
        suffix = ""
        if self.cli.tag and self.cli.tag.startswith("+"):
            suffix = f".{self.cli.tag[1:]}"
        elif self.cli.tag:
            return self.cli.tag
        branch = self.cli.current_branch
        if not branch:
            try:
                branch = _git_current_branch(self)
            except subprocess.CalledProcessError:
                branch = "UNKNOWN"
        # Sanitize branch name to be OCI tag compliant
        branch = _sanitize_for_oci_tag(branch)
        variant = self.variant()
        if variant is not ImageVariant.DEFAULT:
            suffix = f".{variant}{suffix}"
        return f"{branch}.{self.cli.distro}{suffix}"

    def base_branch(self):
        # because git truly is the *stupid* content tracker there's not a
        # simple way to detect base branch. In BWC the base branch is really
        # only here for an optional 2nd level of customization in the build
        # container bootstrap we default to `main` even when that's not true.
        # One can explicltly set the base branch on the command line to invoke
        # customizations (that don't yet exist) or invalidate image caching.
        return self.cli.base_branch or "main"

    @property
    def from_image(self):
        if self.cli.base_image:
            return self.cli.base_image
        distro_images = {
            fld.value: getattr(DefaultImage, fld.name).value
            for fld in DistroKind
        }
        return distro_images[self.cli.distro]

    @property
    def dnf_cache_dir(self):
        if self.cli.dnf_cache_path and self.distro_cache_name:
            path = (
                pathlib.Path(self.cli.dnf_cache_path) / self.distro_cache_name
            )
            path = path.expanduser()
            return path.resolve()
        return None

    @property
    def npm_cache_dir(self):
        if self.cli.npm_cache_path:
            path = pathlib.Path(self.cli.npm_cache_path)
            path = path.expanduser()
            return path.resolve()
        return None

    @property
    def map_user(self):
        # TODO: detect if uid mapping is needed
        return os.getuid() != 0

    @property
    def dry_run(self):
        return self.cli.dry_run

    @contextlib.contextmanager
    def user_command(self):
        """Handle subprocess execptions raised by commands we expect to be fallible.
        Helps hide traceback noise when just running commands.
        """
        try:
            yield
        except subprocess.SubprocessError as err:
            if self.cli.debug:
                raise
            raise CommandFailed() from err
        except DidNotExecute:
            pass

    def overlay(self):
        if not self.cli.overlay_dir:
            return None
        overlay = Overlay(temporary=self.cli.overlay_dir == "-")
        if not overlay.temporary:
            obase = pathlib.Path(self.cli.overlay_dir).resolve()
            # you can't nest the workdir inside the upperdir at least on the
            # version of podman I tried. But the workdir does need to be on the
            # same FS according to the docs.  So make the workdir and the upper
            # dir (content) siblings within the specified dir. podman doesn't
            # have the courtesy to manage the workdir automatically when
            # specifying upper dir.
            overlay.upper = obase / "content"
            overlay.work = obase / "work"
        return overlay


class Overlay:
    def __init__(self, temporary=True, upper=None, work=None):
        self.temporary = temporary
        self.upper = upper
        self.work = work


class Builder:
    """Organize and manage the build steps."""

    _steps = {}

    def __init__(self):
        self._did_steps = set()
        self._reported_failed = False

    def wants(self, step, ctx, *, force=False, top=False):
        log.info("want to execute build step: %s", step)
        if ctx.cli.no_prereqs and not top:
            log.info("Running prerequisite steps disabled")
            return
        if step in self._did_steps and not force:
            log.info("step already done: %s", step)
            return
        if not self._did_steps:
            prepare_env_once(ctx)
        with self._timer(step):
            self._steps[step](ctx)
            self._did_steps.add(step)

    def available_steps(self):
        return [str(k) for k in self._steps]

    @contextlib.contextmanager
    def _timer(self, step):
        ns = argparse.Namespace(start=time.monotonic())
        status = "not-started"
        try:
            yield ns
            status = "completed"
        except Exception:
            status = "failed"
            raise
        finally:
            ns.end = time.monotonic()
            ns.duration = int(ns.end - ns.start)
            hrs, _rest = map(int, divmod(ns.duration, 3600))
            mins, secs = map(int, divmod(_rest, 60))
            ns.duration_hms = f"{hrs:02}:{mins:02}:{secs:02}"
            if not self._reported_failed:
                log.info(
                    "step done: %s %s in %s", step, status, ns.duration_hms
                )
            self._reported_failed = status == "failed"

    @classmethod
    def set(self, step):
        def wrap(f):
            self._steps[step] = f
            f._for_step = step
            return f

        return wrap

    @classmethod
    def docs(cls):
        for step, func in cls._steps.items():
            yield str(step), getattr(func, "__doc__", "")


def prepare_env_once(ctx):
    overlay = ctx.overlay()
    if overlay and not overlay.temporary:
        log.info("Creating overlay dirs: %s, %s", overlay.upper, overlay.work)
        overlay.upper.mkdir(parents=True, exist_ok=True)
        overlay.work.mkdir(parents=True, exist_ok=True)


@Builder.set(Steps.DNF_CACHE)
def dnf_cache_dir(ctx):
    """Set up a DNF cache directory for reuse across container builds."""
    if ctx.cli.distro not in DistroKind.uses_dnf():
        return
    if not ctx.cli.dnf_cache_path:
        return

    ctx.distro_cache_name = f"_ceph_{ctx.cli.distro}"
    cache_dir = ctx.dnf_cache_dir
    (cache_dir / "lib").mkdir(parents=True, exist_ok=True)
    (cache_dir / "cache").mkdir(parents=True, exist_ok=True)
    (cache_dir / ".DNF_CACHE").touch(exist_ok=True)


@Builder.set(Steps.NPM_CACHE)
def npm_cache_dir(ctx):
    """Set up an NPM cache directory for reuse across container builds."""
    if not ctx.cli.npm_cache_path:
        return
    ctx.npm_cache_dir.mkdir(parents=True, exist_ok=True)


@Builder.set(Steps.BUILD_CONTAINER)
def build_container(ctx):
    """Generate a build environment container image."""
    if ctx.cli.no_container:
        log.info("--no-container: not building a container image")
        return
    ctx.build.wants(Steps.DNF_CACHE, ctx)
    cmd = [
        ctx.container_engine,
        "build",
        "--pull",
        "-t",
        ctx.image_name,
        f"--label=io.ceph.build-with-container.src={_hash_sources(ctx)}",
        f"--label=io.ceph.build-with-container.image-variant={ctx.variant()}",
        f"--build-arg=CEPH_BASE_BRANCH={ctx.base_branch()}",
    ]
    if ctx.cli.distro:
        cmd.append(f"--build-arg=DISTRO={ctx.from_image}")
    if ctx.dnf_cache_dir and "docker" in ctx.container_engine:
        log.warning(
            "The --volume option is not supported by docker build/buildx. Skipping dnf cache dir mounts"
        )
    elif ctx.dnf_cache_dir:
        cmd += [
            f"--volume={ctx.dnf_cache_dir}/lib:/var/lib/dnf:Z",
            f"--volume={ctx.dnf_cache_dir}:/var/cache/dnf:Z",
            "--build-arg=CLEAN_DNF=no",
        ]
    if ctx.packages_build():
        cmd.append("--build-arg=FOR_MAKE_CHECK=false")
    crimson_build = ctx.crimson_build()
    if crimson_build is not None:
        # the WITH_CRIMSON var is false only when empty (in install-deps)
        with_crimson = '1' if crimson_build else ''
        cmd.append(f"--build-arg=WITH_CRIMSON={with_crimson}")
    if ctx.cli.build_args:
        cmd.extend([f"--build-arg={v}" for v in ctx.cli.build_args])
    if ctx.cli.custom_image_build_commands:
        joined = "\n".join(ctx.cli.custom_image_build_commands)
        cmd.append(f"--build-arg=CUSTOM_IMAGE_COMMANDS={joined}")
    cmd += ["-f", ctx.cli.containerfile, ctx.cli.containerdir]
    with ctx.user_command():
        _run(cmd, check=True, ctx=ctx)


def _check_cached_image(ctx):
    inspect_cmd = [
        ctx.container_engine,
        "image",
        "inspect",
        ctx.image_name,
    ]
    res = _run(inspect_cmd, check=False, capture_output=True)
    if res.returncode != 0:
        log.info("Container image %s not present", ctx.image_name)
        return False, False

    log.info("Container image %s present", ctx.image_name)
    ctr_info = json.loads(res.stdout)[0]
    labels = {}
    if "Labels" in ctr_info:
        labels = ctr_info["Labels"]
    elif "Labels" in ctr_info.get("ContainerConfig", {}):
        labels = ctr_info["ContainerConfig"]["Labels"]
    elif "Labels" in ctr_info.get("Config", {}):
        labels = ctr_info["Config"]["Labels"]
    saved_hash = labels.get("io.ceph.build-with-container.src", "")
    curr_hash = _hash_sources(ctx)
    if saved_hash == curr_hash:
        log.info("Container passes source check")
        return True, True
    log.info("Container sources do not match: %s", curr_hash)
    return True, False


@Builder.set(Steps.CONTAINER)
def get_container(ctx):
    """Build or fetch a container image that we will build in."""
    if ctx.cli.no_container:
        log.info("--no-container: using the current environment")
        return
    pull_cmd = [
        ctx.container_engine,
        "pull",
        ctx.image_name,
    ]
    allowed = ctx.cli.image_sources or ImageSource
    if ImageSource.CACHE in allowed:
        log.info("Checking for cached image")
        present, hash_ok = _check_cached_image(ctx)
        if present and hash_ok or len(allowed) == 1:
            return
    if ImageSource.PULL in allowed:
        log.info("Checking for image in remote repository")
        res = _run(pull_cmd, check=False, capture_output=True)
        if res.returncode == 0:
            log.info("Container image %s pulled successfully", ctx.image_name)
            present, hash_ok = _check_cached_image(ctx)
            if present and hash_ok:
                return
    log.info("Container image %s needed", ctx.image_name)
    if ImageSource.BUILD in allowed:
        ctx.build.wants(Steps.BUILD_CONTAINER, ctx)
        return
    raise ValueError("no available image sources")


@Builder.set(Steps.CONFIGURE)
def bc_configure(ctx):
    """Configure the build.

    Use the environment variable CONFIGURE_ARGS to pass custom arguments
    for cmake configuration if needed.
    """
    ctx.build.wants(Steps.CONTAINER, ctx)
    ctx.build.wants(Steps.NPM_CACHE, ctx)
    cmd = _container_cmd(
        ctx,
        [
            "bash",
            "-c",
            f"cd {ctx.cli.homedir} && source ./src/script/run-make.sh && has_build_dir || configure ${{CONFIGURE_ARGS}}",
        ],
    )
    with ctx.user_command():
        _run(cmd, check=True, ctx=ctx)


@Builder.set(Steps.BUILD)
def bc_build(ctx):
    """Execute a standard build."""
    ctx.build.wants(Steps.NPM_CACHE, ctx)
    ctx.build.wants(Steps.CONFIGURE, ctx)
    cmd = _container_cmd(
        ctx,
        [
            "bash",
            "-c",
            f"cd {ctx.cli.homedir} && source ./src/script/run-make.sh && build vstart",
        ],
    )
    with ctx.user_command():
        _run(cmd, check=True, ctx=ctx)


@Builder.set(Steps.BUILD_TESTS)
def bc_build_tests(ctx):
    """Build the tests."""
    ctx.build.wants(Steps.NPM_CACHE, ctx)
    ctx.build.wants(Steps.CONFIGURE, ctx)
    cmd = _container_cmd(
        ctx,
        [
            "bash",
            "-c",
            f"cd {ctx.cli.homedir} && source ./src/script/run-make.sh && build tests",
        ],
        # for compatibility with earlier versions that baked this env var
        # into the build images
        extra_args=['-eFOR_MAKE_CHECK=1'],
    )
    with ctx.user_command():
        _run(cmd, check=True, ctx=ctx)


@Builder.set(Steps.TESTS)
def bc_run_tests(ctx):
    """Execute the tests."""
    ctx.build.wants(Steps.NPM_CACHE, ctx)
    ctx.build.wants(Steps.BUILD_TESTS, ctx)
    cmd = _container_cmd(
        ctx,
        [
            "bash",
            "-c",
            f"cd {ctx.cli.homedir} && source ./run-make-check.sh && build tests && run",
        ],
    )
    with ctx.user_command():
        _run(cmd, check=True, ctx=ctx)


@Builder.set(Steps.SOURCE_RPM)
def bc_make_source_rpm(ctx):
    """Build SRPMs."""
    ctx.build.wants(Steps.NPM_CACHE, ctx)
    ctx.build.wants(Steps.CONTAINER, ctx)
    make_srpm_cmd = f"cd {ctx.cli.homedir} && ./make-srpm.sh"
    if ctx.cli.ceph_version:
        make_srpm_cmd = f"{make_srpm_cmd} {ctx.cli.ceph_version}"
    cmd = _container_cmd(
        ctx,
        [
            "bash",
            "-c",
            make_srpm_cmd,
        ],
    )
    with ctx.user_command():
        _run(cmd, check=True, ctx=ctx)


def _glob_search(ctx, pattern):
    overlay = ctx.overlay()
    try:
        return glob.glob(pattern, root_dir=overlay.upper if overlay else None)
    except TypeError:
        log.info("glob with root_dir failed... falling back to chdir")
    try:
        prev_dir = os.getcwd()
        if overlay:
            os.chdir(overlay.upper)
            log.debug("chdir %s -> %s", prev_dir, overlay.upper)
        result = glob.glob(pattern)
    finally:
        if overlay:
            os.chdir(prev_dir)
    return result


def _find_srpm_glob(ctx, pattern):
    paths = _glob_search(ctx, pattern)
    if len(paths) > 1:
        raise RuntimeError(
            "too many matching source rpms"
            f" (rename or remove unwanted files matching {pattern} in the"
            " ceph dir and try again)"
        )
    if not paths:
        log.info("No SRPM found for pattern: %s", pattern)
        return None
    return paths[0]


def _find_srpm_by_rpm_query(ctx):
    log.info("Querying spec file for rpm versions")  # XXX: DEBUG
    rpmquery_args = [
        "rpm", "--qf", "%{version}-%{release}\n", "--specfile", "ceph.spec"
    ]
    rpmquery_cmd = ' '.join(shlex.quote(cmd) for cmd in rpmquery_args)
    cmd = _container_cmd(
        ctx,
        [
            "bash",
            "-c",
            f"cd {ctx.cli.homedir} && {rpmquery_cmd}",
        ],
    )
    res = _run(cmd, check=False, capture_output=True)
    if res.returncode != 0:
        log.warning("Failed to list rpm versions")
        return None
    versions = set(l.strip() for l in res.stdout.decode().splitlines())
    if len(versions) > 1:
        raise RuntimeError("too many versions in rpm query")
    version = list(versions)[0]
    filename = f'ceph-{version}.src.rpm'
    # lazily reuse the glob match function to detect file presence even tho
    # it's not got any wildcard chars
    return _find_srpm_glob(ctx, filename)


@Builder.set(Steps.FIND_SRPM)
def bc_find_srpm(ctx):
    """Find the current/matching Source RPM."""
    # side effects ctx setting current_srpm to a string when match is found.
    if ctx.cli.srpm_match == 'any':
        ctx.current_srpm = _find_srpm_glob(ctx, "ceph*.src.rpm")
    elif ctx.cli.srpm_match == 'versionglob':
        # in theory we could probably drop this method now that
        # _find_srpm_by_rpm_query exists, but this is retained in case I missed
        # something and that this is noticeably faster since it doesn't need to
        # start a container
        if not ctx.cli.ceph_version:
            head_sha = _git_current_sha(ctx)
            srpm_glob = f"ceph*.g{head_sha}.*.src.rpm"
        else:
            # Given a tarball with a name like
            #   ceph-19.3.0-7462-g565e5c65.tar.bz2
            # The SRPM name would be:
            #   ceph-19.3.0-7462.g565e5c65.el9.src.rpm
            # This regex replaces the second '-' with a '.'
            srpm_version = re.sub(
                r"(\d+\.\d+\.\d+-\d+)-(.*)",
                r"\1.\2",
                ctx.cli.ceph_version
            )
            srpm_glob = f"ceph-{srpm_version}.*.src.rpm"
        ctx.current_srpm = _find_srpm_glob(ctx, srpm_glob)
    else:
        ctx.current_srpm = _find_srpm_by_rpm_query(ctx)
    if ctx.current_srpm:
        log.info("Found SRPM: %s", ctx.current_srpm)


@Builder.set(Steps.RPM)
def bc_build_rpm(ctx):
    """Build RPMs from SRPM."""
    ctx.build.wants(Steps.FIND_SRPM, ctx, force=True)
    if not ctx.current_srpm:
        # no matches. build a new srpm
        ctx.build.wants(Steps.SOURCE_RPM, ctx)
        ctx.build.wants(Steps.FIND_SRPM, ctx, force=True)
        if not ctx.current_srpm:
            raise RuntimeError("unable to find source rpm(s)")
    srpm_path = pathlib.Path(ctx.cli.homedir) / ctx.current_srpm
    topdir = pathlib.Path(ctx.cli.homedir) / "rpmbuild"
    if ctx.cli.build_dir:
        topdir = (
            pathlib.Path(ctx.cli.homedir) / ctx.cli.build_dir / "rpmbuild"
        )
    rpmbuild_args = [
        'rpmbuild',
        '--rebuild',
        f'-D_topdir {topdir}',
    ] + list(ctx.cli.rpmbuild_arg or []) + [str(srpm_path)]
    rpmbuild_cmd = ' '.join(shlex.quote(cmd) for cmd in rpmbuild_args)
    cmd = _container_cmd(
        ctx,
        [
            "bash",
            "-c",
            f"set -x; mkdir -p {topdir} && {rpmbuild_cmd}",
        ],
    )
    with ctx.user_command():
        _run(cmd, check=True, ctx=ctx)


@Builder.set(Steps.DEBS)
def bc_make_debs(ctx):
    """Build debian/ubuntu packages."""
    ctx.build.wants(Steps.CONTAINER, ctx)
    basedir = pathlib.Path(ctx.cli.homedir) / "debs"
    if ctx.cli.build_dir:
        basedir = pathlib.Path(ctx.cli.homedir) / ctx.cli.build_dir
    make_debs_cmd = f"./make-debs.sh {basedir}"
    if ctx.cli.ceph_version:
        make_debs_cmd = f"{make_debs_cmd} {ctx.cli.ceph_version} {ctx.cli.distro}"
    cmd = _container_cmd(
        ctx,
        [
            "bash",
            "-c",
            f"mkdir -p {basedir} && cd {ctx.cli.homedir} && {make_debs_cmd}",
        ],
    )
    with ctx.user_command():
        _run(cmd, check=True, ctx=ctx)


@Builder.set(Steps.PACKAGES)
def bc_make_packages(ctx):
    """Build some sort of distro packages - chooses target based on distro."""
    if ctx.cli.distro in DistroKind.uses_rpmbuild():
        ctx.build.wants(Steps.RPM, ctx)
    else:
        ctx.build.wants(Steps.DEBS, ctx)


@Builder.set(Steps.CUSTOM)
def bc_custom(ctx):
    """Run a custom build command."""
    ctx.build.wants(Steps.CONTAINER, ctx)
    if not ctx.cli.remaining_args:
        raise RuntimeError(
            "no command line arguments provided:"
            " specify command after '--' on the command line"
        )
    cc = " ".join(ctx.cli.remaining_args)
    log.info("Custom command: %r", cc)
    cmd = _container_cmd(
        ctx,
        [
            "bash",
            "-c",
            cc,
        ],
        workdir=ctx.cli.homedir,
    )
    with ctx.user_command():
        _run(cmd, check=True, ctx=ctx)


@Builder.set(Steps.INTERACTIVE)
def bc_interactive(ctx):
    """Start an interactive shell in the build container."""
    ctx.build.wants(Steps.CONTAINER, ctx)
    cmd = _container_cmd(
        ctx,
        [],
        workdir=ctx.cli.homedir,
        interactive=True,
    )
    with ctx.user_command():
        _run(cmd, check=False, ctx=ctx)


class ArgumentParser(argparse.ArgumentParser):
    def parse_my_args(self, args=None, namespace=None):
        """Parse argument up to the '--' term and then stop parsing.
        Returns a tuple of the parsed args and then remaining args.
        """
        args = sys.argv[1:] if args is None else list(args)
        if "--" in args:
            idx = args.index("--")
            my_args, rest = args[:idx], args[idx + 1 :]
        else:
            my_args, rest = args, []
        return self.parse_args(my_args, namespace=namespace), rest


def parse_cli(build_step_names):
    parser = ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--help-build-steps",
        action="store_true",
        help="Print executable build steps and brief descriptions",
    )

    g_basic = parser.add_argument_group(
        title="Basic options",
    )
    g_basic.add_argument(
        "--distro",
        "-d",
        choices=DistroKind.aliases().keys(),
        type=DistroKind.from_alias,
        default=str(DistroKind.CENTOS9),
        help="Specify a distro short name",
    )
    g_basic.add_argument(
        "--execute",
        "-e",
        dest="steps",
        action="append",
        choices=build_step_names,
        help="Execute the target build step(s)",
    )
    g_basic.add_argument(
        "--cwd",
        help="Change working directory before executing commands",
    )
    g_basic.add_argument(
        "--build-dir",
        "-b",
        help=(
            "Specify a build directory relative to the home dir"
            " (the ceph source root)"
        ),
    )
    g_basic.add_argument(
        "--env-file",
        type=pathlib.Path,
        help="Use this environment file when building",
    )

    g_debug = parser.add_argument_group(
        title="Debugging options",
    )
    g_debug.add_argument(
        "--debug",
        action="store_true",
        help="Emit debugging level logging and tracebacks",
    )
    g_debug.add_argument(
        "--dry-run",
        action="store_true",
        help="Do not execute key commands, print and continue if possible",
    )
    g_debug.add_argument(
        "--no-prereqs",
        "-P",
        action="store_true",
        help="Do not execute any prerequisite steps. Only execute specified steps",
    )

    g_image = parser.add_argument_group(
        title="Build image configuration",
        description=(
            'These options customize what and how the "Build Image" is'
            " constructed"
        ),
    )
    g_image.add_argument(
        "--tag",
        "-t",
        help="Specify a container tag. Append to the auto generated tag"
        " by prefixing the supplied value with the plus (+) character",
    )
    g_image.add_argument(
        "--base-branch",
        help="Specify a base branch name",
    )
    g_image.add_argument(
        "--current-branch",
        help="Manually specify the current branch name",
    )
    g_image.add_argument(
        "--image-repo",
        help="Specify a container image repository",
    )
    g_image.add_argument(
        "--image-sources",
        "-I",
        type=ImageSource.argument,
        help="Specify a set of valid image sources. "
        f"May be a comma separated list of {ImageSource.hint()}",
    )
    g_image.add_argument(
        "--image-variant",
        type=ImageVariant,
        choices=sorted(v.value for v in ImageVariant),
        default=ImageVariant.DEFAULT.value,
        help="Specify the variant of the build image desired.",
    )
    g_image.add_argument(
        "--base-image",
        help=(
            "Supply a custom base image to use instead of the default"
            " image for the source distro."
        ),
    )
    g_image.add_argument(
        "--homedir",
        default="/ceph",
        help="Container image home/build dir",
    )
    g_image.add_argument(
        "--build-arg",
        dest="build_args",
        action="append",
        help=(
            "Extra argument to pass to container image build."
            " Can be used to override default build image behavior."
        ),
    )
    g_image.add_argument(
        "--custom-image-build-command",
        dest="custom_image_build_commands",
        action="append",
        help=(
            "Run this shell command while building the container image."
            " May be given multiple times; commands run in the order given,"
            " after distro package setup. Each value is passed to `bash -c`"
            " verbatim (no file resolution, no directory convention)"
        ),
    )
    g_image.add_argument(
        "--containerfile",
        default="Dockerfile.build",
        help="Specify the path to a (build) container file",
    )
    g_image.add_argument(
        "--containerdir",
        default=".",
        help="Specify the path to container context dir",
    )

    g_container = parser.add_argument_group(
        title="Container options",
        description="Options to control how the containers are run",
    )
    g_container.add_argument(
        "--container-engine",
        help="Select container engine to use (eg. podman, docker)",
    )
    g_container.add_argument(
        "--no-container",
        action="store_true",
        help=(
            "Run the build steps directly in the current environment"
            " instead of starting a container. For CI systems that already"
            " run the job inside the build image. The current directory is"
            " used as the homedir."
        ),
    )
    g_container.add_argument(
        "--extra",
        "-x",
        action="append",
        help="Specify an extra argument to pass to container command",
    )
    g_container.add_argument(
        "--keep-container",
        action="store_true",
        help="Skip removing container after executing command",
    )
    g_container.add_argument(
        "--overlay-dir",
        "-l",
        help=(
            "Mount the homedir as an overlay volume using the given dir"
            "to host the overlay content and working dir. Specify '-' to"
            "use a temporary overlay (discarding writes on container exit)"
        ),
    )

    g_caching = parser.add_argument_group(
        title="Persistent cache options",
        description=(
            "Options to control caches that persist after the containers"
            " have exited"
        ),
    )
    g_caching.add_argument(
        "--dnf-cache-path",
        help="DNF caching using provided base dir (during build-container build)",
    )
    g_caching.add_argument(
        "--npm-cache-path",
        help="NPM caching using provided base dir (during build)",
    )
    g_caching.add_argument(
        "--ccache-dir",
        help=(
            "Specify a directory (within the container) to save ccache"
            " output"
        ),
    )

    g_pkg = parser.add_argument_group(
        title="RPM & DEB package build options",
        description="Options specific to building packages",
    )
    g_pkg.add_argument(
        "--rpm-no-match-sha",
        dest="srpm_match",
        action="store_const",
        const="any",
        help=(
            "Do not try to build RPM packages that match the SHA of the current"
            " git checkout. Use any source RPM available."
            " [DEPRECATED] Use --rpm-match=any"
        ),
    )
    g_pkg.add_argument(
        "--srpm-match",
        dest="srpm_match",
        choices=("any", "versionglob", "auto"),
        default="auto",
        help=(
            "Method used to detect what Source RPM (SRPM) to build:"
            " 'any' looks for any ceph source rpms."
            " 'versionglob' uses a glob matching against version/git id."
            " 'auto' (the default) uses a version derived from ceph.spec."
        ),
    )
    g_pkg.add_argument(
        "--rpmbuild-arg",
        "-R",
        action="append",
        help="Pass this extra argument to rpmbuild",
    )
    g_pkg.add_argument(
        "--ceph-version",
        help="Rather than infer the Ceph version, use this value",
    )

    cli, rest = parser.parse_my_args()
    if cli.help_build_steps:
        print("Executable Build Steps")
        print("======================")
        print("")

        for step_name, doc in sorted(Builder().docs()):
            print(step_name)
            print(" " * 5, doc)
            print("")
        sys.exit(0)
    if rest and rest[0] == "--":
        rest[:] = rest[1:]
    cli.remaining_args = rest
    return cli


def _src_root():
    return pathlib.Path(__file__).parent.parent.parent.absolute()


class ColorFormatter(logging.Formatter):
    _yellow = "\x1b[33;20m"
    _red = "\x1b[31;20m"
    _reset = "\x1b[0m"

    def format(self, record):
        res = super().format(record)
        if record.levelno == logging.WARNING:
            res = self._yellow + res + self._reset
        if record.levelno == logging.ERROR:
            res = self._red + res + self._reset
        return res


def _setup_logging(cli):
    level = logging.DEBUG if cli.debug else logging.INFO
    logger = logging.getLogger()
    logger.setLevel(level)
    handler = logging.StreamHandler()
    fmt = "{asctime}: {levelname}: {message}"
    if sys.stdout.isatty() and sys.stderr.isatty():
        formatter = ColorFormatter(fmt, style="{")
    else:
        formatter = logging.Formatter(fmt, style="{")
    handler.setFormatter(formatter)
    handler.setLevel(level)
    logger.addHandler(handler)


def main():
    builder = Builder()
    cli = parse_cli(builder.available_steps())
    _setup_logging(cli)

    os.chdir(cli.cwd or _src_root())
    if cli.no_container:
        if cli.overlay_dir:
            log.error("--overlay-dir can not be used with --no-container")
            sys.exit(2)
        # nothing is mounted: the source tree is where we are
        cli.homedir = str(pathlib.Path(".").absolute())
    ctx = Context(cli)
    ctx.build = builder
    try:
        for step in cli.steps or [Steps.BUILD]:
            ctx.build.wants(step, ctx, top=True)
    except CommandFailed as err:
        err_cause = getattr(err, "__cause__", None)
        if err_cause:
            log.error("Command failed: %s", err_cause)
        else:
            log.error("Command failed!")
        log.warning(
            "🚧 the command may have failed due to circumstances"
            " beyond the influence of this build script. For example: a"
            " compiler error caused by a source code change."
            " Pay careful attention to the output generated by the command"
            " before reporting this as a problem with the"
            " build-with-container.py script. 🚧"
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
