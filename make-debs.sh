#!/usr/bin/env bash
#
# Copyright (C) 2015 Red Hat <contact@redhat.com>
#
# Author: Loic Dachary <loic@dachary.org>
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Library Public License as published by
# the Free Software Foundation; either version 2, or (at your option)
# any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Library Public License for more details.
#
set -xe

. /etc/os-release
base=${1:-/tmp/release}
releasedir=$base/$ID/WORKDIR
rm -fr $(dirname $releasedir)

# Without a version argument, take the version from the VERSION file and the
# state of HEAD. "ceph_version.py nice --git" gives a version that is
# a) human readable
# b) is unique for each commit
# c) compares higher than any previous commit (except in a shallow clone,
#    where the version has no commit count)
# d) contains the short hash of the commit
# for example 22.0.0-dev+170123.g0123456ab.
#
# CI builds compute the version at an earlier stage, via the same method. Since
# git metadata is not part of the source distribution, we take the version as
# an argument to this script.
#
# make-dist names the tarball and its top directory ceph-$vers. The Debian
# upstream version uses "~" for the pre-release part (22.0.0~dev). The build
# metadata goes into the Debian revision, before the packaging revision:
# 22.0.0~dev-170123.g0123456ab.1jammy.
#
# ceph_version.py exits with status 1 if a version argument is not a version
# of the Ceph version scheme, or if it has a number at the start of the
# pre-release part. Examples are an old "git describe" version
# (19.3.0-7462-g565e5c65) and a downstream version (18.2.1-123.el9). Only
# then use the old rules: the argument is the upstream version without
# changes. Stop on each other failure of the script, for example if python3
# or the script is missing, and on each failure without a version argument.
#
if [ -z "${2}" ]; then
    if ! vers=$(src/script/ceph_version.py nice --git); then
        echo "make-debs.sh: cannot get the version from the VERSION file and git" >&2
        exit 1
    fi
    revision=1
else
    vers=${2}
    revision=1${VERSION_CODENAME}
fi
status=0
upstream=$(src/script/ceph_version.py deb-upstream --version "$vers") || status=$?
if [ "$status" -eq 0 ]; then
    if ! dvers=$(src/script/ceph_version.py deb-version --deb-revision "$revision" --version "$vers"); then
        echo "make-debs.sh: cannot get the Debian version of $vers" >&2
        exit 1
    fi
elif [ "$status" -eq 1 ] && [ -n "${2}" ] && src/script/ceph_version.py core --version 0.0.0 > /dev/null; then
    # Python also exits with status 1 if it cannot start the script, so
    # the check above makes sure that the script runs. The check does not
    # read the VERSION file: the CI job ceph-dev-pipeline runs this script
    # in a partial copy of the source tarball without that file.
    echo "make-debs.sh: $vers is not a version of the Ceph version scheme; use the old rules"
    upstream=$vers
    dvers=${vers}-${revision}
else
    echo "make-debs.sh: src/script/ceph_version.py failed with status $status" >&2
    exit 1
fi

test -f "ceph-$vers.tar.bz2" || ./make-dist "$vers"
#
# rename the tarball to match debian conventions and extract it
#
mkdir -p $releasedir
mv "ceph-$vers.tar.bz2" "$releasedir/ceph_$upstream.orig.tar.bz2"
tar -C $releasedir --no-same-owner -jxf "$releasedir/ceph_$upstream.orig.tar.bz2"

#
# Optionally disable -dbg package builds
# because they are large and take time to build
#
cp -a debian $releasedir/ceph-$vers/debian
cd $releasedir
if [[ -n "$SKIP_DEBUG_PACKAGES" ]]; then
    perl -ni -e 'print if(!(/^Package: .*-dbg$/../^$/))' ceph-$vers/debian/control
    perl -pi -e 's/--dbg-package.*//' ceph-$vers/debian/rules
fi

# For cache hit consistency, allow CI builds to use a build directory whose name
# does not contain version information
if [ "${CEPH_BUILD_NORMALIZE_PATHS}" = 'true' ]; then
    mv ceph-$vers ceph
    cd ceph
else
    cd ceph-$vers
fi

#
# update the changelog to match the desired version
#
chvers=$(head -1 debian/changelog | perl -ne 's/.*\(//; s/\).*//; print')
if [ "$chvers" != "$dvers" ]; then
    DEBEMAIL="contact@ceph.com" dch -D $VERSION_CODENAME --force-distribution -b -v "$dvers" "new version"
fi
#
# create the packages
# a) with ccache to speed things up when building repeatedly
# b) do not sign the packages
# c) use half of the available processors
#
: ${NPROC:=$(nproc)}
RAM_MB=$(vmstat --stats --unit m | grep 'total memory' | awk '{print $1}')
if test "$NPROC" -gt 50; then
    MAX_JOBS=$((${RAM_MB} / 4000))
else
    MAX_JOBS=$((${RAM_MB} / 3000))
fi
if test "$NPROC" -gt "$MAX_JOBS"; then
    JOBS_FLAG="-j${MAX_JOBS}"
else
    JOBS_FLAG="-j${NPROC}"
fi
if [ "$SCCACHE" != "true" ]; then
    PATH=/usr/lib/ccache:$PATH
fi
# Crimson/seastar needs GCC >= 13 (C++20 coroutines).
# WITH_CRIMSON: off forces disable; on/unset enable when the distro is new enough
# (Ubuntu 24.04 (noble)+ or Debian 13 (trixie)+). Distro is a hard floor: setting
# WITH_CRIMSON=on on an older distro is ignored (with a warning).
distro_supports_crimson=no
case "$ID" in
ubuntu)
    ubuntu_major=${VERSION_ID%%.*}
    ubuntu_minor=${VERSION_ID#*.}
    if [ "$ubuntu_major" -gt 24 ] ||
        { [ "$ubuntu_major" -eq 24 ] && [ "$ubuntu_minor" -ge 4 ]; }; then
        distro_supports_crimson=yes
    fi
    ;;
debian)
    if [ -z "$VERSION_ID" ] || [ "$VERSION_ID" -ge 13 ] 2>/dev/null; then
        distro_supports_crimson=yes
    fi
    ;;
esac

enable_crimson=no
case "${WITH_CRIMSON:-auto}" in
OFF | off | 0 | false) ;;
ON | on | 1 | true)
    if [ "$distro_supports_crimson" = yes ]; then
        enable_crimson=yes
    else
        echo "WITH_CRIMSON=$WITH_CRIMSON ignored: $ID $VERSION_ID lacks GCC >= 13" >&2
    fi
    ;;
auto | "")
    [ "$distro_supports_crimson" = yes ] && enable_crimson=yes
    ;;
esac

if [ "$enable_crimson" = yes ]; then
    export DEB_BUILD_PROFILES="${DEB_BUILD_PROFILES:+$DEB_BUILD_PROFILES }pkg.ceph.crimson"
fi
PATH=$PATH dpkg-buildpackage $JOBS_FLAG -uc -us
cd ../..
mkdir -p $VERSION_CODENAME/conf
cat >$VERSION_CODENAME/conf/distributions <<EOF
Codename: $VERSION_CODENAME
Suite: stable
Components: main
Architectures: $(dpkg --print-architecture) source
EOF
if [ ! -e conf ]; then
    ln -s $VERSION_CODENAME/conf conf
fi
reprepro --basedir $(pwd) include $VERSION_CODENAME WORKDIR/*.changes
#
# teuthology needs the version in the version file
#
echo $dvers >$VERSION_CODENAME/version
