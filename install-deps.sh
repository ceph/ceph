#!/usr/bin/env bash
#
# Ceph distributed storage system
#
# Copyright (C) 2014, 2015 Red Hat <contact@redhat.com>
#
# Author: Loic Dachary <loic@dachary.org>
#
#  This library is free software; you can redistribute it and/or
#  modify it under the terms of the GNU Lesser General Public
#  License as published by the Free Software Foundation; either
#  version 2.1 of the License, or (at your option) any later version.
#
set -e

# Optional FoundationDB dependencies:
#   WITH_RADOSGW_FDB=1 installs the client package.
#   WITH_FDB_TEST_SERVER=1 also installs a local server.

if ! [ "${_SOURCED_LIB_BUILD}" = 1 ]; then
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    CEPH_ROOT="${SCRIPT_DIR}"
    . "${CEPH_ROOT}/src/script/lib-build.sh" || exit 2
fi


DIR=/tmp/install-deps.$$
trap "rm -fr $DIR" EXIT
mkdir -p $DIR
wrap_sudo
# enable UTF-8 encoding for programs like pip that expect to
# print more than just ascii chars
export LC_ALL=C.UTF-8

ARCH=$(uname -m)


function munge_ceph_spec_in {
    local with_crimson=$1
    shift
    local for_make_check=$1
    shift
    local with_fdb=$1
    shift
    local OUTFILE=$1
    sed -e 's/@//g' < ceph.spec.in > $OUTFILE
    # http://rpm.org/user_doc/conditional_builds.html
    if ! $with_crimson; then
        sed -i -e 's/%bcond_without crimson/%bcond_with crimson/g' $OUTFILE
    fi
    if $for_make_check; then
        sed -i -e 's/%bcond_with make_check/%bcond_without make_check/g' $OUTFILE
    fi
    if $with_fdb; then
        sed -i -e 's/%bcond_with radosgw_fdb/%bcond_without radosgw_fdb/g' "$OUTFILE"
    fi
}

function munge_debian_control {
    local version=$1
    shift
    local control=$1
    case "$version" in
        *squeeze*|*wheezy*)
            control="/tmp/control.$$"
            grep -v babeltrace debian/control > $control
            ;;
    esac
    echo $control
}

function install_foundationdb_clients {
    local package_type=$1
    local version=7.3.71
    local package
    case "$package_type:$ARCH" in
        deb:x86_64) package="foundationdb-clients_${version}-1_amd64.deb" ;;
        deb:aarch64) package="foundationdb-clients_${version}-1_aarch64.deb" ;;
        rpm:x86_64) package="foundationdb-clients-${version}-1.el7.x86_64.rpm" ;;
        rpm:aarch64) package="foundationdb-clients-${version}-1.el9.aarch64.rpm" ;;
        *)
            echo "No FoundationDB client package for $package_type on $ARCH" >&2
            return 1
            ;;
    esac

    local installed
    if [ "$package_type" = deb ]; then
        installed=$(dpkg-query -W -f='${db:Status-Status} ${Version}' foundationdb-clients 2>/dev/null) || true
        if [[ "$installed" = installed\ * ]] && dpkg --compare-versions "${installed#* }" ge 7.3; then
            return
        fi
        $SUDO apt-get install -y curl ca-certificates
    else
        installed=$(rpm -q --queryformat '%{VERSION}' foundationdb-clients 2>/dev/null) || true
        if [ -n "$installed" ] && printf '%s\n' 7.3 "$installed" | sort --version-sort --check=quiet; then
            return
        fi
        $SUDO dnf install -y /usr/bin/curl ca-certificates
    fi

    local url="https://github.com/apple/foundationdb/releases/download/$version/$package"
    curl --fail --location --retry 3 "$url" --output "$DIR/$package"
    curl --fail --location --retry 3 "$url.sha256" --output "$DIR/$package.sha256"
    (cd "$DIR" && sha256sum --check "$package.sha256")
    if [ "$package_type" = deb ]; then
        $SUDO env DEBIAN_FRONTEND=noninteractive apt-get install -y "$DIR/$package"
    else
        $SUDO dnf install -y "$DIR/$package"
    fi
}

function ensure_decent_gcc_on_ubuntu {
    ci_debug "Start ensure_decent_gcc_on_ubuntu() in install-deps.sh"
    # point gcc to the one offered by g++-7 if the used one is not
    # new enough
    local old=$(gcc -dumpfullversion -dumpversion)
    local new=$1
    local codename=$2
    if dpkg --compare-versions $old ge ${new}.0; then
        return
    fi

    if [ ! -f /usr/bin/g++-${new} ]; then
        $SUDO tee /etc/apt/sources.list.d/ubuntu-toolchain-r.list <<EOF
deb [lang=none] http://ppa.launchpad.net/ubuntu-toolchain-r/test/ubuntu $codename main
deb [arch=amd64 lang=none] http://mirror.nullivex.com/ppa/ubuntu-toolchain-r-test $codename main
EOF
        # import PPA's signing key into APT's keyring
        cat << ENDOFKEY | $SUDO apt-key add -
-----BEGIN PGP PUBLIC KEY BLOCK-----
Version: SKS 1.1.6
Comment: Hostname: keyserver.ubuntu.com

mI0ESuBvRwEEAMi4cDba7xlKaaoXjO1n1HX8RKrkW+HEIl79nSOSJyvzysajs7zUow/OzCQp
9NswqrDmNuH1+lPTTRNAGtK8r2ouq2rnXT1mTl23dpgHZ9spseR73s4ZBGw/ag4bpU5dNUSt
vfmHhIjVCuiSpNn7cyy1JSSvSs3N2mxteKjXLBf7ABEBAAG0GkxhdW5jaHBhZCBUb29sY2hh
aW4gYnVpbGRziLYEEwECACAFAkrgb0cCGwMGCwkIBwMCBBUCCAMEFgIDAQIeAQIXgAAKCRAe
k3eiup7yfzGKA/4xzUqNACSlB+k+DxFFHqkwKa/ziFiAlkLQyyhm+iqz80htRZr7Ls/ZRYZl
0aSU56/hLe0V+TviJ1s8qdN2lamkKdXIAFfavA04nOnTzyIBJ82EAUT3Nh45skMxo4z4iZMN
msyaQpNl/m/lNtOLhR64v5ZybofB2EWkMxUzX8D/FQ==
=LcUQ
-----END PGP PUBLIC KEY BLOCK-----
ENDOFKEY
        $SUDO env DEBIAN_FRONTEND=noninteractive apt-get update -y || true
        $SUDO env DEBIAN_FRONTEND=noninteractive apt-get install -y g++-${new}

        # From ceph-build.git:src/scripts/build_utils.sh:setup_gcc_hook.
        # Do this here instead of in the hook when running in a container
        # (like build-with-container.py).  Test if pid1 is init or systemd.

        if ! ps -p 1 -o comm= | grep -qE "init|systemd"; then
            $SUDO update-alternatives --remove-all gcc

            $SUDO update-alternatives \
              --install /usr/bin/gcc gcc /usr/bin/gcc-${new} 20 \
              --slave   /usr/bin/g++ g++ /usr/bin/g++-${new}

            $SUDO update-alternatives \
              --install /usr/bin/gcc gcc /usr/bin/gcc-\${old} 10 \
              --slave   /usr/bin/g++ g++ /usr/bin/g++-\${old}

            $SUDO update-alternatives --auto gcc

            # cmake uses the latter by default
            $SUDO ln -nsf /usr/bin/gcc /usr/bin/\${ARCH}-linux-gnu-gcc
            $SUDO ln -nsf /usr/bin/g++ /usr/bin/\${ARCH}-linux-gnu-g++
        fi
    fi
}

function install_recent_cargo_on_ubuntu {
    local new=$1
    $SUDO env DEBIAN_FRONTEND=noninteractive apt-get install -y cargo-$new
    $SUDO update-alternatives --remove-all cargo || true
    # later on, Build-Depends: cargo in debian/control will install the cargo package
    # for /usr/bin/cargo. use update-alternatives to create a symlink at /usr/local/bin/cargo
    # so that it a) doesn't conflict and b) takes precedence over the default version
    $SUDO update-alternatives --install /usr/local/bin/cargo cargo /usr/bin/cargo-$new 1
    $SUDO update-alternatives --auto cargo
}

function ensure_python3_sphinx_on_ubuntu {
    ci_debug "Running ensure_python3_sphinx_on_ubuntu() in install-deps.sh"
    local sphinx_command=/usr/bin/sphinx-build
    # python-sphinx points $sphinx_command to
    # ../share/sphinx/scripts/python2/sphinx-build when it's installed
    # let's "correct" this
    if test -e $sphinx_command  && head -n1 $sphinx_command | grep -q python$; then
        $SUDO env DEBIAN_FRONTEND=noninteractive apt-get -y remove python-sphinx
    fi
}

function install_pkg_on_ubuntu {
    ci_debug "Running install_pkg_on_ubuntu() in install-deps.sh"
    local project=$1
    shift
    local sha1=$1
    shift
    local codename=$1
    shift
    local force=$1
    shift
    local pkgs=$@
    local missing_pkgs
    if [ $force = "force" ]; then
        missing_pkgs="$@"
    else
        for pkg in $pkgs; do
            if ! apt -qq list $pkg 2>/dev/null | grep -q installed; then
                missing_pkgs+=" $pkg"
                ci_debug "missing_pkgs=$missing_pkgs"
            fi
        done
    fi
    if test -n "$missing_pkgs"; then
        local shaman_url="https://shaman.ceph.com/api/repos/${project}/master/${sha1}/ubuntu/${codename}/repo"
        ci_debug "Downloading $shaman_url ... "
        $SUDO curl --silent --fail --write-out "%{http_code}" --location $shaman_url --output /etc/apt/sources.list.d/$project.list
        $SUDO env DEBIAN_FRONTEND=noninteractive apt-get update -y -o Acquire::Languages=none -o Acquire::Translation=none || true
        $SUDO env DEBIAN_FRONTEND=noninteractive apt-get install --allow-unauthenticated -y $missing_pkgs
    fi
}

boost_ver=1.87

function clean_boost_on_ubuntu {
    ci_debug "Running clean_boost_on_ubuntu() in install-deps.sh"
    # Find currently installed version. If there are multiple
    # versions, they end up newline separated
    local installed_ver=$(apt -qq list --installed ceph-libboost*-dev 2>/dev/null |
                              cut -d' ' -f2 |
                              cut -d'.' -f1,2 |
			      sort -u)
    # If installed_ver contains whitespace, we can't really count on it,
    # but otherwise, bail out if the version installed is the version
    # we want.
    if test -n "$installed_ver" &&
	    echo -n "$installed_ver" | tr '[:space:]' ' ' | grep -v -q ' '; then
	if echo "$installed_ver" | grep -q "^$boost_ver"; then
	    return
        fi
    fi

    # Historical packages
    $SUDO rm -f /etc/apt/sources.list.d/ceph-libboost*.list
    # Currently used
    $SUDO rm -f /etc/apt/sources.list.d/libboost.list
    # Refresh package list so things aren't in the available list.
    $SUDO env DEBIAN_FRONTEND=noninteractive apt-get update -y || true
    # Remove all ceph-libboost packages. We have an early return if
    # the desired version is already (and the only) version installed,
    # so no need to spare it.
    if test -n "$installed_ver"; then
	$SUDO env DEBIAN_FRONTEND=noninteractive apt-get -y --fix-missing remove "ceph-libboost*"
	# When an error occurs during `apt-get remove ceph-libboost*`, ceph-libboost* packages
	# may be not removed, so use `dpkg` to force remove ceph-libboost*.
	local ceph_libboost_pkgs=$(dpkg -l | grep ceph-libboost* | awk '{print $2}' |
		                        awk -F: '{print $1}')
	if test -n "$ceph_libboost_pkgs"; then
	    ci_debug "Force remove ceph-libboost* packages $ceph_libboost_pkgs"
	    $SUDO dpkg --purge --force-all $ceph_libboost_pkgs
	fi
    fi
}

function install_boost_on_ubuntu {
    ci_debug "Running install_boost_on_ubuntu() in install-deps.sh"
    # Once we get to this point, clean_boost_on_ubuntu() should ensure
    # that there is no more than one installed version.
    local installed_ver=$(apt -qq list --installed ceph-libboost*-dev 2>/dev/null |
                              grep -e 'libboost[0-9].[0-9]\+-dev' |
                              cut -d' ' -f2 |
                              cut -d'.' -f1,2)
    local codename=$1
    local project=libboost
    local sha1=9ea1fb8bdad548a88004db87761f173aa50dcc85
    install_pkg_on_ubuntu \
        $project \
        $sha1 \
        $codename \
        check \
        ceph-libboost-atomic${boost_ver}-dev \
        ceph-libboost-chrono${boost_ver}-dev \
        ceph-libboost-container${boost_ver}-dev \
        ceph-libboost-context${boost_ver}-dev \
        ceph-libboost-coroutine${boost_ver}-dev \
        ceph-libboost-date-time${boost_ver}-dev \
        ceph-libboost-exception${boost_ver}-dev \
        ceph-libboost-filesystem${boost_ver}-dev \
        ceph-libboost-graph${boost_ver}-dev \
        ceph-libboost-iostreams${boost_ver}-dev \
        ceph-libboost-locale${boost_ver}-dev \
        ceph-libboost-program-options${boost_ver}-dev \
        ceph-libboost-python${boost_ver}-dev \
        ceph-libboost-random${boost_ver}-dev \
        ceph-libboost-regex${boost_ver}-dev \
        ceph-libboost-system${boost_ver}-dev \
        ceph-libboost-test${boost_ver}-dev \
        ceph-libboost-thread${boost_ver}-dev \
        ceph-libboost-timer${boost_ver}-dev \
        ceph-libboost-url${boost_ver}-dev \
	|| {
        # Normally cmake falls back to building the boost submodule.  Set
        # REQUIRE_BOOST_PKGS when that fallback would be wrong: a build
        # environment that is reused elsewhere (CI build-with-container
        # images are kept for a week, and build trees move between them)
        # must not quietly end up without /opt/ceph boost, or a tree
        # configured against it fails there with FindBoost "0.0.0" or a
        # missing libboost_*.so.  Failing here makes the image build fail
        # while shaman/chacra is unreachable instead.
        if [ -n "$REQUIRE_BOOST_PKGS" ]; then
            echo "ERROR: ceph-libboost${boost_ver} packages unavailable from shaman and REQUIRE_BOOST_PKGS is set" >&2
            exit 1
        fi
        ci_debug "ceph-libboost package unavailable, you can build the submodule"
    }

}

function version_lt {
    test $1 != $(echo -e "$1\n$2" | sort -rV | head -n 1)
}

function ensure_decent_gcc_on_rh {
    local old=$(gcc -dumpversion)
    local dts_ver=$1
    if version_lt $old $dts_ver; then
        if test -t 1; then
            # interactive shell
            cat <<EOF
Your GCC is too old. Please run following command to add DTS to your environment:

scl enable gcc-toolset-$dts_ver bash

Or add the following line to the end of ~/.bashrc and run "source ~/.bashrc" to add it permanently:

source scl_source enable gcc-toolset-$dts_ver
EOF
        else
            # non-interactive shell
            source /opt/rh/gcc-toolset-$dts_ver/enable
        fi
    fi
}

function setup_lab_extras_repo() {
    # NOTE This repo should be temporary while we work to get the
    # needed deps into EPEL, etc.
    local baseurlprefix="https://apt-mirror.sepia.ceph.com/lab-extras"
    local path="/etc/yum.repos.d/ceph-lab-extras.repo"
    $SUDO tee "${path}" <<EOF
[ceph-lab-extras]
name=ceph-lab-extras-\$releasever
baseurl=${baseurlprefix}/\$releasever
enabled=1
gpgcheck=0
EOF
}

foundationdb_version=7.3.79
foundationdb_release_url=https://github.com/apple/foundationdb/releases/download

function parse_boolean_flag {
    local name=$1
    local value=${!name}

    case "${value,,}" in
        ""|0|false|no|off)
            echo false
            ;;
        1|true|yes|on)
            echo true
            ;;
        *)
            echo "error: unexpected ${name} value: ${value}" >&2
            return 2
            ;;
    esac
}

function foundationdb_package_name {
    local component=$1
    local package_format=$2

    case "${package_format}:${ARCH}" in
        deb:x86_64)
            echo "foundationdb-${component}_${foundationdb_version}-1_amd64.deb"
            ;;
        deb:aarch64|deb:arm64)
            echo "foundationdb-${component}_${foundationdb_version}-1_aarch64.deb"
            ;;
        rpm:x86_64)
            echo "foundationdb-${component}-${foundationdb_version}-1.el7.x86_64.rpm"
            ;;
        rpm:aarch64|rpm:arm64)
            echo "foundationdb-${component}-${foundationdb_version}-1.el9.aarch64.rpm"
            ;;
        *)
            echo "error: FoundationDB ${foundationdb_version} has no" \
                "${package_format} package for ${ARCH}" >&2
            return 1
            ;;
    esac
}

function foundationdb_component_is_current {
    local component=$1
    local package_format=$2
    local installed_version

    case "${package_format}" in
        deb)
            installed_version=$(dpkg-query --show --showformat='${Version}' \
                "foundationdb-${component}" 2>/dev/null) || return 1
            dpkg --compare-versions "${installed_version}" eq \
                "${foundationdb_version}-1"
            ;;
        rpm)
            installed_version=$(rpm --query --queryformat '%{VERSION}' \
                "foundationdb-${component}" 2>/dev/null) || return 1
            test "${installed_version}" = "${foundationdb_version}"
            ;;
        *)
            echo "error: unexpected package format: ${package_format}" >&2
            return 2
            ;;
    esac
}

function ensure_foundationdb_downloader {
    local package_format=$1

    if command -v curl >/dev/null; then
        return
    fi

    case "${package_format}" in
        deb)
            ${SUDO} env DEBIAN_FRONTEND=noninteractive apt-get install \
                --no-install-recommends -y curl
            ;;
        rpm)
            ${SUDO} dnf install -y curl
            ;;
        *)
            echo "error: unexpected package format: ${package_format}" >&2
            return 2
            ;;
    esac
}

function download_foundationdb_package {
    local package=$1
    local url="${foundationdb_release_url}/${foundationdb_version}/${package}"

    echo "Downloading ${package}"
    curl --fail --location --retry 3 --silent --show-error \
        --output "${DIR}/${package}" "${url}"
    curl --fail --location --retry 3 --silent --show-error \
        --output "${DIR}/${package}.sha256" "${url}.sha256"
    (
        cd "${DIR}"
        sha256sum --check "${package}.sha256"
    )
}

function install_foundationdb {
    local package_format=$1
    local components=(clients)
    local package_names=()
    local package_paths=()
    local component
    local package

    if ${with_fdb_test_server}; then
        components+=(server)
    fi

    for component in "${components[@]}"; do
        if foundationdb_component_is_current "${component}" "${package_format}"; then
            echo "FoundationDB ${component} ${foundationdb_version} is already installed"
            continue
        fi

        package=$(foundationdb_package_name "${component}" "${package_format}")
        package_names+=("${package}")
    done

    if test ${#package_names[@]} -eq 0; then
        return
    fi

    ensure_foundationdb_downloader "${package_format}"

    for package in "${package_names[@]}"; do
        download_foundationdb_package "${package}"
        package_paths+=("${DIR}/${package}")
    done

    case "${package_format}" in
        deb)
            ${SUDO} env DEBIAN_FRONTEND=noninteractive apt-get install \
                --no-install-recommends -y "${package_paths[@]}"
            ;;
        rpm)
            ${SUDO} dnf install --nogpgcheck -y "${package_paths[@]}"
            ;;
        *)
            echo "error: unexpected package format: ${package_format}" >&2
            return 2
            ;;
    esac
}

function populate_wheelhouse() {
    ci_debug "Running populate_wheelhouse() in install-deps.sh"
    local install=$1
    shift

    # although pip comes with virtualenv, having a recent version
    # of pip matters when it comes to using wheel packages
    PIP_OPTS="--timeout 300 --exists-action i"
    pip $PIP_OPTS $install \
      'setuptools >= 0.8' 'pip >= 21.0' 'wheel >= 0.24' 'tox >= 2.9.1' || return 1
    if test $# != 0 ; then
        pip $PIP_OPTS $install $@ || return 1
    fi
}

function activate_virtualenv() {
    ci_debug "Running activate_virtualenv() in install-deps.sh"
    local top_srcdir=$1
    local env_dir=$top_srcdir/install-deps-python3

    if ! test -d $env_dir ; then
        python3 -m venv ${env_dir}
        . $env_dir/bin/activate
        if ! populate_wheelhouse install ; then
            rm -rf $env_dir
            return 1
        fi
    fi
    . $env_dir/bin/activate
}

function preload_wheels_for_tox() {
    ci_debug "Running preload_wheels_for_tox() in install-deps.sh"
    local ini=$1
    shift
    pushd . > /dev/null
    cd $(dirname $ini)
    local require_files=$(ls *requirements*.txt 2>/dev/null) || true
    local constraint_files=$(ls *constraints*.txt 2>/dev/null) || true
    local require=$(echo -n "$require_files" | sed -e 's/^/-r /')
    local constraint=$(echo -n "$constraint_files" | sed -e 's/^/-c /')
    local md5=wheelhouse/md5
    if test "$require"; then
        if ! test -f $md5 || ! md5sum -c $md5 > /dev/null; then
            rm -rf wheelhouse
        fi
    fi
    if test "$require" && ! test -d wheelhouse ; then
        type python3 > /dev/null 2>&1 || continue
        activate_virtualenv $top_srcdir || exit 1
        python3 -m pip install --upgrade pip
        populate_wheelhouse "wheel -w $wip_wheelhouse" $require $constraint || exit 1
        mv $wip_wheelhouse wheelhouse
        md5sum $require_files $constraint_files > $md5
    fi
    popd > /dev/null
}

for_make_check=false
if [ "$FOR_MAKE_CHECK" ]; then
    case "$FOR_MAKE_CHECK" in
        true|1|yes)
            for_make_check=true
        ;;
        false|0|no)
            for_make_check=false
        ;;
        *)
            echo "error: unexpected FOR_MAKE_CHECK value: ${FOR_MAKE_CHECK}"
            exit 2
        ;;
    esac
elif tty -s; then
    # interactive
    for_make_check=true
fi

with_radosgw_fdb=$(parse_boolean_flag WITH_RADOSGW_FDB)
with_fdb_test_server=$(parse_boolean_flag WITH_FDB_TEST_SERVER)
if ${with_fdb_test_server}; then
    with_radosgw_fdb=true
fi

if [ x$(uname)x = xFreeBSDx ]; then
    if ${with_radosgw_fdb}; then
        echo "FoundationDB dependency installation is not supported on FreeBSD" >&2
        exit 1
    fi
    if [ "$INSTALL_EXTRA_PACKAGES" ]; then
        echo "Installing extra packages not supported on FreeBSD" >&2
        exit 1
    fi
    $SUDO pkg install -yq \
        devel/babeltrace \
        devel/binutils \
        devel/git \
        devel/gperf \
        devel/gmake \
        devel/cmake \
        devel/nasm \
        devel/boost-all \
        devel/boost-python-libs \
        devel/valgrind \
        devel/pkgconf \
        devel/libedit \
        devel/libtool \
        devel/google-perftools \
        lang/cython \
        net/openldap24-client \
        archivers/snappy \
        archivers/liblz4 \
        ftp/curl \
        misc/e2fsprogs-libuuid \
        misc/getopt \
        net/socat \
        textproc/expat2 \
        textproc/gsed \
        lang/gawk \
        textproc/libxml2 \
        textproc/xmlstarlet \
        textproc/jq \
        textproc/py-sphinx \
        emulators/fuse \
        java/junit \
        lang/python36 \
        devel/py-pip \
        devel/py-flake8 \
        devel/py-tox \
        devel/py-argparse \
        devel/py-nose \
        devel/py-prettytable \
        devel/py-yaml \
        www/py-routes \
        www/py-flask \
        www/node \
        www/npm \
        www/fcgi \
        security/nss \
        security/krb5 \
        security/oath-toolkit \
        sysutils/flock \
        sysutils/fusefs-libs \
    exit
else
    [ $WITH_CRIMSON ] && with_crimson=true || with_crimson=false
    case "${WITH_RADOSGW_FDB:-OFF}" in
        1|ON|on|true|yes) with_fdb=true ;;
        0|OFF|off|false|no) with_fdb=false ;;
        *)
            echo "error: unexpected WITH_RADOSGW_FDB value: $WITH_RADOSGW_FDB" >&2
            exit 2
            ;;
    esac
    source /etc/os-release
    if ${with_radosgw_fdb}; then
        case "$ID" in
            debian|ubuntu|devuan|elementary|softiron|\
            almalinux|rocky|centos|rhel|ol|virtuozzo)
                ;;
            *)
                echo "FoundationDB dependency installation is not supported on ${ID}" >&2
                exit 1
                ;;
        esac
    fi
    case "$ID" in
    debian|ubuntu|devuan|elementary|softiron)
        echo "Using apt-get to install dependencies"
	# Put this before any other invocation of apt so it can clean
	# up in a broken case.
        clean_boost_on_ubuntu

        # update the local package index before installing any packages from the
        # official repo
        $SUDO env DEBIAN_FRONTEND=noninteractive apt-get update \
            -y -o Acquire::Languages=none -o Acquire::Translation=none || true

        if [ "$INSTALL_EXTRA_PACKAGES" ]; then
            if ! $SUDO apt-get install -y $INSTALL_EXTRA_PACKAGES ; then
                # try again. ported over from run-make.sh (orignally e278295)
                # In the case that apt-get is interrupted, like when a jenkins
                # job is cancelled, the package manager will be in an inconsistent
                # state. Run the command again after `dpkg --configure -a` to
                # bring package manager back into a clean state.
                $SUDO dpkg --configure -a
                ci_debug "trying to install $INSTALL_EXTRA_PACKAGES again"
                $SUDO apt-get install -y $INSTALL_EXTRA_PACKAGES
            fi
        fi
        $SUDO apt-get install -y devscripts equivs
        $SUDO apt-get install -y dpkg-dev
        if $with_fdb; then
            install_foundationdb_clients deb
        fi
        ensure_python3_sphinx_on_ubuntu
        case "$VERSION" in
            *Bionic*)
                ensure_decent_gcc_on_ubuntu 9 bionic
                [ ! $NO_BOOST_PKGS ] && install_boost_on_ubuntu bionic
                ;;
            *Focal*)
                ensure_decent_gcc_on_ubuntu 11 focal
                [ ! $NO_BOOST_PKGS ] && install_boost_on_ubuntu focal
                ;;
            *Jammy*)
                $SUDO apt-get install -y gcc
		ensure_decent_gcc_on_ubuntu 12 jammy
                [ ! $NO_BOOST_PKGS ] && install_boost_on_ubuntu jammy
                install_recent_cargo_on_ubuntu 1.91
                ;;
            *Noble*)
                $SUDO apt-get install -y gcc
                install_recent_cargo_on_ubuntu 1.91
                ;;
            *)
                $SUDO apt-get install -y gcc
                ;;
        esac
        if ! test -r debian/control ; then
            echo debian/control is not a readable file
            exit 1
        fi
        touch $DIR/status

        ci_debug "Running munge_debian_control() in install-deps.sh"
        backports=""
        control=$(munge_debian_control "$VERSION" "debian/control")
        case "$VERSION" in
            *squeeze*|*wheezy*)
                backports="-t $codename-backports"
                ;;
        esac

        # make a metapackage that expresses the build dependencies,
        # install it, rm the .deb; then uninstall the package as its
        # work is done
        build_profiles=""
        if $for_make_check; then
            build_profiles+=",pkg.ceph.check"
        fi
        if $with_crimson; then
            build_profiles+=",pkg.ceph.crimson"
        fi
        if $with_fdb; then
            build_profiles+=",pkg.ceph.fdb"
        fi

        ci_debug "for_make_check=$for_make_check"
        ci_debug "with_crimson=$with_crimson"
        ci_debug "with_jaeger=$with_jaeger"
        ci_debug "build_profiles=$build_profiles"
        ci_debug "Now running 'mk-build-deps' and installing ceph-build-deps package"

        $SUDO env DEBIAN_FRONTEND=noninteractive mk-build-deps \
              --build-profiles "${build_profiles#,}" \
              --install --remove \
              --tool="apt-get -y --no-install-recommends $backports" $control || exit 1
        if [ "$control" != "debian/control" ] ; then rm $control; fi
        if ${with_radosgw_fdb}; then
            install_foundationdb deb
        fi
        ;;
    almalinux|rocky|centos|fedora|rhel|ol|virtuozzo|openruyi)
        builddepcmd="dnf -y builddep --allowerasing"
        echo "Using dnf to install dependencies"
        case "$ID" in
            fedora)
                $SUDO dnf install -y dnf-utils
                ;;
            openruyi)
                rpm --quiet --query dnf5-plugins || $SUDO dnf install -y dnf5-plugins
                ;;
            almalinux|rocky|centos|rhel|ol|virtuozzo)
                MAJOR_VERSION="$(echo $VERSION_ID | cut -d. -f1)"
                $SUDO dnf install -y dnf-utils selinux-policy-targeted
                rpm --quiet --query epel-release || \
                    $SUDO dnf -y install --nogpgcheck https://dl.fedoraproject.org/pub/epel/epel-release-latest-$MAJOR_VERSION.noarch.rpm
                $SUDO rpm --import /etc/pki/rpm-gpg/RPM-GPG-KEY-EPEL-$MAJOR_VERSION
                $SUDO rm -f /etc/yum.repos.d/dl.fedoraproject.org*
                if { [ "$ID" = centos ] || [ "$ID" = rocky ]; } && [ "$MAJOR_VERSION" -ge 9 ]; then
                    dts_ver=13
                    $SUDO dnf config-manager --set-enabled crb
                    if [ "$MAJOR_VERSION" -eq 10 ]; then
                        setup_lab_extras_repo
                    fi
                fi
                ;;
        esac
        if [ "$INSTALL_EXTRA_PACKAGES" ]; then
            $SUDO dnf install -y $INSTALL_EXTRA_PACKAGES
        fi
        munge_ceph_spec_in "$with_crimson" "$for_make_check" "$with_fdb" "$DIR/ceph.spec"
        # for python3_pkgversion macro defined by python-srpm-macros, which is required by python3-devel
        $SUDO dnf install -y python3-devel
        if $with_fdb; then
            install_foundationdb_clients rpm
        fi
        $SUDO $builddepcmd $DIR/ceph.spec 2>&1 | tee $DIR/yum-builddep.out
        [ ${PIPESTATUS[0]} -ne 0 ] && exit 1
        if [ -n "$dts_ver" ]; then
            ensure_decent_gcc_on_rh $dts_ver
        fi
        IGNORE_YUM_BUILDEP_ERRORS="ValueError: SELinux policy is not managed or store cannot be accessed."
        sed "/$IGNORE_YUM_BUILDEP_ERRORS/d" $DIR/yum-builddep.out | grep -i "error:" && exit 1
        if ${with_radosgw_fdb}; then
            install_foundationdb rpm
        fi
        ;;
    opensuse*|suse|sles)
        echo "Using zypper to install dependencies"
        zypp_install="zypper --gpg-auto-import-keys --non-interactive install --no-recommends"
        $SUDO $zypp_install systemd-rpm-macros rpm-build || exit 1
        if [ "$INSTALL_EXTRA_PACKAGES" ]; then
            $SUDO $zypp_install $INSTALL_EXTRA_PACKAGES
        fi
        munge_ceph_spec_in "$with_crimson" "$for_make_check" "$with_fdb" "$DIR/ceph.spec"
        $SUDO $zypp_install $(rpmspec -q --buildrequires $DIR/ceph.spec) || exit 1
        ;;
    *)
        echo "$ID is unknown, dependencies will have to be installed manually."
        exit 1
        ;;
    esac
fi

# use pip cache if possible but do not store it outside of the source
# tree
# see https://pip.pypa.io/en/stable/reference/pip_install.html#caching
if $for_make_check; then
    mkdir -p install-deps-cache
    top_srcdir=$(pwd)
    if [ -n "$XDG_CACHE_HOME" ]; then
        ORIGINAL_XDG_CACHE_HOME=$XDG_CACHE_HOME
    fi
    export XDG_CACHE_HOME=$top_srcdir/install-deps-cache
    wip_wheelhouse=wheelhouse-wip
    #
    # preload python modules so that tox can run without network access
    #
    find . -name tox.ini | while read ini ; do
        preload_wheels_for_tox $ini
    done
    rm -rf $top_srcdir/install-deps-python3
    rm -rf $XDG_CACHE_HOME
    if [ -n "$ORIGINAL_XDG_CACHE_HOME" ]; then
        XDG_CACHE_HOME=$ORIGINAL_XDG_CACHE_HOME
    else
        unset XDG_CACHE_HOME
    fi
    type git > /dev/null || (echo "Dashboard uses git to pull dependencies." ; false)
fi

ci_debug "End install-deps.sh" || true
