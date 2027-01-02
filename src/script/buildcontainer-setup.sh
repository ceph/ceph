#!/bin/bash

install_container_deps() {
    source ./src/script/run-make.sh
    # set JENKINS_HOME in order to have the build container look as much
    # like an existing jenkins build environment as possible
    export JENKINS_HOME=/ceph
    prepare
}

dnf_clean() {
    if [ "${CLEAN_DNF}" != no ]; then
        dnf clean all
        rm -rf /var/cache/dnf/*
    fi
}

run_custom_image_commands() {
    if [ -z "${CUSTOM_IMAGE_COMMANDS:-}" ]; then
        return
    fi
    local cmd
    while IFS= read -r cmd; do
        [ -z "${cmd}" ] && continue
        echo "Running custom image command: ${cmd}"
        bash -c "${cmd}"
    done <<< "${CUSTOM_IMAGE_COMMANDS}"
}

set -e
export LOCALE=C
cd ${CEPH_CTR_SRC}

# If DISTRO_KIND is not already set, derive it from the container's os-release.
if [ -z "$DISTRO_KIND" ]; then
    . /etc/os-release
    DISTRO_KIND="${ID}:${VERSION_ID}"
fi

# Execute a container setup process, installing the packges needed to build
# ceph for the given <branch>~<distro_kind> pair. Some distros need extra
# tools in the container image vs. vm hosts or extra tools needed to build
# packages etc.
case "${CEPH_BASE_BRANCH}~${DISTRO_KIND}" in
    *~*centos*8)
        dnf install -y java-1.8.0-openjdk-headless /usr/bin/{rpmbuild,wget,curl}
        install_container_deps
        dnf_clean
    ;;
    # EL-ish, 9+
    *~*centos*|*~fedora*|*~rocky*|*~alma*)
        dnf install -y /usr/bin/{rpmbuild,wget,curl}
        install_container_deps
        dnf_clean
    ;;
    # openRuyi's minimal image lacks tar/gzip needed to unpack build tarballs
    *~*openruyi*)
        dnf install -y tar gzip /usr/bin/{rpmbuild,wget,curl}
        install_container_deps
        dnf_clean
    ;;
    *~*ubuntu*|*~*debian*)
        apt-get update
        pkgs=(wget reprepro curl lksctp-tools libsctp-dev protobuf-compiler ragel libc-ares-dev)
        # Use the distro's clang-19 when it has one; run-make.sh then skips
        # llvm.sh. Otherwise llvm.sh needs add-apt-repository to install
        # clang from apt.llvm.org. apt-cache show succeeds on jammy, where
        # clang-19 is only a name other packages refer to; madison does not.
        if [ -n "$(apt-cache madison clang-19)" ]; then
            pkgs+=(clang-19)
        else
            pkgs+=(software-properties-common)
        fi
        apt-get install -y "${pkgs[@]}"
        install_container_deps
    ;;
    *)
        echo "Unknown action, branch or build: ${CEPH_BASE_BRANCH}~${DISTRO_KIND}" >&2
        exit 2
    ;;
esac

run_custom_image_commands
