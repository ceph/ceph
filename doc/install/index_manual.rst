.. _install-manual:

=======================
 Installation (Manual)
=======================


Get Software
============

There are several methods for getting Ceph software. The easiest and most common
method is to `get packages`_ by adding repositories for use with package
management tools such as the Advanced Package Tool (APT) or Yellowdog Updater,
Modified (YUM). You may also retrieve pre-compiled packages from the Ceph
repository. Finally, you can retrieve tarballs or clone the Ceph source code
repository and build Ceph yourself.


.. toctree::
   :maxdepth: 1

	Get Packages <get-packages>
	Get Tarballs <get-tarballs>
	Clone Source <clone-source>
	Build Ceph <build-ceph>
    	Ceph Mirrors <mirrors>
	Ceph Containers <containers>


Install Software
================

Once you have the Ceph software (or added repositories), installing the software
is easy. To install packages on each :term:`Ceph Node` in your cluster, use package
management tools. You should install Yum Priorities for RHEL/CentOS and other
distributions that use Yum if you intend to install the Ceph Object Gateway or
QEMU.

.. toctree::
   :maxdepth: 1

	Install Ceph Storage Cluster <install-storage-cluster>
	Install Virtualization for Block <install-vm-cloud>


Deploy a Cluster Manually
=========================

Once you have Ceph installed on your nodes, you can deploy a cluster manually.
The manual procedure is primarily for exemplary purposes for those developing
deployment scripts with Chef, Juju, Puppet, etc.

.. toctree::

	Manual Deployment <manual-deployment>
	Manual Deployment on FreeBSD <manual-freebsd-deployment>

Upgrade Software
================

As new versions of Ceph become available, you may upgrade your cluster to take
advantage of new functionality. Read the upgrade documentation before you
upgrade your cluster. Sometimes upgrading Ceph requires you to follow an upgrade
sequence.

Upgrading the Ceph packages on a host that cephadm does not manage does not
restart the Ceph daemons, except the Manager as described below: restart the
others yourself, in the order that the release notes give. On RPM-based
systems, ``CEPH_AUTO_RESTART_ON_UPGRADE=yes`` in
``/etc/sysconfig/ceph`` makes a package upgrade restart the Ceph daemons that
are running on the host. With that setting, an upgrade of ``ceph-selinux``
that changes the SELinux file contexts also stops ``ceph.target`` while it
relabels the files, and then starts it again, which restarts every Ceph
daemon on the host. Upgrading a Manager module package other than
``ceph-mgr-modules-core``, such as ``ceph-mgr-dashboard`` or
``ceph-mgr-cephadm``, restarts a running Manager on both Debian-based and
RPM-based systems, through ``try-restart ceph-mgr.target`` in the package
scripts. ``ceph-mgr-k8sevents`` does this only on RPM-based systems.

.. toctree::
   :maxdepth: 2

.. _get packages: ../get-packages
