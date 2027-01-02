.. _cephadm-osd-service:

========================================
 Deploying and Managing the OSD Service
========================================

.. meta::
   :description: List devices, create, remove, replace and reactivate OSDs, erase devices, tune OSD memory, and write OSD service specifications with cephadm.
   :ceph-page-type: procedure

:term:`cephadm` deploys and manages :term:`OSDs <OSD>` as OSD services. Each
OSD service is described by an OSD service specification. Use this page to
list the devices that cephadm can use; to create, remove, replace and
reactivate OSDs; to erase devices; to tune OSD memory; and to write OSD
service specifications, with examples.

Prerequisites
=============

- A cluster deployed with cephadm. See :ref:`cephadm_deploying_new_cluster`.
- The ``ceph`` command and the admin keyring on the host where you run the
  commands, or a ``cephadm shell``. See :ref:`cephadm-enable-cli`.
- For new OSDs, an available storage device. See `Listing Storage Devices`_.

List Devices
============

``ceph-volume`` periodically scans each host in the cluster to find the
devices that are present and responsive, and to determine whether each one
can be used for new OSDs in a block, DB, or WAL role.

To print a list of devices discovered by ``cephadm``, run this command:

.. prompt:: bash #

  ceph orch device ls [--hostname=...] [--wide] [--refresh]

Example:

.. code-block:: console

  HOST            PATH      TYPE  DEVICE ID                                     SIZE  AVAILABLE  REFRESHED  REJECT REASONS
  davidsthubbins  /dev/sdc  hdd   SEAGATE_ST20000NM002D_ZVTBJNGC17010W339UW25  18.1T  No         22m ago    Has a FileSystem, Insufficient space (<10 extents) on vgs, LVM detected
  nigeltufnel     /dev/sdd  hdd   SEAGATE_ST20000NM002D_ZVTBJNGC17010C3442787  18.1T  No         22m ago    Has a FileSystem, Insufficient space (<10 extents) on vgs, LVM detected

The ``REJECT REASONS`` column shows why a device is not available for a
new OSD. The columns that ``ceph orch device ls`` reports might vary from
release to release.

The ``--wide`` option adds the ``TRANSPORT``, ``RPM``, ``HEALTH``, ``IDENT``,
and ``FAULT`` columns. `libstoragemgmt`_ provides the values in these columns.
By default, this integration is disabled because `libstoragemgmt`_ might not
be 100% compatible with your hardware. Without the enhanced device scan, the
``TRANSPORT``, ``RPM``, and ``HEALTH`` columns of the ``--wide`` output are
empty, and ``IDENT`` and ``FAULT`` show ``N/A``:

.. code-block:: console

  HOST            PATH      TYPE  TRANSPORT  RPM  DEVICE ID                                     SIZE  HEALTH  IDENT  FAULT  AVAILABLE  REFRESHED  REJECT REASONS
  davidsthubbins  /dev/sdc  hdd                   SEAGATE_ST20000NM002D_ZVTBJNGC17010W339UW25  18.1T          N/A    N/A    No         22m ago    Has a FileSystem, Insufficient space (<10 extents) on vgs, LVM detected
  nigeltufnel     /dev/sdd  hdd                   SEAGATE_ST20000NM002D_ZVTBJNGC17010C3442787  18.1T          N/A    N/A    No         22m ago    Has a FileSystem, Insufficient space (<10 extents) on vgs, LVM detected

Showing Drive Health and Enclosure LEDs
---------------------------------------

.. warning::
    Although the ``libstoragemgmt`` library issues standard SCSI (SES)
    inquiry calls, there is no guarantee that your hardware and firmware
    properly implement these standards. This can lead to erratic behavior and
    even bus resets on some older hardware. Before you enable this feature,
    test your hardware's compatibility with ``libstoragemgmt`` to avoid
    unplanned interruptions to services.

#. Test compatibility by calling ``libstoragemgmt`` directly from the cephadm
   shell on each host whose drives you want to test. ``lsmcli ldl`` lists only
   the drives of the host on which it runs. There are a number of ways to test
   compatibility, and this is the simplest:

   .. prompt:: bash #

      cephadm shell lsmcli ldl

   If your hardware is supported, you see something like this:

   .. code-block:: console

     Path     | SCSI VPD 0x83    | Link Type | Serial Number      | Health Status
     ----------------------------------------------------------------------------
     /dev/sda | 50000396082ba631 | SAS       | 15P0A0R0FRD6       | Good
     /dev/sdb | 50000396082bbbf9 | SAS       | 15P0A0YFFRD6       | Good

#. To direct Ceph to fill the ``TRANSPORT``, ``RPM``, ``HEALTH``, ``IDENT``,
   and ``FAULT`` columns, enable ``cephadm``'s "enhanced device scan" option:

   .. prompt:: bash #

      ceph config set mgr mgr/cephadm/device_enhanced_scan true

#. List the devices with the ``--wide`` option. The columns fill only after
   ``cephadm`` next scans the devices of each host. To start that scan now,
   run ``ceph orch device ls --refresh`` first:

   .. prompt:: bash #

      ceph orch device ls --wide

   With ``libstoragemgmt`` support enabled, the output looks something like
   this:

   .. code-block:: console

     HOST            PATH      TYPE  TRANSPORT  RPM   DEVICE ID                                     SIZE  HEALTH  IDENT  FAULT  AVAILABLE  REFRESHED  REJECT REASONS
     davidsthubbins  /dev/sdc  hdd   SAS        7200  SEAGATE_ST20000NM002D_ZVTBJNGC17010W339UW25  18.1T  Good    Off    Off    No         22m ago    Has a FileSystem, Insufficient space (<10 extents) on vgs, LVM detected
     nigeltufnel     /dev/sdd  hdd   SAS        7200  SEAGATE_ST20000NM002D_ZVTBJNGC17010C3442787  18.1T  Good    Off    Off    No         22m ago    Has a FileSystem, Insufficient space (<10 extents) on vgs, LVM detected

   In this example, ``libstoragemgmt`` has confirmed the health of the drives
   and the ability to interact with the identification and fault LEDs on the
   drive enclosures. For further information about interacting with these
   LEDs, see :ref:`devices`.

.. note::
    ``libstoragemgmt`` reports on SCSI, SAS, and SATA based local drives. Since
    release 1.9.0 (March 2021) it also has a health check for NVMe devices.
    There is no official support for SAN LUNs or exotic/complex metadevices.
    The ``libstoragemgmt`` release in use is the one in the Ceph container
    image.

Retrieve Exact Size of Block Devices
====================================

Run a command of the following form on the host that has the device to
discover the exact size of a block device. The value returned here is used
by the orchestrator when filtering based on size:

.. prompt:: bash #

   cephadm shell ceph-volume inventory <device-path> --format json | jq .sys_api.human_readable_size

``ceph-volume`` reports this size in units of 1024, rounded to two decimal
places. The orchestrator reads the reported number, and the number in a
``size`` filter, with powers of 1000: ``T`` is 1000 ``G``. To match a device
exactly, write the filter with the number and the unit that ``ceph-volume``
reports.

Example
-------

For ``/dev/sdc``:

.. prompt:: bash #

   cephadm shell ceph-volume inventory /dev/sdc --format json | jq .sys_api.human_readable_size

.. code-block:: console

   "3.64 TB"

A ``size`` filter of ``3.64T`` matches this device, and so does ``3640G``. A
filter of ``4T`` or ``3727G`` does not.

This procedure was developed by Frédéric Nass. See `this thread on the
[ceph-users] mailing list
<https://lists.ceph.io/hyperkitty/list/ceph-users@ceph.io/message/5BAAYFCQAZZDRSNCUPCVBNEPGJDARRZA/>`_
for discussion of this matter.

.. _cephadm-deploy-osds:

Deploy OSDs
===========

Listing Storage Devices
-----------------------

To deploy an OSD, you need one or more available storage devices. The
``AVAILABLE`` column of ``ceph orch device ls`` (see `List Devices`_) shows
whether a device is available.

A storage device is considered *available* if all of the following
conditions are met:

* The device must have no partitions.
* The device must not have any LVM state.
* The device must not be mounted.
* The device must not contain a file system.
* The device must not contain a Ceph BlueStore OSD.
* The device must be at least 5 GiB (5,368,709,120 bytes) in size.

Ceph does not provision an OSD on a device that is not *available*.

.. _cephadm-osd-declarative:

Declarative State
-----------------

The effect of ``ceph orch apply`` is persistent. This means that drives that
are added to the system after the ``ceph orch apply`` command completes will
be automatically detected and added to the cluster as specified. It also
means that drives that become available after the ``ceph orch apply`` command
completes will be automatically found and added to the cluster: for example,
a drive that you zap, or the drive of an OSD that you remove and whose LVM
physical volume you clean.

For example, the following command applies an OSD service that behaves in
this way.

.. warning:: ``ceph orch apply osd --all-available-devices`` creates an OSD on
   every available device of every host, and keeps creating OSDs on devices
   that are added or zapped later. Preview it first with ``--dry-run`` (see
   `Dry Run`_).

.. prompt:: bash #

  ceph orch apply osd --all-available-devices

To disable the automatic creation of OSDs on available devices, use the
``unmanaged`` parameter. With ``unmanaged: True``, nothing happens even if you
apply a new OSD service.

.. prompt:: bash #

  ceph orch apply osd --all-available-devices --unmanaged=true

.. note::

    - The default behavior of ``ceph orch apply`` causes ``cephadm`` to
      constantly reconcile. Each time that ``cephadm`` refreshes the device
      list of a host, it creates OSDs on any newly available devices that
      match a managed OSD service. It refreshes the list every
      ``mgr/cephadm/device_cache_timeout`` seconds (1800 by default) and when
      you run ``ceph orch device ls --refresh``.

    - Check the health of a new or replacement drive and update its firmware
      before it is used for an OSD. If a managed OSD
      service matches the drive, ``cephadm`` can create an OSD on it before
      you have done so. To prevent this, set that service to unmanaged with
      ``ceph orch set-unmanaged <service_name>`` before you install the drive,
      and set it back with ``ceph orch set-managed <service_name>`` when the
      drive is ready.

For more on disabling the automatic deployment of daemons for any service,
see :ref:`cephadm-spec-unmanaged`.

.. _cephadm-osd-spec-changes:

Changing an OSD Spec
^^^^^^^^^^^^^^^^^^^^

When a changed OSD spec is applied, ``cephadm`` uses its device selection and
OSD settings, such as ``data_devices``, ``db_devices``, ``osds_per_device``,
and ``encrypted``, only for OSDs that it creates after the change. Existing
OSDs are not re-created. For example, adding ``encrypted: true`` to a spec does
not encrypt the OSDs that the spec has already deployed. Only OSDs created
afterward are encrypted. Removing a host from a spec's placement does not
remove the OSDs on that host. Changes to ``extra_container_args`` and
``extra_entrypoint_args`` do reach existing OSDs: ``cephadm`` redeploys each of
the spec's OSD daemons, when that OSD is safe to stop, to apply them.

To bring an existing OSD in line with a changed spec, replace it with
``--zap`` (see :ref:`cephadm-replacing-an-osd`). ``cephadm`` then creates a new
OSD on the zapped device from the current spec. This works only while the spec
still places OSDs on that host and its filters still match the device. To take
OSDs off a host that you removed from the placement, remove them instead. See
:ref:`cephadm-osd-removal`.

It is best to settle on a device layout early and afterward change only a
spec's placement. For example, apply a spec to one host, check the OSDs that it
creates, and then widen the placement to the remaining hosts.

Dry Run
-------

The ``--dry-run`` flag causes the orchestrator to present a preview of what
will happen without actually creating the OSDs.

For example:

.. prompt:: bash #

  ceph orch apply osd --all-available-devices --dry-run

.. code-block:: none

  WARNING! Dry-Runs are snapshots of a certain point in time and are bound
  to the current inventory setup. If any of these conditions change, the
  preview will be invalid. Please make sure to have a minimal
  timeframe between planning and applying the specs.

  ####################
  SERVICESPEC PREVIEWS
  ####################
  +---------------------------------------+
  |         SERVICESPEC PREVIEW           |
  +---------+------+--------+-------------+
  |SERVICE  |NAME  |ADD_TO  |REMOVE_FROM  |
  +---------+------+--------+-------------+
  +---------+------+--------+-------------+

  ################
  OSDSPEC PREVIEWS
  ################
  +---------------------------------------------------------------+
  |                       OSDSPEC PREVIEWS                        |
  +---------+-----------------------+-------+----------+----+-----+
  |SERVICE  |NAME                   |HOST   |DATA      |DB  |WAL  |
  +---------+-----------------------+-------+----------+----+-----+
  |osd      |all-available-devices  |node1  |/dev/vdb  |-   |-    |
  |osd      |all-available-devices  |node2  |/dev/vdc  |-   |-    |
  |osd      |all-available-devices  |node3  |/dev/vdd  |-   |-    |
  +---------+-----------------------+-------+----------+----+-----+

Creating New OSDs
-----------------

.. warning:: When deploying new OSDs with ``cephadm``, ensure that the
   ``ceph-osd`` package is not installed on the target host. If it is
   installed, conflicts might arise in the management and control of the OSD
   that might lead to errors or unexpected behavior.

There are multiple ways to create new OSDs:

* Create an OSD from a specific device on a specific host:

  .. prompt:: bash #

    ceph orch daemon add osd <host>:<device-path>

  For example:

  .. prompt:: bash #

    ceph orch daemon add osd host1701:/dev/sdb

  The command prints ``Created osd(s) <id> on host 'host1701'``.

* Advanced OSD creation from specific devices on a specific host:

  .. prompt:: bash #

    ceph orch daemon add osd host1:data_devices=/dev/sda,/dev/sdb,db_devices=/dev/sdc,osds_per_device=2

* Create an OSD on a specific LVM logical volume on a specific host:

  .. prompt:: bash #

    ceph orch daemon add osd <host>:<lvm-path>

  For example:

  .. prompt:: bash #

    ceph orch daemon add osd host1701:/dev/vg_osd/lvm_osd1701

* You can use :ref:`drivegroups` to categorize devices based on their
  properties. This is useful to clarify which
  devices are available to consume. Properties include device type (SSD or
  HDD), device model names, size, and the hosts on which the devices exist:

  .. prompt:: bash #

    ceph orch apply -i spec.yml

* Consume any available and unused storage device:

  .. warning:: This command takes every available device on every host, and
     keeps taking devices that are added or zapped later. Preview it with
     ``--dry-run``, and see `Declarative State`_.

  .. prompt:: bash #

    ceph orch apply osd --all-available-devices

Since Tentacle, OSDs created with ``ceph orch daemon add osd`` are added to
the managed OSD service ``osd.default`` as managed OSDs with a valid spec. If
that service does not exist, ``cephadm`` creates it with the host and the
device paths given in the command. To attach an existing OSD to a different
managed service, run a command of the following form:

.. prompt:: bash #

   ceph orch osd set-spec-affinity <service_name> <osd_id(s)>

For example:

.. prompt:: bash #

   ceph orch osd set-spec-affinity osd.default_drive_group 1701 1702

.. _cephadm-osd-removal:

Remove an OSD
=============

Removing an OSD from a cluster involves two steps:

#. Evacuating all :term:`placement groups (PGs) <Placement Groups (PGs)>`
   from the OSD
#. Removing the PG-free OSD from the cluster

.. warning::
   ``ceph orch osd rm`` does not ask for confirmation: the removal is
   scheduled at once. With ``--zap``, the data on the OSD's drives is erased
   after the OSD is removed. To cancel a removal that has not finished, run
   ``ceph orch osd rm stop <osd_id(s)>``.

.. note::
    After removing OSDs, if the OSDs' drives become available, ``cephadm``
    might automatically try to deploy more OSDs on these drives if they match
    an existing drivegroup spec. If you deployed the OSDs you are removing
    with a spec and do not want any new OSDs deployed on the drives after
    removal, modify the drivegroup spec before removal. Either set
    ``unmanaged: true`` to stop it from picking up new drives, or modify it in
    some way that it no longer matches the drives used for the OSDs you wish
    to remove. Then re-apply the spec. For more info on drivegroup specs see
    :ref:`drivegroups`. For more info on the declarative nature of
    ``cephadm`` in reference to deploying OSDs, see
    :ref:`cephadm-osd-declarative`.

To remove OSDs, run a command of the following form. The command performs
both steps:

.. prompt:: bash #

  ceph orch osd rm <osd_id(s)> [--replace] [--force] [--zap]

For example, to remove OSD 1701:

.. prompt:: bash #

  ceph orch osd rm 1701

To remove OSD 1702 and zap its drives:

.. prompt:: bash #

  ceph orch osd rm 1702 --zap

Expected output without ``--zap``:

.. code-block:: console

  Scheduled OSD(s) for removal.
  VG/LV for the OSDs won't be zapped (--zap wasn't passed).
  Run the `ceph-volume lvm zap` command with `--destroy` against the VG/LV if you want them to be destroyed.

With ``--zap``, only the first line is printed.

An OSD that is not safe to destroy is not rejected: it stays in the removal
queue until its PGs have drained and ``ceph osd safe-to-destroy`` succeeds.
Use ``--force`` to remove an OSD without waiting for PGs to drain or for
``osd safe-to-destroy`` to succeed. Without ``--force``, ``cephadm`` skips
both waits only for an OSD whose daemon is in the ``error`` state (for example
when its backing devices are gone) and that holds no PGs. Adding the
``--zap`` flag directs the orchestrator to remove all LVM and partition
information from the OSD's drives, leaving it a blank slate for redeployment
or other reuse.

Monitoring OSD State During OSD Removal
---------------------------------------

To see the state of each OSD in the removal queue, run the following command:

.. prompt:: bash #

  ceph orch osd rm status

Expected output:

.. code-block:: console

  OSD  HOST         STATE                    PGS  REPLACE  FORCE  ZAP    DRAIN STARTED AT
  2    cephadm-dev  done, waiting for purge    0  True     False  False  2026-07-17T12:01:43.147684Z
  3    cephadm-dev  draining                  17  False    True   False  2026-07-17T12:01:45.162158Z
  4    cephadm-dev  started                   42  False    True   False

If the queue is empty, the command prints
``No OSD remove/replace operations reported``.

When no PGs are left on the OSD, it is decommissioned and removed from the
cluster.

Stopping OSD Removal
--------------------

To stop queued OSD removals, run a command of the following form:

.. prompt:: bash #

  ceph orch osd rm stop <osd_id(s)>

Example:

.. prompt:: bash #

  ceph orch osd rm stop 1701

Expected output:

.. code-block:: console

  Stopped OSD(s) removal

This resets the state of the OSD and takes it off the removal queue.

.. _cephadm-replacing-an-osd:

Replacing an OSD
================

To replace the device under an OSD in one command, see "Replacing a Device"
in :doc:`/cephadm/operations`. To remove an OSD so that it can be replaced,
run a command of the following form:

.. prompt:: bash #

  ceph orch osd rm <osd_id(s)> --replace [--force]

Example:

.. prompt:: bash #

  ceph orch osd rm 1701 --replace

Expected output:

.. code-block:: console

  Scheduled OSD(s) for removal.
  VG/LV for the OSDs won't be zapped (--zap wasn't passed).
  Run the `ceph-volume lvm zap` command with `--destroy` against the VG/LV if you want them to be destroyed.

The message is the same as for a removal without ``--replace``.

This follows the same procedure as the procedure in the :ref:`cephadm-osd-removal` section, with
one exception: the OSD is not permanently removed from the CRUSH hierarchy, but is
instead assigned the ``destroyed`` flag.

The new OSD that replaces the removed OSD must be created on the same host as
the OSD that was removed.

The ``destroyed`` flag is used to determine which OSD IDs will be reused in
the next OSD deployment. If you use :ref:`OSDSpecs <drivegroups>` for OSD
deployment, your newly added drives will be assigned the OSD IDs of their
replaced counterparts. This assumes that the new drives still match the
OSDSpecs.

If you created the OSDs with a ``ceph orch apply osd`` command, run that
command again with the ``--dry-run`` flag to check that it will do what you
intend, and then run it without the flag.

To create the replacement OSD from an OSDSpec file instead:

#. Preview the deployment with ``--dry-run`` (see `Dry Run`_):

   .. tip::

     The name of your OSDSpec can be retrieved with the command
     ``ceph orch ls``.

   .. prompt:: bash #

      ceph orch apply -i <osd_spec_file> --dry-run

   Expected output:

   .. code-block:: none

     WARNING! Dry-Runs are snapshots of a certain point in time and are bound
     to the current inventory setup. If any of these conditions change, the
     preview will be invalid. Please make sure to have a minimal
     timeframe between planning and applying the specs.

     ####################
     SERVICESPEC PREVIEWS
     ####################
     +---------------------------------------+
     |         SERVICESPEC PREVIEW           |
     +---------+------+--------+-------------+
     |SERVICE  |NAME  |ADD_TO  |REMOVE_FROM  |
     +---------+------+--------+-------------+
     +---------+------+--------+-------------+

     ################
     OSDSPEC PREVIEWS
     ################
     +------------------------------------------------------------+
     |                     OSDSPEC PREVIEWS                       |
     +---------+--------------------+-------+----------+----+-----+
     |SERVICE  |NAME                |HOST   |DATA      |DB  |WAL  |
     +---------+--------------------+-------+----------+----+-----+
     |osd      |<name_of_osd_spec>  |node1  |/dev/vdb  |-   |-    |
     +---------+--------------------+-------+----------+----+-----+

#. When this output reflects your intent, omit the ``--dry-run`` flag to
   execute the deployment:

   .. prompt:: bash #

      ceph orch apply -i <osd_spec_file>

   The command prints ``Scheduled osd.<name_of_osd_spec> update...``.

Erasing Devices (Zapping Devices)
=================================

Erase (zap) a device so that it can be reused. ``ceph orch device zap`` runs
``ceph-volume lvm zap --destroy <path>`` on the remote host.

.. note:: If a managed OSD service, such as the one that
   ``all-available-devices`` creates, matches the device, ``cephadm``
   automatically creates a new OSD on the device after you zap it. To
   disable this behavior, see :ref:`cephadm-osd-declarative`.

.. warning:: This command erases the device. Without ``--force`` the command
   stops with ``must pass --force to PERMANENTLY ERASE DEVICE DATA``.

To zap a device, run a command of the following form:

.. prompt:: bash #

  ceph orch device zap <hostname> <path> --force

Example command:

.. prompt:: bash #

  ceph orch device zap host1701 /dev/sdx --force

The command prints ``zap successful for /dev/sdx on host1701``.

.. _osd_autotune:

Automatically Tuning OSD Memory
===============================

OSD daemons will adjust their memory consumption based on the
:confval:`osd_memory_target` config option. If Ceph is deployed on dedicated
nodes that are not sharing memory with other services, ``cephadm`` will
automatically adjust the per-OSD memory consumption target based on the total
amount of RAM and the number of deployed OSDs. This allows the full use of
available memory, and adapts when OSDs or RAM are added or removed.

.. warning:: Cephadm sets :confval:`osd_memory_target_autotune` to ``true`` by
   default which is usually not appropriate for converged architectures, where
   a given node is used for both Ceph and compute purposes.

On converged nodes, lower :confval:`mgr/cephadm/autotune_memory_target_ratio`
(``0.7`` by default) to reduce the memory that Ceph uses. For example:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/autotune_memory_target_ratio 0.2

To exclude every daemon on a host from memory autotuning, add the
``_no_autotune_memory`` label to the host. See
:ref:`cephadm-special-host-labels`.

Cephadm multiplies the total memory of the host by
:confval:`mgr/cephadm/autotune_memory_target_ratio`, subtracts the memory set
aside for daemons that are not autotuned (non-OSDs and OSDs for which
:confval:`osd_memory_target_autotune` is ``false``), and divides the
balance by the number of autotuned OSDs.

The final targets appear in the config database as options like these:

.. code-block:: console

  WHO   MASK      LEVEL   OPTION              VALUE
  osd   host:foo  basic   osd_memory_target   126092301926
  osd   host:bar  basic   osd_memory_target   6442450944

Both the limits and the current memory consumed by each daemon are visible from
the ``ceph orch ps`` output in the ``MEM USE`` and ``MEM LIM`` columns:

.. code-block:: console

  NAME   HOST  PORTS  STATUS         REFRESHED  AGE  MEM USE  MEM LIM  VERSION  IMAGE ID      CONTAINER ID
  osd.1  dael         running (3h)     10s ago   3h    71.1M     117G  20.2.4   7015fda3cd67  9e183363d39c
  osd.2  dael         running (81m)    10s ago  81m    62.4M     117G  20.2.4   7015fda3cd67  1f0cc479b051
  osd.3  dael         running (62m)    10s ago  62m    62.5M     117G  20.2.4   7015fda3cd67  ac5537492f27

To exclude an OSD from memory autotuning, disable the ``autotune`` option
for that OSD and also set a specific memory target. For example,

.. prompt:: bash #

  ceph config set osd.1701 osd_memory_target_autotune false
  ceph config set osd.1701 osd_memory_target 16G

.. _drivegroups:

Advanced OSD Service Specifications
===================================

:ref:`Service specifications <orchestrator-cli-service-spec>` of type ``osd``
describe a cluster's layout by the properties of its drives. A spec tells Ceph
which drives to turn into OSDs and which settings to apply to those OSDs. It
can target drives even when you do not know their device names and paths. One
``.yaml`` or ``.json`` file describes the layout in place of running
``ceph orch daemon add osd <host>:<path-to-device>`` for each device and each
host, which reduces the manual work of creating OSDs.

To deploy OSDs from a spec:

#. Create a spec file, for example ``osd_spec.yml``. This is the most basic
   spec:

   .. code-block:: yaml

       service_type: osd
       service_id: default_drive_group  # custom name of the osd spec
       placement:
         host_pattern: '*'              # which hosts to target
       spec:
         data_devices:                  # the type of devices you are applying specs to
           all: true                    # a filter, check below for a full list

   This spec turns any available device (``ceph-volume`` decides which are
   *available*) into an OSD on all hosts that match the glob pattern '*'.
   The glob pattern matches registered hosts from ``ceph orch host ls``. See
   :ref:`cephadm-services-placement-by-pattern-matching` for more on using
   ``host_pattern`` matching to use devices for OSDs.

   .. note::
      An OSD spec applied with ``ceph orch apply -i`` must include the
      ``service_id`` field. A spec without it is rejected with the error
      ``Please provide the service_id field in your OSD spec``. OSDs created
      with ``ceph orch apply osd --all-available-devices`` belong to the
      ``osd.all-available-devices`` service.

#. Display a synopsis of the proposed layout with the ``--dry-run`` flag (see
   `Dry Run`_):

   .. prompt:: bash #

      ceph orch apply -i /path/to/osd_spec.yml --dry-run

#. Apply ``osd_spec.yml`` by using the following command:

   .. prompt:: bash #

      ceph orch apply -i /path/to/osd_spec.yml

   The command prints ``Scheduled osd.default_drive_group update...``. This
   specification is applied to all the matching hosts to deploy OSDs.

Strategies more complex than the one specified by the ``all`` filter are
possible. See :ref:`osd_filters` for details. To start from a spec for a
common layout, choose an example:

.. list-table::
   :header-rows: 1
   :widths: 60 40

   * - Your hosts and drives
     - Example
   * - Identical hosts, with HDDs for data and SSDs for WAL+DB
     - `The Simple Case`_
   * - Several media types on one host, usually for separate pools
     - `Multiple OSD Specs for a Single Host`_
   * - Groups of hosts with different drive layouts
     - `Multiple Hosts with the Same Disk Layout`_
   * - The WAL on a device of its own
     - `Dedicated WAL + DB`_
   * - One device per OSD, with the DB carved out of it
     - `DB on the Same Device (Collocated LV Split)`_

.. _osd_filters:

Filters
-------

Filters are used to select sets of drives for OSD data or WAL+DB offload based
on various attributes. These attributes are gathered by ``ceph-volume``'s drive
inventory. Retrieve these attributes with this command:

.. prompt:: bash #

    cephadm shell ceph-volume inventory <device-path>

.. note::
    Filters are applied using an ``AND`` operation by default. This means that
    a drive must match all filter criteria to be selected. This behavior can
    be adjusted by setting ``filter_logic: OR`` in the OSD specification.

Vendor or Model
^^^^^^^^^^^^^^^

Specific drives can be targeted by vendor (brand, manufacturer) or model (SKU):

.. code-block:: yaml

    model: drive_model_name

or

.. code-block:: yaml

    vendor: drive_vendor_name


Size
^^^^

Specific drive capacities can be targeted with ``size``:

.. code-block:: yaml

    size: size_spec

Size Specs
__________

Size specifications can be of the following forms:

.. list-table::
   :header-rows: 1
   :widths: 15 25 60

   * - Form
     - Example
     - Matches
   * - ``EXACT``
     - ``size: '3.64T'``
     - Drives of exactly the size that ``ceph-volume`` reports
   * - ``LOW:HIGH``
     - ``size: '9T:40T'``
     - Drives from ``LOW`` to ``HIGH`` in size
   * - ``:HIGH``
     - ``size: ':1701G'``
     - Drives less than or equal to 1701 GB in size
   * - ``LOW:``
     - ``size: '666G:'``
     - Drives equal to or greater than 666 GB in size

To match only drives of an exact capacity, give the size that ``ceph-volume``
reports for them, as described in `Retrieve Exact Size of Block Devices`_.

Drive capacity is often not an exact multiple of units, so it is often best
practice to match drives within a range of sizes. This handles future drives
of the same class that might be of a different model and thus slightly
different in size. It also handles larger drives that you add later, for
example 10 TB drives today and 16 TB drives next year. Write the range in the
sizes that ``ceph-volume`` reports:
it reports a drive sold as 10 TB as about ``9.10 TB`` and a drive sold as
16 TB as about ``14.55 TB``. The range ``9T:40T`` matches both.

The numbers in the ``LOW:HIGH``, ``:HIGH``, and ``LOW:`` forms must be whole
numbers; only the ``EXACT`` form takes a decimal. ``ceph orch apply`` accepts
a range such as ``9.1T:15T``, but cephadm then creates no OSDs from the spec,
and ``ceph health detail`` reports ``CEPHADM_APPLY_SPEC_FAIL`` with the
message ``No filters applied``.

The supported units of size are Kilobyte (``K``), Megabyte (``M``),
Gigabyte (``G``) and Terabyte (``T``), in capital letters. The ``B``
(*byte*) suffix for units is also acceptable: ``KB``, ``MB``, ``GB``, ``TB``.


Rotational
^^^^^^^^^^

Spec file syntax:

.. code-block:: yaml

    rotational: 0 | 1

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - Value
     - Matches
   * - ``1``
     - All drives that the kernel indicates are rotational
   * - ``0``
     - All drives that are non-rotational (SAS, SATA, and NVMe SSDs, SAN
       LUNs, and so on)

This filter gates based on the 'rotational' attribute of each drive, as
indicated by the kernel. This attribute is usually as expected for bare HDDs
and SSDs installed in each node. Exotic or layered device presentations might
however be reported differently than you might expect or desire:

* Network-accessed SAN LUNs attached to the node
* Composite devices presented by dm-cache, Bcache, OpenCAS, and others

In such cases you can align the kernel's reporting with your expectations
by adding a ``udev`` rule to override the default behavior. The below rule
was used for this purpose to override the ``rotational`` attribute on OSD
nodes with no local physical drives and only attached SAN LUNs. It is not
intended for deployment in all scenarios; you will have to determine what is
right for your systems.  If by emplacing such a rule you summon eldritch horrors
from beyond spacetime, that's on you.

.. code-block:: none

    ACTION=="add|change", KERNEL=="sd[a-z]*", ATTR{queue/rotational}="0"
    ACTION=="add|change", KERNEL=="dm*", ATTR{queue/rotational}="0"
    ACTION=="add|change", KERNEL=="nbd*", ATTR{queue/rotational}="0"


All
^^^

This matches all drives that are available, that is, drives that are free of
partitions, GPT labels, and so on.

.. note:: This can be specified only for ``data_devices``.

.. code-block:: yaml

    all: true


Limiter
^^^^^^^

If filters are specified but you wish to limit the number of drives that they
match, use the ``limit`` attribute.  This is useful when one uses some
drives for non-Ceph purposes, or when multiple OSD strategies are
intended.

.. code-block:: yaml

    limit: 2

For example, when using ``vendor`` to match all drives branded ``VendorA``
but you wish to use at most two of them per host as OSDs, specify a ``limit``:

.. code-block:: yaml

    data_devices:
      vendor: VendorA
      limit: 2

.. note:: ``limit`` is usually appropriate in only certain specific scenarios.


.. _cephadm-osd-additional-options:

Additional Options
------------------

There are multiple optional settings that specify the way OSDs are deployed.
Add these options to an OSD spec for them to take effect.

This example sets :confval:`bluestore_min_alloc_size` for the OSDs that it
deploys to match the indirection unit of a specific coarse-IU QLC SSD SKU. The
value takes effect only at OSD creation and cannot be changed afterward without
redeploying the OSD. It must be a power of 2, in bytes, and must not exceed
:confval:`osd_spec_max_min_alloc_size`.

.. code-block:: yaml

    service_type: osd
    service_id: coarse_iu_qlc
    service_name: osd.coarse_iu_qlc
    placement:
      host_pattern: '*'
    config:
      bluestore_min_alloc_size: 16384
    spec:
      data_devices:
        model: SBFPF2BV614T      # 61.44 TB Solidigm P5336

This example selects devices by size instead of by model, and deploys two OSDs
on each.

.. code-block:: yaml

    service_type: osd
    service_id: coarse_iu_qlc_split
    service_name: osd.coarse_iu_qlc_split
    placement:
      host_pattern: '*'
    config:
      bluestore_min_alloc_size: 16384
    spec:
      data_devices:
        size: '50T:'             # a 61.44 TB drive reports as 55.88 TB
      osds_per_device: 2

This example deploys encrypted OSDs on all unused drives.  Note that if Linux
MD mirroring is used for the boot, ``/var/log``, or other volumes this spec *may*
grab replacement or added drives before you can employ them for non-OSD purposes.
The ``unmanaged`` attribute may be set to pause automatic deployment until you
are ready.

.. code-block:: yaml

    service_type: osd
    service_id: example_osd_spec
    placement:
      host_pattern: '*'
    spec:
      data_devices:
        all: true
      encrypted: true

Squid 19.2.1 and later releases support TPM2 token enrollment for LUKS2
devices.
With ``method: raw``, encrypted OSD deployment through cephadm requires
``tpm2: true`` and a compatible TPM2 device. Use ``method: lvm`` for
encryption without TPM2.

Add the ``tpm2`` attribute to the OSD spec:

.. code-block:: yaml

    service_type: osd
    service_id: example_osd_spec_with_tpm2
    placement:
      host_pattern: '*'
    spec:
      data_devices:
        all: true
      encrypted: true
      tpm2: true

``ceph-objectstore-tool`` and ``ceph-bluestore-tool`` do not unlock
LUKS. After a cephadm OSD stop, reopen the mapping before using those
tools. See :ref:`cephadm-encrypted-osd-store-tools`.

A full list of supported attributes:

.. py:currentmodule:: ceph.deployment.drive_group

.. autoclass:: DriveGroupSpec
   :members:
   :exclude-members: from_json


Examples
========

The Simple Case
---------------

When all cluster nodes have identical drives and you want to use them all as
OSDs with offloaded WAL+DB:

.. code-block:: none

    10 HDDs
    Vendor: VendorA
    Model: HDD-123-foo
    Size: 4TB

    2 SAS/SATA SSDs
    Vendor: VendorB
    Model: MC-55-44-ZX
    Size: 512GB

This is a common arrangement and can be described easily:

.. code-block:: yaml

    service_type: osd
    service_id: osd_spec_default
    placement:
      host_pattern: '*'
    spec:
      data_devices:
        model: HDD-123-foo       # Note, HDD-123 would also be valid
      db_devices:
        model: MC-55-44-ZX       # Same here, MC-55-44 is valid

However, you can improve the OSD specification by filtering based on
properties of the drives instead of specific models, as models might change
over time as drives are replaced or added:

.. code-block:: yaml

    service_type: osd
    service_id: osd_spec_default
    placement:
      host_pattern: '*'
    spec:
      data_devices:
        rotational: 1            # The kernel flags as HDD
      db_devices:
        rotational: 0            # The kernel flags as SSD (SAS/SATA/NVMe)

This spec designates all HDDs to be data devices (OSDs) and all SSDs to be
used for WAL+DB offload.

If you know that drives larger than 2 TB should always be used as data devices,
and drives smaller than 2 TB should always be used as WAL/DB devices, you can
filter by size:

.. code-block:: yaml

    service_type: osd
    service_id: osd_spec_default
    placement:
      host_pattern: '*'
    spec:
      data_devices:
        size: '2TB:'           # Drives larger than 2 TB
      db_devices:
        size: ':2TB'           # Drives smaller than 2TB

.. note:: All of the above OSD specs are equally valid. Which you use depends
   on taste and on how much you expect your node layout to change.


Multiple OSD Specs for a Single Host
------------------------------------

This example specifies two distinct strategies for deploying OSDs across
multiple types of media, usually for use by separate pools:

.. code-block:: none

    10 HDDs
    Vendor: VendorA
    Model: HDD-123-foo
    Size: 4TB

    12 SAS/SATA SSDs
    Vendor: VendorB
    Model: MC-55-44-ZX
    Size: 512GB

    2 NVME SSDs
    Vendor: VendorC
    Model: NVME-QQQQ-987
    Size: 256GB


* 10 HDD OSDs use 2 SATA/SAS SSDs for WAL+DB offload
* 10 SATA/SAS SSD OSDs share 2 NVMe SSDs for WAL+DB offload

This can be specified with two service specs in the same file:

.. code-block:: yaml

    service_type: osd
    service_id: osd_spec_hdd
    placement:
      host_pattern: '*'
    spec:
      data_devices:             # Select all drives the kernel identifies as HDDs
        rotational: 1           #  for OSD data
      db_devices:
        model: MC-55-44-ZX      # Select only this model for WAL+DB offload
        limit: 2                # Select at most two for this purpose
      db_slots: 5               # Chop the DB device into this many slices and
                                #  use one for each of this many HDD OSDs
    ---
    service_type: osd
    service_id: osd_spec_ssd    # Unique so it doesn't overwrite the above
    placement:
      host_pattern: '*'
    spec:                       # This scenario is uncommon
      data_devices:
        model: MC-55-44-ZX      # Select drives of this model for OSD data
      db_devices:               # Select drives of this brand for WAL+DB. Since the
        vendor: VendorC         #   data devices are SAS/SATA SSDs this would make sense for NVMe SSDs
      db_slots: 5               # Five DB slices on each NVMe SSD, one for
                                #  each of five SAS/SATA SSD OSDs

This would create the desired layout by using all HDDs as data devices with two
SATA/SAS SSDs assigned as dedicated DB/WAL devices, each backing five HDD OSDs.
The remaining ten SAS/SATA SSDs will be used as OSD data devices, with
``VendorC`` NVMe SSDs assigned as dedicated DB/WAL devices, each serving five
SAS/SATA OSDs. These are called *hybrid* OSDs.

Multiple Hosts with the Same Disk Layout
----------------------------------------

When a cluster comprises hosts with different drive layouts, or a complex
constellation of multiple media types, it is recommended to apply
multiple OSD specs, each matching only one set of hosts.
Typically you will have a single spec for each type of host.

The ``service_id`` must be unique: if a new OSD spec with an already
applied ``service_id`` is applied, the existing OSD spec will be superseded.
Cephadm will then create new OSD daemons on unused drives based on the new spec
definition. Existing OSD daemons will not be affected. See
:ref:`cephadm-osd-declarative`.

Example:

Nodes 1-5:

.. code-block:: none

    10 HDDs
    Vendor: VendorA
    Model: HDD-123-foo
    Size: 4TB
    2 SSDs
    Vendor: VendorB
    Model: MC-55-44-ZX
    Size: 512GB

Nodes 6-10:

.. code-block:: none

    5 NVMEs
    Vendor: VendorA
    Model: SSD-123-foo
    Size: 4TB
    20 SSDs
    Vendor: VendorB
    Model: MC-55-44-ZX
    Size: 512GB

You can specify a ``placement`` to target only certain nodes.

.. code-block:: yaml

    service_type: osd
    service_id: disk_layout_a
    placement:
      label: disk_layout_a
    spec:
      data_devices:
        rotational: 1           # All drives identified as HDDs
      db_devices:
        rotational: 0           # All drives identified as SSDs
    ---
    service_type: osd
    service_id: disk_layout_b
    placement:
      label: disk_layout_b
    spec:
      data_devices:
        model: MC-55-44-ZX      # Only this model
      db_devices:
        model: SSD-123-foo      # Only this model


The ``placement`` filter applies each OSD spec only to the hosts that carry
its ``ceph orch`` label.
For more information, see :ref:`orchestrator-cli-placement-spec`.


Dedicated WAL + DB
------------------

All previous cases colocated the WALs with the DBs.
It is however possible to deploy the WAL on a separate device if desired.

.. code-block:: none

    10 HDDs
    Vendor: VendorA
    Model: HDD-123-foo
    Size: 4TB

    2 SAS/SATA SSDs
    Vendor: VendorB
    Model: MC-55-44-ZX
    Size: 512GB

    2 NVME SSDs
    Vendor: VendorC
    Model: NVME-QQQQ-987
    Size: 256GB


The OSD spec for this case would look like the following, using the ``model``
filter:

.. code-block:: yaml

    service_type: osd
    service_id: osd_spec_default
    placement:
      host_pattern: '*'
    spec:
      data_devices:
        model: HDD-123-foo
      db_devices:
        model: MC-55-44-ZX
      wal_devices:
        model: NVME-QQQQ-987


It is also possible to specify device paths as below, when every matched host
is expected to present devices identically.

.. code-block:: yaml

    service_type: osd
    service_id: osd_using_paths
    placement:
      hosts:
        - host1701
        - host1702
    spec:
      data_devices:
        paths:
        - /dev/sdb
      db_devices:
        paths:
        - /dev/sdc
      wal_devices:
        paths:
        - /dev/sdd


In most cases it is preferable to accomplish this with other filters
including ``size`` or ``vendor`` so that OSD services adapt when
Linux or an HBA might enumerate devices differently across boots, or when
drives are added or replaced.

It is possible to specify a ``crush_device_class`` parameter
to be applied to OSDs created on devices matched by the ``paths`` filter:

.. code-block:: yaml

    service_type: osd
    service_id: osd_using_paths
    placement:
      hosts:
        - host1701
        - host1702
    crush_device_class: ssd
    spec:
      data_devices:
        paths:
        - /dev/sdb
        - /dev/sdc
      db_devices:
        paths:
        - /dev/sdd
      wal_devices:
        paths:
        - /dev/sde

The ``crush_device_class`` attribute can be specified at OSD granularity
via the ``paths`` keyword with the following syntax:

.. code-block:: yaml

    service_type: osd
    service_id: osd_using_paths
    placement:
      hosts:
        - host1701
        - host1702
    crush_device_class: ssd
    spec:
      data_devices:
        paths:
        - path: /dev/sdb
          crush_device_class: ssd
        - path: /dev/sdc
          crush_device_class: nvme
      db_devices:
        paths:
        - /dev/sdd
      wal_devices:
        paths:
        - /dev/sde


.. _cephadm-osd-collocated-db:

DB on the Same Device (Collocated LV Split)
-------------------------------------------

.. versionadded:: 19.2.3

It is possible to deploy OSDs where the ``block.db`` LV is carved out of the
**same physical device** as the data LV, without requiring a separate DB
device. This provides the BlueStore non-collocated layout (data and metadata
on separate LVs) using only a single device per OSD which helps to mitigate
BlueStore fragmentation.

This is achieved by specifying ``block_db_size`` **without** ``db_devices`` in
the OSD spec. ``cephadm`` will instruct ``ceph-volume lvm batch`` to create two
LVs per device: one for data and one for ``block.db``.

.. code-block:: yaml

    service_type: osd
    service_id: osd_collocated_db
    placement:
      host_pattern: '*'
    spec:
      data_devices:
        paths:
          - /dev/sdb
          - /dev/sdc
      block_db_size: 4G           # Carve a 4 GB DB LV out of each data device

The result is that each HDD will host two LVs:

.. code-block:: none

    data     /dev/sdb   196.00 GB   98.00%
    block_db /dev/sdb     4.00 GB    2.00%

This also works with explicit device paths and ``osds_per_device``:

.. code-block:: yaml

    service_type: osd
    service_id: osd_collocated_db_paths
    placement:
      hosts:
        - host1701
        - host1702
    spec:
      data_devices:
        paths:
          - /dev/sdb
          - /dev/sdc
      block_db_size: 4G           # Carve a DB LV out of each data device
      osds_per_device: 2          # Multiple OSDs per device, each with its own DB LV

.. note::

    ``block_db_size`` is mandatory for this configuration. ``ceph-volume``
    cannot derive a sensible default DB size when both data and DB share the
    same device. If the requested size cannot be satisfied, no OSDs will be
    deployed.

.. note::

    This feature was introduced in Squid 19.2.3. On older releases, you can achieve
    the same result by manually creating the LVs in advance and passing them
    explicitly to ``ceph-volume lvm prepare --bluestore --data <data-vg/lv> --block.db <db-vg/lv>``.

.. _cephadm-osd-activate:

Activate Existing OSDs
======================

If a host's operating system has been reinstalled, existing OSDs
must be activated again. ``cephadm`` provides a wrapper for
:ref:`ceph-volume-lvm-activate` that activates all existing OSDs on a host.

This example applies to two hosts: ``host1702`` and ``host1701``.

- ``host1702`` is a host equipped with an admin keyring.
- ``host1701`` is the host with the recently reinstalled operating system.

#. Install ``cephadm`` and ``podman`` on ``host1701``. The command for
   installing these utilities depends upon the operating system of the host.

#. Retrieve the public key:

   .. prompt:: bash host1702#

      ceph cephadm get-pub-key > /tmp/ceph.pub

#. Copy the key (from ``host1702``) to the freshly reinstalled host
   (``host1701``):

   .. prompt:: bash host1702#

      ssh-copy-id -f -i /tmp/ceph.pub root@host1701

#. Retrieve the private key in order to test the connection. Create the
   file so that only its owner can read it:

   .. prompt:: bash host1702#

      (umask 077 ; ceph config-key get mgr/cephadm/ssh_identity_key > ~/ceph-private.key)

#. Log in to ``host1701`` from ``host1702`` to test the connection and
   configuration:

   .. prompt:: bash host1702#

      ssh -i ~/ceph-private.key host1701

#. While logged into ``host1702``, remove ``ceph.pub`` and
   ``ceph-private.key``:

   .. prompt:: bash host1702#

      rm /tmp/ceph.pub ~/ceph-private.key

#. If you run your own container registry, instruct the orchestrator to log
   into it on each host:

   .. prompt:: bash #

      ceph cephadm registry-login my-registry.domain <user> <password>

   When the orchestrator performs the registry login, it will attempt to
   deploy any missing daemons to the host. This includes ``crash``,
   ``node-exporter``, and any other daemons that the host ran before its
   operating system was reinstalled.

   ``cephadm`` attempts to deploy missing daemons to every host that it
   manages and that is online: listed by ``ceph orch host ls`` with a status
   that is not ``offline`` or ``maintenance``. If the images of the missing
   daemons can be pulled only after a registry login, their deployment fails
   until the login has completed.

   .. note:: If the host is still in the host list, which can be retrieved by
      running the command ``ceph orch host ls``, you do not need to add it
      again.

#. Activate the OSDs on the host that has recently had its operating system
   reinstalled:

   .. prompt:: bash #

      ceph cephadm osd activate host1701

   ``cephadm`` scans all existing devices on the host for OSDs and deploys any
   missing OSD daemons to the host. The command prints
   ``Created osd(s) <ids> on host 'host1701'``.

*This procedure was developed by Eugen Block in February 2025, and a blog
post pertinent to its development can be seen here:*
`Eugen Block's "Cephadm: Activate existing OSDs" blog post <https://heiterbiswolkig.blogs.nde.ag/2025/02/06/cephadm-activate-existing-osds/>`_.

Verification
============

- List the OSD daemons on a host:

  .. prompt:: bash #

     ceph orch ps host1701 --daemon_type osd

  The ``STATUS`` column shows ``running`` for each OSD.

- Check that the new OSDs are in the cluster:

  .. prompt:: bash #

     ceph osd tree

  Each new OSD is listed as ``up``.

- After a removal or a replacement, check the removal queue:

  .. prompt:: bash #

     ceph orch osd rm status

  When the queue is empty, the command prints
  ``No OSD remove/replace operations reported`` (see
  `Monitoring OSD State During OSD Removal`_).

- After a zap, refresh the device list of the host:

  .. prompt:: bash #

     ceph orch device ls host1701 --refresh

  The ``--refresh`` option starts a new scan but prints the results of the
  last completed scan, so run the command again if the ``REFRESHED`` column
  shows a time before the zap. The ``AVAILABLE`` column shows ``Yes`` for the
  zapped device, unless a managed OSD service has already created an OSD on
  it.

Troubleshooting
===============

- **A device shows "No" in the AVAILABLE column of "ceph orch device ls".**
  The ``REJECT REASONS`` column says why: for example, the device fails one of
  the conditions in `Listing Storage Devices`_, is read-only, or is being
  replaced. If the data on the device is not
  needed, zap the device (see `Erasing Devices (Zapping Devices)`_).
- **"Error: Device /dev/sdb is present but unavailable for OSD creation.
  Reason:" followed by the reasons, from "ceph orch daemon add osd".** The
  device is not available. The reasons are those of the ``REJECT REASONS``
  column of ``ceph orch device ls``. Zap the device if its data is not
  needed, or choose an available device.
- **"Preview data is being generated.. Please re-run this command in a bit."
  in place of the OSD table of a dry run.** Previews for the matching hosts
  are still being generated, which is common on the first run. Run the
  command again.
- **"No OSDSpec or matching hosts found." from a dry run.** No OSD spec was
  given, or the spec matches no host. Check its ``placement`` against
  ``ceph orch host ls``.
- **"Unable to find OSDs: ['1701']" from "ceph orch osd rm 1701".** No OSD
  daemon with that ID is known to ``cephadm``. Check the ID with
  ``ceph orch ps --daemon_type osd``.
- **"Unable to find OSD in the queue: 1701" from "ceph orch osd rm stop
  1701".** The OSD is not in the removal queue. Check the queue with
  ``ceph orch osd rm status``.
- **"Device path '/dev/sdx' not found on host 'host1701'" from "ceph orch
  device zap".** ``cephadm`` has no device with that path in its device list
  of the host. Check the path with ``ceph orch device ls host1701 --refresh``.
- **"Host 'host1701 hasn't been scanned yet to determine it's inventory.
  Please try again later." from "ceph orch device zap".** ``cephadm`` has not
  yet scanned the devices of the host. Wait, then run the command again.
- **"Created no osd(s) on host host1701; already created?" from "ceph
  cephadm osd activate" or "ceph orch daemon add osd".** ``cephadm`` found
  no new OSD on the host to start. Either ``ceph-volume`` lists no OSD
  there, or each OSD that it lists is already up, already has a daemon,
  belongs to another cluster, or does not match an OSD in the OSD map. In
  Umbrella and later, ``ceph orch daemon add osd`` also skips LVM OSDs of
  other OSD services. In Umbrella, ``ceph cephadm osd activate`` skips every
  LVM OSD that an OSD service created. Check the OSDs with
  ``ceph orch ps host1701 --daemon_type osd`` and ``ceph osd tree``.
- **The orchestrator cannot create OSDs at all.** For example, no Manager is
  running, or the cephadm module is disabled. Deploy the OSDs by hand. See
  :ref:`cephadm-manually-deploy-osd`.

Next Steps
==========

- Replace the device under an OSD in one command. See
  :ref:`cephadm-replacing-a-device`.
- Restart OSD daemons safely. See :ref:`cephadm-daemon-control`.
- Disable automatic deployment for other services. See
  :ref:`cephadm-spec-unmanaged`.

Additional Resources
====================

* :ref:`ceph-volume`
* :ref:`rados-index`
* :ref:`Adding and removing OSDs without cephadm <adding-and-removing-osds>`
* :ref:`orchestrator-cli-service-spec`
* :ref:`cephadm-manually-deploy-osd`

.. _libstoragemgmt: https://github.com/libstorage/libstoragemgmt
