.. _ceph-volume-inventory:

``inventory``
=============

.. meta::
   :description: The ceph-volume inventory subcommand, which reports hardware information and metadata on every physical device of a host, or on one device, in plain or JSON format.
   :ceph-page-type: reference

The ``inventory`` subcommand queries a host's disk inventory and provides
hardware information and metadata on every physical device.

By default the command returns a short, human-readable report of all physical disks.

For programmatic consumption of this report, pass ``--format json`` to generate a
JSON formatted report. This report includes extensive information on the
physical drives such as disk metadata (like model and size), logical volumes
and whether they are used by Ceph, and if the disk is usable by Ceph and
reasons why not.

A device path can be specified to report extensive information on a device in
both plain and JSON format.
