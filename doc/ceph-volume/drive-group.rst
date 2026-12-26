.. _ceph-volume-drive-group:

``drive-group``
===============

.. meta::
   :description: The ceph-volume drive-group subcommand, which takes a drive group specification as JSON from a file, a string or stdin and deploys OSDs from it with the batch subcommand.
   :ceph-page-type: reference

The drive-group subcommand allows for passing :ref:`drivegroups` specifications
straight to ceph-volume as JSON. ceph-volume will then attempt to deploy this
drive groups via the batch subcommand.

The specification can be passed via a file, string argument or on stdin.
See the subcommand help for further details:

.. prompt:: bash #

   ceph-volume drive-group --help
