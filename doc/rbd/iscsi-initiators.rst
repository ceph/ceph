.. _configuring-the-iscsi-initiators:

--------------------------------
Configuring the iSCSI Initiators
--------------------------------

.. meta::
   :description: Choose the setup page for your iSCSI initiator: Linux, Microsoft Windows or VMware ESX.
   :ceph-page-type: assembly

.. include:: iscsi-deprecation.inc.rst

- :doc:`iscsi-initiator-linux`

- :doc:`iscsi-initiator-win`

- :doc:`iscsi-initiator-esx`

    .. warning::

        Applications that use SCSI persistent group reservations (PGR) and
        SCSI 2 based reservations are not supported when exporting a RBD image
        through more than one iSCSI gateway.

.. toctree::
  :maxdepth: 1
  :hidden:

  Linux <iscsi-initiator-linux>
  Microsoft Windows <iscsi-initiator-win>
  VMware ESX <iscsi-initiator-esx>
