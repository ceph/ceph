.. _rbd-kubernetes:

==============================
 Block Devices and Kubernetes
==============================

.. meta::
   :description: Find the Ceph-CSI pages that deploy the drivers and prepare the pool, CephX user and StorageClass for Ceph block device images used as Kubernetes volumes.
   :ceph-page-type: assembly

`Ceph-CSI`_ dynamically creates :term:`Ceph Block Device` (RBD) images to back
Kubernetes `volumes`_, and maps them as block devices on the worker nodes that
run `pods`_ referencing the volumes. The links below lead into the Ceph-CSI
chapter, which covers Kubernetes and other container platforms.

.. rubric:: Provide Block Volumes to Kubernetes

- :ref:`ceph-csi`: what Ceph-CSI does, the storage backends that it ships and
  their access models, and where its driver documentation lives.
- :ref:`csi-deployment`: the cluster details that the drivers need, and the
  ways to deploy them: the recommended Ceph-CSI-Operator, and the Helm charts
  and raw manifests that are being phased out.
- :ref:`csi-rbd`: the Ceph-side preparation for RBD volumes: a
  :term:`pool <Pools>`, a :term:`CephX` user, and the essentials of a
  StorageClass.

The same chapter covers the CephFS, NFS, and NVMe-oF backends.

.. note::

   Earlier versions of this page deployed Ceph-CSI from hand-edited raw
   manifests, which remain available in the `Ceph-CSI repository`_.

.. _Ceph-CSI: https://github.com/ceph/ceph-csi/
.. _Ceph-CSI repository: https://github.com/ceph/ceph-csi/tree/devel/deploy
.. _volumes: https://kubernetes.io/docs/concepts/storage/volumes/
.. _pods: https://kubernetes.io/docs/concepts/workloads/pods/
