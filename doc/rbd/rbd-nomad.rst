.. _rbd-nomad:

=========================
 Block Devices and Nomad
=========================

.. meta::
   :description: Use Ceph block device images as Nomad volumes through ceph-csi: create a pool and a user, prepare the Nomad clients, run the ceph-csi plugins as Nomad jobs, and use a volume in a job.
   :ceph-page-type: procedure

Nomad, like Kubernetes, can use :term:`Ceph Block Device` (RBD) images as
persistent volumes through ``ceph-csi``, which provisions RBD images
dynamically or imports existing ones. This procedure, for administrators of
Ceph and Nomad clusters, installs and configures ``ceph-csi`` in a Nomad
environment and runs a job on a volume. It was written for Nomad v1.1.2 and
ceph-csi v3.3.1. At that release, ceph-csi was developed and tested only on
Kubernetes.

Prerequisites
=============

- A running Ceph cluster, and a host that can run ``ceph`` and ``rbd``
  commands as ``client.admin``, to create a :term:`pool <Pools>` and a
  user. See :ref:`cephadm-client-setup`.
- A Nomad cluster, and a host from which you can run ``nomad`` commands on
  it.
- Nomad clients that run jobs with the Docker task driver. Nomad has many
  task drivers, but this procedure uses only Docker containers.
- Root access. The commands on this page run as ``root``.

.. important:: ``ceph-csi`` uses the RBD
   :term:`kernel modules <Ceph Kernel Modules>` by default, which might not
   support all :ref:`CRUSH tunables <crush-map-tunables>` or
   `RBD image features`_.

Create a Pool
=============

Create a pool for Nomad persistent storage, and initialize it for RBD. By
default, Ceph block devices use a pool named ``rbd``; this procedure uses the
pool ``nomad``. For the number of placement groups of a pool, see
:ref:`Create a Pool <createpool>` and
:doc:`Placement Groups </rados/operations/placement-groups>`.

#. Create the pool:

   .. prompt:: bash #

      ceph osd pool create nomad

   The command prints ``pool 'nomad' created``.

#. Initialize the pool, which a new pool needs before use:

   .. prompt:: bash #

      rbd pool init nomad

   The command prints nothing on success.

Configure ceph-csi
==================

Ceph Client Authentication Setup
--------------------------------

Create a :term:`CephX` user for Nomad and ``ceph-csi``, and record the key
that the command prints. The volume file in `Create rbd image`_ needs it.

.. prompt:: bash #

   ceph auth get-or-create client.nomad mon 'profile rbd' osd 'profile rbd pool=nomad' mgr 'profile rbd pool=nomad'

The command prints the :term:`keyring <Keyring>` of the user, with its own
key, for example::

  [client.nomad]
          key = AQAlh9Rgg2vrDxAARy25T7KHabs6iskSHpAEAQ==

Configure Nomad
---------------

Do the three tasks below on each Nomad client. The node plugin job in
`Configure plugin node`_ is a system job, which Nomad runs on all clients
that meet the job's constraints.

Configuring Nomad to Allow Containers to Use Privileged Mode
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The node plugin runs in a privileged container, and by default Nomad does not
allow containers to use privileged mode. Add the following block to the Nomad
configuration file of the client, for example ``/etc/nomad.d/nomad.hcl``::

    plugin "docker" {
      config {
        allow_privileged = true
      }
    }

.. warning:: ``allow_privileged = true`` applies to every job on the client.
   Any job that sets ``privileged = true`` then runs in a privileged
   container, which has full access to the host's devices.

Loading the rbd module
~~~~~~~~~~~~~~~~~~~~~~

The ``rbd`` kernel module must be loaded on the Nomad client.

#. Check that the ``rbd`` module is loaded:

   .. prompt:: bash #

      lsmod | grep rbd

   If the module is loaded, the output shows the ``rbd`` and ``libceph``
   modules, for example::

     rbd                    94208  2
     libceph               364544  1 rbd

#. If the command prints nothing, load the module:

   .. prompt:: bash #

      modprobe rbd

   The command prints nothing on success. Then run ``lsmod | grep rbd``
   again.

Restarting Nomad
~~~~~~~~~~~~~~~~

Restart Nomad:

.. prompt:: bash #

   systemctl restart nomad

Create ceph-csi controller and plugin nodes
===========================================

Run the two ``ceph-csi`` components as Nomad jobs:

- **Controller plugin**: communicates with the provider's API.
- **Node plugin**: executes tasks on the client.

The following diagram shows the Nomad and Ceph technology stack.

.. ditaa::
            +-------------------------+-------------------------+
            |      Container          |          ceph--csi      |
            |                         |            node         |
            |          ^              |                 ^       |
            |          |              |                 |       |
            +----------+--------------+-------------------------+
            |          |                                |       |
            |          v                                |       |
            |                       Nomad               |       |
            |                                           |       |
            +---------------------------------------------------+
            |                       ceph--csi                   |
            |                       controller                  |
            +--------+------------------------------------------+
                     |                                  |
                     | configures       maps            |
                     +---------------+ +----------------+
                                     | |
                                     v v
            +------------------------+ +------------------------+
            |                        | |        rbd--nbd        |
            |     Kernel Modules     | +------------------------+
            |                        | |         librbd         |
            +------------------------+-+------------------------+
            |                   RADOS Protocol                  |
            +------------------------+-+------------------------+
            |          OSDs          | |        Monitors        |
            +------------------------+ +------------------------+

The job files below set the ``ceph-csi`` version in their ``image`` line. For
the compatibility of ``ceph-csi`` releases with other versions, see
`ceph-csi release`_.

Configure controller plugin
---------------------------

The controller plugin needs the unique ID of the Ceph cluster (its ``fsid``)
and the addresses of the :term:`Monitors <Ceph Monitor>`. The node plugin job
uses the same values, and the volume file uses the same ``fsid``.

#. Print the ``fsid`` and the Monitor addresses:

   .. prompt:: bash #

      ceph mon dump

   The output includes an ``fsid`` line and one line for each Monitor, for
   example::

     <...>
     fsid b9127830-b0cc-4e34-aa47-9d1a2e9949a8
     <...>
     0: [v2:192.168.1.1:3300/0,v1:192.168.1.1:6789/0] mon.a
     1: [v2:192.168.1.2:3300/0,v1:192.168.1.2:6789/0] mon.b
     2: [v2:192.168.1.3:3300/0,v1:192.168.1.3:6789/0] mon.c

#. Create a ``ceph-csi-plugin-controller.nomad`` file similar to the example
   below. Set ``clusterID`` to the ``fsid``, and ``monitors`` to the Monitor
   addresses::

      job "ceph-csi-plugin-controller" {
        datacenters = ["dc1"]
        group "controller" {
          network {
            port "metrics" {}
          }
          task "ceph-controller" {
            template {
              data        = <<EOF
      [{
          "clusterID": "b9127830-b0cc-4e34-aa47-9d1a2e9949a8",
          "monitors": [
              "192.168.1.1",
              "192.168.1.2",
              "192.168.1.3"
          ]
      }]
      EOF
              destination = "local/config.json"
              change_mode = "restart"
            }
            driver = "docker"
            config {
              image = "quay.io/cephcsi/cephcsi:v3.3.1"
              volumes = [
                "./local/config.json:/etc/ceph-csi-config/config.json"
              ]
              mounts = [
                {
                  type     = "tmpfs"
                  target   = "/tmp/csi/keys"
                  readonly = false
                  tmpfs_options = {
                    size = 1000000 # size in bytes
                  }
                }
              ]
              args = [
                "--type=rbd",
                "--controllerserver=true",
                "--drivername=rbd.csi.ceph.com",
                "--endpoint=unix://csi/csi.sock",
                "--nodeid=${node.unique.name}",
                "--instanceid=${node.unique.name}-controller",
                "--pidlimit=-1",
                "--logtostderr=true",
                "--v=5",
                "--metricsport=$${NOMAD_PORT_metrics}"
              ]
            }
            resources {
              cpu    = 500
              memory = 256
            }
            service {
              name = "ceph-csi-controller"
              port = "metrics"
              tags = [ "prometheus" ]
            }
            csi_plugin {
              id        = "ceph-csi"
              type      = "controller"
              mount_dir = "/csi"
            }
          }
        }
      }

Configure plugin node
---------------------

Create a ``ceph-csi-plugin-nodes.nomad`` file similar to the example below.
Set ``clusterID`` and ``monitors`` to the values from
`Configure controller plugin`_::

    job "ceph-csi-plugin-nodes" {
      datacenters = ["dc1"]
      type        = "system"
      group "nodes" {
        network {
          port "metrics" {}
        }
        task "ceph-node" {
          driver = "docker"
          template {
            data        = <<EOF
    [{
        "clusterID": "b9127830-b0cc-4e34-aa47-9d1a2e9949a8",
        "monitors": [
            "192.168.1.1",
            "192.168.1.2",
            "192.168.1.3"
        ]
    }]
    EOF
            destination = "local/config.json"
            change_mode = "restart"
          }
          config {
            image = "quay.io/cephcsi/cephcsi:v3.3.1"
            volumes = [
              "./local/config.json:/etc/ceph-csi-config/config.json"
            ]
            mounts = [
              {
                type     = "tmpfs"
                target   = "/tmp/csi/keys"
                readonly = false
                tmpfs_options = {
                  size = 1000000 # size in bytes
                }
              }
            ]
            args = [
              "--type=rbd",
              "--drivername=rbd.csi.ceph.com",
              "--nodeserver=true",
              "--endpoint=unix://csi/csi.sock",
              "--nodeid=${node.unique.name}",
              "--instanceid=${node.unique.name}-nodes",
              "--pidlimit=-1",
              "--logtostderr=true",
              "--v=5",
              "--metricsport=$${NOMAD_PORT_metrics}"
            ]
            privileged = true
          }
          resources {
            cpu    = 500
            memory = 256
          }
          service {
            name = "ceph-csi-nodes"
            port = "metrics"
            tags = [ "prometheus" ]
          }
          csi_plugin {
            id        = "ceph-csi"
            type      = "node"
            mount_dir = "/csi"
          }
        }
      }
    }

Start plugin controller and node
--------------------------------

Start the controller plugin and the node plugin. Nomad downloads the
``ceph-csi`` image when the jobs start.

#. Start the controller plugin:

   .. prompt:: bash #

      nomad job run ceph-csi-plugin-controller.nomad

   The output includes a line that ends with
   ``finished with status "complete"``. If the line ends with
   ``but failed to place all allocations:`` instead, Nomad could not place
   the job, and the lines after it say why. If Nomad then prints
   ``Monitoring deployment``, the command returns when the deployment ends.

#. Start the node plugin:

   .. prompt:: bash #

      nomad job run ceph-csi-plugin-nodes.nomad

   The output includes a line that ends with
   ``finished with status "complete"``. If Nomad then prints
   ``Monitoring deployment``, the command returns when the deployment ends.

#. After a few minutes, check the status of the plugin:

   .. prompt:: bash #

      nomad plugin status ceph-csi

   The output shows the healthy controllers and nodes, for example::

     ID                   = ceph-csi
     Provider             = rbd.csi.ceph.com
     Version              = 3.3.1
     Controllers Healthy  = 1
     Controllers Expected = 1
     Nodes Healthy        = 1
     Nodes Expected       = 1

     Allocations
     ID        Node ID   Task Group  Version  Desired  Status   Created    Modified
     23b4db0c  a61ef171  nodes       4        run      running  3h26m ago  3h25m ago
     fee74115  a61ef171  controller  6        run      running  3h26m ago  3h25m ago

Using Ceph Block Devices
========================

Create rbd image
----------------

``ceph-csi`` needs the CephX credentials to communicate with the Ceph cluster.

#. Create a ``ceph-volume.hcl`` file similar to the example below. Set
   ``userID`` and ``userKey`` to the ``nomad`` user and the key from
   `Ceph Client Authentication Setup`_, and ``clusterID`` to the ``fsid``
   from `Configure controller plugin`_::

      id = "ceph-mysql"
      name = "ceph-mysql"
      type = "csi"
      plugin_id = "ceph-csi"
      capacity_max = "200G"
      capacity_min = "100G"

      capability {
        access_mode     = "single-node-writer"
        attachment_mode = "file-system"
      }

      secrets {
        userID  = "nomad"
        userKey = "AQAlh9Rgg2vrDxAARy25T7KHabs6iskSHpAEAQ=="
      }

      parameters {
        clusterID = "b9127830-b0cc-4e34-aa47-9d1a2e9949a8"
        pool = "nomad"
        imageFeatures = "layering"
        mkfsOptions = "-t ext4"
      }

#. Create the volume:

   .. prompt:: bash #

      nomad volume create ceph-volume.hcl

   The command prints ``Created external volume``, the ID that ``ceph-csi``
   gave the volume, and ``with ID ceph-mysql``.

Use rbd image with a container
------------------------------

As an exercise in using an RBD image with a container, modify the HashiCorp
`nomad stateful`_ example.

#. Create a ``mysql.nomad`` file similar to the example below. Replace
   ``password`` with a password of your own::

      job "mysql-server" {
        datacenters = ["dc1"]
        type        = "service"
        group "mysql-server" {
          count = 1
          volume "ceph-mysql" {
            type      = "csi"
            attachment_mode = "file-system"
            access_mode     = "single-node-writer"
            read_only = false
            source    = "ceph-mysql"
          }
          network {
            port "db" {
              static = 3306
            }
          }
          restart {
            attempts = 10
            interval = "5m"
            delay    = "25s"
            mode     = "delay"
          }
          task "mysql-server" {
            driver = "docker"
            volume_mount {
              volume      = "ceph-mysql"
              destination = "/srv"
              read_only   = false
            }
            env {
              MYSQL_ROOT_PASSWORD = "password"
            }
            config {
              image = "hashicorp/mysql-portworx-demo:latest"
              args  = ["--datadir", "/srv/mysql"]
              ports = ["db"]
            }
            resources {
              cpu    = 500
              memory = 1024
            }
            service {
              name = "mysql-server"
              port = "db"
              check {
                type     = "tcp"
                interval = "10s"
                timeout  = "2s"
              }
            }
          }
        }
      }

#. Start the job:

   .. prompt:: bash #

      nomad job run mysql.nomad

   The output includes a line that ends with
   ``finished with status "complete"``. If Nomad then prints
   ``Monitoring deployment``, the command returns when the deployment ends.

#. Check the status of the job:

   .. prompt:: bash #

      nomad job status mysql-server

   The ``Status`` line shows ``running``, and the allocation is running, for
   example::

     ...
     Status        = running
     ...
     Allocations
     ID        Node ID   Task Group    Version  Desired  Status   Created  Modified
     38070da7  9ad01c63  mysql-server  0        run      running  6s ago   3s ago

Verification
============

- Check that the data on the volume persist after the job is purged:

  #. Modify the database.

  #. Stop the job and purge it:

     .. prompt:: bash #

        nomad job stop -purge mysql-server

     The output includes a line that ends with
     ``finished with status "complete"``.

  #. Run the job again from the same file:

     .. prompt:: bash #

        nomad job run mysql.nomad

     The output includes a line that ends with
     ``finished with status "complete"``. If Nomad then prints
     ``Monitoring deployment``, the command returns when the deployment ends.

  #. Check that your change to the database is still there. The job uses the
     same RBD image again.

Troubleshooting
===============

- **The ceph-node task fails with "Docker privileged mode is disabled on this
  Nomad agent".** The node plugin job sets ``privileged = true``, and the
  Nomad client does not allow privileged containers. Add the
  ``plugin "docker"`` block in
  `Configuring Nomad to Allow Containers to Use Privileged Mode`_ to the
  client, then restart Nomad (see `Restarting Nomad`_).
- **"lsmod | grep rbd" prints nothing on a Nomad client.** The ``rbd`` kernel
  module is not loaded. Load it with ``modprobe rbd``, as in
  `Loading the rbd module`_.

Next Steps
==========

- Manage the RBD images in the pool ``nomad`` with the ``rbd`` command. See
  :doc:`rados-rbd-cmds`.
- Check which image features the kernels of the Nomad clients support before
  you change ``imageFeatures`` in the volume file. See :ref:`rbd-config-ref`.

Additional Resources
====================

- :ref:`ceph-csi`
- `ceph-csi repository`_
- :ref:`rbd-config-ref`
- :ref:`user-management`
- :ref:`Pools <rados_pools>`

.. _ceph-csi repository: https://github.com/ceph/ceph-csi/
.. _RBD image features: ../rbd-config-ref/#image-features
.. _nomad stateful: https://learn.hashicorp.com/tutorials/nomad/stateful-workloads-csi-volumes?in=nomad/stateful-workloads#create-the-job-file
.. _ceph-csi release: https://github.com/ceph/ceph-csi#ceph-csi-container-images-and-release-compatibility
