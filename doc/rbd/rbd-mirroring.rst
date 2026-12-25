.. _rbd-mirroring:

================================================
 Mirroring Block Device Images Between Clusters
================================================

.. meta::
   :description: Mirror Ceph block device images asynchronously between two clusters: choose a mode, run the rbd-mirror daemon, configure pools, peers and images, and fail over.
   :ceph-page-type: procedure

.. index:: Ceph Block Device; mirroring

This procedure mirrors :term:`RBD` images asynchronously between two Ceph
clusters, and covers failover, failback and resync. Cluster administrators run
it with the ``rbd`` command. Mirroring is set per :term:`pool <Pools>` on both
clusters. Within a pool it covers chosen images, every image that has the
journaling feature, or an RBD namespace. Every namespace on this page is an
RBD namespace.

Prerequisites
=============

- Two running Ceph clusters. The examples call them ``site-a`` and
  ``site-b``, and run the ``rbd`` commands from one host that can reach both,
  with ``--cluster site-a`` or ``--cluster site-b``. That host needs the
  ``ceph-common`` package, which supplies the ``ceph`` and ``rbd`` commands,
  and a configuration file and a :term:`keyring <Keyring>` for each cluster.
  To set up such a host, see :ref:`cephadm-client-setup`. For how to connect
  to different Ceph clusters, see the note below and the
  :doc:`rbd </man/8/rbd>` manpage. The ``ceph`` commands without
  ``--cluster``, which deploy daemons and create their users, run on a host of
  the cluster that receives images. The ``ceph`` commands with ``--cluster``
  run from the same host as the ``rbd`` commands.
- A pool with the same name on both clusters. The examples use the pool
  ``rbd1701`` and the image ``rbd1701/image1701``. To rename a pool, see
  :ref:`Renaming a Pool <rados_renaming_a_pool>`.
- Network access from each host that runs an ``rbd-mirror`` daemon to all
  :term:`Monitor <Ceph Monitor>` and :term:`OSD <Ceph OSD>` hosts of both
  clusters at the same time, and enough bandwidth between the two data
  centers to handle the mirroring workload.

.. _rbd-mirroring-cluster-names:

.. note:: The cluster name in the examples corresponds to a Ceph
   configuration file of the same name, for example ``/etc/ceph/site-b.conf``.
   See :ref:`ceph-runtime-config` for how to configure multiple clusters.
   ``rbd-mirror`` does not require the source and destination clusters to
   have unique internal names; both can and should call themselves ``ceph``.
   The configuration files that ``rbd-mirror`` needs for the local and remote
   clusters can be named arbitrarily, and containerizing the daemon is one
   strategy for keeping them outside of ``/etc/ceph`` to avoid confusion.

Choosing Journal-Based or Snapshot-Based Mirroring
==================================================

Each image is mirrored in one of two modes. You choose the mode of an image
when you enable mirroring on it (see `Enable Image Mirroring`_). A pool in the
``pool`` mirroring mode mirrors only with journals (see `Enable Mirroring`_).

.. list-table::
   :header-rows: 1
   :widths: 16 34 25 25

   * - Mode
     - What is replicated
     - Cost
     - At failover
   * - Journal-based (``journal``)
     - Every write to the image is first recorded, in order, in the journal
       of the image (the journaling image feature), and then applied to the
       image. The peer cluster reads the journal and replays the updates to
       its copy, which stays point-in-time and crash-consistent.
     - Each write to the image results in two writes to the Ceph cluster, so
       expect write latencies to nearly double.
     - The copy follows the primary image write by write, which is finer
       grained than snapshot-based mirroring.
   * - Snapshot-based (``snapshot``)
     - Mirror-snapshots of the image, created by a schedule or by hand. The
       peer cluster determines the data and metadata updates between two
       mirror-snapshots and copies the deltas to its copy, which is
       crash-consistent. With the ``fast-diff`` image feature, updated data
       blocks are found without scanning the whole image.
     - Changes reach the peer cluster only with the next mirror-snapshot.
     - The complete delta between two mirror-snapshots must be synced before
       the copy can be used. Any partially applied set of deltas is rolled
       back at the moment of failover.

rbd-mirror Daemon
=================

Each ``rbd-mirror`` daemon watches image journals or mirror-snapshots on the
remote peer cluster, and applies the journal events or snapshot deltas to the
images on the local cluster. Nothing is replicated until one runs. Deploy it
on each cluster that receives images: with :term:`cephadm` on a cluster that
cephadm manages, and from the ``rbd-mirror`` package otherwise. The direction
of replication decides which clusters receive images:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Replication
     - Where ``rbd-mirror`` runs
   * - One-way
     - Images are mirrored only from a primary cluster to a secondary
       cluster. The daemon runs only on the secondary cluster.
   * - Two-way
     - Primary images on each cluster are mirrored to non-primary images on
       the other cluster. The daemon runs on both clusters.

Containerized and cephadm Deployments
-------------------------------------

Cephadm creates a :term:`CephX` user for each ``rbd-mirror`` daemon that it
deploys, so you do not create one.

#. On the cluster that receives images, deploy one ``rbd-mirror`` daemon on
   each of two hosts, ``host1701`` and ``host1702``. The command takes the
   form ``ceph orch apply rbd-mirror --placement={placement-spec}``:

   .. prompt:: bash #

      ceph orch apply rbd-mirror --placement="host1701 host1702"

   The command prints ``Scheduled rbd-mirror update...``. See
   :ref:`orchestrator-cli-placement-spec` for the placement syntax and
   :ref:`orchestrator-cli-service-spec` for service specifications.

A daemon that runs in a container, including one that cephadm deploys, can
read only the files that are mounted in its container. Cephadm mounts the
local cluster's configuration file and the daemon's own keyring, but no
configuration file or keyring for the peer cluster.

The simplest way to give such a daemon what it needs to connect to the peer
cluster is to store the peer's Monitor addresses and CephX key in the local
cluster's Monitor ``config-key`` store. The
``mirror pool peer bootstrap import`` command does this automatically (see
`Bootstrap Peers`_), as do the ``--remote-mon-host`` and ``--remote-key-file``
options of ``mirror pool peer add`` (see `Add Cluster Peer Manually`_). The
``rbd-mirror`` daemon reads these values from the local cluster, so it does
not need a configuration file or keyring for the peer cluster. To check that
they are stored, run ``rbd mirror pool info {pool-name} --all`` and look for
the ``Mon Host`` and ``Key`` fields.

If you prefer to give the daemons a configuration file and keyring for the
peer cluster instead, add them to the ``rbd-mirror`` service specification
with ``custom_configs`` (see :ref:`cephadm-custom-config-files`). Name the
files after the peer's site name. The daemon looks for
``/etc/ceph/{cluster-name}.conf`` and
``/etc/ceph/{cluster-name}.{client-name}.keyring``, as described in
`Add Cluster Peer Manually`_, so files with these names need no other
settings. Cephadm mounts the local cluster's ``ceph.conf`` and the daemon's
keyring as individual files, not the whole ``/etc/ceph`` directory, so those
mounts do not hide the files.

.. note:: With ``custom_configs``, the peer's CephX key is stored in the
   cephadm service specification and appears in the output of
   ``ceph orch ls --export``. With the ``config-key`` method, the key is kept
   in the Monitor ``config-key`` store and is not part of the service
   specification.

To add the files with ``custom_configs``:

#. Write the service specification to a file named ``rbd-mirror.yaml``. For
   example, for the peer added with ``client.rbd-mirror-peer@site-b``:

   .. code-block:: yaml

       service_type: rbd-mirror
       placement:
         hosts:
           - host1701
           - host1702
       custom_configs:
         - mount_path: /etc/ceph/site-b.conf
           content: |
             [global]
             mon_host = 192.0.2.1,192.0.2.2
         - mount_path: /etc/ceph/site-b.client.rbd-mirror-peer.keyring
           content: |
             [client.rbd-mirror-peer]
                 key = AQAeuZdbMMoBChAA1701burm45h4v3dtTREEsw==

#. Apply the specification:

   .. prompt:: bash #

      ceph orch apply -i rbd-mirror.yaml

   The command prints ``Scheduled rbd-mirror update...``.

#. Redeploy the daemons, so that cephadm mounts the files:

   .. prompt:: bash #

      ceph orch redeploy rbd-mirror

   The command prints a ``Scheduled to redeploy`` line for each daemon.

Package-Based Deployments
-------------------------

Run these steps on a host of the cluster that receives images. Each
``rbd-mirror`` daemon should use a unique Ceph user ID, of the form
``client.rbd-mirror.{unique id}``. The examples use the user
``client.rbd-mirror.1701``.

#. Install the optional ``rbd-mirror`` distribution package, which holds the
   daemon, with the package manager of the host. To set up the Ceph package
   repository first, see :ref:`packages`.

#. :ref:`Create a Ceph user <rados_ops_adding_a_user>` for the daemon, and
   write its keyring to the default keyring path:

   .. prompt:: bash #

      ceph auth get-or-create client.rbd-mirror.1701 mon 'profile rbd-mirror' osd 'profile rbd' -o /etc/ceph/ceph.client.rbd-mirror.1701.keyring

   The command prints nothing on success.

#. The daemon runs as the ``ceph`` user. Make the keyring readable by that
   user:

   .. prompt:: bash #

      chown ceph:ceph /etc/ceph/ceph.client.rbd-mirror.1701.keyring

   The command prints nothing on success.

#. The ``-o`` option creates the keyring with the default file mode, which
   with the common umask of ``022`` lets every user of the host read the
   key. Make the keyring readable only by its owner:

   .. prompt:: bash #

      chmod 600 /etc/ceph/ceph.client.rbd-mirror.1701.keyring

   The command prints nothing on success.

#. Start the daemon under ``systemd``. The instance name of the unit is the
   user ID without ``client.``:

   .. prompt:: bash #

      systemctl start ceph-rbd-mirror@rbd-mirror.1701

   The command prints nothing on success.

#. Start the daemon at boot. ``systemctl enable`` only enables the unit; it
   does not start it:

   .. prompt:: bash #

      systemctl enable ceph-rbd-mirror@rbd-mirror.1701

   The command prints a ``Created symlink`` line.

To run the daemon in the foreground instead of under ``systemd``, run a
command of the following form:

.. prompt:: bash #

   rbd-mirror -f --log-file={log_path}

Pool Configuration
==================

Run the pool configuration steps on both peer clusters, unless a step names
one cluster.

Enable Mirroring
----------------

To enable mirroring on a pool, give the pool name, the mirroring mode, and
an optional friendly site name that describes the local cluster. The command
takes this form:

.. prompt:: bash #

   rbd mirror pool enable [--site-name {local-site-name}] {pool-name} {mode}

Choose the mode:

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - Mode
     - What is mirrored
   * - ``image``
     - Only the images in the default namespace of the pool on which
       mirroring is explicitly enabled (see `Enable Image Mirroring`_). Other
       namespaces are not affected and must be configured separately (see
       `Namespace Configuration`_).
   * - ``pool``
     - Every image in the default namespace of the pool that has the
       journaling feature enabled. Other namespaces are not affected and must
       be configured separately (see `Namespace Configuration`_).
   * - ``init-only``
     - No image in the default namespace of the pool, but other namespaces
       can still be configured. This is needed to allow some other namespace
       to be mirrored to the default namespace of the remote pool, but can be
       useful on its own as well. Available from Tentacle.

#. Enable mirroring in ``image`` mode on ``site-a``:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool enable --site-name site-a rbd1701 image

   The command prints nothing on success.

#. Enable mirroring in the same mode on ``site-b``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool enable --site-name site-b rbd1701 image

   The command prints nothing on success.

The site name can also be specified when you create or import a bootstrap
token (see `Bootstrap Peers`_). It can be changed later with the same
``mirror pool enable`` command, but the local site name and the
corresponding site name used by the remote cluster generally must match.

Bootstrap Peers
---------------

For the ``rbd-mirror`` daemon to discover its peer cluster, the peer must be
registered and a user account must be created. The
``mirror pool peer bootstrap create`` and ``mirror pool peer bootstrap import``
commands do both.

To create a bootstrap token, give the pool name and an optional friendly site
name that describes the local cluster:

.. prompt:: bash #

   rbd mirror pool peer bootstrap create [--site-name {local-site-name}] {pool-name}

To import the token that another cluster created, give the pool name and the
path of a file that holds the token (or ``-`` to read it from standard
input), with an optional friendly site name that describes the local cluster
and a mirroring direction. The direction defaults to ``rx-tx`` for
bidirectional mirroring, and can also be set to ``rx-only`` for
unidirectional mirroring:

.. prompt:: bash #

   rbd mirror pool peer bootstrap import [--site-name {local-site-name}] [--direction {rx-only or rx-tx}] {pool-name} {token-path}

#. On ``site-a``, create a bootstrap token:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool peer bootstrap create --site-name site-a rbd1701

   The command prints the token, for example:

   .. code-block:: none

      eyJmc2lkIjoiOWY1MjgyZGItYjg5OS00NTk2LTgwOTgtMzIwYzFmYzM5NmYzIiwiY2xpZW50X2lkIjoicmJkLW1pcnJvci1wZWVyIiwia2V5IjoiQVFBUnczOWQwdkhvQmhBQVlMM1I4RmR5dHNJQU50bkFTZ0lOTVE9PSIsIm1vbl9ob3N0IjoiW3YyOjE5Mi4xNjguMS4zOjY4MjAsdjE6MTkyLjE2OC4xLjM6NjgyMV0ifQ==

#. On ``site-b``, create an empty file for the token:

   .. warning:: The token holds the CephX key of the
      ``client.rbd-mirror-peer`` user, which can read and write every pool of
      the cluster that created the token. Treat it as a secret: copy it to
      the peer cluster over a secure channel, keep any file that holds it
      readable only by its owner, and delete it after the import.

   .. prompt:: bash #

      touch token

   The command prints nothing on success.

#. Make the file readable only by its owner:

   .. prompt:: bash #

      chmod 600 token

   The command prints nothing on success.

#. Write the token into the file:

   .. prompt:: bash # auto

      # cat <<EOF > token
      eyJmc2lkIjoiOWY1MjgyZGItYjg5OS00NTk2LTgwOTgtMzIwYzFmYzM5NmYzIiwiY2xpZW50X2lkIjoicmJkLW1pcnJvci1wZWVyIiwia2V5IjoiQVFBUnczOWQwdkhvQmhBQVlMM1I4RmR5dHNJQU50bkFTZ0lOTVE9PSIsIm1vbl9ob3N0IjoiW3YyOjE5Mi4xNjguMS4zOjY4MjAsdjE6MTkyLjE2OC4xLjM6NjgyMV0ifQ==
      EOF

   The command prints nothing on success.

#. Import the token on ``site-b``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool peer bootstrap import --site-name site-b rbd1701 token

   The command prints nothing on success.

#. Delete the token file:

   .. prompt:: bash #

      rm token

   The command prints nothing on success.

Add Cluster Peer Manually
-------------------------

Cluster peers can be specified manually instead of with a bootstrap token.
The remote ``rbd-mirror`` daemon needs access to the local cluster to
perform mirroring.

#. On ``site-a``, :ref:`create a Ceph user <rados_ops_adding_a_user>` for
   the remote daemon to use:

   .. prompt:: bash #

      ceph --cluster site-a auth get-or-create client.rbd-mirror-peer mon 'profile rbd-mirror-peer' osd 'profile rbd'

   The command prints the keyring of the user, a ``[client.rbd-mirror-peer]``
   line and a ``key =`` line. Copy the keyring to the ``rbd-mirror`` daemon
   hosts of the other cluster, unless you store the key in the Monitor
   ``config-key`` store as described below.

#. On ``site-b``, create the same user, and copy its keyring in the same way:

   .. prompt:: bash #

      ceph --cluster site-b auth get-or-create client.rbd-mirror-peer mon 'profile rbd-mirror-peer' osd 'profile rbd'

   The command prints the keyring of the user.

#. Add ``site-b`` as a peer of ``site-a``. The command takes the form
   ``rbd mirror pool peer add {pool-name} {client-name}@{cluster-name}``:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool peer add rbd1701 client.rbd-mirror-peer@site-b

   The command prints the UUID of the new peer.

#. Add ``site-a`` as a peer of ``site-b``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool peer add rbd1701 client.rbd-mirror-peer@site-a

   The command prints the UUID of the new peer.

By default, the ``rbd-mirror`` daemon needs access to a Ceph configuration
file at ``/etc/ceph/{cluster-name}.conf`` that provides the addresses of the
peer cluster's Monitors, and to a keyring for ``{client-name}`` in the default
or configured keyring search paths (for example,
``/etc/ceph/{cluster-name}.{client-name}.keyring``).

The ``{cluster-name}`` in a peer specification (``site-b`` in the example
above) is the peer's site name. The ``rbd-mirror`` daemon also uses it to find
the peer's configuration file and keyring on the local host, but it is not the
remote cluster's internal name. Do not give either cluster a vanity name for
mirroring. Cluster vanity names are deprecated (see :ref:`ceph-metavariables`),
so both clusters should keep the default name ``ceph``, and existing clusters
with vanity names should be retrofitted to the default name. See :ref:`the note
about cluster names <rbd-mirroring-cluster-names>` above.

Alternatively, the peer cluster's Monitor addresses and client key, or either
of them, can be securely stored within the local Monitor ``config-key``
store. To give these connection attributes when you add the peer, use the
``--remote-mon-host`` and ``--remote-key-file`` options:

#. Create an empty file for the key of the peer user:

   .. warning:: The file holds the CephX key of ``client.rbd-mirror-peer``.
      Treat it as you treat a bootstrap token (see `Bootstrap Peers`_).

   .. prompt:: bash #

      touch remote-key-file

   The command prints nothing on success.

#. Make the file readable only by its owner:

   .. prompt:: bash #

      chmod 600 remote-key-file

   The command prints nothing on success.

#. Write the key of the peer user into the file:

   .. prompt:: bash # auto

      # cat <<EOF > remote-key-file
      AQAeuZdbMMoBChAA1701burm45h4v3dtTREEsw==
      EOF

   The command prints nothing on success.

#. Add the peer with its Monitor addresses and key:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool peer add rbd1701 client.rbd-mirror-peer@site-b --remote-mon-host 192.0.2.1,192.0.2.2 --remote-key-file remote-key-file

   The command prints the UUID of the new peer.

#. Check the stored attributes:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool info rbd1701 --all

   The output includes the ``Mon Host`` and ``Key`` fields, for example:

   .. code-block:: none

      Mode: image
      Site Name: site-a
      Mirror UUID: 7c51df2a-c4e8-4b2a-9e43-5d4fd5a1b0e1
      Remote Namespace:

      Peer Sites:

      UUID: 587b08db-3d33-4f32-8af8-421e77abb081
      Name: site-b
      Mirror UUID:
      Direction: rx-tx
      Client: client.rbd-mirror-peer
      Mon Host: 192.0.2.1,192.0.2.2
      Key: AQAeuZdbMMoBChAA1701burm45h4v3dtTREEsw==

#. Delete the key file:

   .. prompt:: bash #

      rm remote-key-file

   The command prints nothing on success.

Data Pools
----------

When creating images in the destination cluster, ``rbd-mirror`` selects a data
pool as follows:

#. If the destination cluster has a default data pool configured (with the
   ``rbd_default_data_pool`` configuration option), it is used.
#. Otherwise, if the source image uses a separate data pool, and a pool with
   the same name exists on the destination cluster, that pool is used.
#. If neither of the above is true, no data pool is set.

Remove Cluster Peer
-------------------

To remove a mirroring peer, give the pool name and the peer UUID, which
``rbd mirror pool info`` shows. The command takes this form:

.. prompt:: bash #

   rbd mirror pool peer remove {pool-name} {peer-uuid}

#. Remove the peer of ``site-a``:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool peer remove rbd1701 587b08db-3d33-4f32-8af8-421e77abb081

   The command prints nothing on success.

#. Remove the peer of ``site-b``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool peer remove rbd1701 60c0e299-b38f-4234-91f6-eed0a367be08

   The command prints nothing on success.

Disable Mirroring
-----------------

Before mirroring can be disabled on a pool, its peers must be removed (see
`Remove Cluster Peer`_). In ``image`` mode, mirroring must also be disabled
on each image for which it was enabled explicitly (see
`Disable Image Mirroring`_). In ``pool`` mode, disabling mirroring on the pool
also disables it on the primary images. On a cluster that holds non-primary
images, the command fails with ``mirrored image is not primary, add force
option to disable mirroring`` and leaves the pool in ``image`` mode. Then
disable mirroring on each image that still has it enabled, with
``rbd mirror image disable --force`` for each non-primary image, and disable
it on the pool again. The command takes this form:

.. prompt:: bash #

   rbd mirror pool disable {pool-name}

#. Disable mirroring on the pool on ``site-a``:

   .. warning:: In ``pool`` mode, this disables mirroring on every image of
      the pool. If a peer cluster still lists this cluster as a peer, as the
      receiving cluster does in one-way mirroring, its ``rbd-mirror`` daemon
      then deletes its non-primary copy of each primary image, as the warning
      in `Disable Image Mirroring`_ describes.

   .. prompt:: bash #

      rbd --cluster site-a mirror pool disable rbd1701

   The command prints nothing on success.

#. Disable mirroring on the pool on ``site-b``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool disable rbd1701

   The command prints nothing on success.

Namespace Configuration
=======================

Mirroring can be enabled on non-default namespaces of a pool independent of
the default namespace. The pool must be configured for mirroring in advance.
Each namespace must already exist on its cluster. To create one, run
``rbd namespace create {pool-name}/{namespace-name}``. A given namespace can
be mirrored to a namespace with the same or a different name in the remote
pool, including to the default namespace (referred to as ``''`` or ``""``).
The ``--remote-namespace`` option is available from Tentacle.

Enable Namespace Mirroring
--------------------------

To enable mirroring on a namespace, give the namespace spec, the mirroring
mode and an optional remote namespace name. The command takes this form:

.. prompt:: bash #

   rbd mirror pool enable {pool-name}/{local-namespace-name} {mode} [--remote-namespace {remote-namespace-name}]

The mirroring mode can be ``image`` or ``pool``:

- ``image``: mirroring must be explicitly enabled for each image in the
  namespace (see `Enable Image Mirroring`_).
- ``pool``: every image in the namespace that has the journaling feature
  enabled is mirrored.

The namespace and remote namespace pair configured on a local cluster must
match the remote namespace and namespace, respectively, on the remote
cluster. If the ``--remote-namespace`` option is not given, the namespace is
mirrored to a namespace with the same name in the remote pool. Each of these
commands prints nothing on success.

You can set or change the remote namespace of a pool or namespace only while
mirroring on it is disabled, or, for a pool, while it is in ``init-only``
mode. Otherwise the command fails with the following error:

.. code-block:: none

   rbd: failed to set the remote namespace: (22) Invalid argument

To mirror the default namespace of a pool to a remote namespace, give
``--remote-namespace`` when you first enable mirroring on the pool (see
`Enable Mirroring`_).

To set up ``image`` mode mirroring between ``rbd1701/namespace-a`` on
``site-a`` and ``rbd1701/namespace-b`` on ``site-b``:

#. On ``site-a``, mirror ``namespace-a`` to ``namespace-b``:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool enable rbd1701/namespace-a image --remote-namespace namespace-b

#. On ``site-b``, mirror ``namespace-b`` to ``namespace-a``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool enable rbd1701/namespace-b image --remote-namespace namespace-a

The next two setups set the remote namespace of the default namespace, so
each starts with a pool that does not have mirroring enabled on either
cluster.

To set up ``pool`` mode mirroring between ``rbd1701`` (default namespace) on
``site-a`` and ``rbd1701/namespace-c`` on ``site-b``:

#. On ``site-a``, mirror the default namespace to ``namespace-c``:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool enable rbd1701 pool --remote-namespace namespace-c

#. On ``site-b``, enable mirroring on the pool in ``init-only`` mode:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool enable rbd1701 init-only

#. On ``site-b``, mirror ``namespace-c`` to the default namespace on
   ``site-a``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool enable rbd1701/namespace-c pool --remote-namespace ""

To set up ``pool`` mode mirroring between ``rbd1701`` (default namespace) on
``site-a`` and ``rbd1701/namespace-d`` on ``site-b``, and at the same time
``image`` mode mirroring between ``rbd1701`` (default namespace) on ``site-b``
and ``rbd1701/namespace-e`` on ``site-a``:

#. On ``site-a``, mirror the default namespace to ``namespace-d``:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool enable rbd1701 pool --remote-namespace namespace-d

#. On ``site-a``, mirror ``namespace-e`` to the default namespace on
   ``site-b``:

   .. prompt:: bash #

      rbd --cluster site-a mirror pool enable rbd1701/namespace-e image --remote-namespace ""

#. On ``site-b``, mirror the default namespace to ``namespace-e``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool enable rbd1701 image --remote-namespace namespace-e

#. On ``site-b``, mirror ``namespace-d`` to the default namespace on
   ``site-a``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool enable rbd1701/namespace-d pool --remote-namespace ""

Disable Namespace Mirroring
---------------------------

In ``image`` mode, disable mirroring explicitly on every image of the
namespace that has it enabled before you disable mirroring on the namespace
(see `Disable Image Mirroring`_). The command takes this form:

.. prompt:: bash #

   rbd mirror pool disable {pool-name}/{namespace-name}

#. Disable mirroring on the namespace on ``site-a``:

   .. warning:: In ``pool`` mode, this disables mirroring on every image of
      the namespace, as `Disable Mirroring`_ describes for a pool.

   .. prompt:: bash #

      rbd --cluster site-a mirror pool disable rbd1701/namespace-a

   The command prints nothing on success.

#. Disable mirroring on the namespace on ``site-b``:

   .. prompt:: bash #

      rbd --cluster site-b mirror pool disable rbd1701/namespace-b

   The command prints nothing on success.

Image Configuration
===================

Unlike the pool configuration steps, each image configuration step runs on
one cluster only.

Mirrored RBD images are designated as either primary or non-primary. This is a
property of the image and not the pool. Images that are designated as
non-primary cannot be modified.

Images are automatically promoted to primary when mirroring is first enabled
on an image: implicitly if the pool mirror mode is ``pool`` and the image has
the journaling image feature enabled, or explicitly with the ``rbd`` command if
the pool mirror mode is ``image`` (see `Enable Image Mirroring`_).

Enable Image Mirroring
----------------------

If the pool of the image is in ``image`` mode, enable mirroring explicitly for
each image within the pool. Give the image and the mirror image mode,
``journal`` or ``snapshot`` (see
`Choosing Journal-Based or Snapshot-Based Mirroring`_). The command takes this
form:

.. prompt:: bash #

   rbd mirror image enable {pool-name}/{image-name} {mode}

- ``journal`` (default): if the journaling image feature is not yet enabled
  on the image, it is enabled automatically, together with the
  ``exclusive-lock`` feature if that is not enabled either.
- ``snapshot``: an initial mirror-snapshot is created automatically. More
  mirror-snapshots can be created with the ``rbd`` command (see
  `Create Image Mirror-Snapshots`_).

#. Enable snapshot-based mirroring on an image:

   .. prompt:: bash #

      rbd --cluster site-a mirror image enable rbd1701/image1701 snapshot

   The command prints ``Mirroring enabled``.

#. Enable journal-based mirroring on another image:

   .. prompt:: bash #

      rbd --cluster site-a mirror image enable rbd1701/image1702 journal

   The command prints ``Mirroring enabled``.

.. _rbd-mirroring-enable-journaling:

Enable Image Journaling Feature
-------------------------------

Journal-based mirroring uses the journaling image feature to ensure that the
replicated image always remains crash-consistent. In ``image`` mode, the
feature is enabled automatically when mirroring is enabled on the image. In
``pool`` mode, the feature must be enabled before an image can be mirrored to
a peer cluster. To enable it when you create the image, give the
``--image-feature exclusive-lock,journaling`` option to the ``rbd`` command.

.. note:: The journaling feature depends on the ``exclusive-lock`` feature.
   If the ``exclusive-lock`` feature is not already enabled, enable it before
   the journaling feature.

To enable journaling on an existing image, give the image and the feature
name. The command takes the form
``rbd feature enable {pool-name}/{image-name} {feature-name}``:

.. prompt:: bash #

   rbd --cluster site-a feature enable rbd1701/image1703 journaling

The command prints nothing on success.

.. tip:: You can enable journaling on all new images by default by adding
   ``rbd default features = 125`` to your Ceph configuration file (see
   :confval:`rbd_default_features`). The value 125 is the default features
   (61) plus journaling (64), so every new image then records each write in its
   journal, and in a pool in ``pool`` mode every new image is mirrored.

.. tip:: ``rbd-mirror`` tunables are set by default to values suitable for
   mirroring an entire pool. When using ``rbd-mirror`` to migrate single
   volumes between clusters, you might achieve substantial performance gains
   by setting ``rbd_journal_max_payload_bytes=8388608`` within the
   ``[client]`` config section of the local or centralized configuration.
   This setting might allow ``rbd-mirror`` to present a substantial write
   workload to the destination cluster. Monitor cluster performance closely
   during migrations, and test carefully before running multiple migrations
   in parallel.

Create Image Mirror-Snapshots
-----------------------------

With snapshot-based mirroring, create a mirror-snapshot whenever you want to
mirror the changed contents of the image. The command takes the form
``rbd mirror image snapshot {pool-name}/{image-name}``:

.. prompt:: bash #

   rbd --cluster site-a mirror image snapshot rbd1701/image1701

The command prints ``Snapshot ID:`` and the ID of the new mirror-snapshot.

Mirror-snapshots are system snapshots that RBD manages for mirroring, not a
snapshot history. The secondary cluster has a single non-primary image, not
one copy per mirror-snapshot. The ``rbd-mirror`` daemon brings that image up
to the state of each mirror-snapshot in turn, whether it was created manually
or by a schedule. A mirror-snapshot is removed after it is no longer needed,
and all of them are removed when the image is removed or when mirroring is
disabled.

User snapshots of the primary image are mirrored too. Each mirror-snapshot
records the user snapshots that exist when it is created, and when the
``rbd-mirror`` daemon syncs it, the daemon creates those user snapshots on the
non-primary image and removes the ones that were removed from the primary
image. Changes to user snapshots therefore reach the secondary cluster with
the next mirror-snapshot.

The :confval:`rbd_mirroring_max_mirroring_snapshots` configuration option
(default 5, minimum 3) limits only the number of mirror-snapshots on the
primary image that a peer's ``rbd-mirror`` daemon has not yet finished with.
It does not limit user snapshots, and it is not a retention setting. The limit
is reached only when the daemon falls behind, for example while it is stopped
or when mirror-snapshots are created faster than they can be synced. If
creating a mirror-snapshot puts that number over the limit, the newest of the
older mirror-snapshots is unlinked from that peer and is removed if no other
peer needs it. The others are kept because the daemon might still be syncing
from them, and the changes in the removed mirror-snapshot are synced as part
of the next one.

``rbd snap ls`` does not list mirror-snapshots. To see them, for example when
troubleshooting, add ``--all`` and run the command on both clusters. In the
``NAMESPACE`` column, a mirror-snapshot of the primary image lists the UUIDs
of the peers that still need it, and a mirror-snapshot of the non-primary
image shows the mirror UUID of the primary pool, the ID of the matching
primary mirror-snapshot, and whether it is fully copied. For example, on
``site-a``:

.. prompt:: bash #

   rbd --cluster site-a snap ls --all rbd1701/image1701

.. code-block:: none

   SNAPID  NAME                                                                                       SIZE    PROTECTED  TIMESTAMP                 NAMESPACE
        4  before-upgrade                                                                             10 GiB             Wed Nov 25 09:12:41 2026  user
        5  .mirror.primary.c8a3a7f4-2b1e-4d39-9b5e-6f0d2e7a1c44.0f3b9d62-8c47-4a1e-b2d5-7e94c1a6f830  10 GiB             Wed Nov 25 09:13:05 2026  mirror (primary peer_uuids:[587b08db-3d33-4f32-8af8-421e77abb081])

And on ``site-b``:

.. prompt:: bash #

   rbd --cluster site-b snap ls --all rbd1701/image1701

.. code-block:: none

   SNAPID  NAME                                                                                           SIZE    PROTECTED  TIMESTAMP                 NAMESPACE
        3  before-upgrade                                                                                 10 GiB             Wed Nov 25 09:13:19 2026  user
        4  .mirror.non_primary.c8a3a7f4-2b1e-4d39-9b5e-6f0d2e7a1c44.9e2c51d7-3a86-4f0b-a4c9-1d58e6b7f203  10 GiB             Wed Nov 25 09:13:19 2026  mirror (non-primary peer_uuids:[] 7c51df2a-c4e8-4b2a-9e43-5d4fd5a1b0e1:5 copied)

.. warning:: Do not remove mirror-snapshots by hand. ``rbd snap purge`` and
   ``rbd snap rm`` with a snapshot name act only on user snapshots, but
   ``rbd snap rm --snap-id`` also removes a mirror-snapshot of the primary
   image. If the mirror-snapshot that the non-primary image was last synced to
   is removed, the ``rbd-mirror`` daemon reports a split-brain and stops
   mirroring the image until a resync is requested (see
   `Force Image Resync`_).

Mirror-snapshots can also be created automatically on a periodic basis if
mirror-snapshot schedules are defined. A mirror-snapshot can be scheduled
globally, per pool, or per image. Multiple mirror-snapshot schedules can be
defined at any level, but only the most specific snapshot schedules that
match an individual mirrored image will run. From Umbrella, when multiple
images share the same schedule interval and no explicit ``start-time`` is
defined, snapshot creation is automatically staggered across the interval to
reduce scheduling spikes.

To create a mirror-snapshot schedule, give an optional pool or image name, an
interval, and an optional start time. The command takes this form:

.. prompt:: bash #

   rbd mirror snapshot schedule add [--pool {pool-name}] [--image {image-name}] {interval} [{start-time}]

The ``interval`` can be specified in weeks, days, hours, or minutes, with the
``w``, ``d``, ``h`` or ``m`` suffix. Umbrella and earlier accept only ``d``,
``h`` and ``m``. The optional ``start-time`` must be specified in the ISO 8601
time format. From Umbrella, if no UTC offset is provided, UTC is assumed.
In Tentacle and earlier, only the time of day of ``start-time`` is used, and
it is taken as the local time of the active Manager daemon, so give it
without a UTC offset.

#. Schedule a mirror-snapshot of every image in the pool every 24 hours, from
   a start time:

   .. prompt:: bash #

      rbd --cluster site-a mirror snapshot schedule add --pool rbd1701 24h 2020-01-14T11:30+05:30

   The command prints nothing on success.

#. Schedule a mirror-snapshot of one image every 6 hours:

   .. prompt:: bash #

      rbd --cluster site-a mirror snapshot schedule add --pool rbd1701 --image image1701 6h

   The command prints nothing on success. The ``schedule ls`` example below
   lists both schedules.

To remove a mirror-snapshot schedule, run the
``mirror snapshot schedule remove`` command with options that match the
corresponding ``add`` command.

To list all snapshot schedules for a specific level (global, pool, or image),
run the ``mirror snapshot schedule ls`` command with an optional pool or image
name. The ``--recursive`` option lists all schedules at the specified level
and below. From Umbrella, schedule start times are displayed in UTC. In
Tentacle and earlier, they are displayed as given. For example:

.. prompt:: bash #

   rbd --cluster site-a mirror snapshot schedule ls --pool rbd1701 --recursive

.. code-block:: none

   POOL     NAMESPACE  IMAGE      SCHEDULE
   rbd1701  -          -          every 1d starting at 2020-01-14 06:00:00
   rbd1701             image1701  every 6h

To view when the next snapshots will be created for images that use
snapshot-based mirroring, run the ``mirror snapshot schedule status`` command
with an optional pool or image name. The command takes this form:

.. prompt:: bash #

   rbd mirror snapshot schedule status [--pool {pool-name}] [--image {image-name}]

From Umbrella, the next schedule time is displayed in UTC. In Tentacle and
earlier, it is displayed in the local time of the active Manager daemon. For
example:

.. prompt:: bash #

   rbd --cluster site-a mirror snapshot schedule status

.. code-block:: none

   NEXT SCHEDULED TIME  IMAGE
   2026-01-24 06:00:00  rbd1701/image1701

In Umbrella and earlier, the column is headed ``SCHEDULE TIME``, and the JSON
output has ``schedule_time`` instead of ``next_scheduled_time``.

Image Promotion and Demotion
----------------------------

To fail over, move the primary designation to the image on the peer Ceph
cluster: stop access to the primary image (for example, power down the VM
or remove the associated drive from the VM), demote the current primary
image, promote the new primary image, and resume access to the image on the
alternate cluster.

.. note:: RBD only provides the necessary tools to facilitate an orderly
   failover of an image. An external mechanism is required to coordinate the
   full failover process (for example, closing the image before demotion).

The commands take these forms:

.. prompt:: bash #

   rbd mirror image demote {pool-name}/{image-name}

.. prompt:: bash #

   rbd mirror pool demote {pool-name}

.. prompt:: bash #

   rbd mirror image promote [--force] {pool-name}/{image-name}

.. prompt:: bash #

   rbd mirror pool promote [--force] {pool-name}

#. On ``site-a``, demote the image to non-primary:

   .. prompt:: bash #

      rbd --cluster site-a mirror image demote rbd1701/image1701

   The command prints ``Image demoted to non-primary``. To demote all primary
   images within the pool instead, run
   ``rbd --cluster site-a mirror pool demote rbd1701``, which prints
   ``Demoted`` and the number of mirrored images that it demoted.

#. Wait until the ``rbd-mirror`` daemon of ``site-b`` has replicated the
   demotion. Until then, a promotion without ``--force`` fails (see
   `Troubleshooting`_). For an image in ``snapshot`` mode, such as
   ``image1701``, the demotion is replicated when
   ``rbd --cluster site-b mirror image status rbd1701/image1701`` shows the
   state ``up+unknown`` and the description ``remote image demoted``.

#. On ``site-b``, promote the image to primary:

   .. warning:: Promotion can be forced with the ``--force`` option. Forced
      promotion is needed when the demotion cannot be propagated to the peer
      Ceph cluster (for example, because of a Ceph cluster failure or a
      communication outage). It results in a split-brain scenario between
      the two peers, and the image is no longer in sync until a resync is
      requested (see `Force Image Resync`_). Use ``--force`` only when the
      peer cluster cannot be reached.

   .. prompt:: bash #

      rbd --cluster site-b mirror image promote rbd1701/image1701

   The command prints ``Image promoted to primary``. To promote all
   non-primary images within the pool instead, run
   ``rbd --cluster site-b mirror pool promote rbd1701``, which prints
   ``Promoted`` and the number of mirrored images that it promoted.

.. tip:: Because the primary or non-primary status is per image, two clusters
   can split the I/O load and stage failover or failback.

Force Image Resync
------------------

If the ``rbd-mirror`` daemon detects a split-brain event, it does not attempt
to mirror the affected image until the split-brain is corrected. To resume
mirroring for the image, first demote the image determined to be out of date
(see `Image Promotion and Demotion`_), and then request a resync to the
primary image. Run the resync on the cluster that holds the out-of-date
image. The command takes the form
``rbd mirror image resync {pool-name}/{image-name}``.

#. On ``site-a``, where the out-of-date image was demoted, request a resync:

   .. warning:: A resync moves the local copy of the image to the trash, and
      the ``rbd-mirror`` daemon then copies the image again from the primary
      image. Every write made to the local copy that the primary image does
      not have is lost.

   .. prompt:: bash #

      rbd --cluster site-a mirror image resync rbd1701/image1701

   The command prints ``Flagged image for resync from primary``.

.. note:: The ``rbd`` command only flags the image as requiring a resync. The
   local cluster's ``rbd-mirror`` daemon process is responsible for performing
   the resync asynchronously.

.. note:: For snapshot-based mirroring, resync replicates the image contents
   only up to the most recent mirror-snapshot. Create a new mirror-snapshot on
   the primary image to sync the latest updates.

Disable Image Mirroring
-----------------------

Disable mirroring for a specific image in a pool in ``image`` mode. For an
image that uses journal-based mirroring, the command also disables the
journaling feature. The command takes the form
``rbd mirror image disable {pool-name}/{image-name}``.

#. Disable mirroring on the image on the cluster that holds the primary
   image, here ``site-b`` after `Image Promotion and Demotion`_:

   .. warning:: When mirroring is disabled on a primary image, or a primary
      image that is mirrored is removed, the ``rbd-mirror`` daemon of the peer
      cluster moves its non-primary copy of the image to the trash, and
      deletes it after ``rbd_mirroring_delete_delay`` seconds (``0`` by
      default). Check that the copy on the peer cluster is no longer needed
      before you run the command.

   .. prompt:: bash #

      rbd --cluster site-b mirror image disable rbd1701/image1701

   The command prints ``Mirroring disabled``.

Mirror Status
=============

The peer cluster replication status is stored for every primary mirrored
image. Retrieve it with the ``mirror image status`` and ``mirror pool status``
commands. `Verification`_ says what the output shows when mirroring works.

To request the mirror status of an image, run a command of the following
form:

.. prompt:: bash #

   rbd mirror image status {pool-name}/{image-name}

To request the mirror summary status of a pool, run a command of the
following form:

.. prompt:: bash #

   rbd mirror pool status {pool-name}

.. note:: Adding the ``--verbose`` option to the ``mirror pool status``
   command also outputs status details for every mirroring image in the pool.

Verification
============

- On a cluster that receives images, check the summary status of the pool:

  .. prompt:: bash #

     rbd --cluster site-b mirror pool status rbd1701

  The output starts with ``health: OK``, ``daemon health: OK`` and
  ``image health: OK``, then counts the images in each state. Image health is
  ``OK`` when every image is ``replaying`` or ``stopped``.

- On a cluster that receives images, check the status of one image:

  .. prompt:: bash #

     rbd --cluster site-b mirror image status rbd1701/image1702

  The ``state`` field shows ``up+replaying``, and the ``description`` field
  starts with ``replaying,``. On a cluster that holds the primary image and
  also runs an ``rbd-mirror`` daemon, the image shows ``up+stopped`` with the
  description ``local image is primary``.

Troubleshooting
===============

- **"daemon health: UNKNOWN" from "rbd mirror pool status".** No
  ``rbd-mirror`` daemon is registered with the cluster. This is expected on a
  cluster that only sends images. On a cluster that receives images, deploy
  and start the daemon (see `rbd-mirror Daemon`_).
- **"daemon health: ERROR" from "rbd mirror pool status".** An ``rbd-mirror``
  daemon is registered, but none reports status for this pool, or a daemon
  reports an error for the pool, for example
  ``unable to connect to remote cluster``.
  ``rbd mirror pool status rbd1701 --verbose`` lists each daemon with its
  callouts, such as ``not reporting status for pool``. Check that the daemon
  runs and that it can connect to both clusters (see `Prerequisites`_).
- **"image health: WARNING" from "rbd mirror pool status".** At least one
  image is in a state other than ``replaying`` or ``stopped``, for example
  ``syncing`` or ``starting_replay``. Run the command again with
  ``--verbose`` to see the state of each image.
- **"image health: ERROR" from "rbd mirror pool status".** At least one image
  is in the ``error`` state. Run ``rbd mirror image status`` on that image,
  and read its ``description`` field.
- **A "state" that starts with "down+" from "rbd mirror image status".** No
  running ``rbd-mirror`` daemon reports the status of the image. Check that
  the daemon of that cluster runs (see `rbd-mirror Daemon`_).
- **"up+error" with "split-brain detected" ("split-brain" with
  snapshot-based mirroring) from "rbd mirror image status".** Both copies of
  the image were written independently, for example after a forced promotion.
  Demote the out-of-date image and request a resync (see
  `Force Image Resync`_).
- **"remote image is not primary" from "rbd mirror image status".** The
  image on the peer cluster is not primary, and this cluster has no copy of
  it yet, or has a copy that was not replicated from it. Promote the image on
  the cluster that should hold the primary image (see
  `Image Promotion and Demotion`_).
- **"rbd: mirroring is not enabled on remote peer" from "rbd mirror pool peer
  bootstrap import".** Mirroring is not enabled on the pool on the cluster
  that created the token. Enable it there (see `Enable Mirroring`_), then
  import the token again.
- **"cannot enable mirroring: mirroring is not enabled on a pool" from "rbd
  mirror image enable".** Mirroring is disabled on the pool, or the pool is in
  ``init-only`` mode. Enable mirroring on the pool in ``image`` mode (see
  `Enable Mirroring`_). For an image in a namespace, the message ends in
  ``namespace``; enable mirroring on the namespace (see
  `Enable Namespace Mirroring`_).
- **"cannot enable mirroring: pool is not in image mirror mode" from "rbd
  mirror image enable".** The pool is in ``pool`` mode, which mirrors every
  image that has the journaling feature without this command (see
  `Enable Image Journaling Feature`_). To choose the mode of each image, set
  the pool to ``image`` mode with ``rbd mirror pool enable``.
- **"cannot disable mirroring in the current pool mirroring mode" from "rbd
  mirror image disable".** The pool is in ``pool`` mode. In that mode,
  disabling the journaling feature of the image
  (``rbd feature disable rbd1701/image1701 journaling``) also disables its
  mirroring, with the effect on the peer copy that the warning in
  `Disable Image Mirroring`_ describes.
- **"mirror peers still registered" from "rbd mirror pool disable".** The
  pool still has peers. Remove them (see `Remove Cluster Peer`_), then
  disable mirroring again.
- **"failed to disable mirror mode: there are still images with mirroring
  enabled" from "rbd mirror pool disable".** The pool is in ``image`` mode,
  and mirroring is still enabled on some of its images. Disable it on each of
  them (see `Disable Image Mirroring`_), then disable mirroring on the pool
  again.
- **"image is primary within a remote cluster or demotion is not propagated
  yet", then "rbd: error promoting image to primary", from "rbd mirror image
  promote".** The image on the peer cluster is still primary, or its
  demotion has not been replicated yet. If the image on the peer cluster is
  still primary, demote it. Wait until the demotion is replicated, then run
  the command again. Do not add ``--force`` while the peer cluster can be
  reached (see `Image Promotion and Demotion`_).
- **"image is primary, cannot resync to itself" from "rbd mirror image
  resync".** The image on this cluster is primary. Run the resync on the
  cluster that holds the out-of-date, demoted image (see
  `Force Image Resync`_).

Next Steps
==========

- Plan failover and failback for each mirrored image. See
  `Image Promotion and Demotion`_.
- Learn how mirroring uses the exclusive lock of an image. See
  :ref:`rbd-exclusive-locks`.

.. confval:: rbd_mirroring_max_mirroring_snapshots

Additional Resources
====================

- :doc:`rbd </man/8/rbd>`
- :doc:`rbd-mirror </man/8/rbd-mirror>`
- :ref:`rados_ops_adding_a_user`
- :ref:`rbd-config-ref`
