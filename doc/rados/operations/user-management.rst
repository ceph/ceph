.. _user-management:

============================================
 Managing Users, Capabilities, and Keyrings
============================================

.. meta::
   :description: Create, list, change, rotate, and delete CephX users, set their capabilities, manage keyrings with ceph-authtool, and look up capability syntax and profiles.
   :ceph-page-type: procedure

These tasks create :term:`CephX` users for :term:`Ceph Client` software, give
them capabilities, and manage their keys and keyrings with ``ceph auth`` and
``ceph-authtool``, so that clients can authenticate with the
:term:`Ceph Storage Cluster` and access its pools. They are for
administrators of a Ceph cluster. For capability syntax and profiles, see
`Authorization (Capabilities)`_.

Prerequisites
=============

- A running cluster with CephX authentication and authorization enabled, as
  they are by default. See :ref:`rados-cephx-config-ref`.
- A host with the ``ceph-common`` package, which supplies the ``ceph`` and
  ``ceph-authtool`` commands, and with copies of ``/etc/ceph/ceph.conf`` and
  of a :term:`keyring <Keyring>`. See :ref:`cephadm-client-setup`.
- A user whose :term:`Monitor <Ceph Monitor>` capabilities allow the ``auth``
  commands, as the capabilities of ``client.admin`` do: ``r`` and ``x`` to
  read users and keys, and ``rwx`` to add, change, or delete them.
- The commands on this page run as ``client.admin``, with the keyring
  ``/etc/ceph/ceph.client.admin.keyring``, unless you name another user. See
  `Command Line Usage`_.
- Commands that read or write ``/etc/ceph`` might need ``sudo``, to run as
  ``root``.

Managing Users
==============

Each user is named ``{TYPE}.{ID}``, where ``{TYPE}`` is ``client``, ``osd``,
``mon``, ``mds``, or ``mgr``, and ``{ID}`` is the user name or the ID of the
daemon. To save the output of a ``ceph auth`` command to a file, such as the
listing from ``ceph auth ls``, a keyring, or a key, add ``-o {filename}`` to
the command.

When you create or delete users, you might need to distribute keys to clients
so that they can be added to keyrings. See `Keyring Management`_.

Listing Users
-------------

To list the users in your cluster, run the following command:

.. prompt:: bash $

    ceph auth ls

Ceph lists all users in your cluster. For example, in a two-node cluster, the
output of ``ceph auth ls`` resembles the following (other entries omitted):

.. code-block:: none

    osd.0
        key: AQCvCbtToC6MDhAATtuT70Sl+DymPCfDSsyV4w==
        caps: [mgr] allow profile osd
        caps: [mon] allow profile osd
        caps: [osd] allow *
    osd.1
        key: AQC4CbtTCFJBChAAVq5spj0ff4eHZICxIOVZeA==
        caps: [mgr] allow profile osd
        caps: [mon] allow profile osd
        caps: [osd] allow *
    client.admin
        key: AQBHCbtT6APDHhAA5W00cBchwkQjh3dkKsyPjw==
        caps: [mds] allow *
        caps: [mgr] allow *
        caps: [mon] allow *
        caps: [osd] allow *
    client.bootstrap-mds
        key: AQBICbtTOK9uGBAAdbe5zcIGHZL3T/u2g6EBww==
        caps: [mon] allow profile bootstrap-mds
    client.bootstrap-osd
        key: AQBHCbtT4GxqORAADE5u7RkpCN/oo4e5W0uBtw==
        caps: [mon] allow profile bootstrap-osd

Each entry has a ``key:`` line and one or more ``caps:`` lines.

Getting a User
--------------

To retrieve a specific user, key, and capabilities, run a command of the
following form:

.. prompt:: bash $

   ceph auth get {TYPE.ID}

For example:

.. prompt:: bash $

   ceph auth get client.admin

The command prints the keyring of the user: a ``[client.admin]`` line, a
``key =`` line, and one line for each daemon type, in the form
``caps mon = "allow *"``. During a pending key rotation (see `Key rotation`_),
it also prints a ``pending key =`` line.

You can also run the following command:

.. prompt:: bash $

   ceph auth export {TYPE.ID}

The ``auth export`` command is identical to ``auth get``.

.. _add-a-user:
.. _rados_ops_adding_a_user:

Adding a User
-------------

Adding a user creates a user name (that is, ``TYPE.ID``), a secret key, and
any capabilities specified in the command that creates the user.

A user's key allows the user to authenticate with the Ceph Storage Cluster.
The user's capabilities authorize the user to read, write, or execute on Ceph
Monitors (``mon``), :term:`Ceph OSDs <Ceph OSD>` (``osd``),
:term:`Ceph Managers <Ceph Manager>` (``mgr``), or
:term:`Ceph Metadata Servers <Ceph Metadata Server>` (``mds``).

There are a few ways to add a user:

.. list-table::
   :header-rows: 1
   :widths: 22 43 35

   * - Command
     - What it does
     - If the user already exists
   * - ``ceph auth add``
     - The canonical way to add a user. It creates the user, generates a key,
       and adds the capabilities given. It reports
       ``added key for {TYPE.ID}``.
     - Does nothing if the capabilities given, and the key of a keyring given
       with ``-i``, match those of the user. Otherwise it fails. See
       `Troubleshooting`_.
   * - ``ceph auth get-or-create``
     - Often the most convenient way to create a user. It returns the user
       name (in brackets) and the key, in keyring format.
     - Returns the user name and the key in keyring format, provided that each
       capability given in the command matches the user's existing capability
       for that daemon type. Otherwise it fails (see `Troubleshooting`_). To
       change capabilities, use ``ceph auth caps``.
   * - ``ceph auth get-or-create-key``
     - Creates the user and returns its key and nothing else. This is useful
       for clients that need only the key (for example, libvirt).
     - Returns the key, provided that each capability given in the command
       matches the user's existing capability for that daemon type.

You can create a client user with no capabilities. A user with no
capabilities is useless beyond mere authentication, because the client cannot
retrieve the cluster map from the Monitor. However, you might create a user
with no capabilities and add capabilities later with the ``ceph auth caps``
command.

A typical user has at least read capabilities on the Ceph Monitors and read
and write capabilities on Ceph OSDs. A user's OSD permissions are often
restricted so that the user can access only one particular pool.

.. important:: Any user that has capabilities on OSDs will have access to ALL
   pools in the cluster unless that user's access has been restricted to a
   proper subset of the pools in the cluster.

Each of the following commands creates a client that has read access to the
Monitors and read and write access to the pool ``pool1701``:

- To add ``client.user1701`` with ``ceph auth add``:

  .. prompt:: bash $

     ceph auth add client.user1701 mon 'allow r' osd 'allow rw pool=pool1701'

  The command reports ``added key for client.user1701``.

- To add ``client.user1702`` and print its keyring:

  .. prompt:: bash $

     ceph auth get-or-create client.user1702 mon 'allow r' osd 'allow rw pool=pool1701'

  The command prints the keyring of ``client.user1702``: a
  ``[client.user1702]`` line and a ``key =`` line.

- To add ``client.user1703`` and save its keyring to ``user1703.keyring``:

  .. prompt:: bash $

     ceph auth get-or-create client.user1703 mon 'allow r' osd 'allow rw pool=pool1701' -o user1703.keyring

  The command prints nothing and writes the file.

- To add ``client.user1704`` and save only its key to ``user1704.key``:

  .. prompt:: bash $

     ceph auth get-or-create-key client.user1704 mon 'allow r' osd 'allow rw pool=pool1701' -o user1704.key

  The command prints nothing and writes the file.

.. _modify-user-capabilities:

Modifying User Capabilities
---------------------------

The ``ceph auth caps`` command allows you to specify a user and change that
user's capabilities. To view the current capabilities, run
``ceph auth get {TYPE.ID}``.

.. important:: ``ceph auth caps`` replaces all of a user's capabilities. If you
   run ``ceph auth caps client.admin mgr 'allow *'``, ``client.admin`` keeps
   only its ``mgr`` capability. To repair this, authenticate with the
   Monitor's own key. On the cephadm host that runs ``mon.<id>``, first run
   ``cephadm shell --name mon.<id>``, which mounts the Monitor's data
   directory at the path used below. Then run the following command:

   .. prompt:: bash #

      ceph -n mon. --keyring /var/lib/ceph/mon/ceph-<id>/keyring auth caps client.admin mds 'allow *' osd 'allow *' mon 'allow *' mgr 'allow *'

To add capabilities, run a command of the following form, and be sure to
specify the existing capabilities as well:

.. prompt:: bash $

   ceph auth caps {TYPE.ID} {daemon} 'allow [r|w|x|*|...] [pool={pool-name}] [namespace={namespace-name}]' [{daemon} 'allow [r|w|x|*|...] [pool={pool-name}] [namespace={namespace-name}]']

For example, first read the current capabilities of ``client.user1701``:

.. prompt:: bash $

   ceph auth get client.user1701

Then set the new capabilities. Each of the following commands sets the
capabilities of one existing user:

.. prompt:: bash $

   ceph auth caps client.user1701 mon 'allow r' osd 'allow rw pool=pool1701'
   ceph auth caps client.user1702 mon 'allow rw' osd 'allow rwx pool=pool1701'
   ceph auth caps client.user1705 mon 'allow *' osd 'allow *'

Each ``ceph auth caps`` command prints the keyring of its user with the new
capabilities, for example a ``[client.user1701]`` line, a ``key =`` line, and
the ``caps`` lines, and reports ``updated caps for client.user1701``.

For additional details on capabilities, see `Authorization (Capabilities)`_.

Deleting a User
---------------

To delete a user, run a command of the following form:

.. warning:: ``ceph auth rm`` deletes the user, its key, and its capabilities
   from the cluster. To keep a copy, first save the keyring of the user with
   ``ceph auth get {TYPE.ID} -o {filename}``.

.. prompt:: bash $

   ceph auth rm {TYPE}.{ID}

The command prints nothing. It also succeeds when no user has that name.

Printing a User's Key
---------------------

To print a user's authentication key to standard output, run a command of
the following form:

.. prompt:: bash $

   ceph auth print-key {TYPE}.{ID}

The command prints only the key.

Client software such as libvirt needs only the user's key. For a CephFS kernel
mount, pass the user ID without the ``client.`` prefix. The ``secret`` option
shows the key in the process list; the ``secretfile`` option avoids that. See
:ref:`cephfs_mount_using_kernel_driver`. For example, for a user that has
CephFS capabilities (see :doc:`/cephfs/client-auth`):

.. prompt:: bash #

   mount -t ceph host1701:/ mountpoint -o name=user1707,secret=`ceph auth print-key client.user1707`

Importing a User
----------------

To import one or more users, use ``ceph auth import`` and specify a keyring.

.. warning:: ``ceph auth import`` adds the users in the keyring that do not
   exist yet, and replaces the keys and capabilities of existing users with
   those in the keyring.

Run a command of the following form:

.. prompt:: bash $

   ceph auth import -i /path/to/keyring

For example:

.. prompt:: bash $

   sudo ceph auth import -i /etc/ceph/ceph.keyring

The command prints nothing on success.

Keyring Management
==================

When you access Ceph through a Ceph client, the Ceph client looks for a local
keyring. Ceph presets the ``keyring`` setting with four keyring names by
default. For this reason, you do not have to set the keyring names in your
Ceph configuration file unless you want to override these defaults (which is
not recommended). The four default keyring names are as follows:

- ``/etc/ceph/$cluster.$name.keyring``
- ``/etc/ceph/$cluster.keyring``
- ``/etc/ceph/keyring``
- ``/etc/ceph/keyring.bin``

The ``$cluster`` metavariable found in the first two default keyring names
above is your Ceph cluster name as defined by the name of the Ceph
configuration file: for example, if the Ceph configuration file is named
``ceph.conf``, then your Ceph cluster name is ``ceph`` and the second name
above would be ``ceph.keyring``. The ``$name`` metavariable is the user type
and user ID: for example, given the user ``client.admin``, the first name
above would be ``ceph.client.admin.keyring``.

After you create a user (for example, ``client.user1704``), you must get the
key and add it to a keyring on a Ceph client so that the user can access the
Ceph Storage Cluster. Ceph provides the ``ceph-authtool`` utility to manage
keyrings on a Ceph client.

Creating a Keyring
------------------

Ceph clients access keyrings in order to look up a user name and retrieve the
user's key.

The ``ceph-authtool`` utility allows you to create a keyring. To create an
empty keyring, use ``--create-keyring`` or ``-C``.

.. warning:: ``ceph-authtool -C`` (``--create-keyring``) creates a new keyring
   and overwrites any existing file at that path, with every key in it.

For example:

.. prompt:: bash $

   ceph-authtool --create-keyring /path/to/keyring

The command prints ``creating /path/to/keyring``.

For a keyring with multiple users, we recommend naming the file after the
cluster (``$cluster.keyring``) and saving it in the ``/etc/ceph`` directory.
The default ``keyring`` setting then finds the file, and you do not need to
name it in the local copy of your Ceph configuration file. For example, to
create ``ceph.keyring``, run the following command:

.. prompt:: bash $

   sudo ceph-authtool -C /etc/ceph/ceph.keyring

The command prints ``creating /etc/ceph/ceph.keyring``.

When creating a keyring with a single user, we recommend using the cluster
name, the user type, and the user name, and saving the keyring in the
``/etc/ceph`` directory. For example, we recommend that the ``client.admin``
user use ``ceph.client.admin.keyring``.

To create a keyring in ``/etc/ceph``, you must do so as ``root``. This means
that the file will have ``rw`` permissions for the ``root`` user only, which
is appropriate when the keyring contains administrator keys. However, if you
intend to use the keyring for a particular user or group of users, be sure to
use ``chown`` or ``chmod`` to establish appropriate keyring ownership and
access.

.. _add-a-user-to-a-keyring:

Adding a User to a Keyring
--------------------------

After you :ref:`Add a user<rados_ops_adding_a_user>` to the Ceph Storage
Cluster, you can save the user, its key, and its capabilities to a keyring
with the command in `Getting a User`_. To keep one user per keyring, add the
``-o`` option, which saves the output in the keyring file format. For
example, to create a keyring for the ``client.admin`` user, run the following
command:

.. prompt:: bash $

   sudo ceph auth get client.admin -o /etc/ceph/ceph.client.admin.keyring

The command prints nothing and writes the file. If the file did not exist,
it gets the permissions that the umask allows, often ``0644``, so every user
on the host can read the key. To make the keyring readable only by ``root``,
run the following command:

.. prompt:: bash $

   sudo chmod 600 /etc/ceph/ceph.client.admin.keyring

If you want to import users to a keyring, you can use ``ceph-authtool`` to
specify the destination keyring and the source keyring. For example:

.. prompt:: bash $

   sudo ceph-authtool /etc/ceph/ceph.keyring --import-keyring /etc/ceph/ceph.client.admin.keyring

The command prints the following line:

.. code-block:: none

   importing contents of /etc/ceph/ceph.client.admin.keyring into /etc/ceph/ceph.keyring

Creating a User
---------------

Ceph provides the `Adding a User`_ function to create a user directly in the
Ceph Storage Cluster. However, you can also create a user, keys, and
capabilities directly on a Ceph client keyring, and then import the user to
the Ceph Storage Cluster. For example:

.. prompt:: bash $

   sudo ceph-authtool -n client.user1706 --gen-key --cap osd 'allow rwx' --cap mon 'allow rwx' /etc/ceph/ceph.keyring

The command prints nothing on success.

For additional details on capabilities, see `Authorization (Capabilities)`_.

You can also create a keyring and add a new user to the keyring
simultaneously.

.. warning:: ``-C`` overwrites ``/etc/ceph/ceph.keyring``, including the keys
   already added to it, such as the key of ``client.admin``. Use it only to
   create a new file.

For example:

.. prompt:: bash $

   sudo ceph-authtool -C /etc/ceph/ceph.keyring -n client.user1706 --cap osd 'allow rwx' --cap mon 'allow rwx' --gen-key

The command prints ``creating /etc/ceph/ceph.keyring``.

In the above examples, the new user ``client.user1706`` has been added only
to the keyring. The new user has not been added to the Ceph Storage Cluster.

To add the new user ``client.user1706`` to the Ceph Storage Cluster, run the
following command:

.. prompt:: bash $

   sudo ceph auth add client.user1706 -i /etc/ceph/ceph.keyring

The command reports ``added key for client.user1706``.

Modifying a User
----------------

To modify the capabilities of a user record in a keyring, specify the keyring
and the user, followed by the capabilities. For example:

.. prompt:: bash $

   sudo ceph-authtool /etc/ceph/ceph.keyring -n client.user1706 --cap osd 'allow rwx' --cap mon 'allow rwx'

The command prints nothing on success.

To update the user in the Ceph Storage Cluster, you must update the user
entry in the Ceph Storage Cluster from the user in the keyring. To do so, run
the following command:

.. prompt:: bash $

   sudo ceph auth import -i /etc/ceph/ceph.keyring

The command prints nothing on success. For details on updating a Ceph Storage
Cluster user from a keyring, see `Importing a User`_.

You can also :ref:`Modify user capabilities<modify-user-capabilities>`
directly in the cluster, store the results to a keyring file, and then import
the keyring into your ``ceph.keyring`` file.


Key Rotation
------------

Rotating a key avoids the need to delete and recreate the entity when its key
is compromised, lost, or scheduled for rotation. Two commands rotate a key:

.. list-table::
   :header-rows: 1
   :widths: 22 48 30

   * - Command
     - Keys accepted
     - If you run it again
   * - ``auth rotate``
     - Only the new key, at once. A client that loses the Monitor's reply
       cannot authenticate with the old key and retry. Any
       :ref:`pending key <auth-pending-key>` is discarded.
     - It generates another new key.
   * - ``auth rotate-pending``
     - The old key and the new key, until the new key is first used to
       authenticate or the rotation is committed.
     - It returns the same pending key, so automation can retry safely.

For the output of ``auth rotate`` and the health warning for a pending key
left uncommitted, see :ref:`auth_rotate`. For key types, and for rotating the
keys of daemons, see :ref:`cephx-upgrade`.

To rotate the secret for an entity at once, use:

.. prompt:: bash #

    ceph auth rotate <entity>

The command prints the keyring of the entity with the new key: a
``[<entity>]`` line, a ``key =`` line, and the ``caps`` lines.

.. note:: Squid 19.2.7, Tentacle 20.2.5, Umbrella 21.2.0, and earlier
   releases do not have ``auth rotate-pending`` or the health warning for an
   uncommitted pending key, and their ``auth rotate`` keeps any pending key.
   In those releases, ``auth get-or-create-pending`` stores a pending key and
   returns the same one when you run it again.

Automation that might need to retry a rotation (for example, if it fails
partway through applying the new key and rotates again) should use
``auth rotate-pending`` instead:

.. prompt:: bash #

    ceph auth rotate-pending <entity>

.. _auth-pending-key:

``auth rotate-pending`` stores the new key as a ``pending_key`` and prints a
``[<entity>]`` line, a ``key =`` line with the current key, and a
``pending key =`` line with the new key. ``auth get-or-create-pending``
prints the same.

To commit the rotation and invalidate the old key, run the following command,
which prints nothing, or ``no pending key`` if there is no pending key:

.. prompt:: bash #

    ceph auth commit-pending <entity>

To cancel the rotation and discard the pending key, run the following command,
which prints nothing:

.. prompt:: bash #

    ceph auth clear-pending <entity>

To generate a pending key without using ``auth rotate-pending``:

.. prompt:: bash #

    ceph auth get-or-create-pending <entity>

Command Line Usage
==================

Ceph supports the following usage for user name and secret:

``--id`` | ``--user``

:Description: The ``--id`` and ``--user`` options take only the ID (for
              example, ``admin`` or ``user1701``), and Ceph adds the type
              ``client``. For example, to specify the user
              ``client.user1701``, run either of the following commands:

              .. prompt:: bash $

                 ceph --id user1701 --keyring /path/to/keyring health
                 ceph --user user1701 --keyring /path/to/keyring health


``--name`` | ``-n``

:Description: The ``--name`` and ``-n`` options take the fully qualified user
              name. You are required to specify the user type (typically
              ``client``) with the user ID. We recommend this form wherever
              possible. For example:

              .. prompt:: bash $

                 ceph --name client.user1701 --keyring /path/to/keyring health
                 ceph -n client.user1701 --keyring /path/to/keyring health


``--keyring``

:Description: The path to the keyring that contains one or more user names and
              secrets. To give a key without a keyring, use the ``--keyfile``
              option, which names a file that holds only the key. You can
              retrieve a keyring with ``ceph auth get-or-create`` and store it
              locally. This is a preferred approach, because you can switch
              user names without switching the keyring path. For example:

              .. prompt:: bash $

                 sudo rbd map --id user1701 --keyring /path/to/keyring rbd1701/image1701

When Ceph runs with authentication and authorization enabled, you must
specify a user name and a keyring that contains the secret key of the
specified user, usually on the command line. If you do not specify a user
name, Ceph uses ``client.admin`` as the default user name. If you do not
specify a keyring, Ceph looks for a keyring through the ``keyring`` setting
in the Ceph configuration (see `Keyring Management`_). For example, if you
run the ``ceph health`` command without specifying a user or a keyring:

.. prompt:: bash $

   ceph health

Ceph assumes that the keyring is in ``/etc/ceph/ceph.client.admin.keyring``
and interprets the command like this:

.. prompt:: bash $

   ceph -n client.admin --keyring=/etc/ceph/ceph.client.admin.keyring health

To avoid typing the user name and secret in every command, you can set them
in the ``CEPH_ARGS`` environment variable instead.

Background
==========

No matter what type of Ceph client is used (for example: Block Device, Object
Storage, Filesystem, native API), Ceph stores all data as RADOS objects within
:ref:`rados_pools`. CephX users must have access to a given pool in order to
read and write data, and they need Monitor and Manager capabilities in order
to issue Ceph's administrative commands: ``r`` for commands that read cluster
state, ``rw`` for commands that change it, and ``x`` in addition for ``auth``
commands. A ``ceph tell`` command sent to a Monitor needs ``rwx``, even if it
only reads state.

.. _rados-ops-user:

User
----

A user is either an individual or a system actor (for example, an
application) that uses Ceph clients to interact with the Ceph Storage Cluster
daemons:

.. ditaa::
            +-----+
            | {o} |
            |     |
            +--+--+       /---------\               /---------\
               |          |  Ceph   |               |  Ceph   |
            ---+---*----->|         |<------------->|         |
               |     uses | Clients |               | Servers |
               |          \---------/               \---------/
            /--+--\
            |     |
            |     |
             actor


Creating users allows you to control who (or what) can access your Ceph
Storage Cluster, its pools, and the data within those pools.

Ceph has the concept of a ``type`` of user. For purposes of user management,
the type is usually ``client``. Ceph identifies users in a
"period-delimited form" that consists of the user type and the user ID: for
example, ``TYPE.ID``, ``client.admin``, or ``client.user1701``. The reason for
user typing is that the CephX protocol is used not only by clients but also
non-clients, such as Ceph Monitors, OSDs, and Metadata Servers.

.. note:: A Ceph Storage Cluster user is not the same as a Ceph Object Storage
   user or a Ceph File System user. The Ceph Object Gateway uses a Ceph Storage
   Cluster user to communicate between the gateway daemon and the storage
   cluster, but the Ceph Object Gateway has its own user-management
   functionality for end users. The Ceph File System uses POSIX semantics, and
   the user space associated with the Ceph File System is not the same as the
   user space associated with a Ceph Storage Cluster user.

Authorization (Capabilities)
----------------------------

Ceph uses the term "capabilities" (caps) to describe the permissions granted to
an authenticated user to exercise the functionality of the monitors, OSDs, and
metadata servers. Capabilities can also restrict access to data within a pool,
a namespace within a pool, or a set of pools based on their application tags.
A Ceph administrative user specifies the capabilities of a user when creating
or updating that user.

Capability syntax follows this form::

    {daemon-type} '{cap-spec}[, {cap-spec} ...]'

- **Monitor Caps:** Monitor capabilities include ``r``, ``w``, ``x`` access
  settings, and can be applied in aggregate from pre-defined profiles with
  ``profile {name}``. For example::

    mon 'allow {access-spec} [network {network/prefix}]'

    mon 'profile {name}'

  Each command is checked against its own access requirement. Two commands
  that begin alike can differ: ``osd info`` requires ``r`` access to the
  ``osd`` service, while ``osd in`` requires ``rw``.

  The ``{access-spec}`` syntax is as follows: ::

        * | all | [r][w][x]

  The optional ``{network/prefix}`` is a standard network name and prefix
  length in CIDR notation (for example, ``10.3.0.0/16``). If
  ``{network/prefix}`` is present, the Monitor capability can be used only by
  clients that connect from the specified network.

- **OSD Caps:** OSD capabilities include ``r``, ``w``, ``x``, and
  ``class-read`` and ``class-write`` access settings. OSD capabilities can be
  applied in aggregate from pre-defined profiles with ``profile {name}``. In
  addition, OSD capabilities allow for pool and namespace settings. ::

    osd 'allow {access-spec} [{match-spec}] [network {network/prefix}]'

    osd 'profile {name} [pool={pool-name}] [namespace={namespace-name}] [network {network/prefix}]'

  There are two alternative forms of the ``{access-spec}`` syntax: ::

        * | all | [r][w][x] [class-read] [class-write]

        class {class name} [{method name}]

  There are four alternative forms of the optional ``{match-spec}`` syntax::

        pool={pool-name} [namespace={namespace-name}] [object_prefix {prefix}]

        [pool={pool-name}] namespace={namespace-name} [object_prefix {prefix}]

        [pool={pool-name}] [namespace={namespace-name}] object_prefix {prefix}

        [namespace={namespace-name}] tag {application} {key}={value}

  The optional ``{network/prefix}`` is a standard network name and prefix
  length in CIDR notation (for example, ``10.3.0.0/16``). If
  ``{network/prefix}`` is present, the OSD capability can be used only by
  clients that connect from the specified network.

- **Manager Caps:** Manager (``ceph-mgr``) capabilities include ``r``, ``w``,
  ``x`` access settings, and can be applied in aggregate from pre-defined
  profiles with ``profile {name}``. For example::

    mgr 'allow {access-spec} [network {network/prefix}]'

    mgr 'profile {name} [{key1} {match-type} {value1} ...] [network {network/prefix}]'

  Manager capabilities can also be specified for specific commands, for all
  commands exported by a built-in Manager service, or for all commands
  exported by a specific add-on module. For example::

        mgr 'allow command "{command-prefix}" [with {key1} {match-type} {value1} ...] [network {network/prefix}]'

        mgr 'allow service {service-name} {access-spec} [network {network/prefix}]'

        mgr 'allow module {module-name} [with {key1} {match-type} {value1} ...] {access-spec} [network {network/prefix}]'

  A client can also send a Manager command to a Monitor, which forwards it to
  the active Manager. The Monitor checks such a command against the user's
  Monitor capability. For the commands of the Manager's modules, and for the
  Manager's ``config show`` and ``device`` commands, the user's Manager
  capability must allow the command as well. This second check is skipped when
  the Monitor capability is ``allow *`` or ``profile mgr``, or when it names
  the ``mgr`` service or the command. A Manager capability that is limited to
  one module does not satisfy the second check, because the Monitor does not
  know which module serves a command. The Manager's ``pg``, ``osd`` and
  ``service`` commands sent to a Monitor are checked against the Monitor
  capability only.

  The ``{access-spec}`` syntax is as follows: ::

        * | all | [r][w][x]

  The ``{service-name}`` is one of the following: ::

        mgr | osd | pg | py | service

  ``py`` covers the commands of all Manager modules.

  The ``{match-type}`` is one of the following: ::

        = | prefix | regex

- **Metadata Server Caps:** For administrators, use ``allow *``. For all other
  users (for example, CephFS clients), consult :doc:`/cephfs/client-auth`.

.. note:: The Ceph Object Gateway daemon (``radosgw``) is a client of the
   Ceph Storage Cluster. For this reason, it is not represented as a Ceph
   Storage Cluster daemon type.

The following access capabilities can be granted:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Specifier
     - Grants
   * - ``allow``
     - Precedes access settings for a daemon. Implies ``rw`` for MDS only.
   * - ``r``
     - Gives the user read access. Required with Monitors to retrieve the
       CRUSH map.
   * - ``w``
     - Gives the user write access to objects.
   * - ``x``
     - Gives the user the capability to call class methods (that is, both
       read and write) and to conduct ``auth`` operations on Monitors.
   * - ``class-read``
     - Gives the user the capability to call class read methods. Subset of
       ``x``.
   * - ``class-write``
     - Gives the user the capability to call class write methods. Subset of
       ``x``.
   * - ``*``, ``all``
     - Gives the user read, write, and execute permissions for a particular
       daemon/pool, as well as the ability to execute admin commands.

The following capability profiles are valid:

.. list-table::
   :header-rows: 1
   :widths: 30 20 50

   * - Profile
     - Applies to
     - Grants
   * - ``profile mon``
     - Monitor only
     - Gives a user all permissions on the ``mon`` and ``log`` services.
   * - ``profile mgr``
     - Monitor only
     - Gives a user the Monitor permissions that a Manager daemon needs.
   * - ``profile osd``
     - Monitor only
     - Gives a user permissions to connect as an OSD to other OSDs or
       Monitors. Conferred on OSDs in order to enable OSDs to handle
       replication heartbeat traffic and status reporting. The Manager
       accepts ``profile osd`` but grants nothing with it.
   * - ``profile mds``
     - Monitor only
     - Gives a user permissions to connect as an MDS to other MDSs or
       Monitors. The Manager accepts ``profile mds`` but grants nothing
       with it.
   * - ``profile rgw``
     - Monitor and OSD
     - Gives a user permissions to connect as a Ceph Object Gateway.
       Conferred on RGWs in order to enable them to create and tune
       their pools, read maps and pool stats, and read ``config-key``
       keys under the ``rgw/`` prefix. OSD access is limited to pools
       tagged with the ``rgw`` application. The Manager accepts
       ``profile rgw`` but grants nothing with it. Squid 19.2.7,
       Tentacle 20.2.5, Umbrella 21.2.0, and earlier releases do not
       have this profile.
   * - ``profile bootstrap-osd``
     - Monitor only
     - Gives a user permissions to bootstrap an OSD. Conferred on deployment
       tools such as ``ceph-volume`` and ``cephadm`` so that they have
       permissions to add keys when bootstrapping an OSD.
   * - ``profile bootstrap-mds``
     - Monitor only
     - Gives a user permissions to bootstrap a metadata server. Conferred on
       deployment tools such as ``cephadm`` so that they have permissions to
       add keys when bootstrapping a metadata server.
   * - ``profile bootstrap-rbd``
     - Monitor only
     - Gives a user permissions to bootstrap an RBD user. Conferred on
       deployment tools such as ``cephadm`` so that they have permissions to
       add keys when bootstrapping an RBD user.
   * - ``profile bootstrap-rbd-mirror``
     - Monitor only
     - Gives a user permissions to bootstrap an ``rbd-mirror`` daemon user.
       Conferred on deployment tools such as ``cephadm`` so that they have
       permissions to add keys when bootstrapping an ``rbd-mirror`` daemon.
   * - ``profile bootstrap-mgr``
     - Monitor only
     - Gives a user permissions to bootstrap a Manager.
   * - ``profile bootstrap-rgw``
     - Monitor only
     - Gives a user permissions to bootstrap a Ceph Object Gateway.
   * - ``profile rbd``
     - Manager, Monitor, and OSD
     - Gives a user permissions to manipulate RBD images. When used as a
       Monitor cap, it provides the user with the minimal privileges required
       by an RBD client application; such privileges include the ability to
       blocklist other client users. When used as an OSD cap, it provides an
       RBD client application with read-write access to the specified pool.
       The Manager cap supports optional ``pool`` and ``namespace`` keyword
       arguments.
   * - ``profile rbd-mirror``
     - Monitor only
     - Gives a user permissions to manipulate RBD images and retrieve RBD
       mirroring config-key secrets. It provides the minimal privileges
       required for the user to manipulate the ``rbd-mirror`` daemon.
   * - ``profile rbd-mirror-peer``
     - Monitor only
     - Gives a user the Monitor permissions of ``profile rbd``, read access
       to ``config-key`` keys directly under ``rbd/mirror/``, and write
       access to keys under ``rbd/mirror/peer/``.
   * - ``profile rbd-read-only``
     - Manager and OSD
     - Gives a user read-only permissions to RBD images. The Manager cap
       supports optional ``pool`` and ``namespace`` keyword arguments.
   * - ``profile simple-rados-client``
     - Monitor only
     - Gives a user read-only permissions for Monitor, OSD, and PG data.
       Intended for use by direct librados client applications.
   * - ``profile simple-rados-client-with-blocklist``
     - Monitor only
     - Gives a user read-only permissions for Monitor, OSD, and PG data.
       Intended for use by direct librados client applications. Also
       includes permissions to add blocklist entries to build
       high-availability (HA) applications.
   * - ``profile fs-client``
     - Monitor only
     - Gives a user read-only permissions for Monitor, OSD, PG, and MDS data.
       Intended for CephFS clients.
   * - ``profile cephfs-mirror``
     - Monitor only
     - Gives a user read-only access to Monitor, MDS, OSD, and PG data, and
       read access to ``config-key`` keys under ``cephfs/mirror/peer/``.
       Intended for the ``cephfs-mirror`` daemon.
   * - ``profile role-definer``
     - Monitor and Auth
     - Gives a user **all** permissions for the auth subsystem, read-only
       access to Monitors, and nothing else. Useful for automation tools.
       See the warning below this table.
   * - ``profile crash``
     - Monitor and Manager
     - Gives a user read-only access to Monitors. Used in conjunction with
       the Manager ``crash`` module to upload daemon crash dumps into Monitor
       storage for later analysis.
   * - ``profile read-only``
     - Manager, Monitor, and OSD
     - Gives a user read access to the daemon type it is granted on.
   * - ``profile read-write``
     - Manager, Monitor, and OSD
     - Gives a user read and write access, without execute, to the daemon
       type it is granted on.

.. warning:: ``profile role-definer`` gives a user **all** permissions for the
   auth subsystem. Do not assign this profile unless you really, **really**
   know what you're doing, as the security ramifications are substantial and
   pervasive.

Pool
----

A pool is a logical partition where users store data.
In Ceph deployments, it is common to create a pool as a logical partition for
similar types of data. For example, when deploying Ceph as a back end for
OpenStack, a typical deployment would have pools for volumes, images, backups
and virtual machines, and such users as ``client.glance`` and ``client.cinder``.

Application Tags
----------------

Access can be restricted to specific pools as defined by their application
metadata. The ``*`` wildcard can be used for the ``key`` argument, the
``value`` argument, or both. The ``all`` tag is a synonym for ``*``.

Namespace
---------

Objects within a pool can be associated to a namespace: that is, to a logical
group of objects within the pool. A user's access to a pool can be associated
with a namespace so that reads and writes by the user can take place only
within the namespace. Objects written to a namespace within the pool can be
accessed only by users who have access to the namespace.

.. note:: Namespaces are primarily useful for applications written on top of
   ``librados``. In such situations, the logical grouping provided by
   namespaces can obviate the need to create different pools. The Ceph Object
   Gateway uses namespaces for various metadata objects (see
   :ref:`radosgw-pool-namespaces`).

For separating the data sets of different authorized users, namespaces are
less computationally expensive than pools. For example, the PG autoscaler
aims for a fixed number of PG replicas on each OSD, counting all pools together
(``mon_target_pg_per_osd``). The PGs of every pool count against that number,
so each additional pool leaves fewer PGs for the others. By contrast, writing
an object to a namespace simply associates the namespace to the object name
without incurring the computational overhead of a separate pool. Instead of
creating a separate pool for a user or set of users, you can use a namespace.

.. note::

   Namespaces are a RADOS feature. ``librados`` applications, RBD
   (``rbd namespace create``), CephFS file layouts (``pool_namespace``), and
   the Ceph Object Gateway all use them.

Access can be restricted to specific RADOS namespaces by use of the
``namespace`` capability. Limited globbing of namespaces (that is, use of
wildcards (``*``)) is supported: if the last character of the specified
namespace is ``*``, then access is granted to any namespace starting with the
provided argument.

Limitations
===========

The CephX protocol authenticates Ceph clients and servers to each other. It
is not intended to handle authentication of human users or application
programs that are run on their behalf. If your access control needs require
that kind of authentication, you will need to have some other mechanism,
which is likely to be specific to the front end that is used to access the
Ceph object store. This other mechanism would ensure that only acceptable
users and programs are able to run on the machine that Ceph permits to access
its object store.

The keys used to authenticate Ceph clients and servers are typically stored in
a plain text file on a trusted host. Appropriate permissions must be set on
the plain text file.

.. important:: Storing keys in plaintext files has security shortcomings, but
   they are difficult to avoid, given the basic authentication methods Ceph
   uses in the background. Anyone setting up Ceph systems should be aware of
   these shortcomings.

In particular, user machines, especially portable machines, should not
be configured to interact directly with Ceph, since that mode of use would
require the storage of a plaintext authentication key on an insecure machine.
Anyone who stole that machine or obtained access to it could
obtain a key that allows them to authenticate their own machines to Ceph.

Instead of permitting potentially insecure machines to access a Ceph object
store directly, you should require users to sign in to a trusted machine in
your environment, using a method that provides sufficient security for your
purposes. That trusted machine will store the plaintext Ceph keys for the
human users.

Messages in transit are encrypted only on msgr2 connections that use *secure*
mode; see :ref:`msgr2`. By default, Ceph daemons and user-space clients prefer
*secure* mode on connections to the Monitors and *crc* mode on other
connections. On a *crc* connection, an eavesdropper on the network can read
all traffic after authentication.

Ceph can also encrypt stored data: OSDs can run on encrypted devices (see
:doc:`OSD encryption </ceph-volume/lvm/encryption>`), the Ceph Object Gateway
provides server-side encryption (see
:doc:`Object Gateway encryption </radosgw/encryption>`), and RBD can encrypt
images (see :doc:`/rbd/rbd-encryption`). Anyone storing sensitive data in Ceph
should consider these options or encrypting their data before providing it to
the Ceph system.

Verification
============

- Read a user that you added:

  .. prompt:: bash $

     ceph auth get client.user1701

  The output has a ``[client.user1701]`` line, a ``key =`` line, and the
  lines ``caps mon = "allow r"`` and ``caps osd = "allow rw pool=pool1701"``,
  or the capabilities that you gave.

- Run a command as a user whose keyring you saved. In the directory where you
  saved ``user1703.keyring``, run the following command:

  .. prompt:: bash $

     ceph --id user1703 --keyring user1703.keyring health

  The command prints the cluster health, such as ``HEALTH_OK``: the key
  authenticates, and ``mon 'allow r'`` is enough for this command.

- During a pending key rotation, read the entity:

  .. prompt:: bash $

     ceph auth get <entity>

  The output has a ``pending key =`` line until the rotation is committed or
  the new key is first used to authenticate.

- After you delete a user, read it again:

  .. prompt:: bash $

     ceph auth get client.user1701

  The command prints
  ``Error ENOENT: failed to find client.user1701 in keyring``.

Troubleshooting
===============

- **"[errno 13] RADOS permission denied (error connecting to the cluster)".**
  The Monitors did not accept the key. The user exists only in a keyring file
  (add it with ``ceph auth add {TYPE.ID} -i {keyring}``), its key was rotated
  (save the current keyring with ``ceph auth get {TYPE.ID} -o {filename}``),
  or the user name is wrong. If the output also has "NOTE: no keyring found;
  disabled cephx authentication", no readable keyring was found: give
  ``--keyring``, or run the command with ``sudo``.
- **"Error EACCES: access denied", or "Error EACCES: problem getting command
  descriptions from mon.host1701" from "ceph tell" to a Monitor.** The user
  lacks the Monitor capability for the command: ``r`` to read, ``rw`` to
  change, ``x`` as well for ``auth`` commands, and ``rwx`` for ``ceph tell``
  to a Monitor. As an administrator,
  read the capabilities of the user with ``ceph auth get`` and change them
  with ``ceph auth caps``, giving every capability again.
- **"Error EACCES: access denied: does your client key have mgr caps? See
  http://docs.ceph.com/en/latest/mgr/administrator/#client-authentication".**
  The user has no Manager capability for the command. Add one with
  ``ceph auth caps``, giving every capability again.
- **"Error EINVAL: key for client.user1701 exists but cap mon does not match"
  from "ceph auth get-or-create" or "ceph auth get-or-create-key", or "Error
  EINVAL: entity client.user1701 exists but cap mon does not match", "Error
  EINVAL: entity client.user1701 exists but caps do not match" or "Error
  EEXIST: entity client.user1701 exists but key does not match" from "ceph
  auth add".** A user with that name exists with other capabilities or
  another key. Choose another name, or change the capabilities of the user
  with ``ceph auth caps``.
- **"Error ENOENT: failed to find client.user1701 in keyring" from "ceph auth
  get", "Error ENOENT: couldn't find entry client.user1701" from "ceph auth
  caps", "Error ENOENT: don't have client.user1701" from "ceph auth
  print-key", "Error ENOENT: entity does not exist" from "ceph auth rotate",
  or "Error ENOENT: entity client.user1701 does not exist" from the
  pending-key commands.** No user has that name. Check the name with
  ``ceph auth ls``, or add the user (see `Adding a User`_).
- **"Error EINVAL: invalid entity_auth user1701" or "Error EINVAL: bad entity
  name".** The name lacks its type. Give the full ``{TYPE}.{ID}``, such as
  ``client.user1701``.
- **"Error EINVAL: auth import: no caps supplied" from "ceph auth import".** A
  user in the keyring has no ``caps`` lines, as in a keyring saved from
  ``ceph auth get-or-create``. Save the keyring with
  ``ceph auth get {TYPE.ID} -o {filename}``, or add capabilities with
  ``ceph-authtool --cap``.
- **"can't find existing key for client.user1706 and neither gen-key nor
  add-key specified" from "ceph-authtool --cap".** The user is not in that
  keyring file. Add ``--gen-key``, or add the user to the keyring first (see
  `Creating a User`_).
- **"can't open /etc/ceph/ceph.keyring:", followed by the reason, from
  "ceph-authtool".** The keyring file does not exist or cannot be read.
  Create it with ``-C`` (read the warning in `Creating a Keyring`_ first), or
  run the command with ``sudo``.

Next Steps
==========

- Copy the keyring and ``ceph.conf`` to a client host. See
  :ref:`cephadm-client-setup`.
- Give a CephFS client access to a file system. See
  :doc:`/cephfs/client-auth`.
- Create a user for block devices. See :doc:`/rbd/rados-rbd-cmds`.
- Manage Ceph Object Gateway users, which are not Ceph Storage Cluster users.
  See :ref:`radosgw-user-management`.

Additional Resources
====================

- :ref:`rados-cephx-config-ref`
- :ref:`arch_high_availability_authentication`
- :ref:`auth_rotate`
- :ref:`cephx-upgrade`
- :doc:`/man/8/ceph-authtool`
- :doc:`/man/8/ceph`
- :ref:`msgr2`
- :ref:`rados_pools`
