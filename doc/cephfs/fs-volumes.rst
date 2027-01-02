.. _fs-volumes-and-subvolumes:

FS Volumes and Subvolumes
=========================

The ``volumes`` module of the :term:`Ceph Manager` daemon (ceph-mgr) provides a
single source of truth for CephFS exports. The OpenStack shared file system
service (manila_) and the Ceph Container Storage Interface (CSI_) storage
administrators use the common CLI provided by the ceph-mgr ``volumes`` module
to manage CephFS exports.

The ceph-mgr ``volumes`` module implements the following file system export
abstractions:

* FS volumes, an abstraction for CephFS file systems

* FS subvolume groups, an abstraction for a directory level higher than FS
  subvolumes. Used to effect policies (e.g., :doc:`/cephfs/file-layouts`)
  across a set of subvolumes

* FS subvolumes, an abstraction for independent CephFS directory trees

Possible use-cases for the export abstractions:

* FS subvolumes used as Manila shares or CSI volumes

* FS-subvolume groups used as Manila share groups

Requirements
------------

* Nautilus (14.2.x) or later Ceph release

* CephX client user (see :doc:`/rados/operations/user-management`) with
  at least the following capabilities::

    mon 'allow r'
    mgr 'allow rw'

FS Volumes
----------

Create a volume by running a command of the following form:

.. prompt:: bash #

   ceph fs volume create <vol_name>

This creates a CephFS file system and its data and metadata pools. Alternately,
if the data pool and/or metadata pool for the new CephFS volume
already exist, these pool names can be passed to the ``ceph fs`` command so that the
volume is created using these existing pools.

MDS services for the new CephFS filesystem (volume) may be deployed using the
orchestrator. See :doc:`/mgr/orchestrator`.

When using the cephadm orchestrator, an example service spec might look
like the following, which assumes that the new volume is named ``zac`` and
the orchestrator label ``zacmds`` has been asigned to at least two appropriate
cluster nodes:

.. prompt:: bash # auto

   # cat <<EOF >/tmp/mds.zac.spec
   service_type: mds
   service_id: zac
   service_name: mds.zac
   placement:
     count: 2
     label: zacmds
   EOF
   # ceph orch apply -i /tmp/mds.zac.spec --dry-run
   # echo validate the placement then run
   # ceph orch apply -i /tmp/mds.zac.spec

See also :ref:`orchestrator-cli-cephfs` for more information
regarding placement.

When the cluster is running Ceph Tentacle (20.2.0) or later, one may condense these
commands, placing and deploying MDS daemons for the filesystem using a Ceph Manager
orchestrator module (cephadm or Rook). See :doc:`/mgr/orchestrator`.
``<vol_name>`` is the volume name (an arbitrary string). ``[placement]`` is an
optional string that specifies the :ref:`orchestrator-cli-placement-spec` for
the MDS. See also :ref:`orchestrator-cli-cephfs` for more examples of
placement.

.. prompt:: bash #

   ceph fs volume create <vol_name> [placement] [--data-pool <data-pool-name>] [--meta-pool <metadata-pool-name>]

With either command form, the metadata pool must currently be replicated,
and we recommend placing it, via an appropriate CRUSH rule, on SSD OSDs.
The metadata pool may easily share SSD OSDs with other pools, as it
stores relatively little data. That said, for this purpose, more but smaller
OSDs are better than fewer but larger. Say you have four 7.6 TiB NVMe SSDs total: you
will gain performance by splitting each into 3 or 4 OSDs.

The first data pool may be erasure-coded, but we also recommend that it be
replicated and placed on SSDs, which will often be the same OSDs as above. Then
one or more additional data pools may be attached and client data directed
to them via :doc:`/cephfs/file-layouts`.  The advantage of this strategy is
that backtrace information is always stored in the first data pool, and
provisioning that on faster media will greatly speed repair and other operations.
As with the metadata pool, this will not consume much capacity and does not
require dedicated OSDs. These additional data pools often are deployed with erasure
coding and/or on cost-effective media such as HDDs or coarse-IU QLC SSDs.

.. note:: Specifying placement via a YAML file is not supported through the
          volume interface.

The ``mon_allow_pool_delete`` option must be set to ``true`` before a volume
can be removed. Remove a volume by running a command of the following form:

.. warning:: Removing a volume permanently destroys the file system and all of
   the data in its pools.

.. prompt:: bash #

   ceph fs volume rm <vol_name> --yes-i-really-mean-it

This command removes a file system and its data and metadata pools. It also
tries to remove MDS daemons using the enabled Ceph Manager orchestrator module.

.. note:: After volume deletion, we recommend restarting `ceph-mgr` if a new
   file system is created on the same cluster and the subvolume interface is
   being used. The restart clears state that Manager modules may still hold
   for the deleted volume, which can otherwise interfere with subvolume
   operations on the new file system.

.. note:: If the snap-schedule Ceph Manager module is being used for a volume
   and the volume is deleted, then the snap-schedule Ceph Manager module will
   continue to hold references to the old pools. This will lead to the
   snap-schedule Ceph Manager module faulting and logging errors. To remedy
   this scenario, we recommend that the snap-schedule Ceph Manager module
   be restarted after volume deletion. If the faults still persist, then we
   recommend restarting `ceph-mgr`.

List volumes by running the following command:

.. prompt:: bash #

   ceph fs volume ls

List volumes using search string filter by running following command:

.. prompt:: bash #

   ceph fs volume ls [--filter <filter_string>]

A volume can be renamed only while mirroring is disabled on it and while it is
offline and refuses client sessions. Take the volume offline and set the
``refuse_client_session`` flag before the rename:

.. prompt:: bash #

   ceph fs fail <vol_name>
   ceph fs set <vol_name> refuse_client_session true

.. warning:: The ``ceph fs fail`` command takes the file system offline.
   Clients lose access to the volume until it is made joinable again and
   ``refuse_client_session`` is set to ``false``.

Rename a volume by running a command of the following form:

.. prompt:: bash #

   ceph fs volume rename <vol_name> <new_vol_name> --yes-i-really-mean-it

After the rename, bring the volume back online and let clients connect again:

.. prompt:: bash #

   ceph fs set <new_vol_name> joinable true
   ceph fs set <new_vol_name> refuse_client_session false

Renaming a volume can be an expensive operation that requires the following:

- Renaming the orchestrator-managed MDS service to match the
  ``<new_vol_name>``.  This involves launching a MDS service with
  ``<new_vol_name>`` and bringing down the MDS service with ``<vol_name>``.
- Renaming the file system from ``<vol_name>`` to ``<new_vol_name>``.
- Changing the application tags on the data and metadata pools of the file
  system to ``<new_vol_name>``.
- Renaming the metadata and data pools of the file system.

The CephX IDs that are authorized for ``<vol_name>`` must be reauthorized for
``<new_vol_name>``. Any ongoing operations of the clients that are using these
IDs may be disrupted. Ensure that mirroring is disabled on the volume.

To fetch the information of a CephFS volume, run a command of the following form:

.. prompt:: bash #

   ceph fs volume info vol_name [--human_readable]

The ``--human_readable`` flag shows used and available pool capacities in
KB/MB/GB.

The output format is JSON and contains fields as follows:

* ``pools``: Attributes of data and metadata pools

        * ``avail``: The amount of free space available in bytes
        * ``used``: The amount of storage consumed in bytes
        * ``name``: Name of the pool

* ``mon_addrs``: List of Ceph Monitor addresses
* ``used_size``: Current used size of the CephFS volume in bytes
* ``pending_subvolume_deletions``: Number of subvolumes pending deletion

Sample output of the ``volume info`` command:

.. prompt:: bash #

   ceph fs volume info vol_name

::

    {
        "mon_addrs": [
            "192.168.1.7:40977"
        ],
        "pending_subvolume_deletions": 0,
        "pools": {
            "data": [
                {
                    "avail": 106288709632,
                    "name": "cephfs.vol_name.data",
                    "used": 4096
                }
            ],
            "metadata": [
                {
                    "avail": 106288709632,
                    "name": "cephfs.vol_name.meta",
                    "used": 155648
                }
            ]
        },
        "used_size": 0
    }

FS Subvolume Groups
-------------------

Create a subvolume group by running a command of the following form:

.. prompt:: bash #

   ceph fs subvolumegroup create <vol_name> <group_name> [--size <size_in_bytes>] [--pool_layout <data_pool_name>] [--uid <uid>] [--gid <gid>] [--mode <octal_mode>] [--normalization <form>] [--casesensitive=<bool>] [--namespace-isolated] [--pool-namespace <namespace>]

The command succeeds even if the subvolume group already exists.

When you create a subvolume group, you can specify its data pool layout (see
:doc:`/cephfs/file-layouts`), UID, GID, file mode in octal numerals, and
size in bytes. The size of the subvolume group is specified by setting
a quota on it (see :doc:`/cephfs/quota`). By default, the subvolume group
is created with octal file mode ``755``, UID ``0``, GID ``0`` and the data pool
layout of its parent directory.

You can also specify a Unicode normalization form using the ``--normalization``
option. This will be used to internally mangle file names so that Unicode
characters that can be represented by different Unicode code point sequences
are all mapped to the same representation, which means that they will all
access the same file. However, users will continue to see the same name that
they used when the file was created.

The valid values for the Unicode normalization form are:

    - nfd: canonical decomposition (default)
    - nfc: canonical decomposition, followed by canonical composition
    - nfkd: compatibility decomposition
    - nfkc: compatibility decomposition, followed by canonical composition

To learn more about Unicode normalization forms see https://unicode.org/reports/tr15

It's also possible to configure a subvolume group for case-insensitive access
when the ``--casesensitive=0`` option is used. When this option is added, file
names that only differ in the case of its characters will be mapped to the same
file. The case of the file name used when the file was created is preserved.

.. note:: Setting ``--casesensitive=0`` option implicitly enables
   Unicode normalization on the subvolume group.

A subvolume group can be created in a separate RADOS namespace by specifying
the ``--namespace-isolated`` option. When a subvolume group has namespace
isolation enabled, the group directory is placed in its own RADOS namespace
(``fsvolumens__<group>``), and any subvolume subsequently created within that
group automatically inherits namespace isolation. Each subvolume gets its
own unique RADOS namespace (``fsvolumens__<group>_<subvolume>``) without
needing the ``--namespace-isolated`` flag on the ``fs subvolume create``
command. This provides security isolation at the RADOS level for all
subvolumes belonging to the group.

An explicit RADOS namespace can be specified via the ``--pool-namespace``
option (e.g. ``--pool-namespace my-custom-ns``), which overrides the
auto-generated namespace. This is useful when a RADOS namespace has been
pre-created by an administrator and needs to be associated with a specific
subvolume group.

To check if a subvolume group has namespace isolation enabled, use the
``fs subvolumegroup info`` command and look for the ``pool_namespace``
field in the output.

Namespace isolation is opt-in, so upgrading a cluster does not change any
existing subvolume group, subvolume, or the data in it. Nothing is migrated
automatically.

Because ``fs subvolumegroup create`` is idempotent, an existing subvolume
group can be given namespace isolation by re-running the command with the
``--namespace-isolated`` option:

.. prompt:: bash #

   ceph fs subvolumegroup create <vol_name> <group_name> --namespace-isolated [--pool-namespace <namespace>] [--uid <uid>] [--gid <gid>] [--mode <octal_mode>]

Note the following restrictions when an existing subvolume group is
converted this way:

* The idempotent create re-applies the UID, GID and file mode of the group.
  Any of the three that is not passed on the command line is reset to its
  default (``0``, ``0`` and ``755``, respectively), so pass the values that
  the group is already using. The size (quota), data pool layout,
  normalization form and case sensitivity of the group are left unchanged.
* Only the subvolumes that are created in the group *after* it has been
  converted inherit namespace isolation. Subvolumes that already exist are
  not moved, and their data remains in the RADOS namespace that it was
  written to. Isolating such a subvolume requires creating a new subvolume
  in the group and copying the data into it.
* Namespace isolation cannot be removed from a subvolume group after it has
  been set, but its RADOS namespace can be changed by re-running the create
  command with ``--namespace-isolated --pool-namespace <namespace>``. With
  ``--namespace-isolated`` alone, the namespace is reset to the
  auto-generated ``fsvolumens__<group>``. Existing files and subvolumes keep
  their RADOS namespace.

Remove a subvolume group by running a command of the following form:

.. prompt:: bash #

   ceph fs subvolumegroup rm <vol_name> <group_name> [--force]

The removal of a subvolume group fails if the subvolume group is not empty or
is non-existent. The ``--force`` flag allows the command to succeed when its
argument is a non-existent subvolume group.

Fetch the absolute path of a subvolume group by running a command of the
following form:

.. prompt:: bash #

   ceph fs subvolumegroup getpath <vol_name> <group_name>

List subvolume groups by running a command of the following form:

.. prompt:: bash #

   ceph fs subvolumegroup ls <vol_name>

List subvolume groups using search string filter by running a command of the following form:

.. prompt:: bash #

   ceph fs subvolumegroup ls <vol_name> [--filter <filter_string>]

.. note:: Subvolume group snapshot feature is no longer supported in mainline CephFS (existing group
          snapshots can still be listed and deleted).

Fetch the metadata of a subvolume group by running a command of the following
form:

.. prompt:: bash #

   ceph fs subvolumegroup info <vol_name> <group_name>

The output format is JSON and contains fields as follows:

* ``atime``: access time of the subvolume group path in the format ``YYYY-MM-DD
  HH:MM:SS``
* ``mtime``: time of the most recent modification of the subvolume group path
  in the format
  ``YYYY-MM-DD HH:MM:SS``
* ``ctime``: time of the most recent change of the subvolume group path in the
  format ``YYYY-MM-DD HH:MM:SS``
* ``uid``: UID of the subvolume group path
* ``gid``: GID of the subvolume group path
* ``mode``: mode of the subvolume group path
* ``mon_addrs``: list of Monitor addresses
* ``bytes_pcent``: quota used in percentage if quota is set, else displays "undefined"
* ``bytes_quota``: quota size in bytes if quota is set, else displays "infinite"
* ``bytes_used``: current used size of the subvolume group in bytes
* ``created_at``: creation time of the subvolume group in the format "YYYY-MM-DD HH:MM:SS"
* ``data_pool``: data pool to which the subvolume group belongs
* ``pool_namespace``: RADOS namespace of the subvolume group if namespace isolation is
  enabled, otherwise empty string

Check for the presence of a given subvolume group by running a command of the
following form:

.. prompt:: bash #

   ceph fs subvolumegroup exist <vol_name>

The ``exist`` command outputs:

* ``subvolumegroup exists``: if any subvolumegroup is present
* ``no subvolumegroup exists``: if no subvolumegroup is present

.. note:: This command checks for the presence of custom groups and not
   presence of the default one. A subvolumegroup-existence check alone is not
   sufficient to validate the emptiness of the volume. Subvolume existence must
   also be checked, as there might be subvolumes in the default group.

Resize a subvolume group by running a command of the following form:

.. prompt:: bash #

   ceph fs subvolumegroup resize <vol_name> <group_name> <new_size> [--no_shrink]

This command resizes the subvolume group quota, using the size specified by
``new_size``.  The ``--no_shrink`` flag prevents the subvolume group from
shrinking below the current used size.

The subvolume group may be resized to an infinite size by passing ``inf`` or
``infinite`` as the ``new_size``.

Remove a snapshot of a subvolume group by running a command of the following
form:

.. prompt:: bash #

   ceph fs subvolumegroup snapshot rm <vol_name> <group_name> <snap_name> [--force]

Supplying the ``--force`` flag allows the command to succeed when it would
otherwise fail due to the nonexistence of the snapshot.

List snapshots of a subvolume group by running a command of the following form:

.. prompt:: bash #

   ceph fs subvolumegroup snapshot ls <vol_name> <group_name>

List snapshots of a subvolume group with search string filter by running a command of the following form:

.. prompt:: bash #

   ceph fs subvolumegroup snapshot ls <vol_name> <group_name> [--filter <filter_string>]


FS Subvolumes
-------------

Creating a subvolume
~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to create a subvolume:

.. prompt:: bash #

   ceph fs subvolume create <vol_name> <subvol_name> [--size <size_in_bytes>] [--group_name <subvol_group_name>] [--pool_layout <data_pool_name>] [--uid <uid>] [--gid <gid>] [--mode <octal_mode>] [--namespace-isolated] [--earmark <earmark>] [--normalization <form>] [--casesensitive=<bool>] [--enctag <enctag>] [--protocols {default|smb}]


The command succeeds even if the subvolume already exists. To recreate a
subvolume from an exported template, see :ref:`fs-subvolume-template-export`
and :ref:`fs-subvolume-create-from-template`.

When creating a subvolume, you can specify its subvolume group, data pool
layout, UID, GID, file mode in octal numerals, and size in bytes. The size of
the subvolume is specified by setting a quota on it (see :doc:`/cephfs/quota`).
The subvolume can be created in a separate RADOS namespace by specifying the
``--namespace-isolated`` option. By default, a subvolume is created within the
default subvolume group with an octal file mode of ``755``, a UID of its
subvolume group, a GID of its subvolume group, a data pool layout of its parent
directory, and no size limit.
You can also assign an earmark to a subvolume using the ``--earmark`` option.
The earmark is a unique identifier that tags the subvolume for specific purposes,
such as NFS or SMB services. By default, no earmark is set, allowing for flexible
assignment based on administrative needs. An empty string ("") can be used to remove
any existing earmark from a subvolume.

The earmarking mechanism ensures that subvolumes are correctly tagged and managed,
helping to avoid conflicts and ensuring that each subvolume is associated
with the intended service or use case.

Valid Earmarks
~~~~~~~~~~~~~~

- **For NFS:**

   - The valid earmark format is the top-level scope: ``'nfs'``.

- **For SMB:**

   - The valid earmark formats are:

      - The top-level scope: ``'smb'``.
      - The top-level scope with an intra-module level scope: ``'smb.cluster.{cluster_id}'``, where ``cluster_id`` is a short string uniquely identifying the cluster.
      - Example without intra-module scope: ``smb``
      - Example with intra-module scope: ``smb.cluster.cluster_1``

.. note:: If you are changing an earmark from one scope to another (e.g., from nfs to smb or vice versa),
   be aware that user permissions and ACLs associated with the previous scope might still apply. Ensure that
   any necessary permissions are updated as needed to maintain proper access control.

When creating a subvolume you can also specify a Unicode normalization form by
using the ``--normalization`` option. This will be used to internally mangle
file names so that Unicode characters that can be represented by different
Unicode code point sequences are all mapped to the representation, which means
that they will all access the same file. However, users will continue to see
the same name that they used when the file was created.

The valid values for the Unicode normalization form are:

    - nfd: canonical decomposition (default)
    - nfc: canonical decomposition, followed by canonical composition
    - nfkd: compatibility decomposition
    - nfkc: compatibility decomposition, followed by canonical composition

To learn more about Unicode normalization forms see https://unicode.org/reports/tr15

It's also possible to configure a subvolume for case-insensitive access when
the ``--casesensitive=0`` option is used. When this option is added, file
names that only differ in the case of its characters will be mapped to the same
file. The case of the file name used when the file was created is preserved.

.. note:: Setting ``--casesensitive=0`` option implicitly enables
   Unicode normalization on the subvolume.

A separate encryption tag is available for use with encryption. This is to be used
tagging the subvolume with an identifier that is useful for system administrators
or other services. By default, the tag is empty and optional.

The encryption tag can be used to identify a subvolume to its associated encryption
master key and policy. One can map the value of enctag with a corresponding master
key. This can then be used to unlock the subvolume. This master key may be stored
in a secure location such as a key management server.

For convenience, a ``--protocols`` option exists to select defaults that are
optimized for a particular file-sharing protocol. Pass ``--protocols=smb`` to
automatically opt in to settings tuned for use with SMB shares. Currently, this
sets the mode to 0777, sets case insensitivity, and sets the smb earmark. You
may also pass ``--protocols=default`` to explicitly choose the normal defaults.
The ``--protocols`` option may be combined with the options it sets to
customize a particular value while taking the other preferred defaults. For
example, ``--protocols=smb --casesensitive=1`` takes the preferred smb defaults
for mode and earmark but forces the subvolume to be case sensitive.

.. _fs-subvolume-template-export:

Exporting a Subvolume Template
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to export a subvolume template:

.. prompt:: bash #

   ceph fs subvolume template export <vol_name> <subvol_name> [--group_name <subvol_group_name>]

The command prints a base64 token on its standard output. The token describes
the subvolume's layout so the same subvolume can be recreated on another file
system with the same internal version and UUID.

The subvolume must be in state ``complete``. A finished clone can be exported:
it is an independent subvolume with its own name and UUID. The token records
its type as ``clone`` and does not record the clone source snapshot. A
subvolume in any other state, including a clone that is still in progress and
a subvolume whose snapshots were retained after removal, cannot be exported.

The token records:

* the subvolume version (``1`` or ``2``)
* the UUID
* the subvolume group and name
* the data path
* the snapshot root: the UUID directory for a version 1 subvolume, and the
  subvolume name directory for a version 2 subvolume
* the type (``subvolume`` or ``clone``) and the state (``complete``)
* the UID, GID, and permission bits
* the quota in bytes, or ``0`` when no quota is set
* whether snapshots are visible (see :ref:`subvol-pinning`)
* the data pool
* the RADOS pool namespace, or ``null`` when the subvolume is not namespace
  isolated

The token does not record the earmark, Unicode normalization, case
sensitivity, encryption tag, or fscrypt attributes.

For a subvolume in the default group, omit ``--group_name``. The token records
that group as ``_nogroup``.

.. _fs-subvolume-create-from-template:

Creating a Subvolume from a Template
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to create a subvolume from an exported
template:

.. prompt:: bash #

   ceph fs subvolume create <vol_name> <subvol_name> --template <token> [--group_name <subvol_group_name>] [--pool_layout <data_pool_name>]

``<vol_name>`` is the destination file system. ``<subvol_name>`` must match
the subvolume name in the token. ``--group_name`` must match the group in the
token. Omit ``--group_name`` only when the source subvolume was in the default
group. For any other group, pass that group with ``--group_name``. The group
must already exist. Omitting it makes the command fail. The subvolume is not
created in the default group.

The subvolume keeps the version and UUID from the token. A version 1 source
stays version 1. The command creates its directory at
``/volumes/<group>/<subvol_name>/<uuid>`` on the destination file system.

``--pool_layout`` selects the data pool. When it is omitted, the data pool is
inherited from the parent directory on the destination file system. The data
pool recorded in the token is not applied.

The following options set values that the token already carries. Passing any
of them with ``--template`` fails with ``EINVAL``:

* ``--size``
* ``--uid``
* ``--gid``
* ``--mode``
* ``--namespace-isolated``
* ``--earmark``
* ``--normalization``
* ``--casesensitive``
* ``--enctag``
* ``--protocols``

When no subvolume of that name exists, the command creates one in state
``complete``.

When a complete subvolume of that name already exists and its UUID matches the
token, the command refreshes the UID, GID, permission bits, pool namespace,
snapshot visibility, and quota. ``--pool_layout`` is applied when it is passed.
When ``--pool_layout`` is omitted, an existing data pool is left unchanged. A
quota of ``0`` means the source had no quota, and the refresh leaves an
existing destination quota in place. A pool namespace of ``null`` means the
source was not namespace isolated, and the refresh leaves an existing
destination namespace in place.

When a complete subvolume of that name already exists and its UUID differs,
the command fails with ``EEXIST`` and leaves that subvolume in place.

When a version 2 subvolume of that name is in state ``snapshot-retained``, the
command adds a new incarnation that uses the UUID from the token. Snapshots
and the subvolume name directory are kept. This state applies only to version
2 subvolumes.

Any other state, and a subvolume whose version does not match the token, fails
with ``EINVAL``.

Removing a Subvolume
~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to remove a subvolume:

.. prompt:: bash #

   ceph fs subvolume rm <vol_name> <subvol_name> [--group_name <subvol_group_name>] [--force] [--retain-snapshots]

This command removes the subvolume and its contents. This is done in two steps.
First, the subvolume is moved to a trash folder. Second, the contents of that
trash folder are purged asynchronously.

Subvolume removal fails if the subvolume has snapshots or is non-existent.  The
``--force`` flag allows the "non-existent subvolume remove" command to succeed.

To remove a subvolume while retaining snapshots of the subvolume, use the
``--retain-snapshots`` flag. If snapshots associated with a given subvolume are
retained, then the subvolume is considered empty for all operations that do not
involve the retained snapshots.

.. note:: Snapshot-retained subvolumes can be recreated using ``ceph fs
   subvolume create``.

.. note:: Retained snapshots can be used as clone sources for recreating the
   subvolume or for cloning to a newer subvolume.

Pinning the Trash Folder
~~~~~~~~~~~~~~~~~~~~~~~~

The trash folder is ``/volumes/_deleting``. When a subvolume is removed and no
snapshots are retained, the whole subvolume is moved into this folder, and the
``volumes`` Manager module deletes its files and directories from there.
Removing a large subvolume therefore sends many unlink requests to the MDS rank
that holds ``/volumes/_deleting``, which is the rank that holds ``/volumes``,
usually rank 0. If the file system has more than one active MDS, you can pin
the trash folder to another rank to keep this load off rank 0. To do so, mount
the file system and run a command of the following form (see
:ref:`cephfs-pinning`):

.. prompt:: bash #

   setfattr -n ceph.dir.pin -v <rank> <mount_point>/volumes/_deleting

This pin does not move every purge to that rank:

* A subvolume that has its own pin, set with ``ceph fs subvolume pin``, keeps
  that pin in the trash folder. Its contents are deleted by the rank it is
  pinned to.
* A subvolume's data directory is never moved into ``/volumes/_deleting`` on
  its own. The subvolume's directory is marked with the ``ceph.dir.subvolume``
  attribute, and the MDS does not allow renames across subvolume boundaries.
  When the data directory is removed but the subvolume remains, for example
  when its snapshots are retained with ``--retain-snapshots``, the data
  directory is moved to a trash folder inside the subvolume, and
  ``/volumes/_deleting`` gets only a symbolic link to it. The purge follows
  the link, so the data is deleted by the rank that holds the subvolume.

The MDS migrates a pinned directory to its rank only when the directory is not
empty. If ``/volumes/_deleting`` is empty when you set the pin, it moves to
the pinned rank when the next subvolume is moved into it, and it stays there
after it is empty again.

Resizing a Subvolume
~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to resize a subvolume:

.. prompt:: bash #

   ceph fs subvolume resize <vol_name> <subvol_name> <new_size> [--group_name <subvol_group_name>] [--no_shrink]

This command resizes the subvolume quota, using the size specified by
``new_size``.  The ``--no_shrink`` flag prevents the subvolume from shrinking
below the current "used size" of the subvolume.

Resizing can also be done using human-friendly units::

  ceph fs subvolume resize foo subvol1 100KiB
  ceph fs subvolume resize foo subvol1 200.45KiB
  ceph fs subvolume resize foo subvol1 300KB

.. note:: Values will be strictly cast to IEC units even when SI units
   are input, i.e. 1{K|KB|Ki|KiB} all translate to 1024 bytes.

The subvolume can be resized to an unlimited (but sparse) logical size by
passing ``inf`` or ``infinite`` as ``<new_size>``.

Authorizing CephX Auth IDs
~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to authorize CephX auth IDs. This provides
the read/read-write access to file system subvolumes:

.. prompt:: bash #

   ceph fs subvolume authorize <vol_name> <sub_name> <auth_id> [--group_name=<group_name>] [--access_level=<access_level>]

The ``<access_level>`` option takes either ``r`` or ``rw`` as a value.

De-authorizing CephX Auth IDs
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to deauthorize CephX auth IDs. This removes
the read/read-write access to file system subvolumes:

.. prompt:: bash #

   ceph fs subvolume deauthorize <vol_name> <sub_name> <auth_id> [--group_name=<group_name>]

Listing CephX Auth IDs
~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to list CephX auth IDs authorized to access
the file system subvolume:

.. prompt:: bash #

   ceph fs subvolume authorized_list <vol_name> <sub_name> [--group_name=<group_name>]

Evicting File System Clients (Auth ID)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to evict file system clients based on the
auth ID and the subvolume mounted:

.. prompt:: bash #

   ceph fs subvolume evict <vol_name> <sub_name> <auth_id> [--group_name=<group_name>]

Fetching the Absolute Path of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to fetch the absolute path of a subvolume:

.. prompt:: bash #

   ceph fs subvolume getpath <vol_name> <subvol_name> [--group_name <subvol_group_name>]

Fetching a Subvolume's Information
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to fetch a subvolume's information:

.. prompt:: bash #

   ceph fs subvolume info <vol_name> <subvol_name> [--group_name <subvol_group_name>]

The output format is JSON and contains the following fields.

* ``atime``: access time of the subvolume path in the format ``YYYY-MM-DD
  HH:MM:SS``
* ``mtime``: modification time of the subvolume path in the format ``YYYY-MM-DD
  HH:MM:SS``
* ``ctime``: change time of the subvolume path in the format ``YYYY-MM-DD
  HH:MM:SS``
* ``uid``: UID of the subvolume path
* ``gid``: GID of the subvolume path
* ``mode``: mode of the subvolume path
* ``mon_addrs``: list of Monitor addresses
* ``bytes_pcent``: quota used in percentage if quota is set; else displays
  ``undefined``
* ``bytes_quota``: quota size in bytes if quota is set; else displays
  ``infinite``
* ``bytes_used``: current used size of the subvolume in bytes
* ``created_at``: creation time of the subvolume in the format ``YYYY-MM-DD
  HH:MM:SS``
* ``data_pool``: data pool to which the subvolume belongs
* ``path``: absolute path of a subvolume
* ``type``: subvolume type, indicating whether it is ``clone`` or ``subvolume``
* ``pool_namespace``: RADOS namespace of the subvolume
* ``features``: features supported by the subvolume
* ``state``: current state of the subvolume
* ``earmark``: earmark of the subvolume
* ``source``: exists only if subvolume is a clone. It contains name of the
  source snapshot and names of the volume, subvolume group and subvolume in
  which the source snapshot is located. If the clone was created with Tentacle
  or earlier release, value of this field is 'N/A'.
* ``enctag``: Encryption tag of the subvolume

If a subvolume has been removed but its snapshots have been retained, the
output contains only the following fields.

* ``type``: subvolume type indicating whether it is ``clone`` or ``subvolume``
* ``features``: features supported by the subvolume
* ``state``: current state of the subvolume

A subvolume's ``features`` are based on the internal version of the subvolume
and are a subset of the following:

* ``snapshot-clone``: supports cloning using a subvolume's snapshot as the
  source
* ``snapshot-autoprotect``: supports automatically protecting snapshots from
  deletion if they are active clone sources
* ``snapshot-retention``: supports removing subvolume contents, retaining any
  existing snapshots

A subvolume's ``state`` is based on the current state of the subvolume and
contains one of the following values.

* ``complete``: subvolume is ready for all operations
* ``snapshot-retained``: subvolume is removed but its snapshots are retained

Listing Subvolumes
~~~~~~~~~~~~~~~~~~

Use a command of the following form to list subvolumes:

.. prompt:: bash #

   ceph fs subvolume ls <vol_name> [--group_name <subvol_group_name>]

Use a command of the following form to list subvolumes with search string filter:

.. prompt:: bash #

   ceph fs subvolume ls <vol_name> [--group_name <subvol_group_name>] [--filter <filter_string>]

.. note:: Subvolumes that have been removed but have snapshots retained, are
   also listed.

Checking for the Presence of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to check for the presence of a given
subvolume:

.. prompt:: bash #

   ceph fs subvolume exist <vol_name> [--group_name <subvol_group_name>]

These are the possible results of the ``exist`` command:

* ``subvolume exists``: if any subvolume of given ``group_name`` is present
* ``no subvolume exists``: if no subvolume of given ``group_name`` is present

Setting Custom Metadata on a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to set custom metadata on the subvolume as
a key-value pair:

.. prompt:: bash #

   ceph fs subvolume metadata set <vol_name> <subvol_name> <key_name> <value> [--group_name <subvol_group_name>]

.. note:: If the ``key_name`` already exists then the old value will get replaced by the new value.

.. note:: ``key_name`` and ``value`` should be a string of ASCII characters (as
   specified in Python's ``string.printable``). ``key_name`` is
   case-insensitive and always stored in lower case.

.. note:: Custom metadata on a subvolume is not preserved when snapshotting the
   subvolume, and is therefore also not preserved when cloning the subvolume
   snapshot.

Getting the Custom Metadata Set of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to get the custom metadata set on the
subvolume using the metadata key:

.. prompt:: bash #

   ceph fs subvolume metadata get <vol_name> <subvol_name> <key_name> [--group_name <subvol_group_name>]

Listing the Custom Metadata Set of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to list custom metadata (key-value pairs)
set on the subvolume:

.. prompt:: bash #

   ceph fs subvolume metadata ls <vol_name> <subvol_name> [--group_name <subvol_group_name>]

Removing a Custom Metadata Set from a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to remove custom metadata set on the
subvolume using the metadata key:

.. prompt:: bash #

   ceph fs subvolume metadata rm <vol_name> <subvol_name> <key_name> [--group_name <subvol_group_name>] [--force]

Using the ``--force`` flag allows the command to succeed when it would
otherwise fail (if the metadata key did not exist).

Getting Earmark of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to get the earmark of a subvolume:

.. prompt:: bash #

   ceph fs subvolume earmark get <vol_name> <subvol_name> [--group_name <subvol_group_name>]

Setting Earmark of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to set the earmark of a subvolume:

.. prompt:: bash #

   ceph fs subvolume earmark set <vol_name> <subvol_name> <earmark> [--group_name <subvol_group_name>]

Removing Earmark of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to remove the earmark of a subvolume:

.. prompt:: bash #

   ceph fs subvolume earmark rm <vol_name> <subvol_name> [--group_name <subvol_group_name>]

Getting enctag of a subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to get the enctag on a subvolume:

.. prompt:: bash #

   ceph fs subvolume enctag get <vol_name> <subvol_name> [--group_name <subvol_group_name>]

Setting enctag of a subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to set the enctag on a subvolume:

.. prompt:: bash #

   ceph fs subvolume enctag set <vol_name> <subvol_name> <enctag> [--group_name <subvol_group_name>]

Removing enctag of a subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to remove the enctag on a subvolume:

.. prompt:: bash #

   ceph fs subvolume enctag rm <vol_name> <subvol_name> [--group_name <subvol_group_name>]

Creating a Snapshot of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to create a snapshot of a subvolume:

.. prompt:: bash #

   ceph fs subvolume snapshot create <vol_name> <subvol_name> <snap_name> [--group_name <subvol_group_name>]


Removing a Snapshot of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to remove a snapshot of a subvolume:

.. prompt:: bash #

   ceph fs subvolume snapshot rm <vol_name> <subvol_name> <snap_name> [--group_name <subvol_group_name>] [--force]

Using the ``--force`` flag allows the command to succeed when it would
otherwise fail (if the snapshot did not exist).

.. note:: If the last snapshot within a snapshot retained subvolume is removed, the subvolume is also removed.

Fetching Path of a Snapshot of a Subvolume
------------------------------------------

Use a command of the following form to fetch the absolute path of a snapshot of
a subvolume:

.. prompt:: base #

    ceph fs subvolume snapshot getpath <volname> <subvol_name> <snap_name> [<group_name>]

Listing the Snapshots of a Subvolume
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to list the snapshots of a subvolume:

.. prompt:: bash #

   ceph fs subvolume snapshot ls <vol_name> <subvol_name> [--group_name <subvol_group_name>]

Use a command of the following form to list the snapshots of a subvolume with search string filter:

.. prompt:: bash #

   ceph fs subvolume snapshot ls <vol_name> <subvol_name> [--group_name <subvol_group_name>] [--filter <filter_string>]

Fetching a Snapshot's Information
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to fetch a snapshot's information:

.. prompt:: bash #

   ceph fs subvolume snapshot info <vol_name> <subvol_name> <snap_name> [--group_name <subvol_group_name>]

The output format is JSON and contains the following fields.

* ``bytes_quota``: quota size in bytes if quota is set; else ``infinite``
* ``created_at``: creation time of the snapshot in the format ``YYYY-MM-DD
  HH:MM:SS:ffffff``
* ``data_pool``: data pool to which the snapshot belongs
* ``has_pending_clones``: ``yes`` if snapshot clone is in progress, otherwise
  ``no``
* ``pending_clones``: list of in-progress or pending clones and their target
  groups if any exist; otherwise this field is not shown
* ``orphan_clones_count``: count of orphan clones if the snapshot has orphan
  clones, otherwise this field is not shown

Sample output when snapshot clones are in progress or pending:

.. prompt:: bash #

   ceph fs subvolume snapshot info cephfs subvol snap

::

    {
        "bytes_quota": 3072,
        "created_at": "2025-01-21 10:54:45.687621",
        "data_pool": "cephfs.cephfs.data",
        "has_pending_clones": "yes",
        "pending_clones": [
            {
                "name": "clone_1",
                "target_group": "target_subvol_group"
            },
            {
                "name": "clone_2"
            },
            {
                "name": "clone_3",
                "target_group": "target_subvol_group"
            }
        ]
    }

Sample output when no snapshot clone is in progress or pending:

.. prompt:: bash #

   ceph fs subvolume snapshot info cephfs subvol snap

::

    {
        "bytes_quota": 3072,
        "created_at": "2025-01-21 10:54:45.687621",
        "data_pool": "cephfs.cephfs.data",
        "has_pending_clones": "no"
    }

Setting Custom Key-Value Pair Metadata on a Snapshot
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to set custom key-value metadata on the
snapshot:

.. prompt:: bash #

   ceph fs subvolume snapshot metadata set <vol_name> <subvol_name> <snap_name> <key_name> <value> [--group_name <subvol_group_name>]

.. note:: If the ``key_name`` already exists then the old value will get replaced
   by the new value.

.. note:: The ``key_name`` and value should be a strings of ASCII characters
   (as specified in Python's ``string.printable``). The ``key_name`` is
   case-insensitive and always stored in lowercase.

.. note:: Custom metadata on a snapshot is not preserved when snapshotting the
   subvolume, and is therefore not preserved when cloning the subvolume
   snapshot.

Getting Custom Metadata That Has Been Set on a Snapshot
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to get custom metadata that has been set on
the snapshot using the metadata key:

.. prompt:: bash #

   ceph fs subvolume snapshot metadata get <vol_name> <subvol_name> <snap_name> <key_name> [--group_name <subvol_group_name>]

Listing Custom Metadata That Has Been Set on a Snapshot
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to list custom metadata (key-value pairs)
set on the snapshot:

.. prompt:: bash #

   ceph fs subvolume snapshot metadata ls <vol_name> <subvol_name> <snap_name> [--group_name <subvol_group_name>]

Removing Custom Metadata from a Snapshot
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a command of the following form to remove custom metadata set on the
snapshot using the metadata key:

.. prompt:: bash #

   ceph fs subvolume snapshot metadata rm <vol_name> <subvol_name> <snap_name> <key_name> [--group_name <subvol_group_name>] [--force]

Using the ``--force`` flag allows the command to succeed when it would otherwise
fail (if the metadata key did not exist).

Cloning Snapshots
-----------------

Subvolumes can be created by cloning subvolume snapshots. Cloning is an
asynchronous operation that copies data from a snapshot to a subvolume. Because
cloning is an operation that involves bulk copying, it is slow for
very large data sets.

.. note:: Removing a snapshot (source subvolume) fails when there are
   pending or in-progress clone operations.

Protecting snapshots prior to cloning was a prerequisite in the Nautilus
release. Commands that made possible the protection and unprotection of
snapshots were introduced for this purpose. This prerequisite is being
deprecated and may be removed from a future release.

The commands being deprecated are:

.. prompt:: bash #

   ceph fs subvolume snapshot protect <vol_name> <subvol_name> <snap_name> [--group_name <subvol_group_name>]
   ceph fs subvolume snapshot unprotect <vol_name> <subvol_name> <snap_name> [--group_name <subvol_group_name>]

.. note:: Using the above commands will not result in an error, but they have no useful purpose.

.. note:: Use the ``subvolume info`` command to fetch subvolume metadata regarding supported ``features`` to help decide if protect/unprotect of snapshots is required, based on the availability of the ``snapshot-autoprotect`` feature.

Run a command of the following form to initiate a clone operation:

.. prompt:: bash #

   ceph fs subvolume snapshot clone <vol_name> <subvol_name> <snap_name> <target_subvol_name>

.. note:: ``subvolume snapshot clone`` command depends upon the above mentioned config option ``snapshot_clone_no_wait``.

Run a command of the following form when a snapshot (source subvolume) is a
part of non-default group. Note that the group name needs to be specified:

.. prompt:: bash #

   ceph fs subvolume snapshot clone <vol_name> <subvol_name> <snap_name> <target_subvol_name> --group_name <subvol_group_name>

Cloned subvolumes can be a part of a different group than the source snapshot
(by default, cloned subvolumes are created in default group). Run a command of
the following form to clone to a particular group use:

.. prompt:: bash #

   ceph fs subvolume snapshot clone <vol_name> <subvol_name> <snap_name> <target_subvol_name> --target_group_name <subvol_group_name>

Pool layout can be specified when creating a cloned subvolume in a way that is
similar to specifying a pool layout when creating a subvolume. Run a command of
the following form to create a cloned subvolume with a specific pool layout:

.. prompt:: bash #

   ceph fs subvolume snapshot clone <vol_name> <subvol_name> <snap_name> <target_subvol_name> --pool_layout <pool_layout>

Run a command of the following form to check the status of a clone operation:

.. prompt:: bash #

   ceph fs clone status <vol_name> <clone_name> [--group_name <group_name>]

A clone can be in one of the following states:

#. ``pending``     : Clone operation has not started
#. ``in-progress`` : Clone operation is in progress
#. ``complete``    : Clone operation has successfully finished
#. ``failed``      : Clone operation has failed
#. ``canceled``    : Clone operation is cancelled by user

The reason for a clone failure is shown as below:

#. ``errno``     : error number
#. ``error_msg`` : failure error string

Here is an example of an ``in-progress`` clone:

.. prompt:: bash #

   ceph fs subvolume snapshot clone cephfs subvol1 snap1 clone1
   ceph fs clone status cephfs clone1

::

    {
      "status": {
        "state": "in-progress",
        "source": {
          "volume": "cephfs",
          "subvolume": "subvol1",
          "snapshot": "snap1"
        },
        "progress_report": {
          "percentage cloned": "12.24%",
          "amount cloned": "376M/3.0G",
          "files cloned": "4/6"
        }
      }
    }

A progress report is also printed in the output when clone is ``in-progress``.
Here the progress is reported only for the specific clone. For collective
progress made by all ongoing clones, a progress bar is printed at the bottom
in output of ``ceph status`` command::

  progress:
    3 ongoing clones - average progress is 47.569% (10s)
      [=============...............] (remaining: 11s)

If the number of clone jobs are more than cloner threads, two progress bars
are printed, one for ongoing clones (same as above) and other for all
(ongoing+pending) clones::

  progress:
    4 ongoing clones - average progress is 27.669% (15s)
      [=======.....................] (remaining: 41s)
    Total 5 clones - average progress is 41.667% (3s)
      [===========.................] (remaining: 4s)

.. note:: The ``failure`` section will be shown only if the clone's state is ``failed`` or ``cancelled``.

Here is an example of a ``failed`` clone:

.. prompt:: bash #

   ceph fs subvolume snapshot clone cephfs subvol1 snap1 clone1
   ceph fs clone status cephfs clone1

::

    {
        "status": {
            "state": "failed",
            "source": {
                "volume": "cephfs",
                "subvolume": "subvol1",
                "snapshot": "snap1"
                "size": "104857600"
            },
            "failure": {
                "errno": "122",
                "errstr": "Disk quota exceeded"
            }
        }
    }

.. note:: Because ``subvol1`` is in the default group, the ``source`` object's
   ``clone status`` does not include the group name).

.. note:: Cloned subvolumes are accessible only after the clone operation has
   successfully completed.

After a successful clone operation, ``clone status`` will look like the
following:

.. prompt:: bash #

   ceph fs clone status cephfs clone1

::

    {
        "status": {
            "state": "complete"
        }
    }

If a clone operation is unsuccessful, the ``state`` value will be  ``failed``.

To retry a failed clone operation, the incomplete clone must be deleted and the
clone operation must be issued again.

Run a command of the following form to delete a partial clone:

.. prompt:: bash #

   ceph fs subvolume rm <vol_name> <clone_name> [--group_name <group_name>] --force

.. note:: Cloning synchronizes only directories, regular files and symbolic
   links. inode timestamps (access and modification times) are synchronized up
   to a second's granularity.

An ``in-progress`` or a ``pending`` clone operation may be canceled. To cancel
a clone operation use the ``clone cancel`` command:

.. prompt:: bash #

   ceph fs clone cancel <vol_name> <clone_name> [--group_name <group_name>]

On successful cancellation, the cloned subvolume is moved to the ``canceled``
state:

.. prompt:: bash #

   ceph fs subvolume snapshot clone cephfs subvol1 snap1 clone1
   ceph fs clone cancel cephfs clone1
   ceph fs clone status cephfs clone1

::

    {
        "status": {
            "state": "canceled",
            "source": {
                "volume": "cephfs",
                "subvolume": "subvol1",
                "snapshot": "snap1"
            }
        }
    }

.. note:: Delete the canceled clone by supplying the ``--force`` option to the
   ``fs subvolume rm`` command.

Configurables
~~~~~~~~~~~~~

Configure the maximum number of concurrent clone operations. The default is ``4``:

.. prompt:: bash #

   ceph config set mgr mgr/volumes/max_concurrent_clones <value>

Pause the threads that asynchronously purge trashed subvolumes. This option is
useful during cluster recovery scenarios:

.. prompt:: bash #

    ceph config set mgr mgr/volumes/pause_purging true

To resume purging threads:

.. prompt:: bash #

    ceph config set mgr mgr/volumes/pause_purging false

Pause the threads that asynchronously clone subvolume snapshots. This option is
useful during cluster recovery scenarios:

.. prompt:: bash #

    ceph config set mgr mgr/volumes/pause_cloning true

To resume cloning threads:

.. prompt:: bash #

    ceph config set mgr mgr/volumes/pause_cloning false

Configure the ``snapshot_clone_no_wait`` option:

The ``snapshot_clone_no_wait`` config option is used to reject clone-creation
requests when cloner threads (which can be configured using the above options,
for example, ``max_concurrent_clones``) are not available. It is enabled by
default. This means that the value is set to ``true``, but it can be configured
by using the following command:

.. prompt:: bash #

   ceph config set mgr mgr/volumes/snapshot_clone_no_wait <bool>

The current value of ``snapshot_clone_no_wait`` can be fetched by running the
following command.

.. prompt:: bash #

   ceph config get mgr mgr/volumes/snapshot_clone_no_wait


.. _subvol-pinning:

Controlling Subvolume Snapshot Visibility
-----------------------------------------

.. note:: This functionality is currently supported only for FUSE/libcephfs
          clients. The kernel client does not yet support it.

Snapshots of a subvolume can be hidden from compatible clients by
performing two actions:

#. Set the subvolume's ``snapshot_visibility`` flag to ``false`` (default is ``true``).
#. Set the client-side configuration option ``client_respect_subvolume_snapshot_visibility``
   to ``true`` for the intended client(s) (default is ``false``).

The CLI command for toggling ``snapshot_visibility`` is as follows:

.. prompt:: bash #

   ceph fs subvolume snapshot_visibility set <vol_name> <sub_volname> [--group-name <subvol_group_name>] <true|false>

This command updates the internal vxattr ``ceph.dir.subvolume.snaps.visible``
and sets the ``is_snapdir_visible`` flag within the dirinode (i.e. subvolume's)
SnapRealm.

.. note:: Although direct modification is possible, using the subvolume API is
          recommended. It is more convenient and avoids potential ``EPERM``
          (Permission Denied) errors when setting vxattrs, especially if the
          client lacks the required capabilities. The way to set this vxattr
          is:

          .. prompt:: bash #

             setfattr -n ceph.dir.subvolume.snaps.visible -v 0|1 <subvolume_path>

The ``client_respect_subvolume_snapshot_visibility`` setting determines whether
a client honors the subvolume's visibility flag. This can be set per-client
using:

.. prompt:: bash #

   ceph config set client.<id> client_respect_subvolume_snapshot_visibility <true|false>

.. note:: The ``<id>`` parameter is a CephX user.

To set the ``client_respect_subvolume_snapshot_visibility`` config globally
across all the clients, issue the command without specifying an ``id``:

.. prompt:: bash #

   ceph config set client client_respect_subvolume_snapshot_visibility <true|false>

.. note:: The Manager daemon operates as a privileged CephFS client and therefore
          bypasses snapshot visibility restrictions. This behavior is required
          to ensure the reliable execution of operations such as snap-schedule
          and snapshot cloning. As a result, modifying the
          ``client_respect_subvolume_snapshot_visibility`` configuration option
          has no effect on the CephFS instance running within the Manager daemon.

How to Disable Snapshot Visibility on a Subvolume?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Say, for instance, to prevent snapshots of subvolume ``sv1`` under a volume
``vol1`` from being visible to a client authenticated with the CephX user
``client.user1``, first disable the ``snapshot_visibility`` flag on ``sv1``
using:

.. prompt:: bash #

   ceph fs subvolume snapshot_visibility set vol1 sv1 false

Then toggle the client config using:

.. prompt:: bash #

   ceph config set client.user1 client_respect_subvolume_snapshot_visibility true

This effectively prevents the client mounted using ``client.user1`` from
performing a ``lookup()`` call on the ``.snap`` directory of the ``sv1``
subvolume, thereby hiding its snapshots.

.. note:: When a subvolume's snapshot visibility is disabled, any snapshot
          operations including snapshot creation, deletion, or renaming are
          prevented, since they rely on a successful ``.snap`` directory
          lookup.

.. note:: A subvolume's snapshot visibility is determined entirely by whether
          the client is configured to respect the subvolume's ``snapshot_visibility``
          flag. That is, regardless of whether the flag is set to ``true`` or
          ``false`` on the subvolume, it will be ignored unless the client's
          ``client_respect_subvolume_snapshot_visibility`` setting is
          explicitly set to ``true``.

Pinning Subvolumes and Subvolume Groups
---------------------------------------

Subvolumes and subvolume groups may be automatically pinned to ranks according
to policies. This can distribute load across MDS ranks in predictable and
stable ways.  Review :ref:`cephfs-pinning` and :ref:`cephfs-ephemeral-pinning`
for details on how pinning works.

Run a command of the following form to configure pinning for subvolume groups:

.. prompt:: bash #

   ceph fs subvolumegroup pin <vol_name> <group_name> <pin_type> <pin_setting>

Run a command of the following form to configure pinning for subvolumes:

.. prompt:: bash #

   ceph fs subvolume pin <vol_name> <subvol_name> <pin_type> <pin_setting> [--group_name <subvol_group_name>]

Under most circumstances, you will want to set subvolume group pins. The
``pin_type`` may be ``export``, ``distributed``, or ``random``. The
``pin_setting`` corresponds to the extended attributed "value" as in the
pinning documentation referenced above.

Here is an example of setting a distributed pinning strategy on a subvolume
group:

.. prompt:: bash #

   ceph fs subvolumegroup pin cephfilesystem-a csi distributed 1

This enables distributed subtree partitioning policy for the "csi" subvolume
group. This will cause every subvolume within the group to be automatically
pinned to one of the available ranks on the file system.

.. note:: Setting pins on the default group i.e. ``_nogroup`` is allowed.

Here's an example of setting pins on the default group:

.. prompt:: bash #

   ceph fs subvolumegroup pin <vol_name> _nogroup <pin_type> <pin_setting>

Normalization and Case Sensitivity
----------------------------------

The subvolumegroup and subvolume interfaces have a porcelain layer API to
manipulate the ``ceph.dir.charmap`` configurations (see also :ref:`charmap`).


Configuring the ``charmap``
~~~~~~~~~~~~~~~~~~~~~~~~~~~

To configure the ``charmap``, for a subvolumegroup:

.. prompt:: bash #

    ceph fs subvolumegroup charmap set <vol_name> <group_name> <setting> <value>

Or for a subvolume:

.. prompt:: bash #

    ceph fs subvolume charmap set <vol_name> <subvol> --group_name=<name> <setting> <value>

For example:

.. prompt:: bash #

    ceph fs subvolumegroup charmap set vol csi normalization nfd

outputs:

::

    {"casesensitive":true,"normalization":"nfd","encoding":"utf8"}


Reading the ``charmap``
~~~~~~~~~~~~~~~~~~~~~~~

To read the ``charmap`` configuration, for a subvolumegroup:

.. prompt:: bash #

    ceph fs subvolumegroup charmap get <vol_name> <group_name> <setting>

Or for a subvolume:

.. prompt:: bash #

    ceph fs subvolume charmap get <vol_name> <subvol> --group_name=<name> <setting>

For example:

.. prompt:: bash #

    ceph fs subvolume charmap get vol subvol --group_name=csi casesensitive

::

    0

To read the full ``charmap``, for a subvolumegroup:

.. prompt:: bash #

    ceph fs subvolumegroup charmap get <vol_name> <group_name>

Or for a subvolume:

.. prompt:: bash #

    ceph fs subvolume charmap get <vol_name> <subvol> --group_name=<name>

For example:

.. prompt:: bash #

    ceph fs subvolumegroup charmap get vol csi

outputs:

::

    {"casesensitive":false,"normalization":"nfd","encoding":"utf8"}


Removing the ``charmap``
~~~~~~~~~~~~~~~~~~~~~~~~

To remove the ``charmap`` configuration, for a subvolumegroup:

.. prompt:: bash #

    ceph fs subvolumegroup charmap rm <vol_name> <group_name>

Or for a subvolume:

.. prompt:: bash #

    ceph fs subvolume charmap rm <vol_name> <subvol> --group_name=<name>

For example:

.. prompt:: bash #

    ceph fs subvolumegroup charmap rm vol csi

outputs:

::

    {}

.. note:: A ``charmap`` can only be removed when a subvolumegroup or subvolume is empty.


Subvolume Quarantine
--------------------

Subvolume quarantine allows administrators to block client access to a
subvolume while still allowing authorized recovery clients to read and write
data. This is useful during security incidents (for example, ransomware
attacks) or when a subvolume needs to be isolated for investigation.

When quarantine is enabled on a subvolume:

- Normal clients lose all capabilities except ``PIN``.
- Recovery clients with special quarantine auth caps (``rwq`` or ``rwQ``) keep
  full access and can perform data recovery operations.
- The quarantine state is persistent — it survives MDS restarts.
- In multi-MDS setups, quarantine is coordinated across all MDS ranks
  through the standard policylock replication mechanism.

How normal clients react depends on whether they advertise the
``CEPHFS_FEATURE_QUARANTINE`` session feature (see below).

Client Quarantine Awareness
~~~~~~~~~~~~~~~~~~~~~~~~~~~

During session setup, each CephFS client advertises a set of feature bits to
the MDS. Quarantine behavior for normal (non-recovery) clients depends on
whether the client has ``CEPHFS_FEATURE_QUARANTINE`` (feature bit 24, name
``quarantine``).

- **Quarantine-aware clients** (``ceph-fuse`` / libcephfs in this release):
  understand cap revocation with ``-EQUARANTINED`` and return ``-EACCES`` to
  applications immediately. They also handle ``MQuarantineDisable`` when
  quarantine is lifted.

- **Quarantine-unaware clients** (old clients that do not support quarantine yet,
  such as older ``ceph-fuse`` and the kernel client): do not advertise
  ``CEPHFS_FEATURE_QUARANTINE``. The MDS blocks their metadata requests and
  revokes caps to ``PIN`` only; applications **hang** until quarantine is
  disabled rather than receiving an immediate error.

Recovery clients always need both quarantine-aware client software **and**
``q``/``Q`` MDS auth caps.

Client Behavior Matrix
~~~~~~~~~~~~~~~~~~~~~~

The table below summarizes behavior for normal (non-recovery) clients while a
subvolume is quarantined:

.. list-table:: Quarantine client behavior
   :widths: 30 35 35
   :header-rows: 1

   * - Operation
     - Quarantine-aware client (``CEPHFS_FEATURE_QUARANTINE``)
     - Quarantine-unaware client (no ``quarantine`` feature)
   * - Read / write data
     - ``-EACCES`` immediately
     - Blocks (waits for caps)
   * - Metadata (``stat``, ``ls``, ``lookup``, etc.)
     - ``-EACCES`` immediately
     - Blocks (MDS waits on quarantine lift)
   * - Create / unlink / rename
     - ``-EACCES`` immediately
     - Blocks
   * - Mount at quarantined subvolume path
     - Fails with error
     - Fails (mount does not succeed)
   * - Mount at filesystem root, access quarantined path
     - ``-EACCES`` on access
     - Blocks on access
   * - After ``quarantine disable``
     - Access resumes immediately
     - Blocked operations resume and complete
   * - Recovery client (``q``/``Q`` caps)
     - Full access with ``rwq``/``rwQ`` caps
     - Requires quarantine-aware client + ``rwq``/``rwQ`` caps

.. note::

   Old clients that do not support quarantine yet must not be relied on to fail
   fast. A blocked ``ls`` or ``stat`` does not return an error code; the
   process waits until quarantine is disabled. Plan incident-response workflows
   accordingly.

Enabling Quarantine
~~~~~~~~~~~~~~~~~~~

To enable quarantine on a subvolume:

.. prompt:: bash #

    ceph fs subvolume quarantine enable <vol_name> <sub_name> [--group_name=<group_name>]

For example:

.. prompt:: bash #

    ceph fs subvolume quarantine enable cephfs mysubvol

After this command completes, normal clients have their caps revoked to
``PIN`` only. Quarantine-aware clients (``ceph-fuse`` with
``CEPHFS_FEATURE_QUARANTINE``) return ``-EACCES`` on subsequent access.
Old clients that do not support quarantine yet (such as the kernel client)
block until quarantine is disabled. See the client behavior matrix above.

Disabling Quarantine
~~~~~~~~~~~~~~~~~~~~

To disable quarantine and restore normal access:

.. prompt:: bash #

    ceph fs subvolume quarantine disable <vol_name> <sub_name> [--group_name=<group_name>]

For example:

.. prompt:: bash #

    ceph fs subvolume quarantine disable cephfs mysubvol

After this command completes, normal clients can access files again.
Quarantine-aware clients receive an ``MQuarantineDisable`` notification.
Quarantine-unaware clients are unblocked when the MDS re-issues caps and
retries their pending requests. In both cases, I/O and metadata operations
resume without requiring a remount.

Recovery Client Access
~~~~~~~~~~~~~~~~~~~~~~

Recovery clients need special MDS auth caps with the ``q`` or ``Q`` flag to
access quarantined subvolumes:

- ``q`` flag: allows access to a specific quarantined path.
- ``Q`` flag: allows access to all quarantined paths (admin/recovery use).

To create a recovery client that can access a specific quarantined subvolume:

.. prompt:: bash #

    ceph auth get-or-create client.recovery \
        mon 'allow r' \
        mds 'allow rwq fsname=<vol_name> path=<subvol_root_path>' \
        osd 'allow rw tag cephfs data=<vol_name>'

For example, to create a recovery client for a subvolume at
``/volumes/_nogroup/mysubvol``:

.. prompt:: bash #

    ceph auth get-or-create client.recovery \
        mon 'allow r' \
        mds 'allow rwq fsname=cephfs path=/volumes/_nogroup/mysubvol' \
        osd 'allow rw tag cephfs data=cephfs'

To create an admin-level recovery client that can access all quarantined
subvolumes:

.. prompt:: bash #

    ceph auth get-or-create client.recovery_admin \
        mon 'allow r' \
        mds 'allow rwQ fsname=<vol_name>' \
        osd 'allow rw tag cephfs data=<vol_name>'

The recovery client can then mount the subvolume using ``ceph-fuse`` and
perform data recovery while normal clients remain blocked/disallowed.
Recovery access requires a quarantine-aware client; old clients that do not
support quarantine yet (such as the kernel client) will block rather than
provide recovery access.

.. note:: In the future, the ``ceph fs subvolume authorize`` command may be
   enhanced to create client keyrings with quarantine access (``q`` flag)
   directly.

What Gets Blocked/Disallowed
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For normal (non-recovery) clients, all data and metadata operations inside the
quarantined subvolume are denied. The denial mechanism depends on client type
(see the behavior matrix):

- **Quarantine-aware clients:** operations fail immediately with ``-EACCES``.
- **Old clients that do not support quarantine yet:** operations block; no
  directory listing or attribute data is returned while blocked.

This applies to all files and directories within the subvolume, including
snapshot data under ``.snap``. Recovery clients with ``rwq``/``rwQ`` caps are
exempt.

.. note:: Quarantine operates at the subvolume level. You cannot quarantine
   individual files or directories within a subvolume. The subvolume must
   be a proper subvolume root (a snaprealm boundary).

Multi-MDS
~~~~~~~~~

Quarantine works with multiple active MDS daemons. When quarantine is enabled,
the MDS that is authoritative for the subvolume root inode journals the state
change. Other MDS ranks that serve parts of the subvolume learn about the
quarantine through policylock replication and revoke caps from their clients.

Subtree migration is blocked while a subvolume is under quarantine to prevent
exported subtrees from moving to a rank that does not yet know the quarantine
state.

If an MDS rank does not have the subvolume root inode in its cache, it fails
closed: all capability checks treat the subvolume as quarantined until the
authoritative state is available.


Subvolume Quiesce
-----------------

.. note:: The information in this section applies only to Squid and later
   releases of Ceph.

CephFS snapshots do not provide strong-consistency guarantees in cases involving writes
performed by multiple clients, which makes consistent backups and disaster recovery a serious
challenge for distributed applications. Even in a case where an application uses
file system flushes to synchronize checkpoints across its distributed components, there is
no guarantee that all acknowledged writes will be part of a given snapshot.

The subvolume quiesce feature has been developed to provide enterprise-level consistency guarantees
for multi-client applications that work with one or more subvolumes. The feature makes it possible to pause I/O
to a set of subvolumes of a given volume (file system). Enforcing such a pause across all clients makes
it possible to guarantee that any persistent checkpoints reached by the application before the pause
will be recoverable from the snapshots made during the pause.

The ``volumes`` Manager plugin provides a CLI to initiate and await the pause for a set of subvolumes.
This pause is called a `quiesce`, which is also used as the command name:

.. prompt:: bash $ auto

  $ ceph fs quiesce <vol_name> --set-id myset1 <[group_name/]sub_name...> --await
  # perform actions while the I/O pause is active, like taking snapshots
  $ ceph fs quiesce <vol_name> --set-id myset1 --release --await
  # if successful, all members of the set were confirmed as still paused and released

The ``fs quiesce`` functionality is based on a lower level ``quiesce db`` service provided by the MDS
daemons, which operates at a file system path granularity.
The ``volumes`` plugin merely maps the subvolume names to their corresponding paths on the given file system
and then issues the corresponding ``quiesce db`` command to the MDS. You can learn more about the low-level service
in the :ref:`developer guides <dev_mds_internals_quiesce>`.

Operations
~~~~~~~~~~

The quiesce can be requested for a set of one or more subvolumes (i.e. paths in a filesystem).
This set is referred to as `quiesce set`. Every quiesce set is identified by a unique `set id`.
A quiesce set can be manipulated in the following ways:

* **include** one or more subvolumes - quiesce set members
* **exclude** one or more members
* **cancel** the set, asynchronously aborting the pause on all its current members
* **release** the set, requesting the end of the pause from all members and expecting an ack from all clients
* **query** the current state of a set by id or all active sets or all known sets
* **cancel all** active sets in case an immediate resume of I/O is required.

The operations listed above are non-blocking: they attempt the intended modification
and return with an up-to-date version of the target set, whether the operation was successful or not.
The set may change states as a result of the modification, and the version that's returned in the response
is guaranteed to be in a state consistent with this and potentially other successful operations from
the same control loop batch.

Some set states are `awaitable`. We will discuss those below, but for now it's important to mention that
any of the commands above can be amended with an **await** modifier, which will cause them to block
on the set after applying their intended modification, as long as the resulting set state is `awaitable`.
Such a command will block until the set reaches the awaited state, gets modified by another command,
or transitions into another state. The return code will unambiguously identify the exit condition, and
the contents of the response will always carry the latest known set state.

.. image:: quiesce-set-states.svg

`Awaitable` states on the diagram are marked with ``(a)`` or ``(A)``. Blocking versions of the operations
will pend while the set is in an ``(a)`` state and will complete with success if it reaches an ``(A)`` state.
If the set is already at an ``(A)`` state, the operation completes immediately with a success.

Most of the operations require a set-id. The exceptions are:

* creation of a new set without specifying a set id,
* query of active or all known sets, and
* the cancel all

Creating a new set is achieved by including member(s) via the `include` or `reset` commands.
It's possible to specify a set id, and if it's a new id then the set will be created
with the specified member(s) in the `QUIESCING` state. When no set id is specified while including
or resetting members, then a new set with a unique set id is created. The set id will be known
to the caller by inspecting the output

.. prompt:: bash # auto

  # ceph fs quiesce fs1 sub1 --set-id=unique-id
  {
      "epoch": 3,
      "set_version": 1,
      "sets": {
          "unique-id": {
              "version": 1,
              "age_ref": 0.0,
              "state": {
                  "name": "TIMEDOUT",
                  "age": 0.0
              },
              "timeout": 0.0,
              "expiration": 0.0,
              "members": {
                  "file:/volumes/_nogroup/sub1/b1fcce76-3418-42dd-aa76-f9076d047dd3": {
                      "excluded": false,
                      "state": {
                          "name": "QUIESCING",
                          "age": 0.0
                      }
                  }
              }
          }
      }
  }

The output contains the set we just created successfully, however it's already `TIMEDOUT`.
This is expected, since we have not specified the timeout for this quiesce,
and we can see in the output that it was initialized to 0 by default, along with the expiration.

Timeouts
~~~~~~~~

The two timeout parameters, `timeout` and `expiration`, are the main guards against
accidentally causing a DOS condition for our application. Any command to an active set
may carry the ``--timeout`` or ``--expiration`` arguments to update these values for the set.
If present, the values will be applied before the action this command requests.

.. prompt:: bash # auto

  # ceph fs quiesce fs1 --set-id=unique-id --timeout=10 > /dev/null
  Error EPERM: 

It's too late for our ``unique-id`` set, as it's in a terminal state. No changes are allowed
to sets that are in their terminal states, i.e. inactive. Let's create a new set:

.. prompt:: bash # auto

  # ceph fs quiesce fs1 sub1 --timeout 60
  {
      "epoch": 3,
      "set_version": 2,
      "sets": {
          "8988b419": {
              "version": 2,
              "age_ref": 0.0,
              "state": {
                  "name": "QUIESCING",
                  "age": 0.0
              },
              "timeout": 60.0,
              "expiration": 0.0,
              "members": {
                  "file:/volumes/_nogroup/sub1/b1fcce76-3418-42dd-aa76-f9076d047dd3": {
                      "excluded": false,
                      "state": {
                          "name": "QUIESCING",
                          "age": 0.0
                      }
                  }
              }
          }
      }
  }

This time, we haven't specified a set id, so the system created a new one. We see its id
in the output, it's ``8988b419``. The command was a success and we see that
this time the set is `QUIESCING`. At this point, we can add more members to the set

.. prompt:: bash # auto

  # ceph fs quiesce fs1 --set-id 8988b419 --include sub2 sub3
  {
      "epoch": 3,
      "set_version": 3,
      "sets": {
          "8988b419": {
              "version": 3,
              "age_ref": 0.0,
              "state": {
                  "name": "QUIESCING",
                  "age": 30.7
              },
              "timeout": 60.0,
              "expiration": 0.0,
              "members": {
                  "file:/volumes/_nogroup/sub1/b1fcce76-3418-42dd-aa76-f9076d047dd3": {
                      "excluded": false,
                      "state": {
                          "name": "QUIESCING",
                          "age": 30.7
                      }
                  },
                  "file:/volumes/_nogroup/sub2/bc8f770e-7a43-48f3-aa26-d6d76ef98d3e": {
                      "excluded": false,
                      "state": {
                          "name": "QUIESCING",
                          "age": 0.0
                      }
                  },
                  "file:/volumes/_nogroup/sub3/24c4b57b-e249-4b89-b4fa-7a810edcd35b": {
                      "excluded": false,
                      "state": {
                          "name": "QUIESCING",
                          "age": 0.0
                      }
                  }
              }
          }
      }
  }

The ``--include`` bit is optional, as if no operation is given while members are provided,
then "include" is assumed.

As we have seen, the timeout argument specifies how much time we are ready to give the system
to reach the `QUIESCED` state on the set. However, since new members can be added to an
active set at any time, it wouldn't be fair to measure the timeout from the set creation time.
Hence, the timeout is tracked per member: every member has `timeout` seconds to quiesce,
and if any one takes longer than that, the whole set is marked as `TIMEDOUT` and the pause is released.

Once the set is in the `QUIESCED` state, it will begin its expiration timer. This timer is tracked
per set as a whole, not per members. Once the `expiration` seconds elapse, the set will transition
into an `EXPIRED` state, unless it was actively released or canceled by a dedicated operation.

It's possible to add new members to a `QUIESCED` set. In this case, it will transition back to `QUIESCING`,
and the new member(s) will have their own timeout to quiesce. If they succeed, then the set will
again be `QUIESCED` and the expiration timer will restart.

.. warning::
  * The `expiration timer` doesn't apply when a set is `QUIESCING`; it is reset to the
    value of the `expiration` property when the **set** becomes `QUIESCED`.
  * The `timeout` doesn't apply to **members** that are `QUIESCED`.

Awaiting
~~~~~~~~

Note that the commands above are all non-blocking. If we want to wait for the quiesce set
to reach the `QUIESCED` state, we should await it at some point. ``--await`` can be given
along with other arguments to let the system know our intention.

There are two types of await: `quiesce await` and `release await`. The former is the default,
and the latter can only be achieved with ``--release`` present in the argument list.
To avoid confusion, it is not permitted to issue a `quiesce await` when the set is not `QUIESCING`.
Trying to ``--release`` a set that is not `QUIESCED` is an ``EPERM`` error as well, regardless
of whether await is requested alongside. However, it's not an error to `release await`
an already released set, or to `quiesce await` a `QUIESCED` one - those are successful no-ops.

Since a set is awaited after the application of the ``--await``-augmented command, the await operation
may mask a successful result with its own error. A good example is trying to cancel-await a set:

.. prompt:: bash # auto

  # ceph fs quiesce fs1 --set-id set1 --cancel --await
  {
      // ...
      "sets": {
          "set1": {
              // ...
              "state": {
                  "name": "CANCELED",
                  "age": 0
              },
              // ...
          }
      }
  }
  Error EPERM: 

Although ``--cancel`` will succeed synchronously for a set in an active state, awaiting a canceled
set is not permitted, hence this call will result in an ``EPERM``. This is deliberately different from
returning a ``EINVAL`` error, denoting an error on the user's side, to simplify the system's behavior
when ``--await`` is requested. As a result, it's also a simpler model for the user to work with.

When awaiting, one may specify a maximum duration that they would like this await request to block for,
orthogonally to the two intrinsic set timeouts discussed above. If the target awaited state isn't reached
within the specified duration, then ``EINPROGRESS`` is returned. For that, one should use the argument
``--await-for=<seconds>``. One could think of ``--await`` as equivalent to ``--await-for=Infinity``.
While it doesn't make sense to specify both arguments, it is not considered an error. If
both ``--await`` and ``--await-for`` are present, then the former is ignored, and the time limit
from ``--await-for`` is honored.

.. prompt:: bash # auto

  # time ceph fs quiesce fs1 sub1 --timeout=10 --await-for=2
  {
      "epoch": 6,
      "set_version": 3,
      "sets": {
          "c3c1d8de": {
              "version": 3,
              "age_ref": 0.0,
              "state": {
                  "name": "QUIESCING",
                  "age": 2.0
              },
              "timeout": 10.0,
              "expiration": 0.0,
              "members": {
                  "file:/volumes/_nogroup/sub1/b1fcce76-3418-42dd-aa76-f9076d047dd3": {
                      "excluded": false,
                      "state": {
                          "name": "QUIESCING",
                          "age": 2.0
                      }
                  }
              }
          }
      }
  }
  Error EINPROGRESS: 
  ceph fs quiesce fs1 sub1 --timeout=10 --await-for=2  0.41s user 0.04s system 17% cpu 2.563 total

(there is a ~0.5 sec overhead that the Ceph client adds, at least in a local debug setup)

Quiesce-Await and Expiration
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Quiesce await has a side effect: it resets the internal expiration timer. This allows for a watchdog
approach to a long running multistep process under the I/O pause by repeatedly ``--await``\ ing an already
`QUIESCED` set. Consider the following example script:

.. prompt:: bash # auto

  # set -e   # (1)
  # ceph fs quiesce fs1 sub1 sub2 sub3 --timeout=30 --expiration=10 --set-id="snapshots" --await # (2)
  # ceph fs subvolume snapshot create fs1 sub1 snap1-sub1  # (3)
  # ceph fs quiesce fs1 --set-id="snapshots" --await  # (4)
  # ceph fs subvolume snapshot create fs1 sub2 snap1-sub2  # (3)
  # ceph fs quiesce fs1 --set-id="snapshots" --await  # (4)
  # ceph fs subvolume snapshot create fs1 sub3 snap1-sub3  # (3)
  # ceph fs quiesce fs1 --set-id="snapshots" --release --await  # (5)

.. warning:: This example uses arbitrary timeouts to convey the concept. In real life, the values must be carefully
  chosen in accordance with the actual system requirements and specifications.

The goal of the script is to take consistent snapshots of 3 subvolumes.
We begin by setting the bash ``-e`` option `(1)` to exit this script if any or the following commands
returns with a non-zero status.

We go on requesting an I/O pause for the three subvolumes `(2)`. We set our timeouts allowing
the system to spend up to 30 seconds reaching the quiesced state across all members
and stay quiesced for up to 10 seconds before the quiesce expires and the I/O
is resumed. We also specify ``--await`` to only proceed once the quiesce is reached.

We then proceed with a set of command pairs that take the next snapshot and call ``--await`` on our set
to extend the expiration timeout for 10 more seconds `(3,4)`. This approach gives us up to 10 seconds
for every snapshot, but also allows taking as many snapshots as we need without losing the I/O pause,
and with it - consistency. If we wanted, we could update the `expiration` every time we called for await.

If any of the snapshots gets stuck and takes longer than 10 seconds to complete, then the next call
to ``--await`` will return an error since the set will be `EXPIRED` which is not an awaitable state.
This limits the impact on the applications in the bad case scenarios.

We could have set the `expiration` timeout to 30 at the beginning `(2)`, but that would mean that
a single stuck snapshot would keep the applications pending for all this time.

If Version
~~~~~~~~~~

Sometimes, it's not enough to just observe the successful quiesce or release. The reason could be
a concurrent change of the set by another client. Consider this example:

.. prompt:: bash # auto

  # ceph fs quiesce fs1 sub1 sub2 sub3 --timeout=30 --expiration=60 --set-id="snapshots" --await  # (1)
  # ceph fs subvolume snapshot create fs1 sub1 snap1-sub1  # (2)
  # ceph fs subvolume snapshot create fs1 sub2 snap1-sub2  # (3)
  # ceph fs subvolume snapshot create fs1 sub3 snap1-sub3  # (4)
  # ceph fs quiesce fs1 --set-id="snapshots" --release --await  # (5)

The sequence looks good, and the release `(5)` completes successfully. However, it could be that
before snap for sub3 `(4)` is taken, another session excludes sub3 from the set, resuming its I/Os

.. prompt:: bash # auto

  # ceph fs quiesce fs1 --set-id="snapshots" --exclude sub3

Since removing a member from a set doesn't affect its `QUIESCED` state, the release command `(5)`
has no reason to fail. It will ack the two unexcluded members sub1 and sub2 and report success.

In order to address this or similar problems, the quiesce command supports an optimistic concurrency
mode. To activate it, one needs to pass an ``--if-version=<version>`` that will be compared
to the set's db version and the operation will only proceed if the values match. Otherwise, the command
will not be executed and the return status will be ``ESTALE``.

It's easy to know which version to expect of a set, since every command that modifies a set will return
this set on the stdout, regardless of the exit status. In the examples above one can notice that every
set carries a ``"version"`` property which gets updated whenever this set is modified, explicitly
by the user or implicitly during

In the example at the beginning of this subsection, the initial quiesce command `(1)` would have returned
the newly created set with id ``"snapshots"`` and some version, let's say ``13``. Since we don't expect any other
changes to the set while we are making snapshots with the commands `(2,3,4)`, the release command `(5)`
could have looked like

.. prompt:: bash # auto

  # ceph fs quiesce fs1 --set-id="snapshots" --release --await --if-version=13 # (5)

This way, the result of the release command would have been ``ESTALE`` instead of 0, and we would
know that something wasn't right with the quiesce set and our snapshots might not be consistent.

.. tip:: When ``--if-version`` and the command returns ``ESTALE``, the requested action is **not** executed.
  It means that the script may want to execute some unconditional command on the set to adjust its state
  according to the requirements.

There is another use of the ``--if-version`` argument which could come handy for automation software.
As we have discussed earlier, it is possible to create a new quiesce set with a given set id. Drivers like
the CSI for Kubernetes could use their internal request id to eliminate the need to keep an additional mapping
to the quiesce set id. However, to guarantee uniqueness, the driver may want to verify that the set is
indeed new. For that, ``if-version=0`` may be used, and it will only create the new set if no other
set with this id was present in the database

.. prompt:: bash # auto

  # ceph fs quiesce fs1 sub1 sub2 sub3 --set-id="external-id" --if-version=0


.. _disabling-volumes-plugin:

Disabling Volumes Plugin
------------------------
By default the volumes plugin is enabled and set to ``always on``. However, in
certain cases it might be appropriate to disable it. For example, when a CephFS
is in a degraded state, the volumes plugin commands may accumulate in the Manager
instead of getting served. Which eventually causes policy throttles to kick in
and the Manager becomes unresponsive.

In this event, the volumes plugin can be disabled even though it is an
``always on`` module in the Manager. To do so, run
``ceph mgr module force disable volumes --yes-i-really-mean-it`` (Squid 19.2.3
and later releases). Do note that this command will disable operations and
remove commands of the volumes plugin since it will disable all CephFS services
on the cluster accessed through this plugin.

Before resorting to a measure as drastic as this, it is a good idea to try less
drastic measures and then assess if the file system experience has improved due
to it. One example of such less drastic measure is to disable asynchronous
threads launched by volumes plugins for cloning and purging trash. For details
on these see: :ref:`Pause Purge threads<pause-purge-threads>` and :ref:`Pause Clone Threads<pause-clone-threads>`.



.. note:: Before Squid 19.2.4, pool namespaces for CephFS subvolumes had names
   of the form "fsvolumens_<subvol-name>". However, this could lead to a
   namespace clash when two subvolumes with the same name were located in
   different subvolume groups. Squid 19.2.4 and later, and all Tentacle and
   later releases, use the format "fsvolumens__<subvol-grp-name>_<subvol-name>".


.. _manila: https://github.com/openstack/manila
.. _CSI: https://github.com/ceph/ceph-csi
