.. _mgr-smb:

=============================
File System Shares Over SMB
=============================

CephFS access can be provided to clients using the `SMB protocol`_ via the
`Samba suite`_ and `samba-container`_ images - managed by Ceph.

The ``smb`` Manager module provides an interface for deploying and controlling
clusters of Samba services as well as managing SMB shares. In the ``smb``
Manager module a cluster is a logical management unit that may map to one or
more managed Samba service - by itself a cluster may or may not be using any
high-availability mechanisms.

If the module is not already enabled on your cluster you can enable by running
``ceph mgr module enable smb``.

There are two ways of interacting with the ``smb`` module. The :ref:`imperative
method <mgr-smb-imperative>` uses commands like ``ceph smb cluster create ...``
and ``ceph smb share rm ...`` and should be very familiar to those who have
used Ceph's ``nfs`` Manager module on the command line. The :ref:`declarative
method <mgr-smb-declarative>` uses the command ``ceph smb apply`` to process
"resource descriptions" specified in YAML or JSON. This method should be
familiar to those who have used Ceph orchestration with cephadm, just using
SMB-specific resource types.

.. note::
   Ceph-managed Samba only supports SMB2 and SMB3 versions of the protocol.
   The SMB1 version of the protocol, sometimes known as CIFS, is not supported.
   Some systems, such as the Linux kernel, provide tooling for both SMB1 and SMB2+
   under the CIFS moniker. Check the documentation of the software packages used
   to ensure they support SMB2+ regardless of how the tool is named.

.. note::
   At this time, the ``smb`` Manager module requires cephadm orchestration. It
   does not function without orchestration.

.. _SMB protocol: https://en.wikipedia.org/wiki/Server_Message_Block

.. _Samba suite: https://samba.org

.. _samba-container: https://github.com/samba-in-kubernetes/samba-container

.. _mgr-smb-imperative:

Management Commands - Imperative Style
======================================

Cluster Commands
----------------

Create Cluster
++++++++++++++

.. prompt:: bash #

   ceph smb cluster create <cluster_id> {user|active-directory} [--domain-realm=<domain_realm>] [--domain-join-user-pass=<domain_join_user_pass>] [--define-user-pass=<define_user_pass>] [--custom-dns=<custom_dns>] [--placement=<placement>] [--clustering=<clustering>] [--client-compat={default|macos}] [--password-filter=<password_filter>] [--password-filter-out=<password_filter_out>]

Create a new logical cluster, identified by the cluster ID value. The cluster
create command must specify the authentication mode the cluster will use. This
may either be one of:

- Custom users and groups, also known as a standalone server, with the ``user``
  keyword
- An Active Directory (AD) domain member server, with the ``active-directory``
  keyword

Options:

cluster_id
    A short string uniquely identifying the cluster
auth_mode
    One of ``user`` or ``active-directory``
domain_realm
    Required for ``active-directory`` clusters and ignored by ``user`` clusters.
    The domain/realm value identifying the AD domain. Required when choosing
    ``active-directory``
domain_join_user_pass
    Required for ``active-directory`` clusters and ignored by ``user`` clusters.
    A string in the form ``<username>%<password>`` that will be used to join
    Samba servers to the AD domain.
define_user_pass
    Optional. Ignored by ``active-directory`` clusters.
    A string of the form ``<username>%<password>`` that will be used for
    authentication in ``user`` ``auth_mode``. Can be specified multiple times to
    define more than one user.
custom_dns
    Optional. Can be specified multiple times. One or more IP addresses that
    will be applied to the Samba containers to override the default DNS
    resolver(s). This option is intended to be used when the host Ceph node is
    not configured to resolve DNS entries within AD domain(s).
placement
    Optional. A Ceph orchestration :ref:`placement specifier <orchestrator-cli-placement-spec>`
clustering
    Optional. Control if a cluster abstraction actually uses Samba's clustering
    mechanism.  The value may be one of ``default``, ``always``, or ``never``.
    A ``default`` value indicates that clustering should be enabled if the
    placement count value is any value other than 1. A value of ``always``
    enables clustering regardless of the placement count. A value of ``never``
    disables clustering regardless of the placement count. If unspecified,
    ``default`` is assumed.
client_compat
    Optional. One of ``default`` or ``macos``. Controls client-specific SMB
    features and optimizations. The ``default`` mode provides standard SMB
    behavior with broad compatibility. The ``macos`` mode enables macOS-specific
    features including Samba's fruit VFS module for proper handling of macOS and
    optimized settings for macOS clients. If unspecified, ``default`` is assumed.
public_addrs
    Optional. A string in the form of ``<ipaddress/prefixlength>[%<destination address>]``.
    Supported only when using Samba's clustering. Assign "virtual" IP addresses
    that will be managed by the clustering subsystem and may automatically move
    between nodes running Samba containers.  Can be specified multiple times to
    assign more than one public address to the SMB cluster.
password_filter
    Optional.  One of ``none`` or ``base64``. If the filter is ``none`` the
    password values on the command line are assumed to be plain text. If the
    filter is ``base64`` the password values are assumed to be obscured with
    base64 encoding the string. If ``--password-filter-out`` is not specified
    this filter will also be applied to the output.
password_filter_out
    Optional.  One of ``none``, ``base64``, or ``hidden``. If the filter is
    ``none``, the password fields in the output are emitted as plain text. If the
    filter is ``base64`` password fields will be obscured by base64 encoding
    the string.  If the filter is ``hidden``, the password values will be
    replaced by an invalid generic replacement string containing only asterisks.


Examples
~~~~~~~~

Create a cluster with two locally defined users:

.. prompt:: bash #

    ceph smb cluster create bob user \
        --define-user-pass=bob%Passw0rd1 \
        --define-user-pass=carol%Passw0rd2

Create a cluster with a single user and an explicit placement value for
cephadm (hosts labeled ``smb``):

.. prompt:: bash #

    ceph smb cluster create test1 user \
        --define-user-pass=test%Passw0rd1 \
        --placement="label:smb"

Create a cluster connected to an active directory system. Use a custom DNS
server:

.. prompt:: bash #

    ceph smb cluster create test2 active-directory \
        --domain-realm=MYDOM.EXAMPLE.ORG \
        --domain-join-user-pass=Administrator%Ph0nyPassw0rd \
        --custom-dns=192.168.76.210


Create a cluster connected to an active directory system, similar to the
previous example. Set three CTDB public address values and a custom placement:

.. prompt:: bash #

    ceph smb cluster create test3 active-directory \
        --domain-realm=MYDOM.EXAMPLE.ORG \
        --domain-join-user-pass=Administrator%Ph0nyPassw0rd \
        --custom-dns=192.168.76.210 \
        --public-address=192.168.76.110/24 \
        --public-address=192.168.76.111/24 \
        --public-address=192.168.76.112/24 \
        --placement="3 label:smb"

Create a cluster for macOS clients with user authentication:

.. prompt:: bash #

    ceph smb cluster create mac_cluster user \
        --define-user-pass=macuser%Passw0rd1 \
        --client-compat=macos \
        --placement="label:smb"


Update Cluster QoS
++++++++++++++++++

.. prompt:: bash #

   ceph smb cluster update cephfs qos <cluster_id> [--read-iops-limit=<int>] [--write-iops-limit=<int>] [--read-bw-limit=<str>] [--write-bw-limit=<str>] [--read-burst-mult=<int>] [--write-burst-mult=<int>]

Update Quality of Service (QoS) settings for all CephFS-backed shares within a cluster. This command applies the same per-share QoS limits to every share in the specified cluster that has CephFS storage configured. This is particularly useful for clusters with many shares that require uniform QoS policies.

Options: See :ref:`qos-parameters` for detailed descriptions of all QoS parameters.

Examples:

Apply the same IOPS limits to all shares in a cluster:

.. prompt:: bash #

   ceph smb cluster update cephfs qos prod \
     --read-iops-limit=1000 \
     --write-iops-limit=500

Apply bandwidth limits with human-readable units to all shares:

.. prompt:: bash #

   ceph smb cluster update cephfs qos prod \
     --read-bw-limit="10M" \
     --write-bw-limit="5M"

Apply QoS limits with burst multipliers to all shares:

.. prompt:: bash #

   ceph smb cluster update cephfs qos prod \
     --read-iops-limit=100 \
     --write-iops-limit=200 \
     --read-burst-mult=20 \
     --write-burst-mult=15

Disable QoS for all shares in a cluster:

.. prompt:: bash #

   ceph smb cluster update cephfs qos prod \
     --read-iops-limit=0 \
     --write-iops-limit=0 \
     --read-bw-limit=0 \
     --write-bw-limit=0


Update Cluster Client Compatibility
++++++++++++++++++++++++++++++++++++

.. prompt:: bash #

   ceph smb cluster update client-compat {default|macos} <cluster_id>

Update the client compatibility mode for an SMB cluster. This setting controls whether client-specific SMB features and optimizations are enabled.

The client compatibility mode determines how the Samba server is configured to optimize for specific client types:

- ``default``: Standard SMB behavior without client-specific optimizations. This is the default mode and provides broad compatibility with all SMB clients.
- ``macos``: Enable macOS-specific features including the Samba's fruit VFS module for proper handling of macOS metadata and optimized settings for macOS clients.

When ``macos`` mode is enabled, the following features are automatically configured:

- Fruit VFS module for proper handling of macOS-specific file attributes
- Streams_xattr VFS module for extended attribute support

Options:

client_compat
    One of ``default`` or ``macos``
cluster_id
    A short string uniquely identifying the cluster


Examples
~~~~~~~~

Enable macOS compatibility mode for a cluster:

.. prompt:: bash #

   ceph smb cluster update client-compat macos mycluster

Revert to default (standard) compatibility mode:

.. prompt:: bash #

   ceph smb cluster update client-compat default mycluster

.. note::
   The ``macos`` compatibility mode is recommended when the primary clients accessing the SMB shares are macOS systems. Otherwise default mode is recommended.



Remove Cluster
++++++++++++++

.. prompt:: bash #

   ceph smb cluster rm <cluster_id> [--recursive] [--wildcard] [--password-filter=<password_filter>]

Remove a logical SMB cluster from the Ceph cluster.

Options:

cluster_id
    A ``cluster_id`` value identifying a cluster resource
recursive
    If the ``--recursive`` flag is included in the command, the cluster
    and the shares contained by that cluster will be automatically
    removed.
wildcard
    If the ``--wildcard`` flag is included in the command, the ``cluster_id``
    value will be treated as a glob_ style wildcard. All clusters with an ID
    matching the glob pattern will be removed.
password_filter
    Optional. One of ``none``, ``base64``, or ``hidden``. If the filter is
    ``none`` the password fields in the output are emitted as plain text. If
    the filter is ``base64``, password fields will be obscured by base64
    encoding the string.  If the filter is ``hidden``, the password values will
    be replaced by an invalid generic replacement string containing only
    asterisks.


List Clusters
++++++++++++++

.. prompt:: bash #

   ceph smb cluster ls [--format=<format>]

Print a listing of cluster IDs. The output defaults to JSON, select YAML
encoding with the ``--format=yaml`` option.


Share Commands
--------------

Create Share
++++++++++++

.. prompt:: bash #

   ceph smb share create <cluster_id> <share_id> <cephfs_volume> <path> [--share-name=<share_name>] [--subvolume=<subvolume>] [--readonly] [--case-insensitive=<case_insensitive>] [--acl-support={default,disabled}]

Create a new SMB share, hosted by the named cluster, that maps to the given
CephFS volume and path.

Options:

cluster_id
    A short string uniquely identifying the cluster
share_id
    A short string uniquely identifying the share
cephfs_volume
    The name of the CephFS volume to be shared
path
    A path relative to the root of the volume and/or subvolume
share_name
    Optional. The public name of the share, visible to clients. If not provided,
    the ``share_id`` will be used automatically
subvolume
    Optional. A subvolume name in the form ``[<subvolumegroup>/]<subvolume>``.
    The option causes the path to be relative to the CephFS subvolume
    specified.
readonly
    Creates a read-only share
case_insensitive
    Optional.  Configures behavior with regards to checking or enforcing that
    the CephFS subvolume is configured for case insensitive operation. The
    value may be one of ``warn`` (the default), ``ignore``, or ``require``.
    See the description for the `case_insensitive`_ field of the share spec
    for details.
acl_support
    Optional. Configures NTFS-style ACL behavior. The value may be one of
    ``default`` or ``disabled``. If not given the cluster's default is used.
    See the description for the `acl_support`_ field of the share spec for
    details.


Examples
~~~~~~~~

Create a share using the subvolume ``photos`` in the subvolumegroup ``company``:

.. prompt:: bash #

    ceph smb share create test1 pics cephfs --subvolume=company/photos --path=/

Create a share similar to the example above with a customized name:

.. prompt:: bash #

    ceph smb share create test1 pics cephfs \
        --subvolume=company/photos --path=/  --share-name="Company Photos"

Create a share at the root of a CephFS volume (not generally recommended):

.. prompt:: bash #

    ceph smb share create test1 rootie cephfs --path=/

Create a read-only share at a custom path in the CephFS volume:

.. prompt:: bash #

    ceph smb share create test1 plans cephfs \
        --path=/qbranch/top/secret/plans --readonly


Create RGW Share
++++++++++++++++

.. prompt:: bash #

   ceph smb share create rgw <cluster_id> <share_id> <bucket> [--share-name=<share_name>] [--user-id=<user_id>] [--readonly] [--acl-support={default,disabled}]

Create a new SMB share, hosted by the named cluster, that maps to a RADOS
Gateway (RGW) bucket. This allows S3-compatible object storage to be accessed
via the SMB protocol.

Options:

cluster_id
    A short string uniquely identifying the cluster
share_id
    A short string uniquely identifying the share
bucket
    The name of the RGW bucket to be shared
share_name
    Optional. The public name of the share, visible to clients. If not provided,
    the ``share_id`` will be used automatically
user_id
    Optional. The RGW user ID that owns the bucket, or a user that belongs to
    the RGW account that owns the bucket. If not provided, the system will
    attempt to determine the bucket owner automatically. This is not possible
    for buckets owned by an RGW account; ``user_id`` must be given for those.
readonly
    Creates a read-only share
acl_support
    Optional. Configures NTFS-style ACL behavior. The value may be one of
    ``default`` or ``disabled``. If not given the cluster's default is used.
    See the description for the `acl_support`_ field of the share spec for
    details.

.. note::

   The RGW user used for a share must be the owner of the bucket (or, for
   buckets owned by an RGW account, a user of that account). Creating a
   share, or changing the user of a credential used by a share, fails if the
   user does not own the bucket. Updating the keys of a credential without
   changing its user does not re-check bucket ownership.

Examples
~~~~~~~~

Create a share for an RGW bucket:

.. prompt:: bash #

    ceph smb share create rgw test1 photos my-photos-bucket

Create a share with a custom name and a specific user:

.. prompt:: bash #

    ceph smb share create rgw test1 photos my-photos-bucket \
        --share-name="Photo Archive" --user-id=s3user

Create a tenant-aware RGW share (for multi-tenant RGW deployments):

.. prompt:: bash #

    ceph smb share create rgw test1 photos my-photos-bucket \
        --share-name="Tenant Photos" --user-id='mytenant$s3user'


.. _qos-parameters:

QoS Parameters
++++++++++++++

The following Quality of Service (QoS) parameters are available for CephFS-backed shares.
All parameters are optional and can be used independently.

read_iops_limit
    Optional integer. Maximum number of read operations per second (0 = disabled).

    Valid range: ``0`` to ``1,000,000``. Values above this will be capped.
write_iops_limit
    Optional integer. Maximum number of write operations per second (0 = disabled).

    Valid range: ``0`` to ``1,000,000``. Values above this will be capped.
read_bw_limit
    Optional string. Maximum allowed bandwidth for read operations (0 = disabled).
    This can be specified as a plain integer representing bytes per second, or as a
    human-readable string with bytes per second as a unit.

    Example: ``"1M"`` = 1 MiB/s (1,048,576 bytes/s).

    Valid range: ``0`` to ``1 << 40`` (≈1 T). Numeric values above this will be capped.
write_bw_limit
    Optional string. Maximum allowed bandwidth for write operations (0 = disabled).
    This can be specified as a plain integer representing bytes per second, or as a
    human-readable string with bytes per second as a unit.

    Example: ``"1M"`` = 1 MiB/s (1,048,576 bytes/s).

    Valid range: ``0`` to ``1 << 40`` (≈1 T). Numeric values above this will be capped.
read_burst_mult
    Optional integer. Burst multiplier for read operations (value ÷ 10 = multiplier),
    allowing temporary bursts above the configured limit.

    Example: ``20`` = 2* the configured limit.

    Range: ``10`` to ``100`` (1* to 10*), default: ``15`` (1.5*).
write_burst_mult
    Optional integer. Burst multiplier for write operations (value ÷ 10 = multiplier),
    allowing temporary bursts above the configured limit.

    Example: ``20`` = 2* the configured limit.

    Range: ``10`` to ``100`` (1* to 10*), default: ``15`` (1.5*).

Behavior:

- All limits are optional
- Setting a limit to ``0`` disables that specific QoS limit
- Setting all four limits (IOPS and bandwidth) to ``0`` completely removes QoS configuration
- Burst multipliers only apply when their corresponding limit is enabled (non-zero)
- Bandwidth limits can be specified with human-readable units (e.g., ``"10M"``, ``"5G"``)
- Burst multipliers are expressed in tenths (e.g., ``15`` = 1.5*, ``20`` = 2*, ``30`` = 3*)


Burst Behavior
--------------

The burst multiplier allows short-term I/O bursts above your configured limits.
For example, if you set ``read_iops_limit = 1000`` and ``read_burst_mult = 20``,
your share can handle bursts up to 2000 read operations per second for short
periods, while maintaining an average of 1000 IOPS over time.

This is useful for workloads that have occasional spikes in activity. The
appropriate burst multiplier depends on your workload - higher values allow
larger bursts but may temporarily consume more resources.

.. note::
   The burst multiplier only affects short-term spikes. The long-term average
   throughput remains limited by your configured IOPS and bandwidth limits.


Update Share QoS
++++++++++++++++

.. prompt:: bash #

   ceph smb share update cephfs qos <cluster_id> <share_id> [--read-iops-limit=<int>] [--write-iops-limit=<int>] [--read-bw-limit=<str>] [--write-bw-limit=<str>] [--read-burst-mult=<int>] [--write-burst-mult=<int>]

Update Quality of Service (QoS) settings for a CephFS-backed share. This allows administrators to apply per-share rate limits on SMB input/output (I/O) operations, specifically limits on IOPS (Input/Output Operations per Second) and bandwidth (in bytes per second) for both read and write operations. Additionally, burst multipliers can be configured to allow temporary bursts above the configured limits.

Options: See :ref:`qos-parameters` for detailed descriptions of all QoS parameters.

Examples:

Set QoS limits with burst multipliers for a share:

.. prompt:: bash #

   ceph smb share update cephfs qos foo bar \
     --read-iops-limit=100 \
     --write-iops-limit=200 \
     --read-bw-limit="10M" \
     --write-bw-limit="20M" \
     --read-burst-mult=20 \
     --write-burst-mult=15

In this example:

- Read burst multiplier of 20 means 2* the read IOPS limit (allowing bursts up to 200 read IOPS)
- Write burst multiplier of 15 means 1.5* the write IOPS limit (allowing bursts up to 300 write IOPS)

Disable QoS for a share:

.. prompt:: bash #

   ceph smb share update cephfs qos foo bar \
     --read-iops-limit=0 \
     --write-iops-limit=0 \
     --read-bw-limit=0 \
     --write-bw-limit=0


Remove Share
++++++++++++

.. prompt:: bash #

   ceph smb share rm <cluster_id> <share_id> [--wildcard]

Remove an SMB Share from the cluster.

Options:

cluster_id
    A ``cluster_id`` value identifying a cluster resource that contains
    the share resource
share_id
    A ``share_id`` value identifying the specific share within a cluster
wildcard
    If the ``--wildcard`` flag is included in the command, the ``share_id``
    value will be treated as a glob_ style wildcard. All shares with an ID
    matching the glob pattern will be removed.

.. _glob: https://docs.python.org/3/library/fnmatch.html

.. note::

   If a share references a CephFS subvolume that no longer exists for
   example it was removed with ``ceph fs subvolume rm``, that share is left
   out of the cluster configuration. The remaining shares are still
   published, so ``ceph smb share create`` and ``ceph smb share rm`` continue
   to work. The command succeeds and the affected share is reported under
   ``additional_results`` in the output, for example:

   .. code-block:: json

      {
        "resource": {"resource_type": "ceph.smb.share", "share_id": "share11"},
        "state": "removed",
        "additional_results": [
          {
            "msg": "Subvolume issue for cluster 'smb2' with share 'share10'. ...",
            "success": false,
            "cluster_id": "smb2",
            "share_id": "share10",
            "subvolume_id": "sv10"
          }
        ],
        "success": true
      }

   The report is repeated on every change to that cluster until the stale
   share is removed with ``ceph smb share rm`` or its subvolume is restored.
   Re-applying an unchanged stale share (for example a full spec passed to
   ``ceph smb apply``) is accepted. Changing a stale share, such as with
   ``ceph smb share update cephfs qos``, or creating a new share that points
   at a missing subvolume is rejected.
   Failures that may be transient, such as a timeout, are not treated this
   way and abort the update instead.

List Shares
+++++++++++

.. prompt:: bash #

   ceph smb share ls <cluster_id> [--format=<format>]

Print a listing of share IDs. The output defaults to JSON, select YAML
encoding with the ``--format=yaml`` option.

.. _mgr-smb-declarative:

Management Commands - Declarative Style
=======================================

In addition to the basic imperative management commands, the ``smb`` Manager
module supports configuration using declarative resource specifications.
Resource specifications can be written in either JSON or YAML. These resource
specifications can be applied to the cluster using the ``ceph smb apply``
command, for example:

.. prompt:: bash #

   ceph smb apply -i /path/to/resources.yaml

In addition to the resource specification, the ``apply`` sub-command accepts
options that control how the input and output of the command behave:

.. prompt:: bash #

   ceph smb apply [--format=<format>] [--password-filter=<password_filter>] [--password-filter-out=<password_filter_out>] -i <input>

Options:

format
    One of ``json`` (the default) or ``yaml``. Output format can be
    selected independent of the input format.
password_filter
    Optional. One of ``none`` or ``base64``. If the filter is ``none``, the
    password fields in the input are assumed to be plain text. If the filter is
    ``base64``, the password fields are assumed to be obscured with
    base64 encoding the string. If ``--password-filter-out`` is not specified,
    this filter will also be applied to the output.
password_filter_out
    Optional. One of ``none``, ``base64``, or ``hidden``. If the filter is
    ``none``, the password fields in the output are emitted as plain text. If
    the filter is ``base64``, password fields will be obscured by base64
    encoding the string.  If the filter is ``hidden``, the password values will
    be replaced by an invalid generic replacement string containing only
    asterisks.
input
    A file name or ``-`` to use the standard input (aka ``stdin``).


Resources that have already been applied to the Ceph cluster configuration can
be viewed using the ``ceph smb show`` command. For example:

.. prompt:: bash #

   ceph smb show ceph.smb.cluster.cluster1

The ``show`` command can show all resources, resources of a given type, or specific
resource items. Options can be provided that control the output of the command.

.. prompt:: bash #

   ceph smb show [resource_name...] [--format=<format>] [--results=<results>] [--password-filter=<password_filter>]

Options:

resource_name
    One or more strings specifying a resource or resource type. See description below.
format
    One of ``json`` (the default) or ``yaml``.
results
    One of ``collapsed`` (the default) or ``full``. When set to ``collapsed``,
    the output of the command will show only the resource JSON/YAML of
    a single item if a single item is found. When set to ``full``, even if a
    single item is found, the output will always include a wrapper object like
    (in pseudo-JSON): ``{"resources": [...Resource objects...]}``.
password_filter
    Optional. One of ``none``, ``base64``, or ``hidden``. If the filter is
    ``none``, the password fields in the output are emitted as plain text. If
    the filter is ``base64``, password fields will be obscured by base64
    encoding the string.  If the filter is ``hidden``, the password values will
    be replaced by an invalid generic replacement string containing only
    asterisks.

``resource_name`` arguments can take the following forms:

- ``ceph.smb.cluster``: Show all cluster resources
- ``ceph.smb.cluster.<cluster_id>``: Show specific cluster with given cluster ID
- ``ceph.smb.share``: Show all share resources
- ``ceph.smb.share.<cluster_id>``: Show all share resources part of the given
  cluster
- ``ceph.smb.share.<cluster_id>.<share_id>``: Show specific share resource with
  the given cluster and share ids
- ``ceph.smb.usersgroups``: Show all Users & Groups resources
- ``ceph.smb.usersgroups.<users_goups_id>``: Show a specific Users & Groups
  resource
- ``ceph.smb.join.auth``: Show all join auth resources
- ``ceph.smb.join.auth.<auth_id>``: Show a specific join auth resource

For example:

.. prompt:: bash #

   ceph smb show ceph.smb.cluster.bob ceph.smb.share.bob

Will show one cluster resource (if it exists) for the cluster "bob" as well as
all share resources associated with the cluster "bob".

.. note::
    The ``show`` subcommand prints out resources in the same form that the
    ``apply`` command accepts, making it possible to "round-trip" values
    between show and apply.


.. _smb-availability:

Availability Policy
-------------------

Persistent handles allow SMB clients to retain open file handles across server
outages. They are supported for CephFS-backed shares and are disabled by default.

Configure availability and durability declaratively in cluster and share
resources using ``ceph smb apply``. There are no dedicated create or update
command options for these settings.

Set ``share_defaults.availability.persistent_handles`` on a cluster to enable
persistent handles by default for its CephFS shares. A share can override this
setting with an explicit ``true`` or ``false`` in its own
``availability.persistent_handles`` field. An omitted or ``null`` share value
inherits the default; an unset default means ``false``.
To remove a share override and resume inheritance, apply the share resource
with ``availability.persistent_handles`` omitted or set to ``null``.

An enabled share default also enables global server support immediately, even
if the cluster has no shares or all current shares explicitly opt out. This
reserves global support so that future shares can inherit the enabled default.
Global support remains enabled while the share default or any CephFS share
requires it. Durability is configured separately with the direct cluster field
``persistent_handles_durability``; it is not a share default.

Initial enablement is allowed before first orchestration, using the cluster's
share default or an explicitly enabled CephFS share. A new empty cluster is not
deployed, so its first share may enable persistent handles later.

After orchestration starts, additional shares can be enabled only while global
support remains enabled. Removing the final requirement disables global support
and prevents re-enablement. To replace the last enabled share, apply its removal
and the new enabled share together.

Orchestration history is retained until cluster deletion, even after all shares
are removed or services stop. Clusters with unknown history retain the same
restriction as already-orchestrated clusters.

For example, enable persistent handles by default while excluding one share:

.. code-block:: yaml

    - resource_type: ceph.smb.cluster
      cluster_id: example
      auth_mode: user
      user_group_settings:
        - source_type: empty
      share_defaults:
        availability:
          persistent_handles: true
      persistent_handles_durability: full_outage
    - resource_type: ceph.smb.share
      cluster_id: example
      share_id: available
      cephfs:
        volume: cephfs
        path: /available
    - resource_type: ceph.smb.share
      cluster_id: example
      share_id: ordinary
      cephfs:
        volume: cephfs
        path: /ordinary
      availability:
        persistent_handles: false

RGW shares do not inherit availability settings. They must omit ``availability``
or set it to ``null``; any other value, including an empty object, is rejected.

The cluster-only ``persistent_handles_durability`` option selects the failure
coverage for clustered Samba:

``full_outage``
    The default. Choose this when persistent handles must survive an outage
    of every SMB node at the same time, including a planned shutdown of the
    whole cluster for maintenance or an unplanned simultaneous outage.
    Samba maintains an on-disk backup of handle state so it can restore that
    state when the cluster returns. Each handle-state change adds a
    cluster-wide transaction and a stable-storage synchronization on every
    node, increasing overhead.
``partial_outage``
    Choose this when handles only need to survive outages that leave at least
    one SMB node running, such as an individual node crash, rolling restart,
    or loss of all but one node. Handle state is kept on every node without
    the on-disk backup, avoiding its additional transaction and storage
    synchronization overhead. Persistent handles are lost if all SMB nodes
    are down at the same time, including during full-cluster maintenance.

Durability can be configured even when persistent handles are disabled, but it
takes effect only when both persistent handles and Samba clustering are enabled.
It does not enable persistent handles and cannot be overridden by shares. The
effective policy can be changed through ``apply`` before first orchestration,
including in the same batch that adds the first share; omission means
``full_outage``.
After orchestration is first submitted, the effective policy cannot change,
even if submission fails, persistent handles are disabled, or all shares are
removed. Unknown orchestration history also prevents changes. Samba selects
the database backup behavior when opening its databases; a configuration
reload cannot safely switch that behavior.

Enabling persistent handles adds overhead and can reduce performance. Commands
return a performance warning when applying enabled availability settings.

.. important::
   Disabling affects new connections. It does not revoke existing persistent
   handles or update existing client connections. Plan client disconnections
   if immediate enforcement is required. Availability updates do not
   automatically restart the SMB service.


Composing Resource Specifications
---------------------------------

A resource specification is made up of one or more Ceph SMB resource
descriptions written in either JSON or YAML formats. More than one resource
can be specified if the resources are contained within a JSON/YAML *list*,
or a JSON/YAML object containing the key ``resources`` with a corresponding
*list* value containing the resources. Additionally, a YAML specification
may consist of a series of YAML documents each containing a resource.

An example YAML based simple list looks like the following:

.. code-block:: yaml

    - resource_type: ceph.smb.cluster
      cluster_id: rhumba
      # ... other fields skipped for brevity ...
    - resource_type: ceph.smb.cluster
      cluster_id: salsa
      # ... other fields skipped for brevity ...
    - resource_type: ceph.smb.share
      cluster_id: salsa
      share_id: foo
      # ... other fields skipped for brevity ...


An example JSON based simple list looks like the following:

.. code-block:: json

    [
      {"resource_type": "ceph.smb.cluster",
       "cluster_id": "rhumba",
       "...": "... other fields skipped for brevity ..."
      },
      {"resource_type": "ceph.smb.cluster",
       "cluster_id": "salsa",
       "...": "... other fields skipped for brevity ..."
      },
      {"resource_type": "ceph.smb.share",
       "cluster_id": "salsa",
       "share_id": "foo",
       "...": "... other fields skipped for brevity ..."
      }
    ]

An example YAML based resource list looks like the following:

.. code-block:: yaml

    resources:
      - resource_type: ceph.smb.cluster
        cluster_id: rhumba
        # ... other fields skipped for brevity ...
      - resource_type: ceph.smb.cluster
        cluster_id: salsa
        # ... other fields skipped for brevity ...
      - resource_type: ceph.smb.share
        cluster_id: salsa
        share_id: foo
        # ... other fields skipped for brevity ...


An example JSON based resource list looks like the following:

.. code-block:: json

    {
      "resources": [
        {"resource_type": "ceph.smb.cluster",
         "cluster_id": "rhumba",
         "...": "... other fields skipped for brevity ..."
        },
        {"resource_type": "ceph.smb.cluster",
         "cluster_id": "salsa",
         "...": "... other fields skipped for brevity ..."
        },
        {"resource_type": "ceph.smb.share",
         "cluster_id": "salsa",
         "share_id": "foo",
         "...": "... other fields skipped for brevity ..."
        }
      ]
    }

An example YAML resource list consisting of multiple documents looks like
the following:

.. code-block:: yaml

    ---
    resource_type: ceph.smb.cluster
    cluster_id: rhumba
    # ... other fields skipped for brevity ...
    ---
    resource_type: ceph.smb.cluster
    cluster_id: salsa
    # ... other fields skipped for brevity ...
    ---
    resource_type: ceph.smb.share
    cluster_id: salsa
    share_id: foo
    # ... other fields skipped for brevity ...


Each individual resource description must belong to one of the types described
below.

.. note::
   For brevity, all following examples will use YAML only. Assume that the
   equivalent JSON forms are valid.

Cluster Resource
----------------

A cluster resource supports the following fields:

resource_type
    A literal string ``ceph.smb.cluster``
cluster_id
    A short string identifying the cluster
auth_mode
    One of ``user`` or ``active-directory``
intent
    One of ``present`` or ``removed``. If not provided, ``present`` is
    assumed. If ``removed``, all following fields are optional
domain_settings
    Object. Ignored/optional for ``user`` auth. Required for ``active-directory``

    Fields:

    realm
        Required string. AD domain/realm name
    join_sources
        Required list. Each element is an object with :ref:`join source fields
        <join-source-fields>`
user_group_settings
    List. Ignored/optional for ``active-directory``. Each element is an object
    with :ref:`user group source fields <user-group-source-fields>`
custom_dns
    Optional. List of IP addresses. One or more IP addresses that
    will be applied to the Samba containers to override the default DNS
    resolver(s). This option is intended to be used when the host Ceph node is
    not configured to resolve DNS entries within AD domain(s).
custom_ports
    Optional. A mapping of service names to port numbers that will override the
    default ports used for those services. The service names are:
    ``smb``, ``smbmetrics``, ``ctdb``, and ``remote-control``. If a service
    name is not present in the mapping, the default port will be used.

    For example, ``{"smb": 4455, "smbmetrics": 9009}`` will change the
    ports used by SMB for client access and the metrics exporter, but
    not change the port used by the CTDB clustering daemon.

    .. note:: Not all SMB clients are able to use alternate port numbers.

bind_addrs
    Optional. A list of objects indicating what IP address or IP network the
    SMB and related services may bind to. The fields described for these
    objects are mutually exclusive, but at least one field is required.
    (The behavior of this option changes when used with clustering and
    ``public_addrs``. See note below.)

    Fields:

    address
        Optional. A single IP address represented as a string. For example,
        ``192.168.7.50``.
    network
        Optional. A single IP network represented as a string. A network
        can be used to specify a range of many IP addresses. The network
        string always includes a "/" character before a prefix length.
        For example, ``192.168.7.0/24``.
placement
    Optional. A Ceph orchestration :ref:`placement specifier
    <orchestrator-cli-placement-spec>`.  Defaults to one host if not provided
clustering
    Optional. Control if a cluster abstraction actually uses Samba's clustering
    mechanism.  The value may be one of ``default``, ``always``, or ``never``.
    A ``default`` value indicates that clustering should be enabled if the
    placement count value is any value other than 1. A value of ``always``
    enables clustering regardless of the placement count. A value of ``never``
    disables clustering regardless of the placement count. If unspecified,
    ``default`` is assumed.
public_addrs
    List of objects; optional. Supported only when using Samba's clustering.
    Assign "virtual" IP addresses that will be managed by the clustering
    subsystem and may automatically move between nodes running Samba
    containers.
    (The behavior of this option changes when used with ``bind_addrs``. See
    note below.)

    Fields:

    address
        Required string. An IP address with a required prefix length (example:
        ``192.168.4.51/24``). This address will be assigned to one of the
        host's network interfaces and managed automatically.
    destination
        Optional. String or list of strings. A ``destination`` defines where
        the system will assign the managed IPs. Each string value must be a
        network address (example ``192.168.4.0/24``). One or more destinations
        may be supplied. The typical case is to use exactly one destination and
        so the value may be supplied as a string, rather than a list with a
        single item. Each destination network will be mapped to an interface on
        a host. Run ``cephadm list-networks`` for an example of these mappings.
        If destination is not supplied, the network is automatically determined
        using the address value supplied and taken as the destination.
persistent_handles_durability
    Optional cluster-level string: ``full_outage`` (default) or ``partial_outage``.
    Only takes effect with persistent handles and Samba clustering enabled.
    May be set while handles are disabled; does not enable them. Shares cannot
    override it. The effective policy can change before first orchestration,
    but not afterwards or when orchestration history is unknown.
    See :ref:`smb-availability`.
share_defaults:
    Optional. An object containing default values for configuring shares
    within the cluster. A value set here applies to all shares within
    this cluster unless that share explicitly sets the equivalent field
    in the share resource.

    Fields:

    acl_support
        Optional. Configures NTFS-style ACL behavior. The value may be one of
        ``default`` or ``disabled``. If not given ``default`` is assumed. See
        the description for the `acl_support`_ field of the share spec for
        details.
        This value may only be set once, on new clusters. See
        :ref:`smb-auth-id-mapping-perms` for more information on this topic.
    availability
        Optional object. Availability defaults for CephFS-backed shares only;
        RGW shares do not inherit this mapping.

        Fields:

        persistent_handles
            Optional boolean. Defaults to ``false``. Enables continuous
            availability on CephFS shares without an explicit override. Also
            enables global persistent-handle support even when there are no
            shares or all shares explicitly opt out, reserving support for
            future shares. Initial enablement is allowed before first
            orchestration. Durability is not a share default; configure it with
            the direct cluster field ``persistent_handles_durability``.
            See :ref:`smb-availability`.
remote_control
    Optional object. This object configures an SMB cluster to deploy an extra
    ``remote-control`` service. This service provides a gRPC server that
    can be used to enumerate connected clients and disconnect clients from
    shares. This service uses mTLS for authentication. By default, this service
    uses port 54445. The port can be configured using the ``custom_ports``
    parameter in the cluster resource. If the service is enabled and any of the
    ``cert``, ``key``, or ``ca_cert`` fields are not populated, mTLS will be
    disabled. Running the service with mTLS disabled is not recommended.
    Consult the :ref:`SMB Remote Control <smb-remote-control>` section for
    more details about the remote-control server and how to access it.

    Fields:

    enabled
        Optional boolean. If explicitly set to ``true`` or ``false``, this
        field will enable or disable the remote control service. If left
        unset, the service is automatically enabled if the TLS fields are filled.
    cert
        Optional object. The fields are described in :ref:`TLS source
        fields<tls-source-fields>`.
    key
        Optional object. The fields are described in :ref:`TLS source
        fields<tls-source-fields>`.
    ca_cert
        Optional object. The fields are described in :ref:`TLS source
        fields<tls-source-fields>`.
    locally_enabled
        Optional boolean. If set to ``true``, this field will enable the
        remote control service local listener. The local listener lets
        processes on the Ceph cluster host communicate with the remote
        control service independently of the default TCP/mTLS listener.
        The TLS certificates configuration values do not apply to this
        Unix socket listener.
keybridge
    Optional object. This object configures an SMB cluster to deploy an extra
    ``keybridge`` service. This service acts as a bridge between the Samba file
    server and external cryptographic and key management services. This can
    then be used to unlock CephFS subvolumes protected with FSCrypt. The
    configuration of the keybridge is based on ``scopes``. Each scope maps to
    a different mechanism for fetching keys.

    Fields:

    enabled
        Optional boolean. If explicitly set to ``true`` or ``false``, this
        field will enable or disable the keybridge service. If left
        unset, the service is automatically enabled if scopes are defined.
    scopes
        Optional list of objects. Each object in the list defines and configures
        a new keybridge scope. A scope of the type ``mem`` stores keys in
        memory and is only for testing and debugging. A scope of the type
        ``kmip`` proxies requests to KMIP servers.

        Fields:

        name
            String. The name of the scope defines the type and identification
            of the scope. The name takes the form ``<type>[.<sub_name>]``.
            Each name must be unique. Current types are ``mem`` and ``kmip``.
            Sub-names are only supported for ``kmip`` scope. The ``mem``
            scope is unique per cluster. If the sub-name is left off, the
            system will implicitly name the scope. This can be done only once
            per-type.
        kmip_hosts
            Optional list of strings. Required for type ``kmip``.
            Specify the hosts the ``kmip`` scope will proxy to. The host values
            may be DNS names or IPv4 or IPv6 addresses. An optional port value
            following a colon (``:``) is supported. For IPv6 addresses only:
            surround the address with square brackets before specifying the
            port (example: ``[2001:db8::cafe]:9999``).
        kmip_port
            Optional integer. Required for type ``kmip`` unless all host
            values include ports. Specify the port used for KMIP connections
            for host entries that do not specify a port.
        kmip_cert
            Optional object. Required for type ``kmip``.
            The fields are described in :ref:`TLS source fields<tls-source-fields>`.
        kmip_key
            Optional object. Required for type ``kmip``.
            The fields are described in :ref:`TLS source fields<tls-source-fields>`.
        kmip_ca_cert
            Optional object. Required for type ``kmip``.
            The fields are described in :ref:`TLS source fields<tls-source-fields>`.
    peer_policy
        Optional, one of ``restricted`` or ``unrestricted``.
        Used to control what processes the keybridge server will permit
        for access. This option is meant for testing and development only.
        If left unspecified, the default behavior is ``restricted``.
external_ceph_cluster:
    Optional object. The fields are described in :ref:`external Ceph cluster
    source fields<external-ceph-cluster-source-fields>`. This is an
    advanced option and should be used with caution.
debug_level:
    Optional object. Specify subsystem-based default logging level values.
    Supported keys are ``samba`` and ``ctdb``. Supported values include
    numbers (``1`` through ``10`` typically) or level names such as ``INFO``
    or ``DEBUG``. The system will translate names to numbers (for ``samba``)
    or vice-versa as needed. Example YAML snippet:
    ``debug_level: {smb: 8, ctdb: INFO}``.
custom_smb_global_options
    Optional mapping. Specify key-value pairs that will be directly added to
    the global ``smb.conf`` options (or equivalent) of a Samba server.  Do
    *not* use this option unless you are prepared to debug the Samba instances
    yourself.

    This option is meant for developers, feature investigators, and other
    advanced users to take more direct control of a share's options without
    needing to make changes to the Ceph codebase. Entries in this map should
    match parameters in ``smb.conf`` and their values. A special key
    ``_allow_customization`` must appear somewhere in the mapping with the
    value of ``i-take-responsibility-for-all-samba-configuration-errors`` as an
    indicator that the user is aware that using this option can easily break
    things in ways that the Ceph team can not help with. This special key will
    automatically be removed from the list of options passed to Samba.
client_compat
    Optional. One of ``default`` or ``macos``. Controls client-specific SMB
    features and optimizations. The ``default`` mode provides standard SMB
    behavior with broad compatibility. The ``macos`` mode enables macOS-specific
    features including Samba's fruit VFS module for proper handling of macOS and
    optimized settings for macOS clients. If unspecified, ``default`` is assumed.

.. warning::
   Setting the ``clustering`` option allows an administrator to choose exactly
   when Samba's CTDB clustering will be used. By default, the use of Samba's
   clustering is derived from the ``placement`` count.  If you choose to set
   ``clustering``, make sure you understand how clustering interacts with
   placement. In particular, be aware that running multiple instances of the
   same ``smb`` service without clustering enabled can cause unexpected behavior.

.. warning::
    The behavior of the system when combining ``bind_addrs`` and
    ``public_addrs`` on a cluster could lead to unexpected results. The ``smbd``
    process can only dynamically add/remove public addresses when assigned to
    monitor a network interface (e.g. ``eth0``) versus a specific address. If
    the network interface is assigned multiple addresses and those addresses
    overlap with a different SMB cluster it is possible the services may fail
    to start.  Currently, one must manually ensure that the interfaces used by
    an IP or network is exclusively used for that network to ensure SMB
    services start properly.


.. _join-source-fields:

A join source object supports the following fields:

source_type
    Optional. Must be ``resource`` if specified
ref
    String. Required for ``source_type: resource``. Must refer to the ID of a
    ``ceph.smb.join.auth`` resource

.. _user-group-source-fields:

A user group source object supports the following fields:

source_type
    Optional. One of ``resource`` (the default) or ``empty``
ref
    String. Required for ``source_type: resource``. Must refer to the ID of a
    ``ceph.smb.usersgroups`` resource

.. _tls-source-fields:

A TLS source object supports the following fields:

source_type
    Optional. Must be ``resource`` if specified
ref
    String. Required for ``source_type: resource``. Must refer to the ID of a
    ``ceph.smb.tls.credential`` resource


.. _external-ceph-cluster-source-fields:

An external Ceph cluster source object supports the following fields:

source_type:
    Optional. Must be ``resource`` if specified
ref:
    String. Required for ``source_type: resource``. Must refer to the ID of
    a ``ceph.smb.ext.cluster`` resource

.. note::
   The ``source_type`` ``empty`` is generally only for debugging and testing
   the module and should not be needed in production deployments.

The following is an example of a cluster configured for AD membership:

.. code-block:: yaml

    resource_type: ceph.smb.cluster
    cluster_id: tango
    auth_mode: active-directory
    domain_settings:
      realm: DOMAIN1.SINK.TEST
      join_sources:
        # this join source refers to a join auth resource with id "join1-admin"
        - source_type: resource
          ref: join1-admin
    custom_dns:
      - "192.168.76.204"
    placement:
      count: 1

The following is an example of a cluster configured for standalone operation:

.. code-block:: yaml

    resource_type: ceph.smb.cluster
    cluster_id: rhumba
    auth_mode: user
    user_group_settings:
      - source_type: resource
        ref: ug1
    placement:
      hosts:
        - node6.mycluster.sink.test

The following is an example of a cluster optimized for macOS clients:

.. code-block:: yaml

    resource_type: ceph.smb.cluster
    cluster_id: macshare
    auth_mode: user
    client_compat: macos
    user_group_settings:
      - source_type: resource
        ref: ug1
    placement:
      count: 1

An example cluster resource with intent to remove:

.. code-block:: yaml

    resource_type: ceph.smb.cluster
    cluster_id: rhumba
    intent: removed


Share Resource
--------------

A share resource supports the following fields:

resource_type
    A literal string ``ceph.smb.share``
cluster_id
    A short string identifying the cluster
share_id
    A short string identifying the share. Must be unique within a cluster
intent
    One of ``present`` or ``removed``. If not provided, ``present`` is assumed.
    If ``removed``, all following fields are optional
name
    Optional string. A longer name capable of supporting spaces and other
    characters that will be presented to SMB clients
readonly
    Optional boolean, defaulting to false. If true, no clients are permitted to
    write to the share
browseable
    Optional boolean, defaulting to true. If true, the share will be included in
    share listings visible to clients
comment
    Optional string. A single-line description used to provide human-readable
    explanation or notes about the share.
max_connections
    Optional integer. Specifies the maximum number of simultaneous client
    connections to a specific share. The default value is 0 and it indicates
    that there is no limit on the number of connections
availability
    Optional object. Configures availability for CephFS shares. RGW shares
    must omit this field or set it to ``null``.

    Fields:

    persistent_handles
        Optional boolean. Enables continuous availability for the share.
        If omitted or ``null``, inherits the cluster's
        ``share_defaults.availability.persistent_handles``
        value, defaulting to ``false``. An explicit ``false`` disables the
        feature for this share without disabling global support required by
        other shares or the cluster's share default. Durability is configured
        only with the cluster's direct ``persistent_handles_durability`` field.
        See :ref:`smb-availability` for restrictions.
_`acl_support`
    Optional. Configures NTFS-style ACL behavior. The value may be one of
    ``default`` or ``disabled``. If left unset the cluster's value (from
    share_defaults) is used.
    The ``default`` ACL support mode provides full NTFS-style ACL emulation.
    This is generally the behavior most SMB users want.
    The ``disabled`` ACL support mode disables NTFS-style ACL emulation and
    converts the native permissions of the underlying storage to be dynamically
    translated to NT-Style ACLs automatically.
    This value may only be set once, on new shares. See
    :ref:`smb-auth-id-mapping-perms` for more information on this topic.
cephfs
    Object. Configures CephFS-backed storage for the share. Either a ``cephfs``
    or ``rgw`` object must be specified, but not both.

    Fields:

    volume
        Required string. Name of the CephFS volume to use
    path
        Required string. Path within the volume or subvolume to share
    subvolumegroup
        Optional string. Name of a subvolumegroup to share
    subvolume
        Optional string. Name of a subvolume to share. If ``subvolumegroup`` is
        not set and this value contains exactly one ``/`` character, the
        subvolume field will automatically be split into
        ``<subvolumegroup>/<subvolume>`` parts for convenience.
    _`case_insensitive`
        Optional string. Configures behavior with regards to checking or
        enforcing that the CephFS subvolume is configured for case insensitive
        operation. The value may be one of ``warn``, ``ignore``, or ``require``.
        If unspecified the behavior is the same as ``warn``.

        When a Share is created using a subvolume that is case sensitive (case
        insensitive behavior was not enabled):

        ``warn``
            The system will emit a warning message that is part of the
            result object but allow the operation to continue.
        ``ignore``
            The system will ignore the case sensitivity setting and allow the
            operation to continue. No warning is emitted.
        ``require``
            The system will enforce the need for case insensitivity and
            fail the operation.

        Older versions of the system, before the option existed, behaved as
        if ``ignore`` was specified. The default of ``warn`` was chosen as
        this allows shares created before this setting to continue working
        while now informing of possible performance issues.
    provider
        Optional. Selects how CephFS storage should be provided to the share.
        The value may be one of ``samba-vfs``, ``samba-vfs/classic``,
        ``samba-vfs/new`` or ``samba-vfs/proxied``. If unspecified,
        ``samba-vfs`` is assumed.

        Selecting ``samba-vfs/new`` selects the new Samba VFS plugin to connect to
        CephFS and ``samba-vfs/proxied`` uses the new VFS plugin but routes the
        connections through a proxy. Using the proxy allows for a greater number of
        simultaneous client connections to the share, but it comes at the cost of
        performance. ``samba-vfs/classic`` uses the older Samba VFS plugin to
        connect to CephFS. ``samba-vfs`` automatically selects the preferred VFS
        based implementation, currently ``samba-vfs/proxied``. This option is
        suitable for the majority of use cases and can be left unspecified for most
        shares. When a proxied provider is in use, cephadm automatically
        deploys a ``cephfs-proxy`` sidecar next to each Samba instance;
        see :ref:`smb-cephfs-proxy`.
    qos
        Optional object. Quality of Service settings for the share.

        Fields:
        
        read_iops_limit
            Optional integer. Maximum number of read operations per second (0 = disabled).
            Valid range: ``0`` to ``1,000,000``. Values above this will be capped.
        write_iops_limit
            Optional integer. Maximum number of write operations per second (0 = disabled).
            Valid range: ``0`` to ``1,000,000``. Values above this will be capped.
        read_bw_limit
            Optional string. Maximum allowed bandwidth for read operations (0 = disabled).
            This can be specified as a plain integer representing bytes per second, or as a
            human-readable string with bytes per second as a unit.

            Example: ``"1M"`` = 1 MiB/s (1,048,576 bytes/s).

            Valid range: ``0`` to ``1 << 40`` (≈1 T). Numeric values above this will be capped.
        write_bw_limit
            Optional string. Maximum allowed bandwidth for write operations (0 = disabled).
            This can be specified as a plain integer representing bytes per second, or as a
            human-readable string with bytes per second as a unit.

            Example: ``"1M"`` = 1 MiB/s (1,048,576 bytes/s).

            Valid range: ``0`` to ``1 << 40`` (≈1 T). Numeric values above this will be capped.
        read_burst_mult
            Optional integer. Burst multiplier for read operations (value ÷ 10 = multiplier),
            allowing temporary bursts above the configured limit.

            Example: ``20`` = 2* the configured limit.

            Default: 15 (1.5*).
        write_burst_mult
            Optional integer. Burst multiplier for write operations (value ÷ 10 = multiplier),
            allowing temporary bursts above the configured limit.

            Example: ``20`` = 2* the configured limit.

            Default: 15 (1.5*).
    fscrypt_key
        Optional object. Configures the CephFS storage used by the share to
        enable FSCrypt. The FSCrypt key will be acquired using the keybridge
        service. The fields select the keybridge scope to use and the name
        of the key.

        Fields:

        scope
            String. A value matching one of the keybridge scopes defined for
            the cluster this share belongs to.
        name
            String. A value indicating what FSCrypt key to fetch. The specific
            value of the name depends on the scope being used.
rgw
    Object. Configures RADOS Gateway (RGW) backed storage for the share. Either
    a ``cephfs`` or ``rgw`` object must be specified, but not both. This allows
    S3-compatible object storage to be accessed via the SMB protocol.

    Fields:

    bucket
        Required string. The name of the RGW bucket to be shared
    user_id
        Optional string. The RGW user ID that owns the bucket, or a user that
        belongs to the RGW account that owns the bucket. If not provided, the
        system will automatically determine the bucket owner and fetch the
        necessary credentials. This is not possible for account-owned buckets;
        ``user_id`` must be given for those.
    credential_ref
        Optional string. The ``rgw_credential_id`` value of a
        ``ceph.smb.rgw.credential`` resource that contains RGW access and
        secret key values needed to use the given bucket.

restrict_access
    Optional boolean, defaulting to false. If true, the share will only permit
    access by users explicitly listed in ``login_control``.
login_control
    Optional list of objects.

    Fields:

    name
        Required string. Name of the user or group.
    category
        Optional. One of ``user`` (default) or ``group``.
    access
        One of ``read`` (alias ``r``), ``read-write`` (alias ``rw``), ``none``,
        or ``admin``. Specific access level to grant to the user or group when
        logging into this share. The ``none`` value denies access to the share
        regardless of the ``restrict_access`` value.
hosts_access
    Optional list of objects. Items in the ``hosts_access`` list are used to
    restrict the share to use by specific client addresses. If any ``allow``
    entries are found, all other hosts will be denied.

    Fields:

    access
        Required string. One of ``allow`` or ``deny``.
    address
        Optional string. Required if ``network`` field is not supplied. The
        string value must be either an IPv4 address or an IPv6 address. The
        specific host will be allowed or denied access to the share.
    network
        Optional string. Required if ``address`` field is not supplied. The
        string value must be either an IPv4 network or an IPv6 network (for
        example ``192.0.2.0/24``). If the client's IP address is found within
        the specified network, that host will be allowed or denied access to the
        share.
custom_smb_share_options
    Optional mapping. Specify key-value pairs that will be directly added to
    the ``smb.conf`` (or equivalent) of a Samba server.  Do *not* use this
    option unless you are prepared to debug the Samba instances yourself.

    This option is meant for developers, feature investigators, and other
    advanced users to take more direct control of a share's options without
    needing to make changes to the Ceph codebase. Entries in this map should
    match parameters in ``smb.conf`` and their values. A special key
    ``_allow_customization`` must appear somewhere in the mapping with the
    value of ``i-take-responsibility-for-all-samba-configuration-errors`` as an
    indicator that the user is aware that using this option can easily break
    things in ways that the Ceph team can not help with. This special key will
    automatically be removed from the list of options passed to Samba.

The following is an example of an RGW-backed share with minimal configuration
(credentials auto-fetched):

.. code-block:: yaml

    resource_type: ceph.smb.share
    cluster_id: tango
    share_id: s3share
    name: "S3 Storage"
    rgw:
      bucket: my-bucket

Another example of an RGW-backed share with an explicit ``user_id``:

.. code-block:: yaml

    resource_type: ceph.smb.share
    cluster_id: tango
    share_id: s3share
    name: "S3 Storage"
    rgw:
      bucket: my-bucket
      user_id: s3user

Tenant-Aware RGW Shares
+++++++++++++++++++++++

RGW supports multi-tenant deployments where user IDs and buckets can be isolated
by tenant. Tenant-aware RGW user IDs must be of the form tenant$user, for example
``ops$user1``.

The SMB module automatically handles tenant extraction and passes the appropriate
tenant information to RGW commands. Users should not need to manage tenant
awareness separately, it is transparent to the share configuration.

Example of a tenant-aware RGW share:

.. code-block:: yaml

    resource_type: ceph.smb.share
    cluster_id: tango
    share_id: tenant-s3share
    name: "Tenant S3 Storage"
    rgw:
      bucket: tenant-bucket
      user_id: mytenant$s3user

In this example, the ``user_id`` is in the format ``mytenant$s3user``, where:

- ``mytenant`` is the tenant name
- ``s3user`` is the user name within that tenant

The system will automatically extract the tenant information and use it when
fetching credentials and validating the bucket. The returned ``credential_ref``
will be set to the hash-based value derived from cluster_id and user_id.

The following is an example of a CephFS share with QoS settings including burst
multipliers and human-readable bandwidth limits:

.. code-block:: yaml

    resource_type: ceph.smb.share
    cluster_id: tango
    share_id: sp1
    name: "Staff Pics"
    cephfs:
      volume: cephfs
      path: /pics
      subvolumegroup: smbshares
      subvolume: staff
      qos:
        read_iops_limit: 100
        write_iops_limit: 50
        read_bw_limit: "10M"
        write_bw_limit: "5M"
        read_burst_mult: 20
        write_burst_mult: 15

Another example with plain byte values:

.. code-block:: yaml

    resource_type: ceph.smb.share
    cluster_id: tango
    share_id: sp1
    cephfs:
      volume: cephfs
      path: /pics
      qos:
        read_iops_limit: 100
        write_iops_limit: 50
        read_bw_limit: 10485760      # 10 MB/s
        write_bw_limit: 5242880       # 5 MB/s
        read_burst_mult: 10           # 1× burst
        write_burst_mult: 20          # 2× burst

Another example, this time of a share with QoS disabled:

.. code-block:: yaml

    resource_type: ceph.smb.share
    cluster_id: tango
    share_id: sp2
    cephfs:
      volume: cephfs
      path: /data
      qos:
        read_iops_limit: 0
        write_iops_limit: 0
        read_bw_limit: 0
        write_bw_limit: 0
        # Note: burst multipliers are ignored when limits are disabled

The following example creates a share on a CephFS subvolume with
case sensitivity enabled (the default for CephFS) and ignores
that setting, suppressing warning messages:

.. code-block:: yaml

    resource_type: ceph.smb.share
    cluster_id: tango
    share_id: otc1
    name: On the Case
    cephfs:
      volume: cephfs
      subvolumegroup: smb
      subvolume: case1
      path: /
      case_insensitive: ignore

And finally, a share with an intent to be removed:

.. code-block:: yaml

    resource_type: ceph.smb.share
    cluster_id: tango
    share_id: sp2
    intent: removed


Join-Auth Resource
------------------

A join auth resource supports the following fields:

resource_type
    A literal string ``ceph.smb.join.auth``
auth_id
    A short string identifying the join auth resource
intent
    One of ``present`` or ``removed``. If not provided, ``present`` is assumed.
    If ``removed``, all following fields are optional
auth
    Required object.

    Fields:

    username
        Required string. User with ability to join a system to AD
    password
        Required string. The AD user's password
linked_to_cluster:
    Optional. A string containing a cluster ID. If set, the resource may only
    be used with the linked cluster and will automatically be removed when the
    linked cluster is removed.

Example:

.. code-block:: yaml

    resource_type: ceph.smb.join.auth
    auth_id: join1-admin
    auth:
      username: Administrator
      password: Passw0rd


Users-and-Groups Resource
-------------------------

A users & groups resource supports the following fields:

resource_type
    A literal string ``ceph.smb.usersgroups``
users_groups_id
    A short string identifying the users and groups resource
intent
    One of ``present`` or ``removed``. If not provided, ``present`` is assumed.
    If ``removed``, all following fields are optional.
values
    Required object.

    Fields:

    users
        List of objects.

        Fields:

        name
            A user name
        password
            A password
    groups
        List of objects.

        Fields:

        name
            The name of the group
linked_to_cluster:
    Optional. A string containing a cluster ID. If set, the resource may only
    be used with the linked cluster and will automatically be removed when the
    linked cluster is removed.


Example:

.. code-block:: yaml

    resource_type: ceph.smb.usersgroups
    users_groups_id: ug1
    values:
      users:
        - name: chuckx
          password: 3xample101
        - name: steves
          password: F00Bar123
        groups: []


RGW Credential Resource
------------------------

An RGW credential resource stores RADOS Gateway (RGW) access credentials that can be used by RGW-backed shares to authenticate with the object storage system.

A RGW credential resource supports the following fields:

resource_type
    A literal string ``ceph.smb.rgw.credential``
rgw_credential_id
    A short string identifying the RGW credential resource
intent
    One of ``present`` or ``removed``. If not provided, ``present`` is assumed.
    If ``removed``, all following fields are optional
user_id
    Required string. The RGW user ID that owns the credentials
access_key_id
    Required string. The RGW access key for authentication
secret_access_key
    Required string. The RGW secret key for authentication
linked_to_cluster:
    Optional. A string containing a cluster ID. If set, the resource may only
    be used with the linked cluster and will automatically be removed when the
    linked cluster is removed.


Example:

.. code-block:: yaml

    resource_type: ceph.smb.rgw.credential
    rgw_credential_id: s3user 
    user_id: s3user
    access_key: AKIAIOSFODNN7EXAMPLE
    secret_key: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY


TLS Credential Resource
------------------------

TLS credential resources store copies of TLS files such as Certificates, Keys,
or CA Certificates.
A TLS credential resource supports the following fields:

resource_type
    A literal string ``ceph.smb.tls.credential``
tls_credential_id
    A short string identifying the TLS credential resource
intent
    One of ``present`` or ``removed``. If not provided, ``present`` is assumed.
    If ``removed``, all following fields are optional
credential_type
    Required string.  The value may be one of ``cert``, ``key``, or ``ca-cert``.
    This value indicates what type of TLS credential the value field holds.
value:
    A string containing the TLS certificate or key value in PEM encoding.
linked_to_cluster:
    Optional. A string containing a cluster ID. If set, the resource may only
    be used with the linked cluster and will automatically be removed when the
    linked cluster is removed.

Example:

.. code-block:: yaml

    resource_type: ceph.smb.tls.credential
    tls_credential_id: mycert1
    credential_type: cert
    # NOTE: The value below is truncated to make the documentation more
    # consise. A real embedded certificate is expected to be valid and
    # will be longer than this example.
    value: |
      -----BEGIN CERTIFICATE-----
      MIIFDjCCA/agAwIBAgISBtFQfoXc4RmyVabbv28RClKdMA0GCSqGSIb3DQEBCwUA
      MDMxCzAJBgNVBAYTAlVTMRYwFAYDVQQKEw1MZXQncyBFbmNyeXB0MQwwCgYDVQQD
      EwNSMTAwHhcNMjUwNTE5MTAyNzUyWhcNMjUwODE3MTAyNzUxWjASMRAwDgYDVQQD
      EwdjZXBoLmlvMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAx6fif6PQ
      LOTdnO8d1JHcF7D+oB/mQlplFz4vwq/GB6Y4oWK3uCQ4PPz/qyvE4wyvc5EPhjfg
      d8XNc4ajEBcSUoRj3UwWwiA4oht0SyoJIfwVGp/kF5jxHhVCLdoaaqAxv7nAghWM
      6Dg=
      -----END CERTIFICATE-----


External Ceph Cluster Resource
------------------------------

This resource can be used to configure an SMB Cluster hosted on Ceph cluster to
use CephFS volumes provided by an external Ceph cluster.  The values provided
below allow the SMB server to connect to a cluster other than the one it is
running on.

.. warning::
   This is an advanced feature that should be used with care. It allows
   SMB servers to contact CephFS on a different cluster. Because of that, many
   values provided below can not be validated and other validations that the ``smb``
   Manager module normally does are disabled.
   In addition, automatic subvolume to path mapping is disabled. Shares in SMB
   clusters making use of an external Ceph cluster *must* not specify a
   subvolume by name and *must* specify an absolute path to a subvolume.

An external Ceph cluster resource supports the following fields.

resource_type
    A literal string ``ceph.smb.ext.cluster``
external_ceph_cluster_id
    A short string identifying the cluster
intent
    One of ``present`` or ``removed``. If not provided, ``present`` is
    assumed. If ``removed``, all following fields are optional
fsid
    String. The UUID/FSID of the external cluster
mon_host
    String. The ``mon_host`` string (as sourced from a ``ceph.conf`` file)
cephfs_user
    Optional object. Required if the cluster will host CephFS-backed shares.

    Fields:

    name
        String. A Ceph user name indicating the CephX user that will
        access the CephFS volume(s) on the external cluster
    key
        String. The base64-encoded key value corresponding to the CephX
        user name provided
rgw_user
    Optional object. Required if the cluster will host RGW-backed shares.

    Fields:

    name
        String. A Ceph user name indicating the CephX user that will
        access the RGW bucket(s) on the external cluster
    key
        String. The base64-encoded key value corresponding to the CephX
        user name provided

.. note::
   At least one of ``cephfs_user`` or ``rgw_user`` must be configured.
   Configure only the user(s) needed for your share types:

   - CephFS-only clusters: Configure only ``cephfs_user``
   - RGW-only clusters: Configure only ``rgw_user``
   - Mixed clusters: Configure both ``cephfs_user`` and ``rgw_user``

Examples
++++++++

External cluster with CephFS support only:

.. code-block:: yaml

    resource_type: ceph.smb.ext.cluster
    external_ceph_cluster_id: external-cephfs
    cluster:
      fsid: "12345678-1234-1234-1234-123456789abc"
      mon_host: "10.0.1.10:6789,10.0.1.11:6789"
      cephfs_user:
        name: "client.external-cephfs"
        key: "AQC1234567890abcdefghijklmnopqrstuvwxyz=="

External cluster with RGW support only:

.. code-block:: yaml

    resource_type: ceph.smb.ext.cluster
    external_ceph_cluster_id: external-rgw
    cluster:
      fsid: "12345678-1234-1234-1234-123456789abc"
      mon_host: "10.0.1.10:6789,10.0.1.11:6789"
      rgw_user:
        name: "client.external-rgw"
        key: "AQD9876543210zyxwvutsrqponmlkjihgfedcba=="

External cluster with both CephFS and RGW support:

.. code-block:: yaml

    resource_type: ceph.smb.ext.cluster
    external_ceph_cluster_id: external-mixed
    cluster:
      fsid: "12345678-1234-1234-1234-123456789abc"
      mon_host: "10.0.1.10:6789,10.0.1.11:6789"
      cephfs_user:
        name: "client.external-cephfs"
        key: "AQC1234567890abcdefghijklmnopqrstuvwxyz=="
      rgw_user:
        name: "client.external-rgw"
        key: "AQD9876543210zyxwvutsrqponmlkjihgfedcba=="


.. important::
   **RGW Shares on External Clusters Require Manual Credentials**

   When creating RGW shares on external clusters, you **must** manually define
   RGW credentials using the ``ceph.smb.rgw.credential`` resource. Unlike local
   clusters where credentials can be auto-fetched, external clusters cannot
   automatically retrieve S3 access keys.

   Example configuration with manual RGW credentials:

   .. code-block:: yaml

       resources:
         # Define the external cluster with rgw_user
         - resource_type: ceph.smb.ext.cluster
           external_ceph_cluster_id: external-rgw
           cluster:
             fsid: "12345678-1234-1234-1234-123456789abc"
             mon_host: "10.0.1.10:6789,10.0.1.11:6789"
             rgw_user:
               name: "client.external-rgw"
               key: "AQD9876543210zyxwvutsrqponmlkjihgfedcba=="

         # Define RGW credentials manually (REQUIRED for external clusters)
         - resource_type: ceph.smb.rgw.credential
           rgw_credential_id: my-s3-creds
           user_id: s3-user
           access_key_id: AKIAIOSFODNN7EXAMPLE
           secret_access_key: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY

         # RGW share referencing the manual credentials
         - resource_type: ceph.smb.share
           cluster_id: my-cluster
           share_id: s3-share
           name: "S3 Share"
           rgw:
             bucket: my-bucket
             credential_ref: my-s3-creds

   The ``rgw_user`` in the external cluster definition provides the CephX
   credentials for accessing the RGW service, while the ``ceph.smb.rgw.credential``
   resource provides the S3 access key and secret key for bucket operations.


A Declarative Configuration Example
-----------------------------------

Using the resource descriptions above we can put together an example
that creates a cluster and shares from scratch based on a resource
configuration file. First, create the YAML with the contents:

.. code-block:: yaml

    resources:
      # Define an AD member server cluster
      - resource_type: ceph.smb.cluster
        cluster_id: tango
        auth_mode: active-directory
        domain_settings:
          realm: DOMAIN1.SINK.TEST
          join_sources:
            - source_type: resource
              ref: join1-admin
        custom_dns:
          - "192.168.76.204"
        # deploy 1 set of samba containers on a host labeled "ilovesmb"
        placement:
          count: 1
          label: ilovesmb
      # Define a join auth that our cluster will use to join AD
      # Warning: Typically you do not want to use the Administrator user
      # to perform joins on a production AD
      - resource_type: ceph.smb.join.auth
        auth_id: join1-admin
        auth:
          username: Administrator
          password: Passw0rd
      # A share that uses the root of a subvolume
      # The share name is the same as its id
      - resource_type: ceph.smb.share
        cluster_id: tango
        share_id: cache
        cephfs:
          volume: cephfs
          subvolumegroup: smb1
          subvolume: cache
          path: /
      # A share that uses the a sub-dir of a subvolume
      # The share name is not the same as its id
      - resource_type: ceph.smb.share
        cluster_id: tango
        share_id: sp1
        name: "Staff Pics"
        cephfs:
          volume: cephfs
          path: /pics
          subvolumegroup: smb1
          subvolume: staff
          qos:
            read_iops_limit: 100
            write_iops_limit: 50
            read_bw_limit: "10MiB"
            write_bw_limit: "5MiB"
            read_burst_mult: 20
            write_burst_mult: 15


Save this text to a YAML file named ``resources.yaml`` and make it available
on a cluster admin host. Then run:

.. prompt:: bash #

   ceph smb apply -i resources.yaml

The command will print a summary of the changes made and begin to automatically
deploy the needed resources. See `Accessing Shares`_ for more information
about how to test this example deployment.

Later, if these resources are no longer needed they can be cleaned up in one
action with a new file ``removed.yaml`` containing:

.. code-block:: yaml

    resources:
      - resource_type: ceph.smb.cluster
        cluster_id: tango
        intent: removed
      - resource_type: ceph.smb.join.auth
        auth_id: join1-admin
        intent: removed
      - resource_type: ceph.smb.share
        cluster_id: tango
        share_id: cache
        intent: removed
      - resource_type: ceph.smb.share
        cluster_id: tango
        share_id: sp1
        intent: removed

By issuing the command:

.. prompt:: bash #

   ceph smb apply -i removed.yaml


SMB Cluster Management
======================

The ``smb`` Manager module will automatically deploy logical clusters on hosts using
cephadm orchestration. This orchestration is automatically triggered when a
cluster has been configured for at least one share. The ``placement`` field of
the cluster resource is passed onto the orchestration layer and is used to
determine on what nodes of the Ceph cluster Samba containers will be run.

The Samba containers may run on the same hosts if, and only if, the services
use different IP addresses and/or ports. If the placement spec allows more than
one container to run on the same host, use the ``bind_addrs`` field, the
``custom_ports`` field, or some combination, in the cluster resource to ensure
that the Samba server instances do not conflict.

The ``smb`` clusters are fully isolated from each other. This means that, as
long as you have sufficient resources in your Ceph cluster, you can run multiple
independent clusters that may or may not join the same AD domains/forests.
However you should not share a directory with multiple different clusters
that may have different authentication modes and/or identity mapping schemes.

.. note::
   Future versions of the ``smb`` Manager module may programatically attempt to prevent
   such conditions.


Accessing Shares
================

Once a cluster and it's component Samba containers have been deployed and the
shares have been configured, clients may connect to the servers. Microsoft
Windows systems have SMB support built in and using Windows Explorer a share
can be specified like so: ``\\<hostname>\<sharename>``. For example:
``\\ceph0.mycluster.sink.test\Staff Pics``. The Windows node should
automatically attempt to log into the share. If the cluster and Windows client
are both configured for the same AD domain then a passwordless single sign-on
login will automatically be performed. If the cluster is configured for
``user`` auth, a username and password prompt should appear. Enter one user
name and password combination that was specified in the cluster and/or
``ceph.smb.usersgroups`` resource.

MacOS X systems and many Linux based systems also support connecting to SMB
shares. Consult the documentation for those operating systems and distributions
for how to connect to SMB shares.

A Ceph cluster operator wanting to quickly test a share is functioning may want
to install ``smbclient`` or use the Samba Client Container image available from
the `samba-container`_ project with the image
``quay.io/samba.org/samba-client:latest``. On a client or within the container
run ``smbclient -U <username> //<hostname>/<sharename>`` and enter the password
at the prompt. Refer to the `smbclient documentation`_ for more details.

.. _smbclient documentation:
   https://www.samba.org/samba/docs/current/man-html/smbclient.1.html

.. _smb-cephfs-proxy:

The CephFS Proxy Sidecar
========================

When a cluster hosts CephFS-backed shares that use the default
``samba-vfs/proxied`` provider (see the ``provider`` share field
above), the smb module adds the ``cephfs-proxy`` feature to the smb
service specification that it generates, and cephadm deploys a
``cephfs-proxy`` sidecar container alongside each Samba instance. No
operator action is needed, and the sidecar is not a separate
orchestrator service. The sidecar always runs on the same host as
its Samba instance and shares that instance's ``/run`` mount and
namespaces.

The sidecar container runs the ``libcephfsd`` daemon. Unlike the
Samba containers, which use images from the samba-container project,
the sidecar uses the Ceph container image; the ``smb`` service
intentionally runs containers from both images. Without the proxy,
every SMB client connection opens its own ``libcephfs`` instance
with its own private cache, which can consume large amounts of
memory on busy servers. The proxy multiplexes the client connections
over shared CephFS mounts for connections with identical
configuration, serving a greater number of concurrent clients with
fewer server-side resources. When the number of clients is very
large, there may be some impact to individual client performance.

Points useful when troubleshooting:

* The proxy listens on the UNIX socket ``/run/libcephfsd.sock``
  inside the ``/run`` mount that the smb instance's containers
  share.
* The daemon binary is ``/usr/sbin/libcephfsd``. It runs as a
  sidecar container in the ``smb`` service, with a ``proxy`` suffix
  in the container name.
* The proxy is only deployed when at least one share uses the
  proxied provider. Shares using ``samba-vfs/classic`` or
  ``samba-vfs/new`` connect to CephFS directly from the Samba
  container.

For design details, see the developer documentation in
``doc/dev/libcephfs_proxy.rst``.


.. _smb-auth-id-mapping-perms:

SMB Authentication, ID Mapping, and Permissions
================================================

The Samba suite, which Ceph's SMB support is based on, provides the ability to
map between the typical UID/GID and permission bits model of UNIX-like systems
and the NTFS model of SIDs and ACLs. This permission model makes it possible to
easily authenticate using Windows systems and protocols and rely upon NTFS ACLs
for access control to files and directories.

Generally, the extra permission metadata Samba needs is written alongside the
files and directories as xattrs. Additionally, the mapped UID and GID values
will be stored in the standard file and directory metadata. This metadata is
valuable as it defines who can access what in each Share. This is also why
certain settings can only be set once for Cluster and Share resources. If these
values could be trivially changed there would be great risk to producing
incorrect mappings that might also include invalid access.

Fields that may not be changed after resource creation, due to risk of
invalidating permissions metadata, are:

* Cluster resource - auth_mode
* Cluster resource - share_defaults.acl_support
* Share resource - acl_support


.. _smb-remote-control:

SMB Remote Control
==================

Ceph's SMB service offers an optional sidecar service called remote-control
(sometimes abbreviated as ``remotectl``). This service offers the ability to
directly interact with the containerized Samba daemons through a gRPC-based
interface. You can view status, settings, or make limited changes without going
through additional layers of orchestration.

The remote-control service is provided as part of the Samba containers
deployed by cephadm and the code is available as part of the `sambacc project`_.

.. _sambacc project: https://github.com/samba-in-kubernetes/sambacc

There are two main methods of connecting to the remote-control service:

1. Over the network using an mTLS enabled TCP connection
2. On the Ceph cluster node running one or more smb services

To configure the system for TCP & mTLS connections, the parameters ``cert``,
``key``, and ``ca_cert`` should be provided under the ``remote_control``
settings block. Providing these credential references automatically enables the
service.

To configure the system for local Unix socket access, specify
``locally_enabled: true`` under the ``remote_control`` settings block.  When
deployed as part of a Ceph cluster, this mode requires the client to pass Ceph
user and key information as part of the gRPC headers.

You can enable both TCP & mTLS connection and Unix socket connections at the
same time.

In addition to these main methods one can also enable remote-control but
disable mTLS support. Note that doing so is highly risky as any gRPC client can
view and make changes using remote-control. This option exists for development
and debugging purposes and should only be used in controlled environments.
To enable this mode supply no TLS credential options but set ``enabled: true``
when configuring the ``remote_control`` settings in the cluster.


Accessing Remote Control as an API
----------------------------------

One of the use cases for the remote-control sidecar service is to provide an
interface for a control-plane outside of the Ceph cluster to directly operate
on processes running inside the Samba containers. In many cases we expect this
to be implemented by the client control-plane using a binding to the gRPC API.

One can generate gRPC bindings for a number of languages, including C/C++, Go,
Python, and Java. Providing detailed documentation for creating a binding for
your application is out of scope for this document. The main `grpc.io`_ website
provides detailed documentation and tutorials for getting started with gRPC. To
generate bindings for the remote-control sidecar service, the `sambacc project`_
provides a `.proto file`_ that describes the available API and can be used to
generate bindings.

The remote-control gRPC server also supports "gRPC reflection" that allows
dynamic bindings instead of generating them ahead of time. Refer to the `gRPC
reflection`_ documentation and the related documentation for your language on
how to make use of reflection.

.. _grpc.io: https://grpc.io

.. _gRPC reflection: https://grpc.io/docs/guides/reflection/

.. _.proto file: https://github.com/samba-in-kubernetes/sambacc/blob/master/sambacc/grpc/protobufs/control.proto

Accessing Remote Control using grpcurl
--------------------------------------

The remote-control API can be accessed on the command line using the `grpcurl`_
tool. This tool is described as "like cURL, but for gRPC" on the project's
GitHub page. This tool is meant for general gRPC use and can either be
configured to use the .proto file or gRPC reflection to "learn" the APIs
available on the server. Similarly, the tool supports command line options
for TLS credentials, optional arguments (as JSON), and the server and API to
call. Please refer to the grpcurl site for documentation.

An example using grpcurl:

.. prompt:: bash #

   grpcurl -cacert ~/certs/ca.crt -cert ~/certs/client1.crt  -key ~/certs/client1.key -d '{"ip_address": "192.168.76.145"}' 192.168.76.200:54445  SambaControl/KillClientConnection

This example demonstrates making a TCP & mTLS based connection to the server
running at ``192.168.76.200:54445`` and calling the ``KillClientConnection``
API with the arguments specifying a client with IP address ``192.168.76.145``.
This instructs the ``smbd`` server to terminate any established connection it
has to a client with that IP address.

.. _grpcurl: https://github.com/fullstorydev/grpcurl

Accessing Remote Control using ceph-smb-ctl
-------------------------------------------

In addition to general gRPC clients, the Ceph project now provides a more
specific client for the remote-control service called ``ceph-smb-ctl``.  This
client is available as part of the container images provided by the Ceph
project. It can be invoked using the ``cephadm shell`` command on a Ceph
cluster node that is running smb services. It will automatically use the Unix
sockets by default.  If more than one smb service is running on the same node,
the ``--cluster`` option may be used to distinguish which smb cluster to
connect to.

This tool is primarily meant as a tool for Ceph administrators to perform
diagnostics and debugging activities for the SMB on Ceph service. The
various APIs are represented by commands that can be listed using the ``--help``
option. These commands include but are not limited to:

* ``info``: Get basic server info
* ``status``: Report on Samba ``smbd`` server status
* ``close-share``: Block I/O to certain clients by share name
* ``kill-client-connection``: Terminate a client connection by IP address
* ``config-dump``: Dump configuration data
* ``get-debug-level``: Get the current debug level of an smb subsystem
* ``set-debug-level``: Set the debug level of an smb subsystem
* ``clusterlevel-show``: Report the cluster's active Cluster Functional Level (CFL)
* ``clusterlevel-showall``: Report the active CFL plus per-node supported ranges
* ``clusterlevel-upgrade``: Report on (or, with ``--apply``, perform) a CFL upgrade
* ``clusterlevel-features``: Report this node's own CFL support info

For example:

.. prompt:: bash #

   cephadm shell ceph-smb-ctl status

Reports on the status of the smb services in a JSON representation.

.. prompt:: bash #

   cephadm shell ceph-smb-ctl kill-client-connection 192.168.76.145

Demonstrates the use of ``ceph-smb-ctl`` to request ``smbd`` terminate any
established connection it has to the client with IP address ``192.168.76.145``.

.. prompt:: bash #

   cephadm shell ceph-smb-ctl clusterlevel-show

Reports the cluster's active Cluster Functional Level (CFL), with no
per-node detail. Needs a clustered (CTDB) deployment.

.. prompt:: bash #

   cephadm shell ceph-smb-ctl clusterlevel-showall

Reports the cluster's active CFL, the CFL ranges each node supports, and
whether an upgrade to a higher CFL is currently possible. Needs a
clustered (CTDB) deployment.

.. prompt:: bash #

   cephadm shell ceph-smb-ctl clusterlevel-upgrade

Reports what a CFL upgrade would do, without making any change. Add
``--apply`` to actually raise the cluster's active CFL to this node's
highest supported level. All nodes must report identical supported ranges
for an upgrade to proceed. This is a one-way change, so review the dry-run
output first. Needs a clustered (CTDB) deployment.

.. prompt:: bash #

   cephadm shell ceph-smb-ctl clusterlevel-features

Reports this node's own CFL support: whether it participates in a cluster,
its CTDB socket and protocol version, and the CFL ranges it supports.

In addition to operating on the local smb server instance, it can also
use TCP & mTLS to connect to a remote sidecar server. Note that making
the appropriate TLS credentials available on the node is up to you.

.. prompt:: bash #

   cephadm shell -v /path/to/my/certs:/c ceph-smb-ctl --address 192.168.76.202:54445  --tls-cert=/c/edfu.crt --tls-key=/c/edfu.key --tls-ca-cert=/c/ca/ca.crt  config-dump samba

This example will remotely fetch and print the Samba-level configuration from
a sidecar service listening on the specified address and port.
