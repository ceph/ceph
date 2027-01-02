.. _orchestrator-cli-host-management:

=================
 Host Management
=================

.. meta::
   :description: List, add, label, drain and remove cephadm hosts, use maintenance mode, apply sysctl tuning profiles, and set up SSH access and sudo hardening.
   :ceph-page-type: procedure

These tasks add, list, label, maintain and remove the hosts of a cluster that
:term:`cephadm` manages, and set how cephadm connects to them over SSH.
Cluster administrators run them with the ``ceph orch`` and
``ceph cephadm`` commands.

Prerequisites
=============

- A running cluster that cephadm manages.
- A host where the ``ceph`` command can reach the cluster with the
  ``client.admin`` keyring, such as a host with the ``_admin`` label (see
  :ref:`cephadm-special-host-labels`). The ``ceph`` commands on this page
  run as ``root`` on that host. The ``ceph`` command comes from
  ``cephadm shell`` or from the ``ceph-common`` package. See
  :ref:`cephadm-enable-cli`.
- Commands that start with ``cephadm`` (``cephadm setup-ssh-user`` and
  ``cephadm prepare-host-sudo-hardening``) run on the host that they set up.
- Everything in the :ref:`host requirements <cephadm-host-requirements>`,
  installed on each host that you add. A host without all of them fails to
  be added to the cluster.
- For each host that you add, a host name set in one of the two valid ways
  in :ref:`cephadm-fqdn`.

Listing Hosts
=============

Run a command of this form to list hosts associated with the cluster:

.. prompt:: bash #

   ceph orch host ls [--format yaml] [--host-pattern <name>] [--label <label>] [--host-status <status>] [--detail]

Every option is optional. The filters ``--host-pattern``, ``--label`` and
``--host-status`` are valid in any combination:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Option
     - Effect
   * - ``--host-pattern``
     - Returns only the hosts whose name matches the pattern. The pattern is
       a shell-style glob, for example ``host170*``. It is not a regular
       expression. It is matched against the whole host name.
   * - ``--label``
     - Returns only hosts with the specified label.
   * - ``--host-status``
     - Returns only hosts with the specified status: ``offline`` or
       ``maintenance``.
   * - ``--detail``
     - Provides more host-related information for cephadm-based clusters.

The command prints a table with the columns ``HOST``, ``ADDR``, ``LABELS``
and ``STATUS``, then a line that gives the number of hosts. With
``--detail``, the table has more columns. For example:

.. prompt:: bash #

   ceph orch host ls --detail

.. code-block:: none

    HOST         ADDR            LABELS  STATUS  VENDOR/MODEL                           CPU    RAM    HDD      SSD  NIC
    ceph-master  192.168.122.73  _admin          QEMU (Standard PC (Q35 + ICH9, 2009))  4C/4T  8 GiB  4/1.6TB  -    1
    1 hosts in cluster


.. _cephadm-adding-hosts:

Adding Hosts
============

Before you add a host, check that it meets the `Prerequisites`_: the host
requirements and a valid host name.

To add each new host to the cluster, perform two steps:

#. Install the cluster's public SSH key in the ``authorized_keys`` file of
   the new host's ``root`` user. Run a command of the following form:

   .. prompt:: bash #

      ssh-copy-id -f -i /etc/ceph/ceph.pub root@<new-host>

   For example:

   .. prompt:: bash #

      ssh-copy-id -f -i /etc/ceph/ceph.pub root@host1701
      ssh-copy-id -f -i /etc/ceph/ceph.pub root@host1702

   When bootstrap generates the SSH key, it writes the public key to
   ``/etc/ceph/ceph.pub`` on the bootstrap host by default. On another host,
   or when that file does not exist, write the key to a file first, then give
   that file to ``ssh-copy-id`` in the same way:

   .. prompt:: bash #

      ceph cephadm get-pub-key > ~/ceph.pub

   When the cluster SSH user is not ``root``, install the key for that user
   instead. See :ref:`cephadm-ssh-user`.

#. Tell Ceph that the new host is part of the cluster. Run a command of the
   following form:

   .. prompt:: bash #

      ceph orch host add <newhost> [<ip>] [--labels <label1>[,<label2>...]]

   For example:

   .. prompt:: bash #

      ceph orch host add host1701 192.0.2.1
      ceph orch host add host1702 192.0.2.2

   The command prints ``Added host 'host1701' with addr '192.0.2.1'``.

   Give the IP address of the host explicitly. Without an address, cephadm
   resolves the host name through DNS immediately and uses the result.

   To label the new host as you add it, give one or more labels with
   ``--labels``. For what the ``_admin`` label does, see
   :ref:`cephadm-special-host-labels`. For example:

   .. prompt:: bash #

      ceph orch host add host4 10.10.0.104 --labels _admin
      ceph orch host add host4 10.10.0.104 --labels _admin,prometheus,mon,ethelmerman

   Cephadm can also check for an MTU mismatch when a host is added: it
   sends a don't-fragment ping from the active manager host to the new
   host, sized to the manager's NIC MTU. If the ping fails, the host is
   still added and a warning is printed. The check takes a few seconds
   per host, so it is disabled by default. To enable it:

   .. prompt:: bash #

      ceph config set mgr mgr/cephadm/check_mtu_on_host_add true


.. _cephadm-removing-hosts:

Removing Hosts
==============

A host can safely be removed from the cluster after all daemons are removed
from it.

#. Drain all daemons from the host:

   .. warning:: The ``--zap-osd-devices`` flag erases the devices of the
      :term:`OSDs <OSD>` that are removed.

   .. prompt:: bash #

      ceph orch host drain host1701

   The drain command has three forms. Each applies labels to the host (see
   :ref:`cephadm-special-host-labels`):

   .. list-table::
      :header-rows: 1
      :widths: 35 40 25

      * - To
        - Run
        - Labels applied
      * - Drain all daemons from the host
        - ``ceph orch host drain host1701``
        - ``_no_schedule`` and ``_no_conf_keyring``
      * - Drain daemons but leave the managed ``ceph.conf`` and keyring
          files on the host
        - ``ceph orch host drain host1701 --keep-conf-keyring``
        - ``_no_schedule`` only
      * - Drain daemons and zap the devices of the OSDs that cephadm removes
          as part of the drain
        - ``ceph orch host drain host1701 --zap-osd-devices``
        - ``_no_schedule`` and ``_no_conf_keyring``

   The command prints ``Scheduled to remove the following daemons from host
   'host1701'``, followed by a table of the type and ID of each daemon. All
   OSDs on the host are scheduled to be removed.

#. Check the progress of the OSD removal operation:

   .. prompt:: bash #

      ceph orch osd rm status

   When the removal queue is empty, the command prints
   ``No OSD remove/replace operations reported``. See
   :ref:`cephadm-osd-removal` for more details about OSD removal.

#. Check whether any daemons are still on the host:

   .. prompt:: bash #

      ceph orch ps host1701

   When all daemons have been removed, the command prints
   ``No daemons reported``.

#. Remove the host from the cluster:

   .. prompt:: bash #

      ceph orch host rm host1701

   The command prints a line that starts with ``Removed`` and names the
   host. To also remove the host's :term:`CRUSH` bucket, add
   ``--rm-crush-entry``.
   See `Removing a Host from the CRUSH Map`_.

Offline Host Removal
--------------------

.. warning:: Removing an offline host can cause data loss. The
   command forcefully purges OSDs from the cluster by calling
   ``osd purge-actual`` for each OSD.

If a host is offline and cannot be recovered, remove it from the cluster by
running a command of the following form:

.. prompt:: bash #

   ceph orch host rm host1701 --offline --force

The command prints ``Removed offline host 'host1701'``. Cephadm purges the
host's OSDs and also tries to remove the host's CRUSH bucket.

Then update by hand any service specs that still contain this host. See
:ref:`orchestrator-cli-service-spec`.

Removing a Host from the CRUSH Map
----------------------------------

Removing a host does not remove its CRUSH host bucket unless the
``--rm-crush-entry`` flag is passed to ``ceph orch host rm``. The exception
is the removal of an offline host (see `Offline Host Removal`_).

Removal from the CRUSH map fails while OSDs are deployed on the host. To
remove all the host's OSDs as well, drain the host first with
``ceph orch host drain``, as in steps 1 to 3 of :ref:`cephadm-removing-hosts`.
Once the OSDs have been removed, remove the host and its CRUSH bucket:

.. prompt:: bash #

   ceph orch host rm host1701 --rm-crush-entry

Cephadm attempts to remove the host bucket from the CRUSH map as part of the
host removal process. If it fails to do so, cephadm reports the failure and
the host remains under cephadm control.

Creating Many Hosts at Once
===========================

Copy the cluster SSH key to each host before you add it, as in step 1 of
:ref:`cephadm-adding-hosts`. See also :ref:`cephadm-ssh-configuration`.

To add many hosts at once, write a multi-document YAML file with one
document per host:

.. code-block:: yaml

    service_type: host
    hostname: host1701
    addr: 192.0.2.1
    labels:
    - example1
    - example2
    ---
    service_type: host
    hostname: host1702
    addr: 192.0.2.2
    labels:
    - grafana
    ---
    service_type: host
    hostname: host1703
    addr: 192.0.2.3

Submit the file by running a command of the following form:

.. prompt:: bash #

   ceph orch apply -i <hosts-file>

The command prints one line for each host, such as
``Added host 'host1701' with addr '192.0.2.1'``.

The file can be combined with
:ref:`service specifications <orchestrator-cli-service-spec>` to create a
cluster spec file that deploys a whole cluster in one command.
``cephadm bootstrap --apply-spec`` does this during bootstrap.

Setting the Initial CRUSH Location of a Host
============================================

A host spec can contain a ``location`` identifier, which instructs cephadm to
create a new CRUSH host bucket located in the specified hierarchy. You can
specify more than one element of the tree, for instance to ensure that the
rack that a host is being added to is also added to the default bucket:

.. code-block:: yaml

    service_type: host
    hostname: host1701
    addr: 192.0.2.1
    location:
      root: default
      rack: rack1

Apply the spec as in `Creating Many Hosts at Once`_. After the host is added,
``ceph osd tree`` shows its host bucket under ``rack1``, under ``default``.

The ``location`` attribute affects only the initial CRUSH location.
Subsequent changes to the ``location`` property are ignored. To remove the
bucket together with the host, see `Removing a Host from the CRUSH Map`_.

See also :ref:`crush_map_default_types`.

.. _cephadm-fqdn:

Fully Qualified Domain Names vs Bare Host Names
===============================================

The name of the host given to ``ceph orch host add`` must equal the output of
``hostname`` on the remote host. Otherwise cephadm cannot be sure that the
names returned by ``ceph * metadata`` match the hosts known to cephadm, which
might result in a :ref:`cephadm-stray-host` warning.

When you configure new hosts, there are two **valid** ways to set the
``hostname`` of a host:

.. list-table::
   :header-rows: 1
   :widths: 40 25 35

   * - Host name set to
     - ``hostname`` returns
     - The other form
   * - The bare host name
     - The bare host name
     - ``hostname -f`` returns the FQDN
   * - The fully qualified domain name (FQDN)
     - The FQDN
     - ``hostname -s`` returns the bare host name

The ``hostname`` man page recommends that ``hostname`` return the bare host
name:

    The FQDN (Fully Qualified Domain Name) of the system is the
    name that the resolver(3) returns for the host name, for example
    ``ursula.example.com``. It is usually the short hostname followed by the DNS
    domain name (the part after the first dot). You can check the FQDN
    using ``hostname --fqdn`` or the domain name using ``dnsdomainname``.

    .. code-block:: none

          You cannot change the FQDN with hostname or dnsdomainname.

          The recommended method of setting the FQDN is to make the hostname
          be an alias for the fully qualified name using /etc/hosts, DNS, or
          NIS. For example, if the hostname was "ursula", one might have
          a line in /etc/hosts which reads

                 127.0.1.1    ursula.example.com ursula

When hosts follow that recommendation, Ceph returns the bare host names when
executing ``ceph * metadata``, so cephadm also requires the bare host name
when adding a host to the cluster: ``ceph orch host add <bare-name>``.

.. _orchestrator-host-labels:

Host Labels
===========

Labels are free-form and have no particular meaning by themselves. Each host
can have multiple labels. They can be used to specify the placement of
daemons. For more information, see :ref:`orch-placement-by-labels`.

To add labels when you add a host, pass the ``--labels`` flag (see
:ref:`cephadm-adding-hosts`):

.. prompt:: bash #

   ceph orch host add host1701 --labels=my_label1
   ceph orch host add host1701 --labels=my_label1,my_label2

To add a label to an existing host, run a command of the following form:

.. prompt:: bash #

   ceph orch host label add host1701 my_label

The command prints ``Added label my_label to host host1701``.

To remove a label, run a command of the following form:

.. prompt:: bash #

   ceph orch host label rm host1701 my_label

The command prints ``Removed label my_label from host host1701``.

.. _cephadm-special-host-labels:

Special Host Labels
-------------------

The following host labels have a special meaning to cephadm. All start with
``_``.

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Label
     - Effect
   * - ``_no_schedule``
     - Do not schedule or deploy daemons on this host. If the label is added
       to an existing host that already contains Ceph daemons, cephadm moves
       those daemons elsewhere, except OSDs, which are not removed
       automatically.
   * - ``_no_conf_keyring``
     - Do not deploy config files or keyrings on this host. This label is
       effectively the same as ``_no_schedule``, but instead of daemons it
       works for the client keyrings and ``ceph.conf`` files that cephadm
       manages.
   * - ``_no_autotune_memory``
     - Do not autotune memory on this host. Daemon memory is not tuned even
       when ``osd_memory_target_autotune`` or a similar option is enabled for
       one or more daemons on that host. See :ref:`osd_autotune`.
   * - ``_admin``
     - Distribute config files and keyrings to this host.

By default, the ``_admin`` label is applied to the first host in the cluster
(where bootstrap was originally run), and the ``client.admin`` key is set to
be distributed to that host through the ``ceph orch client-keyring ...``
function. Adding this label to additional hosts normally causes cephadm to
deploy configuration and keyring files in ``/etc/ceph``. In addition to the
default location ``/etc/ceph/``, cephadm also stores config and keyring files
in the ``/var/lib/ceph/<fsid>/config`` directory. See
:ref:`client_keyrings_and_configs`.

.. _cephadm-maintenance-mode:

Maintenance Mode
================

Putting a host into *maintenance mode* stops all Ceph daemons on the host.
Run a command of the following form to put a host into maintenance mode or
to take a host out of maintenance mode:

.. prompt:: bash #

   ceph orch host maintenance enter <hostname> [--force [--yes-i-really-mean-it]]
   ceph orch host maintenance exit <hostname> [--force [--offline]]

* Adding the ``--force`` flag to the ``enter`` command allows the user to
  bypass warnings (but not alerts).
* Adding the ``--yes-i-really-mean-it`` flag together with ``--force`` to the
  ``enter`` command bypasses all safety checks and makes an attempt to force
  the host into maintenance mode. Without ``--force``, the flag is rejected.
  Read the warning below before you use this flag.
* Adding the ``--force`` and ``--offline`` flags to the ``exit`` command
  causes cephadm to mark hosts that are in maintenance mode and offline as
  no longer in maintenance mode. Without ``--force``, the ``--offline`` flag
  is rejected. Note that if the host comes online, the
  Ceph daemons on the host will remain in the stopped state. The ``--force``
  and ``--offline`` flags of the ``exit`` command are meant to be run on
  hosts that are in maintenance mode and that are permanently offline prior
  to the removal of those hosts from cephadm management by running the
  ``ceph orch host rm`` command.

If the host has OSDs, entering maintenance mode sets the ``noout`` flag on
each of them before stopping the daemons, so that they are not marked ``out``
while the host is down. ``ceph health detail`` lists these OSDs under the
``OSD_FLAGS`` section. OSDs that already had the flag set are left alone, and
exiting maintenance mode removes only the flags that entering it has set. When
an offline host is taken out of maintenance mode with ``--offline``, the flags
are left set and the command prints how to remove them.

If stopping the daemons fails or times out, ``ceph orch host maintenance
enter`` reports an error. Some daemons may have been stopped by then, so the
host is kept in maintenance mode with the ``noout`` flags set. Run ``ceph orch
host maintenance exit <host>`` to restart the daemons and remove the flags.
Exiting maintenance mode is safe to repeat, so it can also be run again if it
fails.

.. warning:: Using the ``--yes-i-really-mean-it`` flag to force the host to
   enter maintenance mode can cause loss of data availability, breakdown of
   the Monitor quorum due to too few running Monitors, unresponsive Manager
   module commands (such as ``ceph orch . . .`` commands), and other issues.
   Use this flag only if you're absolutely certain that you know what you're
   doing.

Unless the ``--force`` and ``--yes-i-really-mean-it`` flags are given (see
the warning above), the ``enter`` command refuses to run in the following
cases:

* The cluster has only one host. Maintenance mode is not supported on
  single-host clusters.
* An upgrade is in progress, including an upgrade that is paused. To work on
  a host in the middle of an upgrade, stop the upgrade by running
  ``ceph orch upgrade stop``, put the host into maintenance mode, do the
  work, take the host out of maintenance mode, and then start the upgrade
  again with the same image or version. Starting the upgrade again is
  harmless: cephadm skips the daemons that the stopped upgrade has already
  upgraded and continues with the rest. Note that ``ceph orch upgrade start``
  refuses to run while any host is in maintenance mode. See
  :doc:`/cephadm/upgrade`.
* The daemons on the host cannot be refreshed. Without an up-to-date list of
  its daemons, cephadm cannot determine which OSDs to protect with the
  ``noout`` flag.

See also :ref:`cephadm-fqdn`.


Rescanning Host Devices
=======================

Some servers and external enclosures might not register device removal or
insertion with the kernel. In these cases, rescan the devices on the host. A
rescan is typically non-disruptive. Run a command of the following form:

.. prompt:: bash #

   ceph orch host rescan <hostname> [--with-summary]

Without ``--with-summary``, the command prints only the first sentence of
the result, for example ``Ok``. The ``--with-summary`` flag
provides a breakdown of the number of HBAs found and scanned, together with
any that failed:

.. prompt:: bash #

   ceph orch host rescan host1701 --with-summary

.. code-block:: none

   Ok. 2 adapters detected: 2 rescanned, 0 skipped, 0 failed (0.32s)


OS Tuning Profiles
==================

Cephadm can manage operating system tuning profiles that apply ``sysctl``
settings to sets of hosts. To do so, create a YAML spec file in the
following format:

.. code-block:: yaml

    profile_name: 23-mon-host-profile
    placement:
      hosts:
        - host1701
        - host1702
    settings:
      fs.file-max: 1000000
      vm.swappiness: '13'

Apply the tuning profile by running a command of the following form:

.. prompt:: bash #

   ceph orch tuned-profile apply -i <tuned-profile-file-name>

The command prints ``Saved tuned profile 23-mon-host-profile``.

Cephadm writes the profile to a file under ``/etc/sysctl.d/`` on each host
specified in the ``placement`` block, and then runs ``sysctl --system`` on
the host. The file is named ``<profile-name>-cephadm-tuned-profile.conf``,
where ``<profile-name>`` is the ``profile_name`` setting of the spec. Because
sysctl settings are applied in lexicographical order of the name of the file
in which they are specified, name profiles by the usual ``sysctl.d``
``NN-xxxxx`` convention, and choose the ``profile_name`` so that the profile
is applied before or after other configuration files. That choice decides
whether the values supplied here override those in other ``sysctl.d`` files.
The settings are applied only at the host level, and are not specific to any
particular daemon or container.

Profiles are tracked by their names. Applying a spec whose ``profile_name``
matches an existing profile overwrites that profile, unless the
``--no-overwrite`` option is passed. With ``--no-overwrite``, the existing
profile is kept, the command prints
``Tuned profile '<profile-name>' already exists (--no-overwrite was passed)``,
and applying tuning profiles is idempotent.

Viewing Profiles
----------------

To view all the profiles that cephadm currently manages, run:

.. prompt:: bash #

   ceph orch tuned-profile ls

``ceph orch tuned-profile ls --format yaml`` presents the profiles in a
format that is easy to copy, modify and apply again.

Removing Profiles
-----------------

To remove a previously applied profile, run a command of the following form:

.. prompt:: bash #

   ceph orch tuned-profile rm <profile-name>

When a profile is removed, cephadm cleans up the file previously written
to ``/etc/sysctl.d``, and then ``sysctl --system`` is run on the host.


Modifying Profiles
------------------

Profiles can be modified by re-applying a YAML spec with the same name as the
profile that you want to modify, but settings within existing profiles can be
adjusted with the following commands.

To add or modify a setting in an existing profile, run a command of the
following form:

.. prompt:: bash #

   ceph orch tuned-profile add-setting <profile-name> <setting-name> <value>

The command prints:

.. code-block:: none

   Added setting <setting-name> with value <value> to tuned profile <profile-name>

To remove a setting from an existing profile, run a command of the following
form:

.. prompt:: bash #

   ceph orch tuned-profile rm-setting <profile-name> <setting-name>

The command prints:

.. code-block:: none

   Removed setting <setting-name> from tuned profile <profile-name>

Modifying the placement requires applying a profile with the same name again.
See `OS Tuning Profiles`_ for how a profile with an existing name overwrites
the old one.

.. _cephadm-ssh-configuration:

SSH Configuration
=================

Cephadm uses SSH to connect to remote hosts.

Default Behavior
----------------

Cephadm stores an SSH key in the Monitors' ``config-key`` store, under
``mgr/cephadm/ssh_identity_key`` and ``mgr/cephadm/ssh_identity_pub``, and
uses it to connect to remote hosts. When the cluster is bootstrapped, this
SSH key is generated automatically and no additional configuration is
necessary.

To print the public portion of the SSH key, run:

.. prompt:: bash #

   ceph cephadm get-pub-key

To replace the stored key with a *new* one, delete the stored key first:
``ceph cephadm generate-key`` creates a key only when no key is stored.

#. Delete the stored SSH key:

   .. warning:: ``ceph cephadm clear-key`` removes the stored SSH private key,
      public key and certificate.

   .. prompt:: bash #

      ceph cephadm clear-key

   The command prints nothing on success.

#. Generate a new SSH key:

   .. prompt:: bash #

      ceph cephadm generate-key

   The command prints nothing on success.

Cephadm logs in to hosts with public-key authentication only. After a new key
is generated, cephadm reaches a host again only once the new public key is
installed for the SSH user on that host. On the bootstrap host,
``/etc/ceph/ceph.pub`` still holds the old key, so write the new key to a
file with ``ceph cephadm get-pub-key > ~/ceph.pub`` and install that file as
in step 1 of :ref:`cephadm-adding-hosts`.

You can make use of an existing key by directly importing it with:

.. prompt:: bash #

   ceph config-key set mgr/cephadm/ssh_identity_key -i <key>
   ceph config-key set mgr/cephadm/ssh_identity_pub -i <pub>

.. note:: Pass each key file with ``-i``. Without ``-i``,
   ``ceph config-key set`` stores the file's path as the key, and
   ``cephadm`` then fails to connect to hosts with
   ``KeyImportError('Invalid private key')``.

You will then need to restart the Manager daemon to reload the
configuration with:

.. prompt:: bash #

   ceph mgr fail


Security Profiles and SSH Algorithms
------------------------------------

Cephadm SSH connections and ``ceph cephadm generate-key`` automatically honor
Ceph's cluster-wide ``security_profile``:

* ``default``: Defers to ``ssh_config``, configured via ``ceph cephadm
  set-ssh-config`` or ``ssh_config_file``, and ``asyncssh`` defaults.
* ``pq-hybrid``: Prioritizes post-quantum hybrid key exchange
  (``mlkem768x25519-sha256`` and ``mlkem1024nistp384-sha384``) with classical
  ``curve25519-sha256`` / ``ecdh-sha2-nistp384`` fallback (excluding P-256),
  while deferring ciphers, MACs, and host/client keys to ``ssh_config`` and
  ``asyncssh`` defaults. Fails closed if ``asyncssh`` or the host OpenSSL lacks
  ML-KEM support.
* ``fips-140-3``: Enforces FIPS 140-3 key exchange (``ecdh-sha2-nistp384`` and
  ``ecdh-sha2-nistp256``), AES-GCM/CTR ciphers, SHA-2 MACs, and ECDSA/RSA
  SHA-2 host and client signatures, including OpenSSH certificates.
  ``cephadm generate-key`` creates an ECDSA P-384 key, and ED25519 identities
  are rejected.
* ``cnsa-2.0-transitional`` / ``cnsa-2.0``: Enforces hybrid post-quantum
  ML-KEM-1024 key exchange via ``mlkem1024nistp384-sha384``, failing closed if
  unsupported by ``asyncssh`` or the target ``sshd``. It also enforces
  ``aes256-gcm@openssh.com`` and ECDSA P-384 or RSA-SHA2-512 host and client
  signatures until OpenSSH and ``asyncssh`` standardize ``ssh-mldsa87``.
  ``cephadm generate-key`` creates an ECDSA P-384 key, and ED25519 and P-256
  identities are rejected.
* ``custom``: Unlocks the cephadm module options ``ssh_kex_algs``,
  ``ssh_ciphers``, ``ssh_macs``, and ``ssh_host_key_algs`` as comma-separated
  algorithm lists. When left empty, ``ssh_config`` and ``asyncssh`` defaults
  apply. Changing ``security_profile`` or custom ``ssh_*`` options resets
  cached SSH connections automatically so subsequent commands re-negotiate
  under the new policy.


.. _cephadm-ssh-user:

Configuring a Different SSH User
--------------------------------

Cephadm must be able to log into all the Ceph cluster nodes as a user
that has enough privileges to download container images, start containers
and execute commands without prompting for a password. The default user is
``root``. To use another user, give cephadm the name of the user that
performs all the cephadm operations. The user must already exist on every
host.

To set the user, run a command of the following form:

.. prompt:: bash #

   ceph cephadm set-user <user>

For a user other than ``root``, the command prints
``ssh user set to <user>. sudo will be used``.

The ``set-user`` command automatically configures the specified user on all
cluster hosts by running ``cephadm setup-ssh-user`` on each host. That
command checks that the user exists, sets up passwordless sudo access for a
non-root user, and authorizes the cluster's SSH public key for the user.

If you have already configured the user on all hosts by hand, skip the
automatic setup with the ``--skip-pre-steps`` flag:

.. prompt:: bash #

   ceph cephadm set-user <user> --skip-pre-steps

To set up the SSH user on one host by hand, run the
``cephadm setup-ssh-user`` command on that host:

.. prompt:: bash #

   cephadm setup-ssh-user --ssh-user <user> --ssh-pub-key <public_key>

To restrict the ``sudo`` access of that user, see
:ref:`cephadm-sudo-hardening` and
:ref:`cephadm-limiting-passwordless-sudo`.

Customizing the SSH Configuration
---------------------------------

Cephadm generates an appropriate ``ssh_config`` file that is used for
connecting to remote hosts. The configuration looks something like this:

.. code-block:: none

  Host *
    User root
    StrictHostKeyChecking no
    UserKnownHostsFile /dev/null
    ConnectTimeout=30

To print the configuration that is in use, run:

.. prompt:: bash #

   ceph cephadm get-ssh-config

There are two ways to customize this configuration for your environment:

- Import a customized configuration file, which the Monitor stores. Run a
  command of the following form:

  .. prompt:: bash #

     ceph cephadm set-ssh-config -i <ssh_config_file>

  To remove a customized SSH configuration and go back to the default
  behavior, run:

  .. prompt:: bash #

     ceph cephadm clear-ssh-config

- Configure a file location for the SSH configuration file. This approach is
  *not recommended*. Run a command of the following form:

  .. prompt:: bash #

     ceph config set mgr mgr/cephadm/ssh_config_file <path>

  The path name must be visible to *any* Manager daemon, and cephadm runs all
  daemons as containers. The file must therefore either be placed inside a
  customized container image for your deployment, or be distributed by hand
  to the Manager data directory (``/var/lib/ceph/<cluster-fsid>/mgr.<id>`` on
  the host, visible at ``/var/lib/ceph/mgr/ceph-<id>`` from inside the
  container).

Setting Up CA-Signed Keys for the Cluster
-----------------------------------------

Cephadm also supports CA-signed keys for SSH authentication across cluster
hosts. In this setup, cephadm needs a private key and a certificate created
by signing the public key with a CA key, instead of a private key and a
public key. For how to set up hosts for authentication with a CA-signed key,
see :ref:`cephadm-bootstrap-ca-signed-keys`. Once you have the private key
and the signed certificate, set them up for cephadm by running commands of
the following form:

.. prompt:: bash #

   ceph config-key set mgr/cephadm/ssh_identity_key -i <private-key-file>
   ceph config-key set mgr/cephadm/ssh_identity_cert -i <signed-cert-file>

Then restart the Manager daemon so that cephadm loads the new key and
certificate:

.. prompt:: bash #

   ceph mgr fail

.. _cephadm-sudo-hardening:

Sudo Hardening
==============

Sudo hardening restricts sudo privilege escalation for non-root SSH users.
Sudo hardening is not available in Squid, Tentacle or Umbrella.
When sudo hardening is enabled, cephadm runs its commands through the
``cephadm_invoker.py`` script, with controlled privilege escalation.

Enabling Sudo Hardening
-----------------------

To enable sudo hardening for the entire cluster, run a command of the
following form:

.. prompt:: bash #

   ceph cephadm prepare-host-and-enable-sudo-hardening <user>

The ``<user>`` parameter specifies which non-root user is configured for SSH
access. The command performs these steps:

#. Prepares all cluster hosts for sudo hardening:

   - Installs or upgrades the cephadm package (RPM or DEB) with the invoker
     script.
   - Configures restricted sudo access for the non-root user.
   - Sets up SSH key authorization.

#. Enables sudo hardening cluster-wide.

#. Sets the specified user for cluster SSH operations.

The command prints ``Sudo hardening is now active for all cluster
operations.`` and a line ``Affected hosts:`` that lists the prepared hosts.

To prepare one host for sudo hardening by hand, run a command of the
following form on that host:

.. prompt:: bash #

   cephadm prepare-host-sudo-hardening --ssh-user <user> --ssh-pub-key <pub_key>

.. note:: When sudo hardening is enabled, ``ceph orch host add`` connects to
   the new host as the cluster SSH user (see :ref:`cephadm-ssh-user`) and runs
   every command there through ``sudo /usr/libexec/cephadm_invoker.py``. It
   does not make a separate root login to set up the new host.

Sudo Hardening Workflow
-----------------------

When sudo hardening is enabled, the following workflow is used:

#. **Host addition**: Before a new host is added with ``ceph orch host add``,
   the cluster SSH key must be in this user's ``authorized_keys`` file, and
   the user must have passwordless sudo access.
#. **Command execution**: Instead of executing cephadm directly, commands are
   routed through ``cephadm_invoker.py``.
#. **Binary verification**: The invoker validates the hash of the cephadm
   binary before execution. If validation fails, it signals for the binary to
   be deployed again.

The ``cephadm_invoker.py`` script provides the following subcommands:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Subcommand
     - What it does
   * - ``run``
     - Executes the cephadm binary with hash verification.
   * - ``deploy_binary``
     - Deploys the cephadm binary from a temporary file to its final
       location.
   * - ``check_binary``
     - Checks whether a cephadm binary exists.

Sudo Access Restrictions
------------------------

When a host is prepared for sudo hardening, cephadm modifies the sudoers
configuration to limit the commands that the user can run with sudo.

The sudoers file that cephadm writes for the user allows only the
``/usr/libexec/cephadm_invoker.py`` script to be run with ``sudo``.

Security Benefits
-----------------

Sudo hardening validates the hash of the cephadm binary (see
`Sudo Hardening Workflow`_) and runs commands with restricted sudo access
(see `Sudo Access Restrictions`_). All operations are logged for security
auditing.

Disabling Sudo Hardening
------------------------

To disable sudo hardening, set :confval:`mgr/cephadm/sudo_hardening` to
``false`` by running the following command:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/sudo_hardening false

The command prints nothing on success. To check the setting, run
``ceph config get mgr mgr/cephadm/sudo_hardening``, which prints ``false``.

.. note:: Disabling sudo hardening does not automatically revert host
   configurations. Hosts that were prepared for sudo hardening keep the invoker
   setup.

Verification
============

- Check that an added host is listed with its address and labels, and that a
  removed host is no longer listed:

  .. prompt:: bash #

     ceph orch host ls

- Check which hosts are in maintenance mode:

  .. prompt:: bash #

     ceph orch host ls --host-status maintenance

  ``ceph orch host maintenance enter`` prints ``Daemons for Ceph cluster
  <fsid> stopped on host <hostname>. Host <hostname> moved to maintenance
  mode``. By then, cephadm has disabled any NVMe-oF gateways on the host and
  has disabled and stopped the cluster's systemd target on the host,
  ``ceph-<fsid>.target``. While a host is in maintenance mode,
  ``ceph orch host ls`` shows ``Maintenance`` in the ``STATUS`` column, and
  ``ceph health detail`` shows the ``HOST_IN_MAINTENANCE`` warning with a
  line such as ``host1701 is in maintenance``. On a host that is online,
  ``ceph orch host maintenance exit`` enables and starts the systemd target
  and enables the NVMe-oF gateways again, then prints
  ``Ceph cluster <fsid> on <hostname> has exited maintenance mode``.

- Check the CRUSH location of a host that was added with a ``location``:

  .. prompt:: bash #

     ceph osd tree

  The host bucket sits under the buckets named in ``location``. After
  ``ceph orch host rm host1701 --rm-crush-entry``, the bucket is no longer
  listed.

- Check the tuning profiles that cephadm manages:

  .. prompt:: bash #

     ceph orch tuned-profile ls

  An applied profile is listed, and a removed profile is not. On each host
  in the placement of a profile, the file
  ``/etc/sysctl.d/<profile-name>-cephadm-tuned-profile.conf`` exists.
  ``ceph orch tuned-profile rm`` prints
  ``Removed tuned profile <profile-name>`` when it removes a profile.

- Check the SSH user that cephadm uses:

  .. prompt:: bash #

     ceph cephadm get-user

  The command prints the name of the user.

Troubleshooting
===============

- **"Failed to connect to host1701 (192.0.2.1)." or "Can't communicate with
  remote host".** Cephadm cannot log in to the host over SSH. The cluster SSH
  key is not installed for the SSH user on the host (for example, after a
  new key was generated), the host is not reachable, or ``python3`` is not
  installed on the host. Write the current key to a file with
  ``ceph cephadm get-pub-key > ~/ceph.pub``, install it as in step 1 of
  :ref:`cephadm-adding-hosts`, check that the host is reachable, and
  install ``python3`` if it is missing.
- **"Host host1701 (192.0.2.1) failed check(s):" followed by "hostname ...
  does not match expected hostname".** The name given to
  ``ceph orch host add`` is not what ``hostname`` returns on the host. The
  list after the colon holds, for example,
  ``hostname "host1701.example.com" does not match expected hostname
  "host1701"``. See :ref:`cephadm-fqdn`.
- **"failed check(s):" followed by "No time synchronization is active",
  "binary does not appear to be installed" or "No container engine binary
  found".** The host lacks an active time synchronization service, the
  ``systemctl`` or ``lvcreate`` command, or a container engine. Install what
  is missing, as listed in :ref:`cephadm-host-requirements`, then add the
  host again.
- **"Cannot automatically resolve ip address of host host1701. Ip resolved
  to loopback address".** The host name resolves to a loopback address.
  Give the IP address of the host to ``ceph orch host add``.
- **"Not allowed to remove host1701 from cluster. The following daemons are
  running in the host:".** Daemons are still on the host. Drain the host
  first, as in steps 1 to 3 of :ref:`cephadm-removing-hosts`.
- **"host1701 is offline, please use --offline and --force to remove this
  host" or "host1701 is online, please remove host without --offline.".**
  ``ceph orch host rm`` was run with the wrong form for the state of the
  host. Remove an online host as in :ref:`cephadm-removing-hosts`, and an
  offline host that cannot be recovered as in `Offline Host Removal`_.
- **"Host host1701 is the last host with the '_admin' label"**, from
  ``ceph orch host drain``, ``ceph orch host rm`` or
  ``ceph orch host label rm``. The command could remove the last cluster
  configuration and keyring that cephadm manages. Add the ``_admin`` label
  to another host first, or pass ``--force``.
- **"Host host1701 was found explicitly listed in the placements of
  services"**, from ``ceph orch host drain``. Service specs list the host in
  their placement. Update those specs so that they do not list the host, or
  pass ``--force``.
- **"Failed to remove host host1701 from the CRUSH map"**, from
  ``ceph orch host rm --rm-crush-entry``. OSDs are still in the host's CRUSH
  bucket, and the host remains under cephadm control. Drain the host first,
  then remove it again. See `Removing a Host from the CRUSH Map`_.
- **"Maintenance feature is not supported on single node clusters", "Unabe
  to place host1701 in maintenance with upgrade active/paused" or
  "host1701 is offline, please use --offline and --force to take this host
  out of maintenance mode".** The cluster has only one host, an upgrade is
  in progress or paused, or the host is offline when you take it out of
  maintenance mode. See :ref:`cephadm-maintenance-mode` for the upgrade
  workaround and the ``--force`` and ``--offline`` flags.
- **A refusal of "ceph orch host maintenance enter" that ends with "Note:
  Warnings can be bypassed with the --force flag".** A daemon on the host is
  not safe to stop; the lines above the note give the reasons. See the
  ``--force`` flag and the warning in :ref:`cephadm-maintenance-mode`.
- **"Tuned profile '<profile-name>' already exists (--no-overwrite was
  passed)".** A profile with that name exists, and ``--no-overwrite`` kept
  it. To replace it, apply the spec without ``--no-overwrite``.
- **"Failed to apply tuned profile. Invalid sysctl option(s) for host(s)
  detected".** The spec names a ``sysctl`` setting that a host in its
  placement does not have. Correct the setting names, then apply the spec
  again.
- **"Tuned profile <profile-name> does not exist. Nothing to remove."** No
  profile has that name. List the profiles with
  ``ceph orch tuned-profile ls``.
- **"No cluster SSH key defined"**, from ``ceph cephadm get-pub-key``. No
  SSH key is stored. Run ``ceph cephadm generate-key``.
- **"User <user> does not exist on this host. Please create the user first:
  useradd -m -s /bin/bash <user>".** The SSH user does not exist on the
  host. Create the user on every host, then run the command again.
- **"Failed to prepare host host1701 for sudo hardening."**, from
  ``ceph orch host add`` while sudo hardening is enabled. Cephadm could not
  install or upgrade the cephadm package on the host, or could not set up
  the user's SSH key or ``sudo`` access there. The text after ``Error:``
  gives the reason. Fix that,
  check whether ``ceph orch host ls`` lists the host, and run
  ``ceph orch host add`` again.
- **"Error: No SSH public key configured. Run "ceph cephadm generate-key"
  first."**, from ``ceph cephadm prepare-host-and-enable-sudo-hardening``.
  No cluster SSH key is stored. Run ``ceph cephadm generate-key``, install
  the new public key for the SSH user on each host, then run the command
  again.

Next Steps
==========

- Place daemons on hosts by label. See :ref:`orch-placement-by-labels`.
- Deploy OSDs on the new hosts. See :ref:`cephadm-deploy-osds`.
- Upgrade the cluster. See :doc:`/cephadm/upgrade`.

Additional Resources
====================

- :ref:`cephadm-host-requirements`
- :ref:`orchestrator-cli-service-spec`
- :ref:`orchestrator-cli-placement-spec`
- :ref:`cephadm-osd-removal`
- :ref:`crush_map_default_types`
- :ref:`cephadm-stray-host`
- :ref:`client_keyrings_and_configs`
- :ref:`cephadm-bootstrap-ca-signed-keys`
- :ref:`cephadm-config-options`
- :doc:`/cephadm/operations`
- :doc:`/cephadm/upgrade`
