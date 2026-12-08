.. _orchestrator-cli-host-management:

===============
Host Management
===============

Listing Hosts
=============

Run a command of this form to list hosts associated with the cluster:

.. prompt:: bash #

   ceph orch host ls [--format yaml] [--host-pattern <name>] [--label <label>] [--host-status <status>] [--detail]

In commands of this form, the arguments ``host-pattern``, ``label``, and
``host-status`` are optional and are used for filtering.

- ``host-pattern`` is a shell-style glob pattern, for example ``node-0*``. It
  is not a regular expression. It is matched against the whole host name, and
  only matching hosts are returned.
- ``label`` returns only hosts with the specified label.
- ``host-status`` returns only hosts with the specified status (currently
  ``offline`` or ``maintenance``).
- Any combination of these filtering flags is valid. It is possible to filter
  against name, label and status simultaneously, or to filter against any
  proper subset of name, label and status.

The ``detail`` parameter provides more host-related information for cephadm-based
clusters. For example:

.. prompt:: bash #

   ceph orch host ls --detail

.. code-block:: console

    HOST         ADDR            LABELS  STATUS  VENDOR/MODEL                           CPU    RAM    HDD      SSD  NIC
    ceph-master  192.168.122.73  _admin          QEMU (Standard PC (Q35 + ICH9, 2009))  4C/4T  8 GiB  4/1.6TB  -    1
    1 hosts in cluster


.. _cephadm-adding-hosts:

Adding Hosts
============

Hosts must have these :ref:`cephadm-host-requirements` installed.
Hosts without all the necessary requirements will fail to be added to the cluster.

To add each new host to the cluster, perform two steps:

#. Install the cluster's public SSH key in the new host's root user's ``authorized_keys`` file:

   .. prompt:: bash #

      ssh-copy-id -f -i /etc/ceph/ceph.pub root@<new-host>

   For example:

   .. prompt:: bash #

      ssh-copy-id -f -i /etc/ceph/ceph.pub root@host2
      ssh-copy-id -f -i /etc/ceph/ceph.pub root@host3

#. Tell Ceph that the new node is part of the cluster:

   .. prompt:: bash #

      ceph orch host add <newhost> [<ip>] [--labels <label1>[,<label2>...]]

   For example:

   .. prompt:: bash #

      ceph orch host add host2 10.10.0.102
      ceph orch host add host3 10.10.0.103

   It is best to explicitly provide the host IP address.  If an address is
   not provided, then the host name will be immediately resolved via
   DNS and the result will be used.

   One or more labels can also be included to immediately label the
   new host.  For example, by default the ``_admin`` label will direct
   cephadm to maintain a copy of ``ceph.conf`` and the
   ``client.admin`` keyring file in ``/etc/ceph``:

   .. prompt:: bash #

      ceph orch host add host4 10.10.0.104 --labels _admin
      ceph orch host add host4 10.10.0.104 --labels _admin,prometheus,mon,ethelmerman

   When a host is added, cephadm sends a don't-fragment ping from the
   active manager host to the new host, sized to the manager's NIC MTU,
   to detect possible MTU mismatches. If the ping fails, the host is
   still added and a warning is printed.


.. _cephadm-removing-hosts:

Removing Hosts
==============

A host can safely be removed from the cluster after all daemons are removed
from it.

To drain all daemons from a host, run a command of the following form:

.. prompt:: bash #

   ceph orch host drain <host>

The ``_no_schedule`` and ``_no_conf_keyring`` labels will be applied to the
host. See :ref:`cephadm-special-host-labels`.

If you want to drain daemons but leave the managed ``ceph.conf`` and keyring
files on the host, you may pass the ``--keep-conf-keyring`` flag to the
drain command:

.. prompt:: bash #

   ceph orch host drain <host> --keep-conf-keyring

This will apply the ``_no_schedule`` label to the host but not the
``_no_conf_keyring`` label.

All OSDs on the host will be scheduled to be removed. You can check
progress of the OSD removal operation with the following command:

.. prompt:: bash #

   ceph orch osd rm status

See :ref:`cephadm-osd-removal` for more details about OSD removal.

The ``orch host drain`` command also supports a ``--zap-osd-devices``
flag. Setting this flag while draining a host will cause cephadm to zap
the devices of the OSDs it is removing as part of the drain process.

.. warning:: The ``--zap-osd-devices`` flag erases the devices of the OSDs
   that are removed.

.. prompt:: bash #

   ceph orch host drain <host> --zap-osd-devices

Run a command of the following form to determine whether any daemons are
still on the host:

.. prompt:: bash #

   ceph orch ps <host>

After all daemons have been removed from the host, remove the host from the
cluster by running a command of the following form:

.. prompt:: bash #

   ceph orch host rm <host>


Offline Host Removal
--------------------

If a host is offline and cannot be recovered, it can be removed from the
cluster by running a command of the following form:

.. warning:: This can potentially cause data loss. This command forcefully
   purges OSDs from the cluster by calling ``osd purge-actual`` for each OSD.
   Any service specs that still contain this host should be manually updated.
   For more information, see :ref:`orchestrator-cli-service-spec`.

.. prompt:: bash #

   ceph orch host rm <host> --offline --force


.. _orchestrator-host-labels:

Host Labels
===========

The orchestrator supports assigning labels to hosts. Labels
are free-form and have no particular meaning by themselves. Each host
can have multiple labels. They can be used to specify the placement
of daemons. For more information, see :ref:`orch-placement-by-labels`.

Labels can be added when adding a host with the ``--labels`` flag:

.. prompt:: bash #

   ceph orch host add host1 --labels=my_label1
   ceph orch host add host1 --labels=my_label1,my_label2

To add a label to an existing host, run:

.. prompt:: bash #

   ceph orch host label add host1 my_label

To remove a label, run:

.. prompt:: bash #

   ceph orch host label rm host1 my_label


.. _cephadm-special-host-labels:

Special Host Labels
-------------------

The following host labels have a special meaning to cephadm.  All start with ``_``.

* ``_no_schedule``: *Do not schedule or deploy daemons on this host*.

  This label prevents cephadm from deploying daemons on this host.  If it is added to
  an existing host that already contains Ceph daemons, it will cause cephadm to move
  those daemons elsewhere (except OSDs, which are not removed automatically).

* ``_no_conf_keyring``: *Do not deploy config files or keyrings on this host*.

  This label is effectively the same as ``_no_schedule`` but instead of working for
  daemons it works for client keyrings and ``ceph.conf`` files that are being managed
  by cephadm.

* ``_no_autotune_memory``: *Do not autotune memory on this host*.

  This label prevents daemon memory from being tuned even when the
  ``osd_memory_target_autotune`` or a similar option is enabled for one or more
  daemons on that host. See :ref:`osd_autotune`.

* ``_admin``: *Distribute config files and keyrings to this host*.

  By default, an ``_admin`` label is applied to the first host in the cluster (where
  bootstrap was originally run), and the ``client.admin`` key is set to be distributed
  to that host via the ``ceph orch client-keyring ...`` function.  Adding this label
  to additional hosts will normally cause cephadm to deploy configuration and keyring files
  in ``/etc/ceph``. In addition to the default location ``/etc/ceph/``,
  cephadm also stores config and keyring files in the
  ``/var/lib/ceph/<fsid>/config`` directory.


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
* Adding the ``--force`` and ``--offline`` flags to the ``exit`` command
  causes cephadm to mark hosts that are in maintenance mode and offline as
  no longer in maintenance mode. Without ``--force``, the ``--offline`` flag
  is rejected. Note that if the host comes online, the
  Ceph daemons on the host will remain in the stopped state. The ``--force``
  and ``--offline`` flags of the ``exit`` command are meant to be run on
  hosts that are in maintenance mode and that are permanently offline prior
  to the removal of those hosts from cephadm management by running the
  ``ceph orch host rm`` command.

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

See also :ref:`cephadm-fqdn`.


Rescanning Host Devices
=======================

Some servers and external enclosures may not register device removal or insertion with the
kernel. In these scenarios, you'll need to perform a device rescan on the appropriate host.
A rescan is typically non-disruptive, and can be performed with the following CLI command:

.. prompt:: bash #

   ceph orch host rescan <hostname> [--with-summary]

The ``with-summary`` flag provides a breakdown of the number of HBAs found and scanned, together
with any that failed:

.. prompt:: bash #

   ceph orch host rescan rh9-ceph1 --with-summary

.. code-block:: console

   Ok. 2 adapters detected: 2 rescanned, 0 skipped, 0 failed (0.32s)


Creating many Hosts at Once
===========================

Many hosts can be added at once using ``ceph orch apply -i`` by submitting
a multi-document YAML file:

.. code-block:: yaml

    service_type: host
    hostname: node-00
    addr: 192.168.0.10
    labels:
    - example1
    - example2
    ---
    service_type: host
    hostname: node-01
    addr: 192.168.0.11
    labels:
    - grafana
    ---
    service_type: host
    hostname: node-02
    addr: 192.168.0.12

This can be combined with :ref:`service specifications<orchestrator-cli-service-spec>`
to create a cluster spec file to deploy a whole cluster in one command.
Command of the form ``cephadm bootstrap --apply-spec`` can be used to also do
this during bootstrap.

Cluster SSH Keys must be copied to hosts prior to adding them,
see :ref:`cephadm-ssh-configuration` below.


Setting the Initial CRUSH Location of a Host
============================================

Hosts can contain a ``location`` identifier which will instruct cephadm to
create a new CRUSH host bucket located in the specified hierarchy.
You can specify more than one element of the tree when doing so (for
instance if you want to ensure that the rack that a host is being
added to is also added to the default bucket), for example:

.. code-block:: yaml

    service_type: host
    hostname: node-00
    addr: 192.168.0.10
    location:
      root: default
      rack: rack1

.. note::

  The ``location`` attribute will affect only the initial CRUSH location.
  Subsequent changes to the ``location`` property will be ignored.
  Removing a host will not remove an associated CRUSH bucket unless the
  ``--rm-crush-entry`` flag is provided to the ``orch host rm`` command.
  The exception is the removal of an offline host with ``--offline --force``:
  cephadm then purges the host's OSDs and also tries to remove the host's
  CRUSH bucket.

See also :ref:`crush_map_default_types`.


Removing a Host from the CRUSH Map
==================================

The ``ceph orch host rm`` command has support for removing the associated host bucket
from the CRUSH map. This is done by providing the ``--rm-crush-entry`` flag.

.. prompt:: bash #

   ceph orch host rm host1 --rm-crush-entry

When this flag is specified, cephadm will attempt to remove the host bucket
from the CRUSH map as part of the host removal process. Note that if
it fails to do so, cephadm will report the failure and the host will remain under
cephadm control.

.. note::

  Removal from the CRUSH map will fail if there are OSDs deployed on the
  host. If you would like to remove all the host's OSDs as well, please start
  by using the ``ceph orch host drain`` command to do so. Once the OSDs
  have been removed, then you may direct cephadm to remove the CRUSH bucket
  along with the host using the ``--rm-crush-entry`` flag.


OS Tuning Profiles
==================

Cephadm can be used to manage operating system tuning profiles that apply
``sysctl`` settings to sets of hosts.

To do so, create a YAML spec file in the following format:

.. code-block:: yaml

    profile_name: 23-mon-host-profile
    placement:
      hosts:
        - mon-host-01
        - mon-host-02
    settings:
      fs.file-max: 1000000
      vm.swappiness: '13'

Apply the tuning profile by running a command of the following form:

.. prompt:: bash #

   ceph orch tuned-profile apply -i <tuned-profile-file-name>

This profile is written to a file under ``/etc/sysctl.d/`` on each host
specified in the ``placement`` block, and then ``sysctl --system`` is
run on the host.

.. note::

  The exact filename that the profile is written to within ``/etc/sysctl.d/``
  is ``<profile-name>-cephadm-tuned-profile.conf``, where ``<profile-name>`` is
  the ``profile_name`` setting that you specify in the YAML spec. We suggest
  naming these profiles following the usual ``sysctl.d`` ``NN-xxxxx`` convention. Because
  sysctl settings are applied in lexicographical order (sorted by the filename
  in which the setting is specified), you may want to carefully choose
  the ``profile_name`` in your spec so that it is applied before or after other
  configuration files. Careful selection ensures that values supplied here override or
  do not override those in other ``sysctl.d`` files as desired.

.. note::

  These settings are applied only at the host level, and are not specific
  to any particular daemon or container.

.. note::

  Applying tuning profiles is idempotent when the ``--no-overwrite`` option is
  passed. Moreover, if the ``--no-overwrite`` option is passed, existing
  profiles with the same name are not overwritten.


Viewing Profiles
----------------

Run the following command to view all the profiles that cephadm currently manages:

.. prompt:: bash #

   ceph orch tuned-profile ls

.. note::

  To make modifications and re-apply a profile, pass ``--format yaml`` to the
  ``tuned-profile ls`` command. The ``tuned-profile ls --format yaml`` command
  presents the profiles in a format that is easy to copy and re-apply.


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

To add or modify a setting in an existing profile:

.. prompt:: bash #

   ceph orch tuned-profile add-setting <profile-name> <setting-name> <value>

To remove a setting from an existing profile:

.. prompt:: bash #

   ceph orch tuned-profile rm-setting <profile-name> <setting-name>

.. note::

  Modifying the placement requires re-applying a profile with the same name.
  Remember that profiles are tracked by their names, so when a profile with the
  same name as an existing profile is applied, it overwrites the old profile
  unless the ``--no-overwrite`` flag is passed.


.. _cephadm-ssh-configuration:

SSH Configuration
=================

Cephadm uses SSH to connect to remote hosts.  SSH uses a key to authenticate
with those hosts in a secure way.


Default Behavior
----------------

Cephadm stores an SSH key in the Monitors' ``config-key`` store, under
``mgr/cephadm/ssh_identity_key`` and ``mgr/cephadm/ssh_identity_pub``, and
uses it to connect to remote hosts.  When the cluster is bootstrapped, this SSH
key is generated automatically and no additional configuration
is necessary.

The currently stored SSH key can be deleted with:

.. warning:: ``ceph cephadm clear-key`` removes the stored SSH private key,
   public key and certificate.

.. prompt:: bash #

   ceph cephadm clear-key


A *new* SSH key can be generated with:

.. prompt:: bash #

   ceph cephadm generate-key

The public portion of the SSH key can be retrieved with:

.. prompt:: bash #

   ceph cephadm get-pub-key

You can make use of an existing key by directly importing it with:

.. prompt:: bash #

   ceph config-key set mgr/cephadm/ssh_identity_key -i <key>
   ceph config-key set mgr/cephadm/ssh_identity_pub -i <pub>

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
and execute commands without prompting for a password. If you do not want
to use the "root" user (default option in cephadm), you must provide
cephadm the name of the user that is going to be used to perform all the
cephadm operations. Run a command of the following form:

.. prompt:: bash #

   ceph cephadm set-user <user>

The ``set-user`` command automatically configures the specified user on all cluster
hosts by calling ``cephadm setup-ssh-user`` on each host. This command includes the following:

- Setting up passwordless sudo access for non-root users
- Authorizing the cluster's SSH public key for the user

If you have already manually configured the user on all hosts, you can skip
the automatic setup by using the ``--skip-pre-steps`` flag:

.. prompt:: bash #

   ceph cephadm set-user <user> --skip-pre-steps

For manual setup of SSH users on individual hosts, you can use the
``cephadm setup-ssh-user`` command directly:

.. prompt:: bash #

   cephadm setup-ssh-user --ssh-user <user> --ssh-pub-key <public_key>

This command validates that the user exists, configures passwordless sudo access,
and authorizes the SSH public key.


Customizing the SSH Configuration
---------------------------------

Cephadm generates an appropriate ``ssh_config`` file that is
used for connecting to remote hosts.  The configuration looks
something like this::

  Host *
    User root
    StrictHostKeyChecking no
    UserKnownHostsFile /dev/null
    ConnectTimeout=30

To print the configuration that is in use, run ``ceph cephadm get-ssh-config``.

There are two ways to customize this configuration for your environment:

#. Import a customized configuration file that will be stored
   by the Monitor with:

   .. prompt:: bash #

      ceph cephadm set-ssh-config -i <ssh_config_file>

   To remove a customized SSH config and revert back to the default behavior:

   .. prompt:: bash #

      ceph cephadm clear-ssh-config

#. You can configure a file location for the SSH configuration file with:

   .. prompt:: bash #

      ceph config set mgr mgr/cephadm/ssh_config_file <path>

   We do *not recommend* this approach.  The path name must be
   visible to *any* Manager daemon, and cephadm runs all daemons as
   containers. That means that the file must either be placed
   inside a customized container image for your deployment, or
   manually distributed to the Manager data directory
   (``/var/lib/ceph/<cluster-fsid>/mgr.<id>`` on the host, visible at
   ``/var/lib/ceph/mgr/ceph-<id>`` from inside the container).


Setting up CA-signed Keys for the Cluster
-----------------------------------------

Cephadm also supports using CA signed keys for SSH authentication
across cluster nodes. In this setup, instead of needing a private
key and a public key, we instead need a private key and a certificate
created by signing the public key with a CA key. For more information
on setting up nodes for authentication using a CA-signed key, see
:ref:`cephadm-bootstrap-ca-signed-keys`. Once you have your private
key and signed certificate, they can be set up for cephadm to use by running
commands of the following form:

.. prompt:: bash #

   ceph config-key set mgr/cephadm/ssh_identity_key -i <private-key-file>
   ceph config-key set mgr/cephadm/ssh_identity_cert -i <signed-cert-file>


.. _cephadm-fqdn:

Fully Qualified Domain Names vs Bare Host Names
===============================================

.. note::

  Cephadm demands that the name of the host given via ``ceph orch host add``
  equals the output of ``hostname`` on remote hosts.

Otherwise cephadm can't be sure that names returned by
``ceph * metadata`` match the hosts known to cephadm. This might result
in a :ref:`cephadm-stray-host` warning.

When configuring new hosts, there are two **valid** ways to set the
``hostname`` of a host:

#. Using the bare host name. In this case:

   - ``hostname`` returns the bare host name.
   - ``hostname -f`` returns the FQDN.

#. Using the fully qualified domain name as the host name. In this case:

   - ``hostname`` returns the FQDN.
   - ``hostname -s`` return the bare host name.

Note that ``man hostname`` recommends ``hostname`` to return the bare
host name:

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

Which means, ``man hostname`` recommends ``hostname`` to return the bare
host name. This in turn means that Ceph will return the bare host names
when executing ``ceph * metadata``. This in turn means cephadm also
requires the bare host name when adding a host to the cluster:
``ceph orch host add <bare-name>``.

.. _cephadm-sudo-hardening:

Sudo Hardening
==============

Cephadm supports sudo hardening to enhance security by restricting sudo privilege
escalation for non-root SSH users. When sudo hardening is enabled, cephadm uses the
``cephadm_invoker.py`` script to securely execute cephadm commands with controlled
privilege escalation.

Enabling Sudo Hardening
-----------------------

To enable sudo hardening for the entire cluster, use the following command:

.. prompt:: bash #

  ceph cephadm prepare-host-and-enable-sudo-hardening <user>

This command performs a comprehensive sudo hardening setup:

1. **Host Preparation**: Prepares all cluster hosts for sudo hardening by:
   - Installing/upgrading the cephadm package (RPM or DEB) with the invoker script
   - Configuring restricted sudo access for non-root users
   - Setting up SSH key authorization

2. **SSH User Configuration**: Sets the specified user for cluster SSH operations

3. **Global Enablement**: Enables sudo hardening cluster-wide

The ``<user>`` parameter specifies which non-root user should be configured for SSH access.
This user will have restricted sudo access configured through the sudoers file.

You can manually prepare a host for sudo hardening using:

.. prompt:: bash #

  cephadm prepare-host-sudo-hardening --ssh-user <user> --ssh-pub-key <pub_key>

.. note:: When sudo hardening is enabled, ``ceph orch host add`` connects to
   the new host as the cluster SSH user (see :ref:`cephadm-ssh-user`) and runs
   every command there through ``sudo /usr/libexec/cephadm_invoker.py``. It
   does not make a separate root login to set up the new host.

Sudo Hardening Workflow
-----------------------

When sudo hardening is enabled, the following workflow is used:

1. **Host Addition**: Before adding a new host with ``ceph orch host add``,
   the cluster SSH key needs to be added to this user's ``authorized_keys``
   file and non-root users must have passwordless sudo access.
2. **Command Execution**: Instead of executing cephadm directly, commands are
   routed through ``cephadm_invoker.py``
3. **Binary Verification**: The invoker validates the cephadm binary's hash before execution
4. **Secure Execution**: Commands are executed with restricted permissions

The ``cephadm_invoker.py`` script provides the following subcommands:

- ``run``: Execute cephadm binary with hash verification
- ``deploy_binary``: Deploy cephadm binary from a temporary file to its final
  location
- ``check_binary``: Check if a cephadm binary exists

Sudo Access Restrictions
-------------------------

Sudo hardening restricts sudo access for non-root users to enhance security. When a
host is prepared for sudo hardening, the sudoers configuration is modified to limit
the commands that can be executed with sudo. This prevents unauthorized command
execution while still allowing necessary cephadm operations.

The sudoers file that cephadm writes for the user allows only the
``/usr/libexec/cephadm_invoker.py`` script to be run with ``sudo``.

Security Benefits
-----------------
Sudo hardening provides the following security benefits:

1. The invoker validates the cephadm binary's hash
2. If validation fails, it signals for binary redeployment
3. Commands are executed with restricted sudo permissions
4. All operations are logged for security auditing


Disabling Sudo Hardening
------------------------

To disable sudo hardening:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/sudo_hardening false

.. note:: Disabling sudo hardening does not automatically revert host configurations.
   Hosts that were prepared for sudo hardening will retain the invoker setup.
