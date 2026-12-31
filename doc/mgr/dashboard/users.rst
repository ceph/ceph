.. _dashboard-user-role-management:

================================
Manage Dashboard Users and Roles
================================

.. meta::
   :description: Create Ceph Dashboard users, give them system or custom roles, and set the password policy and account lock-out.
   :ceph-page-type: reference

You can manage users and roles in the Dashboard or on the command line. In the
Dashboard, open the settings menu (the gear icon at the top right) and choose
**User management**:

* On the **Users** tab, choose **Create**, enter a user name and password, and
  choose at least one role.
* On the **Roles** tab, choose **Create** to make your own role, or select an
  existing role and choose **Clone** to start from it.

The commands below do the same, and more. To use the accounts of your
organization instead, see :ref:`dashboard-sso`.

User Accounts
-------------

The Ceph Dashboard supports multiple user accounts. Each user account
consists of a username, a password (stored as a ``bcrypt`` hash),
an optional name, and an optional email address.

If a new user is created via the Web UI, it is possible to set an option that the
user must assign a new password when they log in for the first time.

User accounts are stored in the monitors' configuration key store
(``ceph config-key``, key ``mgr/dashboard/accessdb_v2``), and are available to
all ``ceph-mgr`` instances.

We provide a set of CLI commands to manage user accounts:

- *Show User(s)*:

  .. prompt:: bash #

     ceph dashboard ac-user-show [<username>]

- *Create User*:

  .. prompt:: bash #

     ceph dashboard ac-user-create [--enabled] [--force-password] [--pwd_update_required] [--pwd_expiration_date <timestamp>] <username> -i <file-containing-password> [<rolename>] [<name>] [<email>]

  To bypass password policy checks use the ``--force-password`` option.
  Add the ``--pwd_update_required`` option so that a newly created user has
  to change their password after the first login. ``--pwd_expiration_date``
  takes a future Unix timestamp in seconds. Accounts are enabled by default;
  ``--enabled=false`` creates a disabled account.

- *Delete User*:

  .. prompt:: bash #

     ceph dashboard ac-user-delete <username>

- *Change Password*:

  .. prompt:: bash #

     ceph dashboard ac-user-set-password [--force-password] <username> -i <file-containing-password>

- *Change Password Hash*:

  .. prompt:: bash #

     ceph dashboard ac-user-set-password-hash <username> -i <file-containing-password-hash>

  The hash must be a bcrypt hash and salt. This can be used to import users
  from an external database. Do not use a hash copied from documentation:
  anyone who knows the matching password can log in.

- *Modify User (name, and email)*:

  .. prompt:: bash #

     ceph dashboard ac-user-set-info <username> <name> <email>

- *Disable User*:

  .. prompt:: bash #

     ceph dashboard ac-user-disable <username>

- *Enable User*:

  .. prompt:: bash #

     ceph dashboard ac-user-enable <username>

User Roles and Permissions
--------------------------

User accounts are associated with a set of roles that define which
dashboard functionality can be accessed.

The Dashboard functionality/modules are grouped within a *security scope*.
Security scopes are predefined and static. The current available security
scopes are:

- **hosts**: includes all features related to the ``Hosts`` menu
  entry.
- **config-opt**: includes all features related to management of Ceph
  configuration options.
- **pool**: includes all features related to pool management.
- **osd**: includes all features related to OSD management.
- **monitor**: includes all features related to monitor management.
- **rbd-image**: includes all features related to RBD image
  management.
- **rbd-mirroring**: includes all features related to RBD mirroring
  management.
- **iscsi**: includes all features related to iSCSI management.
- **rgw**: includes all features related to RADOS Gateway (RGW) management.
- **cephfs**: includes all features related to CephFS management.
- **nfs-ganesha**: includes all features related to NFS Ganesha management.
- **manager**: includes all features related to Ceph Manager
  management.
- **log**: includes all features related to Ceph logs management.
- **grafana**: includes all features related to Grafana proxy.
- **prometheus**: includes all features related to Prometheus alert management.
- **dashboard-settings**: allows you to change dashboard settings.
- **nvme-of**: includes all features related to NVMe-oF gateway
  management.
- **smb**: includes all features related to SMB management (Tentacle
  and later).
- **cephfs-mirror**: includes all features related to CephFS mirroring
  (Umbrella and later).
- **user**: includes all features related to dashboard user and role
  management.

A *role* specifies a set of mappings between a *security scope* and a set of
*permissions*. There are four types of permissions:

- **read**
- **create**
- **update**
- **delete**

See below for an example of a role specification, as a Python dictionary
(``ceph dashboard ac-role-show <rolename>`` prints roles in this form as
JSON)::

  # example of a role
  {
    'name': 'my_new_role',
    'description': 'My new role',
    'scopes_permissions': {
      'pool': ['read', 'create'],
      'rbd-image': ['read', 'create', 'update', 'delete']
    }
  }

The above role dictates that a user has *read* and *create* permissions for
features related to pool management, and has full permissions for
features related to RBD image management.

The Dashboard provides a set of predefined roles that we call
*system roles*, which can be used right away by a fresh Ceph Dashboard
installation.

The system roles are:

- **administrator**: allows full permissions for all security scopes.
- **read-only**: allows *read* permission for all security scopes except
  *dashboard-settings* and *config-opt*, and in Umbrella and later also
  except *user*.
- **block-manager**: allows full permissions for the *rbd-image*,
  *rbd-mirroring*, *iscsi* and *nvme-of* scopes.
- **rgw-manager**: allows full permissions for the *rgw* scope.
- **cluster-manager**: allows full permissions for the *hosts*, *osd*,
  *monitor*, *manager*, *config-opt* and *log* scopes.
- **pool-manager**: allows full permissions for the *pool* scope.
- **cephfs-manager**: allows full permissions for the *cephfs* scope, and in
  Vampire and later also for the *cephfs-mirror* scope.
- **ganesha-manager**: allows full permissions for the *nfs-ganesha*,
  *cephfs* and *rgw* scopes.
- **smb-manager** (Tentacle and later): allows full permissions for the
  *smb*, *cephfs* and *rgw* scopes.

Each role also grants *read* permission on some related scopes, such as
*grafana* and *prometheus*. These extra permissions differ between
releases. To see the exact permissions of a role, run
``ceph dashboard ac-role-show <rolename>``.

The list of available roles can be retrieved with the following command:

.. prompt:: bash #

   ceph dashboard ac-role-show [<rolename>]

You can also use the CLI to create new roles. The available commands are the
following:

- *Create Role*:

  .. prompt:: bash #

     ceph dashboard ac-role-create <rolename> [<description>]

- *Delete Role*:

  .. prompt:: bash #

     ceph dashboard ac-role-delete <rolename>

- *Add Scope Permissions to Role*:

  .. prompt:: bash #

     ceph dashboard ac-role-add-scope-perms <rolename> <scopename> <permission> [<permission>...]

- *Delete Scope Permission from Role*:

  .. prompt:: bash #

     ceph dashboard ac-role-del-scope-perms <rolename> <scopename>

To assign roles to users, the following commands are available:

- *Set User Roles*:

  .. prompt:: bash #

     ceph dashboard ac-user-set-roles <username> <rolename> [<rolename>...]

- *Add Roles To User*:

  .. prompt:: bash #

     ceph dashboard ac-user-add-roles <username> <rolename> [<rolename>...]

- *Delete Roles from User*:

  .. prompt:: bash #

     ceph dashboard ac-user-del-roles <username> <rolename> [<rolename>...]

Example of User and Custom Role Creation
----------------------------------------

In this section we show a complete example of the commands that
create a user account that can manage RBD images, view and create Ceph pools,
and has read-only access to other scopes.

1. *Create the user*:

   .. prompt:: bash #

      ceph dashboard ac-user-create bob -i <file-containing-password>

2. *Create role and specify scope permissions*:

   .. prompt:: bash #

      ceph dashboard ac-role-create rbd/pool-manager
      ceph dashboard ac-role-add-scope-perms rbd/pool-manager rbd-image read create update delete
      ceph dashboard ac-role-add-scope-perms rbd/pool-manager pool read create

3. *Associate roles to user*:

   .. prompt:: bash #

      ceph dashboard ac-user-set-roles bob rbd/pool-manager read-only

Password Policy
---------------

By default the password policy feature is enabled, which includes the
following checks:

- Is the password at least N characters long?
- Are the old and new password the same?

The password policy feature can be switched on or off completely:

.. prompt:: bash #

    ceph dashboard set-pwd-policy-enabled <true|false>

The following individual checks can also be switched on or off:

.. prompt:: bash #

  ceph dashboard set-pwd-policy-check-length-enabled <true|false>
  ceph dashboard set-pwd-policy-check-oldpwd-enabled <true|false>
  ceph dashboard set-pwd-policy-check-username-enabled <true|false>
  ceph dashboard set-pwd-policy-check-exclusion-list-enabled <true|false>
  ceph dashboard set-pwd-policy-check-complexity-enabled <true|false>
  ceph dashboard set-pwd-policy-check-sequential-chars-enabled <true|false>
  ceph dashboard set-pwd-policy-check-repetitive-chars-enabled <true|false>

Additionally the following options are available to configure password
policy.

- Minimum password length (defaults to 8):

.. prompt:: bash #

   ceph dashboard set-pwd-policy-min-length <N>

- Minimum password complexity (defaults to 10):

  .. prompt:: bash #

     ceph dashboard set-pwd-policy-min-complexity <N>

  Password complexity is calculated by classifying each character in
  the password. The complexity count starts by 0. A character is rated by
  the following rules in the given order.

  - Increase by 1 if the character is a digit.
  - Increase by 1 if the character is a lower case ASCII character.
  - Increase by 2 if the character is an upper case ASCII character.
  - Increase by 3 if the character is a special character like ``!"#$%&'()*+,-./:;<=>?@[\]^_`{|}~``.
  - Increase by 5 if the character has not been classified by one of the previous rules.

- A list of comma separated words that are not allowed to be used in a
  password:

  .. prompt:: bash #

     ceph dashboard set-pwd-policy-exclusion-list <word>[,...]

Account Lock-out
----------------

It disables a user account if a user repeatedly enters the wrong credentials
for multiple times. It is enabled by default to prevent brute-force or dictionary
attacks. The user can get or set the default number of lock-out attempts using
these commands respectively:

.. prompt:: bash #

   ceph dashboard get-account-lockout-attempts
   ceph dashboard set-account-lockout-attempts <value:int>

.. warning::

  This feature can be disabled by setting the default number of lock-out attempts to 0.
  However, by disabling this feature, the account is more vulnerable to brute-force or
  dictionary based attacks. This can be disabled by:

  .. prompt:: bash #

     ceph dashboard set-account-lockout-attempts 0

Enable a Locked User
--------------------

If a user account is disabled as a result of multiple invalid login attempts, then
it needs to be manually enabled by the administrator. This can be done by the following
command:

.. prompt:: bash #

   ceph dashboard ac-user-enable <username>
