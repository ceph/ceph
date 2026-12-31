.. _dashboard-troubleshooting:

==========================
Troubleshoot the Dashboard
==========================

.. meta::
   :description: Fix common Ceph Dashboard problems: finding the address, signing in, features that do not work, logs, and reporting issues.
   :ceph-page-type: procedure

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - What you see
     - Where to look
   * - You don't know the address
     - `Locating the Dashboard`_
   * - The page doesn't load
     - `Accessing the Dashboard`_
   * - The Dashboard rejects your password
     - `Trouble Logging into the Dashboard`_
   * - A page shows an error
     - `A Dashboard Feature is Not Working`_
   * - The Object pages show an error
     - :ref:`dashboard-enabling-object-gateway`
   * - Charts are empty or the **Alerts** page asks for configuration
     - :ref:`dashboard-monitoring`
   * - A menu entry is missing
     - Your role may not allow it, see :ref:`dashboard-user-role-management`,
       or the feature may be turned off, see :ref:`dashboard-feature-toggles`

Locating the Dashboard
----------------------

If you are unsure of the location of the Ceph Dashboard, run the following command:

.. prompt:: bash #

   ceph mgr services | jq .dashboard

::

    "https://host:port/"

The command returns the URL where the Ceph Dashboard is located: ``https://<host>:<port>/``

.. note::

    Many Ceph tools return results in JSON format. We suggest that
    you install the `jq <https://jqlang.org/>`_ command-line
    utility to facilitate working with JSON data.


Accessing the Dashboard
-----------------------

If you are unable to access the Ceph Dashboard, run the following
commands:

#. Verify the Ceph Dashboard module is enabled:

   .. prompt:: bash #

      ceph mgr module ls -f json | jq .enabled_modules

   Ensure the Ceph Dashboard module is listed in the return value of the
   command. Example snipped output from the command above::

    [
      "dashboard",
      "iostat",
      "nfs"
    ]

#. If it is not listed, activate the module with the following command:

   .. prompt:: bash #

      ceph mgr module enable dashboard

#. Check the Ceph Dashboard and/or ``ceph-mgr`` log files for any errors.

   * Check if ``ceph-mgr`` log messages are written to a file by:

     .. prompt:: bash #

        ceph config show mgr.<id> log_to_file

     This shows the value that the running daemon uses. Daemons deployed by
     cephadm do not log to files by default; see :ref:`cephadm-logs`.

   * Get the location of the log file (it's ``/var/log/ceph/<cluster-name>-<daemon-name>.log``
     by default):

     .. prompt:: bash #

        ceph config get mgr log_file

     ::

        /var/log/ceph/$cluster-$name.log

#. Ensure the SSL/TLS support is configured properly:

   * Check if the SSL/TLS support is enabled:

     .. prompt:: bash #

        ceph config get mgr mgr/dashboard/ssl

   * If the command returns ``true``, verify a certificate exists by:

     .. prompt:: bash #

        ceph config-key get mgr/dashboard/crt

     and:

     .. prompt:: bash #

        ceph config-key get mgr/dashboard/key

   * If either command fails with ``Error ENOENT``, no certificate or key is
     stored. Run the following command to generate a self-signed certificate,
     or follow the instructions in :ref:`dashboard-ssl-tls-support`:

     .. prompt:: bash #

        ceph dashboard create-self-signed-cert


Trouble Logging into the Dashboard
----------------------------------

If you are unable to log into the Ceph Dashboard and you receive the following
error, run through the procedural checks below:

.. image:: ../../images/dashboard/invalid-credentials.png
   :align: center

#. Check that your user credentials are correct. If you are seeing the
   notification message above when trying to log into the Ceph Dashboard, it
   is likely you are using the wrong credentials. Double check your username
   and password, and ensure that your keyboard's caps lock is not enabled by accident.

#. If your user credentials are correct, but you are experiencing the same
   error, check that the user account exists:

   .. prompt:: bash #

      ceph dashboard ac-user-show <username>

   This command returns your user data. If the user does not exist, it will
   print::

      Error ENOENT: User '<username>' does not exist

#. Check if the user is enabled:

   .. prompt:: bash #

      ceph dashboard ac-user-show <username> | jq .enabled

   ::

    true

   Check if ``enabled`` is set to ``true`` for your user. If not the user is
   not enabled, run:

   .. prompt:: bash #

      ceph dashboard ac-user-enable <username>

Please see :ref:`dashboard-user-role-management` for more information.


A Dashboard Feature is Not Working
----------------------------------

When an error occurs on the backend, you will usually receive an error
notification on the frontend. Run through the following scenarios to debug.

#. Check the Ceph Dashboard and ``ceph-mgr`` logfile(s) for any errors. These can
   be found by searching for keywords, such as *500 Internal Server Error*,
   followed by ``traceback``. The end of a traceback contains more details about
   what exact error occurred.
#. Check your web browser's JavaScript Console for any errors.


Ceph Dashboard Logs
-------------------

Dashboard Debug Flag
^^^^^^^^^^^^^^^^^^^^

With this flag enabled, error traceback is included in backend responses.

To enable this flag via the Ceph Dashboard, navigate from *Administration* to
*Manager modules*. Select *Dashboard module* and click the edit button. Click
the *debug* checkbox and update.

To enable it via the CLI, run the following command:

.. prompt:: bash #

   ceph dashboard debug enable


Setting Logging Level of Dashboard Module
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Setting the logging level to debug makes the log more verbose and helpful for
debugging.

#. Increase the logging level of manager daemons:

   .. prompt:: bash #

      ceph tell mgr config set debug_mgr 20

#. Adjust the logging level of the Ceph Dashboard module via the Dashboard or
   CLI:

   * Navigate from *Administration* to *Manager modules*. Select *Dashboard
     module* and click the edit button. Modify the ``log_level`` configuration.
   * To adjust it via the CLI, run the following command:

     .. prompt:: bash #

        ceph config set mgr mgr/dashboard/log_level debug

#. High log levels can result in considerable log volume, which can
   easily fill up your filesystem or central log store. Set a calendar
   reminder for an hour, a day, or a week in the future to revert a temporary
   logging increase. Any current, non-default setting may be shown with the
   below command:

   .. prompt:: bash #

      ceph config dump | grep mgr/dashboard/log_level

   ::

      ...
      mgr advanced  mgr/dashboard/log_level debug
      ...

   To return both settings to their defaults, run:

   .. prompt:: bash #

      ceph config rm mgr mgr/dashboard/log_level
      ceph tell mgr config set debug_mgr 2/5

   Do not use ``ceph config reset`` for this. ``ceph config reset <num>``
   reverts the configuration of the whole cluster to the historical version
   ``<num>`` shown by ``ceph config log``.

.. _centralized-logging:

Enable Centralized Logging in Dashboard
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To learn more about centralized logging, see :ref:`cephadm-monitoring-centralized-logs`

1. Create the Loki service on any particular host using "Create Services" option.

2. Similarly create the Alloy service, which by default is deployed on all
   the running hosts. In Squid and Tentacle, create the Promtail
   service instead.

3. To see debug-level messages as well as info-level events, run the following command via CLI:

   .. prompt:: bash #

      ceph config set mgr mgr/cephadm/log_to_cluster_level debug

4. To enable logging to files, run the following commands via CLI:

   .. prompt:: bash #

      ceph config set global log_to_file true
      ceph config set global mon_cluster_log_to_file true

5. Go to *Observability* > *Logs* and open the *Daemon Logs* tab (named
   *Service instance logs* in later releases).

6. Click the *Label browser* button to see predefined labels, such as
   ``filename`` and ``job``, that help you query the logs.

7. You can query the logs with LogQL for advanced search and perform some
   calculations as well - https://grafana.com/docs/loki/latest/query/.


Reporting issues from Dashboard
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The Ceph Dashboard and the ``feedback`` Manager module provide two ways to
create an issue in the Ceph Issue Tracker: the command line and the
dashboard user interface. Both need the ``feedback`` module:

.. prompt:: bash #

   ceph mgr module enable feedback

To create an issue in the Ceph Issue Tracker, a user needs to have an account
on the issue tracker. Under the ``my account`` tab in the Ceph Issue Tracker,
the user can see their API access key. This key is used for authentication
when creating a new issue. To store the Ceph API access key, in the CLI run:

.. prompt:: bash #

   ceph feedback set api-key <api-key>

Then on successful update, you can create an issue using:

.. prompt:: bash #

   ceph feedback issue report <project> <tracker_type> <subject> <description>

Quote a subject or a description that contains spaces.

The available projects to create an issue on are:

- ``dashboard``
- ``block``
- ``object``
- ``file_system``
- ``ceph_manager``
- ``orchestrator``
- ``ceph_volume``
- ``core_ceph``

The available tracker types are ``bug`` and ``feature``.

The subject and description are then set by the user.

You can also create an issue in the dashboard. Open the **Help** menu in
the top navigation bar and select **Report an issue...**. If the
``feedback`` module is not enabled, the dialog says so. From Tentacle 20.2.1,
it also offers to enable the module. Select the project and the
issue type, enter a subject and a description, and submit the issue.
