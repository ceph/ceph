Progress Module
===============

.. meta::
   :description: The Manager progress module for long-running operations: the Global Recovery Event in ceph status, ceph progress commands to show, clear or stop tracking events, and the optional PG recovery event.
   :ceph-page-type: reference

The progress module reports the progress of long-running operations that
other Manager modules start, for example ``pg_autoscaler`` changing the number
of PGs in a pool. When the ``allow_pg_recovery_event`` option is on, it also
reports recovery after an OSD is marked ``in`` or ``out`` (see
`PG Recovery Event`_).

While at least one other progress event is open and some PGs are not in the
``active+clean`` state, the module also opens a "Global Recovery Event", which
``ceph status`` (or ``ceph -s``) shows under ``progress:``. Its progress bar is
based on the number of PGs that are in the ``active+clean`` state.

Enabling
--------

The ``progress`` module is an always-on Manager module, and its event tracking
is on by default. To turn event tracking off, run the following command. This
also clears all ongoing and completed events, and while tracking is off the
module ignores progress updates from other Manager modules:

.. prompt:: bash #

   ceph progress off

To turn event tracking back on, run the following command:

.. prompt:: bash #

   ceph progress on

.. warning::

   In Squid, Tentacle, and Umbrella releases without the fix for
   `tracker 81093 <https://tracker.ceph.com/issues/81093>`__, the ``progress``
   module can make the Monitors run out of memory when another Manager module
   reports a progress value far outside the range of 0 to 100 percent. On
   those releases, leaving event tracking on is at your own risk.

Commands
--------

Show the summary of all the ongoing and completed events and their duration:

.. prompt:: bash #

   ceph progress

Show the summary of ongoing and completed events in JSON format:

.. prompt:: bash #

   ceph progress json

Clear all ongoing and completed events:

.. prompt:: bash #

   ceph progress clear

PG Recovery Event
-----------------

When the ``allow_pg_recovery_event`` option is on, the module opens one event
for each OSD that is marked ``in`` or ``out``, named "Rebalancing after
osd.<id> marked out" (or "marked in"). The event follows the recovery of the
PGs whose up set changed, and ``ceph progress`` shows it.
This is optional, and is disabled by default due to CPU overhead that may
adversely affect the Monitors:

.. prompt:: bash #

   ceph config set mgr mgr/progress/allow_pg_recovery_event true
