.. _cephadm-agent:

=============
Cephadm Agent
=============

.. meta::
   :description: Enable or disable cephadm agent mode, still under development, in which an agent daemon on each host reports host information to the Manager over HTTPS instead of SSH.
   :ceph-page-type: procedure

By default, the cephadm manager module gathers information about each host
(running daemons, devices, networks and host facts) by connecting to the host
over SSH. In agent mode, cephadm instead deploys an ``agent`` daemon on every
host. Each agent gathers this information and sends it to the active manager
over HTTPS. The manager sends requests back to the agent through a listener
that the agent runs on the host.

.. note::

   Agent mode is still under development. See :ref:`cephadm-stability`.

Enabling and disabling the agent
================================

The agent service is managed by the ``mgr/cephadm/use_agent`` setting. Use
this setting, and only this setting, to deploy or remove the agents.

To deploy an agent on every host, run:

.. prompt:: bash #

   ceph config set mgr mgr/cephadm/use_agent true

To remove the agents and return to SSH-based host refreshes, run:

.. prompt:: bash #

   ceph config set mgr mgr/cephadm/use_agent false

When the setting changes, cephadm creates or removes the ``agent`` service on
its next pass. Turning ``use_agent`` back on while the agents are still being
removed cancels the removal.

Cephadm always uses the same agent service specification: an agent on every
host, with a listener certificate signed by the cephadm root CA. There are no
settings in the specification that can be changed:

- ``ceph orch apply`` with an ``agent`` specification is refused while
  ``use_agent`` is ``false``. While ``use_agent`` is ``true``, the applied
  specification is replaced by the default one, and the command prints a
  warning if they differ. This can be used to restore the default
  specification. If the default specification is already in place, nothing
  is saved and no agent is redeployed: the command says so. To redeploy the
  agents, run ``ceph orch redeploy agent``.
- ``ceph orch rm agent`` is refused while ``use_agent`` is ``true``.

The usual commands to inspect and manage daemons still work for the agent
service, for example ``ceph orch ls agent``, ``ceph orch ps --daemon_type
agent`` and ``ceph orch daemon redeploy agent.<host>``.

Settings
========

The following manager settings control the agents:

``mgr/cephadm/agent_refresh_rate``
   How often, in seconds, each agent gathers and sends host information.
   Default: 20.

``mgr/cephadm/agent_starting_port``
   The first TCP port on which the agent tries to start its listener. If the
   port is in use, the agent tries the following ports. Default: 4721.

``mgr/cephadm/agent_down_multiplier``
   An agent that has not reported for this many refresh periods is considered
   down, and the ``CEPHADM_AGENT_DOWN`` health warning is raised. Default: 3.0.

Switching to agent mode
=======================

In agent mode, cephadm applies service specifications only when it has
up-to-date information from every reachable host. After ``use_agent`` is
turned on, cephadm therefore first deploys the agents and waits for each of
them to report. Until then, only the agent service is applied.

While cephadm is waiting, it logs which hosts it is waiting for and why, and
records the same message as an event on the agent service. To see it, run:

.. prompt:: bash #

   ceph orch ls agent --format yaml

The message groups the hosts as follows:

- hosts without an agent daemon: the agent has not been deployed there yet;
- hosts whose agent has not reported yet;
- hosts whose agent has not acknowledged the latest request from the manager.

The message also says when the wait cannot end on its own, for example because
the agent service is unmanaged. In that case, run ``ceph orch set-managed
agent``.

Troubleshooting
===============

If an agent service specification was applied by hand in an earlier release,
for example without ``ssl: true``, the agents may have been deployed without
listener credentials. cephadm now loads such a specification with ``ssl`` and
a cephadm-signed certificate, so redeploying the agents is enough:

.. prompt:: bash #

   ceph orch redeploy agent

Health Checks
=============

``CEPHADM_AGENT_METADATA_FAILED``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

This applies only when the cephadm agent is enabled
(``mgr/cephadm/use_agent``). One or more agents are running and reporting
to the manager, but failed to gather part of the host metadata. Each agent
collects metadata with several gatherers (for example ``Ls`` for the daemons
running on the host and ``Volume`` for the device inventory). While a
gatherer fails, the manager does not receive that part of the metadata. For
example, a failing ``Volume`` gatherer leaves the host without a device
inventory, so ``ceph orch device ls`` shows no devices for the host and no
OSDs are created there.

``ceph health detail`` lists each failing gatherer with its error, on a
single line:

.. code-block:: console

  [WRN] CEPHADM_AGENT_METADATA_FAILED: 1 Cephadm agent(s) failed gathering host metadata
      agent.host1 on host host1 failed gathering Volume metadata: Failed to extract uid/gid for path /var/lib/ceph: Failed command: /usr/bin/podman run --rm --ipc=host --stop-signal=SIGTERM --net=host --entrypoint stat --init -e CONTAINER_IMAGE=<image> -e NODE_NAME=host1 <image> -c %u %g /var/lib/ceph

The agent shortens errors longer than 1 KB. The complete error is logged in
the agent's journal on the affected host:

.. prompt:: bash #

  journalctl -u ceph-<fsid>@agent.<hostname>

A common cause is that the host cannot pull the Ceph container image, for
example because it is not logged in to an authenticated registry (see
``ceph cephadm registry-login``). The warning clears automatically once the
gatherer succeeds. Agents that are not reporting at all are covered by
``CEPHADM_AGENT_DOWN`` instead.
