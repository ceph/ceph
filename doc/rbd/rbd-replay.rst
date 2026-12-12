===================
 RBD Replay
===================

.. meta::
   :description: Capture an RBD workload and replay it, against the same image or a different one.
   :ceph-page-type: procedure

.. index:: Ceph Block Device; RBD Replay

RBD Replay is a set of tools for capturing and replaying RADOS Block Device
(RBD) workloads. To capture an RBD workload, ``lttng-tools`` must be installed
on the client, together with the package that holds the ``librbd`` tracepoint
library ``librbd_tp.so`` (``librbd-devel`` on RPM-based distributions,
``librbd-dev`` from download.ceph.com on Debian and Ubuntu), and
``rbd_tracing`` must be set to ``true`` for the client. While ``rbd_tracing``
is ``false``, the default, ``librbd`` emits no trace events.

.. warning:: A ``librbd`` client with ``rbd_tracing`` set to ``true`` aborts
   if it cannot load ``librbd_tp.so``, and running clients pick up a value
   that is set with ``ceph config set``. Install the package first, and set
   the option only for the process that you are tracing, not for a client
   name that other processes use, and not for every client on a host that
   runs virtual machines.

Capture and replay takes three steps:

#. Capture the trace.  Make sure to capture ``pthread_id`` context::

    mkdir -p traces
    lttng create -o traces librbd
    lttng enable-event -u 'librbd:*'
    lttng add-context -u -t pthread_id
    lttng start
    # run RBD workload here
    lttng stop

#. Process the trace with `rbd-replay-prep`_::

    rbd-replay-prep traces/ust/uid/*/* replay.bin

#. Replay the trace with `rbd-replay`_. Use read-only until you know 
   it's doing what you want::

    rbd-replay --read-only replay.bin

.. important:: ``rbd-replay`` will destroy data by default.  Do not use against 
   an image you wish to keep, unless you use the ``--read-only`` option.

The replayed workload does not have to be against the same RBD image or even the
same cluster as the captured workload. To account for differences, you may need
to use the ``--pool`` and ``--map-image`` options of ``rbd-replay``.

.. _rbd-replay: ../../man/8/rbd-replay
.. _rbd-replay-prep: ../../man/8/rbd-replay-prep
