====================
 Monitor Command API
====================

This page lists the admin commands that Monitors and Managers expose through
``ceph tell`` / ``ceph daemon`` style interfaces. The tables below are
generated from the command tables in the Ceph source so that the published
docs stay aligned with the binary.

- Manager module commands come from ``src/pybind/mgr``.
- Built-in Monitor and Manager commands come from
  ``src/mon/MonCommands.h`` and ``src/mgr/MgrCommands.h``.

Use ``ceph --help`` or ``ceph tell <daemon> help`` on a live cluster for the
same information for the version you are running.

.. ceph-mgr-commands:: src/pybind/mgr
   :python_path: src/pybind
.. ceph-mon-commands:: src/mon/MonCommands.h src/mgr/MgrCommands.h
