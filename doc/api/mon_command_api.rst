====================
 Monitor Command API
====================

.. meta::
   :description: Monitor, Manager and Manager module commands, generated from the Ceph source, each with its help text, an example command, required permissions, and any parameters and flags.
   :ceph-page-type: reference

This page lists Monitor and Manager admin commands exposed through
``ceph tell`` / ``ceph daemon`` admin socket interfaces. The tables below are
generated from the command tables in the Ceph source.

- Manager module commands come from ``src/pybind/mgr``.
- Built-in Monitor and Manager commands come from
  ``src/mon/MonCommands.h`` and ``src/mgr/MgrCommands.h``.

Use ``ceph --help`` or ``ceph tell <daemon> help`` on a live cluster for the
same information for the version you are running.

.. ceph-mgr-commands:: src/pybind/mgr
   :python_path: src/pybind
.. ceph-mon-commands:: src/mon/MonCommands.h src/mgr/MgrCommands.h
