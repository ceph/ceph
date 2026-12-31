Ceph Dashboard
==============

The Ceph Dashboard lets you monitor and manage a Ceph cluster in a web browser.
It is part of Ceph and runs as a Ceph Manager module.

.. image:: ../../../../doc/images/dashboard/ceph-dashboard-overview.png
   :alt: The Ceph Dashboard Overview page on a healthy cluster

With the Dashboard you can:

- check the health, capacity and performance of the cluster
- manage hosts, OSDs, pools and services, and upgrade the cluster
- manage block, file and object storage, and share it over NVMe/TCP, NFS and SMB
- look into alerts and logs
- control access with roles and single sign-on

Use it
------

Clusters that are installed with cephadm have the Dashboard already. To
turn it on in other clusters, and to learn how to use it, see the `user
documentation <https://docs.ceph.com/en/latest/mgr/dashboard/>`_.

Work on it
----------

`ceph-dev <https://github.com/rhcs-dashboard/ceph-dev>`_ starts a cluster in
containers, so you don't need to compile Ceph. Once it runs, copy
``frontend/proxy.conf.json.sample`` to ``frontend/proxy.conf.json``, set the
address of your cluster in it, and start the frontend with live reload::

  cd src/pybind/mgr/dashboard/frontend
  npm ci
  npm start

Then open https://localhost:4200.

============================  ===============================================
Path                          Content
============================  ===============================================
``controllers/``              REST API endpoints (Python)
``services/``                 Backend logic and clients for other services
``tests/``                    Backend unit tests
``frontend/src/app/``         Angular application (TypeScript)
``frontend/cypress/``         End-to-end tests
``openapi.yaml``              REST API specification
============================  ===============================================

Run these checks before you send a change::

  tox -e py3,lint,check             # backend, in src/pybind/mgr/dashboard
  npm run lint && npm run test:ci   # frontend, in the frontend directory

The `developer documentation
<https://docs.ceph.com/en/latest/dev/developer_guide/dash-devel/>`_ covers the
rest: environments, interface guidelines, tests, translation and the REST API.
Its source is ``doc/dev/developer_guide/dash-devel.rst``.

Get in touch
------------

- Ask questions in ``#ceph-dashboard`` on `Slack
  <https://ceph.io/en/community/connect/>`_.
- Report bugs and suggest features in the `tracker
  <https://tracker.ceph.com/projects/dashboard/issues>`_.
- To send a change, read `Send Your Change
  <https://docs.ceph.com/en/latest/dev/developer_guide/dash-devel/contributing/>`_.
