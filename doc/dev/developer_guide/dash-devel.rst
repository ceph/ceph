.. _dashdevel:

======================================
Ceph Dashboard Developer Documentation
======================================

.. meta::
   :description: Develop the Ceph Dashboard: set up an environment, make a first change, and find the guides for frontend, backend, tests and design.
   :ceph-page-type: assembly

The Ceph Dashboard has two parts, both in ``src/pybind/mgr/dashboard``:

* The **backend** is a Ceph Manager module in Python. It serves the
  :ref:`REST API <mgr ceph api>` and the frontend.
* The **frontend** is an Angular application in TypeScript that uses the Carbon
  Design System.

.. toctree::
   :hidden:
   :caption: Start here

   Set up an environment <dash-devel/environment>
   Send your change <dash-devel/contributing>

.. toctree::
   :hidden:
   :caption: Frontend

   Frontend development <dash-devel/frontend>
   User interface guidelines <dash-devel/ui-guidelines>
   Design goals <../dashboard/ui_goals>
   Test the frontend <dash-devel/frontend-testing>
   Accessibility <dash-devel/accessibility>
   Translation <dash-devel/i18n>

.. toctree::
   :hidden:
   :caption: Backend

   Backend development <dash-devel/backend>
   Test the backend <dash-devel/backend-testing>
   Long operations as tasks <dash-devel/async-tasks>
   REST API documentation <dash-devel/rest-api>
   Plug-ins <dash-devel/plugins>
   Grafana dashboards and alerts <dash-devel/grafana>

.. graphviz::
   :alt: The browser calls the REST API of the Dashboard module, which talks to the cluster, the orchestrator, the Object Gateway, and Prometheus and Grafana
   :align: center

   digraph dashboard {
     rankdir=LR;
     bgcolor="transparent";
     node [shape=box, style="rounded,filled", fillcolor="#edf5ff", color="#0f62fe", fontname="sans-serif", fontsize=11];
     edge [color="#6f6f6f", fontname="sans-serif", fontsize=10];
     ui [label="Frontend\nAngular, Carbon"];
     api [label="Backend\nManager module, Python"];
     a [label="Ceph cluster\nMON, OSD, MDS"];
     b [label="Orchestrator\ncephadm"];
     c [label="Object Gateway"];
     e [label="Prometheus,\nAlertmanager, Grafana"];
     ui -> api [label="REST API"];
     api -> a; api -> b; api -> c; api -> e;
   }

Make your first change
----------------------

#. :ref:`Start a development cluster <dashdevel-environment>`. The quickest way is
   ``ceph-dev``, which needs no compiling.
#. :ref:`Start the frontend with live reload <dashdevel-dev-server>`.
#. Pick an issue in the `tracker
   <https://tracker.ceph.com/projects/dashboard/issues>`_ and make your change.
#. :ref:`Test it and send a pull request <dashdevel-contributing>`.

Questions are welcome in the ``#ceph-dashboard`` channel on `Slack
<https://ceph.io/en/community/connect/>`_.

Find a guide
------------

**Start here**

* :ref:`Set up an environment <dashdevel-environment>`
* :ref:`Send your change <dashdevel-contributing>`

**Frontend**

* :ref:`Frontend development <dashdevel-frontend>`: build, lint, code structure
  and style, errors and branding
* :ref:`User interface guidelines <dashdevel-ui>` and :doc:`design goals
  </dev/dashboard/ui_goals>`
* :ref:`Test the frontend <dashdevel-frontend-testing>` with Jest and Cypress
* :ref:`Accessibility <accessibility>`
* :ref:`Translation <dashdevel-i18n>`

**Backend**

* :ref:`Backend development <dashdevel-backend>`: controllers, permissions,
  settings and errors
* :ref:`Test the backend <dashdevel-backend-testing>` with tox and Teuthology
* :ref:`Long operations as tasks <dashdevel-tasks>`
* :ref:`REST API documentation <dashdevel-rest-api>`
* :ref:`Plug-ins <dashdevel-plugins>`
* :ref:`Grafana dashboards and alerts <dashdevel-grafana>`
