.. _dashdevel-environment:

================================
Set Up a Development Environment
================================

.. meta::
   :description: Run a Ceph cluster for Ceph Dashboard development with ceph-dev containers, vstart, or cephadm virtual machines.
   :ceph-page-type: procedure

To work on the Dashboard you need a running cluster to talk to. Choose one:

.. list-table::
   :header-rows: 1
   :widths: 22 38 40

   * - Environment
     - Use it for
     - What you need
   * - `ceph-dev`_
     - Most work. Starts in minutes and has Prometheus, Grafana, SSO and
       multisite ready to use.
     - Docker with Compose. You don't need to compile Ceph.
   * - vstart
     - Changes that also touch the Ceph daemons
     - A compiled Ceph source tree
   * - cephadm in virtual machines
     - Hosts, services, upgrades and everything else that needs an orchestrator
     - KCLI, libvirt and Node.js

.. _ceph-dev: https://github.com/rhcs-dashboard/ceph-dev

ceph-dev
--------

#. Clone both repositories:

   .. prompt:: bash $

      git clone https://github.com/ceph/ceph.git
      git clone https://github.com/rhcs-dashboard/ceph-dev.git

#. Create the settings file, and set ``CEPH_REPO_DIR`` in it to the path of your
   Ceph clone:

   .. prompt:: bash $

      cd ceph-dev
      cp .env.example .env

#. Start Ceph:

   .. prompt:: bash $

      docker compose pull
      docker compose up -d ceph

   Leave out ``ceph`` in the second command to start the monitoring stack too.

#. Wait until the log says ``All done.``:

   .. prompt:: bash $

      docker compose logs -f ceph

#. Open https://127.0.0.1:11000 and sign in as ``admin`` with the password
   ``admin``.

The `ceph-dev README <https://github.com/rhcs-dashboard/ceph-dev#readme>`_
explains how to run the tests in the container and how to start the SSO,
multisite and monitoring setups.

vstart
------

``vstart.sh`` starts a cluster on your own machine from a compiled source tree.
:ref:`Build Ceph <dev_deploying_a_development_cluster>` first, then run this in
the ``build`` directory:

.. prompt:: bash $

   ../src/vstart.sh -n -d

``-n`` creates a new cluster and ``-d`` turns on debug messages. The address and
the login of the Dashboard are at the end of the output::

  dashboard urls: https://192.168.178.84:41259
    w/ user/pass: admin / admin

The port changes each time. To look it up later:

.. prompt:: bash $

   ./bin/ceph mgr services

cephadm in virtual machines
---------------------------

Two scripts in ``src/pybind/mgr/dashboard/ci/cephadm`` start a cluster of virtual
machines that uses your source tree. Set up KCLI first, see
:ref:`dashdevel-e2e`.

Quick bootstrap
~~~~~~~~~~~~~~~

``quick-bootstrap.sh`` is the fastest way to get a cephadm cluster. It downloads
the Ceph image once and shares it with all the virtual machines.

#. Build the frontend:

   .. prompt:: bash $

      cd src/pybind/mgr/dashboard/frontend
      npm ci
      npm run build

#. Run the script in its own directory, with the full path of your Ceph clone:

   .. prompt:: bash $

      cd ../ci/cephadm
      ./quick-bootstrap.sh --ceph-dir=/path/to/ceph --expanded-cluster

#. When the log shows that the bootstrap is complete, open
   https://192.168.100.100:8443 and sign in as ``admin`` with the password
   ``password``.

These options are useful:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Option
     - What it does
   * - ``-e``, ``--expanded-cluster``
     - Adds all the hosts and creates OSDs
   * - ``-u``, ``--use-cached-image``
     - Uses the image that you downloaded before
   * - ``-n=``, ``--nodes=``
     - Sets the number of virtual machines for each cluster. The default is 3.
   * - ``-c=``, ``--clusters=``
     - Creates more than one cluster, for example to work on multi-cluster or
       mirroring
   * - ``-i=``, ``--ceph-image=``
     - Uses another Ceph image, such as a build of your own branch

To delete the cluster:

.. prompt:: bash $

   kcli delete plan -y ceph

Full setup with live rebuild
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``start-cluster.sh`` is the script that the end-to-end tests use. With
``--dev-mode`` it rebuilds the frontend each time you change it. Run it in the
top directory of your Ceph clone:

.. prompt:: bash $

   ./src/pybind/mgr/dashboard/ci/cephadm/start-cluster.sh --dev-mode

Add ``--expanded`` to get a cluster with enough hosts and OSDs to deploy
services.

.. _dashdevel-pre-commit:

Turn on the pre-commit hook
---------------------------

The hook formats and lints your frontend changes each time you commit, so that
you find problems before the CI does. Turn it on once for each clone:

.. prompt:: bash $

   cd src/pybind/mgr/dashboard/frontend
   npm ci
   npm run prepare-husky

When you commit TypeScript, SCSS or Gherkin files, the hook runs ``npm run fix``
and then ``npm run lint``. When you commit only HTML files, it runs
``npm run lint:html``.

.. note::

   After ``npm run fix``, the hook adds all changes in the ``frontend`` directory
   to your commit. Stash the changes that don't belong to it first.

.. _dashdevel-dev-server:

Run the frontend with live reload
---------------------------------

The development server shows your frontend changes in the browser as soon as you
save them, and sends API requests to your cluster.

#. Install the packages. You need the Node.js version that is in the
   ``.nvmrc`` file, see :ref:`dashdevel-frontend`.

   .. prompt:: bash $

      cd src/pybind/mgr/dashboard/frontend
      npm ci

#. Copy ``proxy.conf.json.sample`` to ``proxy.conf.json`` and set each
   ``target`` to the address of your Dashboard.
#. Start the server:

   .. prompt:: bash $

      npm start

#. Open https://localhost:4200.

See your backend changes
------------------------

The Manager loads the Python code when the module starts, so restart the module
after a change. With vstart:

.. prompt:: bash $

   ./bin/ceph mgr module disable dashboard
   ./bin/ceph mgr module enable dashboard

With ceph-dev:

.. prompt:: bash $

   docker compose exec ceph /docker/restart-dashboard.sh
