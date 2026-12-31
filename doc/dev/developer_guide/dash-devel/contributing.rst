.. _dashdevel-contributing:

================
Send Your Change
================

.. meta::
   :description: Take a Ceph Dashboard change from idea to merge: tracker issue, commits, checks, pull request, review and backport.
   :ceph-page-type: procedure

Before you start
----------------

* Find or create an issue in the `Dashboard tracker
  <https://tracker.ceph.com/projects/dashboard/issues>`_. For a small cleanup or
  a change to the documentation you don't need one.
* For a new feature or a large change, talk to us first in the
  ``#ceph-dashboard`` channel on `Slack
  <https://ceph.io/en/community/connect/>`_.

Write the commit
----------------

* Base your branch on ``main``. Fixes for older releases are backported later.
* Start the title with ``mgr/dashboard:``.
* Explain in the message what was wrong and why this is the right fix.
* Add a ``Fixes:`` line if there is an issue, and sign your commit with
  ``git commit -s``.

.. code-block:: none

   mgr/dashboard: show the pool name in the delete dialog

   The dialog showed only the pool ID, so it was easy to delete the
   wrong pool.

   Fixes: https://tracker.ceph.com/issues/<number>
   Signed-off-by: Your Name <you@example.com>

See `Submitting Patches
<https://github.com/ceph/ceph/blob/main/SubmittingPatches.rst>`_ for all the
rules.

Check it yourself
-----------------

The :ref:`pre-commit hook <dashdevel-pre-commit>` checks the frontend for you
when you commit. Run the rest yourself:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - If you changed
     - Run
   * - The frontend
     - ``npm run lint`` and the :ref:`unit tests <dashdevel-frontend-testing>`
   * - The backend
     - ``tox -e py3,lint,check``, see :ref:`dashdevel-backend-testing`
   * - An endpoint
     - ``tox -e openapi-fix``, and commit the new ``openapi.yaml``, see
       :ref:`dashdevel-rest-api`
   * - Grafana dashboards or alerts
     - ``make test``, see :ref:`dashdevel-grafana`
   * - Something that users see
     - Update the :ref:`user documentation <mgr-dashboard>`

Open the pull request
---------------------

* Say what changed and how to test it. Add screenshots from before and after if
  you changed the interface.
* The tests start by themselves. To run one again, add a comment with one of
  these commands, one for each comment:

  * ``jenkins test make check``
  * ``jenkins test dashboard``
  * ``jenkins test dashboard cephadm``
  * ``jenkins test api``

* Answer every review comment. Leave it to the reviewer to resolve comments that
  need another look.

After the merge
---------------

To get a fix into an older release, set the **Backport** field in the tracker
issue. See `Submitting Patches - Backports
<https://github.com/ceph/ceph/blob/main/SubmittingPatches-backports.rst>`_.
