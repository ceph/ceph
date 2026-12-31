.. _dashdevel-frontend:

====================
Frontend Development
====================

.. meta::
   :description: Build, lint and structure the Ceph Dashboard Angular frontend, reuse shared components, handle errors, and add branding.
   :ceph-page-type: reference

The frontend is an `Angular <https://angular.dev/>`_ application written in
TypeScript. It is in ``src/pybind/mgr/dashboard/frontend``. Run the commands on
this page in that directory. For the current versions of Angular, Carbon and the
other packages, see ``package.json``.

Find your way in the code
-------------------------

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Directory
     - Content
   * - ``src/app/ceph``
     - The pages, by area: ``cluster``, ``block``, ``cephfs``, ``rgw`` and so on
   * - ``src/app/core``
     - Sign-in, navigation, users and roles, and error pages
   * - ``src/app/shared``
     - Everything that several pages use: ``api`` (services that call the REST
       API), ``components``, ``datatable``, ``pipes``, ``forms`` and ``enum``
   * - ``src/styles``
     - Global styles and themes
   * - ``src/testing``
     - Helpers for unit tests
   * - ``cypress/e2e``
     - End-to-end tests

Look in ``src/app/shared`` before you write something new. The component, pipe
or service that you need often exists already.

Prerequisites
-------------

 * Node 24.19.0 or higher
 * NPM 10.5.2 or higher

nodeenv:
  During Ceph's build we create a virtualenv with ``node`` and ``npm``
  installed, which can be used as an alternative to installing node/npm in your
  system.

  If you want to use the node installed in the virtualenv you just need to
  activate the virtualenv before you run any npm commands. To activate it run
  ``. build/src/pybind/mgr/dashboard/node-env/bin/activate``.

  Once you finish, you can simply run ``deactivate`` and exit the virtualenv.

Angular CLI:
  If you do not have the `Angular CLI <https://github.com/angular/angular-cli>`_
  installed globally, then you need to execute ``ng`` commands with an
  additional ``npm run`` before it.

Package installation
--------------------

Run ``npm ci`` in directory ``src/pybind/mgr/dashboard/frontend`` to
install the required packages locally.

Adding or updating packages
---------------------------

Run the following commands to add/update a package::

  npm install <PACKAGE_NAME>
  npm ci

Code Scaffolding
----------------

Run ``ng generate component component-name`` to generate a new
component. You can also use
``ng generate directive|pipe|service|class|guard|interface|enum|module``.

Example of a Generator
----------------------

::

    # Create module 'Core'
    src/app> ng generate module core -m=app --routing

    # Create module 'Auth' under module 'Core'
    src/app/core> ng generate module auth -m=core --routing
    or, alternatively:
    src/app> ng generate module core/auth -m=core --routing

    # Create component 'Login' under module 'Auth'
    src/app/core/auth> ng generate component login -m=core/auth
    or, alternatively:
    src/app> ng generate component core/auth/login -m=core/auth

Build the Project
-----------------

Run ``npm run build`` to build the project. The build artifacts will be
stored in the ``dist/browser/`` directory. Use the ``--configuration=production`` flag for a
production build (``npm run build -- --configuration=production``).

Build the Code Documentation
----------------------------

Run ``npm run doc-build`` to generate code docs in the ``documentation/``
directory. To make them accessible locally for a web browser, run
``npm run doc-serve`` and they will become available at ``http://localhost:8444``.
With ``npm run compodoc -- <opts>`` you may
`fully configure it <https://compodoc.app/guides/usage.html>`_.

Lint and format the code
------------------------

* ``npm run lint`` checks all files with `ESLint <https://eslint.org/>`_,
  `Prettier <https://prettier.io/>`_, `stylelint <https://stylelint.io/>`_ and
  the TypeScript compiler.
* ``npm run fix`` repairs what can be repaired automatically.

To run one check only, use for example ``npm run lint:eslint`` or
``npm run lint:scss``.

Code style
----------

* Use the current Angular syntax in new code, such as ``@if`` and ``@for``
  instead of ``*ngIf`` and ``*ngFor``.
* Give everything a type. Avoid ``any``.
* Mark every text that the user can see for translation, see
  :ref:`dashdevel-i18n`.
* Check the user's permissions before you show an action. The backend checks them
  too, see `How to restrict access to a controller?
  <../backend/#how-to-restrict-access-to-a-controller>`_.
* Group the imports by source, with a blank line between the groups: Angular,
  other packages, and our own code.

  .. code-block:: typescript

     import { Component } from '@angular/core';
     import { Router } from '@angular/router';

     import { Observable } from 'rxjs';

     import { HostService } from '~/app/shared/api/host.service';
     import { Permissions } from '~/app/shared/models/permissions';

Terminology and wording
-----------------------

Instead of using the Ceph component names, the approach
suggested is to use the logical/generic names (Block over RBD, Filesystem over
CephFS, Object over RGW). Nevertheless, as Ceph-Dashboard cannot completely hide
the Ceph internals, some Ceph-specific names might remain visible.

Regarding the wording for action labels and other textual elements (form titles,
buttons, etc.), follow the `Carbon content guidelines
<https://carbondesignsystem.com/guidelines/content/action-labels/>`_.
As a rule of thumb, 'Create' and 'Delete' are the proper wording for most forms,
instead of 'Add' and 'Remove', unless some already created item is either added
or removed to/from a set of items (e.g.: 'Add permission' to a user vs. 'Create
(new) permission').

In order to enforce the use of this wording, a service ``ActionLabelsI18n`` has
been created, which provides translated labels for use in UI elements.

Error Handling
--------------

For handling front-end errors, there is a generic Error Component which can be
found in ``./src/pybind/mgr/dashboard/frontend/src/app/core/error``. For
reporting a new error, you can simply extend the ``DashboardError`` class
in ``error.ts`` file and add specific header and message for the new error. Some
generic error classes are already in place such as ``DashboardNotFoundError``
and ``DashboardForbiddenError`` which can be called and reused in different
scenarios.

For example - ``throw new DashboardNotFoundError()``.

Frontend branding
-----------------

Every vendor can customize the 'Ceph dashboard' to his needs. No matter if
logo, HTML-Template or TypeScript, every file inside the frontend folder can be
replaced.

To replace files, open ``./frontend/angular.json`` and scroll to the section
``fileReplacements`` inside the production configuration. Here you can add the
files you wish to brand. We recommend to place the branded version of a file in
the same directory as the original one and to add a ``.brand`` to the file
name, right in front of the file extension. A ``fileReplacement`` could for
example look like this:

.. code:: javascript

    {
      "replace": "src/app/core/auth/login/login.component.html",
      "with": "src/app/core/auth/login/login.component.brand.html"
    }

To serve or build the branded user interface run:

    $ npm run start -- --configuration=production

or

    $ npm run build -- --configuration=production

Unfortunately it's currently not possible to use multiple configurations when
serving or building the UI at the same time. That means a configuration just
for the branding ``fileReplacements`` is not an option, because you want to use
the production configuration anyway
(https://github.com/angular/angular-cli/issues/10612).
Furthermore it's also not possible to use glob expressions for
``fileReplacements``. As long as the feature hasn't been implemented, you have
to add the file replacements manually to the angular.json file
(https://github.com/angular/angular-cli/issues/12354).

Nevertheless you should stick to the suggested naming scheme because it makes
it easier for you to use glob expressions once it's supported in the future.

To change the variable defaults or add your own ones you can overwrite them in
``./frontend/src/styles/vendor/_variables.scss``.
Just reassign the variable you want to change, for example ``$color-primary: teal;``
To overwrite or extend the default CSS, you can add your own styles in
``./frontend/src/styles/vendor/_style-overrides.scss``.
