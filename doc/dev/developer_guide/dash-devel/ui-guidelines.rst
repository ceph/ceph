.. _dashdevel-ui:

=========================
User Interface Guidelines
=========================

.. meta::
   :description: Design and build Ceph Dashboard pages with Carbon components, layout, colors, buttons, forms, modals, icons and wording.
   :ceph-page-type: reference

The Dashboard uses the `Carbon Design System <https://carbondesignsystem.com/>`_
through `carbon-components-angular
<https://github.com/carbon-design-system/carbon-components-angular>`_. These
guidelines keep our pages consistent and easy to use.

For the thinking behind them, read the :doc:`design goals
</dev/dashboard/ui_goals>`. For a large feature, share a design with the team
before you start to write code.

.. note::

   Older pages still use Bootstrap. Don't add new Bootstrap classes or
   components, and don't copy them from existing pages. When you change an old
   page, move the part that you touch to Carbon if the change stays small.

Choose what to use
------------------

Take the first option that fits:

#. A shared component from ``src/app/shared/components`` or
   ``src/app/shared/datatable``
#. A Carbon component
#. Carbon's `grid <https://carbondesignsystem.com/elements/2x-grid/overview/>`_
   and ``cdsStack`` for layout
#. Your own CSS, with Carbon tokens

These shared components cover most pages:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Component
     - Use it for
   * - ``cd-table``
     - Lists with search, filters, sorting and actions
   * - ``cd-tearsheet``
     - Tasks with several steps
   * - ``cd-side-panel``
     - Details next to a list
   * - ``cd-sidebar-layout``, ``cd-resource-overview-card``
     - The page of one resource
   * - ``cd-alert-panel``, ``cd-inline-message``
     - Messages inside a page
   * - ``cd-empty-state``
     - Pages with nothing to show yet
   * - ``cd-icon``
     - All icons

Write CSS
---------

* Use tokens for color and spacing, never fixed values. The page then works with
  every theme.
* Name your classes after the `BEM <https://getbem.com/>`_ pattern.
* Don't use ``::ng-deep``. If you need to style something inside another
  component, change the view encapsulation.

.. code-block:: scss

   .pool-summary__title {
     color: var(--cds-text-primary);
     padding: var(--cds-spacing-05);
   }

Buttons
-------

* In forms, use ``cd-submit-button`` for the main action and ``cd-back-button``
  for **Cancel**. The main action is on the right.
* Name the action, for example **Create pool**, instead of **OK** or **Submit**.
* Take the labels from ``ActionLabelsI18n``, so that the same action has the
  same name everywhere.

Forms
-----

* Show an error next to the field and say how to fix it. For an empty required
  field, use ``This field is required.``
* Fill in a sensible default wherever there is one.
* Explain a field with its helper text, not with a tooltip.

Modals
------

* Use a modal for one short task or to confirm something. Use a page or a
  tearsheet for anything longer.
* Say in the title what will happen.
* To delete something, use the shared delete confirmation. Say what is lost and
  whether it can be undone.

Icons
-----

Use ``cd-icon`` with a type from ``ICON_TYPE`` in
``src/app/shared/enum/icons.enum.ts``. If an icon is missing, add it there from
the `Carbon icons <https://carbondesignsystem.com/elements/icons/library/>`_.

.. code-block:: html+ng2

   <cd-icon type="success"></cd-icon>
   <cd-icon type="warning" [size]="iconSize.size20"></cd-icon>

An icon that stands alone needs a text for screen readers.

Status and notifications
------------------------

* Never show a status by color alone. Add an icon or a word.
* Use a notification for the result of something the user started, and a message
  inside the page for something about the page itself.

Check your page
---------------

* Does it work with no data, with an error, and while it loads?
* Do long names and big numbers fit?
* Can you use it with the keyboard alone? See :ref:`accessibility`.
* Does it work in both a narrow and a wide window?
