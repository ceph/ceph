.. _dashdevel-ui:

=========================
User Interface Guidelines
=========================

.. meta::
   :description: Design and build Ceph Dashboard pages with Carbon components, layout, colors, buttons, forms, modals, icons and wording.
   :ceph-page-type: reference

Feature Design
--------------

To promote collaboration on new Ceph Dashboard features, the first step is
the definition of a design document. These documents then form the basis of
implementation scope and permit wider participation in the evolution of the
Ceph Dashboard UI.

Ceph Dashboard and Bootstrap
----------------------------

Currently we are using Bootstrap on the Ceph Dashboard as a CSS framework. This means that most of our SCSS and HTML
code can make use of all the utilities and other advantages Bootstrap is offering. In the past we often have used our
own custom styles and this lead to more and more variables with a single use and double defined variables which
sometimes are forgotten to be removed or it led to styling be inconsistent because people forgot to change a color or to
adjust a custom SCSS class.

To get the current version of Bootstrap used inside Ceph please refer to the ``package.json`` and search for:

- ``bootstrap``: For the Bootstrap version used.
- ``@ng-bootstrap``: For the version of the Angular bindings which we are using.

So for the future please do the following when visiting a component:

- Does this HTML/SCSS code use custom code? - If yes: Is it needed? --> Clean it up before changing the things you want
  to fix or change.
- If you are creating a new component: Please make use of Bootstrap as much as reasonably possible! Don't try to
  reinvent the wheel.
- If possible please look up if Bootstrap has guidelines on how to extend it properly to do achieve what you want to
  achieve.

The more bootstrap alike our code is the easier it is to theme, to maintain and the less bugs we will have. Also since
Bootstrap is a framework which tries to have usability and user experience in mind we increase both points
exponentially. The biggest benefit of all is that there is less code for us to maintain which makes it easier to read
for beginners and even more easy for people how are already familiar with the code.

UI Style Guide
--------------

The style guide is created to document Ceph Dashboard standards and maintain
consistency across the project. Its an effort to make it easier for
contributors to process designing and deciding mockups and designs for
Dashboard.

The development environment for Ceph Dashboard has live reloading enabled so
any changes made in UI are reflected in open browser windows. Ceph Dashboard
uses Bootstrap as the main third-party CSS library.

Avoid duplication of code. Be consistent with the existing UI by reusing
existing SCSS declarations as much as possible.

Always check for existing code similar to what you want to write.
You should always try to keep the same look-and-feel as the existing code.

Colors
~~~~~~

All the colors used in Ceph Dashboard UI are listed in
`frontend/src/styles/defaults/_bootstrap-defaults.scss`. If using new color
always define color variables in the `_bootstrap-defaults.scss` and
use the variable instead of hard coded color values so that changes to the
color are reflected in similar UI elements.

The main color for the Ceph Dashboard is `$primary`. The primary color is
used in navigation components and as the `$border-color` for input components of
form.

The secondary color is `$secondary` and is the background color for Ceph
Dashboard.

Buttons
~~~~~~~

Buttons are used for performing actions such as: “Submit”, “Edit, “Create" and
“Update”.

**Forms:** When using to submit forms anywhere in the Dashboard, the main action
button should use the `cd-submit-button` component and the secondary button should
use `cd-back-button` component. The text on the action button should be same as the
form title and follow a title case. The text on the secondary button should be
`Cancel`. `Perform action` button should always be on right while `Cancel`
button should always be on left.

**Modals**: The main action button should use the `cd-submit-button` component and
the secondary button should use `cd-back-button` component. The text on the action
button should follow a title case and correspond to the action to be performed.
The text on the secondary button should be `Close`.

**Disclosure Button:** Disclosure buttons should be used to allow users to
display and hide additional content in the interface.

**Action Button**: Use the action button to perform actions such as edit or update
a component. All action button should have an icon corresponding to the actions they
perform and button text should follow title case. The button color should be the
same as the form's main button color.

**Drop Down Buttons:** Use dropdown buttons to display predefined lists of
actions. All drop down buttons have icons corresponding to the action they
perform.

Links
~~~~~

Use text hyperlinks as navigation to guide users to a new page in the application
or to anchor users to a section within a page. The color of the hyperlinks
should be `$primary`.

Forms
~~~~~

Mark invalid form fields with red outline and show a meaningful error message.
Use red as font color for message and be as specific as possible.
`This field is required.` should be the exact error message for required fields.
Mark valid forms with a green outline and a green tick at the end of the form.
Sections should not have a bigger header than the parent.

Modals
~~~~~~

Blur any interface elements in the background to bring the modal content into
focus. The heading of the modal should reflect the action it can perform and
should be clearly mentioned at the top of the modal. Use `cd-back-button`
component in the footer for closing the modal.

Icons
~~~~~

We use  `src/app/shared/components/icon/icon.component.ts` component for icons.
We have a list of used icons in `src/app/shared/enum/icons.enum.ts`, these
should be referenced in the HTML, so its easier to change them later. We follow
carbon guidelines and `Carbon Icons <https://angular.carbondesignsystem.com/?path=/story/components-icon--all-icon>`_ for aligning icons.

Navigation
~~~~~~~~~~

For local navigation use tabs. For overall navigation use expandable vertical
navigation to collapse and expand items as needed.

Alerts and notifications
~~~~~~~~~~~~~~~~~~~~~~~~

Default notification should have `text-info` color. Success notification should
have `text-success` color. Failure notification should have `text-danger` color.
