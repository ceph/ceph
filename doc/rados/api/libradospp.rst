==================
 LibradosPP (C++)
==================

.. note:: The librados C++ API is not guaranteed to be API+ABI stable
   between major releases. All applications using the librados C++ API must
   be recompiled and relinked against a specific Ceph release.

Object version on read
======================

Like the C and Python bindings, C++ librados requests the object's user
version on every read (so ``IoCtx::get_last_version()`` /
``AioCompletion::get_version64()`` are populated). On erasure-coded pools with
``BALANCE_READS`` or ``LOCALIZE_READS`` that can add a sub-read to the
primary; see :ref:`librados-intro` ("Object version on read").

Call ``IoCtx::set_no_version_on_read(true)`` when you do not need the version
and want to avoid that cost. neorados only requests the version when the
caller passes ``objver`` to ``execute()``.
