.. _rbd-encryption:

================================
 Encrypting Block Device Images
================================

.. meta::
   :description: Encrypt a Ceph RBD image with LUKS on the client, map it with rbd-nbd, create encrypted clones, and look up the rules that apply to encrypted images.
   :ceph-page-type: procedure

.. index:: Ceph Block Device; encryption

:term:`RBD` clients can encrypt a :term:`Ceph Block Device` image themselves,
with a key that a passphrase protects. These tasks format an image with LUKS,
map it as an encrypted block device, and create encrypted clones of it. They
are for administrators of block device clients.

Prerequisites
=============

- A running Ceph cluster, and a :term:`pool <Pools>` for the images. The
  examples use the pool ``rbd1701``, the image ``rbd1701/image1701``, the
  snapshot ``rbd1701/image1701@snap1701`` and the clone ``rbd1701/clone1701``.
  To create a pool, see :doc:`rados-rbd-cmds`.
- A Linux client host. The LUKS formats are supported on Linux-based systems
  only. The host needs the ``rbd-nbd`` package, the ``ceph-common`` package
  (which supplies the ``rbd`` command), and a copy of ``/etc/ceph/ceph.conf``
  and of a :term:`keyring <Keyring>` for the Ceph user that runs the
  commands. See :ref:`cephadm-client-setup`. The commands on
  this page run as ``root``.
- A client that uses librbd, such as the ``rbd`` command or
  :doc:`rbd-nbd </man/8/rbd-nbd>`. The ``krbd`` kernel module does not support
  encryption.
- An image without the :ref:`journaling feature
  <rbd-mirroring-enable-journaling>`. RBD clients cannot format and encrypt an
  image that has the journaling feature enabled, and cannot load the
  encryption of an image when it or one of its parent images has the feature
  enabled.
- A passphrase file, for example ``passphrase.bin``, and for a clone a second
  one, ``clone-passphrase.bin``. The whole content of the file is the
  passphrase, a trailing newline included.

.. _examples:

Encrypting an Image
===================

Create a LUKS2-formatted image with an effective size of 50 GiB, and map it.
To use LUKS1, give ``luks1`` in place of ``luks2`` (see `Supported Formats`_).

#. Create the image:

   .. prompt:: bash #

      rbd create --size 50G rbd1701/image1701

   The command prints nothing on success.

#. Format the image:

   .. warning:: The format writes the LUKS header over the beginning of the
      image, and it does not check whether the image already holds data.
      Any data already in the image cannot be read through the encryption
      afterwards, though it might still occupy storage. Format only a new,
      empty image, or a new clone.

   .. prompt:: bash #

      rbd encryption format rbd1701/image1701 luks2 passphrase.bin

   The command prints nothing on success. For security reasons, the format
   and the encryption load are CPU-intensive, and each might take a few
   seconds.

   The command takes the form
   ``rbd encryption format [--cipher-alg {aes-128|aes-256}] {image-spec}
   {luks1|luks2} {passphrase-file}``.

#. Grow the image to an effective size of 50 GiB, to make up for the space
   that the LUKS2 header takes:

   .. prompt:: bash #

      rbd resize --size 50G --encryption-passphrase-file passphrase.bin rbd1701/image1701

   The command prints ``Resizing image: 100% complete...done.`` With the
   passphrase file, ``rbd resize`` loads the encryption, so it takes the size
   as the effective size (see `Encryption Load`_).

#. Map the image with ``rbd-nbd``, which loads the encryption:

   .. prompt:: bash #

      rbd device map -t nbd -o encryption-passphrase-file=passphrase.bin rbd1701/image1701

   The command prints the device name, for example ``/dev/nbd0``. Reads and
   writes through the device are decrypted and encrypted. Keep ``-t nbd``.
   Without it, the command uses the kernel module, which does not decrypt the
   image. The command takes the form
   ``rbd device map -t nbd -o encryption-passphrase-file={passphrase-file}
   {image-spec}``.

Creating an Encrypted Clone
===========================

Clone a snapshot of an encrypted image, and give the clone its own LUKS
format and passphrase file, ``clone-passphrase.bin``. Follow the subsection
for the formats of the parent and the clone, then map the clone. The steps
protect the snapshot before they clone it. To learn when that is needed, see
:doc:`rbd-snapshot`.

LUKS2 Clone of a LUKS2 Image
----------------------------

Given a LUKS2-formatted image, create a LUKS2-formatted clone with the same
effective size:

#. Create a snapshot of the image:

   .. prompt:: bash #

      rbd snap create rbd1701/image1701@snap1701

   The command prints ``Creating snap: 100% complete...done.``

#. Protect the snapshot:

   .. prompt:: bash #

      rbd snap protect rbd1701/image1701@snap1701

   The command prints nothing on success.

#. Clone the snapshot:

   .. prompt:: bash #

      rbd clone rbd1701/image1701@snap1701 rbd1701/clone1701

   The command prints nothing on success.

#. Format the clone:

   .. prompt:: bash #

      rbd encryption format rbd1701/clone1701 luks2 clone-passphrase.bin

   The command prints nothing on success.

LUKS1 Clone of a LUKS2 Image
----------------------------

Given a LUKS2-formatted image with an effective size of 50 GiB, create a
LUKS1-formatted clone with the same effective size:

#. Create a snapshot of the image:

   .. prompt:: bash #

      rbd snap create rbd1701/image1701@snap1701

   The command prints ``Creating snap: 100% complete...done.``

#. Protect the snapshot:

   .. prompt:: bash #

      rbd snap protect rbd1701/image1701@snap1701

   The command prints nothing on success.

#. Clone the snapshot:

   .. prompt:: bash #

      rbd clone rbd1701/image1701@snap1701 rbd1701/clone1701

   The command prints nothing on success.

#. Format the clone:

   .. prompt:: bash #

      rbd encryption format rbd1701/clone1701 luks1 clone-passphrase.bin

   The command prints nothing on success.

#. Shrink the clone to an effective size of 50 GiB. A LUKS1 header is
   usually smaller than a LUKS2 header, so this removes space allowance that
   the clone does not need. Give the passphrase files in the order that
   `Mapping an Encrypted Clone`_ explains:

   .. prompt:: bash #

      rbd resize --size 50G --allow-shrink --encryption-passphrase-file clone-passphrase.bin --encryption-passphrase-file passphrase.bin rbd1701/clone1701

   The command prints ``Resizing image: 100% complete...done.``

LUKS2 Clone of a LUKS1 Image
----------------------------

Given a LUKS1-formatted image with an effective size of 50 GiB, create a
LUKS2-formatted clone with the same effective size. A LUKS2 header is usually
bigger than a LUKS1 header, so the clone needs extra space to make all parent
data accessible in it. The same applies to a formatted clone of an
unformatted (plaintext) image, because an unformatted image has no header at
all. For an unformatted parent, leave out
``--encryption-passphrase-file passphrase.bin`` in the two shrink steps.

#. Grow the parent image temporarily, to reserve extra space in the parent
   snapshot and so in the clone:

   .. prompt:: bash #

      rbd resize --size 51G rbd1701/image1701

   The command prints ``Resizing image: 100% complete...done.``

#. Create a snapshot of the image:

   .. prompt:: bash #

      rbd snap create rbd1701/image1701@snap1701

   The command prints ``Creating snap: 100% complete...done.``

#. Protect the snapshot:

   .. prompt:: bash #

      rbd snap protect rbd1701/image1701@snap1701

   The command prints nothing on success.

#. Clone the snapshot:

   .. prompt:: bash #

      rbd clone rbd1701/image1701@snap1701 rbd1701/clone1701

   The command prints nothing on success.

#. Format the clone:

   .. prompt:: bash #

      rbd encryption format rbd1701/clone1701 luks2 clone-passphrase.bin

   The command prints nothing on success.

#. Shrink the parent image back to its original size. This does not change
   the parent snapshot:

   .. prompt:: bash #

      rbd resize --size 50G --allow-shrink --encryption-passphrase-file passphrase.bin rbd1701/image1701

   The command prints ``Resizing image: 100% complete...done.``

#. Shrink the clone to an effective size of 50 GiB, to remove the reserved
   space that it does not use:

   .. prompt:: bash #

      rbd resize --size 50G --allow-shrink --encryption-passphrase-file clone-passphrase.bin --encryption-passphrase-file passphrase.bin rbd1701/clone1701

   The command prints ``Resizing image: 100% complete...done.``

Mapping an Encrypted Clone
--------------------------

To map a formatted clone, give the encryption formats and passphrases of the
clone itself and of each of its explicitly formatted parent images. Give the
``encryption-format`` and ``encryption-passphrase-file`` options in the order
of the image hierarchy: those of the clone first, then those of its parent,
and so on. If you leave out every ``encryption-format`` option, as the example
does, each format defaults to ``luks``, which detects LUKS1 and LUKS2.

.. prompt:: bash #

   rbd device map -t nbd -o encryption-passphrase-file=clone-passphrase.bin,encryption-passphrase-file=passphrase.bin rbd1701/clone1701

The command prints the device name, for example ``/dev/nbd0``.

Encryption Format
=================

By default, RBD images are not encrypted. To encrypt an RBD image, format it
to one of the `Supported Formats`_. The format operation persists encryption
metadata to the image. The metadata usually includes the encryption format
and version, the cipher algorithm and mode, and information that secures the
encryption key. A secret that the user keeps, usually a passphrase, protects
the encryption key, and RBD never persists the secret. The basic format
operation takes the encryption format and a secret.

Some of the encryption metadata might be stored as part of the image data.
Typically, an encryption header is written to the beginning of the raw image
data, so the effective size of the encrypted image might be lower than the
raw image size.

A clone of an encrypted image is always encrypted. Unless you format the clone
explicitly, it is encrypted with the format and secret of its parent. You
cannot format a clone back to plaintext.

.. warning::
   Encrypted images can be stored on any replicated pool, or on an EC pool
   that supports preserve allocation. These pools track whether storage has been
   allocated and differentiate between a written block that encrypted to all
   zeros and a block that has never been written. Formatting an image whose
   data pool is an erasure-coded pool that does not give this guarantee will
   now fail with ``-EINVAL``, old releases did not implement this check.

Encryption Load
===============

All of the RBD APIs treat a formatted image as a raw, unencrypted image.
Formatting is a prerequisite for encryption, but an encrypted image can be
opened by the same APIs as any other image, and raw unencrypted data can be
read and written. Such raw I/O might risk the integrity of the encryption
format, for example by overwriting the encryption metadata at the beginning
of the image.

To perform encrypted I/O safely on a formatted image, apply an *encryption
load* operation after opening the image. The encryption load takes the
encryption format and a secret that unlocks the encryption key for the image
itself and for each of its explicitly formatted ancestor images. After a
successful encryption load, all I/O for the opened image is encrypted and
decrypted. For a cloned image, this includes I/O for its ancestor images. The
RBD client keeps the encryption keys in memory until the image is closed.

:doc:`rbd-nbd </man/8/rbd-nbd>` can apply the encryption load automatically
when it maps an image as a block device. The ``rbd resize`` and
``rbd flatten`` commands apply it when you give them
``--encryption-passphrase-file``. The behavior in the following table holds
only for the opened image that the encryption was loaded on. Other clients,
and other opened handles of the same image, see the raw image.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Operation
     - Behavior after encryption load
   * - Another encryption load
     - Fails. Encryption is loaded once in the context of the opened image.
   * - Encryption format
     - Fails on a clone. On an image that is not a clone, the format unloads
       the encryption, formats the image again, and loads the new format.
   * - Getting the image size or the parent overlap
     - Returns the effective image size and the effective parent overlap.
   * - Resizing the image
     - Takes the target size as the effective image size.

.. warning:: Flattening an explicitly formatted clone is not transparent.
   The parent data must be re-encrypted with the format of the clone as it is
   copied from the parent snapshot. Shrinking such a clone is not transparent
   in some cases either, because it copies some data from the parent
   snapshot, as flattening does: for example, when the clone has snapshots,
   or when its new size is not aligned to the object size. If encryption is
   not loaded before the flatten or the shrink, parent data that the clone
   could read before might become unreadable.

Supported Formats
=================

LUKS
----

Both LUKS1 and LUKS2 are supported. The data layout is compliant with the
LUKS specification, so external LUKS-supporting tools such as dm-crypt or
QEMU can load images that RBD formatted. A formatted clone is the exception.
The parent data that the clone reads is not encrypted with the key of the
clone, so RBD changes the magic of the clone's LUKS header, and other LUKS
implementations do not decrypt it. RBD restores the magic when the clone is
flattened with the encryption loaded. Existing LUKS data, created outside of
RBD, can be imported (by copying the raw LUKS data into the image) and loaded
by RBD encryption if it uses AES-128 or AES-256 in xts-plain64 mode and its
data offset is a multiple of the image stripe period. External tools, such as
dm-crypt or QEMU, can also encrypt an RBD image, and the features and limits
of that use might differ from those on this page.

.. list-table::
   :header-rows: 1
   :widths: 20 40 40

   * - Property
     - LUKS1
     - LUKS2
   * - Sector size (the minimal encryption unit)
     - 512 bytes, fixed
     - 4 KiB, the maximum, which RBD sets by default for better performance
   * - Header size
     - Usually smaller than a LUKS2 header
     - Up to 136 MiB, but usually up to 16 MiB
   * - Ciphers
     - AES-128 or AES-256 (the default)
     - AES-128 or AES-256 (the default)
   * - Cipher mode
     - xts-plain64, the only mode supported
     - xts-plain64, the only mode supported

The default, AES-256 in xts-plain64 mode, is the current recommended mode and
the usual default of other tools. Select AES-128 with the ``--cipher-alg``
option of ``rbd encryption format``. The LUKS header that the format writes
holds a single keyslot with a randomly generated encryption key, which the
passphrase read from the passphrase file protects. RBD does not support
adding or removing passphrases, but compatible tools such as cryptsetup can
apply them to the raw RBD data.

The LUKS header size depends on the version of ``libcryptsetup`` installed.
For optimal performance, the encryption format sets the data offset to be
aligned with the image stripe period size. For example, expect a minimum
overhead of 8 MiB for an image with an 8 MiB object size, and a minimum
overhead of 12 MiB for an image with a 4 MiB object size and a
`stripe count`_ of 3.

Writes that are smaller than a sector, or that are not aligned to the start of
a sector, trigger a guarded read-modify-write chain on the client, with a
considerable latency penalty. A batch of such unaligned writes can lead to I/O
races that further deteriorate performance. Avoid RBD encryption where
incoming writes cannot be guaranteed to be sector-aligned.

For the encryption of actual image I/O, assuming that AES-NI is enabled, expect
a small added latency of some microseconds, and a small increase in CPU
utilization.

Verification
============

- List the images that ``rbd-nbd`` has mapped on this host:

  .. prompt:: bash #

     rbd device list -t nbd

  The output has a row for the image, with the pool ``rbd1701``, the image
  ``image1701`` (or ``clone1701``) and the device, for example ``/dev/nbd0``.

- For a clone, check that it refers to its parent snapshot:

  .. prompt:: bash #

     rbd info rbd1701/clone1701

  The output includes the line ``parent: rbd1701/image1701@snap1701``.

Troubleshooting
===============

- **"rbd: encryption format error: (95) Operation not supported" from "rbd
  encryption format".** The image has the journaling feature enabled, and
  RBD cannot encrypt such an image. Use an image without the
  :ref:`journaling feature <rbd-mirroring-enable-journaling>`.
- **"rbd: encryption format error: (28) No space left on device" from "rbd
  encryption format".** The image is smaller than the LUKS header that the
  format writes. Create a larger image, format it, then resize it to the
  effective size that you want, as in `Encrypting an Image`_.
- **"rbd: unable to open passphrase file \'passphrase.bin\': (2) No such file
  or directory".** ``rbd`` cannot read the passphrase file at the path that you
  gave. ``rbd-nbd`` prints the same error with ``rbd-nbd:`` in front of it.
  Give the right path, then run the command again.
- **"rbd: unknown map option \'encryption-passphrase-file\'", then "rbd:
  couldn\'t parse map options" from "rbd device map".** The command used the
  kernel module, the default device type, which does not support encryption.
  Add ``-t nbd``, as in `Encrypting an Image`_.
- **A device mapped without "-t nbd" shows no file system, or data that
  makes no sense.** The kernel module maps the raw, encrypted image and does
  not decrypt it. Do not write to the device. Raw writes can overwrite the
  encryption metadata at the beginning of the image. Unmap the device, then
  map the image with ``-t nbd``.
- **"rbd-nbd: failed to load encryption:" from "rbd device map", or "rbd:
  encryption load failed:" from "rbd resize" or "rbd flatten", followed by
  an error.** The encryption load failed. Check that the passphrase file is
  the one that the image was formatted with, and that the image is
  formatted. For a clone, give a passphrase file for each formatted image,
  in the order that `Mapping an Encrypted Clone`_ explains. If the error is
  ``(95) Operation not supported``, the image or one of its parent images
  has the :ref:`journaling feature <rbd-mirroring-enable-journaling>`
  enabled, which encryption does not support, or LUKS data imported from
  outside RBD uses a cipher other than AES-128 or AES-256 in xts-plain64
  mode (see `LUKS`_).
- **"rbd-nbd: failed to load nbd kernel module:", followed by an error.**
  ``rbd-nbd`` could not load the ``nbd`` kernel module. Use a kernel that has
  the ``nbd`` module, then map the image again.
- **Writes to the encrypted device are slow.** The writes are smaller than a
  sector or not aligned to the start of one. See `LUKS`_.

Next Steps
==========

- Create a file system on the device and mount it, as in :ref:`quick-rbd`,
  with the device name that ``rbd device map`` printed.
- Snapshot and clone images. See :doc:`rbd-snapshot`.

Additional Resources
====================

- :doc:`rbd-nbd manpage </man/8/rbd-nbd>`
- `Striping in the rbd manpage <stripe count_>`_
- :ref:`Journaling feature <rbd-mirroring-enable-journaling>`

.. _stripe count: ../../man/8/rbd/#striping
