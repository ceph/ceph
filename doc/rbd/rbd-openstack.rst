=============================
 Block Devices and OpenStack
=============================

.. meta::
   :description: Attach images to OpenStack instances through libvirt and QEMU.
   :ceph-page-type: procedure

.. index:: Ceph Block Device; OpenStack

You can attach Ceph Block Device images to OpenStack instances through ``libvirt``,
which configures the QEMU interface to ``librbd``. Ceph stripes block volumes
across multiple OSDs within the cluster, which means that large volumes can
realize better performance than local drives on a standalone server!

To use Ceph Block Devices with OpenStack, you must install QEMU, ``libvirt``,
and OpenStack first. We recommend using a separate physical node for your
OpenStack installation. For the hardware that OpenStack needs, see the
`OpenStack Installation Guide
<https://docs.openstack.org/install-guide/environment.html>`_. The following
diagram depicts the OpenStack/Ceph technology stack.


.. ditaa::

            +---------------------------------------------------+
            |                    OpenStack                      |
            +---------------------------------------------------+
            |                     libvirt                       |
            +------------------------+--------------------------+
                                     |
                                     | configures
                                     v
            +---------------------------------------------------+
            |                       QEMU                        |
            +---------------------------------------------------+
            |                      librbd                       |
            +---------------------------------------------------+
            |                     librados                      |
            +------------------------+-+------------------------+
            |          OSDs          | |        Monitors        |
            +------------------------+ +------------------------+

.. important:: To use Ceph Block Devices with OpenStack, you must have
   access to a running Ceph Storage Cluster.

Three parts of OpenStack integrate with Ceph's block devices:

- **Images**: OpenStack Glance manages images for VMs. Images are immutable.
  OpenStack treats images as binary blobs and downloads them accordingly.

- **Volumes**: Volumes are block devices. OpenStack uses volumes to boot VMs,
  or to attach volumes to running VMs. OpenStack manages volumes using
  Cinder services.

- **Guest Disks**: Guest disks are guest operating system disks. By default,
  when you boot a virtual machine, its disk appears as a file on the file system
  of the hypervisor (usually under ``/var/lib/nova/instances/<uuid>/``). It is
  possible to boot every virtual machine inside Ceph directly without using
  Cinder, which is
  advantageous because it allows you to perform maintenance operations easily
  with the live-migration process. Additionally, if your hypervisor dies it is
  also convenient to trigger ``nova evacuate`` and reinstate the virtual machine
  elsewhere almost seamlessly. In doing so, the
  :ref:`exclusive lock <rbd-exclusive-locks>` passes to the new compute node,
  which first blocklists the old lock holder so that the OSDs refuse its writes.


You can use OpenStack Glance to store images as Ceph Block Devices, and you
can use Cinder to boot a VM using a copy-on-write clone of an image.

The instructions below detail the setup for Glance, Cinder and Nova, although
they do not have to be used together. You may store images in Ceph block devices
while running VMs using a local disk, or vice versa.

.. important:: Using QCOW2 for hosting a virtual machine disk is NOT recommended.
   If you want to boot virtual machines in Ceph (ephemeral backend or boot
   from volume), please use the ``raw`` image format within Glance.

.. index:: pools; OpenStack

Create a Pool
=============

By default, Ceph block devices live within the ``rbd`` pool. You may use any
suitable pool by specifying it explicitly. We recommend creating a pool for
Cinder and a pool for Glance. Ensure your Ceph cluster is running, then create the pools. ::

    ceph osd pool create volumes
    ceph osd pool create images
    ceph osd pool create backups
    ceph osd pool create vms

See `Create a Pool`_ for detail on specifying the number of placement groups for
your pools, and `Placement Groups`_ for details on the number of placement
groups you should set for your pools.

Newly created pools must be initialized prior to use. Use the ``rbd`` tool
to initialize the pools::

        rbd pool init volumes
        rbd pool init images
        rbd pool init backups
        rbd pool init vms

.. _Create a Pool: ../../rados/operations/pools#createpool
.. _Placement Groups: ../../rados/operations/placement-groups


Configure OpenStack Ceph Clients
================================

The nodes running ``glance-api``, ``cinder-volume``, ``nova-compute`` and
``cinder-backup`` act as Ceph clients. Each requires the ``ceph.conf`` file::

  ssh {your-openstack-server} 'sudo mkdir -p /etc/ceph && sudo tee /etc/ceph/ceph.conf' </etc/ceph/ceph.conf


Install Ceph client packages
----------------------------

The client packages come from a Ceph repository. To add one, see
:ref:`packages`.

On the ``glance-api`` node, install the Python bindings for ``librbd``.
On Debian or Ubuntu:

.. prompt:: bash $

   sudo apt-get install python3-rbd

On Fedora, or on RHEL, CentOS Stream, Rocky Linux, or another Enterprise
Linux (EL) distribution:

.. prompt:: bash $

   sudo dnf install python3-rbd

On the ``nova-compute``, ``cinder-backup``, and ``cinder-volume`` nodes,
install ``ceph-common``, which provides the client command-line tools
and requires the Python bindings. On Debian or Ubuntu:

.. prompt:: bash $

   sudo apt-get install ceph-common

On Fedora, or on RHEL, CentOS Stream, Rocky Linux, or another Enterprise
Linux (EL) distribution:

.. prompt:: bash $

   sudo dnf install ceph-common


Setup Ceph Client Authentication
--------------------------------

If you have `CephX authentication`_ enabled, create a new user for Nova/Cinder
and Glance. Execute the following::

    ceph auth get-or-create client.glance mon 'profile rbd' osd 'profile rbd pool=images' mgr 'profile rbd pool=images'
    ceph auth get-or-create client.cinder mon 'profile rbd' osd 'profile rbd pool=volumes, profile rbd pool=vms, profile rbd-read-only pool=images' mgr 'profile rbd pool=volumes, profile rbd pool=vms'
    ceph auth get-or-create client.cinder-backup mon 'profile rbd' osd 'profile rbd pool=backups' mgr 'profile rbd pool=backups'

Add the keyrings for ``client.cinder``, ``client.glance``, and
``client.cinder-backup`` to the appropriate nodes and change their ownership and
permissions::

  ceph auth get-or-create client.glance | ssh {your-glance-api-server} sudo tee /etc/ceph/ceph.client.glance.keyring
  ssh {your-glance-api-server} sudo chown glance:glance /etc/ceph/ceph.client.glance.keyring
  ssh {your-glance-api-server} sudo chmod 0600 /etc/ceph/ceph.client.glance.keyring
  ceph auth get-or-create client.cinder | ssh {your-cinder-volume-server} sudo tee /etc/ceph/ceph.client.cinder.keyring
  ssh {your-cinder-volume-server} sudo chown cinder:cinder /etc/ceph/ceph.client.cinder.keyring
  ssh {your-cinder-volume-server} sudo chmod 0600 /etc/ceph/ceph.client.cinder.keyring
  ceph auth get-or-create client.cinder-backup | ssh {your-cinder-backup-server} sudo tee /etc/ceph/ceph.client.cinder-backup.keyring
  ssh {your-cinder-backup-server} sudo chown cinder:cinder /etc/ceph/ceph.client.cinder-backup.keyring
  ssh {your-cinder-backup-server} sudo chmod 0600 /etc/ceph/ceph.client.cinder-backup.keyring

Nodes running ``nova-compute`` need the keyring file for the ``nova-compute``
process::

  ceph auth get-or-create client.cinder | ssh {your-nova-compute-server} sudo tee /etc/ceph/ceph.client.cinder.keyring
  ssh {your-nova-compute-server} sudo chown nova:nova /etc/ceph/ceph.client.cinder.keyring
  ssh {your-nova-compute-server} sudo chmod 0600 /etc/ceph/ceph.client.cinder.keyring

If ``cinder-volume`` and ``nova-compute`` run on the same node, both services
read this keyring. On that node, instead of the last two commands, give the
keyring a group that both service users belong to, and mode 0640.

They also need to store the secret key of the ``client.cinder`` user in
``libvirt``. The libvirt process needs it to access the cluster while attaching
a block device from Cinder.

Create a temporary copy of the secret key on the nodes running
``nova-compute``::

  ceph auth get-key client.cinder | ssh {your-compute-node} 'umask 077; cat > client.cinder.key'

Then, on the compute nodes, add the secret key to ``libvirt`` and remove the
temporary copy of the key::

  uuidgen
  457eb676-33da-42ec-9a8c-9293d545c337

  cat > secret.xml <<EOF
  <secret ephemeral='no' private='no'>
    <uuid>457eb676-33da-42ec-9a8c-9293d545c337</uuid>
    <usage type='ceph'>
      <name>client.cinder secret</name>
    </usage>
  </secret>
  EOF
  sudo virsh secret-define --file secret.xml
  Secret 457eb676-33da-42ec-9a8c-9293d545c337 created
  sudo virsh secret-set-value --secret 457eb676-33da-42ec-9a8c-9293d545c337 --file client.cinder.key && rm client.cinder.key secret.xml

Save the UUID of the secret for configuring ``nova-compute`` later.

.. important:: Use the same UUID on every compute node. Cinder sends the
   ``rbd_secret_uuid`` from ``cinder.conf`` to whichever compute node attaches
   a volume, so a node whose secret has another UUID cannot attach Cinder
   volumes.

.. _CephX authentication: ../../rados/configuration/auth-config-ref/#enabling-disabling-cephx


Configure OpenStack to use Ceph
===============================

Configuring Glance
------------------

Glance can use multiple back ends to store images. To use Ceph block devices by
default, configure Glance like the following.


Kilo and after
~~~~~~~~~~~~~~

Edit ``/etc/glance/glance-api.conf`` and add under the ``[glance_store]`` section::

    [glance_store]
    stores = rbd
    default_store = rbd
    rbd_store_pool = images
    rbd_store_user = glance
    rbd_store_ceph_conf = /etc/ceph/ceph.conf
    rbd_store_chunk_size = 8

For more information about the configuration options available in Glance please refer to the OpenStack Configuration Reference: https://docs.openstack.org/.

Enable copy-on-write cloning of images
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Note that this exposes the back end location via Glance's API, so the endpoint
with this option enabled should not be publicly accessible.

Any OpenStack version except Mitaka
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

If you want to enable copy-on-write cloning of images, also add under the ``[DEFAULT]`` section::

    show_image_direct_url = True

Disable cache management (any OpenStack version)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Disable the Glance cache management to avoid images getting cached under ``/var/lib/glance/image-cache/``,
assuming your configuration file has ``flavor = keystone+cachemanagement``::

    [paste_deploy]
    flavor = keystone

Image properties
~~~~~~~~~~~~~~~~

We recommend to use the following properties for your images:

- ``hw_scsi_model=virtio-scsi``: add the virtio-scsi controller and get better performance and support for discard operation
- ``hw_disk_bus=scsi``: connect every cinder block devices to that controller
- ``hw_qemu_guest_agent=yes``: enable the QEMU guest agent
- ``os_require_quiesce=yes``: send fs-freeze/thaw calls through the QEMU guest agent


Configuring Cinder
------------------

OpenStack requires a driver to interact with Ceph block devices. You must also
specify the pool name for the block device. On your OpenStack node, edit
``/etc/cinder/cinder.conf`` by adding::

    [DEFAULT]
    ...
    enabled_backends = ceph
    ...
    [ceph]
    volume_driver = cinder.volume.drivers.rbd.RBDDriver
    volume_backend_name = ceph
    rbd_pool = volumes
    rbd_ceph_conf = /etc/ceph/ceph.conf
    rbd_flatten_volume_from_snapshot = false
    rbd_max_clone_depth = 5
    rbd_store_chunk_size = 4
    rados_connect_timeout = -1

If you are using `CephX authentication`_, also configure the user and UUID of
the secret you added to ``libvirt`` as documented earlier::

    [ceph]
    ...
    rbd_user = cinder
    rbd_secret_uuid = 457eb676-33da-42ec-9a8c-9293d545c337


Configuring Cinder Backup
-------------------------

OpenStack Cinder Backup requires a specific daemon so don't forget to install it.
On your Cinder Backup node, edit ``/etc/cinder/cinder.conf`` and add::

    backup_driver = cinder.backup.drivers.ceph.CephBackupDriver
    backup_ceph_conf = /etc/ceph/ceph.conf
    backup_ceph_user = cinder-backup
    backup_ceph_chunk_size = 134217728
    backup_ceph_pool = backups
    backup_ceph_stripe_unit = 0
    backup_ceph_stripe_count = 0
    restore_discard_excess_bytes = true


Configuring Nova to attach Ceph RBD block device
------------------------------------------------

In order to attach Cinder devices (either normal block or by issuing a boot
from volume), you must tell Nova (and libvirt) which user and UUID to refer to
when attaching the device. libvirt will refer to this user when connecting and
authenticating with the Ceph cluster. ::

    [libvirt]
    ...
    rbd_user = cinder
    rbd_secret_uuid = 457eb676-33da-42ec-9a8c-9293d545c337

These two flags are also used by the Nova ephemeral back end.


Configuring Nova
----------------

In order to boot virtual machines directly from Ceph volumes, you must
configure the ephemeral backend for Nova.

On every compute node, edit the ``[libvirt]`` section of
``/etc/nova/nova.conf``::

    [libvirt]
    images_type = rbd
    images_rbd_pool = vms
    images_rbd_ceph_conf = /etc/ceph/ceph.conf
    rbd_user = cinder
    rbd_secret_uuid = 457eb676-33da-42ec-9a8c-9293d545c337
    disk_cachemodes = network=writeback
    hw_disk_discard = unmap

- ``images_type = rbd`` stores guest disks as RBD images instead of as files
  on the hypervisor.
- ``images_rbd_pool`` is the pool for guest disks, here the ``vms`` pool
  created earlier.
- ``images_rbd_ceph_conf`` is the Ceph configuration file that Nova reads.
- ``rbd_user`` and ``rbd_secret_uuid`` are the same values that Nova uses to
  attach Cinder volumes, as described in the previous section.
- ``disk_cachemodes = network=writeback`` sets the QEMU cache mode for network
  disks to writeback, which enables the RBD cache. QEMU's cache mode overrides
  ``rbd_cache`` in the Ceph configuration file. See `QEMU cache options`_.
- ``hw_disk_discard = unmap`` passes discard (TRIM) requests from guests to
  Ceph, so that space freed inside a guest is freed in the pool. Discard can
  cost some performance. See `Discard/TRIM`_.

It is recommended to enable the RBD cache in your Ceph configuration file; this
is enabled by default. Moreover, enabling the
client admin socket allows the collection of metrics and can be invaluable
for troubleshooting.

This socket can be accessed on the hypervisor (Nova compute) node::

    ceph daemon /var/run/ceph/ceph-client.cinder.19195.32310016.asok help

To enable RBD cache and admin sockets, ensure that on each hypervisor's
``ceph.conf`` contains::

    [client]
        rbd cache = true
        rbd cache writethrough until flush = true
        admin socket = /var/run/ceph/guests/$cluster-$type.$id.$pid.$cctid.asok
        log file = /var/log/qemu/qemu-guest-$pid.log
        rbd concurrent management ops = 20

Configure permissions for these directories::

    mkdir -p /var/run/ceph/guests/ /var/log/qemu/
    chown qemu:qemu /var/run/ceph/guests /var/log/qemu/

Note that user ``qemu`` and group ``qemu`` can vary depending on your system.
The provided example works for RedHat based systems.
On Ubuntu, use ``libvirt-qemu:kvm``, and on Debian,
``libvirt-qemu:libvirt-qemu``. The ``ceph-common`` package creates
``/var/run/ceph`` with mode 0770 for user and group ``ceph``, so QEMU's user
must also be able to enter that directory, for example as a member of the
``ceph`` group. ``/var/run`` is emptied at boot, so create
``/var/run/ceph/guests`` at boot as well, for example with a ``tmpfiles.d``
entry.

.. tip:: If your virtual machine is already running you can simply restart it to enable the admin socket


Restart OpenStack
=================

To activate the Ceph block device driver and load the block device pool name
into the configuration, you must restart the related OpenStack services.
For Debian based systems execute these commands on the appropriate nodes::

    sudo service glance-api restart
    sudo service nova-compute restart
    sudo service cinder-volume restart
    sudo service cinder-backup restart

For Red Hat based systems execute::

    sudo service openstack-glance-api restart
    sudo service openstack-nova-compute restart
    sudo service openstack-cinder-volume restart
    sudo service openstack-cinder-backup restart

Once OpenStack is up and running, you should be able to create a volume
and boot from it.


Booting from a Block Device
===========================

You can create a volume from an image using the Cinder command line tool::

    cinder create --image-id {id of image} --display-name {name of volume} {size of volume}

You can use `qemu-img`_ to convert from one format to another. For example::

    qemu-img convert -f {source-format} -O {output-format} {source-filename} {output-filename}
    qemu-img convert -f qcow2 -O raw precise-cloudimg.img precise-cloudimg.raw

When Glance and Cinder are both using Ceph block devices, the image is a
copy-on-write clone, so new volumes are created quickly. In the OpenStack
dashboard, you can boot from that volume by performing the following steps:

#. Launch a new instance.
#. Choose the image associated to the copy-on-write clone.
#. Select 'boot from volume'.
#. Select the volume you created.

.. _qemu-img: ../qemu-rbd/#running-qemu-with-rbd
.. _QEMU cache options: ../qemu-rbd/#qemu-cache-options
.. _Discard/TRIM: ../qemu-rbd/#enabling-discard-trim
