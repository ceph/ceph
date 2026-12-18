---------------------------------
NVMe/TCP Initiator for VMware ESX
---------------------------------

.. meta::
   :description: Enable NVMe/TCP on a VMware ESXi host, discover and connect to the Ceph NVMe-oF gateway subsystem with esxcli, and verify that its namespaces appear as devices.
   :ceph-page-type: procedure

Prerequisites
=============

- A VMware ESXi host running VMware vSphere Hypervisor (ESXi) 7.0U3 version or later.
- Deployed Ceph NVMe-oF gateway.
- Ceph cluster with NVMe-oF configuration.
- Subsystem defined in the gateway.

Configuration
=============


.. note::

   On ESXi 7.0 U3 and later, use the ``esxcli nvme fabrics`` namespace (plural)
   and ``esxcli network ip interface`` with ``--interface-name`` (not ``uip`` or
   ``--interface-nme``). Copy the commands below verbatim.

The following instructions will use the default vSphere web client and esxcli.

1. Enable NVMe/TCP on a NIC:

   .. prompt:: bash #
    
      esxcli nvme fabrics enable --protocol TCP --device vmnicN

   Replace ``N`` with the number of the NIC.

2. Tag a VMkernel NIC to permit NVMe/TCP traffic:

   .. prompt:: bash #
    
      esxcli network ip interface tag add --interface-name vmkN --tagname NVMeTCP

   Replace ``N`` with the ID of the VMkernel.

3. Configure the VMware ESXi host for NVMe/TCP:

    #. List the NVMe-oF adapter:
    
       .. prompt:: bash #
        
          esxcli nvme adapter list

    #. Optional: Discover NVMe-oF subsystems:
    
       .. prompt:: bash #
        
          esxcli nvme fabrics discover -a NVME_TCP_ADAPTER -i GATEWAY_IP -p 8009
    
    #. Connect to NVMe-oF gateway subsystem:
    
       .. prompt:: bash #
          
          esxcli nvme fabrics discover -a NVME_TCP_ADAPTER -i GATEWAY_IP -p 8009 -c

       - This command discovers the NVMe-oF gateways in the gateway group,
         then connects to them, providing multipath access.

    #. List the NVMe/TCP controllers:
    
       .. prompt:: bash #
        
          esxcli nvme controller list

    #. List the NVMe-oF namespaces in the subsystem:
    
       .. prompt:: bash #
        
          esxcli nvme namespace list

4. Verify that the initiator has been set up correctly:

    #. From the vSphere client go to the ESXi host.
    #. On the Storage page go to the Devices tab.
    #. Verify that the NVMe/TCP devices are listed in the table.
