// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * (C) Copyright IBM Corporation 2022
 * Author: Martin Ohmacht <mohmacht@us.ibm.com>
 *
 * Based on the file ceph/src/erasure-code/ErasureCodeInterface.h
 * Copyright (C) 2013 Cloudwatt <libre.licensing@cloudwatt.com>
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#ifndef CEPH_EXT_BLK_DEV_INTERFACE_H
#define CEPH_EXT_BLK_DEV_INTERFACE_H

/*! @file ExtBlkDevInterface.h
    @brief Interface provided by extended block device plugins

    Block devices with verdor specific capabilities rely on plugins implementing
    **ExtBlkDevInterface** to provide access to their capabilities.

    Methods returning an **int** return **0** on success and a
    negative value on error.

    @section threading Threading contract

    The methods of **ExtBlkDevInterface** are allowed to block: they typically
    issue a synchronous device ioctl. Callers guarantee that, for a given
    instance, at most one of **init**, **get_state**, **collect_metadata**,
    **get_plugin_id** and **collect_alerts** runs at a time.

    - The classic OSD calls them from whichever thread reaches
      ``BlueStore::statfs()`` / ``KernelDevice::collect_metadata()``.
    - Crimson calls them **only** from a dedicated, non-reactor poller thread
      (``crimson::os::seastore::ExtBlkDevPoller``), never from a Seastar
      reactor, precisely because they block.

    Consequently a plugin **must not**, under Crimson, touch any state that is
    reactor-local. Concretely, from **init**, **get_state**,
    **collect_metadata** and **collect_alerts** a Crimson plugin must not:

    - register or update ``PerfCounters``:
      ``CephContext::get_perfcounters_collection()`` returns the *calling
      shard's* collection, and the poller thread is not a shard. Report
      numbers through **get_state** and let the caller publish them.
    - read configuration through ``cct->_conf``: Crimson's ConfigProxy holds a
      per-shard ``seastar::lw_shared_ptr`` that a concurrent config change can
      swap and free. Declare the settings you need from
      **get_tunable_keys** and read them from **set_tunables** instead; the
      caller samples them on a reactor and hands them over.
    - log with ``dout``/``derr``: under Crimson these resolve the subsystem
      map through the calling shard's config. Return a negative errno and let
      the caller log it.

    None of these restrictions apply to the classic OSD, where all of the
    above are called from an ordinary thread.

    Plugins are dlopen()ed, so a plugin binary is only compatible with a Ceph
    build that uses the same ``CephContext`` layout. A plugin intended for
    Crimson must therefore be built against ``crimson-common`` (``WITH_CRIMSON``)
    and installed under a distinct library name -- see
    ``src/extblkdev/fcm/ExtBlkDevPluginFcmCrimson.cc``.
 */

#include <string>
#include <map>
#include <ostream>
#include <memory>
#include <vector>
// Only the alert typedefs are needed here. Including osd_types.h instead
// would, under WITH_CRIMSON, reach Seastar headers via include/utime.h and
// instantiate Seastar code into every plugin -- which cannot be resolved at
// dlopen() time, because a plugin does not link Seastar and crimson-osd
// holds Seastar's symbols as LOCAL.
#include "osd/osd_alert_types.h"
#ifdef __linux__
#include <sys/capability.h>
#else
typedef void *cap_t;
#endif

#include "common/PluginRegistry.h"

namespace ceph {
  /**
   * Capacity, and optionally data-reduction, state of an extended block device.
   *
   * Always allocated by the *caller* and filled in by the plugin, so appending
   * default-initialised members here stays ABI-compatible with plugins built
   * against an older copy of this header: such a plugin simply leaves the new
   * members at their defaults, and `has_dedup` stays false.
   */
  class ExtBlkDevState {
    uint64_t logical_total=0;
    uint64_t logical_avail=0;
    uint64_t physical_total=0;
    uint64_t physical_avail=0;
    // Data-reduction counters. Optional: a plugin that cannot report them
    // leaves has_dedup false and the caller must not present them.
    bool has_dedup=false;
    uint64_t dedup_active_slots=0;    //< FCM NAS, in 16 kB slot units
    uint64_t dedup_mapped_lbas=0;     //< FCM NML, in 16 kB slot units
    uint64_t dedup_overwritten_lbas=0;//< FCM NLO, monotonic counter
    uint64_t dedup_nand_bytes=0;      //< FCM SPU, bytes
  public:
    uint64_t get_logical_total(){return logical_total;}
    uint64_t get_logical_avail(){return logical_avail;}
    uint64_t get_physical_total(){return physical_total;}
    uint64_t get_physical_avail(){return physical_avail;}
    void set_logical_total(uint64_t alogical_total){logical_total=alogical_total;}
    void set_logical_avail(uint64_t alogical_avail){logical_avail=alogical_avail;}
    void set_physical_total(uint64_t aphysical_total){physical_total=aphysical_total;}
    void set_physical_avail(uint64_t aphysical_avail){physical_avail=aphysical_avail;}

    bool get_has_dedup() const {return has_dedup;}
    uint64_t get_dedup_active_slots() const {return dedup_active_slots;}
    uint64_t get_dedup_mapped_lbas() const {return dedup_mapped_lbas;}
    uint64_t get_dedup_overwritten_lbas() const {return dedup_overwritten_lbas;}
    uint64_t get_dedup_nand_bytes() const {return dedup_nand_bytes;}
    void set_dedup(uint64_t active_slots, uint64_t mapped_lbas,
                   uint64_t overwritten_lbas, uint64_t nand_bytes) {
      has_dedup = true;
      dedup_active_slots = active_slots;
      dedup_mapped_lbas = mapped_lbas;
      dedup_overwritten_lbas = overwritten_lbas;
      dedup_nand_bytes = nand_bytes;
    }
  };


  class ExtBlkDevInterface {
  public:
    virtual ~ExtBlkDevInterface() {}

    /**
     * Initialize the instance if device logdevname is supported
     *
     * Return 0 on success or a negative errno on error
     *
     * @param [in] logdevname name of device to check for support by this plugin
     * @return 0 on success or a negative errno on error.
     */
    virtual int init(const std::string& logdevname) = 0;

    /**
     * Return the name of the underlying device detected by **init** method
     *
     * @return the name of the underlying device
     */
    virtual const std::string& get_devname() const = 0;

    /**
     * Provide status of underlying physical storage after compression
     *
     * Return 0 on success or a negative errno on error.
     *
     * @param [out] state current state of the undelying device
     * @return 0 on success or a negative errno on error.
     */
    virtual int get_state(ExtBlkDevState& state) = 0;

    /**
     * Populate property map with meta data of device.
     *
     * @param [in] prefix prefix to be prepended to all map values by this method
     * @param [in,out] pm property map of the device, to be extended by attributes detected by this plugin
     * @return 0 on success or a negative errno on error.
     */
    virtual int collect_metadata(const std::string& prefix, std::map<std::string,std::string> *pm) = 0;

    /**
     * Retrieve the identification string of the plugin.
     * This can be used to verify that proper plugin is loaded.
     * It is best if id is printable string.
     *
     * Return 0 on success or a negative errno on error.
     *
     * @param [out] id_str identification of current plugin
     * @return 0 on success or a negative errno on error.
     */
    virtual int get_plugin_id(std::string& id_str) = 0;

    /**
     * Retrieve alerts from the plugin, if any.
     * This function is used to give plugin a way to signal health warnings.
     *
     * @param [out] alerts append warnings here.
     */
    virtual void collect_alerts(osd_alert_list_t& alerts) {}

    /**
     * Deliver the current values of the keys named by
     * ExtBlkDevPlugin::get_tunable_keys().
     *
     * Values are the config settings' string representation. Called on the
     * same thread as **get_state**, immediately before it, and once before
     * **init**.
     *
     * This exists because under Crimson a plugin cannot safely reach the
     * config itself (see the threading contract above): the caller samples
     * these settings on a reactor and hands them over.
     */
    virtual void set_tunables(const std::map<std::string,std::string>& kv) {}
  };

  typedef std::shared_ptr<ExtBlkDevInterface> ExtBlkDevInterfaceRef;

  class ExtBlkDevPlugin : public Plugin {
  public:

    explicit ExtBlkDevPlugin(CephContext *cct) : Plugin(cct) {}
    virtual ~ExtBlkDevPlugin() {}

    /**
     * Indicate plugin-required capabilities in permitted set
     * If a plugin requires a capability to be active in the 
     * permitted set when invoked, it must indicate so by setting
     * the required flags in the cap_t structure passed into this method.
     * The cap_t structure is empty when passed into the method, and only the
     * method's modifications to the permitted set are used by ceph.
     * The plugin must elevate the capabilities into the effective
     * set at a later point when needed during the invocation of its
     * other methods, and is responsible to restore the effective set
     * before returning from the method
     *
     * @param [out] caps capability set indicating the necessary capabilities
     */
    virtual int get_required_cap_set(cap_t caps) = 0;

    /**
     * Names of the Ceph configuration settings this plugin's instances read.
     *
     * Declared on the plugin rather than the instance because the caller has
     * to sample the settings before any instance exists, in order to pass
     * them to the tunables-aware factory below.
     *
     * Only consulted under Crimson. The default -- none -- is correct for
     * any plugin that reads no configuration.
     */
    virtual std::vector<std::string> get_tunable_keys() const { return {}; }

    /**
     * Factory method, creating ExtBlkDev instances
     *
     * @param [in] logdevname name of logic device, may be composed of physical devices
     * @param [out] ext_blk_dev object created on successful device support detection
     * @return 0 on success or a negative errno on error.
     */
    virtual int factory(const std::string& logdevname,
                        ExtBlkDevInterfaceRef& ext_blk_dev) = 0;

    /**
     * Factory variant that supplies configuration up front.
     *
     * Tunables have to reach the instance before **init** runs, which is why
     * this cannot be expressed as a separate call after the two-argument
     * factory. Plugins that read no configuration, or that read it directly
     * (classic OSD only), need not override this.
     *
     * @param [in] tunables values of the keys named by get_tunable_keys()
     */
    virtual int factory(const std::string& logdevname,
                        ExtBlkDevInterfaceRef& ext_blk_dev,
                        const std::map<std::string,std::string>& tunables) {
      return factory(logdevname, ext_blk_dev);
    }
  };

}

#endif
