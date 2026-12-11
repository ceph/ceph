// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * (C) Copyright IBM Corporation 2022
 * Author: Martin Ohmacht <mohmacht@us.ibm.com>
 *
 * Based on the file ceph/src/erasure-code/ErasureCodePlugin.h
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#ifndef CEPH_EXT_BLK_DEV_PLUGIN_H
#define CEPH_EXT_BLK_DEV_PLUGIN_H

#include "ExtBlkDevInterface.h"

namespace ceph {

  namespace extblkdev {
    int preload(CephContext *cct);
    int detect_device(CephContext *cct,
			  const std::string &logdevname,
			  ExtBlkDevInterfaceRef& ebd_impl);

    /**
     * detect_device without any logging.
     *
     * Crimson runs device detection on a non-reactor thread (plugin init()
     * opens the device and issues ioctls, which block). ldout/derr are not
     * usable there, because under Crimson they resolve the subsystem map
     * through the calling shard's config. This variant therefore reports what
     * happened through its out-parameters and leaves the logging to the
     * caller, which is back on a reactor by then.
     *
     * @param [out] plugin_name name of the plugin that claimed the device
     * @param [in] tunables config values to hand each plugin before init()
     */
    int detect_device_quiet(CephContext *cct,
			  const std::string &logdevname,
			  const std::map<std::string, std::string> &tunables,
			  ExtBlkDevInterfaceRef& ebd_impl,
			  std::string& plugin_name);

    /**
     * Union of the config keys declared by every loaded extblkdev plugin.
     *
     * Crimson samples these on a reactor and hands the values to plugins
     * through set_tunables(), because plugins cannot read the config
     * themselves from the thread Crimson calls them on.
     */
    std::vector<std::string> collect_tunable_keys(CephContext *cct);

    int release_device(ExtBlkDevInterfaceRef& ebd_impl);
  }
}

#endif
