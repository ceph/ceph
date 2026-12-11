// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <string>

/*
 * The objectstore health-alert types, split out of osd_types.h so that
 * ExtBlkDev plugins can use them without dragging in the whole of
 * osd_types.h.
 *
 * That matters more than it looks: under WITH_CRIMSON, osd_types.h reaches
 * Seastar headers (via include/utime.h), which instantiates Seastar template
 * code into the plugin's translation unit. A plugin is dlopen()ed and
 * deliberately does not link Seastar, and crimson-osd has Seastar's symbols
 * as LOCAL -- so those references cannot be resolved and the load fails.
 * Keeping this header free of heavyweight includes keeps plugins loadable.
 */

/// alert name -> human-readable description, for one OSD
typedef std::map<std::string, std::string> osd_alert_list_t;
/// map osd id -> alert_list_t
typedef std::map<int, osd_alert_list_t> osd_alerts_t;
