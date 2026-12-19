// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 eNovance SAS <licensing@enovance.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "common/ceph_json.h"
#include "common/strtol.h"
#include "rgw_rest.h"
#include "rgw_op.h"
#include "rgw_rest_s3.h"
#include "rgw_rest_config.h"
#include "rgw_client_io.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_sal_rados.h"
#endif
#include "common/errno.h"
#include "include/ceph_assert.h"

#include "services/svc_zone.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

#ifdef WITH_RADOSGW_RADOS
namespace {

// Replace the userinfo of a URL ("https://user:pass@host") with "******".
string redact_url_userinfo(const string& url)
{
  const auto scheme = url.find("://");
  const size_t start = (scheme == string::npos ? 0 : scheme + 3);
  const auto at = url.substr(0, url.find_first_of("/?#", start)).rfind('@');
  if (at == string::npos || at < start) {
    return url;
  }
  return url.substr(0, start) + "******" + url.substr(at);
}

// A zone's sync-module tier_config holds credentials for systems outside the
// cluster: the cloud module's "secret" (at the root, under "default", in each
// "connections" entry and in each profile's "connection"), the elasticsearch
// module's "password", and either module's "endpoint", which may carry
// userinfo. Mask them wherever they appear, as the cloud module already does
// when it logs its parsed config. Children are reached only by the names and
// indexes that exist: a missing name returns a shared default object.
void redact_tier_config(JSONFormattable& f)
{
  if (f.is_array()) {
    for (size_t i = 0; i < f.array().size(); ++i) {
      redact_tier_config(f[i]);
    }
    return;
  }
  if (f.type != JSONFormattable::FMT_OBJ) {
    return;
  }
  for (const auto& [name, child] : f.object()) {
    if (child.type != JSONFormattable::FMT_VALUE) {
      redact_tier_config(f[name]);
    } else if (child.val().empty()) {
      continue;
    } else if (name == "secret" || name == "password") {
      f.set(name, "******");
    } else if (name == "endpoint") {
      if (auto url = redact_url_userinfo(child.val()); url != child.val()) {
        f.set(name, url);
      }
    }
  }
}

} // anonymous namespace
#endif

void RGWOp_ZoneConfig_Get::send_response() {
#ifdef WITH_RADOSGW_RADOS
  const RGWZoneParams& zone_params = static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone->get_zone_params();

  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  if (op_ret < 0)
    return;

  // The zone's system_key is the multisite system user's access and secret
  // key: a system-level RGW user with read access to all data in the zone(s)
  // and the authority to drive multisite sync. GET /admin/config?type=zone is
  // gated only by the "zone" read cap (RGWOp_ZoneConfig_Get::check_caps), which
  // must not expose write/system credentials. Redact the system_key from the
  // response while leaving on-disk and radosgw-admin serialization untouched.
  RGWZoneParams redacted = zone_params;
  redacted.system_key = RGWAccessKey();
  redact_tier_config(redacted.tier_config);

  encode_json("zone_params", redacted, s->formatter);
  flusher.flush();
#else
  // zone params live in the RADOS zone service; not available standalone
  set_req_state_err(s, -ENOTSUP);
  dump_errno(s);
  end_header(s);
#endif
}

RGWOp* RGWHandler_Config::op_get() {
  bool exists;
  string type = s->info.args.get("type", &exists);

  if (type.compare("zone") == 0) {
    return new RGWOp_ZoneConfig_Get();
  }
  return nullptr;
}
