// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "rgw_notify.h"
#include "rgw_restore_types.h"

namespace rgw::restore {

// Borrowed only for the synchronous native restore call; no SAL object survives it.
struct completion_delivery final {
  const RestoreEntry& entry;
  notify::reservation_t& notification;
};

int prepare_completion(const DoutPrefixProvider& dpp, RGWRados& store,
                        const completion_delivery& delivery, const std::string& publication,
                        uint64_t size, const ceph::real_time& mtime, const std::string& etag,
                        const std::string& version, optional_yield y);

int confirm_completion(const DoutPrefixProvider& dpp, RGWRados& store,
                        const RestoreEntry& entry, const std::string& publication,
                        optional_yield y);

// Set needs_fetch only when a fresh observation still authorizes this request.
// Confirmed delivery and terminal receipts need neither bucket nor object lookup.
int process_completion(const DoutPrefixProvider& dpp, RGWRados& store,
                        RestoreEntry& entry, bool& needs_fetch, optional_yield y);

// Dedicated-worker-only bounded reclamation; cursor uses the native pool cursor.
int reap_completions(const DoutPrefixProvider& dpp, RGWRados& store,
                      std::string& cursor, optional_yield y);

} // namespace rgw::restore
