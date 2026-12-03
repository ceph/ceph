// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "sal/restore.h"

namespace rgw::sal {

std::string_view rgw_restore_status_dump(rgw::sal::RGWRestoreStatus status)
{
  switch (status)
  {
  case RGWRestoreStatus::None:
    return "None";
  case RGWRestoreStatus::RestoreAlreadyInProgress:
    return "RestoreAlreadyInProgress";
  case RGWRestoreStatus::CloudRestored:
    return "CloudRestored";
  case RGWRestoreStatus::RestoreFailed:
    return "RestoreFailed";
  default:
    return "";
  }
}

std::string_view rgw_restore_type_dump(rgw::sal::RGWRestoreType type)
{
  switch (type)
  {
  case RGWRestoreType::None:
    return "None";
  case RGWRestoreType::Temporary:
    return "Temporary";
  case RGWRestoreType::Permanent:
    return "Permanent";
  default:
    return "";
  }
}

} // namespace rgw::sal
