// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "NVMeofGwClient.h"

bool NVMeofGwClient::get_subsystems(subsystems_info& reply) {
  ClientContext context;
  return get_subsystems(reply, std::chrono::milliseconds(0), &context);
}

bool NVMeofGwClient::get_subsystems(subsystems_info& reply,
                                    std::chrono::milliseconds timeout,
                                    ClientContext* context) {
  get_subsystems_req request;
  ClientContext local_context;
  if (context == nullptr) {
    context = &local_context;
  }
  if (timeout.count() > 0) {
    context->set_deadline(std::chrono::system_clock::now() + timeout);
  }

  Status status = stub_->get_subsystems(context, request, &reply);

  return status.ok();
}

bool NVMeofGwClient::set_ana_state(const ana_info& info) {
  req_status reply;
  ClientContext context;

  Status status = stub_->set_ana_state(&context, info, &reply);

  return status.ok() && reply.status();
}
