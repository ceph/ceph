// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Clyso GmbH
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published by
 * the Free Software Foundation.  See file COPYING.
 *
 */

#pragma once

#include "auth/Auth.h"

/**
 * Enforces that only the monitor key can be used for verifying service
 * tickets from mon peers. It also rejects rotating service keys.
 */
class MonPeerKeyStore : public KeyStore {
public:
  explicit MonPeerKeyStore(const KeyStore& backing) : backing(backing) {}

  bool get_secret(const EntityName& name, CryptoKey& secret) const override {
    if (name.get_type() != CEPH_ENTITY_TYPE_MON) {
      return false;
    }
    return backing.get_secret(name, secret);
  }

  bool get_service_secret(uint32_t service_id, uint64_t secret_id,
                          CryptoKey& secret) const override {
    return false;
  }

private:
  const KeyStore& backing;
};
