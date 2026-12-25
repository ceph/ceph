// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM Corporation
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#ifndef CEPH_MEXPORTCAPSCANCEL_H
#define CEPH_MEXPORTCAPSCANCEL_H

#include "messages/MMDSOp.h"

/*
 * Exporter -> importer: clients that could not be notified with
 * CEPH_CAP_OP_EXPORT after a successful cap/inode export.  The importer
 * should drop any force-opened ghost sessions/caps for these clients.
 */
class MExportCapsCancel final : public MMDSOp {
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

public:
  inodeno_t ino;
  std::set<client_t> clients;

protected:
  MExportCapsCancel() :
    MMDSOp{MSG_MDS_EXPORTCAPSCANCEL, HEAD_VERSION, COMPAT_VERSION} {}
  MExportCapsCancel(inodeno_t i) :
    MMDSOp{MSG_MDS_EXPORTCAPSCANCEL, HEAD_VERSION, COMPAT_VERSION}, ino(i) {}
  ~MExportCapsCancel() final {}

public:
  std::string_view get_type_name() const override { return "export_caps_cancel"; }
  void print(std::ostream& o) const override {
    o << "export_caps_cancel(" << ino << " clients=" << clients << ")";
  }

  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(ino, payload);
    encode(clients, payload);
  }
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(ino, p);
    decode(clients, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
