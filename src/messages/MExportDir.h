// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#ifndef CEPH_MEXPORTDIR_H
#define CEPH_MEXPORTDIR_H

#include "messages/MMDSOp.h"

class MExportDir final : public MMDSOp {
public:
  dirfrag_t dirfrag;
  ceph::buffer::list export_data;
  std::vector<dirfrag_t> bounds;
  ceph::buffer::list client_map;
  // fast export of an empty and clean subtree: no prep was sent, so the
  // base dirfrag replica comes with this message
  bool fast = false;
  ceph::buffer::list basedir;

protected:
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;

  MExportDir() : MMDSOp{MSG_MDS_EXPORTDIR, HEAD_VERSION, COMPAT_VERSION} {}
  MExportDir(dirfrag_t df, uint64_t tid) :
    MMDSOp{MSG_MDS_EXPORTDIR, HEAD_VERSION, COMPAT_VERSION}, dirfrag(df) {
    set_tid(tid);
  }
  ~MExportDir() final {}

public:
  std::string_view get_type_name() const override { return "Ex"; }
  void print(std::ostream& o) const override {
    o << "export(" << dirfrag << (fast ? " fast" : "") << ")";
  }

  void add_export(dirfrag_t df) { 
    bounds.push_back(df); 
  }

  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(dirfrag, payload);
    encode(bounds, payload);
    encode(export_data, payload);
    encode(client_map, payload);
    encode(fast, payload);
    encode(basedir, payload);
  }
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(dirfrag, p);
    decode(bounds, p);
    decode(export_data, p);
    decode(client_map, p);
    if (header.version >= 2) {
      decode(fast, p);
      decode(basedir, p);
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
