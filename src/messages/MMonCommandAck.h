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

#ifndef CEPH_MMONCOMMANDACK_H
#define CEPH_MMONCOMMANDACK_H

#include "common/cmdparse.h" // for cmdmap_from_json()
#include "include/errorcode32.h"
#include "messages/PaxosServiceMessage.h"
#include "include/container_ios.h"

#include <sstream>
#include <string>
#include <vector>

using ceph::common::cmdmap_from_json;
using ceph::common::cmd_getval;

class MMonCommandAck final : public PaxosServiceMessage {
public:
  std::vector<std::string> cmd;
  errorcode32_t r;
  std::string rs;

  MMonCommandAck() : PaxosServiceMessage{MSG_MON_COMMAND_ACK, 0} {}
  MMonCommandAck(const std::vector<std::string>& c, int _r, auto&& s, version_t v) :
    PaxosServiceMessage{MSG_MON_COMMAND_ACK, v},
    cmd(c), r(_r), rs(std::forward<decltype(s)>(s)) { }
private:
  ~MMonCommandAck() final {}

public:
  std::string_view get_type_name() const override { return "mon_command"; }
  void print(std::ostream& o) const override {
    cmdmap_t cmdmap;
    std::ostringstream ss;
    cmdmap_from_json(cmd, &cmdmap, ss);
    // the command is whatever the peer sent, and cmd_getval() throws on a
    // value of another type, so a malformed command must still print
    auto get_str = [&cmdmap](std::string_view k) {
      auto i = cmdmap.find(k);
      const std::string *s = i == cmdmap.end() ?
	nullptr : boost::get<std::string>(&i->second);
      return s ? *s : std::string{};
    };
    std::string prefix = get_str("prefix");
    // Some config values contain sensitive data, so don't log them
    o << "mon_command_ack(";
    if (prefix == "config set") {
      o << "[{prefix=" << prefix
        << ", name=" << get_str("name") << "}]"
        << "=" << r << " " << rs << " v" << version << ")";
    } else if (prefix == "config-key set") {
      o << "[{prefix=" << prefix << ", key=" << get_str("key") << "}]"
        << "=" << r << " " << rs << " v" << version << ")";
    } else {
      o << cmd;
    }
    o << "=" << r << " " << rs << " v" << version << ")";
  }
  
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    paxos_encode();
    encode(r, payload);
    encode(rs, payload);
    encode(cmd, payload);
  }
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    paxos_decode(p);
    decode(r, p);
    decode(rs, p);
    decode(cmd, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
