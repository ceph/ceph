// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_CEPHXSERVICEHANDLER_H
#define CEPH_CEPHXSERVICEHANDLER_H

#include "auth/AuthServiceHandler.h"
#include "auth/Auth.h"

#include "common/ceph_mutex.h"

class KeyServer;
struct CephXAuthenticate;
struct CephXServiceTicketInfo;

// Ensures that service tickets are issued against the AUTH ticket only.
class AuthTicketKeyStore : public KeyStore {
public:
  explicit AuthTicketKeyStore(const KeyStore& backing) : backing(backing) {}

  bool get_secret(const EntityName&, CryptoKey&) const override {
    return false;
  }

  bool get_service_secret(uint32_t service_id, uint64_t secret_id,
                          CryptoKey& secret) const override {
    return service_id == CEPH_ENTITY_TYPE_AUTH &&
           backing.get_service_secret(service_id, secret_id, secret);
  }

private:
  const KeyStore& backing;
};

class CephxServiceHandler  : public AuthServiceHandler {
  KeyServer *key_server;
  uint64_t server_challenge = 0;

  ceph::shared_mutex lock = ceph::make_shared_mutex("CephxServiceHandler::lock");

public:
  CephxServiceHandler(CephContext *cct_, KeyServer *ks);
  ~CephxServiceHandler() override {}
  
  int handle_request(
    ceph::buffer::list::const_iterator& indata,
    size_t connection_secret_required_length,
    ceph::buffer::list *result_bl,
    AuthCapsInfo *caps,
    CryptoKey *session_key,
    std::string *connection_secret) override;

private:
  int do_start_session(bool is_new_global_id,
		       ceph::buffer::list *result_bl,
		       AuthCapsInfo *caps) override;

  int verify_old_ticket(const CephXAuthenticate& req,
			CephXServiceTicketInfo& old_ticket_info,
			bool& should_enc_ticket);
  void build_cephx_response_header(int request_type, int status,
				   ceph::buffer::list& bl);

  bool cipher_is_allowed(int type);
};

#endif
