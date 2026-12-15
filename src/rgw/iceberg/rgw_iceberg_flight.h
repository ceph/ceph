// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>
#include <string>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "rgw_iceberg_catalog.h"
#include "rgw_iceberg_ffi.h"
#include "rgw_stream_flusher.h"
#include "rgw_stream_manager.h"

namespace rgw::iceberg {

// Hosts the Rust Arrow Flight SQL gRPC server inside radosgw, bridging
// authentication (Bearer token + SigV4) and catalog RPCs to CatalogService.
class FlightServerHost {
public:
  FlightServerHost(CephContext* cct,
                   const DoutPrefixProvider* dpp,
                   CatalogService* catalog);
  ~FlightServerHost();

  FlightServerHost(const FlightServerHost&) = delete;
  FlightServerHost& operator=(const FlightServerHost&) = delete;

  int start(const std::string& bind_addr,
            const std::string& tls_cert_path,
            const std::string& tls_key_path,
            uint64_t txn_idle_timeout_secs);
  void stop();

  bool running() const { return server_ != nullptr; }
  StreamManager* stream_manager() const { return stream_mgr_.get(); }
  StreamFlusher* stream_flusher() const { return flusher_.get(); }

private:
  static int32_t cb_authenticate(void* user_data,
                                 const char* auth_header,
                                 const char* x_amz_date,
                                 const char* x_amz_security_token,
                                 const char* x_amz_content_sha256,
                                 const char* authority,
                                 const char* grpc_path,
                                 char** out_caller_json,
                                 char** out_err_msg);

  static int32_t cb_catalog_call(void* user_data,
                                 const char* caller_json,
                                 const char* action,
                                 const char* req_json,
                                 char** out_resp_json,
                                 char** out_err_msg);

  static void cb_free_string(char* s);

  static int32_t cb_stream_call(void* user_data,
                                const char* caller_json,
                                const char* action,
                                const char* req_json,
                                const uint8_t* req_bin,
                                size_t req_bin_len,
                                char** out_resp_json,
                                uint8_t** out_resp_bin,
                                size_t* out_resp_bin_len,
                                char** out_err_msg);

  static void cb_free_bytes(void* p);

  int32_t handle_authenticate(std::string_view auth_header,
                              std::string_view x_amz_date,
                              std::string_view x_amz_security_token,
                              std::string_view x_amz_content_sha256,
                              std::string_view authority,
                              std::string_view grpc_path,
                              std::string& out_caller_json,
                              std::string& out_err);

  int32_t handle_catalog_call(std::string_view caller_json,
                              std::string_view action,
                              std::string_view req_json,
                              std::string& out_resp_json,
                              std::string& out_err);

  int32_t handle_stream_call(std::string_view caller_json,
                             std::string_view action,
                             std::string_view req_json,
                             std::string_view req_bin,
                             std::string& out_resp_json,
                             std::string& out_resp_bin,
                             std::string& out_err);

  bool rebuild_caller_context(std::string_view caller_json,
                              CallerContext& out_ctx,
                              std::string& out_err);

  CephContext* cct_;
  const DoutPrefixProvider* dpp_;
  CatalogService* catalog_;
  std::unique_ptr<StreamManager> stream_mgr_;
  std::unique_ptr<StreamFlusher> flusher_;
  RgwIcebergFlightServer* server_ = nullptr;
};

} // namespace rgw::iceberg
