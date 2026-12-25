// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest_client.h"
#include "common/ceph_json.h"
#include "common/RefCountedObj.h"
#include "include/common_fwd.h"
#include "rgw_sal_fwd.h"

#include <atomic>
#include <memory>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/ip/address.hpp>

class RGWSI_Zone;

template<class T>
inline int parse_decode_json(T& t, bufferlist& bl)
{
  JSONParser p;
  if (!p.parse(bl)) {
    return -EINVAL;
  }

  try {
    decode_json_obj(t, &p);
  } catch (JSONDecoder::err& e) {
    return -EINVAL;
  }
  return 0;
}

struct rgw_http_param_pair {
  const char *key;
  const char *val;
};

// append a null-terminated rgw_http_param_pair list into a list of string pairs
inline void append_param_list(param_vec_t& params, const rgw_http_param_pair* pp)
{
  while (pp && pp->key) {
    std::string k = pp->key;
    std::string v = (pp->val ? pp->val : "");
    params.emplace_back(make_pair(std::move(k), std::move(v)));
    ++pp;
  }
}

// copy a null-terminated rgw_http_param_pair list into a list of std::string pairs
inline param_vec_t make_param_list(const rgw_http_param_pair* pp)
{
  param_vec_t params;
  append_param_list(params, pp);
  return params;
}

inline param_vec_t make_param_list(const std::map<std::string, std::string> *pp)
{
  param_vec_t params;
  if (!pp) {
    return params;
  }
  for (auto iter : *pp) {
    params.emplace_back(make_pair(iter.first, iter.second));
  }
  return params;
}

// Build a CURLOPT_CONNECT_TO entry "host:port:addr:port". libcurl requires
// IPv6 hosts and addresses to be enclosed in brackets.
std::string make_connect_to(const std::string& host, uint16_t port,
                            const boost::asio::ip::address& addr);

/**
 * ResolvedIP - Per-IP connection status tracking.
 *
 * Each resolved IP address has its own failure status. An IP is considered
 * "down" if last_failure is non-zero and less than rgw_rest_conn_ip_fail_timeout_secs old.
 * After the timeout, the IP becomes eligible for retry.
 */
struct ResolvedIP {
  std::string connect_to;  // Pre-computed "host:port:ip:port" for CURLOPT_CONNECT_TO
  mutable std::atomic<ceph::real_time> last_failure;

  ResolvedIP() : last_failure(ceph::real_clock::zero()) {}

  explicit ResolvedIP(std::string _connect_to)
    : connect_to(std::move(_connect_to)), last_failure(ceph::real_clock::zero()) {}

  // Move & assignment operations (required because std::atomic is not movable)
  ResolvedIP(ResolvedIP&& o) noexcept
    : connect_to(std::move(o.connect_to)), last_failure(o.last_failure.load()) {}

  ResolvedIP& operator=(ResolvedIP&& o) noexcept {
    connect_to = std::move(o.connect_to);
    last_failure.store(o.last_failure.load());
    return *this;
  }

  // Delete copy (std::atomic is not copyable)
  ResolvedIP(const ResolvedIP&) = delete;
  ResolvedIP& operator=(const ResolvedIP&) = delete;

  void mark_down() const { last_failure.store(ceph::real_clock::now()); }
  void mark_up() const { last_failure.store(ceph::real_clock::zero()); }
};

// A re-resolution publishes a new list instead of changing the one readers hold.
using ResolvedIPs = std::vector<ResolvedIP>;
using ResolvedIPsRef = std::shared_ptr<const ResolvedIPs>;

/**
 * ResolvedEndpoint - A zone endpoint URL with its resolved IP addresses.
 *
 * Tracks per-IP connection status. An endpoint is considered "down" only when
 * ALL of its IPs are marked as failed (within the retry timeout window).
 */
struct ResolvedEndpoint {
  std::string url;                // e.g., "https://s3.abc.com:8443"
  std::string scheme;             // e.g., "https"
  std::string host;               // e.g., "s3.abc.com"
  int port = -1;                  // e.g., 8443
  std::atomic<ResolvedIPsRef> resolved_ips;  // Per-IP connect_to strings with health status
  mutable std::atomic<size_t> ip_rr_index{0};    // round-robin index for IPs
  mutable std::atomic<ceph::real_time> last_failure_time; // most recent IP failure seen on this endpoint
  std::atomic<ceph::real_time> last_resolved;    // when the endpoint last resolved successfully
  // set while a refresh lookup runs; shared with that lookup's thread
  std::shared_ptr<std::atomic<bool>> lookup_running =
      std::make_shared<std::atomic<bool>>(false);

  ResolvedEndpoint()
    : resolved_ips(std::make_shared<ResolvedIPs>()),
      last_failure_time(ceph::real_clock::zero()),
      last_resolved(ceph::real_clock::zero()) {}

  // Custom move constructor (required because of atomics)
  ResolvedEndpoint(ResolvedEndpoint&& other) noexcept
    : url(std::move(other.url)),
      scheme(std::move(other.scheme)),
      host(std::move(other.host)),
      port(other.port),
      resolved_ips(other.resolved_ips.load()),
      ip_rr_index(other.ip_rr_index.load()),
      last_failure_time(other.last_failure_time.load()),
      last_resolved(other.last_resolved.load()),
      lookup_running(std::move(other.lookup_running))
  {}

  // Delete copy operations
  ResolvedEndpoint(const ResolvedEndpoint&) = delete;
  ResolvedEndpoint& operator=(const ResolvedEndpoint&) = delete;
};

// Mark connect_to (every IP if empty) down in 'seen' and in the endpoint's
// current list.
void mark_unconnectable(const ResolvedEndpoint& res_ep, const ResolvedIPsRef& seen,
                        const std::string& connect_to);

class RGWRESTConn
{
  CephContext *cct;
  std::atomic<int64_t> endpoint_rr_index = { 0 }; // Round-robin counter for resolved_endpoints
  std::atomic<bool> in_endpoint_fallback = { false }; // Set while no endpoint has a usable IP
  std::vector<ResolvedEndpoint> resolved_endpoints;
  RGWAccessKey key;
  std::string self_zone_group;
  std::string remote_id;
  std::optional<std::string> api_name;
  HostStyle host_style;

  void resolve_endpoints(void);

public:

  RGWRESTConn(CephContext *_cct,
              rgw::sal::Driver* driver,
              const std::string& _remote_id,
              const std::list<std::string>& endpoints,
              std::optional<std::string> _api_name,
              HostStyle _host_style = PathStyle);
  RGWRESTConn(CephContext *_cct,
	      const std::string& _remote_id,
	      const std::list<std::string>& endpoints,
	      RGWAccessKey _cred,
	      std::string _zone_group,
	      std::optional<std::string> _api_name,
	      HostStyle _host_style = PathStyle);

  // custom move needed for atomic
  RGWRESTConn(RGWRESTConn&& other);
  RGWRESTConn& operator=(RGWRESTConn&& other);
  virtual ~RGWRESTConn() = default;

  int get_endpoint(RGWEndpoint& endpoint);
  RGWEndpoint get_endpoint();
  // Re-resolve every endpoint; a failed lookup keeps the current IPs.
  // Must be awaited on a strand.
  boost::asio::awaitable<void> refresh();
  const std::vector<ResolvedEndpoint>& get_resolved_endpoints() const { return resolved_endpoints; }
  ResolvedEndpoint* find_resolved_endpoint(const std::string& url);
  void set_endpoint_unconnectable(const RGWEndpoint& endpoint);
  const std::string& get_self_zonegroup() {
    return self_zone_group;
  }
  const std::string& get_remote_id() {
    return remote_id;
  }
  RGWAccessKey& get_key() {
    return key;
  }

  std::optional<std::string> get_api_name() const {
    return api_name;
  }

  HostStyle get_host_style() {
    return host_style;
  }

  CephContext *get_ctx() {
    return cct;
  }
  size_t get_endpoint_count() const { return resolved_endpoints.size(); }

  virtual void populate_params(param_vec_t& params, const rgw_owner* uid, const std::string& zonegroup);

  /* sync request */
  auto forward(const DoutPrefixProvider *dpp, const rgw_owner& uid,
               const req_info& info, size_t max_response,
               bufferlist *inbl, bufferlist *outbl, optional_yield y)
    -> tl::expected<int, int>;

  /* sync request */
  auto forward_iam(const DoutPrefixProvider *dpp, const req_info& info,
                   size_t max_response, bufferlist *inbl,
                   bufferlist *outbl, optional_yield y)
    -> tl::expected<int, int>;

  /* async requests */
  int put_obj_send_init(const rgw_obj& obj, const rgw_http_param_pair *extra_params, RGWRESTStreamS3PutObj **req);
  int put_obj_async_init(const DoutPrefixProvider *dpp, const rgw_owner& uid, const rgw_obj& obj,
                         std::map<std::string, bufferlist>& attrs, RGWRESTStreamS3PutObj **req);
  int complete_request(const DoutPrefixProvider* dpp,
                       RGWRESTStreamS3PutObj *req, std::string& etag,
                       ceph::real_time *mtime, optional_yield y);

  /* pick an IP to 'connect-to' given the endpoint url */
  void populate_connect_to(RGWEndpoint& endpoint, ResolvedEndpoint& res_ep,
                           const ResolvedIPs& ips);

  struct get_obj_params {
    const rgw_owner *uid{nullptr};
    const rgw_user *perm_check_uid{nullptr};
    req_info *info{nullptr};
    const ceph::real_time *mod_ptr{nullptr};
    const ceph::real_time *unmod_ptr{nullptr};
    bool high_precision_time{true};

    std::string etag;

    uint32_t mod_zone_id{0};
    uint64_t mod_pg_ver{0};

    bool prepend_metadata{false};
    bool get_op{false};
    bool rgwx_stat{false};
    bool sync_manifest{false};
    bool sync_cloudtiered{false};

    bool skip_decrypt{true};
    RGWHTTPStreamRWRequest::ReceiveCB *cb{nullptr};

    bool range_is_set{false};
    uint64_t range_start{0};
    uint64_t range_end{0};
    rgw_zone_set_entry *dst_zone_trace{nullptr};
  };

  int get_obj(const DoutPrefixProvider *dpp, const rgw_obj& obj, const get_obj_params& params, bool send, RGWRESTStreamRWRequest **req);

  int get_obj(const DoutPrefixProvider *dpp, const rgw_owner* uid,
              const rgw_user* perm_check_uid,
              req_info *info /* optional */, const rgw_obj& obj,
              const ceph::real_time *mod_ptr, const ceph::real_time *unmod_ptr,
              uint32_t mod_zone_id, uint64_t mod_pg_ver,
              bool prepend_metadata, bool get_op, bool rgwx_stat, bool sync_manifest,
              bool skip_decrypt, rgw_zone_set_entry *dst_zone_trace, bool sync_cloudtiered,
              bool send, RGWHTTPStreamRWRequest::ReceiveCB *cb, RGWRESTStreamRWRequest **req);
  int complete_request(const DoutPrefixProvider* dpp,
                       RGWRESTStreamRWRequest *req,
                       std::string *etag,
                       ceph::real_time *mtime,
                       uint64_t *psize,
                       std::map<std::string, std::string> *pattrs,
                       std::map<std::string, std::string> *pheaders,
                       optional_yield y);

  int get_resource(const DoutPrefixProvider *dpp,
                   const std::string& resource,
		   param_vec_t *extra_params,
                   std::map<std::string, std::string>* extra_headers,
                   bufferlist& bl,
                   bufferlist *send_data,
                   RGWHTTPManager *mgr,
                   optional_yield y);

  int send_resource(const DoutPrefixProvider *dpp,
                   const std::string& method,
                   const std::string& resource,
		           rgw_http_param_pair *extra_params,
                   std::map<std::string, std::string>* extra_headers,
                   bufferlist& bl,
                   bufferlist *send_data,
                   RGWHTTPManager *mgr,
                   optional_yield y);

  template <class T>
  int get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, param_vec_t *params,
                        bufferlist *in_data, optional_yield y, T& t);
  template <class T>
  int get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, param_vec_t *params,
                        optional_yield y, T& t);
  template <class T>
  int get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, const rgw_http_param_pair *pp,
                        optional_yield y, T& t);

private:
  void populate_zonegroup(param_vec_t& params, const std::string& zonegroup) {
    if (!zonegroup.empty()) {
      params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "zonegroup", zonegroup));
    }
  }
  void populate_uid(param_vec_t& params, const rgw_owner* uid) {
    if (uid) {
      params.emplace_back(RGW_SYS_PARAM_PREFIX "uid", to_string(*uid));
    }
  }
};

class S3RESTConn : public RGWRESTConn {

public:

  S3RESTConn(CephContext *_cct, rgw::sal::Driver* driver, const std::string& _remote_id, const std::list<std::string>& endpoints, std::optional<std::string> _api_name, HostStyle _host_style = PathStyle) :
    RGWRESTConn(_cct, driver, _remote_id, endpoints, _api_name, _host_style) {}
  S3RESTConn(CephContext *_cct, const std::string& _remote_id, const std::list<std::string>& endpoints, RGWAccessKey _cred, std::string _zone_group, std::optional<std::string> _api_name, HostStyle _host_style = PathStyle):
    RGWRESTConn(_cct, _remote_id, endpoints, _cred, _zone_group, _api_name, _host_style) {}
  ~S3RESTConn() override = default;

  void populate_params(param_vec_t& params, const rgw_owner* uid,
                       const std::string& zonegroup) override {
    // do not populate any params in S3 REST Connection.
    return;
  }
};


template<class T>
int RGWRESTConn::get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, param_vec_t *params,
                                   bufferlist *in_data, optional_yield y, T& t)
{
  bufferlist bl;
  int ret = get_resource(dpp, resource, params, nullptr, bl, in_data, nullptr, y);
  if (ret < 0) {
    return ret;
  }

  ret = parse_decode_json(t, bl);
  if (ret < 0) {
    return ret;
  }

  return 0;
}

template<class T>
int RGWRESTConn::get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, param_vec_t *params,
                                   optional_yield y, T& t)
{
  return get_json_resource(dpp, resource, params, nullptr, y, t);
}

template<class T>
int RGWRESTConn::get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, const rgw_http_param_pair *pp,
                                   optional_yield y, T& t)
{
  param_vec_t params = make_param_list(pp);
  return get_json_resource(dpp, resource, &params, y, t);
}

class RGWStreamIntoBufferlist : public RGWHTTPStreamRWRequest::ReceiveCB {
  bufferlist& bl;
public:
  explicit RGWStreamIntoBufferlist(bufferlist& _bl) : bl(_bl) {}
  int handle_data(bufferlist& inbl, bool *pause) override {
    bl.claim_append(inbl);
    return inbl.length();
  }
};

class RGWRESTReadResource : public RefCountedObject, public RGWIOProvider {
  CephContext *cct;
  RGWRESTConn *conn;
  std::string resource;
  param_vec_t params;
  std::map<std::string, std::string> headers;
  bufferlist bl;
  RGWStreamIntoBufferlist cb;

  RGWHTTPManager *mgr;
  RGWRESTStreamReadRequest req;

  void init_common(param_vec_t *extra_headers);

public:
  RGWRESTReadResource(RGWRESTConn *_conn,
		      const std::string& _resource,
		      const rgw_http_param_pair *pp,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr);

  RGWRESTReadResource(RGWRESTConn *_conn,
		      const std::string& _resource,
		      param_vec_t& _params,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr);
  ~RGWRESTReadResource() = default;

  rgw_io_id get_io_id(int io_type) {
    return req.get_io_id(io_type);
  }

  void set_io_user_info(void *user_info) override {
    req.set_io_user_info(user_info);
  }

  void *get_io_user_info() override {
    return req.get_io_user_info();
  }

  template <class T>
  int decode_resource(T *dest);

  int read(const DoutPrefixProvider *dpp, optional_yield y);

  int aio_read(const DoutPrefixProvider *dpp);

  std::string to_str() {
    return req.to_str();
  }

  int get_http_status() {
    return req.get_http_status();
  }

  int wait(const DoutPrefixProvider* dpp, bufferlist *pbl, optional_yield y) {
    int ret = req.wait(dpp, y);
    if (ret < 0) {
      if (ret == -ERR_INTERNAL_ERROR) {
        conn->set_endpoint_unconnectable(req.get_endpoint());
      }
      return ret;
    }

    if (req.get_status() < 0) {
      return req.get_status();
    }
    *pbl = bl;
    return 0;
  }

  template <class T>
  int wait(const DoutPrefixProvider* dpp, T *dest, optional_yield y);

  template <class T>
  int fetch(const DoutPrefixProvider *dpp, T *dest, optional_yield y);
};


template <class T>
int RGWRESTReadResource::decode_resource(T *dest)
{
  int ret = req.get_status();
  if (ret < 0) {
    return ret;
  }
  ret = parse_decode_json(*dest, bl);
  if (ret < 0) {
    return ret;
  }
  return 0;
}

template <class T>
int RGWRESTReadResource::fetch(const DoutPrefixProvider *dpp, T *dest, optional_yield y)
{
  int ret = read(dpp, y);
  if (ret < 0) {
    return ret;
  }

  ret = decode_resource(dest);
  if (ret < 0) {
    return ret;
  }
  return 0;
}

template <class T>
int RGWRESTReadResource::wait(const DoutPrefixProvider* dpp, T *dest,
                              optional_yield y)
{
  int ret = req.wait(dpp, y);
  if (ret < 0) {
    if (ret == -ERR_INTERNAL_ERROR) {
      conn->set_endpoint_unconnectable(req.get_endpoint());
    }
    return ret;
  }

  ret = decode_resource(dest);
  if (ret < 0) {
    return ret;
  }
  return 0;
}

class RGWRESTSendResource : public RefCountedObject, public RGWIOProvider {
  CephContext *cct;
  RGWRESTConn *conn;
  std::string method;
  std::string resource;
  param_vec_t params;
  std::map<std::string, std::string> headers;
  bufferlist bl;
  RGWStreamIntoBufferlist cb;

  RGWHTTPManager *mgr;
  RGWRESTStreamRWRequest req;

  void init_common(param_vec_t *extra_headers);

public:
  RGWRESTSendResource(RGWRESTConn *_conn,
                      const std::string& _method,
		      const std::string& _resource,
		      const rgw_http_param_pair *pp,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr);

  RGWRESTSendResource(RGWRESTConn *_conn,
                      const std::string& _method,
		      const std::string& _resource,
		      param_vec_t& params,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr);

  ~RGWRESTSendResource() = default;

  rgw_io_id get_io_id(int io_type) {
    return req.get_io_id(io_type);
  }

  void set_io_user_info(void *user_info) override {
    req.set_io_user_info(user_info);
  }

  void *get_io_user_info() override {
    return req.get_io_user_info();
  }

  int send(const DoutPrefixProvider *dpp, bufferlist& bl, optional_yield y);

  int aio_send(const DoutPrefixProvider *dpp, bufferlist& bl);

  std::string to_str() {
    return req.to_str();
  }

  int get_http_status() {
    return req.get_http_status();
  }

  template <class E = int>
  int wait(const DoutPrefixProvider* dpp, bufferlist *pbl,
           optional_yield y, E *err_result = nullptr) {
    int ret = req.wait(dpp, y);
    *pbl = bl;

    if (ret == -ERR_INTERNAL_ERROR) {
      conn->set_endpoint_unconnectable(req.get_endpoint());
    }

    if (ret < 0 && err_result ) {
      ret = parse_decode_json(*err_result, bl);
    }

    return req.get_status();
  }

  template <class T, class E = int>
  int wait(const DoutPrefixProvider* dpp, T *dest,
           optional_yield y, E *err_result = nullptr);
};

template <class T, class E>
int RGWRESTSendResource::wait(const DoutPrefixProvider* dpp, T *dest,
                              optional_yield y, E *err_result)
{
  int ret = req.wait(dpp, y);
  if (ret == -ERR_INTERNAL_ERROR) {
    conn->set_endpoint_unconnectable(req.get_endpoint());
  }

  if (ret >= 0) {
    ret = req.get_status();
  }

  if (ret < 0 && err_result) {
    ret = parse_decode_json(*err_result, bl);
  }

  if (ret < 0) {
    return ret;
  }

  ret = parse_decode_json(*dest, bl);
  if (ret < 0) {
    return ret;
  }
  return 0;

}

class RGWRESTPostResource : public RGWRESTSendResource {
public:
  RGWRESTPostResource(RGWRESTConn *_conn,
		      const std::string& _resource,
		      const rgw_http_param_pair *pp,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "POST", _resource,
                                                                  pp, extra_headers, _mgr) {}

  RGWRESTPostResource(RGWRESTConn *_conn,
		      const std::string& _resource,
		      param_vec_t& params,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "POST", _resource,
                                                                  params, extra_headers, _mgr) {}

};

class RGWRESTPutResource : public RGWRESTSendResource {
public:
  RGWRESTPutResource(RGWRESTConn *_conn,
		     const std::string& _resource,
		     const rgw_http_param_pair *pp,
		     param_vec_t *extra_headers,
		     RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "PUT", _resource,
                                                                  pp, extra_headers, _mgr) {}

  RGWRESTPutResource(RGWRESTConn *_conn,
		     const std::string& _resource,
		     param_vec_t& params,
		     param_vec_t *extra_headers,
		     RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "PUT", _resource,
                                                                  params, extra_headers, _mgr) {}

};

class RGWRESTDeleteResource : public RGWRESTSendResource {
public:
  RGWRESTDeleteResource(RGWRESTConn *_conn,
		     const std::string& _resource,
		     const rgw_http_param_pair *pp,
		     param_vec_t *extra_headers,
		     RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "DELETE", _resource,
                                                                  pp, extra_headers, _mgr) {}

  RGWRESTDeleteResource(RGWRESTConn *_conn,
		     const std::string& _resource,
		     param_vec_t& params,
		     param_vec_t *extra_headers,
		     RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "DELETE", _resource,
                                                                  params, extra_headers, _mgr) {}

};
