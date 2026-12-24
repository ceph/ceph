// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_rest_conn.h"
#include "rgw_sal.h"
#include "common/Thread.h"
#include "include/scope_guard.h"
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <mutex>
#include <optional>

#include <boost/url.hpp>

#define dout_subsys ceph_subsys_rgw

using namespace std;

std::string make_connect_to(const std::string& host, uint16_t port,
                            const boost::asio::ip::address& addr)
{
  const std::string port_str = std::to_string(port);
  const std::string host_str = host.find(':') != std::string::npos ? "[" + host + "]" : host;
  const std::string addr_str = addr.is_v6() ? "[" + addr.to_string() + "]"
                                            : addr.to_string();
  return host_str + ":" + port_str + ":" + addr_str + ":" + port_str;
}

static const ResolvedIP* find_ip(const ResolvedIPs& ips, const std::string& connect_to)
{
  for (const auto& ip : ips) {
    if (ip.connect_to == connect_to) return &ip;
  }
  return nullptr;
}

static void carry_over_health(const ResolvedIPs& from, const ResolvedIPs& to)
{
  for (const auto& ip : to) {
    if (const ResolvedIP* was = find_ip(from, ip.connect_to); was) {
      const auto failed = was->last_failure.load();
      auto cur = ip.last_failure.load();
      while (failed > cur && !ip.last_failure.compare_exchange_weak(cur, failed)) {}
    }
  }
}

using IPAddresses = std::vector<boost::asio::ip::address>;

static bool is_ip_literal(const std::string& host)
{
  boost::system::error_code ec;
  boost::asio::ip::make_address(host, ec);
  return !ec;
}

static IPAddresses resolve_blocking(const std::string& host, boost::system::error_code& ec)
{
  boost::asio::io_context io_ctx;
  boost::asio::ip::tcp::resolver resolver(io_ctx);
  IPAddresses addrs;
  for (const auto& entry : resolver.resolve(host, "", ec)) {
    addrs.push_back(entry.endpoint().address());
  }
  return addrs;
}

// Runs getaddrinfo() on a detached thread so that neither the timeout nor a
// cancellation ever waits for it; a late result is dropped.
static boost::asio::awaitable<IPAddresses>
resolve_detached(const std::string& host, std::chrono::seconds timeout,
                 std::shared_ptr<std::atomic<bool>> running,
                 boost::system::error_code& ec)
{
  // the thread uses the executor only under the mutex, until the coroutine
  // abandons the lookup
  struct Lookup {
    std::mutex mutex;
    std::optional<boost::asio::any_io_executor> ex;
    std::weak_ptr<boost::asio::steady_timer> wake;
    bool done = false;
    boost::system::error_code ec;
    IPAddresses addrs;
  };
  auto lookup = std::make_shared<Lookup>();
  lookup->ex = co_await boost::asio::this_coro::executor;
  auto timer = std::make_shared<boost::asio::steady_timer>(*lookup->ex, timeout);
  lookup->wake = timer;
  running->store(true);
  try {
    make_named_thread("rgw_dns_lookup", [lookup, host, running] {
      try {
        boost::system::error_code ec;
        auto addrs = resolve_blocking(host, ec);
        running->store(false);
        std::lock_guard l{lookup->mutex};
        if (!lookup->ex) {
          return;  // abandoned
        }
        lookup->done = true;
        lookup->ec = ec;
        lookup->addrs = std::move(addrs);
        boost::asio::post(*lookup->ex, [wake = lookup->wake] {
          if (auto t = wake.lock(); t) {
            t->cancel();
          }
        });
        lookup->ex.reset();
      } catch (...) {
        running->store(false);  // the coroutine gives up at its timeout
      }
    }).detach();
  } catch (...) {
    running->store(false);
    throw;
  }
  // however this coroutine ends, even if its frame is just destroyed
  auto abandon = make_scope_guard([&lookup] {
    std::lock_guard l{lookup->mutex};
    lookup->ex.reset();
  });

  boost::system::error_code wait_ec;
  co_await timer->async_wait(
      boost::asio::redirect_error(boost::asio::use_awaitable, wait_ec));
  std::lock_guard l{lookup->mutex};
  if (lookup->done) {
    ec = lookup->ec;
    co_return std::move(lookup->addrs);
  }
  if (wait_ec == boost::asio::error::operation_aborted) {
    throw boost::system::system_error(wait_ec);  // cancelled
  }
  ec = boost::asio::error::timed_out;
  co_return IPAddresses{};
}

static bool store_resolved_ips(CephContext *cct, ResolvedEndpoint& res_ep,
                               const IPAddresses& addrs, bool log_changes)
{
  auto prev = res_ep.resolved_ips.load();
  auto ips = std::make_shared<ResolvedIPs>();
  ips->reserve(addrs.size());
  bool changed = false;
  for (const auto& addr : addrs) {
    const auto& ip = ips->emplace_back(make_connect_to(res_ep.host, res_ep.port, addr));
    if (!find_ip(*prev, ip.connect_to)) {
      changed = true;
      if (log_changes) {
        ldout(cct, 1) << "endpoint=" << res_ep.url << " added " << ip.connect_to << dendl;
      }
    }
    ldout(cct, 2) << "endpoint_url=" << res_ep.url << " resolved to ip=" << addr << dendl;
  }
  for (const auto& ip : *prev) {
    if (!find_ip(*ips, ip.connect_to)) {
      changed = true;
      ldout(cct, 1) << "endpoint=" << res_ep.url << " removed " << ip.connect_to << dendl;
    }
  }
  ldout(cct, 2) << "endpoint=" << res_ep.url << " resolved to "
                << ips->size() << " IP addresses" << dendl;
  if (!changed) {
    res_ep.last_resolved.store(ceph::real_clock::now());
    return false;
  }
  carry_over_health(*prev, *ips);
  res_ep.resolved_ips.store(ips);
  res_ep.last_resolved.store(ceph::real_clock::now());
  // again, for IPs marked on prev before the new list became visible
  carry_over_health(*prev, *ips);
  return true;
}

void RGWRESTConn::resolve_endpoints() {
  // TODO: resolve endpoints concurrently using async_resolve on a shared io_context.
  //       In practice zones have a single endpoint or at most a handful of individual
  //       RGW instances, and resolution runs once at process startup, so sequential
  //       cost is negligible. A natural time to address this would be when adding
  //       periodic DNS re-resolution.
  for (auto& res_ep : resolved_endpoints) {
    const std::string& ep_url = res_ep.url;
    // parse URL
    boost::system::result<boost::urls::url_view> r = boost::urls::parse_uri(ep_url);
    if (r.has_error()) {
      ldout(cct, 0) << "RGWRESTConn: invalid endpoint url=" << ep_url
                    << " err=" << r.error().message() << dendl;
      continue;
    }
    boost::urls::url_view u = r.value();

    // scheme
    std::string scheme = std::string(u.scheme());
    if (scheme.empty()) {
      scheme = "http";
    }
    res_ep.scheme = scheme;

    // host
    res_ep.host = std::string(u.host_address());
    if (res_ep.host.empty()) {
      ldout(cct, 0) << "RGWRESTConn: endpoint url=" << ep_url
                    << " has empty host" << dendl;
      continue;
    }

    // port
    if (u.has_port()) {
      try {
        res_ep.port = static_cast<uint16_t>(std::stoi(std::string(u.port())));
      } catch (...) {
        ldout(cct, 0) << "RGWRESTConn: invalid port in endpoint url=" << ep_url<< dendl;
        continue;
      }
    } else {
      res_ep.port = (scheme == "https" ? 443 : 80);
    }

    // resolve all IP addresses for the host
    boost::system::error_code ec;
    auto addrs = resolve_blocking(res_ep.host, ec);
    if (!ec && !addrs.empty()) {
      store_resolved_ips(cct, res_ep, addrs, false);
    } else {
      ldout(cct, 0) << "WARNING: RGWRESTConn no IP addresses found for endpoint=" << ep_url
                    << (ec ? " err=" + ec.message() : "") << dendl;
    }
  }
}

void mark_unconnectable(const ResolvedEndpoint& res_ep, const ResolvedIPsRef& seen,
                        const std::string& connect_to)
{
  // Without a connect_to hint, blame the endpoint as a whole
  auto mark_down = [&connect_to] (const ResolvedIPs& list) {
    for (const auto& ip : list) {
      if (connect_to.empty() || ip.connect_to == connect_to) {
        ip.mark_down();
      }
    }
  };
  mark_down(*seen);
  // a refresh may have published a new list after 'seen' was loaded
  if (auto cur = res_ep.resolved_ips.load(); cur != seen) {
    mark_down(*cur);
  }
}

boost::asio::awaitable<void> RGWRESTConn::refresh()
{
  if (!cct->_conf->rgw_rest_conn_connect_to_resolved_ips) {
    co_return;
  }
  // TODO: resolve with c-ares ares_getaddrinfo() to honor the record TTL
  //       instead of a fixed interval; getaddrinfo() does not report it.
  constexpr auto lookup_timeout = std::chrono::seconds(30);
  for (auto& res_ep : resolved_endpoints) {
    if (res_ep.port < 0) {
      continue;  // url was unparseable; port is the last field parsed
    }
    if (is_ip_literal(res_ep.host)) {
      continue;  // its address never changes
    }
    if (res_ep.lookup_running->load()) {
      ldout(cct, 1) << "WARNING: RGWRESTConn previous lookup for endpoint="
                    << res_ep.url << " still running, keeping previous IPs" << dendl;
      continue;
    }
    boost::system::error_code ec;
    auto addrs = co_await resolve_detached(res_ep.host, lookup_timeout,
                                           res_ep.lookup_running, ec);
    if (ec == boost::asio::error::timed_out) {
      ldout(cct, 1) << "WARNING: RGWRESTConn lookup for endpoint=" << res_ep.url
                    << " timed out, keeping previous IPs" << dendl;
      continue;
    }
    if (ec || addrs.empty()) {
      ldout(cct, 1) << "WARNING: RGWRESTConn failed to re-resolve endpoint="
                    << res_ep.url << (ec ? " err=" + ec.message() : "")
                    << ", keeping previous IPs" << dendl;
      continue;
    }
    if (store_resolved_ips(cct, res_ep, addrs, true)) {
      ldout(cct, 1) << "refreshed endpoint=" << res_ep.url << ": "
                    << addrs.size() << " IP addresses" << dendl;
    }
  }
}

RGWRESTConn::RGWRESTConn(CephContext *_cct, rgw::sal::Driver* driver,
                         const string& _remote_id,
                         const list<string>& remote_endpoints,
                         std::optional<string> _api_name,
                         HostStyle _host_style)
  : cct(_cct),
    remote_id(_remote_id),
    api_name(_api_name),
    host_style(_host_style)
{
  resolved_endpoints.reserve(remote_endpoints.size());
  for (const auto& ep_url : remote_endpoints) {
    ResolvedEndpoint res_ep;
    res_ep.url = ep_url;
    resolved_endpoints.push_back(std::move(res_ep));
  }
  resolve_endpoints();

  if (driver) {
    key = driver->get_zone()->get_system_key();
    self_zone_group = driver->get_zone()->get_zonegroup().get_id();
  }
}

RGWRESTConn::RGWRESTConn(CephContext *_cct,
                         const string& _remote_id,
                         const list<string>& remote_endpoints,
                         RGWAccessKey _cred,
                         std::string _zone_group,
                         std::optional<string> _api_name,
                         HostStyle _host_style)
  : cct(_cct),
    key(_cred),
    self_zone_group(_zone_group),
    remote_id(_remote_id),
    api_name(_api_name),
    host_style(_host_style)
{
  resolved_endpoints.reserve(remote_endpoints.size());
  for (const auto& ep_url : remote_endpoints) {
    ResolvedEndpoint res_ep;
    res_ep.url = ep_url;
    resolved_endpoints.push_back(std::move(res_ep));
  }
  resolve_endpoints();
}

RGWRESTConn::RGWRESTConn(RGWRESTConn&& other)
  : cct(other.cct),
    endpoint_rr_index(other.endpoint_rr_index.load()),
    in_endpoint_fallback(other.in_endpoint_fallback.load()),
    resolved_endpoints(std::move(other.resolved_endpoints)),
    key(std::move(other.key)),
    self_zone_group(std::move(other.self_zone_group)),
    remote_id(std::move(other.remote_id)),
    api_name(std::move(other.api_name)),
    host_style(other.host_style)
{
}

RGWRESTConn& RGWRESTConn::operator=(RGWRESTConn&& other)
{
  cct = other.cct;
  endpoint_rr_index = other.endpoint_rr_index.load();
  in_endpoint_fallback = other.in_endpoint_fallback.load();
  resolved_endpoints = std::move(other.resolved_endpoints);
  key = std::move(other.key);
  self_zone_group = std::move(other.self_zone_group);
  remote_id = std::move(other.remote_id);
  api_name = std::move(other.api_name);
  host_style = other.host_style;
  return *this;
}

ResolvedEndpoint* RGWRESTConn::find_resolved_endpoint(const std::string& url)
{
  for (auto& res_ep : resolved_endpoints) {
    if (res_ep.url == url) {
      return &res_ep;
    }
  }
  return nullptr;
}

void RGWRESTConn::populate_connect_to(RGWEndpoint& endpoint,
                                      ResolvedEndpoint& resolved_endpoint,
                                      const ResolvedIPs& ips)
{
  if (!cct->_conf->rgw_rest_conn_connect_to_resolved_ips) {
    return;
  }

  if (ips.empty()) {
    return;
  }

  const auto ip_fail_timeout = cct->_conf->rgw_rest_conn_ip_fail_timeout_secs;
  const size_t num_ips = ips.size();
  auto now = ceph::real_clock::now();

  // Round-robin through IPs, skipping any that are marked down
  for (size_t i = 0; i < num_ips; ++i) {
    size_t idx = resolved_endpoint.ip_rr_index++ % num_ips;
    const ResolvedIP& ip_status = ips[idx];

    const auto& last_fail = ip_status.last_failure.load();
    if (ceph::real_clock::is_zero(last_fail)) {
      endpoint.set_connect_to(ip_status.connect_to);  // IP is up
      return;
    }

    auto diff = ceph::to_seconds<double>(now - last_fail);
    if (diff >= ip_fail_timeout) {
      // Failure expired, mark IP as up and use it
      ip_status.mark_up();
      ldout(cct, 5) << "IP " << ip_status.connect_to << " failure expired, marking up" << dendl;
      endpoint.set_connect_to(ip_status.connect_to);
      return;
    }
  }

  // All IPs are down - do not populate connect_to; i.e.,
  // let libcurl handle it without connect_to hint.
  ldout(cct, 5) << "All IPs down for endpoint=" << resolved_endpoint.url
    << " - skip connect_to hint" << dendl;
}

int RGWRESTConn::get_endpoint(RGWEndpoint& endpoint)
{
  if (resolved_endpoints.empty()) {
    ldout(cct, 0) << "ERROR: endpoints not configured for upstream zone" << dendl;
    return -EINVAL;
  }

  const auto ip_fail_timeout = cct->_conf->rgw_rest_conn_ip_fail_timeout_secs;
  auto now = ceph::real_clock::now();

  // Helper to check if an endpoint has at least one available IP
  auto endpoint_has_available_ip = [&](ResolvedEndpoint& res_ep,
                                       const ResolvedIPs& ips) -> bool {
    // If no IP resolution, endpoint is available (will use DNS directly)
    if (ips.empty()) {
      return true;
    }

    // Fast path: if no recent failures at endpoint level, all IPs are available
    const auto& ep_last_fail = res_ep.last_failure_time.load();
    if (ceph::real_clock::is_zero(ep_last_fail) ||
        ceph::to_seconds<double>(now - ep_last_fail) >= ip_fail_timeout) {
      return true;
    }

    // Slow path: check individual IPs (only when there's a recent failure)
    for (const auto& ip_status : ips) {
      const auto& last_fail = ip_status.last_failure.load();
      if (ceph::real_clock::is_zero(last_fail)) {
        return true;  // This IP is up
      }
      auto diff = ceph::to_seconds<double>(now - last_fail);
      if (diff >= ip_fail_timeout) {
        return true;  // This IP's failure has expired
      }
    }
    return false;  // All IPs are down
  };

  size_t num = 0;
  size_t selected_idx = 0;
  ResolvedIPsRef ips;
  while (num < resolved_endpoints.size()) {
    int i = ++endpoint_rr_index;
    selected_idx = i % resolved_endpoints.size();

    ResolvedEndpoint& res_ep = resolved_endpoints[selected_idx];
    ips = res_ep.resolved_ips.load();

    if (endpoint_has_available_ip(res_ep, *ips)) {
      endpoint.set_url(res_ep.url);
      break;
    }

    ldout(cct, 5) << "endpoint url=" << res_ep.url << " all IPs down, trying next" << dendl;
    num++;
  }

  if (num == resolved_endpoints.size()) {
    // Every tracked IP is down. Return an endpoint without a connect_to hint rather than failing
    ResolvedEndpoint& res_ep = resolved_endpoints[selected_idx];
    endpoint.set_url(res_ep.url);
    if (!in_endpoint_fallback.exchange(true)) {
      ldout(cct, 1) << "no endpoint has a reachable IP for remote_id=" << remote_id
        << " (" << resolved_endpoints.size() << " endpoint(s)); returning endpoint "
        << "URLs without a connect_to hint so libcurl can resolve and connect "
        << "on its own" << dendl;
    }
    return 0;
  }

  if (in_endpoint_fallback.load() && in_endpoint_fallback.exchange(false)) {
    ldout(cct, 1) << "remote_id=" << remote_id << " has a reachable endpoint "
      << "again (" << endpoint.get_url() << "), no longer falling back" << dendl;
  }

  populate_connect_to(endpoint, resolved_endpoints[selected_idx], *ips);
  ldout(cct, 20) << "get_endpoint picked " << endpoint << dendl;

  return 0;
}

RGWEndpoint RGWRESTConn::get_endpoint()
{
  RGWEndpoint endpoint;
  get_endpoint(endpoint);
  return endpoint;
}

void RGWRESTConn::set_endpoint_unconnectable(const RGWEndpoint& endpoint)
{
  const string& endpoint_id = endpoint.get_endpoint_url_lookup_id();
  const string& connect_to = endpoint.get_connect_to();

  ResolvedEndpoint* res_ep = find_resolved_endpoint(endpoint_id);
  if (endpoint_id.empty() || !res_ep) {
    ldout(cct, 0) << "ERROR: endpoint is not valid or not found: "
      << endpoint << dendl;
    return;
  }

  auto ips = res_ep->resolved_ips.load();

  // If we have a connect_to string, only that IP failed. A refresh may have
  // dropped it since; then there is nothing to mark.
  if (!connect_to.empty() && !find_ip(*ips, connect_to)) {
    ldout(cct, 10) << "endpoint no longer resolves to " << connect_to << dendl;
    return;
  }

  // Update endpoint-level last_failure_time for fast-path optimization
  auto now = ceph::real_clock::now();
  res_ep->last_failure_time.store(now);

  mark_unconnectable(*res_ep, ips, connect_to);
  ldout(cct, 10) << "set unconnectable: "
                 << (connect_to.empty() ? endpoint.get_url() : connect_to) << dendl;
}

void RGWRESTConn::populate_params(param_vec_t& params, const rgw_owner* uid, const string& zonegroup)
{
  populate_uid(params, uid);
  populate_zonegroup(params, zonegroup);
}

auto RGWRESTConn::forward(const DoutPrefixProvider *dpp, const rgw_owner& uid,
                          const req_info& info, size_t max_response,
                          bufferlist *inbl, bufferlist *outbl, optional_yield y)
  -> tl::expected<int, int>
{
  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    RGWEndpoint endpoint;
    int ret = get_endpoint(endpoint);
    if (ret < 0) {
      return tl::unexpected(ret);
    }

    param_vec_t params;
    populate_params(params, &uid, self_zone_group);
    RGWRESTSimpleRequest req(cct, info.method, endpoint, NULL, &params, api_name);
    auto result = req.forward_request(dpp, key, info, max_response, inbl, outbl, y);
    if (result) {
      return result;
    } else if (result.error() != -ERR_SERVICE_UNAVAILABLE) {
      return result;
    }
    set_endpoint_unconnectable(endpoint);
    if (tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
      ldpp_dout(dpp, 20) << __func__  << "(): failed to forward request. retries=" << tries << dendl;
    }
  }
  return tl::unexpected(-EIO);
}

auto RGWRESTConn::forward_iam(const DoutPrefixProvider *dpp, const req_info& info,
                              size_t max_response, bufferlist *inbl,
                              bufferlist *outbl, optional_yield y)
  -> tl::expected<int, int>
{
  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    RGWEndpoint endpoint;
    int ret = get_endpoint(endpoint);
    if (ret < 0) {
      return tl::unexpected(ret);
    }

    param_vec_t params;
    std::string service = "iam";
    RGWRESTSimpleRequest req(cct, info.method, endpoint, NULL, &params, api_name);
    // coverity[uninit_use_in_call:SUPPRESS]
    auto result = req.forward_request(dpp, key, info, max_response, inbl, outbl, y, service);
    if (result) {
      return result;
    } else if (result.error() != -ERR_SERVICE_UNAVAILABLE) {
      return result;
    }
    set_endpoint_unconnectable(endpoint);
    if (tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
      ldpp_dout(dpp, 20) << __func__  << "(): failed to forward request. retries=" << tries << dendl;
    }
  }
  return tl::unexpected(-EIO);
}

int RGWRESTConn::put_obj_send_init(const rgw_obj& obj, const rgw_http_param_pair *extra_params, RGWRESTStreamS3PutObj **req)
{
  RGWEndpoint endpoint;
  int ret = get_endpoint(endpoint);
  if (ret < 0)
    return ret;

  param_vec_t params;
  populate_params(params, nullptr, self_zone_group);

  if (extra_params) {
    append_param_list(params, extra_params);
  }

  RGWRESTStreamS3PutObj *wr = new RGWRESTStreamS3PutObj(cct, "PUT", endpoint, NULL, &params, api_name, host_style);
  // coverity[uninit_use_in_call:SUPPRESS]
  wr->send_init(obj);
  *req = wr;
  return 0;
}

int RGWRESTConn::put_obj_async_init(const DoutPrefixProvider *dpp, const rgw_owner& uid, const rgw_obj& obj,
                                    map<string, bufferlist>& attrs,
                                    RGWRESTStreamS3PutObj **req)
{
  RGWEndpoint endpoint;
  int ret = get_endpoint(endpoint);
  if (ret < 0)
    return ret;

  param_vec_t params;
  populate_params(params, &uid, self_zone_group);
  RGWRESTStreamS3PutObj *wr = new RGWRESTStreamS3PutObj(cct, "PUT", endpoint, NULL, &params, api_name, host_style);
  // coverity[uninit_use_in_call:SUPPRESS]
  wr->put_obj_init(dpp, key, obj, attrs);
  *req = wr;
  return 0;
}

int RGWRESTConn::complete_request(const DoutPrefixProvider* dpp,
                                  RGWRESTStreamS3PutObj *req, string& etag,
                                  real_time *mtime, optional_yield y)
{
  int ret = req->complete_request(dpp, y, &etag, mtime);
  if (ret == -ERR_INTERNAL_ERROR) {
    ldout(cct, 5) << __func__ << ": complete_request() returned ret=" << ret << dendl;
    set_endpoint_unconnectable(req->get_endpoint());
  }

  delete req;

  return ret;
}

static void set_date_header(const real_time *t, map<string, string>& headers, bool high_precision_time, const string& header_name)
{
  if (!t) {
    return;
  }
  stringstream s;
  utime_t tm = utime_t(*t);
  if (high_precision_time) {
    tm.gmtime_nsec(s);
  } else {
    tm.gmtime(s);
  }
  headers[header_name] = s.str();
}

template <class T>
static void set_header(T val, map<string, string>& headers, const string& header_name)
{
  stringstream s;
  s << val;
  headers[header_name] = s.str();
}


int RGWRESTConn::get_obj(const DoutPrefixProvider *dpp, const rgw_owner *uid,
                         const rgw_user *perm_check_uid,
                         req_info *info /* optional */, const rgw_obj& obj,
                         const real_time *mod_ptr, const real_time *unmod_ptr,
                         uint32_t mod_zone_id, uint64_t mod_pg_ver,
                         bool prepend_metadata, bool get_op, bool rgwx_stat,
                         bool sync_manifest, bool skip_decrypt,
                         rgw_zone_set_entry *dst_zone_trace, bool sync_cloudtiered,
                         bool send, RGWHTTPStreamRWRequest::ReceiveCB *cb, RGWRESTStreamRWRequest **req)
{
  get_obj_params params;
  params.uid = uid;
  params.perm_check_uid = perm_check_uid;
  params.info = info;
  params.mod_ptr = mod_ptr;
  params.mod_pg_ver = mod_pg_ver;
  params.prepend_metadata = prepend_metadata;
  params.get_op = get_op;
  params.rgwx_stat = rgwx_stat;
  params.sync_manifest = sync_manifest;
  params.skip_decrypt = skip_decrypt;
  params.sync_cloudtiered = sync_cloudtiered;
  params.dst_zone_trace = dst_zone_trace;
  params.cb = cb;
  return get_obj(dpp, obj, params, send, req);
}

int RGWRESTConn::get_obj(const DoutPrefixProvider *dpp, const rgw_obj& obj, const get_obj_params& in_params, bool send, RGWRESTStreamRWRequest **req)
{
  RGWEndpoint endpoint;
  int ret = get_endpoint(endpoint);
  if (ret < 0)
    return ret;

  param_vec_t params;
  populate_params(params, in_params.uid, self_zone_group);
  if (in_params.perm_check_uid) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "perm-check-uid", to_string(*in_params.perm_check_uid)));
  }
  if (in_params.prepend_metadata) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "prepend-metadata", "true"));
  }
  if (in_params.rgwx_stat) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "stat", "true"));
  }
  if (in_params.sync_manifest) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "sync-manifest", ""));
  }
  if (in_params.sync_cloudtiered) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "sync-cloudtiered", ""));
  }
  if (in_params.skip_decrypt) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "skip-decrypt", ""));
  }
  if (in_params.dst_zone_trace) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "if-not-replicated-to", in_params.dst_zone_trace->to_str()));
  }
  if (!obj.key.instance.empty()) {
    params.push_back(param_pair_t("versionId", obj.key.instance));
  }
  if (in_params.get_op) {
    *req = new RGWRESTStreamReadRequest(cct, endpoint, in_params.cb, NULL, &params, api_name, host_style);
  } else {
    *req = new RGWRESTStreamHeadRequest(cct, endpoint, in_params.cb, NULL, &params, api_name);
  }
  map<string, string> extra_headers;
  if (in_params.info) {
    const auto& orig_map = in_params.info->env->get_map();

    /* add original headers that start with HTTP_X_AMZ_ */
    static constexpr char SEARCH_AMZ_PREFIX[] = "HTTP_X_AMZ_";
    for (auto iter= orig_map.lower_bound(SEARCH_AMZ_PREFIX); iter != orig_map.end(); ++iter) {
      const string& name = iter->first;
      if (name == "HTTP_X_AMZ_DATE") /* don't forward date from original request */
        continue;
      if (name.compare(0, strlen(SEARCH_AMZ_PREFIX), SEARCH_AMZ_PREFIX) != 0)
        break;
      extra_headers[iter->first] = iter->second;
    }
  }

  set_date_header(in_params.mod_ptr, extra_headers, in_params.high_precision_time, "HTTP_IF_MODIFIED_SINCE");
  set_date_header(in_params.unmod_ptr, extra_headers, in_params.high_precision_time, "HTTP_IF_UNMODIFIED_SINCE");
  if (!in_params.etag.empty()) {
    set_header(in_params.etag, extra_headers, "HTTP_IF_MATCH");
  }
  if (in_params.mod_zone_id != 0) {
    set_header(in_params.mod_zone_id, extra_headers, "HTTP_DEST_ZONE_SHORT_ID");
  }
  if (in_params.mod_pg_ver != 0) {
    set_header(in_params.mod_pg_ver, extra_headers, "HTTP_DEST_PG_VER");
  }
  if (in_params.range_is_set) {
    char buf[64];
    snprintf(buf, sizeof(buf), "bytes=%lld-%lld", (long long)in_params.range_start, (long long)in_params.range_end);
    set_header(buf, extra_headers, "RANGE");
  }

  // coverity[uninit_use_in_call:SUPPRESS]
  int r = (*req)->send_prepare(dpp, key, extra_headers, obj);
  if (r < 0) {
    goto done_err;
  }
  
  if (!send) {
    return 0;
  }

  r = (*req)->send(nullptr);
  if (r < 0) {
    goto done_err;
  }
  return 0;
done_err:
  delete *req;
  *req = nullptr;
  return r;
}

int RGWRESTConn::complete_request(const DoutPrefixProvider* dpp,
                                  RGWRESTStreamRWRequest *req,
                                  string *etag,
                                  real_time *mtime,
                                  uint64_t *psize,
                                  map<string, string> *pattrs,
                                  map<string, string> *pheaders,
                                  optional_yield y)
{
  int ret = req->complete_request(dpp, y, etag, mtime, psize, pattrs, pheaders);
  if (ret == -ERR_INTERNAL_ERROR) {
    ldout(cct, 5) << __func__ << ": complete_request() returned ret=" << ret << dendl;
    set_endpoint_unconnectable(req->get_endpoint());
  }
  delete req;

  return ret;
}

int RGWRESTConn::get_resource(const DoutPrefixProvider *dpp,
                     const string& resource,
		     param_vec_t *extra_params,
		     map<string, string> *extra_headers,
		     bufferlist& bl,
                     bufferlist *send_data,
		     RGWHTTPManager *mgr,
		     optional_yield y)
{
  int ret = 0;

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    RGWEndpoint endpoint;
    ret = get_endpoint(endpoint);
    if (ret < 0)
      return ret;

    param_vec_t params;

    if (extra_params) {
      params.insert(params.end(), extra_params->begin(), extra_params->end());
    }

    populate_params(params, nullptr, self_zone_group);

    RGWStreamIntoBufferlist cb(bl);

    RGWRESTStreamReadRequest req(cct, endpoint, &cb, NULL, &params, api_name, host_style);

    map<string, string> headers;
    if (extra_headers) {
      headers.insert(extra_headers->begin(), extra_headers->end());
    }

    ret = req.send_request(dpp, &key, headers, resource, mgr, send_data);
    if (ret < 0) {
      ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
      return ret;
    }

    ret = req.complete_request(dpp, y);
    if (ret == -ERR_INTERNAL_ERROR) {
      set_endpoint_unconnectable(endpoint);
      if (tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(dpp, 20) << __func__  << "(): failed to get resource. retries=" << tries << dendl;
        continue;
      }
    }
    if (ret < 0) {
      ldpp_dout(dpp, 5) << __func__ << ": complete_request() returned ret=" << ret << dendl;
    }
    break;
  }

  return ret;
}

int RGWRESTConn::send_resource(const DoutPrefixProvider *dpp, const std::string& method,
                        const std::string& resource, rgw_http_param_pair *extra_params,
		                std::map<std::string, std::string> *extra_headers, bufferlist& bl,
                        bufferlist *send_data, RGWHTTPManager *mgr, optional_yield y)
{
  int ret = 0;

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    RGWEndpoint endpoint;
    ret = get_endpoint(endpoint);
    if (ret < 0)
      return ret;

    param_vec_t params;

    if (extra_params) {
      params = make_param_list(extra_params);
    }

    populate_params(params, nullptr, self_zone_group);

    RGWStreamIntoBufferlist cb(bl);

    RGWRESTStreamSendRequest req(cct, method, endpoint, &cb, NULL, &params, api_name, host_style);

    std::map<std::string, std::string> headers;
    if (extra_headers) {
      headers.insert(extra_headers->begin(), extra_headers->end());
    }

    ret = req.send_request(dpp, &key, headers, resource, mgr, send_data);
    if (ret < 0) {
      ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
      return ret;
    }

    ret = req.complete_request(dpp, y);
    if (ret == -ERR_INTERNAL_ERROR) {
      set_endpoint_unconnectable(endpoint);
      if (tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(dpp, 20) << __func__  << "(): failed to send resource. retries=" << tries << dendl;
        continue;
      }
    }
    if (ret < 0) {
      ldpp_dout(dpp, 5) << __func__ << ": complete_request() resource=" << resource << " returned ret=" << ret << dendl;
    }
    break;
  }

  return ret;
}

RGWRESTReadResource::RGWRESTReadResource(RGWRESTConn *_conn,
                                         const string& _resource,
		                         const rgw_http_param_pair *pp,
					 param_vec_t *extra_headers,
                                         RGWHTTPManager *_mgr)
  : cct(_conn->get_ctx()), conn(_conn), resource(_resource),
    params(make_param_list(pp)), cb(bl), mgr(_mgr),
    req(cct, conn->get_endpoint(), &cb, NULL, NULL, _conn->get_api_name())
{
  init_common(extra_headers);
}

RGWRESTReadResource::RGWRESTReadResource(RGWRESTConn *_conn,
                                         const string& _resource,
					 param_vec_t& _params,
					 param_vec_t *extra_headers,
                                         RGWHTTPManager *_mgr)
  : cct(_conn->get_ctx()), conn(_conn), resource(_resource), params(_params),
    cb(bl), mgr(_mgr), req(cct, conn->get_endpoint(), &cb, NULL, NULL, _conn->get_api_name())
{
  init_common(extra_headers);
}

void RGWRESTReadResource::init_common(param_vec_t *extra_headers)
{
  conn->populate_params(params, nullptr, conn->get_self_zonegroup());

  if (extra_headers) {
    headers.insert(extra_headers->begin(), extra_headers->end());
  }

  req.set_params(&params);
}

int RGWRESTReadResource::read(const DoutPrefixProvider *dpp, optional_yield y)
{
  int ret = req.send_request(dpp, &conn->get_key(), headers, resource, mgr);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
    return ret;
  }

  ret = req.complete_request(dpp, y);
  if (ret == -ERR_INTERNAL_ERROR) {
    conn->set_endpoint_unconnectable(req.get_endpoint());
    ldpp_dout(dpp, 20) << __func__ << ": complete_request() returned ret=" << ret << dendl;
  }

  return ret;
}

int RGWRESTReadResource::aio_read(const DoutPrefixProvider *dpp)
{
  int ret = req.send_request(dpp, &conn->get_key(), headers, resource, mgr);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

RGWRESTSendResource::RGWRESTSendResource(RGWRESTConn *_conn,
                                         const string& _method,
                                         const string& _resource,
		                         const rgw_http_param_pair *pp,
					 param_vec_t *extra_headers,
                                         RGWHTTPManager *_mgr)
  : cct(_conn->get_ctx()), conn(_conn), method(_method), resource(_resource),
    params(make_param_list(pp)), cb(bl), mgr(_mgr),
    req(cct, method.c_str(), conn->get_endpoint(), &cb, NULL, NULL, _conn->get_api_name(), _conn->get_host_style())
{
  init_common(extra_headers);
}

RGWRESTSendResource::RGWRESTSendResource(RGWRESTConn *_conn,
                                         const string& _method,
                                         const string& _resource,
					 param_vec_t& params,
					 param_vec_t *extra_headers,
                                         RGWHTTPManager *_mgr)
  : cct(_conn->get_ctx()), conn(_conn), method(_method), resource(_resource), params(params),
    cb(bl), mgr(_mgr), req(cct, method.c_str(), conn->get_endpoint(), &cb, NULL, NULL, _conn->get_api_name(), _conn->get_host_style())
{
  init_common(extra_headers);
}

void RGWRESTSendResource::init_common(param_vec_t *extra_headers)
{
  conn->populate_params(params, nullptr, conn->get_self_zonegroup());

  if (extra_headers) {
    headers.insert(extra_headers->begin(), extra_headers->end());
  }

  req.set_params(&params);
}

int RGWRESTSendResource::send(const DoutPrefixProvider *dpp, bufferlist& outbl, optional_yield y)
{
  req.set_send_length(outbl.length());
  req.set_outbl(outbl);

  int ret = req.send_request(dpp, &conn->get_key(), headers, resource, mgr);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
    return ret;
  }

  ret = req.complete_request(dpp, y);
  if (ret == -ERR_INTERNAL_ERROR) {
    conn->set_endpoint_unconnectable(req.get_endpoint());
    ldpp_dout(dpp, 20) << __func__ << ": complete_request() returned ret=" << ret << dendl;
  }

  return ret;
}

int RGWRESTSendResource::aio_send(const DoutPrefixProvider *dpp, bufferlist& outbl)
{
  req.set_send_length(outbl.length());
  req.set_outbl(outbl);

  int ret = req.send_request(dpp, &conn->get_key(), headers, resource, mgr);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
    return ret;
  }

  return 0;
}
