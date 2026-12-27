// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <fmt/format.h>

#include <string>
#include <string_view>

#include <boost/algorithm/string/predicate.hpp>
#include <boost/url/parse.hpp>
#include <boost/url/url_view.hpp>

#include "common/split.h"
#include "rgw_string.h"

namespace rgw {

bool parse_url_authority(const std::string& url,
                         std::string& host,
                         std::string& user,
                         std::string& password) {
  auto r = boost::urls::parse_uri(url);
  if (!r) {
    return false;
  }
  const auto& v = r.value();
  if (v.has_port()) {
    // port() hands back a boost::core::string_view, whose conversion to
    // std::string_view is a template operator that fmt's formattable
    // check does not see through before fmt 11
    host = fmt::format("{}:{}", v.host(), std::string_view(v.port()));
  } else {
    host = std::string(v.host());
  }
  user = std::string(v.user());
  password = std::string(v.password());
  return true;
}

bool parse_url_userinfo(const std::string& url,
                        std::string& user,
                        std::string& password) {
  auto r = boost::urls::parse_uri(url);
  if (!r) {
    return false;
  }
  const auto& v = r.value();
  user = std::string(v.user());
  password = std::string(v.password());
  return true;
}
bool parse_url_host_port(const std::string& url,
                         std::string& host,
                         uint16_t& port,
                         uint16_t default_port) {
  auto r = boost::urls::parse_uri(url);
  if (!r) {
    return false;
  }
  const auto& v = r.value();
  if (v.host().empty()) {
    return false;
  }
  host = std::string(v.host_address());
  port = v.has_port() ? v.port_number() : default_port;
  return true;
}

// match a host[:port] or [ipv6][:port] against the patterns. anything else is
// refused, because the client libraries may read a different host out of it
static bool match_host(std::string_view host_port, const std::string& patterns)
{
  static constexpr std::string_view digits = "0123456789";
  static constexpr std::string_view ipv6_chars = "0123456789abcdefABCDEF:.";
  static constexpr std::string_view name_chars =
      "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._";

  std::string_view host, port;
  if (host_port.starts_with('[')) {
    const auto end = host_port.find(']');
    if (end == host_port.npos ||
        host_port.substr(1, end - 1).find_first_not_of(ipv6_chars) != host_port.npos) {
      return false;
    }
    host = host_port.substr(0, end + 1);
  } else {
    host = host_port.substr(0, host_port.find(':'));
    if (host.empty() || host.find_first_not_of(name_chars) != host.npos) {
      return false;
    }
  }
  port = host_port.substr(host.size());
  if (!port.empty() &&
      (port.size() < 2 || port[0] != ':' ||
       port.find_first_not_of(digits, 1) != port.npos)) {
    return false;
  }

  for (const auto pattern : ceph::split(patterns, ", ")) {
    if (pattern.starts_with('[')) {
      // match_wildcards() would read the brackets as a set of characters
      if (boost::iequals(pattern, host_port) || boost::iequals(pattern, host)) {
        return true;
      }
    } else if (match_wildcards(std::string{pattern}, std::string{host_port},
                               MATCH_CASE_INSENSITIVE) ||
               match_wildcards(std::string{pattern}, std::string{host},
                               MATCH_CASE_INSENSITIVE)) {
      return true;
    }
  }
  return false;
}

bool match_url_hosts(const std::string& url,
                     const std::string& brokers,
                     const std::string& patterns)
{
  std::string hosts, user, password;
  if (!parse_url_authority(url, hosts, user, password) || hosts.empty()) {
    return false;
  }
  if (url.starts_with("kafka:")) {
    // only kafka connects to the brokers
    hosts.append(",").append(brokers);
  }
  // the host of a kafka url may itself be a list
  for (const auto host : ceph::split(hosts, ", ")) {
    if (!match_host(host, patterns)) {
      return false;
    }
  }
  return true;
}
} // namespace rgw
