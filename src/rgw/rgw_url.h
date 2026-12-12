// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <iosfwd>
#include <string>
#include <string_view>
namespace rgw {
// parse a URL of the form: http|https|amqp|amqps|kafka://[user:password@]<host>[:port]
bool parse_url_authority(const std::string& url, std::string& host, std::string& user, std::string& password);
bool parse_url_userinfo(const std::string& url, std::string& user, std::string& password);
// parse the host and port of a URL of the form: scheme://[user:password@]<host>[:port][/path]
// an IPv6 host is returned without the enclosing brackets. port is set to
// default_port when the URL does not specify one
bool parse_url_host_port(const std::string& url, std::string& host, uint16_t& port, uint16_t default_port);

// call f with each undecoded parameter of a query string: one leading '?' is
// skipped, and the rest is split at every '&'. RGWHTTPArgs::parse() and
// redact_query() both split with this, so the log redaction sees the
// parameters a request is parsed into
template <typename F>
void for_each_query_param(std::string_view query, F&& f) {
  if (query.empty()) {
    return;
  }
  if (query.front() == '?') {
    query.remove_prefix(1);
  }
  for (;;) {
    const auto end = query.find('&');
    f(query.substr(0, end));
    if (end == std::string_view::npos) {
      return;
    }
    query.remove_prefix(end + 1);
  }
}

// true if the value of the query parameter with this url-decoded name is a
// credential, which must not be written to a log
bool is_sensitive_query_param(std::string_view name);
// return the query string with the value of each sensitive parameter replaced
// by "****"
std::string redact_query(std::string_view query);
// return SigV4 canonical headers ("name:value\n" lines) with the value of
// x-amz-security-token replaced by "****"
std::string redact_canonical_headers(std::string_view headers);

// prints a request target with its query redacted as by redact_query()
struct redacted_target {
  std::string_view target;
};
std::ostream& operator<<(std::ostream& out, const redacted_target& t);
}

