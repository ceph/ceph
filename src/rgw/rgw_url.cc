// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <fmt/format.h>

#include <ostream>
#include <string>
#include <string_view>

#include <boost/algorithm/string/predicate.hpp>
#include <boost/container/small_vector.hpp>
#include <boost/url/parse.hpp>
#include <boost/url/url_view.hpp>

#include "rgw_url.h"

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

namespace {
int hex_digit(char c) {
  if (c >= '0' && c <= '9') {
    return c - '0';
  }
  if (c >= 'a' && c <= 'f') {
    return c - 'a' + 10;
  }
  if (c >= 'A' && c <= 'F') {
    return c - 'A' + 10;
  }
  return -1;
}

// pass query to append piece by piece, with the value of each sensitive
// parameter replaced by "****"
template <typename Append>
void redact_query_to(std::string_view query, Append&& append) {
  if (query.starts_with('?')) {
    append("?");
  }
  boost::container::small_vector<char, 32> name;
  bool first = true;
  for_each_query_param(query, [&append, &name, &first] (std::string_view param) {
    if (!first) {
      append("&");
    }
    first = false;
    // percent-decode the name as RGWHTTPArgs::parse() does before it splits
    // at the first '=', so an encoded '=' ends the name too. '+' decodes to a
    // space, which no sensitive name contains
    name.clear();
    auto value_pos = std::string_view::npos;
    for (std::size_t i = 0; i < param.size();) {
      char c = param[i];
      std::size_t len = 1;
      if (c == '%' && i + 2 < param.size() &&
          hex_digit(param[i + 1]) >= 0 && hex_digit(param[i + 2]) >= 0) {
        c = static_cast<char>(hex_digit(param[i + 1]) << 4 |
                              hex_digit(param[i + 2]));
        len = 3;
      }
      i += len;
      if (c == '=') {
        value_pos = i;
        break;
      }
      name.push_back(c);
    }
    if (value_pos < param.size() &&
        is_sensitive_query_param(std::string_view(name.data(), name.size()))) {
      append(param.substr(0, value_pos));
      append("****");
    } else {
      append(param);
    }
  });
}

// where req_info finds the query of a request target: at the first '?' of its
// path, which for an absolute-form target starts at the first '/' after the
// authority, as get_abs_path() in rgw_common.cc finds it
std::size_t query_pos(std::string_view target) {
  std::size_t path = 0;
  for (std::string_view scheme : {"http://", "https://", "ws://", "wss://"}) {
    if (target.starts_with(scheme)) {
      if (const auto slash = target.find('/', scheme.size());
          slash != std::string_view::npos) {
        path = slash;
      }
      break;
    }
  }
  return target.find('?', path);
}
} // anonymous namespace

bool is_sensitive_query_param(std::string_view name) {
  // secret-key: admin ops user, subuser and key requests
  // WebIdentityToken: sts AssumeRoleWithWebIdentity
  // x-amz-security-token: an sts session token, which carries the temporary
  //   secret key encrypted with rgw_sts_key
  // password: the rule RGWHTTPArgs::parse() already applied
  return boost::algorithm::iequals(name, "secret-key") ||
         boost::algorithm::iequals(name, "WebIdentityToken") ||
         boost::algorithm::iequals(name, "x-amz-security-token") ||
         boost::algorithm::icontains(name, "password");
}

std::string redact_query(std::string_view query) {
  std::string out;
  out.reserve(query.size());
  redact_query_to(query, [&out] (std::string_view s) { out.append(s); });
  return out;
}

std::string redact_canonical_headers(std::string_view headers) {
  std::string out;
  out.reserve(headers.size());
  for (;;) {
    const auto eol = headers.find('\n');
    const auto line = headers.substr(0, eol);
    const auto colon = line.find(':');
    if (colon != std::string_view::npos && colon + 1 < line.size() &&
        boost::algorithm::iequals(line.substr(0, colon), "x-amz-security-token")) {
      out.append(line.substr(0, colon + 1));
      out.append("****");
    } else {
      out.append(line);
    }
    if (eol == std::string_view::npos) {
      return out;
    }
    out.push_back('\n');
    headers.remove_prefix(eol + 1);
  }
}

std::ostream& operator<<(std::ostream& out, const redacted_target& t) {
  const auto pos = query_pos(t.target);
  if (pos == std::string_view::npos) {
    return out << t.target;
  }
  out << t.target.substr(0, pos + 1);
  redact_query_to(t.target.substr(pos + 1),
                  [&out] (std::string_view s) { out << s; });
  return out;
}
} // namespace rgw
