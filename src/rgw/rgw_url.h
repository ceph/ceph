// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <string>
namespace rgw {
// parse a URL of the form: http|https|amqp|amqps|kafka://[user:password@]<host>[:port]
bool parse_url_authority(const std::string& url, std::string& host, std::string& user, std::string& password);
bool parse_url_userinfo(const std::string& url, std::string& user, std::string& password);
// parse the host and port of a URL of the form: scheme://[user:password@]<host>[:port][/path]
// an IPv6 host is returned without the enclosing brackets. port is set to
// default_port when the URL does not specify one
bool parse_url_host_port(const std::string& url, std::string& host, uint16_t& port, uint16_t default_port);
// check the host of a URL, and each host[:port] in the comma-separated brokers,
// against a comma-separated list of host[:port] patterns
bool match_url_hosts(const std::string& url, const std::string& brokers, const std::string& patterns);
}

