#include "http_util.h"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <limits>
#include <string>
#include <utility>
#include <zlib.h>
#include <zstd.h>

namespace {

std::string_view trim(std::string_view sv) {
  while (!sv.empty() && std::isspace(static_cast<unsigned char>(sv.front()))) {
    sv.remove_prefix(1);
  }
  while (!sv.empty() && std::isspace(static_cast<unsigned char>(sv.back()))) {
    sv.remove_suffix(1);
  }
  return sv;
}

bool ascii_iequals(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (std::tolower(static_cast<unsigned char>(a[i])) !=
        std::tolower(static_cast<unsigned char>(b[i]))) {
      return false;
    }
  }
  return true;
}

struct accept_encoding_weights {
  bool gzip_seen = false;
  double gzip_q = 0.0;
  bool zstd_seen = false;
  double zstd_q = 0.0;
  bool wildcard_seen = false;
  double wildcard_q = 0.0;
};

accept_encoding_weights parse_accept_encoding(std::string_view header) {
  accept_encoding_weights weights;

  while (!header.empty()) {
    size_t comma = header.find(',');
    std::string_view item = trim(header.substr(0, comma));
    if (comma == std::string_view::npos) {
      header = {};
    } else {
      header.remove_prefix(comma + 1);
    }
    if (item.empty()) {
      continue;
    }

    // A coding can be followed by parameters, e.g. "gzip;q=0.5".
    std::string_view coding = item;
    double q = 1.0;
    size_t semicolon = item.find(';');
    if (semicolon != std::string_view::npos) {
      coding = trim(item.substr(0, semicolon));
      std::string_view params = item.substr(semicolon + 1);
      while (!params.empty()) {
        size_t next = params.find(';');
        std::string_view param = trim(params.substr(0, next));
        params = next == std::string_view::npos ? std::string_view{}
                                               : params.substr(next + 1);
        size_t eq = param.find('=');
        if (eq == std::string_view::npos) {
          continue;
        }
        if (ascii_iequals(trim(param.substr(0, eq)), "q")) {
          std::string value(trim(param.substr(eq + 1)));
          char *end = nullptr;
          double parsed = std::strtod(value.c_str(), &end);
          if (end != value.c_str() && *end == '\0' && parsed >= 0.0 &&
              parsed <= 1.0) {
            q = parsed;
          }
        }
      }
    }
    coding = trim(coding);

    if (ascii_iequals(coding, "gzip") || ascii_iequals(coding, "x-gzip")) {
      weights.gzip_seen = true;
      weights.gzip_q = q;
    } else if (ascii_iequals(coding, "zstd")) {
      weights.zstd_seen = true;
      weights.zstd_q = q;
    } else if (coding == "*") {
      weights.wildcard_seen = true;
      weights.wildcard_q = q;
    }
  }

  return weights;
}

} // namespace

http_content_encoding http_negotiate_content_encoding(
    std::string_view accept_encoding) {
  accept_encoding_weights weights = parse_accept_encoding(accept_encoding);

  // A wildcard is satisfied by gzip, which every client understands. zstd is
  // only used when the client explicitly requests it.
  double gzip_q = weights.gzip_seen
                      ? weights.gzip_q
                      : (weights.wildcard_seen ? weights.wildcard_q : 0.0);
  double zstd_q = weights.zstd_seen ? weights.zstd_q : 0.0;

  // Prefer zstd on a tie: it is faster, and its ratio is usually better.
  if (zstd_q > 0.0 && zstd_q >= gzip_q) {
    return http_content_encoding::zstd;
  }
  if (gzip_q > 0.0) {
    return http_content_encoding::gzip;
  }
  return http_content_encoding::identity;
}

bool gzip_compress(std::string_view data, std::string &out) {
  z_stream zs{};
  // MAX_WBITS selects the zlib format; adding 16 selects the gzip wrapper.
  if (deflateInit2(&zs, Z_DEFAULT_COMPRESSION, Z_DEFLATED, MAX_WBITS + 16, 8,
                  Z_DEFAULT_STRATEGY) != Z_OK) {
    return false;
  }

  out.clear();
  const Bytef *in = reinterpret_cast<const Bytef *>(data.data());
  size_t remaining = data.size();
  char buffer[32768];
  int ret = Z_OK;
  while (ret != Z_STREAM_END) {
    // avail_in is a uInt, so feed the input in chunks if necessary.
    if (zs.avail_in == 0 && remaining > 0) {
      uInt chunk = static_cast<uInt>(
          std::min<size_t>(remaining, std::numeric_limits<uInt>::max()));
      zs.next_in = const_cast<Bytef *>(in);
      zs.avail_in = chunk;
      in += chunk;
      remaining -= chunk;
    }
    zs.next_out = reinterpret_cast<Bytef *>(buffer);
    zs.avail_out = sizeof(buffer);
    ret = deflate(&zs, remaining == 0 ? Z_FINISH : Z_NO_FLUSH);
    if (ret != Z_OK && ret != Z_STREAM_END) {
      deflateEnd(&zs);
      out.clear();
      return false;
    }
    out.append(buffer, sizeof(buffer) - zs.avail_out);
  }
  deflateEnd(&zs);
  return true;
}

bool zstd_compress(std::string_view data, std::string &out) {
  out.resize(ZSTD_compressBound(data.size()));
  // ZSTD_compress requires a valid source pointer even for empty input.
  static const char empty = '\0';
  const void *src = data.empty() ? &empty : data.data();
  size_t compressed = ZSTD_compress(out.data(), out.size(), src, data.size(),
                                   ZSTD_CLEVEL_DEFAULT);
  if (ZSTD_isError(compressed)) {
    out.clear();
    return false;
  }
  out.resize(compressed);
  return true;
}

bool compress_http_response(
    std::string_view accept_encoding,
    boost::beast::http::response<boost::beast::http::string_body> &response) {
  namespace http = boost::beast::http;

  if (response.body().empty()) {
    return false;
  }

  std::string compressed;
  const char *encoding = nullptr;
  switch (http_negotiate_content_encoding(accept_encoding)) {
  case http_content_encoding::gzip:
    if (gzip_compress(response.body(), compressed)) {
      encoding = "gzip";
    }
    break;
  case http_content_encoding::zstd:
    if (zstd_compress(response.body(), compressed)) {
      encoding = "zstd";
    }
    break;
  case http_content_encoding::identity:
    return false;
  }
  if (!encoding) {
    return false;
  }

  response.body() = std::move(compressed);
  response.set(http::field::content_encoding, encoding);
  response.set(http::field::vary, "Accept-Encoding");
  return true;
}
