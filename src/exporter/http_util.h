#pragma once

#include <string>
#include <string_view>

#include <boost/beast/http.hpp>

// Content encodings the exporter can use for HTTP responses.
enum class http_content_encoding {
  identity,
  gzip,
  zstd,
};

// Selects the best supported content encoding from an Accept-Encoding value.
// zstd is only selected when the client explicitly asks for it.
http_content_encoding http_negotiate_content_encoding(
    std::string_view accept_encoding);

// Compresses data into out as a gzip or zstd stream. Returns false on error.
bool gzip_compress(std::string_view data, std::string &out);
bool zstd_compress(std::string_view data, std::string &out);

// Compresses the body of response according to the Accept-Encoding header
// value and sets Content-Encoding and Vary. Returns true if the body was
// compressed.
bool compress_http_response(
    std::string_view accept_encoding,
    boost::beast::http::response<boost::beast::http::string_body> &response);
