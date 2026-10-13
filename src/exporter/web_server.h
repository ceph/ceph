#pragma once

#include <string>

namespace boost::asio::ssl { class context; }

// Apply the TLS options, ciphers, ciphersuites and groups to ssl_ctx.
// Throws std::runtime_error on unknown options or on values rejected
// by OpenSSL.
void configure_ssl_context(boost::asio::ssl::context& ssl_ctx,
                           const std::string& options,
                           const std::string& ciphers,
                           const std::string& ciphersuites,
                           const std::string& groups);

void web_server_thread_entrypoint();
void stop_web_server();
