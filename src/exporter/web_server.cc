#include "web_server.h"
#include "common/debug.h"
#include "common/hostname.h"
#include "global/global_init.h"
#include "global/global_context.h"
#include "exporter/DaemonMetricCollector.h"
#include "common/split.h"

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>   // SSL/TLS
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/version.hpp>
#include <boost/thread/thread.hpp>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_ceph_exporter

namespace beast = boost::beast;   // from <boost/beast.hpp>
namespace http = beast::http;     // from <boost/beast/http.hpp>
namespace net = boost::asio;      // from <boost/asio.hpp>
namespace ssl = boost::asio::ssl; // from <boost/asio/ssl.hpp>
using tcp = boost::asio::ip::tcp; // from <boost/asio/ip/tcp.hpp>

//common io context for the web servers
std::shared_ptr<net::io_context> global_ioc;

// Base class for common functionality
class web_connection {
public:
  virtual ~web_connection() = default;
  virtual void start() = 0; // Pure virtual function to start the connection

protected:
  beast::flat_buffer buffer_{8192};
  http::request<http::dynamic_body> request_;
  http::response<http::string_body> response_;
  net::steady_timer deadline_;

  web_connection(net::any_io_executor executor, std::chrono::seconds timeout)
      : deadline_(executor, timeout) {}

  // Common request processing logic
  void process_request() {
    response_.version(request_.version());
    response_.keep_alive(request_.keep_alive());

    switch (request_.method()) {
    case http::verb::get:
      response_.result(http::status::ok);
      create_response();
      break;

    default:
      response_.result(http::status::method_not_allowed);
      response_.set(http::field::content_type, "text/plain");
      std::string body("Invalid request-method '" + std::string(request_.method_string()) + "'\n");
      response_.body() = body;
      break;
    }
    write_response();
  }

  // Construct a response message based on the request target
  void create_response() {
    if (request_.target() == "/") {
        response_.result(http::status::moved_permanently);
        response_.set(http::field::location, "/metrics");
    } else if (request_.target() == "/metrics") {
      response_.set(http::field::content_type, "text/plain; charset=utf-8");
      DaemonMetricCollector &collector = collector_instance();
      std::string metrics = collector.get_metrics();
      response_.body() = metrics;
    } else {
      response_.result(http::status::method_not_allowed);
      response_.set(http::field::content_type, "text/plain");
      response_.body() = "File not found \n";
    }
  }

  // Asynchronously transmit the response message
  virtual void write_response() = 0;

  // Check whether we have spent enough time on this connection
  void check_deadline(std::shared_ptr<web_connection> self) {
    deadline_.async_wait([self](beast::error_code ec) {
      if (!ec) {
          self->close_connection(ec);
      }
    });
  }

  // Bad requests error mgmt (http req->https srv and https req ->http srv)
  void handle_bad_request(beast::error_code ec) {
    response_.version(request_.version());
    response_.keep_alive(request_.keep_alive());
    response_.result(http::status::method_not_allowed);
    response_.set(http::field::content_type, "text/plain");
    std::string body = "Ceph exporter.\nRequest Error: " + ec.message();
    response_.body() = body;

    write_response();
  }

  virtual void close_connection(beast::error_code& ec) = 0;
};

// Derived class for HTTP connections
class http_connection : public web_connection, public std::enable_shared_from_this<http_connection> {
public:
  explicit http_connection(tcp::socket socket)
      : web_connection(socket.get_executor(), std::chrono::seconds(60)), socket_(std::move(socket)) {}

  void start() override {
      read_request(shared_from_this());
      check_deadline(shared_from_this());
  }

private:
  tcp::socket socket_;

  void read_request(std::shared_ptr<http_connection> self) {
    http::async_read(socket_, buffer_, request_,
                        [self](beast::error_code ec, std::size_t bytes_transferred) {
                          boost::ignore_unused(bytes_transferred);
                          if (ec) {
                              dout(1) << "ERROR: " << ec.message() << dendl;
                              self->handle_bad_request(ec);
                              return;
                          }
                          self->process_request();
                        });
  }

  void write_response() override {
    auto self = shared_from_this();
    response_.prepare_payload();
    http::async_write(socket_, response_,
                      [self](beast::error_code ec, std::size_t) {
                        self->socket_.shutdown(tcp::socket::shutdown_send, ec);
                        self->deadline_.cancel();
                        if (ec) {
                            dout(1) << "ERROR: " << ec.message() << dendl;
                            return;
                        }
                      });
  }

  void close_connection(beast::error_code& ec) override {
      socket_.close(ec);
  }
};

// Derived class for HTTPS connections
class https_connection : public web_connection, public std::enable_shared_from_this<https_connection> {
public:
  explicit https_connection(ssl::stream<tcp::socket> socket)
    : web_connection(socket.get_executor(), std::chrono::seconds(60)), socket_(std::move(socket)) {}

  void start() override {
    auto self = shared_from_this();
    socket_.async_handshake(ssl::stream_base::server,
                            [self](beast::error_code ec) {
                              if (!ec) {
                                self->read_request(self);
                              } else {
                                dout(1) << "ERROR: SSL Handshake failed: " << ec.message() << dendl;
                                self->handle_bad_request(ec);
                              }
                            });
    check_deadline(self);
  }

private:
  ssl::stream<tcp::socket> socket_;

  void read_request(std::shared_ptr<https_connection> self) {
    http::async_read(socket_, buffer_, request_,
                      [self](beast::error_code ec, std::size_t bytes_transferred) {
                        boost::ignore_unused(bytes_transferred);
                        if (ec) {
                            dout(1) << "ERROR: " << ec.message() << dendl;
                            return;
                        }
                        self->process_request();
                      });
  }

  void write_response() override {
    auto self = shared_from_this();
    response_.prepare_payload();
    http::async_write(socket_, response_,
                      [self](beast::error_code ec, std::size_t) {
                        self->socket_.async_shutdown([self](beast::error_code ec) {
                          self->deadline_.cancel();
                          if (ec) {
                            dout(1) << "ERROR: " << ec.message() << dendl;
                          }
                        });
                      });
  }

  void close_connection(beast::error_code& ec) override {
      socket_.lowest_layer().close(ec);
  }

};

void http_server(tcp::acceptor &acceptor, tcp::socket &socket) {
  acceptor.async_accept(socket, [&](beast::error_code ec) {
    if (!ec) {
      std::make_shared<http_connection>(std::move(socket))->start();
    }
    http_server(acceptor, socket);
  });
}

void https_server(tcp::acceptor &acceptor, ssl::context &ssl_ctx) {
  acceptor.async_accept([&](beast::error_code ec, tcp::socket socket) {
    if (!ec) {
      std::make_shared<https_connection>(ssl::stream<tcp::socket>(std::move(socket), ssl_ctx))->start();
    }
    https_server(acceptor, ssl_ctx);
  });
}

void run_http_server(const std::string& exporter_addr, short unsigned int port) {
  tcp::acceptor acceptor{*global_ioc, {net::ip::make_address(exporter_addr), port}};
  tcp::socket socket{*global_ioc};

  http_server(acceptor, socket);

  dout(1) << "HTTP server running on " << exporter_addr << ":" << port << dendl;
  global_ioc->run();
}

void configure_ssl_context(ssl::context& ssl_ctx,
                           const std::string& options,
                           const std::string& ciphers,
                           const std::string& ciphersuites,
                           const std::string& groups) {
  // TLS protocol version / options. Uses the colon-separated options used by
  // the RGW Beast frontend (e.g. "no_sslv3:no_tlsv1:no_tlsv1_1").
  // If no protocol version option (no_sslv*/no_tlsv*) is given, only TLS 1.3
  // is allowed. TLS 1.2 is the lowest version that can be enabled.
  bool have_proto_option = false;
  if (!options.empty()) {
    for (auto option : ceph::split(options, ":")) {
      if (option.starts_with("no_sslv") || option.starts_with("no_tlsv")) {
        have_proto_option = true;
      }
      if (option == "default_workarounds") {
        ssl_ctx.set_options(ssl::context::default_workarounds);
      } else if (option == "no_compression") {
        ssl_ctx.set_options(ssl::context::no_compression);
      } else if (option == "no_sslv2") {
        ssl_ctx.set_options(ssl::context::no_sslv2);
      } else if (option == "no_sslv3") {
        ssl_ctx.set_options(ssl::context::no_sslv3);
      } else if (option == "no_tlsv1") {
        ssl_ctx.set_options(ssl::context::no_tlsv1);
      } else if (option == "no_tlsv1_1") {
        ssl_ctx.set_options(ssl::context::no_tlsv1_1);
      } else if (option == "no_tlsv1_2") {
        ssl_ctx.set_options(ssl::context::no_tlsv1_2);
      } else if (option == "single_dh_use") {
        ssl_ctx.set_options(ssl::context::single_dh_use);
      } else {
        throw std::runtime_error("unknown exporter_ssl_options value: " + std::string(option));
      }
    }
  }
  const int min_version = have_proto_option ? TLS1_2_VERSION : TLS1_3_VERSION;
  if (SSL_CTX_set_min_proto_version(ssl_ctx.native_handle(), min_version) != 1) {
    throw std::runtime_error("failed to set minimum TLS version for ceph-exporter");
  }

  if (!ciphers.empty()) {
    int r = SSL_CTX_set_cipher_list(ssl_ctx.native_handle(), ciphers.c_str());
    if (r == 0) {
      throw std::runtime_error("no cipher could be selected from exporter_ssl_ciphers: " + ciphers);
    }
  }

  if (!ciphersuites.empty()) {
    int r = SSL_CTX_set_ciphersuites(ssl_ctx.native_handle(), ciphersuites.c_str());
    if (r == 0) {
      throw std::runtime_error("no cipher could be selected from exporter_ssl_ciphersuites: " + ciphersuites);
    }
  }

  if (!groups.empty()) {
    int r = SSL_CTX_set1_groups_list(ssl_ctx.native_handle(), groups.c_str());
    if (r == 0) {
      throw std::runtime_error("openssl rejected exporter_tls_groups: " + groups);
    }
  }
}

void run_https_server(const std::string& exporter_addr, short unsigned int port, const std::string& cert_file, const std::string& key_file) {
  ssl::context ssl_ctx(ssl::context::tls_server);

  ssl_ctx.use_certificate_chain_file(cert_file);
  ssl_ctx.use_private_key_file(key_file, ssl::context::pem);

  configure_ssl_context(ssl_ctx,
                        g_conf().get_val<std::string>("exporter_ssl_options"),
                        g_conf().get_val<std::string>("exporter_ssl_ciphers"),
                        g_conf().get_val<std::string>("exporter_ssl_ciphersuites"),
                        g_conf().get_val<std::string>("exporter_tls_groups"));

  tcp::acceptor acceptor{*global_ioc, {net::ip::make_address(exporter_addr), port}};
  https_server(acceptor, ssl_ctx);

  dout(1) << "HTTPS server running on " << exporter_addr << ":" << port << dendl;
  global_ioc->run();
}

void stop_web_server() {
  if (global_ioc) {
    global_ioc->stop();
    dout(1) << "Ceph exporter web server stopped" << dendl;
  }
}

void web_server_thread_entrypoint() {
  try {
    std::string exporter_addr = g_conf().get_val<std::string>("exporter_addr");
    short unsigned int port = g_conf().get_val<int64_t>("exporter_http_port");
    std::string cert_file = g_conf().get_val<std::string>("exporter_cert_file");
    std::string key_file = g_conf().get_val<std::string>("exporter_key_file");

    // Initialize global_ioc
    global_ioc = std::make_shared<net::io_context>(1);

    if (cert_file.empty() && key_file.empty()) {
      run_http_server(exporter_addr, port);
    } else {
      try {
          run_https_server(exporter_addr, port, cert_file, key_file);
      } catch (const std::exception &e) {
          derr << "Failed to start HTTPS server: " << e.what() << dendl;
          exit(EXIT_FAILURE);
      }
    }
  } catch (std::exception const &e) {
      derr << "Error: " << e.what() << dendl;
      exit(EXIT_FAILURE);
  }
}
