// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MonClient.h"

#include <algorithm>
#include <random>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/util/log.hh>

#include "auth/AuthClientHandler.h"
#include "auth/RotatingKeyRing.h"

#include "common/Clock.h" // for ceph_clock_now()
#include "common/hostname.h"
#include "include/utime_fmt.h"

#include "crimson/auth/KeyRing.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/log.h"
#include "crimson/common/logclient.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Errors.h"
#include "crimson/net/Messenger.h"

#include "messages/MAuth.h"
#include "messages/MAuthReply.h"
#include "messages/MConfig.h"
#include "messages/MLogAck.h"
#include "messages/MMonCommand.h"
#include "messages/MMonCommandAck.h"
#include "messages/MMonGetMap.h"
#include "messages/MMonGetVersion.h"
#include "messages/MMonGetVersionReply.h"
#include "messages/MMonMap.h"
#include "messages/MMonSubscribe.h"
#include "messages/MMonSubscribeAck.h"

using std::string;
using std::tuple;
using std::vector;

namespace {
  seastar::logger& logger()
  {
    return crimson::get_logger(ceph_subsys_monc);
  }
}

namespace crimson::mon {

using crimson::common::local_conf;

/* Used by both Client and Connection. */
static int handle_auth_failure()
{
  int ecode =
    crimson::common::local_conf().get_val<int64_t>("auth_exit_on_failure");
  if (ecode >= 0) {
    logger().info("{}: exiting with {}", __func__, ecode);
    _exit(ecode);
  }
  return -EACCES;
}

class Connection : public seastar::enable_shared_from_this<Connection> {
public:
  Connection(const AuthRegistry& auth_registry,
             crimson::net::ConnectionRef conn,
             KeyRing* keyring);
  enum class auth_result_t {
    success = 0,
    failure,
    canceled
  };
  seastar::future<> handle_auth_reply(Ref<MAuthReply> m);
  // v2
  seastar::future<auth_result_t> authenticate_v2();
  auth::AuthClient::auth_request_t
  get_auth_request(const EntityName& name,
                   uint32_t want_keys);
  using secret_t = string;
  tuple<CryptoKey, secret_t, bufferlist>
  handle_auth_reply_more(const ceph::buffer::list& bl);
  int handle_auth_bad_method(uint32_t old_auth_method,
                             int result,
                             const std::vector<uint32_t>& allowed_methods,
                             const std::vector<uint32_t>& allowed_modes);
  tuple<CryptoKey, secret_t, int>
  handle_auth_done(uint64_t new_global_id,
                   const ceph::buffer::list& bl);
  void close();
  bool is_closed() const {
    return closed;
  }
  bool is_conn(const crimson::net::Connection& c) const;
  AuthAuthorizer* get_authorizer(entity_type_t peer) const;
  KeyStore& get_keys();
  void _wipe_secrets_and_tickets();
  seastar::future<> renew_tickets();
  seastar::future<> renew_rotating_keyring();

  crimson::net::ConnectionRef get_conn();
  // whether the mon accepted this connection's authentication
  bool is_authenticated() const {
    return authenticated;
  }

private:
  std::unique_ptr<AuthClientHandler> create_auth(crimson::auth::method_t,
                                                 uint64_t global_id,
                                                 const EntityName& name,
                                                 uint32_t want_keys);
  enum class request_t {
    rotating,
    general,
  };
  seastar::future<std::optional<auth_result_t>> do_auth_single(request_t);
  seastar::future<auth_result_t> do_auth(request_t);

private:
  bool closed = false;
  bool authenticated = false;
  seastar::shared_promise<Ref<MAuthReply>> auth_reply;
  // v2
  using clock_t = seastar::lowres_system_clock;
  crimson::auth::method_t auth_method = 0;
  std::optional<seastar::promise<auth_result_t>> auth_done;
  const AuthRegistry& auth_registry;
  crimson::net::ConnectionRef conn;
  std::unique_ptr<AuthClientHandler> auth;
  std::unique_ptr<RotatingKeyRing> rotating_keyring;
  uint64_t global_id = 0;
  clock_t::time_point last_rotating_renew_sent;
};

Connection::Connection(const AuthRegistry& auth_registry,
                       crimson::net::ConnectionRef conn,
                       KeyRing* keyring)
  : auth_registry{auth_registry},
    conn{conn},
    rotating_keyring{
      std::make_unique<RotatingKeyRing>(nullptr,
                                        CEPH_ENTITY_TYPE_OSD,
                                        keyring)}
{}

seastar::future<> Connection::handle_auth_reply(Ref<MAuthReply> m)
{
  logger().info("{}", __func__);
  ceph_assert(m);
  auth_reply.set_value(m);
  auth_reply = {};
  return seastar::now();
}

seastar::future<> Connection::renew_tickets()
{
  if (auth->need_tickets()) {
    logger().info("{}: retrieving new tickets", __func__);
    return do_auth(request_t::general).then([](const auth_result_t r) {
      if (r == auth_result_t::failure)  {
        logger().info("renew_tickets: ignoring failed auth reply");
      }
    });
  } else {
    logger().debug("{}: don't need new tickets", __func__);
    return seastar::now();
  }
}

void Connection::_wipe_secrets_and_tickets() {
  logger().info("{}: wiping rotating secrets and invalidating tickets", __func__);
  rotating_keyring->wipe();
  auth->invalidate_all_tickets();
  // renew_rotating_keyring() must not find that it is too early for that
  last_rotating_renew_sent = {};
}

seastar::future<> Connection::renew_rotating_keyring()
{
  auto&& conf = crimson::common::local_conf();
  auto const service_ticket_ttl = conf.get_val<double>("auth_service_ticket_ttl");
  auto ttl = std::chrono::seconds{static_cast<long>(service_ticket_ttl)};
  auto now = clock_t::now();
  auto cutoff = utime_t{now - std::min(std::chrono::seconds{30}, ttl / 4)};
  if (!rotating_keyring->need_new_secrets(cutoff)) {
    logger().debug("renew_rotating_keyring secrets are up-to-date "
                   "(they expire after {})", cutoff);
    return seastar::now();
  } else {
    logger().info("renew_rotating_keyring renewing rotating keys "
                  " (they expired before {})", cutoff);
  }
  if ((now > last_rotating_renew_sent) &&
      (now - last_rotating_renew_sent < std::chrono::seconds{1})) {
    logger().info("renew_rotating_keyring called too often (last: {})",
                  utime_t{last_rotating_renew_sent});
    return seastar::now();
  }
  last_rotating_renew_sent = now;
  return do_auth(request_t::rotating).then([](const auth_result_t r) {
    if (r == auth_result_t::failure)  {
      logger().info("renew_rotating_keyring: ignoring failed auth reply");
    }
  });
}

AuthAuthorizer* Connection::get_authorizer(entity_type_t peer) const
{
  if (auth) {
    return auth->build_authorizer(peer);
  } else {
    return nullptr;
  }
}

KeyStore& Connection::get_keys() {
  return *rotating_keyring;
}

std::unique_ptr<AuthClientHandler>
Connection::create_auth(crimson::auth::method_t protocol,
                        uint64_t global_id,
                        const EntityName& name,
                        uint32_t want_keys)
{
  static crimson::common::CephContext cct;
  std::unique_ptr<AuthClientHandler> auth;
  auth.reset(AuthClientHandler::create(&cct,
                                       protocol,
                                       rotating_keyring.get()));
  if (!auth) {
    logger().error("no handler for protocol {}", protocol);
    throw std::system_error(make_error_code(
      crimson::net::error::negotiation_failure));
  }
  auth->init(name);
  auth->set_want_keys(want_keys);
  auth->set_global_id(global_id);
  return auth;
}

seastar::future<std::optional<Connection::auth_result_t>>
Connection::do_auth_single(Connection::request_t what)
{
  if (!auth) {
    // the handshake of this connection did not go through
    // get_auth_request(), see Client::find_pending_conn()
    logger().error("do_auth_single: no auth handler on {}", *conn);
    return seastar::make_ready_future<std::optional<auth_result_t>>(
      auth_result_t::failure);
  }
  auto m = crimson::make_message<MAuth>();
  m->protocol = auth->get_protocol();
  auth->prepare_build_request();
  switch (what) {
  case request_t::rotating:
    auth->build_rotating_request(m->auth_payload);
    break;
  case request_t::general:
    if (int ret = auth->build_request(m->auth_payload); ret) {
      logger().error("missing/bad key for '{}'", local_conf()->name);
      throw std::system_error(make_error_code(
        crimson::net::error::negotiation_failure));
    }
    break;
  default:
    assert(0);
  }
  logger().info("sending {}", *m);
  return conn->send(std::move(m)).then([this] {
    logger().info("waiting");
    return auth_reply.get_shared_future();
  }).then([this, life_extender=shared_from_this()] (Ref<MAuthReply> m) {
    if (!m) {
      ceph_assert(closed);
      logger().info("do_auth_single: connection closed");
      return std::make_optional(auth_result_t::canceled);
    }
    logger().info("do_auth_single: {} returns {}: {}",
                  *conn, *m, (int)m->result);
    auto p = m->result_bl.cbegin();
    auto ret = auth->handle_response(m->result, p,
				     nullptr, nullptr);
    std::optional<Connection::auth_result_t> auth_result;
    switch (ret) {
    case -EAGAIN:
      auth_result = std::nullopt;
      break;
    case 0:
      auth_result = auth_result_t::success;
      break;
    default:
      auth_result = auth_result_t::failure;
      logger().error(
        "do_auth_single: got error {} on mon {}",
        ret, conn->get_peer_addr());
      break;
    }
    return auth_result;
  });
}

seastar::future<Connection::auth_result_t>
Connection::do_auth(Connection::request_t what) {
  return seastar::repeat_until_value(
    [this, life_extender=shared_from_this(), what]() {
    return do_auth_single(what);
  });
}

seastar::future<Connection::auth_result_t> Connection::authenticate_v2()
{
  return conn->send(crimson::make_message<MMonGetMap>()).then([this] {
    if (closed) {
      // close() came first and had no auth_done to cancel
      return seastar::make_ready_future<auth_result_t>(
        auth_result_t::canceled);
    }
    auth_done.emplace();
    return auth_done->get_future();
  });
}

auth::AuthClient::auth_request_t
Connection::get_auth_request(const EntityName& entity_name,
                             uint32_t want_keys)
{
  // choose method
  auth_method = [&] {
    std::vector<crimson::auth::method_t> methods;
    auth_registry.get_supported_methods(conn->get_peer_type(), &methods);
    if (methods.empty()) {
      logger().info("get_auth_request no methods is supported");
      throw crimson::auth::error("no methods is supported");
    }
    return methods.front();
  }();

  std::vector<uint32_t> modes;
  auth_registry.get_supported_modes(conn->get_peer_type(), auth_method,
                                    &modes);
  logger().info("method {} preferred_modes {}", auth_method, modes);
  if (modes.empty()) {
    throw crimson::auth::error("no modes is supported");
  }
  auth = create_auth(auth_method, global_id, entity_name, want_keys);

  using ceph::encode;
  bufferlist bl;
  // initial request includes some boilerplate...
  encode((char)AUTH_MODE_MON, bl);
  encode(entity_name, bl);
  encode(global_id, bl);
  // and (maybe) some method-specific initial payload
  auth->build_initial_request(&bl);
  return {auth_method, modes, bl};
}

tuple<CryptoKey, Connection::secret_t, bufferlist>
Connection::handle_auth_reply_more(const ceph::buffer::list& payload)
{
  CryptoKey session_key;
  secret_t connection_secret;
  bufferlist reply;
  if (!auth) {
    // see do_auth_single()
    throw crimson::auth::error("no auth handler on this connection");
  }
  auto p = payload.cbegin();
  int r = auth->handle_response(0, p, &session_key,	&connection_secret);
  if (r == -EAGAIN) {
    auth->prepare_build_request();
    auth->build_request(reply);
    logger().info(" responding with {} bytes", reply.length());
    return {session_key, connection_secret, reply};
  } else if (r < 0) {
    logger().error(" handle_response returned {}",  r);
    throw crimson::auth::error("unable to build auth");
  } else {
    logger().info("authenticated!");
    std::terminate();
  }
}

tuple<CryptoKey, Connection::secret_t, int>
Connection::handle_auth_done(uint64_t new_global_id,
                             const ceph::buffer::list& payload)
{
  if (!auth) {
    // see do_auth_single()
    logger().error("handle_auth_done: no auth handler on {}", *conn);
    if (auth_done) {
      auth_done->set_value(auth_result_t::failure);
      auth_done.reset();
    }
    return {CryptoKey{}, secret_t{}, -ENOENT};
  }
  global_id = new_global_id;
  auth->set_global_id(global_id);
  auto p = payload.begin();
  CryptoKey session_key;
  secret_t connection_secret;
  int r = auth->handle_response(0, p, &session_key, &connection_secret);
  authenticated = (r == 0);
  // The monitor was alive just now. The start of the attempt may be long ago,
  // and is_session_dead() would drop the new session at the first tick.
  conn->set_last_keepalive_ack(seastar::lowres_system_clock::now());
  if (auth_done) {
    auth_done->set_value(auth_result_t::success);
    auth_done.reset();
  }
  return {session_key, connection_secret, r};
}

int Connection::handle_auth_bad_method(uint32_t old_auth_method,
                                       int result,
                                       const std::vector<uint32_t>& allowed_methods,
                                       const std::vector<uint32_t>& allowed_modes)
{
  logger().info("old_auth_method {} result {} allowed_methods {}",
                old_auth_method, cpp_strerror(result), allowed_methods);
  std::vector<uint32_t> auth_supported;
  auth_registry.get_supported_methods(conn->get_peer_type(), &auth_supported);
  auto p = std::find(auth_supported.begin(), auth_supported.end(),
                     old_auth_method);
  assert(p != auth_supported.end());
  p = std::find_first_of(std::next(p), auth_supported.end(),
                         allowed_methods.begin(), allowed_methods.end());
  if (p == auth_supported.end()) {
    logger().error("server allowed_methods {} but i only support {}",
                   allowed_methods, auth_supported);
    // nobody waits any more if the messenger tried this connection again
    if (auth_done) {
      auth_done->set_exception(std::system_error(make_error_code(
        crimson::net::error::negotiation_failure)));
      // or close() would set it once more
      auth_done.reset();
    }
    return -EACCES;
  }
  auth_method = *p;
  logger().info("will try {} next", auth_method);
  return 0;
}

void Connection::close()
{
  logger().info("{}", __func__);
  auth_reply.set_value(Ref<MAuthReply>(nullptr));
  auth_reply = {};
  if (auth_done) {
    auth_done->set_value(auth_result_t::canceled);
    auth_done.reset();
  }
  if (conn && !std::exchange(closed, true)) {
    conn->mark_down();
  }
}

bool Connection::is_conn(const crimson::net::Connection& c) const
{
  ceph_assert(conn);
  return conn.get() == &c;
}

crimson::net::ConnectionRef Connection::get_conn() {
  return conn;
}

Client::mon_command_t::mon_command_t(MURef<MMonCommand> req)
  : req(std::move(req))
{}

Client::Client(crimson::net::Messenger& messenger,
               crimson::common::AuthHandler& auth_handler)
  // currently, crimson is OSD-only
  : want_keys{CEPH_ENTITY_TYPE_MON |
              CEPH_ENTITY_TYPE_OSD |
              CEPH_ENTITY_TYPE_MGR},
    timer{[this] { tick(); }},
    msgr{messenger},
    log_client{nullptr},
    auth_registry{&cct},
    auth_handler{auth_handler}
{}

Client::Client(Client&&) = default;
Client::~Client() = default;

seastar::future<> Client::start() {
  entity_name = crimson::common::local_conf()->name;
  auth_registry.refresh_config();
  sub.want("monmap", monmap.get_epoch() ? monmap.get_epoch() + 1 : 0, 0);
  sub.want("config", 0, 0);
  std::exception_ptr ep;
  try {
    co_await load_keyring();
    co_await monmap.build_initial(crimson::common::local_conf(), false);
    if (stopped) {
      // stop() was called while we loaded the keyring or the monmap
      co_return;
    }
    // TODO: register rotate-key and wipe-rotating-secrets
    //       asock commands
    first_session.emplace();
    auto opened = first_session->get_future();
    co_await authenticate();
    // authenticate() also returns when a tick replaced its hunt by another
    co_await std::move(opened);
  } catch (...) {
    ep = std::current_exception();
  }
  if (ep) {
    // A tick may have started a hunt in the background, which uses this
    // client: stop() waits for it. The caller may destroy us without
    // calling stop() when start() fails.
    co_await stop();
    std::rethrow_exception(ep);
  }
}

void Client::arm_timer()
{
  if (stopped) {
    return;
  }
  const auto& conf = local_conf();
  const std::chrono::duration<double> interval{
    active_con ?
    conf.get_val<double>("mon_client_ping_interval") :
    conf.get_val<double>("mon_client_hunt_interval") *
      hunt_interval_multiplier};
  timer.rearm(
    seastar::lowres_clock::now() +
    std::chrono::duration_cast<seastar::lowres_clock::duration>(interval));
}

void Client::back_off()
{
  hunt_interval_multiplier = std::min(
    local_conf().get_val<double>("mon_client_hunt_interval_max_multiple"),
    hunt_interval_multiplier *
    local_conf().get_val<double>("mon_client_hunt_interval_backoff"));
}

void Client::un_back_off()
{
  hunt_interval_multiplier = std::max(
    local_conf().get_val<double>("mon_client_hunt_interval_min_multiple"),
    hunt_interval_multiplier /
    local_conf().get_val<double>("mon_client_hunt_interval_backoff"));
}

seastar::future<> Client::load_keyring()
{
  if (!auth_registry.is_supported_method(msgr.get_mytype(), CEPH_AUTH_CEPHX)) {
    return seastar::now();
  } else {
    return crimson::auth::load_from_keyring(&keyring).then([](KeyRing* keyring) {
      return crimson::auth::load_from_keyfile(keyring);
    }).then([](KeyRing* keyring) {
      return crimson::auth::load_from_key(keyring);
    }).then([](KeyRing*) {
      return seastar::now();
    });
  }
}

seastar::future<> Client::_check_auth_tickets()
{
  if (!active_con) {
    // the next session gets its own
    return seastar::now();
  }
  return seastar::when_all_succeed(
    active_con->renew_tickets(),
    active_con->renew_rotating_keyring()).then_unpack([] {
      logger().info("_check_auth_tickets: renewed tickets");
  });
}

void Client::tick()
{
  gates.dispatch_in_background(__func__, *this, [this] {
    if (is_session_dead()) {
      return authenticate();
    } else if (active_con) {
      un_back_off();
      return seastar::when_all_succeed(wait_for_send_log(),
                                       active_con->get_conn()->send_keepalive(),
                                       _check_auth_tickets()).discard_result();
    } else {
      assert(is_hunting());
      logger().info("{} continuing the hunt", __func__);
      return authenticate();
    }
  });
  arm_timer();
}

bool Client::is_session_dead() const
{
  const auto timeout = std::chrono::duration<double>(
    local_conf().get_val<double>("mon_client_ping_timeout"));
  if (!active_con || timeout.count() <= 0) {
    return false;
  }
  // The answer has the time when the ping was sent. Until there is one, this
  // is the time when the authentication was done.
  const std::chrono::duration<double> silence =
    seastar::lowres_system_clock::now() -
    active_con->get_conn()->get_last_keepalive_ack();
  if (silence <= timeout) {
    return false;
  }
  logger().warn("no answer to a keepalive for {} seconds, reconnecting",
                silence.count());
  return true;
}

seastar::future<> Client::wait_for_send_log() {
  utime_t now = ceph_clock_now();
  if (now > last_send_log + cct._conf->mon_client_log_interval) {
    last_send_log = now;
    return send_log(log_flushing_t::NO_FLUSH);
  }
  return seastar::now();
}

seastar::future<> Client::send_log(log_flushing_t flush_flag) {
  if (log_client) {
    auto lm = log_client->get_mon_log_message(flush_flag);
    more_log_pending = log_client->are_pending();
    if (lm) {
      return send_message(std::move(lm));
    }
  }
  return seastar::now();
}

bool Client::is_hunting() const {
  return !active_con;
}

std::optional<seastar::future<>>
Client::ms_dispatch(crimson::net::ConnectionRef conn, MessageRef m)
{
  bool dispatched = true;
  gates.dispatch_in_background(__func__, *this, [this, conn, &m, &dispatched] {
    // we only care about these message types
    switch (m->get_type()) {
    case CEPH_MSG_MON_MAP:
      return handle_monmap(*conn, boost::static_pointer_cast<MMonMap>(m));
    case CEPH_MSG_AUTH_REPLY:
      return handle_auth_reply(
	*conn, boost::static_pointer_cast<MAuthReply>(m));
    case CEPH_MSG_MON_SUBSCRIBE_ACK:
      return handle_subscribe_ack(
	boost::static_pointer_cast<MMonSubscribeAck>(m));
    case CEPH_MSG_MON_GET_VERSION_REPLY:
      return handle_get_version_reply(
	boost::static_pointer_cast<MMonGetVersionReply>(m));
    case MSG_MON_COMMAND_ACK:
      return handle_mon_command_ack(
	boost::static_pointer_cast<MMonCommandAck>(m));
    case MSG_LOGACK:
      return handle_log_ack(
	boost::static_pointer_cast<MLogAck>(m));
    case MSG_CONFIG:
      return handle_config(
	boost::static_pointer_cast<MConfig>(m));
    default:
      dispatched = false;
      return seastar::now();
    }
  });
  return (dispatched ? std::make_optional(seastar::now()) : std::nullopt);
}

std::vector<seastar::shared_ptr<Connection>>::iterator
Client::find_pending_conn(const crimson::net::Connection& conn)
{
  // By the net connection, not by its peer address, as the classic
  // MonClient does with MonConnection::is_con(): a hunt can close a
  // connection to a monitor and open another one to the same address while
  // the first one still has an auth frame in flight, which must not reach
  // the second one.
  return std::find_if(pending_conns.begin(), pending_conns.end(),
                      [&conn](auto& mc) {
                        return mc->is_conn(conn);
                      });
}

void Client::ms_handle_reset(crimson::net::ConnectionRef conn, bool /* is_replace */)
{
  gates.dispatch_in_background(__func__, *this, [this, conn] {
    auto found = find_pending_conn(*conn);
    if (found != pending_conns.end()) {
      logger().warn("pending conn reset by {}", conn->get_peer_addr());
      (*found)->close();
      pending_conns.erase(found);
      return seastar::now();
    } else if (active_con && active_con->is_conn(*conn)) {
      logger().warn("active conn reset {}", conn->get_peer_addr());
      return reopen_session(-1).then([this](bool opened) {
        if (opened) {
          return on_session_opened();
        } else {
          return seastar::now();
        }
      });
    } else {
      return seastar::now();
    }
  });
}

std::vector<uint32_t>
Client::get_supported_auth_methods(int peer_type)
{
    std::vector<uint32_t> methods;
    auth_registry.get_supported_methods(peer_type, &methods, nullptr);
    return methods;
}

std::vector<uint32_t>
Client::get_supported_con_modes(int peer_type,
				uint32_t auth_method)
{
    std::vector<uint32_t> modes;
    auth_registry.get_supported_modes(peer_type, auth_method, &modes);
    return modes;
}

uint32_t Client::pick_con_mode(int peer_type,
                               uint32_t auth_method,
                               const std::vector<uint32_t>& preferred_modes)
{
  return auth_registry.pick_mode(peer_type, auth_method, preferred_modes);
}

AuthAuthorizeHandler* Client::get_auth_authorize_handler(int peer_type,
                                                         int auth_method)
{
  return auth_registry.get_handler(peer_type, auth_method);
}


int Client::handle_auth_request(crimson::net::Connection &conn,
                                AuthConnectionMeta &auth_meta,
                                bool more,
                                uint32_t auth_method,
                                const ceph::bufferlist& payload,
                                uint64_t *p_peer_global_id,
                                ceph::bufferlist *reply)
{
  if (payload.length() == 0) {
    return handle_auth_failure();
  }
  auth_meta.auth_mode = payload[0];
  if (auth_meta.auth_mode < AUTH_MODE_AUTHORIZER ||
      auth_meta.auth_mode > AUTH_MODE_AUTHORIZER_MAX) {
    return handle_auth_failure();
  }
  AuthAuthorizeHandler* ah = get_auth_authorize_handler(conn.get_peer_type(),
                                                        auth_method);
  if (!ah) {
    logger().error("no AuthAuthorizeHandler found for auth method: {}",
                   auth_method);
    return -EOPNOTSUPP;
  }
  auto authorizer_challenge = &auth_meta.authorizer_challenge;
  if (auth_meta.skip_authorizer_challenge) {
    logger().info("skipping challenge on {}", conn);
    authorizer_challenge = nullptr;
  }
  if (!keys_con) {
    logger().info("auth request before the first session");
    // let's instruct the client to come back later
    return -EBUSY;
  }
  bool was_challenge = (bool)auth_meta.authorizer_challenge;
  EntityName name;
  AuthCapsInfo caps_info;
  bool is_valid = ah->verify_authorizer(
    &cct,
    keys_con->get_keys(),
    payload,
    auth_meta.get_connection_secret_length(),
    reply,
    &name,
    p_peer_global_id,
    &caps_info,
    &auth_meta.session_key,
    &auth_meta.connection_secret,
    authorizer_challenge);
  if (is_valid) {
    auth_handler.handle_authentication(name, caps_info);
    return 1;
  }
  if (!more && !was_challenge && auth_meta.authorizer_challenge) {
    logger().info("added challenge on {}", conn);
    return 0;
  } else {
    logger().info("bad authorizer on {}", conn);
    return handle_auth_failure();
  }
}

auth::AuthClient::auth_request_t
Client::get_auth_request(crimson::net::Connection &conn,
                         AuthConnectionMeta &auth_meta)
{
  logger().info("get_auth_request(conn={}, auth_method={})",
                conn, auth_meta.auth_method);
  // connection to mon?
  if (conn.get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    auto found = find_pending_conn(conn);
    if (found == pending_conns.end()) {
      throw crimson::auth::error{"unknown connection"};
    }
    return (*found)->get_auth_request(entity_name, want_keys);
  } else {
    // generate authorizer, with the auth handler of the latest mon session
    // that authenticated: between mon sessions (hunting), that of the last
    // one, as the classic MonClient does with its `auth` member.
    if (!auth_con) {
      logger().error("get_auth_request: no mon session has authenticated,"
                     " cannot build an authorizer for {}", conn);
      throw crimson::auth::error("no auth available");
    }
    if (!active_con) {
      logger().info("get_auth_request: no mon session, building the"
                    " authorizer for {} from the last session", conn);
    }
    auto authorizer = auth_con->get_authorizer(conn.get_peer_type());
    if (!authorizer) {
      logger().error("failed to build_authorizer for type {}",
                     ceph_entity_type_name(conn.get_peer_type()));
      throw crimson::auth::error("unable to build auth");
    }
    auth_meta.authorizer.reset(authorizer);
    auth_meta.auth_method = authorizer->protocol;
    vector<uint32_t> modes;
    auth_registry.get_supported_modes(conn.get_peer_type(),
                                      auth_meta.auth_method,
                                      &modes);
    return {authorizer->protocol, modes, authorizer->bl};
  }
}

ceph::bufferlist Client::handle_auth_reply_more(crimson::net::Connection &conn,
                                                AuthConnectionMeta &auth_meta,
                                                const bufferlist& bl)
{
  if (conn.get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    auto found = find_pending_conn(conn);
    if (found == pending_conns.end()) {
      throw crimson::auth::error{"unknown connection"};
    }
    bufferlist reply;
    tie(auth_meta.session_key, auth_meta.connection_secret, reply) =
      (*found)->handle_auth_reply_more(bl);
    return reply;
  } else {
    // authorizer challenges
    // the authorizer holds what the challenge needs: it does not depend on
    // the mon session
    if (!auth_meta.authorizer) {
      logger().error("handle_auth_reply_more: no authorizer for {}", conn);
      throw crimson::auth::error("no auth available");
    }
    auth_meta.authorizer->add_challenge(&cct, bl);
    return auth_meta.authorizer->bl;
  }
}

int Client::handle_auth_done(crimson::net::Connection &conn,
                             AuthConnectionMeta &auth_meta,
                             uint64_t global_id,
                             uint32_t /*con_mode*/,
                             const bufferlist& bl)
{
  if (conn.get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    auto found = find_pending_conn(conn);
    if (found == pending_conns.end()) {
      return -ENOENT;
    }
    int r = 0;
    tie(auth_meta.session_key, auth_meta.connection_secret, r) =
      (*found)->handle_auth_done(global_id, bl);
    return r;
  } else {
    // verify authorizer reply
    auto p = bl.begin();
    if (!auth_meta.authorizer->verify_reply(p, &auth_meta.connection_secret)) {
      logger().error("failed verifying authorizer reply");
      return handle_auth_failure();
    }
    auth_meta.session_key = auth_meta.authorizer->session_key;
    return 0;
  }
}

 // Handle server's indication that the previous auth attempt failed
int Client::handle_auth_bad_method(crimson::net::Connection &conn,
                                   AuthConnectionMeta &auth_meta,
                                   uint32_t old_auth_method,
                                   int result,
                                   const std::vector<uint32_t>& allowed_methods,
                                   const std::vector<uint32_t>& allowed_modes)
{
  if (conn.get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    auto found = find_pending_conn(conn);
    if (found != pending_conns.end()) {
      return (*found)->handle_auth_bad_method(
	old_auth_method, result,
	allowed_methods, allowed_modes);
    } else {
      return -ENOENT;
    }
  } else {
    // huh...
    logger().info("hmm, they didn't like {} result {}",
                  old_auth_method, cpp_strerror(result));
    return handle_auth_failure();
  }
}

seastar::future<> Client::handle_monmap(crimson::net::Connection &conn,
                                        Ref<MMonMap> m)
{
  const auto old_auth_epoch = monmap.auth_epoch;
  const auto old_epoch = monmap.get_epoch();

  monmap.decode(m->monmapbl);
  if (monmap.get_epoch() != old_epoch) {
    tried.clear();
  }
  const auto peer_addr = conn.get_peer_addr();
  auto cur_mon = monmap.get_name(peer_addr);
  logger().info("got monmap {}, mon.{}, is now rank {}",
                 monmap.epoch, cur_mon, monmap.get_rank(cur_mon));
  sub.got("monmap", monmap.get_epoch());

  if (monmap.get_addr_name(peer_addr, cur_mon) == false) {
    logger().warn("mon.{} went away", cur_mon);
    bool opened = co_await reopen_session(-1);
    if (opened) {
      co_await on_session_opened();
    }
  }

  if (old_auth_epoch < monmap.auth_epoch) {
    logger().warn("mon.{} auth epoch has changed: "
                  "invalidating tickets and rotating secrets", cur_mon);
    co_await _wipe_secrets_and_tickets();
  }

  // TODO: we can probably renew tickets only if the session was reopened
  if (active_con) {
    logger().info("handle_monmap: renewing tickets");
    co_await _check_auth_tickets();
  }
}

seastar::future<> Client::handle_auth_reply(crimson::net::Connection &conn,
                                            Ref<MAuthReply> m)
{
  logger().info("handle_auth_reply {} returns {}: {}",
                conn, *m, (int)m->result);
  auto found = find_pending_conn(conn);
  if (found != pending_conns.end()) {
    return (*found)->handle_auth_reply(m);
  } else if (active_con && active_con->is_conn(conn)) {
    return active_con->handle_auth_reply(m).then([this] {
      return _check_auth_tickets();
    });
  } else {
    logger().error("unknown auth reply from {}", conn.get_peer_addr());
    return seastar::now();
  }
}

seastar::future<> Client::handle_subscribe_ack(Ref<MMonSubscribeAck> m)
{
  sub.acked(m->interval);
  return seastar::now();
}

Client::get_version_t Client::get_version(const std::string& map)
{
  if (stopped) {
    return seastar::make_exception_future<std::tuple<version_t, version_t>>(
      crimson::common::system_shutdown_exception());
  }
  auto tid = ++last_version_req_id;
  auto& req = version_reqs[tid];
  req.what = map;
  auto result = req.result.get_future();
  // with no session yet, on_session_opened() sends it
  if (active_con && ready_to_send) {
    send_version_req(tid, map);
  }
  return result;
}

void Client::send_version_req(ceph_tid_t tid, const std::string& what)
{
  auto m = crimson::make_message<MMonGetVersion>();
  m->handle = tid;
  m->what = what;
  // as on_session_opened() does for the other messages: a message lost with
  // the session is not an error here
  std::ignore = active_con->get_conn()->send(std::move(m));
}

seastar::future<>
Client::handle_get_version_reply(Ref<MMonGetVersionReply> m)
{
  if (auto found = version_reqs.find(m->handle);
      found != version_reqs.end()) {
    auto& result = found->second.result;
    logger().trace("{}: {} returns {}",
                 __func__, m->handle, m->version);
    result.set_value(std::make_tuple(m->version, m->oldest_version));
    version_reqs.erase(found);
  } else {
    logger().warn("{}: version request with handle {} not found",
                __func__, m->handle);
  }
  return seastar::now();
}

seastar::future<> Client::handle_mon_command_ack(Ref<MMonCommandAck> m)
{
  const auto tid = m->get_tid();
  if (auto found = std::find_if(mon_commands.begin(),
                                mon_commands.end(),
                                [tid](auto& cmd) {
                                  return cmd.req->get_tid() == tid;
                                });
      found != mon_commands.end()) {
    auto& command = *found;
    logger().trace("{} {}", __func__, tid);
    command.result.set_value(std::make_tuple(m->r, m->rs, std::move(m->get_data())));
    mon_commands.erase(found);
  } else {
    logger().warn("{} {} not found", __func__, tid);
  }
  return seastar::now();
}

seastar::future<> Client::handle_log_ack(Ref<MLogAck> m)
{
  if (log_client) {
    return log_client->handle_log_ack(m).then([this] {
      if (more_log_pending) {
        return send_log(log_flushing_t::NO_FLUSH);
      } else {
        return seastar::now();
      }
    });
  }
  return seastar::now();
}

seastar::future<> Client::handle_config(Ref<MConfig> m)
{
  return crimson::common::local_conf().set_mon_vals(m->config).then([this] {
    got_config = true;
    if (config_updated) {
      config_updated->set_value();
      config_updated.reset();
    }
  });
}

static entity_addr_t choose_client_addr(
  const entity_addrvec_t& my_addrs,
  const entity_addrvec_t& client_addrs)
{
  // here is where we decide which of the addrs to connect to.  always prefer
  // the first one, if we support it.
  for (const auto& a : client_addrs.v) {
    if (a.is_msgr2()) {
      // FIXME: for ipv4 vs ipv6, check whether local host can handle ipv6 before
      // trying it?  for now, just pick whichever is listed first.
      return a;
    }
  }
  return entity_addr_t{};
}

std::vector<unsigned> Client::get_random_mons(unsigned n)
{
  // Only the monitors we can connect to: for a bare IP in mon_host the
  // monmap also has a v1-only "-legacy" entry, which must not take one of
  // the n places.
  std::vector<std::pair<unsigned, uint16_t>> usable; // rank, priority
  for (const auto& [name, info] : monmap.mon_info) {
    if (choose_client_addr(msgr.get_myaddrs(), info.public_addrs) !=
        entity_addr_t{}) {
      usable.emplace_back(monmap.get_rank(name), info.priority);
    }
  }
  if (usable.empty()) {
    logger().warn("{}: no monitor in the monmap has a msgr2 address", __func__);
  }
  const auto is_tried = [this](const auto& mon) {
    return tried.contains(monmap.get_name(mon.first));
  };
  if (std::ranges::all_of(usable, is_tried)) {
    // start over
    tried.clear();
  }
  std::erase_if(usable, is_tried);
  uint16_t min_priority = std::numeric_limits<uint16_t>::max();
  for (const auto& [rank, priority] : usable) {
    min_priority = std::min(min_priority, priority);
  }
  vector<unsigned> ranks;
  for (const auto& [rank, priority] : usable) {
    if (priority == min_priority) {
      ranks.push_back(rank);
    }
  }
  std::random_device rd;
  std::default_random_engine rng{rd()};
  std::shuffle(ranks.begin(), ranks.end(), rng);
  if (n != 0 && n < ranks.size()) {
    ranks.resize(n);
  }
  for (auto rank : ranks) {
    tried.insert(monmap.get_name(rank));
  }
  return ranks;
}

seastar::future<> Client::authenticate()
{
  return reopen_session(-1).then([this](bool opened) {
    if (opened) {
      return on_session_opened();
    } else {
      return seastar::now();
    }
  });
}

seastar::future<> Client::_wipe_secrets_and_tickets()
{
  logger().info("{} wiping rotating secrets and invalidating tickets", __func__);
  if (auth_con) {
    auth_con->_wipe_secrets_and_tickets();
  }
  if (active_con && active_con != auth_con) {
    active_con->_wipe_secrets_and_tickets();
  }
  if (keys_con && keys_con != auth_con && keys_con != active_con) {
    keys_con->_wipe_secrets_and_tickets();
  }
  if (!active_con) {
    // hunting: the next session authenticates afresh
    return seastar::now();
  }
  return _check_auth_tickets();
}


seastar::future<> Client::stop()
{
  // start() calls it when it fails, and the caller may call it again
  if (!stopped) {
    stopped.emplace(do_stop());
  }
  return stopped->get_future();
}

seastar::future<> Client::do_stop()
{
  logger().info("{}", __func__);
  // Release first what waits for a mon session that will not come, as the
  // classic MonClient::shutdown() does: the gates may wait for it.
  logger().info("{}: discarding {} pending message(s), cancelling {} version"
                " request(s) and {} command(s)", __func__,
                pending_messages.size(), version_reqs.size(),
                mon_commands.size());
  for (auto& m : pending_messages) {
    m.pr.set_value();
  }
  pending_messages.clear();
  for (auto& [tid, req] : version_reqs) {
    req.result.set_exception(crimson::common::system_shutdown_exception());
  }
  version_reqs.clear();
  for (auto& command : mon_commands) {
    command.result.set_value(
      std::make_tuple(-ECANCELED, std::string{}, ceph::bufferlist{}));
  }
  mon_commands.clear();
  if (first_session) {
    first_session->set_value();
    first_session.reset();
  }
  auto fut = gates.close_all();
  timer.cancel();
  ready_to_send = false;
  for (auto& pending_con : pending_conns) {
    pending_con->close();
  }
  if (active_con) {
    active_con->close();
  }
  return fut.finally([this] {
    // after the gates are closed, so that no reopen_session() can set it
    // again
    auth_con = nullptr;
    keys_con = nullptr;
  });
}

seastar::future<bool> Client::reopen_session(int rank)
{
  if (stopped) {
    return seastar::make_ready_future<bool>(false);
  }
  logger().info("{} to mon.{}", __func__, rank);
  ready_to_send = false;
  if (active_con) {
    active_con->close();
    active_con = nullptr;
    session_to_open = false;
    ceph_assert(pending_conns.empty());
  } else {
    for (auto& pending_con : pending_conns) {
      pending_con->close();
    }
    pending_conns.clear();
  }
  // tick() starts over with other monitors if these do not answer until then
  back_off();
  arm_timer();
  vector<unsigned> mons;
  if (rank >= 0) {
    mons.push_back(rank);
  } else {
    const auto parallel =
      crimson::common::local_conf().get_val<uint64_t>("mon_client_hunt_parallel");
    mons = get_random_mons(parallel);
  }
  pending_conns.reserve(mons.size());
  auto refused = seastar::make_lw_shared<std::exception_ptr>();
  return seastar::parallel_for_each(mons, [this, refused](auto rank) {
    auto peer = choose_client_addr(msgr.get_myaddrs(),
                                   monmap.get_addrs(rank));
    if (peer == entity_addr_t{}) {
      // crimson msgr only uses the first bound addr
      logger().warn("mon.{} does not have an addr compatible with me", rank);
      return seastar::now();
    }
    logger().info("connecting to mon.{}", rank);
    auto conn = msgr.connect(peer, CEPH_ENTITY_TYPE_MON);
    auto& mc = pending_conns.emplace_back(
      seastar::make_shared<Connection>(auth_registry, conn, &keyring));
    assert(conn->get_peer_addr().is_msgr2());
    return mc->authenticate_v2().then([mc, this](auto result) {
      if (result == Connection::auth_result_t::success) {
        _finish_auth(mc);
      }
      logger().debug("reopen_session mon connection attempts complete");
    }).handle_exception([this, mc, refused](auto ep) {
      logger().error("mon connections failed with ep {}", ep);
      // As in the classic MonClient, another monitor may still accept us: a
      // new key does not reach all of them at the same moment.
      *refused = ep;
      if (mc->is_closed()) {
        // by a newer hunt, or by stop()
        return;
      }
      // The messenger would go on trying, and nobody waits any more for this
      // monitor to accept us.
      mc->close();
      std::erase(pending_conns, mc);
      if (pending_conns.empty()) {
        // no monitor is left that may accept us
        handle_auth_failure();
      }
    });
  }).then([this, refused] {
    if (!active_con) {
      logger().warn("cannot establish the active_con with any mon");
      if (*refused && first_session) {
        first_session->set_exception(*refused);
        first_session.reset();
      }
      // else tick() goes on with the hunt
      return false;
    }
    // Hunts overlap: tick() starts one while an earlier one still waits for
    // its monitors, and the earlier one ends when the new one closes its
    // connections. Only the first to end after a connection was made active
    // opens its session, so on_session_opened() runs once.
    return std::exchange(session_to_open, false);
  });
}

void Client::_finish_auth(const seastar::shared_ptr<Connection>& mc)
{
  if (!is_hunting()) {
    // another connection has won the race
    return;
  }
  const auto peer = mc->get_conn()->get_peer_addr();
  // Promote mc itself, never another pending connection to the same
  // address: a newer hunt may have closed mc and connected again to the
  // same monitor, and that connection has not authenticated yet.
  auto found = std::find(pending_conns.begin(), pending_conns.end(), mc);
  if (found == pending_conns.end() || mc->is_closed()) {
    // stop() closes the pending connections and leaves them in the list
    logger().info("mon.{} at {} is no longer pending, a newer hunt or stop() "
                  "closed it", monmap.get_name(peer), peer);
    return;
  }
  logger().info("found mon.{}", monmap.get_name(peer));

  ceph_assert(!active_con && !pending_conns.empty());
  // It's too early to toggle the `ready_to_send` flag. It will
  // be set atfer finishing the MAuth exchange and draining out
  // the `pending_messages` queue.
  active_con = std::move(*found);
  if (active_con->is_authenticated()) {
    auth_con = active_con;
  }
  *found = nullptr;
  session_to_open = true;
  for (auto& conn : pending_conns) {
    if (conn) {
      conn->close();
    }
  }
  pending_conns.clear();
  un_back_off();
  arm_timer();
}

Client::command_result_t
Client::run_command(std::string&& cmd,
                    bufferlist&& bl)
{
  if (stopped) {
    co_return std::make_tuple(-ECANCELED, std::string{}, ceph::bufferlist{});
  }
  auto m = crimson::make_message<MMonCommand>(monmap.fsid);
  auto tid = ++last_mon_command_id;
  m->set_tid(tid);
  m->cmd = {std::move(cmd)};
  m->set_data(std::move(bl));
  auto fut = mon_commands.emplace_back(crimson::make_message<MMonCommand>(*m))
                 .result.get_future();
  co_await send_message(std::move(m));
  co_return co_await std::move(fut);
}

seastar::future<> Client::send_message(MessageURef m)
{
  if (stopped) {
    // as the messages that were waiting for a session when stop() came
    logger().debug("{}: stopped, discarding {}", __func__, m->get_type_name());
    return seastar::now();
  }
  if (active_con && ready_to_send) {
    assert(pending_messages.empty());
    return active_con->get_conn()->send(std::move(m));
  } else {
    auto& delayed = pending_messages.emplace_back(std::move(m));
    return delayed.pr.get_future();
  }
}

seastar::future<> Client::on_session_opened()
{
  // The session can reset while it opens, and by the time a wait below
  // ends another hunt may have opened a new session, which runs its own
  // on_session_opened(). Go on only while the session is the one we were
  // called for.
  const auto con = active_con;
  co_await con->renew_rotating_keyring();
  if (active_con != con) {
    logger().info("on_session_opened {}: connection closed", __LINE__);
    co_return;
  }
  keys_con = con;
  for (auto& m : pending_messages) {
    (void) active_con->get_conn()->send(std::move(m.msg));
    m.pr.set_value();
  }
  pending_messages.clear();
  ready_to_send = true;
  // The mon answers a version request on the session it came on, so one
  // sent on an earlier session and not answered was lost with it. The
  // classic MonClient fails those with session_reset, and its OSD asks
  // again from ms_handle_connect(). Send them again instead: their callers
  // (OSD::start_boot(), OSD::wait_for_latest_osdmap()) wait for the reply.
  for (const auto& [tid, req] : version_reqs) {
    logger().info("{}: sending the {} version request {} again",
                  __func__, req.what, tid);
    send_version_req(tid, req.what);
  }
  if (session_opened_handler) {
    session_opened_handler();
  }
  if (sub.reload()) {
    co_await renew_subs();
  }
  if (active_con != con) {
    logger().info("on_session_opened {}: connection closed", __LINE__);
    co_return;
  }
  co_await seastar::parallel_for_each(mon_commands,
    [this](auto &command) {
    return send_message(crimson::make_message<MMonCommand>(*command.req));
  });
  if (active_con != con) {
    co_return;
  }
  if (first_session) {
    first_session->set_value();
    first_session.reset();
  }
  // what the last monitor has not acknowledged may be lost
  co_await send_log(log_flushing_t::FLUSH);
}

bool Client::sub_want(const std::string& what, version_t start, unsigned flags)
{
  return sub.want(what, start, flags);
}

void Client::sub_got(const std::string& what, version_t have)
{
  sub.got(what, have);
}

void Client::sub_unwant(const std::string& what)
{
  sub.unwant(what);
}

bool Client::sub_want_increment(const std::string& what,
                                version_t start,
                                unsigned flags)
{
  return sub.inc_want(what, start, flags);
}

seastar::future<> Client::renew_subs()
{
  if (!sub.have_new()) {
    logger().warn("{} - empty", __func__);
    return seastar::now();
  }
  logger().trace("{}", __func__);

  auto m = crimson::make_message<MMonSubscribe>();
  m->what = sub.get_subs();
  m->hostname = ceph_get_short_hostname();
  return send_message(std::move(m)).then([this] {
    sub.renewed();
  });
}

seastar::future<> Client::wait_for_config()
{
  // start() has asked for it already, so it can be here before the caller is
  if (got_config) {
    return seastar::now();
  }
  assert(!config_updated);
  config_updated = seastar::promise<>();
  return config_updated->get_future();
}

void Client::print(std::ostream& out) const
{
  out << "mon." << entity_name;
}

} // namespace crimson::mon
