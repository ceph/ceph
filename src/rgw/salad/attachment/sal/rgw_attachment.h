// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_SAL_RGW_ATTACHMENT_H
#define RGW_SALAD_ATTACHMENT_SAL_RGW_ATTACHMENT_H

#include <expected>
#include <functional>
#include <optional>

#include "common/async/yield_context.h"
#include "salad/integration/request_services.h"

class RGWRados;
class RGWOp;
struct rgw_bucket;
struct req_state;
namespace rgw::lua { struct script_source; }

namespace rgw::sal {

class Driver;
class LuaManager;

} // namespace rgw::sal

namespace rgw::salad {

struct request_user;

// Reuse authenticated facts only after a native candidate explicitly defers:
bool prepare_sal_request(req_state& state, request_user& observed);

// Attach retained bucket facts after the standard pre-request hook:
void prepare_sal_bucket(req_state& state);

// Resolve the native RADOS request path once at driver lifecycle boundaries:
std::optional<std::reference_wrapper<RGWRados>> native_rados_backend(
  rgw::sal::Driver& driver) noexcept;

request_lua bind_request_lua(rgw::sal::LuaManager *manager);
lua::script_source bind_background_lua(rgw::sal::LuaManager *manager);
std::optional<std::string> lua_package_path(rgw::sal::LuaManager *manager);

namespace integration {

// Hydrate provider handles only after native candidacy declines:
void bind_compatibility_bucket(rgw::sal::Driver& driver, req_state& state);
void bind_compatibility_object(rgw::sal::Driver& driver, req_state& state);
auto bind_rados_request_resources(RGWOp& op, rgw::sal::Driver& driver, req_state& state,
  const rgw_bucket& requested, optional_yield y) -> std::expected<void, int>;

} // namespace integration

} // namespace rgw::salad

#endif
