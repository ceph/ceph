// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/sal/rgw_attachment.h"
#include "rgw_auth_s3.h"
#include "rgw_lua_background.h"
#include "rgw_process_env.h"
#include "rgw_sal.h"
#include "salad/integration/request_user.h"
#include "salad/implementation/request_preparation.h"
#include "rgw_op.h"
#include "rgw_zone.h"

#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_sal_rados.h"
#include "salad/implementation/lua_scripts.h"
#endif

namespace rgw::salad {

bool prepare_sal_request(req_state& state, request_user& observed)
{
  if (!observed.authenticated) {
    return false;
  }

  auto& driver = *state.penv.driver;
  auto subuser = observed.info.access_keys.at(observed.access_key_id).subuser;
  state.auth.identity.reset();
  auto user = driver.get_user(observed.info.user_id);
  user->get_info() = std::move(observed.info);
  user->get_attrs() = std::move(observed.attrs);
  if (observed.account && observed.account->id == user->get_info().account_id) {
    state.salad_account_attrs = &observed.account_attrs;
  }
  // The observation outlives state, including its borrowed account attributes:
  auto applier = auth::add_sysreq(state.cct, &driver, &state,
    auth::LocalApplier(state.cct, std::move(user), std::move(observed.account), {},
      std::move(subuser), std::nullopt, observed.access_key_id));
  auto identity = std::make_unique<decltype(applier)>(std::move(applier));
  state.user = identity->load_acct_info(&state);
  state.perm_mask = identity->get_perm_mask();
  state.env.erase("aws:userid");
  state.env.erase("aws:username");
  identity->modify_request_state(&state, &state);
  state.owner = identity->get_aclowner();
  state.auth.identity = std::move(identity);
  observed.authenticated = false;
  return true;
}

void prepare_sal_bucket(req_state& state)
{
  if (state.bucket || !state.salad_native_bucket) {
    return;
  }
  state.bucket = state.penv.driver->get_bucket(*state.salad_native_bucket);
  state.bucket->get_modification_time() = state.bucket_mtime;
  state.bucket->get_attrs() = std::move(state.bucket_attrs);
  state.salad_native_bucket.reset();
}

std::optional<std::reference_wrapper<RGWRados>> native_rados_backend(
  rgw::sal::Driver& driver) noexcept
{
#ifdef WITH_RADOSGW_RADOS
  auto *const store = dynamic_cast<rgw::sal::RadosStore *>(&driver);

  if (nullptr != store && nullptr != store->getRados()) {
    return std::ref(*store->getRados());
  }
#endif

  return std::nullopt;
}

request_lua bind_request_lua(rgw::sal::LuaManager *manager)
{
#ifdef WITH_RADOSGW_RADOS
  if (auto *const rados = dynamic_cast<rgw::sal::RadosLuaManager *>(manager)) {
    return ceph::salad::domain::rgw::bind_lua_scripts(rados->native_scripts());
  }
#endif
  return {};
}

lua::script_source bind_background_lua(rgw::sal::LuaManager *manager)
{
#ifdef WITH_RADOSGW_RADOS
  if (auto *const rados = dynamic_cast<rgw::sal::RadosLuaManager *>(manager)) {
    return ceph::salad::domain::rgw::bind_lua_background(*rados->native_scripts());
  }
#endif
  return {};
}

std::optional<std::string> lua_package_path(rgw::sal::LuaManager *manager)
{
  if (!manager) {
    return std::nullopt;
  }
#ifdef WITH_RADOSGW_RADOS
  if (auto *const rados = dynamic_cast<rgw::sal::RadosLuaManager *>(manager)) {
    return rados->native_scripts()->package_path_snapshot();
  }
#endif
  return manager->luarocks_path();
}

namespace integration {

#ifdef WITH_RADOSGW_RADOS
void bind_compatibility_bucket(rgw::sal::Driver& driver, req_state& state)
{
  if (state.bucket || !state.salad_native_bucket) {
    return;
  }

  // Compatibility bucket mutations refresh their namespace state before
  // writing, so they need no retained entrypoint version:
  state.bucket = driver.get_bucket(*state.salad_native_bucket);
  state.bucket->get_modification_time() = state.bucket_mtime;
  state.bucket->get_attrs() = state.bucket_attrs;

  if (!rgw::sal::Object::empty(state.object)) {
    state.object->set_bucket(state.bucket.get());
  }
}

#endif

void bind_compatibility_object(rgw::sal::Driver& driver, req_state& state)
{
  if (state.object || state.object_key.empty()) {
    return;
  }

  state.object = state.bucket
    ? state.bucket->get_object(state.object_key)
    : driver.get_object(state.object_key);
}

#ifdef WITH_RADOSGW_RADOS
auto bind_rados_request_resources(RGWOp& op, rgw::sal::Driver& driver, req_state& state,
  const rgw_bucket& requested, const optional_yield y) -> std::expected<void, int>
{
  const auto prepared = prepare_rados_request_resources(op, state, requested, y);
  if (!prepared) {
    return std::unexpected {prepared.error()};
  }
  if (resource_preparation::observed != *prepared) {
    return {};
  }

  if (RGW_OP_COPY_OBJ == op.get_type() &&
      !state.penv.site->get_zonegroup().equals(state.salad_native_bucket->zonegroup)) {
    bind_compatibility_bucket(driver, state);
    bind_compatibility_object(driver, state);
  }

  return {};
}
#endif

} // namespace integration

} // namespace rgw::salad
