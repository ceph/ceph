// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "lua_scripts.h"

#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_tools.h"
#include "rgw_lua.h"
#include "rgw_lua_background.h"
#include "rgw_lua_utils.h"
#include "services/svc_zone.h"

#include <atomic>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <utility>
#include <vector>

#define dout_subsys ceph_subsys_rgw

namespace ceph::salad::domain::rgw {

struct lua_scripts::state final : librados::WatchCtx2, DoutPrefixProvider {
  RGWRados& rados;

  CephContext *const cct;

  const rgw_pool pool;

  librados::IoCtx io;

  std::atomic<native::lua::Background *> background = nullptr;

  std::string path;

  std::shared_mutex mutex;

  std::map<std::string, uint64_t> watches;

  bool stopping = false;

public:
  state(RGWRados& rados, std::string path)
    : rados(rados), cct(rados.ctx()),
      pool(rados.svc.zone ? rados.svc.zone->get_zone_params().log_pool : rgw_pool {}),
      path(std::move(path))
  {
    if (!pool.empty()) {
      std::ignore = rgw_init_ioctx(this, rados.get_rados_handle(), pool, io);
    }
  }

  ~state() override
  {
    std::map<std::string, uint64_t> remaining;
    {
      std::lock_guard lock {mutex};
      stopping = true;
      remaining = std::move(watches);
    }
    if (!io.is_valid()) {
      return;
    }
    for (const auto& [key, handle] : remaining) {
      std::ignore = io.unwatch2(handle);
    }
    librados::Rados cluster {io};
    std::ignore = cluster.watch_flush();
  }

public:
  CephContext *get_cct() const override { return cct; }
  unsigned get_subsys() const override { return dout_subsys; }
  std::ostream& gen_prefix(std::ostream& out) const override { return out << "rgw lua scripts: "; }

  void watch(const DoutPrefixProvider *dpp, const std::string& key)
  {
    auto *const cache = background.load();
    if (!cache || !io.is_valid()) {
      return;
    }
    std::lock_guard lock {mutex};
    if (stopping || watches.contains(key)) {
      return;
    }
    uint64_t handle = 0;
    const auto ret = io.watch2(key, &handle, this);
    if (ret < 0) {
      ldpp_dout(dpp, 10) << "WARNING: failed to watch Lua script: " << key
                        << ", err:" << ret << dendl;
      if (-ENOENT == ret) {
        cache->process_script_add(key);
      }
      return;
    }
    watches.emplace(key, handle);
  }

  std::string key_for(const uint64_t cookie)
  {
    std::shared_lock lock {mutex};
    if (stopping) {
      return {};
    }
    for (const auto& [key, handle] : watches) {
      if (cookie == handle) {
        return key;
      }
    }
    return {};
  }

  void handle_notify(uint64_t id, uint64_t cookie, uint64_t, bufferlist&) override
  {
    const auto key = key_for(cookie);
    if (key.empty()) {
      return;
    }
    if (auto *const cache = background.load()) {
      cache->process_script_add(key);
    }
    bufferlist reply;
    ceph::encode(0, reply);
    io.notify_ack(key, id, cookie, reply);
  }

  void handle_error(uint64_t cookie, int) override
  {
    const auto key = key_for(cookie);
    if (key.empty()) {
      return;
    }
    std::ignore = io.unwatch2(cookie);
    {
      std::lock_guard lock {mutex};
      watches.erase(key);
    }
    watch(this, key);
  }

  int notify(const DoutPrefixProvider *dpp, const std::string& key, optional_yield y)
  {
    if (!io.is_valid()) {
      return -ENOENT;
    }
    bufferlist empty;
    bufferlist reply;
    auto ret = rgw_rados_notify(dpp, io, key, empty, 0, &reply, y);
    if (ret < 0) {
      return ret;
    }
    std::vector<librados::notify_ack_t> acks;
    std::vector<librados::notify_timeout_t> timeouts;
    io.decode_notify_response(reply, &acks, &timeouts);
    if (!timeouts.empty()) {
      return -EAGAIN;
    }
    for (const auto& ack : acks) {
      try
       {
        auto input = ack.payload_bl.cbegin();
        ceph::decode(ret, input);
       }
      catch (const buffer::error&)
       {
        return -EINVAL;
       }
      if (ret < 0) {
        return ret;
      }
    }
    return 0;
  }

};

lua_scripts::lua_scripts(RGWRados& rados, std::string path)
  : impl(std::make_unique<state>(rados, std::move(path)))
{
}

lua_scripts::~lua_scripts() = default;

int lua_scripts::get(const DoutPrefixProvider *dpp, optional_yield y,
  const std::string& key, std::string& script)
{
  if (impl->pool.empty()) {
    return 0;
  }
  bufferlist bytes;
  const auto ret = rgw_get_system_obj(impl->rados.svc.sysobj, impl->pool, key,
    bytes, nullptr, nullptr, y, dpp);
  if (ret < 0) {
    return ret;
  }
  try
   {
    auto input = bytes.cbegin();
    ceph::decode(script, input);
   }
  catch (const buffer::error&)
   {
    return -EIO;
   }
  return 0;
}

auto lua_scripts::read(const DoutPrefixProvider *dpp, optional_yield y, const std::string& key)
  -> std::tuple<native::lua::LuaCodeType, int>
{
  if (impl->pool.empty()) {
    return {std::string {}, 0};
  }
  auto *const cache = impl->background.load();
  if (cache) {
    std::vector<char> bytecode;
    if (0 == cache->get_script_bytecode(key, bytecode)) {
      return {std::move(bytecode), 0};
    }
  }
  std::string script;
  const auto ret = get(dpp, y, key, script);
  if (ret < 0) {
    return {std::string {}, ret};
  }
  if (cache) {
    cache->process_script_add(key);
  }
  impl->watch(dpp, key);
  return {std::move(script), 0};
}

int lua_scripts::put(const DoutPrefixProvider *dpp, optional_yield y,
  const std::string& key, const std::string& script)
{
  if (impl->pool.empty()) {
    return 0;
  }
  bufferlist bytes;
  ceph::encode(script, bytes);
  const auto ret = rgw_put_system_obj(dpp, impl->rados.svc.sysobj, impl->pool, key,
    bytes, false, nullptr, real_time(), y);
  return ret < 0 ? ret : impl->notify(dpp, key, y);
}

int lua_scripts::remove(const DoutPrefixProvider *dpp, optional_yield y, const std::string& key)
{
  if (impl->pool.empty()) {
    return 0;
  }
  const auto ret = rgw_delete_system_obj(dpp, impl->rados.svc.sysobj, impl->pool, key, nullptr, y);
  return -ENOENT == ret ? 0 : ret;
}

void lua_scripts::background(native::lua::Background *value) noexcept
{
  impl->background = value;
}

const std::string& lua_scripts::package_path() const noexcept { return impl->path; }

std::string lua_scripts::package_path_snapshot() const
{
  std::shared_lock lock {impl->mutex};
  return impl->path;
}

void lua_scripts::package_path(const std::string& value)
{
  std::unique_lock lock {impl->mutex};
  impl->path = value;
}

void lua_scripts::configure_path(lua_State *state) const
{
  std::shared_lock lock {impl->mutex};
  native::lua::set_package_path(state, impl->path);
}

native::salad::request_lua bind_lua_scripts(std::shared_ptr<lua_scripts> scripts)
{
  return {
    .read = [scripts](const DoutPrefixProvider *dpp, const optional_yield& y,
                     const std::string& tenant, const native::lua::context context) {
      return scripts->read(dpp, y, native::lua::script_oid(context, tenant));
    },
    .configure_path = [scripts = std::move(scripts)](lua_State *state) {
      scripts->configure_path(state);
    }
  };
}

native::lua::script_source bind_lua_background(lua_scripts& scripts)
{
  return {
    .read = [&scripts](const DoutPrefixProvider *dpp, const std::string& key, std::string& text) {
      return scripts.get(dpp, null_yield, key, text);
    },
    .configure_path = [&scripts](lua_State *state) { scripts.configure_path(state); }
  };
}

} // namespace ceph::salad::domain::rgw
