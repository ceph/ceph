#include "driver/rados/rgw_sal_rados.h"
#include "rgw_lua_background.h"
#include "rgw_lua.h"
#include "rgw_lua_utils.h"
#include "rgw_perf_counters.h"
#include "include/ceph_assert.h"
#include <concepts>
#include <lua.hpp>
#include <optional>

#define dout_subsys ceph_subsys_rgw

namespace rgw::lua {

template <typename T>
concept background_numeric_value =
  std::same_as<T, double> ||
  std::same_as<T, long long int>;

int RGWTable::PairsClosure(lua_State *L) {
  std::ignore = table_name_upvalue(L);
  lua_pushlightuserdata(L, lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
  lua_pushcclosure(L, iterator_next, ONE_UPVAL);
  lua_pushnil(L);
  lua_pushnil(L);
  return THREE_RETURNVALS;
}

int RGWTable::iterator_next(lua_State* L) {
  const auto map = reinterpret_cast<const BackgroundMap*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));

  std::optional<std::string> previous;
  if (!lua_isnoneornil(L, 2)) {
    size_t len;
    const char* prev = luaL_checklstring(L, 2, &len);
    previous.emplace(prev, len);
  }

  std::string key;
  BackgroundMapValue value;
  if (!map->next(previous ? &*previous : nullptr, key, value)) {
    lua_pushnil(L);
    return ONE_RETURNVAL;
  }
  pushstring(L, key);
  std::visit([L](auto&& v) { push_lua_value(L, v); }, value);
  return TWO_RETURNVALS;
}

int RGWTable::increment_by(lua_State* L) {
  const auto map = reinterpret_cast<BackgroundMap*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));
  const auto decrement = lua_toboolean(L, lua_upvalueindex(SECOND_UPVAL));

  const auto args = lua_gettop(L);
  const auto index = lua_checkstring_view(L, 1);

  // by default we increment by 1/-1
  const long long int default_inc = (decrement ? -1 : 1);
  BackgroundMapValue inc_by = default_inc;
  if (args == 2) {
    if (lua_isinteger(L, 2)) {
      inc_by = lua_tointeger(L, 2)*default_inc;
    } else if (lua_isnumber(L, 2)){
      inc_by = lua_tonumber(L, 2)*static_cast<double>(default_inc);
    } else {
      return luaL_error(L, "can increment only by numeric values");
    }
  }

  BackgroundMap::accessor accessor;
  if (!map->find(accessor, index)) {
    return 0;
  }

  auto& value = *accessor;
  const auto incremented = std::visit([&value]<typename ValueT, typename IncrementT>(
      const ValueT& current,
      const IncrementT& increment) {
    if constexpr (background_numeric_value<ValueT> &&
                  background_numeric_value<IncrementT>) {
      value = current + increment;
      return true;
    }

    return false;
  }, value, inc_by);

  if (incremented) {
    return 0;
  }

  accessor.release();
  return luaL_error(L, "can increment only numeric values");
}

static int bytecode_writer (lua_State *L, const void* p, size_t sz, void* ud) {
  std::vector<char>* buffer = static_cast<std::vector<char>*>(ud);
  const char* bytes = static_cast<const char*>(p);
  buffer->insert(buffer->end(), bytes, bytes + sz);
  return 0;
}


Background::Background(
    CephContext* _cct,
    rgw::sal::LuaManager* _lua_manager,
    int _execute_interval) :
    execute_interval(_execute_interval)
    , dp(_cct, dout_subsys, "lua background: ")
    , lua_manager(_lua_manager)
    , cct(_cct)
{}

void Background::shutdown(){
  stopped = true;
  cond.notify_all();
  if (runner.joinable()) {
    runner.join();
  }
  started = false;
  stopped = false;
}

void Background::start() {
  if (started) {
    // start the thread only once
    return;
  }
  started = true;
  runner = std::thread(&Background::run, this);
}

void Background::pause() {
  {
    std::unique_lock cond_lock(pause_mutex);
    paused = true;
  }
  cond.notify_all();
}

void Background::resume(rgw::sal::Driver*) {
  paused = false;
  cond.notify_all();
}

void Background::awaken() {
  cond.notify_all();
}

int Background::read_script() {
  std::unique_lock cond_lock(pause_mutex);
  if (paused) {
    return -EAGAIN;
  }
  std::string tenant;
  return rgw::lua::read_script(&dp, lua_manager, tenant, null_yield, rgw::lua::context::background, rgw_script);
}

std::unique_ptr<lua_state_guard> Background::initialize_lguard_state() {
  auto lguard = std::make_unique<lua_state_guard>(
      cct->_conf->rgw_lua_max_memory_per_state,
      cct->_conf->rgw_lua_max_runtime_per_state, &dp);
  lua_State* L = lguard->get();
  if (!L) {
    ldpp_dout(&dp, 1) << "Failed to create state for Lua background thread"
                      << dendl;
    return nullptr;
  }
  try {
    open_standard_libs(L);
    set_package_path(L, lua_manager->luarocks_path());
    create_debug_action(L, cct);
    create_background_metatable(L);
  } catch (const std::runtime_error& e) {
    ldpp_dout(&dp, 1)
        << "Failed to create initial setup of Lua background thread. error "
        << e.what() << dendl;
    return nullptr;
  }
  return lguard;
}

const BackgroundMapValue Background::empty_table_value;

BackgroundMapValue Background::get_table_value(const std::string& key) const {
  BackgroundMap::const_accessor accessor;
  if (!rgw_map.find(accessor, key)) {
    return empty_table_value;
  }
  return *accessor;
}

//(1) Loads the script from the object if not paused
//(2) Executes the script
//(3) Sleep (configurable)
void Background::run() {
  ceph_pthread_setname("lua_background");
  const DoutPrefixProvider* const dpp = &dp;
  auto last_purge = std::chrono::steady_clock::now();

  while (!stopped) {
    if (paused) {
      ldpp_dout(dpp, 10) << "Lua background thread paused" << dendl;
      std::unique_lock cond_lock(cond_mutex);
      cond.wait(cond_lock, [this]{return !paused || stopped;}); 
      if (stopped) {
        ldpp_dout(dpp, 10) << "Lua background thread stopped" << dendl;
        return;
      }
      ldpp_dout(dpp, 10) << "Lua background thread resumed" << dendl;
    }
    std::unique_ptr<lua_state_guard> lguard = initialize_lguard_state();
    if (!lguard) {
      return;
    }
    if (const auto rc = read_script();
        rc == -ENOENT || rc == -EAGAIN) {
      // either no script or paused, nothing to do
    } else if (rc < 0) {
      ldpp_dout(dpp, 1) << "WARNING: failed to read background script. error " << rc << dendl;
    } else {
      auto failed = false;
      auto L = lguard->get();
      try {
        //execute the background lua script
        if (luaL_dostring(L, rgw_script.c_str()) != LUA_OK) {
          const std::string err(lua_tostring(L, -1));
          ldpp_dout(dpp, 1) << "Lua ERROR: " << err << dendl;
          failed = true;
        }
      } catch (const std::runtime_error& e) {
        ldpp_dout(dpp, 1) << "Lua ERROR: " << e.what() << dendl;
        failed = true;
      }
      if (perfcounter) {
        perfcounter->inc((failed ? l_rgw_lua_script_fail : l_rgw_lua_script_ok), 1);
      }
    }
    if (const auto now = std::chrono::steady_clock::now();
        now - last_purge >= std::chrono::seconds(execute_interval)) {
      last_purge = now;
      if (const auto removed = rgw_map.purge(); removed > 0) {
        ldpp_dout(dpp, 20) << "Lua background thread purged " << removed
                           << " erased entries from the RGW table" << dendl;
      }
    }
    process_scripts();
    std::unique_lock cond_lock(cond_mutex);
    auto status = cond.wait_for(cond_lock, std::chrono::seconds(execute_interval), [this]{return stopped || !processing_q.empty();});
    if (status) {
      ldpp_dout(dpp, 20) << "Lua background thread awakened because data is available. " << dendl;
    } else {
      ldpp_dout(dpp, 20) << "Lua background thread awakened due to timeout. " << dendl;
    }
  }
  ldpp_dout(dpp, 10) << "Lua background thread stopped" << dendl;
}

void Background::create_background_metatable(lua_State* L) {
  static const char* background_table_name = "RGW";
  create_metatable<RGWTable>(L, "", background_table_name, true, &rgw_map);
  lua_getglobal(L, background_table_name);
  ceph_assert(lua_istable(L, -1));
}

void Background::set_manager(rgw::sal::LuaManager* _lua_manager) {
  lua_manager = _lua_manager;
}

void Background::process_script_add(std::string script_oid) {
  auto script_ptr = make_unique<std::string>(std::move(script_oid));
  if (processing_q.push(script_ptr.get())) {
    script_ptr.release();
  }
  awaken();
}

void Background::process_scripts() {
  std::set<std::string> removed;
  std::set<std::string> updated_scripts;

  const auto count = processing_q.consume_all([&](std::string* s) {
             std::unique_ptr<std::string> sptr(s);
             updated_scripts.insert(*sptr);
          });

  if (updated_scripts.empty()) {
    return;
  }
  ldpp_dout(&dp, 20) << "INFO: Num scripts to process: " << count << dendl;
  //updating = true;
  std::unique_ptr<lua_state_guard> lguard = initialize_lguard_state();
  if (!lguard) {
    return;
  }
  std::string script;
  for (const auto& key: updated_scripts) {
    int r = lua_manager->get_script(&dp, null_yield, key, script);
    if (r < 0 && r != -ENOENT) {
      ldpp_dout(&dp, 10) << "ERROR: Failed to get script : " << key
                         << ". r = " << r << dendl;
      // Clear the cache
      removed.insert(key);
      std::unique_lock<std::shared_mutex> lock(updating_mutex);
      lua_bytecode_cache.erase(key);
      continue;
    }
    if (r == -ENOENT) {
      removed.insert(key);
      std::unique_lock<std::shared_mutex> lock(updating_mutex);
      lua_bytecode_cache.erase(key);
      continue;
    }
    ldpp_dout(&dp, 20) << "INFO: processing script: " << key << dendl;
    auto L = lguard->get();
    auto buffer = std::make_unique<std::vector<char>>();
    try {
      if (luaL_loadstring(L, script.c_str()) == LUA_OK) {
        lua_dump(L, bytecode_writer, buffer.get(), 0);
        {
          std::unique_lock<std::shared_mutex> lock(updating_mutex);
          lua_bytecode_cache.insert_or_assign(key, std::move(buffer));
        }
        lua_pop(L, 1); 
        removed.insert(key);
      } else {
        const std::string err(lua_tostring(L, -1));
        ldpp_dout(&dp, 1) << "Lua ERROR: failed to compile script : " << key
                          << ", error : " << err << dendl;
      }
    } catch (const std::runtime_error& e) {
      ldpp_dout(&dp, 1) << "Lua ERROR: failed to compile script : " << key
                        << ", error : " << e.what() << dendl;
    }
  }
  
  //updating = false;
  for (const auto& key: removed) {
    updated_scripts.erase(key);
  }
}

int Background::get_script_bytecode(std::string script, std::vector<char>& lua_bytecode) {
  lua_bytecode.clear();
  std::shared_lock<std::shared_mutex> lock(updating_mutex);
  auto itr = lua_bytecode_cache.find(script);
  if(itr != lua_bytecode_cache.end()) {
    lua_bytecode = *((itr->second).get());
    return 0;
  }

  ldpp_dout(&dp, 20) << "INFO: lua script bytecode not found : " << script << dendl;
  return -ENOENT;
}

} //namespace rgw::lua
