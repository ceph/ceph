#pragma once
#include "common/dout.h"
#include "rgw_common.h"
#include <iterator>
#include <string>
#include <string_view>
#include <set>
#include <unordered_map>
#include <variant>
#include <shared_mutex>
#include <mutex>
#include <atomic>
#include <boost/lockfree/queue.hpp>
#include "rgw_lua_utils.h"
#include "rgw_realm_reloader.h"
#include "rgw_sal.h"
#include <tbb/concurrent_unordered_map.h>
#include <tbb/spin_rw_mutex.h>

namespace rgw::lua {

//Interval between each execution of the script is set to 5 seconds
constexpr const int INIT_EXECUTE_INTERVAL = 5;

using BackgroundMapValue = std::variant<std::string, long long int, double, bool>;

//Writeable meta table named RGW
class BackgroundMap {

  struct backgroundMapEntry {
    mutable tbb::spin_rw_mutex mtx;
    BackgroundMapValue value{};
    bool alive = false;
  };

  struct KeyHash {
    using transparent_key_equal = std::equal_to<>;
    std::size_t operator()(std::string_view key) const {
      return std::hash<std::string_view>{}(key);
    }
  };

  tbb::concurrent_unordered_map<std::string, backgroundMapEntry, KeyHash> map_;
  alignas(64) std::atomic<std::size_t> live_{0};

public:
  // Write to one element
  class accessor {
    tbb::spin_rw_mutex::scoped_lock lock_;
    backgroundMapEntry* entry_ = nullptr;
    friend class BackgroundMap;

  public:
    BackgroundMapValue& operator*() const { return entry_->value; }
    BackgroundMapValue* operator->() const { return &entry_->value; }
    void release() {
      if (entry_) {
        lock_.release();
        entry_ = nullptr;
      }
    }
  };

  // Read from one element
  class const_accessor {
    tbb::spin_rw_mutex::scoped_lock lock_;
    const backgroundMapEntry* entry_ = nullptr;
    friend class BackgroundMap;
  public:
    const BackgroundMapValue& operator*() const { return entry_->value; }
    const BackgroundMapValue* operator->() const { return &entry_->value; }
    void release() {
      if (entry_) {
        lock_.release();
        entry_ = nullptr;
      }
    }
  };

  bool insert(accessor& a, std::string_view key) {
    auto it = map_.emplace(std::piecewise_construct,
      std::forward_as_tuple(key), std::forward_as_tuple()).first;
    a.lock_.acquire(it->second.mtx, true);
    a.entry_ = &it->second;
    bool fresh = !it->second.alive;
    if (fresh) {
      it->second.alive = true;
      live_.fetch_add(1, std::memory_order_relaxed);
    }
    return fresh;
  }

  bool insert_or_assign(std::string_view key, BackgroundMapValue value) {
    accessor a;
    const bool fresh = insert(a, key);
    *a = std::move(value);
    return fresh;
  }

  bool find(accessor& a, std::string_view key) {
    auto it = map_.find(key);
    if (it == map_.end()) {
      return false;
    }
    a.lock_.acquire(it->second.mtx, true);
    if (!it->second.alive) {
      a.lock_.release();
      return false;
    }
    a.entry_ = &it->second;
    return true;
  }

  bool find(const_accessor& a, std::string_view key) const {
    auto it = map_.find(key);
    if (it == map_.end()) {
      return false;
    }
    a.lock_.acquire(it->second.mtx, false);
    if (!it->second.alive) {
      a.lock_.release();
      return false;
    }
    a.entry_ = &it->second;
    return true;
  }

  bool erase(std::string_view key) {
    auto it = map_.find(key);
    if (it == map_.end()) {
      return false;
    }
    tbb::spin_rw_mutex::scoped_lock l(it->second.mtx, true);
    bool was = it->second.alive;
    it->second.alive = false;
    it->second.value = BackgroundMapValue{};
    if (was) {
      live_.fetch_sub(1, std::memory_order_relaxed);
    }
    return was;
  }

  // Erase the element held by the accessor and release its lock
  void erase(accessor& a) {
    if (!a.entry_) {
      return;
    }
    if (a.entry_->alive) {
      a.entry_->alive = false;
      live_.fetch_sub(1, std::memory_order_relaxed);
    }
    a.entry_->value = BackgroundMapValue{};
    a.release();
  }

  std::size_t size() const {
    return live_.load(std::memory_order_relaxed);
  }

  bool empty() const {
    return size() == 0;
  }

  std::size_t capacity_used() const { return map_.size(); }

  bool next(const std::string* prev, std::string& key, BackgroundMapValue& value) const {
    auto it = map_.begin();
    if (prev) {
      it = map_.find(*prev);
      if (it == map_.end()) {
        return false;
      }
      ++it;
    }
    for (; it != map_.end(); ++it) {
      tbb::spin_rw_mutex::scoped_lock l(it->second.mtx, false);
      if (it->second.alive) {
        key = it->first;
        value = it->second.value;
        return true;
      }
    }
    return false;
  }

  template <typename F> void for_each(F&& f) {
    for (auto& kv : map_) {
      tbb::spin_rw_mutex::scoped_lock l(kv.second.mtx, true);
      if (kv.second.alive) {
        f(kv.first, kv.second.value);
      }
    }
  }
};

struct RGWTable : EmptyMetaTable {

  static constexpr std::string_view INCREMENT = "increment";
  static constexpr std::string_view DECREMENT = "decrement";

  static int increment_by(lua_State* L);

  static int IndexClosure(lua_State* L) {
    std::ignore = table_name_upvalue(L);
    const auto map = reinterpret_cast<BackgroundMap*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    const auto index = lua_checkstring_view(L, 2);
    const auto is_increment = boost::iequals(index, INCREMENT);

    // Lua table fields are matched case-insensitively:
    if (is_increment || boost::iequals(index, DECREMENT)) {
      lua_pushlightuserdata(L, map);
      lua_pushboolean(L, !is_increment /*decrement*/);
      lua_pushcclosure(L, increment_by, TWO_UPVALS);
      return ONE_RETURNVAL;
    }

    BackgroundMapValue value;
    bool found;
    {
      BackgroundMap::const_accessor accessor;
      found = map->find(accessor, index);
      if (found) {
        value = *accessor;
      }
    }
    if (!found) {
      lua_pushnil(L);
      return ONE_RETURNVAL;
    }

    std::visit([L](auto&& value) { push_lua_value(L, value); }, value);
    return ONE_RETURNVAL;
  }

  static int LenClosure(lua_State* L) {
    const auto map = reinterpret_cast<BackgroundMap*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));

    lua_pushinteger(L, map->size());

    return ONE_RETURNVAL;
  }

  static int NewIndexClosure(lua_State* L) {
    std::ignore = table_name_upvalue(L);
    const auto map = reinterpret_cast<BackgroundMap*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    const auto index = lua_checkstring_view(L, 2);
    
    // Lua table fields are matched case-insensitively:
    if (boost::iequals(index, INCREMENT) || boost::iequals(index, DECREMENT)) {
      return luaL_error(L, "increment/decrement are reserved function names for RGW");
    }

    if (lua_isnil(L, 3)) {
      // In Lua, "t[index] = nil" removes the entry at "t[index]".
      map->erase(index);
      return NO_RETURNVAL;
    }

    std::size_t value_size = 0;
    BackgroundMapValue value;
    const int value_type = lua_type(L, 3);

    switch (value_type) {
      case LUA_TBOOLEAN:
        value = static_cast<bool>(lua_toboolean(L, 3));
        value_size = sizeof(bool);
        break;
      case LUA_TNUMBER:
         if (lua_isinteger(L, 3)) {
          value = lua_tointeger(L, 3);
          value_size = sizeof(long long int);
          break;
         }

         value = lua_tonumber(L, 3);
         value_size = sizeof(double);
         break;
      case LUA_TSTRING:
      {
        const auto text = lua_checkstring_view(L, 3);
        value = std::string { text };
        value_size = std::size(text);
        break;
      }
      default:
        return luaL_error(L, "unsupported value type for RGW table");
    }

    if (MAX_LUA_VALUE_SIZE < std::size(index) + value_size) {
      return luaL_error(L, "Lua maximum size of entry limit exceeded");
    }

    bool found = false;
    {
      BackgroundMap::const_accessor const_accessor;
      found = map->find(const_accessor, index);
    }
    if (!found && MAX_LUA_KEY_ENTRIES <= map->size()) {
      return luaL_error(L, "Lua max number of entries limit exceeded");
    }

    map->insert_or_assign(index, std::move(value));
    return NO_RETURNVAL;
  }

  static int PairsClosure(lua_State* L);
  static int iterator_next(lua_State* L);
};

class Background : public RGWRealmReloader::Pauser {
public:
  static const BackgroundMapValue empty_table_value;

private:
  BackgroundMap rgw_map;
  bool stopped = false;
  bool started = false;
  bool paused = false;
  int execute_interval;
  const DoutPrefix dp;
  rgw::sal::LuaManager* lua_manager; 
  CephContext* const cct;
  std::thread runner;
  std::mutex cond_mutex;
  std::mutex pause_mutex;
  std::condition_variable cond;

  std::map<std::string, std::unique_ptr<std::vector<char>>> lua_bytecode_cache; // script-name -> bytecode
//  bool updating = false;
  std::shared_mutex updating_mutex;
  boost::lockfree::queue<std::string*> processing_q{16};

  void run();

  std::string rgw_script;
  int read_script();
  std::unique_ptr<lua_state_guard> initialize_lguard_state();

  void process_scripts();
  void awaken();

 public:
  Background(CephContext* _cct,
             rgw::sal::LuaManager* _lua_manager,
             int _execute_interval = INIT_EXECUTE_INTERVAL);

  ~Background() override = default;
  void start();
  void shutdown();
  void create_background_metatable(lua_State* L);
  BackgroundMapValue get_table_value(const std::string& key) const;

  template<typename T>
  void put_table_value(const std::string& key, T value) {
    rgw_map.insert_or_assign(key, std::move(value));
  }

  // update the manager after 
  void set_manager(rgw::sal::LuaManager* _lua_manager);
  void pause() override;
  // Does not actually use `Driver` argument.
  void resume(rgw::sal::Driver*) override;

  // for lua bytecode caching
  void process_script_add(std::string script);
  int get_script_bytecode(std::string key, std::vector<char>& lua_bytecode);
};

} //namespace rgw::lua
