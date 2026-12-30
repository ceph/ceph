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
    bool erased = false;
    std::uint64_t erased_gen = 0;
  };

  struct KeyHash {
    using transparent_key_equal = std::equal_to<>;
    std::size_t operator()(std::string_view key) const {
      return std::hash<std::string_view>{}(key);
    }
  };

  tbb::concurrent_unordered_map<std::string, backgroundMapEntry, KeyHash> map_;
  alignas(64) mutable tbb::spin_rw_mutex purge_mtx_;
  alignas(64) std::atomic<std::size_t> live_{0};
  alignas(64) std::atomic<std::size_t> dead_{0};
  std::atomic<std::uint64_t> gen_{0};

  void kill(backgroundMapEntry& e) {
    if (e.alive) {
      e.alive = false;
      e.erased = true;
      e.erased_gen = gen_.load();
      live_.fetch_sub(1, std::memory_order_relaxed);
      dead_.fetch_add(1, std::memory_order_relaxed);
    }
    e.value = BackgroundMapValue{};
  }

public:
  // Write to one element
  class accessor {
    std::shared_lock<tbb::spin_rw_mutex> purge_lock_;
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
      if (purge_lock_.owns_lock()) {
        purge_lock_.unlock();
      }
    }
  };

  // Read from one element
  class const_accessor {
    std::shared_lock<tbb::spin_rw_mutex> purge_lock_;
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
      if (purge_lock_.owns_lock()) {
        purge_lock_.unlock();
      }
    }
  };

  bool insert(accessor& a, std::string_view key) {
    std::shared_lock l(purge_mtx_);
    auto it = map_.emplace(std::piecewise_construct,
      std::forward_as_tuple(key), std::forward_as_tuple()).first;
    a.lock_.acquire(it->second.mtx, true);
    a.purge_lock_ = std::move(l);
    a.entry_ = &it->second;
    bool fresh = !it->second.alive;
    if (fresh) {
      it->second.alive = true;
      live_.fetch_add(1, std::memory_order_relaxed);
      if (it->second.erased) {
        it->second.erased = false;
        dead_.fetch_sub(1, std::memory_order_relaxed);
      }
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
    std::shared_lock l(purge_mtx_);
    auto it = map_.find(key);
    if (it == map_.end()) {
      return false;
    }
    a.lock_.acquire(it->second.mtx, true);
    if (!it->second.alive) {
      a.lock_.release();
      return false;
    }
    a.purge_lock_ = std::move(l);
    a.entry_ = &it->second;
    return true;
  }

  bool find(const_accessor& a, std::string_view key) const {
    std::shared_lock l(purge_mtx_);
    auto it = map_.find(key);
    if (it == map_.end()) {
      return false;
    }
    a.lock_.acquire(it->second.mtx, false);
    if (!it->second.alive) {
      a.lock_.release();
      return false;
    }
    a.purge_lock_ = std::move(l);
    a.entry_ = &it->second;
    return true;
  }

  bool erase(std::string_view key) {
    std::shared_lock pl(purge_mtx_);
    auto it = map_.find(key);
    if (it == map_.end()) {
      return false;
    }
    tbb::spin_rw_mutex::scoped_lock l(it->second.mtx, true);
    const bool was = it->second.alive;
    kill(it->second);
    return was;
  }

  // Erase the element held by the accessor and release its lock
  void erase(accessor& a) {
    if (!a.entry_) {
      return;
    }
    kill(*a.entry_);
    a.release();
  }

  std::size_t size() const {
    return live_.load(std::memory_order_relaxed);
  }

  bool empty() const {
    return size() == 0;
  }

  std::size_t dead() const {
    return dead_.load(std::memory_order_relaxed);
  }

  std::size_t capacity_used() const {
    std::shared_lock l(purge_mtx_);
    return map_.size();
  }

  std::size_t purge(std::size_t min_dead = 1024) {
    const auto gen = ++gen_;
    const auto dead = dead_.load(std::memory_order_relaxed);
    if (dead <= min_dead || dead <= size()) {
      return 0;
    }
    std::unique_lock l(purge_mtx_);
    std::size_t removed = 0;
    for (auto it = map_.begin(); it != map_.end();) {
      const auto& e = it->second;
      if (e.erased && e.erased_gen + 2 <= gen) {
        it = map_.unsafe_erase(it);
        ++removed;
      } else {
        ++it;
      }
    }
    dead_.fetch_sub(removed, std::memory_order_relaxed);
    return removed;
  }

  bool next(const std::string* prev, std::string& key, BackgroundMapValue& value) const {
    std::shared_lock pl(purge_mtx_);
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
    std::shared_lock pl(purge_mtx_);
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
