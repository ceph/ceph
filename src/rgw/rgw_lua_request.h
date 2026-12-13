#pragma once

#include <functional>
#include <string>
#include "rgw_lua_types.h"

struct lua_State;
struct rgw_resolved_object;
class req_state;
class RGWREST;
class OpsLogSink;
class RGWOp;
class rgw_user;

namespace rgw::sal { class Object; }

namespace rgw::lua::request {

// create the request metatable
void create_top_metatable(lua_State* L, req_state* s, const char* op_name, const rgw::sal::Object* multi_delete_obj = nullptr);


// execute a lua script in the Request context
int execute(
    RGWREST* rest,
    OpsLogSink* olog,
    req_state *s, 
    RGWOp* op,
    const rgw::lua::LuaCodeType& code,
    const rgw::sal::Object* multi_delete_obj = nullptr);

int execute(
    RGWREST* rest,
    OpsLogSink* olog,
    req_state *s, 
    RGWOp* op,
    const rgw::lua::LuaCodeType& code,
    int& script_return_code,
    const rgw::sal::Object* multi_delete_obj = nullptr);

int execute(RGWREST* rest, OpsLogSink* olog, req_state* s, RGWOp* op,
    const rgw::lua::LuaCodeType& code, int& script_return_code,
    const std::move_only_function<void(lua_State *) const>& configure_path, const rgw_user* user,
    const rgw::sal::Object* multi_delete_obj = nullptr,
    const rgw_resolved_object* native_object = nullptr);
} // namespace rgw::lua::request
