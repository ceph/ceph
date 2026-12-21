// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <string>

#include "include/common_fwd.h"

struct EntityName;
class KeyServer;
struct entity_addr_t;
struct MonCap;
struct MonCommand;

/**
 * Whether a client's caps allow it to have a monitor forward a manager
 * command published under service "mgr", given that its monitor cap allows
 * the command.
 *
 * The manager runs a forwarded command on the monitor's own session without
 * checking it again, so the client's manager cap is applied here. A monitor
 * grant that names the service or the command, a profile's such grant
 * ("profile mgr", which the manager's modules send their commands with) and
 * "allow *" are enough by themselves. A command that only a blanket grant
 * ("allow r", "allow rw") allows also needs the client's manager cap, read
 * from the auth database, to allow it as the manager would: a module's
 * command as service "py", a built-in one as service "mgr". The monitor does
 * not know which module serves a command, so a manager grant limited to one
 * module does not count here.
 *
 * @param keys the auth database
 * @param name the client's entity name
 * @param mon_caps the client's monitor cap
 * @param cmd the command's description, as the manager published it
 * @param prefix the command prefix the client sent
 * @param args the command's arguments, as caps are matched against them
 * @param addr the client's address
 */
bool mgr_proxy_capable(CephContext *cct,
                       const KeyServer& keys,
                       const EntityName& name,
                       const MonCap& mon_caps,
                       const MonCommand& cmd,
                       const std::string& prefix,
                       const std::map<std::string, std::string>& args,
                       const entity_addr_t& addr);
