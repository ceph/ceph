// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <string>
#include <vector>

#include "include/common_fwd.h"

struct EntityName;
class KeyServer;
struct entity_addr_t;
struct MonCap;
struct MonCommand;

/**
 * The description of the manager command a monitor forwards for a prefix.
 *
 * The manager runs the command whose own prefix is the one sent: a module
 * command, or a built-in one. A prefix that only begins another command's
 * runs nothing there. So a forwarded command is checked against the first
 * description whose prefix equals the one sent, in the order the manager
 * published them, and not against the first one that starts with it.
 *
 * @return the description, or nullptr if no command has that prefix
 */
const MonCommand *mgr_command_for_prefix(const std::string& prefix,
                                         const std::vector<MonCommand>& cmds);

/**
 * The description of the command a monitor checks for a prefix.
 *
 * The monitor's services run the command whose own prefix is the one sent,
 * so that command is checked, and not the first one whose description starts
 * with it: the first of cmds whose prefix equals the one sent; else, as
 * before, the first of cmds whose description starts with it (a description
 * may go on with words its handler does not compare); else mgr_cmd, the
 * manager's command with that prefix. A manager command that a monitor
 * command's name begins with is therefore not forwarded, as before.
 *
 * @param cmds the monitor's commands, in order
 * @param mgr_cmd the manager's command, from mgr_command_for_prefix(), or
 *                nullptr
 * @return the description, or nullptr if none matches
 */
const MonCommand *mon_command_for_prefix(const std::string& prefix,
                                         const std::vector<MonCommand>& cmds,
                                         const MonCommand *mgr_cmd);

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
