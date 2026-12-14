/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Dongdong Tao <dongdong.tao@canonical.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <cerrno>
#include <getopt.h>
#include <linux/types.h>
#include <cstdio>
#include <sys/resource.h>

#include <cassert>
#include <cstring>
#include <ctime>
#include <iostream>
#include <map>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <queue>
#include <fstream>

#include <cstdlib>
#include <dwarf.h>
#include <elf.h>
#include <gelf.h>
#include <elfutils/libdw.h>
#include <elfutils/libdwfl.h>
#include <fcntl.h>
#include <unistd.h>
#include "bpf_ceph_types.h"
#include "dwarf_parser.h"
#include "utils.h"

using namespace std;

bool DwarfParser::die_has_loclist(Dwarf_Die *begin_die) const {
  Dwarf_Die die;
  Dwarf_Attribute loc;

  if (dwarf_child(begin_die, &die) != 0) {
    return false;
  }

  do {
    switch (dwarf_tag(&die)) {
    case DW_TAG_formal_parameter:
    case DW_TAG_variable:
        if (dwarf_attr_integrate(&die, DW_AT_location, &loc)) {
          unsigned int form = dwarf_whatform(&loc);
          if (form == DW_FORM_sec_offset || form == DW_FORM_loclistx)
            return true;
        }
        break;
    default:
        if (dwarf_haschildren(&die))
          if (die_has_loclist(&die)) {
            return true;
          }
        break;
    }
  } while (dwarf_siblingof(&die, &die) == 0);

  return false;
}

bool DwarfParser::has_loclist() const {
  assert(cur_cu);
  return die_has_loclist(cur_cu);
}

bool DwarfParser::func_entrypc(Dwarf_Die *func, Dwarf_Addr *addr) {
  assert(func);

  *addr = 0;

  if (dwarf_entrypc(func, addr) == 0 && *addr != 0) {
    return true;
  }

  Dwarf_Addr base = 0, start = 0, end = 0;
  if (dwarf_ranges(func, 0, &base, &start, &end) > 0 && start != 0 &&
      dwarf_haspc(func, start) == 1) {
    *addr = start;
    return true;
  }

  return false;
}

Dwarf_Die *DwarfParser::resolve_typedecl(Dwarf_Die *type) {
  const char *name = dwarf_diename(type);
  if (!name) return nullptr;

  string type_name = cache_type_prefix(type) + string(name);

  for (auto &p : global_type_cache) {
    auto& cus = p.second;
    for (auto i = cus.begin(); i != cus.end(); ++i) {
      auto &v = i->second;
      if (v.find(type_name) != v.end()) return &(v[type_name]);
    }
  }

  cerr << "Couldn't resolve type " << type_name << endl; 

  return nullptr;
}

const char *DwarfParser::cache_type_prefix(Dwarf_Die *type) const {
  switch (dwarf_tag(type)) {
  case DW_TAG_enumeration_type:
    return "enum ";
  case DW_TAG_structure_type:
  case DW_TAG_class_type:
    // treating struct/class as equals
    return "struct ";
  case DW_TAG_union_type:
    return "union ";
  }
  return "";
}

int DwarfParser::iterate_types_in_cu(mod_cu_type_cache_t & mcu, Dwarf_Die *cu_die) {
  assert(cu_die);
  assert(dwarf_tag(cu_die) == DW_TAG_compile_unit ||
         dwarf_tag(cu_die) == DW_TAG_type_unit ||
         dwarf_tag(cu_die) == DW_TAG_partial_unit);

  if (dwarf_tag(cu_die) == DW_TAG_partial_unit) return DWARF_CB_OK;

  cu_type_cache_t &v = mcu[cu_die->addr];
  // TODO inner types process
  // bool has_inner_types = dwarf_srclang(cu_die) == DW_LANG_C_plus_plus;

  int rc = DWARF_CB_OK;
  Dwarf_Die die;

  if (dwarf_child(cu_die, &die) != 0) return rc;

  do
    /* We're only currently looking for named types,
     * although other types of declarations exist */
    switch (dwarf_tag(&die)) {
    case DW_TAG_base_type:
    case DW_TAG_enumeration_type:
    case DW_TAG_structure_type:
    case DW_TAG_class_type:
    case DW_TAG_typedef:
    case DW_TAG_union_type: {
        const char *name = dwarf_diename(&die);
        if (!name || dwarf_hasattr(&die, DW_AT_declaration)
            /*TODO || has_only_decl_members(die)*/)
          continue;
        string type_name = cache_type_prefix(&die) + string(name);
        if (v.find(type_name) == v.end()) v[type_name] = die;

      }

      break;

    case DW_TAG_namespace:
      break;
    case DW_TAG_imported_unit:
      break;
    }
  while (rc == DWARF_CB_OK && dwarf_siblingof(&die, &die) == 0);

  return rc;
}

void DwarfParser::traverse_module(Dwfl_Module *mod, Dwarf *dw, bool want_type) {
  assert(dw && mod);

  Dwarf_Off off = 0;
  size_t cuhl;
  Dwarf_Off noff;

  mod_cu_type_cache_t &mcu = global_type_cache[mod];
  while (dwarf_nextcu(dw, off, &noff, &cuhl, nullptr, nullptr, nullptr) == 0) {
    Dwarf_Die die_mem;
    Dwarf_Die *die;
    die = dwarf_offdie(dw, off + cuhl, &die_mem);
    /* Skip partial units. */
    if (dwarf_tag(die) == DW_TAG_compile_unit) {
      iterate_types_in_cu(mcu, die);
    }
    off = noff;
  }

  if (want_type) {
    // Process type units.
    Dwarf_Off off = 0;
    size_t cuhl;
    Dwarf_Off noff;
    uint64_t type_signature;
    while (dwarf_next_unit(dw, off, &noff, &cuhl, nullptr, nullptr, nullptr, nullptr,
                           &type_signature, nullptr) == 0) {
      Dwarf_Die die_mem;
      Dwarf_Die *die;
      die = dwarf_offdie_types(dw, off + cuhl, &die_mem);
      if (dwarf_tag(die) == DW_TAG_type_unit) iterate_types_in_cu(mcu, die);
      off = noff;
    }
  }
}

bool DwarfParser::find_param(Dwarf_Die *func, const string &symbol,
                             Dwarf_Die *vardie) {
  return dwarf_getscopevar(func, 1, symbol.c_str(), 0, nullptr, 0, 0, vardie) >= 0;
}

Dwarf_Attribute *DwarfParser::find_func_frame_base(
    Dwarf_Die *func, Dwarf_Attribute *fb_attr_mem) {
  assert(dwarf_tag(func) == DW_TAG_subprogram);

  Dwarf_Attribute *fb_attr = nullptr;
  fb_attr = dwarf_attr_integrate(func, DW_AT_frame_base, fb_attr_mem);
  return fb_attr;
}

bool DwarfParser::translate_param_location(Dwarf_Die *func,
                                           const string &symbol, Dwarf_Addr pc,
                                           Dwarf_Die &vardie, VarLocation &varloc) {
  if (!find_param(func, symbol, &vardie)) {
    cerr << "Error: failed to find param " << symbol << endl;
    return false;
  }
  Dwarf_Attribute fb_attr_mem;
  Dwarf_Attribute *fb_attr = find_func_frame_base(func, &fb_attr_mem);

  // Assume the vardie must have a DW_AT_location
  Dwarf_Attribute loc_attr;
  if (dwarf_attr_integrate(&vardie, DW_AT_location, &loc_attr) == nullptr) {
    cerr << "Error: failed to get DW_AT_location for param " << symbol << endl;
    return false;
  }

  Dwarf_Op *expr = nullptr;
  size_t len = 0;
  int r = dwarf_getlocation_addr(&loc_attr, pc, &expr, &len, 1);
  if (r != 1 || expr == nullptr || len == 0) {
    cerr << "Error: failed to get location expr for param " << symbol << endl;
    return false;
  }

  varloc = {};
  return translate_expr(fb_attr, expr, len, pc, varloc);
}

bool DwarfParser::find_prologue(Dwarf_Die *func, Dwarf_Addr &pc) {
  Dwarf_Addr entrypc;
  const char *raw_name = dwarf_diename(func);
  string funcname = raw_name ? raw_name : "<unknown>";
  if (func_entrypc(func, &entrypc) == false) {
    // Expected for LTO abstract instances, which carry no pc range;
    // the caller skips them and picks up the concrete instance.
    debug_print("No entry pc for ", funcname, ", skipping\n");
    return false;
  }

  int dwbias = 0;
  entrypc += dwbias;

  // identify whether it's compiled with -O2 -g
  if (has_loclist()) {
    pc = entrypc;
    return true;
  }

  Dwarf_Addr *bkpts = nullptr;
  int bcnt = dwarf_entry_breakpoints(func, &bkpts);
  if (bcnt <= 0) {
    cerr << "Couldn't find prologue for function " << funcname << endl;
    return false;
  }

  if (bcnt > 1) {
    debug_print("Found more than 1 prologue for function ", funcname, "\n");
  }
  pc = bkpts[0];
  free(bkpts);
  debug_print("prologue is at ", pc, "\n");
  return true;
}

bool DwarfParser::dwarf_die_type(Dwarf_Die *die, Dwarf_Die *typedie_mem) const {
  Dwarf_Attribute attr_mem, *attr;
  attr = dwarf_attr_integrate(die, DW_AT_type, &attr_mem);
  Dwarf_Die *tmpdie = dwarf_formref_die(attr, typedie_mem);
  if (tmpdie != nullptr && dwarf_tag(tmpdie) == DW_TAG_unspecified_type) {
    debug_print("detects unspecified type\n");
    return false;
  } else if (tmpdie == nullptr) {
    debug_print("no type detected\n");
    return false;
  }
  return true;
}

Dwarf_Die * DwarfParser::dwarf_attr_die(Dwarf_Die *die, unsigned int attr_flag, Dwarf_Die *result)
{
  Dwarf_Attribute attr_mem, *attr;
  attr = dwarf_attr_integrate(die, attr_flag, &attr_mem);
  if (dwarf_formref_die(attr, result) != nullptr) {
    // Get the actual DIE type
    if (attr_flag == DW_AT_type) {
      Dwarf_Attribute sigm;
      Dwarf_Attribute *sig = dwarf_attr(result, DW_AT_signature, &sigm);
      if (sig != nullptr) {
        result = dwarf_formref_die(sig, result);
      }

      // A DW_AT_signature might point to a type_unit, then
      // the actual type DIE we want is the first child.
      if (result != nullptr && dwarf_tag(result) == DW_TAG_type_unit) {
        dwarf_child(result, result);
      }
    }
    return result;
  }
  return nullptr;
}

bool DwarfParser::find_class_member(Dwarf_Die *vardie, Dwarf_Die *typedie,
                                    const string &member, int &offset) {
  auto eval_member_location = [&](Dwarf_Die *d, int &out_off) -> bool {
    Dwarf_Attribute attr;
    if (dwarf_attr_integrate(d, DW_AT_data_member_location, &attr) == nullptr) {
      return false;
    }
    Dwarf_Op *expr = nullptr;
    size_t len = 0;
    VarLocation varloc{};
    if (dwarf_getlocation(&attr, &expr, &len) != 0 ||
        expr == nullptr || len == 0 ||
        !translate_expr(nullptr, expr, len, 0, varloc)) {
      return false;
    }
    out_off = varloc.offset;
    return true;
  };

  std::queue<std::pair<Dwarf_Die, int>> die_queue;
  std::unordered_set<const void *> visited;
  die_queue.push({*typedie, 0});

  while (!die_queue.empty()) {
    auto [cur_die, base_off] = die_queue.front();
    die_queue.pop();

    if (dwarf_peel_type(&cur_die, &cur_die) != 0) {
      continue;
    }

    if (dwarf_hasattr(&cur_die, DW_AT_declaration)) {
      Dwarf_Die *resolved = resolve_typedecl(&cur_die);
      if (resolved == nullptr) {
        continue;
      }
      cur_die = *resolved;
    }
    int cur_tag = dwarf_tag(&cur_die);

    if (!visited.insert(cur_die.addr).second) {
      continue;
    }

    Dwarf_Die die;
    if (dwarf_child(&cur_die, &die) != 0) {
      // Empty class/base has no child DIEs; continue searching remaining bases.
      continue;
    }

    do {
      int tag = dwarf_tag(&die);
      if (tag == DW_TAG_inheritance) {
        Dwarf_Die inheritee;
        if (!dwarf_attr_die(&die, DW_AT_type, &inheritee)) {
          continue;
        }
        int inh_off = 0;
        if (dwarf_hasattr_integrate(&die, DW_AT_data_member_location)) {
          if (!eval_member_location(&die, inh_off)) {
            continue;
          }
        } else if (dwarf_hasattr_integrate(&die, DW_AT_virtuality)) {
          continue;
        }
        die_queue.push({inheritee, base_off + inh_off});
      } else if (tag == DW_TAG_member) {
        const char *name = dwarf_diename(&die);
        if (name == nullptr || name != member) {
          continue;
        }
        *vardie = die;
        if (dwarf_hasattr_integrate(vardie, DW_AT_data_member_location)) {
          int mem_off = 0;
          if (!eval_member_location(vardie, mem_off)) {
            cerr << "Error: failed to get location of attr for field " << member << endl;
            return false;
          }
          offset = base_off + mem_off;
          return true;
        } else if (cur_tag == DW_TAG_union_type &&
                   !dwarf_hasattr(vardie, DW_AT_declaration)) {
          offset = base_off;
          return true;
        } else if (dwarf_hasattr_integrate(vardie, DW_AT_data_bit_offset)) {
          cerr << "Error: unsupported bitfield member " << member << endl;
          return false;
        }
        return false;
      }
    } while (dwarf_siblingof(&die, &die) == 0);
  }

  return false;
}

bool DwarfParser::translate_fields(Dwarf_Die *vardie, Dwarf_Die *typedie,
                                   const vector<string> &fields,
                                   vector<Field> &res) {
  int i = 1;
  for (auto &x : res) {
    x.pointer = false;
    x.offset = 0;
  }
  while (i < (int)fields.size()) {
    switch (dwarf_tag(typedie)) {
    case DW_TAG_typedef:
    case DW_TAG_const_type:
    case DW_TAG_volatile_type:
    case DW_TAG_restrict_type:
        /* Just iterate on the referent type.  */
        if (!dwarf_die_type(typedie, typedie)) {
          cerr << "Error: failed to resolve underlying type for field " << fields[i] << endl;
          return false;
        }
        break;

    case DW_TAG_reference_type:
    case DW_TAG_rvalue_reference_type:
        res[i].pointer = true;
        if (!dwarf_die_type(typedie, typedie)) {
          cerr << "Error: failed to resolve referent type for field " << fields[i] << endl;
          return false;
        }
        break;
    case DW_TAG_pointer_type:
        /* A pointer with no type is a void* -- can't dereference it. */
        if (!dwarf_hasattr_integrate(typedie, DW_AT_type) ||
            !dwarf_die_type(typedie, typedie)) {
          cerr << "Error: cannot dereference pointer at field " << fields[i] << endl;
          return false;
        }
        res[i].pointer = true;
        break;
    case DW_TAG_array_type:
        cerr << "Error: unsupported array type at field " << fields[i] << endl;
        return false;
    case DW_TAG_structure_type:
    case DW_TAG_union_type:
    case DW_TAG_class_type: {
        if (dwarf_hasattr(typedie, DW_AT_declaration)) {
          Dwarf_Die *tmpdie = resolve_typedecl(typedie);
          if (tmpdie == nullptr) {
            cerr << "Error: couldn't resolve type at field " << fields[i] << endl;
            return false;
          }

          *typedie = *tmpdie;
        }
        int member_offset = 0;
        if (!find_class_member(vardie, typedie, fields[i], member_offset)) {
          cerr << "Error: failed to find class member " << fields[i] << endl;
          return false;
        }
        res[i].offset = member_offset;

        ++i;
        if (i < (int)fields.size() && !dwarf_die_type(vardie, typedie)) {
          cerr << "Error: failed to resolve type of field " << fields[i - 1] << endl;
          return false;
        }
      } break;
    case DW_TAG_enumeration_type:
    case DW_TAG_base_type:
        cerr << "Error: invalid member access on enum or base type at field " << fields[i] << endl;
        return false;
    default:
        cerr << "Error: unexpected type at field " << fields[i] << endl;
        return false;
    }
  }
  return true;
}

bool DwarfParser::filter_func(const string &funcname) {
  for (auto x : probes) {
    size_t found = x.first.find_last_of(":");
    string name = x.first.substr(found + 1);
    if (funcname == name) return true;
  }
  return false;
}

bool DwarfParser::filter_cu(const string &unitname) {
  size_t found = unitname.find_last_of("/");
  string name = unitname.substr(found + 1);

  for (auto x : probe_units) {
    if (x == name) return true;
  }
  return false;
}

// implement the callback function handle_attr
int handle_attr(Dwarf_Attribute *attr, void *data) {
  (void)data;
  unsigned int code = dwarf_whatattr(attr);
  unsigned int form = dwarf_whatform(attr);
  // print code name and form name
  debug_print("  code: ", DwarfParser::dwarf_attr_string(code), ", form: ", DwarfParser::dwarf_form_string(form), "\n");
  return 0;
}

bool DwarfParser::vaddr_to_file_offset(Dwarf_Addr pc, Dwarf_Addr &offset) const {
  assert(cur_mod != nullptr);
  GElf_Addr elf_bias = 0;
  Elf *elf = dwfl_module_getelf(cur_mod, &elf_bias);
  if (!elf) {
    cerr << "dwfl_module_getelf failed for " << cur_mod_name << endl;
    return false;
  }

  size_t phnum = 0;
  if (elf_getphdrnum(elf, &phnum) != 0) {
    cerr << "elf_getphdrnum failed for " << cur_mod_name << endl;
    return false;
  }

  Dwarf_Addr vaddr = pc + cur_mod_bias - elf_bias;
  for (size_t i = 0; i < phnum; ++i) {
    GElf_Phdr phdr;
    if (!gelf_getphdr(elf, i, &phdr)) {
      continue;
    }
    if (phdr.p_type == PT_LOAD && (phdr.p_flags & PF_X) &&
        vaddr >= phdr.p_vaddr && vaddr < phdr.p_vaddr + phdr.p_filesz) {
      offset = vaddr - phdr.p_vaddr + phdr.p_offset;
      return true;
    }
  }

  cerr << "failed to map virtual address 0x" << hex << vaddr << dec
       << " to ELF file offset in " << cur_mod_name << endl;
  return false;
}

int handle_function(Dwarf_Die *die, void *data) {
  assert(data != nullptr);
  DwarfParser *dp = static_cast<DwarfParser *>(data);
  const char *funcname = dwarf_diename(die);
  if (!funcname || !dp->filter_func(funcname)) return 0;
  Dwarf_Die func_abstract = *die;
  // in case of compiler's lto optimization, need to find the abstract function die 
  // in the source code module
  if (dwarf_hasattr(die, DW_AT_abstract_origin)) {
    Dwarf_Attribute attr_mem;
    Dwarf_Attribute *tmpattr =
        dwarf_attr_integrate(die, DW_AT_abstract_origin, &attr_mem);
    Dwarf_Die tmp;
    if (dwarf_formref_die(tmpattr, &tmp) != nullptr) func_abstract = tmp;
  }

  Dwarf_Die func_spec = func_abstract;
  if (dwarf_hasattr(&func_abstract, DW_AT_specification)) {
    Dwarf_Attribute attr_mem;
    Dwarf_Attribute *tmpattr =
        dwarf_attr_integrate(&func_abstract, DW_AT_specification, &attr_mem);
    Dwarf_Die tmp;
    if (dwarf_formref_die(tmpattr, &tmp) != nullptr) func_spec = tmp;
  }
  Dwarf_Die *scopes = nullptr;
  int nscopes = dwarf_getscopes_die(&func_spec, &scopes);
  
  string fullname = funcname;

  if (nscopes > 1 && scopes != nullptr) {
    string scopename;
    if (dwarf_tag(&scopes[1]) == DW_TAG_class_type ||
                    dwarf_tag(&scopes[1]) == DW_TAG_structure_type) {
      if (const char *name = dwarf_diename(&scopes[1])) scopename = name;
    }
    if (!scopename.empty()) {
      fullname = scopename + "::" + fullname;
    }
  }
  free(scopes);

  if (dp->probes.find(fullname) == dp->probes.end()) {
    return 0;
  }

  // TODO Need to find all the instances of the inlined function, now we just filter those inline function
  if (dwarf_func_inline(die) != 0) {
     // Refer to elfutils/tests: we can iterate all inlined instances via below function
     // dwarf_func_inline_instances(die, &handle_instance, nullptr);
     return 0;
  } 
  
  if (dwarf_getattrs(die, handle_attr, nullptr, 0) != 1) {
    cerr << "dwarf_getattrs failed" << endl;
  }

  // TODO need to check if the class name matches
  Dwarf_Addr pc;
  if (!dp->find_prologue(die, pc)) {
    // LTO optimization will not generate the low_pc/high_pc/rangs for the abstract function
    return 0;
  }
  Dwarf_Addr file_offset = 0;
  if (!dp->vaddr_to_file_offset(pc, file_offset)) {
    return DWARF_CB_ABORT;
  }
  auto &func2pc = dp->mod_func2pc[dp->cur_mod_name];
  func2pc[fullname] = file_offset;

  auto &func2vf = dp->mod_func2vf[dp->cur_mod_name];
  auto &vf = func2vf[fullname];
  auto arr = dp->probes[fullname];
  vf.resize(arr.size());

  for (int i = 0; i < (int)arr.size(); ++i) {
    string varname = arr[i][0];
    Dwarf_Die vardie, typedie;
    VarLocation varloc;
    if (!dp->translate_param_location(die, varname, pc, vardie, varloc)) {
      return DWARF_CB_ABORT;
    }
    vf[i].varloc = varloc;

    vf[i].fields.assign(arr[i].size(), Field{});
    if (arr[i].size() > 1) {
      if (!dp->dwarf_die_type(&vardie, &typedie)) {
        cerr << "Error: failed to resolve type for param " << varname
             << " in " << fullname << endl;
        return DWARF_CB_ABORT;
      }
      if (!dp->translate_fields(&vardie, &typedie, arr[i], vf[i].fields)) {
        return DWARF_CB_ABORT;
      }
    }
  }
  return DWARF_CB_OK;
}

bool DwarfParser::translate_expr(Dwarf_Attribute *fb_attr,
                                 const Dwarf_Op *expr, size_t exprlen,
                                 Dwarf_Addr pc, VarLocation &varloc) {
  assert(expr != nullptr && exprlen > 0);
  if (exprlen != 1) {
    cerr << "Error: unsupported multi-op DWARF expression (len=" << exprlen
         << ", first atom=0x" << std::hex << static_cast<unsigned>(expr[0].atom)
         << std::dec << ")" << endl;
    return false;
  }

  int atom = expr->atom;

  switch (atom) {
  case DW_OP_reg0 ... DW_OP_reg31:
      varloc.reg = expr->atom - DW_OP_reg0;
      break;

  case DW_OP_regx:
      varloc.reg = static_cast<int>(expr->number);
      break;

  case DW_OP_breg0 ... DW_OP_breg31:
      varloc.reg = expr->atom - DW_OP_breg0;
      varloc.offset = static_cast<int>(static_cast<Dwarf_Sword>(expr->number));
      varloc.stack = true;
      break;

  case DW_OP_bregx:
      varloc.reg = static_cast<int>(expr->number);
      varloc.offset = static_cast<int>(static_cast<Dwarf_Sword>(expr->number2));
      varloc.stack = true;
      break;

  case DW_OP_fbreg: {
      Dwarf_Op *fb_expr = nullptr;
      size_t fb_exprlen = 0;
      int res = fb_attr ? dwarf_getlocation_addr(fb_attr, pc, &fb_expr, &fb_exprlen, 1) : -1;
      if (res != 1 || fb_expr == nullptr || fb_exprlen == 0) {
        cerr << "Error: translate_expr failed to get fb_expr" << endl;
        return false;
      }

      if (!translate_expr(nullptr, fb_expr, fb_exprlen, pc, varloc)) {
        return false;
      }
      varloc.offset += static_cast<int>(static_cast<Dwarf_Sword>(expr->number));
      varloc.stack = true;
    } break;

  case DW_OP_call_frame_cfa: {
      Dwarf_Op *cfa_ops = nullptr;
      size_t cfa_nops = 0;
      // Try .debug_frame first
      Dwarf_Frame *frame = nullptr;
      if (cfi_debug != nullptr) {
        Dwarf_Addr cfi_pc = pc + cur_mod_bias - cfi_debug_bias;
        if (dwarf_cfi_addrframe(cfi_debug, cfi_pc, &frame) == 0) {
          if (dwarf_frame_cfa(frame, &cfa_ops, &cfa_nops) != 0) {
            cfa_ops = nullptr;
            cfa_nops = 0;
          }
        } else {
          cerr << "dwarf_frame_cfa add debug frame failed" << endl;
        }
      }

      if ((cfa_ops == nullptr || cfa_nops == 0) && cfi_eh != nullptr) {
        free(frame);
        frame = nullptr;
        Dwarf_Addr cfi_pc = pc + cur_mod_bias - cfi_eh_bias;
        if (dwarf_cfi_addrframe(cfi_eh, cfi_pc, &frame) == 0) {
          if (dwarf_frame_cfa(frame, &cfa_ops, &cfa_nops) != 0) {
            cfa_ops = nullptr;
            cfa_nops = 0;
          }
        } else {
          cerr << "dwarf_frame_cfa add eh frame failed" << endl;
        }
      }

      if (cfa_ops == nullptr || cfa_nops == 0) {
        free(frame);
        cerr << "Error: failed to resolve CFA for DW_OP_call_frame_cfa" << endl;
        return false;
      }
      bool ok = translate_expr(nullptr, cfa_ops, cfa_nops, pc, varloc);
      free(frame);
      return ok;
    } break;

  case DW_OP_plus_uconst:
      varloc.offset = static_cast<int>(expr->number);
      break;

  default:
      cerr << "Error: unsupported DWARF expression opcode 0x" << std::hex
           << static_cast<unsigned>(atom) << std::dec << endl;
      return false;
  }
  return true;
}

void DwarfParser::set_debuginfo_path(const string &path) {
  debuginfo_path = path;
  if (!debuginfo_path.empty()) {
    debuginfo_path_ptr = debuginfo_path.data();
    dwfl_callbacks.debuginfo_path = &debuginfo_path_ptr;
  } else {
    debuginfo_path_ptr = nullptr;
    dwfl_callbacks.debuginfo_path = nullptr;
  }
}

Dwfl *DwarfParser::create_dwfl(const char *fname) {
  Dwfl *dwfl = dwfl_begin(&dwfl_callbacks);
  if (!dwfl) return nullptr;

  if (dwfl_report_offline(dwfl, fname, fname, -1) == nullptr) {
    cerr << "dwfl_report_offline open dwfl failed" << endl;
    dwfl_end(dwfl);
    return nullptr;
  }
  dwfl_report_end(dwfl, nullptr, nullptr);

  return dwfl;
}


int preprocess_module(Dwfl_Module *dwflmod, void **userdata,
                         const char *name, Dwarf_Addr base, void *arg) {
  (void)userdata;
  (void)name;
  (void)base;

  DwarfParser *dp = static_cast<DwarfParser *>(arg);
  assert(dwflmod != nullptr && dp != nullptr);

  dp->cur_mod = dwflmod;
  const char* mod_path = dwfl_module_info(dwflmod, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr);
  if (!mod_path) return DWARF_CB_ABORT;
  dp->cur_mod_name = get_basename(mod_path);
  Dwarf_Addr modbias;
  Dwarf *dwarf = dwfl_module_getdwarf(dwflmod, &modbias);

  if (!dwarf) {
    cerr << "Error: no DWARF debug info for " << mod_path
         << "; install the ceph debuginfo/dbgsym package" << endl;
    return DWARF_CB_ABORT;
  }


  dp->traverse_module(dwflmod, dwarf, true); 
  return DWARF_CB_OK;
}


int handle_module(Dwfl_Module *dwflmod, void **userdata,
                         const char *name, Dwarf_Addr base, void *arg) {
  (void)userdata;
  (void)name;
  (void)base;

  DwarfParser *dp = static_cast<DwarfParser *>(arg);
  assert(dwflmod != nullptr && dp != nullptr);

  dp->cur_mod = dwflmod;
  const char* mod_path = dwfl_module_info(dwflmod, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr);
  if (!mod_path) return DWARF_CB_ABORT;
  dp->cur_mod_name = get_basename(mod_path);
  Dwarf_Addr modbias;
  Dwarf *dwarf = dwfl_module_getdwarf(dwflmod, &modbias);

  if (!dwarf) {
    cerr << "Error: no DWARF debug info for " << mod_path
         << "; install the ceph debuginfo/dbgsym package" << endl;
    return DWARF_CB_ABORT;
  }
  dp->cur_mod_bias = modbias;
  dp->cfi_debug = dwfl_module_dwarf_cfi(dwflmod, &dp->cfi_debug_bias);
  dp->cfi_eh = dwfl_module_eh_cfi(dwflmod, &dp->cfi_eh_bias);

  int start_time = clock();

  Dwarf_Off offset = 0;
  Dwarf_Off next_offset;
  size_t header_size;
  Dwarf_Die cu_die;

  while (dwarf_nextcu(dwarf, offset, &next_offset, &header_size, nullptr,
                      nullptr, nullptr) == 0) {
    if (dwarf_offdie(dwarf, offset + header_size, &cu_die) != nullptr) {
      string cu_name = dwarf_diename(&cu_die) ?: "<unknown>";
      if (dp->filter_cu(cu_name) || cu_name == "<artificial>") {
        dp->cur_cu = &cu_die;
        if (dwarf_getfuncs(&cu_die, (int (*)(Dwarf_Die *, void *))handle_function,
                           dp, 0) != 0) {
          dp->cur_cu = nullptr;
          return DWARF_CB_ABORT;
        }
      }
    }
    offset = next_offset;
  }
  dp->cur_cu = nullptr;
  int end_process_funcs_time = clock();
  double elapsed_sec = (double)(end_process_funcs_time - start_time) / CLOCKS_PER_SEC;
  debug_print("handle_module ", dp->cur_mod_name, " processing time: ", elapsed_sec, " seconds\n");

  return DWARF_CB_OK;
}

bool DwarfParser::parse() {
  if (dwfls.empty()) return false;
  for (auto dwfl: dwfls) {
    if (dwfl_getmodules(dwfl, preprocess_module, this, 0) != 0) {
      return false;
    }
  }
  for (auto dwfl: dwfls) {
    if (dwfl_getmodules(dwfl, handle_module, this, 0) != 0) {
      return false;
    }
  }
  return true;
}

bool DwarfParser::add_module(const string &path) {
  const char *fname = path.c_str();
  if (access(fname, R_OK) != 0) {
    cerr << "cannot open input file " << fname << endl;
    return false;
  }

  Dwfl *dwfl = create_dwfl(fname);
  if (dwfl == nullptr) return false;
  dwfls.push_back(dwfl);
  return true;
}

DwarfParser::DwarfParser(probes_t ps, vector<string> pus)
    : probe_units(std::move(pus)),
      probes(std::move(ps)) {
}

DwarfParser::~DwarfParser() {
  for (auto *dwfl : dwfls) {
    dwfl_end(dwfl);
  }
}

const char* DwarfParser::dwarf_attr_string(unsigned int attrnum) {
  switch (attrnum) {
  #define DWARF_ONE_KNOWN_DW_AT(NAME, CODE) case CODE: return  "DW_AT_"#NAME;
  DWARF_ALL_KNOWN_DW_AT
  #undef DWARF_ONE_KNOWN_DW_AT
  default:
    return "DW_AT_<unknown>";
  }
}

const char* DwarfParser::dwarf_form_string(unsigned int form) {
  switch (form) {
  #define DWARF_ONE_KNOWN_DW_FORM(NAME, CODE) case CODE: return "DW_FORM_"#NAME;
  DWARF_ALL_KNOWN_DW_FORM
  #undef DWARF_ONE_KNOWN_DW_FORM
  default:
    return "DW_FORM_<unknown>";
  }
}
