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

#include <bpf/libbpf.h>
#include <errno.h>
#include <getopt.h>
#include <stdio.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>
#include <signal.h>
#include <unistd.h>
#include <fcntl.h>
#include <dlfcn.h>
#include <link.h>
#include <dirent.h>
#include <ctype.h>

#include <algorithm>
#include <cassert>
#include <cstring>
#include <ctime>
#include <iostream>
#include <map>
#include <string>
#include <string_view>
#include <sstream>
#include <unordered_map>
#include <vector>
#include <fstream>

#include <fmt/ranges.h>

// C++ compatibility: bpftool generates skeleton code using _Bool (C99 type).
// glibc's stdbool.h defines _Bool as bool in C++ mode, but Clang's stdbool.h
// only does this when __STRICT_ANSI__ is not set. With -std=c++XX (strict mode),
// Clang defines __STRICT_ANSI__, causing _Bool to be undefined.
// This is the same fix used by Linux kernel BPF selftests.
#ifndef _Bool
#define _Bool bool
#endif
#include "radostrace.skel.h"

#include "bpf_ceph_types.h"
#include "dwarf_parser.h"
#include "utils.h"

// Ceph headers for computing struct offsets at runtime
#include "osd/osd_types.h"
#include "include/rados.h"
#include "include/buffer.h"
#include "include/scope_guard.h"

using namespace std;

using func_id_t = map<string, int>;

vector<string> probe_units = {"Objecter.cc"};

func_id_t func_id = {
      {"Objecter::_send_op", 0},
      {"Objecter::_finish_op", 20}

};


map<string, int> func_progid = {
      {"Objecter::_send_op", 0},
      {"Objecter::_finish_op", 1}

};


DwarfParser::probes_t rados_probes = {
      {"Objecter::_send_op",
       {{"op", "tid"},
        {"this", "monc", "global_id"},
        {"op", "target", "osd"},
        {"op", "target", "base_oid", "name", "_M_string_length"},
        {"op", "target", "base_oid", "name", "_M_dataplus", "_M_p"},
        {"op", "target", "flags"},
        {"op", "target", "actual_pgid", "pgid", "m_pool"},
        {"op", "target", "actual_pgid", "pgid", "m_seed"},
        {"op", "target", "acting", "_M_impl", "_M_start"},
        {"op", "target", "acting", "_M_impl", "_M_finish"},
        {"op", "ops", "m_holder", "m_start"},
        {"op", "ops", "m_holder", "m_size"}}},

      {"Objecter::_finish_op", 
       {{"op", "tid"},
        {"this", "monc", "global_id"},
        {"op", "target", "osd"}}}
};

volatile sig_atomic_t timeout_occurred = 0;
volatile sig_atomic_t stop_requested = 0;

const char *ceph_osd_op_str(int opc) {
  const char *op_str = "???";
#define GENERATE_CASE_ENTRY(op, opcode, str) case CEPH_OSD_OP_##op: op_str = str; break;
  switch (opc) {
  __CEPH_FORALL_OSD_OPS(GENERATE_CASE_ENTRY)
  }
  return op_str;
}

void set_ceph_offsets(struct radostrace_bpf *skel) {
  // buffer::raw layout (polymorphic class with vtable):
  //   offset 0:  vtable pointer (8 bytes)
  //   offset 8:  bptr_storage (sizeof(ptr_node) = 24 bytes)
  //   offset 32: char* data
  size_t raw_data_offset = sizeof(void*) + sizeof(ceph::buffer::ptr_node);

  // Set BPF global variables before loading
  skel->rodata->CEPH_OSDOP_SIZE = sizeof(OSDOp);
  skel->rodata->CEPH_EXTENT_OFFSET = offsetof(struct ceph_osd_op, extent.offset);
  skel->rodata->CEPH_EXTENT_LENGTH = offsetof(struct ceph_osd_op, extent.length);
  skel->rodata->CEPH_CLS_CLASS = offsetof(struct ceph_osd_op, cls.class_len);
  skel->rodata->CEPH_CLS_METHOD = offsetof(struct ceph_osd_op, cls.method_len);
  // buffer::list begins with buffers_t _buffers whose first member is ptr_hook _root
  // (_root.next points to the first ptr_node, or back to &_root when empty)
  skel->rodata->CEPH_BUFFER_HEAD = offsetof(OSDOp, indata);
  // ptr_node layout: ptr_hook (8 bytes), ptr::_raw (8 bytes), ptr::_off (4 bytes)
  skel->rodata->CEPH_BUFFER_RAW = sizeof(ceph::buffer::ptr_hook);
  skel->rodata->CEPH_BUFFER_OFF = sizeof(ceph::buffer::ptr_hook) + sizeof(void*);
  skel->rodata->CEPH_BUFFER_DATA = raw_data_offset;

  debug_print("Ceph struct offsets set in BPF globals:\n");
  debug_print("  CEPH_OSDOP_SIZE: ", skel->rodata->CEPH_OSDOP_SIZE, "\n");
  debug_print("  CEPH_EXTENT_OFFSET: ", skel->rodata->CEPH_EXTENT_OFFSET, "\n");
  debug_print("  CEPH_EXTENT_LENGTH: ", skel->rodata->CEPH_EXTENT_LENGTH, "\n");
  debug_print("  CEPH_BUFFER_HEAD: ", skel->rodata->CEPH_BUFFER_HEAD, "\n");
  debug_print("  CEPH_BUFFER_RAW: ", skel->rodata->CEPH_BUFFER_RAW, "\n");
  debug_print("  CEPH_BUFFER_OFF: ", skel->rodata->CEPH_BUFFER_OFF, "\n");
  debug_print("  CEPH_BUFFER_DATA: ", skel->rodata->CEPH_BUFFER_DATA,
       " (vtable@", sizeof(void*), " + bptr_storage@", sizeof(ceph::buffer::ptr_node), ")\n");
}

void fill_map_hprobes(const string& mod_path, DwarfParser &dwarfparser, struct bpf_map *hprobes) {
  string mod_basename = get_basename(mod_path);
  auto &func2vf = dwarfparser.mod_func2vf[mod_basename];
  for (auto x : func2vf) {
    string funcname = x.first;
    int key_idx = func_id[funcname];
    for (auto vf : x.second) {
      struct VarField_Kernel vfk = {};
      vfk.varloc = vf.varloc;
      debug_print("fill_map_hprobes: ",
           "function ", funcname, " var location : register ",
           vfk.varloc.reg, " offset ", vfk.varloc.offset, " stack ",
           vfk.varloc.stack, "\n");
      assert(vf.fields.size() <= std::size(vfk.fields));
      vfk.size = vf.fields.size();
      for (int i = 0; i < vfk.size; ++i) {
        vfk.fields[i] = vf.fields[i];
      }
      bpf_map__update_elem(hprobes, &key_idx, sizeof(key_idx), &vfk,
                           sizeof(vfk), 0);
      ++key_idx;
    }
  }
}

void signal_handler(int signum) {
  if (signum == SIGINT || signum == SIGTERM) {
    stop_requested = 1;
  }
}

void timeout_handler(int signum) {
  if (signum == SIGALRM) {
    timeout_occurred = 1;
  }
}

// Library discovery functions

// Find library path by parsing /proc/<pid>/maps
// This is more reliable than dlopen when targeting a specific process,
// especially for vstart clusters or containerized environments where
// libraries are loaded from non-standard paths.
string find_library_path_from_maps(const string& lib_name, int pid) {
    string maps_path = fmt::format("/proc/{}/maps", pid);
    ifstream maps_file(maps_path);

    if (!maps_file) {
        debug_print("Failed to open ", maps_path, "\n");
        return "";
    }

    string line;
    while (getline(maps_file, line)) {
        // /proc/pid/maps format: address perms offset dev inode pathname
        if (line.contains("(deleted)")) {
            continue;
        }
        size_t path_start = line.find('/');
        if (path_start == string::npos) {
            continue;
        }
        string path = line.substr(path_start);
        size_t end_pos = path.find_last_not_of(" \n\r\t");
        if (end_pos != string::npos) {
            path = path.substr(0, end_pos + 1);
        }
        if (get_basename(path) == lib_name) {
            debug_print("Found library ", lib_name, " from maps at: ", path, "\n");
            return path;
        }
    }

    debug_print("Library ", lib_name, " not found in ", maps_path, "\n");
    return "";
}

string find_library_path(const string& lib_name, int pid) {
    // When PID is specified, only accept libraries mapped by that process.
    if (pid != -1) {
        return find_library_path_from_maps(lib_name, pid);
    }

    // Try to find the library using dlopen
    void* handle = dlopen(lib_name.c_str(), RTLD_LAZY | RTLD_NOLOAD);
    if (!handle) {
        handle = dlopen(lib_name.c_str(), RTLD_LAZY);
    }

    if (handle) {
        struct link_map* link_map = nullptr;
        string path;
        if (dlinfo(handle, RTLD_DI_LINKMAP, &link_map) == 0 && link_map && link_map->l_name) {
            path = link_map->l_name;
        }
        dlclose(handle);
        if (!path.empty() && path != lib_name) {
            debug_print("Found library ", lib_name, " via dlopen at: ", path, "\n");
            return path;
        }
    }

    // Fallback: search in common library directories
    vector<string> search_dirs = {
        "./lib", "/lib", "/lib64", "/lib64/ceph",
        "/usr/lib", "/usr/lib/ceph", "/usr/lib64", "/usr/lib64/ceph",
#if defined(__aarch64__)
        "/lib/aarch64-linux-gnu", "/usr/lib/aarch64-linux-gnu",
        "/usr/lib/aarch64-linux-gnu/ceph",
#elif defined(__x86_64__)
        "/lib/x86_64-linux-gnu", "/usr/lib/x86_64-linux-gnu",
        "/usr/lib/x86_64-linux-gnu/ceph",
#endif
        "/usr/local/lib", "/usr/local/lib/ceph"
    };

    vector<string> possible_names;
    if (!lib_name.contains(".so")) {
        possible_names.push_back("lib" + lib_name + ".so");
        possible_names.push_back("lib" + lib_name + ".so.1");
        possible_names.push_back("lib" + lib_name + ".so.2");
    } else {
        possible_names.push_back(lib_name);
    }

    for (const auto& dir : search_dirs) {
        for (const auto& name : possible_names) {
            string full_path = dir + "/" + name;
            if (access(full_path.c_str(), F_OK) == 0) {
                debug_print("Found library ", lib_name, " at: ", full_path, "\n");
                return full_path;
            }
        }
    }

    return "";
}

bool check_process_library_deleted(int pid, const string& lib_name) {
    string maps_path = fmt::format("/proc/{}/maps", pid);
    ifstream maps_file(maps_path);

    if (!maps_file) {
        return false;
    }

    string line;
    bool found_deleted = false;

    while (getline(maps_file, line)) {
        if (line.contains(lib_name) && line.contains("(deleted)")) {
            found_deleted = true;
            break;
        }
    }

    maps_file.close();
    return found_deleted;
}

bool check_library_deleted(int process_id, const string& lib_name) {
    if (process_id > 0) {
        return check_process_library_deleted(process_id, lib_name);
    }

    struct stat self_mnt = {};
    bool have_self_mnt = (stat("/proc/self/ns/mnt", &self_mnt) == 0);

    DIR* proc_dir = opendir("/proc");
    if (!proc_dir) {
        cerr << "Error: Could not open /proc directory" << std::endl;
        return true;
    }

    struct dirent* entry;
    while ((entry = readdir(proc_dir)) != NULL) {
        if (entry->d_type == DT_DIR && isdigit(entry->d_name[0])) {
            int pid = stoi(entry->d_name);
            if (have_self_mnt) {
                struct stat proc_mnt = {};
                string mnt_path = fmt::format("/proc/{}/ns/mnt", pid);
                if (stat(mnt_path.c_str(), &proc_mnt) == 0 &&
                    (proc_mnt.st_dev != self_mnt.st_dev || proc_mnt.st_ino != self_mnt.st_ino)) {
                    continue;
                }
            }
            string maps_path = fmt::format("/proc/{}/maps", pid);
            ifstream maps_file(maps_path);

            if (maps_file.is_open()) {
                string line;
                bool has_lib = false;

                while (getline(maps_file, line)) {
                    if (line.contains(lib_name)) {
                        has_lib = true;
                        break;
                    }
                }

                if (has_lib && check_process_library_deleted(pid, lib_name)) {
                    closedir(proc_dir);
                    return true;
                }
                maps_file.close();
            }
        }
    }
    closedir(proc_dir);
    return false;
}

static int libbpf_print_fn(enum libbpf_print_level level, const char *format,
                           va_list args) {
  if (level == LIBBPF_DEBUG) return 0;
  return vfprintf(stderr, format, args);
}

int attach_uprobe(struct radostrace_bpf *skel,
                  DwarfParser &dp,
                  const string& path,
                  const string& funcname,
                  vector<struct bpf_link *> &links,
                  int process_id = -1,
                  int v = 0) {
  string path_basename = get_basename(path);
  auto &func2pc = dp.mod_func2pc[path_basename];
  size_t func_addr = func2pc[funcname];
  if (func_addr == 0) {
    cerr << "Error: failed to resolve " << funcname << " in " << path << std::endl;
    return -ENOENT;
  }
  string prog_name = v > 0 ? fmt::format("{}_v{}", funcname, v) : funcname;
  int prog_id = func_progid[prog_name];
  struct bpf_link *ulink = bpf_program__attach_uprobe(
      *skel->skeleton->progs[prog_id].prog,
      false /* not uretprobe */,
      process_id,  // Use the specified process ID
      path.c_str(), func_addr);
  if (!ulink) {
    cerr << "Failed to attach uprobe to " << prog_name << std::endl;
    return -errno;
  }
  links.push_back(ulink);

  if (process_id > 0) {
    debug_print("uprobe ", prog_name, " attached to process ", process_id, "\n");
  } else {
    debug_print("uprobe ", prog_name, " attached to all processes\n");
  }
  return 0;
}

int attach_retuprobe(struct radostrace_bpf *skel,
                     DwarfParser &dp,
                     const string& path,
                     const string& funcname,
                     int process_id = -1,
                     int v = 0) {
  string path_basename = get_basename(path);
  auto &func2pc = dp.mod_func2pc[path_basename];
  size_t func_addr = func2pc[funcname];
  string prog_name = v > 0 ? fmt::format("{}_v{}", funcname, v) : funcname;
  int prog_id = func_progid[prog_name];
  struct bpf_link *ulink = bpf_program__attach_uprobe(
      *skel->skeleton->progs[prog_id].prog,
      true /* uretprobe */,
      process_id,  // Use the specified process ID
      path.c_str(), func_addr);
  if (!ulink) {
    cerr << "Failed to attach uretprobe to " << prog_name << std::endl;
    return -errno;
  }

  if (process_id > 0) {
    debug_print("uretprobe ", prog_name, " attached to process ", process_id, "\n");
  } else {
    debug_print("uretprobe ", prog_name, " attached to all processes\n");
  }
  return 0;
}

static int handle_event(void *ctx, void *data, size_t size) {
    (void)ctx;
    if (size < sizeof(struct client_op_v)) return 0;
    struct client_op_v * op_v = (struct client_op_v *)data;
    string pgid = fmt::format("{:x}", op_v->m_seed);

    // Define field widths based on actual data
    struct FieldWidths {
        int pid = 8;
        int client = 8; 
        int tid = 8;
        int pool = 6;
        int pg = 4;
        int acting = 18;
        int wr = 3;
        int size = 7;
        int latency = 8;
    };
    
    static FieldWidths widths;
    static bool firsttime = true;
    
    // Compile acting OSD list
    auto* acting_end = std::find_if(std::begin(op_v->acting), std::end(op_v->acting),
                                    [](int v) { return v < 0; });
    string acting_str = fmt::format("[{}]", fmt::join(std::begin(op_v->acting), acting_end, ","));

    // Compile Ops list
    stringstream ops_list;
    bool print_offset_length = false;
    ops_list << "[";
    const __u32 ops_count = std::min<__u32>(op_v->ops_size, MAX_OPS);
    for (__u32 i = 0; i < ops_count; ++i) {
        if (i) ops_list << " ";
        if (ceph_osd_op_uses_extent(op_v->ops[i])) {
            ops_list << ceph_osd_op_str(op_v->ops[i]);
            print_offset_length = true;
        } else if (CEPH_OSD_OP_CALL == op_v->ops[i]) {
            string_view cls_name(op_v->cls_ops[i].cls_name,
                                 strnlen(op_v->cls_ops[i].cls_name, sizeof(op_v->cls_ops[i].cls_name)));
            string_view method_name(op_v->cls_ops[i].method_name,
                                    strnlen(op_v->cls_ops[i].method_name, sizeof(op_v->cls_ops[i].method_name)));
            ops_list << "call(" << cls_name << "." << method_name << ")";
        } else {
            ops_list << ceph_osd_op_str(op_v->ops[i]);
        }
    }
    ops_list << "]";
    string ops_str = ops_list.str();

    uint64_t latency_us = (op_v->finish_stamp >= op_v->sent_stamp)
        ? (op_v->finish_stamp - op_v->sent_stamp) / 1000
        : 0;
    string wr_str = (op_v->rw & CEPH_OSD_FLAG_WRITE) ? "W" : "R";

    // Standard output
    if (firsttime) {
        // Calculate field widths based on actual data from first event
        widths.pid = max(7, (int)to_string(op_v->pid).length());
        widths.client = max(7, (int)to_string(op_v->cid).length());
        widths.tid = max(7, (int)to_string(op_v->tid).length());
        widths.pool = max(5, (int)to_string(op_v->m_pool).length());
        widths.pg = max(3, (int)pgid.length());
        widths.acting = max(14, (int)acting_str.length());
        widths.wr = 3;
        widths.size = max(8, (int)to_string(op_v->length).length());
        widths.latency = max(8, (int)to_string(latency_us).length());

        // Print header using calculated widths
        printf("%*s %*s %*s %*s %*s %*s %*s %*s %*s%s\n",
               widths.pid, "pid",
               widths.client, "client",
               widths.tid, "tid",
               widths.pool, "pool",
               widths.pg, "pg",
               widths.acting, "acting",
               widths.wr, "WR",
               widths.size, "size",
               widths.latency, "latency",
               "     object[ops]");

        firsttime = false;
    }

    // Format output using calculated widths with explicit space separators
    printf("%*u %*llu %*llu %*llu %*s %*s %*s %*llu %*llu",
           widths.pid, static_cast<unsigned>(op_v->pid),
           widths.client, static_cast<unsigned long long>(op_v->cid),
           widths.tid, static_cast<unsigned long long>(op_v->tid),
           widths.pool, static_cast<unsigned long long>(op_v->m_pool),
           widths.pg, pgid.c_str(),
           widths.acting, acting_str.c_str(),
           widths.wr, wr_str.c_str(),
           widths.size, static_cast<unsigned long long>(op_v->length),
           widths.latency, static_cast<unsigned long long>(latency_us));

    // Object name and operations (no fixed width needed)
    int obj_name_len = static_cast<int>(strnlen(op_v->object_name, sizeof(op_v->object_name)));
    printf("     %.*s ", obj_name_len, op_v->object_name);
    printf("%s", ops_str.c_str());

    if (print_offset_length) {
        printf("[%llu, %llu]",
               static_cast<unsigned long long>(op_v->offset),
               static_cast<unsigned long long>(op_v->length));
    }
    if (op_v->resent) {
        printf(" [resent]");
    }
    printf("\n");

    return 0;
}


static bool parse_positive_int(const string& str, int& out) {
  try {
    size_t pos = 0;
    int val = stoi(str, &pos);
    if (pos != str.size() || val <= 0) {
      return false;
    }
    out = val;
    return true;
  } catch (...) {
    return false;
  }
}

static void print_usage(const char* prog, ostream& os) {
  os << "Usage: " << prog << " [-t <timeout seconds>] [-p <pid>] [-d]\n"
     << "  -t, --timeout <seconds>    Set execution timeout in seconds\n"
     << "  -p, --pid <pid>            Attach uprobes only to the specified process ID\n"
     << "  -d, --debug                Enable debug output (userspace and BPF)\n"
     << "                             BPF debug: cat /sys/kernel/debug/tracing/trace_pipe\n"
     << "  -h, --help                 Show this help message\n";
}

int main(int argc, char **argv) {
  setvbuf(stdout, nullptr, _IOLBF, 0);

  // Default to unlimited execution time
  int timeout = -1;
  int process_id = -1;  // Default to -1 (all processes)

  // Parse arguments
  for (int i = 1; i < argc; ++i) {
      string arg = argv[i];
      if (arg == "-t" || arg == "--timeout") {
          if (i + 1 >= argc) {
              cerr << "Error: " << arg << " requires a timeout argument\n";
              return 1;
          }
          if (!parse_positive_int(argv[++i], timeout)) {
              cerr << "Invalid timeout value. Must be a positive integer.\n";
              return 1;
          }
      } else if (arg == "-p" || arg == "--pid") {
          if (i + 1 >= argc) {
              cerr << "Error: " << arg << " requires a process ID argument\n";
              return 1;
          }
          if (!parse_positive_int(argv[++i], process_id)) {
              cerr << "Invalid process ID. Must be a positive integer.\n";
              return 1;
          }
      } else if (arg == "-d" || arg == "--debug") {
          get_debug_mode() = true;
      } else if (arg == "-h" || arg == "--help") {
          print_usage(argv[0], cout);
          return 0;
      } else {
          cerr << "Unknown option: " << arg << "\n";
          print_usage(argv[0], cerr);
          return 1;
      }
  }

  // Validate process_id if specified
  if (process_id != -1) {
    string proc_path = fmt::format("/proc/{}", process_id);
    if (access(proc_path.c_str(), F_OK) != 0) {
      cerr << "Error: Process ID " << process_id << " does not exist" << std::endl;
      return 1;
    }
  }

  DwarfParser dwarfparser(rados_probes, probe_units);

  if (check_library_deleted(process_id, "libceph-common")) {
     cerr << "Error: libceph-common library mismatch detected!" << std::endl;
     cerr << "The Ceph package has been upgraded on disk, but one or more processes are still using the old version in memory." << std::endl;
     cerr << "Please restart the affected processes to use the new version." << std::endl;
     return 1;
   }

  // Since Tentacle (v20), Objecter.cc is compiled only into libceph-common
  // (see 42f7383589c "CMakeLists.txt: do not compile {Objecter,Striper}.cc
  // twice"), and librados/librbd link against it dynamically. Every
  // librados-based client therefore maps libceph-common, and it is the only
  // library that needs DWARF parsing and uprobe attachment.
  string libceph_common_path = find_library_path("libceph-common.so.2", process_id);

  if (libceph_common_path.empty()) {
    if (process_id != -1) {
      cerr << "Error: Process " << process_id << " does not use libceph-common" << std::endl;
    } else {
      cerr << "Error: Could not find required Ceph library:" << std::endl;
      cerr << "  - libceph-common.so.2 not found" << std::endl;
    }
    return 1;
  }

  if (process_id != -1) {
    libceph_common_path = fmt::format("/proc/{}/root{}", process_id, libceph_common_path);
    dwarfparser.set_debuginfo_path(
        fmt::format("+:.debug:/proc/{}/root/usr/lib/debug:/usr/lib/debug", process_id));
  }
  debug_print("Library to be traced: ", libceph_common_path, "\n");

  debug_print("Start parsing DWARF information\n");
  if (!dwarfparser.add_module(libceph_common_path) || !dwarfparser.parse()) {
    return 1;
  }

  libbpf_set_strict_mode(LIBBPF_STRICT_ALL);

  // Set up libbpf errors and debug info callback
  libbpf_set_print(libbpf_print_fn);

  // Load and verify BPF application
  debug_print("Starting to load uprobe\n");

  // Open BPF skeleton first (before loading)
  struct radostrace_bpf *skel = radostrace_bpf__open();
  if (!skel) {
    cerr << "Failed to open BPF skeleton" << std::endl;
    return 1;
  }
  auto destroy_skel = make_scope_guard([skel] {
    debug_print("Clean up the eBPF program\n");
    radostrace_bpf__destroy(skel);
  });

  // Set BPF global variables (rodata) - must be done after open but before load
  set_ceph_offsets(skel);
  skel->rodata->DEBUG_OUTPUT = get_debug_mode();
  if (get_debug_mode()) {
    debug_print("BPF debug output enabled (view with: cat /sys/kernel/debug/tracing/trace_pipe)\n");
  }

  // Now load the BPF program with the configured globals
  if (radostrace_bpf__load(skel)) {
    cerr << "Failed to load BPF skeleton: " << strerror(errno) << std::endl;
    return 1;
  }

  // Fill BPF maps with data from userspace
  fill_map_hprobes(libceph_common_path, dwarfparser, skel->maps.hprobes);

  debug_print("BPF prog loaded\n");

  vector<struct bpf_link *> links;
  auto destroy_links = make_scope_guard([&links] {
    for (auto *link : links) {
      bpf_link__destroy(link);
    }
  });

  if (attach_uprobe(skel, dwarfparser, libceph_common_path, "Objecter::_send_op", links, process_id) != 0 ||
      attach_uprobe(skel, dwarfparser, libceph_common_path, "Objecter::_finish_op", links, process_id) != 0) {
    return 1;
  }

  debug_print("Creating a new ring buffer\n");

  struct ring_buffer *rb = ring_buffer__new(bpf_map__fd(skel->maps.rb), handle_event, nullptr, nullptr);
  if (!rb) {
    cerr << "failed to set up ring_buffer: " << strerror(errno) << std::endl;
    return EXIT_FAILURE;
  }
  auto free_rb = make_scope_guard([rb] { ring_buffer__free(rb); });

  // Install stop handlers only once polling starts so SIGINT/SIGTERM abort
  // immediately during slow DWARF startup.
  signal(SIGINT, signal_handler);
  signal(SIGTERM, signal_handler);

  debug_print("Started polling from ring buffer\n");

  // Set up timeout now, after all initialization is complete
  if (timeout > 0) {
      signal(SIGALRM, timeout_handler);
      alarm(timeout);
      cout << "Execution timeout set to " << timeout << " seconds.\n";
  } else {
      cout << "No execution timeout set (unlimited).\n";
  }

  while (!timeout_occurred && !stop_requested) {
      int err = ring_buffer__poll(rb, 1000);
      if (err < 0) {
        if (err == -EINTR) {
          continue;
        }
        cerr << "Failed to poll ring buffer: " << strerror(-err) << std::endl;
        return EXIT_FAILURE;
      }
  }

  if (timeout_occurred) {
      cout << "Timeout occurred. Exiting." << std::endl;
  }
  return EXIT_SUCCESS;
}
