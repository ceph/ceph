// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/LocalFileSource.h"

#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/errno.h"

#include <json_spirit/json_spirit.h>

#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::file_source: " \
                           << __func__ << ": "

namespace librbd {
namespace migration {

namespace {

std::atomic<bool> local_file_source_allowed_flag{false};
std::atomic<bool> file_source_prohibited_flag{false};

bool file_source_blocked(CephContext* cct) {
  if (file_source_prohibited_flag.load(std::memory_order_relaxed)) {
    return true;
  }
  return cct != nullptr && cct->_conf->name.is_mgr();
}

void trim_inplace(std::string* value) {
  auto begin = value->find_first_not_of(" \t\r\n");
  if (begin == std::string::npos) {
    value->clear();
    return;
  }
  auto end = value->find_last_not_of(" \t\r\n");
  *value = value->substr(begin, end - begin + 1);
}

// Absolute, lexically normalized, with a trailing slash removed. Does not
// resolve symlinks and does not require the path to exist.
int normalize_absolute(const std::string& path, std::string* out) {
  if (path.empty() || path.front() != '/') {
    return -EINVAL;
  }
  try {
    auto normalized = std::filesystem::path(path).lexically_normal().string();
    if (normalized.size() > 1 && normalized.back() == '/') {
      normalized.pop_back();
    }
    if (normalized.empty() || normalized.front() != '/') {
      return -EINVAL;
    }
    *out = std::move(normalized);
    return 0;
  } catch (const std::filesystem::filesystem_error&) {
    return -EINVAL;
  }
}

int lexical_absolute(const std::string& path, std::string* out) {
  if (path.empty()) {
    return -EINVAL;
  }
  try {
    auto normalized = std::filesystem::absolute(
        std::filesystem::path(path)).lexically_normal().string();
    if (normalized.size() > 1 && normalized.back() == '/') {
      normalized.pop_back();
    }
    if (normalized.empty() || normalized.front() != '/') {
      return -EINVAL;
    }
    *out = std::move(normalized);
    return 0;
  } catch (const std::filesystem::filesystem_error&) {
    return -EINVAL;
  }
}

bool path_under_prefix(const std::string& prefix, const std::string& path) {
  if (prefix.empty() || prefix == "/" || path.empty()) {
    return false;
  }
  if (path == prefix) {
    return true;
  }
  return path.size() > prefix.size() &&
         path.compare(0, prefix.size(), prefix) == 0 &&
         path[prefix.size()] == '/';
}

// Empty is absent. A relative prefix or "/" is ignored so it cannot become
// an opt-in for every path.
bool usable_prefix(CephContext* cct, std::string* prefix) {
  std::string raw = cct->_conf.get_val<std::string>(
      "rbd_migration_file_source_prefix");
  trim_inplace(&raw);
  if (raw.empty()) {
    return false;
  }
  std::string normalized;
  if (normalize_absolute(raw, &normalized) < 0 || normalized == "/") {
    lderr(cct) << "ignoring rbd_migration_file_source_prefix '" << raw
               << "': an absolute directory other than '/' is required"
               << dendl;
    return false;
  }
  *prefix = std::move(normalized);
  return true;
}

#ifndef _WIN32
int resolve_existing(const std::string& path, std::string* out) {
  std::unique_ptr<char, decltype(&std::free)> resolved(
      ::realpath(path.c_str(), nullptr), &std::free);
  if (!resolved) {
    return -errno;
  }
  *out = resolved.get();
  if (out->size() > 1 && out->back() == '/') {
    out->pop_back();
  }
  return 0;
}
#endif

int absolutize_file_streams(json_spirit::mValue* value, bool* changed) {
  if (value->type() != json_spirit::obj_type) {
    return 0;
  }
  auto& obj = value->get_obj();

  auto stream_it = obj.find("stream");
  if (stream_it != obj.end() &&
      stream_it->second.type() == json_spirit::obj_type) {
    auto& stream = stream_it->second.get_obj();
    auto type_it = stream.find("type");
    if (type_it != stream.end() &&
        type_it->second.type() == json_spirit::str_type &&
        type_it->second.get_str() == "file") {
      auto path_it = stream.find("file_path");
      if (path_it == stream.end() ||
          path_it->second.type() != json_spirit::str_type) {
        return -EINVAL;
      }
      std::string absolute;
      int r = lexical_absolute(path_it->second.get_str(), &absolute);
      if (r < 0) {
        return r;
      }
      if (absolute != path_it->second.get_str()) {
        path_it->second = json_spirit::mValue(absolute);
        *changed = true;
      }
    }
  }

  auto snaps_it = obj.find("snapshots");
  if (snaps_it == obj.end() ||
      snaps_it->second.type() == json_spirit::null_type) {
    return 0;
  }
  if (snaps_it->second.type() != json_spirit::array_type) {
    return 0;
  }
  for (auto& snap : snaps_it->second.get_array()) {
    if (snap.type() != json_spirit::obj_type) {
      return -EINVAL;
    }
    int r = absolutize_file_streams(&snap, changed);
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

} // anonymous namespace

void allow_local_file_source(bool allowed) {
  local_file_source_allowed_flag.store(allowed, std::memory_order_relaxed);
}

bool local_file_source_allowed() {
  return local_file_source_allowed_flag.load(std::memory_order_relaxed);
}

void prohibit_file_source() {
  file_source_prohibited_flag.store(true, std::memory_order_relaxed);
}

bool file_source_permitted(CephContext* cct) {
  if (cct == nullptr || file_source_blocked(cct)) {
    return false;
  }
  if (local_file_source_allowed()) {
    return true;
  }
  std::string prefix;
  return usable_prefix(cct, &prefix);
}

int authorize_file_source(CephContext* cct, const std::string& file_path,
                          std::string* canonical_path) {
  if (cct == nullptr || canonical_path == nullptr) {
    return -EINVAL;
  }
  if (file_source_blocked(cct)) {
    lderr(cct) << "refusing file migration source" << dendl;
    return -EPERM;
  }

  std::string lexical;
  int r = lexical_absolute(file_path, &lexical);
  if (r < 0) {
    return r;
  }

  const bool unrestricted = local_file_source_allowed();
  std::string prefix;
  if (!unrestricted) {
    if (!usable_prefix(cct, &prefix)) {
      lderr(cct) << "refusing file migration source: this process has not "
                 << "opted in" << dendl;
      return -EPERM;
    }
    // Refuse a path that is lexically outside the prefix before resolving
    // it, so a missing file outside the prefix is not reported as -ENOENT.
    if (!path_under_prefix(prefix, lexical)) {
      lderr(cct) << "refusing file migration source '" << lexical
                 << "': outside rbd_migration_file_source_prefix '"
                 << prefix << "'" << dendl;
      return -EPERM;
    }
  }

#ifndef _WIN32
  if (!unrestricted) {
    std::string prefix_resolved;
    r = resolve_existing(prefix, &prefix_resolved);
    if (r < 0 || prefix_resolved == "/") {
      lderr(cct) << "refusing file migration source: prefix '" << prefix
                 << "' cannot be resolved" << dendl;
      return -EPERM;
    }
    r = resolve_existing(lexical, canonical_path);
    if (r < 0) {
      return r;
    }
    if (!path_under_prefix(prefix_resolved, *canonical_path)) {
      lderr(cct) << "refusing file migration source '" << *canonical_path
                 << "': resolves outside rbd_migration_file_source_prefix '"
                 << prefix_resolved << "'" << dendl;
      canonical_path->clear();
      return -EPERM;
    }
    return 0;
  }

  return resolve_existing(lexical, canonical_path);
#else
  return -EIO;
#endif
}

int absolutize_file_source_spec(std::string* source_spec) {
  if (source_spec == nullptr) {
    return -EINVAL;
  }
  json_spirit::mValue root;
  if (!json_spirit::read(*source_spec, root) ||
      root.type() != json_spirit::obj_type) {
    return 0;
  }
  bool changed = false;
  int r = absolutize_file_streams(&root, &changed);
  if (r < 0) {
    return r;
  }
  if (changed) {
    *source_spec = json_spirit::write(root);
  }
  return 0;
}

} // namespace migration
} // namespace librbd
