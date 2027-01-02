// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/LocalFileSource.h"

#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/errno.h"

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>

#ifndef _WIN32
#include <sys/stat.h>
#if defined(__linux__)
#include <sys/vfs.h>
#else
#include <sys/statvfs.h>
#endif
#endif

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::file_source: " \
                           << __func__ << ": "

namespace librbd {
namespace migration {

namespace {

const char *FILE_PATH_KEY = "file_path";
const char *FILE_DEV_KEY = "file_dev";
const char *FILE_INO_KEY = "file_ino";
const char *FILE_FSID_KEY = "file_fsid";

struct FileIdentity {
  uint64_t dev = 0;
  uint64_t ino = 0;
  uint64_t fsid = 0;
};

// The inode identifies the file on a filesystem. The device identifies the
// mount on this host. The filesystem id is what stays the same when another
// host mounts the same NFS or SMB export, where the device id will not.
bool same_file(const FileIdentity& recorded, const FileIdentity& seen) {
  if (recorded.ino != seen.ino) {
    return false;
  }
  return recorded.dev == seen.dev || recorded.fsid == seen.fsid;
}

int parse_u64(const json_spirit::mObject& obj, const char* key,
              uint64_t* out) {
  auto it = obj.find(key);
  if (it == obj.end() || it->second.type() != json_spirit::str_type) {
    return -EINVAL;
  }
  const std::string& text = it->second.get_str();
  if (text.empty()) {
    return -EINVAL;
  }
  for (char c : text) {
    if (c < '0' || c > '9') {
      return -EINVAL;
    }
  }
  errno = 0;
  char* end = nullptr;
  unsigned long long value = std::strtoull(text.c_str(), &end, 10);
  if (errno != 0 || end != text.c_str() + text.size()) {
    return -EINVAL;
  }
  *out = static_cast<uint64_t>(value);
  return 0;
}

int load_identity(const json_spirit::mObject& stream, FileIdentity* id) {
  int r = parse_u64(stream, FILE_DEV_KEY, &id->dev);
  if (r < 0) {
    return r;
  }
  r = parse_u64(stream, FILE_INO_KEY, &id->ino);
  if (r < 0) {
    return r;
  }
  return parse_u64(stream, FILE_FSID_KEY, &id->fsid);
}

// Absolute, lexically normalized, with a trailing slash removed. Does not
// resolve symlinks and does not require the path to exist.
int lexical_absolute(const std::string& path, std::string* out) {
  if (path.empty()) {
    return -EINVAL;
  }
  try {
    auto normalized = std::filesystem::absolute(
        std::filesystem::path(path)).lexically_normal().string();
    if (normalized.size() > 1 &&
        (normalized.back() == '/' || normalized.back() == '\\')) {
      normalized.pop_back();
    }
    if (normalized.empty()) {
      return -EINVAL;
    }
    *out = std::move(normalized);
    return 0;
  } catch (const std::filesystem::filesystem_error&) {
    return -EINVAL;
  }
}

#ifndef _WIN32

#if defined(__linux__)
uint64_t filesystem_id(const struct statfs& fs) {
  static_assert(sizeof(fs.f_fsid) <= sizeof(uint64_t),
                "filesystem id does not fit in uint64_t");
  uint64_t fsid = 0;
  std::memcpy(&fsid, &fs.f_fsid, sizeof(fs.f_fsid));
  return fsid;
}
#endif

int read_identity(const std::string& path, FileIdentity* id) {
  struct stat st;
  if (::stat(path.c_str(), &st) < 0) {
    return -errno;
  }
#if defined(__linux__)
  struct statfs fs;
  if (::statfs(path.c_str(), &fs) < 0) {
    return -errno;
  }
  id->fsid = filesystem_id(fs);
#else
  struct statvfs fs;
  if (::statvfs(path.c_str(), &fs) < 0) {
    return -errno;
  }
  id->fsid = static_cast<uint64_t>(fs.f_fsid);
#endif
  id->dev = static_cast<uint64_t>(st.st_dev);
  id->ino = static_cast<uint64_t>(st.st_ino);
  return 0;
}

int read_identity_fd(int fd, FileIdentity* id) {
  struct stat st;
  if (::fstat(fd, &st) < 0) {
    return -errno;
  }
#if defined(__linux__)
  struct statfs fs;
  if (::fstatfs(fd, &fs) < 0) {
    return -errno;
  }
  id->fsid = filesystem_id(fs);
#else
  struct statvfs fs;
  if (::fstatvfs(fd, &fs) < 0) {
    return -errno;
  }
  id->fsid = static_cast<uint64_t>(fs.f_fsid);
#endif
  id->dev = static_cast<uint64_t>(st.st_dev);
  id->ino = static_cast<uint64_t>(st.st_ino);
  return 0;
}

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

#endif // _WIN32

int stamp_file_streams(json_spirit::mValue* value, bool* changed) {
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
      auto path_it = stream.find(FILE_PATH_KEY);
      if (path_it == stream.end() ||
          path_it->second.type() != json_spirit::str_type) {
        return -EINVAL;
      }
      std::string absolute;
      int r = lexical_absolute(path_it->second.get_str(), &absolute);
      if (r < 0) {
        return r;
      }
#ifndef _WIN32
      FileIdentity id;
      r = read_identity(absolute, &id);
      if (r < 0) {
        return r;
      }
      stream[FILE_PATH_KEY] = absolute;
      stream[FILE_DEV_KEY] = std::to_string(id.dev);
      stream[FILE_INO_KEY] = std::to_string(id.ino);
      stream[FILE_FSID_KEY] = std::to_string(id.fsid);
      *changed = true;
#else
      return -EIO;
#endif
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
    int r = stamp_file_streams(&snap, changed);
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

} // anonymous namespace

int stamp_file_source_spec(std::string* source_spec) {
  if (source_spec == nullptr) {
    return -EINVAL;
  }
  json_spirit::mValue root;
  if (!json_spirit::read(*source_spec, root) ||
      root.type() != json_spirit::obj_type) {
    return 0;
  }
  bool changed = false;
  int r = stamp_file_streams(&root, &changed);
  if (r < 0) {
    return r;
  }
  if (changed) {
    *source_spec = json_spirit::write(root);
  }
  return 0;
}

int resolve_file_source(CephContext* cct,
                        const json_spirit::mObject& stream,
                        std::string* canonical_path) {
  if (cct == nullptr || canonical_path == nullptr) {
    return -EINVAL;
  }
  auto path_it = stream.find(FILE_PATH_KEY);
  if (path_it == stream.end() ||
      path_it->second.type() != json_spirit::str_type) {
    lderr(cct) << "missing file_path in file migration source" << dendl;
    return -EINVAL;
  }
  FileIdentity recorded;
  int r = load_identity(stream, &recorded);
  if (r < 0) {
    lderr(cct) << "file migration source has no recorded identity" << dendl;
    return -EINVAL;
  }

#ifndef _WIN32
  const std::string& path = path_it->second.get_str();
  FileIdentity seen;
  r = read_identity(path, &seen);
  if (r < 0) {
    return r;
  }
  if (!same_file(recorded, seen)) {
    lderr(cct) << "file migration source '" << path
               << "' does not match the file recorded at prepare" << dendl;
    return -EPERM;
  }
  r = resolve_existing(path, canonical_path);
  if (r < 0) {
    return r;
  }
  FileIdentity resolved;
  r = read_identity(*canonical_path, &resolved);
  if (r < 0) {
    canonical_path->clear();
    return r;
  }
  if (!same_file(recorded, resolved)) {
    lderr(cct) << "file migration source '" << *canonical_path
               << "' does not match the file recorded at prepare" << dendl;
    canonical_path->clear();
    return -EPERM;
  }
  return 0;
#else
  return -EIO;
#endif
}

int confirm_file_source(CephContext* cct,
                        const json_spirit::mObject& stream,
                        int fd) {
  if (cct == nullptr || fd < 0) {
    return -EINVAL;
  }
  FileIdentity recorded;
  int r = load_identity(stream, &recorded);
  if (r < 0) {
    lderr(cct) << "file migration source has no recorded identity" << dendl;
    return -EINVAL;
  }
#ifndef _WIN32
  FileIdentity seen;
  r = read_identity_fd(fd, &seen);
  if (r < 0) {
    return r;
  }
  if (!same_file(recorded, seen)) {
    lderr(cct) << "opened file does not match the file recorded at prepare"
               << dendl;
    return -EPERM;
  }
  return 0;
#else
  return -EIO;
#endif
}

} // namespace migration
} // namespace librbd
