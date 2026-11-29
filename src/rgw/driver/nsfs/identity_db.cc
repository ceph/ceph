// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <algorithm>
#include <charconv>
#include <climits>
#include <mutex>
#include <sqlite3.h>

#include "common/dout_fmt.h"
#include "common/errno.h"
#include "common/split.h"
#include "include/scope_guard.h"

#include "rgw_common.h"
#include "rgw_sal.h"
#include "identity_db.h"
#include "impersonate.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw { namespace sal { namespace nsfs {

std::string groups_to_text(const std::vector<uint32_t>& groups)
{
  std::string s;
  for (auto g : groups) {
    if (!s.empty()) {
      s += ',';
    }
    s += std::to_string(g);
  }
  return s;
}

bool groups_from_text(const std::string& text, std::vector<uint32_t>& out)
{
  out.clear();
  if (text.empty()) {
    return true;			/* an explicit empty list */
  }

  size_t pos = 0;
  while (pos <= text.size()) {
    size_t comma = text.find(',', pos);
    if (comma == std::string::npos) {
      comma = text.size();
    }
    if (comma == pos) {
      return false;			/* empty element:  "1,,2" or ",1" */
    }
    uint32_t v = 0;
    auto [end, ec] = std::from_chars(text.data() + pos, text.data() + comma, v);
    if ((ec != std::errc{}) || (end != text.data() + comma)) {
      return false;
    }
    out.push_back(v);
    pos = comma + 1;
  }
  return true;
}

namespace {

/* The connection is dbstore's, shared by every thread
 * (SQLITE_OPEN_FULLMUTEX):  a step and the sqlite3_changes() or
 * sqlite3_extended_errcode() read after it are two calls, and another
 * thread's statement between them replaces what the second returns.
 * The connection's mutex, held across both, keeps them together;  it is
 * recursive in that mode, so the step takes it again.  A BasicLockable
 * for std::lock_guard. */
struct ConnectionMutex {
  sqlite3_mutex* m;
  void lock() { sqlite3_mutex_enter(m); }
  void unlock() { sqlite3_mutex_leave(m); }
};

/* Bind a std::string that may be absent.  An empty string is stored
 * as SQL NULL for the optional text columns, because "not set" and
 * "set to nothing" are the same thing for a path or a name -- unlike
 * the group vector, where they differ (see Identity::groups). */
int bind_text_or_null(sqlite3_stmt* st, int pos, const std::string& v)
{
  return v.empty() ? sqlite3_bind_null(st, pos)
		   : sqlite3_bind_text(st, pos, v.c_str(), -1, SQLITE_TRANSIENT);
}

std::string column_text(sqlite3_stmt* st, int col)
{
  const unsigned char* p = sqlite3_column_text(st, col);
  return p ? std::string(reinterpret_cast<const char*>(p)) : std::string();
}

std::optional<uint32_t> column_u32(sqlite3_stmt* st, int col)
{
  if (sqlite3_column_type(st, col) == SQLITE_NULL) {
    return std::nullopt;
  }
  return static_cast<uint32_t>(sqlite3_column_int64(st, col));
}

/* Column order is fixed by this constant and every statement below
 * indexes against it, so a column added in the middle breaks loudly
 * rather than silently shifting a read. */
constexpr const char* IDENTITY_COLUMNS =
  "Identity, Uid, Gid, SupplementalGroups, DistinguishedName, "
  "NewBucketsPath, CustomBucketPathAllowedList, FsBackend, ForceMd5Etag";

int row_to_identity(const DoutPrefixProvider* dpp, sqlite3_stmt* st,
		    Identity& out)
{
  out = Identity{};
  out.key = column_text(st, 0);
  out.uid = column_u32(st, 1);
  out.gid = column_u32(st, 2);

  if (sqlite3_column_type(st, 3) != SQLITE_NULL) {
    std::vector<uint32_t> g;
    if (!groups_from_text(column_text(st, 3), g)) {
      ldpp_dout_fmt(dpp, 0, "ERROR: identity {} has an unparsable "
			    "supplemental group list", out.key);
      return -EBADMSG;
    }
    out.groups = std::move(g);
  }

  out.distinguished_name = column_text(st, 4);
  out.new_buckets_path = column_text(st, 5);
  out.custom_bucket_path_allowed_list = column_text(st, 6);
  out.fs_backend = column_text(st, 7);
  /* NULL is "said nothing", which is not the same as 0 */
  if (sqlite3_column_type(st, 8) != SQLITE_NULL) {
    out.force_md5_etag = (sqlite3_column_int64(st, 8) != 0);
  }
  return 0;
}

} // namespace

int normalize_allowed_list(std::string_view in, std::string& out,
			   std::string& bad)
{
  out.clear();
  for (std::string_view entry : ceph::split(in, ":")) {
    while (!entry.empty() && ((entry.front() == ' ') || (entry.front() == '\t'))) {
      entry.remove_prefix(1);
    }
    while (!entry.empty() && ((entry.back() == ' ') || (entry.back() == '\t'))) {
      entry.remove_suffix(1);
    }
    if (entry.empty()) {
      continue;
    }
    if (!placement_path_is_acceptable(entry)) {
      bad = std::string(entry);
      return -EINVAL;
    }
    if (!out.empty()) {
      out += ':';
    }
    out += entry;
  }
  return 0;
}

bool allowed_list_admits(std::string_view list, std::string_view path)
{
  for (std::string_view prefix : ceph::split(list, ":")) {
    if (path.starts_with(prefix)) {
      return true;
    }
  }
  return false;
}

bool placement_path_is_acceptable(std::string_view path)
{
  /* Empty is the default location, and saying so is not a path. */
  if (path.empty()) {
    return false;
  }
  if (path.front() != '/') {
    return false;
  }
  /* `/` itself is absolute and is not a place to put a bucket. */
  if (path.size() == 1) {
    return false;
  }
  if (path.back() == '/') {
    return false;
  }
  if (path.size() > PATH_MAX) {
    return false;
  }

  /* Canonical:  every component non-empty, and none of them `.` or
   * `..`.  Checked lexically rather than by resolving, because
   * resolving establishes something different -- what the path points
   * at now -- and that changes under us.  What this rules out is a
   * stored path that *means* something other than it reads. */
  size_t i = 1;
  while (i <= path.size()) {
    const size_t end = std::min(path.find('/', i), path.size());
    const std::string_view part = path.substr(i, end - i);
    if (part.empty() || (part == ".") || (part == "..")) {
      return false;
    }
    /* A newline in a path would be legal on the filesystem and would
     * make every log line that quotes it ambiguous. */
    if (part.find_first_of("\n\r") != std::string_view::npos) {
      return false;
    }
    i = end + 1;
  }
  return true;
}

/* Set the connection's journal and durability policy before the base
 * initializer creates tables or users. Switching out of WAL can require
 * exclusive access even when the requested rollback mode is supported. */
void* IdentityDB::openDB(const DoutPrefixProvider* dpp)
{
  auto* connection = SQLiteDB::openDB(dpp);
  if (!connection) {
    return nullptr;
  }
  const auto& conf = POSIXUserDB::cct->_conf;
  const auto want = conf.get_val<std::string>("rgw_nsfs_userdb_journal_mode");

  std::string mode;
  sqlite3_stmt* stmt = nullptr;
  const std::string sql = "PRAGMA journal_mode=" + want;
  int rc = sqlite3_prepare_v2(handle(), sql.c_str(), -1, &stmt, nullptr);
  if (rc == SQLITE_OK) {
    rc = sqlite3_step(stmt);
    if (rc == SQLITE_ROW) {
      if (auto* t = sqlite3_column_text(stmt, 0); t) {
	mode = reinterpret_cast<const char*>(t);
      }
    }
  }
  sqlite3_finalize(stmt);
  if (mode != want) {
    ldpp_dout_fmt(dpp, 0, "ERROR: nsfs: cannot open {} in journal_mode {}: {}",
                  getDBfile(), want, mode.empty() ? sqlite3_errstr(rc) : mode);
    closeDB(dpp);
    return nullptr;
  }

  const std::string sync = (mode == "wal") ?
    conf.get_val<std::string>("rgw_nsfs_userdb_wal_sync") : "full";
  if (exec(dpp, ("PRAGMA synchronous=" + sync).c_str(), nullptr) != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: nsfs: cannot set synchronous={} on {}",
                  sync, getDBfile());
    closeDB(dpp);
    return nullptr;
  }
  ldpp_dout_fmt(dpp, 1, "nsfs: userdb {}: journal_mode {}, synchronous {}",
                getDBfile(), mode, sync);
  return connection;
}

int IdentityDB::Initialize(std::string logfile, int loglevel)
{
  int ret = POSIXUserDB::Initialize(logfile, loglevel);
  if (ret < 0) {
    return ret;
  }

  /* The exclusivity rule is a CHECK rather than a caller's
   * responsibility, so a record NooBaa's own schema would reject
   * cannot exist here either.
   *
   * The group list is guarded by a GLOB that rejects any character
   * outside digits and commas.  It cannot express the full grammar --
   * stock SQLite has no regex -- but it stops the parser in
   * groups_from_text() from ever seeing the inputs most likely to
   * break it, and the schema is the only place that guard survives a
   * caller written later. */
  const std::string schema =
    "CREATE TABLE IF NOT EXISTS '" + identity_table + "' ("
    "  Identity TEXT NOT NULL PRIMARY KEY,"
    "  Uid INTEGER,"
    "  Gid INTEGER,"
    "  SupplementalGroups TEXT,"
    "  DistinguishedName TEXT,"
    "  NewBucketsPath TEXT,"
    "  CustomBucketPathAllowedList TEXT,"
    "  FsBackend TEXT,"
    /* X1.  A column added here does not reach a table that already
     * exists -- `CREATE TABLE IF NOT EXISTS` does nothing to one --
     * and that is accepted rather than migrated:  nsfs has not
     * shipped, so no deployment holds this table, and vstart.sh
     * removes the userdb on every start.  A migration belongs here
     * once there is a released schema to migrate *from*, written
     * against that rather than against a guess. */
    "  ForceMd5Etag INTEGER,"
    "  CHECK (ForceMd5Etag IS NULL OR ForceMd5Etag IN (0, 1)),"
    "  CHECK ((Uid IS NULL) = (Gid IS NULL)),"
    "  CHECK (NOT (Uid IS NOT NULL AND DistinguishedName IS NOT NULL)),"
    "  CHECK (Uid IS NULL OR (typeof(Uid) = 'integer' AND Uid >= 0)),"
    "  CHECK (Gid IS NULL OR (typeof(Gid) = 'integer' AND Gid >= 0)),"
    "  CHECK (SupplementalGroups IS NULL"
    "         OR SupplementalGroups NOT GLOB '*[^0-9,]*')"
    ");"

    /* Completing a credential built from a file reads by uid, which
     * is the only lookup here not keyed on `Identity`.  Unlike a
     * column, an index does reach a table that already exists, so
     * this needs none of X1's reasoning. */
    "CREATE INDEX IF NOT EXISTS '" + identity_table + "_uid' ON '"
    + identity_table + "' (Uid);"

    /* Provenance:  NooBaa's `_id` to the owner it was imported as.
     * The primary key is the whole uniqueness rule, and nothing writes
     * here with OR REPLACE, so a second import of one id is rejected
     * rather than repointed.  An import in progress writes its row
     * first, with Complete 0 and the RGW user it creates, so a run that
     * stops part way is resumed with the same ids. */
    "CREATE TABLE IF NOT EXISTS '" + noobaa_id_table + "' ("
    "  NoobaaId TEXT NOT NULL PRIMARY KEY,"
    "  Owner TEXT NOT NULL,"
    "  UserId TEXT,"
    "  Complete INTEGER NOT NULL DEFAULT 1,"
    "  CHECK (NoobaaId != '' AND Owner != ''),"
    "  CHECK (Complete IN (0, 1))"
    ");"

    /* P1.  Bucket placement, in a table this backend owns.
     *
     * `(BucketName, Tenant)` is the key from the start.  dbstore's
     * own bucket table makes BucketName unique and leaves the tenant
     * out, and its comment has said for years that both should be the
     * key;  an nsfs table need not inherit that.
     *
     * The path guard is a CHECK as well as a C++ check, for the
     * reason the group list's GLOB is one:  the schema is the only
     * place a guard survives a caller written later.  It cannot
     * express the whole rule -- stock SQLite has no regex -- so it
     * rejects what matters most:  a relative path, and `..` in any
     * position.
     *
     * Every row carries a path, and no two rows share one:  two
     * buckets in one directory would be one tree served twice.  That a
     * path lies inside another row's is rejected by the writers, since
     * a CHECK cannot see other rows. */
    "CREATE TABLE IF NOT EXISTS '" + placement_table + "' ("
    "  BucketName TEXT NOT NULL,"
    "  Tenant TEXT NOT NULL DEFAULT '',"
    "  Path TEXT NOT NULL,"
    "  Owner TEXT NOT NULL,"
    /* under X1's rule:  added 2026-11-12, and not migrated */
    "  DefaultLocation INTEGER NOT NULL DEFAULT 0,"
    "  PRIMARY KEY (BucketName, Tenant),"
    "  UNIQUE (Path),"
    "  CHECK (Owner != ''),"
    "  CHECK (DefaultLocation IN (0, 1)),"
    "  CHECK (Path GLOB '/*'"
    "         AND Path NOT GLOB '*/../*'"
    "         AND Path NOT GLOB '*/..'"
    "         AND Path NOT GLOB '*//*')"
    ");"

    /* ListBuckets is one owner's rows in one tenant, in name order. */
    "CREATE INDEX IF NOT EXISTS '" + placement_table + "_owner' ON '"
    + placement_table + "' (Owner, Tenant, BucketName);"

    /* Adoption's completion record.  Id is fixed at 1, so the key is
     * the whole of "at most one row". */
    "CREATE TABLE IF NOT EXISTS '" + completion_table + "' ("
    "  Id INTEGER NOT NULL PRIMARY KEY CHECK (Id = 1),"
    "  CompletedAt TEXT NOT NULL,"
    "  ConfigRoot TEXT NOT NULL,"
    "  Identities INTEGER NOT NULL,"
    "  Buckets INTEGER NOT NULL,"
    "  GatewayVersion TEXT NOT NULL,"
    "  Extensions INTEGER NOT NULL"
    ");"

    /* NooBaa records abandoned by an operator, by `_id`.  A reason is
     * required:  the point of the table is that an operator can see
     * later what was left behind and why. */
    "CREATE TABLE IF NOT EXISTS '" + abandoned_table + "' ("
    "  NoobaaId TEXT NOT NULL PRIMARY KEY,"
    "  Kind TEXT NOT NULL,"
    "  Name TEXT NOT NULL,"
    "  Stage TEXT NOT NULL,"
    "  Reason TEXT NOT NULL,"
    "  At TEXT NOT NULL,"
    "  CHECK (NoobaaId != '' AND Reason != ''),"
    "  CHECK (Kind IN ('identity', 'bucket')),"
    "  CHECK (Stage IN ('not imported', 'not converted',"
    "                   'partly converted'))"
    ");";

  ret = exec(&dp, schema.c_str(), nullptr);
  if (ret < 0) {
    ldpp_dout_fmt(&dp, 0, "ERROR: could not create {}", identity_table);
    return ret;
  }

  placement_cache.observe(POSIXUserDB::cct->_conf);
  return 0;
}

int IdentityDB::put_identity(const DoutPrefixProvider* dpp, const Identity& id)
{
  if (id.key.empty()) {
    return -EINVAL;
  }
  /* The custom-bucket-path allowlist is checked here, where it is stored,
   * so a bad entry is rejected with a message rather than found by a
   * CreateBucket later.  Both writers come through here:  the import and
   * the identity Admin Ops. */
  /* new_buckets_path, the same way:  its form is checked here, where it
   * is stored (DECISIONS.md 2026-10-14).  A trailing slash, which an
   * operator may well write, is dropped rather than rejected.  Whether the
   * directory exists is not asked:  storage on Scale is attachable later,
   * and a missing parent fails CreateBucket plainly. */
  std::string nbp = id.new_buckets_path;
  while ((nbp.size() > 1) && (nbp.back() == '/')) {
    nbp.pop_back();
  }
  if (!nbp.empty() && !placement_path_is_acceptable(nbp)) {
    ldpp_dout_fmt(dpp, 0, "ERROR: identity {} rejected:  its new_buckets_path "
			  "\"{}\" is not an absolute canonical path", id.key,
			  id.new_buckets_path);
    return -EINVAL;
  }
  std::string allowed;
  if (!id.custom_bucket_path_allowed_list.empty()) {
    std::string bad;
    if (normalize_allowed_list(id.custom_bucket_path_allowed_list, allowed,
			       bad) < 0) {
      ldpp_dout_fmt(dpp, 0, "ERROR: identity {} rejected:  its "
			    "custom_bucket_path_allowed_list entry \"{}\" is "
			    "not an absolute canonical path", id.key, bad);
      return -EINVAL;
    }
  }

  Identity old;
  const bool had = (get_identity(dpp, id.key, old) == 0);

  const std::string sql =
    "INSERT OR REPLACE INTO '" + identity_table + "' (" + IDENTITY_COLUMNS
    + ") VALUES (?,?,?,?,?,?,?,?,?);";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: preparing identity insert: {}",
			  sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });

  sqlite3_bind_text(st, 1, id.key.c_str(), -1, SQLITE_TRANSIENT);
  id.uid ? sqlite3_bind_int64(st, 2, *id.uid) : sqlite3_bind_null(st, 2);
  id.gid ? sqlite3_bind_int64(st, 3, *id.gid) : sqlite3_bind_null(st, 3);
  if (id.groups) {
    /* an explicit empty list is the empty string, not NULL:  the
     * difference is the whole point of the optional */
    const std::string g = groups_to_text(*id.groups);
    sqlite3_bind_text(st, 4, g.c_str(), -1, SQLITE_TRANSIENT);
  } else {
    sqlite3_bind_null(st, 4);
  }
  bind_text_or_null(st, 5, id.distinguished_name);
  bind_text_or_null(st, 6, nbp);
  bind_text_or_null(st, 7, allowed);
  bind_text_or_null(st, 8, id.fs_backend);
  id.force_md5_etag ? sqlite3_bind_int64(st, 9, *id.force_md5_etag ? 1 : 0)
		    : sqlite3_bind_null(st, 9);

  if (sqlite3_step(st) != SQLITE_DONE) {
    /* a CHECK violation lands here, and it is the expected way an
     * invalid record is rejected */
    ldpp_dout_fmt(dpp, 4, "identity {} rejected: {}", id.key,
			  sqlite3_errmsg(handle()));
    return -EINVAL;
  }
  /* A row written is a reason to look its name up again, even the same
   * name:  whoever wrote it may know the directory changed.  The name it
   * no longer carries is cleared too.  Neither invalidates anything
   * unless the cache held it. */
  if (had && !old.distinguished_name.empty()) {
    names.forget(old.distinguished_name);
  }
  if (!id.distinguished_name.empty()) {
    names.forget(id.distinguished_name);
  }
  if (had && old.uid) {
    names.forget_uid(*old.uid);
  }
  if (id.uid) {
    names.forget_uid(*id.uid);
  }
  return 0;
}

int IdentityDB::get_identity(const DoutPrefixProvider* dpp,
			     const std::string& key, Identity& out) const
{
  const std::string sql =
    std::string("SELECT ") + IDENTITY_COLUMNS + " FROM '" + identity_table
    + "' WHERE Identity = ?;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, key.c_str(), -1, SQLITE_TRANSIENT);

  int rc = sqlite3_step(st);
  if (rc == SQLITE_DONE) {
    return -ENOENT;
  }
  if (rc != SQLITE_ROW) {
    return -EIO;
  }
  return row_to_identity(dpp, st, out);
}

int IdentityDB::put_noobaa_id(const DoutPrefixProvider* dpp,
			       const std::string& noobaa_id,
			       const std::string& owner_key)
{
  return insert_noobaa_id(dpp, noobaa_id, owner_key, nullptr);
}

int IdentityDB::put_pending_noobaa_id(const DoutPrefixProvider* dpp,
				       const std::string& noobaa_id,
				       const std::string& owner_key,
				       const std::string& user_id)
{
  if (user_id.empty()) {
    return -EINVAL;
  }
  return insert_noobaa_id(dpp, noobaa_id, owner_key, &user_id);
}

int IdentityDB::insert_noobaa_id(const DoutPrefixProvider* dpp,
				  const std::string& noobaa_id,
				  const std::string& owner_key,
				  const std::string* pending_user_id)
{
  if (noobaa_id.empty() || owner_key.empty()) {
    return -EINVAL;
  }

  const std::string sql =
    "INSERT INTO '" + noobaa_id_table + "' (NoobaaId, Owner, UserId, "
    "Complete) VALUES (?,?,?,?);";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: preparing NooBaa id insert: {}",
			  sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, noobaa_id.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 2, owner_key.c_str(), -1, SQLITE_TRANSIENT);
  if (pending_user_id) {
    sqlite3_bind_text(st, 3, pending_user_id->c_str(), -1, SQLITE_TRANSIENT);
  } else {
    sqlite3_bind_null(st, 3);
  }
  sqlite3_bind_int(st, 4, pending_user_id ? 0 : 1);

  ConnectionMutex conn{sqlite3_db_mutex(handle())};
  std::lock_guard held{conn};
  if (sqlite3_step(st) != SQLITE_DONE) {
    if (sqlite3_extended_errcode(handle()) == SQLITE_CONSTRAINT_PRIMARYKEY) {
      ldpp_dout_fmt(dpp, 4, "NooBaa id {} is already recorded", noobaa_id);
      return -EEXIST;
    }
    ldpp_dout_fmt(dpp, 0, "ERROR: recording NooBaa id {}: {}", noobaa_id,
			  sqlite3_errmsg(handle()));
    return -EIO;
  }
  return 0;
}

int IdentityDB::get_owner_by_noobaa_id(const DoutPrefixProvider* dpp,
				       const std::string& noobaa_id,
				       std::string& owner_key) const
{
  if (noobaa_id.empty()) {
    return -EINVAL;
  }

  const std::string sql =
    "SELECT Owner FROM '" + noobaa_id_table + "' WHERE NoobaaId = ? "
    "AND Complete = 1;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, noobaa_id.c_str(), -1, SQLITE_TRANSIENT);

  int rc = sqlite3_step(st);
  if (rc == SQLITE_DONE) {
    return -ENOENT;
  }
  if (rc != SQLITE_ROW) {
    return -EIO;
  }
  owner_key = column_text(st, 0);
  return 0;
}

int IdentityDB::get_pending_noobaa_id(const DoutPrefixProvider* dpp,
				       const std::string& noobaa_id,
				       std::string& owner_key,
				       std::string& user_id) const
{
  if (noobaa_id.empty()) {
    return -EINVAL;
  }

  const std::string sql =
    "SELECT Owner, UserId FROM '" + noobaa_id_table + "' "
    "WHERE NoobaaId = ? AND Complete = 0;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, noobaa_id.c_str(), -1, SQLITE_TRANSIENT);

  int rc = sqlite3_step(st);
  if (rc == SQLITE_DONE) {
    return -ENOENT;
  }
  if (rc != SQLITE_ROW) {
    return -EIO;
  }
  owner_key = column_text(st, 0);
  user_id = column_text(st, 1);
  return 0;
}

int IdentityDB::complete_noobaa_id(const DoutPrefixProvider* dpp,
				    const std::string& noobaa_id)
{
  const std::string sql =
    "UPDATE '" + noobaa_id_table + "' SET Complete = 1 "
    "WHERE NoobaaId = ? AND Complete = 0;";
  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, noobaa_id.c_str(), -1, SQLITE_TRANSIENT);
  ConnectionMutex conn{sqlite3_db_mutex(handle())};
  std::lock_guard held{conn};
  if (sqlite3_step(st) != SQLITE_DONE) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  return (sqlite3_changes(handle()) == 0) ? -ENOENT : 0;
}

int IdentityDB::put_adoption_completion(const DoutPrefixProvider* dpp,
					const AdoptionCompletion& c)
{
  const std::string sql =
    "INSERT INTO '" + completion_table + "' (Id, CompletedAt, ConfigRoot, "
    "Identities, Buckets, GatewayVersion, Extensions) "
    "VALUES (1, ?, ?, ?, ?, ?, ?);";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, c.completed_at.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 2, c.config_root.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_int64(st, 3, static_cast<sqlite3_int64>(c.identities));
  sqlite3_bind_int64(st, 4, static_cast<sqlite3_int64>(c.buckets));
  sqlite3_bind_text(st, 5, c.gateway_version.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_int64(st, 6, c.extensions);

  ConnectionMutex conn{sqlite3_db_mutex(handle())};
  std::lock_guard held{conn};
  if (sqlite3_step(st) != SQLITE_DONE) {
    if (sqlite3_extended_errcode(handle()) == SQLITE_CONSTRAINT_PRIMARYKEY) {
      return -EEXIST;
    }
    ldpp_dout_fmt(dpp, 0, "ERROR: writing the completion record: {}",
			  sqlite3_errmsg(handle()));
    return -EIO;
  }
  return 0;
}

int IdentityDB::get_adoption_completion(const DoutPrefixProvider* dpp,
					AdoptionCompletion& c) const
{
  const std::string sql =
    "SELECT CompletedAt, ConfigRoot, Identities, Buckets, GatewayVersion, "
    "Extensions FROM '" + completion_table + "' WHERE Id = 1;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });

  const int step = sqlite3_step(st);
  if (step == SQLITE_DONE) {
    return -ENOENT;
  }
  if (step != SQLITE_ROW) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  c.completed_at = column_text(st, 0);
  c.config_root = column_text(st, 1);
  c.identities = static_cast<uint64_t>(sqlite3_column_int64(st, 2));
  c.buckets = static_cast<uint64_t>(sqlite3_column_int64(st, 3));
  c.gateway_version = column_text(st, 4);
  c.extensions = static_cast<uint32_t>(sqlite3_column_int64(st, 5));
  return 0;
}

namespace {

constexpr const char* ABANDONED_COLUMNS =
  "NoobaaId, Kind, Name, Stage, Reason, At";

AbandonedRecord row_to_abandoned(sqlite3_stmt* st)
{
  AbandonedRecord r;
  r.noobaa_id = column_text(st, 0);
  r.kind = column_text(st, 1);
  r.name = column_text(st, 2);
  r.stage = column_text(st, 3);
  r.reason = column_text(st, 4);
  r.at = column_text(st, 5);
  return r;
}

} // namespace

int IdentityDB::put_abandoned(const DoutPrefixProvider* dpp,
			      const AbandonedRecord& r)
{
  if (r.noobaa_id.empty() || r.reason.empty()) {
    return -EINVAL;
  }
  const std::string sql =
    "INSERT INTO '" + abandoned_table + "' (" + ABANDONED_COLUMNS + ") "
    "VALUES (?, ?, ?, ?, ?, ?);";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, r.noobaa_id.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 2, r.kind.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 3, r.name.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 4, r.stage.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 5, r.reason.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 6, r.at.c_str(), -1, SQLITE_TRANSIENT);

  ConnectionMutex conn{sqlite3_db_mutex(handle())};
  std::lock_guard held{conn};
  if (sqlite3_step(st) != SQLITE_DONE) {
    if (sqlite3_extended_errcode(handle()) == SQLITE_CONSTRAINT_PRIMARYKEY) {
      return -EEXIST;
    }
    ldpp_dout_fmt(dpp, 4, "abandoning {} failed: {}", r.noobaa_id,
			  sqlite3_errmsg(handle()));
    return -EINVAL;
  }
  return 0;
}

int IdentityDB::remove_abandoned(const DoutPrefixProvider* dpp,
				 const std::string& noobaa_id)
{
  const std::string sql =
    "DELETE FROM '" + abandoned_table + "' WHERE NoobaaId = ?;";
  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, noobaa_id.c_str(), -1, SQLITE_TRANSIENT);
  ConnectionMutex conn{sqlite3_db_mutex(handle())};
  std::lock_guard held{conn};
  if (sqlite3_step(st) != SQLITE_DONE) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  return (sqlite3_changes(handle()) == 0) ? -ENOENT : 0;
}

int IdentityDB::get_abandoned(const DoutPrefixProvider* dpp,
			      const std::string& noobaa_id,
			      AbandonedRecord& r) const
{
  const std::string sql =
    std::string("SELECT ") + ABANDONED_COLUMNS + " FROM '" + abandoned_table
    + "' WHERE NoobaaId = ?;";
  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, noobaa_id.c_str(), -1, SQLITE_TRANSIENT);
  const int step = sqlite3_step(st);
  if (step == SQLITE_DONE) {
    return -ENOENT;
  }
  if (step != SQLITE_ROW) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  r = row_to_abandoned(st);
  return 0;
}

int IdentityDB::list_abandoned(const DoutPrefixProvider* dpp,
			       std::vector<AbandonedRecord>& out) const
{
  out.clear();
  const std::string sql =
    std::string("SELECT ") + ABANDONED_COLUMNS + " FROM '" + abandoned_table
    + "' ORDER BY NoobaaId;";
  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });
  int rc;
  while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
    out.push_back(row_to_abandoned(st));
  }
  if (rc != SQLITE_DONE) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  return 0;
}

int IdentityDB::owner_was_imported(const DoutPrefixProvider* dpp,
				   const std::string& owner_key,
				   bool& imported) const
{
  const std::string sql =
    "SELECT 1 FROM '" + noobaa_id_table + "' WHERE Owner = ? "
    "AND Complete = 1 LIMIT 1;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, owner_key.c_str(), -1, SQLITE_TRANSIENT);

  const int step = sqlite3_step(st);
  if ((step != SQLITE_ROW) && (step != SQLITE_DONE)) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  imported = (step == SQLITE_ROW);
  return 0;
}

int IdentityDB::remove_identity(const DoutPrefixProvider* dpp,
				const std::string& key)
{
  Identity old;
  const bool had = (get_identity(dpp, key, old) == 0);

  const std::string sql =
    "DELETE FROM '" + identity_table + "' WHERE Identity = ?;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, key.c_str(), -1, SQLITE_TRANSIENT);

  if (sqlite3_step(st) != SQLITE_DONE) {
    return -EIO;
  }
  if (had && !old.distinguished_name.empty()) {
    names.forget(old.distinguished_name);
  }
  if (had && old.uid) {
    names.forget_uid(*old.uid);
  }
  /* deleting what is not there is not an error;  the caller asked for
   * it to be gone and it is */
  return 0;
}

int IdentityDB::list_identities(const DoutPrefixProvider* dpp,
				std::vector<Identity>& out) const
{
  const std::string sql =
    std::string("SELECT ") + IDENTITY_COLUMNS + " FROM '" + identity_table
    + "' ORDER BY Identity;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });

  int rc;
  while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
    Identity id;
    int ret = row_to_identity(dpp, st, id);
    if (ret < 0) {
      return ret;
    }
    out.push_back(std::move(id));
  }
  return (rc == SQLITE_DONE) ? 0 : -EIO;
}

int IdentityDB::get_identities_by_uid(const DoutPrefixProvider* dpp,
				      uid_t uid,
				      std::vector<Identity>& out) const
{
  const std::string sql =
    std::string("SELECT ") + IDENTITY_COLUMNS + " FROM '" + identity_table
    + "' WHERE Uid = ? ORDER BY Identity;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_int64(st, 1, static_cast<sqlite3_int64>(uid));

  int rc;
  while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
    Identity id;
    int ret = row_to_identity(dpp, st, id);
    if (ret < 0) {
      return ret;
    }
    out.push_back(std::move(id));
  }
  return (rc == SQLITE_DONE) ? 0 : -EIO;
}

int IdentityDB::get_identities_by_name(const DoutPrefixProvider* dpp,
				       const std::string& name,
				       std::vector<Identity>& out) const
{
  const std::string sql =
    std::string("SELECT ") + IDENTITY_COLUMNS + " FROM '" + identity_table
    + "' WHERE DistinguishedName = ? ORDER BY Identity;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, name.c_str(), -1, SQLITE_TRANSIENT);

  int rc;
  while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
    Identity id;
    int ret = row_to_identity(dpp, st, id);
    if (ret < 0) {
      return ret;
    }
    out.push_back(std::move(id));
  }
  return (rc == SQLITE_DONE) ? 0 : -EIO;
}

NsswitchCache::Table IdentityDB::sweep_table(
  const DoutPrefixProvider* dpp) const
{
  std::vector<Identity> rows;
  NsswitchCache::Table out;
  if (list_identities(dpp, rows) < 0) {
    return out;
  }
  const bool dynamic = names.dynamic_groups();
  for (const auto& id : rows) {
    if (id.directory_backed()) {
      out.names.push_back(id.distinguished_name);
    } else if (dynamic && id.local() && !id.groups) {
      out.uids.push_back(*id.uid);
    }
  }
  return out;
}

void IdentityDB::start_name_sweep()
{
  names.start([this] (const DoutPrefixProvider* dpp) {
    return sweep_table(dpp);
  });
}

namespace {

bool overridden(const std::atomic<int>& o, CephContext* cct,
		const char* option)
{
  const int v = o.load(std::memory_order_relaxed);
  if (v >= 0) {
    return v != 0;
  }
  return cct->_conf.get_val<bool>(option);
}

void force(std::atomic<int>& o, std::optional<bool> on)
{
  o.store(on ? (*on ? 1 : 0) : -1, std::memory_order_relaxed);
  note_all_identities_changed();
}

} // anonymous namespace

bool IdentityDB::user_identity_override() const
{
  return overridden(user_override, cct, "rgw_nsfs_user_identity_override");
}

bool IdentityDB::role_identity_override() const
{
  return overridden(role_override, cct, "rgw_nsfs_role_identity_override");
}

void IdentityDB::force_user_identity_override(std::optional<bool> on)
{
  force(user_override, on);
}

void IdentityDB::force_role_identity_override(std::optional<bool> on)
{
  force(role_override, on);
}

namespace {

/* The supplementary groups a row installs (I8):  its own list if it has
 * one, an empty one included;  else, under
 * rgw_nsfs_dynamic_supplemental_groups, the user's groups from nsswitch
 * -- by name for an nsswitch-resolved row, by uid for a local one -- as
 * NooBaa's request path takes them (`object_sdk.js:313`);  else none.
 * -ENOENT for a local uid nsswitch does not know, or the lookup's
 * -errno. */
int row_groups(const DoutPrefixProvider* dpp, const IdentityDB& db,
	       const Identity& id, uid_t uid, std::vector<gid_t>& out,
	       optional_yield y)
{
  out.clear();
  if (id.groups) {
    out.assign(id.groups->begin(), id.groups->end());
    return 0;
  }
  if (! db.nsswitch_cache().dynamic_groups()) {
    return 0;
  }
  std::vector<uint32_t> g;
  const int ret = id.directory_backed()
    ? db.nsswitch_cache().groups_by_name(dpp, id.distinguished_name, g, y)
    : db.nsswitch_cache().groups_by_uid(dpp, uid, g, y);
  if (ret < 0) {
    return ret;
  }
  out.assign(g.begin(), g.end());
  return 0;
}

} // namespace

int complete_file_credentials(const DoutPrefixProvider* dpp,
			      const IdentityDB& db, Credentials& inout,
			      std::string* key)
{
  std::vector<Identity> rows;
  int ret = db.get_identities_by_uid(dpp, inout.uid, rows);
  if (ret < 0) {
    return ret;
  }
  /* An nsswitch-resolved row stores no uid;  the cache knows which names last
   * resolved to this one. */
  for (const auto& name : db.nsswitch_cache().names_for_uid(inout.uid)) {
    ret = db.get_identities_by_name(dpp, name, rows);
    if (ret < 0) {
      return ret;
    }
  }

  /* A row carrying only placement data asks for no impersonation.  Drop
   * those rather than read an empty group list off them. */
  std::erase_if(rows, [](const Identity& id) {
    return !id.local() && !id.directory_backed();
  });
  if (rows.empty()) {
    /* I8, decision 4:  under the switch a uid no row carries completes
     * with its Unix groups.  The operation runs as the file's owner, and
     * those give it no more than it already has. */
    if (! db.nsswitch_cache().dynamic_groups()) {
      return -ENOENT;
    }
    std::vector<uint32_t> g;
    ret = db.nsswitch_cache().groups_by_uid(dpp, inout.uid, g, null_yield);
    if (ret == -ENOENT) {
      return -ENOENT;
    }
    if (ret < 0) {
      ldpp_dout_fmt(dpp, 0, "ERROR: the groups of uid {}, which owns the file "
			    "and no identity carries, could not be looked up; "
			    " acting on its own rights", inout.uid);
      return -ENODATA;
    }
    inout.groups.assign(g.begin(), g.end());
    return 0;
  }

  /* Rows disagree when what each would install differs (I8):  an
   * explicit list against nsswitch's is a disagreement as two lists are. */
  std::vector<std::vector<gid_t>> installs(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    ret = row_groups(dpp, db, rows[i], inout.uid, installs[i], null_yield);
    if (ret < 0) {
      ldpp_dout_fmt(dpp, 0, "ERROR: the groups of identity {}, which carries "
			    "uid {}, could not be looked up ({});  acting on "
			    "the file owner's own rights", rows[i].key,
			    inout.uid, cpp_strerror(-ret));
      return -ENODATA;
    }
  }
  const auto& first = rows.front();
  for (size_t i = 1; i < rows.size(); ++i) {
    if (installs[i] != installs[0]) {
      ldpp_dout_fmt(dpp, 0, "ERROR: uid {} is carried by {} identities whose "
			    "supplemental group lists differ ({}, {});  a "
			    "file names its owner by uid alone, so it cannot "
			    "say which applies.  Acting on the file owner's "
			    "own rights instead", inout.uid, rows.size(),
			    first.key, rows[i].key);
      return -ENODATA;
    }
  }

  inout.groups = std::move(installs[0]);
  /* Only one row names an identity.  Where several agree, their
   * credentials coincide and their keys do not, so there is nothing
   * to name. */
  if (key && (rows.size() == 1)) {
    *key = first.key;
  }
  return 0;
}

namespace {

int resolve_key(const DoutPrefixProvider* dpp, const IdentityDB& db,
		const std::string& key, Credentials& out, optional_yield y)
{

  Identity id;
  int ret = db.get_identity(dpp, key, id);
  if (ret < 0) {
    return ret;			/* -ENOENT among them */
  }

  if (id.directory_backed()) {
    ResolvedName rn;
    ret = db.nsswitch_cache().resolve(dpp, id.distinguished_name, rn, y);
    if (ret < 0) {
      ldpp_dout_fmt(dpp, 4, "identity {} names {}, which nsswitch did not "
			    "resolve ({});  denying it rather than serving it "
			    "unimpersonated", key, id.distinguished_name,
			    cpp_strerror(-ret));
      return -EPERM;
    }
    out.uid = rn.uid;
    out.gid = rn.gid;
  } else if (! id.local()) {
    /* a row carrying only placement or provenance data asks for no
     * impersonation, which is not the same as asking for one we
     * cannot give */
    return -ENOENT;
  } else {
    out.uid = *id.uid;
    out.gid = *id.gid;
  }

  /* An explicitly empty list gives an empty vector, as does an absent
   * one with the switch off, and the caller installs it rather than
   * skipping the call -- NooBaa's ThreadScope issues setgroups(0, NULL)
   * for exactly this case.  Under the switch an absent list is
   * nsswitch's (I8), and a lookup that cannot give it refuses, as
   * NooBaa's request does. */
  ret = row_groups(dpp, db, id, out.uid, out.groups, y);
  if (ret < 0) {
    ldpp_dout_fmt(dpp, 4, "identity {} has no group list, and nsswitch did "
			  "not give uid {}'s groups ({});  denying it rather "
			  "than serving it with fewer groups than the site "
			  "gives it", key, out.uid, cpp_strerror(-ret));
    return -EPERM;
  }
  return 0;
}

} // anonymous namespace

int resolve_credentials(const DoutPrefixProvider* dpp, const IdentityDB& db,
			const rgw_owner& owner, Credentials& out,
			optional_yield y)
{
  return resolve_key(dpp, db, to_string(owner), out, y);
}

int resolve_role_credentials(const DoutPrefixProvider* dpp,
			     const IdentityDB& db, const std::string& role_id,
			     const rgw_account_id& account, Credentials& out,
			     optional_yield y, std::string* row)
{
  std::string key;
  int ret = -ENOENT;
  if (db.role_identity_override()) {
    key = role_identity_key(role_id);
    ret = resolve_key(dpp, db, key, out, y);
  }
  if ((ret == -ENOENT) && !account.empty()) {
    key = to_string(rgw_owner{account});
    ret = resolve_key(dpp, db, key, out, y);
  }
  if (row && ((ret == 0) || (ret == -EPERM))) {
    *row = key;
  }
  return ret;
}

int resolve_credentials(const DoutPrefixProvider* dpp, const IdentityDB& db,
			const rgw_user& user, const rgw_account_id& account,
			Credentials& out, optional_yield y, std::string* row)
{
  /* I9:  an account user's own row is consulted only under
   * rgw_nsfs_user_identity_override;  without it the user runs as its
   * account, whatever rows exist */
  if (!account.empty() && !db.user_identity_override()) {
    rgw_owner owner{account};
    int ret = resolve_credentials(dpp, db, owner, out, y);
    if (row && ((ret == 0) || (ret == -EPERM))) {
      *row = to_string(owner);
    }
    return ret;
  }
  rgw_owner owner{user};
  int ret = resolve_credentials(dpp, db, owner, out, y);
  if ((ret == -ENOENT) && !account.empty()) {
    owner = account;
    ret = resolve_credentials(dpp, db, owner, out, y);
  }
  if (row && ((ret == 0) || (ret == -EPERM))) {
    *row = to_string(owner);
  }
  return ret;
}

/* ---------------------------------------------------------------- *
 * Bucket placement.  P1:  the column and the accessor.
 * ---------------------------------------------------------------- */

namespace {

constexpr const char* PLACEMENT_COLUMNS =
  "BucketName, Tenant, Path, Owner, DefaultLocation";

BucketPlacement row_to_placement(sqlite3_stmt* st)
{
  BucketPlacement bp;
  bp.bucket_name = column_text(st, 0);
  bp.tenant = column_text(st, 1);
  bp.path = column_text(st, 2);
  bp.owner = column_text(st, 3);
  bp.default_location = (sqlite3_column_int(st, 4) != 0);
  return bp;
}

} // namespace

/* Both writers.  `repoint` is put's:  an existing row for the key
 * takes the new path.  Without it a second row for the key is rejected,
 * which is what makes creation exclusive.
 *
 * Neither uses OR REPLACE.  With UNIQUE (Path) it would delete
 * whichever other bucket's row held the path, silently. */
int IdentityDB::write_bucket_placement(const DoutPrefixProvider* dpp,
				       const BucketPlacement& bp,
				       bool repoint)
{
  if (bp.bucket_name.empty() || bp.owner.empty()) {
    return -EINVAL;
  }
  /* Rejected here with a message rather than left to the CHECK, so an
   * operator learns what was wrong with it
   * (`archive/NSFS_BUCKET_PLACEMENT_PLAN.md` §9). */
  if (!placement_path_is_acceptable(bp.path)) {
    ldpp_dout_fmt(dpp, 4, "bucket placement {} rejected: \"{}\" is not an "
			  "absolute canonical path", bp.bucket_name, bp.path);
    return -EINVAL;
  }
  /* after the statement, whatever it did:  declared first, so it runs
   * once the connection's mutex below is released */
  auto drop = make_scope_guard([this, &bp] {
    invalidate_bucket_placement(bp.bucket_name, bp.tenant);
  });

  /* Each slash gives the byte length of an ancestor. Bind prefixes of
   * the same buffer for indexed equality lookups. Descendants occupy
   * the binary index range [path || '/', path || '0'). Both checks and
   * the insert run in one SQLite statement. */
  std::vector<size_t> parents;
  for (auto pos = bp.path.find('/', 1); pos != std::string::npos;
       pos = bp.path.find('/', pos + 1)) {
    parents.push_back(pos);
  }
  std::string sql =
    "INSERT INTO '" + placement_table + "' (" + PLACEMENT_COLUMNS + ") "
    "SELECT ?1, ?2, ?3, ?4, ?5 WHERE NOT EXISTS ("
    "  SELECT 1 FROM '" + placement_table + "'"
    "  WHERE NOT (BucketName = ?1 AND Tenant = ?2)"
    "  AND ((Path >= ?3 || '/' AND Path < ?3 || '0')";
  const int max_params = sqlite3_limit(handle(), SQLITE_LIMIT_VARIABLE_NUMBER, -1);
  const size_t bound = std::min(parents.size(), size_t(std::max(0, max_params - 5)));
  if (!parents.empty()) {
    sql += " OR Path IN (";
    for (size_t i = 0; i < parents.size(); ++i) {
      if (i < bound) {
        sql += "?,";
      } else {
        /* A deep path can exceed SQLite's host parameter limit. printf's
         * precision is in UTF-8 bytes. Only the length goes into SQL. */
        sql += fmt::format("printf('%.{}s', ?3),", parents[i]);
      }
    }
    sql.back() = ')';
  }
  sql += "))";
  if (repoint) {
    sql += " ON CONFLICT (BucketName, Tenant) DO UPDATE SET Path = excluded.Path,"
	   " Owner = excluded.Owner, DefaultLocation = excluded.DefaultLocation";
  }
  sql += ";";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });

  sqlite3_bind_text(st, 1, bp.bucket_name.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 2, bp.tenant.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 3, bp.path.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 4, bp.owner.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_int(st, 5, bp.default_location ? 1 : 0);
  for (size_t i = 0; i < bound; ++i) {
    if (sqlite3_bind_text(st, 6 + i, bp.path.data(), parents[i],
                          SQLITE_STATIC) != SQLITE_OK) {
      return -EIO;
    }
  }

  ConnectionMutex conn{sqlite3_db_mutex(handle())};
  std::lock_guard held{conn};
  if (sqlite3_step(st) != SQLITE_DONE) {
    const int ext = sqlite3_extended_errcode(handle());
    ldpp_dout_fmt(dpp, 4, "bucket placement {} at {} failed: {}",
			  bp.bucket_name, bp.path, sqlite3_errmsg(handle()));
    if ((ext != SQLITE_CONSTRAINT_PRIMARYKEY) &&
	(ext != SQLITE_CONSTRAINT_UNIQUE)) {
      return -EINVAL;
    }
    /* A row this name already has is -EEXIST, whichever constraint
     * SQLite names:  the same name at the same path breaks both the key
     * and UNIQUE (Path), and it reports the latter. */
    BucketPlacement held;
    if (get_bucket_placement_db(dpp, bp.bucket_name, bp.tenant, held) == 0) {
      return -EEXIST;
    }
    return -EADDRINUSE;
  }
  if (sqlite3_changes(handle()) == 0) {
    ldpp_dout_fmt(dpp, 4, "bucket placement {} at {} rejected: another "
			  "bucket's directory contains it or lies inside it",
			  bp.bucket_name, bp.path);
    return -EADDRINUSE;
  }
  return 0;
}

int IdentityDB::put_bucket_placement(const DoutPrefixProvider* dpp,
				     const BucketPlacement& bp)
{
  return write_bucket_placement(dpp, bp, true);
}

int IdentityDB::insert_bucket_placement(const DoutPrefixProvider* dpp,
					const BucketPlacement& bp)
{
  return write_bucket_placement(dpp, bp, false);
}

void IdentityDB::PlacementCache::observe(ConfigProxy& config)
{
  if (!conf) {
    conf = &config;
    conf->add_observer(this);
  }
  handle_conf_change(config, {});
}

IdentityDB::PlacementCache::~PlacementCache()
{
  if (conf) {
    conf->remove_observer(this);
  }
}

void IdentityDB::PlacementCache::handle_conf_change(
    const ConfigProxy& config, const std::set<std::string>&)
{
  std::lock_guard refresh{refresh_mutex};
  ttl.store(config.get_val<uint64_t>(ttl_option));
  for (auto& sh : shards) {
    std::unique_lock l{sh.m};
    ++sh.gen;
    sh.map.clear();
  }
}

int IdentityDB::get_bucket_placement(const DoutPrefixProvider* dpp,
				     const std::string& bucket_name,
				     const std::string& tenant,
				     BucketPlacement& out, bool* cache_hit) const
{
  if (!cache_hit) {
    return get_bucket_placement_db(dpp, bucket_name, tenant, out);
  }
  *cache_hit = false;
  const auto ttl = placement_cache.ttl.load();
  if (!ttl) {
    return get_bucket_placement_db(dpp, bucket_name, tenant, out);
  }
  const std::string k = PlacementCache::key(bucket_name, tenant);
  auto& sh = placement_cache.shard(k);
  const auto now = ceph::coarse_mono_clock::now();
  uint64_t gen;
  {
    std::shared_lock l{sh.m};
    if (auto it = sh.map.find(k); (it != sh.map.end()) &&
	(!it->second.expired(now, ttl))) {
      *cache_hit = true;
      out = it->second.bp;
      return 0;
    }
    gen = sh.gen;
  }

  const int r = get_bucket_placement_db(dpp, bucket_name, tenant, out);
  if (r < 0) {
    return r;	/* a miss, or an error:  neither is kept */
  }
  std::unique_lock l{sh.m};
  if (sh.gen != gen) {
    return 0;	/* changed while we read it:  what we read may be old */
  }
  if (sh.map.size() >= PlacementCache::MAX_PER_SHARD) {
    std::erase_if(sh.map, [now, ttl](const auto& e) {
      return e.second.expired(now, ttl);
    });
    if (sh.map.size() >= PlacementCache::MAX_PER_SHARD) {
      sh.map.clear();
    }
  }
  sh.map.insert_or_assign(k, PlacementCache::Entry{out, now});
  return 0;
}

void IdentityDB::invalidate_bucket_placement(const std::string& bucket_name,
					     const std::string& tenant)
{
  const std::string k = PlacementCache::key(bucket_name, tenant);
  auto& sh = placement_cache.shard(k);
  std::unique_lock l{sh.m};
  ++sh.gen;
  sh.map.erase(k);
}

/* PRAGMA data_version changes between two reads on a connection only if
 * another connection committed in between, in every journal mode;  the
 * gateway has one connection, so a change is another process's.  In a
 * rollback mode a writer mid-commit holds the database exclusively, and
 * the read fails with SQLITE_BUSY, which -- like any failure -- counts
 * as a change.  In wal the read does not wait:  it sees the last commit
 * completed before it; the watcher samples again on a periodic deadline. */
bool IdentityDB::changed_elsewhere(const DoutPrefixProvider* dpp)
{
  sqlite3_stmt* stmt = nullptr;
  int64_t version = -1;
  int rc = sqlite3_prepare_v2(handle(), "PRAGMA data_version", -1, &stmt,
			      nullptr);
  if (rc == SQLITE_OK) {
    rc = sqlite3_step(stmt);
    if (rc == SQLITE_ROW) {
      version = sqlite3_column_int64(stmt, 0);
    }
  }
  sqlite3_finalize(stmt);
  if (version < 0) {
    ldpp_dout_fmt(dpp, 10, "nsfs: PRAGMA data_version: {}",
		  sqlite3_errstr(rc));
    return true;
  }
  const bool changed = (version != seen_data_version);
  seen_data_version = version;
  return changed;
}

int IdentityDB::get_bucket_placement_db(const DoutPrefixProvider* dpp,
					const std::string& bucket_name,
					const std::string& tenant,
					BucketPlacement& out) const
{
  const std::string sql =
    std::string("SELECT ") + PLACEMENT_COLUMNS + " FROM '"
    + placement_table + "' WHERE BucketName = ? AND Tenant = ?;";

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });

  sqlite3_bind_text(st, 1, bucket_name.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 2, tenant.c_str(), -1, SQLITE_TRANSIENT);

  const int step = sqlite3_step(st);
  if (step == SQLITE_DONE) {
    /* No row, which is what a bucket at the default location looks
     * like.  The ordinary case, and not an error. */
    return -ENOENT;
  }
  if (step != SQLITE_ROW) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }

  out = row_to_placement(st);
  return 0;
}

int IdentityDB::remove_bucket_placement(const DoutPrefixProvider* dpp,
					const std::string& bucket_name,
					const std::string& tenant)
{
  const std::string sql =
    "DELETE FROM '" + placement_table
    + "' WHERE BucketName = ? AND Tenant = ?;";
  auto drop = make_scope_guard([this, &bucket_name, &tenant] {
    invalidate_bucket_placement(bucket_name, tenant);
  });

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });

  sqlite3_bind_text(st, 1, bucket_name.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 2, tenant.c_str(), -1, SQLITE_TRANSIENT);

  if (sqlite3_step(st) != SQLITE_DONE) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  /* Removing a row that is not there is not a failure:  a bucket at
   * the default location has none. */
  return 0;
}

int IdentityDB::set_bucket_placement_owner(const DoutPrefixProvider* dpp,
					   const std::string& bucket_name,
					   const std::string& tenant,
					   const std::string& owner)
{
  if (owner.empty()) {
    return -EINVAL;
  }
  const std::string sql =
    "UPDATE '" + placement_table + "' SET Owner = ? "
    "WHERE BucketName = ? AND Tenant = ?;";
  auto drop = make_scope_guard([this, &bucket_name, &tenant] {
    invalidate_bucket_placement(bucket_name, tenant);
  });

  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(handle(), sql.c_str(), -1, &st, nullptr)
      != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, owner.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 2, bucket_name.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(st, 3, tenant.c_str(), -1, SQLITE_TRANSIENT);

  if (sqlite3_step(st) != SQLITE_DONE) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(handle()));
    return -EIO;
  }
  return 0;
}

namespace {

/* Run a placement query with its parameters bound, collecting rows. */
template <typename Bind>
int collect_placements(const DoutPrefixProvider* dpp, sqlite3* h,
		       const std::string& sql, Bind&& bind,
		       std::vector<BucketPlacement>& out)
{
  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(h, sql.c_str(), -1, &st, nullptr) != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(h));
    return -EIO;
  }
  auto finalize = make_scope_guard([st] { sqlite3_finalize(st); });
  bind(st);

  int rc;
  while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
    out.push_back(row_to_placement(st));
  }
  if (rc != SQLITE_DONE) {
    ldpp_dout_fmt(dpp, 0, "ERROR: {}", sqlite3_errmsg(h));
    return -EIO;
  }
  return 0;
}

} // namespace

int IdentityDB::list_bucket_placements_by_owner(
  const DoutPrefixProvider* dpp, const std::string& owner,
  const std::string& tenant, const std::string& marker,
  const std::string& end_marker, uint64_t max,
  std::vector<BucketPlacement>& out) const
{
  out.clear();
  const std::string sql =
    std::string("SELECT ") + PLACEMENT_COLUMNS + " FROM '"
    + placement_table + "' WHERE Owner = ?1 AND Tenant = ?2"
    " AND BucketName > ?3 AND (?4 = '' OR BucketName < ?4)"
    " ORDER BY BucketName LIMIT ?5;";
  return collect_placements(dpp, handle(), sql, [&](sqlite3_stmt* st) {
      sqlite3_bind_text(st, 1, owner.c_str(), -1, SQLITE_TRANSIENT);
      sqlite3_bind_text(st, 2, tenant.c_str(), -1, SQLITE_TRANSIENT);
      sqlite3_bind_text(st, 3, marker.c_str(), -1, SQLITE_TRANSIENT);
      sqlite3_bind_text(st, 4, end_marker.c_str(), -1, SQLITE_TRANSIENT);
      sqlite3_bind_int64(st, 5, static_cast<sqlite3_int64>(max));
    }, out);
}

int IdentityDB::list_bucket_placements(const DoutPrefixProvider* dpp,
				       const std::string& marker,
				       uint64_t max,
				       std::vector<BucketPlacement>& out) const
{
  out.clear();
  const std::string sql =
    std::string("SELECT ") + PLACEMENT_COLUMNS + " FROM '"
    + placement_table + "' WHERE BucketName > ?1"
    " ORDER BY BucketName, Tenant LIMIT ?2;";
  return collect_placements(dpp, handle(), sql, [&](sqlite3_stmt* st) {
      sqlite3_bind_text(st, 1, marker.c_str(), -1, SQLITE_TRANSIENT);
      sqlite3_bind_int64(st, 2, static_cast<sqlite3_int64>(max));
    }, out);
}

namespace {
/* One text column per row, in order, after `marker`, at most `max`.
 * `sql` binds the marker as ?1 and the limit as ?2. */
int list_keys(const DoutPrefixProvider* dpp, sqlite3* db,
	      const std::string& sql, const char* what,
	      const std::string& marker, uint64_t max,
	      std::list<std::string>& out)
{
  out.clear();
  sqlite3_stmt* st = nullptr;
  if (sqlite3_prepare_v2(db, sql.c_str(), -1, &st, nullptr) != SQLITE_OK) {
    ldpp_dout_fmt(dpp, 0, "ERROR: listing {}: {}", what, sqlite3_errmsg(db));
    return -EIO;
  }
  auto done = make_scope_guard([st] { sqlite3_finalize(st); });
  sqlite3_bind_text(st, 1, marker.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_int64(st, 2, static_cast<sqlite3_int64>(max));
  int rc;
  while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
    const unsigned char* key = sqlite3_column_text(st, 0);
    if (key) {
      out.emplace_back(reinterpret_cast<const char*>(key));
    }
  }
  return (rc == SQLITE_DONE) ? 0 : -EIO;
}
} // namespace

int IdentityDB::list_account_ids(const DoutPrefixProvider* dpp,
				 const std::string& marker, uint64_t max,
				 std::list<std::string>& out)
{
  return list_keys(dpp, handle(),
		   "SELECT AccountID FROM '" + getAccountTable() + "'"
		   " WHERE AccountID > ?1 ORDER BY AccountID LIMIT ?2;",
		   "accounts", marker, max, out);
}

int IdentityDB::list_topic_keys(const DoutPrefixProvider* dpp,
				const std::string& marker, uint64_t max,
				std::list<std::string>& out)
{
  /* RGW's topic metadata key, `<tenant>:<name>`;  the table's Tenant is
   * the owner's tenant, or its account id, which is the key's first
   * half either way (`get_topic_metadata_key()`) */
  return list_keys(dpp, handle(),
		   "SELECT Tenant || ':' || TopicName AS MetaKey FROM '"
		   + getTopicTable() + "'"
		   " WHERE MetaKey > ?1 ORDER BY MetaKey LIMIT ?2;",
		   "topics", marker, max, out);
}

}}} // namespace rgw::sal::nsfs
