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
#include <fmt/format.h>
#include <map>
#include <tuple>

#include "rapidjson/document.h"
#include "rapidjson/stringbuffer.h"
#include "rapidjson/writer.h"

#include "common/ceph_json.h"
#include "common/dout_fmt.h"
#include "common/errno.h"

#include "rgw_account.h"
#include "rgw_auth.h"
#include "rgw_common.h"
#include "rgw_formats.h"
#include "rgw_iam_policy.h"
#include "rgw_rest_iam.h"
#include "rgw_role.h"
#include "rgw_user.h"

#include "../rgw_sal_nsfs.h"
#include "noobaa_bucket_import.h"
#include "noobaa_import.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw { namespace sal { namespace nsfs {

namespace {

/* The inline policy `rgw_nsfs_adoption_role_rights=account` writes on
 * an imported role (DECISIONS.md 2026-10-26).  At NooBaa 5.23 a role
 * session acts with all of its account's rights;  in RGW an identity
 * allow on `*` gives the account's own buckets, and another account's
 * still needs that bucket's policy, as the account's own rights do. */
constexpr const char* ROLE_MIGRATION_POLICY_NAME = "NooBaaRoleMigration";
constexpr const char* ROLE_MIGRATION_POLICY =
  R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow",)"
  R"("Action":"s3:*","Resource":"*"}]})";

/* NooBaa's `assume_role_policy` as an RGW trust policy, principals
 * still NooBaa's.
 *
 * Translated to evaluate as NooBaa 5.23 evaluates it
 * (`sts_rest.js:195-232`), which is the only place it is read, and only
 * for AssumeRole:  `effect` is `allow` or, for any other value, deny;  a
 * statement applies when an action is `*`, `sts:*` or `sts:AssumeRole`,
 * so one that applies becomes `sts:AssumeRole` and one that does not is
 * dropped -- copying `*` would also admit AssumeRoleWithWebIdentity,
 * which `role_config` never governed;  a principal is an email or `*`.
 * A policy left with no statement admits no one, as NooBaa's does, and
 * is written as an explicit deny so that it still parses.
 *
 * Returns 0, or -EBADMSG with `why`. */
int trust_policy_from(JSONObj* policy, std::string& out, std::string& why)
{
  std::string version;
  std::vector<std::tuple<bool, std::vector<std::string>>> applied;
  try {
    JSONDecoder::decode_json("version", version, policy);
    JSONObj* stmts = policy->find_obj("statement");
    if (!stmts || !stmts->is_array()) {
      why = "assume_role_policy has no statement array";
      return -EBADMSG;
    }
    for (auto i = stmts->find_first(); !i.end(); ++i) {
      std::string effect;
      std::vector<std::string> actions, principals;
      JSONDecoder::decode_json("effect", effect, *i);
      JSONDecoder::decode_json("action", actions, *i);
      JSONDecoder::decode_json("principal", principals, *i);
      const bool assume = std::any_of(
	actions.begin(), actions.end(), [](const std::string& a) {
	  return (a == "*") || (a == "sts:*") || (a == "sts:AssumeRole");
	});
      if (!assume) {
	continue;
      }
      applied.emplace_back(effect == "allow", std::move(principals));
    }
  } catch (const JSONDecoder::err& e) {
    why = std::string("assume_role_policy: ") + e.what();
    return -EBADMSG;
  }
  if (applied.empty()) {
    applied.emplace_back(false, std::vector<std::string>{"*"});
  }

  rapidjson::StringBuffer buf;
  rapidjson::Writer<rapidjson::StringBuffer> w(buf);
  w.StartObject();
  w.Key("Version");
  w.String(version.empty() ? "2012-10-17" : version.c_str());
  w.Key("Statement");
  w.StartArray();
  for (const auto& [allow, principals] : applied) {
    w.StartObject();
    w.Key("Effect");
    w.String(allow ? "Allow" : "Deny");
    w.Key("Action");
    w.String("sts:AssumeRole");
    w.Key("Principal");
    w.StartObject();
    w.Key("AWS");
    w.StartArray();
    for (const auto& p : principals) {
      w.String(p.c_str());
    }
    w.EndArray();
    w.EndObject();
    w.EndObject();
  }
  w.EndArray();
  w.EndObject();
  out.assign(buf.GetString(), buf.GetSize());
  return 0;
}

const NooBaaIdentity* find_source(const NooBaaStoreContents& contents,
				  const std::string& noobaa_id)
{
  for (const auto& i : contents.identities) {
    if (i.id == noobaa_id) {
      return &i;
    }
  }
  return nullptr;
}

/* NooBaa's POSIX identity into the nsfs identity row.
 *
 * `uid`/`gid` or a distinguished name, never both -- NooBaa's schema is
 * a `oneOf` and the nsfs table's is a CHECK, so a record that violated
 * it could not be stored here either.  `user` takes the
 * distinguished-name form for the anonymous account (§6.8). */
void fill_posix(const NooBaaIdentity& src, Identity& row)
{
  switch (src.posix.kind) {
  case NooBaaPosixConfig::Kind::Ids:
    row.uid = static_cast<uint32_t>(src.posix.uid);
    row.gid = static_cast<uint32_t>(src.posix.gid);
    break;
  case NooBaaPosixConfig::Kind::DistinguishedName:
    row.distinguished_name = src.posix.distinguished_name;
    break;
  case NooBaaPosixConfig::Kind::Unset:
    break;
  }

  /* An explicit list overrides the directory entirely, and an empty
   * list is not the same as no list:  empty means no supplementary
   * groups, which is a grant decision (§2.4).  The column carries the
   * same three states, so the distinction survives. */
  if (src.posix.have_supplemental_groups) {
    std::vector<uint32_t> g;
    for (int64_t v : src.posix.supplemental_groups) {
      g.push_back(static_cast<uint32_t>(v));
    }
    row.groups = std::move(g);
  }

  row.new_buckets_path = src.posix.new_buckets_path;
  row.custom_bucket_path_allowed_list =
    src.posix.custom_bucket_path_allowed_list;
  row.fs_backend = src.posix.fs_backend;

  if (src.have_force_md5_etag) {
    row.force_md5_etag = src.force_md5_etag;
  }
}

/* The grant NooBaa's `allow_bypass_governance` means.
 *
 * NooBaa's flag is a boolean on the account's `nsfs_account_config`;
 * RGW expresses the same permission as an IAM action, so the import
 * writes the policy rather than inventing a column
 * (`ACCOUNT_IMPORT.md` §2.2).  Named so a reader of the policy list
 * can tell where it came from. */
const char* bypass_governance_policy()
{
  return R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow",)"
	 R"("Action":["s3:BypassGovernanceRetention"],)"
	 R"("Resource":["arn:aws:s3:::*"]}]})";
}

/* NooBaa's refusal of the same permission, for an account root user.
 *
 * A root user doesn't require permission because RGW permits every action on what its account owns,
 * adding NooBaa's refusal policy overrides default root user permission.
 * Explicit deny in iam_policy is prioritized in `evaluate_iam_policies()` over root user permissions.
 * Used only when rgw_nsfs_adoption_deny_root_bypass_governance is true. */
const char* deny_bypass_governance_policy()
{
  return R"({"Version":"2012-10-17","Statement":[{"Effect":"Deny",)"
	 R"("Action":["s3:BypassGovernanceRetention"],)"
	 R"("Resource":["arn:aws:s3:::*"]}]})";
}

/* Attach a `policy` to the user's, without modifying the ones that he already carries. */
int attach_user_policy(const DoutPrefixProvider* dpp, optional_yield y,
			 rgw::sal::User* user, const char* name,
			 const char* policy)
{
  return retry_raced_user_write(dpp, y, user, [=] {
    rgw::sal::Attrs& attrs = user->get_attrs();
    std::map<std::string, std::string> policies;
    if (auto i = attrs.find(RGW_ATTR_USER_POLICY); i != attrs.end()) {
      try {
	auto bl = i->second.cbegin();
	ceph::decode(policies, bl);
      } catch (const buffer::error&) {
	ldpp_dout_fmt(dpp, 0, "ERROR: import: {} carries user policies that "
			      "do not decode", to_string(user->get_id()));
	return -EIO;
      }
    }
    policies[name] = policy;

    bufferlist bl;
    ceph::encode(policies, bl);
    attrs[RGW_ATTR_USER_POLICY] = std::move(bl);
    return user->store_user(dpp, y, false);
  });
}

/* `rgw::account::create()` writes the account it made to a flusher,
 * as the admin command it serves does.  Nothing reads it here. */
class DiscardFlusher : public RGWFormatterFlusher {
  JSONFormatter f;
protected:
  void do_flush() override {
    f.reset();
  }
public:
  DiscardFlusher() : RGWFormatterFlusher(&f) {}
};

/* NooBaa's ISO 8601 timestamp, or nothing:  an unreadable one leaves
 * RGW to stamp the time of import, as it would anyway. */
std::optional<ceph::real_time> noobaa_time(const std::string& text)
{
  ceph::real_time t;
  if (text.empty() || (parse_time(text.c_str(), &t) < 0)) {
    return std::nullopt;
  }
  return t;
}

/* One access key, through the path `radosgw-admin key create` runs.
 *
 * That path rejects a key id another RGW user holds.  It creates every
 * key active, so a key NooBaa holds deactivated is made inactive by a
 * second operation, a modify, which is how RGW deactivates one.  `held`
 * is a key `uid` holds already, from a run that stopped part way:  only
 * the modify is run. */
int add_access_key(const DoutPrefixProvider* dpp, optional_yield y,
		   NSFSDriver* driver, const rgw_user& uid,
		   const NooBaaAccessKey& ak, bool held, std::string& err)
{
  if (!held) {
    RGWUserAdminOpState op(driver);
    op.set_user_id(uid);
    op.set_key_type(KEY_TYPE_S3);
    op.set_access_key(ak.access_key);
    op.set_secret_key(ak.secret_key);
    op.create_date = noobaa_time(ak.creation_date);

    RGWUser user;
    int ret = user.init(dpp, driver, op, y);
    if (ret < 0) {
      return ret;
    }
    ret = user.keys.add(dpp, op, y, &err);
    if (ret < 0) {
      return ret;
    }
  }
  if (!ak.deactivated) {
    return 0;
  }

  RGWUserAdminOpState mod(driver);
  mod.set_user_id(uid);
  mod.set_key_type(KEY_TYPE_S3);
  mod.set_access_key(ak.access_key);
  mod.set_access_key_active(false);

  RGWUser again;
  int ret = again.init(dpp, driver, mod, y);
  if (ret < 0) {
    return ret;
  }
  return again.keys.add(dpp, mod, y, &err);
}

} // namespace

int check_rgw_state(const DoutPrefixProvider* dpp, optional_yield y,
		    NSFSDriver* driver, ImportPlan& plan)
{
  IdentityDB* db = driver->get_identity_db();
  if (!db) {
    return -ENOENT;
  }

  for (auto& e : plan.entries) {
    /* Already imported is not a collision.  Recognised by NooBaa's id,
     * which is the whole reason the column exists -- a name-keyed
     * check would report every renamed account as a conflict with
     * itself. */
    std::string existing;
    if (db->get_owner_by_noobaa_id(dpp, e.noobaa_id, existing) == 0) {
      continue;
    }
    if (e.anonymous) {
      /* No account and no user, so there is no name or email to
       * collide.  The row either exists or does not. */
      continue;
    }

    /* An import in progress:  what it wrote is its own, not a
     * collision. */
    std::string pending_owner, pending_user;
    const bool pending = db->get_pending_noobaa_id(dpp, e.noobaa_id,
						    pending_owner,
						    pending_user) == 0;

    RGWAccountInfo info;
    Attrs attrs;
    RGWObjVersionTracker objv;

    if (!e.iam_user) {
      if ((driver->load_account_by_name(dpp, y, e.tenant, e.name,
					info, attrs, objv) == 0) &&
	  !(pending && info.id == pending_owner)) {
	e.failed.push_back(
	    "an RGW account named " + e.name + " already exists, and it is "
	    "not the one _id " + e.noobaa_id + " was imported as");
      }
      /* an account's only:  an IAM user is written with no email */
      if (!e.email.empty() &&
	  (driver->load_account_by_email(dpp, y, e.email,
					 info, attrs, objv) == 0) &&
	  !(pending && info.id == pending_owner)) {
	e.failed.push_back(
	    "the email \"" + e.email + "\" is already in RGW's index, "
	    "which is shared across users and accounts, so _id " +
	    e.noobaa_id + " cannot take it");
      }
    }
    /* An access key is unique across RGW.  The user-add path rejects
     * one already held, but only when it reaches that key -- after the
     * account and the user exist -- so it is checked here, before
     * anything is written. */
    for (const auto& k : e.access_key_ids) {
      std::unique_ptr<User> holder;
      if ((driver->get_user_by_access_key(dpp, k, y, &holder) == 0) &&
	  !(pending && holder->get_id().id == pending_user)) {
	e.failed.push_back(
	    "the access key " + k + " of _id " + e.noobaa_id + " is already "
	    "held by RGW user " + holder->get_id().to_str());
      }
    }
  }

  fail_users_of_failed_accounts(plan);
  return 0;
}

int import_identities(const DoutPrefixProvider* dpp, optional_yield y,
		      NSFSDriver* driver,
		      const NooBaaStoreContents& contents,
		      const ImportPlan& plan,
		      ImportResult& result,
		      bool preview)
{
  IdentityDB* db = driver->get_identity_db();
  if (!db) {
    return -ENOENT;
  }

  /* I8:  a store whose list-less accounts take their groups from
   * nsswitch cannot be served by a gateway that gives them none -- it
   * would strip the groups the site depends on (ACCOUNT_IMPORT.md §2.5
   * point 4).  Refused before anything is written. */
  if (contents.settings.dynamic_supplemental_groups
      && !db->nsswitch_cache().dynamic_groups()) {
    result.failures.push_back(
      "the store has NSFS_ENABLE_DYNAMIC_SUPPLEMENTAL_GROUPS on and this "
      "gateway has rgw_nsfs_dynamic_supplemental_groups off;  set it to "
      "match before importing");
    ldpp_dout_fmt(dpp, 0, "ERROR: adoption:  {}", result.failures.back());
    return -EINVAL;
  }

  /* `noobaa_id` -> the owner string an identity row is keyed on, for
   * this run.  In memory, because the column is the durable form
   * (§3.4). */
  std::map<std::string, std::string> owner_by_noobaa_id;

  auto fail = [&result](const std::string& who, const std::string& what) {
    result.failures.push_back(who + ": " + what);
  };

  /* An nsswitch-resolved row's name, resolved now, so one nsswitch does
   * not know is reported by the import rather than by a refused
   * request. */
  auto check_name = [&](const Identity& row) {
    if (row.distinguished_name.empty()) {
      return;
    }
    ResolvedName rn;
    const int r = db->nsswitch_cache().resolve(dpp, row.distinguished_name, rn,
					   y);
    if (r < 0) {
      result.unresolved_names.push_back(
	row.key + ": " + row.distinguished_name + " (" + cpp_strerror(-r)
	+ ")");
    }
  };
  /* I8:  the same for a list-less local row's uid, under the switch */
  auto check_uid = [&](const Identity& row) {
    if (!row.uid || row.groups || !db->nsswitch_cache().dynamic_groups()) {
      return;
    }
    std::vector<uint32_t> g;
    const int r = db->nsswitch_cache().groups_by_uid(dpp, *row.uid, g, y);
    if (r < 0) {
      result.unresolved_uids.push_back(
	row.key + ": uid " + std::to_string(*row.uid) + " ("
	+ cpp_strerror(-r) + ")");
    }
  };

  /* ---- pass one:  identities ---- */

  for (const auto& f : plan.failures()) {
    result.failures.push_back(f);
  }

  for (const auto& e : plan.entries) {
    if (!e.failed.empty()) {
      continue;
    }
    const NooBaaIdentity* src = find_source(contents, e.noobaa_id);
    if (!src) {
      fail(e.noobaa_name, "no source record, which cannot happen unless the "
	   "plan and the store disagree");
      continue;
    }

    /* Already imported?  NooBaa's id is the key.  Skipped rather than
     * rewritten:  NooBaa's store is the source, but an identity RGW
     * already holds may have been changed on the RGW side since, and
     * reconciling divergence is explicitly not attempted (§6.2). */
    std::string existing;
    if (db->get_owner_by_noobaa_id(dpp, e.noobaa_id, existing) == 0) {
      owner_by_noobaa_id[e.noobaa_id] = existing;
      /* Counted as what it is, so a re-run reports what the first run
       * created:  the anonymous row is neither an account nor a user,
       * and an account brings its root user with it. */
      if (e.anonymous) {
	result.anonymous_present = true;
      } else if (e.iam_user) {
	++result.users_skipped;
      } else {
	++result.accounts_skipped;
	++result.users_skipped;
      }
      continue;
    }

    /* What would be written, and what the rows would find, with nothing
     * written:  the owner is a stand-in, enough for the mapping below. */
    if (preview) {
      bool usable = true;
      for (const auto& ak : src->access_keys) {
	if (ak.secret_key.empty()) {
	  fail(e.name, "access key " + ak.access_key + " has no decrypted "
	       "secret;  run the master-key step first");
	  usable = false;
	}
      }
      if (!usable) {
	continue;
      }
      Identity row;
      row.key = e.anonymous ? RGW_USER_ANON_ID
	: e.iam_user ? fmt::format("preview:{}", e.noobaa_id) : e.account_id;
      fill_posix(*src, row);
      check_name(row);
      check_uid(row);
      if (e.anonymous) {
	result.anonymous_imported = true;
      } else if (e.iam_user) {
	++result.users_created;
	++result.user_rows;
      } else {
	++result.accounts_created;
	++result.users_created;
	++result.identity_rows;
	if (e.max_users || e.max_access_keys) {
	  ++result.limits_raised;
	}
      }
      owner_by_noobaa_id[e.noobaa_id] = row.key;
      continue;
    }

    /* The anonymous account:  a row and nothing else.  RGW supplies
     * the owner string, so nothing is minted (§6.8). */
    if (e.anonymous) {
      Identity row;
      row.key = RGW_USER_ANON_ID;
      fill_posix(*src, row);
      int ret = db->put_identity(dpp, row);
      if (ret < 0) {
	fail("anonymous", cpp_strerror(-ret));
	continue;
      }
      check_name(row);
      check_uid(row);
      ret = db->put_noobaa_id(dpp, e.noobaa_id, row.key);
      if (ret < 0) {
	fail("anonymous", std::string("put_noobaa_id: ") + cpp_strerror(-ret));
	continue;
      }
      owner_by_noobaa_id[e.noobaa_id] = row.key;
      result.anonymous_imported = true;
      ++result.identity_rows;
      continue;
    }

    /* The decrypted keys.  I2 opened them;  an empty secret here
     * means I2 was not run or failed, and a user written with no
     * usable credential is worse than one not written.  Checked before
     * anything is written, so this failure leaves nothing behind. */
    bool usable = true;
    for (const auto& ak : src->access_keys) {
      if (ak.secret_key.empty()) {
	fail(e.name, "access key " + ak.access_key + " has no decrypted "
	     "secret;  run the master-key step first");
	usable = false;
      }
    }
    if (!usable) {
      continue;
    }

    /* The RGW user:  a random UUID, as `CreateUser` mints.  NooBaa's
     * `_id` is not usable here -- it is not an RGW id -- and the mapping
     * back to it lives in the NooBaa id table.  An import a run began
     * and did not finish is resumed with the ids it recorded, and each
     * step below that it already did is skipped. */
    rgw_user uid;
    uid.tenant = e.tenant;
    std::string pending_owner;
    const bool resuming = db->get_pending_noobaa_id(dpp, e.noobaa_id,
						     pending_owner,
						     uid.id) == 0;
    if (!resuming) {
      uuid_d uuid;
      uuid.generate_random();
      uid.id = uuid.to_string();
    }
    const std::string owner_key =
      e.iam_user ? to_string(rgw_owner{uid}) : e.account_id;
    if (resuming && (pending_owner != owner_key)) {
      fail(e.name, "the import in progress is as " + pending_owner +
	   ", not " + owner_key);
      continue;
    }
    if (!resuming) {
      int ret = db->put_pending_noobaa_id(dpp, e.noobaa_id, owner_key,
					  uid.id);
      if (ret < 0) {
	fail(e.name, std::string("put_pending_noobaa_id: ") +
	     cpp_strerror(-ret));
	continue;
      }
    }

    /* A root account:  the account, then the user that holds its
     * keys.  An IAM user:  only the user, in its owner's account.
     *
     * Both through RGW's admin path -- what `radosgw-admin account
     * create`, `user create` and `key create` run -- so an imported
     * identity is created the way RGW creates one:  its names
     * validated, the default quotas applied, its keys checked against
     * every key RGW holds, and the account's root marked as the root.
     * A user that is not the root has no implicit grant, which is
     * RGW's account model and not the import's choice. */
    if (!e.iam_user) {
      RGWAccountInfo info;
      Attrs attrs;
      RGWObjVersionTracker objv;
      if (resuming && (driver->load_account_by_id(dpp, y, e.account_id, info,
						   attrs, objv) == 0)) {
	++result.accounts_skipped;
      } else {
	rgw::account::AdminOpState aop;
	aop.account_id = e.account_id;
	aop.tenant = e.tenant;
	aop.account_name = e.name;
	aop.email = e.email;
	aop.max_users = e.max_users;
	aop.max_access_keys = e.max_access_keys;

	std::string err;
	DiscardFlusher flusher;
	int ret = rgw::account::create(dpp, driver, aop, err, flusher, y);
	if (ret < 0) {
	  fail(e.name, "account create: " + cpp_strerror(-ret) +
	       (err.empty() ? "" : " (" + err + ")"));
	  continue;
	}
	++result.accounts_created;
	if (e.max_users || e.max_access_keys) {
	  ++result.limits_raised;
	}
      }
    }

    RGWUserAdminOpState op(driver);
    op.set_user_id(uid);
    /* What principal matching consults for an account user, so it
     * carries the NooBaa name and a name-form principal still resolves
     * (§6.6). */
    op.set_display_name(e.display_name);
    op.account_id = e.account_id;
    op.set_account_root(!e.iam_user);
    op.path = e.iam_user && !src->iam_path.empty() ? src->iam_path : "/";
    op.create_date = noobaa_time(src->creation_date);
    /* NooBaa's `allow_bucket_creation`, as RGW expresses it:  a negative
     * bucket limit denies CreateBucket to this user, whoever owns the
     * bucket (`rgw_op.cc`, -EPERM).  NooBaa denies bucket creation to
     * an identity whose record lacks the flag, and so does this. */
    if (!src->allow_bucket_creation) {
      op.set_max_buckets(-1);
    }

    std::string err;
    int ret = 0;
    if (resuming && (driver->get_user(uid)->load_user(dpp, y) == 0)) {
      ++result.users_skipped;
    } else {
      RGWUser ruser;
      ret = ruser.init(dpp, driver, op, y);
      if (ret >= 0) {
	ret = ruser.add(dpp, op, y, &err);
      }
      if (ret < 0) {
	fail(e.name, "user create: " + cpp_strerror(-ret) +
	     (err.empty() ? "" : " (" + err + ")"));
	continue;
      }
      ++result.users_created;
    }

    for (const auto& ak : src->access_keys) {
      std::unique_ptr<User> holder;
      const bool held = resuming &&
	(driver->get_user_by_access_key(dpp, ak.access_key, y, &holder) == 0) &&
	(holder->get_id() == uid);
      ret = add_access_key(dpp, y, driver, uid, ak, held, err);
      if (ret < 0) {
	fail(e.name, "access key " + ak.access_key + ": " +
	     cpp_strerror(-ret) + (err.empty() ? "" : " (" + err + ")"));
	break;
      }
    }
    if (ret < 0) {
      continue;
    }

    /* NooBaa's `allow_bypass_governance` as an IAM grant on an IAM user.
     * RGW expresses the permission as an action,
     * so the import writes a policy rather than a column (§2.2), same as PutUserPolicy.
     * A root takes no grant: it is allowed every action on what its account owns already. */
    const bool grant_non_root_user = e.iam_user && src->posix.allow_bypass_governance;
    /* RGW grants a root user the unrestricted action implicitly.
     * The plan reports such a root user if have been denied or not. */
    const bool deny_root_user = !e.iam_user && !e.anonymous &&
	!src->posix.allow_bypass_governance &&
	driver->ctx()->_conf.get_val<bool>(
	    "rgw_nsfs_adoption_deny_root_bypass_governance");

    if (grant_non_root_user || deny_root_user) {
      std::unique_ptr<User> user = driver->get_user(uid);
      ret = user->load_user(dpp, y);
      if (ret < 0) {
	fail(e.name, std::string("load_user: ") + cpp_strerror(-ret));
	continue;
      }
      auto policy_name = "noobaa-allow-bypass-governance",
           policy = bypass_governance_policy();
      if (!grant_non_root_user) {
        policy_name = "noobaa-deny-bypass-governance";
        policy = deny_bypass_governance_policy();
      }
      ret = attach_user_policy(dpp, y, user.get(), policy_name, policy);
      if (ret < 0) {
	fail(e.name, std::string("store_user: ") + cpp_strerror(-ret));
	continue;
      }
      if (grant_non_root_user) {
	++result.grants_written;
      } else {// then deny_root_user is true
	++result.root_user_denies_written;
      }
    }

    /* The nsfs row:  the POSIX identity, new_buckets_path and the
     * allowlist, keyed on the account for a root account and on the
     * user for an IAM user.  A user's row is its own tuple as NooBaa
     * holds it -- the copy NooBaa made at CreateUser, changed or not
     * since -- written over the copy store_user() made of the account's
     * (I9).  Whether a request consults it is
     * rgw_nsfs_user_identity_override;  a user whose tuple differs from
     * its account's was reported by the plan. */
    if (e.iam_user) {
      Identity row;
      row.key = owner_key;
      fill_posix(*src, row);
      ret = db->put_identity(dpp, row);
      if (ret < 0) {
	fail(e.name, std::string("put_identity: ") + cpp_strerror(-ret));
	continue;
      }
      check_name(row);
      check_uid(row);
      ++result.user_rows;
    } else {
      Identity row;
      row.key = e.account_id;
      fill_posix(*src, row);
      ret = db->put_identity(dpp, row);
      if (ret < 0) {
	fail(e.name, std::string("put_identity: ") + cpp_strerror(-ret));
	continue;
      }
      check_name(row);
      check_uid(row);
      ++result.identity_rows;
    }

    /* Last, so an identity is recognised as imported only once
     * everything above it is written. */
    ret = db->complete_noobaa_id(dpp, e.noobaa_id);
    if (ret < 0) {
      fail(e.name, std::string("complete_noobaa_id: ") + cpp_strerror(-ret));
      continue;
    }
    owner_by_noobaa_id[e.noobaa_id] = owner_key;
  }

  for (const auto& e : plan.entries) {
    if (!owner_by_noobaa_id.contains(e.noobaa_id)) {
      result.failed_ids.insert(e.noobaa_id);
    }
  }

  /* ---- pass two:  the policies that need the finished mapping ---- */

  /* The principals a role's trust policy may name:  identities this run
   * wrote or found already written.  One the plan holds and this run did
   * not write would map to an account that does not exist. */
  ImportPlan written = plan;
  std::erase_if(written.entries, [&](const ImportEntry& w) {
    return !owner_by_noobaa_id.contains(w.noobaa_id);
  });
  const IdentityMapping mapping = mapping_from(written);

  result.role_rights = driver->ctx()->_conf.get_val<std::string>(
    "rgw_nsfs_adoption_role_rights");

  /* The `CreateRole` roles, by owner and name:  one of these wins over
   * its account's `role_config` role of the same name, as NooBaa's own
   * migration of `role_config` decides (DECISIONS.md 2026-10-30,
   * amended 2026-11-02). */
  std::map<std::pair<std::string, std::string>, std::string> role_by_name;
  for (const auto& r : contents.roles) {
    role_by_name.emplace(std::pair{r.owner, r.name}, r.id);
  }

  for (const auto& e : plan.entries) {
    const NooBaaIdentity* src = find_source(contents, e.noobaa_id);
    if (!src || src->role_config.empty()) {
      continue;
    }
    auto owner = owner_by_noobaa_id.find(e.noobaa_id);
    if (owner == owner_by_noobaa_id.end()) {
      /* its identity was not written, so there is nothing to attach a
       * role to;  the failure is already recorded */
      continue;
    }
    auto fail_rc = [&](const std::string& why) {
      fail(e.noobaa_name, why);
      result.failed_ids.insert(e.noobaa_id);
    };

    /* NooBaa's `role_config` carries a role name and an assume-role
     * policy (`{role_name, assume_role_policy}` at the pin).  Its
     * principals name identities by the NooBaa email, which is a copy of
     * the name -- so the mapping is what makes it resolvable, and that
     * is why this is a second pass.  The role becomes an RGW role in the
     * account, assumed by RGW's account-id ARN rather than NooBaa's
     * access-key one (DECISIONS.md 2026-10-26). */
    JSONParser p;
    if (!p.parse(src->role_config.data(), src->role_config.size())) {
      fail_rc("role_config is not JSON");
      continue;
    }
    std::string role_name;
    try {
      JSONDecoder::decode_json("role_name", role_name, &p);
    } catch (const JSONDecoder::err& e2) {
      fail_rc(std::string("role_config: ") + e2.what());
      continue;
    }
    if (role_name.empty()) {
      fail_rc("role_config names no role");
      continue;
    }
    if (auto r = role_by_name.find({e.noobaa_id, role_name});
	r != role_by_name.end()) {
      result.role_config_superseded.push_back(
	  e.noobaa_name + ": role_config role " + role_name + " is not "
	  "imported;  the ROLE record " + r->second + " of that name is");
      continue;
    }

    JSONObj* arp = p.find_obj("assume_role_policy");
    if (!arp) {
      fail_rc("role_config has no assume_role_policy");
      continue;
    }
    std::string trust, why;
    if (trust_policy_from(arp, trust, why) < 0) {
      fail_rc(why);
      continue;
    }
    std::string rewritten;
    std::vector<std::string> unresolved, also_users, arns;
    if (int r = rewrite_policy_principals(dpp, trust, mapping, rewritten,
					  unresolved, &also_users, &arns);
	r < 0) {
      fail_rc((r == -ENOENT)
	   ? "the trust policy names principals that resolve to nothing: " +
	     describe_unresolved(mapping, unresolved)
	   : "the trust policy will not translate: " + cpp_strerror(-r));
      continue;
    }

    RGWRoleInfo ri;
    ri.name = role_name;
    ri.path = "/";
    ri.account_id = e.account_id;
    ri.tenant = e.tenant;
    ri.trust_policy = std::move(rewritten);
    /* NooBaa 5.23 has no per-role duration;  RGW's CreateRole default,
     * which is also the one NooBaa 6's migration gives */
    ri.max_session_duration = RGWRole::SESSION_DURATION_MIN;
    const bool with_rights = (result.role_rights == "account");
    if (with_rights) {
      ri.perm_policy_map[ROLE_MIGRATION_POLICY_NAME] = ROLE_MIGRATION_POLICY;
    }

    std::unique_ptr<RGWRole> role = driver->get_role(ri);
    /* create(), as IAM CreateRole does:  it gives the role its id, its
     * creation date and the ARN clients assume it by, and stores it
     * exclusively */
    int ret = preview ? 0 : role->create(dpp, "", y);
    if (ret < 0 && ret != -EEXIST) {
      fail_rc(std::string("create: ") + cpp_strerror(-ret));
      continue;
    }
    for (const auto& a : also_users) {
      result.trust_narrowed.push_back(
	  e.noobaa_name + ": role " + role_name + " trusts the account " +
	  a + ";  NooBaa's STS also admitted these IAM users of its name, "
	  "and the role does not trust them");
    }
    for (const auto& a : arns) {
      result.arns_matched.push_back(
	  e.noobaa_name + ": role " + role_name + ": " + a);
    }
    if (ret == -EEXIST) {
      /* a re-run meeting its own output */
      continue;
    }
    ++result.roles_created;
    if (with_rights) {
      ++result.role_policies_written;
    }
  }

  /* ---- `CreateRole` roles ----
   *
   * Each becomes an RGW role in its owner account, with its own
   * policies, as they are, since NooBaa enforces them;  it gets no
   * identity row, since NooBaa's session runs as the owner account
   * (DECISIONS.md 2026-10-30).  A role that cannot be written is its
   * own failure and stops nothing else (amended 2026-11-02). */
  for (const auto& r : contents.roles) {
    const std::string label = "role " + r.name + " (_id " + r.id + ")";
    auto fail_role = [&](const std::string& why) {
      result.failures.push_back(label + ": " + why);
      result.failed_ids.insert(r.id);
    };
    auto owner = std::find_if(plan.entries.begin(), plan.entries.end(),
			      [&](const ImportEntry& w) {
				return !w.iam_user && w.noobaa_id == r.owner;
			      });
    if (owner == plan.entries.end()) {
      fail_role("its owner " + r.owner + " is not an account in this "
		"store, so NooBaa cannot assume it either");
      continue;
    }
    if (!owner_by_noobaa_id.contains(r.owner)) {
      /* its account was not written;  that failure is recorded */
      continue;
    }
    if (!r.linked) {
      fail_role("identities/" + r.owner + "/roles/" + r.name +
		".symlink does not name this record, so NooBaa does not "
		"reach it by its name");
      continue;
    }

    std::string rewritten;
    std::vector<std::string> unresolved, also_users;
    /* No arns_matched:  NooBaa's STS matched an ARN in a ROLE record's
     * trust policy (DECISIONS.md 2026-10-30, amended 2026-11-02). */
    if (int ret = rewrite_policy_principals(dpp,
					    r.assume_role_policy_document,
					    mapping, rewritten, unresolved,
					    &also_users);
	ret < 0) {
      fail_role((ret == -ENOENT)
		? "the trust policy names principals that resolve to "
		  "nothing: " + describe_unresolved(mapping, unresolved)
		: "the trust policy will not translate: " +
		  cpp_strerror(-ret));
      continue;
    }

    RGWRoleInfo ri;
    ri.name = r.name;
    ri.path = r.iam_path.empty() ? "/" : r.iam_path;
    ri.description = r.description;
    ri.account_id = owner->account_id;
    ri.tenant = owner->tenant;
    ri.trust_policy = std::move(rewritten);
    ri.max_session_duration = r.max_session_duration
      ? r.max_session_duration : RGWRole::SESSION_DURATION_MIN;
    std::string bad_policy;
    for (const auto& [name, doc] : r.inline_policies) {
      try {
	const rgw::IAM::Policy p(driver->ctx(), nullptr, doc, false);
      } catch (const rgw::IAM::PolicyParseException& e) {
	bad_policy = name + ": " + e.what();
	break;
      }
      ri.perm_policy_map[name] = doc;
    }
    if (!bad_policy.empty()) {
      fail_role("RGW will not parse its policy " + bad_policy);
      continue;
    }

    std::unique_ptr<RGWRole> role = driver->get_role(ri);
    int ret = preview ? 0 : role->create(dpp, "", y);
    if (ret == -EINVAL) {
      fail_role("RGW will not accept its name, its path " + ri.path +
		" or its max_session_duration " +
		std::to_string(ri.max_session_duration));
      continue;
    }
    if (ret < 0 && ret != -EEXIST) {
      fail_role(std::string("create: ") + cpp_strerror(-ret));
      continue;
    }
    for (const auto& a : also_users) {
      result.trust_narrowed.push_back(
	  owner->noobaa_name + ": " + label + " trusts the account " + a +
	  ";  NooBaa's STS also admitted these IAM users of its name, and "
	  "the role does not trust them");
    }
    if (ret == -EEXIST) {
      /* a re-run meeting its own output */
      continue;
    }
    ++result.roles_created;
    result.role_policies_written += ri.perm_policy_map.size();
  }

  ldpp_dout_fmt(dpp, 4, "nsfs: imported {} accounts ({} already present), {} "
			"users ({} already present), {} identity rows, {} "
			"user rows, {} roles, {} grants, {} root denies, "
			"anonymous {}, {} failures", result.accounts_created,
			result.accounts_skipped, result.users_created,
			result.users_skipped, result.identity_rows,
			result.user_rows, result.roles_created,
			result.grants_written, result.root_user_denies_written,
			(result.anonymous_imported
			 ? "imported"
			 : result.anonymous_present
			 ? "already present"
			 : "not in this store"), result.failures.size());
  for (const auto& f : result.failures) {
    ldpp_dout_fmt(dpp, 0, "ERROR: import: {}", f);
  }
  return result.failures.empty() ? 0 : -EIO;
}

}}} // namespace rgw::sal::nsfs
