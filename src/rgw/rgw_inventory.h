// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <ctime>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "common/async/yield_context.h"
#include "common/ceph_time.h"
#include "common/dout.h"
#include "rgw_inventory_s3.h"
#include "rgw_inventory_types.h"
#include "rgw_sal_fwd.h"

class RGWAccessControlPolicy;
class RGWLifecycleConfiguration;
class RGWObjTags;

namespace rgw::inventory {

FieldSelection field_selection_from_config(const Configuration& cfg);

// Map an object's RGW_ATTR_CRYPT_MODE value to the AWS S3 Inventory
// EncryptionStatus string ("SSE-S3", "SSE-KMS", "SSE-C", or "NOT-SSE").
std::string encryption_status_from_crypt_mode(std::string_view mode);

// Format an object ACL as AWS S3 Inventory JSON (version "2022-11-10").
// The inventory report stores the Base64 encoding of this JSON string.
std::string format_acl_json(const RGWAccessControlPolicy& acl);

// Populate optional fields that live in per-object xattrs (encryption,
// bucket key, replication, object lock, checksum algorithm, ACL, owner
// fallback). If `out_tags` is non-null, decodes RGW_ATTR_TAGS into it.
void populate_entry_from_attrs(const DoutPrefixProvider* dpp,
                               const rgw::sal::Attrs& attrs,
                               const FieldSelection& sel,
                               bool source_bucket_key_enabled,
                               InventoryEntry& entry,
                               RGWObjTags* out_tags = nullptr);

// True if any enabled Lifecycle rule with a current-version Expiration
// action filters on object tags.
bool lc_expiration_uses_tags(const RGWLifecycleConfiguration& lc);

// Compute the earliest matching current-version Lifecycle Expiration date
// (in epoch milliseconds) for an object, or std::nullopt if none applies.
std::optional<int64_t> compute_lifecycle_expiration_ms(
    const RGWLifecycleConfiguration& lc,
    std::string_view key,
    bool is_latest,
    bool is_delete_marker,
    uint64_t accounted_size,
    ceph::real_time mtime,
    const RGWObjTags* obj_tags = nullptr);

// Resolve the effective report encryption: explicit Destination.Encryption
// if configured, otherwise destination bucket default encryption policy.
Encryption resolve_report_encryption(const Configuration& cfg,
                                     const rgw::sal::Attrs& dest_attrs,
                                     const DoutPrefixProvider* dpp = nullptr);

// weekly configs run on a weekday derived from a hash of the bucket key,
// so all gateways agree on it
bool is_due(const Configuration& cfg, const std::string& bucket_key,
            time_t now);

int load_destination_bucket(const DoutPrefixProvider* dpp,
                            rgw::sal::Driver* driver,
                            const std::string& source_tenant,
                            const Configuration& cfg,
                            std::unique_ptr<rgw::sal::Bucket>* dest,
                            optional_yield y);

// Validate Destination.S3BucketDestination.AccountId (when non-empty)
// against the destination bucket's owner. Returns 0 or -EACCES.
int verify_destination_account(const rgw::sal::Bucket* dest,
                               const Configuration& cfg,
                               std::string* err_message);

// Inventory is delivered as the "s3.amazonaws.com" service principal, the
// same one AWS uses for inventory (there is no dedicated principal, unlike
// bucket logging's "logging.s3.amazonaws.com"). The destination bucket needs
// a policy like:
//
// {
//   "Version": "2012-10-17",
//   "Statement": [{
//     "Effect": "Allow",
//     "Principal": {"Service": "s3.amazonaws.com"},
//     "Action": "s3:PutObject",
//     "Resource": "arn:aws:s3:::<destination>/*",
//     "Condition": {
//       "ArnLike": {"aws:SourceArn": "arn:aws:s3:::<source>"},
//       "StringEquals": {"aws:SourceAccount": "<source bucket owner>"}
//     }
//   }]
// }
//
// The conditions are optional. Resource can be narrowed down to
// "<destination>/<prefix>/<source>/<id>/*", where <source> is
// "<tenant>:<bucket>" for a bucket in a non-default tenant.
//
// similar to verify_target_bucket_policy() in rgw_bucket_logging.cc
int verify_destination_policy(const DoutPrefixProvider* dpp,
                              rgw::sal::Bucket* source,
                              rgw::sal::Bucket* dest,
                              const Configuration& cfg,
                              std::string* err_message);

// called from RGWLC::bucket_lc_process(); runs every enabled config
// that is due. returns the first error, the other configs still run
int process_bucket(const DoutPrefixProvider* dpp,
                   rgw::sal::Driver* driver,
                   rgw::sal::Bucket* bucket,
                   optional_yield y);

} // namespace rgw::inventory
