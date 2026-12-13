// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_bucket_replication.h"

#include "rgw_arn.h"
#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "rgw_sync_policy.h"
#include "rgw_zone.h"
#include "salad/implementation/bucket_replication.h"
#include "salad/implementation/policy.h"

#include <cerrno>
#include <initializer_list>
#include <iterator>
#include <string>
#include <string_view>

namespace rgw::salad::attachment::s3 {

namespace {

void write_tag(Formatter& formatter, const rgw_sync_pipe_filter_tag& tag)
{
  formatter.open_object_section("Tag");
  encode_xml("Key", tag.key, &formatter);
  encode_xml("Value", tag.value, &formatter);
  formatter.close_section();
}

void write_filter(Formatter& formatter, const rgw_sync_pipe_filter& filter)
{
  if (!filter.prefix && filter.tags.empty()) {
    return;
  }

  formatter.open_object_section("Filter");
  if (filter.tags.empty()) {
    encode_xml("Prefix", *filter.prefix, &formatter);
    formatter.close_section();
    return;
  }
  if (!filter.prefix && 1 == std::size(filter.tags)) {
    write_tag(formatter, *filter.tags.begin());
    formatter.close_section();
    return;
  }

  formatter.open_object_section("And");
  encode_xml("Prefix", filter.prefix, &formatter);
  for (const auto& tag : filter.tags) {
    write_tag(formatter, tag);
  }
  formatter.close_section();
  formatter.close_section();
}

void write_zones(Formatter& formatter, const RGWZoneGroup& zonegroup,
                 const rgw_sync_bucket_entities& entities)
{
  if (entities.all_zones || !entities.zones) {
    return;
  }

  for (const auto& id : *entities.zones) {
    if (const auto zone = zonegroup.zones.find(id); zonegroup.zones.end() != zone) {
      encode_xml("Zone", zone->second.name, &formatter);
    }
  }
}

void write_rule(Formatter& formatter, const RGWZoneGroup& zonegroup,
                const rgw_sync_bucket_pipes& pipe, const bool enabled)
{
  formatter.open_object_section("Rule");
  if (!pipe.source.all_zones && pipe.source.zones) {
    // An explicit set still emits Source when every zone ID is unknown:
    formatter.open_object_section("Source");
    write_zones(formatter, zonegroup, pipe.source);
    formatter.close_section();
  }

  formatter.open_object_section("Destination");
  if (pipe.params.dest.acl_translation) {
    formatter.open_object_section("AccessControlTranslation");
    encode_xml("Owner", pipe.params.dest.acl_translation->owner.to_str(), &formatter);
    formatter.close_section();
  }

  std::string bucket_arn;
  if (const auto& bucket = pipe.dest.bucket; bucket) {
    const auto existing = ARN::parse(bucket->name);
    bucket_arn = existing && Service::s3 == existing->service
      ? existing->to_string() : ARN(*bucket).to_string();
  }
  encode_xml("Bucket", bucket_arn, &formatter);
  encode_xml("StorageClass", pipe.params.dest.storage_class, &formatter);
  write_zones(formatter, zonegroup, pipe.dest);
  formatter.close_section();

  write_filter(formatter, pipe.params.source.filter);
  encode_xml("ID", pipe.id, &formatter);
  encode_xml("Priority", pipe.params.priority, &formatter);
  encode_xml("Status", enabled ? "Enabled" : "Disabled", &formatter);
  formatter.close_section();
}

void write_replication(Formatter& formatter, const RGWBucketInfo& bucket,
                       const RGWZoneGroup& zonegroup)
{
  formatter.open_object_section_in_ns("ReplicationConfiguration", XMLNS_AWS_S3);
  encode_xml("Role", std::string_view {}, &formatter);
  if (bucket.sync_policy) {
    const auto& groups = bucket.sync_policy->groups;
    for (const auto *id : {&domain::rgw::replication_enabled_group,
                          &domain::rgw::replication_disabled_group}) {
      if (const auto group = groups.find(*id); groups.end() != group) {
        for (const auto& pipe : group->second.pipes) {
          write_rule(formatter, zonegroup, pipe,
            rgw_sync_policy_group::Status::ENABLED == group->second.status);
        }
      }
    }
  }
  formatter.close_section();
}

} // anonymous namespace

int get_bucket_replication::verify_permission(optional_yield y)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3GetReplicationConfiguration);
}

void get_bucket_replication::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void get_bucket_replication::execute(optional_yield y)
{
  // The request already owns the authoritative policy.
}

void get_bucket_replication::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  if (op_ret) {
    return;
  }

  write_replication(*s->formatter, *s->get_bucket_info(), s->penv.site->get_zonegroup());
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
