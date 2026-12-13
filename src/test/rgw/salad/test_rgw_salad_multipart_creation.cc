// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <cerrno>
#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_rados.h"
#include "rgw_multi.h"
#include "salad/attachment/rados/rgw_multipart.h"

namespace integration = rgw::salad::integration;

namespace {

struct create_attempt final
{
    multipart_upload_info information;
    rgw_obj metadata;
    ACLOwner owner;
    ceph::real_time mtime;
    obj_version reservation;
};

struct create_effect final
{
    std::vector<create_attempt> attempts;
    std::vector<std::pair<int, rgw::mutation_state>> outcomes;
    std::vector<std::string> reservations;
    std::vector<int> reservation_outcomes;
};

create_effect effect;

struct fixture final
{
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};
    NoDoutPrefix dpp {&context, ceph_subsys_rgw};
    RGWRados rados;
    RGWBucketInfo bucket;
    rgw_obj_key key {"key.with.dots"};
    ACLOwner owner {
        .id = rgw_account_id {"RGW12345678901234567"},
        .display_name = "resource owner"
    };
    std::optional<rgw::multipart::initiator> actor {
        rgw::multipart::initiator {
            .id = "arn:aws:sts::123456789012:assumed-role/role/session",
            .display_name = "actual actor"
        }
    };
    multipart_upload_info information;
    std::map<std::string, ceph::buffer::list> attrs;
    jspan_context trace {false, false};

public:
    fixture()
    {
        rados.set_context(&context);
        bucket.bucket = rgw_bucket {"tenant", "uploads", "instance"};
        bucket.owner = owner.id;
        information.dest_placement.name = "placement";
        information.dest_placement.storage_class = "COLD";
        information.cksum_type = rgw::cksum::Type::crc32c;
        information.cksum_flags = rgw::cksum::Cksum::FLAG_FULL_OBJECT;
        attrs["retained"].append("attribute");
        effect = {};
        effect.outcomes.emplace_back(0, rgw::mutation_state::committed);
    }

    auto initiate()
    {
        return rgw::multipart::initiate_multipart_upload(
            dpp, rados, bucket, key, owner, actor, information, attrs,
            trace, null_yield);
    }

};

} // anonymous namespace

// The reservation has its own native I/O tests; retain initiation sequencing here.
extern "C" auto SALAD_MULTIPART_RESERVE_WRAPPER(
    const DoutPrefixProvider&, RGWRados&, const RGWBucketInfo&,
    const RGWMPObj& upload, optional_yield) noexcept -> std::expected<obj_version, int>
{
    const auto index = effect.reservations.size();
    effect.reservations.push_back(upload.get_upload_id());
    if (index < effect.reservation_outcomes.size() && effect.reservation_outcomes[index] < 0) {
        return std::unexpected {effect.reservation_outcomes[index]};
    }
    return obj_version {2, "reservation-" + std::to_string(index)};
}

// Exercise the production initiation helper while replacing only submission:
extern "C" int SALAD_MULTIPART_CREATE_WRAPPER(
    RGWRados::Object::Write *submission, const std::uint64_t size,
    const std::uint64_t accounted_size,
    std::map<std::string, ceph::buffer::list>& attrs,
    const req_context&, jspan_context&, const bool log_operation)
{
    CHECK_FALSE(log_operation);
    CHECK(0 == accounted_size);
    CHECK(submission->meta.report_mutation_state);
    CHECK(0 == submission->meta.flags);
    REQUIRE(submission->meta.multipart_reservation.has_value());
    CHECK(2 == submission->meta.multipart_reservation->ver);
    CHECK("reservation-" + std::to_string(effect.reservations.size() - 1) ==
          submission->meta.multipart_reservation->tag);
    CHECK(submission->target->get_ctx().get_state(submission->target->get_obj())->state.is_atomic);
    CHECK(RGWObjCategory::MultiMeta == submission->meta.category);
    CHECK("attribute" == attrs.at("retained").to_str());
    CHECK(size == submission->meta.data->length());

    create_attempt attempt {
        .metadata = submission->target->get_obj(),
        .owner = submission->meta.owner,
        .mtime = submission->meta.set_mtime,
        .reservation = *submission->meta.multipart_reservation
    };
    auto position = std::cbegin(*submission->meta.data);
    decode(attempt.information, position);
    CHECK(position.end());
    REQUIRE(submission->meta.multipart.has_value());
    const auto& descriptor = *submission->meta.multipart;
    REQUIRE(attempt.information.creation.has_value());
    CHECK((descriptor.creation == *attempt.information.creation));
    CHECK(attempt.information.dest_placement.get_storage_class() == descriptor.storage_class);
    CHECK(attempt.information.cksum_type == descriptor.checksum_type);
    CHECK(attempt.information.cksum_flags == descriptor.checksum_flags);
    const auto index = std::size(effect.attempts);
    effect.attempts.push_back(std::move(attempt));
    if (index >= std::size(effect.outcomes)) {
        return -EIO;
    }
    const auto [code, mutation] = effect.outcomes[index];
    submission->result.mutation_state = mutation;
    if (0 <= code) {
        *submission->meta.mtime = submission->meta.set_mtime;
    }

    return code;
}

TEST_CASE("Native multipart creation stores one time and the actual actor",
          "[rgw][salad][multipart][creation]")
{
    fixture state;
    const auto result = state.initiate();
    REQUIRE(0 == result.code);
    REQUIRE(1 == std::size(effect.attempts));
    const auto& attempt = effect.attempts.front();
    REQUIRE(attempt.information.creation.has_value());
    const auto& creation = *attempt.information.creation;
    CHECK(rgw::multipart::creation_origin::initiation == creation.origin);
    CHECK(result.mtime == creation.initiated);
    CHECK(attempt.mtime == creation.initiated);
    CHECK(creation.observed == creation.initiated);
    CHECK((state.actor == creation.actor));
    CHECK(state.owner.id == attempt.owner.id);
    CHECK("COLD" == attempt.information.dest_placement.storage_class);
    CHECK(state.information.cksum_type == attempt.information.cksum_type);
    CHECK(state.information.cksum_flags == attempt.information.cksum_flags);
    CHECK_FALSE(state.information.creation.has_value());
    CHECK(RGW_OBJ_NS_MULTIPART == attempt.metadata.key.ns);
    CHECK(state.key.name + "." + result.upload_id + ".meta" == attempt.metadata.key.name);
}

TEST_CASE("Native multipart creation retries only a known collision",
          "[rgw][salad][multipart][creation]")
{
    fixture state;
    effect.outcomes = {
        {-EEXIST, rgw::mutation_state::not_committed},
        {0, rgw::mutation_state::committed}
    };
    const auto result = state.initiate();
    REQUIRE(0 == result.code);
    REQUIRE(2 == std::size(effect.attempts));
    CHECK(effect.attempts.front().metadata != effect.attempts.back().metadata);
    for (const auto& attempt : effect.attempts) {
        REQUIRE(attempt.information.creation.has_value());
        CHECK(attempt.mtime == attempt.information.creation->initiated);
        CHECK((state.actor == attempt.information.creation->actor));
    }
}

TEST_CASE("Native multipart creation retains an uncertain attempt without retry",
          "[rgw][salad][multipart][creation]")
{
    fixture state;
    effect.outcomes = {{-ETIMEDOUT, rgw::mutation_state::indeterminate}};
    const auto result = state.initiate();
    CHECK(-ETIMEDOUT == result.code);
    CHECK(rgw::mutation_state::indeterminate == result.mutation);
    CHECK_FALSE(std::empty(result.upload_id));
    CHECK(1 == std::size(effect.attempts));
}

TEST_CASE("SALAD multipart initiation uses the same native creation facts",
          "[rgw][salad][multipart][creation]")
{
    fixture state;
    const auto result = integration::initiate_rados_multipart(
        state.dpp, state.rados,
        integration::rados_multipart_init_request {
            .bucket = state.bucket,
            .object = state.key,
            .owner = state.owner,
            .actor = state.actor,
            .placement = state.information.dest_placement,
            .attrs = state.attrs,
            .trace = state.trace,
            .checksum = state.information.cksum_type,
            .checksum_flags = state.information.cksum_flags
        }, null_yield);
    REQUIRE(result.has_value());
    REQUIRE(1 == std::size(effect.attempts));
    REQUIRE(effect.attempts.front().information.creation.has_value());
    CHECK((state.actor == effect.attempts.front().information.creation->actor));
}

TEST_CASE("Multipart initiation retries a fenced source on a fresh reservation", "[rgw][multipart][creation]")
{
    fixture state;
    int rejected = -ECANCELED;
    SECTION("The old source version was fenced") {}
    SECTION("The reservation disappeared") { rejected = -ENOENT; }
    effect.outcomes = {{rejected, rgw::mutation_state::not_committed},
                       {0, rgw::mutation_state::committed}};
    const auto result = state.initiate();
    CHECK(0 == result.code);
    REQUIRE(2 == effect.attempts.size());
    CHECK(effect.attempts[0].metadata != effect.attempts[1].metadata);
    CHECK(effect.attempts[0].reservation.tag != effect.attempts[1].reservation.tag);
    CHECK(2 == effect.reservations.size());
}

TEST_CASE("Multipart initiation bounds known noncommit retries", "[rgw][multipart][creation]")
{
    fixture state;
    effect.outcomes.assign(4, {-ECANCELED, rgw::mutation_state::not_committed});
    const auto result = state.initiate();
    CHECK(-EAGAIN == result.code);
    CHECK(rgw::mutation_state::not_committed == result.mutation);
    CHECK(4 == effect.attempts.size());
    CHECK(4 == effect.reservations.size());
    for (std::size_t i = 1; i < effect.reservations.size(); ++i) {
        CHECK(effect.reservations[i - 1] != effect.reservations[i]);
    }
}

TEST_CASE("Multipart allocation failures never submit a usable body", "[rgw][multipart][creation]")
{
    fixture state;
    SECTION("A reservation collision retries before body submission") {
        effect.reservation_outcomes = {-EEXIST, 0};
        const auto result = state.initiate();
        CHECK(0 == result.code);
        CHECK(2 == effect.reservations.size());
        CHECK(1 == effect.attempts.size());
        return;
    }
    SECTION("A lost allocation acknowledgement remains uncertain") {
        effect.reservation_outcomes = {-ETIMEDOUT};
    }
    const auto result = state.initiate();
    CHECK(-ETIMEDOUT == result.code);
    CHECK(rgw::mutation_state::indeterminate == result.mutation);
    CHECK(1 == effect.reservations.size());
    CHECK(effect.attempts.empty());
}
