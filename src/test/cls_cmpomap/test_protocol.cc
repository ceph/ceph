// Cmpomap CLS boundary tests: actual client staging and native ADL wire codecs.
// The exec wrapper observes effects without requiring an OSD or production seams.

#include "cls/cmpomap/client.h"
#include "cls/cmpomap/protocol.h"
#include "cls/typed_status_client.h"
#include <catch2/catch_test_macros.hpp>
#include <string>

namespace {
using bytes = ::ceph::buffer::list;
using namespace ::cls::cmpomap;

struct incomplete;
struct unencoded {};
static_assert(!::cls::native_adl_record<incomplete>);
static_assert(!::cls::native_adl_record<int&>);
static_assert(!::cls::native_adl_record<const int>);
static_assert(!::cls::native_adl_record<unencoded>);
static_assert(::cls::native_adl_record<int>);
static_assert(::cls::status_protocol<cmp_vals_protocol>);
static_assert(!::cls::status_mutation<cmp_vals_protocol>);
static_assert(::cls::status_mutation<cmp_set_vals_protocol>);
static_assert(::cls::status_mutation<cmp_rm_keys_protocol>);

template <typename Operation, typename Protocol, typename Input>
concept can_append = requires(Operation& operation, const Input& input) {
    ::cls::append(operation, Protocol {}, input);
};
static_assert(can_append<::librados::ObjectReadOperation, cmp_vals_protocol, cmp_vals_op>);
static_assert(!can_append<::librados::ObjectReadOperation, cmp_set_vals_protocol, cmp_set_vals_op>);
static_assert(!can_append<::librados::ObjectOperation, cmp_set_vals_protocol, cmp_set_vals_op>);
static_assert(!can_append<::librados::ObjectWriteOperation, cmp_set_vals_protocol, cmp_vals_op>);

struct staged_call {
    std::string cls;
    std::string method;
    bytes input;
    unsigned calls = 0;
} staged;

struct CmpomapProtocol {
public:
    CmpomapProtocol() { staged = {}; }
    ~CmpomapProtocol() { staged = {}; }
};

template <::cls::status_protocol Protocol>
void expect_wire(const typename Protocol::request_type& request) {
    bytes expected;
    encode(request, expected);
    CHECK(staged.cls == "cmpomap");
    CHECK(staged.method == Protocol::method.name);
    CHECK(staged.input.contents_equal(expected));
    auto owned = Protocol::wire_type::decode_request(staged.input);
    staged.input.clear();
    bytes reencoded;
    encode(owned, reencoded);
    CHECK(reencoded.contents_equal(expected));
}

TEST_CASE_METHOD(CmpomapProtocol, "CmpomapProtocol.client_preserves_all_native_modes_comparisons_and_default_forms", "[cls][protocol]") {
    for (const Mode mode : {Mode::String, Mode::U64}) {
        for (const Op comparison : {Op::EQ, Op::NE, Op::GT, Op::GTE, Op::LT, Op::LTE}) {
            for (const bool with_default : {false, true}) {
                ComparisonMap values;
                values["key"].append("\0\xffopaque", 8);
                std::optional<bytes> fallback;
                if (with_default) {
                    fallback.emplace().append("fallback");
                }
                ::librados::ObjectReadOperation read;
                REQUIRE(cmp_vals(read, mode, comparison, values, fallback) == 0);
                expect_wire<cmp_vals_protocol>({mode, comparison, values, fallback});
                ::librados::ObjectWriteOperation write;
                REQUIRE(cmp_set_vals(write, mode, comparison, values, fallback) == 0);
                expect_wire<cmp_set_vals_protocol>({mode, comparison, values, fallback});
                REQUIRE(cmp_rm_keys(write, mode, comparison, values) == 0);
                expect_wire<cmp_rm_keys_protocol>({mode, comparison, values});
            }
        }
    }
    CHECK(staged.calls == 72);
}

TEST_CASE_METHOD(CmpomapProtocol, "CmpomapProtocol.admission_rejects_oversize_before_staging_and_accepts_exact_limit", "[cls][protocol]") {
    ComparisonMap values;
    for (unsigned i = 0; i <= max_keys; ++i) {
        values[std::to_string(i)];
    }
    ::librados::ObjectWriteOperation write;
    CHECK(cmp_vals(write, Mode::String, Op::EQ, values, {}) == -E2BIG);
    CHECK(cmp_set_vals(write, Mode::String, Op::EQ, values, {}) == -E2BIG);
    CHECK(cmp_rm_keys(write, Mode::String, Op::EQ, values) == -E2BIG);
    CHECK(staged.calls == 0);
    values.erase("0");
    CHECK(cmp_vals(write, Mode::String, Op::EQ, values, {}) == 0);
    CHECK(cmp_set_vals(write, Mode::String, Op::EQ, values, {}) == 0);
    CHECK(cmp_rm_keys(write, Mode::String, Op::EQ, values) == 0);
    CHECK(staged.calls == 3);
}

TEST_CASE_METHOD(CmpomapProtocol, "CmpomapProtocol.status_completion_never_requires_a_payload", "[cls][protocol]") {
    bytes ignored;
    ignored.append("not a frame");
    for (const int status : {0, 2, -ECANCELED, -EINVAL, -EIO}) {
        const auto result = cmp_set_vals_protocol::decode_completion(status, ignored);
        CHECK(result.has_value() == (status >= 0));
        if (!result) {
            CHECK(result.error() == status);
        }
    }
}

TEST_CASE_METHOD(CmpomapProtocol, "CmpomapProtocol.request_decode_accepts_native_trailing_bytes_and_throws_on_truncation", "[cls][protocol]") {
    const cmp_rm_keys_op request {Mode::U64, Op::EQ, {}};
    bytes input;
    cmp_rm_keys_protocol::wire_type::encode_request(request, input);
    bytes truncated;
    truncated.substr_of(input, 0, input.length() - 1);
    CHECK_THROWS_AS(cmp_rm_keys_protocol::wire_type::decode_request(truncated), ::ceph::buffer::error);
    input.append("trailing");
    CHECK(cmp_rm_keys_protocol::wire_type::decode_request(input).mode == Mode::U64);
}

TEST_CASE_METHOD(CmpomapProtocol, "CmpomapProtocol.adl_request_wire_also_accepts_native_scalar_codecs", "[cls][protocol]") {
    bytes input;
    ::cls::native_request_wire<int>::encode_request(19, input);
    CHECK(::cls::native_request_wire<int>::decode_request(input) == 19);
}
} // namespace

extern "C" void CLS_CMPOMAP_EXEC_WRAPPER(
    ::librados::ObjectOperation *, const char *cls, const char *method, bytes& input) {
    staged.cls = cls;
    staged.method = method;
    staged.input = input;
    ++staged.calls;
}
