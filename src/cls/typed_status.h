// CLS: Status-only protocols bind borrowed inputs to owning native requests.
// ADL codecs retain native frames; method flags and errno remain CLS policy.
// Please keep these transport types and policies outside Datum's data core.

#pragma once

#include "cls/typed.h"
#include "include/encoding.h"

namespace cls {

namespace detail::adl {
using ::ceph::decode;
using ::ceph::encode;

template <typename T>
concept record = native_value<T> && requires(
    const T& source, T& candidate, ::ceph::buffer::list& bytes,
    ::ceph::buffer::list::const_iterator& cursor) {
    { encode(source, bytes) } -> std::same_as<void>;
    { decode(candidate, cursor) } -> std::same_as<void>;
};
} // namespace detail::adl

template <typename T>
concept native_adl_record = detail::adl::record<T>;

template <native_adl_record Request>
struct native_request_wire {
    static void encode_request(const Request& request, ::ceph::buffer::list& bytes) {
        using ::ceph::encode;
        encode(request, bytes);
    }
    static Request decode_request(const ::ceph::buffer::list& bytes) {
        Request candidate;
        auto cursor = bytes.cbegin();
        using ::ceph::decode;
        decode(candidate, cursor);
        return candidate;
    }
};

// A selected protocol adds its nominal method and may choose a borrowed input.
template <native_adl_record Request>
struct native_status_protocol {
    using input_type = Request;
    using request_type = Request;
    using reply_type = void;
    using wire_type = native_request_wire<Request>;
    using completion_type = std::expected<void, int>;

    static constexpr completion_type decode_completion(
        const int status, const ::ceph::buffer::list&) noexcept {
        if (status < 0) {
            return std::unexpected(status);
        }
        return {};
    }
};

template <typename P>
concept status_wire_protocol = request_protocol<P> && requires(
    const ::ceph::buffer::list& bytes, const int status) {
    requires std::same_as<typename P::reply_type, void>;
    requires std::same_as<typename P::completion_type,
        std::expected<typename P::completion_type::value_type, int>>;
    { P::decode_completion(status, bytes) } noexcept
        -> std::same_as<typename P::completion_type>;
};

template <typename P>
concept status_protocol = status_wire_protocol<P> &&
    std::same_as<typename P::completion_type, std::expected<void, int>>;

// A native return value can carry a receipt without any encoded reply bytes.
template <typename P>
concept status_outcome_protocol = status_wire_protocol<P> &&
    native_value<typename P::completion_type::value_type>;

template <typename P>
concept status_mutation = status_protocol<P> && !detail::read_only(P::method);

} // namespace cls
