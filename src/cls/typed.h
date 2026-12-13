// CLS: Explicit method/request/reply/wire associations at the native boundary.
// This adapter retains Ceph's method flags, versioned encoding and errno model.
// Please keep native wire and status policy here, outside Datum's data core.

#pragma once

#include "include/buffer.h"
#include "include/rados/cls_traits.hpp"
#include "include/rados/librados_fwd.hpp"

#include <cerrno>
#include <concepts>
#include <expected>
#include <new>
#include <type_traits>

namespace cls {

namespace detail {
template <typename P>
struct protocol_input { using type = typename P::request_type; };

template <typename P>
    requires requires { typename P::input_type; }
struct protocol_input<P> { using type = typename P::input_type; };
} // namespace detail

// A selected source may be borrowed; the decoded request remains independently
// typed. Existing profiles without input_type keep their owning request input.
template <typename P>
    requires requires { typename P::request_type; }
using protocol_input_t = typename detail::protocol_input<P>::type;

template <typename T>
concept native_value = requires { sizeof(T); } &&
    std::same_as<T, std::remove_cvref_t<T>> &&
    std::default_initializable<T> && std::move_constructible<T>;

template <typename T>
concept native_record = native_value<T> &&
    requires(const T& source, T& candidate, ::ceph::buffer::list& bytes,
             ::ceph::buffer::list::const_iterator& cursor) {
        { source.encode(bytes) } -> std::same_as<void>;
        { candidate.decode(cursor) } -> std::same_as<void>;
    };

// Selection is explicit. Declaration order never selects a native wire layout.
template <native_record Request, native_record Reply>
struct native_wire {
    static void encode_request(const Request& request, ::ceph::buffer::list& bytes) {
        request.encode(bytes);
    }
    static void encode_reply(const Reply& reply, ::ceph::buffer::list& bytes) {
        reply.encode(bytes);
    }
    static Request decode_request(const ::ceph::buffer::list& bytes) {
        return decode<Request>(bytes);
    }
    static Reply decode_reply(const ::ceph::buffer::list& bytes) {
        return decode<Reply>(bytes);
    }

private:
    template <typename T>
    static T decode(const ::ceph::buffer::list& bytes) {
        T candidate;
        auto cursor = bytes.cbegin();
        candidate.decode(cursor);
        return candidate;
    }
};

// Add the nominal method in the selected protocol. Reads and mutation receipts
// share wire agreement; operation admission is checked separately.
template <native_record Request, native_record Reply>
struct native_reply_protocol {
    using input_type = Request;
    using request_type = Request;
    using reply_type = Reply;
    using wire_type = native_wire<Request, Reply>;
    using completion_type = std::expected<Reply, int>;
};

template <native_record Request, native_record Reply>
using native_read_protocol = native_reply_protocol<Request, Reply>;

// Several native methods have literally no request bytes, rather than a frame.
struct empty_request final {
    void encode(::ceph::buffer::list&) const noexcept {}
    void decode(::ceph::buffer::list::const_iterator&) noexcept {}
};

namespace detail {
template <typename Tag, typename Class>
    requires requires { ::FlagTraits<Tag>::is_readonly; }
consteval bool read_only(const ::ClsMethod<Tag, Class>&) {
    return ::FlagTraits<Tag>::is_readonly;
}
} // namespace detail

// A source may borrow; a decoded request is an independent native owner.
template <typename P>
concept request_protocol = requires(const protocol_input_t<P>& request,
                                    ::ceph::buffer::list& output,
                                    const ::ceph::buffer::list& input) {
    requires native_value<typename P::request_type>;
    sizeof(protocol_input_t<P>);
    requires std::same_as<protocol_input_t<P>, std::remove_cvref_t<protocol_input_t<P>>>;
    { detail::read_only(P::method) } -> std::same_as<bool>;
    { P::wire_type::encode_request(request, output) } -> std::same_as<void>;
    { P::wire_type::decode_request(input) } -> std::same_as<typename P::request_type>;
};

// Readonly methods accept any native operation; mutations require a write owner.
template <typename Operation, typename Protocol>
concept native_operation_for = request_protocol<Protocol> &&
    (std::same_as<Operation, ::librados::ObjectWriteOperation> ||
     ((std::same_as<Operation, ::librados::ObjectOperation> ||
       std::same_as<Operation, ::librados::ObjectReadOperation>) &&
      detail::read_only(Protocol::method)));

// Encode synchronously while the borrowed source survives. Return-value
// construction lets callers retain the native bytes without another list copy.
template <request_protocol Protocol, typename Input>
    requires std::same_as<std::remove_cvref_t<Input>, protocol_input_t<Protocol>>
auto encode_request(Protocol, const Input& input) -> ::ceph::buffer::list {
    ::ceph::buffer::list bytes;
    Protocol::wire_type::encode_request(input, bytes);
    return bytes;
}

// Native method and reply-wire agreement is independent of status interpretation.
template <typename P>
concept reply_wire_protocol = request_protocol<P> && requires(
    const typename P::reply_type& reply, ::ceph::buffer::list& output,
    const ::ceph::buffer::list& input) {
    requires native_value<typename P::reply_type>;
    { P::wire_type::encode_reply(reply, output) } -> std::same_as<void>;
    { P::wire_type::decode_reply(input) } -> std::same_as<typename P::reply_type>;
};

template <typename P>
concept read_wire_protocol = reply_wire_protocol<P> && detail::read_only(P::method);

// Ordinary successful reads carry an owning reply; negative statuses are errors.
template <typename P>
concept reply_protocol = reply_wire_protocol<P> && requires {
    requires std::same_as<typename P::completion_type,
                          std::expected<typename P::reply_type, int>>;
};

template <typename P>
concept read_protocol = reply_protocol<P> && detail::read_only(P::method);

// A native profile explicitly interprets status plus bytes into an owning value.
template <typename P>
concept read_outcome_protocol = read_wire_protocol<P> && requires(
    const int status, const ::ceph::buffer::list& input) {
    requires std::move_constructible<typename P::completion_type::value_type>;
    requires std::same_as<typename P::completion_type,
        std::expected<typename P::completion_type::value_type, int>>;
    { P::decode_completion(status, input) } -> std::same_as<typename P::completion_type>;
};

namespace detail {

template <typename Protocol>
    requires (reply_protocol<Protocol> || read_outcome_protocol<Protocol>)
typename Protocol::completion_type decode_completion(
    const int status, const ::ceph::buffer::list& bytes) noexcept
try {
    if constexpr (read_outcome_protocol<Protocol>) {
        return Protocol::decode_completion(status, bytes);
    } else {
        if (status < 0) {
            return std::unexpected(status);
        }
        return Protocol::wire_type::decode_reply(bytes);
    }
} catch (const std::bad_alloc&) {
    return std::unexpected(-ENOMEM);
} catch (...) {
    return std::unexpected(-EIO);
}

} // namespace detail

// Decode into an owning candidate before callers publish any output fields.
// This also handles native write receipts; it does not choose RETURNVEC flags.
template <typename Protocol>
    requires (reply_protocol<Protocol> || read_outcome_protocol<Protocol>)
typename Protocol::completion_type decode_reply(
    const int status, const ::ceph::buffer::list& bytes) noexcept {
    return detail::decode_completion<Protocol>(status, bytes);
}

} // namespace cls
