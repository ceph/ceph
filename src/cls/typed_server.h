// CLS: Bind owning typed handlers to the existing native object-class ABI.
// Context, registration flags, storage accounting and error policy remain native.
// Please keep this execution boundary separate from Datum's pure data facilities.

#pragma once

#include "cls/typed.h"
#include "include/rados/objclass.h"

#include <cerrno>
#include <functional>
#include <utility>

namespace cls {

class read_context final {
    ::cls_method_context_t context;

public:
    explicit read_context(::cls_method_context_t native) : context(native) {}

    auto native_handle() const noexcept { return context; }
};

// Carries an existing negative native status across the owning handler boundary.
struct method_error final { int status; };

template <typename Protocol, auto Handler>
concept read_handler = read_protocol<Protocol> && !read_outcome_protocol<Protocol> &&
    requires(read_context& context, const typename Protocol::request_type& request) {
        { std::invoke(Handler, context, request) } -> std::same_as<typename Protocol::reply_type>;
    };

template <read_protocol Protocol, auto Handler>
    requires read_handler<Protocol, Handler>
constexpr ::cls_method_cxx_call_t bind() {
    return +[](::cls_method_context_t native, ::ceph::buffer::list *input,
               ::ceph::buffer::list *output) -> int {
        try {
            const auto request = [](const ::ceph::buffer::list& bytes) {
                try {
                    return Protocol::wire_type::decode_request(bytes);
                } catch (const ::ceph::buffer::error&) {
                    CLS_LOG(1, "ERROR: %s.%s: failed to decode request",
                            Protocol::method.cls, Protocol::method.name);
                    throw method_error {-EINVAL};
                }
            }(*input);
            read_context context {native};
            const auto reply = std::invoke(Handler, context, request);
            Protocol::wire_type::encode_reply(reply, *output);
            return 0;
        } catch (const method_error& error) {
            return error.status;
        }
    };
}

} // namespace cls
