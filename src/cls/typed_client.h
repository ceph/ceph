// CLS: Append typed native methods to existing librados operations.
// Encoding is synchronous; completion delivers an owning reply or native error.
// Please keep librados lifetimes and native bytes out of Datum's mechanisms.

#pragma once

#include "cls/typed.h"
#include "include/rados/librados.hpp"

#include <cstddef>
#include <functional>
#include <string>
#include <type_traits>
#include <utility>

namespace cls {

// Preserve APIs that stage native bytes and a separate per-method status. The
// caller still chooses execution, return-vector flags and when to decode.
template <typename Operation, request_protocol Protocol, typename Input>
    requires std::same_as<std::remove_cvref_t<Input>, protocol_input_t<Protocol>> &&
        native_operation_for<Operation, Protocol>
void append_raw(Operation& operation, const Protocol protocol, const Input& input,
                ::ceph::buffer::list *output, int *status) {
    auto bytes = encode_request(protocol, input);
    operation.exec(Protocol::method, bytes, output, status);
}

// Publish the conventional native entries/marker/truncated reply shape. This
// borrows output owners; it assigns fields without interpreting cursor policy.
template <typename Entries>
struct page_destination final {
    Entries& entries;
    std::string *marker;
    bool *truncated;

    template <typename Reply>
        requires (!std::is_lvalue_reference_v<Reply>) && requires(Reply& reply) {
            { entries = std::move(reply.entries) } noexcept -> std::same_as<Entries&>;
            { *marker = std::move(reply.marker) } noexcept -> std::same_as<std::string&>;
            { *truncated = reply.truncated } noexcept -> std::same_as<bool&>;
        }
    constexpr void operator()(Reply&& reply) const noexcept {
        entries = std::move(reply.entries);
        if (marker) {
            *marker = std::move(reply.marker);
        }
        if (truncated) {
            *truncated = reply.truncated;
        }
    }
};

template <typename Protocol, typename Publication>
concept read_publication = (read_protocol<Protocol> || read_outcome_protocol<Protocol>) &&
    requires(Publication& publish,
             typename Protocol::completion_type::value_type&& value) {
        { std::invoke(publish, std::move(value)) } noexcept -> std::same_as<void>;
    };

// librados deletes completion state after invocation; callbacks must not unwind it.
template <typename Protocol, typename Completion>
concept read_completion = (read_protocol<Protocol> || read_outcome_protocol<Protocol>) && requires(
    Completion& callback, typename Protocol::completion_type result) {
    { std::invoke(callback, std::move(result)) } noexcept -> std::same_as<void>;
};

namespace detail {

template <typename Protocol, typename Completion>
    requires read_completion<Protocol, Completion>
class reply_completion final : public ::librados::ObjectOperationCompletion {
    Completion completion;

public:
    explicit reply_completion(Completion callback) : completion(std::move(callback)) {}

    void handle_completion(const int status, ::ceph::buffer::list& bytes) noexcept override {
        auto result = detail::decode_completion<Protocol>(status, bytes);
        // Decode failures are delivered before librados deletes completion state.
        std::invoke(completion, std::move(result));
    }
};

} // namespace detail

// Captures must survive operation completion. The request need only survive append.
template <typename Protocol, typename Request, typename Completion>
    requires std::same_as<std::remove_cvref_t<Request>, protocol_input_t<Protocol>> &&
             read_completion<Protocol, std::decay_t<Completion>> &&
             std::constructible_from<std::decay_t<Completion>, Completion>
void append(::librados::ObjectReadOperation& operation, const Protocol protocol,
            const Request& request, Completion&& completion) {
    auto input = encode_request(protocol, request);
    operation.exec(Protocol::method, input,
        new detail::reply_completion<Protocol, std::decay_t<Completion>>(
            std::forward<Completion>(completion)));
}

// Publish only a complete owning value, then report status. The publisher must
// not throw; native compatibility APIs may omit a separate decoder status.
template <typename Protocol, typename Request, typename Publication>
    requires read_publication<Protocol, std::decay_t<Publication>> &&
        std::same_as<std::remove_cvref_t<Request>, protocol_input_t<Protocol>> &&
        std::constructible_from<std::decay_t<Publication>, Publication>
void append_reply(::librados::ObjectReadOperation& operation, const Protocol protocol,
                  const Request& request, Publication&& publication, int *status) {
    append(operation, protocol, request,
        [publish = std::decay_t<Publication>(std::forward<Publication>(publication)), status]
        (typename Protocol::completion_type&& completed) mutable noexcept {
            if (!completed) {
                if (status) {
                    *status = completed.error();
                }
                return;
            }
            std::invoke(publish, std::move(*completed));
            if (status) {
                *status = 0;
            }
        });
}

// An omitted status channel is a compile-time choice: do not store a null pointer
// or generate its publication branch in the native completion object.
template <typename Protocol, typename Request, typename Publication>
    requires read_publication<Protocol, std::decay_t<Publication>> &&
        std::same_as<std::remove_cvref_t<Request>, protocol_input_t<Protocol>> &&
        std::constructible_from<std::decay_t<Publication>, Publication>
void append_reply(::librados::ObjectReadOperation& operation, const Protocol protocol,
                  const Request& request, Publication&& publication, std::nullptr_t) {
    append(operation, protocol, request,
        [publish = std::decay_t<Publication>(std::forward<Publication>(publication))]
        (typename Protocol::completion_type&& completed) mutable noexcept {
            if (completed) {
                std::invoke(publish, std::move(*completed));
            }
        });
}

} // namespace cls
