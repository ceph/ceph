// CLS: Stage a selected status-only protocol through native librados.
// Encoding is synchronous; request views need only survive this call.
// Please keep execution and storage policy outside Datum's data core.

#pragma once

#include "cls/typed_status.h"
#include "include/rados/librados.hpp"

namespace cls {

template <typename Operation, status_protocol Protocol, typename Input>
    requires std::same_as<std::remove_cvref_t<Input>, protocol_input_t<Protocol>> &&
        native_operation_for<Operation, Protocol>
void append(Operation& operation, const Protocol protocol, const Input& input) {
    auto bytes = encode_request(protocol, input);
    operation.exec(Protocol::method, bytes);
}

} // namespace cls
