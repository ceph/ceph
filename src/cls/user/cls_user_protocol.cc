// User CLS: Bridge selected native reads and borrowed mutation input.
// Owning replies publish after decode; the private Datum encoder observes fields.
// Please keep native publication, envelopes and fallback policy outside Datum.

#include "cls/user/cls_user_protocol.h"
#include "cls/typed_client.h"
#ifdef WITH_CLS_USER_DATUM
 #include "cls/user/cls_user_datum.h"
#endif

namespace cls::user {
namespace {
// These selected name operations use the same native v1 request envelope.
void encode_resource_name(const std::string_view name, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    ::ceph::encode(name, output);
    ENCODE_FINISH(output);
}
} // namespace

void account_resource_get_wire::encode_request(const std::string_view name,
                                              ::ceph::buffer::list& output) {
    encode_resource_name(name, output);
}
void account_resource_remove_wire::encode_request(const std::string_view name,
                                                 ::ceph::buffer::list& output) {
    encode_resource_name(name, output);
}

void append_account_resource_get(::librados::ObjectReadOperation& operation,
                                 const std::string_view name,
                                 ::cls_user_account_resource& entry, int *status) {
    static_assert(std::is_nothrow_move_assignable_v<::cls_user_account_resource>);
    ::cls::append_reply(operation, get_account_resource, name,
        [&entry](::cls_user_account_resource_get_ret&& reply) noexcept {
            entry = std::move(reply.entry);
        }, status);
}

void append_account_resource_list(::librados::ObjectReadOperation& operation,
                                  const ::cls_user_account_resource_list_op& request,
                                  std::vector<::cls_user_account_resource>& entries,
                                  bool *truncated, std::string *next_marker, int *status) {
    ::cls::append_reply(operation, list_account_resources, request,
        ::cls::page_destination {entries, next_marker, truncated}, status);
}

void account_resource_add_wire::encode_request(const account_resource_add_view& input,
                                             ::ceph::buffer::list& output) {
#ifdef WITH_CLS_USER_DATUM
    datum_adapter::encode_account_resource_add(input.entry, input.exclusive, input.limit, output);
#else
    ENCODE_START(1, 1, output);
    input.entry.encode(output);
    encode(input.exclusive, output);
    encode(input.limit, output);
    ENCODE_FINISH(output);
#endif
}

} // namespace cls::user
