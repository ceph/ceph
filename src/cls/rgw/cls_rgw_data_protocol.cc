// RGW data CLS: Keep wire order explicit and transfer decoded native owners.
// Usage's malformed-reply errno and reshard's cursor behavior remain native.
// Please keep native frames and application policy at this boundary.
#include "cls/rgw/cls_rgw_data_protocol.h"

namespace cls::rgw {
void usage_read_wire::encode_request(const usage_read_view& input, ::ceph::buffer::list& output) {
    ENCODE_START(2, 1, output);
    encode(input.start_epoch, output);
    encode(input.end_epoch, output);
    encode(input.owner, output);
    encode(input.iter, output);
    encode(input.max_entries, output);
    encode(input.bucket, output);
    ENCODE_FINISH(output);
}
void usage_add_wire::encode_request(const std::reference_wrapper<const ::rgw_usage_log_info> input,
                                    ::ceph::buffer::list& output) {
    ENCODE_START(2, 1, output);
    encode(input.get(), output);
    encode(::rgw_user {}.to_str(), output); // The public client supplies the native default user.
    ENCODE_FINISH(output);
}
void reshard_add_wire::encode_request(const reshard_add_view& input, ::ceph::buffer::list& output) {
    ENCODE_START(2, 1, output);
    encode(input.entry, output);
    encode(input.create_only, output);
    ENCODE_FINISH(output);
}
void reshard_list_wire::encode_request(const reshard_list_view& input, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(input.max, output);
    encode(input.marker, output);
    ENCODE_FINISH(output);
}
void reshard_get_wire::encode_request(const std::reference_wrapper<const ::cls_rgw_reshard_entry> input,
                                     ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(input.get(), output);
    ENCODE_FINISH(output);
}
void reshard_remove_wire::encode_request(const std::reference_wrapper<const ::cls_rgw_reshard_entry> input,
                                        ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    const auto& entry = input.get();
    encode(entry.tenant, output);
    encode(entry.bucket_name, output);
    encode(entry.bucket_id, output);
    ENCODE_FINISH(output);
}
int decode_usage_page(const ::ceph::buffer::list& bytes, std::string& iter,
                      std::map<::rgw_user_bucket, ::rgw_usage_log_entry>& usage, bool *truncated) {
    auto result = ::cls::decode_reply<usage_read_protocol>(0, bytes);
    if (!result) {
        return result.error() == -EIO ? -EINVAL : result.error();
    }
    iter = std::move(result->next_iter);
    if (truncated) {
        *truncated = result->truncated;
    }
    usage = std::move(result->usage);
    return 0;
}
int decode_reshard_page(const ::ceph::buffer::list& bytes,
                        std::list<::cls_rgw_reshard_entry>& entries, bool *truncated) {
    auto result = ::cls::decode_reply<reshard_list_protocol>(0, bytes);
    if (!result) {
        return result.error();
    }
    entries = std::move(result->entries);
    *truncated = result->is_truncated;
    return 0;
}
int decode_reshard_entry(const ::ceph::buffer::list& bytes, ::cls_rgw_reshard_entry& entry) {
    auto result = ::cls::decode_reply<reshard_get_protocol>(0, bytes);
    if (!result) {
        return result.error();
    }
    entry = std::move(result->entry);
    return 0;
}
} // namespace cls::rgw
