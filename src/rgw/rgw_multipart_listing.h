#ifndef CEPH_RGW_MULTIPART_LISTING_H
 #define CEPH_RGW_MULTIPART_LISTING_H

#include <cstddef>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "rgw_acl.h"
#include "rgw_multipart_types.h"

namespace rgw::multipart {

// Borrowed for one synchronous listing call; markers retain their public spelling.
struct upload_listing_request final
{
  std::string_view prefix;
  std::string_view delimiter;
  std::string_view key_marker;
  std::string_view upload_id_marker;
  int maximum = 1000;
  // Remaining request bytes for the encoded next key and service marker together.
  std::size_t maximum_continuation_bytes = 0;
};

struct upload_listing_entry final
{
  std::string key;
  std::string upload_id;
  ACLOwner owner;
  std::optional<listing_descriptor> descriptor;

  // Unconverted backends and older rows have no frozen creation observation.
  ceph::real_time fallback_mtime;
  std::string fallback_storage_class;
};

struct upload_listing_page final
{
  std::vector<upload_listing_entry> uploads;
  std::map<std::string, bool> common_prefixes;
  std::string next_key_marker;
  std::string next_upload_id_marker;
  bool truncated = false;

public:
  // Physical-order adapters return raw IDs; a grouped boundary has only a key.
  void set_raw_next_marker()
  {
    next_key_marker.clear();
    next_upload_id_marker.clear();
    if (!uploads.empty()) {
      next_key_marker = uploads.back().key;
      next_upload_id_marker = uploads.back().upload_id;
    }
    if (!common_prefixes.empty() && common_prefixes.rbegin()->first > next_key_marker) {
      next_key_marker = common_prefixes.rbegin()->first;
      next_upload_id_marker.clear();
    }
  }

};

} // namespace rgw::multipart

#endif
