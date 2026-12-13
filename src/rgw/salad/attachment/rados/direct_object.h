#ifndef CEPH_RGW_SALAD_ATTACHMENT_RADOS_DIRECT_OBJECT_H
 #define CEPH_RGW_SALAD_ATTACHMENT_RADOS_DIRECT_OBJECT_H

#include "model/direct_bucket.h"
#include "model/erase_batch.h"
#include "model/publication.h"
#include "operation/mutation.h"
#include "operation/object_listing.h"
#include "salad/integration/direct_object.h"
#include "common/async/yield_context.h"
#include "include/rados/librados.hpp"

namespace rgw::salad::attachment {

struct direct_object_put final
{
  std::string token;
  std::string name;

  std::optional<std::uint64_t> expected_revision;

  data::object_listing_fields listing;

  std::map<std::string, ceph::buffer::list> attrs;

  std::string bytes;

};

struct direct_object_put_failure final
{
  operation::mutation_error cause;

  std::optional<payload::creation_receipt> completed;

};

auto read_direct_object(librados::Rados& cluster, const direct::bucket_binding& binding,
  std::string name, optional_yield y) -> std::expected<integration::direct_object_head, int>;
auto read_direct_body(librados::Rados& cluster, const direct::bucket_binding& binding,
  const payload::reference& body, optional_yield y) -> std::expected<std::string, int>;
auto list_direct_objects(librados::Rados& cluster, const direct::bucket_binding& binding,
  data::object_list_query request, optional_yield y)
  -> std::expected<operation::object_listing_page, int>;
auto read_direct_statistics(librados::Rados& cluster, const direct::bucket_binding& binding,
  optional_yield y) -> std::expected<std::array<std::uint64_t, 4>, int>;
auto retire_direct_catalog(librados::Rados& cluster, const direct::bucket_binding& binding,
  optional_yield y) -> operation::mutation_result<void>;

// A fixed token is replay identity, not permission to repeat an uncertain body creation
// Preserve a failure's positive completion for publication retry with identical inputs
auto put_direct_object(librados::Rados& cluster, const direct::bucket_binding& binding,
  direct_object_put request, optional_yield y,
  std::optional<payload::creation_receipt> completed = std::nullopt)
  -> std::expected<publication::reply, direct_object_put_failure>;
auto update_direct_metadata(librados::Rados& cluster, const direct::bucket_binding& binding,
  std::string token, std::string name, std::uint64_t expected_revision,
  const std::map<std::string, ceph::buffer::list>& attrs, optional_yield y)
  -> operation::mutation_result<publication::reply>;
auto erase_direct_object(librados::Rados& cluster, const direct::bucket_binding& binding,
  std::string token, std::string name, std::uint64_t expected_revision, optional_yield y)
  -> operation::mutation_result<publication::reply>;
auto erase_direct_objects(librados::Rados& cluster, const direct::bucket_binding& binding,
  publication::erase_batch request, optional_yield y)
  -> operation::mutation_result<publication::erase_reply>;

} // namespace rgw::salad::attachment

#endif // CEPH_RGW_SALAD_ATTACHMENT_RADOS_DIRECT_OBJECT_H
