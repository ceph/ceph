#ifndef CEPH_RGW_SALAD_INTEGRATION_RADOS_PAYLOAD_H
 #define CEPH_RGW_SALAD_INTEGRATION_RADOS_PAYLOAD_H

#include "operation/mutation.h"
#include "operation/payload.h"
#include "common/async/yield_context.h"
#include "include/rados/librados.hpp"

#include <expected>
#include <string>

namespace rgw::salad::integration {

class rados_payload final
{
  librados::IoCtx io;

  std::int64_t pool_id = -1;

  std::string ns;

  bool accepts(const payload::reference& body) const;

 public:
  rados_payload(const librados::IoCtx& pool, std::string payload_namespace);

 public:
  payload::prepared_body prepare(std::string object, std::string bytes) const;
  operation::mutation_result<payload::creation_receipt> create(
    payload::prepared_body body, payload::preparation admitted,
    optional_yield y = null_yield);
  std::expected<std::string, int> read(const payload::reference& body,
    optional_yield y = null_yield);
  operation::mutation_result<void> remove(const payload::collection_claim& claimed,
    optional_yield y = null_yield);

};

} // namespace rgw::salad::integration

#endif // CEPH_RGW_SALAD_INTEGRATION_RADOS_PAYLOAD_H
