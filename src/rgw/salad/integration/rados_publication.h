#ifndef CEPH_RGW_SALAD_INTEGRATION_RADOS_PUBLICATION_H
 #define CEPH_RGW_SALAD_INTEGRATION_RADOS_PUBLICATION_H

#include "operation/publication.h"
#include "operation/erase_batch.h"
#include "operation/mutation.h"
#include "operation/object_listing.h"
#include "common/async/yield_context.h"
#include "include/rados/librados.hpp"

namespace cls::rgw {
struct ClassId;
}

namespace rgw::salad::integration {

class rados_publication final
{
  librados::IoCtx io;

  std::string object;

  operation::mutation_result<std::string> execute(
    ClsMethod<RdWrTag, cls::rgw::ClassId> method, std::string_view bytes, optional_yield y);
  operation::mutation_result<publication::reply> apply(const publication::prepared& request,
    std::uint64_t creation_version, optional_yield y);

 public:
  rados_publication(const librados::IoCtx& pool, std::string catalog);

 public:
  operation::mutation_result<void> initialize(const publication::descriptor& catalog,
    optional_yield y = null_yield);
  operation::mutation_result<void> retire(const publication::descriptor& catalog,
    optional_yield y = null_yield);
  std::expected<void, int> verify(const publication::descriptor& catalog,
    optional_yield y = null_yield);
  operation::mutation_result<publication::reply> prepare(const publication::prepared& request,
    optional_yield y = null_yield);
  operation::mutation_result<publication::reply> publish(const publication::prepared& request,
    const payload::creation_receipt& created, optional_yield y = null_yield);
  operation::mutation_result<publication::reply> update(
    const publication::prepared_metadata& request, optional_yield y = null_yield);
  operation::mutation_result<publication::reply> erase(const publication::prepared& request,
    optional_yield y = null_yield);
  operation::mutation_result<publication::erase_reply> erase(const publication::prepared_erase& request,
    optional_yield y = null_yield);
  operation::mutation_result<payload::collection_claim> claim(const payload::intent& request,
    optional_yield y = null_yield);
  std::expected<index::cell, int> read(std::string_view name, optional_yield y = null_yield,
    const publication::descriptor* expected = nullptr);
  std::expected<operation::object_listing_page, int> read_page(data::object_list_query request,
    const publication::descriptor& expected, optional_yield y = null_yield);
  std::expected<std::array<std::uint64_t, 4>, int> read_statistics(
    const publication::descriptor& expected, optional_yield y = null_yield);

};

} // namespace rgw::salad::integration

#endif // CEPH_RGW_SALAD_INTEGRATION_RADOS_PUBLICATION_H
