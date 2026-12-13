#ifndef CEPH_RGW_SALAD_INTEGRATION_LIBFDB_PUBLICATION_H
 #define CEPH_RGW_SALAD_INTEGRATION_LIBFDB_PUBLICATION_H

#include "operation/publication.h"
#include "operation/erase_batch.h"
#include "operation/object_listing.h"
#include "fdb/interface.h"
#include "fdb/experimental/concurrency.h"
#include "libfdb_transaction.h"

namespace rgw::salad::integration {

// Tasks borrow their request until completion; no RGW request thread is blocked:
class libfdb_publication final
{
  ceph::libfdb::database_handle database;

  std::string prefix;

  libfdb_transaction_detail::control budget;

  stdexec::task<publication::reply> apply(const publication::prepared& request,
    std::uint64_t creation_version);

 public:
  libfdb_publication(ceph::libfdb::database_handle db, std::string catalog,
    libfdb_transaction_detail::control control = {});

 public:
  stdexec::task<int> initialize(publication::descriptor catalog);
  stdexec::task<int> retire(publication::descriptor catalog);
  stdexec::task<int> verify(publication::descriptor catalog);
  stdexec::task<publication::reply> prepare(const publication::prepared& request);
  stdexec::task<publication::reply> publish(const publication::prepared& request,
    const payload::creation_receipt& created);
  stdexec::task<publication::reply> update(const publication::prepared_metadata& request);
  stdexec::task<publication::reply> erase(const publication::prepared& request);
  stdexec::task<publication::erase_reply> erase(const publication::prepared_erase& request);
  stdexec::task<payload::collection_claim> claim(const payload::intent& request);
  stdexec::task<index::cell> read(std::string name,
    const publication::descriptor* expected = nullptr);
  stdexec::task<operation::object_listing_page> read_page(data::object_list_query request,
    publication::descriptor expected);
  stdexec::task<std::array<std::uint64_t, 4>> read_statistics(publication::descriptor expected);

};

} // namespace rgw::salad::integration

#endif // CEPH_RGW_SALAD_INTEGRATION_LIBFDB_PUBLICATION_H
