// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_INDEX_MUTATION_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_INDEX_MUTATION_H

#include "operation/index_batch.h"
#include "fdb/interface.h"
#include "libfdb_transaction.h"

namespace rgw::salad::integration {

class libfdb_index_mutation final
{
  ceph::libfdb::database_handle database;

  std::string prefix;

  libfdb_transaction_detail::control budget;

  template <typename T>
  std::optional<T> read_key(const std::string& key);

 public:
  libfdb_index_mutation(ceph::libfdb::database_handle db, std::string catalog,
    libfdb_transaction_detail::control control = {});

 public:
  void initialize(std::uint64_t generation);
  void fence(std::uint64_t previous, std::uint64_t next);
  void prune_receipts(std::uint64_t before_generation);
  std::optional<index::receipt> observe_attempt(const index::batch& requests);
  index::reply apply(const index::batch& requests);
  index::cell read(std::string_view name);
  std::optional<data::object_listing_fields> listing(std::string_view name);
  std::array<std::uint64_t, 4> stats();

};

} // namespace rgw::salad::integration

#endif // RGW_SALAD_INTEGRATION_LIBFDB_INDEX_MUTATION_H
