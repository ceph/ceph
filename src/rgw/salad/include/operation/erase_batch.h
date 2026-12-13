#ifndef CEPH_RGW_SALAD_OPERATION_ERASE_BATCH_H
 #define CEPH_RGW_SALAD_OPERATION_ERASE_BATCH_H

#include "model/erase_batch.h"
#include "operation/index_batch.h"

#include <span>

namespace rgw::salad::publication {

class prepared_erase final
{
  erase_batch mutation;

  index::fingerprint request_hash {};

 public:
  explicit prepared_erase(erase_batch request);

 public:
  const erase_batch& request() const& noexcept { return mutation; }
  const erase_batch& request() const&& = delete;
  index::fingerprint fingerprint() const noexcept { return request_hash; }

};

struct erase_transaction final
{
  erase_reply result;

  std::vector<index::write_row> controls;

  std::vector<std::string> erasures;

  std::array<std::uint64_t, 4> stats_delta {};

};

bool has_valid_fields(const erase_batch& value) noexcept;
bool has_valid_fields(const erase_reply& value) noexcept;
bool has_valid_fields(const erase_receipt& value) noexcept;
std::vector<std::string> read_keys(const prepared_erase& request);
auto plan(const prepared_erase& request, std::span<const std::optional<std::string_view>> rows)
  -> std::expected<erase_transaction, int>;

} // namespace rgw::salad::publication

#endif // CEPH_RGW_SALAD_OPERATION_ERASE_BATCH_H
