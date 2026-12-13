#ifndef CEPH_RGW_SALAD_OPERATION_PUBLICATION_H
 #define CEPH_RGW_SALAD_OPERATION_PUBLICATION_H

#include "model/publication.h"
#include "operation/index_batch.h"
#include "operation/payload.h"

#include <array>
#include <optional>
#include <span>

namespace rgw::salad::publication {

inline bool accepts(const descriptor& catalog, const payload::reference& body)
{
  return payload::has_valid_fields(body) && catalog.pool == body.pool && catalog.ns == body.ns;
}

struct replacement final
{
  data::object_listing_fields listing;

  payload::reference body;

  std::string metadata;

};

// Immutable owner: the fingerprint and metadata hashes are computed before retries:
class prepared final
{
  index::batch mutation;

  index::fingerprint fingerprint {};
  index::metadata_fingerprints metadata {};

  std::optional<payload::intent> body;

 public:
  explicit prepared(index::batch request);
  prepared(std::uint64_t generation, std::string token, std::string name,
    std::optional<std::uint64_t> expected_revision, std::optional<replacement> value);

 public:
  const index::batch& request() const& noexcept { return mutation; }
  const index::batch& request() const&& = delete;
  const std::optional<payload::intent>& intent() const& noexcept { return body; }
  const std::optional<payload::intent>& intent() const&& = delete;
  index::prepared_batch image() const& noexcept { return {mutation, fingerprint, metadata}; }
  index::prepared_batch image() const&& = delete;

};

class prepared_metadata final
{
  metadata_update mutation;

  index::fingerprint request_hash {};
  index::fingerprint metadata_hash {};

 public:
  explicit prepared_metadata(metadata_update request);

 public:
  const metadata_update& request() const& noexcept { return mutation; }
  const metadata_update& request() const&& = delete;
  index::fingerprint fingerprint() const noexcept { return request_hash; }
  index::fingerprint metadata_fingerprint() const noexcept { return metadata_hash; }

};

struct observation final
{
  descriptor catalog;

  bool retired = false;

  std::optional<receipt> attempt;

  index::mutation_state current;

  std::optional<payload::intent> intent;
  std::optional<payload::ownership> ownership;

};

struct transaction final
{
  reply result;

  std::optional<index::planned_batch> objects;

  std::vector<index::write_row> controls;

};

struct collection final
{
  claim_reply result;

  std::vector<index::write_row> controls;

};

bool has_valid_fields(const metadata_update& value) noexcept;
bool has_valid_fields(const descriptor& value) noexcept;
std::array<std::string, 3> read_keys(const prepared_metadata& request);
auto plan(const prepared_metadata& request,
  std::span<const std::optional<std::string_view>, 3> rows) -> std::expected<transaction, int>;
bool has_valid_fields(const receipt& value) noexcept;
descriptor read_catalog(std::string_view bytes);
auto retire(std::optional<std::string_view> stored, const descriptor& expected, bool empty)
  -> std::expected<std::optional<std::string>, int>;
std::string intent_key(std::string_view object);
std::string ownership_key(std::string_view object);
std::array<std::string, 5> read_keys(const prepared& request);
std::array<std::string, 5> prepare_keys(const payload::intent& request);
std::array<std::string, 5> claim_keys(const payload::intent& request);
// Slots G/R/C/I/P are fetched together; stale generation and receipts decode first:
observation decode_observation(const prepared& request,
  std::uint64_t creation_version, const std::array<std::optional<std::string_view>, 5>& rows);
observation decode_preparation(const payload::intent& request,
  const std::array<std::optional<std::string_view>, 5>& rows);
observation decode_claim(const payload::intent& request,
  const std::array<std::optional<std::string_view>, 5>& rows);
index::cell decode_head(std::span<const std::optional<std::string_view>, 4> rows,
  const descriptor* expected = nullptr);
auto prepare(const payload::intent& request, const observation& observed)
  -> std::expected<transaction, int>;
auto plan(const prepared& request, std::uint64_t creation_version,
  const observation& observed) -> std::expected<transaction, int>;
auto claim(const payload::intent& request, const observation& observed)
  -> std::expected<collection, int>;
auto puts(const prepared& request, const transaction& planned) -> std::generator<index::write_row>;

} // namespace rgw::salad::publication

#endif // CEPH_RGW_SALAD_OPERATION_PUBLICATION_H
