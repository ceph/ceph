// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

// clang-format off
/*
      +------------------------+
      |                        |
      |   PgScrubber           |
      |                        |-----------------------------+
      |                        |                             |
      +------------------------+                             | ownes & uses
      |   PrimaryLogScrub      |                             |
      +------------------------+                             |
                                                             |
                                                             |
                                                             v
                                  +-------------------------------------------+
                                  |ScrubBackend                               |
        +----------------+        |============                               |
        |  this_chunk    |        |                                           |
        | (scrub_chunk_t)|<-------| + decode_received_map()                   |
        +----------------+        | + scrub_compare_maps()                    |
                                  | + scan_snaps()                            |
                                  | .....                                     |
                                  |                                           |
                                  |                                           |
                                  +--------------------/-------------\--------+
                                         --/          /               \
                                      --/             |               |
                                   --/               /                 \
                                 -/            uses  |            uses |
                        uses  --/                   /                   \
                           --/                     /                    |
                        --/                        |                     \
                       v                           v                     v
                  PgBackend             PG/PrimaryLogPG          OSD Services


*/
// clang-format on

#include <fmt/core.h>
#include <fmt/format.h>

#include <functional>
#include <iosfwd>
#include <span>
#include <string_view>

#include "common/LogClient.h"
#include "common/mode_collector.h"
#include "osd/OSDMap.h"
#include "osd/osd_types_fmt.h"
#include "osd/scrubber_common.h"
#include "osd/SnapMapReaderI.h"

struct ScrubMap;

class PG;
class PgScrubber;
struct PGPool;
using Scrub::PgScrubBeListener;

using data_omap_digests_t =
  std::pair<std::optional<uint32_t>, std::optional<uint32_t>>;

/// a list of fixes to be performed on objects' digests
using digests_fixes_t = std::vector<std::pair<hobject_t, data_omap_digests_t>>;

using shard_info_map_t = std::map<pg_shard_t, shard_info_wrapper>;
using shard_to_scrubmap_t = std::map<pg_shard_t, ScrubMap>;

/**
 * a damaged object: the shards on which it should be repaired, and
 * the version of the object selected as the authoritative one.
 */
struct obj_repair_t {
  pg_shard_t auth_shard;
  /// the object, as it appears in the scrub-map of the auth shard
  ScrubMap::object auth_object;
  /// the shards on which the object is either missing or inconsistent
  std::set<pg_shard_t> bad_shards;
};

using wrapped_err_t =
  std::variant<inconsistent_obj_wrapper, inconsistent_snapset_wrapper>;
using inconsistent_objs_t = std::vector<wrapped_err_t>;

/// omap-specific stats
struct omap_stat_t {
  int large_omap_objects{0};
  int64_t omap_bytes{0};
  int64_t omap_keys{0};
};

struct error_counters_t {
  int shallow_errors{0};
  int deep_errors{0};
};

// the PgScrubber services used by the backend
struct ScrubBeListener {
  virtual std::ostream& gen_prefix(std::ostream& out) const = 0;
  virtual CephContext* get_pg_cct() const = 0;
  virtual LoggerSinkSet& get_logger() const = 0;
  virtual bool is_primary() const = 0;
  virtual spg_t get_pgid() const = 0;
  virtual const OSDMapRef& get_osdmap() const = 0;
  virtual void add_to_stats(const object_stat_sum_t& stat) = 0;
  virtual void submit_digest_fixes(const digests_fixes_t& fixes) = 0;
  virtual ~ScrubBeListener() = default;
};

// As the main scrub-backend entry point - scrub_compare_maps() - must
// be able to return both a list of snap fixes and a list of inconsistent
// objects:
struct objs_fix_list_t {
  inconsistent_objs_t inconsistent_objs;
  std::vector<Scrub::snap_mapper_fix_t> snap_fix_list;
};

/**
 * The "vote keys" of a shard's version of an object: compact representations
 * of those attributes of the object that are compared across shards. All but
 * the omap digest are CRCs of the encoded attributes, computed once per
 * shard.
 * An unset key means that the item is either not there, or not relevant for
 * this shard.
 * (The data digest, which is also compared across shards, is kept
 * separately: see shard_eval_t::digest)
 */
struct shard_vote_keys_t {
  std::optional<uint32_t> oi_crc;      ///< the object-info attribute
  std::optional<uint32_t> ss_crc;      ///< the snap-set attribute (heads only)
  std::optional<uint32_t> hinfo_crc;   ///< the EC hash-info, if required
  /// the full set of the user xattrs (names and values)
  std::optional<uint32_t> attrs_crc;
  std::optional<uint32_t> omap_digest; ///< as computed by the shard
};

/**
 * The grading of the problems found in a shard's version of an object
 * (see ScrubBackend::grade_shard()).
 */
struct shard_grade_t {
  /// cannot be read, or has no decodable object-info: never to be used
  /// as an authoritative source
  bool hard_failed{false};

  /// the number of problems showing that this version of the object is
  /// not self-consistent
  int soft_findings{0};
};

/**
 * Our evaluation of the version of the object held by a specific shard.
 *
 * Created (by shard_sanity()) for each of the shards, before an
 * authoritative version of the object is selected. Conveys the usability
 * of that specific shard as an auth source.
 */
struct shard_eval_t {
  // note: 'not_found' differs from 'not_usable' in that 'not_found'
  // does not carry an error message to be cluster-logged.
  enum class usable_t : uint8_t { not_usable, not_found, usable, not_usable_no_err };

  // the ctor used when the shard should not be considered as auth
  explicit shard_eval_t(std::string err_msg)
      : possible_auth{usable_t::not_usable}
      , error_text{err_msg}
      , oi{}
      , auth_iter{}
      , digest{std::nullopt}
  {}

  // the object cannot be found on the shard
  explicit shard_eval_t()
      : possible_auth{usable_t::not_found}
      , error_text{}
      , oi{}
      , auth_iter{}
      , digest{std::nullopt}
  {}

  shard_eval_t(std::string err_msg, std::optional<uint32_t> data_digest)
      : possible_auth{usable_t::not_usable}
      , error_text{err_msg}
      , oi{}
      , auth_iter{}
      , digest{data_digest}
  {}

  // possible auth candidate
  shard_eval_t(const object_info_t& anoi,
                  shard_to_scrubmap_t::iterator it,
                  std::string err_msg,
                  std::optional<uint32_t> data_digest,
                  bool nonprimary_ec)
      : possible_auth{nonprimary_ec?usable_t::not_usable_no_err:usable_t::usable}
      , error_text{err_msg}
      , oi{anoi}
      , auth_iter{it}
      , digest{data_digest}
  {}


  pg_shard_t shard;
  /// the object, as listed in the scrub-map of this shard. Null if the
  /// object is not there.
  const ScrubMap::object* smap_obj{nullptr};
  usable_t possible_auth;
  std::string error_text;
  object_info_t oi;
  shard_to_scrubmap_t::iterator auth_iter;
  std::optional<uint32_t> digest;

  /// the "vote keys" of this shard's version of the object
  shard_vote_keys_t keys;

  /// the grading of the problems found in this version of the object
  shard_grade_t grade;

  /// the object is there, it can be read, and its object-info can be
  /// decoded. Note: 'false' for the non-primary shards of an EC pool.
  bool is_candidate() const
  {
    return !grade.hard_failed &&
           (possible_auth == usable_t::usable ||
            possible_auth == usable_t::not_usable);
  }

  /// no problem was detected in this shard's version of the object
  bool is_clean() const
  {
    return possible_auth == usable_t::usable && grade.soft_findings == 0;
  }
};

namespace Scrub {

/// how decisive was a vote held among the shards?
enum class vote_outcome_t {
  no_votes,   ///< none of the shards had a value for the item voted on
  unanimous,  ///< all the voting shards agree
  majority,   ///< the winning value was reported by more than half of them
  plurality,  ///< there is a single most common value, but not a majority
  tie         ///< more than one "most common" value
};

template <typename K>
struct vote_result_t {
  vote_outcome_t outcome{vote_outcome_t::no_votes};
  /// the most common value (one of those, in case of a tie)
  std::optional<K> value;
  /// the number of shards that reported 'value'
  size_t count{0};
  /// the number of shards that took part in the vote
  size_t voters{0};
};

/**
 * Find the mode (the most common value) of a specific item, among the
 * versions of the object held by the listed shards.
 *
 * @param shards  the shards taking part in the vote
 * @param key_of  for a shard_eval_t, returns a std::optional<K> holding that
 *                shard's value for the item. A shard for which nullopt is
 *                returned abstains.
 * HshT is the hash function to use for K. The default (std::identity) is
 * only suitable for integral keys.
 */
template <typename HshT = std::identity, typename KeyFn>
auto shards_vote(std::span<const shard_eval_t* const> shards, KeyFn&& key_of)
{
  using K =
      typename std::invoke_result_t<KeyFn, const shard_eval_t&>::value_type;
  vote_result_t<K> res;

  // (the ModeCollector cannot be reused: a new one for each vote)
  ModeCollector<pg_shard_t, K, HshT, 16> collector;
  for (const auto* srd : shards) {
    if (const auto k = key_of(*srd); k) {
      collector.insert(srd->shard, *k);
      ++res.voters;
    }
  }
  if (!res.voters) {
    return res;
  }

  const auto mode = collector.find_mode();
  res.value = mode.key;
  res.count = mode.count;
  switch (mode.tag) {
    case ModeFinder::mode_status_t::authorative_value:
      res.outcome = (res.count == res.voters) ? vote_outcome_t::unanimous
                                              : vote_outcome_t::majority;
      break;
    case ModeFinder::mode_status_t::mode_value:
      res.outcome = vote_outcome_t::plurality;
      break;
    case ModeFinder::mode_status_t::no_mode_value:
      res.outcome = vote_outcome_t::tie;
      break;
  }
  return res;
}

}  // namespace Scrub

namespace fmt {
// the format specifier {D} is used to request debug output
template <>
struct formatter<shard_eval_t> {
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx)
  {
    auto it = ctx.begin();
    if (it != ctx.end()) {
      debug_log = (*it++) == 'D';
    }
    return it;
  }
  template <typename FormatContext>
  auto format(shard_eval_t const& as_auth, FormatContext& ctx) const
  {
    if (debug_log) {
      // note: 'if' chain, as hard to consistently (on all compilers) avoid some
      // warnings for a switch plus multiple return paths
      if (as_auth.possible_auth == shard_eval_t::usable_t::not_usable) {
        return fmt::format_to(ctx.out(),
                              "{{shard-not-usable:{}}}",
                              as_auth.error_text);
      }
      if (as_auth.possible_auth == shard_eval_t::usable_t::not_found) {
        return fmt::format_to(ctx.out(), "{{shard-not-found}}");
      }
      if (as_auth.possible_auth == shard_eval_t::usable_t::not_usable_no_err) {
        return fmt::format_to(ctx.out(),
                              "{{shard-not-usable-no-err:{}}}",
                              as_auth.error_text);
      }
      return fmt::format_to(ctx.out(),
                            "{{shard-usable: soid:{} {{txt:{}}} }}",
                            as_auth.oi.soid,
                            as_auth.error_text);

    } else {
      return fmt::format_to(
        ctx.out(),
        "usable:{} soid:{} {{txt:{}}}",
        (as_auth.possible_auth == shard_eval_t::usable_t::usable) ? "yes"
                                                                     : "no",
        as_auth.oi.soid,
        as_auth.error_text);
    }
  }

  bool debug_log{false};
};
} // namespace fmt

struct auth_selection_t {
  shard_to_scrubmap_t::const_iterator auth;  ///< an iter into one of this_chunk->maps
  pg_shard_t auth_shard;               // set to auth->first
  object_info_t auth_oi;
  shard_info_map_t shard_map;
  bool is_auth_available{false};  ///< managed to select an auth' source?
  bool digest_match{true};        ///< do all (existing) digests match?
  /// set if no "clean" version of the object was found, and the selected
  /// version is only the least damaged one
  bool is_soft{false};
};

namespace fmt {

// note: some scrub tests are sensitive to the specific format of
// auth_selection_t listing in the logs
template <>
struct formatter<auth_selection_t> {
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx)
  {
    return ctx.begin();
  }

  template <typename FormatContext>
  auto format(auth_selection_t const& aus, FormatContext& ctx) const
  {
    return fmt::format_to(ctx.out(),
                          " {{AU-S: {}->{:x} OI({:x}:{}) {} dm:{}}} ",
                          aus.auth->first,
                          (uint64_t)(&aus.auth->second),
                          (uint64_t)(&aus.auth_oi),
                          aus.auth_oi,
                          aus.shard_map.size(),
                          aus.digest_match);
  }
};
} // namespace fmt


/**
 * The outcome of comparing the versions of the object held by the shards
 * to the version selected as the authoritative one
 * (see ScrubBackend::match_in_shards()).
 */
struct shards_comparison_t {
  /// the shards on which the object is missing
  std::set<pg_shard_t> missing;

  /// the shards for which shard-specific errors were noted
  std::set<pg_shard_t> inconsistent;

  /// shards for which a discrepancy (compared to the auth version) was
  /// found, but with no shard-specific error
  std::set<pg_shard_t> object_errors;

  /// the shards holding a version of the object that matches the
  /// selected authoritative one (and, thus, can be used as a source
  /// when repairing)
  std::list<pg_shard_t> auth_list;

  /// set if the data digest recorded in the object-info is to be fixed
  /// (all versions of the object agree on the data, but not with the
  /// recorded digest)
  bool fix_digest{false};
};

/**
 * the back-end data that is per-object
 */
struct object_scrub_data_t {
  /// the evaluations of the object's versions held by each of the shards.
  /// The Primary is listed first.
  std::vector<shard_eval_t> shards;

  /// the evaluation of a specific shard
  const shard_eval_t& eval_of(pg_shard_t shard) const
  {
    const auto it = std::find_if(
        shards.begin(), shards.end(),
        [shard](const shard_eval_t& e) { return e.shard == shard; });
    ceph_assert(it != shards.end());
    return *it;
  }

  /// the outcome of comparing the versions held by the shards to the
  /// selected one
  shards_comparison_t comparison;
};



/**
 * the back-end data that is per-chunk
 *
 * Created by the Scrubber after all replicas' maps have arrived.
 */
struct scrub_chunk_t {

  explicit scrub_chunk_t(pg_shard_t i_am);

  /// the working set of scrub maps: the received maps, plus
  /// Primary's own map.
  std::map<pg_shard_t, ScrubMap> received_maps;

  /// a collection of all objs mentioned in the maps
  std::set<hobject_t> all_chunk_objects;

  utime_t started{ceph_clock_now()};

  digests_fixes_t missing_digest;

  inconsistent_objs_t m_inconsistent_objs;

  /// shallow/deep error counters
  error_counters_t m_error_counts;

  /// only one 'large OMAP' warning per chunk
  bool m_large_omap_warning_issued{false};
};


/**
 * ScrubBackend wraps the data and operations required for the back-end part of
 * the scrubbing (i.e. for comparing the maps and fixing objects).
 *
 * Created anew upon each initiation of a scrub session.
 */
class ScrubBackend {
 public:
  // Primary constructor
  ScrubBackend(ScrubBeListener& scrubber,
               PgScrubBeListener& pg,
               pg_shard_t i_am,
               bool repair,
               scrub_level_t shallow_or_deep,
               const std::set<pg_shard_t>& acting);

  // Replica constructor: no primary map
  ScrubBackend(ScrubBeListener& scrubber,
               PgScrubBeListener& pg,
               pg_shard_t i_am,
               bool repair,
               scrub_level_t shallow_or_deep);

  friend class PgScrubber;
  friend class TestScrubBackend;

  /**
   * reset the per-chunk data structure (scrub_chunk_t).
   * Create an empty scrub-map for this shard, and place it
   * in the appropriate entry in 'received_maps'.
   *
   * @returns a pointer to the newly created ScrubMap.
   */
  void new_chunk();

  ScrubMap& get_primary_scrubmap();

  /**
   * sets Backend's m_repair flag (setting m_mode_desc to a corresponding
   * string)
   */
  void update_repair_status(bool should_repair);

  std::vector<Scrub::snap_mapper_fix_t> replica_clean_meta(
    ScrubMap& smap,
    bool max_reached,
    const hobject_t& start,
    Scrub::SnapMapReaderI& snaps_getter);

  /**
   * decode the arriving MOSDRepScrubMap message, placing the replica's
   * scrub-map into received_maps[from].
   *
   * @param from replica
   */
  void decode_received_map(pg_shard_t from, const MOSDRepScrubMap& msg);

  objs_fix_list_t scrub_compare_maps(bool max_reached,
				     Scrub::SnapMapReaderI& snaps_getter);

  int scrub_process_inconsistent();

  const omap_stat_t& this_scrub_omapstats() const { return m_omap_stats; }

  /**
   * the number of damaged objects, found so far in this scrub session,
   * that can be repaired: objects that are either missing or inconsistent
   * on at least one of the shards, and for which a good version to repair
   * from was selected.
   * Note: damaged objects for which no such version exists are not counted.
   */
  int repairable_objects_count() const { return m_to_repair.size(); }

  std::ostream& logger_prefix(std::ostream* _dout, const ScrubBackend* t);

 private:
  // set/constructed at the ctor():
  ScrubBeListener& m_scrubber;
  Scrub::PgScrubBeListener& m_pg;
  const pg_shard_t m_pg_whoami;
  bool m_repair;
  const scrub_level_t m_depth;
  const spg_t m_pg_id;
  std::vector<pg_shard_t> m_acting_but_me;  // primary only
  bool m_is_replicated{true};
  bool m_is_optimized_ec{false};
  std::string_view m_mode_desc;
  std::string m_formatted_id;
  const PGPool& m_pool;
  bool m_incomplete_clones_allowed{false};

  /// collecting some scrub-session-wide omap stats
  omap_stat_t m_omap_stats;

  /// Mapping: object with errors -> the shards to repair & the selected
  /// good peer
  std::map<hobject_t, obj_repair_t> m_to_repair;

  // shorthands:
  ConfigProxy& m_conf;
  LoggerSinkSet& clog;

  std::optional<scrub_chunk_t> this_chunk;

  /// Maps from objects with errors to the peers on which they are missing.
  /// Used for reporting only.
  HobjToShardSetMapping m_missing;

  /// the number of objects found to be inconsistent on at least one shard.
  /// Used for reporting only.
  int m_inconsistent_count{0};

  /// Cleaned std::map pending snap metadata scrub
  ScrubMap m_cleaned_meta_map{};

  /// a reference to the primary map
  const ScrubMap& my_map();

  /// shallow/deep error counters
  error_counters_t get_error_counts() const { return this_chunk->m_error_counts; }

  /**
   *  merge_to_authoritative_set() updates
   *   - this_chunk->maps[from] with the replicas' scrub-maps;
   *   - this_chunk->all_chunk_objects as a union of all the maps' objects;
   */
  void merge_to_authoritative_set();

  // note: used by both Primary & replicas
  static ScrubMap clean_meta_map(ScrubMap& cleaned, bool max_reached);

  /// might return error messages to be cluster-logged
  std::optional<std::string> compare_obj_in_maps(const hobject_t& ho);

  /**
   * add the OMAP stats for the handled object to the m_omap_stats info.
   * Also warn if the object has large omap keys or values.
   */
  void collect_omap_stats(
      const hobject_t& ho,
      const ScrubMap::object& auth_object);

  /// returns 'false' if no auth shard can be named
  bool for_empty_auth_list(
    shards_comparison_t& comparison,
    shard_to_scrubmap_t::const_iterator auth,
    const hobject_t& ho,
    std::stringstream& errstream);

  /// compares all shards to the selected version of the object
  shards_comparison_t match_in_shards(const hobject_t& ho,
                                      const object_scrub_data_t& obj,
                                      auth_selection_t& auth_sel,
                                      inconsistent_obj_wrapper& obj_result,
                                      std::stringstream& errstream);

  /// Deep-scrub CRC of each EC shard, one map per zone, keyed by relative
  /// shard.
  std::vector<shard_id_map<bufferlist>> collect_ec_zone_digests(
      const hobject_t& ho,
      const auth_selection_t& auth_sel);

  /// Copies of a relative shard whose CRC differs from the copy in the first
  /// zone whose stripe decodes consistently, mapped to that copy's absolute
  /// shard. zone_digests gets that copy's CRC in their place. Without
  /// crc_decode no stripe is checked, so the CRC that most zones hold wins.
  std::map<shard_id_t, shard_id_t> find_corrupt_zone_copies(
      const hobject_t& ho,
      const auth_selection_t& auth_sel,
      std::vector<shard_id_map<bufferlist>>& zone_digests,
      bool crc_decode);

  /// Data shards whose CRC does not decode from the rest of one zone's
  /// stripe, or nullopt if it cannot be decoded. Unseeds the digests.
  std::optional<std::set<shard_id_t>> ec_stripe_mismatches(
      const hobject_t& ho,
      const auth_selection_t& auth_sel,
      shard_id_map<bufferlist>& digests);

  /// Coding CRC check of one zone's stripe; digests are keyed by relative
  /// shard.
  void check_ec_stripe_digests(const hobject_t& ho,
                               const auth_selection_t& auth_sel,
                               int zone,
                               shard_id_map<bufferlist>& digests,
                               inconsistent_obj_wrapper& obj_result,
                               std::stringstream& errstream);

  // returns: true if a discrepancy was found
  bool compare_obj_details(const shard_eval_t& auth_eval,
                           const shard_eval_t& cand_eval,
                           shard_info_wrapper& shard_result,
                           inconsistent_obj_wrapper& obj_result,
                           std::stringstream& errorstream,
                           bool has_snapset);

  void repair_object(
      const hobject_t& soid,
      pg_shard_t ok_shard,
      const ScrubMap::object& ok_object_smap,
      const std::set<pg_shard_t>& bad_peers);

  /**
   * Evaluating a specific shard's version of the object, mainly as a
   * possible auth candidate.
   * @param ho        the hobject for which we are looking for an auth source
   * @param srd       the candidate shard
   * @param shard_map [out] a collection of shard_info-s per shard.
   * shard_sanity() might set error flags in the relevant (this shard's)
   * entry.
   */
  shard_eval_t shard_sanity(const hobject_t& ho,
                            const pg_shard_t& srd,
                            shard_info_map_t& shard_map);

  /// grade the problems found in a shard's version of the object
  shard_grade_t grade_shard(
      const shard_info_wrapper& shard_info,
      const ScrubMap::object& smap_obj,
      const object_info_t& oi) const;

  /// compute the "vote keys" of a shard's version of the object
  shard_vote_keys_t compute_vote_keys(
      const hobject_t& ho,
      pg_shard_t shard,
      const ScrubMap::object& smap_obj);

  /// the checks performed by shard_sanity()
  shard_eval_t shard_self_check(const hobject_t& ho,
                                const pg_shard_t& srd,
                                shard_info_map_t& shard_map);

  /// evaluate all shards (see shard_sanity()). The Primary is listed first.
  std::vector<shard_eval_t> evaluate_shards(const hobject_t& ho,
                                            shard_info_map_t& shard_map);

  /// the errors noted when the shards were evaluated, as text to be
  /// cluster-logged
  std::string shards_sanity_errors(
      const hobject_t& ho,
      const std::vector<shard_eval_t>& shards) const;

  /// selects the authoritative version of the object, out of the
  /// (already evaluated) versions held by the shards
  auth_selection_t select_auth_object(
      const hobject_t& ho,
      const std::vector<shard_eval_t>& shards,
      shard_info_map_t&& shard_map);

  enum class digest_fixing_t { no, if_aged, force };

  /*
   *  an aux used by inconsistents() to determine whether to fix the digest
   */
  [[nodiscard]] digest_fixing_t should_fix_digest(
    const hobject_t& ho,
    const ScrubMap::object& auth_object,
    const object_info_t& auth_oi,
    bool repair_flag,
    std::stringstream& errstream);

  void inconsistents(const hobject_t& ho,
                     const object_scrub_data_t& obj,
                     pg_shard_t auth_shard,
                     const ScrubMap::object& auth_object,
                     object_info_t& auth_oi,  // consider moving to object
                     std::stringstream& errstream);

  int process_clones_to(const std::optional<hobject_t>& head,
                        const std::optional<SnapSet>& snapset,
                        std::optional<snapid_t> target,
                        std::vector<snapid_t>::reverse_iterator* curclone,
                        inconsistent_snapset_wrapper& e);

  /**
   * Validate consistency of the object info and snap sets.
   */
  void scrub_snapshot_metadata(ScrubMap& map, const pg_shard_t &srd);

  /**
   * handle one object of the chunk: compare its versions in the scrub
   * maps collected from the acting set. Errors are cluster-logged.
   */
  void scrub_object(const hobject_t& ho);

  /**
   * called for a damaged object: note the shards on which the object
   * should be repaired, and the peer selected as the authoritative
   * source for that object. Updates:
   *   - m_to_repair;
   *   - m_cleaned_meta_map: now holding the object's version from
   *     the selected shard.
   */
  void note_object_to_repair(
      const hobject_t& ho,
      pg_shard_t auth_peer,
      std::set<pg_shard_t>&& bad_shards);

  void log_missing(int missing,
                   const std::optional<hobject_t>& head,
                   const char* logged_func_name);

  /**
   * returns a list of snaps "fix orders"
   */
  std::vector<Scrub::snap_mapper_fix_t> scan_snaps(
    ScrubMap& smap,
    Scrub::SnapMapReaderI& snaps_getter);

  /**
   * an aux used by scan_snaps(), possibly returning a fix-order
   * for a specific hobject.
   */
  std::optional<Scrub::snap_mapper_fix_t> scan_object_snaps(
    const hobject_t& hoid,
    const SnapSet& snapset,
    Scrub::SnapMapReaderI& snaps_getter);

  // accessing the PG backend for this translation service
  uint64_t logical_to_ondisk_size(uint64_t logical_size,
                                 shard_id_t shard_id,
                                 bool object_is_legacy_ec = false,
                                 uint64_t expected_size = 0) const;
  std::string extract_crcs_from_map(const shard_id_map<bufferlist>& map);
  std::string extract_crc_from_bufferlist(const bufferlist& crc_buffer);
  char retrieve_byte(uint32_t value, uint32_t index) {
    return value >> (8 * index) & 0xFF;
  }
};

namespace fmt {

template <>
struct formatter<data_omap_digests_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const data_omap_digests_t& dg, FormatContext& ctx) const
  {
    // can't use value_or() due to different output types
    if (std::get<0>(dg).has_value()) {
      fmt::format_to(ctx.out(), "[{:#x}/", std::get<0>(dg).value());
    } else {
      fmt::format_to(ctx.out(), "[---/");
    }
    if (std::get<1>(dg).has_value()) {
      return fmt::format_to(ctx.out(), "{:#x}]", std::get<1>(dg).value());
    } else {
      return fmt::format_to(ctx.out(), "---]");
    }
  }
};

template <>
struct formatter<std::pair<hobject_t, data_omap_digests_t>> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const std::pair<hobject_t, data_omap_digests_t>& x,
	      FormatContext& ctx) const
  {
    return fmt::format_to(ctx.out(),
			  "{{ {} - {} }}",
			  std::get<0>(x),
			  std::get<1>(x));
  }
};
} // namespace fmt
