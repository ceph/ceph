// -*- m_mode_desc:C++; tab-width:8; c-basic-offset:2; indent-tabs-m_mode_desc:t
// -*- vim: ts=2 sw=2 sts=2 expandtab

#include "./scrub_backend.h"

#include <algorithm>
#include <sstream>

#include <fmt/ranges.h>

#include "common/debug.h"

#include "include/utime_fmt.h"
#include "messages/MOSDRepScrubMap.h"
#include "osd/ECUtil.h"
#include "osd/ECUtilL.h"
#include "osd/OSD.h"
#include "osd/PG.h"
#include "osd/PrimaryLogPG.h"
#include "osd/osd_types_fmt.h"

#include "pg_scrubber.h"

using std::set;
using std::stringstream;
using std::vector;
using namespace Scrub;
using namespace std::chrono;
using namespace std::chrono_literals;
using namespace std::literals;

#define dout_context (m_scrubber.get_pg_cct())
#define dout_subsys ceph_subsys_osd
#undef dout_prefix

#define dout_prefix ScrubBackend::logger_prefix(_dout, this)

std::ostream& ScrubBackend::logger_prefix(std::ostream* out,
                                          const ScrubBackend* t)
{
  return t->m_scrubber.gen_prefix(*out) << " b.e.: ";
}


// ////////////////////  scrub_chunk_t  ///////////////////////////////////// //

scrub_chunk_t::scrub_chunk_t(pg_shard_t i_am)
{
  received_maps[i_am] = ScrubMap{};
}

// ////////////////////////////////////////////////////////////////////////// //

// for a Primary
ScrubBackend::ScrubBackend(ScrubBeListener& scrubber,
                           PgScrubBeListener& pg,
                           pg_shard_t i_am,
                           bool repair,
                           scrub_level_t shallow_or_deep,
                           const std::set<pg_shard_t>& acting)
    : m_scrubber{scrubber}
    , m_pg{pg}
    , m_pg_whoami{i_am}
    , m_repair{repair}
    , m_depth{shallow_or_deep}
    , m_pg_id{scrubber.get_pgid()}
    , m_pool{m_pg.get_pgpool()}
    , m_incomplete_clones_allowed{m_pool.info.allow_incomplete_clones()}
    , m_conf{m_scrubber.get_pg_cct()->_conf}
    , clog{m_scrubber.get_logger()}
{
  m_formatted_id = m_pg_id.calc_name_sring();

  m_acting_but_me.reserve(acting.size());
  std::copy_if(acting.begin(),
               acting.end(),
               std::back_inserter(m_acting_but_me),
               [i_am](const pg_shard_t& shard) { return shard != i_am; });

  m_is_replicated = m_pool.info.is_replicated();
  m_is_optimized_ec = m_pool.info.allows_ecoptimizations();

  m_mode_desc =
    (m_repair ? "repair"sv
              : (m_depth == scrub_level_t::deep ? "deep-scrub"sv : "scrub"sv));

  // If the pool is a migration target then tolerate incomplete clones as
  // scrubbing and migration can happen at the same time and scrubbing may
  // detect clones that haven't been migrated yet
  if (m_pool.info.is_migration_target()) {
    m_incomplete_clones_allowed = true;
  }
}

// for a Replica
ScrubBackend::ScrubBackend(ScrubBeListener& scrubber,
                           PgScrubBeListener& pg,
                           pg_shard_t i_am,
                           bool repair,
                           scrub_level_t shallow_or_deep)
    : m_scrubber{scrubber}
    , m_pg{pg}
    , m_pg_whoami{i_am}
    , m_repair{repair}
    , m_depth{shallow_or_deep}
    , m_pg_id{scrubber.get_pgid()}
    , m_pool{m_pg.get_pgpool()}
    , m_conf{m_scrubber.get_pg_cct()->_conf}
    , clog{m_scrubber.get_logger()}
{
  m_formatted_id = m_pg_id.calc_name_sring();
  m_is_replicated = m_pool.info.is_replicated();
  m_is_optimized_ec = m_pool.info.allows_ecoptimizations();
  m_mode_desc =
    (m_repair ? "repair"sv
              : (m_depth == scrub_level_t::deep ? "deep-scrub"sv : "scrub"sv));
}

std::string ScrubBackend::extract_crcs_from_map(
    const shard_id_map<bufferlist>& map) {
  std::string crc_map_string;
  for (const auto& [srd, bl] : map) {
    crc_map_string +=
        fmt::format("[{}: 0x{}]", srd, extract_crc_from_bufferlist(bl));
  }
  return crc_map_string;
}

std::string ScrubBackend::extract_crc_from_bufferlist(
    const bufferlist& crc_buffer)
{
  // assuming the CRC is uint32_b, and that we have 8 bits per byte.
  // also assuming little-endian storage of the digest in the bufferlist
  return fmt::format(
      "{:02x}{:02x}{:02x}{:02x}", crc_buffer[3], crc_buffer[2], crc_buffer[1],
      crc_buffer[0]);
}

uint64_t ScrubBackend::logical_to_ondisk_size(uint64_t logical_size,
                                 shard_id_t shard_id,
                                 bool hinfo_present,
                                 uint64_t expected_size) const
{
  uint64_t ondisk_size = m_pg.logical_to_ondisk_size(logical_size, shard_id, false);

  if (!hinfo_present || ondisk_size == expected_size) {
    return ondisk_size;
  }

  // This object does not match the expected size, but hinfo is present. In this
  // case there are valid reasons for the shard to be *either* size when using
  // optimised EC. The following function checks the expected size from legacy
  // EC.
  uint64_t legacy_ondisk_size = m_pg.logical_to_ondisk_size(logical_size, shard_id, true);
  if (expected_size == legacy_ondisk_size) {
    return legacy_ondisk_size;
  }

  // If this return is reached, then the size is corrupt and what we return
  // here is relevant to the error message only.  Return the non-legacy value
  // as it might be more useful in debug.
  return ondisk_size;
}

void ScrubBackend::update_repair_status(bool should_repair)
{
  dout(15) << __func__
           << ": repair state set to :" << (should_repair ? "true" : "false")
           << dendl;
  m_repair = should_repair;
  m_mode_desc =
    (m_repair ? "repair"sv
              : (m_depth == scrub_level_t::deep ? "deep-scrub"sv : "scrub"sv));
}

void ScrubBackend::new_chunk()
{
  dout(15) << __func__ << dendl;
  this_chunk.emplace(m_pg_whoami);
}

ScrubMap& ScrubBackend::get_primary_scrubmap()
{
  return this_chunk->received_maps[m_pg_whoami];
}

void ScrubBackend::merge_to_authoritative_set()
{
  dout(15) << __func__ << dendl;
  ceph_assert(m_scrubber.is_primary());
  ceph_assert(this_chunk->all_chunk_objects.empty() &&
              "the scrubber-backend should be empty");

  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 15>()) {
    for (const auto& rpl : m_acting_but_me) {
      dout(15) << fmt::format("{}: replica {} has {} items",
                              __func__,
                              rpl,
                              this_chunk->received_maps[rpl].objects.size())
               << dendl;
    }
  }

  // Construct the authoritative set of objects
  for (const auto& map : this_chunk->received_maps) {
    std::transform(map.second.objects.begin(),
                   map.second.objects.end(),
                   std::inserter(this_chunk->all_chunk_objects,
                                 this_chunk->all_chunk_objects.end()),
                   [](const auto& i) { return i.first; });
  }
}

const ScrubMap& ScrubBackend::my_map()
{
  return this_chunk->received_maps[m_pg_whoami];
}

void ScrubBackend::decode_received_map(pg_shard_t from,
                                       const MOSDRepScrubMap& msg)
{
  auto p = const_cast<bufferlist&>(msg.get_data()).cbegin();
  this_chunk->received_maps[from].decode(p, m_pool.id);

  dout(15) << __func__ << ": decoded map from : " << from
           << ": versions: " << this_chunk->received_maps[from].valid_through
           << " / " << msg.get_map_epoch() << dendl;
}


std::vector<snap_mapper_fix_t> ScrubBackend::replica_clean_meta(
  ScrubMap& repl_map,
  bool max_reached,
  const hobject_t& start,
  SnapMapReaderI& snaps_getter)
{
  dout(15) << __func__ << ": REPL META # " << m_cleaned_meta_map.objects.size()
           << " objects" << dendl;
  ceph_assert(!m_cleaned_meta_map.objects.size());
  m_cleaned_meta_map.clear_from(start);  // RRR how can this be required?
  m_cleaned_meta_map.insert(repl_map);
  auto for_meta_scrub = clean_meta_map(m_cleaned_meta_map, max_reached);
  return scan_snaps(for_meta_scrub, snaps_getter);
}


// /////////////////////////////////////////////////////////////////////////////
//
//  comparing the maps
//
// /////////////////////////////////////////////////////////////////////////////

objs_fix_list_t ScrubBackend::scrub_compare_maps(
  bool max_reached,
  SnapMapReaderI& snaps_getter)
{
  dout(10) << __func__ << " has maps, analyzing" << dendl;
  ceph_assert(m_scrubber.is_primary());

  // construct authoritative scrub map for type-specific scrubbing

  m_cleaned_meta_map.insert(my_map());
  merge_to_authoritative_set();

  dout(10) << fmt::format(
                  "{}: objects in chunk: {}", __func__,
                  this_chunk->all_chunk_objects.size())
           << dendl;

  // handle the chunk's objects, one by one.
  // Note: might cluster-log errors
  for (const auto& ho : this_chunk->all_chunk_objects) {
    scrub_object(ho);
  }

  auto for_meta_scrub = clean_meta_map(m_cleaned_meta_map, max_reached);

  // ok, do the pg-type specific scrubbing

  // (Validates consistency of the object info and snap sets)
  scrub_snapshot_metadata(for_meta_scrub, m_pg_whoami);

  return objs_fix_list_t{std::move(this_chunk->m_inconsistent_objs),
                         scan_snaps(for_meta_scrub, snaps_getter)};
}


void ScrubBackend::collect_omap_stats(
    const hobject_t& ho,
    const ScrubMap::object& obj_in_smap)
{
  m_omap_stats.omap_bytes += obj_in_smap.object_omap_bytes;
  m_omap_stats.omap_keys += obj_in_smap.object_omap_keys;

  if (obj_in_smap.large_omap_object_found) {
    m_omap_stats.large_omap_objects++;
    if (!this_chunk->m_large_omap_warning_issued) {
      this_chunk->m_large_omap_warning_issued = true;
      std::string erm = fmt::format(
	  "Large omap object found. Object: {} PG: {} Key count: {} Size "
	  "(bytes): {}\n",
	  ho, m_pg_id, obj_in_smap.large_omap_object_key_count,
	  obj_in_smap.large_omap_object_value_size);

      clog.do_log(CLOG_WARN, erm);
      dout(5) << __func__ << ": " << erm << dendl;
    }
  }
}


/*
 * Handling one object of the chunk.
 *
 * If the object is found to be damaged, note_object_to_repair() is called
 * (via compare_obj_in_maps()) to record the shards to repair, and the
 * selected authoritative peer.
 */
void ScrubBackend::scrub_object(const hobject_t& ho)
{
  if (m_acting_but_me.empty()) {
    // a sole OSD: nothing to compare, nothing to fix. Just count OMAP stats.
    const auto it = my_map().objects.find(ho);
    // all the chunk's objects should be there, in the map of the sole OSD
    ceph_assert(it != my_map().objects.end());
    collect_omap_stats(ho, it->second);
    return;
  }

  if (auto maybe_clust_err = compare_obj_in_maps(ho); maybe_clust_err) {
    clog.error() << *maybe_clust_err;
  }
}

/*
 * note_object_to_repair() updates:
 *
 *  - m_to_repair: adds an entry for this damaged object, naming the
 *    shards to repair and the selected authoritative version.
 *
 *  - m_cleaned_meta_map: replaces the [ho] entry with the relevant object
 *    in the scrub-map of that selected peer
 */
void ScrubBackend::note_object_to_repair(
    const hobject_t& ho,
    pg_shard_t auth_peer,
    std::set<pg_shard_t>&& bad_shards)
{
  const auto& auth_smap = this_chunk->received_maps.at(auth_peer);
  const auto obj_in_auth = auth_smap.objects.find(ho);
  ceph_assert(obj_in_auth != auth_smap.objects.end());

  m_to_repair.emplace(
      ho,
      obj_repair_t{auth_peer, obj_in_auth->second, std::move(bad_shards)});

  m_cleaned_meta_map.objects.erase(ho);
  m_cleaned_meta_map.objects.insert(*obj_in_auth);
}

int ScrubBackend::scrub_process_inconsistent()
{
  dout(20) << fmt::format(
                  "{}: {} (m_repair:{}) objects to repair #: {}", __func__,
                  m_mode_desc, m_repair, m_to_repair.size())
	   << dendl;

  ceph_assert(!m_to_repair.empty());
  // m_to_repair only holds objects with missing or inconsistent shards

  // some tests expect an error message that does not contain the __func__ and
  // PG:
  auto err_msg = fmt::format(
      "{} {} {} missing, {} inconsistent objects, {} unrecoverable objects",
      m_formatted_id, m_mode_desc, m_missing.size(), m_inconsistent_count,
      m_unrecoverable_count);

  dout(4) << err_msg << dendl;
  clog.error() << err_msg;

  ceph_assert(m_repair);
  int fixed_cnt{0};

  // the missing shards and the inconsistent ones are repaired the same
  // way: the object is marked as missing on all of them.
  for (const auto& [hobj, to_repair] : m_to_repair) {
    repair_object(
        hobj, to_repair.auth_shard, to_repair.auth_object,
        to_repair.bad_shards);
    fixed_cnt += to_repair.bad_shards.size();
  }
  return fixed_cnt;
}


void ScrubBackend::repair_object(
    const hobject_t& soid,
    pg_shard_t ok_peer,
    const ScrubMap::object& ok_object_smap,
    const set<pg_shard_t>& bad_peers)
{
  dout(10)
      << fmt::format(
	     "repair_object {} bad_peers osd.{{{}}}, peer used as auth: {}",
	     soid, bad_peers, ok_peer)
      << dendl;

  object_info_t oi;
  try {
    bufferlist bv;
    if (ok_object_smap.attrs.count(OI_ATTR)) {
      bv = ok_object_smap.attrs.find(OI_ATTR)->second;
    }
    auto bliter = bv.cbegin();
    decode(oi, bliter);
  } catch (...) {
    dout(0) << __func__
	    << ": Need version of replica, bad object_info_t: " << soid
	    << dendl;
    ceph_abort();
  }

  if (bad_peers.contains(m_pg_whoami)) {
    // We should only be scrubbing if the PG is clean.
    ceph_assert(!m_pg.is_waiting_for_unreadable_object());
    dout(10) << fmt::format("{}: note: primary marked as missing", __func__)
             << dendl;
  }

  m_pg.force_object_missing(ScrubberPasskey{}, bad_peers, soid, oi.version);
}


// /////////////////////////////////////////////////////////////////////////////
//
// components formerly of PGBackend::be_compare_scrubmaps()
//
// /////////////////////////////////////////////////////////////////////////////

using usable_t = shard_eval_t::usable_t;


std::vector<shard_eval_t> ScrubBackend::evaluate_shards(
    const hobject_t& ho)
{
  // The shards are listed with the Primary first (so that it will be the
  // auth-copy, all other things being equal)
  std::vector<shard_eval_t> shards;
  shards.reserve(this_chunk->received_maps.size());
  shards.push_back(shard_sanity(ho, m_pg_whoami));

  for (const auto& [srd, smap] : this_chunk->received_maps) {
    if (srd != m_pg_whoami) {
      shards.push_back(shard_sanity(ho, srd));
    }
  }
  return shards;
}

/*
 * The errors noted when the shards were evaluated (each on its own - see
 * shard_sanity()), as text to be cluster-logged. Empty if no error was
 * noted.
 */
std::string ScrubBackend::shards_sanity_errors(
    const hobject_t& ho,
    const std::vector<shard_eval_t>& shards) const
{
  stringstream errstream;
  for (const auto& shard_eval : shards) {
    if (shard_eval.possible_auth == shard_eval_t::usable_t::not_usable) {
      ceph_assert(shard_eval.error_text.length());
      errstream << m_pg_id.pgid << " shard " << shard_eval.shard << " soid "
                << ho << " : " << shard_eval.error_text << "\n";
    }
  }
  return errstream.str();
}

/*
 * Selecting the authoritative version of the object.
 *
 * Each of the shards was already evaluated on its own (see shard_sanity()).
 * The candidates are:
 * - the 'clean' shards: those that had no problem detected;
 * - only if there is no clean shard: the least-damaged of the shards that
 *   are readable, but are not self-consistent (the "soft-flagged" shards).
 *
 * We then go over the attributes of the object, one by one, by order of
 * importance (starting with the object version). For each one - we find
 * its mode, i.e. its most common value among the remaining candidates, and
 * drop the candidates that do not agree with it.
 * If there is no single most common value (always the case when only two
 * candidates remain, and they do not agree):
 * - for the object version: the newest of the tied versions is selected;
 * - for all other attributes: the version held by the Primary is selected,
 *   if the Primary is one of the tied candidates.
 */
selected_auth_t ScrubBackend::select_auth_object(
    const hobject_t& ho,
    const std::vector<shard_eval_t>& shards)
{
  selected_auth_t ret;

  // the candidates. Note that the Primary, if there, is the first one.
  std::vector<const shard_eval_t*> usable;
  for (const auto& shard_ret : shards) {
    if (shard_ret.is_clean()) {
      usable.push_back(&shard_ret);
    }
  }

  if (usable.empty()) {
    // no clean shard. Fall back to the least damaged of the shards that
    // can still be read and decoded.
    std::optional<int> least_findings;
    for (const auto& shard_ret : shards) {
      const int findings = shard_ret.grade.soft_findings;
      if (shard_ret.is_candidate() &&
          (!least_findings || findings < *least_findings)) {
        least_findings = findings;
      }
    }
    for (const auto& shard_ret : shards) {
      if (shard_ret.is_candidate() &&
          shard_ret.grade.soft_findings == *least_findings) {
        usable.push_back(&shard_ret);
      }
    }
    ret.is_soft = !usable.empty();
  }

  if (usable.empty()) {
    dout(10) << fmt::format("{}: {}: no usable shard", __func__, ho) << dendl;
    return ret;
  }

  // voting on one attribute. The candidates not holding the selected value
  // are removed from 'usable'.
  // 'hasher': the hash function to use for the key.
  const auto vote = [&](std::string_view item,
                        auto&& key_of,
                        auto hasher,
                        bool newest_wins_ties) {
    if (usable.size() < 2) {
      return;
    }
    const auto res = Scrub::shards_vote<decltype(hasher)>(
        std::span<const shard_eval_t* const>{usable}, key_of);
    if (res.outcome == Scrub::vote_outcome_t::no_votes ||
        res.outcome == Scrub::vote_outcome_t::unanimous) {
      return;
    }

    auto selected = *res.value;
    if (res.outcome == Scrub::vote_outcome_t::tie) {
      // more than one "most common" value. Go over the candidates holding
      // one of those (note: the Primary, if a candidate, is the first).
      bool is_first{true};
      for (const auto* cand : usable) {
        const auto k = key_of(*cand);
        if (!k) {
          continue;
        }
        const auto same_as_cand = std::count_if(
            usable.begin(), usable.end(),
            [&](const auto* s) { return key_of(*s) == k; });
        if (std::cmp_not_equal(same_as_cand, res.count)) {
          continue;
        }
        if (is_first || (newest_wins_ties && selected < *k)) {
          selected = *k;
          is_first = false;
        }
        if (!newest_wins_ties) {
          break;
        }
      }
    }

    const auto prev_size = usable.size();
    std::erase_if(usable, [&](const auto* s) {
      const auto k = key_of(*s);
      return k && *k != selected;
    });
    dout(10) << fmt::format(
                    "{}: {}: voting on {}: {} of {} votes for the leading "
                    "value{}. Candidates: {} -> {}",
                    __func__, ho, item, res.count, res.voters,
                    (res.outcome == Scrub::vote_outcome_t::tie ? " (a tie)" : ""),
                    prev_size, usable.size())
             << dendl;
  };

  vote(
      "object version"sv,
      [](const shard_eval_t& s) { return std::optional{s.oi.version}; },
      std::hash<eversion_t>{}, true);
  vote(
      "object info"sv, [](const shard_eval_t& s) { return s.keys.oi_crc; },
      std::identity{}, false);
  vote(
      "snapset"sv, [](const shard_eval_t& s) { return s.keys.ss_crc; },
      std::identity{}, false);
  if (m_is_replicated) {
    // (for EC pools, each shard holds different data)
    vote(
        "data digest"sv, [](const shard_eval_t& s) { return s.digest; },
        std::identity{}, false);
    vote(
        "omap digest"sv,
        [](const shard_eval_t& s) { return s.keys.omap_digest; },
        std::identity{}, false);
  }
  vote(
      "user attributes"sv,
      [](const shard_eval_t& s) { return s.keys.attrs_crc; },
      std::identity{}, false);
  vote(
      "hinfo"sv, [](const shard_eval_t& s) { return s.keys.hinfo_crc; },
      std::identity{}, false);

  // all remaining candidates agree on all compared attributes. Prefer
  // the Primary (which would be the first, if still there).
  ceph_assert(!usable.empty());
  const shard_eval_t& selected = *usable.front();

  ret.index = static_cast<size_t>(usable.front() - shards.data());

  // digest_match will only be true if all computed data digests are the same
  if (selected.digest) {
    for (const auto& shard_ret : shards) {
      if (shard_ret.digest && *shard_ret.digest != *selected.digest) {
        ret.digest_match = false;
        dout(10) << fmt::format(
                        "{}: digest_match = false, {} data_digest 0x{:x} != "
                        "data_digest 0x{:x}",
                        __func__, ho, *selected.digest, *shard_ret.digest)
                 << dendl;
        break;
      }
    }
  }

  dout(10) << fmt::format(
                  "{}: selecting osd {} for obj {} with oi {}{}", __func__,
                  selected.shard, ho, selected.oi,
                  (ret.is_soft ? " (not a clean version!)" : ""))
           << dendl;
  return ret;
}

using set_sinfo_err_t = void (shard_info_wrapper::*)();

inline static const char* sep(bool& prev_err)
{
  if (prev_err) {
    return ", ";
  } else {
    prev_err = true;
    return "";
  }
}

// retval: should we continue with the tests
static inline bool dup_error_cond(bool& prev_err,
                                  bool continue_on_err,
                                  bool pred,
                                  shard_info_wrapper& si,
                                  set_sinfo_err_t sete,
                                  std::string_view msg,
                                  stringstream& errstream)
{
  if (pred) {
    (si.*sete)();
    errstream << sep(prev_err) << msg;
    return continue_on_err;
  }
  return true;
}

/**
 * calls a shard_info_wrapper function, but only if the error predicate is
 * true.
 * Returns a copy of the error status.
 */
static inline bool test_error_cond(bool error_pred,
                                   shard_info_wrapper& si,
                                   set_sinfo_err_t sete)
{
  if (error_pred) {
    (si.*sete)();
  }
  return error_pred;
}

shard_eval_t ScrubBackend::shard_sanity(const hobject_t& obj,
                                        const pg_shard_t& srd)
{
  auto verdict = shard_self_check(obj, srd);
  verdict.shard = srd;
  if (verdict.possible_auth != shard_eval_t::usable_t::not_found) {
    verdict.smap_obj = &this_chunk->received_maps.at(srd).objects.at(obj);
    verdict.keys = compute_vote_keys(obj, srd, *verdict.smap_obj);
    verdict.grade = grade_shard(verdict.info, *verdict.smap_obj, verdict.oi);
  }
  dout(20) << fmt::format("{}: {} shard {}: {:D}", __func__, obj, srd, verdict)
           << dendl;
  return verdict;
}

/*
 * Grading the problems found in the shard's version of the object:
 *
 * - a shard that cannot be read, or one for which the object-info is
 *   either missing or cannot be decoded, is of no use as an authoritative
 *   source ('hard_failed');
 *
 * - other problems only show that the shard's version of the object is
 *   not self-consistent. These are counted ('soft_findings'). Such a shard
 *   might still be the best version of the object that we have.
 *   Apart from the errors noted by shard_self_check(), a (replicated)
 *   shard is not self-consistent if its data or omap digests do not match
 *   those recorded in its own object-info.
 */
shard_grade_t ScrubBackend::grade_shard(
    const shard_info_wrapper& shard_info,
    const ScrubMap::object& smap_obj,
    const object_info_t& oi) const
{
  shard_grade_t grade;
  grade.hard_failed =
      shard_info.has_read_error() || shard_info.has_stat_error() ||
      shard_info.has_ec_hash_error() || shard_info.has_ec_size_error() ||
      shard_info.has_info_missing() || shard_info.has_info_corrupted();
  if (grade.hard_failed) {
    return grade;
  }

  grade.soft_findings =
      shard_info.has_snapset_missing() + shard_info.has_snapset_corrupted() +
      shard_info.has_hinfo_missing() + shard_info.has_hinfo_corrupted() +
      shard_info.has_obj_size_info_mismatch();

  if (m_is_replicated) {
    if (smap_obj.digest_present && oi.is_data_digest() &&
        oi.data_digest != smap_obj.digest) {
      ++grade.soft_findings;
    }
    if (smap_obj.omap_digest_present && oi.is_omap_digest() &&
        oi.omap_digest != smap_obj.omap_digest) {
      ++grade.soft_findings;
    }
  }
  return grade;
}

/*
 * The "vote keys" are compact representations of the object's attributes
 * that are to be compared across shards. Computing them once per shard
 * means that there is no need to compare the attributes themselves, as
 * long as the shards agree on the keys.
 */
shard_vote_keys_t ScrubBackend::compute_vote_keys(
    const hobject_t& ho,
    pg_shard_t shard,
    const ScrubMap::object& smap_obj)
{
  shard_vote_keys_t keys;
  const auto crc_of = [](const bufferlist& bl) -> uint32_t {
    return bl.crc32c(-1);
  };

  if (const auto k = smap_obj.attrs.find(OI_ATTR); k != smap_obj.attrs.end()) {
    keys.oi_crc = crc_of(k->second);
  }

  if (m_pg.get_is_hinfo_required()) {
    if (const auto k =
            smap_obj.attrs.find(ECLegacy::ECUtilL::get_hinfo_key());
        k != smap_obj.attrs.end()) {
      keys.hinfo_crc = crc_of(k->second);
    }
  }

  if (smap_obj.omap_digest_present) {
    keys.omap_digest = smap_obj.omap_digest;
  }

  // the snap-set and the user attributes are not maintained on the
  // non-primary shards (of an EC pool)
  if (m_pg.get_is_nonprimary_shard(shard)) {
    return keys;
  }

  if (ho.has_snapset()) {
    if (const auto k = smap_obj.attrs.find(SS_ATTR);
        k != smap_obj.attrs.end()) {
      keys.ss_crc = crc_of(k->second);
    }
  }

  // all the user attributes (the attributes are ordered by name, thus
  // the result does not depend on the shard).
  // Both the name and the value are length-prefixed, so that no two
  // different sets of attributes are "flattened" into the same sequence
  // of bytes.
  uint32_t attrs_crc{static_cast<uint32_t>(-1)};
  for (const auto& [k, bl] : smap_obj.attrs) {
    if (k == OI_ATTR || k[0] != '_') {
      continue;
    }
    const ceph_le32 lens[2]{
        ceph_le32(static_cast<uint32_t>(k.size())),
        ceph_le32(static_cast<uint32_t>(bl.length()))};
    attrs_crc = ceph_crc32c(
        attrs_crc, reinterpret_cast<const unsigned char*>(lens), sizeof(lens));
    attrs_crc = ceph_crc32c(
        attrs_crc, reinterpret_cast<const unsigned char*>(k.data()), k.size());
    attrs_crc = bl.crc32c(attrs_crc);
  }
  keys.attrs_crc = attrs_crc;
  return keys;
}

shard_eval_t ScrubBackend::shard_self_check(const hobject_t& obj,
                                            const pg_shard_t& srd)
{
  const auto j = this_chunk->received_maps.find(srd);
  const auto& j_shard = j->first;
  const auto& j_smap = j->second;
  auto i = j_smap.objects.find(obj);
  if (i == j_smap.objects.end()) {
    return shard_eval_t{};
  }
  const auto& smap_obj = i->second;

  // the error flags noted for this shard's version of the object. These
  // are made part of the returned evaluation.
  shard_info_wrapper shard_info;
  const auto with_flags = [&shard_info](shard_eval_t&& eval) -> shard_eval_t {
    eval.info = shard_info;
    return std::move(eval);
  };

  if (j_shard == m_pg_whoami) {
    shard_info.primary = true;
  }

  stringstream errstream;  // for this shard

  bool err{false};
  dup_error_cond(err,
                 true,
                 smap_obj.read_error,
                 shard_info,
                 &shard_info_wrapper::set_read_error,
                 "candidate had a read error"sv,
                 errstream);
  dup_error_cond(err,
                 true,
                 smap_obj.ec_hash_mismatch,
                 shard_info,
                 &shard_info_wrapper::set_ec_hash_mismatch,
                 "candidate had an ec hash mismatch"sv,
                 errstream);
  dup_error_cond(err,
                 true,
                 smap_obj.ec_size_mismatch,
                 shard_info,
                 &shard_info_wrapper::set_ec_size_mismatch,
                 "candidate had an ec size mismatch"sv,
                 errstream);

  if (!dup_error_cond(err,
                      false,
                      smap_obj.stat_error,
                      shard_info,
                      &shard_info_wrapper::set_stat_error,
                      "candidate had a stat error"sv,
                      errstream)) {
    // With stat_error no further checking
    // We don't need to also see a missing_object_info_attr
    return with_flags(shard_eval_t{errstream.str()});
  }

  // We won't pick an auth copy if the snapset is missing or won't decode.
  ceph_assert(!obj.is_snapdir());

  if (obj.is_head() && !m_pg.get_is_nonprimary_shard(j_shard)) {
    auto k = smap_obj.attrs.find(SS_ATTR);
    if (dup_error_cond(err,
                       false,
                       (k == smap_obj.attrs.end()),
                       shard_info,
                       &shard_info_wrapper::set_snapset_missing,
                       "candidate had a missing snapset key"sv,
                       errstream)) {
      const bufferlist& ss_bl = k->second;
      SnapSet snapset;
      try {
        auto bliter = ss_bl.cbegin();
        decode(snapset, bliter);
      } catch (...) {
        // invalid snapset, probably corrupt
        dup_error_cond(err,
                       false,
                       true,
                       shard_info,
                       &shard_info_wrapper::set_snapset_corrupted,
                       "candidate had a corrupt snapset"sv,
                       errstream);
      }
    } else {
      // debug@dev only
      dout(30) << fmt::format(
                    "{} missing snap addr: {:p} shard_info: {:p} er: {:x}",
                    __func__,
                    (void*)&smap_obj,
                    (void*)&shard_info,
                    shard_info.errors)
               << dendl;
    }
  }

  if (m_pg.get_is_hinfo_required()) {
    auto k = smap_obj.attrs.find(ECLegacy::ECUtilL::get_hinfo_key());
    if (dup_error_cond(err,
                       false,
                       (k == smap_obj.attrs.end()),
                       shard_info,
                       &shard_info_wrapper::set_hinfo_missing,
                       "candidate had a missing hinfo key"sv,
                       errstream)) {
      const bufferlist& hk_bl = k->second;
      ECLegacy::ECUtilL::HashInfo hi;
      try {
        auto bliter = hk_bl.cbegin();
        decode(hi, bliter);
      } catch (...) {
        dup_error_cond(err,
                       false,
                       true,
                       shard_info,
                       &shard_info_wrapper::set_hinfo_corrupted,
                       "candidate had a corrupt hinfo"sv,
                       errstream);
      }
    }
  }

  object_info_t oi;

  {
    auto k = smap_obj.attrs.find(OI_ATTR);
    if (!dup_error_cond(err,
                        false,
                        (k == smap_obj.attrs.end()),
                        shard_info,
                        &shard_info_wrapper::set_info_missing,
                        "candidate had a missing info key"sv,
                        errstream)) {
      // no object info on object, probably corrupt
      return with_flags(shard_eval_t{errstream.str()});
    }

    try {
      auto bliter = k->second.cbegin();
      decode(oi, bliter);
    } catch (...) {
      // invalid object info, probably corrupt
      if (!dup_error_cond(err,
                          false,
                          true,
                          shard_info,
                          &shard_info_wrapper::set_info_corrupted,
                          "candidate had a corrupt info"sv,
                          errstream)) {
        return with_flags(shard_eval_t{errstream.str()});
      }
    }

    if (!dup_error_cond(err,
                        false,
                        (oi.soid != obj),
                        shard_info,
                        &shard_info_wrapper::set_info_corrupted,
                        "candidate info oid mismatch"sv,
                        errstream)) {
      return with_flags(shard_eval_t{errstream.str()});
    }
  }

  uint64_t ondisk_size = logical_to_ondisk_size(oi.size, srd.shard,
    smap_obj.attrs.contains(ECUtil::get_hinfo_key()),
    smap_obj.size);
  if (test_error_cond(smap_obj.size != ondisk_size, shard_info,
                      &shard_info_wrapper::set_obj_size_info_mismatch)) {

    errstream << sep(err) << "candidate size " << smap_obj.size << " info size "
              << ondisk_size << " mismatch";
  }

  std::optional<uint32_t> digest;
  if (smap_obj.digest_present) {
    digest = smap_obj.digest;
  }

  if (shard_info.errors) {
    ceph_assert(err);
    // note: the object-info was successfully decoded
    shard_eval_t with_errors{errstream.str(), digest};
    with_errors.oi = oi;
    with_errors.info = shard_info;
    return with_errors;
  }

  ceph_assert(!err);
  // note that the error text is made available to the caller, even
  // for a successful shard selection.
  // Non-primary shards cannot be used as authoritative, but this is not
  // considered a failure.
  return with_flags(shard_eval_t{
      oi, errstream.str(), digest, m_pg.get_is_nonprimary_shard(j_shard)});
}

std::optional<std::string> ScrubBackend::compare_obj_in_maps(
  const hobject_t& ho)
{
  // the data collected re this specific object
  object_scrub_data_t obj;

  // each of the shards is first evaluated on its own: is its version of
  // the object fit to serve as the authoritative one?
  obj.shards = evaluate_shards(ho);
  if (const auto sanity_errors = shards_sanity_errors(ho, obj.shards);
      !sanity_errors.empty()) {
    // the shard-specific errors noted when the shards were evaluated
    clog.error() << sanity_errors;
  }

  obj.selection = select_auth_object(ho, obj.shards);

  inconsistent_obj_wrapper object_error{ho};
  if (!obj.auth()) {
    // no auth selected
    object_error.set_version(0);
    // set_auth_missing() expects a map of the per-shard error flags,
    // holding entries for those shards that have the object
    shard_info_map_t shard_map;
    for (const auto& shard_eval : obj.shards) {
      if (shard_eval.smap_obj) {
        shard_map[shard_eval.shard] = shard_eval.info;
      }
    }
    object_error.set_auth_missing(ho,
                                  this_chunk->received_maps,
                                  shard_map,
                                  this_chunk->m_error_counts.shallow_errors,
                                  this_chunk->m_error_counts.deep_errors,
                                  m_pg_whoami);

    if (object_error.has_deep_errors()) {
      this_chunk->m_error_counts.deep_errors++;
    } else if (object_error.has_shallow_errors()) {
      this_chunk->m_error_counts.shallow_errors++;
    }

    this_chunk->m_inconsistent_objs.push_back(std::move(object_error));
    // a damaged object, with no version to repair from
    ++m_unrecoverable_count;
    return fmt::format("{} soid {} : failed to pick suitable object info\n",
                       m_scrubber.get_pgid().pgid,
                       ho);
  }

  stringstream errstream;
  // an auth source was selected
  const ScrubMap::object& auth_object = *obj.auth()->smap_obj;

  // collect some OMAP statistics based on the selected version of the object
  collect_omap_stats(ho, auth_object);

  object_error.set_version(obj.auth()->oi.user_version);
  obj.comparison = match_in_shards(ho, obj, object_error, errstream);

  if (for_empty_auth_list(
          obj.comparison, obj.auth()->shard, ho, errstream)) {

    // At this point auth_list is populated, so we add the object error
    // shards as inconsistent.
    inconsistents(ho, obj, errstream);
  } else {

    // both the auth & errs containers are empty: errors were found for
    // all the shards holding the object. No version to repair from.
    ++m_unrecoverable_count;
    errstream << m_pg_id << " soid " << ho << " : empty auth list\n";
  }

  if (object_error.has_deep_errors()) {
    this_chunk->m_error_counts.deep_errors++;
  } else if (object_error.has_shallow_errors()) {
    this_chunk->m_error_counts.shallow_errors++;
  }

  if (object_error.errors || object_error.union_shards.errors) {
    this_chunk->m_inconsistent_objs.push_back(std::move(object_error));
  }

  if (errstream.str().empty()) {
    return std::nullopt;
  } else {
    return errstream.str();
  }
}


/*
 * Making sure there is at least one entry in the object's auth list.
 * Returns 'false' if that is not possible, i.e. if both the auth list
 * and the 'object errors' set are empty.
 */
bool ScrubBackend::for_empty_auth_list(
    shards_comparison_t& comparison,
    pg_shard_t auth_shard,
    const hobject_t& ho,
    stringstream& errstream)
{
  if (comparison.auth_list.empty()) {
    if (comparison.object_errors.empty()) {
      errstream << m_pg_id << " soid " << ho
                << " : failed to pick suitable auth object\n";
      return false;
    }
    // Object errors exist and nothing in auth_list
    // Prefer the auth shard, otherwise take first from list.
    pg_shard_t shard;
    if (comparison.object_errors.count(auth_shard)) {
      shard = auth_shard;
    } else {
      shard = *(comparison.object_errors.begin());
    }

    comparison.auth_list.push_back(shard);
    comparison.object_errors.erase(shard);
  }

  return true;
}

/// \todo replace the errstream with a member of this_chunk. Better be a
///  fmt::buffer. Then - we can use it directly in should_fix_digest()
void ScrubBackend::inconsistents(const hobject_t& ho,
                                 const object_scrub_data_t& obj,
                                 stringstream& errstream)
{
  const shards_comparison_t& comparison = obj.comparison;

  // the version of the object selected as the authoritative one
  const pg_shard_t auth_shard = obj.auth()->shard;
  const ScrubMap::object& auth_object = *obj.auth()->smap_obj;
  const object_info_t& auth_oi = obj.auth()->oi;

  // the shards for which shard-specific errors were noted, and those
  // that just differ from the selected version, are all inconsistent
  std::set<pg_shard_t> inconsistent{comparison.inconsistent};
  inconsistent.insert(
      comparison.object_errors.begin(), comparison.object_errors.end());

  dout(15) << fmt::format(
                "{}: object errors #: {}  auth list #: {}  cur_missing #: {}  "
                "cur_incon #: {}",
                __func__,
                comparison.object_errors.size(),
                comparison.auth_list.size(),
                comparison.missing.size(),
                inconsistent.size())
           << dendl;


  if (!comparison.missing.empty()) {
    m_missing[ho] = comparison.missing;
  }
  if (!inconsistent.empty()) {
    ++m_inconsistent_count;
  }

  if (comparison.fix_digest) {

    ceph_assert(auth_object.digest_present);
    std::optional<uint32_t> data_digest{auth_object.digest};

    std::optional<uint32_t> omap_digest;
    if (auth_object.omap_digest_present) {
      omap_digest = auth_object.omap_digest;
    }
    this_chunk->missing_digest.push_back(
      make_pair(ho, make_pair(data_digest, omap_digest)));
  }

  if (!inconsistent.empty() ||
      !comparison.missing.empty()) {
    // the object is damaged. Note the shards to repair (whether missing
    // or inconsistent), and the peer to be used as the authoritative source
    // (the auth list is never empty here - see for_empty_auth_list())
    ceph_assert(!comparison.auth_list.empty());
    std::set<pg_shard_t> bad_shards{comparison.missing};
    bad_shards.insert(inconsistent.begin(), inconsistent.end());

    // The source is the shard that was selected as the authoritative one,
    // i.e. the same shard all others were compared against. The exception:
    // a selected shard for which errors were found. Such a shard is never
    // used as a source. In that case - one of the shards that were found to
    // be error-free is used.
    const bool auth_is_good =
        std::find(comparison.auth_list.begin(), comparison.auth_list.end(), auth_shard) !=
        comparison.auth_list.end();
    const pg_shard_t source = auth_is_good ? auth_shard : comparison.auth_list.back();
    dout(10) << fmt::format(
                    "{}: {}: to repair: {} source: {}{}", __func__, ho,
                    bad_shards, source,
                    (auth_is_good ? "" : " (not the selected auth)"))
             << dendl;
    note_object_to_repair(ho, source, std::move(bad_shards));

  } else if (!comparison.fix_digest && m_is_replicated) {

    auto is_to_fix =
      should_fix_digest(ho, auth_object, auth_oi, m_repair, errstream);

    switch (is_to_fix) {

      case digest_fixing_t::no:
        break;

      case digest_fixing_t::if_aged: {
        utime_t age = this_chunk->started - auth_oi.local_mtime;

        // \todo find out 'age_limit' only once
        const auto age_limit = m_conf->osd_deep_scrub_update_digest_min_age;

        if (age <= age_limit) {
          dout(20) << __func__ << ": missing digest but age (" << age
                   << ") < conf (" << age_limit << ") on " << ho << dendl;
          break;
        }
      }

        [[fallthrough]];

      case digest_fixing_t::force:

        std::optional<uint32_t> data_digest;
        if (auth_object.digest_present) {
          data_digest = auth_object.digest;
          dout(20) << __func__ << ": will update data digest on " << ho
                   << dendl;
        }

        std::optional<uint32_t> omap_digest;
        if (auth_object.omap_digest_present) {
          omap_digest = auth_object.omap_digest;
          dout(20) << __func__ << ": will update omap digest on " << ho
                   << dendl;
        }
        this_chunk->missing_digest.push_back(
          make_pair(ho, make_pair(data_digest, omap_digest)));
        break;
    }
  }
}

/// \todo consider changing to use format() and to return the strings
ScrubBackend::digest_fixing_t ScrubBackend::should_fix_digest(
  const hobject_t& ho,
  const ScrubMap::object& auth_object,
  const object_info_t& auth_oi,
  bool repair_flag,
  stringstream& errstream)
{
  digest_fixing_t update{digest_fixing_t::no};

  if (auth_object.digest_present && !auth_oi.is_data_digest()) {
    dout(15) << __func__ << " missing data digest on " << ho << dendl;
    update = digest_fixing_t::if_aged;
  }

  if (auth_object.omap_digest_present && !auth_oi.is_omap_digest()) {
    dout(15) << __func__ << " missing omap digest on " << ho << dendl;
    update = digest_fixing_t::if_aged;
  }

  // recorded digest != actual digest?
  if (auth_oi.is_data_digest() && auth_object.digest_present &&
      auth_oi.data_digest != auth_object.digest) {
    errstream << m_pg_id << " recorded data digest 0x" << std::hex
              << auth_oi.data_digest << " != on disk 0x" << auth_object.digest
              << std::dec << " on " << auth_oi.soid << "\n";
    if (repair_flag)
      update = digest_fixing_t::force;
  }

  if (auth_oi.is_omap_digest() && auth_object.omap_digest_present &&
      auth_oi.omap_digest != auth_object.omap_digest) {
    errstream << m_pg_id << " recorded omap digest 0x" << std::hex
              << auth_oi.omap_digest << " != on disk 0x"
              << auth_object.omap_digest << std::dec << " on " << auth_oi.soid
              << "\n";
    if (repair_flag)
      update = digest_fixing_t::force;
  }

  return update;
}

/*
 * Comparing the versions of the object held by all the shards to the
 * version selected as the authoritative one.
 *
 * The outcome - the returned shards_comparison_t - lists the shards on
 * which the object is missing, those that are inconsistent, and those
 * holding a good version of the object.
 * The error flags of each shard (those noted when the shard was evaluated,
 * and those found here) are added to 'obj_result', i.e. to what is reported
 * for the object.
 */
shards_comparison_t ScrubBackend::match_in_shards(
  const hobject_t& ho,
  const object_scrub_data_t& obj,
  inconsistent_obj_wrapper& obj_result,
  stringstream& errstream)
{
  shards_comparison_t ret;
  std::vector<shard_id_map<bufferlist>> zone_digests;
  std::map<shard_id_t, shard_id_t> corrupt_copies;
  // the copies of a shard in different zones are compared whatever the
  // plugin; checking a zone's stripe needs it to encode and decode CRCs
  const bool crc_decode =
    !m_is_replicated && m_pg.get_ec_supports_crc_encode_decode();
  if (!m_is_replicated && m_depth == scrub_level_t::deep &&
      (crc_decode || m_pool.info.get_num_zones() > 1)) {
    zone_digests = collect_ec_zone_digests(ho, *obj.auth());
    corrupt_copies =
      find_corrupt_zone_copies(ho, *obj.auth(), zone_digests, crc_decode);
  }

  for (const auto& [srd, smap] : this_chunk->received_maps) {

    // the error flags to be reported for this shard: starting with those
    // noted when the shard was evaluated
    shard_info_wrapper info = obj.eval_of(srd).info;

    if (srd == obj.auth()->shard) {
      info.selected_oi = true;
    }

    if (smap.objects.count(ho)) {

      // the scrub-map has our object
      info.set_object(smap.objects.at(ho));

      // Compare
      stringstream ss;
      const auto& auth_object = *obj.auth()->smap_obj;
      const bool discrep_found = compare_obj_details(
          *obj.auth(), obj.eval_of(srd),
          info, obj_result, ss, ho.has_snapset());

      if (auto c = corrupt_copies.find(srd.shard); c != corrupt_copies.end()) {
        obj_result.set_data_digest_mismatch();
        info.set_ec_hash_mismatch();
        errstream << fmt::format(
            "{} shard {} soid {} : data digest differs from shard {}\n",
            m_pg_id, srd, ho, c->second);
      }

      dout(20) << fmt::format(
		    "{}: {}{} <{}:{}> shards: {} {} {}", __func__,
		    (m_repair ? "repair " : ""),
		    (m_is_replicated ? "replicated " : ""), srd,
                    (srd == obj.auth()->shard ? "auth" : "-"),
                    obj.shards.size(),
                    (obj.selection.digest_match ? " digest_match " : " "),
                    (info.only_data_digest_mismatch_info()
		       ? "'info mismatch info'"
		       : ""))
	       << dendl;
      if (discrep_found) {
	dout(10) << fmt::format(
		      "{}: <{}> auth:{} ({}/{}) vs {} ({}/{}) {}", __func__, ho,
                      obj.auth()->shard, auth_object.omap_digest_present,
		      auth_object.omap_digest, srd,
		      smap.objects.at(ho).omap_digest_present ? true : false,
		      smap.objects.at(ho).omap_digest, ss.str())
		 << dendl;
      }

      // If all replicas match, but they don't match object_info we can
      // repair it by using missing_digest mechanism
      if (m_repair && m_is_replicated && (srd == obj.auth()->shard) &&
          obj.selection.digest_match &&
          info.only_data_digest_mismatch_info() &&
          auth_object.digest_present) {

        // How many copies of the object (i.e. shards reporting a data
        // digest) are there? If this is the only one - there is nothing to
        // corroborate its data. Updating the recorded digest based on this
        // single copy must be explicitly allowed.
        const auto copies_cnt = std::count_if(
            obj.shards.begin(), obj.shards.end(),
            [](const shard_eval_t& s) { return s.digest.has_value(); });
        const bool sole_copy = (copies_cnt < 2);

        if (!sole_copy ||
            m_conf.get_val<bool>("osd_scrub_repair_digest_from_single_copy")) {
          // Set in missing_digests
          ret.fix_digest = true;
          // Clear the error
          info.clear_data_digest_mismatch_info();
          errstream << m_pg_id << " soid " << ho
                    << " : repairing object info data_digest"
                    << (sole_copy ? " (based on the only available copy)" : "")
                    << "\n";
        } else {
          dout(10) << fmt::format(
                          "{}: {}: the only available copy does not match "
                          "the recorded data digest. Not repaired.",
                          __func__, ho)
                   << dendl;
        }
      }

      // Some errors might have already been set in select_auth_object()
      if (info.errors != 0) {

        ret.inconsistent.insert(srd);
        if (info.has_deep_errors()) {
          this_chunk->m_error_counts.deep_errors++;
        } else {
          this_chunk->m_error_counts.shallow_errors++;
        }

        if (discrep_found) {
          // Only true if compare_obj_details() found errors and put something
          // in ss
          errstream << m_pg_id << " shard " << srd << " soid " << ho << " : "
                    << ss.str() << "\n";
        }

      } else if (discrep_found) {

        // Track possible shards to use as authoritative, if needed

        // There are errors, without identifying the shard
        ret.object_errors.insert(srd);
        errstream << m_pg_id << " soid " << ho << " : " << ss.str() << "\n";

      } else if (!m_pg.get_is_nonprimary_shard(srd)) {

        // XXX: The auth shard might get here that we don't know
        // that it has the "correct" data.
        ret.auth_list.push_back(srd);
      }

    } else {

      ret.missing.insert(srd);
      info.set_missing();
      info.primary = (srd == m_pg_whoami);

      // Can't have any other errors if there is no information available
      this_chunk->m_error_counts.shallow_errors++;
      errstream << m_pg_id << " shard " << srd << " " << ho << " : missing\n";
    }
    obj_result.add_shard(srd, info);

    dout(20) << __func__ << ": (debug) soid " << ho << " : " << errstream.str()
             << dendl;
  }

  for (int zone = 0; crc_decode && std::cmp_less(zone, zone_digests.size());
       ++zone) {
    check_ec_stripe_digests(ho, *obj.auth(), zone, zone_digests[zone],
                            obj_result, errstream);
  }

  dout(15) << fmt::format("{}: auth_list: {} #: {}; obj-errs#: {}",
                          __func__,
                          ret.auth_list,
                          ret.auth_list.size(),
                          ret.object_errors.size())
           << dendl;
  return ret;
}

std::vector<shard_id_map<bufferlist>> ScrubBackend::collect_ec_zone_digests(
    const hobject_t& ho,
    const shard_eval_t& auth)
{
  const ECUtil::stripe_info_t sinfo = m_pg.get_ec_sinfo();
  std::vector<shard_id_map<bufferlist>> zone_digests(
      sinfo.get_num_zones(), shard_id_map<bufferlist>{sinfo.get_k_plus_m()});

  uint64_t auth_length =
      this_chunk->received_maps[auth.shard].objects.at(ho).size;

  for (const auto& [srd, smap] : this_chunk->received_maps) {
    if (!smap.objects.contains(ho)) {
      continue;
    }
    uint32_t digest = smap.objects.at(ho).digest;

    uint64_t shard_length = smap.objects.at(ho).size;

    ceph_assert(auth_length >= shard_length);
    int padding = auth_length - shard_length;
    if (padding != 0) {
      digest = ceph_crc32c_zeros(digest, padding);
    }

    constexpr std::size_t length = sizeof(digest);
    char crc_bytes[length];
    for (std::size_t i = 0; i < length; i++) {
      crc_bytes[i] = retrieve_byte(digest, i);
    }
    ceph::bufferptr b =
        ceph::buffer::create_page_aligned(sinfo.get_chunk_size());
    b.copy_in(0, length, crc_bytes);

    auto [rel_shard, zone] = sinfo.get_rel_shard_and_zone(srd.shard);
    zone_digests.at(zone)[rel_shard].append(b);
  }
  return zone_digests;
}

std::map<shard_id_t, shard_id_t> ScrubBackend::find_corrupt_zone_copies(
    const hobject_t& ho,
    const shard_eval_t& auth,
    std::vector<shard_id_map<bufferlist>>& zone_digests,
    bool crc_decode)
{
  std::map<shard_id_t, shard_id_t> corrupt;
  if (zone_digests.size() < 2) {
    return corrupt;
  }

  // ec_stripe_mismatches() unseeds the CRCs in place, so no two maps may
  // share a buffer.
  auto copy_of = [](const bufferlist& bl) {
    ceph::bufferptr b = ceph::buffer::create_page_aligned(bl.length());
    bl.begin().copy(bl.length(), b.c_str());
    bufferlist copy;
    copy.append(std::move(b));
    return copy;
  };

  std::vector<bool> consistent;
  for (const auto& digests : zone_digests) {
    if (!crc_decode) {
      consistent.push_back(false);
      continue;
    }
    shard_id_map<bufferlist> copy{digests.max_size()};
    for (const auto& [shard, bl] : digests) {
      copy[shard] = copy_of(bl);
    }
    auto mismatches = ec_stripe_mismatches(ho, auth, copy);
    consistent.push_back(mismatches && mismatches->empty());
  }

  auto same_crc = [](const bufferlist& a, const bufferlist& b) {
    return std::equal(a.begin(), std::next(a.begin(), sizeof(uint32_t)),
                      b.begin());
  };

  const ECUtil::stripe_info_t sinfo = m_pg.get_ec_sinfo();
  for (shard_id_t rel_shard : sinfo.get_all_shards()) {
    // Prefer a copy from a zone whose stripe decodes consistently, then the
    // CRC held by the most zones.
    auto rank = [&](int zone) {
      int holders = 0;
      for (const auto& digests : zone_digests) {
        if (digests.contains(rel_shard) &&
            same_crc(digests.at(rel_shard), zone_digests[zone].at(rel_shard))) {
          ++holders;
        }
      }
      return std::pair<bool, int>(consistent[zone], holders);
    };
    std::optional<int> ref;
    for (int zone = 0; std::cmp_less(zone, zone_digests.size()); ++zone) {
      if (zone_digests[zone].contains(rel_shard) &&
          (!ref || rank(zone) > rank(*ref))) {
        ref = zone;
      }
    }
    if (!ref) {
      continue;
    }
    const bufferlist& ref_bl = zone_digests[*ref].at(rel_shard);
    for (int zone = 0; std::cmp_less(zone, zone_digests.size()); ++zone) {
      if (zone == *ref || !zone_digests[zone].contains(rel_shard)) {
        continue;
      }
      bufferlist& bl = zone_digests[zone].at(rel_shard);
      if (!same_crc(bl, ref_bl)) {
        // a copy that ranks as well as the reference leaves nothing to say
        // which is good, so both are reported and repair rebuilds both
        if (rank(zone) == rank(*ref)) {
          corrupt.emplace(sinfo.get_abs_shard(rel_shard, *ref),
                          sinfo.get_abs_shard(rel_shard, zone));
        }
        corrupt.emplace(sinfo.get_abs_shard(rel_shard, zone),
                        sinfo.get_abs_shard(rel_shard, *ref));
        bl = copy_of(ref_bl);
      }
    }
  }
  return corrupt;
}

std::optional<std::set<shard_id_t>> ScrubBackend::ec_stripe_mismatches(
    const hobject_t& ho,
    const shard_eval_t& auth,
    shard_id_map<bufferlist>& digests)
{
  set<shard_id_t> incorrectly_decoded_shards;

  shard_id_set shards;
  digests.populate_bitset_set(shards);

  if (!m_pg.get_ec_sinfo().can_check_crcs(shards)) {
    dout(10) << fmt::format(
                    "{}: {} - Cannot check CRCs from available shards ({})",
                    __func__, ho, shards)
             << dendl;
    return std::nullopt;
  } else if (std::any_of(
                 digests.begin(), digests.end(),
                 [](const std::pair<const shard_id_t, ceph::bufferlist&>&
                        digest) { return digest.second.length() > 0; })) {
    // Unseed all buffers in chunks
    for (auto& [srd, bl] : digests) {
      uint32_t zero_data_crc = ceph_crc32c_zeros(
          -1, logical_to_ondisk_size(auth.oi.size,
                                     auth.shard.shard));

      for (uint32_t i = 0; i < sizeof(zero_data_crc); i++) {
        bl.c_str()[i] ^= retrieve_byte(zero_data_crc, i);
      }
    }

    // For each digest, we will remove it from our map and then redecode it
    // using the erasure coding plugin for this pool.
    // When we find it does not decode back correctly, we know we have found
    // a data consistency issue that should be reported.
    for (auto& [srd, bl] : digests) {
      if (m_pg.get_ec_sinfo().get_data_shards().contains(srd)) {
        bufferlist removed_shard = std::move(bl);
        digests.erase(srd);

        shard_id_map<bufferlist> decoded_map = m_pg.ec_decode_acting_set(
            digests, m_pg.get_ec_sinfo().get_chunk_size());

        if (!std::equal(removed_shard.begin(),
                        std::next(removed_shard.begin(), sizeof(int32_t)),
                        decoded_map[srd].begin())) {
          incorrectly_decoded_shards.insert(srd);

          dout(10) << fmt::format(
                          "{}: {}, shard {} - Decoding failed. Expected {}. "
                          "Got {}. All crcs after decoding: {}",
                          __func__, ho, srd,
                          extract_crc_from_bufferlist(removed_shard),
                          extract_crc_from_bufferlist(decoded_map[srd]),
                          extract_crcs_from_map(digests))
                   << dendl;
        }

        digests.insert(srd, std::move(removed_shard));
      }
    }
  }
  return incorrectly_decoded_shards;
}

void ScrubBackend::check_ec_stripe_digests(const hobject_t& ho,
                                           const shard_eval_t& auth,
                                           int zone,
                                           shard_id_map<bufferlist>& digests,
                                           inconsistent_obj_wrapper& obj_result,
                                           stringstream& errstream)
{
  const set<shard_id_t> incorrectly_decoded_shards =
      ec_stripe_mismatches(ho, auth, digests).value_or(set<shard_id_t>{});

  const size_t num_incorrectly_decoded_shards =
      incorrectly_decoded_shards.size();
  ceph_assert(num_incorrectly_decoded_shards <= m_pg.get_ec_sinfo().get_k());
  if (num_incorrectly_decoded_shards == 1) {
    obj_result.set_data_digest_mismatch();
    this_chunk->m_error_counts.deep_errors++;
    errstream << fmt::format("{} {}: data digest inconsistent on shard {}\n",
                             m_pg_id, ho,
                             m_pg.get_ec_sinfo().get_abs_shard(
                                 *incorrectly_decoded_shards.begin(), zone));
    dout(10) << fmt::format(
                    "{}: {} - data digests are inconsistent on shard {}: {}",
                    __func__, ho, *incorrectly_decoded_shards.begin(),
                    extract_crcs_from_map(digests))
             << dendl;
  } else if (num_incorrectly_decoded_shards > 0 &&
             num_incorrectly_decoded_shards < m_pg.get_ec_sinfo().get_k()) {
    for (shard_id_t incorrectly_decoded_shard : incorrectly_decoded_shards) {
      obj_result.set_data_digest_mismatch();
      this_chunk->m_error_counts.deep_errors++;
      errstream << fmt::format(
          "{} {}: data digest inconsistent on shard {}\n", m_pg_id, ho,
          m_pg.get_ec_sinfo().get_abs_shard(incorrectly_decoded_shard, zone));
    }
    dout(10) << fmt::format(
                    "{}: {} - data digests are inconsistent on shards {}: {}",
                    __func__, ho, incorrectly_decoded_shards,
                    extract_crcs_from_map(digests))
             << dendl;
  } else if (num_incorrectly_decoded_shards == m_pg.get_ec_sinfo().get_k()) {
    obj_result.set_data_digest_mismatch();
    this_chunk->m_error_counts.deep_errors++;
    errstream << fmt::format("{} {}: data digests are inconsistent\n",
                             m_pg_id, ho);
    dout(10) << fmt::format("{}: {} - data digests are inconsistent: {}",
                            __func__, ho, extract_crcs_from_map(digests))
             << dendl;
  }
}

// == PGBackend::be_compare_scrub_objects()
/*
 * Comparing a shard's version of the object to the version selected as the
 * authoritative one.
 *
 * Note that the object-info, the snap-set, the hinfo and the user
 * attributes are not compared directly. We compare their CRCs, which were
 * computed once per shard (see compute_vote_keys()). Only if the CRCs of the
 * sets of user attributes differ - the attributes are compared one by one,
 * in order to name the offending ones.
 */
bool ScrubBackend::compare_obj_details(const shard_eval_t& auth_eval,
                                       const shard_eval_t& cand_eval,
                                       shard_info_wrapper& shard_result,
                                       inconsistent_obj_wrapper& obj_result,
                                       stringstream& errstream,
                                       bool has_snapset)
{
  // both versions of the object are there
  ceph_assert(auth_eval.smap_obj && cand_eval.smap_obj);
  const pg_shard_t auth_shard = auth_eval.shard;
  const ScrubMap::object& auth = *auth_eval.smap_obj;
  const object_info_t& auth_oi = auth_eval.oi;
  const pg_shard_t shard = cand_eval.shard;
  const ScrubMap::object& candidate = *cand_eval.smap_obj;

  fmt::memory_buffer out;
  bool error{false};

  // ------------------------------------------------------------------------

  if (m_is_replicated && auth.digest_present && candidate.digest_present &&
      auth.digest != candidate.digest) {
    fmt::format_to(std::back_inserter(out),
                   "data_digest {:#x} != data_digest {:#x} from shard {}",
                   candidate.digest,
                   auth.digest,
                   auth_shard);
    error = true;
    obj_result.set_data_digest_mismatch();
  }

  if (m_is_replicated && auth.omap_digest_present &&
      candidate.omap_digest_present &&
      auth.omap_digest != candidate.omap_digest) {
    fmt::format_to(std::back_inserter(out),
                   "{}omap_digest {:#x} != omap_digest {:#x} from shard {}",
                   sep(error),
                   candidate.omap_digest,
                   auth.omap_digest,
                   auth_shard);
    obj_result.set_omap_digest_mismatch();
  }

  // for replicated:
  if (m_is_replicated) {
    if (auth_oi.is_data_digest() && candidate.digest_present &&
        auth_oi.data_digest != candidate.digest) {
      fmt::format_to(std::back_inserter(out),
                     "{}data_digest {:#x} != data_digest {:#x} from auth oi {}",
                     sep(error),
                     candidate.digest,
                     auth_oi.data_digest,
                     auth_oi);
      shard_result.set_data_digest_mismatch_info();
    }

    // for replicated:
    if (auth_oi.is_omap_digest() && candidate.omap_digest_present &&
        auth_oi.omap_digest != candidate.omap_digest) {
      fmt::format_to(std::back_inserter(out),
                     "{}omap_digest {:#x} != omap_digest {:#x} from auth oi {}",
                     sep(error),
                     candidate.omap_digest,
                     auth_oi.omap_digest,
                     auth_oi);
      shard_result.set_omap_digest_mismatch_info();
    }
  }

  // ------------------------------------------------------------------------

  if (candidate.stat_error) {
    if (error) {
      errstream << fmt::to_string(out);
    }
    return error;
  }

  // ------------------------------------------------------------------------

  if (!shard_result.has_info_missing() && !shard_result.has_info_corrupted()) {

    // (note: the candidate's object-info was already decoded - see
    // shard_self_check())
    const object_info_t& oi = cand_eval.oi;

    shard_id_t rel_shard = m_is_optimized_ec
                               ? m_pg.get_ec_sinfo().get_rel_shard(shard.shard)
                               : shard.shard;

    if (auth_oi.get_version_for_shard(rel_shard) == auth_oi.version) {
      // The expected version of the shard and the authoritative shard are the
      // same: the two (encoded) object-infos should be identical.
      if (cand_eval.keys.oi_crc != auth_eval.keys.oi_crc) {
        fmt::format_to(std::back_inserter(out),
                       "{}object info inconsistent auth_oi={} candidate_oi={}",
                       sep(error), auth_oi, oi);
        obj_result.set_object_info_inconsistency();
      }
    } else {
      // This means that this shard is expected to have an old copy of the OI,
      // so the comparison above will not work. The authoritative shard
      // contains the correct version number, so we check that matches.  We
      // also check the size, as that is the only other piece of data that the
      // nonprimary OIs require.
      if (oi.version != auth_oi.get_version_for_shard(rel_shard) ||
            oi.size != auth_oi.size) {
        fmt::format_to(std::back_inserter(out),
                       "{}object info version incorrect auth_oi={} candidate_oi={}",
                       sep(error), auth_oi, oi);
        obj_result.set_object_info_inconsistency();
      }
    }
  }

  if (has_snapset && !m_pg.get_is_nonprimary_shard(shard)) {
    if (!shard_result.has_snapset_missing() &&
        !shard_result.has_snapset_corrupted()) {

      // note: the selected version might be lacking a snapset, if no
      // "clean" version of the object was found
      ceph_assert(cand_eval.keys.ss_crc);
      if (cand_eval.keys.ss_crc != auth_eval.keys.ss_crc) {
        fmt::format_to(std::back_inserter(out),
		       "{}snapset inconsistent ",
		       sep(error));
        obj_result.set_snapset_inconsistency();
      }
    }
  }

  // ------------------------------------------------------------------------

  // Only EC can have hinfo
  // There the below if statement will only be entered true for EC objects
  if (m_pg.get_is_hinfo_required() && !m_pg.get_is_nonprimary_shard(shard)) {
    if (!shard_result.has_hinfo_missing() &&
        !shard_result.has_hinfo_corrupted()) {

      // (as with the snapset above: the selected version might not be a
      // "clean" one)
      ceph_assert(cand_eval.keys.hinfo_crc);
      if (cand_eval.keys.hinfo_crc != auth_eval.keys.hinfo_crc) {
        fmt::format_to(std::back_inserter(out),
		       "{}hinfo inconsistent ",
		       sep(error));
        obj_result.set_hinfo_inconsistency();
      }
    }
  }

  // ------------------------------------------------------------------------

  // sizes:
  uint64_t oi_size = logical_to_ondisk_size(auth_oi.size, shard.shard,
  candidate.attrs.contains(ECUtil::get_hinfo_key()),
  candidate.size);
  if (oi_size != candidate.size) {
    fmt::format_to(std::back_inserter(out),
                   "{}size {} != size {} from auth oi {}",
                   sep(error),
                   candidate.size,
                   oi_size,
                   auth_oi);
    shard_result.set_size_mismatch_info();
  }

  // In optimized EC, the different shards are of different sizes, so this test
  // does not work.  All sizes should have been checked above.
  if (!m_pg.get_is_ec_optimized() && auth.size != candidate.size) {
    fmt::format_to(std::back_inserter(out),
                   "{}size {} != size {} from shard {}",
                   sep(error),
                   candidate.size,
                   auth.size,
                   auth_shard);
    obj_result.set_size_mismatch();
  }

  // If the replica is too large and we didn't already count it for this object

  if (candidate.size > m_conf->osd_max_object_size &&
      !obj_result.has_size_too_large()) {

    fmt::format_to(std::back_inserter(out),
                   "{}size {} > {} is too large",
                   sep(error),
                   candidate.size,
                   m_conf->osd_max_object_size);
    obj_result.set_size_too_large();
  }

  // ------------------------------------------------------------------------

  // comparing the attributes:
  // Other than OI, Only potential primaries have the attribues.
  // The attributes are only compared one by one if the two sets are known
  // to differ.

  if (!m_pg.get_is_nonprimary_shard(shard) &&
      cand_eval.keys.attrs_crc != auth_eval.keys.attrs_crc) {
    for (const auto& [k, v] : auth.attrs) {
      if (k == OI_ATTR || k[0] != '_') {
        // We check system keys separately
        continue;
      }

      auto cand = candidate.attrs.find(k);
      if (cand == candidate.attrs.end()) {
        fmt::format_to(std::back_inserter(out),
                       "{}attr name mismatch '{}'",
                       sep(error),
                       k);
        obj_result.set_attr_name_mismatch();
      } else if (!cand->second.contents_equal(v)) {
        fmt::format_to(std::back_inserter(out),
                       "{}attr value mismatch '{}'",
                       sep(error),
                       k);
        obj_result.set_attr_value_mismatch();
      }
    }

    for (const auto& [k, v] : candidate.attrs) {
      if (k == OI_ATTR || k[0] != '_') {
        // We check system keys separately
        continue;
      }

      auto in_auth = auth.attrs.find(k);
      if (in_auth == auth.attrs.end()) {
        fmt::format_to(std::back_inserter(out),
		       "{}attr name mismatch '{}'",
		       sep(error),
		       k);
        obj_result.set_attr_name_mismatch();
      }
    }
  }

  if (error) {
    errstream << fmt::to_string(out);
  }
  return error;
}

static inline bool doing_clones(
  const std::optional<SnapSet>& snapset,
  const vector<snapid_t>::reverse_iterator& curclone)
{
  return snapset && curclone != snapset->clones.rend();
}

// /////////////////////////////////////////////////////////////////////////////
//
// final checking & fixing - scrub_snapshot_metadata()
//
// /////////////////////////////////////////////////////////////////////////////

/*
 * Validate consistency of the object info and snap sets.
 *
 * We are sort of comparing 2 lists. The main loop is on objmap.objects. But
 * the comparison of the objects is against multiple snapset.clones. There are
 * multiple clone lists and in between lists we expect head.
 *
 * Example
 *
 * objects              expected
 * =======              =======
 * obj1 snap 1          head, unexpected obj1 snap 1
 * obj2 head            head, match
 *              [SnapSet clones 6 4 2 1]
 * obj2 snap 7          obj2 snap 6, unexpected obj2 snap 7
 * obj2 snap 6          obj2 snap 6, match
 * obj2 snap 4          obj2 snap 4, match
 * obj3 head            obj2 snap 2 (expected), obj2 snap 1 (expected), match
 *              [Snapset clones 3 1]
 * obj3 snap 3          obj3 snap 3 match
 * obj3 snap 1          obj3 snap 1 match
 * obj4 head            head, match
 *              [Snapset clones 4]
 * EOL                  obj4 snap 4, (expected)
 */
void ScrubBackend::scrub_snapshot_metadata(ScrubMap& map, const pg_shard_t &srd)
{
  dout(10) << __func__ << " num stat obj "
	   << m_pg.get_pg_info(ScrubberPasskey{}).stats.stats.sum.num_objects
	   << dendl;

  std::optional<snapid_t> all_clones;  // Unspecified snapid_t or std::nullopt

  // traverse in reverse order.
  std::optional<hobject_t> head;
  std::optional<SnapSet> snapset;  // If initialized so will head (above)
  vector<snapid_t>::reverse_iterator
    curclone;  // Defined only if snapset initialized
  int missing = 0;
  inconsistent_snapset_wrapper soid_error, head_error;
  int soid_error_count = 0;

  for (auto p = map.objects.rbegin(); p != map.objects.rend(); ++p) {

    const hobject_t& soid = p->first;
    ceph_assert(!soid.is_snapdir());
    soid_error = inconsistent_snapset_wrapper{soid};
    object_stat_sum_t stat;

    stat.num_objects++;

    if (soid.nspace == m_conf->osd_hit_set_namespace)
      stat.num_objects_hit_set_archive++;

    if (soid.is_snap()) {
      // it's a clone
      stat.num_object_clones++;
    }

    // basic checks.
    std::optional<object_info_t> oi;
    if (!p->second.attrs.count(OI_ATTR)) {
      oi = std::nullopt;
      clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                    << " : no '" << OI_ATTR << "' attr";
      this_chunk->m_error_counts.shallow_errors++;
      soid_error.set_info_missing();
    } else {
      try {
        oi = object_info_t(std::as_const(p->second.attrs[OI_ATTR]));
      } catch (ceph::buffer::error& e) {
        oi = std::nullopt;
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : can't decode '" << OI_ATTR << "' attr "
                      << e.what();
        this_chunk->m_error_counts.shallow_errors++;
        soid_error.set_info_corrupted();
        soid_error.set_info_missing();  // Not available too
      }
    }

    if (oi) {
      bool has_hinfo = p->second.attrs.contains(
        ECLegacy::ECUtilL::get_hinfo_key());
      if (logical_to_ondisk_size(oi->size, srd.shard, has_hinfo, p->second.size)
          != p->second.size) {
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : on disk size (" << p->second.size
                      << ") does not match object info size (" << oi->size
                      << ") adjusted for ondisk to ("
                      << logical_to_ondisk_size(oi->size, srd.shard,
                                                has_hinfo, p->second.size)
                      << ")";
        soid_error.set_size_mismatch();
        this_chunk->m_error_counts.shallow_errors++;
      }

      dout(20) << m_mode_desc << "  " << soid << " " << *oi << dendl;

      // A clone num_bytes will be added later when we have snapset
      if (!soid.is_snap()) {
        stat.num_bytes += oi->size;
      }
      if (soid.nspace == m_conf->osd_hit_set_namespace)
        stat.num_bytes_hit_set_archive += oi->size;

      if (oi->is_dirty())
        ++stat.num_objects_dirty;
      if (oi->is_whiteout())
        ++stat.num_whiteouts;
      if (oi->is_omap())
        ++stat.num_objects_omap;
      if (oi->is_cache_pinned())
        ++stat.num_objects_pinned;
      if (oi->has_manifest())
        ++stat.num_objects_manifest;
    }

    // Check for any problems while processing clones
    if (doing_clones(snapset, curclone)) {
      std::optional<snapid_t> target;
      // Expecting an object with snap for current head
      if (soid.has_snapset() || soid.get_head() != head->get_head()) {

        dout(10) << __func__ << " " << m_mode_desc << " " << m_pg_id
                 << " new object " << soid << " while processing " << *head
                 << dendl;

        target = all_clones;
      } else {
        ceph_assert(soid.is_snap());
        target = soid.snap;
      }

      // Log any clones we were expecting to be there up to target
      // This will set missing, but will be a no-op if snap.soid == *curclone.
      missing +=
        process_clones_to(head, snapset, target, &curclone, head_error);
    }

    bool expected;
    // Check doing_clones() again in case we ran process_clones_to()
    if (doing_clones(snapset, curclone)) {
      // A head would have processed all clones above
      // or all greater than *curclone.
      ceph_assert(soid.is_snap() && *curclone <= soid.snap);

      // After processing above clone snap should match the expected curclone
      expected = (*curclone == soid.snap);
    } else {
      // If we aren't doing clones any longer, then expecting head
      expected = soid.has_snapset();
    }
    if (!expected) {
      // If we couldn't read the head's snapset, just ignore clones
      if (head && !snapset) {
	clog.error() << m_mode_desc << " " << m_pg_id
		     << " " << soid
		     << " : clone ignored due to missing snapset";
      } else {
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : is an unexpected clone";
      }
      this_chunk->m_error_counts.shallow_errors++;
      soid_error.set_headless();
      this_chunk->m_inconsistent_objs.push_back(std::move(soid_error));
      ++soid_error_count;
      if (head && soid.get_head() == head->get_head())
        head_error.set_clone(soid.snap);
      continue;
    }

    // new snapset?
    if (soid.has_snapset()) {

      if (missing) {
        log_missing(missing, head, __func__);
      }

      // Save previous head error information
      if (head && (head_error.errors || soid_error_count)) {
        this_chunk->m_inconsistent_objs.push_back(std::move(head_error));
      }

      // Set this as a new head object
      head = soid;
      missing = 0;
      head_error = soid_error;
      soid_error_count = 0;

      dout(20) << __func__ << " " << m_mode_desc << " new head " << head
               << dendl;

      if (p->second.attrs.count(SS_ATTR) == 0) {
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : no '" << SS_ATTR << "' attr";
        this_chunk->m_error_counts.shallow_errors++;
        snapset = std::nullopt;
        head_error.set_snapset_missing();
      } else {
        auto blp = p->second.attrs[SS_ATTR].cbegin();
        try {
          snapset = SnapSet();  // Initialize optional<> before decoding into it
          decode(*snapset, blp);
          head_error.ss_bl.append(p->second.attrs[SS_ATTR]);
        } catch (ceph::buffer::error& e) {
          snapset = std::nullopt;
          clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                        << " : can't decode '" << SS_ATTR << "' attr "
                        << e.what();
          this_chunk->m_error_counts.shallow_errors++;
          head_error.set_snapset_corrupted();
        }
      }

      if (snapset) {
        // what will be next?
        curclone = snapset->clones.rbegin();

        if (!snapset->clones.empty()) {
          dout(20) << "  snapset " << *snapset << dendl;
          if (snapset->seq == 0) {
            clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                          << " : snaps.seq not set";
            this_chunk->m_error_counts.shallow_errors++;
            head_error.set_snapset_error();
          }
        }
      }
    } else {
      ceph_assert(soid.is_snap());
      ceph_assert(head);
      ceph_assert(snapset);
      ceph_assert(soid.snap == *curclone);

      dout(20) << __func__ << " " << m_mode_desc << " matched clone " << soid
               << dendl;

      if (snapset->clone_size.count(soid.snap) == 0) {
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : is missing in clone_size";
        this_chunk->m_error_counts.shallow_errors++;
        soid_error.set_size_mismatch();
      } else {
        if (oi && oi->size != snapset->clone_size[soid.snap]) {
          clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                        << " : size " << oi->size << " != clone_size "
                        << snapset->clone_size[*curclone];
          this_chunk->m_error_counts.shallow_errors++;
          soid_error.set_size_mismatch();
        }

        if (snapset->clone_overlap.count(soid.snap) == 0) {
          clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                        << " : is missing in clone_overlap";
          this_chunk->m_error_counts.shallow_errors++;
          soid_error.set_size_mismatch();
        } else {
          // This checking is based on get_clone_bytes().  The first 2 asserts
          // can't happen because we know we have a clone_size and
          // a clone_overlap.  Now we check that the interval_set won't
          // cause the last assert.
          uint64_t size = snapset->clone_size.find(soid.snap)->second;
          const interval_set<uint64_t>& overlap =
            snapset->clone_overlap.find(soid.snap)->second;
          bool bad_interval_set = false;
          for (interval_set<uint64_t>::const_iterator i = overlap.begin();
               i != overlap.end();
               ++i) {
            if (size < i.get_len()) {
              bad_interval_set = true;
              break;
            }
            size -= i.get_len();
          }

          if (bad_interval_set) {
            clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                          << " : bad interval_set in clone_overlap";
            this_chunk->m_error_counts.shallow_errors++;
            soid_error.set_size_mismatch();
          } else {
            stat.num_bytes += snapset->get_clone_bytes(soid.snap);
          }
        }
      }

      // what's next?
      ++curclone;
      if (soid_error.errors) {
        this_chunk->m_inconsistent_objs.push_back(std::move(soid_error));
        ++soid_error_count;
      }
    }
    m_scrubber.add_to_stats(stat);
  }

  if (doing_clones(snapset, curclone)) {
    dout(10) << __func__ << " " << m_mode_desc << " " << m_pg_id
             << " No more objects while processing " << *head << dendl;

    missing +=
      process_clones_to(head, snapset, all_clones, &curclone, head_error);
  }

  // There could be missing found by the test above or even
  // before dropping out of the loop for the last head.

  if (missing) {
    log_missing(missing, head, __func__);
  }
  if (head && (head_error.errors || soid_error_count)) {
    this_chunk->m_inconsistent_objs.push_back(std::move(head_error));
  }

  // fix data/omap digests
  m_scrubber.submit_digest_fixes(this_chunk->missing_digest);

  dout(10) << __func__ << " (" << m_mode_desc << ") finish" << dendl;
}

int ScrubBackend::process_clones_to(
  const std::optional<hobject_t>& head,
  const std::optional<SnapSet>& snapset,
  std::optional<snapid_t> target,
  vector<snapid_t>::reverse_iterator* curclone,
  inconsistent_snapset_wrapper& e)
{
  ceph_assert(head);
  ceph_assert(snapset);
  int missing_count = 0;

  // NOTE: clones are in descending order, thus **curclone > target test here
  hobject_t next_clone(*head);
  while (doing_clones(snapset, *curclone) &&
         (!target || **curclone > *target)) {

    ++missing_count;
    // it is okay to be missing one or more clones in a cache tier.
    // skip higher-numbered clones in the list.
    if (!m_incomplete_clones_allowed) {
      next_clone.snap = **curclone;
      clog.error() << m_mode_desc << " " << m_pg_id << " " << *head
                    << " : expected clone " << next_clone << " " << m_missing
                    << " missing";
      this_chunk->m_error_counts.shallow_errors++;
      e.set_clone_missing(next_clone.snap);
    }
    // Clones are descending
    ++(*curclone);
  }
  return missing_count;
}

void ScrubBackend::log_missing(int missing,
                               const std::optional<hobject_t>& head,
                               const char* logged_func_name)
{
  ceph_assert(head);
  if (m_incomplete_clones_allowed) {
    dout(20) << logged_func_name << " " << m_mode_desc << " " << m_pg_id << " "
             << *head << " skipped " << missing << " clone(s) in cache tier"
             << dendl;
  } else {
    clog.info() << m_mode_desc << " " << m_pg_id << " " << *head << " : "
                 << missing << " missing clone(s)";
  }
}


// ////////////////////////////////////////////////////////////////////////////////

std::vector<snap_mapper_fix_t> ScrubBackend::scan_snaps(
  ScrubMap& smap,
  SnapMapReaderI& snaps_getter)
{
  std::vector<snap_mapper_fix_t> out_orders;
  hobject_t head;
  SnapSet snapset;

  // Test qa/standalone/scrub/osd-scrub-snaps.sh greps for the strings
  // in this function
  dout(15) << "_scan_snaps starts" << dendl;

  if (!m_pg.get_is_nonprimary_shard(m_pg_whoami)) {
    for (auto i = smap.objects.rbegin(); i != smap.objects.rend(); ++i) {

      const hobject_t& hoid = i->first;
      ScrubMap::object& o = i->second;

      dout(20) << __func__ << " " << hoid << dendl;

      ceph_assert(!hoid.is_snapdir());

      if (hoid.is_head()) {
        // parse the SnapSet
        if (o.attrs.find(SS_ATTR) == o.attrs.end()) {
          // no snaps for this head
          continue;
        }
        auto p = o.attrs[SS_ATTR].cbegin();
        try {
          decode(snapset, p);
        } catch (...) {
          dout(20) << fmt::format("{}: failed to decode the snapset ({})",
                                  __func__,
                                  hoid)
                   << dendl;
          continue;
        }
        head = hoid.get_head();
        continue;
      }

      /// \todo document why guaranteed to have initialized 'head' at this point

      if (hoid.snap < CEPH_MAXSNAP) {

        if (hoid.get_head() != head) {
          derr << __func__ << " no head for " << hoid << " (have " << head << ")"
               << dendl;
          continue;
        }

        // the 'hoid' is a clone hoid at this point. The 'snapset' below was taken
        // from the corresponding head hoid.
        auto maybe_fix_order = scan_object_snaps(hoid, snapset, snaps_getter);
        if (maybe_fix_order) {
          out_orders.push_back(std::move(*maybe_fix_order));
        }
      }
    }
  }

  dout(15) << __func__ << " " << out_orders.size() << " fix orders" << dendl;
  return out_orders;
}

std::optional<snap_mapper_fix_t> ScrubBackend::scan_object_snaps(
  const hobject_t& hoid,
  const SnapSet& snapset,
  SnapMapReaderI& snaps_getter)
{
  using result_t = Scrub::SnapMapReaderI::result_t;
  dout(15) << fmt::format("{}: obj:{} snapset:{}", __func__, hoid, snapset)
	   << dendl;

  auto p = snapset.clone_snaps.find(hoid.snap);
  if (p == snapset.clone_snaps.end()) {
    derr << __func__ << " no clone_snaps for " << hoid << " in " << snapset
         << dendl;
    return std::nullopt;
  }
  set<snapid_t> obj_snaps{p->second.begin(), p->second.end()};

  // clang-format off

  // validate both that the mapper contains the correct snaps for the object
  // and that it is internally consistent.
  // possible outcomes:
  //
  // Error scenarios:
  // - SnapMapper index of object snaps does not match that stored in head
  //   object snapset attribute:
  //    we should delete the snapmapper entry and re-add it.
  // - no mapping found for the object's snaps:
  //    we should add the missing mapper entries.
  // - the snapmapper set for this object is internally inconsistent (e.g.
  //    the OBJ_ entries do not match the SNA_ entries). We remove
  //    whatever entries are there, and redo the DB content for this object.
  //
  // And
  // There is the "happy path": cur_snaps == obj_snaps. Nothing to do there.

  // clang-format on

  auto cur_snaps = snaps_getter.get_snaps_check_consistency(hoid);
  if (!cur_snaps) {
    switch (auto e = cur_snaps.error(); e.code) {
      case result_t::code_t::backend_error:
	derr << __func__ << ": get_snaps returned "
	     << cpp_strerror(e.backend_error) << " for " << hoid << dendl;
	ceph_abort();
      case result_t::code_t::not_found:
	dout(10) << __func__ << ": no snaps for " << hoid << ". Adding."
		 << dendl;
	return snap_mapper_fix_t{snap_mapper_op_t::add, hoid, obj_snaps, {}};
      case result_t::code_t::inconsistent:
	dout(10) << __func__ << ": inconsistent snapmapper data for " << hoid
		 << ". Recreating." << dendl;
	return snap_mapper_fix_t{
	  snap_mapper_op_t::overwrite, hoid, obj_snaps, {}};
      default:
	dout(10) << __func__ << ": error (" << cpp_strerror(e.backend_error)
		 << ") fetching snapmapper data for " << hoid << ". Recreating."
		 << dendl;
	return snap_mapper_fix_t{
	  snap_mapper_op_t::overwrite, hoid, obj_snaps, {}};
    }
    __builtin_unreachable();
  }

  if (*cur_snaps == obj_snaps) {
    dout(20) << fmt::format(
		  "{}: {}: snapset match SnapMapper's ({})", __func__, hoid,
		  obj_snaps)
	     << dendl;
    return std::nullopt;
  }

  // add this object to the list of snapsets that needs fixing. Note
  // that we also collect the existing (bogus) list, for logging purposes
  dout(20) << fmt::format(
		"{}: obj {}: was: {} updating to: {}", __func__, hoid,
		*cur_snaps, obj_snaps)
	   << dendl;
  return snap_mapper_fix_t{
    snap_mapper_op_t::update, hoid, obj_snaps, *cur_snaps};
}

/*
 * Building a map of objects suitable for snapshot validation.
 *
 * We are moving all "full" clone sets, i.e. the head and (preceding it, as
 * snapshots precede the head entry) the clone entries, into 'for_meta_scrub'.
 * That collection, not containing partial items, will be scrubbed by
 * scrub_snapshot_metadata().
 *
 * What's left in m_cleaned_meta_map is the leftover partial items that need to
 * be completed before they can be processed.
 */
ScrubMap ScrubBackend::clean_meta_map(ScrubMap& cleaned, bool max_reached)
{
  ScrubMap for_meta_scrub;

  if (max_reached || cleaned.objects.empty()) {
    cleaned.swap(for_meta_scrub);
  } else {
    auto iter = cleaned.objects.end();
    --iter;  // not empty, see 'if' clause
    auto begin = cleaned.objects.begin();
    if (iter->first.has_snapset()) {
      ++iter;
    } else {
      while (iter != begin) {
        auto next = iter--;
        if (next->first.get_head() != iter->first.get_head()) {
          ++iter;
          break;
        }
      }
    }
    for_meta_scrub.objects.insert(begin, iter);
    cleaned.objects.erase(begin, iter);
  }

  return for_meta_scrub;
}
