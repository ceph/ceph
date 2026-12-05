// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "./scrubber_generators.h"
#include "./scrubber_test_datasets.h"

#include <gtest/gtest.h>
#include <signal.h>
#include <stdio.h>

#include <fmt/ranges.h>

#include "common/async/context_pool.h"
#include "common/ceph_argparse.h"
#include "crush/CrushWrapper.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "os/ObjectStore.h"
#include "osd/PG.h"
#include "osd/PGBackend.h"
#include "osd/PrimaryLogPG.h"
#include "osd/osd_types.h"
#include "osd/osd_types_fmt.h"
#include "osd/scrubber/pg_scrubber.h"
#include "osd/scrubber/scrub_backend.h"

#include "erasure-code/ErasureCodePlugin.h"

/// \file testing isolated parts of the Scrubber backend

using namespace std::string_literals;

int main(int argc, char** argv)
{
  std::map<std::string, std::string> defaults = {
    // make sure we have 3 copies, or some tests won't work
    {"osd_pool_default_size", "3"},
    // our map is flat, so just try and split across OSDs, not hosts or whatever
    {"osd_crush_chooseleaf_type", "0"},
  };
  std::vector<const char*> args(argv, argv + argc);
  auto cct = global_init(&defaults,
			 args,
			 CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_UTILITY,
			 CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}


class TestScrubBackend : public ScrubBackend {
 public:
  TestScrubBackend(ScrubBeListener& scrubber,
		   PgScrubBeListener& pg,
		   pg_shard_t i_am,
		   bool repair,
		   scrub_level_t shallow_or_deep,
		   const std::set<pg_shard_t>& acting)
      : ScrubBackend(scrubber, pg, i_am, repair, shallow_or_deep, acting)
  {}

  bool get_m_repair() const { return m_repair; }
  bool get_is_replicated() const { return m_is_replicated; }
  auto get_omap_stats() const { return m_omap_stats; }
  const auto& get_to_repair() const { return m_to_repair; }
  /// the number of objects waiting for their snap-set to be complete
  auto get_pending_meta_objects() const
  {
    return m_cleaned_meta_map.objects.size();
  }
  using ScrubBackend::get_error_counts;

  const std::vector<pg_shard_t>& all_but_me() const { return m_acting_but_me; }

  /// populate the scrub-maps set for the 'chunk' being scrubbed
  void insert_faked_smap(pg_shard_t shard, const ScrubMap& smap);

  ScrubMap& faked_smap(pg_shard_t shard) {
    return this_chunk->received_maps.at(shard);
  }
};

// mocking the PG
class TestPg : public PgScrubBeListener {
  ErasureCodeInterfaceRef m_erasure_code_interface;

 public:
  ~TestPg() = default;

  TestPg(std::shared_ptr<PGPool> pool, pg_info_t& pginfo, pg_shard_t my_osd)
      : m_pool{pool}
      , m_info{pginfo}
      , m_pshard{my_osd}
  {}

  const PGPool& get_pgpool() const final { return *(m_pool.get()); }
  pg_shard_t get_primary() const final { return m_pshard; }
  void force_object_missing(ScrubberPasskey,
			    const std::set<pg_shard_t>& peer,
			    const hobject_t& oid,
			    eversion_t version) final
  {}

  const pg_info_t& get_pg_info(ScrubberPasskey) const final { return m_info; }

  virtual uint64_t logical_to_ondisk_size(uint64_t logical_size,
                                          shard_id_t shard_id,
                                          bool unused) const
  {
    return logical_size;
  }

  bool ec_can_decode(const shard_id_set& available_shards) const final {
    return get_is_ec_optimized() &&
           available_shards.size() > get_ec_sinfo().get_k_plus_m() - 2;
  };

  // Fake encode function for erasure code tests in this class.
  // Just sets parities to sum of data shards.
  shard_id_map<bufferlist> ec_encode_acting_set(
      const bufferlist& chunks) const final {
    shard_id_map<bufferlist> encode_map(get_ec_sinfo().get_k_plus_m());
    for (shard_id_t i; i < get_ec_sinfo().get_k_plus_m(); ++i) {
      bufferlist bl;
      bl.append(buffer::create(get_ec_sinfo().get_chunk_size(), 0));
      bl.rebuild();
      encode_map.insert(i, bl);
    }

    for (shard_id_t i; i < get_ec_sinfo().get_k(); ++i) {
      for (int j = 0; std::cmp_less(j, get_ec_sinfo().get_chunk_size()); j++) {
        encode_map.at(i).c_str()[j] =
            chunks[j + (get_ec_sinfo().get_chunk_size() * i.id)];
        for (shard_id_t k{static_cast<int8_t>(get_ec_sinfo().get_k_plus_m())};
             k < get_ec_sinfo().get_k_plus_m(); ++k) {
          encode_map.at(k).c_str()[j] +=
              chunks[j + (get_ec_sinfo().get_chunk_size() * i.id)];
        }
      }
    }

    return encode_map;
  };

  // Fake encode function for erasure code tests in this class.
  // Just sets calculates missing parity by using sum of all data shards =
  // parity Tests using this will only have 1 missing shard.
  shard_id_map<bufferlist> ec_decode_acting_set(
      const shard_id_map<bufferlist>& chunks, int chunk_size) const final {
    shard_id_map<bufferlist> decode_map(get_ec_sinfo().get_k_plus_m());

    ceph_assert(chunks.size() > get_ec_sinfo().get_k_plus_m() - 2);

    for (shard_id_t i; i < get_ec_sinfo().get_k_plus_m(); ++i) {
      bufferlist bl;
      bufferptr ptr = buffer::create(chunk_size, 0);
      if (chunks.contains(i)) {
        ptr.copy_in(0, chunk_size, chunks.at(i).to_str().c_str());
      }
      bl.append(ptr);
      bl.rebuild();
      decode_map.insert(i, bl);
    }

    for (shard_id_t shard; shard < get_ec_sinfo().get_k_plus_m(); ++shard) {
      if (!chunks.contains(shard)) {
        for (int j = 0; j < chunk_size; j++) {
          if (shard < get_ec_sinfo().get_k()) {
            decode_map.at(shard).c_str()[j] =
                decode_map
                    .at(shard_id_t{static_cast<int8_t>(get_ec_sinfo().get_k())})
                    .c_str()[j];
          }
          for (shard_id_t i; i < get_ec_sinfo().get_k(); ++i) {
            if (shard < get_ec_sinfo().get_k() && chunks.contains(i)) {
              decode_map.at(shard).c_str()[j] -= decode_map.at(i).c_str()[j];
            } else if (chunks.contains(i)) {
              decode_map.at(shard).c_str()[j] += decode_map.at(i).c_str()[j];
            }
          }
        }
      } else {
        decode_map.insert(shard, chunks.at(shard));
      }
    }

    return decode_map;
  };

  bool get_ec_supports_crc_encode_decode() const final {
    // ReplicatedBackend aborts if asked
    if (get_pgpool().info.is_replicated()) {
      ADD_FAILURE() << "get_ec_supports_crc_encode_decode() for a replicated pool";
      return false;
    }
    return get_is_ec_optimized() && ec_crc_encode_decode;
  }
  // whether the plugin can encode and decode CRCs, as jerasure's FastEC
  // technique cannot
  bool ec_crc_encode_decode = true;

  ECUtil::stripe_info_t get_ec_sinfo() const final {
    // ECSwitch aborts if asked for a legacy pool
    if (!get_is_ec_optimized()) {
      ADD_FAILURE() << "get_ec_sinfo() for a pool without EC optimizations";
    }
    return *m_sinfo;
  }

  void set_stripe_info(unsigned int k, unsigned int m, uint64_t stripe_width,
                       const pg_pool_t* pool) {
    m_sinfo.reset(new ECUtil::stripe_info_t{k, m, stripe_width, pool});
  }

  bool is_waiting_for_unreadable_object() const final { return false; }

  std::shared_ptr<PGPool> m_pool;
  pg_info_t& m_info;
  pg_shard_t m_pshard;
  std::unique_ptr<ECUtil::stripe_info_t> m_sinfo;

  bool get_is_nonprimary_shard(const pg_shard_t &pg_shard) const final
  {
    return get_is_ec_optimized() &&
           m_pool->info.is_nonprimary_shard(pg_shard.shard);
  }
  bool get_is_hinfo_required() const final
  {
    return get_is_ec_optimized() &&
           !m_pool->info.has_flag(m_pool->info.FLAG_EC_OVERWRITES);
  }
  bool get_is_ec_optimized() const final {
    return m_pool->info.has_flag(m_pool->info.FLAG_EC_OPTIMIZATIONS);
  }
};


// ///////////////////////////////////////////////////////////////////////////
// ///////////////////////////////////////////////////////////////////////////

// and the scrubber
class TestScrubber : public ScrubBeListener, public Scrub::SnapMapReaderI {
  using result_t = Scrub::SnapMapReaderI::result_t;
 public:
  ~TestScrubber() = default;

  TestScrubber(spg_t spg, OSDMapRef osdmap, LoggerSinkSet& logger)
      : m_spg{spg}
      , m_logger{logger}
      , m_osdmap{osdmap}
  {}

  std::ostream& gen_prefix(std::ostream& out) const final { return out; }

  CephContext* get_pg_cct() const final { return g_ceph_context; }

  LoggerSinkSet& get_logger() const final { return m_logger; }

  bool is_primary() const final { return m_primary; }

  spg_t get_pgid() const final { return m_info.pgid; }

  const OSDMapRef& get_osdmap() const final { return m_osdmap; }

  void add_to_stats(const object_stat_sum_t& stat) final { m_stats.add(stat); }

  // submit_digest_fixes() mock can be set to expect a specific set of
  // fixes to perform.
  /// \todo implement the mock.
  void submit_digest_fixes(const digests_fixes_t& fixes) final
  {
    m_submitted_digest_fixes.insert(
        m_submitted_digest_fixes.end(), fixes.begin(), fixes.end());
    std::cout << fmt::format("{} submit_digest_fixes({})",
			     __func__,
			     fmt::join(fixes, ","))
	      << std::endl;
  }

  /// all the digest fixes submitted by the backend
  digests_fixes_t m_submitted_digest_fixes;

  int get_snaps(const hobject_t& hoid,
		std::set<snapid_t>* snaps_set) const;

  tl::expected<std::set<snapid_t>, result_t> get_snaps(
    const hobject_t& oid) const final;

  tl::expected<std::set<snapid_t>, result_t> get_snaps_check_consistency(
    const hobject_t& oid) const final
  {
    /// \todo for now
    return get_snaps(oid);
  }

  void set_snaps(const hobject_t& hoid, const std::vector<snapid_t>& snaps)
  {
    std::cout
      << fmt::format("{}: ({}) -> #{} {}", __func__, hoid, snaps.size(), snaps)
      << std::endl;
    std::set<snapid_t> snaps_set(snaps.begin(), snaps.end());
    m_snaps[hoid] = snaps_set;
  }

  void set_snaps(const ScrubGenerator::all_clones_snaps_t& clones_snaps)
  {
    for (const auto& [clone, snaps] : clones_snaps) {
      std::cout << fmt::format("{}: ({}) -> #{} {}",
			       __func__,
			       clone,
			       snaps.size(),
			       snaps)
		<< std::endl;
      std::set<snapid_t> snaps_set(snaps.begin(), snaps.end());
      m_snaps[clone] = snaps_set;
    }
  }

  bool m_primary{true};
  spg_t m_spg;
  LoggerSinkSet& m_logger;
  OSDMapRef m_osdmap;
  pg_info_t m_info;
  object_stat_sum_t m_stats;

  // the "snap-mapper" database (returned by get_snaps())
  std::map<hobject_t, std::set<snapid_t>> m_snaps;
};

int TestScrubber::get_snaps(const hobject_t& hoid,
			    std::set<snapid_t>* snaps_set) const
{
  auto it = m_snaps.find(hoid);
  if (it == m_snaps.end()) {
    std::cout << fmt::format("{}: ({}) no snaps", __func__, hoid) << std::endl;
    return -ENOENT;
  }

  *snaps_set = it->second;
  std::cout << fmt::format("{}: ({}) -> #{} {}",
			   __func__,
			   hoid,
			   snaps_set->size(),
			   *snaps_set)
	    << std::endl;
  return 0;
}

tl::expected<std::set<snapid_t>, Scrub::SnapMapReaderI::result_t>
TestScrubber::get_snaps(const hobject_t& oid) const
{
  std::set<snapid_t> snapset;
  auto r = get_snaps(oid, &snapset);
  if (r >= 0) {
    return snapset;
  }
  return tl::make_unexpected(Scrub::SnapMapReaderI::result_t{
    Scrub::SnapMapReaderI::result_t::code_t::not_found,
    r});
}


// ///////////////////////////////////////////////////////////////////////////
// ///////////////////////////////////////////////////////////////////////////


/// parameters for TestTScrubberBe construction
struct TestTScrubberBeParams {
  ScrubGenerator::pool_conf_t pool_conf;
  ScrubGenerator::RealObjsConf objs_conf;
  int num_osds;
};


// ///////////////////////////////////////////////////////////////////////////
// ///////////////////////////////////////////////////////////////////////////


// the actual owner of the OSD "objects" that are used by
// the mockers
class TestTScrubberBe : public ::testing::Test {
 public:
  // the test data source
  virtual TestTScrubberBeParams inject_params() = 0;

  // initial test data
  ScrubGenerator::MockLog logger;
  ScrubGenerator::pool_conf_t pool_conf;
  ScrubGenerator::RealObjsConf real_objs;
  int num_osds{0};

  // ctor & initialization

  TestTScrubberBe() = default;
  ~TestTScrubberBe() = default;
  void SetUp() override;
  void TearDown() override;

  /**
   * Create the set of scrub-maps supposedly sent by the replica (or
   * generated by the Primary). Then - create the snap-sets for all
   * the objects in the set.
   */
  void fake_a_scrub_set(ScrubGenerator::RealObjsConfList& all_sets,
                        std::set<pg_shard_t> acting_shards);

  std::unique_ptr<TestScrubBackend> sbe;

  spg_t spg;
  pg_shard_t i_am;  // set to 'my osd and no shard'
  std::set<pg_shard_t> acting_shards;
  std::vector<int> acting_osds;
  int acting_primary;

  std::unique_ptr<TestScrubber> test_scrubber;

  int64_t pool_id;
  pg_pool_t pool_info;

  OSDMapRef osdmap;

  std::shared_ptr<PGPool> pool;
  pg_info_t info;

  std::unique_ptr<TestPg> test_pg;

  // generated sets of "objects" for the active OSDs
  ScrubGenerator::RealObjsConfList real_objs_list;

 protected:
  /**
   * Create the OSDmap and populate it with one pool, based on
   * the pool configuration.
   * For now - only replicated pools are supported.
   */
  OSDMapRef setup_map(int num_osds, const ScrubGenerator::pool_conf_t& pconf);

  /**
   * Create a PG in the one pool we have. Fake the PG info.
   * Use the primary of the PG to determine "who we are".
   *
   * \returns the PG info
   */
  pg_info_t setup_pg_in_map();

  /**
   * EC requires that set_stripe_data() is called before the
   * ScrubBackend object is constructed
   */
  virtual void ec_set_stripe_info() {}
};


// ///////////////////////////////////////////////////////////////////////////
// ///////////////////////////////////////////////////////////////////////////

void TestTScrubberBe::SetUp()
{
  std::cout << "TestTScrubberBe::SetUp()" << std::endl;
  logger.err_count = 0;

  // fetch test configuration
  auto params = inject_params();
  pool_conf = params.pool_conf;
  real_objs = params.objs_conf;
  num_osds = params.num_osds;

  // create the OSDMap

  osdmap = setup_map(num_osds, pool_conf);

  std::cout << "osdmap: " << *osdmap << std::endl;

  // extract the pool from the osdmap

  pool_id = osdmap->lookup_pg_pool_name(pool_conf.name);
  const pg_pool_t* ext_pool_info = osdmap->get_pg_pool(pool_id);
  pool =
    std::make_shared<PGPool>(osdmap, pool_id, *ext_pool_info, pool_conf.name);

  std::cout << "pool: " << pool->info << std::endl;

  // a PG in that pool?
  info = setup_pg_in_map();
  std::cout << fmt::format("PG info: {}", info) << std::endl;

  real_objs_list =
    ScrubGenerator::make_real_objs_conf(pool_id,
                                        real_objs,
                                        acting_osds,
                                        acting_shards,
                                        pool_conf
                                          .erasure_code_profile.has_value());

  // now we can create the main mockers

  // the "PgScrubber"
  test_scrubber = std::make_unique<TestScrubber>(spg, osdmap, logger);

  // the "PG" (and its backend)
  test_pg = std::make_unique<TestPg>(pool, info, i_am);
  std::cout << fmt::format("{}: acting: {}", __func__, acting_shards)
	    << std::endl;

  // an EC-only hook to allocate & init the 'stripe conf' structure
  ec_set_stripe_info();
  sbe = std::make_unique<TestScrubBackend>(*test_scrubber,
					   *test_pg,
					   i_am,
					   /* repair? */ false,
					   scrub_level_t::deep,
					   acting_shards);

  // create a osd-num only copy of the relevant OSDs
  acting_osds.reserve(acting_shards.size());
  for (const auto& shard : acting_shards) {
    acting_osds.push_back(shard.osd);
  }

  sbe->new_chunk();
  fake_a_scrub_set(real_objs_list, acting_shards);
}


// Note: based on TestOSDMap.cc.
OSDMapRef TestTScrubberBe::setup_map(int num_osds,
				     const ScrubGenerator::pool_conf_t& pconf)
{
  auto osdmap = std::make_shared<OSDMap>();
  uuid_d fsid;
  osdmap->build_simple(g_ceph_context, 0, fsid, num_osds);
  // The flat map needs more than the default 50 tries to place every shard
  // of a pool as wide as the map (three-zone EC pools reach 45).
  osdmap->crush->set_choose_total_tries(400);
  OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
  pending_inc.fsid = osdmap->get_fsid();
  entity_addrvec_t sample_addrs;
  sample_addrs.v.push_back(entity_addr_t());
  uuid_d sample_uuid;
  for (int i = 0; i < num_osds; ++i) {
    sample_uuid.generate_random();
    sample_addrs.v[0].nonce = i;
    pending_inc.new_state[i] = CEPH_OSD_EXISTS | CEPH_OSD_NEW;
    pending_inc.new_up_client[i] = sample_addrs;
    pending_inc.new_up_cluster[i] = sample_addrs;
    pending_inc.new_hb_back_up[i] = sample_addrs;
    pending_inc.new_hb_front_up[i] = sample_addrs;
    pending_inc.new_weight[i] = CEPH_OSD_IN;
    pending_inc.new_uuid[i] = sample_uuid;
  }
  osdmap->apply_incremental(pending_inc);

  // create a pool
  OSDMap::Incremental new_pool_inc(osdmap->get_epoch() + 1);
  new_pool_inc.new_pool_max = osdmap->get_pool_max();
  new_pool_inc.fsid = osdmap->get_fsid();
  uint64_t pool_id = ++new_pool_inc.new_pool_max;
  pg_pool_t empty;
  auto p = new_pool_inc.get_new_pool(pool_id, &empty);
  p->size = pconf.size;
  p->min_size = pconf.min_size;
  p->set_pg_num(pconf.pg_num);
  p->set_pgp_num(pconf.pgp_num);
  p->type = pconf.type;
  p->crush_rule = 0;
  p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
  new_pool_inc.new_pool_names[pool_id] = pconf.name;
  if (pconf.erasure_code_profile) {
    osdmap->set_erasure_code_profile(
        pconf.erasure_code_profile->erasure_code_profile_name,
        pconf.erasure_code_profile->erasure_code_profile);
    p->erasure_code_profile =
        pconf.erasure_code_profile->erasure_code_profile_name;
    p->set_flag(pg_pool_t::FLAG_EC_OVERWRITES);
    if (pconf.ec_optimizations) {
      p->set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
    }
  }
  for (auto s : pconf.nonprimary_shards) {
    p->nonprimary_shards.insert(s);
  }
  osdmap->apply_incremental(new_pool_inc);
  return osdmap;
}

pg_info_t TestTScrubberBe::setup_pg_in_map()
{
  pg_t rawpg(0, pool_id);
  pg_t pgid = osdmap->raw_pg_to_pg(rawpg);
  std::vector<int> up_osds;
  int up_primary;

  osdmap->pg_to_up_acting_osds(pgid,
			       &up_osds,
			       &up_primary,
			       &acting_osds,
			       &acting_primary);

  std::cout << fmt::format(
		 "{}: pg: {} up_osds: {} up_primary: {} acting_osds: {} "
		 "acting_primary: "
		 "{}",
		 __func__,
		 pgid,
		 up_osds,
		 up_primary,
		 acting_osds,
		 acting_primary)
	    << std::endl;

  spg = spg_t{pgid};

  // the 'acting shards' set - the one actually used by the scrubber
  shard_id_t shard;
  std::for_each(acting_osds.begin(), acting_osds.end(), [&](int osd) {
    acting_shards.insert(pg_shard_t{osd, shard});
    ++shard;
  });
  std::cout << fmt::format("{}: acting_shards: {}", __func__, acting_shards)
	    << std::endl;

  shard_id_t osd_shard =
      std::find_if(
          acting_shards.begin(), acting_shards.end(),
          [&](pg_shard_t pg_shard) { return i_am.osd == pg_shard.osd; })
          ->shard;

  i_am = pg_shard_t{up_primary, osd_shard};
  std::cout << fmt::format("{}: spg: {} and I am {}", __func__, spg, i_am)
            << std::endl;

  pg_info_t info;
  info.pgid = spg;
  /// \todo: handle the epochs:
  // info.last_update = osdmap->get_epoch();
  // info.last_complete = osdmap->get_epoch();
  // info.last_osdmap_epoch = osdmap->get_epoch();
  // info.history.last_epoch_marked_removed = osdmap->get_epoch();
  info.last_user_version = 1;
  info.purged_snaps = {};
  info.last_user_version = 1;
  info.history.last_epoch_clean = osdmap->get_epoch();
  info.history.last_epoch_split = osdmap->get_epoch();
  info.history.last_epoch_marked_full = osdmap->get_epoch();
  info.last_backfill = hobject_t::get_max();
  return info;
}

void TestTScrubberBe::TearDown()
{
  EXPECT_EQ(logger.err_count, logger.expected_err_count);
}

void TestTScrubberBe::fake_a_scrub_set(
    ScrubGenerator::RealObjsConfList& all_sets,
    std::set<pg_shard_t> acting_shards) {
  for (int osd_num = 0; osd_num < pool_conf.size; ++osd_num) {
    ScrubMap smap;
    smap.valid_through = eversion_t{1, 1};
    smap.incr_since = eversion_t{1, 1};
    smap.has_omap_keys = true;	// to force omap checks

    // fill the map with the objects relevant to this OSD
    for (auto& obj : all_sets[osd_num]->objs) {
      std::cout << fmt::format("{}: object: {}", __func__, obj.ghobj.hobj)
		<< std::endl;
      ScrubGenerator::add_object(smap, obj, osd_num);
    }

    shard_id_t shard = std::find_if(acting_shards.begin(), acting_shards.end(),
                                    [&osd_num](pg_shard_t pg_shard) {
                                      return osd_num == pg_shard.osd;
                                    })
                           ->shard;

    std::cout << fmt::format("{}: {} inserting smap {:D}",
			     __func__,
			     osd_num,
			     smap)
	      << std::endl;
    sbe->insert_faked_smap(pg_shard_t{osd_num, shard}, smap);
  }

  // create the snap_mapper state

  for (const auto& robj : all_sets[i_am.osd]->objs) {

    std::cout << fmt::format("{}: object: {}", __func__, robj.ghobj.hobj)
	      << std::endl;

    if (robj.ghobj.hobj.snap == CEPH_NOSNAP) {
      // head object
      auto objects_snapset = ScrubGenerator::all_clones(robj);
      test_scrubber->set_snaps(objects_snapset);
    }
  }
}

void TestScrubBackend::insert_faked_smap(pg_shard_t shard, const ScrubMap& smap)
{
  ASSERT_TRUE(this_chunk.has_value());
  std::cout << fmt::format("{}: inserting faked smap for osd {}",
			   __func__,
			   shard.osd)
	    << std::endl;
  this_chunk->received_maps[shard] = smap;
}


// ///////////////////////////////////////////////////////////////////////////
// ///////////////////////////////////////////////////////////////////////////


using namespace ScrubGenerator;

// ///////////////////////////////////////////////////////////////////////////
// Scrub::shards_vote(): selecting the mode of an item, among the shards

namespace {

struct VotingShards {
  std::vector<shard_eval_t> evals;
  std::vector<const shard_eval_t*> ptrs;

  /// one shard per entry. A nullopt entry: that shard has no OI CRC.
  explicit VotingShards(const std::vector<std::optional<uint32_t>>& oi_crcs)
  {
    int osd{0};
    for (const auto& crc : oi_crcs) {
      shard_eval_t ev;
      ev.shard = pg_shard_t{osd++, shard_id_t::NO_SHARD};
      ev.keys.oi_crc = crc;
      evals.push_back(ev);
    }
    for (const auto& ev : evals) {
      ptrs.push_back(&ev);
    }
  }

  auto vote_on_oi() const
  {
    return Scrub::shards_vote(
        std::span{ptrs}, [](const shard_eval_t& s) { return s.keys.oi_crc; });
  }
};

}  // namespace

TEST(ScrubShardsVote, unanimous)
{
  VotingShards shards{{7u, 7u, 7u}};
  const auto res = shards.vote_on_oi();
  EXPECT_EQ(res.outcome, Scrub::vote_outcome_t::unanimous);
  EXPECT_EQ(res.value, 7u);
  EXPECT_EQ(res.count, 3u);
  EXPECT_EQ(res.voters, 3u);
}

TEST(ScrubShardsVote, majority)
{
  VotingShards shards{{9u, 7u, 7u}};
  const auto res = shards.vote_on_oi();
  EXPECT_EQ(res.outcome, Scrub::vote_outcome_t::majority);
  EXPECT_EQ(res.value, 7u);
  EXPECT_EQ(res.count, 2u);
  EXPECT_EQ(res.voters, 3u);
}

TEST(ScrubShardsVote, plurality)
{
  VotingShards shards{{1u, 2u, 7u, 3u, 7u}};
  const auto res = shards.vote_on_oi();
  EXPECT_EQ(res.outcome, Scrub::vote_outcome_t::plurality);
  EXPECT_EQ(res.value, 7u);
  EXPECT_EQ(res.count, 2u);
  EXPECT_EQ(res.voters, 5u);
}

TEST(ScrubShardsVote, ties)
{
  {
    // two shards
    VotingShards shards{{1u, 2u}};
    const auto res = shards.vote_on_oi();
    EXPECT_EQ(res.outcome, Scrub::vote_outcome_t::tie);
    EXPECT_EQ(res.count, 1u);
    EXPECT_EQ(res.voters, 2u);
  }
  {
    // 1:1:1
    VotingShards shards{{1u, 2u, 3u}};
    EXPECT_EQ(shards.vote_on_oi().outcome, Scrub::vote_outcome_t::tie);
  }
  {
    // 2:2
    VotingShards shards{{1u, 2u, 2u, 1u}};
    const auto res = shards.vote_on_oi();
    EXPECT_EQ(res.outcome, Scrub::vote_outcome_t::tie);
    EXPECT_EQ(res.count, 2u);
  }
}

// shards with no value for the item do not take part in the vote
TEST(ScrubShardsVote, abstaining)
{
  {
    VotingShards shards{{std::nullopt, 7u, std::nullopt, 7u}};
    const auto res = shards.vote_on_oi();
    EXPECT_EQ(res.outcome, Scrub::vote_outcome_t::unanimous);
    EXPECT_EQ(res.value, 7u);
    EXPECT_EQ(res.voters, 2u);
  }
  {
    VotingShards shards{{std::nullopt, std::nullopt}};
    const auto res = shards.vote_on_oi();
    EXPECT_EQ(res.outcome, Scrub::vote_outcome_t::no_votes);
    EXPECT_FALSE(res.value.has_value());
    EXPECT_EQ(res.voters, 0u);
  }
}

// voting on the object version (a key that requires a hash function)
TEST(ScrubShardsVote, object_version)
{
  VotingShards shards{{0u, 0u, 0u}};
  shards.evals[0].oi.version = eversion_t{10, 21};      // the sole "newer" one
  shards.evals[1].oi.version = eversion_t{10, 20};
  shards.evals[2].oi.version = eversion_t{10, 20};

  const auto res = Scrub::shards_vote<std::hash<eversion_t>>(
      std::span{shards.ptrs},
      [](const shard_eval_t& s) { return std::optional{s.oi.version}; });
  EXPECT_EQ(res.outcome, Scrub::vote_outcome_t::majority);
  EXPECT_EQ(res.value, (eversion_t{10, 20}));
  EXPECT_EQ(res.count, 2u);
}

class TestTScrubberBe_data_1 : public TestTScrubberBe {
 public:
  TestTScrubberBe_data_1() : TestTScrubberBe() {}

  // test configuration
  pool_conf_t pl{3,           3, 3, 3, "rep_pool", pg_pool_t::TYPE_REPLICATED,
                 std::nullopt};

  TestTScrubberBeParams inject_params() override
  {
    std::cout << fmt::format("{}: injecting params (minimal snaps conf.)",
			     __func__)
	      << std::endl;
    return TestTScrubberBeParams{
      /* pool_conf */ pl,
      /* real_objs_conf */ ScrubDatasets::minimal_snaps_configuration,
      /*num_osds */ 3};
  }
};

// some basic sanity checks
// (mainly testing the constructor)

TEST_F(TestTScrubberBe_data_1, creation_1)
{
  /// \todo copy some osdmap tests from TestOSDMap.cc
  ASSERT_TRUE(sbe);
  ASSERT_TRUE(sbe->get_is_replicated());
  ASSERT_FALSE(sbe->get_m_repair());
  sbe->update_repair_status(true);
  ASSERT_TRUE(sbe->get_m_repair());

  // make sure *I* do not appear in 'all_but_me' set of OSDs
  auto others = sbe->all_but_me();
  auto in_others = std::find(others.begin(), others.end(), i_am);
  EXPECT_EQ(others.end(), in_others);
}


TEST_F(TestTScrubberBe_data_1, smaps_creation_1)
{
  ASSERT_TRUE(sbe);
  ASSERT_EQ(sbe->get_omap_stats().omap_bytes, 0);

  // for test data 'minimal_snaps_configuration':
  // scrub_compare_maps() should not emmit any error, nor
  // return any snap-mapper fix
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(fix_list.size(), 0);  // snap-mapper fix should be empty

  EXPECT_EQ(incons.size(), 0);	// no inconsistency

  // make sure the test did execute *something*
  EXPECT_TRUE(sbe->get_omap_stats().omap_bytes != 0);
}


// whitebox testing (OK if failing after a change to the backend internals)


// blackbox testing - testing the published functionality
// (should not depend on internals of the backend)


/// corrupt the snap_mapper data
// ///////////////////////////////////////////////////////////////////////////
//
// A snap-set (a head object and its clones) split between two chunks.
//
// The snap-set related checks can only be performed once all the objects of
// the set were collected. Thus, although the objects are handled one by one,
// the objects of a set that is not yet complete must be carried over to the
// next chunk.
//
// 'minimal_snaps_configuration' holds one snap-set: two clones and a head.
// Here, the first chunk holds the two clones, and the second - the head.

class TestTScrubberBeSplitSnapset : public TestTScrubberBe_data_1 {
 public:
  /// the head object, removed from the maps of all shards
  std::map<pg_shard_t, ScrubMap> head_only_maps;

  /// leave only the clones in the scrub-maps of the (first) chunk
  void remove_head_from_chunk()
  {
    for (const auto& shard : acting_shards) {
      auto& smap = sbe->faked_smap(shard);
      ScrubMap head_only;
      head_only.valid_through = smap.valid_through;
      head_only.incr_since = smap.incr_since;
      for (auto it = smap.objects.begin(); it != smap.objects.end();) {
        if (it->first.is_head()) {
          head_only.objects.insert(*it);
          it = smap.objects.erase(it);
        } else {
          ++it;
        }
      }
      ASSERT_EQ(head_only.objects.size(), 1u);
      ASSERT_EQ(smap.objects.size(), 2u);
      head_only_maps[shard] = head_only;
    }
  }
};

TEST_F(TestTScrubberBeSplitSnapset, set_completed_by_the_next_chunk)
{
  ASSERT_TRUE(sbe);
  remove_head_from_chunk();

  // the first chunk: only the two clones. Not the last chunk of the scrub.
  // The clones cannot be checked yet: nothing should be reported, and the
  // two objects are to be carried over.
  {
    auto [incons, fix_list] = sbe->scrub_compare_maps(false, *test_scrubber);
    EXPECT_EQ(fix_list.size(), 0);
    EXPECT_EQ(incons.size(), 0);
    EXPECT_EQ(sbe->get_pending_meta_objects(), 2u);
  }

  // the second (and last) chunk: only the head object
  sbe->new_chunk();
  for (const auto& [shard, smap] : head_only_maps) {
    sbe->insert_faked_smap(shard, smap);
  }
  {
    auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
    // the snap-set is now complete, and is a healthy one
    EXPECT_EQ(fix_list.size(), 0);
    EXPECT_EQ(incons.size(), 0);
    EXPECT_EQ(sbe->get_pending_meta_objects(), 0u);
  }
  // (no cluster-log errors are expected. Verified by TearDown())
}

// The "control" for the previous test: if the scrub ends with the first
// chunk (i.e. the head object is truly missing), the two clones are
// checked on their own - and are reported as lacking a head.
TEST_F(TestTScrubberBeSplitSnapset, clones_with_no_head)
{
  ASSERT_TRUE(sbe);
  remove_head_from_chunk();
  logger.set_expected_err_count(2);

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
  EXPECT_EQ(sbe->get_pending_meta_objects(), 0u);
  EXPECT_EQ(incons.size(), 2);
  for (const auto& w : incons) {
    ASSERT_TRUE(std::holds_alternative<inconsistent_snapset_wrapper>(w));
    EXPECT_TRUE(std::get<inconsistent_snapset_wrapper>(w).headless());
  }
}

// ///////////////////////////////////////////////////////////////////////////
//
// Repairing, when only one copy of an object exists, and the data of that
// copy does not match the data digest recorded in its object-info.
//
// As nothing corroborates the data of that sole copy, the recorded digest
// is only updated (allowing the object to be recovered onto the other
// OSDs) if 'osd_scrub_repair_digest_from_single_copy' is set.
//
// Three replicas. The clone-30 object is removed from two of them.
// Parameters: is the configuration option set, and the OSD holding the
// sole copy (as the outcome must not depend on the order of the shards).

class TestTScrubberBeSoleCopy
    : public TestTScrubberBe_data_1,
      public ::testing::WithParamInterface<std::tuple<bool, int>> {
 public:
  static constexpr const char* conf_name =
      "osd_scrub_repair_digest_from_single_copy";

  void set_option(bool allow)
  {
    g_ceph_context->_conf.set_val(conf_name, allow ? "true" : "false");
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  void TearDown() override
  {
    set_option(false);
    TestTScrubberBe_data_1::TearDown();
  }

  hobject_t the_clone;

  /// remove the clone-30 object from all but one OSD. For the remaining
  /// copy: have the object-info record a data digest that does not match
  /// the data.
  void leave_a_sole_copy(int sole_osd)
  {
    for (const auto& shard : acting_shards) {
      auto& smap = sbe->faked_smap(shard);
      const auto it = std::find_if(
          smap.objects.begin(), smap.objects.end(),
          [](const auto& o) { return o.first.snap == 0x30; });
      ASSERT_NE(it, smap.objects.end());
      the_clone = it->first;
      if (shard.osd != sole_osd) {
        smap.objects.erase(it);
        continue;
      }
      auto& smobj = it->second;
      ASSERT_TRUE(smobj.digest_present);
      object_info_t oi{smobj.attrs.at(OI_ATTR)};
      oi.set_data_digest(smobj.digest + 1);
      bufferlist bl;
      oi.encode(bl, -1ull);
      smobj.attrs[OI_ATTR] = bl;
    }
  }
};

TEST_P(TestTScrubberBeSoleCopy, data_digest_of_a_sole_copy)
{
  const auto [allowed, sole_osd] = GetParam();
  ASSERT_TRUE(sbe);
  set_option(allowed);
  sbe->update_repair_status(true);
  leave_a_sole_copy(sole_osd);

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  const auto& to_repair = sbe->get_to_repair();
  const auto& fixes = test_scrubber->m_submitted_digest_fixes;
  const auto clone_fixes = std::count_if(
      fixes.begin(), fixes.end(),
      [this](const auto& fx) { return fx.first == the_clone; });
  std::cout << fmt::format(
                   "allowed: {} sole osd: {} primary: {} to-repair: {} "
                   "digest fixes for the clone: {} inconsistencies: {} "
                   "errors logged: {}",
                   allowed, sole_osd, i_am.osd, to_repair.size(), clone_fixes,
                   incons.size(), logger.err_count)
            << std::endl;

  if (allowed) {
    // the recorded digest is fixed, and the sole copy is the source for
    // recovering the object onto the two other OSDs
    EXPECT_EQ(clone_fixes, 1);
    ASSERT_EQ(to_repair.size(), 1u);
    ASSERT_EQ(to_repair.begin()->first, the_clone);
    const auto& obj_repair = to_repair.begin()->second;
    EXPECT_EQ(obj_repair.auth_shard.osd, sole_osd);
    EXPECT_EQ(obj_repair.bad_shards.size(), 2u);
    EXPECT_FALSE(obj_repair.bad_shards.contains(obj_repair.auth_shard));
    EXPECT_EQ(sbe->unrecoverable_objects_count(), 0);
  } else {
    // nothing is fixed, and there is no source to repair from
    EXPECT_EQ(clone_fixes, 0);
    EXPECT_EQ(to_repair.size(), 0u);
    EXPECT_EQ(sbe->unrecoverable_objects_count(), 1);
  }

  // The object itself is always reported. If nothing is to be repaired, and
  // the Primary is one of the OSDs lacking the clone, the snap-set checks
  // (which are then performed on the Primary's own version of the objects)
  // report the missing clone, too.
  const int expected_errs = (allowed || sole_osd == i_am.osd) ? 1 : 2;
  EXPECT_EQ(incons.size(), expected_errs);
  logger.set_expected_err_count(expected_errs);
}

INSTANTIATE_TEST_SUITE_P(
    SoleCopy,
    TestTScrubberBeSoleCopy,
    ::testing::Combine(::testing::Bool(), ::testing::Values(0, 1, 2)));

TEST_F(TestTScrubberBe_data_1, snapmapper_1)
{
  using snap_mapper_op_t = Scrub::snap_mapper_op_t;
  ASSERT_TRUE(sbe);

  // a bogus version of hobj_ms1_snp30 (a clone) snap_ids
  hobject_t hobj_ms1_snp30_inpool = hobject_t{ScrubDatasets::hobj_ms1_snp30};
  hobj_ms1_snp30_inpool.pool = pool_id;
  all_clones_snaps_t bogus_30;
  bogus_30[hobj_ms1_snp30_inpool] = {0x333, 0x666};

  test_scrubber->set_snaps(bogus_30);
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(fix_list.size(), 1);

  // debug - print the fix-list:
  for (const auto& fix : fix_list) {
    std::cout << fmt::format("snapmapper_1: fix {}: {} {}->{}",
			     fix.hoid,
			     (fix.op == snap_mapper_op_t::add ? "add" : "upd"),
			     fix.wrong_snaps,
			     fix.snaps)
	      << std::endl;
  }
  EXPECT_EQ(fix_list[0].hoid, hobj_ms1_snp30_inpool);
  EXPECT_EQ(fix_list[0].snaps, std::set<snapid_t>{0x30});

  EXPECT_EQ(incons.size(), 0);	// no inconsistency
}

// a dataset similar to 'minimal_snaps_configuration',
// but with the hobj_ms1_snp30 clone being modified by a corruption
// function
class TestTScrubberBe_data_2 : public TestTScrubberBe {
 public:
  TestTScrubberBe_data_2() : TestTScrubberBe() {}

  // basic test configuration - 3 OSDs, all involved in the pool
  pool_conf_t pl{3, 3, 3, 3, "rep_pool", pg_pool_t::TYPE_REPLICATED,
                 std::nullopt};

  TestTScrubberBeParams inject_params() override
  {
    std::cout << fmt::format(
		   "{}: injecting params (minimal-snaps + size change)",
		   __func__)
	      << std::endl;
    TestTScrubberBeParams params{
      /* pool_conf */ pl,
      /* real_objs_conf */ ScrubDatasets::minimal_snaps_configuration,
      /*num_osds */ 3};

    // inject a corruption function that will modify osd.0's version of
    // the object
    params.objs_conf.objs[0].corrupt_funcs = &ScrubDatasets::crpt_funcs_set1;
    return params;
  }
};

TEST_F(TestTScrubberBe_data_2, smaps_clone_size)
{
  ASSERT_TRUE(sbe);
  EXPECT_EQ(sbe->get_omap_stats().omap_bytes, 0);
  logger.set_expected_err_count(1);
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(fix_list.size(), 0);  // snap-mapper fix should be empty

  EXPECT_EQ(incons.size(), 1);	// one inconsistency
}


// ///////////////////////////////////////////////////////////////////////////
//
// Selecting the authoritative version by voting.
//
// Three replicas. The clone-30 object held by one of them (the "odd one")
// differs from the versions held by the other two. Whatever the role of
// that odd OSD (and specifically - even if it is the Primary), the version
// held by the other two should be selected as the authoritative one, and
// the odd OSD is the one to be repaired.

enum class odd_one_t {
  newer_version,  ///< a higher object version in the object-info
  size,           ///< both the object size, and the size noted in the o-info
  data_digest,
  user_attr
};

class TestTScrubberBeVote
    : public TestTScrubberBe,
      public ::testing::WithParamInterface<std::tuple<odd_one_t, int>> {
 public:
  TestTScrubberBeVote() : TestTScrubberBe() {}

  pool_conf_t pl{3, 3, 3, 3, "rep_pool", pg_pool_t::TYPE_REPLICATED,
                 std::nullopt};

  CorruptFuncList odd_one_funcs;

  /// the number of replicas (and of OSDs)
  virtual int replicas() const { return 3; }

  static RealObj make_odd(const RealObj& s, odd_one_t what)
  {
    RealObj ret = s;
    switch (what) {
      case odd_one_t::newer_version:
        ret.ghobj.generation = s.ghobj.generation + 1;
        break;
      case odd_one_t::size:
        ret.data.size = s.data.size + 1;
        break;
      case odd_one_t::data_digest:
        ret.data.hash = s.data.hash + 1;
        break;
      case odd_one_t::user_attr:
        ret.data.attrs["_at1k"] = "modified";
        break;
    }
    return ret;
  }

  TestTScrubberBeParams inject_params() override
  {
    const auto [what, odd_osd] = GetParam();
    pl.size = replicas();
    pl.min_size = replicas();
    for (int osd = 0; osd < replicas(); ++osd) {
      if (osd == odd_osd) {
        odd_one_funcs[osd] = [what](const RealObj& s, int) {
          return make_odd(s, what);
        };
      } else {
        odd_one_funcs[osd] = &crpt_do_nothing;
      }
    }

    TestTScrubberBeParams params{
      /* pool_conf */ pl,
      /* real_objs_conf */ ScrubDatasets::minimal_snaps_configuration,
      /*num_osds */ replicas()};
    params.objs_conf.objs[0].corrupt_funcs = &odd_one_funcs;
    return params;
  }
};

TEST_P(TestTScrubberBeVote, odd_replica_is_outvoted)
{
  const auto [what, odd_osd] = GetParam();
  ASSERT_TRUE(sbe);
  std::cout << fmt::format(
                   "odd OSD: {} primary: {}", odd_osd, i_am.osd)
            << std::endl;
  logger.set_expected_err_count(1);
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(fix_list.size(), 0);
  ASSERT_EQ(incons.size(), 1);

  // the odd OSD - and only that OSD - is the one to be repaired, using
  // one of the other two as the source
  const auto& to_repair = sbe->get_to_repair();
  ASSERT_EQ(to_repair.size(), 1);
  const auto& obj_repair = to_repair.begin()->second;
  EXPECT_NE(obj_repair.auth_shard.osd, odd_osd);
  ASSERT_EQ(obj_repair.bad_shards.size(), 1);
  EXPECT_EQ(obj_repair.bad_shards.begin()->osd, odd_osd);

  // and the object-info reported as the selected one is not the odd one
  ASSERT_TRUE(std::holds_alternative<inconsistent_obj_wrapper>(incons[0]));
  const auto& obj_err = std::get<inconsistent_obj_wrapper>(incons[0]);
  int selected_cnt{0};
  for (const auto& [shard, shard_info] : obj_err.shards) {
    if (shard_info.selected_oi) {
      ++selected_cnt;
      EXPECT_NE(shard.osd, odd_osd);
    }
  }
  EXPECT_EQ(selected_cnt, 1);
}

INSTANTIATE_TEST_SUITE_P(
    OddOneOut,
    TestTScrubberBeVote,
    ::testing::Combine(
        ::testing::Values(
            odd_one_t::newer_version, odd_one_t::size, odd_one_t::data_digest,
            odd_one_t::user_attr),
        ::testing::Values(0, 1, 2)));


// Only two replicas, holding different versions of the clone-30 object.
// No majority to be found. Thus:
// - if the two differ in their object version: the newer one is selected;
// - otherwise: the version held by the Primary is the one selected.

class TestTScrubberBeTwoCopies : public TestTScrubberBeVote {
 public:
  int replicas() const override { return 2; }
};

TEST_P(TestTScrubberBeTwoCopies, newest_then_primary)
{
  const auto [what, odd_osd] = GetParam();
  ASSERT_TRUE(sbe);
  const int other_osd = 1 - odd_osd;
  const int expected_auth =
      (what == odd_one_t::newer_version) ? odd_osd : i_am.osd;
  const int expected_bad = 1 - expected_auth;
  std::cout << fmt::format(
                   "odd OSD: {} other: {} primary: {} expected auth: {}",
                   odd_osd, other_osd, i_am.osd, expected_auth)
            << std::endl;
  logger.set_expected_err_count(1);
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  ASSERT_EQ(incons.size(), 1);

  const auto& to_repair = sbe->get_to_repair();
  ASSERT_EQ(to_repair.size(), 1);
  const auto& obj_repair = to_repair.begin()->second;
  EXPECT_EQ(obj_repair.auth_shard.osd, expected_auth);
  ASSERT_EQ(obj_repair.bad_shards.size(), 1);
  EXPECT_EQ(obj_repair.bad_shards.begin()->osd, expected_bad);

  ASSERT_TRUE(std::holds_alternative<inconsistent_obj_wrapper>(incons[0]));
  const auto& obj_err = std::get<inconsistent_obj_wrapper>(incons[0]);
  int selected_cnt{0};
  for (const auto& [shard, shard_info] : obj_err.shards) {
    if (shard_info.selected_oi) {
      ++selected_cnt;
      EXPECT_EQ(shard.osd, expected_auth);
    }
  }
  EXPECT_EQ(selected_cnt, 1);
}

INSTANTIATE_TEST_SUITE_P(
    TwoCopies,
    TestTScrubberBeTwoCopies,
    // (not testing odd_one_t::size here: a clone of the wrong size, if
    // selected, is also reported as not matching the snapset)
    ::testing::Combine(
        ::testing::Values(
            odd_one_t::newer_version, odd_one_t::data_digest,
            odd_one_t::user_attr),
        ::testing::Values(0, 1)));


// ///////////////////////////////////////////////////////////////////////////
//
// Ties: no single "most common" value among three (or four) replicas.

/// a fixture in which each OSD holds its own variant of the clone-30 object
class TestTScrubberBePerOsd : public TestTScrubberBe {
 public:
  TestTScrubberBePerOsd() : TestTScrubberBe() {}

  pool_conf_t pl{3, 3, 3, 3, "rep_pool", pg_pool_t::TYPE_REPLICATED,
                 std::nullopt};
  CorruptFuncList per_osd_funcs;

  virtual int replicas() const { return 3; }

  /// the version of the object to be held by this specific OSD
  virtual RealObj variant_for(const RealObj& s, int osd) const = 0;

  TestTScrubberBeParams inject_params() override
  {
    pl.size = replicas();
    pl.min_size = replicas();
    for (int osd = 0; osd < replicas(); ++osd) {
      per_osd_funcs[osd] = [this](const RealObj& s, int osd_num) {
        return variant_for(s, osd_num);
      };
    }
    TestTScrubberBeParams params{
      /* pool_conf */ pl,
      /* real_objs_conf */ ScrubDatasets::minimal_snaps_configuration,
      /*num_osds */ replicas()};
    params.objs_conf.objs[0].corrupt_funcs = &per_osd_funcs;
    return params;
  }

  /// verify the selected auth, and the set of OSDs to be repaired
  void expect_selection(int expected_auth, const std::set<int>& expected_bad)
  {
    logger.set_expected_err_count(1);
    auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
    ASSERT_EQ(incons.size(), 1);

    const auto& to_repair = sbe->get_to_repair();
    ASSERT_EQ(to_repair.size(), 1u);
    const auto& obj_repair = to_repair.begin()->second;
    std::set<int> bad_osds;
    for (const auto& shard : obj_repair.bad_shards) {
      bad_osds.insert(shard.osd);
    }
    std::cout << fmt::format(
                     "primary: {} selected: {} to repair: {}", i_am.osd,
                     obj_repair.auth_shard.osd, bad_osds)
              << std::endl;
    EXPECT_EQ(obj_repair.auth_shard.osd, expected_auth);
    EXPECT_EQ(bad_osds, expected_bad);
  }

  /// all OSDs but those in the same group as the Primary
  std::set<int> all_but(const std::set<int>& good) const
  {
    std::set<int> ret;
    for (int osd = 0; osd < replicas(); ++osd) {
      if (!good.contains(osd)) {
        ret.insert(osd);
      }
    }
    return ret;
  }
};

// three replicas, each with a different value for a user attribute: the
// version held by the Primary is selected.
class TestTScrubberBeTieAttr3 : public TestTScrubberBePerOsd {
 public:
  RealObj variant_for(const RealObj& s, int osd) const override
  {
    RealObj ret = s;
    ret.data.attrs["_at1k"] = fmt::format("value-of-osd-{}", osd);
    return ret;
  }
};

TEST_F(TestTScrubberBeTieAttr3, primary_wins_a_three_way_tie)
{
  ASSERT_TRUE(sbe);
  expect_selection(i_am.osd, all_but({i_am.osd}));
}

// three replicas, each holding a different version of the object: the
// newest version is selected, whether held by the Primary or not.
class TestTScrubberBeTieVersion3 : public TestTScrubberBePerOsd {
 public:
  RealObj variant_for(const RealObj& s, int osd) const override
  {
    RealObj ret = s;
    // (OSD 2 holds the newest one)
    ret.ghobj.generation = s.ghobj.generation + osd + 1;
    return ret;
  }
};

TEST_F(TestTScrubberBeTieVersion3, newest_wins_a_three_way_tie)
{
  ASSERT_TRUE(sbe);
  expect_selection(2, {0, 1});
}

// four replicas, split 2:2 on the value of a user attribute: the version
// held by the Primary (and by one other OSD) is selected.
class TestTScrubberBeTieAttr4 : public TestTScrubberBePerOsd {
 public:
  int replicas() const override { return 4; }

  RealObj variant_for(const RealObj& s, int osd) const override
  {
    RealObj ret = s;
    ret.data.attrs["_at1k"] = (osd < 2) ? "group-a" : "group-b";
    return ret;
  }
};

TEST_F(TestTScrubberBeTieAttr4, primary_group_wins_a_two_two_tie)
{
  ASSERT_TRUE(sbe);
  const std::set<int> primary_group =
      (i_am.osd < 2) ? std::set<int>{0, 1} : std::set<int>{2, 3};
  expect_selection(i_am.osd, all_but(primary_group));
}

// ///////////////////////////////////////////////////////////////////////////
//
// The two tiers of candidates: a version of the object that is readable,
// but not self-consistent, is only considered if there is no "clean"
// version.
//
// Three replicas. The scrub maps are modified after being created: one OSD
// (the test parameter) is treated differently from the other two.

class TestTScrubberBeTiers : public TestTScrubberBe_data_1,
                             public ::testing::WithParamInterface<int> {
 public:
  hobject_t the_clone;

  /// the clone-30 object in the scrub map of a specific OSD
  ScrubMap::object& clone_on(const pg_shard_t& shard)
  {
    auto& smap = sbe->faked_smap(shard);
    const auto it = std::find_if(
        smap.objects.begin(), smap.objects.end(),
        [](const auto& o) { return o.first.snap == 0x30; });
    ceph_assert(it != smap.objects.end());
    the_clone = it->first;
    return it->second;
  }

  /// the on-disk size no longer matches the size noted in the object-info
  void wrong_size(ScrubMap::object& smobj) { smobj.size += 1; }

  /// the object-info now records a data digest - one that does not match
  /// the data
  void wrong_recorded_digest(ScrubMap::object& smobj)
  {
    ceph_assert(smobj.digest_present);
    object_info_t oi{smobj.attrs.at(OI_ATTR)};
    oi.set_data_digest(smobj.digest + 1);
    bufferlist bl;
    oi.encode(bl, -1ull);
    smobj.attrs[OI_ATTR] = bl;
  }

  /// the OSD reported as holding the selected object-info (-1 if none)
  int selected_osd(const inconsistent_objs_t& incons) const
  {
    int selected{-1};
    for (const auto& w : incons) {
      if (const auto* obj_err = std::get_if<inconsistent_obj_wrapper>(&w)) {
        for (const auto& [shard, shard_info] : obj_err->shards) {
          if (shard_info.selected_oi) {
            selected = shard.osd;
          }
        }
      }
    }
    return selected;
  }
};

// One clean version, and two that are not self-consistent (a wrong size).
// The two "damaged" versions are identical, and form a majority. Still -
// the clean version is the one selected, and the other two are repaired.
TEST_P(TestTScrubberBeTiers, clean_version_beats_a_damaged_majority)
{
  const int clean_osd = GetParam();
  ASSERT_TRUE(sbe);
  for (const auto& shard : acting_shards) {
    if (shard.osd != clean_osd) {
      wrong_size(clone_on(shard));
    }
  }

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
  std::cout << fmt::format(
                   "clean osd: {} primary: {} selected: {} inconsistencies: "
                   "{} errors logged: {}",
                   clean_osd, i_am.osd, selected_osd(incons), incons.size(),
                   logger.err_count)
            << std::endl;

  EXPECT_EQ(selected_osd(incons), clean_osd);
  const auto& to_repair = sbe->get_to_repair();
  ASSERT_EQ(to_repair.size(), 1u);
  const auto& obj_repair = to_repair.begin()->second;
  EXPECT_EQ(obj_repair.auth_shard.osd, clean_osd);
  EXPECT_EQ(obj_repair.bad_shards.size(), 2u);
  EXPECT_FALSE(obj_repair.bad_shards.contains(obj_repair.auth_shard));
  EXPECT_EQ(sbe->unrecoverable_objects_count(), 0);
  // one inconsistent object, and two cluster-log errors (the same
  // outcome, whichever OSD holds the clean version)
  EXPECT_EQ(incons.size(), 1);
  logger.set_expected_err_count(2);
}

// No clean version: all three are of the wrong size, and two of them also
// do not match the data digest recorded in their object-info.
// The least damaged version is the one selected - but only for reporting:
// a damaged version is never a source for repair.
TEST_P(TestTScrubberBeTiers, least_damaged_version_is_reported_not_used)
{
  const int least_damaged_osd = GetParam();
  ASSERT_TRUE(sbe);
  for (const auto& shard : acting_shards) {
    auto& smobj = clone_on(shard);
    wrong_size(smobj);
    if (shard.osd != least_damaged_osd) {
      wrong_recorded_digest(smobj);
    }
  }

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
  std::cout << fmt::format(
                   "least damaged osd: {} primary: {} selected: {} "
                   "inconsistencies: {} errors logged: {}",
                   least_damaged_osd, i_am.osd, selected_osd(incons),
                   incons.size(), logger.err_count)
            << std::endl;

  EXPECT_EQ(selected_osd(incons), least_damaged_osd);
  EXPECT_EQ(sbe->get_to_repair().size(), 0u);
  EXPECT_EQ(sbe->unrecoverable_objects_count(), 1);
  // (the same outcome, whichever OSD holds the least damaged version)
  EXPECT_EQ(incons.size(), 3);
  logger.set_expected_err_count(3);
}

INSTANTIATE_TEST_SUITE_P(
    Tiers,
    TestTScrubberBeTiers,
    ::testing::Values(0, 1, 2));

class TestTScrubberBeECCorruptShards : public TestTScrubberBe {
 private:
  int seed;

 protected:
  std::mt19937 rng;
  int8_t k;
  int8_t m;
  int m_chunk_size = 4;

 public:
  TestTScrubberBeECCorruptShards()
      : TestTScrubberBe(),
        seed(time(0)),
        rng(seed),
        k((rng() % 10) + 2),
        m((rng() % std::min(k - 1, 4)) + 1) {
    std::cout << "Using seed " << seed << std::endl;
  }

  std::size_t m_expected_inconsistencies = 0;
  std::size_t m_expected_error_count = 0;

  // basic test configuration - 3 OSDs, all involved in the pool
  erasure_code_profile_conf_t ec_profile{
      "scrub_ec_profile",
      {{"k", fmt::format("{}", k)},
       {"m", fmt::format("{}", m)},
       {"plugin", "isa"},
       {"technique", "reed_sol_van"},
       {"stripe_unit", fmt::format("{}", m_chunk_size)}}};

  pool_conf_t pl{3,         3, k + m, k + 1, "ec_pool", pg_pool_t::TYPE_ERASURE,
                 ec_profile};

  TestTScrubberBeParams inject_params() override {
    std::cout << fmt::format(
                     "{}: injecting params (minimal-snaps + size change)",
                     __func__)
              << std::endl;
    TestTScrubberBeParams params{
        /* pool_conf */ pl,
        /* real_objs_conf */
        ScrubGenerator::make_erasure_code_configuration(k, m),
        /*num_osds */ k + m};

    return params;
  }

  void ec_set_stripe_info() override
  {
    test_pg->set_stripe_info(k, m, k * m_chunk_size, &test_pg->m_pool->info);
  }

  void use_k_m(int8_t new_k, int8_t new_m) {
    k = new_k;
    m = new_m;
    ec_profile.erasure_code_profile["k"] = fmt::format("{}", k);
    ec_profile.erasure_code_profile["m"] = fmt::format("{}", m);
    pl.size = k + m;
    pl.min_size = k + 1;
    pl.erasure_code_profile = ec_profile;
  }
};

class TestTScrubberBeECNoCorruptShards : public TestTScrubberBeECCorruptShards {
 public:
  TestTScrubberBeECNoCorruptShards() : TestTScrubberBeECCorruptShards() {}
};

TEST_F(TestTScrubberBeECNoCorruptShards, ec_parity_inconsistency) {
  ASSERT_TRUE(sbe);  // Assert we have a scrubber backend
  logger.set_expected_err_count(
      0);  // Set the number of errors we expect to see

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(incons.size(), 0);
}

// A deep scrub of a legacy erasure coded pool, without allow_ec_optimizations,
// must not ask for the stripe info, which the legacy backend does not have
class TestTScrubberBeECLegacy : public TestTScrubberBeECCorruptShards {
 public:
  TestTScrubberBeECLegacy() : TestTScrubberBeECCorruptShards() {
    pl.ec_optimizations = false;
  }
};

TEST_F(TestTScrubberBeECLegacy, deep_scrub_without_stripe_info) {
  ASSERT_TRUE(sbe);
  logger.set_expected_err_count(0);

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(incons.size(), 0);
}

class TestTScrubberBeECSingleCorruptDataShard
    : public TestTScrubberBeECCorruptShards {
 public:
  TestTScrubberBeECSingleCorruptDataShard()
      : TestTScrubberBeECCorruptShards() {}

  TestTScrubberBeParams inject_params() override {
    TestTScrubberBeParams params =
        TestTScrubberBeECCorruptShards::inject_params();
    corrupt_funcs = make_erasure_code_hash_corruption_functions(k + m);
    params.objs_conf.objs[(rng() % k)].corrupt_funcs = &corrupt_funcs;
    return params;
  }

 private:
  CorruptFuncList corrupt_funcs;
};

TEST_F(TestTScrubberBeECSingleCorruptDataShard, ec_parity_inconsistency) {
  ASSERT_TRUE(sbe);  // Assert we have a scrubber backend
  logger.set_expected_err_count(
      1);  // Set the number of errors we expect to see

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(incons.size(), 1);
}

class TestTScrubberBeECCorruptParityShard
    : public TestTScrubberBeECCorruptShards {
 public:
  TestTScrubberBeECCorruptParityShard() : TestTScrubberBeECCorruptShards() {}

  TestTScrubberBeParams inject_params() override {
    TestTScrubberBeParams params =
        TestTScrubberBeECCorruptShards::inject_params();
    corrupt_funcs = make_erasure_code_hash_corruption_functions(k + m);
    params.objs_conf.objs[k].corrupt_funcs = &corrupt_funcs;
    return params;
  }

 private:
  CorruptFuncList corrupt_funcs;
};

TEST_F(TestTScrubberBeECCorruptParityShard, ec_parity_inconsistency) {
  ASSERT_TRUE(sbe);  // Assert we have a scrubber backend
  logger.set_expected_err_count(
      1);  // Set the number of errors we expect to see

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(incons.size(), 1);
}

// EC stretch pool with two zones, so each relative shard has one copy per zone.
class TestTScrubberBeECStretch : public TestTScrubberBeECCorruptShards {
 protected:
  int num_zones = 2;

 public:
  TestTScrubberBeParams inject_params() override {
    TestTScrubberBeParams params =
        TestTScrubberBeECCorruptShards::inject_params();
    params.pool_conf.size = num_zones * (k + m);
    params.objs_conf =
        ScrubGenerator::make_erasure_code_configuration(k, m, num_zones);
    params.num_osds = num_zones * (k + m);
    return params;
  }

  void ec_set_stripe_info() override {
    test_pg->m_pool->info.num_zones = num_zones;
    TestTScrubberBeECCorruptShards::ec_set_stripe_info();
  }

  pg_shard_t pg_shard_of(shard_id_t shard) const {
    auto it = std::find_if(acting_shards.begin(), acting_shards.end(),
                           [shard](pg_shard_t s) { return s.shard == shard; });
    ceph_assert(it != acting_shards.end());
    return *it;
  }

  void corrupt_digest(pg_shard_t pg_shard) {
    for (auto& [ho, obj] : sbe->faked_smap(pg_shard).objects) {
      obj.digest += 1;
    }
  }

  // One inconsistent object, whose only shard error is on the corrupt copy;
  // deep errors count the object and that copy.
  void expect_only_copy_inconsistent(pg_shard_t corrupt) {
    logger.set_expected_err_count(1);
    auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
    ASSERT_EQ(1u, incons.size()) << "corrupted " << corrupt;
    const auto& obj = std::get<inconsistent_obj_wrapper>(incons.front());
    for (const auto& [osd_shard, shard] : obj.shards) {
      EXPECT_EQ(osd_shard.osd == corrupt.osd, shard.has_ec_hash_error())
          << "osd " << osd_shard.osd << ", corrupted " << corrupt;
    }
    EXPECT_EQ(2, sbe->get_error_counts().deep_errors);
  }
};

// Both zones hold identical shards: a deep scrub is clean.
TEST_F(TestTScrubberBeECStretch, no_corruption) {
  ASSERT_EQ(2u * (k + m), acting_shards.size());
  logger.set_expected_err_count(0);
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
  EXPECT_EQ(0u, incons.size());
}

// The copy of a data shard that the scrub compares first is corrupt.
TEST_F(TestTScrubberBeECStretch, corrupt_first_seen_zone_copy) {
  pg_shard_t first = std::min(pg_shard_of(shard_id_t(0)),
                              pg_shard_of(shard_id_t(k + m)));
  corrupt_digest(first);
  expect_only_copy_inconsistent(first);
}

// Only the copy of a data shard that the scrub compares second is corrupt:
// the cross-zone CRC mismatch must still be reported.
TEST_F(TestTScrubberBeECStretch, corrupt_second_seen_zone_copy) {
  pg_shard_t second = std::max(pg_shard_of(shard_id_t(0)),
                               pg_shard_of(shard_id_t(k + m)));
  corrupt_digest(second);
  expect_only_copy_inconsistent(second);
}

class TestTScrubberBeECStretchM2 : public TestTScrubberBeECStretch {
 public:
  TestTScrubberBeECStretchM2() { use_k_m(2, 2); }
};

// The zone-0 copy of the last parity shard is corrupt. The CRC check of a
// zone's stripe covers only the first parity shard, so both zones look
// consistent and neither copy can be trusted: both are reported, so that
// repair rebuilds them from the data shards rather than copying zone 0's.
TEST_F(TestTScrubberBeECStretchM2, corrupt_last_parity_copy_in_first_zone) {
  const pg_shard_t corrupt = pg_shard_of(shard_id_t(k + m - 1));
  const pg_shard_t good = pg_shard_of(shard_id_t(2 * (k + m) - 1));
  corrupt_digest(corrupt);
  logger.set_expected_err_count(1);
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
  ASSERT_EQ(1u, incons.size());
  const auto& obj = std::get<inconsistent_obj_wrapper>(incons.front());
  for (const auto& [osd_shard, shard] : obj.shards) {
    EXPECT_EQ(osd_shard.osd == corrupt.osd || osd_shard.osd == good.osd,
              shard.has_ec_hash_error())
        << "osd " << osd_shard.osd << ", corrupted " << corrupt;
  }
}

// A plugin that cannot encode and decode CRCs, as jerasure's FastEC
// technique cannot, gives no coding check of a zone's stripe, but the copies
// of a shard in the two zones must still match.
class TestTScrubberBeECStretchNoCrc : public TestTScrubberBeECStretch {
 public:
  void ec_set_stripe_info() override {
    test_pg->ec_crc_encode_decode = false;
    TestTScrubberBeECStretch::ec_set_stripe_info();
  }
};

TEST_F(TestTScrubberBeECStretchNoCrc, no_corruption) {
  logger.set_expected_err_count(0);
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
  EXPECT_EQ(0u, incons.size());
}

// Nothing shows which copy is good, so both copies are reported and repair
// rebuilds both.
TEST_F(TestTScrubberBeECStretchNoCrc, corrupt_zone_copy) {
  const pg_shard_t corrupt = pg_shard_of(shard_id_t(0));
  const pg_shard_t other = pg_shard_of(shard_id_t(k + m));
  corrupt_digest(corrupt);
  logger.set_expected_err_count(1);
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
  ASSERT_EQ(1u, incons.size());
  const auto& obj = std::get<inconsistent_obj_wrapper>(incons.front());
  for (const auto& [osd_shard, shard] : obj.shards) {
    EXPECT_EQ(osd_shard.osd == corrupt.osd || osd_shard.osd == other.osd,
              shard.has_ec_hash_error())
        << "osd " << osd_shard.osd << ", corrupted " << corrupt;
  }
}

class TestTScrubberBeECStretch3 : public TestTScrubberBeECStretch {
 public:
  TestTScrubberBeECStretch3() { num_zones = 3; }
};

// The zone-0 copy of the last parity shard is corrupt. With m >= 2 the decode
// check never uses that shard, so only the other zones' copies can show it.
TEST_F(TestTScrubberBeECStretch3, corrupt_parity_copy_in_first_zone) {
  pg_shard_t corrupt = pg_shard_of(shard_id_t(k + m - 1));
  corrupt_digest(corrupt);
  expect_only_copy_inconsistent(corrupt);
}

// ///////////////////////////////////////////////////////////////////////////
// Guards against phantom scrub errors from non-primary shards.
//
// When any shard has an inconsistency (e.g. wrong OI version from a
// rollback bug), note_object_to_repair() replaces the m_cleaned_meta_map
// entry with data from peers.back().  If peers.back() is a non-primary
// shard, scrub_snapshot_metadata() can produce phantom errors because it
// evaluates the replacement using the primary's shard_id:
//
//   - Phantom "on disk size ... does not match": the non-primary shard's
//     on-disk size differs from the primary shard's expected size (only
//     for non-stripe-aligned objects where shards have different sizes).
//   - Phantom "no 'snapset' attr": non-primary shards don't carry SS_ATTR.
//
// The fix (excluding non-primary shards from auth_list in match_in_shards)
// ensures peers.back() is always a primary-capable shard.  These tests
// verify that only the genuine error is reported — no phantom size
// mismatch and no phantom snapset error.
//
// Test fixture: k=4, m=2 optimised EC pool (via TestTScrubberBe).
//   Non-primary shards: 1, 2, 3.  Primary-capable: 0, 4, 5.
//   Acting set arranged so that without the fix, peers.back() would be a
//   non-primary shard with a different expected size from shard 0.
// ///////////////////////////////////////////////////////////////////////////

// TestPg subclass that models per-shard on-disk sizes for k=4, m=2 EC.
// The base TestPg::logical_to_ondisk_size() returns logical_size unchanged,
// which cannot model different shard sizes needed to trigger the size phantom.
class ECOptimisedPg : public TestPg {
 public:
  using TestPg::TestPg;

  static constexpr uint64_t K            = 4;
  static constexpr uint64_t CHUNK_SIZE   = 16384;
  static constexpr uint64_t STRIPE_WIDTH = K * CHUNK_SIZE;
  static constexpr uint64_t ALIGN        = 4096;

  static uint64_t align_next(uint64_t val) {
    return (val + ALIGN - 1) / ALIGN * ALIGN;
  }

  static uint64_t shard_size(uint64_t oi_size, uint64_t raw_shard) {
    if (raw_shard >= K) raw_shard = 0;
    uint64_t remainder  = oi_size % STRIPE_WIDTH;
    uint64_t full_part  = (oi_size - remainder) / K;
    uint64_t partial    = 0;
    if (remainder > raw_shard * CHUNK_SIZE) {
      partial = remainder - raw_shard * CHUNK_SIZE;
      if (partial > CHUNK_SIZE) partial = CHUNK_SIZE;
    }
    return align_next(full_part + partial);
  }

  static uint64_t raw(shard_id_t s) { return static_cast<uint64_t>(int8_t(s)); }

  uint64_t logical_to_ondisk_size(uint64_t logical_size,
                                  shard_id_t shard_id,
                                  bool object_is_legacy_ec) const final {
    if (object_is_legacy_ec) {
      uint64_t chunks = (logical_size + STRIPE_WIDTH - 1) / STRIPE_WIDTH;
      return chunks * CHUNK_SIZE;
    }
    return shard_size(logical_size, raw(shard_id));
  }
};

class TestPhantomScrubErrors : public TestTScrubberBe {
 public:
  static pg_shard_t PS(int osd, int shard) {
    return pg_shard_t{osd, shard_id_t{static_cast<int8_t>(shard)}};
  }

  hobject_t head_hobj;
  std::unique_ptr<ECOptimisedPg> ec_test_pg;

  pool_conf_t pl{
    32, 32, 6, 5, "test_ec_pool", pg_pool_t::TYPE_ERASURE,
    erasure_code_profile_conf_t{
      "test_ec_profile",
      {{"k", "4"}, {"m", "2"}, {"plugin", "isa"},
       {"technique", "reed_sol_van"}, {"stripe_unit", "16384"}}},
    {shard_id_t{1}, shard_id_t{2}, shard_id_t{3}}
  };

  // Not used — build_scenario() drives setup directly.
  TestTScrubberBeParams inject_params() override { return {}; }

  // Override SetUp to skip the ScrubGenerator pipeline.
  // Each test calls build_scenario() explicitly.
  void SetUp() override { logger.err_count = 0; }

  // Build the test scenario.  |bug_shard| is the non-primary shard that
  // gets the wrong OI version.  |oi_size| controls whether shards have
  // different expected sizes.
  void build_scenario(int bug_shard, uint64_t oi_size);
};

void TestPhantomScrubErrors::build_scenario(int bug_shard, uint64_t oi_size)
{
  logger.err_count = 0;

  // Use TestTScrubberBe::setup_map() for OSDMap + pool creation
  osdmap = setup_map(6, pl);
  pool_id = osdmap->lookup_pg_pool_name("test_ec_pool");
  const pg_pool_t* pinfo = osdmap->get_pg_pool(pool_id);
  pool = std::make_shared<PGPool>(osdmap, pool_id, *pinfo, "test_ec_pool");

  // Acting set: arranged so that the highest pg_shard_t (by osd, shard)
  // among the non-primary shards is shard 3 on osd.5.  This makes shard 3
  // the peers.back() candidate when another non-primary shard has errors.
  i_am = PS(1, 0);
  acting_shards = {
    PS(1, 0),  // shard 0: primary-capable
    PS(5, 1),  // shard 1: non-primary
    PS(4, 2),  // shard 2: non-primary
    PS(5, 3),  // shard 3: non-primary (highest pg_shard_t among non-primary)
    PS(3, 4),  // shard 4: parity, primary-capable
    PS(2, 5),  // shard 5: parity, primary-capable
  };

  spg = spg_t{pg_t{0xe, static_cast<uint64_t>(pool_id)}, shard_id_t{0}};
  info.pgid = spg;
  info.last_user_version = 1;
  info.last_backfill = hobject_t::get_max();

  test_scrubber = std::make_unique<TestScrubber>(spg, osdmap, logger);
  ec_test_pg = std::make_unique<ECOptimisedPg>(pool, info, i_am);
  ec_test_pg->set_stripe_info(4, 2, 65536, &pool->info);

  sbe = std::make_unique<TestScrubBackend>(
      *test_scrubber, *ec_test_pg, i_am,
      /*repair=*/false, scrub_level_t::deep, acting_shards);
  sbe->new_chunk();

  head_hobj = hobject_t{
    object_t{"test_object"}, "", CEPH_NOSNAP,
    0x12345678u, static_cast<int64_t>(pool_id), ""};

  const eversion_t head_ver  {10, 100};
  const eversion_t prior_ver {10,  99};
  const eversion_t sv1       { 8,  80};
  const eversion_t sv2       { 7,  70};
  const eversion_t sv3       { 6,  60};

  std::map<shard_id_t, eversion_t> auth_shard_versions{
    {shard_id_t{1}, sv1}, {shard_id_t{2}, sv2}, {shard_id_t{3}, sv3},
  };
  std::map<int, eversion_t> correct_sv{{1, sv1}, {2, sv2}, {3, sv3}};

  bufferlist oi_auth = ScrubGenerator::encode_object_info(
      head_hobj, head_ver, oi_size, prior_ver, auth_shard_versions);

  SnapSet ss;
  ss.seq = 0;
  bufferlist ss_bl;
  encode(ss, ss_bl);

  auto insert_smap = [&](pg_shard_t ps, uint64_t size, bufferlist oi_bl,
                         bool has_ss) {
    ScrubMap smap;
    smap.valid_through = eversion_t{1, 1};
    smap.incr_since    = eversion_t{1, 1};
    ScrubMap::object& obj = smap.objects[head_hobj];
    obj.size = size;
    obj.attrs[OI_ATTR] = oi_bl;
    if (has_ss) obj.attrs[SS_ATTR] = ss_bl;
    sbe->insert_faked_smap(ps, smap);
  };

  // Primary-capable shards: correct auth OI, correct size, have SS_ATTR
  insert_smap(PS(1, 0), ECOptimisedPg::shard_size(oi_size, 0), oi_auth, true);
  insert_smap(PS(3, 4), ECOptimisedPg::shard_size(oi_size, 4), oi_auth, true);
  insert_smap(PS(2, 5), ECOptimisedPg::shard_size(oi_size, 5), oi_auth, true);

  // Non-primary shards: correct on-disk sizes, no SS_ATTR.
  // One shard gets the wrong OI version (head_ver instead of its stale
  // version) to simulate the rollback bug.
  const pg_shard_t np_shards[] = {PS(5, 1), PS(4, 2), PS(5, 3)};
  for (int s : {1, 2, 3}) {
    eversion_t ver = (s == bug_shard) ? head_ver : correct_sv[s];
    bufferlist oi_bl = ScrubGenerator::encode_object_info(
        head_hobj, ver, oi_size, prior_ver,
        (s == bug_shard) ? auth_shard_versions
                         : std::map<shard_id_t, eversion_t>{});
    insert_smap(np_shards[s - 1], ECOptimisedPg::shard_size(oi_size, s),
                oi_bl, false);
  }
}

// ---------------------------------------------------------------------------
// Non-stripe-aligned object: guards against both phantom size mismatch
// and phantom snapset error.
//
// oi_size=4050944: shard 3 on-disk size (1003520) differs from shard 0
// (1015808).  A version error on shard 1 would (without the fix) cause
// peers.back() = shard 3, leading to:
//   - phantom "on disk size ... does not match" (1003520 vs 1015808)
//   - phantom "no 'snapset' attr" (shard 3 has no SS_ATTR)
//
// With the fix, only the genuine version-mismatch error should be reported.
// ---------------------------------------------------------------------------
TEST_F(TestPhantomScrubErrors, nonprimary_version_error_causes_phantom_size_and_snapset)
{
  build_scenario(/*bug_shard=*/1, /*oi_size=*/4050944);
  ASSERT_TRUE(sbe);

  logger.set_expected_err_count(1);

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(fix_list.size(), 0u);
  EXPECT_EQ(incons.size(), 1u);

  bool found_obj_inconsistency = false;
  bool found_snapset_phantom   = false;
  bool found_size_phantom      = false;
  for (const auto& w : incons) {
    if (std::holds_alternative<inconsistent_obj_wrapper>(w))
      found_obj_inconsistency = true;
    if (auto* s = std::get_if<inconsistent_snapset_wrapper>(&w)) {
      if (s->snapset_missing())
        found_snapset_phantom = true;
      if (s->size_mismatch())
        found_size_phantom = true;
    }
  }

  EXPECT_TRUE(found_obj_inconsistency)
    << "Expected version-mismatch error on the bug shard";
  EXPECT_FALSE(found_snapset_phantom)
    << "Phantom 'no snapset attr': non-primary shard used as "
       "m_cleaned_meta_map source lacks SS_ATTR";
  EXPECT_FALSE(found_size_phantom)
    << "Phantom size mismatch: non-primary shard's on-disk size evaluated "
       "against primary shard's expected size in scrub_snapshot_metadata";

  // the version held by the Primary is the one all others are compared
  // to, and the one handed to the snapshot-metadata scrub. Only the
  // shard with the wrong object-info version is to be repaired.
  const auto& to_repair = sbe->get_to_repair();
  ASSERT_EQ(to_repair.size(), 1u);
  EXPECT_EQ(to_repair.begin()->second.auth_shard, i_am);
  EXPECT_EQ(
      to_repair.begin()->second.bad_shards, (std::set<pg_shard_t>{PS(5, 1)}));
}

// ---------------------------------------------------------------------------
// Stripe-aligned object: guards against the phantom snapset error.
//
// oi_size=65536 (one full stripe): all shards have the same on-disk size,
// so even without the fix, no phantom size mismatch would occur.  But
// without the fix, the phantom "no 'snapset' attr" would still fire
// because the non-primary replacement shard lacks SS_ATTR regardless of
// its on-disk size.
//
// With the fix, only the genuine version-mismatch error should be reported.
// ---------------------------------------------------------------------------
TEST_F(TestPhantomScrubErrors, stripe_aligned_no_phantom_size_but_phantom_snapset)
{
  build_scenario(/*bug_shard=*/1, /*oi_size=*/65536);
  ASSERT_TRUE(sbe);

  logger.set_expected_err_count(1);

  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);

  EXPECT_EQ(fix_list.size(), 0u);
  EXPECT_EQ(incons.size(), 1u);

  bool found_obj_inconsistency = false;
  bool found_snapset_phantom   = false;
  bool found_size_phantom      = false;
  for (const auto& w : incons) {
    if (std::holds_alternative<inconsistent_obj_wrapper>(w))
      found_obj_inconsistency = true;
    if (auto* s = std::get_if<inconsistent_snapset_wrapper>(&w)) {
      if (s->snapset_missing())
        found_snapset_phantom = true;
      if (s->size_mismatch())
        found_size_phantom = true;
    }
  }

  EXPECT_TRUE(found_obj_inconsistency)
    << "Expected version-mismatch error on the bug shard";
  EXPECT_FALSE(found_snapset_phantom)
    << "Phantom 'no snapset attr': still fires for stripe-aligned objects "
       "because the non-primary source lacks SS_ATTR regardless of size";
  EXPECT_FALSE(found_size_phantom)
    << "No size phantom expected: all shards have the same on-disk size "
       "for a stripe-aligned object";

  // the version held by the Primary is the one all others are compared
  // to, and the one handed to the snapshot-metadata scrub. Only the
  // shard with the wrong object-info version is to be repaired.
  const auto& to_repair = sbe->get_to_repair();
  ASSERT_EQ(to_repair.size(), 1u);
  EXPECT_EQ(to_repair.begin()->second.auth_shard, i_am);
  EXPECT_EQ(
      to_repair.begin()->second.bad_shards, (std::set<pg_shard_t>{PS(5, 1)}));
}

// ---------------------------------------------------------------------------
// The Primary is the damaged one: its object-info differs from the one held
// by the two other primary-capable shards (the parity shards).
//
// The two parity shards outvote the Primary. One of them - never one of the
// non-primary shards, and not the Primary - is the source for the repair
// (and for the snapshot-metadata scrub). The Primary is the shard to be
// repaired.
// ---------------------------------------------------------------------------
TEST_F(TestPhantomScrubErrors, primary_outvoted_by_the_parity_shards)
{
  // no "bug shard": all non-primary shards hold their expected versions.
  // A stripe-aligned object: all shards are of the same size.
  build_scenario(/*bug_shard=*/0, /*oi_size=*/65536);
  ASSERT_TRUE(sbe);

  // the Primary: an older version of the object-info
  sbe->faked_smap(i_am).objects[head_hobj].attrs[OI_ATTR] =
      ScrubGenerator::encode_object_info(
          head_hobj, eversion_t{10, 99}, 65536, eversion_t{10, 98}, {});

  logger.set_expected_err_count(1);
  auto [incons, fix_list] = sbe->scrub_compare_maps(true, *test_scrubber);
  EXPECT_EQ(fix_list.size(), 0u);

  const auto& to_repair = sbe->get_to_repair();
  ASSERT_EQ(to_repair.size(), 1u);
  const auto& obj_repair = to_repair.begin()->second;
  std::cout << fmt::format(
                   "source: {} to repair: {} inconsistencies: {}",
                   obj_repair.auth_shard, obj_repair.bad_shards, incons.size())
            << std::endl;
  EXPECT_TRUE(
      obj_repair.auth_shard == PS(3, 4) || obj_repair.auth_shard == PS(2, 5));
  EXPECT_EQ(obj_repair.bad_shards, (std::set<pg_shard_t>{i_am}));

  for (const auto& w : incons) {
    if (auto* s = std::get_if<inconsistent_snapset_wrapper>(&w)) {
      EXPECT_FALSE(s->snapset_missing());
      EXPECT_FALSE(s->size_mismatch());
    }
  }
}

// Local Variables:
// compile-command: "cd ../.. ; make unittest_osdscrub ; ./unittest_osdscrub
// --log-to-stderr=true  --debug-osd=20 # --gtest_filter=*.* " End:
