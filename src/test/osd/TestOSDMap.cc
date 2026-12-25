// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
#include "gtest/gtest.h"
#include "osd/OSDMap.h"
#include "osd/OSDMapMapping.h"
#include "mon/OSDMonitor.h"
#include "mon/PGMap.h"

#include "global/global_context.h"
#include "global/global_init.h"
#include "common/common_init.h"
#include "common/ceph_argparse.h"
#include "common/ceph_json.h"
#include "crush/CrushWrapper.h"
#include "test/osd/OSDMapTestHelpers.h"
#include "include/stringify.h"

#include <iostream>
#include <cmath>

using namespace std;

int main(int argc, char **argv) {
  map<string,string> defaults = {
    // make sure we have 3 copies, or some tests won't work
    { "osd_pool_default_size", "3" },
    // our map is flat, so just try and split across OSDs, not hosts or whatever
    { "osd_crush_chooseleaf_type", "0" },
  };
  std::vector<const char*> args(argv, argv+argc);
  auto cct = global_init(&defaults, args, CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_UTILITY,
			 CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

class OSDMapTest : public testing::Test,
                   public ::testing::WithParamInterface<std::pair<int, int>> {
  int num_osds = 6;
  bool verbose = false;
public:
  OSDMap osdmap;
  OSDMapMapping mapping;
  const uint64_t my_ec_pool = 1;
  const uint64_t my_rep_pool = 2;

  // Blacklist testing lists
  // I pulled the first two ranges and their start/end points from
  // https://en.wikipedia.org/wiki/Classless_Inter-Domain_Routing#CIDR_notation
  static const string range_addrs[];
  static const string ip_addrs[];
  static const string unblocked_ip_addrs[];
  const string EC_RULE_NAME = "erasure";

  OSDMapTest() {}
  void set_verbose(bool v) { verbose = v; }
  bool is_verbose() const {return verbose; }
  void set_up_map(int new_num_osds = 6, bool no_default_pools = false) {
    num_osds = new_num_osds;
    uuid_d fsid;
    osdmap.build_simple(g_ceph_context, 0, fsid, num_osds);
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.fsid = osdmap.get_fsid();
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
    osdmap.apply_incremental(pending_inc);
    if (no_default_pools) // do not create any default pool(s)
      return;

    OSDMap::Incremental new_pool_inc(osdmap.get_epoch() + 1);
    new_pool_inc.new_pool_max = osdmap.get_pool_max();
    new_pool_inc.fsid = osdmap.get_fsid();
    // make an ec pool
    set_ec_pool("ec", new_pool_inc);
    // and a replicated pool
    set_rep_pool("reppool",new_pool_inc);
    osdmap.apply_incremental(new_pool_inc);
  }
  //
  // The following function is currently used only for read balancer which works
  // only on replicated pools. EC pool is created just to keep pool numbers consistent
  // weights are integers in [0..100]
  // [ods#i_weight, osd#i_host] = weights[i]
  // *Note:* hosts are not yet implemented.
  //
  void set_up_map_heterogeneous(const vector<pair<int, int>> &weights, int new_num_hosts) {

    num_osds = weights.size();
    uuid_d fsid;
    osdmap.build_simple(g_ceph_context, 0, fsid, num_osds);
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.fsid = osdmap.get_fsid();
    entity_addrvec_t sample_addrs;
    sample_addrs.v.push_back(entity_addr_t());
    uuid_d sample_uuid;
    for (int i = 0; i < num_osds; ++i) {
      int ow = weights[i].first;
      ceph_assert(ow >= 0 && ow <= 100);
      ow = ow * CEPH_OSD_IN / 100;
      sample_uuid.generate_random();
      sample_addrs.v[0].nonce = i;
      pending_inc.new_state[i] = CEPH_OSD_EXISTS | CEPH_OSD_NEW;
      pending_inc.new_up_client[i] = sample_addrs;
      pending_inc.new_up_cluster[i] = sample_addrs;
      pending_inc.new_hb_back_up[i] = sample_addrs;
      pending_inc.new_hb_front_up[i] = sample_addrs;
      pending_inc.new_weight[i] = ow;
      pending_inc.new_uuid[i] = sample_uuid;
    }
    osdmap.apply_incremental(pending_inc);

    OSDMap::Incremental new_pool_inc(osdmap.get_epoch() + 1);
    new_pool_inc.new_pool_max = osdmap.get_pool_max();
    new_pool_inc.fsid = osdmap.get_fsid();
    // make a not needed ec pool just to keep pool numbers consistent
    set_ec_pool("ec", new_pool_inc);
    // and a replicated pool
    set_rep_pool("reppool",new_pool_inc);

    //
    // Force npgs to be a power of 2
    //
    ceph_assert(new_pool_inc.new_pools.contains(my_rep_pool));
    int npgs = new_pool_inc.new_pools[my_rep_pool].get_pg_num();
    float lg = log2(npgs);
    if (ceil(lg) != floor(lg)) {  // npgs is not a power of 2
      cout << "******* Fix npgs from " << npgs << " to " << (1 << (int)ceil(lg)) << std::endl;
      npgs = 1 << (int)ceil(lg);
      new_pool_inc.new_pools[my_rep_pool].set_pg_num(1 << (int)ceil(lg));
      new_pool_inc.new_pools[my_rep_pool].set_pgp_num(1 << (int)ceil(lg));
    }
    osdmap.apply_incremental(new_pool_inc);
  }
  int get_ec_crush_rule() {
    int r = osdmap.crush->get_rule_id(EC_RULE_NAME);
    if (r < 0) {
      r = osdmap.crush->add_simple_rule(
        EC_RULE_NAME, "default", "osd", "",
        "indep", pg_pool_t::TYPE_ERASURE,
        &cerr);
    }
    return r;
  }
  uint64_t set_ec_pool(const string &name, OSDMap::Incremental &new_pool_inc,
                       bool assert_pool_id = true) {
    pg_pool_t empty;
    uint64_t pool_id = ++new_pool_inc.new_pool_max;
    if (assert_pool_id)
      ceph_assert(pool_id == my_ec_pool);
    pg_pool_t *p = new_pool_inc.get_new_pool(pool_id, &empty);
    p->size = 3;
    p->set_pg_num(64);
    p->set_pgp_num(64);
    p->type = pg_pool_t::TYPE_ERASURE;
    p->crush_rule = get_ec_crush_rule();
    new_pool_inc.new_pool_names[pool_id] = name;//"ec";
    return pool_id;
  }
  uint64_t set_rep_pool(const string name, OSDMap::Incremental &new_pool_inc,
                        bool assert_pool_id = true) {
    pg_pool_t empty;
    uint64_t pool_id = ++new_pool_inc.new_pool_max;
    if (assert_pool_id)
      ceph_assert(pool_id == my_rep_pool);
    pg_pool_t *p = new_pool_inc.get_new_pool(pool_id, &empty);
    p->size = 3;
    p->set_pg_num(64);
    p->set_pgp_num(64);
    p->type = pg_pool_t::TYPE_REPLICATED;
    p->crush_rule = 0;
    p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    new_pool_inc.new_pool_names[pool_id] = name;//"reppool";
    return pool_id;
  }

  void balance_capacity(int64_t pid) {
    set<int64_t> only_pools;
    only_pools.insert(pid);
    OSDMap::Incremental pending_inc(osdmap.get_epoch()+1);
    osdmap.calc_pg_upmaps(g_ceph_context,
                          0,
                          100,
                          only_pools,
                          &pending_inc);
    osdmap.apply_incremental(pending_inc);
  }

  void set_pool_read_ratio(uint64_t pid, int64_t ratio) {
    ceph_assert(ratio >= 0 && ratio <= 100);
    OSDMap::Incremental pending_inc(osdmap.get_epoch()+1);
    pg_pool_t *np = nullptr;
    {
      const pg_pool_t *p = osdmap.get_pg_pool(pid);
      np = pending_inc.get_new_pool(pid, p);
      ceph_assert(np != nullptr);
    }
    if (ratio == 0) {
      np->opts.unset(pool_opts_t::READ_RATIO);
    } else {
      np->opts.set(pool_opts_t::READ_RATIO, ratio);
    }
    osdmap.apply_incremental(pending_inc);
  }

  unsigned int get_num_osds() { return num_osds; }
  void get_crush(const OSDMap& tmap, CrushWrapper& newcrush) {
    bufferlist bl;
    tmap.crush->encode(bl, CEPH_FEATURES_SUPPORTED_DEFAULT);
    auto p = bl.cbegin();
    newcrush.decode(p);
  }
  int crush_move(OSDMap& tmap, const string &name, const vector<string> &argvec) {
    map<string,string> loc;
    CrushWrapper::parse_loc_map(argvec, &loc);
    CrushWrapper newcrush;
    get_crush(tmap, newcrush);
    if (!newcrush.name_exists(name)) {
       return -ENOENT;
    }
    int id = newcrush.get_item_id(name);
    int err;
    if (!newcrush.check_item_loc(g_ceph_context, id, loc, (int *)NULL)) {
      if (id >= 0) {
        err = newcrush.create_or_move_item(g_ceph_context, id, 0, name, loc);
      } else {
        err = newcrush.move_bucket(g_ceph_context, id, loc);
      }
      if (err >= 0) {
        OSDMap::Incremental pending_inc(tmap.get_epoch() + 1);
        pending_inc.crush.clear();
        newcrush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
        tmap.apply_incremental(pending_inc);
        err = 0;
      }
    } else {
      // already there
      err = 0;
    }
    return err;
  }
  int crush_rule_create_replicated(const string &name,
                                   const string &root,
                                   const string &type) {
    if (osdmap.crush->rule_exists(name)) {
      return osdmap.crush->get_rule_id(name);
    }
    CrushWrapper newcrush;
    get_crush(osdmap, newcrush);
    string device_class;
    stringstream ss;
    int ruleno = newcrush.add_simple_rule(
              name, root, type, device_class,
              "firstn", pg_pool_t::TYPE_REPLICATED, &ss);
    if (ruleno >= 0) {
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      pending_inc.crush.clear();
      newcrush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
      osdmap.apply_incremental(pending_inc);
    }
    return ruleno;
  }
  void test_mappings(int pool,
		     int num,
		     vector<int> *any,
		     vector<int> *first,
		     vector<int> *primary) {
    mapping.update(osdmap);
    for (int i=0; i<num; ++i) {
      vector<int> up, acting;
      int up_primary, acting_primary;
      pg_t pgid(i, pool);
      osdmap.pg_to_up_acting_osds(pgid,
				  &up, &up_primary, &acting, &acting_primary);
      for (unsigned j=0; j<acting.size(); ++j)
	(*any)[acting[j]]++;
      if (!acting.empty())
	(*first)[acting[0]]++;
      if (acting_primary >= 0)
	(*primary)[acting_primary]++;

      // compare to precalc mapping
      vector<int> up2, acting2;
      int up_primary2, acting_primary2;
      pgid = osdmap.raw_pg_to_pg(pgid);
      mapping.get(pgid, &up2, &up_primary2, &acting2, &acting_primary2);
      ASSERT_EQ(up, up2);
      ASSERT_EQ(up_primary, up_primary2);
      ASSERT_EQ(acting, acting2);
      ASSERT_EQ(acting_primary, acting_primary2);
    }
    cout << "any: " << *any << std::endl;;
    cout << "first: " << *first << std::endl;;
    cout << "primary: " << *primary << std::endl;;
  }
  void clean_pg_upmaps(CephContext *cct,
                       const OSDMap& om,
                       OSDMap::Incremental& pending_inc) {
    int cpu_num = 8;
    int pgs_per_chunk = 256;
    ThreadPool tp(cct, "BUG_40104::clean_upmap_tp", "clean_upmap_tp", cpu_num);
    ParallelPGMapper mapper(cct, &tp);
    tp.start();
    vector<pg_t> pgs_to_check;
    om.get_upmap_pgs(&pgs_to_check);
    OSDMonitor::CleanUpmapJob job(cct, om, pending_inc);
    mapper.queue(&job, pgs_per_chunk, pgs_to_check);
    job.wait();
    tp.stop();
  }
  void set_primary_affinity_all(float pa) {
    for (uint i = 0 ; i < get_num_osds() ; i++) {
      osdmap.set_primary_affinity(i, int(pa * CEPH_OSD_MAX_PRIMARY_AFFINITY));
    }
  }
  bool score_in_range(float score, uint nosds = 0) {
    if (nosds == 0) {
      nosds = get_num_osds();
    }
    return score >= 1.0 && score <= float(nosds);
  }

  void test_rb_osd_size(const vector <pair<int, int>> &weights, const vector<int> &read_ratios, bool expect_failure, bool reset_rb = false, bool build = true) {

    if (build) {
      set_up_map_heterogeneous(weights, 1);
    }
    int num_osds = osdmap.get_num_osds();

    map<uint64_t,set<pg_t>> orig_prim_pgs_by_osd;
    map<uint64_t,set<pg_t>> pgs_by_osd = osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &orig_prim_pgs_by_osd);
    if (verbose) {
      cout << "PGs distribution:" << std::endl;
      for (auto i = 0 ; i < num_osds ; i++) {
        cout << "osd." << i << ": " << pgs_by_osd[i].size() << std::endl;
      }
    }
    if (reset_rb) {
      OSDMap::Incremental pending_inc(osdmap.get_epoch()+1);
      osdmap.rm_all_upmap_prims(g_ceph_context, &pending_inc, my_rep_pool);
      osdmap.apply_incremental(pending_inc);
    }

    // Make sure capacity is balanced first
    balance_capacity(my_rep_pool);
    pgs_by_osd.clear();
    orig_prim_pgs_by_osd.clear();
    pgs_by_osd = osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &orig_prim_pgs_by_osd);

    map<uint64_t,set<pg_t>> prim_pgs_by_osd;
    if (verbose) {
      cout << "Balanced PG distribution:" << std::endl;
      for (auto i = 0 ; i < num_osds ; i++) {
        cout << "osd." << i << ": " << pgs_by_osd[i].size() << "/" << orig_prim_pgs_by_osd[i].size() << std::endl;
      }
    }

    vector<uint64_t> osds_to_check(num_osds);
    for (auto i = 0 ; i < num_osds ; i++) {
      osds_to_check[i] = i;
    }

    const pg_pool_t *p = osdmap.get_pg_pool(my_rep_pool);
    auto pg_num = p->get_pg_num();

    for (auto rr : read_ratios) {
      map<uint64_t, float> desired_prims;
      set_pool_read_ratio(my_rep_pool, rr);
      if (reset_rb) {
        OSDMap::Incremental pending_inc(osdmap.get_epoch()+1);
        osdmap.rm_all_upmap_prims(g_ceph_context, &pending_inc, my_rep_pool);
        osdmap.apply_incremental(pending_inc);
      }
      int rc = osdmap.calc_desired_primary_distribution_osdsize_opt(g_ceph_context, my_rep_pool,
                                                                    osds_to_check, desired_prims);
      if (expect_failure) {
        ASSERT_TRUE(rc < 0);
        if (verbose) {
          cout << "Can't calculate osd-size-optimized read balancing - this is expected" << std::endl;
        }
        return;
      } else {
        ASSERT_TRUE(rc >= 0);
      }
      if (verbose) {
        cout << ">>>>>Desired primary distribution for read ratio: " << rr << std::endl;
      }
      float total_prims = 0.0;
      map<uint64_t,set<pg_t>> prim_pgs_by_osd;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd);
      int high_load_before = 0;
      for (auto& [oid, des] : desired_prims) {
        int pgs = pgs_by_osd[oid].size();
        int oprims = orig_prim_pgs_by_osd[oid].size();
        int cur_load = oprims * 100 + (pgs - oprims) * (100 - rr);
        if (verbose) {
          cout << "osd." << oid << ": " << pgs << "/" << des
              <<  " Load = current/desired "
              <<  cur_load << "/"
              << des * 100 + (pgs - des) * (100 - rr) << std::endl;
        }
        ASSERT_LE(des, float(pgs));
        total_prims += des;
        if (cur_load > high_load_before) {
          high_load_before = cur_load;
        }
      }
      ASSERT_TRUE(total_prims < (pg_num + 0.4) && total_prims > (pg_num - 0.4));    // handle rounding errors

      // Balance reads
      OSDMap::Incremental pending_inc(osdmap.get_epoch()+1);
      osdmap.balance_primaries(g_ceph_context, my_rep_pool, &pending_inc, osdmap, OSDMap::RB_OSDSIZEOPT);
      osdmap.apply_incremental(pending_inc);
      prim_pgs_by_osd.clear();
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd);
      if (verbose) {
        cout << "<<<<<PGs distribution:" << std::endl;
      }
      int high_load_after = 0;
      for (auto i = 0 ; std::cmp_less(i, weights.size()) ; i++) {
        int pgs = pgs_by_osd[i].size();
        int prims = prim_pgs_by_osd[i].size();
        int cur_load = prims * 100 + (pgs - prims) * (100 - rr);
        ASSERT_GE(pgs, prims);
        if (verbose) {
          cout << "osd." << i << ": " << pgs << "/" << prims
              << " Load = " << cur_load << std::endl;
        }
        //ASSERT_LE(prim_pgs_by_osd[i].size(), (desired_prims[i] + 1.0));
        //ASSERT_GE(prim_pgs_by_osd[i].size(), (desired_prims[i] - 1.0));
        if (cur_load > high_load_after) {
          high_load_after = cur_load;
        }
      }
      if (verbose) {
        cout << "=== Read ratio: " << rr << " High load before: " << high_load_before << " High load after: " << high_load_after << std::endl;
      }
      ASSERT_LE(high_load_after, high_load_before);
      if (verbose) {
        cout << " ====== end of iteration for read ratio " << rr << std::endl;
      }
    }

    return;
  }
};

TEST_F(OSDMapTest, Create) {
  set_up_map();
  ASSERT_EQ(get_num_osds(), (unsigned)osdmap.get_max_osd());
  ASSERT_EQ(get_num_osds(), osdmap.get_num_in_osds());
}

TEST_F(OSDMapTest, Features) {
  // with EC pool
  set_up_map();
  uint64_t features = osdmap.get_features(CEPH_ENTITY_TYPE_OSD, NULL);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_TUNABLES);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_TUNABLES2);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_TUNABLES3);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_V2);
  ASSERT_TRUE(features & CEPH_FEATURE_OSDHASHPSPOOL);
  ASSERT_TRUE(features & CEPH_FEATURE_OSD_PRIMARY_AFFINITY);

  // clients have a slightly different view
  features = osdmap.get_features(CEPH_ENTITY_TYPE_CLIENT, NULL);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_TUNABLES);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_TUNABLES2);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_TUNABLES3);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_V2);
  ASSERT_TRUE(features & CEPH_FEATURE_OSDHASHPSPOOL);
  ASSERT_TRUE(features & CEPH_FEATURE_OSD_PRIMARY_AFFINITY);

  // remove teh EC pool, but leave the rule.  add primary affinity.
  {
    OSDMap::Incremental new_pool_inc(osdmap.get_epoch() + 1);
    new_pool_inc.old_pools.insert(osdmap.lookup_pg_pool_name("ec"));
    new_pool_inc.new_primary_affinity[0] = 0x8000;
    osdmap.apply_incremental(new_pool_inc);
  }

  features = osdmap.get_features(CEPH_ENTITY_TYPE_MON, NULL);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_TUNABLES);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_TUNABLES2);
  ASSERT_TRUE(features & CEPH_FEATURE_CRUSH_TUNABLES3); // shared bit with primary affinity
  ASSERT_FALSE(features & CEPH_FEATURE_CRUSH_V2);
  ASSERT_TRUE(features & CEPH_FEATURE_OSDHASHPSPOOL);
  ASSERT_TRUE(features & CEPH_FEATURE_OSD_PRIMARY_AFFINITY);

  // FIXME: test tiering feature bits
}

// An Umbrella-based cluster upgraded to these OSDs: no pool over zones, its
// four OSDs up and all reading the current pool format
static void upgraded_umbrella_cluster(OSDMap& map)
{
  uuid_d fsid;
  map.build_simple(g_ceph_context, 1, fsid, 4);
  OSDMap::Incremental inc(map.get_epoch() + 1);
  inc.new_flags = map.get_flags() & ~CEPH_OSDMAP_STRETCH_ZONES;
  inc.new_require_osd_release = ceph_release_t::umbrella;
  entity_addrvec_t addrs;
  addrs.v.push_back(entity_addr_t());
  for (int i = 0; i < 4; ++i) {
    addrs.v[0].nonce = i;
    inc.new_state[i] = CEPH_OSD_EXISTS | CEPH_OSD_NEW;
    inc.new_up_client[i] = addrs;
    inc.new_up_cluster[i] = addrs;
    inc.new_hb_back_up[i] = addrs;
    inc.new_hb_front_up[i] = addrs;
    inc.new_weight[i] = CEPH_OSD_IN;
    inc.new_uuid[i] = uuid_d();
    inc.new_xinfo[i].features = CEPH_FEATURES_ALL;
  }
  map.apply_incremental(inc);
}

TEST_F(OSDMapTest, PoolMigrationFeatures) {
  // Clients must have the feature once the operator requires it
  set_up_map();
  const uint64_t needed = CEPH_FEATUREMASK_POOL_MIGRATION;
  auto requires_migration = [&](int type) {
    uint64_t mask;
    uint64_t features = osdmap.get_features(type, &mask);
    EXPECT_EQ(needed, mask & needed);
    // a release marker would turn away a backport's clients
    EXPECT_NE(CEPH_FEATUREMASK_SERVER_VAMPIRE,
              features & CEPH_FEATUREMASK_SERVER_VAMPIRE);
    return (features & needed) == needed;
  };
  ASSERT_FALSE(requires_migration(CEPH_ENTITY_TYPE_CLIENT));
  ASSERT_FALSE(requires_migration(CEPH_ENTITY_TYPE_MDS));
  ASSERT_LT(osdmap.get_min_compat_client(),
            OSDMap::POOL_MIGRATION_MIN_COMPAT_CLIENT);
  const uint64_t osd_features_before =
    osdmap.get_features(CEPH_ENTITY_TYPE_OSD, nullptr);

  {
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    inc.new_flags = osdmap.get_flags() | CEPH_OSDMAP_REQUIRE_POOL_MIGRATION;
    osdmap.apply_incremental(inc);
  }
  ASSERT_TRUE(requires_migration(CEPH_ENTITY_TYPE_CLIENT));
  // an MDS is a client of the OSDs, which would refuse it anyway
  ASSERT_TRUE(requires_migration(CEPH_ENTITY_TYPE_MDS));
  // so the setting cannot be lowered below that release again
  ASSERT_EQ(OSDMap::POOL_MIGRATION_MIN_COMPAT_CLIENT,
            osdmap.get_min_compat_client());
  // the flag asks nothing more of OSDs: those of an earlier release still
  // join during a rolling upgrade
  ASSERT_EQ(osd_features_before,
            osdmap.get_features(CEPH_ENTITY_TYPE_OSD, nullptr));

  // Luminous to Nautilus send bit 54 for OSD_HITSET_GMT
  uint64_t nautilus = CEPH_FEATUREMASK_SERVER_NAUTILUS | (1ull << 54);
  ASSERT_NE(needed, nautilus & needed);

  // A client's map is encoded with its features and the map's own, and the
  // monitors assert that they can encode it among themselves. Requiring
  // migration clients must not add the bit while an Umbrella monitor may
  // still be in the quorum, however many OSDs have it: the bit follows the
  // stretch-zones flag, which require-osd-release sets once every monitor
  // is at that release
  OSDMap plain;
  upgraded_umbrella_cluster(plain);
  ASSERT_FALSE(plain.stretch_zones());
  ASSERT_TRUE(HAVE_FEATURE(plain.get_up_osd_features(), OSD_STRETCH_ZONES));
  ASSERT_FALSE(HAVE_FEATURE(plain.get_encoding_features(), OSD_STRETCH_ZONES));
  const uint64_t umbrella_quorum =
    CEPH_FEATURES_ALL & ~CEPH_FEATURE_SERVER_VAMPIRE &
    ~CEPH_FEATURE_OSD_STRETCH_ZONES;
  {
    OSDMap::Incremental inc(plain.get_epoch() + 1);
    inc.new_flags = plain.get_flags() | CEPH_OSDMAP_REQUIRE_POOL_MIGRATION;
    plain.apply_incremental(inc);
  }
  ASSERT_FALSE(HAVE_FEATURE(plain.get_encoding_features(), OSD_STRETCH_ZONES));
  ASSERT_EQ(0u, plain.get_encoding_features() & ~umbrella_quorum);
  {
    OSDMap::Incremental inc(plain.get_epoch() + 1);
    inc.new_flags = plain.get_flags() | CEPH_OSDMAP_STRETCH_ZONES;
    plain.apply_incremental(inc);
  }
  ASSERT_TRUE(HAVE_FEATURE(plain.get_encoding_features(), OSD_STRETCH_ZONES));
  {
    // a kernel of the Nautilus era that has the bit, and the bit alone
    const uint64_t kernel =
      (CEPH_FEATURES_ALL & ~CEPH_FEATURE_SERVER_OCTOPUS &
       ~CEPH_FEATURE_SERVER_PACIFIC & ~CEPH_FEATURE_SERVER_QUINCY &
       ~CEPH_FEATURE_SERVER_REEF & ~CEPH_FEATURE_SERVER_SQUID &
       ~CEPH_FEATURE_SERVER_TENTACLE & ~CEPH_FEATURE_SERVER_UMBRELLA &
       ~CEPH_FEATURE_SERVER_VAMPIRE) | CEPH_FEATUREMASK_OSD_STRETCH_ZONES;
    pg_pool_t p;
    p.type = pg_pool_t::TYPE_REPLICATED;
    p.size = 3;
    p.set_pg_num(8);
    p.set_pgp_num(8);
    p.migration_src = 7;
    p.migration_root = 7;
    bufferlist bl;
    p.encode(bl, kernel & plain.get_encoding_features());
    EXPECT_EQ(35u, static_cast<uint8_t>(bl[0]));
    auto q = bl.cbegin();
    pg_pool_t out;
    out.decode(q);
    EXPECT_EQ(p.migration_src, out.migration_src);
  }
}

TEST_F(OSDMapTest, PoolFormatChangeResendsPools) {
  // A client with OSD_STRETCH_ZONES alone holds each pool in the format it
  // last arrived in, and incrementals carry only changed pools. When the
  // map's encoding features gain or lose the bit, every pool goes out again
  // and optimized EC pools make clients resend the ops in flight, so the
  // clients' shard computation and the OSDs' correction of it change at once
  OSDMap plain;
  upgraded_umbrella_cluster(plain);
  {
    OSDMap::Incremental inc(plain.get_epoch() + 1);
    pg_pool_t rep;
    rep.type = pg_pool_t::TYPE_REPLICATED;
    rep.size = 3;
    rep.set_pg_num(8);
    rep.set_pgp_num(8);
    inc.new_pools[1] = rep;
    inc.new_pool_names[1] = "rep";
    pg_pool_t ec;
    ec.type = pg_pool_t::TYPE_ERASURE;
    ec.size = 3;
    ec.set_pg_num(8);
    ec.set_pgp_num(8);
    ec.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
    inc.new_pools[2] = ec;
    inc.new_pool_names[2] = "ec";
    inc.new_pools[3] = ec;
    inc.new_pool_names[3] = "ec2";
    plain.apply_incremental(inc);
  }
  ASSERT_FALSE(HAVE_FEATURE(plain.get_encoding_features(), OSD_STRETCH_ZONES));

  // an epoch that changes something else changes no pool's format
  {
    OSDMap::Incremental inc(plain.get_epoch() + 1);
    inc.new_flags = plain.get_flags() | CEPH_OSDMAP_NOSCRUB;
    OSDMap next;
    next.deepish_copy_from(plain);
    next.apply_incremental(inc);
    EXPECT_FALSE(OSDMap::pool_format_changes(plain, next));
    plain.apply_incremental(inc);
  }

  // the stretch-zones flag, set when the upgrade completes, does
  const epoch_t flip = plain.get_epoch() + 1;
  {
    OSDMap::Incremental inc(flip);
    inc.new_flags = plain.get_flags() | CEPH_OSDMAP_STRETCH_ZONES;
    inc.new_pool_max = 7;
    OSDMap next;
    next.deepish_copy_from(plain);
    next.apply_incremental(inc);
    ASSERT_TRUE(OSDMap::pool_format_changes(plain, next));
    inc.resend_pools(next);
    EXPECT_EQ(3u, inc.new_pools.size());
    EXPECT_EQ(0u, inc.new_pools[1].last_force_op_resend);
    EXPECT_EQ(flip, inc.new_pools[2].last_force_op_resend);
    // a client of an earlier release resends on the older copies
    EXPECT_EQ(flip, inc.new_pools[2].last_force_op_resend_prenautilus);
    EXPECT_EQ(flip, inc.new_pools[2].last_force_op_resend_preluminous);
    EXPECT_EQ(flip, inc.new_pools[3].last_force_op_resend);
    plain.apply_incremental(inc);
  }
  ASSERT_TRUE(HAVE_FEATURE(plain.get_encoding_features(), OSD_STRETCH_ZONES));
  EXPECT_EQ(7, plain.get_pool_max());
  EXPECT_EQ(0u, plain.get_pg_pool(1)->last_force_op_resend);
  EXPECT_EQ(flip, plain.get_pg_pool(2)->last_force_op_resend);
  EXPECT_EQ(flip, plain.get_pg_pool(2)->last_force_op_resend_prenautilus);
  EXPECT_EQ(flip, plain.get_pg_pool(2)->last_force_op_resend_preluminous);
  EXPECT_EQ(flip, plain.get_pg_pool(3)->last_force_op_resend);

  // the flag never clears, so an OSD without the bit changes nothing; a
  // pool changed in an epoch that resends keeps that change
  {
    OSDMap::Incremental inc(plain.get_epoch() + 1);
    inc.new_xinfo[0] = plain.get_xinfo(0);
    inc.new_xinfo[0].features = CEPH_FEATURES_ALL & ~CEPH_FEATURE_OSD_STRETCH_ZONES;
    inc.new_pools[1] = *plain.get_pg_pool(1);
    inc.new_pools[1].size = 2;
    OSDMap next;
    next.deepish_copy_from(plain);
    next.apply_incremental(inc);
    EXPECT_FALSE(OSDMap::pool_format_changes(plain, next));
    inc.resend_pools(next);
    EXPECT_EQ(3u, inc.new_pools.size());
    EXPECT_EQ(2u, inc.new_pools[1].size);
    EXPECT_EQ(next.get_epoch(), inc.new_pools[2].last_force_op_resend);
    plain.apply_incremental(inc);
  }
  ASSERT_TRUE(HAVE_FEATURE(plain.get_encoding_features(), OSD_STRETCH_ZONES));
  EXPECT_EQ(2u, plain.get_pg_pool(1)->size);
}

TEST_F(OSDMapTest, MapPG) {
  set_up_map();

  std::cerr << " osdmap.pool_max==" << osdmap.get_pool_max() << std::endl;
  pg_t rawpg(0, my_rep_pool);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
  vector<int> up_osds, acting_osds;
  int up_primary, acting_primary;

  osdmap.pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                              &acting_osds, &acting_primary);

  vector<int> old_up_osds, old_acting_osds;
  osdmap.pg_to_up_acting_osds(pgid, old_up_osds, old_acting_osds);
  ASSERT_EQ(old_up_osds, up_osds);
  ASSERT_EQ(old_acting_osds, acting_osds);

  ASSERT_EQ(osdmap.get_pg_pool(my_rep_pool)->get_size(), up_osds.size());
}

TEST_F(OSDMapTest, MapFunctionsMatch) {
  // TODO: make sure pg_to_up_acting_osds and pg_to_acting_osds match
  set_up_map();
  pg_t rawpg(0, my_rep_pool);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
  vector<int> up_osds, acting_osds;
  int up_primary, acting_primary;

  osdmap.pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                              &acting_osds, &acting_primary);

  vector<int> up_osds_two, acting_osds_two;

  osdmap.pg_to_up_acting_osds(pgid, up_osds_two, acting_osds_two);

  ASSERT_EQ(up_osds, up_osds_two);
  ASSERT_EQ(acting_osds, acting_osds_two);

  int acting_primary_two;
  osdmap.pg_to_acting_osds(pgid, &acting_osds_two, &acting_primary_two);
  EXPECT_EQ(acting_osds, acting_osds_two);
  EXPECT_EQ(acting_primary, acting_primary_two);
  osdmap.pg_to_acting_osds(pgid, acting_osds_two);
  EXPECT_EQ(acting_osds, acting_osds_two);
}

/** This test must be removed or modified appropriately when we allow
 * other ways to specify a primary. */
TEST_F(OSDMapTest, PrimaryIsFirst) {
  set_up_map();

  pg_t rawpg(0, my_rep_pool);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
  vector<int> up_osds, acting_osds;
  int up_primary, acting_primary;

  osdmap.pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                              &acting_osds, &acting_primary);
  EXPECT_EQ(up_osds[0], up_primary);
  EXPECT_EQ(acting_osds[0], acting_primary);
}

TEST_F(OSDMapTest, PGTempRespected) {
  set_up_map();

  pg_t rawpg(0, my_rep_pool);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
  vector<int> up_osds, acting_osds;
  int up_primary, acting_primary;

  osdmap.pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                              &acting_osds, &acting_primary);

  // copy and swap first and last element in acting_osds
  vector<int> new_acting_osds(acting_osds);
  int first = new_acting_osds[0];
  new_acting_osds[0] = *new_acting_osds.rbegin();
  *new_acting_osds.rbegin() = first;

  // apply pg_temp to osdmap
  OSDMap::Incremental pgtemp_map(osdmap.get_epoch() + 1);
  pgtemp_map.new_pg_temp[pgid] = mempool::osdmap::vector<int>(
    new_acting_osds.begin(), new_acting_osds.end());
  osdmap.apply_incremental(pgtemp_map);

  osdmap.pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                              &acting_osds, &acting_primary);
  EXPECT_EQ(new_acting_osds, acting_osds);
}

TEST_F(OSDMapTest, PrimaryTempRespected) {
  set_up_map();

  pg_t rawpg(0, my_rep_pool);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
  vector<int> up_osds;
  vector<int> acting_osds;
  int up_primary, acting_primary;

  osdmap.pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                              &acting_osds, &acting_primary);

  // make second OSD primary via incremental
  OSDMap::Incremental pgtemp_map(osdmap.get_epoch() + 1);
  pgtemp_map.new_primary_temp[pgid] = acting_osds[1];
  osdmap.apply_incremental(pgtemp_map);

  osdmap.pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                              &acting_osds, &acting_primary);
  EXPECT_EQ(acting_primary, acting_osds[1]);
}

TEST_F(OSDMapTest, CleanTemps) {
  set_up_map();

  OSDMap::Incremental pgtemp_map(osdmap.get_epoch() + 1);
  OSDMap::Incremental pending_inc(osdmap.get_epoch() + 2);
  pg_t pga = osdmap.raw_pg_to_pg(pg_t(0, my_rep_pool));
  {
    vector<int> up_osds, acting_osds;
    int up_primary, acting_primary;
    osdmap.pg_to_up_acting_osds(pga, &up_osds, &up_primary,
				&acting_osds, &acting_primary);
    pgtemp_map.new_pg_temp[pga] = mempool::osdmap::vector<int>(
      up_osds.begin(), up_osds.end());
    pgtemp_map.new_primary_temp[pga] = up_primary;
  }
  pg_t pgb = osdmap.raw_pg_to_pg(pg_t(1, my_rep_pool));
  {
    vector<int> up_osds, acting_osds;
    int up_primary, acting_primary;
    osdmap.pg_to_up_acting_osds(pgb, &up_osds, &up_primary,
				&acting_osds, &acting_primary);
    pending_inc.new_pg_temp[pgb] = mempool::osdmap::vector<int>(
      up_osds.begin(), up_osds.end());
    pending_inc.new_primary_temp[pgb] = up_primary;
  }

  osdmap.apply_incremental(pgtemp_map);

  OSDMap tmpmap;
  tmpmap.deepish_copy_from(osdmap);
  tmpmap.apply_incremental(pending_inc);
  OSDMap::clean_temps(g_ceph_context, osdmap, tmpmap, &pending_inc);

  EXPECT_TRUE(pending_inc.new_pg_temp.count(pga) &&
	      pending_inc.new_pg_temp[pga].size() == 0);
  EXPECT_EQ(-1, pending_inc.new_primary_temp[pga]);

  EXPECT_TRUE(!pending_inc.new_pg_temp.count(pgb) &&
	      !pending_inc.new_primary_temp.count(pgb));
}

TEST_F(OSDMapTest, KeepsNecessaryTemps) {
  set_up_map();

  pg_t rawpg(0, my_rep_pool);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
  vector<int> up_osds, acting_osds;
  int up_primary, acting_primary;

  osdmap.pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                              &acting_osds, &acting_primary);

  // find unused OSD and stick it in there
  OSDMap::Incremental pgtemp_map(osdmap.get_epoch() + 1);
  // find an unused osd and put it in place of the first one
  int i = 0;
  for(; i != (int)get_num_osds(); ++i) {
    bool in_use = false;
    for (vector<int>::iterator osd_it = up_osds.begin();
	 osd_it != up_osds.end();
	 ++osd_it) {
      if (i == *osd_it) {
	in_use = true;
        break;
      }
    }
    if (!in_use) {
      up_osds[1] = i;
      break;
    }
  }
  if (i == (int)get_num_osds())
    FAIL() << "did not find unused OSD for temp mapping";

  pgtemp_map.new_pg_temp[pgid] = mempool::osdmap::vector<int>(
    up_osds.begin(), up_osds.end());
  pgtemp_map.new_primary_temp[pgid] = up_osds[1];
  osdmap.apply_incremental(pgtemp_map);

  OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);

  OSDMap tmpmap;
  tmpmap.deepish_copy_from(osdmap);
  tmpmap.apply_incremental(pending_inc);
  OSDMap::clean_temps(g_ceph_context, osdmap, tmpmap, &pending_inc);
  EXPECT_FALSE(pending_inc.new_pg_temp.count(pgid));
  EXPECT_FALSE(pending_inc.new_primary_temp.count(pgid));
}

TEST_F(OSDMapTest, PrimaryAffinity) {
  set_up_map();

  int n = get_num_osds();
  for (map<int64_t,pg_pool_t>::const_iterator p = osdmap.get_pools().begin();
       p != osdmap.get_pools().end();
       ++p) {
    int pool = p->first;
    int expect_primary = 10000 / n;
    cout << "pool " << pool << " size " << (int)p->second.size
	 << " expect_primary " << expect_primary << std::endl;
    {
      vector<int> any(n, 0);
      vector<int> first(n, 0);
      vector<int> primary(n, 0);
      test_mappings(pool, 10000, &any, &first, &primary);
      for (int i=0; i<n; ++i) {
	ASSERT_LT(0, any[i]);
	ASSERT_LT(0, first[i]);
	ASSERT_LT(0, primary[i]);
      }
    }

    osdmap.set_primary_affinity(0, 0);
    osdmap.set_primary_affinity(1, 0);
    {
      vector<int> any(n, 0);
      vector<int> first(n, 0);
      vector<int> primary(n, 0);
      test_mappings(pool, 10000, &any, &first, &primary);
      for (int i=0; i<n; ++i) {
	ASSERT_LT(0, any[i]);
	if (i >= 2) {
	  ASSERT_LT(0, first[i]);
	  ASSERT_LT(0, primary[i]);
	} else {
	  if (p->second.is_replicated()) {
	    ASSERT_EQ(0, first[i]);
	  }
	  ASSERT_EQ(0, primary[i]);
	}
      }
    }

    osdmap.set_primary_affinity(0, 0x8000);
    osdmap.set_primary_affinity(1, 0);
    {
      vector<int> any(n, 0);
      vector<int> first(n, 0);
      vector<int> primary(n, 0);
      test_mappings(pool, 10000, &any, &first, &primary);
      int expect = (10000 / (n-2)) / 2; // half weight
      cout << "expect " << expect << std::endl;
      for (int i=0; i<n; ++i) {
	ASSERT_LT(0, any[i]);
	if (i >= 2) {
	  ASSERT_LT(0, first[i]);
	  ASSERT_LT(0, primary[i]);
	} else if (i == 1) {
	  if (p->second.is_replicated()) {
	    ASSERT_EQ(0, first[i]);
	  }
	  ASSERT_EQ(0, primary[i]);
	} else {
	  ASSERT_LT(expect *2/3, primary[0]);
	  ASSERT_GT(expect *4/3, primary[0]);
	}
      }
    }

    osdmap.set_primary_affinity(0, 0x10000);
    osdmap.set_primary_affinity(1, 0x10000);
  }
}

TEST_F(OSDMapTest, get_osd_crush_node_flags) {
  set_up_map();

  for (unsigned i=0; i<get_num_osds(); ++i) {
    ASSERT_EQ(0u, osdmap.get_osd_crush_node_flags(i));
  }

  OSDMap::Incremental inc(osdmap.get_epoch() + 1);
  inc.new_crush_node_flags[-1] = 123u;
  osdmap.apply_incremental(inc);
  for (unsigned i=0; i<get_num_osds(); ++i) {
    ASSERT_EQ(123u, osdmap.get_osd_crush_node_flags(i));
  }
  ASSERT_EQ(0u, osdmap.get_osd_crush_node_flags(1000));

  OSDMap::Incremental inc3(osdmap.get_epoch() + 1);
  inc3.new_crush_node_flags[-1] = 456u;
  osdmap.apply_incremental(inc3);
  for (unsigned i=0; i<get_num_osds(); ++i) {
    ASSERT_EQ(456u, osdmap.get_osd_crush_node_flags(i));
  }
  ASSERT_EQ(0u, osdmap.get_osd_crush_node_flags(1000));

  OSDMap::Incremental inc2(osdmap.get_epoch() + 1);
  inc2.new_crush_node_flags[-1] = 0;
  osdmap.apply_incremental(inc2);
  for (unsigned i=0; i<get_num_osds(); ++i) {
    ASSERT_EQ(0u, osdmap.get_crush_node_flags(i));
  }
}

TEST_F(OSDMapTest, parse_osd_id_list) {
  set_up_map();
  set<int> out;
  set<int> all;
  osdmap.get_all_osds(all);

  ASSERT_EQ(0, osdmap.parse_osd_id_list({"osd.0"}, &out, &cout));
  ASSERT_EQ(1u, out.size());
  ASSERT_EQ(0, *out.begin());

  ASSERT_EQ(0, osdmap.parse_osd_id_list({"1"}, &out, &cout));
  ASSERT_EQ(1u, out.size());
  ASSERT_EQ(1, *out.begin());

  ASSERT_EQ(0, osdmap.parse_osd_id_list({"osd.0","osd.1"}, &out, &cout));
  ASSERT_EQ(2u, out.size());
  ASSERT_EQ(0, *out.begin());
  ASSERT_EQ(1, *out.rbegin());

  ASSERT_EQ(0, osdmap.parse_osd_id_list({"osd.0","1"}, &out, &cout));
  ASSERT_EQ(2u, out.size());
  ASSERT_EQ(0, *out.begin());
  ASSERT_EQ(1, *out.rbegin());

  ASSERT_EQ(0, osdmap.parse_osd_id_list({"*"}, &out, &cout));
  ASSERT_EQ(all.size(), out.size());
  ASSERT_EQ(all, out);

  ASSERT_EQ(0, osdmap.parse_osd_id_list({"all"}, &out, &cout));
  ASSERT_EQ(all, out);

  ASSERT_EQ(0, osdmap.parse_osd_id_list({"any"}, &out, &cout));
  ASSERT_EQ(all, out);

  ASSERT_EQ(-EINVAL, osdmap.parse_osd_id_list({"foo"}, &out, &cout));
  ASSERT_EQ(-EINVAL, osdmap.parse_osd_id_list({"-12"}, &out, &cout));
}

TEST_F(OSDMapTest, get_out_of_subnet_osd_counts) {
  set_up_map(5, true);

  entity_addr_t in_v2, in_v1, out_v2, out_v1;
  ASSERT_TRUE(in_v2.parse("v2:10.1.1.10"));
  ASSERT_TRUE(in_v1.parse("v1:10.1.1.10"));
  ASSERT_TRUE(out_v2.parse("v2:192.168.0.10"));
  ASSERT_TRUE(out_v1.parse("v1:192.168.0.10"));

  std::vector<entity_addrvec_t> published(5);
  published[0].v = {in_v2}; // one msgr2 inside the subnet
  published[1].v = {out_v2}; // one msgr2 outside the subnet
  published[2].v = {in_v2, in_v1}; // one msgr1 and one msgr2, both inside the subnet
  published[3].v = {in_v2, out_v1}; // one msgr1 and one msgr2, msgr1 outside the subnet
  // osd.4 publishes nothing

  OSDMap::Incremental inc(osdmap.get_epoch() + 1);
  for (int osd = 0; osd < 5; ++osd) {
    inc.new_up_client[osd] = published[osd];
    inc.new_hb_back_up[osd] = published[osd];
    inc.new_hb_front_up[osd] = published[osd];
  }

  osdmap.apply_incremental(inc);
  set<int> unreachable;
  osdmap.get_out_of_subnet_osd_counts(g_ceph_context, "10.1.1.0/24", &unreachable);

  set<int> expected = {1, 3};
  ASSERT_EQ(expected, unreachable);
}

TEST_F(OSDMapTest, CleanPGUpmaps) {
  set_up_map();

  // build a crush rule of type host
  const int expected_host_num = 3;
  int osd_per_host = get_num_osds() / expected_host_num;
  ASSERT_GE(2, osd_per_host);
  int index = 0;
  for (int i = 0; i < (int)get_num_osds(); i++) {
    if (i && i % osd_per_host == 0) {
      ++index;
    }
    stringstream osd_name;
    stringstream host_name;
    vector<string> move_to;
    osd_name << "osd." << i;
    host_name << "host-" << index;
    move_to.push_back("root=default");
    string host_loc = "host=" + host_name.str();
    move_to.push_back(host_loc);
    int r = crush_move(osdmap, osd_name.str(), move_to);
    ASSERT_EQ(0, r);
  }
  const string upmap_rule = "upmap";
  int upmap_rule_no = crush_rule_create_replicated(
    upmap_rule, "default", "host");
  ASSERT_LT(0, upmap_rule_no);

  // create a replicated pool which references the above rule
  OSDMap::Incremental new_pool_inc(osdmap.get_epoch() + 1);
  new_pool_inc.new_pool_max = osdmap.get_pool_max();
  new_pool_inc.fsid = osdmap.get_fsid();
  pg_pool_t empty;
  uint64_t upmap_pool_id = ++new_pool_inc.new_pool_max;
  pg_pool_t *p = new_pool_inc.get_new_pool(upmap_pool_id, &empty);
  p->size = 2;
  p->set_pg_num(64);
  p->set_pgp_num(64);
  p->type = pg_pool_t::TYPE_REPLICATED;
  p->crush_rule = upmap_rule_no;
  p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
  new_pool_inc.new_pool_names[upmap_pool_id] = "upmap_pool";
  osdmap.apply_incremental(new_pool_inc);

  pg_t rawpg(0, upmap_pool_id);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
  vector<int> up;
  int up_primary;
  osdmap.pg_to_raw_up(pgid, &up, &up_primary);
  ASSERT_LT(1U, up.size());
  {
    // validate we won't have two OSDs from a same host
    int parent_0 = osdmap.crush->get_parent_of_type(up[0],
      osdmap.crush->get_type_id("host"));
    int parent_1 = osdmap.crush->get_parent_of_type(up[1],
      osdmap.crush->get_type_id("host"));
    ASSERT_TRUE(parent_0 != parent_1);
  }

 {
    // cancel stale upmaps
    osdmap.pg_to_raw_up(pgid, &up, &up_primary);
    int from = -1;
    for (int i = 0; i < (int)get_num_osds(); i++) {
      if (std::find(up.begin(), up.end(), i) == up.end()) {
        from = i;
        break;
      }
    }
    ASSERT_TRUE(from >= 0);
    int to = -1;
    for (int i = 0; i < (int)get_num_osds(); i++) {
      if (std::find(up.begin(), up.end(), i) == up.end() && i != from) {
        to = i;
        break;
      }
    }
    ASSERT_TRUE(to >= 0);
    vector<pair<int32_t,int32_t>> new_pg_upmap_items;
    new_pg_upmap_items.push_back(make_pair(from, to));
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.new_pg_upmap_items[pgid] =
      mempool::osdmap::vector<pair<int32_t,int32_t>>(
        new_pg_upmap_items.begin(), new_pg_upmap_items.end());
    OSDMap nextmap;
    nextmap.deepish_copy_from(osdmap);
    nextmap.apply_incremental(pending_inc);
    ASSERT_TRUE(nextmap.have_pg_upmaps(pgid));
    OSDMap::Incremental new_pending_inc(nextmap.get_epoch() + 1);
    clean_pg_upmaps(g_ceph_context, nextmap, new_pending_inc);
    nextmap.apply_incremental(new_pending_inc);
    ASSERT_TRUE(!nextmap.have_pg_upmaps(pgid));
  }

  {
    // https://tracker.ceph.com/issues/37493
    pg_t ec_pg(0, my_ec_pool);
    pg_t ec_pgid = osdmap.raw_pg_to_pg(ec_pg);
    OSDMap tmpmap; // use a tmpmap here, so we do not dirty origin map..
    int from = -1;
    int to = -1;
    {
      // insert a valid pg_upmap_item
      vector<int> ec_up;
      int ec_up_primary;
      osdmap.pg_to_raw_up(ec_pgid, &ec_up, &ec_up_primary);
      ASSERT_TRUE(!ec_up.empty());
      from = *(ec_up.begin());
      ASSERT_TRUE(from >= 0);
      for (int i = 0; i < (int)get_num_osds(); i++) {
        if (std::find(ec_up.begin(), ec_up.end(), i) == ec_up.end()) {
          to = i;
          break;
        }
      }
      ASSERT_TRUE(to >= 0);
      ASSERT_TRUE(from != to);
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      new_pg_upmap_items.push_back(make_pair(from, to));
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      pending_inc.new_pg_upmap_items[ec_pgid] =
      mempool::osdmap::vector<pair<int32_t,int32_t>>(
        new_pg_upmap_items.begin(), new_pg_upmap_items.end());
      tmpmap.deepish_copy_from(osdmap);
      tmpmap.apply_incremental(pending_inc);
      ASSERT_TRUE(tmpmap.have_pg_upmaps(ec_pgid));
    }
    {
      // mark one of the target OSDs of the above pg_upmap_item as down
      OSDMap::Incremental pending_inc(tmpmap.get_epoch() + 1);
      pending_inc.new_state[to] = CEPH_OSD_UP;
      tmpmap.apply_incremental(pending_inc);
      ASSERT_TRUE(!tmpmap.is_up(to));
      ASSERT_TRUE(tmpmap.have_pg_upmaps(ec_pgid));
    }
    {
      // confirm *clean_pg_upmaps* won't do anything bad
      OSDMap::Incremental pending_inc(tmpmap.get_epoch() + 1);
      clean_pg_upmaps(g_ceph_context, tmpmap, pending_inc);
      tmpmap.apply_incremental(pending_inc);
      ASSERT_TRUE(tmpmap.have_pg_upmaps(ec_pgid));
    }
  }

  {
    // http://tracker.ceph.com/issues/37501
    pg_t ec_pg(0, my_ec_pool);
    pg_t ec_pgid = osdmap.raw_pg_to_pg(ec_pg);
    OSDMap tmpmap; // use a tmpmap here, so we do not dirty origin map..
    int from = -1;
    int to = -1;
    {
      // insert a valid pg_upmap_item
      vector<int> ec_up;
      int ec_up_primary;
      osdmap.pg_to_raw_up(ec_pgid, &ec_up, &ec_up_primary);
      ASSERT_TRUE(!ec_up.empty());
      from = *(ec_up.begin());
      ASSERT_TRUE(from >= 0);
      for (int i = 0; i < (int)get_num_osds(); i++) {
        if (std::find(ec_up.begin(), ec_up.end(), i) == ec_up.end()) {
          to = i;
          break;
        }
      }
      ASSERT_TRUE(to >= 0);
      ASSERT_TRUE(from != to);
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      new_pg_upmap_items.push_back(make_pair(from, to));
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      pending_inc.new_pg_upmap_items[ec_pgid] =
      mempool::osdmap::vector<pair<int32_t,int32_t>>(
        new_pg_upmap_items.begin(), new_pg_upmap_items.end());
      tmpmap.deepish_copy_from(osdmap);
      tmpmap.apply_incremental(pending_inc);
      ASSERT_TRUE(tmpmap.have_pg_upmaps(ec_pgid));
    }
    {
      // mark one of the target OSDs of the above pg_upmap_item as out
      OSDMap::Incremental pending_inc(tmpmap.get_epoch() + 1);
      pending_inc.new_weight[to] = CEPH_OSD_OUT;
      tmpmap.apply_incremental(pending_inc);
      ASSERT_TRUE(tmpmap.is_out(to));
      ASSERT_TRUE(tmpmap.have_pg_upmaps(ec_pgid));
    }
    {
      // *clean_pg_upmaps* should be able to remove the above *bad* mapping
      OSDMap::Incremental pending_inc(tmpmap.get_epoch() + 1);
      clean_pg_upmaps(g_ceph_context, tmpmap, pending_inc);
      tmpmap.apply_incremental(pending_inc);
      ASSERT_TRUE(!tmpmap.have_pg_upmaps(ec_pgid));
    }
  }

  {
    // http://tracker.ceph.com/issues/37968
    
    // build a temporary crush topology of 2 hosts, 3 osds per host
    OSDMap tmp; // use a tmpmap here, so we do not dirty origin map..
    tmp.deepish_copy_from(osdmap);
    const int expected_host_num = 2;
    int osd_per_host = get_num_osds() / expected_host_num;
    ASSERT_GE(osd_per_host, 3);
    int index = 0;
    for (int i = 0; i < (int)get_num_osds(); i++) {
      if (i && i % osd_per_host == 0) {
        ++index;
      }
      stringstream osd_name;
      stringstream host_name;
      vector<string> move_to;
      osd_name << "osd." << i;
      host_name << "host-" << index;
      move_to.push_back("root=default");
      string host_loc = "host=" + host_name.str();
      move_to.push_back(host_loc);
      auto r = crush_move(tmp, osd_name.str(), move_to);
      ASSERT_EQ(0, r);
    }
      
    // build crush rule
    CrushWrapper crush;
    get_crush(tmp, crush);
    string rule_name = "rule_37968";
    int rule_type = pg_pool_t::TYPE_ERASURE;
    ASSERT_TRUE(!crush.rule_exists(rule_name));
    int rno;
    for (rno = 0; rno < crush.get_max_rules(); rno++) {
      if (!crush.rule_exists(rno))
        break;
    }
    string root_name = "default";
    int root = crush.get_item_id(root_name);
    int steps = 6;
    crush_rule *rule = crush_make_rule(steps, rule_type);
    int step = 0;
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, root, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSE_INDEP, 2, 1 /* host*/); 
    crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSE_INDEP, 2, 0 /* osd */); 
    crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
    ASSERT_TRUE(step == steps);
    auto r = crush_add_rule(crush.get_crush_map(), rule, rno);
    ASSERT_TRUE(r >= 0);
    crush.set_rule_name(rno, rule_name);
    {
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      pending_inc.crush.clear();
      crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
      tmp.apply_incremental(pending_inc);
    }

    // create a erasuce-coded pool referencing the above rule
    int64_t pool_37968;
    {
      OSDMap::Incremental new_pool_inc(tmp.get_epoch() + 1);
      new_pool_inc.new_pool_max = tmp.get_pool_max();
      new_pool_inc.fsid = tmp.get_fsid();
      pg_pool_t empty;
      pool_37968 = ++new_pool_inc.new_pool_max;
      pg_pool_t *p = new_pool_inc.get_new_pool(pool_37968, &empty);
      p->size = 4;
      p->set_pg_num(8);
      p->set_pgp_num(8);
      p->type = pg_pool_t::TYPE_ERASURE;
      p->crush_rule = rno;
      p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
      new_pool_inc.new_pool_names[pool_37968] = "pool_37968";
      tmp.apply_incremental(new_pool_inc);
    }

    pg_t ec_pg(0, pool_37968);
    pg_t ec_pgid = tmp.raw_pg_to_pg(ec_pg);
    int from = -1;
    int to = -1;
    {
      // insert a valid pg_upmap_item
      vector<int> ec_up;
      int ec_up_primary;
      tmp.pg_to_raw_up(ec_pgid, &ec_up, &ec_up_primary);
      ASSERT_TRUE(ec_up.size() == 4);
      from = *(ec_up.begin());
      ASSERT_TRUE(from >= 0);
      auto parent = tmp.crush->get_parent_of_type(from, 1 /* host */, rno);
      ASSERT_TRUE(parent < 0);
      // pick an osd of the same parent with *from*
      for (int i = 0; i < (int)get_num_osds(); i++) {
        if (std::find(ec_up.begin(), ec_up.end(), i) == ec_up.end()) {
          auto p = tmp.crush->get_parent_of_type(i, 1 /* host */, rno);
          if (p == parent) {
            to = i;
            break;
          }
        }
      }
      ASSERT_TRUE(to >= 0);
      ASSERT_TRUE(from != to);
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      new_pg_upmap_items.push_back(make_pair(from, to));
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      pending_inc.new_pg_upmap_items[ec_pgid] =
        mempool::osdmap::vector<pair<int32_t,int32_t>>(
          new_pg_upmap_items.begin(), new_pg_upmap_items.end());
      tmp.apply_incremental(pending_inc);
      ASSERT_TRUE(tmp.have_pg_upmaps(ec_pgid));
    }
    {
      // *clean_pg_upmaps* should not remove the above upmap_item
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      clean_pg_upmaps(g_ceph_context, tmp, pending_inc);
      tmp.apply_incremental(pending_inc);
      ASSERT_TRUE(tmp.have_pg_upmaps(ec_pgid));
    }
  }

  {
    // TEST pg_upmap
    {
      // STEP-1: enumerate all children of up[0]'s parent,
      // replace up[1] with one of them (other than up[0])
      int parent = osdmap.crush->get_parent_of_type(up[0],
        osdmap.crush->get_type_id("host"));
      set<int> candidates;
      osdmap.crush->get_leaves(osdmap.crush->get_item_name(parent), &candidates);
      ASSERT_LT(1U, candidates.size());
      int replaced_by = -1;
      for (auto c: candidates) {
        if (c != up[0]) {
          replaced_by = c;
          break;
        }
      }
      {
        // Check we can handle a negative pg_upmap value
        vector<int32_t> new_pg_upmap;
        new_pg_upmap.push_back(up[0]);
        new_pg_upmap.push_back(-823648512);
        OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
        pending_inc.new_pg_upmap[pgid] = mempool::osdmap::vector<int32_t>(
            new_pg_upmap.begin(), new_pg_upmap.end());
        osdmap.apply_incremental(pending_inc);
        vector<int> new_up;
        int new_up_primary;
        // crucial call - _apply_upmap should ignore the negative value
        osdmap.pg_to_raw_up(pgid, &new_up, &new_up_primary);
      }
      ASSERT_NE(-1, replaced_by);
      // generate a new pg_upmap item and apply
      vector<int32_t> new_pg_upmap;
      new_pg_upmap.push_back(up[0]);
      new_pg_upmap.push_back(replaced_by); // up[1] -> replaced_by
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      pending_inc.new_pg_upmap[pgid] = mempool::osdmap::vector<int32_t>(
        new_pg_upmap.begin(), new_pg_upmap.end());
      osdmap.apply_incremental(pending_inc);
      {
        // validate pg_upmap is there
        vector<int> new_up;
        int new_up_primary;
        osdmap.pg_to_raw_up(pgid, &new_up, &new_up_primary);
        ASSERT_EQ(new_up.size(), up.size());
        ASSERT_EQ(new_up[0], new_pg_upmap[0]);
        ASSERT_EQ(new_up[1], new_pg_upmap[1]);
        // and we shall have two OSDs from a same host now..
        int parent_0 = osdmap.crush->get_parent_of_type(new_up[0],
          osdmap.crush->get_type_id("host"));
        int parent_1 = osdmap.crush->get_parent_of_type(new_up[1],
          osdmap.crush->get_type_id("host"));
        ASSERT_EQ(parent_0, parent_1);
      }
    }
    {
      // STEP-2: apply cure
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      clean_pg_upmaps(g_ceph_context, osdmap, pending_inc);
      osdmap.apply_incremental(pending_inc);
      {
        // validate pg_upmap is gone (reverted)
        vector<int> new_up;
        int new_up_primary;
        osdmap.pg_to_raw_up(pgid, &new_up, &new_up_primary);
        ASSERT_EQ(new_up, up);
        ASSERT_EQ(new_up_primary, up_primary);
      }
    }
  }

  {
    // TEST pg_upmap_items
    // enumerate all used hosts first
    set<int> parents;
    for (auto u: up) {
      int parent = osdmap.crush->get_parent_of_type(u,
        osdmap.crush->get_type_id("host"));
      ASSERT_GT(0, parent);
      parents.insert(parent);
    }
    int candidate_parent = 0;
    set<int> candidate_children;
    vector<int> up_after_out;
    {
      // STEP-1: try mark out up[1] and all other OSDs from the same host
      int parent = osdmap.crush->get_parent_of_type(up[1],
        osdmap.crush->get_type_id("host"));
      set<int> children;
      osdmap.crush->get_leaves(osdmap.crush->get_item_name(parent),
        &children);
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      for (auto c: children) {
        pending_inc.new_weight[c] = CEPH_OSD_OUT;
      }
      OSDMap tmpmap;
      tmpmap.deepish_copy_from(osdmap);
      tmpmap.apply_incremental(pending_inc);
      vector<int> new_up;
      int new_up_primary;
      tmpmap.pg_to_raw_up(pgid, &new_up, &new_up_primary);
      // verify that we'll have OSDs from a different host..
      int will_choose = -1;
      for (auto o: new_up) {
        int parent = tmpmap.crush->get_parent_of_type(o,
          osdmap.crush->get_type_id("host"));
        if (!parents.count(parent)) {
          will_choose = o;
          candidate_parent = parent; // record
          break;
        }
      }
      ASSERT_LT(-1, will_choose); // it is an OSD!
      ASSERT_NE(candidate_parent, 0);
      osdmap.crush->get_leaves(osdmap.crush->get_item_name(candidate_parent),
        &candidate_children);
      ASSERT_TRUE(candidate_children.count(will_choose));
      candidate_children.erase(will_choose);
      ASSERT_FALSE(candidate_children.empty());
      up_after_out = new_up; // needed for verification..
    }
    {
      // Make sure we can handle a negative pg_upmap_item
      int victim = up[0];
      int replaced_by = -823648512;
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      new_pg_upmap_items.push_back(make_pair(victim, replaced_by));
      // apply
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      pending_inc.new_pg_upmap_items[pgid] =
        mempool::osdmap::vector<pair<int32_t,int32_t>>(
        new_pg_upmap_items.begin(), new_pg_upmap_items.end());
      osdmap.apply_incremental(pending_inc);
      vector<int> new_up;
      int new_up_primary;
      // crucial call - _apply_upmap should ignore the negative value
      osdmap.pg_to_raw_up(pgid, &new_up, &new_up_primary);
    }
    {
      // STEP-2: generating a new pg_upmap_items entry by
      // replacing up[0] with one coming from candidate_children
      int victim = up[0];
      int replaced_by = *candidate_children.begin();
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      new_pg_upmap_items.push_back(make_pair(victim, replaced_by));
      // apply
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      pending_inc.new_pg_upmap_items[pgid] =
        mempool::osdmap::vector<pair<int32_t,int32_t>>(
        new_pg_upmap_items.begin(), new_pg_upmap_items.end());
      osdmap.apply_incremental(pending_inc);
      {
        // validate pg_upmap_items is there
        vector<int> new_up;
        int new_up_primary;
        osdmap.pg_to_raw_up(pgid, &new_up, &new_up_primary);
        ASSERT_EQ(new_up.size(), up.size());
        ASSERT_TRUE(std::find(new_up.begin(), new_up.end(), replaced_by) !=
          new_up.end());
        // and up[1] too
        ASSERT_TRUE(std::find(new_up.begin(), new_up.end(), up[1]) !=
          new_up.end());
      }
    }
    {
      // STEP-3: mark out up[1] and all other OSDs from the same host
      int parent = osdmap.crush->get_parent_of_type(up[1],
        osdmap.crush->get_type_id("host"));
      set<int> children;
      osdmap.crush->get_leaves(osdmap.crush->get_item_name(parent),
        &children);
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      for (auto c: children) {
        pending_inc.new_weight[c] = CEPH_OSD_OUT;
      }
      osdmap.apply_incremental(pending_inc);
      {
        // validate we have two OSDs from the same host now..
        vector<int> new_up;
        int new_up_primary;
        osdmap.pg_to_raw_up(pgid, &new_up, &new_up_primary);
        ASSERT_EQ(up.size(), new_up.size());
        int parent_0 = osdmap.crush->get_parent_of_type(new_up[0],
          osdmap.crush->get_type_id("host"));
        int parent_1 = osdmap.crush->get_parent_of_type(new_up[1],
          osdmap.crush->get_type_id("host"));
        ASSERT_EQ(parent_0, parent_1);
      } 
    }
    {
      // STEP-4: apply cure
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      clean_pg_upmaps(g_ceph_context, osdmap, pending_inc);
      osdmap.apply_incremental(pending_inc);
      {
        // validate pg_upmap_items is gone (reverted)
        vector<int> new_up;
        int new_up_primary;
        osdmap.pg_to_raw_up(pgid, &new_up, &new_up_primary);
        ASSERT_EQ(new_up, up_after_out);
      }
    }
  }
}

TEST_F(OSDMapTest, CleanPGUpmapPrimaries) {
  // Set up a default osdmap
  set_up_map();

  // Arrange CRUSH topology with 3 hosts; 2 OSDs per host
  const int EXPECTED_HOST_NUM = 3;
  int osd_per_host = get_num_osds() / EXPECTED_HOST_NUM;
  ASSERT_GE(osd_per_host, 2);
  int index = 0;
  for (int i = 0; i < (int)get_num_osds(); i++) {
    if (i && i % osd_per_host == 0) {
      ++index;
    }
    stringstream osd_name;
    stringstream host_name;
    vector<string> move_to;
    osd_name << "osd." << i;
    host_name << "host-" << index;
    move_to.push_back("root=default");
    string host_loc = "host=" + host_name.str();
    move_to.push_back(host_loc);
    int r = crush_move(osdmap, osd_name.str(), move_to);
    ASSERT_EQ(0, r);
  }

  // Create a replicated CRUSH rule
  const string upmap_primary_rule = "upmap_primary";
  int upmap_primary_rule_no = crush_rule_create_replicated(
    upmap_primary_rule, "default", "host");
  ASSERT_LT(0, upmap_primary_rule_no);

  // Create a replicated pool (size 3) with 64 PGs
  OSDMap::Incremental new_pool_inc(osdmap.get_epoch() + 1);
  new_pool_inc.new_pool_max = osdmap.get_pool_max();
  new_pool_inc.fsid = osdmap.get_fsid();
  pg_pool_t empty;
  uint64_t upmap_primary_pool_id = ++new_pool_inc.new_pool_max;
  pg_pool_t *p = new_pool_inc.get_new_pool(upmap_primary_pool_id, &empty);
  p->size = 3;
  p->set_pg_num(64);
  p->set_pgp_num(64);
  p->type = pg_pool_t::TYPE_REPLICATED;
  p->crush_rule = upmap_primary_rule_no;
  p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
  new_pool_inc.new_pool_names[upmap_primary_pool_id] = "upmap_primary_pool";
  osdmap.apply_incremental(new_pool_inc);

  {
    // Sanity check - we shouldn't have any pg_upmap_primary entries yet
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 0);

    // Create valid pg_upmap_primary mappings on the "upmap_primary_pool"
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    OSDMap tmp_osd_map;
    tmp_osd_map.deepish_copy_from(osdmap);
    int num_changes = osdmap.balance_primaries(g_ceph_context, upmap_primary_pool_id,
		                               &pending_inc, tmp_osd_map);
    osdmap.apply_incremental(pending_inc);
      
    // Check for mappings; `balance_primaries` should have created 10 pg_upmap_primary
    //   mappings for this configuration
    ASSERT_EQ(num_changes, 10);
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 10);
  }

  // -------TEST 1: Reduce number of PGs --------------
  // For the sake of the unit test, we will simulate reducing the pg_num by removing
  //   the current pool and swapping it out with a new pool that has all the same info,
  //   except a decreased pg_num  
  {
    // Remove current pool
    OSDMap::Incremental remove_pool_inc(osdmap.get_epoch() + 1);
    remove_pool_inc.old_pools.insert(osdmap.lookup_pg_pool_name("upmap_primary_pool"));
    osdmap.apply_incremental(remove_pool_inc);

    // Add same pool back in with reduced pg_num (64 --> 16)
    OSDMap::Incremental reduced_pool_inc(osdmap.get_epoch() + 1);
    pg_pool_t new_empty;
    pg_pool_t *reduced_pool = reduced_pool_inc.get_new_pool(upmap_primary_pool_id, &new_empty);
    reduced_pool->size = 3;
    reduced_pool->set_pg_num(16);
    reduced_pool->set_pgp_num(16);
    reduced_pool->type = pg_pool_t::TYPE_REPLICATED;
    reduced_pool->crush_rule = upmap_primary_rule_no;
    reduced_pool->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    reduced_pool_inc.new_pool_names[upmap_primary_pool_id] = "upmap_primary_pool";
    osdmap.apply_incremental(reduced_pool_inc);
  }
  {
    // Clean invalid pg_upmap_primary entries
    OSDMap::Incremental cleanup_inc(osdmap.get_epoch() + 1);
    clean_pg_upmaps(g_ceph_context, osdmap, cleanup_inc);
    osdmap.apply_incremental(cleanup_inc);

    // Ensure that all pg_upmap_primary mappings have been removed
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 0);
  }

  // -------TEST 2: Create Invalid Mapping --------------
  {
    // Create 10 valid pg_upmap_primary mappings on the "upmap_primary_pool".
    //   Valid mappings are where a new primary is set to an OSD that already exists
    //   in the PG up set but which is not the current primary OSD.
    OSDMap::Incremental valid_mappings_inc(osdmap.get_epoch() + 1);
    std::cout << osdmap << std::endl;
    for (int pg_num = 0; pg_num < 10; ++pg_num) {
      pg_t rawpg(pg_num, upmap_primary_pool_id);
      pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
      vector<int> raw, up;
      osdmap.pg_to_raw_upmap(rawpg, &raw, &up);
      int new_primary = raw[1]; // pick the second OSD to be the new prim (this is valid!)
      ASSERT_NE(raw[0], new_primary);
      valid_mappings_inc.new_pg_upmap_primary[pgid] = new_primary;
    }
    osdmap.apply_incremental(valid_mappings_inc);

    // Check for 10 pg_upmap_primary mappings.
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 10);
  }
  {
    // Make an illegal mapping on the next PG by setting the primary
    // to an OSD that exists outside the up set.
    OSDMap::Incremental illegal_mapping_inc(osdmap.get_epoch() +1);
    pg_t rawpg(10, upmap_primary_pool_id);
    pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
    vector<int> raw, up;
    osdmap.pg_to_raw_upmap(rawpg, &raw, &up);
    int new_primary = 2;
    for (int osd : raw) {
      ASSERT_NE(osd, new_primary);
    }
    illegal_mapping_inc.new_pg_upmap_primary[pgid] = new_primary;
    osdmap.apply_incremental(illegal_mapping_inc);
  }
  {
    // Check for 11 mappings (10 legal, 1 illegal)
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 11);

    // Clean invalid pg_upmap_primary entry
    OSDMap::Incremental cleanup_inc(osdmap.get_epoch() + 1);
    clean_pg_upmaps(g_ceph_context, osdmap, cleanup_inc);
    osdmap.apply_incremental(cleanup_inc);

    // Ensure that the illegal mapping was removed
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 10);
  }

  // -------TEST 3: Mark an OSD Out --------------
  {
    // mark one of the OSDs out
    OSDMap::Incremental out_osd_inc(osdmap.get_epoch() + 1);
    out_osd_inc.new_weight[0] = CEPH_OSD_OUT;
    osdmap.apply_incremental(out_osd_inc);
    ASSERT_TRUE(osdmap.is_out(0));
    std::cout << osdmap << std::endl;
  }
  {
    // Clean mappings for out OSDs
    OSDMap::Incremental cleanup_inc(osdmap.get_epoch() + 1);
    clean_pg_upmaps(g_ceph_context, osdmap, cleanup_inc);
    osdmap.apply_incremental(cleanup_inc);

    // Ensure that mappings with out OSDs were removed
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 7);
  }

  // -------TEST 4: Create redundant mapping -----
  {
    // Make a redundant mapping on the next PG by setting the primary
    // to an OSD that is already primary.
    OSDMap::Incremental redundant_mapping_inc(osdmap.get_epoch() +1);
    pg_t rawpg(10, upmap_primary_pool_id);
    pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
    vector<int> raw, up;
    osdmap.pg_to_raw_upmap(rawpg, &raw, &up);
    int new_primary = 3;
    ASSERT_EQ(raw[0], new_primary);
    redundant_mapping_inc.new_pg_upmap_primary[pgid] = new_primary;
    osdmap.apply_incremental(redundant_mapping_inc);
  }
  {
    // Check for 8 mappings (7 legal, 1 illegal)
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 8);

    // Clean invalid pg_upmap_primary entry
    OSDMap::Incremental cleanup_inc(osdmap.get_epoch() + 1);
    clean_pg_upmaps(g_ceph_context, osdmap, cleanup_inc);
    osdmap.apply_incremental(cleanup_inc);

    // Ensure that the illegal mapping was removed
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 7);
  }

  // -------TEST 5: Delete the pool --------------
  {
    // Delete "upmap_primary_pool"
    OSDMap::Incremental delete_pool_inc(osdmap.get_epoch() + 1);
    delete_pool_inc.old_pools.insert(osdmap.lookup_pg_pool_name("upmap_primary_pool"));
    osdmap.apply_incremental(delete_pool_inc);
  }
  {
    // Verify that mappings (now invalid) still exist before cleanup
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 7);

    // Clean invalid pg_upmap_primary entries
    OSDMap::Incremental cleanup_inc(osdmap.get_epoch() + 1);
    clean_pg_upmaps(g_ceph_context, osdmap, cleanup_inc);
    osdmap.apply_incremental(cleanup_inc);

    // Ensure that all pg_upmap_primary mappings have been removed
    ASSERT_EQ(osdmap.get_num_pg_upmap_primaries(), 0);
  }
}

TEST_F(OSDMapTest, BUG_38897) {
  // http://tracker.ceph.com/issues/38897
  // build a fresh map with 12 OSDs, without any default pools
  set_up_map(12, true);
  const string pool_1("pool1");
  const string pool_2("pool2");
  int64_t pool_1_id = -1;

  {
    // build customized crush rule for "pool1"
    string host_name = "host_for_pool_1";
    // build a customized host to capture osd.1~5
    for (int i = 1; i < 5; i++) {
      stringstream osd_name;
      vector<string> move_to;
      osd_name << "osd." << i;
      move_to.push_back("root=default");
      string host_loc = "host=" + host_name;
      move_to.push_back(host_loc);
      auto r = crush_move(osdmap, osd_name.str(), move_to);
      ASSERT_EQ(0, r);
    }
    CrushWrapper crush;
    get_crush(osdmap, crush);
    auto host_id = crush.get_item_id(host_name);
    ASSERT_TRUE(host_id < 0);
    string rule_name = "rule_for_pool1";
    int rule_type = pg_pool_t::TYPE_REPLICATED;
    ASSERT_TRUE(!crush.rule_exists(rule_name));
    int rno;
    for (rno = 0; rno < crush.get_max_rules(); rno++) {
      if (!crush.rule_exists(rno))
        break;
    }
    int steps = 7;
    crush_rule *rule = crush_make_rule(steps, rule_type);
    int step = 0;
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
    // always choose osd.0
    crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, 0, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
    // then pick any other random osds
    crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, host_id, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSELEAF_FIRSTN, 2, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
    ASSERT_TRUE(step == steps);
    auto r = crush_add_rule(crush.get_crush_map(), rule, rno);
    ASSERT_TRUE(r >= 0);
    crush.set_rule_name(rno, rule_name);
    {
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      pending_inc.crush.clear();
      crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
      osdmap.apply_incremental(pending_inc);
    }

    // create "pool1"
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.new_pool_max = osdmap.get_pool_max();
    auto pool_id = ++pending_inc.new_pool_max;
    pool_1_id = pool_id;
    pg_pool_t empty;
    auto p = pending_inc.get_new_pool(pool_id, &empty);
    p->size = 3;
    p->min_size = 1;
    p->set_pg_num(3);
    p->set_pgp_num(3);
    p->type = pg_pool_t::TYPE_REPLICATED;
    p->crush_rule = rno;
    p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    pending_inc.new_pool_names[pool_id] = pool_1;
    osdmap.apply_incremental(pending_inc);
    ASSERT_TRUE(osdmap.have_pg_pool(pool_id));
    ASSERT_TRUE(osdmap.get_pool_name(pool_id) == pool_1);
    {
      for (unsigned i = 0; i < 3; i++) {
        // 1.x -> [1]
        pg_t rawpg(i, pool_id);
        pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
        vector<int> up;
        int up_primary;
        osdmap.pg_to_raw_up(pgid, &up, &up_primary);
        ASSERT_TRUE(up.size() == 3);
        ASSERT_TRUE(up[0] == 0);

        // insert a new pg_upmap
        vector<int32_t> new_up;
        // and remap 1.x to osd.1 only
        // this way osd.0 is deemed to be *underfull*
        // and osd.1 is deemed to be *overfull*
        new_up.push_back(1);
        {
          OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
          pending_inc.new_pg_upmap[pgid] = mempool::osdmap::vector<int32_t>(
            new_up.begin(), new_up.end());
          osdmap.apply_incremental(pending_inc);
        }
        osdmap.pg_to_raw_up(pgid, &up, &up_primary);
        ASSERT_TRUE(up.size() == 1);
        ASSERT_TRUE(up[0] == 1);
      }
    }
  }

  {
    // build customized crush rule for "pool2"
    string host_name = "host_for_pool_2";
    // build a customized host to capture osd.6~11
    for (int i = 6; i < (int)get_num_osds(); i++) {
      stringstream osd_name;
      vector<string> move_to;
      osd_name << "osd." << i;
      move_to.push_back("root=default");
      string host_loc = "host=" + host_name;
      move_to.push_back(host_loc);
      auto r = crush_move(osdmap, osd_name.str(), move_to);
      ASSERT_EQ(0, r);
    }
    CrushWrapper crush;
    get_crush(osdmap, crush);
    auto host_id = crush.get_item_id(host_name);
    ASSERT_TRUE(host_id < 0);
    string rule_name = "rule_for_pool2";
    int rule_type = pg_pool_t::TYPE_REPLICATED;
    ASSERT_TRUE(!crush.rule_exists(rule_name));
    int rno;
    for (rno = 0; rno < crush.get_max_rules(); rno++) {
      if (!crush.rule_exists(rno))
        break;
    }
    int steps = 7;
    crush_rule *rule = crush_make_rule(steps, rule_type);
    int step = 0;
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
    // always choose osd.0
    crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, 0, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
    // then pick any other random osds
    crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, host_id, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSELEAF_FIRSTN, 2, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
    ASSERT_TRUE(step == steps);
    auto r = crush_add_rule(crush.get_crush_map(), rule, rno);
    ASSERT_TRUE(r >= 0);
    crush.set_rule_name(rno, rule_name);
    {
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      pending_inc.crush.clear();
      crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
      osdmap.apply_incremental(pending_inc);
    }

    // create "pool2"
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.new_pool_max = osdmap.get_pool_max();
    auto pool_id = ++pending_inc.new_pool_max;
    pg_pool_t empty;
    auto p = pending_inc.get_new_pool(pool_id, &empty);
    p->size = 3;
    // include a single PG
    p->set_pg_num(1);
    p->set_pgp_num(1);
    p->type = pg_pool_t::TYPE_REPLICATED;
    p->crush_rule = rno;
    p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    pending_inc.new_pool_names[pool_id] = pool_2;
    osdmap.apply_incremental(pending_inc);
    ASSERT_TRUE(osdmap.have_pg_pool(pool_id));
    ASSERT_TRUE(osdmap.get_pool_name(pool_id) == pool_2);
    pg_t rawpg(0, pool_id);
    pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
    EXPECT_TRUE(!osdmap.have_pg_upmaps(pgid));
    vector<int> up;
    int up_primary;
    osdmap.pg_to_raw_up(pgid, &up, &up_primary);
    ASSERT_TRUE(up.size() == 3);
    ASSERT_TRUE(up[0] == 0);

    {
      // build a pg_upmap_item that will
      // remap pg out from *underfull* osd.0
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      new_pg_upmap_items.push_back(make_pair(0, 10)); // osd.0 -> osd.10
      OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
      pending_inc.new_pg_upmap_items[pgid] =
      mempool::osdmap::vector<pair<int32_t,int32_t>>(
        new_pg_upmap_items.begin(), new_pg_upmap_items.end());
      osdmap.apply_incremental(pending_inc);
      ASSERT_TRUE(osdmap.have_pg_upmaps(pgid));
      vector<int> up;
      int up_primary;
      osdmap.pg_to_raw_up(pgid, &up, &up_primary);
      ASSERT_TRUE(up.size() == 3);
      ASSERT_TRUE(up[0] == 10);
    }
  }

  // ready to go
  {
    ASSERT_TRUE(pool_1_id >= 0);
    balance_capacity(pool_1_id);
  }
}

TEST_F(OSDMapTest, BUG_40104) {
  // http://tracker.ceph.com/issues/40104
  int big_osd_num = 5000;
  int big_pg_num = 10000;
  set_up_map(big_osd_num, true);
  int pool_id;
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.new_pool_max = osdmap.get_pool_max();
    pool_id = ++pending_inc.new_pool_max;
    pg_pool_t empty;
    auto p = pending_inc.get_new_pool(pool_id, &empty);
    p->size = 3;
    p->min_size = 1;
    p->set_pg_num(big_pg_num);
    p->set_pgp_num(big_pg_num);
    p->type = pg_pool_t::TYPE_REPLICATED;
    p->crush_rule = 0;
    p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    pending_inc.new_pool_names[pool_id] = "big_pool";
    osdmap.apply_incremental(pending_inc);
    ASSERT_TRUE(osdmap.have_pg_pool(pool_id));
    ASSERT_TRUE(osdmap.get_pool_name(pool_id) == "big_pool");
  }
  {
    // generate pg_upmap_items for each pg
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    for (int i = 0; i < big_pg_num; i++) {
      pg_t rawpg(i, pool_id);
      pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
      vector<int> up;
      int up_primary;
      osdmap.pg_to_raw_up(pgid, &up, &up_primary);
      ASSERT_TRUE(up.size() == 3);
      int victim = up[0];
      int replaced_by = random() % big_osd_num;
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      // note that it might or might not be valid, we don't care
      new_pg_upmap_items.push_back(make_pair(victim, replaced_by));
      pending_inc.new_pg_upmap_items[pgid] =
        mempool::osdmap::vector<pair<int32_t,int32_t>>(
          new_pg_upmap_items.begin(), new_pg_upmap_items.end());
    }
    osdmap.apply_incremental(pending_inc);
  }
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    auto start = mono_clock::now();
    clean_pg_upmaps(g_ceph_context, osdmap, pending_inc);
    auto latency = mono_clock::now() - start;
    std::cout << "clean_pg_upmaps (~" << big_pg_num
              << " pg_upmap_items) latency:" << timespan_str(latency)
              << std::endl;
  }
}

TEST_F(OSDMapTest, TryDropRemapOverfullBothOverfull) {
  // https://tracker.ceph.com/issues/63137
  //
  // try_drop_remap_overfull must not drop a [um_from -> osd] pair when
  // um_from is itself overfull: the drop returns the PG to an OSD that
  // already carries too many PGs, providing no net improvement.
  //
  // Setup (size=1, 12 PGs, 3 OSDs, target=4 each):
  //   pg_upmap:       pg0..pg6 -> osd.0 (7 PGs), pg7..pg11 -> osd.1 (5 PGs)
  //   pg_upmap_items: pg6: [osd.0 -> osd.1]
  //   pgs_by_osd:     osd.0=6 (+2), osd.1=6 (+2), osd.2=0 (-4)
  //
  // Dropping pg6's entry would return it to osd.0, raising osd.0's deviation
  // from +2 to +3 while lowering osd.1's from +2 to +1 -- a net wash that
  // leaves one OSD worse off.
  set_up_map(3, true);

  OSDMap::Incremental pool_inc(osdmap.get_epoch() + 1);
  pool_inc.new_pool_max = osdmap.get_pool_max();
  pg_pool_t empty;
  int64_t pool_id = ++pool_inc.new_pool_max;
  pg_pool_t *p = pool_inc.get_new_pool(pool_id, &empty);
  p->size = 1;
  p->min_size = 1;
  p->set_pg_num(12);
  p->set_pgp_num(12);
  p->type = pg_pool_t::TYPE_REPLICATED;
  p->crush_rule = 0;
  p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
  pool_inc.new_pool_names[pool_id] = "testpool";
  osdmap.apply_incremental(pool_inc);

  // Force placement via pg_upmap: pg0..pg6 -> osd.0, pg7..pg11 -> osd.1
  {
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    for (int i = 0; i <= 6; ++i) {
      pg_t pg = osdmap.raw_pg_to_pg(pg_t(i, pool_id));
      inc.new_pg_upmap[pg] = mempool::osdmap::vector<int32_t>{0};
    }
    for (int i = 7; i <= 11; ++i) {
      pg_t pg = osdmap.raw_pg_to_pg(pg_t(i, pool_id));
      inc.new_pg_upmap[pg] = mempool::osdmap::vector<int32_t>{1};
    }
    osdmap.apply_incremental(inc);
  }

  // Add pg_upmap_items pg6: [osd.0 -> osd.1]
  // pgs_by_osd after all upmaps: osd.0=6 (+2), osd.1=6 (+2), osd.2=0 (-4)
  pg_t pg6 = osdmap.raw_pg_to_pg(pg_t(6, pool_id));
  {
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    inc.new_pg_upmap_items[pg6] =
      mempool::osdmap::vector<pair<int32_t,int32_t>>{{0, 1}};
    osdmap.apply_incremental(inc);
  }

  // Verify pg6 acts from osd.1 before the balancer runs
  {
    vector<int> up;
    int up_primary;
    osdmap.pg_to_up_acting_osds(pg6, &up, &up_primary, nullptr, nullptr);
    ASSERT_EQ(up[0], 1);
  }

  set<int64_t> only_pools = {pool_id};
  OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
  osdmap.calc_pg_upmaps(g_ceph_context, 1, 100, only_pools, &pending_inc);

  OSDMap newmap;
  newmap.deepish_copy_from(osdmap);
  newmap.apply_incremental(pending_inc);

  // pg6 must still act from osd.1: returning it to osd.0 would not improve
  // the distribution (osd.0 deviation would rise from +2 to +3).
  {
    vector<int> up;
    int up_primary;
    newmap.pg_to_up_acting_osds(pg6, &up, &up_primary, nullptr, nullptr);
    ASSERT_EQ(up[0], 1);
  }
}

TEST_F(OSDMapTest, BUG_63137_calc_pg_upmaps_perf) {
  // https://tracker.ceph.com/issues/63137
  //
  // try_drop_remap_overfull used to call test_change (full stddev recompute
  // over all OSDs) for every incoming pg_upmap_items pair that cannot improve
  // distribution.  With R incoming pairs per cohort OSD, that is O(n_cohort*R)
  // wasted test_change calls.
  //
  // Setup (size=1, n_osds=600, pg_num=6000, target=10 per OSD):
  //   cohort OSDs 0..499: 12 PGs each (deviation +2)
  //   sink   OSDs 500..599: 0 PGs each (deviation -10)
  //
  //   pg_upmap:       pg(i*12+j) -> osd.i   for i in 0..499, j in 0..11
  //   pg_upmap_items: pg(i*12+k) [osd.i -> osd.(i+k)%500]   k in 1..R
  //
  // After all upmaps each cohort OSD has (12-R) natural + R incoming = 12 PGs.
  // When processing overfull osd.i, there are R incoming ring pairs with
  // um_from also at deviation +2. Old code tried dropping each and paid
  // test_change; new code skips them with the um_from overload check.
  const int n_cohort = 500;
  const int n_sink = 100;
  const int n_osds = n_cohort + n_sink;
  const int pgs_per_cohort = 12;
  const int total_pgs = n_cohort * pgs_per_cohort;
  const int R = 5;

  set_up_map(n_osds, true);

  int pool_id;
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.new_pool_max = osdmap.get_pool_max();
    pool_id = ++pending_inc.new_pool_max;
    pg_pool_t empty;
    auto p = pending_inc.get_new_pool(pool_id, &empty);
    p->size = 1;
    p->min_size = 1;
    p->set_pg_num(total_pgs);
    p->set_pgp_num(total_pgs);
    p->type = pg_pool_t::TYPE_REPLICATED;
    p->crush_rule = 0;
    p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    pending_inc.new_pool_names[pool_id] = "perf_pool";
    osdmap.apply_incremental(pending_inc);
    ASSERT_TRUE(osdmap.have_pg_pool(pool_id));
  }

  // pg_upmap: assign all PGs for cohort OSD i to osd.i
  // pg_upmap_items ring: pg(i*12+k) [osd.i -> osd.(i+k)%n_cohort]
  {
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    for (int i = 0; i < n_cohort; ++i) {
      for (int j = 0; j < pgs_per_cohort; ++j) {
        pg_t pg = osdmap.raw_pg_to_pg(pg_t(i * pgs_per_cohort + j, pool_id));
        inc.new_pg_upmap[pg] = mempool::osdmap::vector<int32_t>{i};
      }
      for (int k = 1; k <= R; ++k) {
        pg_t pg = osdmap.raw_pg_to_pg(pg_t(i * pgs_per_cohort + k, pool_id));
        int um_to = (i + k) % n_cohort;
        inc.new_pg_upmap_items[pg] =
          mempool::osdmap::vector<pair<int32_t,int32_t>>{{i, um_to}};
      }
    }
    osdmap.apply_incremental(inc);
  }

  {
    set<int64_t> only_pools = {pool_id};
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    auto start = mono_clock::now();
    osdmap.calc_pg_upmaps(g_ceph_context, 1, 10000, only_pools, &pending_inc);
    auto latency = mono_clock::now() - start;
    std::cout << "calc_pg_upmaps (63137 scenario, n_cohort=" << n_cohort
              << " R=" << R << ") latency: " << timespan_str(latency)
              << std::endl;
  }
}

TEST_F(OSDMapTest, BUG_42052) {
  // https://tracker.ceph.com/issues/42052
  set_up_map(6, true);
  const string pool_name("pool");
  // build customized crush rule for "pool"
  CrushWrapper crush;
  get_crush(osdmap, crush);
  string rule_name = "rule";
  int rule_type = pg_pool_t::TYPE_REPLICATED;
  ASSERT_TRUE(!crush.rule_exists(rule_name));
  int rno;
  for (rno = 0; rno < crush.get_max_rules(); rno++) {
    if (!crush.rule_exists(rno))
      break;
  }
  int steps = 8;
  crush_rule *rule = crush_make_rule(steps, rule_type);
  int step = 0;
  crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
  // always choose osd.0, osd.1, osd.2
  crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, 0, 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, 0, 1);
  crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, 0, 2);
  crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
  ASSERT_TRUE(step == steps);
  auto r = crush_add_rule(crush.get_crush_map(), rule, rno);
  ASSERT_TRUE(r >= 0);
  crush.set_rule_name(rno, rule_name);
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.crush.clear();
    crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
    osdmap.apply_incremental(pending_inc);
  }

  // create "pool"
  OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
  pending_inc.new_pool_max = osdmap.get_pool_max();
  auto pool_id = ++pending_inc.new_pool_max;
  pg_pool_t empty;
  auto p = pending_inc.get_new_pool(pool_id, &empty);
  p->size = 3;
  p->min_size = 1;
  p->set_pg_num(1);
  p->set_pgp_num(1);
  p->type = pg_pool_t::TYPE_REPLICATED;
  p->crush_rule = rno;
  p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
  pending_inc.new_pool_names[pool_id] = pool_name;
  osdmap.apply_incremental(pending_inc);
  ASSERT_TRUE(osdmap.have_pg_pool(pool_id));
  ASSERT_TRUE(osdmap.get_pool_name(pool_id) == pool_name);
  pg_t rawpg(0, pool_id);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);
  {
    // pg_upmap 1.0 [2,3,5]
    vector<int32_t> new_up{2,3,5};
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.new_pg_upmap[pgid] = mempool::osdmap::vector<int32_t>(
      new_up.begin(), new_up.end());
    osdmap.apply_incremental(pending_inc);
  }
  {
    // pg_upmap_items 1.0 [0,3,4,5]
    vector<pair<int32_t,int32_t>> new_pg_upmap_items;
    new_pg_upmap_items.push_back(make_pair(0, 3));
    new_pg_upmap_items.push_back(make_pair(4, 5));
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.new_pg_upmap_items[pgid] =
    mempool::osdmap::vector<pair<int32_t,int32_t>>(
      new_pg_upmap_items.begin(), new_pg_upmap_items.end());
    osdmap.apply_incremental(pending_inc);
  }
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    clean_pg_upmaps(g_ceph_context, osdmap, pending_inc);
    osdmap.apply_incremental(pending_inc);
    ASSERT_FALSE(osdmap.have_pg_upmaps(pgid));
  }
}

TEST_F(OSDMapTest, BUG_42485) {
  set_up_map(60);
  {
    // build a temporary crush topology of 2datacenters, 3racks per dc,
    // 1host per rack, 10osds per host
    OSDMap tmp; // use a tmpmap here, so we do not dirty origin map..
    tmp.deepish_copy_from(osdmap);
    const int expected_host_num = 6;
    int osd_per_host = (int)get_num_osds() / expected_host_num;
    ASSERT_GE(osd_per_host, 10);
    int host_per_dc = 3;
    int index = 0;
    int dc_index = 0;
    for (int i = 0; i < (int)get_num_osds(); i++) {
      if (i && i % osd_per_host == 0) {
        ++index;
      }
      if (i && i % (host_per_dc * osd_per_host) == 0) {
        ++dc_index;
      }
      stringstream osd_name;
      stringstream host_name;
      stringstream rack_name;
      stringstream dc_name;
      vector<string> move_to;
      osd_name << "osd." << i;
      host_name << "host-" << index;
      rack_name << "rack-" << index;
      dc_name << "dc-" << dc_index;
      move_to.push_back("root=default");
      string dc_loc = "datacenter=" + dc_name.str();
      move_to.push_back(dc_loc);
      string rack_loc = "rack=" + rack_name.str();
      move_to.push_back(rack_loc);
      string host_loc = "host=" + host_name.str();
      move_to.push_back(host_loc);
      auto r = crush_move(tmp, osd_name.str(), move_to);
      ASSERT_EQ(0, r);
    }

    // build crush rule
    CrushWrapper crush;
    get_crush(tmp, crush);
    string rule_name = "rule_xeus_993_1";
    int rule_type = pg_pool_t::TYPE_REPLICATED;
    ASSERT_TRUE(!crush.rule_exists(rule_name));
    int rno;
    for (rno = 0; rno < crush.get_max_rules(); rno++) {
      if (!crush.rule_exists(rno))
        break;
    }
    string root_name = "default";
    string dc_1 = "dc-0";
    int dc1 = crush.get_item_id(dc_1);
    string dc_2 = "dc-1";
    int dc2 = crush.get_item_id(dc_2);
    int steps = 8;
    crush_rule *rule = crush_make_rule(steps, rule_type);
    int step = 0;
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, dc1, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSELEAF_FIRSTN, 2, 3 /* rack */);
    crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, dc2, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSELEAF_FIRSTN, 2, 3 /* rack */);
    crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
    ASSERT_TRUE(step == steps);
    auto r = crush_add_rule(crush.get_crush_map(), rule, rno);
    ASSERT_TRUE(r >= 0);
    crush.set_rule_name(rno, rule_name);
    {
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      pending_inc.crush.clear();
      crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
      tmp.apply_incremental(pending_inc);
    }
    // create a repliacted pool referencing the above rule
    int64_t pool_xeus_993;
    {
      OSDMap::Incremental new_pool_inc(tmp.get_epoch() + 1);
      new_pool_inc.new_pool_max = tmp.get_pool_max();
      new_pool_inc.fsid = tmp.get_fsid();
      pg_pool_t empty;
      pool_xeus_993 = ++new_pool_inc.new_pool_max;
      pg_pool_t *p = new_pool_inc.get_new_pool(pool_xeus_993, &empty);
      p->size = 4;
      p->set_pg_num(4096);
      p->set_pgp_num(4096);
      p->type = pg_pool_t::TYPE_REPLICATED;
      p->crush_rule = rno;
      p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
      new_pool_inc.new_pool_names[pool_xeus_993] = "pool_xeus_993";
      tmp.apply_incremental(new_pool_inc);
    }

    pg_t rep_pg(0, pool_xeus_993);
    pg_t rep_pgid = tmp.raw_pg_to_pg(rep_pg);
    {
      int from = -1;
      int to = -1;
      vector<int> rep_up;
      int rep_up_primary;
      tmp.pg_to_raw_up(rep_pgid, &rep_up, &rep_up_primary);
      std::cout << "pgid " << rep_up << " up " << rep_up << std::endl;
      ASSERT_TRUE(rep_up.size() == 4);
      from = *(rep_up.begin());
      ASSERT_TRUE(from >= 0);
      auto dc_parent = tmp.crush->get_parent_of_type(from, 8 /* dc */, rno);
      if (dc_parent == dc1)
        dc_parent = dc2;
      else
        dc_parent = dc1;
      auto rack_parent = tmp.crush->get_parent_of_type(from, 3 /* rack */, rno);
      ASSERT_TRUE(dc_parent < 0);
      ASSERT_TRUE(rack_parent < 0);
      set<int> rack_parents;
      for (auto &i: rep_up) {
        if (i == from) continue;
        auto rack_parent = tmp.crush->get_parent_of_type(i, 3 /* rack */, rno);
        rack_parents.insert(rack_parent);
      }
      for (int i = 0; i < (int)get_num_osds(); i++) {
        if (std::find(rep_up.begin(), rep_up.end(), i) == rep_up.end()) {
          auto dc_p = tmp.crush->get_parent_of_type(i, 8 /* dc */, rno);
          auto rack_p = tmp.crush->get_parent_of_type(i, 3 /* rack */, rno);
          if (dc_p == dc_parent &&
              rack_parents.find(rack_p) == rack_parents.end()) {
            to = i;
            break;
          }
        }
      }
      ASSERT_TRUE(to >= 0);
      ASSERT_TRUE(from != to);
      std::cout << "from " << from << " to " << to << std::endl;
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      new_pg_upmap_items.push_back(make_pair(from, to));
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      pending_inc.new_pg_upmap_items[rep_pgid] =
        mempool::osdmap::vector<pair<int32_t,int32_t>>(
          new_pg_upmap_items.begin(), new_pg_upmap_items.end());
      tmp.apply_incremental(pending_inc);
      ASSERT_TRUE(tmp.have_pg_upmaps(rep_pgid));
    }
    pg_t rep_pg2(2, pool_xeus_993);
    pg_t rep_pgid2 = tmp.raw_pg_to_pg(rep_pg2);
    {
      pg_t rep_pgid = rep_pgid2;
      vector<int> from_osds{-1, -1};
      vector<int> rep_up;
      int rep_up_primary;
      tmp.pg_to_raw_up(rep_pgid, &rep_up, &rep_up_primary);
      ASSERT_TRUE(rep_up.size() == 4);
      from_osds[0] = *(rep_up.begin());
      from_osds[1] = *(rep_up.rbegin());
      std::cout << "pgid " << rep_pgid2 << " up " << rep_up << std::endl;
      ASSERT_TRUE(*(from_osds.begin()) >= 0);
      ASSERT_TRUE(*(from_osds.rbegin()) >= 0);
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      for (auto &from: from_osds) {
        int to = -1;
        auto dc_parent = tmp.crush->get_parent_of_type(from, 8 /* dc */, rno);
        if (dc_parent == dc1)
          dc_parent = dc2;
        else
          dc_parent = dc1;
        auto rack_parent = tmp.crush->get_parent_of_type(from, 3 /* rack */, rno);
        ASSERT_TRUE(dc_parent < 0);
        ASSERT_TRUE(rack_parent < 0);
        set<int> rack_parents;
        for (auto &i: rep_up) {
          if (i == from) continue;
          auto rack_parent = tmp.crush->get_parent_of_type(i, 3 /* rack */, rno);
          rack_parents.insert(rack_parent);
        }
        for (auto &i: new_pg_upmap_items) {
            auto rack_from = tmp.crush->get_parent_of_type(i.first, 3, rno);
            auto rack_to = tmp.crush->get_parent_of_type(i.second, 3, rno);
            rack_parents.insert(rack_from);
            rack_parents.insert(rack_to);
	}
        for (int i = 0; i < (int)get_num_osds(); i++) {
          if (std::find(rep_up.begin(), rep_up.end(), i) == rep_up.end()) {
            auto dc_p = tmp.crush->get_parent_of_type(i, 8 /* dc */, rno);
            auto rack_p = tmp.crush->get_parent_of_type(i, 3 /* rack */, rno);
            if (dc_p == dc_parent &&
                rack_parents.find(rack_p) == rack_parents.end()) {
              to = i;
              break;
            }
          }
        }
        ASSERT_TRUE(to >= 0);
        ASSERT_TRUE(from != to);
        std::cout << "from " << from << " to " << to << std::endl;
        new_pg_upmap_items.push_back(make_pair(from, to));
      }
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      pending_inc.new_pg_upmap_items[rep_pgid] =
        mempool::osdmap::vector<pair<int32_t,int32_t>>(
          new_pg_upmap_items.begin(), new_pg_upmap_items.end());
      tmp.apply_incremental(pending_inc);
      ASSERT_TRUE(tmp.have_pg_upmaps(rep_pgid));
    }
    {
      // *maybe_remove_pg_upmaps* should remove the above upmap_item
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      clean_pg_upmaps(g_ceph_context, tmp, pending_inc);
      tmp.apply_incremental(pending_inc);
      ASSERT_FALSE(tmp.have_pg_upmaps(rep_pgid));
      ASSERT_FALSE(tmp.have_pg_upmaps(rep_pgid2));
    }
  }
}

TEST(PGTempMap, basic)
{
  PGTempMap m;
  pg_t a(1,1);
  for (auto i=3; i<1000; ++i) {
    pg_t x(i, 1);
    m.set(x, {static_cast<int>(i)});
  }
  pg_t b(2,1);
  m.set(a, {1, 2});
  ASSERT_NE(m.find(a), m.end());
  ASSERT_EQ(m.find(a), m.begin());
  ASSERT_EQ(m.find(b), m.end());
  ASSERT_EQ(998u, m.size());
}

TEST_F(OSDMapTest, BUG_43124) {
  set_up_map(200);
  {
    // https://tracker.ceph.com/issues/43124

    // build a temporary crush topology of 5racks,
    // 4 hosts per rack, 10osds per host
    OSDMap tmp; // use a tmpmap here, so we do not dirty origin map..
    tmp.deepish_copy_from(osdmap);
    const int expected_host_num = 20;
    int osd_per_host = (int)get_num_osds() / expected_host_num;
    ASSERT_GE(osd_per_host, 10);
    int host_per_rack = 4;
    int index = 0;
    int rack_index = 0;
    for (int i = 0; i < (int)get_num_osds(); i++) {
      if (i && i % osd_per_host == 0) {
        ++index;
      }
      if (i && i % (host_per_rack * osd_per_host) == 0) {
        ++rack_index;
      }
      stringstream osd_name;
      stringstream host_name;
      stringstream rack_name;
      vector<string> move_to;
      osd_name << "osd." << i;
      host_name << "host-" << index;
      rack_name << "rack-" << rack_index;
      move_to.push_back("root=default");
      string rack_loc = "rack=" + rack_name.str();
      move_to.push_back(rack_loc);
      string host_loc = "host=" + host_name.str();
      move_to.push_back(host_loc);
      auto r = crush_move(tmp, osd_name.str(), move_to);
      ASSERT_EQ(0, r);
    }

    // build crush rule
    CrushWrapper crush;
    get_crush(tmp, crush);
    string rule_name = "rule_angel_1944";
    int rule_type = pg_pool_t::TYPE_ERASURE;
    ASSERT_TRUE(!crush.rule_exists(rule_name));
    int rno;
    for (rno = 0; rno < crush.get_max_rules(); rno++) {
      if (!crush.rule_exists(rno))
        break;
    }
    int steps = 6;
    string root_name = "default";
    int root = crush.get_item_id(root_name);
    crush_rule *rule = crush_make_rule(steps, rule_type);
    int step = 0;
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, root, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSE_FIRSTN, 4, 3 /* rack */);
    crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSELEAF_INDEP, 3, 1 /* host */);
    crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
    ASSERT_TRUE(step == steps);
    auto r = crush_add_rule(crush.get_crush_map(), rule, rno);
    ASSERT_TRUE(r >= 0);
    crush.set_rule_name(rno, rule_name);
    {
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      pending_inc.crush.clear();
      crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
      tmp.apply_incremental(pending_inc);
    }
    {
      stringstream oss;
      crush.dump_tree(&oss, NULL);
      std::cout << oss.str() << std::endl;
      Formatter *f = Formatter::create("json-pretty");
      f->open_object_section("crush_rules");
      crush.dump_rules(f);
      f->close_section();
      f->flush(cout);
      delete f;
    }
    // create a erasuce-coded pool referencing the above rule
    int64_t pool_angel_1944;
    {
      OSDMap::Incremental new_pool_inc(tmp.get_epoch() + 1);
      new_pool_inc.new_pool_max = tmp.get_pool_max();
      new_pool_inc.fsid = tmp.get_fsid();
      pg_pool_t empty;
      pool_angel_1944 = ++new_pool_inc.new_pool_max;
      pg_pool_t *p = new_pool_inc.get_new_pool(pool_angel_1944, &empty);
      p->size = 12;
      p->set_pg_num(4096);
      p->set_pgp_num(4096);
      p->type = pg_pool_t::TYPE_ERASURE;
      p->crush_rule = rno;
      p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
      new_pool_inc.new_pool_names[pool_angel_1944] = "pool_angel_1944";
      tmp.apply_incremental(new_pool_inc);
    }

    pg_t rep_pg(0, pool_angel_1944);
    pg_t rep_pgid = tmp.raw_pg_to_pg(rep_pg);
    {
      // insert a pg_upmap_item
      int from = -1;
      int to = -1;
      vector<int> rep_up;
      int rep_up_primary;
      tmp.pg_to_raw_up(rep_pgid, &rep_up, &rep_up_primary);
      std::cout << "pgid " << rep_pgid << " up " << rep_up << std::endl;
      ASSERT_TRUE(rep_up.size() == 12);
      from = *(rep_up.begin());
      ASSERT_TRUE(from >= 0);
      auto from_rack = tmp.crush->get_parent_of_type(from, 3 /* rack */, rno);
      set<int> failure_domains;
      for (auto &osd : rep_up) {
        failure_domains.insert(tmp.crush->get_parent_of_type(osd, 1 /* host */, rno));
      }
      for (int i = 0; i < (int)get_num_osds(); i++) {
        if (std::find(rep_up.begin(), rep_up.end(), i) == rep_up.end()) {
          auto to_rack = tmp.crush->get_parent_of_type(i, 3 /* rack */, rno);
          auto to_host = tmp.crush->get_parent_of_type(i, 1 /* host */, rno);
          if (to_rack != from_rack && failure_domains.count(to_host) == 0) {
            to = i;
            break;
          }
        }
      }
      ASSERT_TRUE(to >= 0);
      ASSERT_TRUE(from != to);
      std::cout << "from " << from << " to " << to << std::endl;
      vector<pair<int32_t,int32_t>> new_pg_upmap_items;
      new_pg_upmap_items.push_back(make_pair(from, to));
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      pending_inc.new_pg_upmap_items[rep_pgid] =
        mempool::osdmap::vector<pair<int32_t,int32_t>>(
          new_pg_upmap_items.begin(), new_pg_upmap_items.end());
      tmp.apply_incremental(pending_inc);
      ASSERT_TRUE(tmp.have_pg_upmaps(rep_pgid));
    }
    {
      // *maybe_remove_pg_upmaps* should not remove the above upmap_item
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      clean_pg_upmaps(g_ceph_context, tmp, pending_inc);
      tmp.apply_incremental(pending_inc);
      ASSERT_TRUE(tmp.have_pg_upmaps(rep_pgid));
    }
  }
}

TEST_F(OSDMapTest, BUG_48884)
{

  set_up_map(12);

  unsigned int host_index = 1;
  for (unsigned int x=0; x < get_num_osds();) {
    // Create three hosts with four osds each
    for (unsigned int y=0; y < 4; y++) {
      stringstream osd_name;
      stringstream host_name;
      vector<string> move_to;
      osd_name << "osd." << x;
      host_name << "host-" << host_index;
      move_to.push_back("root=default");
      move_to.push_back("rack=localrack");
      string host_loc = "host=" + host_name.str();
      move_to.push_back(host_loc);
      int r = crush_move(osdmap, osd_name.str(), move_to);
      ASSERT_EQ(0, r);
      x++;
    }
    host_index++;
  }

  CrushWrapper crush;
  get_crush(osdmap, crush);
  auto host_id = crush.get_item_id("localhost");
  crush.remove_item(g_ceph_context, host_id, false);
  OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
  pending_inc.crush.clear();
  crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
  osdmap.apply_incremental(pending_inc);

  PGMap pgmap;
  osd_stat_t stats, stats_null;
  stats.statfs.total = 500000;
  stats.statfs.available = 50000;
  stats.statfs.omap_allocated = 50000;
  stats.statfs.internal_metadata = 50000;
  stats_null.statfs.total = 0;
  stats_null.statfs.available = 0;
  stats_null.statfs.omap_allocated = 0;
  stats_null.statfs.internal_metadata = 0;
  for (unsigned int x=0; x < get_num_osds(); x++) {
    if (x > 3 && x < 8) {
      pgmap.osd_stat.insert({x,stats_null});
    } else {
      pgmap.osd_stat.insert({x,stats});
    }
  }

  stringstream ss;
  boost::scoped_ptr<Formatter> f(Formatter::create("json-pretty"));
  print_osd_utilization(osdmap, pgmap, ss, f.get(), true, "root");
  JSONParser parser;
  parser.parse(ss.str().c_str(), static_cast<int>(ss.str().size()));
  auto iter = parser.find_first();
  for (const auto& bucket : (*iter)->get_array_elements()) {
    JSONParser parser2;
    parser2.parse(bucket.c_str(), static_cast<int>(bucket.size()));
    auto* obj = parser2.find_obj("name");
    if (obj->get_data().compare("localrack") == 0) {
      obj = parser2.find_obj("kb");
      ASSERT_EQ(obj->get_data(), "3904");
      obj = parser2.find_obj("kb_used");
      ASSERT_EQ(obj->get_data(), "3512");
      obj = parser2.find_obj("kb_used_omap");
      ASSERT_EQ(obj->get_data(), "384");
      obj = parser2.find_obj("kb_used_meta");
      ASSERT_EQ(obj->get_data(), "384");
      obj = parser2.find_obj("kb_avail");
      ASSERT_EQ(obj->get_data(), "384");
    }
  }
}

TEST_F(OSDMapTest, BUG_48896) {
  // https://tracker.ceph.com/issues/48896
  // straw2 returns the first item of a bucket whose items all have weight 0,
  // so a rule with one take per datacenter keeps mapping PGs to dc-0 after
  // all of its OSDs are crush-reweighted to 0 while still in.
  set_up_map(4, true);
  for (int i = 0; i < 4; i++) {
    vector<string> move_to = {
      "root=default",
      "datacenter=dc-" + stringify(i / 2),
      "host=host-" + stringify(i)};
    ASSERT_EQ(0, crush_move(osdmap, "osd." + stringify(i), move_to));
  }
  CrushWrapper crush;
  get_crush(osdmap, crush);
  int rno;
  for (rno = 0; rno < crush.get_max_rules(); rno++) {
    if (!crush.rule_exists(rno))
      break;
  }
  int host_type = crush.get_type_id("host");
  int steps = 6;
  crush_rule *rule = crush_make_rule(steps, pg_pool_t::TYPE_REPLICATED);
  int step = 0;
  crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, crush.get_item_id("dc-0"), 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSELEAF_FIRSTN, 1, host_type);
  crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, crush.get_item_id("dc-1"), 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSELEAF_FIRSTN, 1, host_type);
  crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
  ASSERT_EQ(steps, step);
  ASSERT_GE(crush_add_rule(crush.get_crush_map(), rule, rno), 0);
  crush.set_rule_name(rno, "rule_per_dc");
  crush.adjust_item_weightf(g_ceph_context, 0, 0.0);
  crush.adjust_item_weightf(g_ceph_context, 1, 0.0);
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.crush.clear();
    crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
    osdmap.apply_incremental(pending_inc);
  }

  const unsigned pg_num = 32;
  int64_t pool_id;
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.new_pool_max = osdmap.get_pool_max();
    pool_id = ++pending_inc.new_pool_max;
    pg_pool_t empty;
    auto p = pending_inc.get_new_pool(pool_id, &empty);
    p->size = 2;
    p->min_size = 1;
    p->set_pg_num(pg_num);
    p->set_pgp_num(pg_num);
    p->type = pg_pool_t::TYPE_REPLICATED;
    p->crush_rule = rno;
    p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    pending_inc.new_pool_names[pool_id] = "pool";
    osdmap.apply_incremental(pending_inc);
  }
  for (unsigned ps = 0; ps < pg_num; ps++) {
    vector<int> up;
    osdmap.pg_to_up_acting_osds(pg_t(ps, pool_id), &up, nullptr, nullptr, nullptr);
    ASSERT_EQ(2u, up.size());
    ASSERT_EQ(0, up[0]);
  }

  OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
  osdmap.calc_pg_upmaps(g_ceph_context, 1, 10, {pool_id}, &pending_inc);
  ASSERT_TRUE(pending_inc.new_pg_upmap.empty());
  for (auto& [pg, items] : pending_inc.new_pg_upmap_items) {
    for (auto& [from, to] : items) {
      ASSERT_NE(0, to);
      ASSERT_NE(1, to);
    }
  }
}

TEST_F(OSDMapTest, BUG_48896_chooseleaf_indep) {
  // https://tracker.ceph.com/issues/48896
  // "chooseleaf indep 0 type osd" (the LRC rule for failure domain osd) keeps
  // the last leaf that is_out() rejected in a position it cannot fill, where
  // "choose indep" leaves CRUSH_ITEM_NONE, so EC up sets can hold an out OSD.
  // is_out() hashes only x and the OSD, so an OSD with reweight 0.95 is
  // rejected on every try for some PGs, and with exactly size OSDs in those
  // PGs cannot be filled. This is the map of rados/thrash-erasure-code-big
  // job 839198 when ceph-mgr aborted.
  set_up_map(12, true);
  for (int i = 0; i < 12; i++) {
    vector<string> move_to = {
      "root=default",
      "host=host-" + stringify(i / 4)};
    ASSERT_EQ(0, crush_move(osdmap, "osd." + stringify(i), move_to));
  }
  CrushWrapper crush;
  get_crush(osdmap, crush);
  int rno;
  for (rno = 0; rno < crush.get_max_rules(); rno++) {
    if (!crush.rule_exists(rno))
      break;
  }
  int steps = 5;
  crush_rule *rule = crush_make_rule(steps, pg_pool_t::TYPE_ERASURE);
  int step = 0;
  crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, crush.get_item_id("default"), 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSELEAF_INDEP, CRUSH_CHOOSE_N, 0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
  ASSERT_EQ(steps, step);
  ASSERT_GE(crush_add_rule(crush.get_crush_map(), rule, rno), 0);
  crush.set_rule_name(rno, "lrc_like");
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.crush.clear();
    crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
    osdmap.apply_incremental(pending_inc);
  }

  const unsigned pg_num = 256;
  const set<int> out_osds = {0, 3, 5, 10};
  int64_t pool_id;
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    pending_inc.new_pool_max = osdmap.get_pool_max();
    pool_id = ++pending_inc.new_pool_max;
    pg_pool_t empty;
    auto p = pending_inc.get_new_pool(pool_id, &empty);
    p->size = 8;
    p->min_size = 5;
    p->set_pg_num(pg_num);
    p->set_pgp_num(pg_num);
    p->type = pg_pool_t::TYPE_ERASURE;
    p->crush_rule = rno;
    p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    pending_inc.new_pool_names[pool_id] = "lrc";
    for (auto osd : out_osds)
      pending_inc.new_weight[osd] = CEPH_OSD_OUT;
    pending_inc.new_weight[4] = CEPH_OSD_IN * 95 / 100;
    osdmap.apply_incremental(pending_inc);
  }

  auto up_has_out_osd = [&](const OSDMap& m, pg_t pg, vector<int> *up) {
    m.pg_to_up_acting_osds(pg, up, nullptr, nullptr, nullptr);
    for (auto osd : *up) {
      if (out_osds.count(osd))
        return true;
    }
    return false;
  };
  map<pg_t, vector<int>> leaked;
  for (unsigned ps = 0; ps < pg_num; ps++) {
    vector<int> up;
    if (up_has_out_osd(osdmap, pg_t(ps, pool_id), &up))
      leaked[pg_t(ps, pool_id)] = up;
  }
  ASSERT_FALSE(leaked.empty());
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    osdmap.calc_pg_upmaps(g_ceph_context, 1, 10, {pool_id}, &pending_inc);
    ASSERT_TRUE(pending_inc.new_pg_upmap.empty());
    ASSERT_TRUE(pending_inc.new_pg_upmap_items.empty());
  }

  // Upmap every out OSD in those up sets to the in OSD the set lacks. No up
  // set holds an out OSD now, so calc_pg_upmaps() balances the pool; osd.4
  // is overfull and is the target of those pairs, which must not be dropped.
  {
    OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
    for (auto& [pg, up] : leaked) {
      vector<int> missing;
      for (int osd = 0; osd < 12; osd++) {
        if (!out_osds.count(osd) &&
            std::find(up.begin(), up.end(), osd) == up.end())
          missing.push_back(osd);
      }
      mempool::osdmap::vector<pair<int32_t,int32_t>> items;
      for (auto osd : up) {
        if (out_osds.count(osd)) {
          ASSERT_FALSE(missing.empty());
          items.push_back(make_pair(osd, missing.back()));
          missing.pop_back();
        }
      }
      pending_inc.new_pg_upmap_items[pg] = items;
    }
    osdmap.apply_incremental(pending_inc);
  }
  for (unsigned ps = 0; ps < pg_num; ps++) {
    vector<int> up;
    ASSERT_FALSE(up_has_out_osd(osdmap, pg_t(ps, pool_id), &up));
  }
  OSDMap::Incremental pending_inc(osdmap.get_epoch() + 1);
  osdmap.calc_pg_upmaps(g_ceph_context, 1, 10, {pool_id}, &pending_inc);
  OSDMap tmp;
  tmp.deepish_copy_from(osdmap);
  tmp.apply_incremental(pending_inc);
  for (unsigned ps = 0; ps < pg_num; ps++) {
    vector<int> up;
    ASSERT_FALSE(up_has_out_osd(tmp, pg_t(ps, pool_id), &up));
  }
}

TEST_P(OSDMapTest, BUG_51842) {
    set_up_map(3, true);
    OSDMap tmp; // use a tmpmap here, so we do not dirty origin map..
    tmp.deepish_copy_from(osdmap);
    for (int i = 0; i < (int)get_num_osds(); i++) {
      stringstream osd_name;
      stringstream host_name;
      vector<string> move_to;
      osd_name << "osd." << i;
      host_name << "host=host-" << i;
      move_to.push_back("root=infra-1706");
      move_to.push_back(host_name.str());
      auto r = crush_move(tmp, osd_name.str(), move_to);
      ASSERT_EQ(0, r);
    }

    // build crush rule
    CrushWrapper crush;
    get_crush(tmp, crush);
    string rule_name = "infra-1706";
    int rule_type = pg_pool_t::TYPE_REPLICATED;
    ASSERT_TRUE(!crush.rule_exists(rule_name));
    int rno;
    for (rno = 0; rno < crush.get_max_rules(); rno++) {
      if (!crush.rule_exists(rno))
        break;
    }
    string root_bucket = "infra-1706";
    int root = crush.get_item_id(root_bucket);
    int steps = 5;
    crush_rule *rule = crush_make_rule(steps, rule_type);
    int step = 0;
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, root, 0);
    // note: it's ok to set like 'step chooseleaf_firstn 0 host'
    std::pair<int, int> param = GetParam();
    int rep_num = std::get<0>(param);
    int domain = std::get<1>(param);
    crush_rule_set_step(rule, step++, CRUSH_RULE_CHOOSELEAF_FIRSTN, rep_num, domain);
    crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);
    ASSERT_TRUE(step == steps);
    auto r = crush_add_rule(crush.get_crush_map(), rule, rno);
    ASSERT_TRUE(r >= 0);
    crush.set_rule_name(rno, rule_name);
    {
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      pending_inc.crush.clear();
      crush.encode(pending_inc.crush, CEPH_FEATURES_SUPPORTED_DEFAULT);
      tmp.apply_incremental(pending_inc);
    }
    {
      stringstream oss;
      crush.dump_tree(&oss, NULL);
      std::cout << oss.str() << std::endl;
      Formatter *f = Formatter::create("json-pretty");
      f->open_object_section("crush_rules");
      crush.dump_rules(f);
      f->close_section();
      f->flush(cout);
      delete f;
    }
    // create a replicated pool referencing the above rule
    int64_t pool_infra_1706;
    {
      OSDMap::Incremental new_pool_inc(tmp.get_epoch() + 1);
      new_pool_inc.new_pool_max = tmp.get_pool_max();
      new_pool_inc.fsid = tmp.get_fsid();
      pg_pool_t empty;
      pool_infra_1706 = ++new_pool_inc.new_pool_max;
      pg_pool_t *p = new_pool_inc.get_new_pool(pool_infra_1706, &empty);
      p->size = 3;
      p->min_size = 1;
      p->set_pg_num(256);
      p->set_pgp_num(256);
      p->type = pg_pool_t::TYPE_REPLICATED;
      p->crush_rule = rno;
      p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
      new_pool_inc.new_pool_names[pool_infra_1706] = "pool_infra_1706";
      tmp.apply_incremental(new_pool_inc);
    }

    // add upmaps
    pg_t rep_pg(3, pool_infra_1706);
    pg_t rep_pgid = tmp.raw_pg_to_pg(rep_pg);
    pg_t rep_pg2(4, pool_infra_1706);
    pg_t rep_pgid2 = tmp.raw_pg_to_pg(rep_pg2);
    pg_t rep_pg3(6, pool_infra_1706);
    pg_t rep_pgid3 = tmp.raw_pg_to_pg(rep_pg3);
    {
      OSDMap::Incremental pending_inc(tmp.get_epoch() + 1);
      pending_inc.new_pg_upmap[rep_pgid] = mempool::osdmap::vector<int32_t>({1,0,2});
      pending_inc.new_pg_upmap[rep_pgid2] = mempool::osdmap::vector<int32_t>({1,2,0});
      pending_inc.new_pg_upmap[rep_pgid3] = mempool::osdmap::vector<int32_t>({1,2,0});
      tmp.apply_incremental(pending_inc);
      ASSERT_TRUE(tmp.have_pg_upmaps(rep_pgid));
      ASSERT_TRUE(tmp.have_pg_upmaps(rep_pgid2));
      ASSERT_TRUE(tmp.have_pg_upmaps(rep_pgid3));
    }

    {
      // now, set pool size to 1
      OSDMap tmpmap;
      tmpmap.deepish_copy_from(tmp);
      OSDMap::Incremental new_pool_inc(tmpmap.get_epoch() + 1);
      pg_pool_t p = *tmpmap.get_pg_pool(pool_infra_1706);
      p.size = 1;
      p.last_change = new_pool_inc.epoch;
      new_pool_inc.new_pools[pool_infra_1706] = p;
      tmpmap.apply_incremental(new_pool_inc);

      OSDMap::Incremental new_pending_inc(tmpmap.get_epoch() + 1);
      clean_pg_upmaps(g_ceph_context, tmpmap, new_pending_inc);
      tmpmap.apply_incremental(new_pending_inc);
      // check pg upmaps
      ASSERT_TRUE(!tmpmap.have_pg_upmaps(rep_pgid));
      ASSERT_TRUE(!tmpmap.have_pg_upmaps(rep_pgid2));
      ASSERT_TRUE(!tmpmap.have_pg_upmaps(rep_pgid3));
    }
    {
      // now, set pool size to 4
      OSDMap tmpmap;
      tmpmap.deepish_copy_from(tmp);
      OSDMap::Incremental new_pool_inc(tmpmap.get_epoch() + 1);
      pg_pool_t p = *tmpmap.get_pg_pool(pool_infra_1706);
      p.size = 4;
      p.last_change = new_pool_inc.epoch;
      new_pool_inc.new_pools[pool_infra_1706] = p;
      tmpmap.apply_incremental(new_pool_inc);

      OSDMap::Incremental new_pending_inc(tmpmap.get_epoch() + 1);
      clean_pg_upmaps(g_ceph_context, tmpmap, new_pending_inc);
      tmpmap.apply_incremental(new_pending_inc);
      // check pg upmaps
      ASSERT_TRUE(!tmpmap.have_pg_upmaps(rep_pgid));
      ASSERT_TRUE(!tmpmap.have_pg_upmaps(rep_pgid2));
      ASSERT_TRUE(!tmpmap.have_pg_upmaps(rep_pgid3));
    }
}

const string OSDMapTest::range_addrs[] = {"198.51.100.0/22", "10.2.5.102/32", "2001:db8::/48",
  "3001:db8::/72", "4001:db8::/30", "5001:db8::/64", "6001:db8::/128", "7001:db8::/127"};
const string OSDMapTest::ip_addrs[] = {"198.51.100.14", "198.51.100.0", "198.51.103.255",
  "10.2.5.102",
  "2001:db8:0:0:0:0:0:0", "2001:db8:0:0:0:0001:ffff:ffff",
  "2001:db8:0:ffff:ffff:ffff:ffff:ffff",
  "3001:db8:0:0:0:0:0:0", "3001:db8:0:0:0:0001:ffff:ffff",
  "3001:db8:0:0:00ff:ffff:ffff:ffff",
  "4001:db8::", "4001:db8:0:0:0:0001:ffff:ffff",
  "4001:dbb:ffff:ffff:ffff:ffff:ffff:ffff",
  "5001:db8:0:0:0:0:0:0", "5001:db8:0:0:0:0:ffff:ffff",
  "5001:db8:0:0:ffff:ffff:ffff:ffff",
  "6001:db8:0:0:0:0:0:0",
  "7001:db8:0:0:0:0:0:0", "7001:db8:0:0:0:0:0:0001"
};
const string OSDMapTest::unblocked_ip_addrs[] = { "0.0.0.0", "1.1.1.1", "192.168.1.1",
  "198.51.99.255", "198.51.104.0",
  "10.2.5.101", "10.2.5.103",
  "2001:db7:ffff:ffff:ffff:ffff:ffff:ffff", "2001:db8:0001::",
  "3001:db7:ffff:ffff:ffff:ffff:ffff:ffff", "3001:db8:0:0:0100::",
  "4001:db7:ffff:ffff:ffff:ffff:ffff:ffff", "4001:dbc::",
  "5001:db7:ffff:ffff:ffff:ffff:ffff:ffff", "5001:db8:0:0001:0:0:0:0", 
  "6001:db8:0:0:0:0:0:0001",
  "7001:db7:ffff:ffff:ffff:ffff:ffff:ffff", "7001:db8:0:0:0:0:0:0002"
};

TEST_F(OSDMapTest, blocklisting_ips) {
  set_up_map(6); //whatever

  OSDMap::Incremental new_blocklist_inc(osdmap.get_epoch() + 1);
  for (const auto& a : ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    new_blocklist_inc.new_blocklist[addr] = ceph_clock_now();
  }
  osdmap.apply_incremental(new_blocklist_inc);

  for (const auto& a: ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    ASSERT_TRUE(osdmap.is_blocklisted(addr, g_ceph_context));
  }
  for (const auto& a: unblocked_ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    ASSERT_FALSE(osdmap.is_blocklisted(addr, g_ceph_context));
  }

  OSDMap::Incremental rm_blocklist_inc(osdmap.get_epoch() + 1);
  for (const auto& a : ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    rm_blocklist_inc.old_blocklist.push_back(addr);
  }
  osdmap.apply_incremental(rm_blocklist_inc);
  for (const auto& a: ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    ASSERT_FALSE(osdmap.is_blocklisted(addr, g_ceph_context));
  }
  for (const auto& a: unblocked_ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    bool blocklisted = osdmap.is_blocklisted(addr, g_ceph_context);
    if (blocklisted) {
      cout << "erroneously blocklisted " << addr << std::endl;
    }
    EXPECT_FALSE(blocklisted);
  }
}

TEST_F(OSDMapTest, blocklisting_ranges) {
  set_up_map(6); //whatever
  OSDMap::Incremental range_blocklist_inc(osdmap.get_epoch() + 1);
  for (const auto& a : range_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.type = entity_addr_t::TYPE_CIDR;
    range_blocklist_inc.new_range_blocklist[addr] = ceph_clock_now();
  }
  osdmap.apply_incremental(range_blocklist_inc);

  for (const auto& a: ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    bool blocklisted = osdmap.is_blocklisted(addr, g_ceph_context);
    if (!blocklisted) {
      cout << "erroneously not blocklisted " << addr << std::endl;
    }
    ASSERT_TRUE(blocklisted);
  }
  for (const auto& a: unblocked_ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    bool blocklisted = osdmap.is_blocklisted(addr, g_ceph_context);
    if (blocklisted) {
      cout << "erroneously blocklisted " << addr << std::endl;
    }
    EXPECT_FALSE(blocklisted);
  }

  OSDMap::Incremental rm_range_blocklist(osdmap.get_epoch() + 1);
  for (const auto& a : range_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.type = entity_addr_t::TYPE_CIDR;
    rm_range_blocklist.old_range_blocklist.push_back(addr);
  }
  osdmap.apply_incremental(rm_range_blocklist);

  for (const auto& a: ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    ASSERT_FALSE(osdmap.is_blocklisted(addr, g_ceph_context));
  }
  for (const auto& a: unblocked_ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    bool blocklisted = osdmap.is_blocklisted(addr, g_ceph_context);
    if (blocklisted) {
      cout << "erroneously blocklisted " << addr << std::endl;
    }
    EXPECT_FALSE(blocklisted);
  }
}

TEST_F(OSDMapTest, blocklisting_everything) {
  set_up_map(6); //whatever
  OSDMap::Incremental range_blocklist_inc(osdmap.get_epoch() + 1);
  entity_addr_t baddr;
  baddr.parse("2001:db8::/0");
  baddr.type = entity_addr_t::TYPE_CIDR;
  range_blocklist_inc.new_range_blocklist[baddr] = ceph_clock_now();
  osdmap.apply_incremental(range_blocklist_inc);

  for (const auto& a: ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    if (addr.is_ipv4()) continue;
    bool blocklisted = osdmap.is_blocklisted(addr, g_ceph_context);
    if (!blocklisted) {
      cout << "erroneously not  blocklisted " << addr << std::endl;
    }
    ASSERT_TRUE(blocklisted);
  }
  for (const auto& a: unblocked_ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    if (addr.is_ipv4()) continue;
    bool blocklisted = osdmap.is_blocklisted(addr, g_ceph_context);
    if (!blocklisted) {
      cout << "erroneously not  blocklisted " << addr << std::endl;
    }
    ASSERT_TRUE(blocklisted);
  }

  OSDMap::Incremental swap_blocklist_inc(osdmap.get_epoch()+1);
  swap_blocklist_inc.old_range_blocklist.push_back(baddr);

  entity_addr_t caddr;
  caddr.parse("1.1.1.1/0");
  caddr.type = entity_addr_t::TYPE_CIDR;
  swap_blocklist_inc.new_range_blocklist[caddr] = ceph_clock_now();
  osdmap.apply_incremental(swap_blocklist_inc);

  for (const auto& a: ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    if (!addr.is_ipv4()) continue;
    bool blocklisted = osdmap.is_blocklisted(addr, g_ceph_context);
    if (!blocklisted) {
      cout << "erroneously not  blocklisted " << addr << std::endl;
    }
    ASSERT_TRUE(blocklisted);
  }
  for (const auto& a: unblocked_ip_addrs) {
    entity_addr_t addr;
    addr.parse(a);
    addr.set_type(entity_addr_t::TYPE_LEGACY);
    if (!addr.is_ipv4()) continue;
    bool blocklisted = osdmap.is_blocklisted(addr, g_ceph_context);
    if (!blocklisted) {
      cout << "erroneously not  blocklisted " << addr << std::endl;
    }
    ASSERT_TRUE(blocklisted);
  }
}

TEST_F(OSDMapTest, ReadBalanceScore1) {
    std::srand ( unsigned ( std::time(0) ) );
    uint osd_rand = rand() % 13;
    set_up_map(6 + osd_rand); //whatever
    auto pools = osdmap.get_pools();
    for (auto &[pid, pg_pool] : pools) {
      const pg_pool_t *pi = osdmap.get_pg_pool(pid);
      if (pi->is_replicated()) {
        //cout << "pool " << pid << " " << pg_pool << std::endl;
        auto replica_count = pi->get_size();
        OSDMap::read_balance_info_t rbi;
        auto rc = osdmap.calc_read_balance_score(g_ceph_context, pid, &rbi);

        // "Normal" score is between 1 and num_osds
        ASSERT_TRUE(rc == 0);
        ASSERT_TRUE(score_in_range(rbi.adjusted_score));
        ASSERT_TRUE(score_in_range(rbi.acting_adj_score));
        ASSERT_TRUE(rbi.err_msg.empty());

        // When all OSDs have primary_affinity 0, score should be 0
        auto num_osds = get_num_osds();
        set_primary_affinity_all(0.);

        rc = osdmap.calc_read_balance_score(g_ceph_context, pid, &rbi);
        ASSERT_TRUE(rc < 0);
        ASSERT_TRUE(rbi.adjusted_score == 0.);
        ASSERT_TRUE(rbi.acting_adj_score == 0.);
        ASSERT_FALSE(rbi.err_msg.empty());

        std::vector<uint> osds;
        for (uint i = 0 ; i < num_osds ; i++) {
          osds.push_back(i);
        }

        // Change primary_affinity of some OSDs to 1 others are 0
        float fratio = 1. / (float)replica_count;
        for (int iter = 0 ; iter < 100 ; iter++) {  // run the test 100 times
          // Create random shuffle of OSDs
          std::random_device seed;
          std::default_random_engine generator(seed());
          std::shuffle(osds.begin(), osds.end(), generator);
          for (uint i = 0 ; i < num_osds ; i++) {
            if ((float(i + 1) / float(num_osds)) < fratio) {
              ASSERT_TRUE(osds[i] < num_osds);
              osdmap.set_primary_affinity(osds[i], CEPH_OSD_MAX_PRIMARY_AFFINITY);
              rc = osdmap.calc_read_balance_score(g_ceph_context, pid, &rbi);

              ASSERT_TRUE(rc < 0);
              ASSERT_TRUE(rbi.adjusted_score == 0.);
              ASSERT_TRUE(rbi.acting_adj_score == 0.);
              ASSERT_FALSE(rbi.err_msg.empty());
            }
            else {
              if (rc < 0) {
                ASSERT_TRUE(rbi.adjusted_score == 0.);
                ASSERT_TRUE(rbi.acting_adj_score == 0.);
                ASSERT_FALSE(rbi.err_msg.empty());
              }
              else {
                ASSERT_TRUE(score_in_range(rbi.acting_adj_score, i + 1));
                ASSERT_TRUE(rbi.err_msg.empty());
              }
            }
          }
          set_primary_affinity_all(0.);
        }
      }
    }

  }

TEST_F(OSDMapTest, ReadBalanceScore2) {
    std::srand ( unsigned ( std::time(0) ) );
    uint osd_num = 6 + rand() % 13;
    set_up_map(osd_num, true);
    for (int i = 0 ; i < 100 ; i++) { //running 100 random tests
      uint num_pa_osds = 0;
      float pa_sum = 0.;
      OSDMap::read_balance_info_t rbi;

      // set pa for all osds
      for (uint j = 0 ; j < osd_num ; j++) {
        uint pa = 1 + rand() % 100;
        if (pa > 80)
          pa = 100;
        if (pa < 20)
          pa = 0;
        float fpa = (float)pa / 100.;
        if (pa > 0) {
          num_pa_osds++;
          pa_sum += fpa;
        }
        osdmap.set_primary_affinity(j, int(fpa * CEPH_OSD_MAX_PRIMARY_AFFINITY));
      }
      float pa_ratio = pa_sum / (float) osd_num;

      // create a pool with the current osdmap configuration
      OSDMap::Incremental new_pool_inc(osdmap.get_epoch() + 1);
      new_pool_inc.new_pool_max = osdmap.get_pool_max();
      new_pool_inc.fsid = osdmap.get_fsid();
      string pool_name = "rep_pool" + stringify(i);
      uint64_t new_pid = set_rep_pool(pool_name, new_pool_inc, false);
      ASSERT_TRUE(new_pid > 0);
      osdmap.apply_incremental(new_pool_inc);

      // now run the test on the pool.
      const pg_pool_t *pi = osdmap.get_pg_pool(new_pid);
      ASSERT_NE(pi, nullptr);
      ASSERT_TRUE(pi->is_replicated());
      float fratio = 1. / (float)pi->get_size();
      auto rc = osdmap.calc_read_balance_score(g_ceph_context, new_pid, &rbi);
      if (pa_ratio < fratio) {
        ASSERT_TRUE(rc < 0);
        ASSERT_FALSE(rbi.err_msg.empty());
        ASSERT_TRUE(rbi.acting_adj_score == 0.);
        ASSERT_TRUE(rbi.adjusted_score == 0.);
      }
      else {
        if (rc < 0) {
          ASSERT_TRUE(rbi.adjusted_score == 0.);
          ASSERT_TRUE(rbi.acting_adj_score == 0.);
          ASSERT_FALSE(rbi.err_msg.empty());
        }
        else {
          if (rbi.err_msg.empty()) {
            ASSERT_TRUE(score_in_range(rbi.acting_adj_score, num_pa_osds));
          }
        }
      }

    }
        //TODO add ReadBalanceScore3 - with weighted osds.

  }

//
// A pool which is mapped to only a few OSDs of a large cluster (like the .mgr
// pool, which usually has a single PG) used to get an optimal score which was
// rounded down to 0, and therefore a read balance score of infinity.
// See https://tracker.ceph.com/issues/66215
//
TEST_F(OSDMapTest, ReadBalanceScoreSmallPoolLargeCluster) {
  constexpr int n_osds = 700;
  set_up_map(n_osds);

  // create an additional replicated pool with a single PG
  OSDMap::Incremental new_pool_inc(osdmap.get_epoch() + 1);
  new_pool_inc.new_pool_max = osdmap.get_pool_max();
  new_pool_inc.fsid = osdmap.get_fsid();
  uint64_t pool_id = set_rep_pool("one_pg_pool", new_pool_inc, false);
  ASSERT_TRUE(new_pool_inc.new_pools.contains(pool_id));
  new_pool_inc.new_pools[pool_id].set_pg_num(1);
  new_pool_inc.new_pools[pool_id].set_pgp_num(1);
  osdmap.apply_incremental(new_pool_inc);

  const pg_pool_t *pi = osdmap.get_pg_pool(pool_id);
  ASSERT_NE(pi, nullptr);
  ASSERT_TRUE(pi->is_replicated());
  ASSERT_EQ(pi->get_pg_num(), 1u);

  // the pool is mapped to pool size OSDs only, way less than the cluster size
  map<uint64_t,set<pg_t>> prim_pgs_by_osd, acting_prims_by_osd;
  auto pgs_by_osd = osdmap.get_pgs_by_osd(g_ceph_context, pool_id,
                                          &prim_pgs_by_osd, &acting_prims_by_osd);
  ASSERT_EQ(pgs_by_osd.size(), pi->get_size());

  OSDMap::read_balance_info_t rbi;
  auto rc = osdmap.calc_read_balance_score(g_ceph_context, pool_id, &rbi);
  ASSERT_EQ(rc, 0);
  ASSERT_TRUE(rbi.err_msg.empty());

  // scores must be finite and, as documented, not lower than 1
  ASSERT_TRUE(std::isfinite(rbi.optimal_score));
  ASSERT_TRUE(std::isfinite(rbi.raw_score));
  ASSERT_TRUE(std::isfinite(rbi.acting_raw_score));
  ASSERT_TRUE(std::isfinite(rbi.adjusted_score));
  ASSERT_TRUE(std::isfinite(rbi.acting_adj_score));
  ASSERT_GE(rbi.optimal_score, 1.0);
  ASSERT_TRUE(score_in_range(rbi.adjusted_score));
  ASSERT_TRUE(score_in_range(rbi.acting_adj_score));

  // a single PG pool is as balanced as it can be - the only PG has exactly one
  // primary - so it must score exactly 1
  ASSERT_FLOAT_EQ(rbi.adjusted_score, 1.0);
  ASSERT_FLOAT_EQ(rbi.acting_adj_score, 1.0);
}

//
// OSDMap::dump includes the read balance score of each replicated pool by
// default, which the balancer's read mode relies on. With with_read_balance
// false, as the mgr's osd_map getter passes, no pool has one.
//
TEST_F(OSDMapTest, DumpWithReadBalance) {
  set_up_map();

  auto check_dump = [this](std::optional<bool> with_read_balance) {
    JSONFormatter f;
    f.open_object_section("osdmap");
    if (with_read_balance) {
      osdmap.dump(&f, g_ceph_context, *with_read_balance);
    } else {
      osdmap.dump(&f, g_ceph_context);
    }
    f.close_section();
    stringstream ss;
    f.flush(ss);
    bool expect_scores = with_read_balance.value_or(true);

    JSONParser parser;
    ASSERT_TRUE(parser.parse(ss.str().c_str(), static_cast<int>(ss.str().size())));
    auto* pools = parser.find_obj("pools");
    ASSERT_NE(pools, nullptr);
    unsigned replicated = 0, erasure = 0;
    for (const auto& pool : pools->get_array_elements()) {
      JSONParser parser2;
      ASSERT_TRUE(parser2.parse(pool.c_str(), static_cast<int>(pool.size())));
      auto* id = parser2.find_obj("pool");
      ASSERT_NE(id, nullptr);
      const pg_pool_t *pi = osdmap.get_pg_pool(std::stoll(id->get_data()));
      ASSERT_NE(pi, nullptr);
      if (pi->is_replicated()) {
        replicated++;
      } else {
        erasure++;
      }
      EXPECT_EQ(parser2.find_obj("read_balance") != nullptr,
                expect_scores && pi->is_replicated())
        << "pool " << id->get_data();
    }
    // set_up_map() makes one pool of each type
    ASSERT_EQ(replicated, 1u);
    ASSERT_EQ(erasure, 1u);
  };

  check_dump(std::nullopt);
  check_dump(true);
  check_dump(false);
}

TEST_F(OSDMapTest, read_balance_small_map) {
  // Set up a map with 4 OSDs and default pools
  set_up_map(4);

  const vector<string> test_cases = {"basic", "prim_affinity"};
  for (const auto & test : test_cases) {
    if (test == "prim_affinity") {
      // Make osd.0 off-limits for primaries by giving it prim affinity 0
      OSDMap::Incremental pending_inc0(osdmap.get_epoch() + 1);
      pending_inc0.new_primary_affinity[0] = 0;
      osdmap.apply_incremental(pending_inc0);

      // Ensure osd.0 has no primaries assigned to it
      map<uint64_t,set<pg_t>> prim_pgs_by_osd, acting_prims_by_osd;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd, &acting_prims_by_osd);
      ASSERT_TRUE(prim_pgs_by_osd[0].size() == 0);
      ASSERT_TRUE(acting_prims_by_osd[0].size() == 0);
    }

    // Make sure capacity is balanced first
    balance_capacity(my_rep_pool);

    // Get read balance score before balancing
    OSDMap::read_balance_info_t rb_info;
    auto rc = osdmap.calc_read_balance_score(g_ceph_context, my_rep_pool, &rb_info);
    ASSERT_TRUE(rc >= 0);
    float read_balance_score_before = rb_info.adjusted_score;

    // Calculate desired prim distributions to verify later
    map<uint64_t,set<pg_t>> prim_pgs_by_osd_2, acting_prims_by_osd_2;
    osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd_2, &acting_prims_by_osd_2);
    vector<uint64_t> osds_to_check;
    for (const auto & [osd, pgs] : prim_pgs_by_osd_2) {
      osds_to_check.push_back(osd);
    }
    map<uint64_t,float> desired_prim_dist;
    rc = osdmap.calc_desired_primary_distribution(g_ceph_context, my_rep_pool,
                                                  osds_to_check, desired_prim_dist);
    ASSERT_TRUE(rc >= 0);

    // Balance reads
    OSDMap::Incremental pending_inc_2(osdmap.get_epoch()+1);
    int num_changes = osdmap.balance_primaries(g_ceph_context, my_rep_pool, &pending_inc_2, osdmap);
    osdmap.apply_incremental(pending_inc_2);

    if (test == "prim_affinity") {
      // Ensure osd.0 still has no primaries assigned to it
      map<uint64_t,set<pg_t>> prim_pgs_by_osd_3, acting_prims_by_osd_3;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd_3, &acting_prims_by_osd_3);
      ASSERT_TRUE(prim_pgs_by_osd_3[0].size() == 0);
      ASSERT_TRUE(acting_prims_by_osd_3[0].size() == 0);
    }

    // Get read balance score after balancing
    rc = osdmap.calc_read_balance_score(g_ceph_context, my_rep_pool, &rb_info);
    ASSERT_TRUE(rc >= 0);
    float read_balance_score_after = rb_info.adjusted_score;

    // Ensure the score hasn't gotten worse
    ASSERT_TRUE(read_balance_score_after <= read_balance_score_before);

    // Check for improvements
    if (num_changes > 0) {
      ASSERT_TRUE(read_balance_score_after < read_balance_score_before);

      // Check num primaries for each OSD is within range
      map<uint64_t,set<pg_t>> prim_pgs_by_osd_4, acting_prims_by_osd_4;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd_4, &acting_prims_by_osd_4);
      for (const auto & [osd, primaries] : prim_pgs_by_osd_4) {
        ASSERT_TRUE(primaries.size() >= floor(desired_prim_dist[osd] - 1));
        ASSERT_TRUE(primaries.size() <= ceil(desired_prim_dist[osd] + 1));
      }
    }
  }
}

TEST_F(OSDMapTest, read_balance_large_map) {
  // Set up a map with 60 OSDs and default pools
  set_up_map(60);

  const vector<string> test_cases = {"basic", "prim_affinity"};
  for (const auto & test : test_cases) {
    if (test == "prim_affinity") {
      // Make osd.0 off-limits for primaries by giving it prim affinity 0
      OSDMap::Incremental pending_inc0(osdmap.get_epoch() + 1);
      pending_inc0.new_primary_affinity[0] = 0;
      osdmap.apply_incremental(pending_inc0);

      // Ensure osd.0 has no primaries assigned to it
      map<uint64_t,set<pg_t>> prim_pgs_by_osd, acting_prims_by_osd;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd, &acting_prims_by_osd);
      ASSERT_TRUE(prim_pgs_by_osd[0].size() == 0);
      ASSERT_TRUE(acting_prims_by_osd[0].size() == 0);
    }

    // Make sure capacity is balanced first
    balance_capacity(my_rep_pool);
  
    // Get read balance score before balancing
    OSDMap::read_balance_info_t rb_info;
    auto rc = osdmap.calc_read_balance_score(g_ceph_context, my_rep_pool, &rb_info);
    ASSERT_TRUE(rc >= 0);
    float read_balance_score_before = rb_info.adjusted_score;

    // Calculate desired prim distributions to verify later
    map<uint64_t,set<pg_t>> prim_pgs_by_osd_2, acting_prims_by_osd_2;
    osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd_2, &acting_prims_by_osd_2);
    vector<uint64_t> osds_to_check;
    for (auto [osd, pgs] : prim_pgs_by_osd_2) {
      osds_to_check.push_back(osd);
    }
    map<uint64_t,float> desired_prim_dist;
    rc = osdmap.calc_desired_primary_distribution(g_ceph_context, my_rep_pool,
                                                  osds_to_check, desired_prim_dist);
    ASSERT_TRUE(rc >= 0);

    // Balance reads
    OSDMap::Incremental pending_inc_2(osdmap.get_epoch()+1);
    int num_changes = osdmap.balance_primaries(g_ceph_context, my_rep_pool, &pending_inc_2, osdmap);
    osdmap.apply_incremental(pending_inc_2);

    if (test == "prim_affinity") {
      // Ensure osd.0 still has no primaries assigned to it
      map<uint64_t,set<pg_t>> prim_pgs_by_osd_3, acting_prims_by_osd_3;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd_3, &acting_prims_by_osd_3);
      ASSERT_TRUE(prim_pgs_by_osd_3[0].size() == 0);
      ASSERT_TRUE(acting_prims_by_osd_3[0].size() == 0);
    }
  
    // Get read balance score after balancing
    rc = osdmap.calc_read_balance_score(g_ceph_context, my_rep_pool, &rb_info);
    ASSERT_TRUE(rc >= 0);
    float read_balance_score_after = rb_info.adjusted_score;

    // Ensure the score hasn't gotten worse
    ASSERT_TRUE(read_balance_score_after <= read_balance_score_before);

    // Check for improvements
    if (num_changes > 0) {
      ASSERT_TRUE(read_balance_score_after < read_balance_score_before);

      // Check num primaries for each OSD is within range
      map<uint64_t,set<pg_t>> prim_pgs_by_osd_4, acting_prims_by_osd_4;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd_4, &acting_prims_by_osd_4);
      for (const auto & [osd, primaries] : prim_pgs_by_osd_4) {
        ASSERT_TRUE(primaries.size() >= floor(desired_prim_dist[osd] - 1));
        ASSERT_TRUE(primaries.size() <= ceil(desired_prim_dist[osd] + 1));
      }
    }
  }
}

TEST_F(OSDMapTest, read_balance_random_map) {
  // Set up map with random number of OSDs
  std::srand ( unsigned ( std::time(0) ) );
  uint num_osds = 3 + (rand() % 10);
  ASSERT_TRUE(num_osds >= 3);
  set_up_map(num_osds);

  const vector<string> test_cases = {"basic", "prim_affinity"};
  for (const auto & test : test_cases) {
    uint rand_osd = rand() % num_osds;
    if (test == "prim_affinity") {
      // Make a random OSD off-limits for primaries by giving it prim affinity 0
      ASSERT_TRUE(rand_osd < num_osds);
      OSDMap::Incremental pending_inc0(osdmap.get_epoch() + 1);
      pending_inc0.new_primary_affinity[rand_osd] = 0;
      osdmap.apply_incremental(pending_inc0);

      // Ensure the random OSD has no primaries assigned to it
      map<uint64_t,set<pg_t>> prim_pgs_by_osd, acting_prims_by_osd;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd, &acting_prims_by_osd);
      ASSERT_TRUE(prim_pgs_by_osd[rand_osd].size() == 0);
      ASSERT_TRUE(acting_prims_by_osd[rand_osd].size() == 0);
    }

    // Make sure capacity is balanced first
    balance_capacity(my_rep_pool);

    // Get read balance score before balancing
    OSDMap::read_balance_info_t rb_info;
    auto rc = osdmap.calc_read_balance_score(g_ceph_context, my_rep_pool, &rb_info);
    ASSERT_TRUE(rc >= 0);
    float read_balance_score_before = rb_info.adjusted_score;

    // Calculate desired prim distributions to verify later
    map<uint64_t,set<pg_t>> prim_pgs_by_osd_2, acting_prims_by_osd_2;
    osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd_2, &acting_prims_by_osd_2);
    vector<uint64_t> osds_to_check;
    for (const auto & [osd, pgs] : prim_pgs_by_osd_2) {
      osds_to_check.push_back(osd);
    }
    map<uint64_t,float> desired_prim_dist;
    rc = osdmap.calc_desired_primary_distribution(g_ceph_context, my_rep_pool,
                                                  osds_to_check, desired_prim_dist);
    ASSERT_TRUE(rc >= 0);

    // Balance reads
    OSDMap::Incremental pending_inc_2(osdmap.get_epoch()+1);
    int num_changes = osdmap.balance_primaries(g_ceph_context, my_rep_pool, &pending_inc_2, osdmap);
    osdmap.apply_incremental(pending_inc_2);

    if (test == "prim_affinity") {
      // Ensure the random OSD still has no primaries assigned to it
      map<uint64_t,set<pg_t>> prim_pgs_by_osd_3, acting_prims_by_osd_3;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd_3, &acting_prims_by_osd_3);
      ASSERT_TRUE(prim_pgs_by_osd_3[rand_osd].size() == 0);
      ASSERT_TRUE(acting_prims_by_osd_3[rand_osd].size() == 0);
    }

    // Get read balance score after balancing
    rc = osdmap.calc_read_balance_score(g_ceph_context, my_rep_pool, &rb_info);
    ASSERT_TRUE(rc >= 0);
    float read_balance_score_after = rb_info.adjusted_score;

    // Ensure the score hasn't gotten worse
    ASSERT_TRUE(read_balance_score_after <= read_balance_score_before);

    // Check for improvements
    if (num_changes > 0) {
      ASSERT_TRUE(read_balance_score_after < read_balance_score_before);

      // Check num primaries for each OSD is within range
      map<uint64_t,set<pg_t>> prim_pgs_by_osd_4, acting_prims_by_osd_4;
      osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd_4, &acting_prims_by_osd_4);
      for (auto [osd, primaries] : prim_pgs_by_osd_4) {
        ASSERT_TRUE(primaries.size() >= floor(desired_prim_dist[osd] - 1));
        ASSERT_TRUE(primaries.size() <= ceil(desired_prim_dist[osd] + 1));
      }
      for (auto [osd, primaries] : prim_pgs_by_osd_4) {
        ASSERT_TRUE(primaries.size() >= floor(desired_prim_dist[osd] - 1));
        ASSERT_TRUE(primaries.size() <= ceil(desired_prim_dist[osd] + 1));
      }
    }
  }
}

TEST_F(OSDMapTest, read_balance_large_pg_num) {
  // Regression test for https://tracker.ceph.com/issues/80443
  //
  // calc_desired_primary_distribution_simple() accumulated the desired
  // distribution in a float and compared it against pg_num with a fixed
  // absolute epsilon (0.01). The accumulated float rounding error grows
  // with pg_num and OSD count while the epsilon stays constant, so on
  // large pools the ceph_assert aborted the mgr (balancer thread) even on
  // a perfectly healthy cluster with all primary affinities at 1.
  //
  // 500 OSDs / 32768 PGs is a combination whose float rounding error
  // exceeds the old epsilon, so the old code aborts on it.
  const int n_osds = 500;
  const int pg_num = 32768;
  set_up_map(n_osds, true);

  OSDMap::Incremental new_pool_inc(osdmap.get_epoch() + 1);
  new_pool_inc.new_pool_max = osdmap.get_pool_max();
  new_pool_inc.fsid = osdmap.get_fsid();
  uint64_t pid = set_rep_pool("large_reppool", new_pool_inc, false);
  new_pool_inc.new_pools[pid].set_pg_num(pg_num);
  new_pool_inc.new_pools[pid].set_pgp_num(pg_num);
  osdmap.apply_incremental(new_pool_inc);

  vector<uint64_t> osds_to_check;
  for (int i = 0; i < n_osds; i++) {
    osds_to_check.push_back(i);
  }

  map<uint64_t,float> desired_prim_dist;
  int rc = osdmap.calc_desired_primary_distribution(g_ceph_context, pid,
                                                    osds_to_check,
                                                    desired_prim_dist);
  ASSERT_EQ(rc, 0);

  // the desired distribution is defined to sum to pg_num
  double sum = 0.0;
  for (const auto & [osd, count] : desired_prim_dist) {
    sum += count;
  }
  ASSERT_NEAR(sum, (double)pg_num, pg_num * 1e-4);
}

TEST_F(OSDMapTest, read_balance_huge_pg_num) {
  // Second combination for https://tracker.ceph.com/issues/80443 (see
  // read_balance_large_pg_num): fewer OSDs, larger pool. Also aborts
  // with the old float accumulator and fixed epsilon.
  const int n_osds = 100;
  const int pg_num = 131072;
  set_up_map(n_osds, true);

  OSDMap::Incremental new_pool_inc(osdmap.get_epoch() + 1);
  new_pool_inc.new_pool_max = osdmap.get_pool_max();
  new_pool_inc.fsid = osdmap.get_fsid();
  uint64_t pid = set_rep_pool("huge_reppool", new_pool_inc, false);
  new_pool_inc.new_pools[pid].set_pg_num(pg_num);
  new_pool_inc.new_pools[pid].set_pgp_num(pg_num);
  osdmap.apply_incremental(new_pool_inc);

  vector<uint64_t> osds_to_check;
  for (int i = 0; i < n_osds; i++) {
    osds_to_check.push_back(i);
  }

  map<uint64_t,float> desired_prim_dist;
  int rc = osdmap.calc_desired_primary_distribution(g_ceph_context, pid,
                                                    osds_to_check,
                                                    desired_prim_dist);
  ASSERT_EQ(rc, 0);

  double sum = 0.0;
  for (const auto & [osd, count] : desired_prim_dist) {
    sum += count;
  }
  ASSERT_NEAR(sum, (double)pg_num, pg_num * 1e-4);
}

TEST_F(OSDMapTest, rb_osdsize_opt_1small_osd) {
  //TO-REMOVE (the comment) - look ar 43124 for examples
  vector <pair<int, int>> weights = {
      {57, 0}, {100, 0}, {100, 0}, {100, 0}, {100, 0},
  };
  vector<int> read_ratios = {10, 50, 70, 80, 100};
  if (is_verbose()) {
    cout << " First iteration - incremental, no reset" << std::endl << "====================" << std::endl << std::endl;
  }
  test_rb_osd_size(weights, read_ratios, false);
  if (is_verbose()) {
    cout << std::endl << " Second iteration - reset between read ratio tests" << std::endl << "====================" << std::endl << std::endl;
  }
  test_rb_osd_size(weights, read_ratios, false, true, false);

  return;
}

TEST_F(OSDMapTest, rb_osdsize_opt_mixed_osds) {
  vector <pair<int, int>> weights = {
    {50, 0}, {50, 0}, {100, 0},  {100, 0}, {50, 0}, {100, 0},
  };
  vector<int> read_ratios = {10, 50, 70, 80, 100};
  if (is_verbose()) {
    cout << " First iteration - incremental, no reset" << std::endl << "====================" << std::endl << std::endl;
  }
  test_rb_osd_size(weights, read_ratios, false);
  if (is_verbose()) {
    cout << std::endl << " Second iteration - reset between read ratio tests" << std::endl << "====================" << std::endl << std::endl;
  }
  test_rb_osd_size(weights, read_ratios, false, true, false);

  return;
}

TEST_F(OSDMapTest, rb_osdsize_opt_1large_osd) {
  vector <pair<int, int>> weights = {
      {25, 0}, {25, 0}, {25, 0}, {25, 0}, {25, 0}, {25, 0}, {100, 0},
  };
  vector<int> read_ratios = {70};
  //expect failure here, so no need for multiple runs
  test_rb_osd_size(weights, read_ratios, true);

  return;
}

TEST_F(OSDMapTest, rb_osdsize_opt_1large_mixed_osds) {
  //TO_REMOVE (the comment) - look ar 43124 for examples
  vector <pair<int, int>> weights = {
      {50, 0}, {70, 0}, {50, 0}, {35, 0}, {35, 0}, {35, 0},
      {50, 0}, {75, 0}, {35, 0}, {50, 0}, {100, 0},
  };
  vector<int> read_ratios = {10, 30, 50, 70, 80, 90, 100};
  if (is_verbose()) {
    cout << " First iteration - incremental, no reset" << std::endl << "====================" << std::endl << std::endl;
  }
  test_rb_osd_size(weights, read_ratios, false);
  if (is_verbose()) {
    cout << std::endl << " Second iteration - reset between read ratio tests" << std::endl << "====================" << std::endl << std::endl;
  }
  test_rb_osd_size(weights, read_ratios, false, true, false);

  return;
}

TEST_F(OSDMapTest, rb_osdsize_opt_score) {
  //TO-REMOVE (the comment) - look ar 43124 for examples
  vector <pair<int, int>> weights = {
      {57, 0}, {90, 0}, {100, 0}, {90, 0}, {100, 0},
  };
  set_up_map_heterogeneous(weights, 1);
  //set_verbose(true);

  // Make sure capacity is balanced first
  balance_capacity(my_rep_pool);
  map<uint64_t,set<pg_t>> prim_pgs_by_osd;
  map<uint64_t,set<pg_t>> pgs_by_osd = osdmap.get_pgs_by_osd(g_ceph_context, my_rep_pool, &prim_pgs_by_osd);
  OSDMap::read_balance_info_t rbi;

  vector<int> read_ratios = {10, 25, 50, 70, 75, 80, 90, 100};

  // calc fair score
  auto rc = osdmap.calc_read_balance_score(g_ceph_context, my_rep_pool, &rbi);
  ASSERT_GE(rc, 0);
  // assert type is fair (no more checks needed since other tests check this)
  ASSERT_EQ(rbi.score_type, OSDMap::RBS_FAIR);
  float fair_score = rbi.acting_adj_score;
  // set read_ratio
  for (int rr : read_ratios) {
    set_pool_read_ratio(my_rep_pool, rr);
    // calc score
    rc = osdmap.calc_read_balance_score(g_ceph_context, my_rep_pool, &rbi);
    ASSERT_GE(rc, 0);
    // assert type is size-optimal
    ASSERT_EQ(rbi.score_type, OSDMap::RBS_SIZE_OPTIMAL);
    // check that osd info is correct
    if (is_verbose()) {
      cout << "max_osd: " << rbi.max_osd << std::endl
          << "max_osd_load: " << rbi.max_osd_load << std::endl
          << "max_osd_pgs: " << rbi.max_osd_pgs << std::endl
          << "max_osd_prims: " << rbi.max_osd_prims << std::endl
          << "max_acting_osd: " << rbi.max_acting_osd << std::endl
          << "max_acting_osd_load: " << rbi.max_acting_osd_load << std::endl
          << "max_acting_osd_pgs: " << rbi.max_acting_osd_pgs << std::endl
          << "max_acting_osd_prims: " << rbi.max_acting_osd_prims << std::endl
          << "avg_osd_load: " << rbi.avg_osd_load << std::endl
          << "acting_adj_score: " << rbi.acting_adj_score << std::endl
          << "adjusted_score: " << rbi.adjusted_score << std::endl
          << "fair_score: " << fair_score << std::endl;
    }
    ASSERT_TRUE(pgs_by_osd.contains(rbi.max_osd));
    ASSERT_EQ(rbi.max_osd_pgs, pgs_by_osd.at(rbi.max_osd).size());
    ASSERT_TRUE(prim_pgs_by_osd.contains(rbi.max_osd));
    ASSERT_EQ(rbi.max_osd_prims, prim_pgs_by_osd.at(rbi.max_osd).size());
    ASSERT_GE(rbi.acting_adj_score, 1.0);
    ASSERT_FLOAT_EQ(rbi.acting_adj_score, rbi.adjusted_score);
    const pg_pool_t *p = osdmap.get_pg_pool(my_rep_pool);
    // the score is the busiest OSD's load relative to the average load. It
    // can round to the fair score, which is computed from primaries alone.
    float load_per_osd = float((100 + (p->get_size() - 1) * (100 - rr)) *
                               p->get_pg_num()) / weights.size();
    ASSERT_NEAR(rbi.acting_adj_score,
                rbi.max_acting_osd_load / load_per_osd, 0.01);
    auto total_load = rbi.avg_osd_load * weights.size();
    auto pg_load = total_load / p->get_pg_num();
    ASSERT_GE(rbi.max_osd_load, pg_load);
    if (p->get_size() > 1) {
      int wr = (pg_load - 100) / (p->get_size() - 1);
      ASSERT_EQ(wr, 100 - rr);
    }
  }
  return;
}

// Test pgtemp_primaryfirst and pgtemp_unfo_primaryfirst transforms
TEST_F(OSDMapTest, pgtemp_primaryfirst) {
  set_up_map();

  pg_pool_t pool;
  pool.size = 6;

  vector<int> set= { 0, 1, 2, 3, 4, 5 };
  vector<int> encoded;
  vector<int> decoded;

  pg_t rawpg(0, my_ec_pool);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);

  // Pool without EC optimizations, no pg_temp
  encoded = osdmap.pgtemp_primaryfirst(pool, set);
  ASSERT_EQ(set, encoded); // no change expected
  decoded = osdmap.pgtemp_undo_primaryfirst(pool, pgid, encoded);
  ASSERT_EQ(set, decoded);

  // Pool with EC optimizations, no pg_temp
  pool.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
  encoded = osdmap.pgtemp_primaryfirst(pool, set);
  ASSERT_EQ(set, encoded); // no change expected
  decoded = osdmap.pgtemp_undo_primaryfirst(pool, pgid, encoded);
  ASSERT_EQ(set, decoded);

  // Pool without EC optimizations, with pg_temp
  pool.unset_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
  OSDMap::Incremental pgtemp_map(osdmap.get_epoch() + 1);
  pgtemp_map.new_pg_temp[pgid] = mempool::osdmap::vector<int>(
    set.begin(), set.end());
  osdmap.apply_incremental(pgtemp_map);

  encoded = osdmap.pgtemp_primaryfirst(pool, set);
  ASSERT_EQ(set, encoded); // no change expected
  decoded = osdmap.pgtemp_undo_primaryfirst(pool, pgid, encoded);
  ASSERT_EQ(set, decoded);

  // Pool with EC optimizations, with pg_temp
  // No nonprimary_shards
  pool.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
  encoded = osdmap.pgtemp_primaryfirst(pool, set);
  ASSERT_EQ(set, encoded); // no change expected
  decoded = osdmap.pgtemp_undo_primaryfirst(pool, pgid, encoded);
  ASSERT_EQ(set, decoded);

  // With nonprimary_shards, shard 0 is never a non-primary
  for (int seed = 2; seed < 64; seed += 2) {
    for (int osd = 0; osd < 6; osd++ ) {
      if (seed & (1 << osd)) {
	pool.nonprimary_shards.insert(shard_id_t(osd));
      } else {
	pool.nonprimary_shards.erase(shard_id_t(osd));
      }
    }
    ASSERT_TRUE(pool.nonprimary_shards.size() > 0);
    encoded = osdmap.pgtemp_primaryfirst(pool, set);
    // pgtemp_primaryfirst() stable-partitions shards into "primary-eligible"
    // (kept first, in their original relative order) then "non-primary"
    // (kept last, in their original relative order). A stable partition is
    // a no-op exactly when the range is already partitioned, i.e. no
    // primary-eligible shard appears after a non-primary one.
    bool already_partitioned = true;
    bool seen_nonprimary = false;
    for (int s = 0; s < pool.size; s++) {
      if (pool.is_nonprimary_shard(shard_id_t(s))) {
        seen_nonprimary = true;
      } else if (seen_nonprimary) {
        already_partitioned = false;
        break;
      }
    }
    // There is no per-shard forward-mapping entry point on OSDMap (only the
    // vector form is used in production), so derive a shard's forward
    // position from `encoded` directly: since `set` is the identity vector,
    // shard s ends up at whichever index in `encoded` holds the value s.
    auto forward_pos = [&](int s) -> shard_id_t {
      auto it = std::find(encoded.begin(), encoded.end(), s);
      ceph_assert(it != encoded.end());
      return shard_id_t(it - encoded.begin());
    };
    bool any_nonzero_shard_moved = false;
    for (size_t osd = 0; osd < 6; osd++ ) {
      if (osd < pool.size - pool.nonprimary_shards.size() ) {
	// primary shards first
	ASSERT_FALSE(pool.is_nonprimary_shard(shard_id_t(encoded[osd])));
      } else {
	// non-primary shards last
	ASSERT_TRUE(pool.is_nonprimary_shard(shard_id_t(encoded[osd])));
      }
      // Per-shard forward position should round-trip through the per-shard
      // undo transform.
      ASSERT_EQ(osdmap.pgtemp_undo_primaryfirst(pool, pgid, forward_pos(osd)),
		shard_id_t(osd));
      // Shard 0 is never in nonprimary_shards (seed is always even, so bit 0
      // is never set -- see the loop above), so it is always in the primary
      // group and always already first: it never moves.
      if (osd == 0) {
        ASSERT_EQ(forward_pos(osd), shard_id_t(osd));
      } else if (forward_pos(osd) != shard_id_t(osd)) {
        any_nonzero_shard_moved = true;
      }
    }
    // Some shard must have moved unless the arrangement was already
    // partitioned (see already_partitioned above).
    ASSERT_EQ(any_nonzero_shard_moved, !already_partitioned);
    decoded = osdmap.pgtemp_undo_primaryfirst(pool, pgid, encoded);
    ASSERT_EQ(set, decoded);
  }
}

// The shard of an op from a pre-Tentacle client comes from the client's map,
// which can be older than the OSD's: of a pool that has since become smaller,
// for example by osd pool set num_zones, or that has been deleted
TEST_F(OSDMapTest, undo_pre_tentacle_primaryfirst) {
  set_up_map();

  pg_pool_t pool = *osdmap.get_pg_pool(my_ec_pool);
  pool.size = 3;
  pool.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
  pool.nonprimary_shards = {shard_id_t(1)};
  pg_t pgid = osdmap.raw_pg_to_pg(pg_t(0, my_ec_pool));
  {
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    inc.new_pools[my_ec_pool] = pool;
    inc.new_pg_temp[pgid] = mempool::osdmap::vector<int>{0, 2, 1};
    osdmap.apply_incremental(inc);
  }

  spg_t spgid(pgid, shard_id_t(1));
  ASSERT_TRUE(osdmap.undo_pre_tentacle_primaryfirst(&spgid));
  EXPECT_EQ(shard_id_t(2), spgid.shard);
  spgid = spg_t(pgid, shard_id_t(4));
  EXPECT_FALSE(osdmap.undo_pre_tentacle_primaryfirst(&spgid));

  {
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    inc.old_pools.insert(my_ec_pool);
    osdmap.apply_incremental(inc);
  }
  spgid = spg_t(pgid, shard_id_t(1));
  EXPECT_FALSE(osdmap.undo_pre_tentacle_primaryfirst(&spgid));
}

// Helper function to test primaryfirst mapping with an OSD-per-shard array
// (osd_vec[i] is the OSD holding shard i).
// Verifies forward and reverse mapping consistency
void test_primaryfirst_mapping(
  OSDMap& osdmap,
  pg_pool_t& pool,
  pg_t pgid,
  const vector<int>& osd_vec)
{
  // Perform forward mapping using pgtemp_primaryfirst
  vector<int> encoded = osdmap.pgtemp_primaryfirst(pool, osd_vec);

  // Verify pgtemp_undo_primaryfirst returns back to original map
  vector<int> decoded = osdmap.pgtemp_undo_primaryfirst(pool, pgid, encoded);
  ASSERT_EQ(osd_vec, decoded) << "Forward/reverse mapping mismatch for full vector";

  // Verify pgtemp_undo_primaryfirst (shard variation) does the correct thing for each shard
  // For each position in the encoded array, verify undo returns the correct original shard
  for (size_t i = 0; i < encoded.size(); i++) {
    shard_id_t original_shard = osdmap.pgtemp_undo_primaryfirst(pool, pgid, shard_id_t(i));
    // Verify the decoded OSD matches the original OSD at this shard position
    ASSERT_LT(original_shard.id, osd_vec.size()) << "Decoded shard " << original_shard << " out of range";
    ASSERT_EQ(encoded[i], osd_vec[original_shard.id])
      << "OSD mismatch: encoded[" << i << "]=" << encoded[i]
      << " but osd_vec[" << original_shard << "]=" << osd_vec[original_shard.id];
  }
}

// Wrapper function that generates test patterns for given k, m, num_zones
void test_primaryfirst_patterns(
  OSDMap& osdmap,
  pg_t pgid,
  int k,
  int m,
  int num_zones)
{
  int total_shards = (k + m) * num_zones;
  pg_pool_t pool;
  pool.size = total_shards;
  pool.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);

  // Set up pg_temp for this pool
  OSDMap::Incremental pgtemp_map(osdmap.get_epoch() + 1);
  vector<int> temp_osds;
  for (int i = 0; i < total_shards; i++) {
    temp_osds.push_back(i);
  }
  pgtemp_map.new_pg_temp[pgid] = mempool::osdmap::vector<int>(
    temp_osds.begin(), temp_osds.end());
  osdmap.apply_incremental(pgtemp_map);

  // Mark some shards as non-primary (data shards 1 through k-1 are non-primary)
  for (int i = 1; i < k; i++) {
    for (int z = 0; z < num_zones; z++) {
      pool.nonprimary_shards.insert(shard_id_t(i + (k + m) * z));
    }
  }

  // Pattern 1: shard == osd (simple case)
  {
    vector<int> osd_vec;
    for (int i = 0; i < total_shards; i++) {
      osd_vec.push_back(i);
    }
    test_primaryfirst_mapping(osdmap, pool, pgid, osd_vec);
  }

  // Pattern 2: large OSDs that won't fit in an int8
  {
    vector<int> osd_vec;
    int base_osd = 1000 * num_zones; // Large OSD numbers
    for (int i = 0; i < total_shards; i++) {
      osd_vec.push_back(base_osd + i);
    }
    test_primaryfirst_mapping(osdmap, pool, pgid, osd_vec);
  }

  // Pattern 3: Overlapping OSDs - shards 0,1 same OSD
  {
    vector<int> osd_vec;
    osd_vec.push_back(100);
    osd_vec.push_back(100); // Same OSD as shard 0
    for (int i = 2; i < total_shards; i++) {
      osd_vec.push_back(100 + i);
    }
    test_primaryfirst_mapping(osdmap, pool, pgid, osd_vec);
  }

  // Pattern 4: Overlapping OSDs - shards 0,k same OSD
  // (k < total_shards always holds since total_shards == k + m and m >= 1)
  {
    vector<int> osd_vec;
    osd_vec.push_back(200);
    for (int i = 1; i < k; i++) {
      osd_vec.push_back(200 + i);
    }
    osd_vec.push_back(200); // Same OSD as shard 0
    for (int i = k + 1; i < total_shards; i++) {
      osd_vec.push_back(200 + i);
    }
    test_primaryfirst_mapping(osdmap, pool, pgid, osd_vec);
  }

  // Pattern 5: Overlapping OSDs - shards 1,2 same OSD
  // (total_shards > 2 always holds since total_shards == k + m, k >= 2, m >= 1)
  {
    vector<int> osd_vec;
    osd_vec.push_back(300);
    osd_vec.push_back(301);
    osd_vec.push_back(301); // Same OSD as shard 1
    for (int i = 3; i < total_shards; i++) {
      osd_vec.push_back(300 + i);
    }
    test_primaryfirst_mapping(osdmap, pool, pgid, osd_vec);
  }

  // Pattern 6: All shards same OSD
  {
    vector<int> osd_vec(total_shards, 400);
    test_primaryfirst_mapping(osdmap, pool, pgid, osd_vec);
  }
}

// Main test: test all combinations of k, m, num_zones
TEST_F(OSDMapTest, pgtemp_primaryfirst_comprehensive) {
  set_up_map();

  pg_t rawpg(0, my_ec_pool);
  pg_t pgid = osdmap.raw_pg_to_pg(rawpg);

  // Test all combinations:
  // k = 2 to 5 inclusive
  // m = 1 to 3 inclusive
  // num_zones = 1 to 3 inclusive
  for (int k = 2; k <= 5; k++) {
    for (int m = 1; m <= 3; m++) {
      for (int num_zones = 1; num_zones <= 3; num_zones++)
      {
        SCOPED_TRACE(::testing::Message()
          << "k=" << k << " m=" << m << " num_zones=" << num_zones);
        test_primaryfirst_patterns(osdmap, pgid, k, m, num_zones);
      }
    }
  }
}

// The full map is written in the format without num_zones until the commit
// sets stretch_zones, so before it every OSD reads the same pools
TEST_F(OSDMapTest, EncodingFollowsStretchZonesFlag) {
  set_up_map(6);
  for (bool committed : {false, true}) {
    SCOPED_TRACE(committed ? "committed" : "before the commit");
    OSDMap m;
    m.deepish_copy_from(osdmap);
    OSDMap::Incremental inc(m.get_epoch() + 1);
    inc.fsid = m.get_fsid();
    inc.new_require_osd_release =
      committed ? ceph_release_t::vampire : ceph_release_t::umbrella;
    inc.new_flags = committed ? m.get_flags() | CEPH_OSDMAP_STRETCH_ZONES
                              : m.get_flags() & ~CEPH_OSDMAP_STRETCH_ZONES;
    pg_pool_t p = *m.get_pg_pool(my_rep_pool);
    p.size = 4;
    p.min_size = 1;
    p.num_zones = 2;
    p.replica = 2;
    inc.new_pools[my_rep_pool] = p;
    ASSERT_EQ(0, m.apply_incremental(inc));
    EXPECT_EQ(committed, m.stretch_zones());
    EXPECT_EQ(committed, HAVE_SIGNIFICANT_FEATURE(m.get_encoding_features(),
                                                  OSD_STRETCH_ZONES));
    bufferlist bl;
    m.encode(bl, m.get_encoding_features() | CEPH_FEATURE_RESERVED);
    OSDMap decoded;
    decoded.decode(bl);
    EXPECT_EQ(committed, decoded.stretch_zones());
    const pg_pool_t *q = decoded.get_pg_pool(my_rep_pool);
    ASSERT_TRUE(q);
    EXPECT_EQ(committed ? 2u : 1u, q->get_num_zones());
    EXPECT_EQ(committed ? 1u : 2u, q->get_min_size());
  }
}

// From the commit on an OSD needs OSD_STRETCH_ZONES to connect; a client
// never does
TEST_F(OSDMapTest, OsdFeaturesRequireStretchZonesOnceCommitted) {
  set_up_map(6);
  for (bool committed : {false, true}) {
    SCOPED_TRACE(committed ? "committed" : "before the commit");
    OSDMap m;
    m.deepish_copy_from(osdmap);
    OSDMap::Incremental inc(m.get_epoch() + 1);
    inc.fsid = m.get_fsid();
    inc.new_flags = committed ? m.get_flags() | CEPH_OSDMAP_STRETCH_ZONES
                              : m.get_flags() & ~CEPH_OSDMAP_STRETCH_ZONES;
    ASSERT_EQ(0, m.apply_incremental(inc));
    uint64_t mask = 0;
    const uint64_t osd_features = m.get_features(CEPH_ENTITY_TYPE_OSD, &mask);
    EXPECT_EQ(committed, HAVE_FEATURE(osd_features, OSD_STRETCH_ZONES));
    EXPECT_TRUE(mask & CEPH_FEATURE_OSD_STRETCH_ZONES);
    const uint64_t client_features =
      m.get_features(CEPH_ENTITY_TYPE_CLIENT, &mask);
    EXPECT_FALSE(client_features & CEPH_FEATURE_OSD_STRETCH_ZONES);
  }
}

// Before the upgrade is committed the monitor writes the earlier release's
// format, whose min_size an OSD of that release reads as a total over all
// copies. A pool of global stretch mode must decode as it does there, one
// zone with replica the size and min_size as written, also in degraded
// stretch mode where the monitor halved it, and be written back unchanged.
TEST_F(OSDMapTest, LegacyGlobalStretchPoolBeforeCommit) {
  set_up_map(6);
  const uint64_t older_features =
    (CEPH_FEATURES_ALL & ~CEPH_FEATURE_OSD_STRETCH_ZONES) |
    CEPH_FEATURE_RESERVED;
  const vector<std::pair<unsigned, bool>> cases = {
    {1, false}, {2, false}, {3, false}, {1, true}, {2, true}};
  for (const auto& [min_size, degraded] : cases) {
    SCOPED_TRACE("min_size " + std::to_string(min_size) +
                 (degraded ? " degraded" : ""));
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    inc.fsid = osdmap.get_fsid();
    inc.new_require_osd_release = ceph_release_t::umbrella;
    inc.new_flags = osdmap.get_flags() & ~CEPH_OSDMAP_STRETCH_ZONES;
    inc.change_stretch_mode = true;
    inc.stretch_mode_enabled = true;
    inc.new_stretch_bucket_count = 2;
    inc.new_degraded_stretch_mode = degraded ? 1 : 0;
    inc.new_recovering_stretch_mode = 0;
    inc.new_stretch_mode_bucket = 8;
    pg_pool_t p = *osdmap.get_pg_pool(my_rep_pool);
    p.size = 4;
    p.min_size = min_size;
    p.num_zones = 1;
    p.replica = 4;
    p.peering_crush_bucket_barrier = 8;
    p.peering_crush_bucket_target = 2;
    p.peering_crush_bucket_count = degraded ? 1 : 2;
    p.peering_crush_mandatory_member =
      degraded ? osdmap.crush->get_item_id("default") : CRUSH_ITEM_NONE;
    inc.new_pools[my_rep_pool] = p;

    // the incremental as the monitor sends it before the commit
    bufferlist inc_bl;
    inc.encode(inc_bl, older_features);
    auto inc_it = inc_bl.cbegin();
    OSDMap::Incremental older_inc(inc_it);
    OSDMap applied;
    applied.deepish_copy_from(osdmap);
    ASSERT_EQ(0, applied.apply_incremental(older_inc));
    ASSERT_EQ(ceph_release_t::umbrella, applied.require_osd_release);

    // the full map as the monitor stores it before the commit
    bufferlist map_bl;
    applied.encode(map_bl, applied.get_encoding_features() |
                           CEPH_FEATURE_RESERVED);
    OSDMap decoded;
    decoded.decode(map_bl);

    for (const OSDMap *o : {&applied, &decoded}) {
      const pg_pool_t *q = o->get_pg_pool(my_rep_pool);
      ASSERT_TRUE(q);
      EXPECT_TRUE(q->is_stretch_pool());
      EXPECT_EQ(1u, q->get_num_zones());
      EXPECT_EQ(4u, q->get_replica());
      EXPECT_EQ(4u, q->get_size());
      EXPECT_EQ(min_size, q->get_min_size());

      // the min_size an OSD of the earlier release reads once the monitor
      // writes the pool again
      bufferlist pool_bl;
      q->encode(pool_bl, o->get_encoding_features());
      auto pool_it = pool_bl.cbegin();
      pg_pool_t older;
      older.decode(pool_it);
      EXPECT_EQ(min_size, older.get_min_size());
    }
  }
}

// Test the raw space per byte stored of an erasure coded pool over zones,
// which keeps a full set of k+m shards in each zone, as ceph df and the
// autoscaler use it
TEST_F(OSDMapTest, PoolRawUsedRateCountsZones) {
  set_up_map();
  OSDMap::Incremental inc(osdmap.get_epoch() + 1);
  inc.new_pool_max = osdmap.get_pool_max();
  inc.new_erasure_code_profiles["k4m2"] = {{"k", "4"}, {"m", "2"}};
  const int64_t one_zone = set_ec_pool("one_zone", inc, false);
  inc.new_pools[one_zone].erasure_code_profile = "k4m2";
  inc.new_pools[one_zone].size = 6;
  const int64_t two_zones = set_ec_pool("two_zones", inc, false);
  inc.new_pools[two_zones].erasure_code_profile = "k4m2";
  inc.new_pools[two_zones].size = 12;
  inc.new_pools[two_zones].num_zones = 2;
  osdmap.apply_incremental(inc);

  EXPECT_FLOAT_EQ(1.5, osdmap.pool_raw_used_rate(one_zone));
  EXPECT_FLOAT_EQ(3.0, osdmap.pool_raw_used_rate(two_zones));
}

// A replicated stretch pool from a release before num_zones keeps the
// meaning it had there, one zone with min_size counted over all its copies,
// as an individual stretch pool and in global stretch mode: only the update
// that commits the upgrade gives a pool of global stretch mode its zones.
TEST_F(OSDMapTest, LegacyStretchPoolDecode) {
  set_up_map(6);
  // an older monitor has neither the release nor the zones bit
  const uint64_t older_features =
    (CEPH_FEATURES_ALL & ~CEPH_FEATURE_SERVER_UMBRELLA &
     ~CEPH_FEATURE_SERVER_VAMPIRE & ~CEPH_FEATURE_OSD_STRETCH_ZONES) |
    CEPH_FEATURE_RESERVED;
  for (bool stretch_mode : {false, true}) {
    SCOPED_TRACE(stretch_mode ? "global stretch mode" : "individual stretch pool");
    OSDMap m;
    m.deepish_copy_from(osdmap);
    OSDMap::Incremental inc(m.get_epoch() + 1);
    inc.fsid = m.get_fsid();
    pg_pool_t p = *m.get_pg_pool(my_rep_pool);
    p.peering_crush_bucket_barrier = 8;
    p.peering_crush_mandatory_member = CRUSH_ITEM_NONE;
    if (stretch_mode) {
      p.size = 4;
      p.min_size = 1;
      p.num_zones = 2;
      p.replica = 2;
      p.peering_crush_bucket_count = 2;
      p.peering_crush_bucket_target = 2;
      inc.change_stretch_mode = true;
      inc.stretch_mode_enabled = true;
      inc.new_stretch_bucket_count = 2;
      inc.new_stretch_mode_bucket = 8;
    } else {
      // three zones, one copy in each, active with any two
      p.size = 3;
      p.min_size = 2;
      p.num_zones = 1;
      p.replica = 3;
      p.peering_crush_bucket_count = 2;
      p.peering_crush_bucket_target = 3;
    }
    inc.new_pools[my_rep_pool] = p;

    // the incremental as an older monitor sends it
    bufferlist inc_bl;
    inc.encode(inc_bl, older_features);
    auto inc_it = inc_bl.cbegin();
    OSDMap::Incremental older_inc(inc_it);
    OSDMap applied;
    applied.deepish_copy_from(osdmap);
    ASSERT_EQ(0, applied.apply_incremental(older_inc));

    // the full map as an older monitor stores it
    bufferlist map_bl;
    applied.encode(map_bl, older_features);
    OSDMap decoded;
    decoded.decode(map_bl);

    for (const OSDMap *o : {&applied, &decoded}) {
      const pg_pool_t *q = o->get_pg_pool(my_rep_pool);
      ASSERT_TRUE(q);
      EXPECT_TRUE(q->is_stretch_pool());
      if (stretch_mode) {
        EXPECT_EQ(1u, q->get_num_zones());
        EXPECT_EQ(4u, q->get_replica());
        EXPECT_EQ(4u, q->get_size());
        EXPECT_EQ(2u, q->get_min_size());
      } else {
        EXPECT_EQ(1u, q->get_num_zones());
        EXPECT_EQ(3u, q->get_replica());
        EXPECT_EQ(3u, q->get_size());
        EXPECT_EQ(2u, q->get_min_size());
        EXPECT_EQ(0u, o->num_acting_below_min_size(*q, {0, 1}));
        EXPECT_EQ(1u, o->num_acting_below_min_size(*q, {0}));
      }
    }
  }
}

// A client without OSD_STRETCH_ZONES works out the shard of an op to an
// optimized EC pool with pg_temp from the primary's position in primary-first
// order as if the pool had one zone; the OSD finds the shard that position
// stands for
TEST_F(OSDMapTest, UndoPreStretchZonesPrimaryFirst) {
  set_up_map(18);
  int64_t pool_id = 100;
  for (int num_zones : {1, 2, 3}) {
    for (auto [k, m] : {std::pair{2, 1}, std::pair{4, 2}, std::pair{3, 3}}) {
      const int size = (k + m) * num_zones;
      if (size > 18) {
        continue;
      }
      SCOPED_TRACE(::testing::Message() << "k=" << k << " m=" << m
                                        << " num_zones=" << num_zones);
      pg_pool_t p;
      p.type = pg_pool_t::TYPE_ERASURE;
      p.size = size;
      p.min_size = k;
      p.num_zones = num_zones;
      p.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
      p.set_pg_num(8);
      p.set_pgp_num(8);
      for (int z = 0; z < num_zones; ++z) {
        for (int i = 1; i < k; ++i) {
          p.nonprimary_shards.insert(shard_id_t(i + (k + m) * z));
        }
      }
      ++pool_id;
      const pg_t with_temp(0, pool_id);
      const pg_t without_temp(1, pool_id);
      OSDMap::Incremental inc(osdmap.get_epoch() + 1);
      inc.fsid = osdmap.get_fsid();
      inc.new_pools[pool_id] = p;
      inc.new_pool_names[pool_id] = "ec" + std::to_string(pool_id);
      vector<int> temp(size);
      std::iota(temp.begin(), temp.end(), 0);
      inc.new_pg_temp[with_temp] =
        mempool::osdmap::vector<int>(temp.begin(), temp.end());
      ASSERT_EQ(0, osdmap.apply_incremental(inc));
      const pg_pool_t *pool = osdmap.get_pg_pool(pool_id);
      ASSERT_TRUE(pool);

      const int parity = size - p.nonprimary_shards.size() - 1;
      for (int pos = 1; pos < size; ++pos) {
        // as an earlier release's Objecter computes it
        const int sent = pos > parity ? pos - parity : pos + size - parity - 1;
        spg_t spg(with_temp, shard_id_t(sent));
        ASSERT_TRUE(osdmap.undo_pre_stretch_zones_primaryfirst(&spg));
        EXPECT_EQ(osdmap.pgtemp_undo_primaryfirst(*pool, with_temp,
                                                  shard_id_t(pos)),
                  spg.shard) << "position " << pos;
        spg_t untouched(without_temp, shard_id_t(sent));
        ASSERT_TRUE(osdmap.undo_pre_stretch_zones_primaryfirst(&untouched));
        EXPECT_EQ(shard_id_t(sent), untouched.shard);
      }
      spg_t out_of_range(with_temp, shard_id_t(size));
      EXPECT_FALSE(osdmap.undo_pre_stretch_zones_primaryfirst(&out_of_range));
    }
  }
}

// Stretch EC pg_temp with CRUSH_ITEM_NONE holes decodes to the shard-ordered
// acting set and picks a primary-capable acting primary.
TEST_F(OSDMapTest, pgtemp_primaryfirst_stretch_none_holes) {
  set_up_map(18);
  int64_t pool_id = my_rep_pool + 1;
  for (auto [k, m, num_zones] : std::vector<std::tuple<int, int, int>>{
         {4, 2, 2}, {2, 1, 3}, {2, 2, 2}}) {
    pg_pool_t pool = OSDMapTestHelpers::create_ec_pool(
      k, m, k * 4096,
      pg_pool_t::FLAG_EC_OPTIMIZATIONS | pg_pool_t::FLAG_EC_OVERWRITES,
      pool_id, num_zones);
    OSDMapTestHelpers::add_pool(osdmap, pool_id, pool);
    const pg_pool_t *p = osdmap.get_pg_pool(pool_id);
    pg_t pgid(0, pool_id);
    int zone_size = k + m;

    std::vector<std::vector<int>> patterns;
    std::vector<int> all(p->size);
    std::iota(all.begin(), all.end(), 0);
    auto zone0_down = all;
    std::fill(zone0_down.begin(), zone0_down.begin() + zone_size, CRUSH_ITEM_NONE);
    patterns.push_back(zone0_down);
    auto zone0_primaries_down = all;
    zone0_primaries_down[0] = CRUSH_ITEM_NONE;
    for (int s = k; s < zone_size; s++) {
      zone0_primaries_down[s] = CRUSH_ITEM_NONE;
    }
    patterns.push_back(zone0_primaries_down);
    auto alternating = all;
    for (int s = 0; s < p->size; s += 2) {
      alternating[s] = CRUSH_ITEM_NONE;
    }
    patterns.push_back(alternating);

    for (auto& acting_in : patterns) {
      SCOPED_TRACE(::testing::Message() << "k=" << k << " m=" << m
                   << " zones=" << num_zones << " acting=" << acting_in);
      std::vector<int> encoded = osdmap.pgtemp_primaryfirst(*p, acting_in);
      OSDMap::Incremental inc(osdmap.get_epoch() + 1);
      inc.new_pg_temp[pgid] = mempool::osdmap::vector<int>(encoded.begin(),
                                                           encoded.end());
      osdmap.apply_incremental(inc);

      std::vector<int> up, acting;
      int up_primary, acting_primary;
      osdmap.pg_to_up_acting_osds(pgid, &up, &up_primary, &acting, &acting_primary);
      EXPECT_EQ(acting_in, acting);

      int expected_primary = -1;
      for (int osd : encoded) {
        if (osd != CRUSH_ITEM_NONE) {
          expected_primary = osd;
          break;
        }
      }
      ASSERT_NE(-1, acting_primary);
      EXPECT_EQ(expected_primary, acting_primary);
      EXPECT_FALSE(p->is_nonprimary_shard(shard_id_t(acting_primary)));
      if (acting_in[0] == CRUSH_ITEM_NONE && acting_in[k] == CRUSH_ITEM_NONE &&
          acting_in[zone_size] != CRUSH_ITEM_NONE) {
        EXPECT_EQ(zone_size, acting_primary);
      }

      for (size_t pos = 0; pos < encoded.size(); pos++) {
        shard_id_t shard = osdmap.pgtemp_undo_primaryfirst(*p, pgid, shard_id_t(pos));
        EXPECT_EQ(encoded[pos], acting_in[shard.id]) << "pos " << pos;
      }
    }
    OSDMap::Incremental clear(osdmap.get_epoch() + 1);
    clear.new_pg_temp[pgid] = mempool::osdmap::vector<int>();
    osdmap.apply_incremental(clear);
    pool_id++;
  }
}

INSTANTIATE_TEST_SUITE_P(
  OSDMap,
  OSDMapTest,
  ::testing::Values(
    std::make_pair<int, int>(0, 1), // chooseleaf firstn 0 host
   std::make_pair<int, int>(3, 1), // chooseleaf firstn 3 host
    std::make_pair<int, int>(0, 0), // chooseleaf firstn 0 osd
    std::make_pair<int, int>(3, 0)  // chooseleaf firstn 3 osd
  )
);
