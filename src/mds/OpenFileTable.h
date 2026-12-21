// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef OPEN_FILE_TABLE_H
#define OPEN_FILE_TABLE_H

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "common/config_proxy.h" // for class ConfigProxy
#include "global/global_context.h" // for g_conf()
#include "include/buffer_fwd.h"
#include "include/cephfs/types.h" // for mds_rank_t"
#include "include/frag.h"
#include "include/fs_types.h" // for inodeno_t
#include "include/object.h"
#include "include/types.h" // for version_t

#include "Anchor.h"

namespace TOPNSPC::common { class PerfCounters; }
struct inode_backpointer_t;
class Context;
class CDir;
class CInode;
class MDSContext;
class MDSRank;
class CDentry;

struct ObjectOperation;

class OpenFileTable
{
public:
  explicit OpenFileTable(MDSRank *m);
  ~OpenFileTable();

  void add_inode(CInode *in);
  void remove_inode(CInode *in);
  void add_dirfrag(CDir *dir);
  void remove_dirfrag(CDir *dir);
  void notify_clientwriteable(CInode *in);
  const RecoveredAnchor *get_loaded_anchor(inodeno_t ino) const;
  void release_kept_anchor(inodeno_t ino);
  bool has_kept_anchors() const { return !kept_anchors.empty(); }
  void notify_kept_link(CInode *in, CDentry *dn);
  void notify_link(CInode *in);
  void notify_unlink(CInode *in);
  bool is_any_dirty() const { return !dirty_items.empty(); }

  void commit(MDSContext *c, uint64_t log_seq, int op_prio);
  uint64_t get_committed_log_seq() const { return committed_log_seq; }
  bool is_any_committing() const { return num_pending_commit > 0; }

  void load(MDSContext *c);
  bool is_loaded() const { return load_done; }
  void wait_for_load(MDSContext *c) {
    ceph_assert(!load_done);
    waiting_for_load.push_back(c);
  }
  void wait_for_commit(uint64_t seq, Context* c) {
    waiting_for_commit[seq].push_back(c);
  }

  bool prefetch_inodes();
  bool is_prefetched() const { return prefetch_state == DONE; }
  void wait_for_prefetch(MDSContext *c) {
    ceph_assert(!is_prefetched());
    waiting_for_prefetch.push_back(c);
  }

  bool should_log_open(CInode *in);

  void note_destroyed_inos(uint64_t seq, const std::vector<inodeno_t>& inos);
  void trim_destroyed_inos(uint64_t seq);

protected:
  friend class C_IO_OFT_Recover;
  friend class C_IO_OFT_Load;
  friend class C_IO_OFT_Save;
  friend class C_IO_OFT_Journal;
  friend class C_OFT_OpenInoFinish;

  uint64_t MAX_ITEMS_PER_OBJ = g_conf().get_val<uint64_t>("osd_deep_scrub_large_omap_object_key_threshold");
  static const unsigned MAX_OBJECTS = 1024; // (1024 * osd_deep_scrub_large_omap_object_key_threshold) items at most

  static const int DIRTY_NEW	= -1;
  static const int DIRTY_UNDEF	= -2;

  unsigned num_pending_commit = 0;
  void _encode_header(bufferlist& bl, int j_state);
  void _commit_finish(int r, uint64_t log_seq, MDSContext *fin);
  void _journal_finish(int r, uint64_t log_seq, MDSContext *fin,
		       std::map<unsigned, std::vector<ObjectOperation> >& ops);

  void get_ref(CInode *in, frag_t fg=-1U);
  void put_ref(CInode *in, frag_t fg=-1U);

  object_t get_object_name(unsigned idx) const;

  void _reset_states();
  void _read_omap_values(const std::string& key, unsigned idx, bool first);
  void _load_finish(int op_r, int header_r, int values_r,
		    unsigned idx, bool first, bool more,
                    bufferlist &header_bl,
		    std::map<std::string, bufferlist> &values);
  void _recover_finish(int r);

  void _open_ino_finish(inodeno_t ino, int r);
  void _prefetch_inodes();
  void _prefetch_dirfrags();

  void _get_ancestors(const Anchor& parent,
		      std::vector<inode_backpointer_t>& ancestors,
		      mds_rank_t& auth_hint);

  MDSRank *mds;

  version_t omap_version = 0;

  uint32_t omap_num_objs = 0;
  std::vector<unsigned> omap_num_items;

  std::map<inodeno_t, OpenedAnchor> anchor_map;

  std::map<inodeno_t, int> dirty_items; // ino -> dirty state

  uint64_t committed_log_seq = 0;
  uint64_t committing_log_seq = 0;

  enum {
    JOURNAL_NONE = 0,
    JOURNAL_START = 1,
    JOURNAL_FINISH = 2,
  };
  int journal_state = 0;

  std::vector<std::map<std::string, bufferlist> > loaded_journals;
  std::map<inodeno_t, RecoveredAnchor> loaded_anchor_map;
  std::vector<MDSContext*> waiting_for_load;
  bool load_done = false;

  enum {
    DIR_INODES = 1,
    DIRFRAGS = 2,
    FILE_INODES = 3,
    DONE = 4,
  };
  unsigned prefetch_state = 0;
  unsigned num_opening_inodes = 0;
  std::vector<MDSContext*> waiting_for_prefetch;

  std::map<uint64_t, std::vector<inodeno_t> > logseg_destroyed_inos;
  std::set<inodeno_t> destroyed_inos_set;

  std::unique_ptr<TOPNSPC::common::PerfCounters> logger;

  std::map<uint64_t, std::vector<Context*>> waiting_for_commit;

  // anchors of inodes with deferred caps, and of their ancestors, kept in
  // the table (not loaded, so not in anchor_map) until the caps are attached
  struct KeptAnchor {
    RecoveredAnchor anchor; // omap_idx < 0: the key is not ours (live or removed)
    unsigned nref = 0;      // kept children, plus one if self
    bool self = false;
    inodeno_t parent = 0;   // kept parent we hold a ref on
  };
  std::map<inodeno_t, KeptAnchor> kept_anchors;
  unsigned num_kept_keys = 0;
  void keep_anchor(inodeno_t ino);
  void put_kept_anchor(inodeno_t ino);

  // whether the client_writeable flags in the table are accurate; an older
  // version does not maintain them
  bool writeable_flags_valid = true;
};

#endif
