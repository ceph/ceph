// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_MDS_ESUBTREEMAP_H
#define CEPH_MDS_ESUBTREEMAP_H

#include "../LogEvent.h"
#include "../SegmentBoundary.h"
#include "EMetaBlob.h"

#include <memory>

/*
 * The context of a subtree map (the dirfrags and the dentries that tie the
 * subtree roots and bounds to the root) kept in omap objects of the metadata
 * pool instead of in every subtree map.  A subtree map journals only what
 * changed since the previous one.  The objects hold the context as of the
 * oldest major segment of the journal, and are moved forward as segments are
 * trimmed.
 *
 * Keys: "<depth>|<ino>.<frag>" for a dirfrag (value: its fnode) and
 * "<depth>|<ino>.<frag>|<name>" for a dentry in it (value: its fullbit).  The
 * depth leads the key, so the sorted keys replay parents first.
 */
struct SubtreeMapCkpt {
  static constexpr unsigned SHARDS = 16;

  // the delta replaces all of the context rather than updating it
  bool reset = false;
  // the seq of the subtree map whose context this delta applies to
  uint64_t prev = 0;
  std::map<std::string, ceph::buffer::list> set;
  std::set<std::string> rm;

  static unsigned shard_of(const std::string& key);
  static std::string object_name(int rank, unsigned shard);
  // The omap header of a shard: the seq of the subtree map the shard is at,
  // then, while a delta that needs several ops is written to it, the seq of
  // the map it moves to (0 otherwise).  Such a shard holds the old context
  // with part of the delta applied, which is the old context again once
  // the whole delta, removals first, is applied once more.
  static void encode_header(uint64_t at, uint64_t to, ceph::buffer::list& bl);
  static int decode_header(const ceph::buffer::list& bl, uint64_t *at,
                           uint64_t *to);
  static std::string dir_key(uint32_t depth, dirfrag_t df);
  static int build_metablob(const std::map<std::string, ceph::buffer::list>& ctx,
                            EMetaBlob& mb);

  void encode(ceph::buffer::list& bl) const;
  void decode(ceph::buffer::list::const_iterator& bl);
};
WRITE_CLASS_ENCODER(SubtreeMapCkpt)

class ESubtreeMap : public LogEvent, public SegmentBoundary {
public:
  EMetaBlob metablob;
  std::map<dirfrag_t, std::vector<dirfrag_t> > subtrees;
  std::set<dirfrag_t> ambiguous_subtrees;
  uint64_t expire_pos = 0;
  // set when the context is checkpointed; metablob is then empty
  std::shared_ptr<SubtreeMapCkpt> ckpt;

  // the checkpoint as loaded before this map replays, with the version of
  // each shard; not encoded
  std::map<std::string, ceph::buffer::list> ckpt_base;
  std::vector<uint64_t> ckpt_base_versions;
  // the map each shard moves to, or 0 (see SubtreeMapCkpt::encode_header)
  std::vector<uint64_t> ckpt_base_targets;
  // every shard of ckpt_base is at this map, or at the previous one,
  // possibly on its way to this one
  bool ckpt_base_usable() const;
  bool ckpt_shard_usable(unsigned i) const;

  ESubtreeMap() : LogEvent(EVENT_SUBTREEMAP) {}
  
  void print(std::ostream& out) const override {
    out << "ESubtreeMap " << subtrees.size() << " subtrees " 
	<< ", " << ambiguous_subtrees.size() << " ambiguous "
	<< metablob;
    if (ckpt)
      out << " ckpt " << (ckpt->reset ? "reset" : "prev ") << ckpt->prev
	  << " set " << ckpt->set.size() << " rm " << ckpt->rm.size();
  }

  EMetaBlob *get_metablob() override { return &metablob; }

  void encode(bufferlist& bl, uint64_t features) const override;
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  static std::list<ESubtreeMap> generate_test_instances();

  void replay(MDSRank *mds) override;
  bool is_major_segment_boundary() const override {
    return true;
  }
};
WRITE_CLASS_ENCODER_FEATURES(ESubtreeMap)

#endif
