// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_gc_chain.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

namespace {

cls_rgw_obj make_obj(const std::string& name)
{
  cls_rgw_obj obj;
  obj.pool = "pool";
  obj.key.name = name;
  obj.loc = "loc";
  return obj;
}

size_t encoded_size(const cls_rgw_obj_chain& batch, size_t base)
{
  size_t total = base;
  for (const auto& obj : batch.objs) {
    total += obj.estimate_encoded_size();
  }
  return total;
}

void expect_same_objects(const cls_rgw_obj_chain& chain,
                         const std::vector<cls_rgw_obj_chain>& batches)
{
  std::vector<std::string> got;
  for (const auto& batch : batches) {
    ASSERT_FALSE(batch.objs.empty());
    for (const auto& obj : batch.objs) {
      got.push_back(obj.key.name);
    }
  }
  std::vector<std::string> want;
  for (const auto& obj : chain.objs) {
    want.push_back(obj.key.name);
  }
  ASSERT_EQ(want, got);
}

void expect_batches_respect_limit(const std::vector<cls_rgw_obj_chain>& batches,
                                  uint64_t max_chunk,
                                  size_t base)
{
  for (const auto& batch : batches) {
    if (batch.objs.size() > 1) {
      EXPECT_LE(encoded_size(batch, base), max_chunk);
    }
  }
}

} // namespace

TEST(RGWGCSplitChain, EmptyChain)
{
  cls_rgw_obj_chain chain;
  const auto batches = rgw_gc_split_chain(chain, 1024, 64);
  EXPECT_TRUE(batches.empty());
}

TEST(RGWGCSplitChain, FitsInOneBatch)
{
  cls_rgw_obj_chain chain;
  chain.objs.push_back(make_obj("a"));
  chain.objs.push_back(make_obj("b"));
  chain.objs.push_back(make_obj("c"));
  constexpr size_t base = 64;
  const auto batches = rgw_gc_split_chain(chain, 4 * 1024 * 1024, base);
  ASSERT_EQ(1u, batches.size());
  expect_same_objects(chain, batches);
  expect_batches_respect_limit(batches, 4 * 1024 * 1024, base);
}

TEST(RGWGCSplitChain, SplitsWhenNextObjectDoesNotFit)
{
  cls_rgw_obj_chain chain;
  chain.objs.push_back(make_obj("a"));
  chain.objs.push_back(make_obj("b"));
  chain.objs.push_back(make_obj("c"));
  constexpr size_t base = 64;
  const uint64_t max_chunk = base +
      chain.objs[0].estimate_encoded_size() +
      chain.objs[1].estimate_encoded_size();
  const auto batches = rgw_gc_split_chain(chain, max_chunk, base);
  ASSERT_EQ(2u, batches.size());
  EXPECT_EQ(2u, batches[0].objs.size());
  EXPECT_EQ(1u, batches[1].objs.size());
  EXPECT_EQ("c", batches[1].objs[0].key.name);
  expect_same_objects(chain, batches);
  expect_batches_respect_limit(batches, max_chunk, base);
}

TEST(RGWGCSplitChain, ObjectLargerThanLimitIsQueuedAlone)
{
  cls_rgw_obj_chain chain;
  chain.objs.push_back(make_obj(std::string(4096, 'x')));
  constexpr size_t base = 100;
  constexpr uint64_t max_chunk = 100;
  ASSERT_GT(chain.objs[0].estimate_encoded_size(), max_chunk);
  const auto batches = rgw_gc_split_chain(chain, max_chunk, base);
  ASSERT_EQ(1u, batches.size());
  ASSERT_EQ(1u, batches[0].objs.size());
  EXPECT_EQ(chain.objs[0].key.name, batches[0].objs[0].key.name);
}

TEST(RGWGCSplitChain, OversizedObjectDoesNotStallTheRest)
{
  cls_rgw_obj_chain chain;
  chain.objs.push_back(make_obj("head"));
  chain.objs.push_back(make_obj(std::string(4096, 'y')));
  chain.objs.push_back(make_obj("tail"));
  constexpr size_t base = 64;
  const uint64_t max_chunk = base + chain.objs[0].estimate_encoded_size() +
                             chain.objs[2].estimate_encoded_size();
  ASSERT_GT(base + chain.objs[1].estimate_encoded_size(), max_chunk);
  const auto batches = rgw_gc_split_chain(chain, max_chunk, base);
  ASSERT_EQ(3u, batches.size());
  EXPECT_EQ("head", batches[0].objs[0].key.name);
  EXPECT_EQ(chain.objs[1].key.name, batches[1].objs[0].key.name);
  EXPECT_EQ("tail", batches[2].objs[0].key.name);
  expect_same_objects(chain, batches);
  expect_batches_respect_limit(batches, max_chunk, base);
}

TEST(RGWGCSplitChain, LimitBelowBaseStillEmitsEveryObjectOnce)
{
  cls_rgw_obj_chain chain;
  chain.objs.push_back(make_obj("a"));
  chain.objs.push_back(make_obj("bb"));
  chain.objs.push_back(make_obj("ccc"));
  constexpr size_t base = 1000;
  constexpr uint64_t max_chunk = 1;
  const auto batches = rgw_gc_split_chain(chain, max_chunk, base);
  ASSERT_EQ(chain.objs.size(), batches.size());
  expect_same_objects(chain, batches);
  for (const auto& batch : batches) {
    EXPECT_EQ(1u, batch.objs.size());
  }
}
