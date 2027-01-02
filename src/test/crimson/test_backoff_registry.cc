// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <memory>

#include <gtest/gtest.h>

#include "crimson/osd/backoff.h"

using crimson::osd::next_backoff_id;

namespace {

using conn_t = std::shared_ptr<int>;
using Registry = crimson::osd::BackoffRegistryT<conn_t>;
using state_t = Registry::Backoff::state_t;

constexpr int64_t pool = 1;
const spg_t pgid{pg_t{0, pool}};

hobject_t object(uint32_t hash)
{
  return hobject_t(object_t("obj"), "", CEPH_NOSNAP, hash, pool, "");
}

const hobject_t pg_begin = pgid.pgid.get_hobj_start();
const hobject_t pg_end = pgid.pgid.get_hobj_end(1);

class TestBackoffRegistry : public ::testing::Test {
protected:
  Registry registry;
  conn_t con1 = std::make_shared<int>(1);
  conn_t con2 = std::make_shared<int>(2);
  const Registry::conn_key_t key1 = Registry::key_of(con1);
  const Registry::conn_key_t key2 = Registry::key_of(con2);
};

} // namespace

TEST(BackoffIds, UniqueAndIncreasing)
{
  const auto a = next_backoff_id();
  const auto b = next_backoff_id();
  EXPECT_LT(a, b);
}

// a backoff holds the ops of its own connection only
TEST_F(TestBackoffRegistry, CoversItsConnectionOnly)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, pg_begin, pg_end));
  EXPECT_TRUE(registry.find(key1, object(7)));
  EXPECT_FALSE(registry.find(key2, object(7)));
  EXPECT_TRUE(registry.has(key1));
  EXPECT_FALSE(registry.has(key2));
}

// an object backoff covers that object only
TEST_F(TestBackoffRegistry, ObjectBackoff)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, object(7), object(7)));
  EXPECT_TRUE(registry.find(key1, object(7)));
  EXPECT_FALSE(registry.find(key1, object(8)));
  EXPECT_FALSE(registry.find(key1, object(6)));
}

// no second backoff of a connection covering the start of another (the
// classic OSD never sends one); other connections are not affected
TEST_F(TestBackoffRegistry, NoOverlappingBackoffOfAConnection)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, pg_begin, pg_end));
  EXPECT_FALSE(registry.add(con1, pgid, 2, object(7), object(7)));
  EXPECT_TRUE(registry.add(con2, pgid, 2, object(7), object(7)));
  EXPECT_EQ(2u, registry.size());
}

// an object backoff, then a PG backoff: an object after the first is held
// by the PG backoff (not only the closest backoff before an object counts)
TEST_F(TestBackoffRegistry, PgBackoffBeforeAnObjectBackoff)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, object(7), object(7)));
  ASSERT_TRUE(registry.add(con1, pgid, 2, pg_begin, pg_end));
  const auto b = registry.find(key1, object(9));
  ASSERT_TRUE(b);
  EXPECT_EQ(2u, b->id);
}

// lifting a PG backoff not acked yet: it is kept until its ack (and still
// holds the ops until then), as the classic OSD; lifting an acked one
// forgets it
TEST_F(TestBackoffRegistry, ReleaseBeforeAndAfterTheAck)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, pg_begin, pg_end));
  ASSERT_TRUE(registry.add(con2, pgid, 2, pg_begin, pg_end));
  EXPECT_TRUE(registry.ack(key2, 2));

  auto lifted = registry.release(pg_begin, pg_end);
  ASSERT_EQ(2u, lifted.size());
  // con2's (acked) is forgotten; con1's is DELETING until its ack
  EXPECT_EQ(1u, registry.size());
  const auto b = registry.find(key1, object(7));
  ASSERT_TRUE(b);
  EXPECT_EQ(state_t::DELETING, b->state);
  // not lifted twice
  EXPECT_TRUE(registry.release_all().empty());

  EXPECT_TRUE(registry.ack(key1, 1));
  EXPECT_TRUE(registry.empty());
}

// an ack for an unknown id (or another connection's) changes nothing
TEST_F(TestBackoffRegistry, UnknownAck)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, pg_begin, pg_end));
  EXPECT_FALSE(registry.ack(key2, 1));
  EXPECT_FALSE(registry.ack(key1, 2));
  EXPECT_EQ(state_t::NEW, registry.find(key1, object(7))->state);
}

// lifting an object's backoffs leaves the PG's, and the other objects'
TEST_F(TestBackoffRegistry, ReleaseAnObject)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, object(7), object(7)));
  ASSERT_TRUE(registry.add(con1, pgid, 2, object(8), object(8)));
  ASSERT_TRUE(registry.add(con2, pgid, 3, pg_begin, pg_end));
  auto lifted = registry.release(object(7), object(7));
  ASSERT_EQ(1u, lifted.size());
  EXPECT_EQ(1u, lifted[0].id);
  EXPECT_TRUE(registry.ack(key1, 1));
  EXPECT_EQ(2u, registry.size());
}

// lifting the PG's range lifts the object backoffs in it too
TEST_F(TestBackoffRegistry, ReleaseThePg)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, object(7), object(7)));
  ASSERT_TRUE(registry.add(con2, pgid, 2, pg_begin, pg_end));
  EXPECT_EQ(2u, registry.release(pg_begin, pg_end).size());
}

// The last PG of a pool ends at hobject_t::get_max(), as does the only PG of a
// single-PG pool. Its backoffs must be lifted, too.
TEST_F(TestBackoffRegistry, ReleaseAllOfTheLastPg)
{
  constexpr unsigned pg_num = 32;
  for (const unsigned ps : {0u, 1u, pg_num - 1}) {
    const pg_t pg{ps, pool};
    ASSERT_EQ(ps == pg_num - 1, pg.get_hobj_end(pg_num).is_max());
    ASSERT_TRUE(registry.add(con1, spg_t{pg}, 1, pg.get_hobj_start(),
                             pg.get_hobj_end(pg_num)));
    ASSERT_TRUE(registry.ack(key1, 1));
    EXPECT_EQ(1u, registry.release_all().size()) << "pg " << pg;
    EXPECT_TRUE(registry.empty()) << "pg " << pg;
  }

  ASSERT_TRUE(pg_end.is_max());
  ASSERT_TRUE(registry.add(con1, pgid, 1, pg_begin, pg_end));
  EXPECT_EQ(1u, registry.release_all().size());
}

// An unacked backoff lifted by release_all() is kept until its ack, and is not
// lifted again. Object backoffs are lifted with those of the PG.
TEST_F(TestBackoffRegistry, ReleaseAllBeforeTheAck)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, pg_begin, pg_end));
  ASSERT_TRUE(registry.add(con2, pgid, 2, object(7), object(7)));
  ASSERT_TRUE(registry.ack(key2, 2));

  EXPECT_EQ(2u, registry.release_all().size());
  EXPECT_EQ(1u, registry.size());
  EXPECT_TRUE(registry.release_all().empty());
  EXPECT_TRUE(registry.ack(key1, 1));
  EXPECT_TRUE(registry.empty());
}

// a connection's reset forgets its backoffs only
TEST_F(TestBackoffRegistry, ForgetAConnection)
{
  ASSERT_TRUE(registry.add(con1, pgid, 1, object(7), object(7)));
  ASSERT_TRUE(registry.add(con1, pgid, 2, object(9), object(9)));
  ASSERT_TRUE(registry.add(con2, pgid, 3, pg_begin, pg_end));
  EXPECT_EQ(2u, registry.forget(key1));
  EXPECT_FALSE(registry.has(key1));
  EXPECT_TRUE(registry.has(key2));
  EXPECT_EQ(1u, registry.clear());
  EXPECT_TRUE(registry.empty());
}
