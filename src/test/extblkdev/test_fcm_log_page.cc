// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Unit tests for the shared FCM NVMe log-page decoder.
 *
 * This is the one piece of FCM knowledge that both the classic BlueStore
 * plugin and the Crimson plugin depend on, and it is the only piece that can
 * be tested without the hardware: everything here is pure arithmetic over
 * byte buffers, with no ioctl and no device.
 */

#include <gtest/gtest.h>

#include "extblkdev/fcm/fcm_log_page.h"

namespace fcm = ceph::extblkdev::fcm;

// ---------------------------------------------------------------------------
// Utilisation log page (0xCA)
// ---------------------------------------------------------------------------

TEST(FcmLogPage, UtilizationFieldOrder)
{
  // Field order is fixed by the firmware: physical size, physical used,
  // logical size, logical used. Getting it wrong would silently swap the
  // over-provisioned logical figure with the real one -- the single most
  // dangerous mistake this whole feature can make -- so pin it.
  fcm::utilization_log_t log;
  log.raw[0] = 5'582'606'303'232ULL;  // ~5.1 TiB NAND
  log.raw[1] = 2'403'758'935'846ULL;
  log.raw[2] = 33'599'931'809'792ULL; // ~30.5 TiB advertised
  log.raw[3] = 4'714'543'366'144ULL;

  EXPECT_EQ(log.physical_size(), 5'582'606'303'232ULL);
  EXPECT_EQ(log.physical_util(), 2'403'758'935'846ULL);
  EXPECT_EQ(log.logical_size(),  33'599'931'809'792ULL);
  EXPECT_EQ(log.logical_util(),  4'714'543'366'144ULL);

  EXPECT_EQ(log.physical_avail(), 5'582'606'303'232ULL - 2'403'758'935'846ULL);
  EXPECT_EQ(log.logical_avail(), 33'599'931'809'792ULL - 4'714'543'366'144ULL);

  // The drive really is over-provisioned roughly 6:1.
  EXPECT_GT(log.logical_size(), log.physical_size() * 5);
}

TEST(FcmLogPage, UtilizationAvailClampsInsteadOfUnderflowing)
{
  // Firmware has been observed reporting a utilisation briefly above the
  // size. On unsigned arithmetic that would wrap to ~16 EiB of free space
  // and defeat the full-ratio protection entirely, so it must clamp.
  fcm::utilization_log_t log;
  log.raw[0] = 1000;
  log.raw[1] = 1500;
  log.raw[2] = 6000;
  log.raw[3] = 7000;

  EXPECT_EQ(log.physical_avail(), 0u);
  EXPECT_EQ(log.logical_avail(), 0u);
}

TEST(FcmLogPage, UtilizationPlausibility)
{
  fcm::utilization_log_t good;
  good.raw[0] = 1024;
  good.raw[2] = 6144;
  EXPECT_TRUE(good.is_plausible());

  // A zero size means the drive did not really answer. Believing it would
  // mean reporting the OSD as full.
  fcm::utilization_log_t no_physical;
  no_physical.raw[0] = 0;
  no_physical.raw[2] = 6144;
  EXPECT_FALSE(no_physical.is_plausible());

  fcm::utilization_log_t no_logical;
  no_logical.raw[0] = 1024;
  no_logical.raw[2] = 0;
  EXPECT_FALSE(no_logical.is_plausible());

  EXPECT_FALSE(fcm::utilization_log_t{}.is_plausible());
}

// ---------------------------------------------------------------------------
// Dedup log page (0xE0)
// ---------------------------------------------------------------------------

TEST(FcmLogPage, DedupFieldOrderAndUnits)
{
  fcm::dedup_log_t log;
  log.raw[0] = 100;   // NAS, in 16 kB slots
  log.raw[1] = 250;   // NML, in 16 kB slots
  log.raw[2] = 9999;  // NLO, a plain counter
  log.raw[3] = 4096;  // SPU, already bytes

  EXPECT_EQ(log.active_slots(), 100u);
  EXPECT_EQ(log.mapped_lbas(), 250u);
  EXPECT_EQ(log.overwritten_lbas(), 9999u);
  EXPECT_EQ(log.dedup_nand_bytes(), 4096u);

  // NAS/NML are slot counts, not bytes; SPU already is bytes. Mixing them up
  // would misreport savings by 16384x.
  EXPECT_EQ(fcm::FCM_DEDUP_SLOT_SIZE, 16384u);
  EXPECT_EQ(log.active_slot_bytes(), 100u * 16384u);
  EXPECT_EQ(log.mapped_lba_bytes(), 250u * 16384u);
}

// ---------------------------------------------------------------------------
// Apportionment
// ---------------------------------------------------------------------------

TEST(FcmLogPage, ApportionSplitsProportionally)
{
  EXPECT_EQ(fcm::apportion(1000, 500, 1000), 500u);
  EXPECT_EQ(fcm::apportion(1000, 250, 1000), 250u);
  EXPECT_EQ(fcm::apportion(900, 300, 900), 300u);
}

TEST(FcmLogPage, ApportionSumsToTheDeviceTotal)
{
  // The property the design depends on: N consumers sharing one drive must
  // between them claim the drive once, not N times. SeaStore::stat() sums
  // across shards, so a violation here shows up as an OSD reporting N x its
  // real size -- worse than reporting logical capacity.
  constexpr uint64_t device_physical = 5'582'606'303'232ULL;
  constexpr uint64_t device_logical = 33'599'931'809'792ULL;
  constexpr int shards = 16;
  const uint64_t per_shard_logical = device_logical / shards;

  uint64_t sum = 0;
  for (int i = 0; i < shards; ++i) {
    sum += fcm::apportion(device_physical, per_shard_logical, device_logical);
  }
  // Allow for integer truncation of one byte per shard.
  EXPECT_GE(sum, device_physical - shards);
  EXPECT_LE(sum, device_physical);
}

TEST(FcmLogPage, ApportionHandlesDegenerateInputs)
{
  // A zero denominator must not divide by zero or produce a wild figure.
  EXPECT_EQ(fcm::apportion(1000, 500, 0), 0u);
  EXPECT_EQ(fcm::apportion(1000, 0, 1000), 0u);
  // A consumer claiming at least the whole device gets the whole device,
  // never a scaled-up figure.
  EXPECT_EQ(fcm::apportion(1000, 1000, 1000), 1000u);
  EXPECT_EQ(fcm::apportion(1000, 2000, 1000), 1000u);
}

TEST(FcmLogPage, ApportionDoesNotOverflowOnMultiTerabyteDevices)
{
  // 5 TiB x a numerator would overflow a 64-bit intermediate if the
  // multiplication were done in integers before the division.
  constexpr uint64_t device_physical = 5'582'606'303'232ULL;
  constexpr uint64_t device_logical = 33'599'931'809'792ULL;
  auto half = fcm::apportion(device_physical, device_logical / 2, device_logical);
  EXPECT_NEAR(double(half), double(device_physical) / 2, double(device_physical) * 1e-9);
}

#ifdef __linux__

// ---------------------------------------------------------------------------
// NVMe command construction
// ---------------------------------------------------------------------------

TEST(FcmLogPage, UtilizationCommandEncoding)
{
  fcm::utilization_log_t out;
  auto cmd = fcm::make_utilization_cmd(out);

  EXPECT_EQ(cmd.opcode, fcm::NVME_ADMIN_GET_LOG_PAGE);
  EXPECT_EQ(cmd.nsid, fcm::NVME_NSID_ALL);
  EXPECT_EQ(cmd.addr, reinterpret_cast<uint64_t>(out.raw));
  EXPECT_EQ(cmd.data_len, sizeof(out.raw));

  // CDW10 packs the log id in the low byte and NUMDL in the high half.
  // NUMD is a *zero-based* dword count: 32 bytes is 8 dwords, so 7.
  EXPECT_EQ(cmd.cdw10 & 0xff, fcm::FCM_LOG_PAGE_UTILIZATION);
  EXPECT_EQ((cmd.cdw10 >> 16) & 0xffff, 7u);
  EXPECT_EQ(cmd.cdw11, 0u);
  // The four counters do not start at the beginning of the page.
  EXPECT_EQ(cmd.cdw12, fcm::FCM_LOG_UTILIZATION_OFFSET);
  EXPECT_EQ(cmd.cdw12, 280u);
}

TEST(FcmLogPage, DedupCommandEncoding)
{
  fcm::dedup_log_t out;
  auto cmd = fcm::make_dedup_cmd(out);

  EXPECT_EQ(cmd.opcode, fcm::NVME_ADMIN_GET_LOG_PAGE);
  EXPECT_EQ(cmd.cdw10 & 0xff, fcm::FCM_LOG_PAGE_DEDUP);
  EXPECT_EQ((cmd.cdw10 >> 16) & 0xffff, 7u);
  EXPECT_EQ(cmd.cdw12, 0u);
  EXPECT_EQ(cmd.data_len, sizeof(out.raw));
}

TEST(FcmLogPage, PciIdentityIsTheDocumentedOne)
{
  // Changing either of these silently stops the plugin recognising FCMs,
  // which presents as "capacity reporting mysteriously stopped working".
  EXPECT_EQ(fcm::FCM_PCI_VENDOR_ID, 0x1014u);
  EXPECT_EQ(fcm::FCM_PCI_DEVICE_ID, 0x0634u);
}

#endif // __linux__
