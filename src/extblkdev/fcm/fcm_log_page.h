// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * (C) Copyright IBM Corporation 2026
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 */

#pragma once

/*! @file fcm_log_page.h
    @brief Decoding of the IBM FlashCore Module (FCM) NVMe vendor log pages.

    This header is the single place that knows the FCM wire format: the log
    page numbers, the byte offsets within them, and the units of each field.
    It is included by *both* the classic BlueStore plugin
    (ExtBlkDevPluginFcm.cc) and the Crimson plugin
    (ExtBlkDevPluginFcmCrimson.cc) so the two can never drift apart.

    It is deliberately dependency-free: no CephContext, no dout, no Seastar.
    Everything here is pure data manipulation, which is what makes it unit
    testable (see src/test/extblkdev/test_fcm_log_page.cc) without hardware.
 */

#include <cstdint>
#include <cstring>

#ifdef __linux__
#include <linux/nvme_ioctl.h>
#endif

namespace ceph::extblkdev::fcm {

/// PCI identity of an FCM, as reported by sysfs
/// (/sys/block/<dev>/device/<ctrl>/device/{vendor,device}).
inline constexpr uint32_t FCM_PCI_VENDOR_ID = 0x1014;
inline constexpr uint32_t FCM_PCI_DEVICE_ID = 0x0634;

/// NVMe "Get Log Page" admin opcode.
inline constexpr uint8_t NVME_ADMIN_GET_LOG_PAGE = 0x02;

/// Apply the command to every namespace.
inline constexpr uint32_t NVME_NSID_ALL = 0xffffffff;

/// Vendor log page carrying physical/logical capacity and utilisation.
inline constexpr uint8_t FCM_LOG_PAGE_UTILIZATION = 0xCA; // 202
/// Byte offset of the first of the four utilisation counters within 0xCA.
inline constexpr uint32_t FCM_LOG_UTILIZATION_OFFSET = 280;

/// Vendor log page carrying deduplication statistics. Optional: not every
/// firmware level implements it, so a failure to read it is not an error.
inline constexpr uint8_t FCM_LOG_PAGE_DEDUP = 0xE0;
/// The dedup counters start at the beginning of page 0xE0.
inline constexpr uint32_t FCM_LOG_DEDUP_OFFSET = 0;

/// "Drive Slot Size": the unit in which the NAS and NML dedup counters are
/// reported. Multiply by this to get bytes.
inline constexpr uint64_t FCM_DEDUP_SLOT_SIZE = 16384; // 16 kB

/// Raw payload of log page 0xCA, as four 64-bit counters.
struct utilization_log_t {
  uint64_t raw[4] = {0, 0, 0, 0};

  uint64_t physical_size() const { return raw[0]; }
  uint64_t physical_util() const { return raw[1]; }
  uint64_t logical_size()  const { return raw[2]; }
  uint64_t logical_util()  const { return raw[3]; }

  /// Available physical (NAND) bytes. Firmware has been observed to report a
  /// utilisation briefly exceeding the size; clamp rather than underflow the
  /// unsigned subtraction.
  uint64_t physical_avail() const {
    return physical_util() >= physical_size()
             ? 0 : physical_size() - physical_util();
  }
  uint64_t logical_avail() const {
    return logical_util() >= logical_size()
             ? 0 : logical_size() - logical_util();
  }

  /// A device that reports a zero size has not answered meaningfully; the
  /// caller must not apportion against it (it would divide by zero) and must
  /// not believe a "0 bytes available" verdict derived from it.
  bool is_plausible() const {
    return physical_size() != 0 && logical_size() != 0;
  }
};

/// Raw payload of log page 0xE0, as four 64-bit counters.
///
/// These are whole-drive hardware totals, not apportioned to a partition or
/// namespace. They must NOT be summed across OSDs sharing one physical FCM --
/// doing so multi-counts the device-level statistics.
struct dedup_log_t {
  uint64_t raw[4] = {0, 0, 0, 0};

  /// NAS: number of active deduplicated slots, in FCM_DEDUP_SLOT_SIZE units.
  uint64_t active_slots() const { return raw[0]; }
  /// NML: number of LBAs mapped to slots, in FCM_DEDUP_SLOT_SIZE units.
  uint64_t mapped_lbas() const { return raw[1]; }
  /// NLO: LBAs overwritten. Monotonically increasing hardware counter.
  uint64_t overwritten_lbas() const { return raw[2]; }
  /// SPU: NAND bytes consumed by the dedup engine. Already in bytes.
  uint64_t dedup_nand_bytes() const { return raw[3]; }

  uint64_t active_slot_bytes() const {
    return active_slots() * FCM_DEDUP_SLOT_SIZE;
  }
  uint64_t mapped_lba_bytes() const {
    return mapped_lbas() * FCM_DEDUP_SLOT_SIZE;
  }
};

/**
 * Apportion a device-level byte count to a consumer that owns `part_logical`
 * of the device's `dev_logical` total logical bytes.
 *
 * This is how two OSDs (or, in Crimson, N SeaStore shards) sharing one FCM
 * avoid each claiming the drive's whole NAND. Returns 0 when the denominator
 * is unusable rather than producing a nonsense figure.
 */
inline uint64_t apportion(uint64_t device_value,
                          uint64_t part_logical,
                          uint64_t dev_logical)
{
  if (dev_logical == 0 || part_logical == 0) {
    return 0;
  }
  if (part_logical >= dev_logical) {
    return device_value;
  }
  // Done in double, as the classic plugin does, to avoid overflowing the
  // intermediate product on multi-TB devices.
  return static_cast<uint64_t>(
    static_cast<double>(device_value) *
    (static_cast<double>(part_logical) / static_cast<double>(dev_logical)));
}

#ifdef __linux__

/**
 * Build the NVMe admin passthrough command that fetches `len` bytes starting
 * at `offset` of vendor log page `log_id` into `dest`.
 *
 * `len` must be a non-zero multiple of 4 (the NVMe NUMD field counts dwords).
 */
inline struct nvme_passthru_cmd make_get_log_page_cmd(
  uint8_t log_id,
  uint32_t offset,
  void *dest,
  uint32_t len)
{
  // NUMD is a zero-based count of dwords to transfer.
  const uint32_t num_dwords = (len >> 2) - 1;

  struct nvme_passthru_cmd cmd = {};
  cmd.opcode = NVME_ADMIN_GET_LOG_PAGE;
  cmd.nsid = NVME_NSID_ALL;
  cmd.addr = reinterpret_cast<uint64_t>(dest);
  cmd.data_len = len;
  // CDW10: [07:00] log page id, [31:16] NUMDL
  cmd.cdw10 = log_id | ((num_dwords & 0xffff) << 16);
  // CDW11: [15:00] NUMDU
  cmd.cdw11 = num_dwords >> 16;
  // CDW12/13: 64-bit log page offset (we only ever need the low dword).
  cmd.cdw12 = offset;
  cmd.cdw13 = 0;
  cmd.cdw14 = 0;
  cmd.timeout_ms = 0;
  return cmd;
}

inline struct nvme_passthru_cmd make_utilization_cmd(utilization_log_t &out)
{
  return make_get_log_page_cmd(FCM_LOG_PAGE_UTILIZATION,
                               FCM_LOG_UTILIZATION_OFFSET,
                               out.raw, sizeof(out.raw));
}

inline struct nvme_passthru_cmd make_dedup_cmd(dedup_log_t &out)
{
  return make_get_log_page_cmd(FCM_LOG_PAGE_DEDUP,
                               FCM_LOG_DEDUP_OFFSET,
                               out.raw, sizeof(out.raw));
}

#endif // __linux__

} // namespace ceph::extblkdev::fcm
