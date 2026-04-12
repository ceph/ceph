// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/common/log.h"

#include <boost/intrusive_ptr.hpp>

#include <seastar/core/future.hh>

#include "include/ceph_assert.h"
#include "include/buffer.h"
#include "include/denc.h"

#include "crimson/osd/exceptions.h"
#include "crimson/os/seastore/journal.h"
#include "include/uuid.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/random_block_manager/rbm_device.h"
#include <algorithm>
#include <limits>
#include <list>
#include "crimson/os/seastore/journal/record_submitter.h"
#include "crimson/os/seastore/journal/circular_journal_space.h"
#include "crimson/os/seastore/record_scanner.h"

using namespace std::literals;

namespace crimson::os::seastore::journal {

using RBMDevice = random_block_device::RBMDevice;

/**
 * CircularBoundedJournal
 *
 * 
 * CircularBoundedJournal (CBJournal) is the journal that works like circular
 * queue. With CBJournal, Seastore will append some of the records if the size
 * of the record is small (most likely metadata), at which point the head
 * (written_to) will be moved. Then, eventually, Seastore applies the records
 * in CBjournal to RBM (TODO).
 *
 * - Commit time
 * After submit_record is done, written_to is increased(this in-memory value)
 * ---written_to represents where the new record will be appended.
 *
 * - Replay time
 * At replay time, CBJournal begins to replay records in CBjournal by reading
 * records from dirty_tail. Then, CBJournal examines whether the records is valid
 * one by one, at which point written_to is recovered
 * if the valid record is founded.
 */

constexpr uint64_t DEFAULT_BLOCK_SIZE = 4096;

class CircularBoundedJournal : public Journal, RecordScanner {
public:
  CircularBoundedJournal(
      store_index_t store_index,
      JournalTrimmer &trimmer, RBMDevice* device, const std::string &path);
  ~CircularBoundedJournal() {}

  JournalTrimmer &get_trimmer() final override {
    return trimmer;
  }

  writer_stats_t get_writer_stats() const final override {
    return record_submitter.get_stats();
  }

  open_for_mkfs_ret open_for_mkfs() final override;

  open_for_mount_ret open_for_mount() final override;

  close_ertr::future<> close() final override;

  backend_type_t get_type() final override {
    return backend_type_t::RANDOM_BLOCK;
  }

  submit_record_ertr::future<> submit_record(
    record_t &&record,
    OrderingHandle &handle,
    transaction_type_t t_src,
    on_submission_func_t &&on_submission
  ) final override;

  seastar::future<> flush(
    OrderingHandle &handle
  ) final override {
    // TODO
    return seastar::now();
  }

  replay_ret replay(delta_handler_t &&delta_handler) final override;

  rbm_abs_addr get_rbm_addr(journal_seq_t seq) const {
    return convert_paddr_to_abs_addr(seq.offset);
  }

  /**
   *
   * CircularBoundedJournal write
   *
   * NVMe will support a large block write (< 512KB) with atomic write unit command.
   * With this command, we expect that the most of incoming data can be stored
   * as a single write call, which has lower overhead than existing
   * way that uses a combination of system calls such as write() and sync().
   *
   */

  seastar::future<> update_journal_tail(
    journal_seq_t dirty,
    journal_seq_t alloc) {
    return cjs.update_journal_tail(dirty, alloc);
  }
  journal_seq_t get_dirty_tail() const {
    return cjs.get_dirty_tail();
  }
  journal_seq_t get_alloc_tail() const {
    return cjs.get_alloc_tail();
  }

  void set_write_pipeline(WritePipeline *_write_pipeline) final override {
    write_pipeline = _write_pipeline;
  }

  device_id_t get_device_id() const {
    return cjs.get_device_id();
  }
  extent_len_t get_block_size() const {
    return cjs.get_block_size();
  }

  rbm_abs_addr get_journal_end() const {
    return cjs.get_journal_end();
  }

  void set_written_to(journal_seq_t seq) {
    cjs.set_written_to(seq);
  }

  journal_seq_t get_written_to() {
    return cjs.get_written_to();
  }

  rbm_abs_addr get_records_start() const {
    return cjs.get_records_start();
  }

  Journal::replay_ret scan_valid_record_delta(
    scan_delta_handler_t &&delta_handler,
    journal_seq_t tail);

  void try_read_rolled_header(scan_valid_records_cursor &cursor) {
    paddr_t addr = convert_abs_addr_to_paddr(
      get_records_start(),
      get_device_id());
    cursor.seq.offset = addr;
    cursor.seq.segment_seq += 1;
  }

  void initialize_cursor(scan_valid_records_cursor& cursor) final override {
    cursor.block_size = get_block_size();
  };

  Journal::replay_ret replay_segment(
    scan_delta_handler_t &handler, scan_valid_records_cursor& cursor);

  read_ret read(paddr_t start, size_t len) final override;

  bool is_record_segment_seq_invalid(scan_valid_records_cursor &cursor,
    record_group_header_t &h) final override;

  int64_t get_segment_end_offset(paddr_t addr) final override {
    return get_journal_end();
  }

  bool is_checksum_needed() final override {
    return cjs.is_checksum_needed();
  }

  extent_len_t get_max_write_length() const final {
    // the journal can be larger than what extent_len_t can hold
    return std::min<size_t>(
      cjs.get_records_total_size(),
      std::numeric_limits<extent_len_t>::max());
  }

  // Test interfaces
  
  CircularJournalSpace& get_cjs() {
    return cjs;
  }

  read_validate_record_metadata_ret test_read_validate_record_metadata(
    scan_valid_records_cursor &cursor,
    segment_nonce_t nonce)
  {
    return read_validate_record_metadata(cursor, nonce);
  }

  void test_initialize_cursor(scan_valid_records_cursor &cursor)
  {
    initialize_cursor(cursor);
  }

private:
  store_index_t store_index;
  JournalTrimmer &trimmer;
  std::string path;
  WritePipeline *write_pipeline = nullptr;
  /**
   * initialized
   *
   * true after open_device_read_header, set to false in close().
   * Indicates that device is open and in-memory header is valid.
   */
  bool initialized = false;

  // start address where the newest record will be written
  // should be in range [get_records_start(), get_journal_end())
  // written_to.segment_seq is circulation seq to track 
  // the sequence to written records
  CircularJournalSpace cjs;
  RecordSubmitter record_submitter; 

  struct {
    uint64_t submit_record_count = 0;
    uint64_t submit_record_size = 0;
    std::chrono::duration<double> submit_record_latency_total = 0.0s;

    uint64_t submit_record_roll_count = 0;
    std::chrono::duration<double> submit_record_roll_latency_total = 0.0s;

    uint64_t submit_record_wait_count = 0;
    std::chrono::duration<double> submit_record_wait_latency_total = 0.0s;
  } stats;
  seastar::metrics::metric_group metrics;
  void register_metrics();
};

}

