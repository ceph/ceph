// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OS_BLUESTORE_BLUEFS_H
#define CEPH_OS_BLUESTORE_BLUEFS_H

#include <atomic>
#include <mutex>
#include <limits>
#include <shared_mutex>

#include "bluefs_types.h"
#include "blk/BlockDevice.h"

#include "common/RefCountedObj.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "include/byteorder.h"
#include "include/ceph_hash.h"
#include "include/common_fwd.h"

#include "boost/intrusive/list.hpp"
#include "boost/dynamic_bitset.hpp"
#include "include/hash.h"

class Allocator;

enum {
  l_bluefs_first = 732600,
  l_bluefs_db_total_bytes,
  l_bluefs_db_used_bytes,
  l_bluefs_wal_total_bytes,
  l_bluefs_wal_used_bytes,
  l_bluefs_slow_total_bytes,
  l_bluefs_slow_used_bytes,
  l_bluefs_meta_ratio,
  l_bluefs_num_files,
  l_bluefs_log_bytes,
  l_bluefs_log_compactions,
  l_bluefs_log_write_count,
  l_bluefs_logged_bytes,
  l_bluefs_files_written_wal,
  l_bluefs_files_written_sst,
  l_bluefs_write_count_wal,
  l_bluefs_write_count_sst,
  l_bluefs_bytes_written_wal,
  l_bluefs_bytes_written_sst,
  l_bluefs_bytes_written_slow,
  l_bluefs_max_bytes_wal,
  l_bluefs_max_bytes_db,
  l_bluefs_max_bytes_slow,
  l_bluefs_slow_alloc_unit,
  l_bluefs_db_alloc_unit,
  l_bluefs_wal_alloc_unit,
  l_bluefs_read_random_lat,
  l_bluefs_read_random_count,
  l_bluefs_read_random_bytes,
  l_bluefs_read_random_disk_count,
  l_bluefs_read_random_disk_bytes,
  l_bluefs_read_random_disk_bytes_wal,
  l_bluefs_read_random_disk_bytes_db,
  l_bluefs_read_random_disk_bytes_slow,
  l_bluefs_read_random_buffer_count,
  l_bluefs_read_random_buffer_bytes,
  l_bluefs_read_lat,
  l_bluefs_read_count,
  l_bluefs_read_bytes,
  l_bluefs_read_disk_count,
  l_bluefs_read_disk_bytes,
  l_bluefs_read_disk_bytes_wal,
  l_bluefs_read_disk_bytes_db,
  l_bluefs_read_disk_bytes_slow,
  l_bluefs_read_prefetch_count,
  l_bluefs_read_prefetch_bytes,
  l_bluefs_write_count,
  l_bluefs_write_disk_count,
  l_bluefs_write_bytes,
  l_bluefs_compaction_lat,
  l_bluefs_compaction_lock_lat,
  l_bluefs_fsync_lat,
  l_bluefs_flush_lat,
  l_bluefs_unlink_lat,
  l_bluefs_truncate_lat,
  l_bluefs_alloc_shared_dev_fallbacks,
  l_bluefs_alloc_shared_size_fallbacks,
  l_bluefs_read_zeros_candidate,
  l_bluefs_read_zeros_errors,
  l_bluefs_wal_alloc_lat,
  l_bluefs_db_alloc_lat,
  l_bluefs_slow_alloc_lat,
  l_bluefs_last,
};

class BlueFSVolumeSelector {
public:
  typedef std::vector<std::pair<std::string, uint64_t>> paths;

  virtual ~BlueFSVolumeSelector() {
  }

  /**
  *  Update config parameters from the config database.
  *
  */
  virtual void update_from_config(CephContext* cct) = 0;

  /**
  *  Method to learn a hint (aka logic level discriminator)  specific for
  *  BlueFS log
  *
  */
  virtual void* get_hint_for_log() const = 0;
  /**
  *  Method to learn a hint (aka logic level discriminator) provided directory
  *  bound to.
  *
  */
  virtual void* get_hint_by_dir(std::string_view dirname) const = 0;

  virtual void* get_hint_for_file(std::string_view dirname,
                                  std::string_view filename) const {
    return get_hint_by_dir(dirname);
  }

  virtual bool reserves_db_space() const { return false; }
  virtual uint64_t get_db_reserve(void* hint, uint64_t wal_free) const {
    return 0;
  }

  /**
  *  Increments stats for a given logical level using provided fnode as a delta,
  *  Parameters:
  *    hint: logical level discriminator
  *    fnode: fnode metadata to be used as a complex delta value:
  *           (+1 file count, +file size, +all the extents)
  *
  */
  void add_usage(void* hint, const bluefs_fnode_t& fnode) {
    for (auto& e : fnode.extents) {
      add_usage(hint, e);
    }
    add_usage(hint, fnode.size, true);
  }
  /**
  *  Decrements stats for a given logical level using provided fnode as a delta
  *  Parameters:
  *    hint: logical level discriminator
  *    fnode: fnode metadata to be used as a complex delta value:
  *           (-1 file count, -file size, -all the extents)
  *
  */
  void sub_usage(void* hint, const bluefs_fnode_t& fnode) {
    for (auto& e : fnode.extents) {
      sub_usage(hint, e);
    }
    sub_usage(hint, fnode.size, true);
  }
  /**
  *  Increments stats for a given logical level using provided extent as a delta,
  *  Parameters:
  *    hint: logical level discriminator
  *    extent: bluefs extent to be used as a complex delta value:
  *           (.bdev determines physical location, +length)
  *
  */
  virtual void add_usage(void* hint, const bluefs_extent_t& extent) = 0;
  /**
  *  Decrements stats for a given logical level using provided extent as a delta,
  *  Parameters:
  *    hint: logical level discriminator
  *    extent: bluefs extent to be used as a complex delta value:
  *           (.bdev determines physical location, -length)
  *
  */
  virtual void sub_usage(void* hint, const bluefs_extent_t& extent) = 0;
  /**
  *  Increments files count and overall files size for a given logical level
  *  Parameters:
  *    hint: logical level discriminator
  *    fsize: delta value for file size
  *    upd_files: whether or not to increment file count
  *
  */
  virtual void add_usage(void* hint, uint64_t fsize, bool upd_files = false) = 0;
  /**
  *  Decrements files count and overall files size for a given logical level
  *  Parameters:
  *    hint: logical level discriminator
  *    fsize: delta value for file size
  *    upd_files: whether or not to decrement file count
  *
  */
  virtual void sub_usage(void* hint, uint64_t fsize, bool upd_files = false) = 0;

  /**
  *  Determines preferred physical device for the given logical level
  *  Parameters:
  *    hint: logical level discriminator
  *
  */
  virtual uint8_t select_prefer_bdev(void* hint) = 0;
  /**
  *  Builds path set for RocksDB to use
  *  Parameters:
  *    base: path's root
  *
  */
  virtual void get_paths(const std::string& base, paths& res) const = 0;
  /**
  *  Dumps VSelector's state
  *
  */
  virtual void dump(std::ostream& sout) = 0;

  /**
  *  Reset VSelector's historic state
  *
  */
  virtual void reset_history(std::ostream& sout) = 0;

  /* used for sanity checking of vselector */
  virtual BlueFSVolumeSelector* clone_empty() const { return nullptr; }
  virtual bool compare(BlueFSVolumeSelector* other) { return true; };

  /**
  *  Update device total size after online expansion
  *  Parameters:
  *    dev_id: BlueFS device id (BDEV_WAL, BDEV_DB, BDEV_SLOW)
  *    new_size: new total size of the device
  *
  */
  virtual void expand_device(uint8_t dev_id, uint64_t new_size) = 0;
};

struct bluefs_shared_alloc_context_t {
  bool need_init = false;
  Allocator* a = nullptr;
  uint64_t alloc_unit = 0;

  std::atomic<uint64_t> bluefs_used = 0;

  void set(Allocator* _a, uint64_t _au) {
    a = _a;
    alloc_unit = _au;
    need_init = true;
    bluefs_used = 0;
  }
  void reset() {
    a = nullptr;
    alloc_unit = 0;
  }
};

/*
  Class debug_point is a helper intended for inserting debug tracepoints
  in a least intrusive way.
  The intention is to minimize both visual and code footprints.

  In code, it should look like:
  debug_async_compact(1);

  Which should translate to:
  if (debug_async_compact) debug_async_compact(1);

  And in release builds be eliminated completely.
*/
template <class T>
class debug_point_t {
public:
  debug_point_t() : m_func(nullptr) {};
  debug_point_t(T&& func)
  : m_func(func) {}
  template<typename... Arg>
  void operator()(Arg... arg) { if (m_func) m_func(std::forward<Arg...>(arg...)); }
  void operator()() { if (m_func) m_func(); }
  void operator=(T&& func) { m_func = std::move(func);}
  void operator=(T& func) { m_func = func;}
private:
  T m_func;
};



class BlueFS {
public:
  CephContext* cct;
  static constexpr unsigned MAX_BDEV = 5;
  static constexpr unsigned BDEV_WAL = 0;
  static constexpr unsigned BDEV_DB = 1;
  static constexpr unsigned BDEV_SLOW = 2;
  static constexpr unsigned BDEV_NEWWAL = 3;
  static constexpr unsigned BDEV_NEWDB = 4;

  enum {
    WRITER_UNKNOWN,
    WRITER_WAL,
    WRITER_SST,
  };
  void collect_alerts(osd_alert_list_t& alerts);

  struct File : public RefCountedObject {
    MEMPOOL_CLASS_HELPERS();

    /*
     * Envelope mode files in bluefs have a different format from normal ones. In order to not flush metadata 
     * for every write we make to data extents, we create a package/envelope around the real data 
     * that includes length of the data we want to flush and a unique stamp.
     *
     * The format on disk is:
     * legend: l = length of envelope, d = data, s = stamp
     *
     * flush 0 l==24                                     flush 1 l==4             flush 2 l==12
     * v                                                 v                        v
     * llll llll dddd dddd dddd dddd dddd dddd ssss ssss llll llll dddd ssss ssss llll llll dddd dddd dddd ssss ssss
     */
    struct envelope_t {
      typedef struct stamp_t {
        uint8_t v[8] = {0};
      } stamp_t;
      typedef uint64_t envelope_len_t;
      uint64_t file_offset = 0;
      uint64_t content_offset = 0; // offset of start of flush, it should be length offset
      uint32_t head_len = 0;
      uint32_t tail_len = 0;
      uint64_t content_length = 0;

      static constexpr size_t head_size() {
        return sizeof(envelope_len_t);
      }

      static constexpr size_t tail_size() {
        return sizeof(stamp_t);
      }

      static stamp_t generate_stamp(uuid_d uuid, uint64_t ino) {
        stamp_t m;
        const char* uuid_bytes = uuid.bytes();
        uint64_t hashed_ino = ino;
        hashed_ino ^= hashed_ino << 5;
        hashed_ino ^= hashed_ino << 11;
        hashed_ino ^= hashed_ino << 23;
        // use hashed ino in a endiness-agnostic way
        // U0  U1  U2  U3  U4  U5  U6  U7
        // U8  U9  U10 U11 U12 U13 U14 U15
        // H0  H1  H2  H3  H4  H5  H6  H7
        // ^   ^   ^   ^   ^   ^   ^   ^
        // m0  m1  m2  m3  m4  m5  m6  m7
        for (int i = 0; i < 8; i++) {
          m.v[i] = uuid_bytes[i] ^ uuid_bytes[8 + i] ^ (hashed_ino >> (8 * i));
        }
        return m;
      }
    };

    bluefs_fnode_t fnode;
    int refs;
    uint64_t dirty_seq;
    bool locked;
    bool deleted;
    bool is_dirty;
    boost::intrusive::list_member_hook<> dirty_item;

    std::atomic_int num_readers, num_writers;
    std::atomic_int num_reading;

    void* vselector_hint = nullptr;
    // Changes when opening a writer or replacing the extent mapping.
    uint64_t migration_epoch = 0;
    // Readers can use the old mapping during a copy, but not during the swap.
    std::shared_mutex extent_migration_lock;
    /* lock protects fnode and other the parts that can be modified during read & write operations.
       Does not protect values that are fixed
       Does not need to be taken when doing one-time operations:
       _replay, device_migrate_to_existing, device_migrate_to_new */
    ceph::mutex lock = ceph::make_mutex("BlueFS::File::lock");

    bool envelopes_indexed; // Before reading from enveloped file all envelopes must be located.
                             // The flag indicates whether `envelopes` is initialized.
    std::vector<envelope_t> envelopes; // Reading from enveloped file requires having indexed envelopes.
                                       // Its filled either on _replay() or when file is opened for read.
    envelope_t::stamp_t stamp;

  private:
    FRIEND_MAKE_REF(File);
    File()
      :
	refs(0),
	dirty_seq(0),
	locked(false),
	deleted(false),
	is_dirty(false),
	num_readers(0),
	num_writers(0),
	num_reading(0),
        vselector_hint(nullptr),
        envelopes_indexed(false)
      {}
    ~File() override {
      ceph_assert(num_readers.load() == 0);
      ceph_assert(num_writers.load() == 0);
      ceph_assert(num_reading.load() == 0);
      ceph_assert(!locked);
    }

  public:
    bool envelope_mode() {
      return (fnode.encoding == ENVELOPE || fnode.encoding == ENVELOPE_FIN);
    }

  };
  using FileRef = ceph::ref_t<File>;

  typedef boost::intrusive::list<
      File,
      boost::intrusive::member_hook<
        File,
	boost::intrusive::list_member_hook<>,
	&File::dirty_item> > dirty_file_list_t;

  struct Dir : public RefCountedObject {
    MEMPOOL_CLASS_HELPERS();

    mempool::bluefs::map<std::string, FileRef, std::less<>> file_map;

  private:
    FRIEND_MAKE_REF(Dir);
    Dir() = default;
  };
  using DirRef = ceph::ref_t<Dir>;

  struct FileWriter {
    MEMPOOL_CLASS_HELPERS();

    FileRef file;
    uint64_t get_pos() {
      return pos;
    }
    void set_pos(uint64_t new_pos) {
      ceph_assert(buffer.length() == 0);
      ceph_assert(p2aligned<uint32_t>(new_pos, super_block_size));
      pos = new_pos;
      buffer_pos = pos;
    }
  private:
    uint64_t pos = 0;          ///< offset of unflushed data
    ceph::buffer::list buffer; ///< new data to write (at end of file)
                               ///  includes unaligned tail from last flush
    uint32_t super_block_size;
    uint64_t buffer_pos = 0;   ///< offset of buffer in file
  public:
    // does not take into account part of `buffer` already flushed to disk
    unsigned get_buffer_length() const {
      return buffer.length() - (pos - buffer_pos);
    }
    // indicates that a part of buffer has already been flushed to disk
    bool has_flushed_data() {
      return pos != buffer_pos;
    }
    // offset (in file) of `buffer` to flush
    uint64_t get_flush_offset() {
      return buffer_pos;
    }
    // create bufferlist to write to disk, modify buffer
    ceph::bufferlist get_flush_buffer(
      CephContext* cct,
      uint64_t flush_end);
    ceph::buffer::list::page_aligned_appender buffer_appender;  //< for const char* only
    bufferlist::contiguous_filler envelope_head_filler;
  public:
    int writer_type = 0;    ///< WRITER_*
    int write_hint = WRITE_LIFE_NOT_SET;

    ceph::mutex lock = ceph::make_mutex("BlueFS::FileWriter::lock");
    std::array<IOContext*,MAX_BDEV> iocv; ///< for each bdev
    std::array<bool, MAX_BDEV> dirty_devs;

    FileWriter(FileRef f, unsigned super_block_size)
      : file(std::move(f))
      , super_block_size(super_block_size)
      , buffer_appender(buffer.get_page_aligned_appender(
        // round up: when CEPH_PAGE_SIZE exceeds the wanted capacity this
        // must not truncate to 0 pages, or refill() allocates nothing and
        // append_hole() falls back to an unaligned buffer
        p2roundup<uint64_t>(
          std::max<uint64_t>(g_conf()->bluefs_alloc_size, 2 * super_block_size),
          CEPH_PAGE_SIZE) / CEPH_PAGE_SIZE))
      , envelope_head_filler() {
      ++file->num_writers;
      ++file->migration_epoch;
      iocv.fill(nullptr);
      dirty_devs.fill(false);
      if (file->fnode.ino == 1) {
	write_hint = WRITE_LIFE_MEDIUM;
      }
    }
    // NOTE: caller must call BlueFS::close_writer()
    ~FileWriter() {
      if (file) {
        --file->num_writers;
      }
      for (unsigned i = 0; i < MAX_BDEV; ++i) {
        if (iocv[i]) {
          // Ensure no in-flight aio completions can still reference this
          // IOContext's aio_t objects before we free them. fsync() only
          // submits aios -- it does not guarantee they have completed --
          // so an abrupt destructor call (e.g. simulating a crash) without
          // a prior close_writer()/_drain_writer() can otherwise race with
          // KernelDevice::_aio_thread() and use-after-free the aio_t list.
          iocv[i]->aio_wait();
        }
        delete iocv[i];
      }
    }

    // note: BlueRocksEnv uses this append exclusively, so it's safe
    // to use buffer_appender exclusively here (e.g., its notion of
    // offset will remain accurate).
    void append(const char *buf, size_t len) {
      uint64_t l0 = get_buffer_length();
      ceph_assert(l0 + len <= std::numeric_limits<unsigned>::max());
      buffer_appender.append(buf, len);
    }

    void append(const std::byte *buf, size_t len) {
      // allow callers to use byte type instead of char* as we simply pass byte array
      append((const char*)buf, len);
    }

    // note: used internally only, for ino 1 or 0.
    void append(ceph::buffer::list& bl) {
      uint64_t l0 = get_buffer_length();
      ceph_assert(l0 + bl.length() <= std::numeric_limits<unsigned>::max());
      buffer.claim_append(bl);
    }

    void append_zero(size_t len) {
      uint64_t l0 = get_buffer_length();
      ceph_assert(l0 + len <= std::numeric_limits<unsigned>::max());
      buffer_appender.append_zero(len);
    }

    bufferlist::contiguous_filler append_hole(uint64_t len) {
      if (buffer.get_append_buffer_unused_tail_length() < len) {
        ceph_assert(buffer.length() == 0);
        buffer_appender.refill();
      }
      return buffer.append_hole(len);
    }

    uint64_t get_effective_write_pos() {
      return buffer_pos + buffer.length();
    }

  };

  struct FileReaderBuffer {
    MEMPOOL_CLASS_HELPERS();

    uint64_t bl_off = 0;    ///< prefetch buffer logical offset
    ceph::buffer::list bl;          ///< prefetch buffer
    uint64_t pos = 0;       ///< current logical offset
    uint64_t max_prefetch;  ///< max allowed prefetch

    explicit FileReaderBuffer(uint64_t mpf)
      : max_prefetch(mpf) {}

    uint64_t get_buf_end() const {
      return bl_off + bl.length();
    }
    uint64_t get_buf_remaining(uint64_t p) const {
      if (p >= bl_off && p < bl_off + bl.length())
	return bl_off + bl.length() - p;
      return 0;
    }

    void skip(size_t n) {
      pos += n;
    }

    // For the sake of simplicity, we invalidate completed rather than
    // for the provided extent
    void invalidate_cache(uint64_t offset, uint64_t length) {
      if (offset >= bl_off && offset < get_buf_end()) {
	bl.clear();
	bl_off = 0;
      }
    }
  };

  struct FileReaderOpts {
    bool ignore_eof;
    bool buffered;
  };
  struct FileReader {
    MEMPOOL_CLASS_HELPERS();

    FileRef file;
    FileReaderBuffer buf;
    bool ignore_eof;        ///< used when reading our log file
    bool buffered;
    ceph::shared_mutex lock {
     ceph::make_shared_mutex(std::string(), false, false, false)
    };


    FileReader(FileRef f, uint64_t mpf, const FileReaderOpts opts)
      : file(f),
	buf(mpf),
	ignore_eof(opts.ignore_eof),
        buffered(opts.buffered) {
      ++file->num_readers;
    }
    ~FileReader() {
      --file->num_readers;
    }
  };

  struct FileLock {
    MEMPOOL_CLASS_HELPERS();

    FileRef file;
    explicit FileLock(FileRef f) : file(std::move(f)) {}
  };
private:
  PerfCounters *logger = nullptr;

  uint64_t max_bytes[MAX_BDEV] = {0};
  uint64_t max_bytes_pcounters[MAX_BDEV] = {
    l_bluefs_max_bytes_wal,
    l_bluefs_max_bytes_db,
    l_bluefs_max_bytes_slow,
    l_bluefs_max_bytes_wal,
    l_bluefs_max_bytes_db,
  };

  // cache
  struct {
    ceph::mutex lock = ceph::make_mutex("BlueFS::nodes.lock");
    mempool::bluefs::map<std::string, DirRef, std::less<>> dir_map; ///< dirname -> Dir
    mempool::bluefs::unordered_map<uint64_t, FileRef> file_map;     ///< ino -> File
  } nodes;

  bluefs_super_t super;        ///< latest superblock (as last written)
  uint64_t ino_last = 0;       ///< last assigned ino (this one is in use)
  bool conf_wal_envelope_mode = false; ///< conf "bluefs_wal_envelope_mode" at mount

  struct {
    ceph::mutex lock = ceph::make_mutex("BlueFS::log.lock");
    uint64_t seq_live = 1;   //seq that log is currently writing to; mirrors dirty.seq_live
    FileWriter *writer = nullptr;
    bluefs_transaction_t t;
    bool uses_envelope_mode = false; // true if any file is in envelope mode
  } log;

  struct {
    ceph::mutex lock = ceph::make_mutex("BlueFS::dirty.lock");
    uint64_t seq_stable = 0; //seq that is now stable on disk
    uint64_t seq_live = 1;   //seq that is ongoing and dirty files will be written to
    // map of dirty files, files of same dirty_seq are grouped into list.
    std::map<uint64_t, dirty_file_list_t> files;
    std::vector<interval_set<uint64_t>> pending_release; ///< extents to release
    // TODO: it should be examined what makes pending_release immune to
    // eras in a way similar to dirty_files. Hints:
    // 1) we have actually only 2 eras: log_seq and log_seq+1
    // 2) we usually not remove extents from files. And when we do, we force log-syncing.
  } dirty;

  ceph::condition_variable log_cond;                             ///< used for state control between log flush / log compaction
  std::atomic<bool> log_is_compacting{false};                    ///< signals that bluefs log is already ongoing compaction
  std::atomic<bool> log_forbidden_to_expand{false};              ///< used to signal that async compaction is in state
                                                                 ///  that prohibits expansion of bluefs log
  /*
   * There are up to 3 block devices:
   *
   *  BDEV_DB   db/      - the primary db device
   *  BDEV_WAL  db.wal/  - a small, fast device, specifically for the WAL
   *  BDEV_SLOW db.slow/ - a big, slow device, to spill over to as BDEV_DB fills
   */
  std::vector<BlockDevice*> bdev;                  ///< block devices we can use
  std::vector<IOContext*> ioc;                     ///< IOContexts for bdevs
  std::vector<Allocator*> alloc;                   ///< allocators for bdevs
  std::vector<uint64_t> alloc_size;                ///< alloc size for each device
  std::vector<bluefs_locked_extents_t> locked_alloc;  ///< candidate extents
                                                      ///< at both dev's head and tail
                                                      ///< locked for allocations,
                                                      ///< no alloc/release reqs matching
                                                      ///< these space to be issued to allocator.


  //std::vector<interval_set<uint64_t>> block_unused_too_granular;

  BlockDevice::aio_callback_t discard_cb[3]; //discard callbacks for each dev

  std::unique_ptr<BlueFSVolumeSelector> vselector;
  // Serializes fast-device allocations with the DB admission check.
  std::mutex fast_allocation_lock;

  bluefs_shared_alloc_context_t* shared_alloc = nullptr;
  unsigned shared_alloc_id = unsigned(-1);
  inline bool is_shared_alloc(unsigned id) const {
    return id == shared_alloc_id;
  }
  std::atomic<int64_t> cooldown_deadline = 0;

  class SocketHook;
  SocketHook* asok_hook = nullptr;
  // used to trigger zeros into read (debug / verify)
  std::atomic<uint64_t> inject_read_zeros{0};

  void _init_logger();
  void _shutdown_logger();
  void _update_logger_stats();

  void _init_alloc();
  void _stop_alloc();

  ///< pad ceph::buffer::list to max(block size, pad_size) w/ zeros
  void _pad_bl(ceph::buffer::list& bl, uint64_t pad_size = 0);

  uint64_t _get_used(unsigned id) const;
  uint64_t _get_block_device_size(unsigned id) const;
  uint64_t _get_minimal_reserved(unsigned id) const;

  FileRef _get_file(uint64_t ino);
  void _drop_link_DF(FileRef f);

  unsigned _get_slow_device_id() {
    return bdev[BDEV_SLOW] ? BDEV_SLOW : BDEV_DB;
  }
  const char* get_device_name(unsigned id);

  typedef std::function<void(const bluefs_extent_t)> update_fn_t;
  void _update_allocate_stats(uint8_t id, const ceph::timespan& d);
  int _allocate(uint8_t bdev, uint64_t len,
                uint64_t alloc_unit,
		bluefs_fnode_t* node,
                update_fn_t cb = nullptr,
                size_t alloc_attempts = 0,
                bool permit_dev_fallback = true,
                void* file_hint = nullptr);

  /* signal replay log to include h->file in nearest log flush */
  int _signal_dirty_to_log_D(FileWriter *h);
  int _flush_range_F(FileWriter *h, uint64_t end); // flush up to offset 'end'
  uint64_t _flush_data(FileWriter *h, uint64_t end, bool buffered);
  int _flush_F(FileWriter *h, bool force, bool *flushed = nullptr);
  int _flush_envelope_F(FileWriter *h);
  // Truncates file to 'offset', which must be expressed in on-disk units
  // (that is, envelopes included for envelope mode files) and must not be
  // larger than the amount of data already flushed. Releases the allocations
  // that fall past the new end of file.
  int _truncate_LDF(FileWriter *h, uint64_t offset);
  int _fsync(FileWriter *h, bool force_dirty);
  uint64_t _flush_special(FileWriter *h);

#ifdef HAVE_LIBAIO
  void _claim_completed_aios(FileWriter *h, std::list<aio_t> *ls);
  void _wait_for_aio(FileWriter *h);  // safe to call without a lock
#endif

  uint64_t _need_extend_log();
  void _extend_log(uint64_t seq, uint64_t amount);
  void _log_advance_seq_live();
  void _consume_dirty(uint64_t seq);
  void _clear_dirty_set_stable_D(uint64_t seq_stable);
  void _release_pending_allocations(std::vector<interval_set<uint64_t>>& to_release);

  void _flush_and_sync_log_core(uint64_t seq);
  int _flush_and_sync_log_jump_D(uint64_t jump_to);
  int _flush_and_sync_log_LD(uint64_t want_seq = 0);

  uint64_t _estimate_transaction_size(bluefs_transaction_t* t);
  uint64_t _make_initial_transaction(uint64_t start_seq,
                                     bluefs_fnode_t& fnode,
                                     uint64_t expected_final_size,
                                     bufferlist* out);
  uint64_t _estimate_log_size_N();
  bool _should_start_compact_log_L_N();

  enum {
    REMOVE_DB = 1,
    REMOVE_WAL = 2,
    RENAME_SLOW2DB = 4,
    RENAME_DB2SLOW = 8,
  };
  void _compact_log_dump_metadata_NF(bluefs_transaction_t *t,
				     int flags,
				     uint64_t capture_before_seq);

  void _compact_log_sync_LNF_LD();
  void _compact_log_async_LD_LNF_D();

  void _rewrite_log_and_layout_sync_LNF_LD(bool permit_dev_fallback,
				    int super_dev,
				    int log_dev,
				    int new_log_dev,
				    int flags,
				    std::optional<bluefs_layout_t> layout);

  //void _aio_finish(void *priv);

  void _flush_bdev(FileWriter *h, bool check_mutex_locked = true);
  void _flush_bdev();  // this is safe to call without a lock
  void _flush_bdev(std::array<bool, MAX_BDEV>& dirty_bdevs);  // this is safe to call without a lock

  int64_t _read_envmode(
    FileReader *h,   ///< [in] read from here
    uint64_t offset, ///< [in] offset
    size_t len,      ///< [in] this many bytes
    ceph::buffer::list *outbl,   ///< [out] optional: reference the result here
    char *out);      ///< [out] optional: or copy it here
  void _envmode_index_file(
    FileRef file);
  int _envmode_seek_to(
    FileReader *h,         ///< [in] wal-file to read
    uint64_t off,          ///< [in] offset in wal datastream
    File::envelope_t* fl);///< [out] set wal envelope params
  bool _read_envelope(
    FileReader *h,         ///< [in] wal-file to read
    uint64_t file_ofs,     ///< [in] offset to expect envelope
    uint64_t env_ofs,      ///< [in] respective offset in wal datastream
    File::envelope_t* fl);///< [out] set wal envelope params
  int64_t _read(
    FileReader *h,   ///< [in] read from here
    uint64_t offset, ///< [in] offset
    size_t len,      ///< [in] this many bytes
    ceph::buffer::list *outbl,   ///< [out] optional: reference the result here
    char *out);      ///< [out] optional: or copy it here
  int64_t _read_random(
    FileReader *h,   ///< [in] read from here
    uint64_t offset, ///< [in] offset
    uint64_t len,    ///< [in] this many bytes
    char *out);      ///< [out] optional: or copy it here

  int _open_super();
  int _write_super(int dev);
  int _check_allocations(const bluefs_fnode_t& fnode,
    boost::dynamic_bitset<uint64_t>* used_blocks,
    bool is_alloc, //true when allocating, false when deallocating
    const char* op_name);
  int _verify_alloc_granularity(
    __u8 id, uint64_t offset, uint64_t length,
    uint64_t alloc_unit,
    const char *op);
  int _replay(bool noop, bool to_stdout = false); ///< replay journal

  FileWriter *_create_writer(FileRef f);
  void _drain_writer(FileWriter *h);
  void _close_writer(FileWriter *h);

  // always put the super in the second 4k block.  FIXME should this be
  // block size independent?
  unsigned get_super_offset() {
    return 4096;
  }
  unsigned get_super_length() {
    return 4096;
  }
  void _maybe_check_vselector_LNF() {
    if (cct->_conf->bluefs_check_volume_selector_often) {
      _check_vselector_LNF();
    }
  }

public:
  BlueFS(CephContext* cct);
  ~BlueFS();

  // the super is always stored on bdev 0
  int mkfs(uuid_d osd_uuid, const bluefs_layout_t& layout);
  int mount();
  int maybe_verify_layout(const bluefs_layout_t& layout) const;
  void umount(bool avoid_compact = false);
  int prepare_new_device(int id, const bluefs_layout_t& layout);
  
  int log_dump();
  int super_dump();

  void collect_metadata(std::map<std::string,std::string> *pm, unsigned skip_bdev_id);
  void get_devices(std::set<std::string> *ls);
  uint64_t get_alloc_size(int id) {
    return alloc_size[id];
  }
  int fsck();

  int migrate_spillover_file(FileRef file_ref);
  int device_migrate_to_new(
    CephContext *cct,
    const std::set<int>& devs_source,
    int dev_target,
    const bluefs_layout_t& layout);
  int device_migrate_to_existing(
    CephContext *cct,
    const std::set<int>& devs_source,
    int dev_target,
    const bluefs_layout_t& layout);
  int revert_wal_to_plain();

  uint64_t get_used();
  int64_t get_used_non_bluefs();
  uint64_t get_block_device_size(unsigned id);
  uint64_t get_free(unsigned id);
  uint64_t get_used(unsigned id);
  uint64_t get_full_reserved(unsigned id);
  void dump_perf_counters(ceph::Formatter *f);

  void dump_block_extents(std::ostream& out);

  /// get current extents that we own for given block device
  void foreach_block_extents(
    unsigned id,
    std::function<void(uint64_t, uint32_t)> cb);

  int open_for_write(
    std::string_view dir,
    std::string_view file,
    FileWriter **h,
    bool overwrite);

  int open_for_read(
    std::string_view dir,
    std::string_view file,
    FileReader **h,
    bool random = false);


  void close_writer(FileWriter *h);

  int rename(std::string_view old_dir, std::string_view old_file,
	     std::string_view new_dir, std::string_view new_file);

  int readdir(std::string_view dirname, std::vector<std::string> *ls);

  int unlink(std::string_view dirname, std::string_view filename);
  int mkdir(std::string_view dirname);
  int rmdir(std::string_view dirname);

  bool wal_is_rotational();
  bool db_is_rotational();

  bool dir_exists(std::string_view dirname);
  int stat(std::string_view dirname, std::string_view filename,
	   uint64_t *size, utime_t *mtime);

  int lock_file(std::string_view dirname, std::string_view filename, FileLock **p);
  int unlock_file(FileLock *l);

  void compact_log();

  /// sync any uncommitted state to disk
  void sync_metadata(bool avoid_compact);

  void set_volume_selector(BlueFSVolumeSelector* s) {
    vselector.reset(s);
  }
  void dump_volume_selector(std::ostream& sout) {
    ceph_assert(vselector);
    vselector->dump(sout);
  }
  void reset_volume_selector(std::ostream& sout) {
    ceph_assert(vselector);
    vselector->reset_history(sout);
  }
  void update_volume_selector_from_config() {
    ceph_assert(vselector);
    vselector->update_from_config(cct);
  }
  void get_vselector_paths(const std::string& base,
                           BlueFSVolumeSelector::paths& res) const {
    ceph_assert(vselector);
    return vselector->get_paths(base, res);
  }

  int add_block_device(unsigned bdev, const std::string& path, bool trim,
                       bluefs_shared_alloc_context_t* _shared_alloc = nullptr);
  bool bdev_support_label(unsigned id);
  BlockDevice* get_block_device(unsigned bdev) const;

  void expand_device(unsigned devid, uint64_t new_size, uint64_t old_size);

  // handler for discard event
  void handle_discard(unsigned dev, interval_set<uint64_t>& to_release);

  void flush(FileWriter *h, bool force = false);

  void append_try_flush(FileWriter *h, const char* buf, size_t len);
  void flush_range(FileWriter *h, uint64_t offset, uint64_t length);
  int fsync(FileWriter *h);
  int64_t read(FileReader *h, uint64_t offset, size_t len,
	   ceph::buffer::list *outbl, char *out) {
    std::shared_lock l(h->file->extent_migration_lock, std::defer_lock);
    if (bdev[BDEV_SLOW]) {
      l.lock();
    }
    if (h->file->envelope_mode()) {
      return _read_envmode(h, offset, len, outbl, out);
    }
    return _read(h, offset, len, outbl, out);
  }
  int64_t read_random(FileReader *h, uint64_t offset, size_t len,
		  char *out) {
    std::shared_lock l(h->file->extent_migration_lock, std::defer_lock);
    if (bdev[BDEV_SLOW]) {
      l.lock();
    }
    return _read_random(h, offset, len, out);
  }
  void invalidate_cache(FileRef f, uint64_t offset, uint64_t len);
  int preallocate(FileRef f, uint64_t offset, uint64_t len);
  int truncate(FileWriter *h, uint64_t offset);
  // Releases the space that preallocate() has reserved for the file but that
  // has not been written to. To be called when the file is done growing.
  int truncate_unused(FileWriter *h);

  uint64_t probe_alloc_avail(int dev, uint64_t alloc_size);

  /// test purpose methods
  const PerfCounters* get_perf_counters() const {
    return logger;
  }
  uint64_t debug_get_dirty_seq(FileWriter *h);
  bool debug_get_is_dev_dirty(FileWriter *h, uint8_t dev);
  debug_point_t<std::function<void(uint32_t)>> tracepoint_async_compact;
  debug_point_t<std::function<void()>> tracepoint_migration_copy_done;
  void trim_free_space(const std::string& type, std::ostream& outss);
  debug_point_t<std::function<void()>> unittest_inject_delay;

private:
  // Wrappers for BlockDevice::read(...) and BlockDevice::read_random(...)
  // They are used for checking if read values are all 0, and reread if so.
  int _read_and_check(uint8_t ndev, uint64_t off, uint64_t len,
	   ceph::buffer::list *pbl, IOContext *ioc, bool buffered);
  int _read_random_and_check(uint8_t ndev, uint64_t off, uint64_t len, char *buf, bool buffered);

  int _bdev_read(uint8_t ndev, uint64_t off, uint64_t len,
    ceph::buffer::list* pbl, IOContext* ioc, bool buffered);
  int _bdev_read_random(uint8_t ndev, uint64_t off, uint64_t len, char* buf, bool buffered);

  /// test and compact log, if necessary
  void _maybe_compact_log_LNF_NF_LD_D();
  int _do_replay_recovery_read(FileReader *log,
			       size_t log_pos,
			       size_t read_offset,
			       size_t read_len,
			       bufferlist* bl);
  void _check_vselector_LNF();
  int revert_wal_to_plain(
    const std::string& dir,
    const std::string& name
  );

  enum class SpillOverCleanerAction {
    CONTINUE,
    SLEEP,
    DONE
  };

  struct SpilloverCleanerLogic {
    virtual ~SpilloverCleanerLogic() = default;
    const char* const name;
    explicit SpilloverCleanerLogic(const char* n) : name(n) {}
    virtual SpillOverCleanerAction advance(
      BlueFS* fs
    ) = 0;
    virtual void dump_history(Formatter* f) = 0;
    virtual void dump_plan(Formatter* f) = 0;
  };

  struct SpilloverCleanerThread : public Thread {
  public:
    explicit SpilloverCleanerThread(BlueFS* fs)
      : bluefs(fs) {}
    void* entry() override;
    void init() {
      std::lock_guard l(lock);
      if (created) {
        return;
      }
      stop = false;
      logic = std::make_shared<RebalanceToDB>();
      create("bluefs_splctr");
      created = true;
    }
    void shutdown() {
      {
        std::unique_lock l(lock);
        if (!created) {
          return;
        }
        while (!start) {
          cond.wait(l);
        }
        stop = true;
        cond.notify_all();
      }
      join();
    }

    void update_logic(std::shared_ptr<SpilloverCleanerLogic> logic_)
    {
      std::lock_guard l(lock);
      logic = std::move(logic_);
      cond.notify_all();
    }
    void dump(Formatter* f) {
      std::lock_guard l(lock);
      if (logic) {
        logic->dump_history(f);
        logic->dump_plan(f);
      }
    }
  private:
    BlueFS* bluefs;
    ceph::mutex lock = ceph::make_mutex("SpilloverCleanerThread::lock");
    ceph::condition_variable cond;

    bool stop = false;
    bool start = false;
    bool created = false;

    std::shared_ptr<SpilloverCleanerLogic> logic;
  } spillover_cleaner_thread;

  struct RebalanceToDB : public SpilloverCleanerLogic {
    std::mutex stats_lock;
    std::vector<std::pair<std::string, FileRef>> pending;
    std::vector<std::pair<std::string, int>> skipped;
    utime_t last_scan_time;
    std::deque<std::string> history;
    static constexpr size_t max_history = 100;
    size_t idx = 0;
    bool migrated = false;
    RebalanceToDB()
      : SpilloverCleanerLogic("RebalanceToDB") {}
    SpillOverCleanerAction advance(
      BlueFS* fs
    ) override;
    void dump_history(Formatter* f) override;
    void dump_plan(Formatter* f) override;
    void append_entry(const std::string& path,
      uint64_t size,
      uint64_t migrated,
      int from_bdev,
      int to_bdev);
  };
public:
  void spillover_cleaner_start()
  {
    spillover_cleaner_thread.init();
  }
  void spillover_cleaner_stop()
  {
    spillover_cleaner_thread.shutdown();
  }
  void update_spillover_cleaner_from_config()
  {
    if(cct->_conf->bluefs_spillover_cleaner) {
      spillover_cleaner_start();
    } else {
      spillover_cleaner_stop();
    }
  }
  void dump_spillover_cleaner_stats(Formatter* f) {
    f->open_object_section("spillover_cleaner_stats");
    spillover_cleaner_thread.dump(f);
    f->close_section();
  }
};

class OriginalVolumeSelector : public BlueFSVolumeSelector {
  uint64_t wal_total;
  uint64_t db_total;
  uint64_t slow_total;

public:
  OriginalVolumeSelector(
    uint64_t _wal_total,
    uint64_t _db_total,
    uint64_t _slow_total)
    : wal_total(_wal_total), db_total(_db_total), slow_total(_slow_total) {}

  void update_from_config(CephContext* cct) override {}
  void* get_hint_for_log() const override;
  void* get_hint_by_dir(std::string_view dirname) const override;

  void add_usage(void* hint, const bluefs_extent_t& extent) override {
    // do nothing
    return;
  }
  void sub_usage(void* hint, const bluefs_extent_t& extent) override {
    // do nothing
    return;
  }
  void add_usage(void*, uint64_t, bool) override {
    // do nothing
    return;
  }
  void sub_usage(void*, uint64_t, bool) override {
    // do nothing
    return;
  }

  uint8_t select_prefer_bdev(void* hint) override;
  void get_paths(const std::string& base, paths& res) const override;
  void dump(std::ostream& sout) override;

  void reset_history(std::ostream& sout) override {
    // do nothing
    return;
  }

  void expand_device(uint8_t dev_id, uint64_t new_size) override {
    switch (dev_id) {
    case BlueFS::BDEV_WAL:
      wal_total = new_size;
      break;
    case BlueFS::BDEV_DB:
      db_total = new_size;
      break;
    case BlueFS::BDEV_SLOW:
      slow_total = new_size;
      break;
    default:
      break;
    }
  }
};

class FitToFastVolumeSelector : public OriginalVolumeSelector {
public:
  FitToFastVolumeSelector(
    uint64_t _wal_total,
    uint64_t _db_total,
    uint64_t _slow_total)
    : OriginalVolumeSelector(_wal_total, _db_total, _slow_total) {}

  void get_paths(const std::string& base, paths& res) const override;
};

class RocksDBBlueFSVolumeSelector : public BlueFSVolumeSelector
{
  template <class T, size_t MaxX, size_t MaxY>
  class matrix_2d {
    T values[MaxX][MaxY];
  public:
    matrix_2d() {
      clear();
    }
    T& at(size_t x, size_t y) {
      ceph_assert(x < MaxX);
      ceph_assert(y < MaxY);

      return values[x][y];
    }
    const T& at(size_t x, size_t y) const {
      ceph_assert(x < MaxX);
      ceph_assert(y < MaxY);

      return values[x][y];
    }
    size_t get_max_x() const {
      return MaxX;
    }
    size_t get_max_y() const {
      return MaxY;
    }
    void clear() {
      for (auto& row : values) {
        for (auto& value : row) {
          value = 0;
        }
      }
    }
  };

protected:
  enum {
    // use 0/nullptr as unset indication
    LEVEL_FIRST = 1,
    LEVEL_LOG = LEVEL_FIRST, // BlueFS log
    LEVEL_WAL,
    LEVEL_DB,
    LEVEL_SLOW,
    LEVEL_MAX
  };
  uint64_t get_wal_usage(unsigned dev) const {
    return per_level_per_dev_usage.at(dev, LEVEL_WAL - LEVEL_FIRST);
  }

private:
  // add +1 row for per-level actual (taken from file size) total
  // add +1 column for corresponding per-device totals
  typedef matrix_2d<std::atomic<uint64_t>, BlueFS::MAX_BDEV + 1, LEVEL_MAX - LEVEL_FIRST + 1> per_level_per_dev_usage_t;

  per_level_per_dev_usage_t per_level_per_dev_usage;
  // file count per level, add +1 to keep total file count
  std::atomic<uint64_t> per_level_files[LEVEL_MAX - LEVEL_FIRST + 1] = { 0 };

  // Note: maximum per-device totals below might be smaller than corresponding
  // perf counters by up to a single alloc unit (1M) due to superblock extent.
  // The later is not accounted here.
  per_level_per_dev_usage_t per_level_per_dev_max;

  uint64_t l_totals[LEVEL_MAX - LEVEL_FIRST];
  uint64_t db_avail4slow = 0;
  uint64_t level0_size = 0;
  uint64_t level_base = 0;
  uint64_t level_multiplier = 0;
  bool new_pol = false;
  size_t extra_level = 0;
  enum {
    OLD_POLICY,
    USE_SOME_EXTRA
  };

  static void update_max(std::atomic<uint64_t>& peak, uint64_t value) {
    uint64_t previous = peak;
    while (value > previous && !peak.compare_exchange_weak(previous, value)) {
    }
  }

public:
  RocksDBBlueFSVolumeSelector(
    uint64_t _wal_total,
    uint64_t _db_total,
    uint64_t _slow_total,
    uint64_t _level0_size,
    uint64_t _level_base,
    uint64_t _level_multiplier,
    bool _new_pol) {

    l_totals[LEVEL_LOG - LEVEL_FIRST] = 0; // not used at the moment
    l_totals[LEVEL_WAL - LEVEL_FIRST] = _wal_total;
    l_totals[LEVEL_DB - LEVEL_FIRST] = _db_total;
    l_totals[LEVEL_SLOW - LEVEL_FIRST] = _slow_total;

    level0_size = _level0_size;
    level_base = _level_base;
    level_multiplier = _level_multiplier;

    new_pol = _new_pol;
  }

  void update_from_config(CephContext* cct) override
  {
    if (!new_pol) {
      return;
    }

    db_avail4slow = 0;
    extra_level = 0;
    double reserved_factor =
      cct->_conf->bluestore_volume_selection_reserved_factor;
    uint64_t reserved = cct->_conf->bluestore_volume_selection_reserved;

    auto db_total = l_totals[LEVEL_DB - LEVEL_FIRST];
    // Calculating how much extra space is available at DB volume.
    // Depending on the presence of explicit reserved size specification it might be either
    // * DB volume size - reserved
    // or
    // * DB volume size - sum_max_level_size(0, L-1) - max_level_size(L) * reserved_factor
    if (!reserved) {
      uint64_t prev_levels = level0_size;
      uint64_t cur_level = level_base;
      extra_level = 1;
      do {
        uint64_t next_level = cur_level * level_multiplier;
        uint64_t next_threshold = prev_levels + cur_level + next_level;
        ++extra_level;
        if (db_total <= next_threshold) {
          uint64_t cur_threshold = prev_levels + cur_level * reserved_factor;
          db_avail4slow = cur_threshold < db_total ? db_total - cur_threshold : 0;
          break;
        }
        else {
          prev_levels += cur_level;
          cur_level = next_level;
        }
      } while (true);
    }
    else {
      db_avail4slow = reserved < db_total ? db_total - reserved : 0;
      extra_level = 0;
    }
  }

  // Returns a static value (based on disk layout and store's settings)
  // of the first RocksDB level which doesn't fully fit into "fast" volume.
  // So with the selector's help data belonging to this level could be 
  // [partially] allocated at that volume if get_*_extra() methods below
  // indicate non-zero values. 
  uint64_t get_extra_level() const {
    return extra_level;
  }
  // Returns a static value (based on disk layout and store's settings)
  // of the extra space at DB volume which
  // this volume selector permits for using by data from "slow" levels.
  // Takes both maximum historical observations and store's settings
  // into account
  uint64_t get_max_extra() const {
    return db_avail4slow;
  }
  // Calculates the effective amount of extra space at "fast" volume which
  // this volume selector permits for using by data from "slow" levels.
  // Takes both the maximum historical observations and the value from 
  // get_max_extra() into account to get the final result.
  uint64_t get_effective_extra() const;
  void* get_hint_for_log() const override {
    return  reinterpret_cast<void*>(LEVEL_LOG);
  }
  void* get_hint_by_dir(std::string_view dirname) const override;

  // intended primarily for UT
  uint64_t get_max_db_total() const {
    return per_level_per_dev_max.at(BlueFS::BDEV_DB, per_level_per_dev_usage.get_max_y() - 1);
  }

  void add_usage(void* hint, const bluefs_extent_t& extent) override {
    if (hint == nullptr)
      return;
    size_t pos = (size_t)hint - LEVEL_FIRST;
    auto& cur = per_level_per_dev_usage.at(extent.bdev, pos);
    auto& max = per_level_per_dev_max.at(extent.bdev, pos);
    uint64_t v = cur.fetch_add(extent.length) + extent.length;
    update_max(max, v);
    {
      //update per-device totals
      auto& cur = per_level_per_dev_usage.at(extent.bdev, LEVEL_MAX - LEVEL_FIRST);
      auto& max = per_level_per_dev_max.at(extent.bdev, LEVEL_MAX - LEVEL_FIRST);
      uint64_t v = cur.fetch_add(extent.length) + extent.length;
      update_max(max, v);
    }
  }
  void sub_usage(void* hint, const bluefs_extent_t& extent) override {
    if (hint == nullptr)
      return;
    size_t pos = (size_t)hint - LEVEL_FIRST;
    auto& cur = per_level_per_dev_usage.at(extent.bdev, pos);
    ceph_assert(cur >= extent.length);
    cur -= extent.length;

    //update per-device totals
    auto& cur2 = per_level_per_dev_usage.at(extent.bdev, LEVEL_MAX - LEVEL_FIRST);
    ceph_assert(cur2 >= extent.length);
    cur2 -= extent.length;
  }
  void add_usage(void* hint, uint64_t size_more, bool upd_files) override {
    if (hint == nullptr)
      return;
    size_t pos = (size_t)hint - LEVEL_FIRST;
    //update per-level actual totals
    auto& cur = per_level_per_dev_usage.at(BlueFS::MAX_BDEV, pos);
    auto& max = per_level_per_dev_max.at(BlueFS::MAX_BDEV, pos);
    uint64_t v = cur.fetch_add(size_more) + size_more;
    update_max(max, v);
    if (upd_files) {
      ++per_level_files[pos];
      ++per_level_files[LEVEL_MAX - LEVEL_FIRST];
    }
  }
  void sub_usage(void* hint, uint64_t size_less, bool upd_files) override {
    if (hint == nullptr)
      return;
    size_t pos = (size_t)hint - LEVEL_FIRST;
    //update per-level actual totals
    auto& cur = per_level_per_dev_usage.at(BlueFS::MAX_BDEV, pos);
    ceph_assert(cur >= size_less);
    cur -= size_less;
    if (upd_files) {
      ceph_assert(per_level_files[pos] > 0);
      --per_level_files[pos];
      ceph_assert(per_level_files[LEVEL_MAX - LEVEL_FIRST] > 0);
      --per_level_files[LEVEL_MAX - LEVEL_FIRST];
    }
  }

  uint8_t select_prefer_bdev(void* h) override;
  void get_paths(
    const std::string& base,
    BlueFSVolumeSelector::paths& res) const override;

  void reset_history(std::ostream& sout) override;
  void dump(std::ostream& sout) override;
  BlueFSVolumeSelector* clone_empty() const override;
  bool compare(BlueFSVolumeSelector* other) override;

  void expand_device(uint8_t dev_id, uint64_t new_size) override {
    switch (dev_id) {
    case BlueFS::BDEV_WAL:
      l_totals[LEVEL_WAL - LEVEL_FIRST] = new_size;
      break;
    case BlueFS::BDEV_DB:
      l_totals[LEVEL_DB - LEVEL_FIRST] = new_size;
      break;
    case BlueFS::BDEV_SLOW:
      l_totals[LEVEL_SLOW - LEVEL_FIRST] = new_size;
      break;
    default:
      break;
    }
  }
};

class AdaptiveVolumeSelector : public RocksDBBlueFSVolumeSelector {
  const uint64_t min_wal_reserve;
  const bool dedicated_db;
  mutable std::mutex wal_usage_lock;
  uint64_t wal_allocated = 0;
  uint64_t wal_peak = 0;
  uint64_t wal_off_device_peak = 0;

public:
  AdaptiveVolumeSelector(uint64_t wal_total, uint64_t db_total,
                         uint64_t slow_total, uint64_t min_wal_reserve)
    : RocksDBBlueFSVolumeSelector(wal_total, db_total, slow_total,
                                 0, 0, 0, false),
      min_wal_reserve(min_wal_reserve),
      dedicated_db(slow_total != 0) {}

  void* get_hint_for_file(std::string_view dirname,
                          std::string_view filename) const override;
  uint8_t select_prefer_bdev(void* hint) override;
  bool reserves_db_space() const override { return dedicated_db; }
  uint64_t get_db_reserve(void* hint, uint64_t wal_free) const override;
  using RocksDBBlueFSVolumeSelector::add_usage;
  using RocksDBBlueFSVolumeSelector::sub_usage;
  void add_usage(void* hint, const bluefs_extent_t& extent) override;
  void sub_usage(void* hint, const bluefs_extent_t& extent) override;
  void dump(std::ostream& sout) override;
  void reset_history(std::ostream& sout) override;
  BlueFSVolumeSelector* clone_empty() const override;
};

/**
 * Directional graph of locks.
 * Vertices - Locks. Edges (directed) - locking progression.
 * Edge A->B exist if last taken lock was A and next taken lock is B.
 * 
 * Row represents last lock taken.
 * Column represents next lock taken.
 *
 *     >        | W | L | N | D | F
 * -------------|---|---|---|---|---
 * FileWriter W |   | > | > | > | >
 * log        L |       | > | > | >
 * nodes      N |           | > | >
 * dirty      D |           |   | >
 * File       F |
 * 
 * Extent migration takes its reader lock before L, N, D and F. Fast-device
 * allocation takes fast_allocation_lock inside L or F and, if it needs to
 * inspect or publish WAL usage, takes wal_usage_lock last.
 *
 * Claim: Deadlock is possible IFF graph contains cycles.
 */
#endif
