// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "pg_backend.h"

#include <charconv>
#include <limits>
#include <optional>
#include <fmt/format.h>
#include <fmt/ostream.h>
#include "include/err.h" // for MAX_ERRNO
#include "include/utime_fmt.h"
#include <seastar/core/print.hh>

#include "messages/MOSDOp.h"
#include "os/Transaction.h"
#include "common/Checksummer.h"
#include "common/Clock.h"
#include "erasure-code/ErasureCodeInterface.h"
#include "erasure-code/ErasureCodePlugin.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/errorator-utils.h"
#include "crimson/common/tmap_helpers.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/pg.h"
#include "replicated_backend.h"
#include "replicated_recovery_backend.h"
#include "ec_backend.h"
#include "exceptions.h"
#include "osd/object_state_fmt.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

using std::runtime_error;
using std::string;
using std::string_view;
using crimson::common::local_conf;

namespace crimson::osd {

std::unique_ptr<PGBackend>
PGBackend::create(pg_t pgid,
		  const pg_shard_t whoami,
		  const pg_pool_t& pool,
		  crimson::osd::PG& pg,
		  crimson::os::CollectionRef coll,
		  crimson::osd::ShardServices& shard_services,
		  const ec_profile_t& ec_profile,
		  DoutPrefixProvider &dpp,
		  ECListener &eclistener)
{
  switch (pool.type) {
  case pg_pool_t::TYPE_REPLICATED:
    return std::make_unique<ReplicatedBackend>(pgid, whoami, pg,
					       coll, shard_services,
					       dpp);
  case pg_pool_t::TYPE_ERASURE:
    return std::make_unique<ECBackend>(whoami, pg, coll, shard_services, pg.get_store_index(),
                                       std::move(ec_profile),
                                       pool.stripe_width,
				       pool.fast_read,
				       pool.allows_ecoverwrites(),
				       dpp,
				       eclistener);
  default:
    throw runtime_error(seastar::format("unsupported pool type '{}'",
                                        pool.type));
  }
}

namespace {

// The replicated rules: an object is recoverable if any shard has it and
// readable if this OSD has it.
class RecoverablePredicate : public IsPGRecoverablePredicate {
public:
  bool operator()(const std::set<pg_shard_t> &have) const override {
    return !have.empty();
  }
};

class ReadablePredicate : public IsPGReadablePredicate {
  pg_shard_t whoami;
public:
  explicit ReadablePredicate(pg_shard_t whoami) : whoami(whoami) {}
  bool operator()(const std::set<pg_shard_t> &have) const override {
    return have.count(whoami);
  }
};

}

IsPGRecoverablePredicate *PGBackend::get_is_recoverable_predicate() const
{
  return new RecoverablePredicate();
}

IsPGReadablePredicate *PGBackend::get_is_readable_predicate() const
{
  return new ReadablePredicate(whoami);
}

PGBackend::PGBackend(pg_shard_t whoami,
                     CollectionRef coll,
                     crimson::osd::ShardServices &shard_services,
                     store_index_t store_index,
		     DoutPrefixProvider &dpp)
  : whoami{whoami},
    coll{coll},
    shard_services{shard_services},
    dpp{dpp},
    store{shard_services.get_store(store_index)}
{
}

tl::expected<PGBackend::loaded_object_md_t::ref, std::error_code>
PGBackend::decode_metadata2(
  const hobject_t& oid,
  crimson::os::FuturizedStore::Shard::attrs_t attrs)
{
  // An error that all who load an object handle. An exception would end the
  // request of a client without a reply, and leave the obc half loaded.
  auto corrupted = [] {
    return tl::unexpected(
      ErrorHelper<load_metadata_ertr>::to_error(
        crimson::ct_error::object_corrupted::make()));
  };
  loaded_object_md_t::ref ret(new loaded_object_md_t());
  if (auto oiiter = attrs.find(OI_ATTR); oiiter != attrs.end()) {
    // keep the encoded OI in attr_cache too
    bufferlist bl = oiiter->second;
    try {
      ret->os = ObjectState(object_info_t(bl), true);
      if (ret->os.oi.soid != oid) {
        logger().error(
          "load_metadata: the object info of {} is that of {}",
          oid, ret->os.oi.soid);
        return corrupted();
      }
    } catch (const buffer::error& e) {
      logger().error(
        "load_metadata: unable to decode the object info of {}: {}",
        oid, e.what());
      return corrupted();
    }
  } else {
    // Whatever creates an object sets this in the same transaction. Only temp
    // objects can be without, and those are not loaded. Do not say that the
    // object does not exist: a client could then create it, on top of the old
    // data.
    logger().error(
      "load_metadata: object {} present but missing object info",
      oid);
    return corrupted();
  }

  if (oid.is_head()) {
    // Returning object_corrupted when the object exsits and the
    // Snapset is either not found or empty.
    bool object_corrupted = true;
    if (auto ssiter = attrs.find(SS_ATTR); ssiter != attrs.end()) {
      object_corrupted = false;
      bufferlist bl = ssiter->second;
      if (bl.length()) {
        ret->ssc = new crimson::osd::SnapSetContext(oid.get_snapdir());
        try {
          ret->ssc->snapset = SnapSet(bl);
          ret->ssc->exists = true;
          logger().debug(
            "load_metadata: object {} and snapset {} present",
             oid, ret->ssc->snapset);
        } catch (const buffer::error& e) {
          logger().error(
            "load_metadata: unable to decode the snapset of {}: {}",
            oid, e.what());
          return corrupted();
        }
      } else {
        object_corrupted = true;
      }
    }
    if (object_corrupted) {
      logger().error(
        "load_metadata: object {} present but missing snapset",
        oid);
      return corrupted();
    }
  }
  // A store that keeps the omap header with the xattrs gives it to us
  // here. Keep it apart from the xattrs: on replicated pools,
  // update_attr_cache() keeps it up to date.
  if (const auto header_attr = store.f_store.get_omap_header_attr_name();
      header_attr && !is_erasure()) {
    if (auto it = attrs.find(*header_attr); it != attrs.end()) {
      ret->omap_header = std::move(it->second);
      attrs.erase(it);
    } else {
      ret->omap_header.emplace();
    }
  }
  ret->attr_cache = std::move(attrs);
  return loaded_object_md_t::ref(std::move(ret));
}

PGBackend::load_metadata_iertr::future
  <PGBackend::loaded_object_md_t::ref>
PGBackend::load_metadata(const hobject_t& oid)
{
  return interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attrs>(
    store,
    coll,
    ghobject_t{oid, ghobject_t::NO_GEN, get_shard()}, 0)).safe_then_interruptible(
      [oid, this](auto &&attrs) -> load_metadata_iertr::future<PGBackend::loaded_object_md_t::ref> {
        if (auto maybe_decoded = decode_metadata2(oid, std::move(attrs));
            maybe_decoded.has_value()) {
          return load_metadata_ertr::make_ready_future<loaded_object_md_t::ref>(
            std::move(*maybe_decoded));
        } else {
          return ErrorHelper<load_metadata_ertr>\
	    ::from_error<PGBackend::loaded_object_md_t::ref>(maybe_decoded.error());
        }
      }
    ).handle_error_interruptible(
      crimson::ct_error::enoent::handle([oid] {
        logger().debug(
          "load_metadata: object {} doesn't exist, returning empty metadata",
          oid);
        return load_metadata_ertr::make_ready_future<loaded_object_md_t::ref>(
          new loaded_object_md_t{
            ObjectState(
              object_info_t(oid),
              false),
            oid.is_head() ? (new crimson::osd::SnapSetContext(oid)) : nullptr
          });
      }),
      load_metadata_iertr::pass_further{}
    );
}

// If the request may have changed oi already, the caller has to give what is
// stored: data is from there.
static inline bool _read_verify_data(
  const object_info_t& oi,
  const ceph::bufferlist& data,
  std::optional<PGBackend::stored_object_t> stored = std::nullopt)
{
  if (!stored) {
    stored.emplace(oi);
  }
  if (stored->data_digest && stored->size == data.length()) {
    // whole object?  can we verify the checksum?
    if (auto crc = data.crc32c(-1); crc != *stored->data_digest) {
      logger().error("full-object read crc {} != expected {} on {}",
                     crc, *stored->data_digest, oi.soid);
      // todo: mark soid missing, perform recovery, and retry
      return false;
    }
  }
  return true;
}

PGBackend::read_ierrorator::future<>
PGBackend::read(const ObjectState& os, stored_object_t stored, OSDOp& osd_op,
                object_stat_sum_t& delta_stats)
{
  const auto& oi = os.oi;
  const ceph_osd_op& op = osd_op.op;
  const uint64_t offset = op.extent.offset;
  uint64_t length = op.extent.length;
  logger().trace("read: {} {}~{}", oi.soid, offset, length);

  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  // are we beyond truncate_size?
  size_t size = oi.size;
  if ((op.extent.truncate_seq > oi.truncate_seq) &&
      (op.extent.truncate_size < offset + length) &&
      (op.extent.truncate_size < size)) {
    size = op.extent.truncate_size;
  }
  if (!length) {
    // read the whole object if length is 0
    length = size;
  }
  if (offset >= size) {
    // read size was trimmed to zero and it is expected to do nothing,
    return read_errorator::now();
  } else if (offset + length > size) {
    length = size - op.extent.offset;
    if (!length) {
      // this is the second trimmed_read case
      return read_errorator::now();
    }
  }
  return _read(oi.soid, stored.size, offset, length, op.flags).safe_then_interruptible_tuple(
    [&delta_stats, &oi, &osd_op, stored](auto&& bl) -> read_errorator::future<> {
    if (!_read_verify_data(oi, bl, stored)) {
      // crc mismatches
      return crimson::ct_error::object_corrupted::make();
    }
    logger().debug("read: data length: {}", bl.length());
    osd_op.op.extent.length = bl.length();
    osd_op.rval = 0;
    delta_stats.num_rd++;
    delta_stats.num_rd_kb += shift_round_up(bl.length(), 10);
    osd_op.outdata = std::move(bl);
    return read_errorator::now();
  }, crimson::ct_error::input_output_error::handle([] {
    return read_errorator::future<>{crimson::ct_error::object_corrupted::make()};
  }),
  read_errorator::pass_further{});
}

PGBackend::read_ierrorator::future<>
PGBackend::sparse_read(const ObjectState& os, stored_object_t stored, OSDOp& osd_op,
                object_stat_sum_t& delta_stats)
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }

  const auto& op = osd_op.op;
  /* clients (particularly cephfs) may send truncate operations out of order
   * w.r.t. reads.  op.extent.truncate_seq and op.extent.truncate_size allow
   * the OSD to determine whether the client submitted read needs to be
   * adjusted to compensate for a truncate the OSD hasn't seen yet.
   */
  uint64_t adjusted_size = os.oi.size;
  const uint64_t offset = op.extent.offset;
  uint64_t adjusted_length = op.extent.length;
  if ((os.oi.truncate_seq < op.extent.truncate_seq) &&
       (op.extent.offset + op.extent.length > op.extent.truncate_size) &&
       (adjusted_size > op.extent.truncate_size)) {
    adjusted_size = op.extent.truncate_size;
  }
  if (offset > adjusted_size) {
    adjusted_length = 0;
  } else if (offset + adjusted_length > adjusted_size) {
    adjusted_length = adjusted_size - offset;
  }
  logger().trace("sparse_read: {} {}~{}",
                 os.oi.soid, (uint64_t)op.extent.offset, (uint64_t)op.extent.length);

  if (!adjusted_length) {
    // To the store, a length of 0 means up to the end of the object.
    std::map<uint64_t, uint64_t> extents;
    ceph::encode(extents, osd_op.outdata);
    ceph::encode(ceph::bufferlist{}, osd_op.outdata);
    osd_op.op.extent.length = 0;
    return read_errorator::now();
  }

  if (is_erasure()) {
    // TODO: implement sparse read properly for EC pools with direct reads.
    return _read(os.oi.soid, stored.size, offset, adjusted_length, op.flags
    ).safe_then_interruptible_tuple(
      [&delta_stats, &os, &osd_op, offset, stored](auto&& bl) -> read_errorator::future<> {
      if (!_read_verify_data(os.oi, bl, stored)) {
        // crc mismatches
        return crimson::ct_error::object_corrupted::make();
      }
      osd_op.op.extent.length = bl.length();
      std::map<uint64_t, uint64_t> extents = {{offset, bl.length()}};
      ceph::encode(extents, osd_op.outdata);
      encode_destructively(bl, osd_op.outdata);
      logger().trace("sparse_read got {} bytes from object {}",
                     (uint64_t)osd_op.op.extent.length, os.oi.soid);
      delta_stats.num_rd++;
      delta_stats.num_rd_kb += shift_round_up(osd_op.op.extent.length, 10);
      return read_errorator::make_ready_future<>();
    }, crimson::ct_error::input_output_error::handle([] {
      return read_errorator::future<>{crimson::ct_error::object_corrupted::make()};
    }),
    read_errorator::pass_further{});
  }

  return interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::fiemap>(
    store, coll, ghobject_t{os.oi.soid},
    static_cast<uint64_t>(offset),
    static_cast<uint64_t>(adjusted_length),static_cast<uint32_t>(0))).safe_then_interruptible(
    [&delta_stats, &os, &osd_op, stored, this](auto&& m) {
    return seastar::do_with(interval_set<uint64_t>{std::move(m)},
			    [&delta_stats, &os, &osd_op, stored, this](auto&& extents) {
      return interruptor::make_interruptible(
        crimson::os::with_store<&crimson::os::FuturizedStore::Shard::readv>(
          store, coll, ghobject_t{os.oi.soid},
          std::ref(extents), osd_op.op.flags)).safe_then_interruptible_tuple(
        [&delta_stats, &os, &osd_op, &extents, stored](auto&& bl) -> read_errorator::future<> {
        if (_read_verify_data(os.oi, bl, stored)) {
          osd_op.op.extent.length = bl.length();
          // re-encode since it might be modified
          ceph::encode(extents, osd_op.outdata);
          encode_destructively(bl, osd_op.outdata);
          logger().trace("sparse_read got {} bytes from object {}",
                         (uint64_t)osd_op.op.extent.length, os.oi.soid);
         delta_stats.num_rd++;
         delta_stats.num_rd_kb += shift_round_up(osd_op.op.extent.length, 10);
          return read_errorator::make_ready_future<>();
        } else {
          // crc mismatches
          return crimson::ct_error::object_corrupted::make();
        }
      }, crimson::ct_error::input_output_error::handle([] {
        return read_errorator::future<>{crimson::ct_error::object_corrupted::make()};
      }),
      read_errorator::pass_further{});
    });
  });
}

namespace {

  template<class CSum>
  PGBackend::checksum_errorator::future<>
  do_checksum(ceph::bufferlist& init_value_bl,
	      size_t chunk_size,
	      const ceph::bufferlist& buf,
	      ceph::bufferlist& result)
  {
    typename CSum::init_value_t init_value;
    auto init_value_p = init_value_bl.cbegin();
    try {
      decode(init_value, init_value_p);
    } catch (const ceph::buffer::end_of_buffer&) {
      logger().warn("{}: init value not provided", __func__);
      return crimson::ct_error::invarg::make();
    }
    const uint32_t chunk_count = buf.length() / chunk_size;
    ceph::bufferptr csum_data{
      ceph::buffer::create(sizeof(typename CSum::value_t) * chunk_count)};
    Checksummer::calculate<CSum>(
      init_value, chunk_size, 0, buf.length(), buf, &csum_data);
    encode(chunk_count, result);
    result.append(std::move(csum_data));
    return PGBackend::checksum_errorator::now();
  }
}

PGBackend::checksum_ierrorator::future<>
PGBackend::checksum(const ObjectState& os, stored_object_t stored, OSDOp& osd_op)
{
  // sanity tests and normalize the argments
  auto& checksum = osd_op.op.checksum;
  if (checksum.chunk_size > 0) {
    if (checksum.length == 0) {
      logger().warn("{}: length required when chunk size provided", __func__);
      return crimson::ct_error::invarg::make();
    }
    if (checksum.length % checksum.chunk_size != 0) {
      logger().warn("{}: length not aligned to chunk size", __func__);
      return crimson::ct_error::invarg::make();
    }
  }
  if (checksum.offset == 0 && checksum.length == 0) {
    // zeroed offset+length implies checksum whole object
    checksum.length = os.oi.size;
  } else if (checksum.offset >= os.oi.size) {
    // read size was trimmed to zero, do nothing,
    // see PGBackend::read()
    return checksum_errorator::now();
  } else if (checksum.length > os.oi.size - checksum.offset) {
    // the part of the range that is in the object, as for a read
    checksum.length = os.oi.size - checksum.offset;
    if (checksum.chunk_size > 0 &&
        checksum.length % checksum.chunk_size != 0) {
      logger().warn("{}: trimmed length not aligned to chunk size", __func__);
      return crimson::ct_error::invarg::make();
    }
  }
  if (checksum.chunk_size == 0) {
    checksum.chunk_size = checksum.length;
  }
  if (checksum.length == 0) {
    uint32_t count = 0;
    encode(count, osd_op.outdata);
    return checksum_errorator::now();
  }

  // read the chunk to be checksum'ed
  return _read(os.oi.soid, stored.size, checksum.offset, checksum.length, osd_op.op.flags)
  .safe_then_interruptible_tuple(
    [&os, &osd_op, stored](auto&& read_bl) mutable -> checksum_errorator::future<> {
    auto& checksum = osd_op.op.checksum;
    if (!_read_verify_data(os.oi, read_bl, stored)) {
      return crimson::ct_error::object_corrupted::make();
    }
    if (read_bl.length() != checksum.length) {
      logger().warn("checksum: bytes read {} != {}",
                        read_bl.length(), (uint64_t)checksum.length);
      return crimson::ct_error::invarg::make();
    }
    // calculate its checksum and put the result in outdata
    switch (checksum.type) {
    case CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH32:
      return do_checksum<Checksummer::xxhash32>(osd_op.indata,
                                                checksum.chunk_size,
                                                read_bl,
                                                osd_op.outdata);
    case CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64:
      return do_checksum<Checksummer::xxhash64>(osd_op.indata,
                                                checksum.chunk_size,
                                                read_bl,
                                                osd_op.outdata);
    case CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C:
      return do_checksum<Checksummer::crc32c>(osd_op.indata,
                                              checksum.chunk_size,
                                              read_bl,
                                              osd_op.outdata);
    default:
      logger().warn("checksum: unknown crc type ({})",
		    static_cast<uint32_t>(checksum.type));
      return crimson::ct_error::invarg::make();
    }
  }, crimson::ct_error::input_output_error::handle([] {
    return checksum_errorator::future<>{crimson::ct_error::object_corrupted::make()};
  }),
  checksum_errorator::pass_further{});
}

PGBackend::cmp_ext_ierrorator::future<>
PGBackend::cmp_ext(const ObjectState& os, stored_object_t stored, OSDOp& osd_op)
{
  const ceph_osd_op& op = osd_op.op;
  uint64_t obj_size = os.oi.size;
  if (os.oi.truncate_seq < op.extent.truncate_seq &&
      op.extent.offset + op.extent.length > op.extent.truncate_size) {
    obj_size = op.extent.truncate_size;
  }
  uint64_t ext_len;
  if (op.extent.offset >= obj_size) {
    ext_len = 0;
  } else if (op.extent.offset + op.extent.length > obj_size) {
    ext_len = obj_size - op.extent.offset;
  } else {
    ext_len = op.extent.length;
  }
  auto read_ext = ll_read_ierrorator::make_ready_future<ceph::bufferlist>();
  if (ext_len == 0) {
    logger().debug("{}: zero length extent", __func__);
  } else if (op.extent.offset >= stored.size) {
    logger().debug("{}: {} not in the store", __func__, os.oi.soid);
  } else {
    read_ext = _read(os.oi.soid, stored.size, op.extent.offset, ext_len, 0);
  }
  return read_ext.safe_then_interruptible_tuple([&os, &osd_op, stored](auto&& read_bl)
    -> cmp_ext_errorator::future<> {
    if (read_bl.length() && !_read_verify_data(os.oi, read_bl, stored)) {
      return crimson::ct_error::object_corrupted::make();
    }
    for (unsigned index = 0; index < osd_op.indata.length(); index++) {
      char byte_in_op = osd_op.indata[index];
      char byte_from_disk = (index < read_bl.length() ? read_bl[index] : 0);
      if (byte_in_op != byte_from_disk) {
        logger().debug("cmp_ext: mismatch at {}", index);
        // Unlike other ops, we set osd_op.rval here and return a different
        // error code via ct_error::cmp_fail.
        osd_op.rval = -MAX_ERRNO - index;
        return crimson::ct_error::cmp_fail::make();
      }
    }
    osd_op.rval = 0;
    return cmp_ext_errorator::make_ready_future<>();
  }, crimson::ct_error::input_output_error::handle([] {
    return cmp_ext_errorator::future<>{crimson::ct_error::object_corrupted::make()};
  }),
  cmp_ext_errorator::pass_further{});
}

PGBackend::stat_ierrorator::future<>
PGBackend::stat(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats)
{
  if (os.exists && !os.oi.is_whiteout()) {
    logger().debug("stat os.oi.size={}, os.oi.mtime={}", os.oi.size, os.oi.mtime);
    encode(os.oi.size, osd_op.outdata);
    encode(os.oi.mtime, osd_op.outdata);
  } else {
    logger().debug("stat object does not exist");
    return crimson::ct_error::enoent::make();
  }
  delta_stats.num_rd++;
  return stat_errorator::now();
}

PGBackend::write_iertr::future<> PGBackend::_writefull(
  ObjectState& os,
  const bufferlist& bl,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats,
  unsigned flags)
{
  if (!is_offset_and_length_valid(0, bl.length())) {
    return crimson::ct_error::file_too_large::make();
  }
  const bool existing = maybe_create_new_object(os, txn, delta_stats);
  if (existing && is_erasure()) {
    txn.truncate(coll->get_cid(), ghobject_t{os.oi.soid}, 0);
  } else if (existing && bl.length() < os.oi.size) {
    // update_size_and_usage() below needs the old size
    txn.truncate(coll->get_cid(), ghobject_t{os.oi.soid}, bl.length());
  }
  if (bl.length()) {
    txn.write(
      coll->get_cid(), ghobject_t{os.oi.soid}, 0, bl.length(),
      bl, flags);
  }
  // writefull always rewrites the whole object from offset 0, so the digest
  // must be refreshed even for a zero-length write (which truncates the
  // object to 0).  Matches PrimaryLogPG's CEPH_OSD_OP_WRITEFULL, where this
  // is done outside the length check.
  if (!local_conf().get_val<bool>("osd_skip_data_digest")) {
    os.oi.set_data_digest(bl.crc32c(-1));
  } else {
    os.oi.clear_data_digest();
  }
  osd_op_params.clean_regions.mark_data_region_dirty(
    0,
    std::max((uint64_t)bl.length(), os.oi.size));
  update_size_and_usage(
    delta_stats,
    osd_op_params.modified_ranges,
    os.oi, 0,
    bl.length(), true); 
  return seastar::now();
}

PGBackend::write_iertr::future<> PGBackend::_truncate(
  ObjectState& os,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats,
  size_t offset,
  size_t truncate_size,
  uint32_t truncate_seq)
{
  if (truncate_seq) {
    assert(offset == truncate_size);
    if (truncate_seq <= os.oi.truncate_seq) {
      logger().debug("{} truncate seq {} <= current {}, no-op",
                     __func__, truncate_seq, os.oi.truncate_seq);
      return write_ertr::make_ready_future<>();
    } else {
      logger().debug("{} truncate seq {} > current {}, truncating",
                     __func__, truncate_seq, os.oi.truncate_seq);
      os.oi.truncate_seq = truncate_seq;
      os.oi.truncate_size = truncate_size;
    }
  }
  maybe_create_new_object(os, txn, delta_stats);
  if (os.oi.size != offset) {
    txn.truncate(
      coll->get_cid(),
      ghobject_t{os.oi.soid}, offset);
    if (os.oi.size > offset) {
      interval_set<uint64_t> trim;
      trim.insert(offset, os.oi.size - offset);
      osd_op_params.modified_ranges.union_of(trim);
      osd_op_params.clean_regions.mark_data_region_dirty(
        offset,
	os.oi.size - offset);
    } else {
      // os.oi.size < offset
      osd_op_params.clean_regions.mark_data_region_dirty(
        os.oi.size,
        offset - os.oi.size);
    }
    truncate_update_size_and_usage(delta_stats, os.oi, offset);
    os.oi.clear_data_digest();
  } else {
    // no data changes, but log the op and store the new truncate_seq
    txn.nop();
  }
  delta_stats.num_wr++;
  return write_ertr::now();
}

bool PGBackend::maybe_create_new_object(
  ObjectState& os,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats)
{
  if (!os.exists) {
    ceph_assert(!os.oi.is_whiteout());
    os.exists = true;
    os.oi.new_object();

    txn.touch(coll->get_cid(), ghobject_t{os.oi.soid});
    delta_stats.num_objects++;
    return false;
  } else if (os.oi.is_whiteout()) {
    os.oi.clear_flag(object_info_t::FLAG_WHITEOUT);
    delta_stats.num_whiteouts--;
    // the flag must be stored, even if there is no data
    txn.nop();
  }
  return true;
}

void PGBackend::update_size_and_usage(object_stat_sum_t& delta_stats,
  interval_set<uint64_t>& modified,
  object_info_t& oi, uint64_t offset,
  uint64_t length, bool write_full)
{
  interval_set<uint64_t> ch;
  if (write_full) {
    if (oi.size) {
      ch.insert(0, oi.size);
    }
  } else if (length) {
    ch.insert(offset, length);
  }
  modified.union_of(ch);
  if (write_full ||
      (offset + length > oi.size && length)) {
    uint64_t new_size = offset + length;
    delta_stats.num_bytes -= oi.size;
    delta_stats.num_bytes += new_size;
    oi.size = new_size;
  }
  delta_stats.num_wr++;
  delta_stats.num_wr_kb += shift_round_up(length, 10);
}

void PGBackend::truncate_update_size_and_usage(object_stat_sum_t& delta_stats,
  object_info_t& oi,
  uint64_t truncate_size)
{
  if (oi.size != truncate_size) {
    delta_stats.num_bytes -= oi.size;
    delta_stats.num_bytes += truncate_size;
    oi.size = truncate_size;
  }
}

bool PGBackend::is_offset_and_length_valid(
    const std::uint64_t offset,
    const std::uint64_t length) const
{
  if (const std::uint64_t max = store.f_store.get_max_object_size();
      offset >= max || length > max || offset + length > max) {
    logger().debug("{} max_object_size: {}, offset: {}, len: {}; "
        "Hard limit of object size is 4GB",
        __func__, max, offset, length);
    return false;
  } else {
    return true;
  }
}

PGBackend::interruptible_future<> PGBackend::set_allochint(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats)
{
  maybe_create_new_object(os, txn, delta_stats);

  os.oi.expected_object_size = osd_op.op.alloc_hint.expected_object_size;
  os.oi.expected_write_size = osd_op.op.alloc_hint.expected_write_size;
  os.oi.alloc_hint_flags = osd_op.op.alloc_hint.flags;
  txn.set_alloc_hint(coll->get_cid(),
                     ghobject_t{os.oi.soid},
                     os.oi.expected_object_size,
                     os.oi.expected_write_size,
                     os.oi.alloc_hint_flags);
  return seastar::now();
}

PGBackend::write_iertr::future<> PGBackend::write(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats)
{
  const ceph_osd_op& op = osd_op.op;
  uint64_t offset = op.extent.offset;
  uint64_t length = op.extent.length;
  bufferlist buf = osd_op.indata;
  if (op.extent.length != osd_op.indata.length()) {
    return crimson::ct_error::invarg::make();
  }

  if (!is_offset_and_length_valid(op.extent.offset, op.extent.length)) {
    return crimson::ct_error::file_too_large::make();
  }

  if (auto seq = os.oi.truncate_seq;
      seq != 0 && op.extent.truncate_seq < seq) {
    // old write, arrived after trimtrunc
    if (offset + length > os.oi.size) {
      // no-op
      if (offset > os.oi.size) {
	length = 0;
	buf.clear();
      } else {
	// truncate
	auto len = os.oi.size - offset;
	buf.splice(len, length - len);
	length = len;
      }
    }
  } else if (op.extent.truncate_seq > seq) {
    // write arrives before trimtrunc
    if (os.exists && !os.oi.is_whiteout()) {
      txn.truncate(coll->get_cid(),
                   ghobject_t{os.oi.soid}, op.extent.truncate_size);
      if (op.extent.truncate_size < os.oi.size) {
        interval_set<uint64_t> trim;
        trim.insert(op.extent.truncate_size,
          os.oi.size - op.extent.truncate_size);
        osd_op_params.modified_ranges.union_of(trim);
        osd_op_params.clean_regions.mark_data_region_dirty(
          op.extent.truncate_size, os.oi.size - op.extent.truncate_size);
      }
      if (op.extent.truncate_size != os.oi.size) {
        truncate_update_size_and_usage(
          delta_stats, os.oi, op.extent.truncate_size);
        os.oi.clear_data_digest();
      }
    }
    os.oi.truncate_seq = op.extent.truncate_seq;
    os.oi.truncate_size = op.extent.truncate_size;
  }
  maybe_create_new_object(os, txn, delta_stats);
  if (length == 0) {
    // an old write that arrives after a truncate must not extend the object
    if (offset > os.oi.size && op.extent.truncate_seq >= os.oi.truncate_seq) {
      txn.truncate(coll->get_cid(), ghobject_t{os.oi.soid}, op.extent.offset);
      truncate_update_size_and_usage(delta_stats, os.oi, op.extent.offset);
      os.oi.clear_data_digest();
    } else {
      txn.nop();
    }
  } else {
    // Compute data digest before the write consumes buf
    bool skip_data_digest = local_conf().get_val<bool>("osd_skip_data_digest");
    if (offset == 0 && length >= os.oi.size && !skip_data_digest) {
      // Writing whole object from start: fresh digest
      os.oi.set_data_digest(buf.crc32c(-1));
    } else if (offset == os.oi.size && os.oi.is_data_digest()) {
      // Appending to end with an existing digest
      if (skip_data_digest) {
        os.oi.clear_data_digest();
      } else {
        os.oi.set_data_digest(buf.crc32c(os.oi.data_digest));
      }
    } else {
      // Partial write or overwrite: digest no longer valid
      os.oi.clear_data_digest();
    }

    txn.write(coll->get_cid(), ghobject_t{os.oi.soid},
              offset, length, std::move(buf), op.flags);
    update_size_and_usage(delta_stats, osd_op_params.modified_ranges,
                          os.oi, offset, length);
  }
  osd_op_params.clean_regions.mark_data_region_dirty(op.extent.offset,
                                                     op.extent.length);
  logger().debug("{} clean_regions modified", __func__);

  return seastar::now();
}

PGBackend::write_iertr::future<> PGBackend::write_same(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  const ceph_osd_op& op = osd_op.op;
  const uint64_t len = op.writesame.length;
  if (len == 0) {
    return seastar::now();
  }
  if (op.writesame.data_length == 0 ||
      len % op.writesame.data_length != 0 ||
      op.writesame.data_length != osd_op.indata.length()) {
    return crimson::ct_error::invarg::make();
  }
  // before the data is repeated: len comes from the client and can be huge
  if (!is_offset_and_length_valid(op.writesame.offset, len)) {
    return crimson::ct_error::file_too_large::make();
  }
  // see PrimaryLogPG::do_writesame()
  OSDOp write_op{CEPH_OSD_OP_WRITE};
  write_op.op.extent.offset = op.writesame.offset;
  write_op.op.extent.length = len;
  write_op.op.flags = op.flags;
  for (uint64_t size = 0; size < len; size += op.writesame.data_length) {
    write_op.indata.append(osd_op.indata);
  }
  return write(os, write_op, txn, osd_op_params, delta_stats);
}

PGBackend::write_iertr::future<> PGBackend::writefull(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  const ceph_osd_op& op = osd_op.op;
  if (op.extent.length != osd_op.indata.length()) {
    return crimson::ct_error::invarg::make();
  }

  return _writefull(
    os,
    osd_op.indata,
    txn,
    osd_op_params,
    delta_stats,
    op.flags);
}

PGBackend::rollback_iertr::future<> PGBackend::rollback(
  ObjectState& os,
  const SnapSet &ss,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats,
  crimson::osd::ObjectContextRef head,
  crimson::osd::ObjectContextLoader& obc_loader,
  const SnapContext &snapc,
  crimson::osd::ObjectContextRef& rollback_to)
{
  const ceph_osd_op& op = osd_op.op;
  snapid_t snapid = (uint64_t)op.snap.snapid;
  assert(os.oi.soid.is_head());
  logger().debug("{} deleting {} and rolling back to old snap {}",
                  __func__, os.oi.soid ,snapid);
  hobject_t target_coid = os.oi.soid;
  target_coid.snap = snapid;
  using load_obc_iertr = crimson::osd::ObjectContextLoader::load_obc_iertr;
  return obc_loader.with_clone_obc_only<RWState::RWWRITE>(
    head, target_coid,
    [this, &os, &txn, &delta_stats, &osd_op_params, snapid, &rollback_to]
    (auto head_obc, auto resolved_obc) {
    if (resolved_obc->obs.oi.soid.is_head()) {
      // no-op: The resolved oid returned the head object
      logger().debug("PGBackend::rollback: loaded head_obc: {}"
                     " do nothing",
                     resolved_obc->obs.oi.soid);
      return load_obc_iertr::now();
    }
    if (!resolved_obc->obs.exists) {
      // the clone was lost, and deleted with mark_unfound_lost
      logger().debug("PGBackend::rollback: {} does not exist",
                     resolved_obc->obs.oi.soid);
      return load_obc_iertr::future<>(crimson::ct_error::enoent::make());
    }
    /* TODO: https://tracker.ceph.com/issues/59114 This implementation will not
     * behave correctly for a rados operation consisting of a mutation followed
     * by a rollback to a snapshot since the last mutation of the object.
     * The correct behavior would be for the rollback to undo the mutation
     * earlier in the operation by resolving to the clone created at the start
     * of the operation (see resolve_oid).
     * Instead, it will select HEAD leaving that mutation intact since the SnapSet won't
     * yet contain that clone. This behavior exists in classic as well.
     */
    logger().debug("PGBackend::rollback: loaded clone_obc: {}",
                   resolved_obc->obs.oi.soid);
    // 1) Delete current head
    if (os.exists) {
      txn.remove(coll->get_cid(), ghobject_t{os.oi.soid,
                                  ghobject_t::NO_GEN, get_shard()});
    }
    // 2) Clone correct snapshot into head
    txn.clone(coll->get_cid(), ghobject_t{resolved_obc->obs.oi.soid},
                               ghobject_t{os.oi.soid});
    //    The backend needs the clone obc, as PrimaryLogPG::_rollback_to()
    //    adds it to the PGTransaction. When the request is submitted, the
    //    backend copies the xattrs of the clone obc to the attr_cache of
    //    the head.
    rollback_to = resolved_obc;
    //    Copy clone obc.os.oi to os.oi, including the size
    const uint64_t old_size = os.oi.size;
    if (os.oi.is_whiteout()) {
      delta_stats.num_whiteouts--;
    }
    if (os.oi.is_omap()) {
      delta_stats.num_objects_omap--;
    }
    if (resolved_obc->obs.oi.is_omap()) {
      delta_stats.num_objects_omap++;
    }
    os.oi.copy_user_bits(resolved_obc->obs.oi);
    delta_stats.num_bytes -= old_size;
    delta_stats.num_bytes += os.oi.size;
    osd_op_params.clean_regions.mark_data_region_dirty(0,
      std::max(old_size, os.oi.size));
    osd_op_params.clean_regions.mark_omap_dirty();

    // 3) Calculate clone_overlaps by following overlaps
    const auto& clone_overlap =
      head_obc->ssc->snapset.clone_overlap;
    auto iter = clone_overlap.lower_bound(snapid);
    ceph_assert(iter != clone_overlap.end());
    interval_set<uint64_t> overlaps = iter->second;
    for (; iter != clone_overlap.end(); ++iter) {
      overlaps.intersection_of(iter->second);
    }

    if (old_size > 0) {
      interval_set<uint64_t> modified;
      modified.insert(0, old_size);
      overlaps.intersection_of(modified);
      modified.subtract(overlaps);
      osd_op_params.modified_ranges.union_of(modified);
    }
    return load_obc_iertr::now();
  }).safe_then_interruptible([] {
    logger().debug("PGBackend::rollback succefully");
    return rollback_iertr::now();
  },// there's no snapshot here, or there's no object.
    // if there's no snapshot, we delete the object;
    // otherwise, do nothing.
    crimson::ct_error::enoent::handle(
    [this, &os, snapid, &txn, &delta_stats, &snapc, &ss, &osd_op_params]()
      -> rollback_iertr::future<> {
      if (!os.oi.watchers.empty()) {
	// see PrimaryLogPG::_rollback_to(): cannot delete an object with
	// watchers
	logger().debug("PGBackend::rollback: {} has watchers", os.oi.soid);
	return crimson::ct_error::ebusy::make();
      }
      logger().debug("PGBackend::rollback: deleting head on {}"
                     " with snap_id of {}"
                     " because got ENOENT|whiteout on obc lookup",
                     os.oi.soid, snapid);
      return remove(os, txn, osd_op_params, delta_stats,
                    should_whiteout(ss, snapc), os.oi.size
      ).handle_error_interruptible(
	crimson::ct_error::enoent::handle([] {
	  // We consider rolling back a non-existing head to
	  // non-existing clone as a no-op.
	  return rollback_iertr::now();
	})
      );
    }),
    crimson::ct_error::object_corrupted::handle([snapid, oid=os.oi.soid] {
      logger().error("PGBackend::rollback: cannot roll {} back to snap {},"
                     " as the metadata of its clone is damaged",
                     oid, snapid);
      return rollback_iertr::future<>(
	crimson::ct_error::input_output_error::make());
    }),
    rollback_ertr::pass_further{},
    crimson::ct_error::assert_all("unexpected error in rollback")
  );
}

PGBackend::append_ierrorator::future<> PGBackend::append(
  ObjectState& os,
  OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  const ceph_osd_op& op = osd_op.op;
  if (op.extent.length != osd_op.indata.length()) {
    return crimson::ct_error::invarg::make();
  }
  if (!is_offset_and_length_valid(os.oi.size, op.extent.length)) {
    return crimson::ct_error::file_too_large::make();
  }
  maybe_create_new_object(os, txn, delta_stats);
  if (op.extent.length) {
    // Compute data digest before the write consumes osd_op.indata.
    // Append always writes at the current end of the object (offset == os.oi.size),
    // so follow the same branch logic as write() with offset == os.oi.size.
    bool skip_data_digest = local_conf().get_val<bool>("osd_skip_data_digest");
    if (os.oi.is_data_digest() && !skip_data_digest) {
      // Incrementally extend an existing digest
      os.oi.set_data_digest(osd_op.indata.crc32c(os.oi.data_digest));
    } else {
      // No prior digest or digest tracking is disabled: invalidate
      os.oi.clear_data_digest();
    }

    // update_size_and_usage() changes the size
    const uint64_t offset = os.oi.size;
    txn.write(coll->get_cid(), ghobject_t{os.oi.soid},
              offset, op.extent.length,
              std::move(osd_op.indata), op.flags);
    update_size_and_usage(delta_stats,
                          osd_op_params.modified_ranges,
                          os.oi, offset, op.extent.length);
    osd_op_params.clean_regions.mark_data_region_dirty(offset,
                                                       op.extent.length);
  } else {
    txn.nop();
  }
  return seastar::now();
}

PGBackend::write_iertr::future<> PGBackend::truncate(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{} object dne, truncate is a no-op", __func__);
    return write_ertr::now();
  }
  const ceph_osd_op& op = osd_op.op;
  if (!is_offset_and_length_valid(op.extent.offset, op.extent.length)) {
    return crimson::ct_error::file_too_large::make();
  }
  return _truncate(
    os, txn, osd_op_params, delta_stats,
    op.extent.offset, op.extent.truncate_size, op.extent.truncate_seq);
}

PGBackend::write_iertr::future<> PGBackend::zero(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{} object dne, zero is a no-op", __func__);
    return write_ertr::now();
  }
  const ceph_osd_op& op = osd_op.op;
  if (!is_offset_and_length_valid(op.extent.offset, op.extent.length)) {
    return crimson::ct_error::file_too_large::make();
  }

  if (op.extent.offset >= os.oi.size || op.extent.length == 0) {
    return write_iertr::now(); // noop
  }

  if (op.extent.offset + op.extent.length >= os.oi.size) {
    return _truncate(
      os, txn, osd_op_params, delta_stats,
      op.extent.offset, op.extent.truncate_size, op.extent.truncate_seq);
  }

  txn.zero(coll->get_cid(),
           ghobject_t{os.oi.soid},
           op.extent.offset,
           op.extent.length);
  interval_set<uint64_t> ch;
  ch.insert(op.extent.offset, op.extent.length);
  osd_op_params.modified_ranges.union_of(ch);
  osd_op_params.clean_regions.mark_data_region_dirty(op.extent.offset,
						     op.extent.length);
  delta_stats.num_wr++;
  os.oi.clear_data_digest();
  return write_ertr::now();
}

PGBackend::create_iertr::future<> PGBackend::create(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats)
{
  logger().debug("{} obc existed: {}, osd_op {}", __func__, os, osd_op);
  if (os.exists && !os.oi.is_whiteout() &&
      (osd_op.op.flags & CEPH_OSD_OP_FLAG_EXCL)) {
    // this is an exclusive create
    return crimson::ct_error::eexist::make();
  }

  if (osd_op.indata.length()) {
    // handle the legacy. `category` is no longer implemented.
    try {
      auto p = osd_op.indata.cbegin();
      std::string category;
      decode(category, p);
    } catch (buffer::error&) {
      return crimson::ct_error::invarg::make();
    }
  }
  maybe_create_new_object(os, txn, delta_stats);
  // also if it exists: the object gets a new version, as with a write
  txn.nop();
  return seastar::now();
}

PGBackend::interruptible_future<>
PGBackend::remove(ObjectState& os, ceph::os::Transaction& txn)
{
  // todo: snapset
  txn.remove(coll->get_cid(),
	     ghobject_t{os.oi.soid, ghobject_t::NO_GEN, get_shard()});
  os.oi.size = 0;
  os.oi.new_object();
  os.exists = false;
  // todo: update watchers
  if (os.oi.is_whiteout()) {
    os.oi.clear_flag(object_info_t::FLAG_WHITEOUT);
  }
  return seastar::now();
}

PGBackend::remove_iertr::future<>
PGBackend::remove(ObjectState& os, ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats,
  bool whiteout,
  int num_bytes)
{
  if (!os.exists) {
    logger().debug("{} {} does not exist",__func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  if (whiteout && os.oi.is_whiteout()) {
    logger().debug("{} whiteout set on {} ",__func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  txn.remove(coll->get_cid(),
	     ghobject_t{os.oi.soid, ghobject_t::NO_GEN, get_shard()});

  if (os.oi.is_omap()) {
    os.oi.clear_flag(object_info_t::FLAG_OMAP);
    delta_stats.num_objects_omap--;
  }

  if (os.oi.size > 0) {
    interval_set<uint64_t> ch;
    ch.insert(0, os.oi.size);
    osd_op_params.modified_ranges.union_of(ch);
    osd_op_params.clean_regions.mark_data_region_dirty(0, os.oi.size);
  }

  osd_op_params.clean_regions.mark_omap_dirty();
  delta_stats.num_wr++;
  // num_bytes of the removed clone or head object
  delta_stats.num_bytes -= num_bytes;
  os.oi.size = 0;
  os.oi.new_object();
  // the caller removes them from the obc
  os.oi.watchers.clear();

  if (whiteout) {
    logger().debug("{} setting whiteout on {} ",__func__, os.oi.soid);
    os.oi.set_flag(object_info_t::FLAG_WHITEOUT);
    delta_stats.num_whiteouts++;
    txn.create(coll->get_cid(),
               ghobject_t{os.oi.soid, ghobject_t::NO_GEN, get_shard()});
    return seastar::now();
  }

  // delete the head
  delta_stats.num_objects--;
  if (os.oi.soid.is_snap()) {
    delta_stats.num_object_clones--;
  }
  if (os.oi.is_whiteout()) {
    logger().debug("{} deleting whiteout on {}", __func__, os.oi.soid);
    os.oi.clear_flag(object_info_t::FLAG_WHITEOUT);
    delta_stats.num_whiteouts--;
  }
  os.exists = false;
  return seastar::now();
}

PGBackend::interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>>
PGBackend::list_objects(
  const hobject_t& start, const hobject_t &end,
  uint64_t min, uint64_t max) const
{
  // start and end may be temporaries of the caller: do not use them after
  // the first suspension.
  auto cursor = start.is_min() ? ghobject_t{} : ghobject_t{start, 0, get_shard()};
  const auto gend = end.is_max() ? ghobject_t::get_max() : ghobject_t{end, 0, get_shard()};

  std::vector<hobject_t> objects;
  if (max == 0) {
    co_return std::make_tuple(std::move(objects), std::move(cursor.hobj));
  }
  min = std::clamp<uint64_t>(min, 1, max);

  // The rollback objects of an object sort before the object itself, and
  // the caller can only continue from an hobject_t, which is in front of
  // all of them. So a page without any eligible object must be followed
  // here, where the generation is part of the cursor.
  while (objects.size() < min && cursor < gend) {
    auto [page, next] = co_await interruptor::make_interruptible(
      crimson::os::with_store<&crimson::os::FuturizedStore::Shard::list_objects>(
        store, coll, cursor, gend, max - objects.size(), 0));
    if (page.empty()) {
      cursor = gend;
      break;
    }
    for (const auto& o : page) {
      if (o.is_pgmeta()) {
        continue;
      } else if (o.hobj.is_temp()) {
        continue;
      } else if (o.is_internal_pg_local()) {
        continue;
      } else if (!o.is_no_gen()) {
        continue;
      }
      objects.push_back(o.hobj);
    }
    cursor = next;
  }
  co_return std::make_tuple(
    std::move(objects), std::min(cursor, gend).hobj);
}

PGBackend::setxattr_ierrorator::future<> PGBackend::setxattr(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats)
{
  if (local_conf()->osd_max_attr_size > 0 &&
      osd_op.op.xattr.value_len > local_conf()->osd_max_attr_size) {
    return crimson::ct_error::file_too_large::make();
  }
  return interruptor::make_interruptible(
    setxattr_errorator::future<store_kv_limits_t>(get_store_kv_limits())
  ).safe_then_interruptible([this, &os, &osd_op, &txn, &delta_stats](
      store_kv_limits_t limits) -> setxattr_ierrorator::future<> {
    const auto max_name_len = std::min<uint64_t>(
      limits.max_attr_name_len, local_conf()->osd_max_attr_name_len);
    if (osd_op.op.xattr.name_len > max_name_len) {
      return setxattr_ierrorator::future<>(crimson::ct_error::enametoolong::make());
    }
    // The store keeps the name with a "_" prefix. A store transaction
    // cannot fail, so reject an entry that the store cannot keep here.
    const uint64_t kv_len =
      uint64_t(1) + osd_op.op.xattr.name_len + osd_op.op.xattr.value_len;
    if (kv_len > limits.max_kv_len) {
      logger().info("setxattr on obj={}: name + value {} > store limit {}",
                    os.oi.soid, kv_len, limits.max_kv_len);
      return setxattr_ierrorator::future<>(crimson::ct_error::file_too_large::make());
    }

    maybe_create_new_object(os, txn, delta_stats);

    std::string name{"_"};
    ceph::bufferlist val;
    {
      auto bp = osd_op.indata.cbegin();
      bp.copy(osd_op.op.xattr.name_len, name);
      bp.copy(osd_op.op.xattr.value_len, val);
    }
    logger().debug("setxattr on obj={} for attr={}", os.oi.soid, name);
    txn.setattr(coll->get_cid(), ghobject_t{os.oi.soid}, name, val);
    delta_stats.num_wr++;
    return setxattr_ierrorator::future<>(seastar::now());
  });
}

PGBackend::get_attr_ierrorator::future<ceph::bufferlist>
PGBackend::get_xattr_from_cache(
  const hobject_t& soid,
  bool exists,
  const ObjectContext::attr_cache_t& attr_cache,
  std::string&& name) const
{
  if (!exists) {
    logger().debug("getxattr: object {} does not exist", soid);
    return crimson::ct_error::enoent::make();
  }
  if (auto cache_it = attr_cache.find(name); cache_it != std::end(attr_cache)) {
    return get_attr_ierrorator::make_ready_future<ceph::bufferlist>(
      cache_it->second);
  }
  logger().debug("getxattr on obj={} for attr={}", soid, name);
  return crimson::ct_error::enodata::make();
}

PGBackend::get_attr_ierrorator::future<> PGBackend::getxattr(
  const hobject_t& soid,
  bool exists,
  const ObjectContext::attr_cache_t& attr_cache,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  std::string name;
  {
    auto bp = osd_op.indata.cbegin();
    std::string aname;
    bp.copy(osd_op.op.xattr.name_len, aname);
    name = "_" + aname;
  }
  return get_xattr_from_cache(
    soid, exists, attr_cache, std::move(name)
  ).safe_then_interruptible(
    [&delta_stats, &osd_op] (ceph::bufferlist&& val) {
    osd_op.outdata = std::move(val);
    osd_op.op.xattr.value_len = osd_op.outdata.length();
    delta_stats.num_rd++;
    delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
    return get_attr_errorator::now();
  });
}

PGBackend::get_attr_ierrorator::future<> PGBackend::get_xattrs(
  const hobject_t& soid,
  bool exists,
  const ObjectContext::attr_cache_t& attr_cache,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  if (!exists) {
    logger().debug("getxattrs: object {} does not exist", soid);
    return crimson::ct_error::enoent::make();
  }
  std::vector<std::pair<std::string, bufferlist>> user_xattrs;
  uint64_t total_len = 0;
  for (const auto& [key, val] : attr_cache) {
    if (key.size() > 1 && key[0] == '_') {
      total_len += val.length();
      user_xattrs.emplace_back(key.substr(1), val);
    }
  }
  ceph::encode(user_xattrs, osd_op.outdata);
  delta_stats.num_rd++;
  delta_stats.num_rd_kb += shift_round_up(total_len, 10);
  return get_attr_ierrorator::now();
}

namespace {

template<typename U, typename V>
int do_cmp_xattr(int op, const U& lhs, const V& rhs)
{
  switch (op) {
  case CEPH_OSD_CMPXATTR_OP_EQ:
    return lhs == rhs;
  case CEPH_OSD_CMPXATTR_OP_NE:
    return lhs != rhs;
  case CEPH_OSD_CMPXATTR_OP_GT:
    return lhs > rhs;
  case CEPH_OSD_CMPXATTR_OP_GTE:
    return lhs >= rhs;
  case CEPH_OSD_CMPXATTR_OP_LT:
    return lhs < rhs;
  case CEPH_OSD_CMPXATTR_OP_LTE:
    return lhs <= rhs;
  default:
    return -EINVAL;
  }
}

} // anonymous namespace

static int do_xattr_cmp_u64(int op, uint64_t lhs, bufferlist& rhs_xattr)
{
  uint64_t rhs;

  if (rhs_xattr.length() > 0) {
    const char* first = rhs_xattr.c_str();
    if (auto [p, ec] = std::from_chars(first, first + rhs_xattr.length(), rhs);
	ec != std::errc()) {
      return -EINVAL;
    }
  } else {
    rhs = 0;
  }
  logger().debug("do_xattr_cmp_u64 '{}' vs '{}' op {}", lhs, rhs, op);
  return do_cmp_xattr(op, lhs, rhs);
}

PGBackend::cmp_xattr_ierrorator::future<> PGBackend::cmp_xattr(
  const hobject_t& soid,
  bool exists,
  const ObjectContext::attr_cache_t& attr_cache,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  std::string name{"_"};
  auto bp = osd_op.indata.cbegin();
  bp.copy(osd_op.op.xattr.name_len, name);
 
  logger().debug("cmpxattr on obj={} for attr={}", soid, name);
  return get_xattr_from_cache(
    soid, exists, attr_cache, std::move(name)
  ).safe_then_interruptible(
    [&delta_stats, &osd_op] (auto &&xattr) -> cmp_xattr_ierrorator::future<> {
    delta_stats.num_rd++;
    delta_stats.num_rd_kb += shift_round_up(osd_op.op.xattr.value_len, 10);

    int result = 0;
    auto bp = osd_op.indata.cbegin();
    bp += osd_op.op.xattr.name_len;

    switch (osd_op.op.xattr.cmp_mode) {
    case CEPH_OSD_CMPXATTR_MODE_STRING:
      {
        string lhs;
        bp.copy(osd_op.op.xattr.value_len, lhs);
        string_view rhs(xattr.c_str(), xattr.length());
        result = do_cmp_xattr(osd_op.op.xattr.cmp_op, lhs, rhs);
        logger().debug("cmpxattr lhs={}, rhs={}", lhs, rhs);
      }
    break;
    case CEPH_OSD_CMPXATTR_MODE_U64:
      {
        uint64_t lhs;
        try {
          decode(lhs, bp);
	} catch (ceph::buffer::error& e) {
          logger().info("cmp_xattr: buffer error expection");
          result = -EINVAL;
          break;
	}
        result = do_xattr_cmp_u64(osd_op.op.xattr.cmp_op, lhs, xattr);
      }
    break;
    default:
      logger().info("bad cmp mode {}", osd_op.op.xattr.cmp_mode);
      result = -EINVAL;
    }
    if (result == 0) {
      logger().info("cmp_xattr: comparison returned false");
      return crimson::ct_error::ecanceled::make();
    } else if (result == -EINVAL) {
      return crimson::ct_error::invarg::make();
    } else {
      osd_op.rval = 1;
      return cmp_xattr_ierrorator::now();
    }
  }).handle_error_interruptible(
    crimson::ct_error::enodata::handle([&delta_stats, &osd_op] ()
      ->cmp_xattr_errorator::future<> {
      delta_stats.num_rd++;
      delta_stats.num_rd_kb += shift_round_up(osd_op.op.xattr.value_len, 10);

      // RGW delete uses cmpxattr with an empty expected value and expects a
      // missing xattr to compare equal (classic OSD behavior).
      if (osd_op.op.xattr.cmp_op == CEPH_OSD_CMPXATTR_OP_EQ) {
        auto bp = osd_op.indata.cbegin();
        bp += osd_op.op.xattr.name_len;
        if (osd_op.op.xattr.cmp_mode == CEPH_OSD_CMPXATTR_MODE_STRING) {
          string lhs;
          bp.copy(osd_op.op.xattr.value_len, lhs);
          if (lhs.empty()) {
            osd_op.rval = 1;
            return cmp_xattr_errorator::now();
          }
        }
      }
      logger().debug("cmpxattr: xattr does not exist, comparison failed");
      return crimson::ct_error::ecanceled::make();
    }),
    cmp_xattr_errorator::pass_further{}
  );
}

PGBackend::rm_xattr_iertr::future<>
PGBackend::rm_xattr(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn)
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  auto bp = osd_op.indata.cbegin();
  string attr_name{"_"};
  bp.copy(osd_op.op.xattr.name_len, attr_name);
  txn.rmattr(coll->get_cid(), ghobject_t{os.oi.soid}, attr_name);
  return rm_xattr_iertr::now();
}

using get_omap_ertr =
  crimson::os::FuturizedStore::Shard::read_errorator::extend<
    crimson::ct_error::enodata>;
using get_omap_iertr =
  ::crimson::interruptible::interruptible_errorator<
    ::crimson::osd::IOInterruptCondition,
    get_omap_ertr>;
static
get_omap_iertr::future<
  crimson::os::FuturizedStore::Shard::omap_values_t>
maybe_get_omap_vals_by_keys(
  crimson::os::BackendStore store,
  const crimson::os::CollectionRef& coll,
  const object_info_t& oi,
  const std::set<std::string>& keys_to_get)
{
  if (oi.is_omap()) {
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_values>(
      store, coll, ghobject_t{oi.soid}, keys_to_get, 0);
  } else {
    logger().error("{} on {}: backend has no OMAP support",__func__, oi.soid);
    return crimson::ct_error::enodata::make();
  }
}

using get_omap_iterate_ertr =
  crimson::os::FuturizedStore::Shard::read_errorator::extend<
    crimson::ct_error::enodata>;
using omap_iterate_cb_t = crimson::os::FuturizedStore::Shard::omap_iterate_cb_t;
static
get_omap_iterate_ertr::future<ObjectStore::omap_iter_ret_t>
maybe_do_omap_iterate(
  crimson::os::BackendStore store,
  const crimson::os::CollectionRef& coll,
  const object_info_t& oi,
  ObjectStore::omap_iter_seek_t start_from,
  omap_iterate_cb_t callback)
{
  if (oi.is_omap()) {
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_iterate>(
      store, coll, ghobject_t{oi.soid}, start_from, callback, 0, nullptr);
  } else {
    logger().error("{} on {}: backend has no OMAP support",__func__, oi.soid);
    return crimson::ct_error::enodata::make();
  }
}

PGBackend::ll_read_ierrorator::future<ceph::bufferlist>
PGBackend::omap_get_header(
  const crimson::os::CollectionRef& c,
  const ghobject_t& oid,
  uint32_t op_flags) const
{
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_header>(
    store, c, oid, op_flags)
    .handle_error(
      crimson::ct_error::enodata::handle([] {
	return seastar::make_ready_future<bufferlist>();
      }),
      ll_read_errorator::pass_further{}
    );
}

PGBackend::ll_read_ierrorator::future<>
PGBackend::omap_get_header(
  const ObjectState& os,
  const std::optional<ceph::bufferlist>& cached_header,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats,
  uint32_t op_flags) const
{
  if (os.oi.is_omap() && cached_header) {
    osd_op.outdata = *cached_header;
    delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
    delta_stats.num_rd++;
    return seastar::now();
  } else if (os.oi.is_omap()) {
    return omap_get_header(
      coll, ghobject_t{os.oi.soid}, CEPH_OSD_OP_FLAG_FADVISE_DONTNEED
    ).safe_then_interruptible(
      [&delta_stats, &osd_op] (ceph::bufferlist&& header) {
        osd_op.outdata = std::move(header);
        delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
        delta_stats.num_rd++;
        return seastar::now();
      });
  } else {
    // no omap? return empty data but not ENOENT. This is imporant for
    // the case when the object is being creating due to to may_write().
    logger().error("{} on {}: backend has no OMAP support",__func__, os.oi.soid);
    return seastar::now();
  }
}

PGBackend::omap_read_ierrorator::future<>
PGBackend::omap_get_keys(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("object does not exist: {}", os.oi.soid);
    co_await ll_read_ierrorator::future<>(crimson::ct_error::enoent::make());
  }
  std::string start_after;
  uint64_t max_return = 0;
  bool decoded = false;
  try {
    auto p = osd_op.indata.cbegin();
    decode(start_after, p);
    decode(max_return, p);
    decoded = true;
  } catch (buffer::error&) {
    // there can be no co_await here
  }
  if (!decoded) {
    co_await omap_read_ierrorator::future<>(
      crimson::ct_error::invarg::make());
  }
  uint64_t max_omap_entries = local_conf()->osd_max_omap_entries_per_request;
  max_return =
    std::min(max_return, max_omap_entries);

  ceph::bufferlist result;
  uint32_t num = 0;
  bool truncated = false;
  ObjectStore::omap_iter_seek_t start_from{start_after, ObjectStore::omap_iter_seek_t::UPPER_BOUND};
  omap_iterate_cb_t callback = [&result, &num, &truncated, max_return,
    max_bytes=local_conf()->osd_max_omap_bytes_per_request]
    (std::string_view key, std::string_view value)
  {
    if (num >= max_return || result.length() >= max_bytes) {
      truncated = true;
      return ObjectStore::omap_iter_ret_t::STOP;
    }
    encode(key, result);
    ++num;
    return ObjectStore::omap_iter_ret_t::NEXT;
  };

  co_await maybe_do_omap_iterate(store, coll, os.oi, start_from, callback
  ).safe_then([&delta_stats, &osd_op, &result, &num, &truncated](auto ret){
    if (ret != ObjectStore::omap_iter_ret_t::STOP) {
      logger().warn("omap_iterate not meet a stop condition");
    }
    encode(num, osd_op.outdata);
    osd_op.outdata.claim_append(result);
    encode(truncated, osd_op.outdata);
    delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
    delta_stats.num_rd++;
  }).handle_error(
    crimson::ct_error::enodata::handle([&osd_op] {
      uint32_t num = 0;
      bool truncated = false;
      encode(num, osd_op.outdata);
      encode(truncated, osd_op.outdata);
      osd_op.rval = 0;
      return seastar::now();
    }),
    ll_read_errorator::pass_further{}
  );
}

PGBackend::read_ierrorator::future<>
PGBackend::copy_get(
  const ObjectState& os,
  const ObjectContext::attr_cache_t& attr_cache,
  const uint64_t max_len,
  const uint32_t flags,
  object_copy_data_t& reply)
{
  const object_info_t& oi = os.oi;
  object_copy_cursor_t& cursor = reply.cursor;
  if (!os.exists || oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, oi.soid);
    co_await read_ierrorator::future<>(crimson::ct_error::enoent::make());
  }

  if (!cursor.attr_complete) {
    for (const auto& [name, val] : attr_cache) {
      if (name.size() > 1 && name[0] == '_') {
	reply.attrs.emplace(name.substr(1), val);
      }
    }
    cursor.attr_complete = true;
  }

  // signed: the last omap entry can take more than what is left
  int64_t left = std::min<uint64_t>(
    max_len, std::numeric_limits<int64_t>::max());

  if (left > 0 && !cursor.data_complete) {
    if (cursor.data_offset < oi.size) {
      const uint64_t len =
	std::min<uint64_t>(oi.size - cursor.data_offset, left);
      co_await _read(
	oi.soid, oi.size, cursor.data_offset, len, flags
      ).safe_then_interruptible_tuple(
	[&reply](auto&& bl) -> read_errorator::future<> {
	  reply.data = std::move(bl);
	  return read_errorator::now();
	}, crimson::ct_error::input_output_error::handle([] {
	  return read_errorator::future<>{crimson::ct_error::object_corrupted::make()};
	}),
	read_errorator::pass_further{});
      if (reply.data.length() != len) {
	logger().error("{}: {} read {} of {} bytes at {}",
		       __func__, oi.soid, reply.data.length(), len,
		       cursor.data_offset);
	co_await read_ierrorator::future<>(
	  crimson::ct_error::object_corrupted::make());
      }
      if (!_read_verify_data(oi, reply.data)) {
	co_await read_ierrorator::future<>(
	  crimson::ct_error::object_corrupted::make());
      }
      left -= len;
      cursor.data_offset += len;
    }
    if (cursor.data_offset >= oi.size) {
      cursor.data_complete = true;
    }
  }

  if (!oi.is_omap()) {
    cursor.omap_complete = true;
  } else if (left > 0 && cursor.data_complete && !cursor.omap_complete) {
    if (cursor.omap_offset.empty()) {
      reply.omap_header = co_await omap_get_header(
	coll, ghobject_t{oi.soid}, flags);
    }
    const ObjectStore::omap_iter_seek_t start_from{
      cursor.omap_offset, ObjectStore::omap_iter_seek_t::UPPER_BOUND};
    const int64_t left_for_omap = left;
    std::string last_key;
    uint32_t num = 0;
    ceph::bufferlist entries;
    omap_iterate_cb_t callback = [&](
      std::string_view key, std::string_view value) {
      ++num;
      encode(key, entries);
      encode(value, entries);
      left -= key.length() + 4 + value.length() + 4;
      if (left <= 0) {
	last_key = key;
	return ObjectStore::omap_iter_ret_t::STOP;
      }
      return ObjectStore::omap_iter_ret_t::NEXT;
    };
    // SeaStore starts again if its transaction conflicts with another one
    auto on_conflict = [&] {
      num = 0;
      entries.clear();
      left = left_for_omap;
      return ObjectStore::omap_iter_ret_t::NEXT;
    };
    const auto ret = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::omap_iterate>(
	store, coll, ghobject_t{oi.soid}, start_from, callback, flags,
	on_conflict);
    if (ret == ObjectStore::omap_iter_ret_t::STOP) {
      cursor.omap_offset = last_key;
    } else {
      cursor.omap_complete = true;
    }
    if (num > 0) {
      encode(num, reply.omap_data);
      reply.omap_data.claim_append(entries);
    }
  }
}

seastar::future<int> PGBackend::check_copied_limits(
  const object_copy_data_t& chunk)
{
  if (chunk.size > store.f_store.get_max_object_size()) {
    co_return -EFBIG;
  }
  const store_kv_limits_t limits = co_await get_store_kv_limits();
  for (const auto& [name, val] : chunk.attrs) {
    // the store keeps the name with a "_" prefix, see setxattr()
    if (name.size() > limits.max_attr_name_len) {
      co_return -ENAMETOOLONG;
    }
    if (1 + name.size() + val.length() > limits.max_kv_len) {
      co_return -EFBIG;
    }
  }
  if (chunk.omap_header.length() > limits.max_omap_header_len) {
    co_return -EFBIG;
  }
  if (chunk.omap_data.length()) {
    // an encoded map<string, bufferlist>: read only the lengths. It comes
    // from an OSD, and the omap of the source has been decoded there.
    auto p = chunk.omap_data.cbegin();
    uint32_t num;
    decode(num, p);
    while (num--) {
      uint32_t klen, vlen;
      decode(klen, p);
      p += klen;
      decode(vlen, p);
      p += vlen;
      if (klen > limits.max_omap_key_len) {
	co_return -ENAMETOOLONG;
      }
      if (uint64_t(klen) + vlen > limits.max_kv_len) {
	co_return -EFBIG;
      }
    }
  }
  co_return 0;
}

void PGBackend::write_copied_chunk(
  const hobject_t& oid,
  const object_copy_cursor_t& written,
  const object_copy_data_t& chunk,
  const uint32_t flags,
  ceph::os::Transaction& txn)
{
  const ghobject_t goid{oid};
  if (written.is_initial()) {
    txn.create(coll->get_cid(), goid);
  }
  if (chunk.data.length()) {
    txn.write(coll->get_cid(), goid, written.data_offset,
	      chunk.data.length(), chunk.data, flags);
  }
  if (chunk.omap_header.length()) {
    txn.omap_setheader(coll->get_cid(), goid, chunk.omap_header);
  }
  if (chunk.omap_data.length()) {
    txn.omap_setkeys(coll->get_cid(), goid, chunk.omap_data);
  }
}

static
PGBackend::omap_cmp_ertr::future<> do_omap_val_cmp(
  std::map<std::string, bufferlist, std::less<>> out,
  std::map<std::string, std::pair<bufferlist, int>> assertions)
{
  bufferlist empty;
  for (const auto &[akey, avalue] : assertions) {
    const auto [abl, aflag] = avalue;
    auto out_entry = out.find(akey);
    bufferlist &bl = (out_entry != out.end()) ? out_entry->second : empty;
    switch (aflag) {
      case CEPH_OSD_CMPXATTR_OP_EQ:
        if (!(bl == abl)) {
          return crimson::ct_error::ecanceled::make();
        }
      break;
      case CEPH_OSD_CMPXATTR_OP_LT:
        if (!(bl < abl)) {
          return crimson::ct_error::ecanceled::make();
        }
      break;
      case CEPH_OSD_CMPXATTR_OP_GT:
        if (!(bl > abl)) {
          return crimson::ct_error::ecanceled::make();
        }
      break;
      default:
        return crimson::ct_error::invarg::make();
    }
  }
  return PGBackend::omap_cmp_ertr::now();
}
PGBackend::omap_cmp_iertr::future<>
PGBackend::omap_cmp(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("object does not exist: {}", os.oi.soid);
    return crimson::ct_error::enoent::make();
  }

  auto bp = osd_op.indata.cbegin();
  std::map<std::string, std::pair<bufferlist, int> > assertions;
  try {
    decode(assertions, bp);
  } catch (buffer::error&) {
    return crimson::ct_error::invarg::make();
  }

  delta_stats.num_rd++;
  if (os.oi.is_omap()) {
    std::set<std::string> to_get;
    for (auto &i: assertions) {
      to_get.insert(i.first);
    }
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_values>(
      store, coll, ghobject_t{os.oi.soid}, to_get, 0)
      .safe_then([=, &osd_op] (auto&& out) -> omap_cmp_iertr::future<> {
      osd_op.rval = 0;
      return  do_omap_val_cmp(out, assertions);
    });
  } else {
    logger().error("{} on {}: backend has no OMAP support", __func__, os.oi.soid);
    return crimson::ct_error::ecanceled::make();
  }
}
PGBackend::omap_read_ierrorator::future<>
PGBackend::omap_get_vals(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("object does not exist: {}", os.oi.soid);
    co_await ll_read_ierrorator::future<>(crimson::ct_error::enoent::make());
  }
  std::string start_after;
  uint64_t max_return = 0;
  std::string filter_prefix;
  bool decoded = false;
  try {
    auto p = osd_op.indata.cbegin();
    decode(start_after, p);
    decode(max_return, p);
    decode(filter_prefix, p);
    decoded = true;
  } catch (buffer::error&) {
    // there can be no co_await here
  }
  if (!decoded) {
    co_await omap_read_ierrorator::future<>(
      crimson::ct_error::invarg::make());
  }

  uint64_t max_omap_entries = local_conf()->osd_max_omap_entries_per_request;
  max_return = \
    std::min(max_return, max_omap_entries);

  ceph::bufferlist result;
  uint32_t num = 0;
  bool truncated = false;
  ObjectStore::omap_iter_seek_t start_from = ObjectStore::omap_iter_seek_t::min_lower_bound();
  start_from.seek_position = filter_prefix > start_after ? filter_prefix : start_after;
  start_from.seek_type = filter_prefix > start_after ?
                         ObjectStore::omap_iter_seek_t::LOWER_BOUND :
                         ObjectStore::omap_iter_seek_t::UPPER_BOUND;
  omap_iterate_cb_t callback = [filter_prefix, max_return, &result, &num, &truncated,
    max_bytes=local_conf()->osd_max_omap_bytes_per_request]
    (std::string_view key, std::string_view value)
  {
    if (key.substr(0, filter_prefix.size()) != filter_prefix) {
      return ObjectStore::omap_iter_ret_t::STOP;
    }
    if (num >= max_return || result.length() >= max_bytes) {
      truncated = true;
      return ObjectStore::omap_iter_ret_t::STOP;
    }

    encode(key, result);
    encode(value, result);
    ++num;
    return ObjectStore::omap_iter_ret_t::NEXT;
  };

  co_await maybe_do_omap_iterate(store, coll, os.oi, start_from, callback
  ).safe_then([&osd_op, &delta_stats, &result, &num, &truncated](auto ret) {
    if (ret != ObjectStore::omap_iter_ret_t::STOP) {
      logger().warn("omap_iterate not meet a stop condition");
    }
    encode(num, osd_op.outdata);
    osd_op.outdata.claim_append(result);
    encode(truncated, osd_op.outdata);
    delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
    delta_stats.num_rd++;
  }).handle_error(
    crimson::ct_error::enodata::handle([&osd_op] {
      encode(uint32_t{0} /* num */, osd_op.outdata);
      encode(bool{false} /* truncated */, osd_op.outdata);
      osd_op.rval = 0;
      return ll_read_errorator::now();
    }),
    ll_read_errorator::pass_further{}
  );
}

PGBackend::omap_read_ierrorator::future<>
PGBackend::omap_get_vals_by_keys(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  std::set<std::string> keys_to_get;
  try {
    auto p = osd_op.indata.cbegin();
    decode(keys_to_get, p);
  } catch (buffer::error&) {
    return crimson::ct_error::invarg::make();
  }
  delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
  delta_stats.num_rd++;
  return maybe_get_omap_vals_by_keys(store, coll, os.oi, keys_to_get)
  .safe_then_interruptible(
    [&osd_op] (crimson::os::FuturizedStore::Shard::omap_values_t&& vals) {
      encode(vals, osd_op.outdata);
      return ll_read_errorator::now();
    }).handle_error_interruptible(
      crimson::ct_error::enodata::handle([&osd_op] {
        uint32_t num = 0;
        encode(num, osd_op.outdata);
        // Although an error should be expected here since the object doesn't exist,
        // we want to match classic's behavior as clients possibly rely on it.
        // Return an empty, but successful return instead.
        osd_op.rval = 0;
        return ll_read_errorator::now();
      }),
      ll_read_errorator::pass_further{}
    );
}

seastar::future<PGBackend::store_kv_limits_t>
PGBackend::get_store_kv_limits()
{
  if (store_kv_limits) {
    return seastar::make_ready_future<store_kv_limits_t>(*store_kv_limits);
  }
  return crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::get_kv_limits
  >(store).then([this](store_kv_limits_t limits) {
    store_kv_limits = limits;
    return limits;
  });
}

seastar::future<uint64_t>
PGBackend::get_store_min_alloc_size()
{
  if (!store_min_alloc_size) {
    store_min_alloc_size = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::get_min_alloc_size>(store);
  }
  co_return *store_min_alloc_size;
}

PGBackend::omap_set_ierrorator::future<>
PGBackend::omap_set_vals(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  ceph::bufferlist to_set_bl;
  // Largest key and largest key + value in the request, for the store
  // limits below
  uint64_t max_key_len = 0;
  uint64_t max_kv_len = 0;
  try {
    auto p = osd_op.indata.cbegin();
    decode_str_str_map_to_bl(p, &to_set_bl);
    // to_set_bl holds the encoded map<string, bufferlist>: read only the
    // length of each key and value, and skip their bytes.
    auto q = to_set_bl.cbegin();
    uint32_t num;
    decode(num, q);
    while (num--) {
      uint32_t klen, vlen;
      decode(klen, q);
      q += klen;
      decode(vlen, q);
      q += vlen;
      max_key_len = std::max<uint64_t>(max_key_len, klen);
      max_kv_len = std::max<uint64_t>(max_kv_len, uint64_t(klen) + vlen);
    }
  } catch (buffer::error&) {
    return crimson::ct_error::invarg::make();
  }

  return interruptor::make_interruptible(
    omap_set_errorator::future<store_kv_limits_t>(get_store_kv_limits())
  ).safe_then_interruptible([this, &os, &txn, &osd_op_params, &delta_stats,
                             max_key_len, max_kv_len,
                             to_set_bl=std::move(to_set_bl)](
      store_kv_limits_t limits) mutable -> omap_set_ierrorator::future<> {
    // A store transaction cannot fail, so reject an entry that the
    // store cannot keep here, before the transaction has any of it.
    if (max_key_len > limits.max_omap_key_len) {
      logger().info("omap_set_vals on obj={}: key {} > store limit {}",
                    os.oi.soid, max_key_len, limits.max_omap_key_len);
      return crimson::ct_error::enametoolong::make();
    }
    if (max_kv_len > limits.max_kv_len) {
      logger().info("omap_set_vals on obj={}: key + value {} > store limit {}",
                    os.oi.soid, max_kv_len, limits.max_kv_len);
      return crimson::ct_error::file_too_large::make();
    }

    maybe_create_new_object(os, txn, delta_stats);
    txn.omap_setkeys(coll->get_cid(), ghobject_t{os.oi.soid}, to_set_bl);
    osd_op_params.clean_regions.mark_omap_dirty();
    delta_stats.num_wr++;
    delta_stats.num_wr_kb += shift_round_up(to_set_bl.length(), 10);
    if (!os.oi.is_omap()) {
      os.oi.set_flag(object_info_t::FLAG_OMAP);
      delta_stats.num_objects_omap++;
    }
    os.oi.clear_omap_digest();
    return omap_set_ierrorator::future<>(seastar::now());
  });
}

PGBackend::omap_set_ierrorator::future<>
PGBackend::omap_set_header(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  return interruptor::make_interruptible(
    omap_set_errorator::future<store_kv_limits_t>(get_store_kv_limits())
  ).safe_then_interruptible([this, &os, &osd_op, &txn, &osd_op_params,
                             &delta_stats](
      store_kv_limits_t limits) -> omap_set_ierrorator::future<> {
    // A store transaction cannot fail, so reject a header that the
    // store cannot keep here.
    if (osd_op.indata.length() > limits.max_omap_header_len) {
      logger().info("omap_set_header on obj={}: header {} > store limit {}",
                    os.oi.soid, osd_op.indata.length(),
                    limits.max_omap_header_len);
      return crimson::ct_error::file_too_large::make();
    }
    maybe_create_new_object(os, txn, delta_stats);
    txn.omap_setheader(coll->get_cid(), ghobject_t{os.oi.soid}, osd_op.indata);
    osd_op_params.clean_regions.mark_omap_dirty();
    delta_stats.num_wr++;
    if (!os.oi.is_omap()) {
      os.oi.set_flag(object_info_t::FLAG_OMAP);
      delta_stats.num_objects_omap++;
    }
    os.oi.clear_omap_digest();
    return omap_set_ierrorator::future<>(seastar::now());
  });
}

PGBackend::omap_rm_iertr::future<> PGBackend::omap_remove_range(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t &osd_op_params,
  object_stat_sum_t& delta_stats)
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  std::string key_begin, key_end;
  try {
    auto p = osd_op.indata.cbegin();
    decode(key_begin, p);
    decode(key_end, p);
  } catch (buffer::error& e) {
    return crimson::ct_error::invarg::make();
  }
  txn.omap_rmkeyrange(coll->get_cid(), ghobject_t{os.oi.soid}, key_begin, key_end);
  osd_op_params.clean_regions.mark_omap_dirty();
  delta_stats.num_wr++;
  os.oi.clear_omap_digest();
  return omap_rm_iertr::now();
}

PGBackend::omap_rm_iertr::future<> PGBackend::omap_remove_key(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t &osd_op_params,
  object_stat_sum_t &delta_stats)
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  ceph::bufferlist to_rm_bl;
  try {
    auto p = osd_op.indata.cbegin();
    decode_str_set_to_bl(p, &to_rm_bl);
  } catch (buffer::error& e) {
    return crimson::ct_error::invarg::make();
  }
  txn.omap_rmkeys(coll->get_cid(), ghobject_t{os.oi.soid}, to_rm_bl);
  osd_op_params.clean_regions.mark_omap_dirty();
  delta_stats.num_wr++;
  os.oi.clear_omap_digest();
  return omap_rm_iertr::now();
}

PGBackend::omap_clear_iertr::future<>
PGBackend::omap_clear(
  ObjectState& os,
  OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("object does not exist: {}", os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  if (!os.oi.is_omap()) {
    return omap_clear_ertr::now();
  }
  txn.omap_clear(coll->get_cid(), ghobject_t{os.oi.soid});
  osd_op_params.clean_regions.mark_omap_dirty();
  delta_stats.num_wr++;
  os.oi.clear_omap_digest();
  os.oi.clear_flag(object_info_t::FLAG_OMAP);
  delta_stats.num_objects_omap--;
  return omap_clear_ertr::now();
}

PGBackend::store_stat_iertr::future<struct stat>
PGBackend::stat(
  CollectionRef c,
  const ghobject_t& oid) const
{
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::stat>(
    store, c, oid, 0);
}

PGBackend::read_errorator::future<std::map<uint64_t, uint64_t>>
PGBackend::fiemap(
  CollectionRef c,
  const ghobject_t& oid,
  uint64_t off,
  uint64_t len,
  uint32_t op_flags)
{
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::fiemap>(
    store, c, oid, off, len, 0);
}

PGBackend::write_iertr::future<> PGBackend::tmapput(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats,
  osd_op_params_t& osd_op_params)
{
  logger().debug("PGBackend::tmapput: {}", os.oi.soid);
  auto ret = crimson::common::do_tmap_put(osd_op.indata.cbegin());
  if (!ret.has_value()) {
    logger().debug("PGBackend::tmapup: {}, ret={}", os.oi.soid, ret.error());
    ceph_assert(ret.error() == -EINVAL);
    return crimson::ct_error::invarg::make();
  } else {
    auto bl = std::move(ret.value());
    return _writefull(
      os,
      std::move(bl),
      txn,
      osd_op_params,
      delta_stats,
      0);
  }
}

PGBackend::tmapup_iertr::future<> PGBackend::tmapup(
  ObjectState& os,
  uint64_t stored_size,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats,
  osd_op_params_t& osd_op_params)
{
  logger().debug("PGBackend::tmapup: {}", os.oi.soid);
  return PGBackend::write_iertr::now(
  ).si_then([this, &os, stored_size] {
    return _read(os.oi.soid, stored_size, 0, os.oi.size, 0);
  }).handle_error_interruptible(
    crimson::ct_error::enoent::handle([](auto &) {
      return seastar::make_ready_future<bufferlist>();
    }),
    PGBackend::tmapup_iertr::pass_further{}
  ).si_then([this, &os, &osd_op, &txn,
	     &delta_stats, &osd_op_params]
	    (auto &&bl) mutable -> PGBackend::tmapup_iertr::future<> {
    auto result = crimson::common::do_tmap_up(
      osd_op.indata.cbegin(),
      std::move(bl));
    if (!result.has_value()) {
      int ret = result.error();
      logger().debug("PGBackend::tmapup: {}, ret={}", os.oi.soid, ret);
      switch (ret) {
      case -EEXIST:
	return crimson::ct_error::eexist::make();
      case -ENOENT:
	return crimson::ct_error::enoent::make();
      case -EINVAL:
	return crimson::ct_error::invarg::make();
      default:
	ceph_assert(0 == "impossible error");
	return crimson::ct_error::invarg::make();
      }
    }

    logger().debug(
      "PGBackend::tmapup: {}, result.value.length()={}, ret=0",
      os.oi.soid, result.value().length());
    return _writefull(
      os,
      result.value(),
      txn,
      osd_op_params,
      delta_stats,
      0);
  });
}

PGBackend::read_ierrorator::future<> PGBackend::tmapget(
  const ObjectState& os,
  uint64_t stored_size,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats)
{
  logger().debug("PGBackend::tmapget: {}", os.oi.soid);
  const auto& oi = os.oi;
  logger().debug("PGBackend::tmapget: read {} 0~{}", oi.soid, oi.size);
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("PGBackend::tmapget: {} DNE", os.oi.soid);
    return crimson::ct_error::enoent::make();
  }

  return _read(oi.soid, stored_size, 0, oi.size, 0).safe_then_interruptible_tuple(
    [&delta_stats, &osd_op](auto&& bl) -> read_errorator::future<> {
      logger().debug("PGBackend::tmapget: data length: {}", bl.length());
      osd_op.op.extent.length = bl.length();
      osd_op.rval = 0;
      delta_stats.num_rd++;
      delta_stats.num_rd_kb += shift_round_up(bl.length(), 10);
      osd_op.outdata = std::move(bl);
      return read_errorator::now();
    }, crimson::ct_error::input_output_error::handle([] {
      return read_errorator::future<>{crimson::ct_error::object_corrupted::make()};
    }),
    read_errorator::pass_further{});
}

void PGBackend::set_metadata(
  const hobject_t &obj,
  object_info_t &oi,
  const SnapSet *ss /* non-null iff head */,
  ceph::os::Transaction& txn)
{
  ceph_assert((obj.is_head() && ss) || (!obj.is_head() && !ss));
  {
    ceph::bufferlist bv;
    oi.encode(bv, CEPH_FEATURES_ALL);
    txn.setattr(coll->get_cid(), ghobject_t{obj}, OI_ATTR, bv);
  }
  if (ss) {
    ceph::bufferlist bss;
    encode(*ss, bss);
    txn.setattr(coll->get_cid(), ghobject_t{obj}, SS_ATTR, bss);
  }
}

void PGBackend::clone_for_write(
  const hobject_t &from,
  const hobject_t &to,
  ceph::os::Transaction &txn)
{
  // See OpsExecuter::execute_clone documentation
  txn.clone(coll->get_cid(), ghobject_t{from}, ghobject_t{to});
  txn.rmattr(coll->get_cid(), ghobject_t{to}, SS_ATTR);
}

}
