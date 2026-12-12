// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#ifndef CEPH_RGW_SAL_PROCESSING_H
 #define CEPH_RGW_SAL_PROCESSING_H

#include "sal/common.h"

namespace rgw::sal {

// a simple streaming data processing abstraction
/**
 * @brief A simple streaming data processing abstraction
 */
class DataProcessor {
 public:
  virtual ~DataProcessor() {}

  /**
   * @brief Consume a bufferlist in its entirety at the given object offset.
   *
   * An empty bufferlist is given to request that any buffered data be flushed, though this doesn't
   * wait for completions
   */
  virtual int process(bufferlist&& data, uint64_t offset) = 0;
};

/**
 * @brief a data consumer that writes an object in a bucket
 */
class ObjectProcessor : public DataProcessor {
 public:
  /** prepare to start processing object data */
  virtual int prepare(optional_yield y) = 0;

  /** complete the operation and make its result visible to clients */
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags) = 0;
};

/**
 * @brief A factory for DataProcessor instances
 *
 * This factory is used to create DataProcessor instances that can process data
 * in a streaming fashion. It is used by the RGWGetDataCB interface to allow
 * data to be processed as it is read from the backing store.
 * The factory is responsible for passing the read data to the DataProcessor
 * passed through the set_writer() method.
 */
class DataProcessorFactory {
 public:
  DataProcessorFactory() {}
  virtual ~DataProcessorFactory() {}

  virtual int set_writer(DataProcessor* writer,
                         Attrs& attrs,
                         const DoutPrefixProvider *dpp,
                         optional_yield y) = 0;
  virtual RGWGetObj_Filter* get_filter() = 0;
  virtual bool need_copy_data() = 0;
  // true when the data is decrypted or encrypted
  virtual bool need_crypt() { return need_copy_data(); }
  virtual void finalize_attrs(Attrs& attrs) { /* default implementation does nothing */ }

  /*
   * Override the accounted size for the bucket index.  Called after
   * finalize_attrs().  Returns the logical object size when the
   * factory knows better than the default heuristic, e.g. after
   * decompressing data whose recompression was a no-op.
   */
  virtual uint64_t get_accounted_size(uint64_t default_size) {
    return default_size;
  }
};

/**
 * @brief Abstraction for an asynchronous writer
 *
 * Writing is done through a set of filters.  This allows chaining filters to do things
 * like compression and encryption on async writes.  This is the base abstraction for
 * those filters.
 */
class Writer : public ObjectProcessor {
public:
  Writer() {}
  virtual ~Writer() = default;

  /** prepare to start processing object data */
  virtual int prepare(optional_yield y) = 0;

  /**
   * Process a buffer. Called multiple times to write different buffers.
   * data.length() == 0 indicates the last call and may be used to flush
   * the data buffers.
   */
  virtual int process(bufferlist&& data, uint64_t offset) = 0;

  /** complete the operation and make its result visible to clients */
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags) = 0;
};

} // namespace rgw::sal

#endif
