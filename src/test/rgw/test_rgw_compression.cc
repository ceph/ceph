// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "gtest/gtest.h"

#include "rgw_compression.h"
#include "common/dout.h"

class ut_get_sink : public RGWGetObj_Filter {
  bufferlist sink;
public:
  ut_get_sink() {}
  virtual ~ut_get_sink() {}

  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override
  {
    auto& bl_buffers = bl.buffers();
    auto i = bl_buffers.begin();
    while (bl_len > 0)
    {
      ceph_assert(i != bl_buffers.end());
      off_t len = std::min<off_t>(bl_len, i->length());
      sink.append(*i, 0, len);
      bl_len -= len;
      i++;
    }
    return 0;
  }
  bufferlist& get_sink()
  {
    return sink;
  }
};

class ut_get_sink_size : public RGWGetObj_Filter {
  size_t max_size = 0;
public:
  ut_get_sink_size() {}
  virtual ~ut_get_sink_size() {}

  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override
  {
    if (bl_len > (off_t)max_size)
      max_size = bl_len;
    return 0;
  }
  size_t get_size()
  {
    return max_size;
  }
};

class ut_put_sink: public rgw::sal::DataProcessor
{
  bufferlist sink;
public:
  int process(bufferlist&& bl, uint64_t ofs) override
  {
    sink.claim_append(bl);
    return 0;
  }
  bufferlist&  get_sink()
  {
    return sink;
  }
};


struct MockGetDataCB : public RGWGetObj_Filter {
  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override {
    return 0;
  }
} cb;

using range_t = std::pair<off_t, off_t>;

// call filter->fixup_range() and return the range as a pair. this makes it easy
// to fit on a single line for ASSERT_EQ()
range_t fixup_range(RGWGetObj_Decompress *filter, off_t ofs, off_t end)
{
  filter->fixup_range(ofs, end);
  return {ofs, end};
}


TEST(Decompress, FixupRangePartial)
{
  RGWCompressionInfo cs_info;

  // array of blocks with original len=8, compressed to len=6
  auto& blocks = cs_info.blocks;
  blocks.emplace_back(compression_block{0, 0, 6});
  blocks.emplace_back(compression_block{8, 6, 6});
  blocks.emplace_back(compression_block{16, 12, 6});
  blocks.emplace_back(compression_block{24, 18, 6});

  const bool partial = true;
  RGWGetObj_Decompress decompress(g_ceph_context, &cs_info, partial, &cb);

  // test translation from logical ranges to compressed ranges
  ASSERT_EQ(range_t(0, 5), fixup_range(&decompress, 0, 1));
  ASSERT_EQ(range_t(0, 5), fixup_range(&decompress, 1, 7));
  ASSERT_EQ(range_t(0, 11), fixup_range(&decompress, 7, 8));
  ASSERT_EQ(range_t(0, 11), fixup_range(&decompress, 0, 9));
  ASSERT_EQ(range_t(0, 11), fixup_range(&decompress, 7, 9));
  ASSERT_EQ(range_t(6, 11), fixup_range(&decompress, 8, 9));
  ASSERT_EQ(range_t(6, 17), fixup_range(&decompress, 8, 16));
  ASSERT_EQ(range_t(6, 17), fixup_range(&decompress, 8, 17));
  ASSERT_EQ(range_t(12, 23), fixup_range(&decompress, 16, 24));
  ASSERT_EQ(range_t(12, 23), fixup_range(&decompress, 16, 999));
  ASSERT_EQ(range_t(18, 23), fixup_range(&decompress, 998, 999));
}

TEST(Compress, LimitedChunkSize)
{
  CompressorRef plugin;
  plugin = Compressor::create(g_ceph_context, Compressor::COMP_ALG_ZLIB);
  ASSERT_NE(plugin.get(), nullptr);

  for (size_t s = 100 ; s < 10000000 ; s = s*5/4)
  {
    bufferptr bp(s);
    bufferlist bl;
    bl.append(bp);

    ut_put_sink c_sink;
    RGWPutObj_Compress compressor(g_ceph_context, plugin, &c_sink);
    compressor.process(std::move(bl), 0);
    compressor.process({}, s); // flush

    RGWCompressionInfo cs_info;
    cs_info.compression_type = plugin->get_type_name();
    cs_info.orig_size = s;
    cs_info.compressor_message = compressor.get_compressor_message();
    cs_info.blocks = std::move(compressor.get_compression_blocks());

    ut_get_sink_size d_sink;
    RGWGetObj_Decompress decompress(g_ceph_context, &cs_info, false, &d_sink);

    off_t f_begin = 0;
    off_t f_end = s - 1;
    decompress.fixup_range(f_begin, f_end);

    decompress.handle_data(c_sink.get_sink(), 0, c_sink.get_sink().length());
    bufferlist empty;
    decompress.handle_data(empty, 0, 0);

    ASSERT_LE(d_sink.get_size(), (size_t)g_ceph_context->_conf->rgw_max_chunk_size);
  }
}


TEST(Compress, BillionZeros)
{
  CompressorRef plugin;
  ut_put_sink c_sink;
  plugin = Compressor::create(g_ceph_context, Compressor::COMP_ALG_ZLIB);
  ASSERT_NE(plugin.get(), nullptr);
  RGWPutObj_Compress compressor(g_ceph_context, plugin, &c_sink);

  constexpr size_t size = 1000000;
  bufferptr bp(size);
  bufferlist bl;
  bl.append(bp);

  for (int i=0; i<1000;i++)
    compressor.process(bufferlist{bl}, size*i);
  compressor.process({}, size*1000); // flush

  RGWCompressionInfo cs_info;
  cs_info.compression_type = plugin->get_type_name();
  cs_info.orig_size = size*1000;
  cs_info.compressor_message = compressor.get_compressor_message();
  cs_info.blocks = std::move(compressor.get_compression_blocks());

  ut_get_sink d_sink;
  RGWGetObj_Decompress decompress(g_ceph_context, &cs_info, false, &d_sink);

  off_t f_begin = 0;
  off_t f_end = size*1000 - 1;
  decompress.fixup_range(f_begin, f_end);

  decompress.handle_data(c_sink.get_sink(), 0, c_sink.get_sink().length());
  bufferlist empty;
  decompress.handle_data(empty, 0, 0);

  ASSERT_EQ(d_sink.get_sink().length() , size*1000);
}

namespace {

class ut_copy_transform final : public RGWRecompressDPF {
  std::string compression_type;

protected:
  int get_decrypt_crypt(const DoutPrefixProvider *, optional_yield,
                        const rgw::sal::Attrs&, std::unique_ptr<BlockCrypt> *crypt) override
  {
    *crypt = std::move(decrypt_crypt);
    return decrypt_error;
  }

  int get_encrypt_crypt(const DoutPrefixProvider *, optional_yield,
                        rgw::sal::Attrs&, std::unique_ptr<BlockCrypt> *) override
  {
    return encrypt_error;
  }

  const std::string& get_dest_compression() override { return compression_type; }
  bool supports_compress_encrypted() override { return false; }
  void mark_compressed() override { compressed = true; }

public:
  int decrypt_error = 0;
  int encrypt_error = 0;
  bool compressed = false;
  std::unique_ptr<BlockCrypt> decrypt_crypt;

  ut_copy_transform(uint64_t& size, const rgw::sal::Attrs& attrs,
                    std::string compression = "none")
    : RGWRecompressDPF(g_ceph_context, size, attrs), compression_type(std::move(compression))
  {}
};

} // namespace

TEST(CopyTransform, BindsBorrowedFilterForPlainAndEmptyData)
{
  NoDoutPrefix dpp {g_ceph_context, ceph_subsys_rgw};
  for (const std::string original : {"selected bytes", ""}) {
    bufferlist data;
    data.append(original);
    uint64_t size = original.size();
    rgw::sal::Attrs attrs;
    attrs[RGW_ATTR_ETAG].append("retained-etag");
    ut_put_sink sink;
    ut_copy_transform transform {size, attrs};
    rgw::DataProcessorFactory& transfer = transform;
    const auto bound = transfer.set_writer(sink, attrs, &dpp, null_yield);
    ASSERT_TRUE(bound);
    EXPECT_LE(0, bound->get().handle_data(data, 0, data.length()));
    EXPECT_EQ(0, bound->get().flush());
    EXPECT_EQ(original, sink.get_sink().to_str());
    EXPECT_FALSE(transfer.finalize_attrs(attrs));
    EXPECT_EQ("retained-etag", attrs.at(RGW_ATTR_ETAG).to_str());
  }
}

TEST(CopyTransform, BindingErrorsDoNotExposeAFilterOrStreamBytes)
{
  NoDoutPrefix dpp {g_ceph_context, ceph_subsys_rgw};
  for (const bool source_error : {false, true}) {
    uint64_t size = 14;
    rgw::sal::Attrs attrs;
    ut_put_sink sink;
    ut_copy_transform transform {size, attrs};
    if (source_error) {
      transform.decrypt_error = -EACCES;
    } else {
      transform.encrypt_error = -EACCES;
    }
    const auto bound = transform.set_writer(sink, attrs, &dpp, null_yield);
    ASSERT_FALSE(bound);
    EXPECT_EQ(-EACCES, bound.error());
    EXPECT_EQ(0, sink.get_sink().length());
    EXPECT_FALSE(transform.compressed);
  }
}

TEST(CopyTransform, MalformedSourceCompressionCannotBindAStream)
{
  NoDoutPrefix dpp {g_ceph_context, ceph_subsys_rgw};
  uint64_t size = 14;
  rgw::sal::Attrs attrs;
  attrs[RGW_ATTR_COMPRESSION].append("invalid");
  ut_put_sink sink;
  ut_copy_transform transform {size, attrs};
  const auto bound = transform.set_writer(sink, attrs, &dpp, null_yield);
  ASSERT_FALSE(bound);
  EXPECT_EQ(-EIO, bound.error());
  EXPECT_EQ(0, sink.get_sink().length());
}

TEST(CopyTransform, DecryptionRejectsMalformedLayoutBeforeBindingAStream)
{
  NoDoutPrefix dpp {g_ceph_context, ceph_subsys_rgw};
  const std::string key(32, 'x');
  for (const char *attribute : {RGW_ATTR_CRYPT_PARTS, RGW_ATTR_CRYPT_PART_NUMS}) {
    for (const bool decrypt_available : {false, true}) {
      uint64_t size = AEAD_ENCRYPTED_CHUNK_SIZE;
      rgw::sal::Attrs attrs;
      set_attr(attrs, RGW_ATTR_CRYPT_MODE, "SSE-C-AES256-GCM");
      encode(uint32_t {2}, attrs[attribute]); // Truncated vector with a bounded element count.
      ut_put_sink sink;
      ut_copy_transform transform {size, attrs};
      if (decrypt_available) {
        transform.decrypt_crypt = AES_256_GCM_create(
          &dpp, g_ceph_context, reinterpret_cast<const uint8_t *>(key.data()), key.size());
        ASSERT_TRUE(transform.decrypt_crypt);
      }
      const auto bound = transform.set_writer(sink, attrs, &dpp, null_yield);
      EXPECT_EQ(!decrypt_available, bool(bound));
      if (!bound) EXPECT_EQ(-EIO, bound.error());
      EXPECT_EQ(0, sink.get_sink().length());
    }
  }
}

TEST(CopyTransform, EmptyPartLengthsSuppressManifestFallbackDuringDecryption)
{
  NoDoutPrefix dpp {g_ceph_context, ceph_subsys_rgw};
  const std::string key(32, 'x');
  uint64_t size = AEAD_ENCRYPTED_CHUNK_SIZE;
  rgw::sal::Attrs attrs;
  set_attr(attrs, RGW_ATTR_CRYPT_MODE, "SSE-C-AES256-GCM");
  encode(std::vector<size_t> {}, attrs[RGW_ATTR_CRYPT_PARTS]);
  attrs[RGW_ATTR_MANIFEST].append("invalid");
  ut_put_sink sink;
  ut_copy_transform transform {size, attrs};
  transform.decrypt_crypt = AES_256_GCM_create(
    &dpp, g_ceph_context, reinterpret_cast<const uint8_t *>(key.data()), key.size());
  ASSERT_TRUE(transform.decrypt_crypt);
  const auto bound = transform.set_writer(sink, attrs, &dpp, null_yield);
  ASSERT_TRUE(bound);
  EXPECT_EQ(AEAD_CHUNK_SIZE, size);
  EXPECT_EQ(0, sink.get_sink().length());
}

TEST(CopyTransform, DecompressionFinalizesAttributesAndLogicalSizeTogether)
{
  NoDoutPrefix dpp {g_ceph_context, ceph_subsys_rgw};
  const auto plugin = Compressor::create(g_ceph_context, Compressor::COMP_ALG_ZLIB);
  ASSERT_TRUE(plugin);
  const std::string original(1 << 20, 'a');
  bufferlist data;
  data.append(original);
  ut_put_sink compressed;
  RGWPutObj_Compress compressor {g_ceph_context, plugin, &compressed};
  ASSERT_EQ(0, compressor.process(std::move(data), 0));
  ASSERT_EQ(0, compressor.process({}, original.size()));
  ASSERT_TRUE(compressor.is_compressed());
  RGWCompressionInfo source_info;
  source_info.compression_type = plugin->get_type_name();
  source_info.orig_size = original.size();
  source_info.compressor_message = compressor.get_compressor_message();
  source_info.blocks = std::move(compressor.get_compression_blocks());
  rgw::sal::Attrs attrs;
  encode(source_info, attrs[RGW_ATTR_COMPRESSION]);
  uint64_t size = compressed.get_sink().length();
  ASSERT_LT(size, original.size());
  ut_put_sink sink;
  // Passing the same attribute map exercises the source metadata ownership.
  ut_copy_transform transform {size, attrs};
  const auto bound = transform.set_writer(sink, attrs, &dpp, null_yield);
  ASSERT_TRUE(bound);
  EXPECT_EQ(original.size(), size);
  EXPECT_LE(0, bound->get().handle_data(
    compressed.get_sink(), 0, compressed.get_sink().length()));
  EXPECT_EQ(0, bound->get().flush());
  EXPECT_EQ(original, sink.get_sink().to_str());
  EXPECT_EQ(std::optional<uint64_t> {original.size()}, transform.finalize_attrs(attrs));
  EXPECT_FALSE(attrs.contains(RGW_ATTR_COMPRESSION));
}

TEST(CopyTransform, DestinationCompressionMetadataDescribesFlushedData)
{
  NoDoutPrefix dpp {g_ceph_context, ceph_subsys_rgw};
  const std::string original(1 << 20, 'b');
  bufferlist data;
  data.append(original);
  uint64_t size = original.size();
  rgw::sal::Attrs attrs;
  ut_put_sink sink;
  ut_copy_transform transform {size, attrs, "zlib"};
  const auto bound = transform.set_writer(sink, attrs, &dpp, null_yield);
  ASSERT_TRUE(bound);
  ASSERT_TRUE(transform.compressed);
  EXPECT_LE(0, bound->get().handle_data(data, 0, data.length()));
  EXPECT_EQ(0, bound->get().flush());
  EXPECT_FALSE(transform.finalize_attrs(attrs));
  bool compressed = false;
  RGWCompressionInfo info;
  ASSERT_EQ(0, rgw_compression_info_from_attrset(attrs, compressed, info));
  ASSERT_TRUE(compressed);
  EXPECT_EQ(original.size(), info.orig_size);
  EXPECT_LT(sink.get_sink().length(), original.size());
  ut_get_sink output;
  RGWGetObj_Decompress decompress {g_ceph_context, &info, false, &output};
  off_t first = 0;
  off_t last = original.size() - 1;
  ASSERT_EQ(0, decompress.fixup_range(first, last));
  EXPECT_EQ(0, decompress.handle_data(sink.get_sink(), 0, sink.get_sink().length()));
  EXPECT_EQ(original, output.get_sink().to_str());
}
