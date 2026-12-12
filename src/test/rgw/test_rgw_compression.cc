// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "gtest/gtest.h"

#include "rgw_compression.h"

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

class TestSysCksumDPF : public RGWRecompressDPF {
  std::string dest_comp;
  rgw::cksum::Type cksum_type;
  rgw::cksum::Type sys_cksum_type;
  std::optional<rgw::cksum::Cksum> verify_sys;
  bool promote_sys;
  std::optional<rgw::cksum::Cksum> carry_sys;
  bool erase_sys;
  bool src_mp;

protected:
  int get_decrypt_crypt(const DoutPrefixProvider*, optional_yield,
                        const rgw::sal::Attrs&,
                        std::unique_ptr<BlockCrypt>*) override {
    return 0;
  }
  int get_encrypt_crypt(const DoutPrefixProvider*, optional_yield,
                        rgw::sal::Attrs&,
                        std::unique_ptr<BlockCrypt>*) override {
    return 0;
  }
  const std::string& get_dest_compression() override { return dest_comp; }
  bool supports_compress_encrypted() override { return false; }
  void mark_compressed() override {}

  rgw::cksum::Type get_cksum_type() const override { return cksum_type; }
  rgw::cksum::Type get_sys_cksum_type() const override { return sys_cksum_type; }
  const std::optional<rgw::cksum::Cksum>& get_verify_sys_cksum() const override {
    return verify_sys;
  }
  bool should_promote_sys_cksum() const override { return promote_sys; }
  const std::optional<rgw::cksum::Cksum>& get_carry_sys_cksum() const override {
    return carry_sys;
  }
  bool should_erase_sys_cksum() const override { return erase_sys; }
  bool is_src_multipart() const override { return src_mp; }

public:
  TestSysCksumDPF(uint64_t& obj_size,
                  const rgw::sal::Attrs& src_attrs,
                  std::string dest_comp_,
                  rgw::cksum::Type cksum_type_,
                  rgw::cksum::Type sys_cksum_type_,
                  std::optional<rgw::cksum::Cksum> verify_sys_,
                  bool promote_sys_,
                  std::optional<rgw::cksum::Cksum> carry_sys_,
                  bool erase_sys_,
                  bool src_mp_)
    : RGWRecompressDPF(g_ceph_context, obj_size, src_attrs),
      dest_comp(std::move(dest_comp_)),
      cksum_type(cksum_type_),
      sys_cksum_type(sys_cksum_type_),
      verify_sys(std::move(verify_sys_)),
      promote_sys(promote_sys_),
      carry_sys(std::move(carry_sys_)),
      erase_sys(erase_sys_),
      src_mp(src_mp_)
  {}
};

rgw::cksum::Cksum compute_cksum(rgw::cksum::Type t, std::string_view data,
                                uint16_t flags = rgw::cksum::Cksum::FLAG_V2 |
                                                 rgw::cksum::Cksum::FLAG_FULL_OBJECT) {
  auto dv = rgw::cksum::digest_factory(t);
  auto* d = rgw::cksum::get_digest(dv);
  d->Update(reinterpret_cast<const unsigned char*>(data.data()), data.size());
  auto ck = rgw::cksum::finalize_digest(d, t);
  ck.flags = flags;
  return ck;
}

bufferlist encode_cksum(const rgw::cksum::Cksum& ck) {
  bufferlist bl;
  ck.encode(bl);
  return bl;
}

} // namespace

TEST(SysCksumDPF, VerifyRewriteSuccessAndCorruption)
{
  const std::string payload(4096, 'A');
  const auto expected_crc64 = compute_cksum(rgw::cksum::Type::crc64nvme, payload);
  const auto expected_sha256 = compute_cksum(rgw::cksum::Type::sha256, payload);

  rgw::sal::Attrs src_attrs;
  src_attrs[RGW_ATTR_CKSUM] = encode_cksum(expected_sha256);
  src_attrs[RGW_ATTR_SYS_CKSUM] = encode_cksum(expected_crc64);

  // Rewrite copy with intact data verifies sys_cksum and succeeds
  {
    uint64_t sz = payload.size();
    rgw::sal::Attrs dst_attrs = src_attrs;
    TestSysCksumDPF dpf(sz, src_attrs, "none",
                        rgw::cksum::Type::none, rgw::cksum::Type::none,
                        expected_crc64, false, expected_crc64, false, false);
    ut_put_sink sink;
    ASSERT_EQ(0, dpf.set_writer(&sink, dst_attrs, nullptr, null_yield));
    bufferlist in;
    in.append(payload);
    ASSERT_GE(dpf.get_filter()->handle_data(in, 0, in.length()), 0);
    ASSERT_EQ(0, dpf.get_filter()->flush());
    ASSERT_EQ(0, dpf.finalize_attrs(dst_attrs));
    ASSERT_TRUE(dpf.was_rewritten());

    auto got_ck = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_CKSUM);
    auto got_sys = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_SYS_CKSUM);
    ASSERT_TRUE(got_ck && rgw::cksum::equal_digest(*got_ck, expected_sha256));
    ASSERT_TRUE(got_sys && rgw::cksum::equal_digest(*got_sys, expected_crc64));
  }

  // Rewrite copy with 1-bit corruption fails finalize_attrs with -EIO
  {
    std::string corrupt = payload;
    corrupt[1024] ^= 0x01;
    uint64_t sz = corrupt.size();
    rgw::sal::Attrs dst_attrs = src_attrs;
    TestSysCksumDPF dpf(sz, src_attrs, "none",
                        rgw::cksum::Type::none, rgw::cksum::Type::none,
                        expected_crc64, false, expected_crc64, false, false);
    ut_put_sink sink;
    ASSERT_EQ(0, dpf.set_writer(&sink, dst_attrs, nullptr, null_yield));
    bufferlist in;
    in.append(corrupt);
    ASSERT_GE(dpf.get_filter()->handle_data(in, 0, in.length()), 0);
    ASSERT_EQ(0, dpf.get_filter()->flush());
    ASSERT_EQ(-EIO, dpf.finalize_attrs(dst_attrs));
  }
}

TEST(SysCksumDPF, PromoteWithoutReadAndCarryOnAlgorithmChange)
{
  const std::string payload(2048, 'B');
  const auto expected_crc32c = compute_cksum(rgw::cksum::Type::crc32c, payload);
  const auto expected_sha256 = compute_cksum(rgw::cksum::Type::sha256, payload);

  // Promote sys_cksum -> RGW_ATTR_CKSUM with zero read
  {
    rgw::sal::Attrs src_attrs;
    src_attrs[RGW_ATTR_CKSUM] = encode_cksum(expected_sha256);
    src_attrs[RGW_ATTR_SYS_CKSUM] = encode_cksum(expected_crc32c);
    rgw::sal::Attrs dst_attrs = src_attrs;
    uint64_t sz = payload.size();

    TestSysCksumDPF dpf(sz, src_attrs, "none",
                        rgw::cksum::Type::none, rgw::cksum::Type::none,
                        expected_crc32c, /*promote=*/true, std::nullopt,
                        /*erase_sys=*/true, false);
    ASSERT_FALSE(dpf.need_read_data());
    ASSERT_EQ(0, dpf.finalize_attrs(dst_attrs));
    ASSERT_FALSE(dpf.was_rewritten());

    auto got_ck = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_CKSUM);
    ASSERT_TRUE(got_ck && rgw::cksum::equal_digest(*got_ck, expected_crc32c));
    ASSERT_EQ(0u, dst_attrs.count(RGW_ATTR_SYS_CKSUM));
  }

  // Change CRC32C -> SHA256 on shared-tail reader: compute SHA256, carry CRC32C into sys_cksum
  {
    rgw::sal::Attrs src_attrs;
    src_attrs[RGW_ATTR_CKSUM] = encode_cksum(expected_crc32c);
    rgw::sal::Attrs dst_attrs = src_attrs;
    uint64_t sz = payload.size();

    TestSysCksumDPF dpf(sz, src_attrs, "none",
                        rgw::cksum::Type::sha256, rgw::cksum::Type::none,
                        expected_crc32c, false, expected_crc32c, false, false);
    ASSERT_TRUE(dpf.need_read_data());
    ASSERT_EQ(0, dpf.set_reader(nullptr, null_yield));
    bufferlist in;
    in.append(payload);
    ASSERT_GE(dpf.get_filter()->handle_data(in, 0, in.length()), 0);
    ASSERT_EQ(0, dpf.get_filter()->flush());
    ASSERT_EQ(0, dpf.finalize_attrs(dst_attrs));

    auto got_ck = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_CKSUM);
    auto got_sys = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_SYS_CKSUM);
    ASSERT_TRUE(got_ck && rgw::cksum::equal_digest(*got_ck, expected_sha256));
    ASSERT_TRUE(got_sys && rgw::cksum::equal_digest(*got_sys, expected_crc32c));
  }
}

TEST(SysCksumDPF, CompositeMultipartUpgradeOnRewrite)
{
  const std::string payload(2048, 'C');
  const auto full_sha256 = compute_cksum(rgw::cksum::Type::sha256, payload);
  const auto full_crc64 = compute_cksum(rgw::cksum::Type::crc64nvme, payload);
  // Fake a composite SHA256 (different digest bytes + COMPOSITE_MASK)
  auto comp_sha256 = compute_cksum(rgw::cksum::Type::sha256, "composite-input",
                                   rgw::cksum::Cksum::FLAG_V2 |
                                   rgw::cksum::Cksum::COMPOSITE_MASK);

  rgw::sal::Attrs src_attrs;
  src_attrs[RGW_ATTR_CKSUM] = encode_cksum(comp_sha256);
  src_attrs[RGW_ATTR_SYS_CKSUM] = encode_cksum(full_crc64);
  rgw::sal::Attrs dst_attrs = src_attrs;
  uint64_t sz = payload.size();

  TestSysCksumDPF dpf(sz, src_attrs, "none",
                      rgw::cksum::Type::none, rgw::cksum::Type::none,
                      full_crc64, false, full_crc64, false, /*src_mp=*/true);
  ut_put_sink sink;
  ASSERT_EQ(0, dpf.set_writer(&sink, dst_attrs, nullptr, null_yield));
  bufferlist in;
  in.append(payload);
  ASSERT_GE(dpf.get_filter()->handle_data(in, 0, in.length()), 0);
  ASSERT_EQ(0, dpf.get_filter()->flush());
  ASSERT_EQ(0, dpf.finalize_attrs(dst_attrs));

  // Destination was flattened by rewrite, so SHA256 is upgraded to FULL_OBJECT
  auto got_ck = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_CKSUM);
  auto got_sys = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_SYS_CKSUM);
  ASSERT_TRUE(got_ck && rgw::cksum::equal_digest(*got_ck, full_sha256));
  ASSERT_TRUE(rgw::cksum::is_full_object_cksum(*got_ck, false));
  ASSERT_TRUE(got_sys && rgw::cksum::equal_digest(*got_sys, full_crc64));
}

TEST(SysCksumDPF, StaleAndDuplicateSysCksumClearedOnCompositeUpgrade)
{
  const std::string payload(2048, 'D');
  const auto full_crc32c = compute_cksum(rgw::cksum::Type::crc32c, payload);
  const auto full_crc64 = compute_cksum(rgw::cksum::Type::crc64nvme, payload);
  auto comp_crc32c = compute_cksum(rgw::cksum::Type::crc32c, "composite-input",
                                   rgw::cksum::Cksum::FLAG_V2 |
                                   rgw::cksum::Cksum::COMPOSITE_MASK);

  // Case 1: config switched crc64nvme -> crc32c; rewrite upgrades COMPOSITE CRC32C
  // to FULL_OBJECT CRC32C and must drop stale CRC64NVME RGW_ATTR_SYS_CKSUM
  {
    rgw::sal::Attrs src_attrs;
    src_attrs[RGW_ATTR_CKSUM] = encode_cksum(comp_crc32c);
    src_attrs[RGW_ATTR_SYS_CKSUM] = encode_cksum(full_crc64);
    rgw::sal::Attrs dst_attrs = src_attrs;
    uint64_t sz = payload.size();

    TestSysCksumDPF dpf(sz, src_attrs, "none",
                        rgw::cksum::Type::none, rgw::cksum::Type::crc32c,
                        full_crc64, false, std::nullopt, false, /*src_mp=*/true);
    ut_put_sink sink;
    ASSERT_EQ(0, dpf.set_writer(&sink, dst_attrs, nullptr, null_yield));
    bufferlist in;
    in.append(payload);
    ASSERT_GE(dpf.get_filter()->handle_data(in, 0, in.length()), 0);
    ASSERT_EQ(0, dpf.get_filter()->flush());
    ASSERT_EQ(0, dpf.finalize_attrs(dst_attrs));

    auto got_ck = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_CKSUM);
    ASSERT_TRUE(got_ck && rgw::cksum::equal_digest(*got_ck, full_crc32c));
    ASSERT_EQ(0u, dst_attrs.count(RGW_ATTR_SYS_CKSUM));
  }

  // Case 2: default = none; rewrite upgrades COMPOSITE CRC32C to FULL_OBJECT CRC32C
  // and must drop duplicate CRC32C RGW_ATTR_SYS_CKSUM
  {
    rgw::sal::Attrs src_attrs;
    src_attrs[RGW_ATTR_CKSUM] = encode_cksum(comp_crc32c);
    src_attrs[RGW_ATTR_SYS_CKSUM] = encode_cksum(full_crc32c);
    rgw::sal::Attrs dst_attrs = src_attrs;
    uint64_t sz = payload.size();

    TestSysCksumDPF dpf(sz, src_attrs, "none",
                        rgw::cksum::Type::none, rgw::cksum::Type::none,
                        full_crc32c, false, std::nullopt, false, /*src_mp=*/true);
    ut_put_sink sink;
    ASSERT_EQ(0, dpf.set_writer(&sink, dst_attrs, nullptr, null_yield));
    bufferlist in;
    in.append(payload);
    ASSERT_GE(dpf.get_filter()->handle_data(in, 0, in.length()), 0);
    ASSERT_EQ(0, dpf.get_filter()->flush());
    ASSERT_EQ(0, dpf.finalize_attrs(dst_attrs));

    auto got_ck = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_CKSUM);
    ASSERT_TRUE(got_ck && rgw::cksum::equal_digest(*got_ck, full_crc32c));
    ASSERT_EQ(0u, dst_attrs.count(RGW_ATTR_SYS_CKSUM));
  }
}

TEST(SysCksumDPF, CompressedRewriteVerifySuccessAndCorruption)
{
  CompressorRef plugin = Compressor::create(g_ceph_context, Compressor::COMP_ALG_ZLIB);
  ASSERT_NE(plugin.get(), nullptr);

  const std::string payload(8192, 'Z');
  const auto expected_crc64 = compute_cksum(rgw::cksum::Type::crc64nvme, payload);

  ut_put_sink c_sink;
  RGWPutObj_Compress compressor(g_ceph_context, plugin, &c_sink);
  bufferlist raw_bl;
  raw_bl.append(payload);
  ASSERT_EQ(0, compressor.process(std::move(raw_bl), 0));
  ASSERT_EQ(0, compressor.process({}, payload.size()));
  ASSERT_TRUE(compressor.is_compressed());

  RGWCompressionInfo cs_info;
  cs_info.compression_type = plugin->get_type_name();
  cs_info.orig_size = payload.size();
  cs_info.compressor_message = compressor.get_compressor_message();
  cs_info.blocks = std::move(compressor.get_compression_blocks());
  bufferlist cs_bl;
  encode(cs_info, cs_bl);

  rgw::sal::Attrs src_attrs;
  src_attrs[RGW_ATTR_COMPRESSION] = cs_bl;
  src_attrs[RGW_ATTR_CKSUM] = encode_cksum(expected_crc64);

  // Intact compressed data passes plaintext sys_cksum verification
  {
    uint64_t sz = c_sink.get_sink().length();
    rgw::sal::Attrs dst_attrs = src_attrs;
    TestSysCksumDPF dpf(sz, src_attrs, "zlib",
                        rgw::cksum::Type::none, rgw::cksum::Type::none,
                        expected_crc64, false, std::nullopt, true, false);
    ut_put_sink out_sink;
    ASSERT_EQ(0, dpf.set_writer(&out_sink, dst_attrs, nullptr, null_yield));
    bufferlist comp_in = c_sink.get_sink();
    ASSERT_GE(dpf.get_filter()->handle_data(comp_in, 0, comp_in.length()), 0);
    ASSERT_EQ(0, dpf.get_filter()->flush());
    ASSERT_EQ(0, dpf.finalize_attrs(dst_attrs));
    ASSERT_EQ(1u, dst_attrs.count(RGW_ATTR_COMPRESSION));
    ASSERT_EQ(0u, dst_attrs.count(RGW_ATTR_SYS_CKSUM));
  }

  // Wrong expected sys_cksum fails compressed rewrite with -EIO
  {
    const auto wrong_crc64 = compute_cksum(rgw::cksum::Type::crc64nvme, "different");
    uint64_t sz = c_sink.get_sink().length();
    rgw::sal::Attrs dst_attrs = src_attrs;
    TestSysCksumDPF dpf(sz, src_attrs, "zlib",
                        rgw::cksum::Type::none, rgw::cksum::Type::none,
                        wrong_crc64, false, std::nullopt, true, false);
    ut_put_sink out_sink;
    ASSERT_EQ(0, dpf.set_writer(&out_sink, dst_attrs, nullptr, null_yield));
    bufferlist comp_in = c_sink.get_sink();
    ASSERT_GE(dpf.get_filter()->handle_data(comp_in, 0, comp_in.length()), 0);
    ASSERT_EQ(0, dpf.get_filter()->flush());
    ASSERT_EQ(-EIO, dpf.finalize_attrs(dst_attrs));
  }
}

TEST(SysCksumDPF, EmptyObjectWriterAndReader)
{
  const auto empty_crc64 = compute_cksum(rgw::cksum::Type::crc64nvme, "");
  const auto empty_sha256 = compute_cksum(rgw::cksum::Type::sha256, "");

  // set_writer on 0-byte object
  {
    rgw::sal::Attrs src_attrs;
    rgw::sal::Attrs dst_attrs;
    uint64_t sz = 0;
    TestSysCksumDPF dpf(sz, src_attrs, "none",
                        rgw::cksum::Type::sha256, rgw::cksum::Type::crc64nvme,
                        std::nullopt, false, std::nullopt, false, false);
    ut_put_sink sink;
    ASSERT_EQ(0, dpf.set_writer(&sink, dst_attrs, nullptr, null_yield));
    ASSERT_EQ(0, dpf.get_filter()->flush());
    ASSERT_EQ(0, dpf.finalize_attrs(dst_attrs));
    auto got_ck = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_CKSUM);
    auto got_sys = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_SYS_CKSUM);
    ASSERT_TRUE(got_ck && rgw::cksum::equal_digest(*got_ck, empty_sha256));
    ASSERT_TRUE(got_sys && rgw::cksum::equal_digest(*got_sys, empty_crc64));
  }

  // set_reader on 0-byte object
  {
    rgw::sal::Attrs src_attrs;
    rgw::sal::Attrs dst_attrs;
    uint64_t sz = 0;
    TestSysCksumDPF dpf(sz, src_attrs, "none",
                        rgw::cksum::Type::sha256, rgw::cksum::Type::crc64nvme,
                        std::nullopt, false, std::nullopt, false, false);
    ASSERT_EQ(0, dpf.set_reader(nullptr, null_yield));
    ASSERT_EQ(0, dpf.get_filter()->flush());
    ASSERT_EQ(0, dpf.finalize_attrs(dst_attrs));
    auto got_ck = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_CKSUM);
    auto got_sys = rgw::putobj::decode_attr_cksum(dst_attrs, RGW_ATTR_SYS_CKSUM);
    ASSERT_TRUE(got_ck && rgw::cksum::equal_digest(*got_ck, empty_sha256));
    ASSERT_TRUE(got_sys && rgw::cksum::equal_digest(*got_sys, empty_crc64));
  }
}
