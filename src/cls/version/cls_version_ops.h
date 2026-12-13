// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_VERSION_OPS_H
#define CEPH_CLS_VERSION_OPS_H

#include "cls_version_types.h"
#include "common/ceph_json.h"
#include "include/rados/cls_traits.hpp"

struct cls_version_set_op {
  obj_version objv;

  cls_version_set_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(objv, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(objv, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("objv", objv);
  }

  static std::list<cls_version_set_op> generate_test_instances() {
    std::list<cls_version_set_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().objv.ver = 123;
    o.back().objv.tag = "foo";
    return o;
  }
};
WRITE_CLASS_ENCODER(cls_version_set_op)

struct cls_version_inc_op {
  obj_version objv;
  std::list<obj_version_cond> conds;

  cls_version_inc_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(objv, bl);
    encode(conds, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(objv, bl);
    decode(conds, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("objv", objv);
    encode_json("conds", conds, f);
  }

  static std::list<cls_version_inc_op> generate_test_instances() {
    std::list<cls_version_inc_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().objv.ver = 123;
    o.back().objv.tag = "foo";
    o.back().conds.push_back(obj_version_cond());
    o.back().conds.back().ver.ver = 123;
    o.back().conds.back().ver.tag = "foo";
    o.back().conds.back().cond = VER_COND_GE;
    return o;
  }
};
WRITE_CLASS_ENCODER(cls_version_inc_op)

struct cls_version_check_op {
  obj_version objv;
  std::list<obj_version_cond> conds;

  cls_version_check_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(objv, bl);
    encode(conds, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(objv, bl);
    decode(conds, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("objv", objv);
    encode_json("conds", conds, f);
  }

  static std::list<cls_version_check_op> generate_test_instances() {
    std::list<cls_version_check_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().objv.ver = 123;
    o.back().objv.tag = "foo";
    o.back().conds.push_back(obj_version_cond());
    o.back().conds.back().ver.ver = 123;
    o.back().conds.back().ver.tag = "foo";
    o.back().conds.back().cond = VER_COND_GE;
    return o;
  }
};
WRITE_CLASS_ENCODER(cls_version_check_op)

struct cls_version_read_ret {
  obj_version objv;

  cls_version_read_ret() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(objv, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(objv, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("objv", objv);
  }

  static std::list<cls_version_read_ret> generate_test_instances() {
    std::list<cls_version_read_ret> o;
    o.emplace_back();
    o.emplace_back();
    o.back().objv.ver = 123;
    o.back().objv.tag = "foo";
    return o;
  }
};
WRITE_CLASS_ENCODER(cls_version_read_ret)

namespace cls::version {
struct ClassId {
  static constexpr auto name = "version";
};

namespace method {
constexpr auto set = ClsMethod<RdWrTag,  ClassId>("set");
constexpr auto inc = ClsMethod<RdWrTag,  ClassId>("inc");
constexpr auto inc_read = ClsMethod<RdWrTag, ClassId>("inc_read");
constexpr auto inc_conds = ClsMethod<RdWrTag,  ClassId>("inc_conds");
constexpr auto read = ClsMethod<RdTag,  ClassId>("read");
constexpr auto check_conds = ClsMethod<RdTag,  ClassId>("check_conds");
}
}

#endif
