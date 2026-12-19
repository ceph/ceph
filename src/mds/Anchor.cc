// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "mds/Anchor.h"

#include "common/Formatter.h"
#include "include/denc.h"

#include <dirent.h> // for DT_DIR

void Anchor::encode(bufferlist &bl) const
{
  ENCODE_START(3, 1, bl);
  encode(std::tuple{
    ino,
    dirino,
  }, bl, 0);
  encode(d_name, bl);
  encode(d_type, bl);
  encode(frags, bl);
  encode(client_writeable, bl);
  ENCODE_FINISH(bl);
}

void Anchor::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(3, bl);
  decode(ino, bl);
  decode(dirino, bl);
  decode(d_name, bl);
  decode(d_type, bl);
  if (struct_v >= 2)
    decode(frags, bl);
  // older encodings do not say: assume a writer may have a client range
  if (struct_v >= 3)
    decode(client_writeable, bl);
  else
    client_writeable = true;
  DECODE_FINISH(bl);
}

void Anchor::dump(Formatter *f) const
{
  f->dump_unsigned("ino", ino);
  f->dump_unsigned("dirino", dirino);
  f->dump_string("d_name", d_name);
  f->dump_unsigned("d_type", d_type);
  f->dump_bool("client_writeable", client_writeable);
}

std::list<Anchor> Anchor::generate_test_instances()
{
  std::list<Anchor> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().ino = 1;
  ls.back().dirino = 2;
  ls.back().d_name = "hello";
  ls.back().d_type = DT_DIR;
  ls.emplace_back();
  ls.back().ino = 3;
  ls.back().dirino = 2;
  ls.back().d_name = "file";
  ls.back().d_type = DT_REG;
  ls.back().client_writeable = true;
  return ls;
}

std::ostream& operator<<(std::ostream& out, const Anchor &a)
{
  return out << "a(" << a.ino << " " << a.dirino << "/'" << a.d_name << "' " << a.d_type << ")";
}
