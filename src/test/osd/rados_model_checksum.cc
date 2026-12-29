// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#include "rados_model_checksum.h"

bool read_checksum_matches(const bufferlist& read_data,
			   int checksum_retval,
			   const bufferlist& checksum_bl,
			   uint32_t *decoded_crc)
{
  if (checksum_retval != 0) {
    return false;
  }
  try {
    auto bl_it = checksum_bl.cbegin();
    uint32_t csum_count = 0;
    decode(csum_count, bl_it);
    if (read_data.length() == 0) {
      if (csum_count != 0) {
        return false;
      }
      if (decoded_crc) {
        *decoded_crc = 0;
      }
      return true;
    }
    if (csum_count != 1) {
      return false;
    }
    uint32_t checksum = 0;
    decode(checksum, bl_it);
    if (checksum != read_data.crc32c(-1)) {
      return false;
    }
    if (decoded_crc) {
      *decoded_crc = checksum;
    }
    return true;
  } catch (const buffer::error &) {
    return false;
  }
}