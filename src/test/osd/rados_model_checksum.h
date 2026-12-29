// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once

#include "include/buffer.h"

bool read_checksum_matches(const bufferlist& read_data,
			   int checksum_retval,
			   const bufferlist& checksum_bl,
			   uint32_t *decoded_crc = nullptr);