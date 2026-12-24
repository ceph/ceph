// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
#pragma once

#include "Actors.h"

namespace client_ops {

/// Headers, directories, groups, mirroring and journals
void add_rbd_meta_actors(std::vector<ActorType>& types);

} // namespace client_ops
