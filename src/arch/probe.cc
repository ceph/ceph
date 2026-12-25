// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "arch/probe.h"

#include "arch/intel.h"
#include "arch/arm.h"
#if defined(__powerpc__) || defined(__ppc__)
#include "arch/ppc.h"
#endif
#include "arch/s390x.h"
#include "arch/riscv.h"

int ceph_arch_probe(void)
{
  if (ceph_arch_probed)
    return 1;
#if defined(__i386__) || defined(__x86_64__)
  ceph_arch_intel_probe();
#elif defined(__arm__) || defined(__aarch64__)
  ceph_arch_arm_probe();
#elif defined(__powerpc__) || defined(__ppc__)
  ceph_arch_ppc_probe();
#elif defined(__riscv)
  ceph_arch_riscv_probe();
#elif defined(__s390__)
  ceph_arch_s390x_probe();
#endif
  ceph_arch_probed = 1;
  return 1;
}

// do this once using the magic of c++.
int ceph_arch_probed = ceph_arch_probe();
