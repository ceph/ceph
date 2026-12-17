/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Dongdong Tao <dongdong.tao@canonical.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef BPF_UTILS_H
#define BPF_UTILS_H

static __always_inline __u32 get_pid() {
  __u64 pid_tgid = bpf_get_current_pid_tgid();
  __u32 pid = pid_tgid >> 32;
  return pid;
}

// Fetch register value from pt_regs based on DWARF register number
// Note: switch case is not supported well by eBPF, we'll run into
// "unable to dereference modified ctx" error, so we use if-else chain
static __always_inline __u64 fetch_register(const struct pt_regs *const ctx, int reg) {
  __u64 v = 0;

#if defined(__TARGET_ARCH_x86)
  // x86_64 DWARF register mapping
  if (reg == 0)
    v = ctx->rax;
  else if (reg == 1)
    v = ctx->rdx;
  else if (reg == 2)
    v = ctx->rcx;
  else if (reg == 3)
    v = ctx->rbx;
  else if (reg == 4)
    v = ctx->rsi;
  else if (reg == 5)
    v = ctx->rdi;
  else if (reg == 6)
    v = ctx->rbp;
  else if (reg == 7)
    v = ctx->rsp;
  else if (reg == 8)
    v = ctx->r8;
  else if (reg == 9)
    v = ctx->r9;
  else if (reg == 10)
    v = ctx->r10;
  else if (reg == 11)
    v = ctx->r11;
  else if (reg == 12)
    v = ctx->r12;
  else if (reg == 13)
    v = ctx->r13;
  else if (reg == 14)
    v = ctx->r14;
  else if (reg == 15)
    v = ctx->r15;
  else
    bpf_printk("unexpected x86_64 register: %d\n", reg);

#elif defined(__TARGET_ARCH_arm64)
  // DWARF numbers x0-x30 as 0-30 and sp as 31, which is exactly the
  // layout of struct user_pt_regs, so the register lives at reg * 8.
  // Read it through bpf_probe_read_kernel: the verifier rejects a
  // direct ctx access with a variable offset. libbpf's usdt.bpf.h
  // reads registers the same way.
  if (reg >= 0 && reg <= 31)
    bpf_probe_read_kernel(&v, sizeof(v), (const char *)ctx + reg * 8);
  else
    bpf_printk("unexpected arm64 register: %d\n", reg);

#else
  #error "Unsupported architecture for fetch_register"
#endif

  return v;
}


// deal with member dereference vf->size > 1
static __noinline __u64 fetch_var_member_addr(__u64 cur_addr, struct VarField *vf) {
  if (vf == NULL) return 0;
  //__u64 cur_addr = fetch_register(ctx, vf->varloc.reg);
  if (cur_addr == 0) return 0;
  // special handling for the first member
  __u64 tmpaddr = 0;
  if (vf->varloc.stack) {
    cur_addr += vf->varloc.offset;
    if (vf->fields[1].pointer) {
      bpf_probe_read_user(&tmpaddr, sizeof(tmpaddr), (void *)cur_addr);
      cur_addr = tmpaddr;
    }
  }
  cur_addr += vf->fields[1].offset;

  if (2 >= vf->size) return cur_addr;
  if (vf->fields[2].pointer) {
    bpf_probe_read_user(&tmpaddr, sizeof(tmpaddr), (void *)cur_addr);
    cur_addr = tmpaddr + vf->fields[2].offset;
  } else {
    cur_addr += vf->fields[2].offset;
  }

  if (3 >= vf->size) return cur_addr;
  if (vf->fields[3].pointer) {
    bpf_probe_read_user(&tmpaddr, sizeof(tmpaddr), (void *)cur_addr);
    cur_addr = tmpaddr + vf->fields[3].offset;
  } else {
    cur_addr += vf->fields[3].offset;
  }

  if (4 >= vf->size) return cur_addr;
  if (vf->fields[4].pointer) {
    bpf_probe_read_user(&tmpaddr, sizeof(tmpaddr), (void *)cur_addr);
    cur_addr = tmpaddr + vf->fields[4].offset;
  } else {
    cur_addr += vf->fields[4].offset;
  }

  if (5 >= vf->size) return cur_addr;
  if (vf->fields[5].pointer) {
    bpf_probe_read_user(&tmpaddr, sizeof(tmpaddr), (void *)cur_addr);
    cur_addr = tmpaddr + vf->fields[5].offset;
  } else {
    cur_addr += vf->fields[5].offset;
  }

  if (6 >= vf->size) return cur_addr;
  if (vf->fields[6].pointer) {
    bpf_probe_read_user(&tmpaddr, sizeof(tmpaddr), (void *)cur_addr);
    cur_addr = tmpaddr + vf->fields[6].offset;
  } else {
    cur_addr += vf->fields[6].offset;
  }

  if (7 >= vf->size) return cur_addr;
  if (vf->fields[7].pointer) {
    bpf_probe_read_user(&tmpaddr, sizeof(tmpaddr), (void *)cur_addr);
    cur_addr = tmpaddr + vf->fields[7].offset;
  } else {
    cur_addr += vf->fields[7].offset;
  }

  if (8 >= vf->size) return cur_addr;
  if (vf->fields[8].pointer) {
    bpf_probe_read_user(&tmpaddr, sizeof(tmpaddr), (void *)cur_addr);
    cur_addr = tmpaddr + vf->fields[8].offset;
  } else {
    cur_addr += vf->fields[8].offset;
  }

  if (9 >= vf->size) return cur_addr;
  if (vf->fields[9].pointer) {
    bpf_probe_read_user(&tmpaddr, sizeof(tmpaddr), (void *)cur_addr);
    cur_addr = tmpaddr + vf->fields[9].offset;
  } else {
    cur_addr += vf->fields[9].offset;
  }

  return cur_addr;
}

#endif
