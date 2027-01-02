// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_GLOBAL_SIGNAL_HANDLER_H
#define CEPH_GLOBAL_SIGNAL_HANDLER_H

#include <signal.h>
#include "acconfig.h"
#include <map>
#include <string>

typedef void (*signal_handler_t)(int);
namespace ceph {
struct BackTrace;
}

#if defined(HAVE_SIGDESCR_NP)
# define sig_str(signum) sigdescr_np(signum)
#elif defined(HAVE_REENTRANT_STRSIGNAL)
# define sig_str(signum) strsignal(signum)
#else
# define sig_str(signum) sys_siglist[signum]
#endif

void install_sighandler(int signum, signal_handler_t handler, int flags);

// handles SIGHUP
void sighup_handler(int signum);

// Install the standard Ceph signal handlers
void install_standard_sighandlers(void);


/// initialize async signal handler framework
void init_async_signal_handler();

/// shutdown async signal handler framework. Set the default action of
/// each signal that still has a callback, and remove the callback.
void shutdown_async_signal_handler();

/// queue an async signal. The signal must have a callback.
void queue_async_signal(int signum);

/// install a safe, async, callback for the given signal. The callback
/// runs on the signal thread, with no lock held. It can register and
/// unregister callbacks. A second registration replaces the callback.
void register_async_signal_handler(int signum, signal_handler_t handler);
/// as above, but the second signal has the default action.
void register_async_signal_handler_oneshot(int signum, signal_handler_t handler);

/// uninstall a safe async signal callback. Set the default action of the
/// signal. Then wait until no callback runs, unless a callback calls this
/// function.
void unregister_async_signal_handler(int signum, signal_handler_t handler);

void generate_crash_dump(char *base,
			 const ceph::BackTrace& bt,
			 std::map<std::string,std::string> *extra = 0);

#endif
