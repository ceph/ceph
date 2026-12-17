===============
Signal Handling
===============

This document describes how Ceph handles POSIX signals. It is for
developers who change the signal code, or who register a callback for a
signal. The code is in ``src/global/signal_handler.h`` and
``src/global/signal_handler.cc``.

Scope
=====

The code in this document applies to programs that call ``global_init()``:
the daemons and the command-line tools. ``global_init()`` installs the
fatal signal handlers when the option :confval:`fatal_signal_handlers` is
set, and starts the ``crash_handler`` thread.

The client libraries (``librados``, ``libcephfs`` and ``librbd``) do not
call ``global_init()``. They install no signal handler, change no signal
mask and start no signal thread. The program that uses the library owns
its signals.

``librgw`` is the exception. It calls ``global_init()`` in its host
process, for example NFS-Ganesha. The host process thus gets the fatal
signal handlers, the ``crash_handler`` thread and the four file
descriptors of its pipes. ``librgw`` also starts the signal thread.

Crimson has its own fatal signal handler in
``src/crimson/common/fatal_signal.cc``. Windows has its own code in
``src/global/signal_handler_win32.cc``. This document does not describe
them.

Ceph sorts signals into two groups:

- *Asynchronous signals*, for example ``SIGHUP``, ``SIGTERM``, ``SIGINT``
  and ``SIGUSR1``. Another process or the user sends them. The program
  continues after the signal.
- *Fatal signals*: ``SIGSEGV``, ``SIGABRT``, ``SIGBUS``, ``SIGILL``,
  ``SIGFPE``, ``SIGXCPU``, ``SIGXFSZ`` and ``SIGSYS``. The process writes a
  crash report and ends.

Asynchronous Signals
====================

How the dispatch works
----------------------

The signal handler does not call the callback. It only writes one record
into a pipe. The record holds the signal number and the ``siginfo_t`` of
the signal. The thread ``signal_handler`` reads the records and calls the
registered callbacks in a normal context.

The pipe does not block. When the pipe is full, the handler sets the bit
of the signal in a pending set, and then tries to write a wake record. The
thread examines the pending set and calls the callbacks of each signal in
it. Thus the thread merges several instances of one signal, as the kernel
does for a standard signal. A merged signal has ``SI_USER`` as its code,
and ``0`` as its sender PID and user.

The process opens the pipe at the first call of
``init_async_signal_handler()``, and never closes it. A child of
``fork()`` does not write into the pipe of its parent. If a signal comes
to a child that did not call ``exec()``, the handler sets the default
action and sends the signal again. A child that starts the signal thread
opens its own pipe.

The handler is installed without ``SA_RESTART``. A system call that a
signal interrupts fails with ``EINTR``. Some callers depend on this
behavior.

The API
-------

The old functions keep one callback for each signal:

- ``init_async_signal_handler()`` starts the signal thread.
- ``shutdown_async_signal_handler()`` stops the thread. It sets the default
  action of each signal that still has a callback, and removes the
  callback.
- ``register_async_signal_handler(signum, handler)`` installs a callback.
  A second registration for the same signal replaces the callback.
- ``register_async_signal_handler_oneshot(signum, handler)`` installs a
  callback for one signal. The second signal has the default action.
- ``unregister_async_signal_handler(signum, handler)`` removes the
  callback.
- ``queue_async_signal(signum)`` sends a signal to the signal thread as
  if the process received it. The signal must have a callback.

The namespace ``ceph::async_signal`` allows several callbacks for each
signal. Its callback gets a ``ceph::async_signal::info`` with the signal
number and the ``si_code``, ``si_pid`` and ``si_uid`` of the signal:

- ``add_handler(signum, cb)`` adds a persistent callback.
- ``add_oneshot_handler(signum, cb)`` adds a callback with the mode
  oneshot.
- Each function returns a ``registration`` object. The destructor of the
  object, or ``registration::reset()``, removes the callback.

The two APIs use the same list of callbacks for each signal.

Example:

.. code-block:: cpp

   #include "global/signal_handler.h"

   class Daemon {
     ceph::async_signal::registration sighup_reg;

   public:
     void init() {
       sighup_reg = ceph::async_signal::add_handler(
         SIGHUP, [this](const ceph::async_signal::info& i) {
           reopen_logs();
         });
     }
     // The destructor of sighup_reg removes the callback.
   };

Rules for a callback
--------------------

- The callback runs on the signal thread, in a normal context, with no
  lock of the signal code held. It can allocate memory, take locks and
  write to the log.
- The callback can add and remove callbacks, also for its own signal.
- The callback must not call ``shutdown_async_signal_handler()``.
- Do not block for a long time in a callback. The signal thread calls one
  callback at a time. A long callback delays the callbacks of all signals.
- The signal thread calls the callbacks of a signal in the order of their
  registration.
- When the thread starts to dispatch a signal, it keeps a list of the
  callbacks to call. A callback that is added after that time is not called
  for that signal. A callback that is removed before its call is not
  called.
- The removal of a callback in a different thread waits until the
  callback call that runs at that time returns. That call can belong to
  any signal, not only to the removed callback. This applies to the
  destructor of a ``registration``, to ``registration::reset()`` and to
  ``unregister_async_signal_handler()``. Thus the captured state of the
  callback is safe to destroy after the removal.
- Do not remove a callback while you hold a lock that any callback takes.
  The removal can wait for that callback, and the callback waits for the
  lock: a deadlock.
- A removal on the signal thread does not wait, because the thread cannot
  wait for itself. A callback that removes itself continues to its end.
- The mode oneshot belongs to the signal, because it is the flag
  ``SA_RESETHAND`` of ``sigaction()``. All callbacks of a signal must use
  the same mode. A registration that does not agree with the mode of the
  other callbacks of the signal stops the process. With oneshot, the first
  signal calls all callbacks, and the second signal has the default action.
- ``shutdown_async_signal_handler()`` must not run at the same time as a
  registration or a removal in a different thread.

The log gets one line for each received signal that has a callback.

Fatal Signals
=============

Overview
--------

A fatal signal can occur at any point in the program, for example while the
crashed thread holds the lock of the memory allocator or a log lock. The
fatal signal handler thus does only async-signal-safe work on the crashed
thread. A separate thread, ``crash_handler``, writes the crash report in a
normal context. ``global_init()`` starts that thread when
:confval:`fatal_signal_handlers` is set. The ``crash_handler`` thread
blocks all signals while it waits for a request. For a request, it opens
the fatal signals after it writes the first line of the report.

The hand-off between the two threads::

   crashed thread (signal context)        crash_handler thread
   -------------------------------        --------------------
   1. claim the crash
   2. write a request record  --pipe-->   write the first line to stderr
                                          open the fatal signals
                                          remove the pid file
   3. capture the stack frames
      write a frames record   --pipe-->   (waits at most 5 s for frames)
                                          symbolize the frames
                                          write the backtrace to stderr
                                          write the crash dump
                                          write the recent log events
   4. wait for the answer     <--pipe--   write the answer
      (at most fatal_signal_
       handler_timeout)
   5. end the process                     (after 2 s, end the process)

The crashed thread
------------------

The handler does these steps on the crashed thread:

#. It claims the crash, with the fatal signals blocked. Only one thread of
   a process writes a crash report. A child of ``fork()`` ignores the claim
   of its parent.
#. If a ``crash_handler`` thread runs in this process, the handler writes a
   request record into the request pipe.
#. It opens the fatal signals, and captures the stack frames with
   ``ceph::ClibBackTrace::capture()``. Then it writes a frames record. If
   the capture faults, the handler continues with no frames.
#. It waits for one byte on the answer pipe, at most
   :confval:`fatal_signal_handler_timeout` seconds. The byte tells if the
   report is complete, or if a fatal signal stopped it.
#. After the timeout, after the answer "failed", or in degraded mode, it
   writes to stderr the parts of the report that are missing: the first
   line and the raw stack frames of ``backtrace_symbols_fd()``. It writes
   only when ``poll()`` shows that stderr does not block.
#. It ends the process. After an I/O error (``EIO``), it calls
   ``_exit(EIO)`` with no core dump. Otherwise it sets the default action
   of the signal and sends the same signal again. If the default action
   does not end the process, for example in PID 1 of a container, it calls
   ``_exit(1)``.

The ``crash_handler`` thread
----------------------------

For each request, the ``crash_handler`` thread does these steps:

#. It writes the first line, ``*** Caught signal (...) **``, to stderr
   with ``write()``.
#. It opens the fatal signals, before it does work that can fault.
#. It removes the pid file.
#. It waits for the frames, at most 5 seconds. Without the frames, the
   report has no backtrace.
#. It symbolizes the frames and writes the backtrace to stderr.
#. It writes the crash dump into a new directory in ``crash_dir``. The
   directory gets the file ``meta`` (JSON), the file ``log`` and the file
   ``done``.
#. It writes the recent log events to the log and to the ``log`` file of
   the crash dump. It skips the log when the crashed thread holds a log
   lock.
#. It writes the answer to the crashed thread.
#. If the process does not end in 2 seconds, it ends the process itself.

Time limits
-----------

- :confval:`fatal_signal_handler_timeout` (default 60 seconds): the time
  that the crashed thread waits for the report. A change applies at run
  time.
- 5 seconds: the time that the ``crash_handler`` thread waits for the
  frames.
- 2 seconds: the time that the ``crash_handler`` thread waits for the end
  of the process after the report.

When a fatal signal stops the report on the ``crash_handler`` thread, the
crashed thread ends the process when it gets the answer "failed". If the
process still runs 7 seconds (5 + 2) after that answer, the
``crash_handler`` thread ends it by the signal of the crashed thread.

Degraded mode
-------------

The handler uses *degraded mode* when no ``crash_handler`` thread runs in
the process. This occurs:

- in a child of a ``fork()`` that did not follow ``global_init_prefork()``,
  for example a child that will call ``exec()``. The thread of the
  parent does not exist in the child;
- in the parent of the daemon fork, after ``global_init_prefork()``
  stopped the thread. Only the child calls
  ``global_init_postfork_start()``, which starts the thread again;
- before the thread starts, and after it stops;
- after the thread stopped because it could not read its pipe;
- when the thread cannot open its pipes, for example because the process
  has no free file descriptor. The log then gets an error line.

In degraded mode, the crashed thread writes the first line and the raw
stack frames to stderr. It writes no crash dump, and does not remove the
pid file.

Other cases
-----------

- A second thread that crashes while a different thread owns the crash
  waits until the process ends. It does not return from the handler,
  because a return would execute the faulting instruction again.
- A fatal signal on the ``crash_handler`` thread during a report stops
  the report. Examples are ``abort()`` or a fault in ``malloc()`` on a
  corrupt heap. The handler on the ``crash_handler`` thread writes the
  answer "failed" and waits, with the fatal signals blocked. It writes
  nothing to stderr. The crashed thread then writes the missing parts of
  the report, as after its timeout, and ends the process by its own
  signal. It does not wait for its timeout.
- If the process still runs 7 seconds after the answer "failed", the
  ``crash_handler`` thread ends it by the signal of the crashed thread.
  This occurs when the crashed thread is stopped in ``backtrace()``, or
  when the ``crash_handler`` thread failed while it held a lock that the
  crashed thread needs, for example the lock of the dynamic loader in
  ``backtrace_symbols_fd()``. A core dump of the crashed thread is not
  cut: the kernel stops all other threads when a core dump starts.
- A fatal signal from a different process can come to the
  ``crash_handler`` thread while it writes a report. The report then also
  stops, and the crashed thread writes the missing parts.
- The ``crash_handler`` thread blocks all signals while it waits for a
  request. A synchronous fault there, for example ``SIGSEGV``, thus ends
  the process by the default action of the kernel, with no output. A
  fatal signal from ``pthread_kill()`` waits until the thread opens the
  fatal signals for the next request, and then stops that report.
  ``abort()`` can reach the handler on the idle thread, if the C library
  opens ``SIGABRT`` before it raises it. The handler then uses degraded
  mode, as on any other thread.
- Only one ``CephContext`` at a time owns the ``crash_handler`` thread. A
  fork watcher stops the thread before the daemon fork and starts it again
  in the child. The destructor of the ``CephContext`` stops it.

Rules for Code in the Fatal Signal Handler
==========================================

Follow these rules when you change code that runs on the crashed thread:

- Call only async-signal-safe functions. The exceptions are:

  - ``backtrace()``, after ``ceph::ClibBackTrace::prime()``.
    ``install_standard_sighandlers()`` calls ``prime()``, so that the lazy
    load of ``libgcc_s`` does not occur in the handler.
  - ``backtrace_symbols_fd()``, only when the report does not have the
    frames: in degraded mode, after the timeout, or after the answer
    "failed".
  - On platforms other than Linux, the function that reads the thread
    name.

- Do not allocate memory, take a lock, write to the log or read the
  configuration.
- Use ``ceph::signal_safe::text`` and the other helpers of
  ``src/common/signal_safe.h`` to make text. Do not use ``snprintf()``,
  ``strsignal()`` or iostreams. Write the text with ``safe_write()``.
- Use only stack memory and static lock-free atomics.
- Do not use ``ceph_assert()``.

Put all other work into the ``crash_handler`` thread.

Limits
======

- ``backtrace()`` and ``backtrace_symbols_fd()`` use the lock of the
  dynamic loader. A crash while a different thread holds that lock can
  stop the capture. The ``crash_handler`` thread then writes a report with
  no backtrace, and ends the process.
- If the crashed thread holds a lock that the report needs, for example
  the lock of the allocator or the stdio lock, the report stops. The
  process ends at the timeout. The crashed thread writes the raw frames,
  and the crash directory gets no complete entry.
- If the crashed thread is stopped in ``backtrace()`` and the
  ``crash_handler`` thread waits for all time for a lock, with no fatal
  signal, nothing ends the process.
- The record of the holder of a log lock is not exact. In three short
  windows, a thread holds a log lock but the record does not name it:
  after the lock and before the record, after a condition wait and before
  the record, and after the record of 0 and before the release. If the
  crashed thread stops in such a window, the report waits for the log lock
  until the timeout of the crashed thread.
- The signal thread continues to call callbacks while the crashed thread
  waits for the report. A callback that ends the process ends it with its
  own exit status, and the report is lost. For example, the ``SIGTERM``
  callback of ``ceph-mgr`` calls ``_exit(0)``.
- The ``crash_handler`` thread writes the first line to stderr with a
  blocking write, before the crash dump. If stderr never drains, the crash
  dump is lost, and the process ends at the timeout.
- Lazy binding does not change. The first call of a function through the
  PLT in the handler can enter the dynamic loader.
- The handler uses no alternate signal stack. A stack overflow gives no
  report.
- The log lines of the report carry the thread id of the ``crash_handler``
  thread in their prefix. The text of the report names the crashed thread.
- The handler captures the frames itself, and the report skips the frame
  of the handler. The first frame of the report is the signal trampoline.
  Debug builds no longer print the frame of the handler first.

Tests
=====

- ``unittest_signals`` tests the asynchronous signal handler and the
  ``ceph::async_signal`` API.
- ``unittest_fatal_signal`` crashes child processes and examines the
  crash report, the crash directory and how each child ended. It replaces
  the global ``operator new``, thus it is a separate program.
- ``unittest_thread_name`` tests the thread name that the kernel gets.

No test covers a fatal signal on the idle ``crash_handler`` thread. That
test needs a hook in the production code that makes the idle thread fault
or call ``abort()``.

To check that a test finds a defect, put the defect into the handler, for
example an allocation on the crashed thread, and make sure that a test
fails.
