// -*- mode:C; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * The thread state holding the GIL and its current frame, read from
 * CPython's internal state. This is C because CPython's internal headers
 * don't compile as C++.
 */

#include "patchlevel.h"

#if PY_VERSION_HEX < 0x030F0000 /* checked against CPython 3.9 to 3.14 */

#define Py_BUILD_CORE 1
#include "Python.h"
#include "internal/pycore_runtime.h"

#include <sched.h>

/* NULL if the GIL is free. CPython sets last_holder on every take,
 * including its own thread switches. Needs no GIL; never dereference the
 * result, the thread can exit at any time. This is the main interpreter's
 * GIL, which the mgr's Py_NewInterpreter() subinterpreters share; one
 * with its own GIL would need its own. */
PyThreadState *ceph_gil_holder(void)
{
#if PY_VERSION_HEX >= 0x030D0000
  struct _gil_runtime_state *gil = PyInterpreterState_Main()->ceval.gil;
  if (_Py_atomic_load_int_relaxed(&gil->locked) != 1) {
    return NULL;
  }
  return (PyThreadState *)_Py_atomic_load_ptr_relaxed(&gil->last_holder);
#else
#if PY_VERSION_HEX >= 0x030C0000
  struct _gil_runtime_state *gil = PyInterpreterState_Main()->ceval.gil;
#else
  struct _gil_runtime_state *gil = &_PyRuntime.ceval.gil;
#endif
  if (_Py_atomic_load_relaxed(&gil->locked) != 1) {
    return NULL;
  }
  return (PyThreadState *)_Py_atomic_load_relaxed(&gil->last_holder);
#endif
}

/* CPython's HEAD lock, which guards the interpreter and thread state
 * lists: thread states are added to them without the GIL. Like CPython,
 * take it with the GIL held and without releasing the GIL while waiting;
 * whoever holds it never waits for the GIL. 3.13 doesn't export a lock
 * call that keeps the GIL, so spin there; the lock is only held briefly. */
static void head_lock(void)
{
#if PY_VERSION_HEX >= 0x030D0000
  PyMutex *m = &_PyRuntime.interpreters.mutex;
  for (;;) {
    uint8_t v = _Py_atomic_load_uint8_relaxed(&m->_bits);
    if (!(v & _Py_LOCKED) &&
        _Py_atomic_compare_exchange_uint8(&m->_bits, &v, v | _Py_LOCKED)) {
      return;
    }
    sched_yield();
  }
#else
  PyThread_acquire_lock(_PyRuntime.interpreters.mutex, WAIT_LOCK);
#endif
}

static void head_unlock(void)
{
#if PY_VERSION_HEX >= 0x030D0000
  PyMutex_Unlock(&_PyRuntime.interpreters.mutex);
#else
  PyThread_release_lock(_PyRuntime.interpreters.mutex);
#endif
}

/* With the GIL held: whether ts still exists, and in *frame a new
 * reference to its current frame, NULL without Python frames.
 * Thread states are only deleted with the GIL held (by CPython when
 * a thread exits, and by ~Gil), so once found, ts stays alive while
 * the caller holds the GIL. */
int ceph_live_thread_frame(PyThreadState *ts, PyFrameObject **frame)
{
  int alive = 0;
  head_lock();
  for (PyInterpreterState *i = PyInterpreterState_Head(); i && !alive;
       i = PyInterpreterState_Next(i)) {
    for (PyThreadState *t = PyInterpreterState_ThreadHead(i); t;
         t = PyThreadState_Next(t)) {
      if (t == ts) {
        alive = 1;
        break;
      }
    }
  }
  head_unlock();
  *frame = alive ? PyThreadState_GetFrame(ts) : NULL;
  return alive;
}

#else

/* Not checked against this Python's internals yet: name no holder. */
#include "Python.h"

PyThreadState *ceph_gil_holder(void)
{
  return NULL;
}

int ceph_live_thread_frame(PyThreadState *ts, PyFrameObject **frame)
{
  (void)ts;
  *frame = NULL;
  return 0;
}

#endif
