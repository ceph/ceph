// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <cerrno>

#include "TestMgr.h"
#include "mgr/PyModuleRunner.h"

::testing::Environment* const python_env =
    ::testing::AddGlobalTestEnvironment(new PythonEnv);

// Runs an instance of the class `Module`, as ActivePyModule::load() and
// StandbyPyModule::load() do for real modules.
class TestRunner : public PyModuleRunner {
public:
  using PyModuleRunner::PyModuleRunner;
  using PyModuleRunner::is_dead;

  void load(const char *code) {
    Gil gil(py_module->pMyThreadState, true);
    PyObject *cls = PyModuleRunnerTestHelper::define_class(code, "Module");
    ASSERT_NE(cls, nullptr);
    pClassInstance = PyObject_CallNoArgs(cls);
    Py_DECREF(cls);
    ASSERT_NE(pClassInstance, nullptr);
  }

  long get_attr(const char *name) {
    Gil gil(py_module->pMyThreadState, true);
    PyObject *attr = PyObject_GetAttrString(pClassInstance, name);
    long v = attr ? PyLong_AsLong(attr) : -1;
    Py_XDECREF(attr);
    PyErr_Clear();
    return v;
  }
};

TEST_F(PyModuleRunnerTestHelper, NamesAndTid) {
  // Thread names are limited to 15 characters.
  PyModuleRunner runner(make_test_module("a_module_with_a_long_name"), clog);
  EXPECT_EQ(runner.get_name(), "a_module_with_a_long_name");
  EXPECT_STREQ(runner.get_thread_name(), "a_module_with_a");

  EXPECT_EQ(runner.get_native_tid(), 0);
  runner.set_native_tid(4242);
  EXPECT_EQ(runner.get_native_tid(), 4242);
}

TEST_F(PyModuleRunnerTestHelper, ServeAndShutdown) {
  auto mod = make_test_module("test_module");
  TestRunner runner(mod, clog);
  runner.load(R"(
class Module:
    served = 0
    stopped = 0
    def serve(self):
        self.served += 1
    def shutdown(self):
        self.stopped += 1
)");
  ASSERT_FALSE(HasFatalFailure());

  EXPECT_EQ(runner.serve(), 0);
  EXPECT_EQ(runner.get_attr("served"), 1);
  EXPECT_FALSE(runner.is_dead());

  runner.shutdown();
  EXPECT_EQ(runner.get_attr("stopped"), 1);
  EXPECT_TRUE(runner.is_dead());
  EXPECT_FALSE(mod->is_failed());
}

TEST_F(PyModuleRunnerTestHelper, ServeExceptionFailsModule) {
  auto mod = make_test_module("test_module");
  TestRunner runner(mod, clog);
  runner.load(R"(
class Module:
    def serve(self):
        raise RuntimeError('boom')
)");
  ASSERT_FALSE(HasFatalFailure());

  EXPECT_EQ(runner.serve(), -EINVAL);
  EXPECT_TRUE(mod->is_failed());
  // this is what the MGR_MODULE_ERROR health check shows
  EXPECT_NE(mod->get_error_string().find("boom"), std::string::npos)
      << mod->get_error_string();
}

TEST_F(PyModuleRunnerTestHelper, ShutdownExceptionIsNotFatal) {
  auto mod = make_test_module("test_module");
  TestRunner runner(mod, clog);
  runner.load(R"(
class Module:
    def shutdown(self):
        raise RuntimeError('boom')
)");
  ASSERT_FALSE(HasFatalFailure());

  runner.shutdown();
  EXPECT_TRUE(runner.is_dead());
  EXPECT_FALSE(mod->is_failed());
}
