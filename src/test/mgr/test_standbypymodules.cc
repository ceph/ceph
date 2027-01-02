// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "TestMgr.h"
#include "common/Finisher.h"
#include "mgr/StandbyPyModules.h"

::testing::Environment* const python_env =
    ::testing::AddGlobalTestEnvironment(new PythonEnv);

class StandbyPyModulesTest : public PyModuleRunnerTestHelper {
public:
  MgrMap mgr_map;
  PyModuleConfig module_config;

  void set_standby_class(PyModule& mod, const char *code) {
    Gil gil(mod.pMyThreadState, true);
    mod.pStandbyClass = define_class(code, "Standby");
  }

  void start_and_shutdown(const PyModuleRef& mod) {
    Finisher finisher(cct.get());
    finisher.start();
    {
      StandbyPyModules standby_modules(
          mgr_map, module_config, clog, *mc, finisher);
      standby_modules.start_one(mod);
      finisher.wait_for_empty();
      standby_modules.shutdown();
    }
    // only stop the finisher once its user is gone
    finisher.stop();
  }

  // Return the string `Standby.calls`, and drop the reference to the class.
  std::string take_calls(PyModule& mod) {
    Gil gil(mod.pMyThreadState, true);
    std::string out;
    PyObject *calls = PyObject_GetAttrString(mod.pStandbyClass, "calls");
    if (calls && PyUnicode_Check(calls)) {
      out = PyUnicode_AsUTF8(calls);
    }
    Py_XDECREF(calls);
    PyErr_Clear();
    Py_CLEAR(mod.pStandbyClass);
    return out;
  }
};

TEST_F(StandbyPyModulesTest, GetActiveUri) {
  mgr_map.services["test_module"] = "http://127.0.0.1:9283/";
  StandbyPyModuleState state(module_config, *mc);
  state.set_mgr_map(mgr_map);

  StandbyPyModule module(state, make_test_module("test_module"), clog);
  EXPECT_EQ(module.get_active_uri(), "http://127.0.0.1:9283/");
  StandbyPyModule other(state, make_test_module("other"), clog);
  EXPECT_EQ(other.get_active_uri(), "");
}

TEST_F(StandbyPyModulesTest, GetConfigOnlySeesOwnKeys) {
  module_config.config["mgr/test_module/port"] = "9283";
  module_config.config["mgr/other/secret"] = "x";
  StandbyPyModuleState state(module_config, *mc);

  StandbyPyModule module(state, make_test_module("test_module"), clog);
  std::string value;
  EXPECT_TRUE(module.get_config("port", &value));
  EXPECT_EQ(value, "9283");
  EXPECT_FALSE(module.get_config("secret", &value));
}

TEST_F(StandbyPyModulesTest, StartServeShutdown) {
  auto mod = make_test_module("test_module");
  set_standby_class(*mod, R"(
import time
class Standby:
    calls = ''
    stopping = False
    def __init__(self, name, capsule):
        Standby.calls += 'init:' + name
    def serve(self):
        while not self.stopping:
            time.sleep(0.001)
        Standby.calls += ' served'
    def shutdown(self):
        self.stopping = True
)");
  ASSERT_NE(mod->pStandbyClass, nullptr);

  start_and_shutdown(mod);

  // shutdown() must have stopped serve() and joined its thread.
  EXPECT_EQ(take_calls(*mod), "init:test_module served");
  EXPECT_FALSE(mod->is_failed());
}

TEST_F(StandbyPyModulesTest, ConstructorExceptionIsNotFatal) {
  auto mod = make_test_module("test_module");
  set_standby_class(*mod, R"(
class Standby:
    calls = ''
    def __init__(self, name, capsule):
        Standby.calls += 'init'
        raise RuntimeError('nope')
    def serve(self):
        Standby.calls += ' served'
)");
  ASSERT_NE(mod->pStandbyClass, nullptr);

  start_and_shutdown(mod);

  EXPECT_EQ(take_calls(*mod), "init");
}
