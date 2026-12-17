/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

#include <dlfcn.h>

#include <cstdint>

#include <gtest/gtest.h>

// This executable links neither dispenso nor the module, so dlopen() loads both, as it loads a
// plugin or a Python extension. A shared object with an initial-exec TLS access needs its whole TLS
// block in static TLS, and too little is left for objects loaded with dlopen() to hold dispenso's
// or the module's.
TEST(Dlopen, ModuleUsingDispenso) {
  void* module = dlopen(DISPENSO_DLOPEN_MODULE, RTLD_NOW | RTLD_LOCAL);
  ASSERT_NE(module, nullptr) << dlerror();
  auto run = reinterpret_cast<int64_t (*)(int64_t)>(dlsym(module, "dispensoDlopenModuleRun"));
  ASSERT_NE(run, nullptr) << dlerror();
  EXPECT_EQ(run(1000), int64_t{1000} * 999 / 2);
  // Not closed: the pool threads the module started keep running dispenso's code.
}
