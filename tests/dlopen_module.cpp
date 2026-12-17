/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

#include <atomic>
#include <cstdint>

#include <dispenso/parallel_for.h>

// Thread-local state of the module's own, as most real modules have: if the module reached
// dispenso's slots with initial-exec, this would need static TLS too.
static thread_local int64_t callsOnThisThread[512];

extern "C" __attribute__((visibility("default"))) int64_t dispensoDlopenModuleRun(int64_t n) {
  std::atomic<int64_t> sum(0);
  dispenso::parallel_for(int64_t{0}, n, [&sum](int64_t i) {
    ++callsOnThisThread[i % 512];
    sum.fetch_add(i, std::memory_order_relaxed);
  });
  return sum.load();
}
