/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

#include <dispenso/detail/backoff.h>
#include <dispenso/task_set.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

using dispenso::detail::Backoff;

// With no budget, pause() falls back within a few clock checks.
TEST(Backoff, ZeroBudgetFallsBack) {
  Backoff backoff(0);
  int fallbacks = 0;
  for (uint32_t i = 0; i < 3 * Backoff::kCheckEvery; ++i) {
    backoff.pause([&]() { ++fallbacks; });
  }
  EXPECT_GT(fallbacks, 0);
}

// A budget far longer than the test spins only, and once past the budget every pause falls back.
TEST(Backoff, SpinsForItsBudgetThenFallsBack) {
  constexpr auto kBudget = std::chrono::milliseconds(100);
  Backoff backoff(std::chrono::duration_cast<std::chrono::nanoseconds>(kBudget).count());
  int fallbacks = 0;
  for (uint32_t i = 0; i < 4 * Backoff::kCheckEvery; ++i) {
    backoff.pause([&]() { ++fallbacks; });
  }
  EXPECT_EQ(fallbacks, 0);

  const auto start = std::chrono::steady_clock::now();
  while (fallbacks == 0) {
    backoff.pause([&]() { ++fallbacks; });
    ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(30));
  }
  for (int i = 0; i < 10; ++i) {
    backoff.pause([&]() { ++fallbacks; });
  }
  EXPECT_EQ(fallbacks, 11);
}

// The default fallback (yield) keeps going until the condition holds.
TEST(Backoff, DefaultFallbackWaitsForCondition) {
  std::atomic<bool> ready(false);
  std::thread setter([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ready.store(true, std::memory_order_release);
  });
  Backoff backoff(1000);
  while (!ready.load(std::memory_order_acquire)) {
    backoff.pause();
  }
  setter.join();
  EXPECT_TRUE(ready.load());
}

// Mutual exclusion under contention, with critical sections long enough that waiters run past the
// spin budget and yield.
TEST(ByteLock, MutualExclusion) {
  dispenso::detail::ByteLock lock;
  const int threads =
      std::min(16, std::max(4, static_cast<int>(std::thread::hardware_concurrency())));
  constexpr int kIters = 2000;
  int count = 0;
  std::atomic<int> inside(0);
  std::atomic<bool> overlapped(false);
  std::vector<std::thread> workers;
  for (int t = 0; t < threads; ++t) {
    workers.emplace_back([&, t]() {
      for (int i = 0; i < kIters; ++i) {
        lock.lock();
        if (inside.fetch_add(1, std::memory_order_relaxed) != 0) {
          overlapped.store(true, std::memory_order_relaxed);
        }
        ++count;
        if ((i + t) % 64 == 0) {
          std::this_thread::sleep_for(std::chrono::microseconds(50));
        }
        inside.fetch_sub(1, std::memory_order_relaxed);
        lock.unlock();
      }
    });
  }
  for (auto& w : workers) {
    w.join();
  }
  EXPECT_FALSE(overlapped.load());
  EXPECT_EQ(count, threads * kIters);
}
