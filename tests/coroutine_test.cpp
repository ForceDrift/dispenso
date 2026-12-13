/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

#include <dispenso/coroutine/detail/config.h>

#if defined(DISPENSO_HAS_COROUTINES) && DISPENSO_HAS_COROUTINES

#include <dispenso/coroutine/schedule.h>
#include <dispenso/coroutine/sync_wait.h>
#include <dispenso/coroutine/task.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

namespace {

using dispenso::Task;

Task<int> countRuns(int& runs) {
  ++runs;
  co_return 42;
}

Task<int> answer(int v) {
  co_return v;
}

Task<int> threeDeep(int v) {
  const int a = co_await answer(v);
  const int b = co_await answer(a + 1);
  co_return co_await answer(b + 1);
}

#if defined(__cpp_exceptions)
Task<int> throwingValue() {
  throw std::runtime_error("value boom");
  co_return 0;
}
#endif

Task<void> writeValue(int& out) {
  out = 7;
  co_return;
}

#if defined(__cpp_exceptions)
Task<void> throwingVoid() {
  throw std::runtime_error("void boom");
  co_return;
}
#endif

Task<std::unique_ptr<int>> moveOnly() {
  co_return std::make_unique<int>(42);
}

Task<int> deep(int n) {
  if (n == 0) {
    co_return 0;
  }
  co_return (co_await deep(n - 1)) + 1;
}

Task<int>
switchThreads(dispenso::ThreadPool& pool, std::thread::id& before, std::thread::id& after) {
  before = std::this_thread::get_id();
  co_await dispenso::schedule_on(pool, dispenso::ForceQueuingTag());
  after = std::this_thread::get_id();
  co_return 1;
}

Task<int>
nestedSchedule(dispenso::ThreadPool& pool, std::thread::id& first, std::thread::id& second) {
  co_await dispenso::schedule_on(pool, dispenso::ForceQueuingTag());
  first = std::this_thread::get_id();
  co_await dispenso::schedule_on(pool, dispenso::ForceQueuingTag());
  second = std::this_thread::get_id();
  co_return 2;
}

template <typename Awaitable>
Task<std::thread::id> resumeThread(Awaitable awaitable) {
  co_await awaitable;
  co_return std::this_thread::get_id();
}

Task<int> loadedTask(dispenso::ThreadPool& pool, int v) {
  co_await dispenso::schedule_on(pool);
  co_return v + 1;
}

#if defined(__cpp_exceptions)
Task<int> throwingOnPool(dispenso::ThreadPool& pool) {
  co_await dispenso::schedule_on(pool);
  throw std::runtime_error("pool boom");
  co_return 0;
}
#endif

struct NoDefault {
  explicit NoDefault(int v) : value(v) {}
  int value;
};

Task<NoDefault> noDefault() {
  co_return NoDefault{9};
}

Task<void> setFlag(std::atomic<bool>& flag) {
  flag.store(true, std::memory_order_release);
  co_return;
}

TEST(Task, LazyStart) {
  int runs = 0;
  Task<int> task = countRuns(runs);
  EXPECT_EQ(runs, 0);
  EXPECT_EQ(dispenso::sync_wait(std::move(task)), 42);
  EXPECT_EQ(runs, 1);
}

TEST(Task, NeverAwaitedDoesNotRun) {
  int runs = 0;
  {
    Task<int> task = countRuns(runs);
  }
  EXPECT_EQ(runs, 0);
}

TEST(Task, Move) {
  Task<int> first = answer(3);
  Task<int> second = std::move(first);
  EXPECT_EQ(dispenso::sync_wait(std::move(second)), 3);
}

TEST(Task, BoolAndMovedFrom) {
  Task<int> first = answer(1);
  EXPECT_TRUE(static_cast<bool>(first));

  Task<int> second = std::move(first);
  EXPECT_FALSE(static_cast<bool>(first));
  EXPECT_TRUE(static_cast<bool>(second));
  EXPECT_EQ(dispenso::sync_wait(std::move(second)), 1);
}

#if defined(__cpp_exceptions)
TEST(Task, AwaitMovedFrom) {
  Task<int> first = answer(5);
  Task<int> second = std::move(first);
  EXPECT_THROW(dispenso::sync_wait(std::move(first)), std::logic_error);
  EXPECT_EQ(dispenso::sync_wait(std::move(second)), 5);

  std::atomic<bool> flag{false};
  Task<void> voidFirst = setFlag(flag);
  Task<void> voidSecond = std::move(voidFirst);
  EXPECT_THROW(dispenso::sync_wait(std::move(voidFirst)), std::logic_error);
  dispenso::sync_wait(std::move(voidSecond));
  EXPECT_TRUE(flag.load(std::memory_order_acquire));
}
#endif

TEST(Task, NonDefaultConstructibleResult) {
  EXPECT_EQ(dispenso::sync_wait(noDefault()).value, 9);
}

TEST(Task, DetachRunsToCompletion) {
  std::atomic<bool> done{false};
  setFlag(done).detach();

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!done.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  EXPECT_TRUE(done.load(std::memory_order_acquire));
}

TEST(Task, NestedAwait) {
  EXPECT_EQ(dispenso::sync_wait(threeDeep(10)), 12);
}

#if defined(__cpp_exceptions)
TEST(Task, ExceptionPropagation) {
  EXPECT_THROW(dispenso::sync_wait(throwingValue()), std::runtime_error);
}
#endif

TEST(Task, VoidResult) {
  int out = 0;
  dispenso::sync_wait(writeValue(out));
  EXPECT_EQ(out, 7);
}

#if defined(__cpp_exceptions)
TEST(Task, VoidExceptionPropagation) {
  EXPECT_THROW(dispenso::sync_wait(throwingVoid()), std::runtime_error);
}
#endif

TEST(Task, MoveOnlyResult) {
  auto result = dispenso::sync_wait(moveOnly());
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(*result, 42);
}

TEST(Task, DeepChainUsesSymmetricTransfer) {
  // Unoptimized builds may use a stack frame per symmetric transfer.
#if defined(__OPTIMIZE__) || (defined(_MSC_VER) && defined(NDEBUG))
  constexpr int kDepth = 100000;
#else
  constexpr int kDepth = 1000;
#endif
  EXPECT_EQ(dispenso::sync_wait(deep(kDepth)), kDepth);
}

TEST(SyncWait, Value) {
  EXPECT_EQ(dispenso::sync_wait(answer(11)), 11);
}

TEST(SyncWait, Void) {
  int out = 0;
  dispenso::sync_wait(writeValue(out));
  EXPECT_EQ(out, 7);
}

#if defined(__cpp_exceptions)
TEST(SyncWait, ExceptionPropagation) {
  EXPECT_THROW(dispenso::sync_wait(throwingValue()), std::runtime_error);
  EXPECT_THROW(dispenso::sync_wait(throwingVoid()), std::runtime_error);
}
#endif

TEST(SyncWait, MoveOnlyResult) {
  auto result = dispenso::sync_wait(moveOnly());
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(*result, 42);
}

TEST(SyncWait, PoolOverload) {
  dispenso::ThreadPool pool(1);
  std::thread::id before;
  std::thread::id after;

  EXPECT_EQ(dispenso::sync_wait(switchThreads(pool, before, after), pool), 1);
  EXPECT_NE(before, std::this_thread::get_id());
  EXPECT_EQ(after, before);
}

TEST(SyncWait, PoolOverloadResults) {
  dispenso::ThreadPool pool(1);

  EXPECT_EQ(dispenso::sync_wait(answer(11), pool), 11);
  int out = 0;
  dispenso::sync_wait(writeValue(out), pool);
  EXPECT_EQ(out, 7);
  auto result = dispenso::sync_wait(moveOnly(), pool);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(*result, 42);
}

TEST(SyncWait, SharedStateLifetime) {
  dispenso::ThreadPool pool(1);
  for (int i = 0; i < 128; ++i) {
    EXPECT_EQ(dispenso::sync_wait(answer(i), pool), i);
  }
}

#if defined(__cpp_exceptions)
TEST(SyncWait, PoolOverloadExceptionPropagation) {
  dispenso::ThreadPool pool(1);

  EXPECT_THROW(dispenso::sync_wait(throwingValue(), pool), std::runtime_error);
  EXPECT_THROW(dispenso::sync_wait(throwingVoid(), pool), std::runtime_error);
  EXPECT_THROW(dispenso::sync_wait(throwingOnPool(pool), pool), std::runtime_error);
}
#endif

TEST(ScheduleOn, SwitchesThread) {
  dispenso::ThreadPool pool(1);
  std::thread::id before;
  std::thread::id after;

  EXPECT_EQ(dispenso::sync_wait(switchThreads(pool, before, after)), 1);
  EXPECT_EQ(before, std::this_thread::get_id());
  EXPECT_NE(after, std::this_thread::get_id());
}

TEST(ScheduleOn, MayContinueOnCallerOrPool) {
  dispenso::ThreadPool pool(1);
  const auto worker =
      dispenso::sync_wait(resumeThread(dispenso::schedule_on(pool, dispenso::ForceQueuingTag())));
  const auto resumed = dispenso::sync_wait(resumeThread(dispenso::schedule_on(pool)));
  EXPECT_TRUE(resumed == std::this_thread::get_id() || resumed == worker);
}

TEST(ScheduleOn, GlobalForceQueuing) {
  const auto resumed =
      dispenso::sync_wait(resumeThread(dispenso::schedule_on(dispenso::ForceQueuingTag())));
  if (dispenso::globalThreadPool().numThreads() == 0) {
    EXPECT_EQ(resumed, std::this_thread::get_id());
  } else {
    EXPECT_NE(resumed, std::this_thread::get_id());
  }
}

TEST(ScheduleOn, ZeroThreadPoolRunsInline) {
  dispenso::ThreadPool pool(0);
  std::thread::id before;
  std::thread::id after;

  EXPECT_EQ(dispenso::sync_wait(switchThreads(pool, before, after), pool), 1);
  EXPECT_EQ(before, std::this_thread::get_id());
  EXPECT_EQ(after, std::this_thread::get_id());
  EXPECT_EQ(
      dispenso::sync_wait(resumeThread(dispenso::schedule_on(pool))), std::this_thread::get_id());
}

TEST(ScheduleOn, NestedScheduling) {
  dispenso::ThreadPool pool(1);
  std::thread::id first;
  std::thread::id second;

  EXPECT_EQ(dispenso::sync_wait(nestedSchedule(pool, first, second)), 2);
  EXPECT_NE(first, std::this_thread::get_id());
  EXPECT_EQ(second, first);
}

TEST(ScheduleOn, UnderLoad) {
  dispenso::ThreadPool pool(4);
  constexpr int kCount = 64;
  std::vector<int> results(static_cast<size_t>(kCount), 0);
  std::vector<std::thread> waiters;
  waiters.reserve(static_cast<size_t>(kCount));

  for (int i = 0; i < kCount; ++i) {
    waiters.emplace_back([&pool, &results, i] {
      results[static_cast<size_t>(i)] = dispenso::sync_wait(loadedTask(pool, i));
    });
  }
  for (auto& waiter : waiters) {
    waiter.join();
  }
  for (int i = 0; i < kCount; ++i) {
    EXPECT_EQ(results[static_cast<size_t>(i)], i + 1);
  }
}

} // namespace

#endif // DISPENSO_HAS_COROUTINES
