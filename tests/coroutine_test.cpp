/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

#include <dispenso/coroutine/detail/config.h>

#if defined(DISPENSO_HAS_COROUTINES) && DISPENSO_HAS_COROUTINES

#include <dispenso/coroutine/future_awaitable.h>
#include <dispenso/coroutine/schedule.h>
#include <dispenso/coroutine/sync_wait.h>
#include <dispenso/coroutine/task.h>
#include <dispenso/future.h>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <stdexcept>
#include <thread>
#include <type_traits>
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

Task<int> awaitFuture(dispenso::Future<int> future) {
  co_return co_await future;
}

Task<int> awaitReadyFutureRvalue() {
  co_return co_await dispenso::make_ready_future(6);
}

Task<int> awaitPendingFuture(std::atomic<int>& gate) {
  dispenso::Future<int> future(
      [&gate]() {
        while (gate.load(std::memory_order_relaxed) < 10) {
          std::this_thread::yield();
        }
        return 77;
      },
      dispenso::globalThreadPool(),
      std::launch::async,
      dispenso::kNotDeferred);
  co_return co_await future;
}

struct RacingFutureAwaiter {
  RacingFutureAwaiter(
      dispenso::Future<int> future,
      std::atomic<bool>& trigger,
      const std::atomic<bool>& ready,
      bool forceReadyBeforeSuspend)
      : ready_(ready),
        forceReadyBeforeSuspend_(forceReadyBeforeSuspend),
        trigger_(trigger),
        inner_(dispenso::operator co_await(std::move(future))) {}

  bool await_ready() {
    const bool ready = inner_.await_ready();
    trigger_.store(true, std::memory_order_release);
    return ready;
  }

  auto await_suspend(std::coroutine_handle<> handle) {
    if (forceReadyBeforeSuspend_) {
      while (!ready_.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
    }
    return inner_.await_suspend(handle);
  }

  decltype(auto) await_resume() {
    return inner_.await_resume();
  }

 private:
  const std::atomic<bool>& ready_;
  bool forceReadyBeforeSuspend_;
  std::atomic<bool>& trigger_;
  decltype(dispenso::operator co_await(std::declval<dispenso::Future<int>>())) inner_;
};

Task<int> awaitRacingFuture(
    dispenso::Future<int> future,
    std::atomic<bool>& trigger,
    const std::atomic<bool>& ready,
    bool forceReadyBeforeSuspend) {
  co_return co_await RacingFutureAwaiter{
      std::move(future), trigger, ready, forceReadyBeforeSuspend};
}

#if defined(__cpp_exceptions)
Task<int> awaitThrowingPoolFuture(dispenso::ThreadPool& pool) {
  dispenso::Future<int> future(
      []() -> int { throw std::runtime_error("future pool boom"); },
      pool,
      std::launch::async,
      dispenso::kNotDeferred);
  co_return co_await future;
}
#endif

#if defined(__cpp_exceptions)
Task<int> throwingOnPool(dispenso::ThreadPool& pool) {
  co_await dispenso::schedule_on(pool);
  throw std::runtime_error("pool boom");
  co_return 0;
}
#endif

Task<void> awaitVoidFuture(dispenso::Future<void> future) {
  co_await future;
  co_return;
}

Task<int> awaitMoveOnlyFuture() {
  dispenso::Future<std::unique_ptr<int>> future(
      [] { return std::make_unique<int>(42); },
      dispenso::globalThreadPool(),
      std::launch::async,
      dispenso::kNotDeferred);
  const auto& value = co_await future;
  co_return *value;
}

Task<int> awaitTemporaryFutureResult(dispenso::ThreadPool& pool) {
  const int& value = co_await dispenso::make_ready_future(99);
  co_await dispenso::schedule_on(pool);
  co_return value;
}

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

TEST(FutureAwaitable, ReadyLvalue) {
  auto future = dispenso::make_ready_future(5);
  EXPECT_EQ(dispenso::sync_wait(awaitFuture(future)), 5);
}

TEST(FutureAwaitable, ReadyRvalue) {
  EXPECT_EQ(dispenso::sync_wait(awaitReadyFutureRvalue()), 6);
}

template <typename T>
concept FutureRvalueAwaitable =
    requires(dispenso::Future<T> future) { dispenso::operator co_await(std::move(future)); };

TEST(FutureAwaitable, MoveOnlyResult) {
  static_assert(!FutureRvalueAwaitable<std::unique_ptr<int>>);
  EXPECT_EQ(dispenso::sync_wait(awaitMoveOnlyFuture()), 42);
}

Task<int> awaitSharedCopyableTwice(dispenso::Future<int> future) {
  static_assert(
      std::is_same_v<decltype(dispenso::operator co_await(future).await_resume()), const int&>);
  static_assert(
      std::is_same_v<decltype(dispenso::operator co_await(std::move(future)).await_resume()), int>);
  const int& first = co_await future;
  auto copy = future;
  const int second = co_await std::move(copy);
  co_return first + second;
}

template <typename T>
Task<bool> awaitSharedTwice(dispenso::Future<T> first, dispenso::Future<T> second) {
  const auto& a = co_await first;
  const auto& b = co_await second;
  co_return &a == &b && &a == &first.get();
}

TEST(FutureAwaitable, AwaitSharedFutureTwice) {
  auto shared = dispenso::make_ready_future(21);
  EXPECT_EQ(dispenso::sync_wait(awaitSharedCopyableTwice(shared)), 42);
  EXPECT_EQ(shared.get(), 21);

  auto moveOnly = dispenso::make_ready_future(std::make_unique<int>(21));
  EXPECT_TRUE(dispenso::sync_wait(awaitSharedTwice(moveOnly, moveOnly)));
  ASSERT_NE(moveOnly.get(), nullptr);
  EXPECT_EQ(*moveOnly.get(), 21);
}

TEST(FutureAwaitable, SharedVectorOfMoveOnlyValues) {
  std::vector<std::unique_ptr<int>> values;
  values.push_back(std::make_unique<int>(42));
  auto shared = dispenso::make_ready_future(std::move(values));
  EXPECT_TRUE(dispenso::sync_wait(awaitSharedTwice(shared, shared)));
  ASSERT_EQ(shared.get().size(), 1u);
  ASSERT_NE(shared.get().front(), nullptr);
  EXPECT_EQ(*shared.get().front(), 42);
}

TEST(FutureAwaitable, TemporaryResultLifetime) {
  dispenso::ThreadPool pool(1);
  EXPECT_EQ(dispenso::sync_wait(awaitTemporaryFutureResult(pool)), 99);
}

TEST(FutureAwaitable, Void) {
  dispenso::sync_wait(awaitVoidFuture(dispenso::make_ready_future()));
}

#if defined(__cpp_exceptions)
TEST(FutureAwaitable, ExceptionPropagation) {
  auto future = dispenso::async([]() -> int { throw std::runtime_error("future boom"); });
  EXPECT_THROW(dispenso::sync_wait(awaitFuture(std::move(future))), std::runtime_error);
}
#endif

TEST(FutureAwaitable, Pending) {
  std::atomic<int> gate{0};
  std::thread feeder([&gate] {
    for (int i = 0; i < 10; ++i) {
      gate.fetch_add(1, std::memory_order_relaxed);
      std::this_thread::yield();
    }
  });

  EXPECT_EQ(dispenso::sync_wait(awaitPendingFuture(gate)), 77);
  feeder.join();
}

TEST(FutureAwaitable, CrossThreadCompletionStress) {
  constexpr int kIterations = 256;
  dispenso::ThreadPool pool(4);

  for (int i = 0; i < kIterations; ++i) {
    const bool forceReadyBeforeSuspend = (i % 2) == 1;
    std::atomic<bool> trigger{false};
    std::atomic<bool> ready{false};
    dispenso::Future<int> future(
        [&trigger, value = i + 1]() -> int {
          while (!trigger.load(std::memory_order_acquire)) {
            std::this_thread::yield();
          }
          return value;
        },
        pool,
        std::launch::async,
        dispenso::kNotDeferred);
    if (forceReadyBeforeSuspend) {
      future.then(
          [&ready](dispenso::Future<int>&&) { ready.store(true, std::memory_order_release); },
          dispenso::kImmediateInvoker);
    }

    EXPECT_EQ(
        dispenso::sync_wait(awaitRacingFuture(future, trigger, ready, forceReadyBeforeSuspend)),
        i + 1);
  }
}

#if defined(__cpp_exceptions)
TEST(FutureAwaitable, PoolExceptionPropagation) {
  dispenso::ThreadPool pool(1);
  EXPECT_THROW(dispenso::sync_wait(awaitThrowingPoolFuture(pool)), std::runtime_error);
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
