/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

// Competitive benchmarks comparing dispenso C++20 coroutines (`dispenso::Task`,
// `dispenso::schedule_on`, `dispenso::sync_wait`, `co_await Future<T>`) against:
//   - dispenso::Future (`dispenso::async`, `Future::then`, `dispenso::when_all`)
//   - libcoro (`coro::task`, `coro::thread_pool`, `coro::sync_wait`, `coro::when_all`)
//
// Benchmark groups:
//   1. Sync chain: pure coroutine frame / future continuation overhead (no pool).
//   2. Pool dispatch: scheduling a single task onto a 4-thread pool and awaiting.
//   3. Pool chain: K sequential hops across a 4-thread pool.
//   4. Fan-out / fan-in: K parallel tasks on a 4-thread pool joined via when_all.
//   5. Pending future await: `co_await Future<T>` vs `Future<T>::get()`.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <utility>
#include <vector>

#include <dispenso/coroutine.h>
#include <dispenso/future.h>
#include <dispenso/thread_pool.h>

#if defined(BENCHMARK_WITH_LIBCORO)
#include <coro/coro.hpp>
#endif // BENCHMARK_WITH_LIBCORO

#include "thread_benchmark_common.h"

namespace {

constexpr uint32_t kNumPoolThreads = 4;

uint32_t busyWork(uint32_t seed, size_t iterations) {
  uint32_t h = seed;
  for (size_t i = 0; i < iterations; ++i) {
    h *= 2654435761u;
    h ^= h >> 16;
  }
  return h;
}

#if defined(DISPENSO_HAS_COROUTINES)

dispenso::Task<int> dispensoCoroSyncChain(int depth) {
  if (depth <= 1) {
    co_return 1;
  }
  co_return (co_await dispensoCoroSyncChain(depth - 1)) + 1;
}

dispenso::Task<uint32_t> dispensoCoroPoolWork(dispenso::ThreadPool& pool) {
  co_await dispenso::schedule_on(pool);
  co_return busyWork(0, 1000);
}

dispenso::Task<uint32_t>
dispensoCoroPoolChain(dispenso::ThreadPool& pool, int hops, bool forceQueue) {
  uint32_t acc = 1;
  for (int i = 0; i < hops; ++i) {
    if (forceQueue) {
      co_await dispenso::schedule_on(pool, dispenso::ForceQueuingTag());
    } else {
      co_await dispenso::schedule_on(pool);
    }
    acc = busyWork(acc, 100);
  }
  co_return acc;
}

dispenso::Task<uint32_t> dispensoCoroFanOut(dispenso::ThreadPool& pool, size_t count) {
  std::vector<dispenso::Future<uint32_t>> futures;
  futures.reserve(count);
  for (size_t k = 0; k < count; ++k) {
    futures.emplace_back(
        [k]() { return busyWork(static_cast<uint32_t>(k), 1000); }, pool, std::launch::async);
  }
  auto results = co_await dispenso::when_all(futures.begin(), futures.end());
  uint32_t sum = 0;
  for (auto& f : results) {
    sum += f.get();
  }
  co_return sum;
}

dispenso::Task<uint32_t> dispensoCoroAwaitFuture(dispenso::Future<uint32_t> fut) {
  co_return co_await fut;
}

#endif // DISPENSO_HAS_COROUTINES

#if defined(BENCHMARK_WITH_LIBCORO)

coro::task<int> libcoroSyncChain(int depth) {
  if (depth <= 1) {
    co_return 1;
  }
  co_return (co_await libcoroSyncChain(depth - 1)) + 1;
}

coro::task<uint32_t> libcoroPoolWork(coro::thread_pool& pool) {
  co_await pool.schedule();
  co_return busyWork(0, 1000);
}

coro::task<uint32_t> libcoroPoolChain(coro::thread_pool& pool, int hops) {
  uint32_t acc = 1;
  for (int i = 0; i < hops; ++i) {
    co_await pool.schedule();
    acc = busyWork(acc, 100);
  }
  co_return acc;
}

coro::task<uint32_t> libcoroFanOutLeaf(coro::thread_pool& pool, uint32_t seed) {
  co_await pool.schedule();
  co_return busyWork(seed, 1000);
}

coro::task<uint32_t> libcoroFanOut(coro::thread_pool& pool, size_t count) {
  std::vector<coro::task<uint32_t>> tasks;
  tasks.reserve(count);
  for (size_t k = 0; k < count; ++k) {
    tasks.emplace_back(libcoroFanOutLeaf(pool, static_cast<uint32_t>(k)));
  }
  auto results = co_await coro::when_all(std::move(tasks));
  uint32_t sum = 0;
  for (auto& t : results) {
    sum += t.return_value();
  }
  co_return sum;
}

std::unique_ptr<coro::thread_pool> makeLibcoroPool() {
  coro::thread_pool::options opts;
  opts.thread_count = kNumPoolThreads;
  return coro::thread_pool::make_unique(opts);
}

#endif // BENCHMARK_WITH_LIBCORO

// ============================================================================
// 1. Synchronous chain (coroutine frame / future continuation overhead).
// ============================================================================

#if defined(DISPENSO_HAS_COROUTINES)
void BM_syncChain_dispensoCoro(benchmark::State& state) {
  const int depth = static_cast<int>(state.range(0));
  for (auto _ : state) {
    int v = dispenso::sync_wait(dispensoCoroSyncChain(depth));
    benchmark::DoNotOptimize(v);
  }
}
#endif // DISPENSO_HAS_COROUTINES

void BM_syncChain_dispensoFuture(benchmark::State& state) {
  const int depth = static_cast<int>(state.range(0));
  for (auto _ : state) {
    dispenso::Future<int> fut = dispenso::make_ready_future(1);
    for (int i = 1; i < depth; ++i) {
      fut = fut.then([](dispenso::Future<int>&& f) { return f.get() + 1; });
    }
    int v = fut.get();
    benchmark::DoNotOptimize(v);
  }
}

#if defined(BENCHMARK_WITH_LIBCORO)
void BM_syncChain_libcoro(benchmark::State& state) {
  const int depth = static_cast<int>(state.range(0));
  for (auto _ : state) {
    int v = coro::sync_wait(libcoroSyncChain(depth));
    benchmark::DoNotOptimize(v);
  }
}
#endif // BENCHMARK_WITH_LIBCORO

// ============================================================================
// 2. ThreadPool single dispatch & await.
// ============================================================================

#if defined(DISPENSO_HAS_COROUTINES)
void BM_poolDispatch_dispensoCoro(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  for (auto _ : state) {
    uint32_t v = dispenso::sync_wait(dispensoCoroPoolWork(pool));
    benchmark::DoNotOptimize(v);
  }
}
#endif // DISPENSO_HAS_COROUTINES

void BM_poolDispatch_dispensoFuture(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  for (auto _ : state) {
    dispenso::Future<uint32_t> fut =
        dispenso::async(pool, std::launch::async, []() { return busyWork(0, 1000); });
    uint32_t v = fut.get();
    benchmark::DoNotOptimize(v);
  }
}

#if defined(BENCHMARK_WITH_LIBCORO)
void BM_poolDispatch_libcoro(benchmark::State& state) {
  auto pool = makeLibcoroPool();
  for (auto _ : state) {
    uint32_t v = coro::sync_wait(libcoroPoolWork(*pool));
    benchmark::DoNotOptimize(v);
  }
}
#endif // BENCHMARK_WITH_LIBCORO

// ============================================================================
// 3. Multi-hop ThreadPool chain.
// ============================================================================

#if defined(DISPENSO_HAS_COROUTINES)
void BM_poolChain_dispensoCoro(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  const int hops = static_cast<int>(state.range(0));
  for (auto _ : state) {
    uint32_t v = dispenso::sync_wait(dispensoCoroPoolChain(pool, hops, state.range(1) != 0));
    benchmark::DoNotOptimize(v);
  }
}
#endif // DISPENSO_HAS_COROUTINES

void BM_poolChain_dispensoFuture(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  const int hops = static_cast<int>(state.range(0));
  for (auto _ : state) {
    const bool forceQueue = state.range(1) != 0;
    dispenso::Future<uint32_t> fut(
        [] { return busyWork(1, 100); },
        pool,
        std::launch::async,
        forceQueue ? dispenso::kNotDeferred : std::launch::deferred);
    for (int i = 1; i < hops; ++i) {
      fut = fut.then(
          [](dispenso::Future<uint32_t>&& f) { return busyWork(f.get(), 100); },
          pool,
          forceQueue ? std::launch::async : dispenso::kNotAsync,
          forceQueue ? dispenso::kNotDeferred : std::launch::deferred);
    }
    uint32_t v = fut.get();
    benchmark::DoNotOptimize(v);
  }
}

#if defined(BENCHMARK_WITH_LIBCORO)
void BM_poolChain_libcoro(benchmark::State& state) {
  auto pool = makeLibcoroPool();
  const int hops = static_cast<int>(state.range(0));
  for (auto _ : state) {
    uint32_t v = coro::sync_wait(libcoroPoolChain(*pool, hops));
    benchmark::DoNotOptimize(v);
  }
}
#endif // BENCHMARK_WITH_LIBCORO

// ============================================================================
// 4. Parallel fan-out / fan-in (when_all).
// ============================================================================

#if defined(DISPENSO_HAS_COROUTINES)
void BM_fanOutFanIn_dispensoCoro(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  const size_t count = static_cast<size_t>(state.range(0));
  for (auto _ : state) {
    uint32_t v = dispenso::sync_wait(dispensoCoroFanOut(pool, count));
    benchmark::DoNotOptimize(v);
  }
}
#endif // DISPENSO_HAS_COROUTINES

void BM_fanOutFanIn_dispensoFuture(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  const size_t count = static_cast<size_t>(state.range(0));
  for (auto _ : state) {
    std::vector<dispenso::Future<uint32_t>> futures;
    futures.reserve(count);
    for (size_t k = 0; k < count; ++k) {
      futures.emplace_back(
          [k]() { return busyWork(static_cast<uint32_t>(k), 1000); }, pool, std::launch::async);
    }
    auto results = dispenso::when_all(futures.begin(), futures.end()).get();
    uint32_t sum = 0;
    for (auto& f : results) {
      sum += f.get();
    }
    benchmark::DoNotOptimize(sum);
  }
}

#if defined(BENCHMARK_WITH_LIBCORO)
void BM_fanOutFanIn_libcoro(benchmark::State& state) {
  auto pool = makeLibcoroPool();
  const size_t count = static_cast<size_t>(state.range(0));
  for (auto _ : state) {
    uint32_t v = coro::sync_wait(libcoroFanOut(*pool, count));
    benchmark::DoNotOptimize(v);
  }
}
#endif // BENCHMARK_WITH_LIBCORO

// ============================================================================
// 5. Awaiting a dispenso::Future from a coroutine vs Future::get().
// ============================================================================

#if defined(DISPENSO_HAS_COROUTINES)
void BM_racingFuture_dispensoCoroAwait(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  for (auto _ : state) {
    dispenso::Future<uint32_t> fut =
        dispenso::async(pool, std::launch::async, []() { return busyWork(7, 1000); });
    uint32_t v = dispenso::sync_wait(dispensoCoroAwaitFuture(std::move(fut)));
    benchmark::DoNotOptimize(v);
  }
}
#endif // DISPENSO_HAS_COROUTINES

void BM_racingFuture_dispensoFutureGet(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  for (auto _ : state) {
    dispenso::Future<uint32_t> fut =
        dispenso::async(pool, std::launch::async, []() { return busyWork(7, 1000); });
    uint32_t v = fut.get();
    benchmark::DoNotOptimize(v);
  }
}

// Keep the producer gated until the consumer observes a pending future.
// The coroutine releases it after registering its continuation. get() has
// no registration hook, so release immediately before the blocking call.
dispenso::Future<uint32_t> gatedFuture(dispenso::ThreadPool& pool, std::atomic<bool>& gate) {
  return dispenso::Future<uint32_t>(
      [&gate] {
        while (!gate.load(std::memory_order_acquire)) {
          std::this_thread::yield();
        }
        return busyWork(7, 1000);
      },
      pool,
      std::launch::async,
      dispenso::kNotDeferred);
}

#if defined(DISPENSO_HAS_COROUTINES)
struct GatedAwaiter {
  decltype(dispenso::operator co_await(std::declval<dispenso::Future<uint32_t>&>())) inner;
  std::atomic<bool>& gate;

  bool await_ready() const {
    return inner.await_ready();
  }
  auto await_suspend(std::coroutine_handle<> handle) {
    auto next = inner.await_suspend(handle);
    gate.store(true, std::memory_order_release);
    return next;
  }
  uint32_t await_resume() {
    return inner.await_resume();
  }
};

dispenso::Task<uint32_t> awaitGatedFuture(
    dispenso::Future<uint32_t> future,
    std::atomic<bool>& gate) {
  co_return co_await GatedAwaiter{dispenso::operator co_await(future), gate};
}

void BM_pendingFuture_dispensoCoroAwait(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  for (auto _ : state) {
    std::atomic<bool> gate{false};
    auto v = dispenso::sync_wait(awaitGatedFuture(gatedFuture(pool, gate), gate));
    benchmark::DoNotOptimize(v);
  }
}
#endif

void BM_pendingFuture_dispensoFutureGet(benchmark::State& state) {
  dispenso::ThreadPool pool(kNumPoolThreads);
  for (auto _ : state) {
    std::atomic<bool> gate{false};
    auto future = gatedFuture(pool, gate);
    bool ready = future.is_ready();
    benchmark::DoNotOptimize(ready);
    gate.store(true, std::memory_order_release);
    auto v = future.get();
    benchmark::DoNotOptimize(v);
  }
}

} // namespace

#if defined(DISPENSO_HAS_COROUTINES)
BENCHMARK(BM_syncChain_dispensoCoro)->Arg(1)->Arg(8)->Arg(32)->UseRealTime();
#endif // DISPENSO_HAS_COROUTINES
BENCHMARK(BM_syncChain_dispensoFuture)->Arg(1)->Arg(8)->Arg(32)->UseRealTime();
#if defined(BENCHMARK_WITH_LIBCORO)
BENCHMARK(BM_syncChain_libcoro)->Arg(1)->Arg(8)->Arg(32)->UseRealTime();
#endif // BENCHMARK_WITH_LIBCORO

#if defined(DISPENSO_HAS_COROUTINES)
BENCHMARK(BM_poolDispatch_dispensoCoro)->UseRealTime();
#endif // DISPENSO_HAS_COROUTINES
BENCHMARK(BM_poolDispatch_dispensoFuture)->UseRealTime();
#if defined(BENCHMARK_WITH_LIBCORO)
BENCHMARK(BM_poolDispatch_libcoro)->UseRealTime();
#endif // BENCHMARK_WITH_LIBCORO

#if defined(DISPENSO_HAS_COROUTINES)
BENCHMARK(BM_poolChain_dispensoCoro)
    ->ArgNames({"hops", "force_queue"})
    ->ArgsProduct({{4, 16}, {0, 1}})
    ->UseRealTime();
#endif // DISPENSO_HAS_COROUTINES
BENCHMARK(BM_poolChain_dispensoFuture)
    ->ArgNames({"hops", "force_queue"})
    ->ArgsProduct({{4, 16}, {0, 1}})
    ->UseRealTime();
#if defined(BENCHMARK_WITH_LIBCORO)
BENCHMARK(BM_poolChain_libcoro)->Arg(4)->Arg(16)->UseRealTime();
#endif // BENCHMARK_WITH_LIBCORO

#if defined(DISPENSO_HAS_COROUTINES)
BENCHMARK(BM_fanOutFanIn_dispensoCoro)->Arg(8)->Arg(32)->UseRealTime();
#endif // DISPENSO_HAS_COROUTINES
BENCHMARK(BM_fanOutFanIn_dispensoFuture)->Arg(8)->Arg(32)->UseRealTime();
#if defined(BENCHMARK_WITH_LIBCORO)
BENCHMARK(BM_fanOutFanIn_libcoro)->Arg(8)->Arg(32)->UseRealTime();
#endif // BENCHMARK_WITH_LIBCORO

#if defined(DISPENSO_HAS_COROUTINES)
BENCHMARK(BM_pendingFuture_dispensoCoroAwait)->UseRealTime();
BENCHMARK(BM_racingFuture_dispensoCoroAwait)->UseRealTime();
#endif // DISPENSO_HAS_COROUTINES
BENCHMARK(BM_pendingFuture_dispensoFutureGet)->UseRealTime();
BENCHMARK(BM_racingFuture_dispensoFutureGet)->UseRealTime();

BENCHMARK_MAIN();
