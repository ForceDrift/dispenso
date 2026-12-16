/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <dispenso/cpu_set.h>
#include <dispenso/detail/adapt_topology.h>
#include <dispenso/detail/buffer_cache.h>
#include <dispenso/detail/private/thread_pool_internal.h>
#include <dispenso/detail/quanta.h>
#include <dispenso/detail/thread_state.h>
#include <dispenso/detail/timestamp.h>
#include <dispenso/detail/ws_job.h>
#include <dispenso/thread_pool.h>

#include <algorithm>
#include <chrono>
#include <memory>
#include <new>
#include <thread>
#include <vector>

#if defined(__linux__)
#include <sched.h>
#include <unistd.h>
#endif // __linux__

#if defined DISPENSO_DEBUG
#include <iostream>
#endif // DISPENSO_DEBUG

namespace dispenso {

using detail::bindToNode;
using detail::FastClock;
using detail::getAdjustedThreadCount;
using detail::NodeSets;
using detail::processNodeSets;
using detail::readTopologyOnFirstThread;
using detail::setWakeNodes;

namespace detail {
size_t getAdjustedThreadCount(size_t requested) {
  static const size_t maxThreads = []() {
    size_t maxT = std::numeric_limits<size_t>::max();

#if defined(_WIN32) && !defined(__MINGW32__)
#pragma warning(push)
#pragma warning(disable : 4996)
#endif

    char* envThreads = std::getenv("DISPENSO_MAX_THREADS_PER_POOL");

#if defined(_WIN32) && !defined(__MINGW32__)
#pragma warning(pop)
#endif

    if (envThreads) {
      char* end = nullptr;
      maxT = std::strtoul(envThreads, &end, 10);
#if defined DISPENSO_DEBUG
      std::cout << "DISPENSO_MAX_THREADS_PER_POOL = " << maxT << std::endl;
#endif // DISPENSO_DEBUG
    }
    return maxT;
  }();

  return std::min(requested, maxThreads);
}
} // namespace detail

// Compile-time override: forces all pools to use a fixed spin count.
// When not set, the platform default below is used.
#if defined(DISPENSO_TUNE_FIXED_SPIN_ITERS)
static constexpr int32_t kDefaultSpinLimit = DISPENSO_TUNE_FIXED_SPIN_ITERS;
#elif defined(_WIN32)
// Windows: spin_fixed_200 was ~6% faster (geomean across the tuning set)
// than the adaptive baseline on a 48-thread Xeon Platinum 8259CL Windows
// sweep. WakeByAddressSingle is expensive enough that even a small fixed
// spin is preferable to the adaptive time-based backoff, which tended to
// sleep too aggressively between parallel_for iterations.
static constexpr int32_t kDefaultSpinLimit = 200;
#else
// Linux/macOS: futex/os_sync wake is cheap (~3-5μs per group). Sleep
// aggressively to free SMT siblings for workers. Multiple pools may
// coexist and none has visibility into total system load, so
// conservative sleeping is the safe default.
static constexpr int32_t kDefaultSpinLimit = 400;
#endif

void ThreadPool::PerThreadData::setThread(std::thread&& t) {
  thread_ = std::move(t);
}

void ThreadPool::PerThreadData::stop() {
  running_.store(false, std::memory_order_release);
}

// Per-thread wait using PoolWakeState's per-thread EpochWaiter.
uint32_t ThreadPool::waitOnThread(int32_t threadIdx, uint32_t currentEpoch) {
  auto* ws = detail::consumeLoad(wakeState_);
  assert(ws && "wakeState_ null — threads must not outlive their PoolWakeState");
  return ws->waiterFor(threadIdx).waitFor(
      currentEpoch, wakeBackstopUs_.load(std::memory_order_relaxed));
}

void ThreadPool::setIdleMode(IdleMode mode) {
  if (idleMode_.exchange(mode, std::memory_order_seq_cst) == mode || mode != IdleMode::kSpin) {
    return; // spinning threads see kSleep at their next idle check, and sleep then
  }
  // Wake the sleepers so they spin. A thread about to sleep that read kSleep before the exchange
  // waits on an epoch it sampled earlier, which this bumps, so it does not sleep through it. The
  // lock keeps resize from swapping the wake state meanwhile; one retired by an earlier resize has
  // no threads left to wake.
  std::lock_guard<std::mutex> lk(threadsMutex_);
  if (auto* ws = detail::consumeLoad(wakeState_)) {
    ws->wakeAll();
  }
}

inline bool ThreadPool::PerThreadData::running() {
  return running_.load(std::memory_order_acquire);
}

ThreadPool::ThreadPool(size_t n, size_t poolLoadMultiplier)
    : poolLoadMultiplier_(poolLoadMultiplier),
      poolLoadFactor_(static_cast<ssize_t>(getAdjustedThreadCount(n) * poolLoadMultiplier)),
      numThreads_(static_cast<ssize_t>(getAdjustedThreadCount(n))),
      fjBlock_(sizeof(ForkJoinState)),
      fj_(new(fjBlock_.data()) ForkJoinState()),
      rings_(std::max(getAdjustedThreadCount(n), size_t{1}), getAdjustedThreadCount(n)) {
  detail::registerFineSchedulerQuanta();
#if defined DISPENSO_DEBUG
  assert(poolLoadMultiplier > 0);
#endif // DISPENSO_DEBUG

  size_t adjustedN = static_cast<size_t>(numThreads_);
  strandCheckThreads_.store(numThreads_.load(std::memory_order_relaxed), std::memory_order_relaxed);
  // Set up per-thread ring counts and wake state.
  if (adjustedN > 0) {
    numRings_.store(adjustedN, std::memory_order_release);
    auto ws = detail::makeAligned<detail::PoolWakeState>(static_cast<int32_t>(adjustedN));
    setWakeNodes(*ws, *processNodeSets(), adjustedN);
    auto* rawWs = ws.get();
    wakeStateGraveyard_.push_back(std::move(ws));
    DISPENSO_TSAN_ANNOTATE_HAPPENS_BEFORE(&wakeState_);
    wakeState_.store(rawWs, std::memory_order_release);
  }

  // All threads start as "not working" — they haven't entered their work loops yet.
  numNotWorking_.store(static_cast<int32_t>(adjustedN), std::memory_order_relaxed);

  const std::shared_ptr<const NodeSets> nodeSets = processNodeSets();
  for (size_t i = 0; i < adjustedN; ++i) {
    threads_.emplace_back();
    int32_t ringIdx = static_cast<int32_t>(i);
    threads_.back().setThread(
        std::thread([this, &back = threads_.back(), ringIdx, nodeSets, numThreads = adjustedN]() {
          bindToNode(*nodeSets, static_cast<size_t>(ringIdx), numThreads);
          readTopologyOnFirstThread(ringIdx);
          threadLoop(back, ringIdx);
        }));
  }

  // Wait for the first thread to finish reading the topology (adaptTopology() blocks until it has),
  // so that a constructed pool is ready; see readTopologyOnFirstThread.
  if (adjustedN > 0) {
    (void)detail::adaptTopology();
  }
}

ThreadPool::PerThreadData::~PerThreadData() {}

// Fixed-spin sleep strategy: workers iterate the work-finding loop up to
// kSpinLimit times before parking. For the first kSpinCheckInterval failed
// iterations (the "lean spin" warmup) a worker checks its own ring and the
// central queue on every iteration and each failure counts once; after that
// each failure counts twice, and the central queue is checked only every
// kQueueCheckInterval iterations (staggered by ring), the ring every time.
//
// Counting twice keeps failCount odd through the full phase, and the checks
// below mask it as it is. So in that phase only odd-numbered rings poll the
// central queue (every fourth iteration, as (odd + odd) & 7 cycles through
// 0, 2, 4, 6), and no thread looks for a cold fork-join job: a spinner finds
// one as it parks (the job check before waitOnThread). Halving failCount for
// the masks, so every ring polls every eighth iteration and fork-join jobs are
// seen while spinning, was tried on a 112-thread Xeon (2026-11): mostly-idle
// pools took 25-30% longer and used 18-37% more CPU, small task sets on two
// threads ran 16-30% slower, and nothing gained consistently. Half the
// threads polling the shared queue, half as often each, is the faster policy;
// keep it in mind when changing any of these intervals.
// Override via -DDISPENSO_TUNE_SPIN_CHECK_INTERVAL / -DDISPENSO_TUNE_FIXED_SPIN_ITERS.
#if defined(DISPENSO_TUNE_SPIN_CHECK_INTERVAL)
static constexpr int kSpinCheckInterval = DISPENSO_TUNE_SPIN_CHECK_INTERVAL;
#elif defined(__APPLE__)
// macOS: os_sync wake is faster than Linux futex, so threads can sleep/wake
// more quickly. Check more frequently to keep spin duration accurate.
static constexpr int kSpinCheckInterval = 32;
#elif defined(_WIN32)
// Windows: WaitOnAddress is expensive per-call. Spin longer between checks
// to reduce sleep/wake transitions.
static constexpr int kSpinCheckInterval = 256;
#else
static constexpr int kSpinCheckInterval = 64;
#endif

// How often idle threads check the central queue during the spin phase.
// Between checks, threads only inspect their ring (no CAS contention).
// Staggered by thread index so ~1/kQueueCheckInterval threads check
// per iteration, reducing try_dequeue contention from idle threads.
// Must be a power of 2 for fast bitmask check.
#if defined(DISPENSO_TUNE_QUEUE_CHECK_INTERVAL)
static constexpr int kQueueCheckInterval = DISPENSO_TUNE_QUEUE_CHECK_INTERVAL;
#else
static constexpr int kQueueCheckInterval = 8;
#endif

// How often an idle worker looks for a fork-join job: on its first idle iteration and then
// every this many. Checking on every iteration made each spin iteration about 45 ns slower on
// a 112-thread Xeon; workers then spun longer before parking, producers more often relied on
// those spinners instead of waking sleepers, and a heavy-work TaskSet tree ran 5-8% slower.
// Every 8th iteration costs nothing measurable and still notices a job within a microsecond.
static constexpr int kForkJoinCheckInterval = 8;
static_assert(
    (kForkJoinCheckInterval & (kForkJoinCheckInterval - 1)) == 0,
    "kForkJoinCheckInterval must be a power of 2");

static_assert(
    (kSpinCheckInterval & (kSpinCheckInterval - 1)) == 0,
    "kSpinCheckInterval must be a power of 2");
static_assert(
    (kQueueCheckInterval & (kQueueCheckInterval - 1)) == 0,
    "kQueueCheckInterval must be a power of 2");

void ThreadPool::chainWake() {
  // Wake chain after the Go runtime scheduler's spinning threads (runtime/proc.go, "Worker thread
  // parking/unparking"; see scheduling_references.md).
  auto* ws = detail::consumeLoad(wakeState_);
  if (!ws) {
    return;
  }
  int32_t sleeping = ws->totalSleeping();
  if (sleeping <= 0 || searchingThreads(*ws, sleeping) > 0) {
    return;
  }
  ssize_t pending = workRemaining_.load(std::memory_order_relaxed);
  ssize_t awake = numThreads_.load(std::memory_order_relaxed) - static_cast<ssize_t>(sleeping);
  // Branch the chain on a deep backlog: each hop waking two lets a burst reach its threads in
  // logarithmically many hops rather than one futex wake latency per task.
  ssize_t backlog = pending - awake;
  if (backlog > 0) {
    ws->claimAndWakeOne();
    if (backlog > 1 && sleeping > 1) {
      ws->claimAndWakeOne();
    }
  }
}

void ThreadPool::markIdle(bool& isWorking) {
  if (isWorking) {
    numNotWorking_.fetch_add(1, std::memory_order_relaxed);
    isWorking = false;
  }
}

void ThreadPool::threadLoop(PerThreadData& data, int32_t ringIndex) {
  moodycamel::ConsumerToken ctoken(work_);
  moodycamel::ProducerToken ptoken(work_);

  bool preferRing = false;

  detail::PerPoolPerThreadInfo::registerPool(this, &ptoken, ringIndex);
  auto* ws = detail::consumeLoad(wakeState_);
  assert(ws && "wakeState_ null — threads must not outlive their PoolWakeState");
  // Like wakeState_, the ring count changes only while every worker is stopped (resizeLocked).
  const size_t myRings = numRings_.load(std::memory_order_acquire);
  uint32_t epoch = ws->waiterFor(ringIndex).current();
  size_t myRingIndex = static_cast<size_t>(ringIndex);
  Ring& myRing = rings_[myRingIndex];

  int failCount = 0;
  bool isWorking = false;
  uint64_t fjSeen[kJobEntries] = {};
  ForkJoinState& fjs = fj();
  int64_t fjWarmUntil = 0;

  while (data.running()) {
    // While warm (closely spaced jobs) look on every iteration: the next job is what we wait for.
    int fjCheckMask = fjWarmUntil != 0 ? 0 : kForkJoinCheckInterval - 1;
    bool ranJob = false;
    if ((failCount & fjCheckMask) == 0) {
      for (size_t k = 0; k < kJobEntries; ++k) {
        JobEntry& js = fjs.jobs[k];
        if (js.gen.load(std::memory_order_relaxed) != fjSeen[k] &&
            forkJoinParticipate(js, ringIndex, fjSeen[k], ws, myRings, isWorking)) {
          ranJob = true;
        }
      }
    }
    if (ranJob) {
      markWorkDone(isWorking);
      failCount = 0;
      int64_t warm = fjs.warmTicks.load(std::memory_order_relaxed);
      fjWarmUntil = warm > 0 ? static_cast<int64_t>(FastClock::now()) + warm : 0;
      continue;
    }
    int localWorkDone = 0;
    bool checkQueue = (failCount < kSpinCheckInterval) ||
        (((failCount + ringIndex) & (kQueueCheckInterval - 1)) == 0);
    while (tryFindAndExecuteWork(myRing, ctoken, preferRing, isWorking, checkQueue)) {
      ++localWorkDone;
      if (localWorkDone >= kWorkBatchSize) {
        workRemaining_.fetch_sub(localWorkDone, std::memory_order_relaxed);
        localWorkDone = 0;
      }
      failCount = 0;
      checkQueue = true;
    }
    if (localWorkDone > 0) {
      workRemaining_.fetch_sub(localWorkDone, std::memory_order_relaxed);
      failCount = 0;
      continue;
    }

    // Steal from the task sets' shared job while its hint says it may
    // hold work; clear the hint when a round of probes finds none.
    if (detail::WsJob* sws = sharedWs_.load(std::memory_order_acquire)) {
      if (detail::wsIdleShared(*this, sws, /*atTopLevel=*/true)) {
        markWorkDone(isWorking);
        failCount = 0;
        continue;
      }
    }

    ++failCount;

    if (failCount < kSpinCheckInterval) {
      detail::cpuRelax();
      continue;
    }

    // Intentional second increment: lean-phase failures (above) count once,
    // full-phase failures count twice. kDefaultSpinLimit is tuned assuming
    // this two-rate progression.
    ++failCount;

    detail::cpuRelax();

    if (failCount >= kDefaultSpinLimit) {
      if (fjWarmUntil != 0) {
        // Closely spaced fork-join jobs: keep spinning so the next one finds us awake.
        if (static_cast<int64_t>(FastClock::now()) < fjWarmUntil) {
          failCount = kSpinCheckInterval;
          continue;
        }
        fjWarmUntil = 0;
      }
      markIdle(isWorking);
      if (idleMode_.load(std::memory_order_relaxed) == IdleMode::kSpin) {
        // Never sleep: start the spin over, as a sleep that returns at once would, with two
        // things a sleeping pool gets from its last searcher on the way to sleep:
        //  - The queue hint can read false over a queued task (see centralQueueNonEmpty_), and
        //    only a look at the queue itself sets it again; with nobody going to sleep, every
        //    spinning thread looks once per spin. Only seeing the task eventually matters here,
        //    so no fence is needed.
        //  - Past the lean phase only some threads poll the central queue (see
        //    kQueueCheckInterval), fine while the rest soon sleep and are woken; spinning
        //    threads count as searching, so producers wake nobody for them, and every thread
        //    must come back to the lean phase.
        if (work_.size_approx() != 0) {
          centralQueueNonEmpty_.store(true, std::memory_order_relaxed);
        }
        failCount = 0;
        continue;
      }
      ws->enterSleep(ringIndex);
      if (!data.running()) {
        ws->exitSleep(ringIndex);
        break;
      }
      // A fork-join producer bumps sleepers' epochs only if it sees them asleep after it
      // publishes the job (see tryForkJoin). Pairs with its fence there: either it sees our
      // sleep bit, or we see its job here and do not park through it.
      std::atomic_thread_fence(std::memory_order_seq_cst);
      bool jobAppeared = false;
      for (size_t k = 0; k < kJobEntries; ++k) {
        jobAppeared |= fjs.jobs[k].gen.load(std::memory_order_relaxed) != fjSeen[k];
      }
      // Likewise for queued tasks, after the Go scheduler's rule: the last thread to stop
      // searching looks at the queue once more after it stops counting as searching. A producer
      // that saw threads searching may have woken nobody, and the queue hint may have been
      // cleared over its task; it fences after its enqueue (setQueueHint) before reading the
      // sleep counts, and we fence before looking, so either it sees us asleep or we see its task
      // here. Its fence is the light side of an asymmetric pair and ours the heavy one (a
      // membarrier where the OS has one), so only this path, once per idle spell, pays. While
      // others still search, the last of them looks (size_approx reads every producer's queue,
      // too costly for every thread that parks).
      bool queued = false;
      if (searchingThreads(*ws, ws->totalSleeping()) <= 0) {
        // Pairs with producers' light enqueue fence: either they see our sleep bit or we see
        // their task.
        enqueueFence_.heavy();
        if (work_.size_approx() != 0) {
          centralQueueNonEmpty_.store(true, std::memory_order_relaxed);
          queued = true;
        }
      }
      if (jobAppeared || queued) {
        ws->exitSleep(ringIndex);
        failCount = 0;
        continue;
      }
      const uint32_t preWaitEpoch = epoch;
      epoch = waitOnThread(ringIndex, epoch);
      ws->exitSleep(ringIndex);
      // A backstop: the check before sleeping keeps queued work from waiting for
      // a timeout, but a timeout wake costs little to check, and an unchanged
      // epoch means no producer signalled us.
      if (epoch == preWaitEpoch) {
        if (work_.size_approx() != 0) {
          centralQueueNonEmpty_.store(true, std::memory_order_relaxed);
        }
        // Nothing woke us for a whole sleep: a quiet moment to return long-idle cached buffers.
        detail::bufferCacheTrimIdle();
      }
      failCount = 0;
    }
  }

  markIdle(isWorking);
}

ThreadPool::~ThreadPool() {
#if defined DISPENSO_DEBUG
  assert(outstandingTaskSets_.load(std::memory_order_acquire) == 0);
#endif // DISPENSO_DEBUG

  // Strictly speaking, it is unnecessary to lock this in the destructor; however, it could be a
  // useful diagnostic to learn that the mutex is already locked when we reach this point.
  std::unique_lock<std::mutex> lk(threadsMutex_, std::try_to_lock);
  assert(lk.owns_lock());

  // Mark all threads as stopped first, then wake them all at once.
  // One-at-a-time stop+wake is fragile: a wake() can reach an already-awake
  // thread while another remains sleeping, forcing it to wait for the epoch
  // timeout to notice the stop flag.
  for (auto& t : threads_) {
    t.stop();
  }
  {
    auto* ws = detail::consumeLoad(wakeState_);
    if (ws) {
      ws->wakeAll();
    }
  }

  while (tryExecuteNext()) {
  }

  for (auto& t : threads_) {
    t.thread_.join();
  }
  threads_.clear();

  // Drain central queue
  while (tryExecuteNext()) {
  }

  // Task sets must not outlive their pool, and each waits for its tasks before it goes, so the
  // shared job's deques are empty here; tasks left in them belong to a set still alive, which is
  // undefined behavior (they would never run).
  if (detail::WsJob* job = sharedWs_.load(std::memory_order_acquire)) {
    assert(!job->anyWork() && "a TaskSet outlived its ThreadPool");
    detail::WsJob::destroy(job);
  }
  for (detail::WsJob* job : retiredWs_) {
    assert(!job->anyWork() && "a TaskSet outlived its ThreadPool");
    detail::WsJob::destroy(job);
  }

  // Drain all rings in the arena (including shadow entries)
  for (size_t i = 0; i < rings_.size(); ++i) {
    OnceFunction task;
    while (rings_[i].try_pop(task)) {
      task();
    }
  }
  // wakeState_ graveyard freed by RAII (vector destructor)
  fj_->~ForkJoinState();
}
ThreadPool& globalThreadPool() {
  // It should be illegal to access globalThreadPool after exiting main.
  // We default to the hardware threads this process may run on, minus one because the calling
  // thread usually is involved in computation. Counting the affinity mask (taskset, cpusets, job
  // objects) instead of hardware_concurrency() keeps a restricted process from oversubscribing, and
  // on Windows counts every processor group, not only the calling thread's.
  static ThreadPool pool(static_cast<size_t>(CpuSet::availableCount() - 1));
  return pool;
}

void resizeGlobalThreadPool(size_t numThreads) {
  globalThreadPool().resize(static_cast<ssize_t>(numThreads));
}

} // namespace dispenso
