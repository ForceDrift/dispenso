/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <dispenso/task_set.h>

#include <algorithm>
#include <new>

#include <dispenso/detail/isolated_memory.h>
#include <dispenso/detail/thread_state.h>
#include <dispenso/detail/timestamp.h>
#include <dispenso/detail/weyl_probe.h>

namespace dispenso {

namespace {
// Per-thread victim sequence for the shared job's thieves and waiters.
detail::WeylProbe& sharedProbe(int32_t ring) {
  detail::WeylProbe& probe = detail::threadState().probe;
  if (probe.state == 0) {
    probe = detail::WeylProbe(static_cast<uint32_t>(ring + 2)); // distinct start per thread
  }
  return probe;
}
} // namespace

namespace detail {
namespace {
// This thread's record in ws, or numRecords off the pool.
size_t recordOf(ThreadPool& pool, const WsJob* ws) {
  const int32_t ring = PerPoolPerThreadInfo::ringIndex(&pool);
  return ring >= 0 && static_cast<size_t>(ring) < ws->numRecords ? static_cast<size_t>(ring)
                                                                 : ws->numRecords;
}

// Stop conditions for the loops below, checked before each task is taken.
struct NeverStop {
  bool operator()() const {
    return false;
  }
};
// kIdleBudgetNs in FastClock ticks; 0 (no budget) unless FastClock reads the timestamp counter,
// since reading steady_clock this often would cost more than the budget saves.
uint64_t idleBudgetTicks() {
  constexpr uint64_t kIdleBudgetNs = 100000;
  static const uint64_t ticks = FastClock::usesCounter() ? FastClock::fromNs(kIdleBudgetNs) : 0;
  return ticks;
}

// An idle thread's run in the shared job: once it has run minRun() tasks or taken kIdleBudgetNs,
// whichever comes first, it stops as soon as the pool's central queue has work, and after kMaxRun
// tasks in any case so fork-join jobs are looked at too. The count keeps runs of tiny tasks
// together (8 cost nested_pool 1.2-1.4x at 56 threads, 16-64 were within noise of each other);
// the time bounds the wait of a task queued behind long ones (24 ms behind 1 ms tasks with a
// count of 24 alone, 1 ms with both; without a timestamp the count is 24). The clock is read after
// the 1st, 2nd, 4th, 8th and 16th task and every 8th after that, so a queued task waits for one
// shared task if that alone outlasts the budget, else for about the budget plus up to 8 tasks, and
// never for more than minRun() (ran counts attempts to take a task, so these counts can be off by
// one or two). The hint is read only once the count or the budget is reached (then before each
// further task): its line is written by every enqueue, and reading it before every task from the
// first cost nested_pool 1.4-1.9x.
struct StopForQueue {
  // With a clock; without one (no timestamp, or one whose calibration failed) only the count
  // bounds the wait, so it is smaller.
  static constexpr int kMinRunTimed = 64;
  static constexpr int kMinRunUntimed = 24;
  static int minRun() {
    static const int n = idleBudgetTicks() != 0 ? kMinRunTimed : kMinRunUntimed;
    return n;
  }
  static constexpr int kMaxRun = 256;
  explicit StopForQueue(const ThreadPool& p) : pool(p), minRunHere(minRun()) {}
  const ThreadPool& pool;
  const int minRunHere;
  int ran = 0;
  bool spent = false;
  uint64_t start = 0;
  // Whether the run has taken kIdleBudgetNs: read after the 1st, 2nd, 4th, 8th and 16th task, then
  // every 8th; once true it stays true.
  bool overBudget() {
    if (!spent && (ran < 16 ? (ran & (ran - 1)) == 0 : (ran & 7) == 0)) {
      const uint64_t budget = idleBudgetTicks();
      spent = budget != 0 && FastClock::now() - start >= budget;
    }
    return spent;
  }
  bool operator()() {
    if (ran == kMaxRun) {
      return true;
    }
    if (ran == 0) {
      if (idleBudgetTicks() != 0) {
        start = FastClock::now();
      }
    } else if ((ran >= minRunHere || overBudget()) && ForkJoinAccess::centralQueueHint(pool)) {
      return true;
    }
    ++ran;
    return false;
  }
};
struct StopWhen {
  bool (*done)(const void*);
  const void* ctx;
  bool operator()() const {
    return done != nullptr && done(ctx);
  }
};

// Runs what this thread's deque holds above `floor`, newest first, until stop() says to.
template <typename Stop = NeverStop>
bool popAndRun(WsJob* ws, size_t own, int64_t floor, Stop&& stop = Stop()) {
  bool ran = false;
  if (own < ws->numRecords) {
    while (!stop()) {
      WsTask* t = ws->popOwnAbove(own, floor);
      if (t == nullptr) {
        break;
      }
      t->runAndFree(t);
      ran = true;
    }
  }
  return ran;
}

// Steals from other threads' deques, a few probes per try from a per-thread start, until a try
// finds nothing (or once, with full scans). Never this thread's own deque.
template <typename Stop = NeverStop>
bool stealAndRun(WsJob* ws, size_t own, size_t minSize, size_t probes, Stop&& stop = Stop()) {
  WeylProbe& probe = sharedProbe(static_cast<int32_t>(own));
  bool ran = false;
  bool moreLeft;
  while (!stop()) {
    WsTask* t = ws->steal(probe.next(ws->numRecords), moreLeft, minSize, probes, own);
    if (t == nullptr) {
      break;
    }
    t->runAndFree(t);
    ran = true;
  }
  return ran;
}
} // namespace

int64_t wsBottom(ThreadPool& pool, WsJob* ws) {
  const size_t own = recordOf(pool, ws);
  return own < ws->numRecords ? ws->record(own).deque.bottomIndex() : INT64_MAX;
}

void wsDrainShared(ThreadPool& pool, WsJob* ws, int64_t mark) {
  popAndRun(ws, recordOf(pool, ws), mark);
}

// This thread's pop floor in the shared job.
int64_t& wsPopFloor() {
  return threadState().popFloor;
}

void wsNoteSharedPush(ThreadPool& pool, WsJob* ws) {
  // Pairs with the fence in wsIdleShared: either it sees our push in its rescan, or we see the
  // hint it cleared and set it again.
  std::atomic_thread_fence(std::memory_order_seq_cst);
  if (!ws->hint.load(std::memory_order_relaxed)) {
    ws->hint.store(true, std::memory_order_relaxed);
    ForkJoinAccess::wakeOneSleeper(pool);
  }
}

bool wsHelpShared(
    ThreadPool& pool,
    WsJob* ws,
    size_t minSize,
    bool (*done)(const void*),
    const void* doneCtx) {
  if (ws == nullptr) {
    return false;
  }
  const size_t own = recordOf(pool, ws);
  const StopWhen stop{done, doneCtx};
  bool ran = popAndRun(ws, own, threadState().popFloor, stop);
  constexpr size_t kProbes = 16;
  ran |= stealAndRun(ws, own, minSize, kProbes, stop);
  return ran;
}

// Runs a bounded batch per call (see StopForQueue): the caller goes back to its loop between
// batches, so the pool's queue and fork-join jobs are still looked at. Draining here instead let
// a steady stream of pushes keep every idle thread in this job while a task queued on the pool
// waited (84 ms behind 200 us tasks on 3 threads, against none before the shared job).
bool wsIdleShared(ThreadPool& pool, WsJob* ws, bool atTopLevel) {
  const size_t own = recordOf(pool, ws);
  StopForQueue stop(pool);
  if (atTopLevel && popAndRun(ws, own, INT64_MIN, stop)) {
    return true;
  }
  if (!ws->hint.load(std::memory_order_relaxed)) {
    return false;
  }
  constexpr size_t kProbes = 16;
  if (stealAndRun(ws, own, 1, kProbes, stop)) {
    return true;
  }
  // Nothing found by probing: clear the hint only once a full scan, after the clear, finds every
  // deque empty. Pairs with the fence in wsNoteSharedPush: a push we miss sets the hint again.
  ws->hint.store(false, std::memory_order_relaxed);
  std::atomic_thread_fence(std::memory_order_seq_cst);
  if (ws->anyWork()) {
    ws->hint.store(true, std::memory_order_relaxed);
    return stealAndRun(ws, own, 1, ~size_t{0}, stop);
  }
  return false;
}

void wsMopUp(WsJob* ws) {
  bool moreLeft;
  while (WsTask* t = ws->steal(0, moreLeft)) {
    t->runAndFree(t);
  }
}
} // namespace detail

} // namespace dispenso
