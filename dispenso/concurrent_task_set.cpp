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
#include <dispenso/detail/private/task_set_internal.h>
#include <dispenso/detail/thread_state.h>
#include <dispenso/detail/timestamp.h>
#include <dispenso/detail/weyl_probe.h>

namespace dispenso {

void ConcurrentTaskSet::armToken(detail::WsJob* ws) {
  ws->tokens.fetch_add(1, std::memory_order_relaxed);
#if defined(__cpp_exceptions)
  try {
#endif // __cpp_exceptions
    publishTask<false>(
        [this, ws]() { runToken(ws); },
        [this](auto&& task) { pool_.schedulePlaced(std::move(task), ForceQueuingTag()); });
#if defined(__cpp_exceptions)
  } catch (...) {
    // A token only invites idle threads: the pushes it was for still run (on their thread, or
    // through the set's waiter), and the push that armed it has already been counted and
    // published, so the schedule must not throw. Uncount the token so later pushes arm again.
    ws->tokens.fetch_sub(1, std::memory_order_relaxed);
  }
#endif // __cpp_exceptions
}

void ConcurrentTaskSet::runToken(detail::WsJob* ws) {
  // No longer queued. Pairs with the fence after a push (see spawnLocal): either the pusher sees
  // no token queued and arms one, or our scans below see its push.
  ws->tokens.fetch_sub(1, std::memory_order_seq_cst);
  const int32_t ring = detail::PerPoolPerThreadInfo::ringIndex(&pool_);
  // Spread thieves: start each scan past this thread's own deque.
  const size_t next = static_cast<size_t>(ring) + 1;
  const size_t from = ring >= 0 && next < ws->numRecords ? next : size_t{0};
  // Off the pool (a waiter took this token from the queue), leave a deque's last task to its owner,
  // which runs it next: stealing it moved a chain off its thread one task at a time. The set's
  // waiter takes it once it stops moving (see waitSlow).
  const size_t minSize = ring >= 0 ? size_t{1} : size_t{2};
  for (;;) {
    bool moreLeft = false;
    detail::WsTask* t = ws->steal(from, moreLeft, minSize);
    if (t == nullptr) {
      break;
    }
    // Work left behind: bring in another thief, so thieves double while the work lasts (each
    // successful thief invites one more). Capped so a burst cannot flood the queue with tokens.
    if (moreLeft &&
        ws->tokens.load(std::memory_order_relaxed) < static_cast<int32_t>(ws->numRecords / 2 + 1)) {
      armToken(ws);
    }
    t->runAndFree(t);
  }
}

bool ConcurrentTaskSet::helpFromDeques(size_t minSize) {
  detail::WsJob* ws = ws_.load(std::memory_order_acquire);
  if (ws == nullptr) {
    return false;
  }
  bool ran = false;
  const int32_t ring = detail::PerPoolPerThreadInfo::ringIndex(&pool_);
  if (ring >= 0 && static_cast<size_t>(ring) < ws->numRecords) {
    while (detail::WsTask* t = ws->popOwn(static_cast<size_t>(ring))) {
      t->runAndFree(t);
      ran = true;
    }
  }
  bool moreLeft;
  while (detail::WsTask* t = ws->steal(0, moreLeft, minSize)) {
    t->runAndFree(t);
    ran = true;
  }
  return ran;
}

bool ConcurrentTaskSet::waitSlow() {
  // Steal work until our set is unblocked.  Note that this is not the
  // fastest possible way to unblock the current set, but it will alleviate
  // deadlock, and should provide decent throughput for all waiters.

  // The deadlock scenario mentioned goes as follows:  N threads in the
  // ThreadPool.  Each thread is running code that is using TaskSets.  No
  // progress could be made without stealing.

  // Work may be in the central queue or in per-thread rings (via proactive
  // wake). Drain each source fully before switching to avoid oscillation.
  size_t startRing = 0;
  // Rounds with nothing to run back off (up to 4 << 6 pauses before each yield), so a waiter
  // polling the counts and deques does not pull their lines from the threads writing them.
  constexpr int kBackoff = 4;
  int idle = 0;
  int64_t lastPushed = -1;
  while (outstandingAll()) {
    // Tasks pushed onto the set's deques. Off the pool, leave a deque's last task to its owner (it
    // runs it next) while its thread keeps pushing; take it once nothing was pushed since our last
    // look (the owner is busy or blocked).
    size_t minSize = 1;
    if (detail::PerPoolPerThreadInfo::ringIndex(&pool_) < 0) {
      if (detail::WsJob* ws = ws_.load(std::memory_order_acquire)) {
        const int64_t pushedNow = ws->sumPushed();
        minSize = pushedNow != lastPushed ? 2 : 1;
        lastPushed = pushedNow;
      }
    }
    bool ran = helpFromDeques(minSize);
    // Drain the central queue, then the rings (work may have been pushed via proactive wake).
    // Recheck after every task: once our set is done, stop. These hold other work too, and a task
    // run here after our work is done can only delay us, or deadlock if it waits for whatever
    // waits on us (see docs/blocking_and_deadlock.md).
    while (anyOutstanding() && pool_.tryExecuteNext()) {
      ran = true;
    }
    while (anyOutstanding() && pool_.tryExecuteNextFromRings(startRing)) {
      ran = true;
    }
    idle = ran ? 0 : idle + 1;
    // If neither had work, yield and retry
    if (outstandingAll()) {
      for (int i = 0, n = kBackoff << std::min(idle, 6); i < n; ++i) {
        cpuRelax();
      }
      std::this_thread::yield();
    }
  }

  return testAndResetException();
}

bool ConcurrentTaskSet::tryWait(size_t maxToExecute) {
  size_t startRing = 0;
  while (outstandingAll() && maxToExecute) {
    detail::WsJob* ws = ws_.load(std::memory_order_acquire);
    bool moreLeft;
    if (detail::WsTask* t = ws != nullptr ? ws->steal(0, moreLeft) : nullptr) {
      t->runAndFree(t);
      --maxToExecute;
    } else if (pool_.tryExecuteNext()) {
      --maxToExecute;
    } else if (pool_.tryExecuteNextFromRings(startRing)) {
      --maxToExecute;
    } else {
      break;
    }
  }

  // Must check completion prior to checking exceptions, otherwise there could be a case where
  // exceptions are checked, then an exception is propagated, and then we return whether all items
  // have been completed, thus dropping the exception.
  if (outstandingAll()) {
    return false;
  }

  return !testAndResetException();
}

} // namespace dispenso
