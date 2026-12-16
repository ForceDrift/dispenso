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

moodycamel::ProducerToken TaskSet::makeToken(moodycamel::ConcurrentQueue<OnceFunction>& pool) {
  return moodycamel::ProducerToken(pool);
}

bool TaskSet::waitSlow() {
  // Steal work until our set is unblocked.
  // The deadlock scenario mentioned goes as follows:  N threads in the
  // ThreadPool.  Each thread is running code that is using TaskSets.  No
  // progress could be made without stealing.

  // First drain our own producer token (work we enqueued), if we ever enqueued any.
  if (owner().hasToken) {
    while (pool_.tryExecuteNextFromProducerToken(token())) {
    }
  }

  // Then drain central queue, rings, repeat until done.
  size_t startRing = 0;
  // This set's tasks may be in the pool's shared job. While we wait, this
  // thread pops its deque only down to the set's first push: tasks below it belong to the sets
  // enclosing this one, and running them here would nest their work inside our wait.
  int64_t& floor = detail::wsPopFloor();
  const int64_t savedFloor = floor;
  if (owner().wsMark != kNoMark) {
    floor = detail::PerPoolPerThreadInfo::ringIndex(&pool_) == owner().wsMarkRing ? owner().wsMark
                                                                                  : INT64_MAX;
    floor = std::max(floor, savedFloor);
  }
  // Rounds that find nothing back off (up to 4 << 6 pauses before each yield), so a
  // waiter whose remaining tasks run elsewhere does not keep pulling other threads' deque lines
  // (as ConcurrentTaskSet::waitSlow).
  constexpr int kBackoff = 4;
  int idle = 0;
  while (outstanding()) {
    bool ran = false;
    if (detail::WsJob* ws = pool_.sharedWs_.load(std::memory_order_acquire)) {
      // Stops once the set is done, like the loops below.
      ran = detail::wsHelpShared(
          pool_,
          ws,
          1,
          [](const void* set) { return !static_cast<const TaskSet*>(set)->outstanding(); },
          this);
    }
    // Recheck after every task, as ConcurrentTaskSet::waitSlow does.
    while (outstanding() && pool_.tryExecuteNext()) {
      ran = true;
    }
    while (outstanding() && pool_.tryExecuteNextFromRings(startRing)) {
      ran = true;
    }
    if (outstanding()) {
      idle = ran ? 0 : idle + 1;
      for (int i = 0, n = kBackoff << std::min(idle, 6); i < n; ++i) {
        cpuRelax();
      }
      std::this_thread::yield();
    }
  }
  floor = savedFloor;
  owner().wsMark = kNoMark;

  return testAndResetException();
}

bool TaskSet::tryWait(size_t maxToExecute) {
  ssize_t maxToExe = static_cast<ssize_t>(maxToExecute);
  while (outstanding() && maxToExe) {
    if (owner().hasToken && pool_.tryExecuteNextFromProducerToken(token())) {
      --maxToExe;
    } else {
      break;
    }
  }

  // Must check completion prior to checking exceptions, otherwise there could be a case where
  // exceptions are checked, then an exception is propagated, and then we return whether all items
  // have been completed, thus dropping the exception.

  // This set's tasks in its owner's deque, newest first and no lower than its first push (as
  // in waitSlow); only the owner thread can pop them.
  if (owner().wsMark != kNoMark && maxToExe &&
      detail::PerPoolPerThreadInfo::ringIndex(&pool_) == owner().wsMarkRing) {
    if (detail::WsJob* ws = pool_.sharedWs_.load(std::memory_order_acquire)) {
      const size_t own = static_cast<size_t>(owner().wsMarkRing);
      int64_t& floor = detail::wsPopFloor();
      const int64_t savedFloor = floor;
      floor = std::max(owner().wsMark, savedFloor);
      while (own < ws->numRecords && outstanding() && maxToExe) {
        detail::WsTask* t = ws->popOwnAbove(own, floor);
        if (t == nullptr) {
          break;
        }
        t->runAndFree(t);
        --maxToExe;
      }
      floor = savedFloor;
    }
  }

  size_t startRing = 0;
  while (outstanding() && maxToExe) {
    if (pool_.tryExecuteNext()) {
      --maxToExe;
    } else if (pool_.tryExecuteNextFromRings(startRing)) {
      --maxToExe;
    } else {
      break;
    }
  }

  if (outstanding()) {
    return false;
  }

  owner().wsMark = kNoMark;
  return !testAndResetException();
}

} // namespace dispenso
