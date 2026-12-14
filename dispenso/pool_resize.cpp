/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <dispenso/detail/private/thread_pool_internal.h>
#include <dispenso/detail/thread_state.h>
#include <dispenso/detail/ws_job.h>

#include <algorithm>
#include <thread>

namespace dispenso {

using detail::bindToNode;
using detail::getAdjustedThreadCount;
using detail::NodeSets;
using detail::processNodeSets;
using detail::readTopologyOnFirstThread;
using detail::setWakeNodes;

void ThreadPool::resizeLocked(ssize_t sn) {
  sn = getAdjustedThreadCount(sn);

  assert(sn >= 0);
  size_t n = static_cast<size_t>(sn);

  if (n == threads_.size()) {
    return;
  }

  // Stop ALL threads, drain work, rebuild wake state, restart.
  // Resize is a rare operation; correctness and simplicity take priority
  // over performance here. We must stop all threads before rebuilding
  // wakeState_ because sleeping threads hold references to EpochWaiters
  // inside the wake state — replacing it while threads sleep would
  // invalidate those futex addresses.
  for (auto& t : threads_) {
    t.stop();
  }
  {
    auto* ws = detail::consumeLoad(wakeState_);
    if (ws) {
      ws->wakeAll();
    }
  }

  // Drain central queue while threads are stopping
  while (tryExecuteNext()) {
  }

  for (auto& t : threads_) {
    t.thread_.join();
  }
  threads_.clear();

  // Drain all rings in the arena (including shadow entries from prior resize-up)
  runStrandedRings(0, rings_.size());

  // Run what the stopped threads' deques still hold (a set handed to a
  // thread outside the pool for its wait, say), and retire the task sets' shared job rather than
  // free it, since a wait in flight may hold it; the next push makes one for the new size.
  if (detail::WsJob* job = sharedWs_.exchange(nullptr, std::memory_order_acq_rel)) {
    detail::wsMopUp(job);
    retiredWs_.push_back(job);
  }

  // Rebuild infrastructure for new size — no lock needed.
  // Pool threads are stopped. External schedule() calls use atomic loads
  // and ConcurrentObjectArena (stable pointers) — safe to race.
  if (n > 0) {
    if (n > rings_.size()) {
      rings_.grow_by(n - rings_.size());
    }
    numRings_.store(n, std::memory_order_release);

    auto newWake = detail::makeAligned<detail::PoolWakeState>(static_cast<int32_t>(n));
    setWakeNodes(*newWake, *processNodeSets(), n);
    auto* rawNewWake = newWake.get();
    // Retained for the lifetime of the pool — never freed here. Freeing a retired
    // PoolWakeState would race a concurrent lock-free schedule() that still holds
    // the old wakeState_ pointer (use-after-free). See wakeStateGraveyard_ docs.
    wakeStateGraveyard_.push_back(std::move(newWake));
    DISPENSO_TSAN_ANNOTATE_HAPPENS_BEFORE(&wakeState_);
    wakeState_.store(rawNewWake, std::memory_order_release);
  } else {
    wakeState_.store(nullptr, std::memory_order_release);
  }

  poolLoadFactor_.store(static_cast<ssize_t>(n * poolLoadMultiplier_), std::memory_order_relaxed);
  numThreads_.store(sn, std::memory_order_relaxed);
  strandCheckThreads_.store(sn, std::memory_order_relaxed);
  numNotWorking_.store(static_cast<int32_t>(n), std::memory_order_relaxed);

  // A producer that read the old size may still publish to a ring at or above n, or with no
  // threads left to the central queue, after the drains above. Pairs with runIfStranded: after
  // this fence, either the drains below see its push or its reload sees the new count, and it runs
  // the work itself.
  enqueueFence_.heavy();
  runStrandedRings(n, rings_.size());

  // Start new threads (after counter setup so a thread that immediately finds
  // work can safely decrement numNotWorking_ without being overwritten).
  const std::shared_ptr<const NodeSets> nodeSets = processNodeSets();
  for (size_t i = 0; i < n; ++i) {
    threads_.emplace_back();
    int32_t ringIdx = static_cast<int32_t>(i);
    if (enableEpochWaiter_.load(std::memory_order_acquire)) {
      threads_.back().setThread(
          std::thread([this, &back = threads_.back(), ringIdx, nodeSets, numThreads = n]() {
            bindToNode(*nodeSets, static_cast<size_t>(ringIdx), numThreads);
            threadLoopWake(back, ringIdx);
          }));
    } else {
      threads_.back().setThread(
          std::thread([this, &back = threads_.back(), ringIdx, nodeSets, numThreads = n]() {
            bindToNode(*nodeSets, static_cast<size_t>(ringIdx), numThreads);
            threadLoopPoll(back, ringIdx);
          }));
    }
  }

  if (!sn) {
    // Pool will run future tasks inline since we have no threads, but we still need to empty
    // current set of tasks
    while (tryExecuteNext()) {
    }
  }
}

void ThreadPool::runStrandedRings(size_t from, size_t to) noexcept {
  OnceFunction task;
  for (size_t i = from; i < to; ++i) {
    while (rings_[i].try_pop(task)) {
      executeNext(std::move(task));
    }
  }
}

void ThreadPool::runStranded(size_t live, size_t usedRings) noexcept {
  runStrandedRings(live, usedRings);
  if (live == 0) {
    while (tryExecuteNext()) {
    }
  }
}

detail::WsJob* ThreadPool::makeSharedWsJob() {
  detail::WsJob* job = sharedWs_.load(std::memory_order_acquire);
  if (job == nullptr) {
    detail::WsJob* made = detail::WsJob::create(static_cast<size_t>(numThreads()));
    if (sharedWs_.compare_exchange_strong(job, made, std::memory_order_acq_rel)) {
      job = made;
    } else {
      detail::WsJob::destroy(made);
    }
  }
  return job;
}

} // namespace dispenso
