/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

// Internal to the library (not installed): what thread_pool.cpp, fork_join.cpp, pool_placement.cpp
// and pool_resize.cpp share.

#pragma once

#include <cstdint>
#include <memory>
#include <vector>

#include <dispenso/cpu_set.h>
#include <dispenso/detail/timestamp.h>
#include <dispenso/thread_pool.h>

namespace dispenso {
namespace detail {

// Fork-join times (the steal grace and the warm window) are FastClock ticks, kept signed so
// differences can go negative. Its limits, in nanoseconds (converted to ticks once, below):
//
// How long a job is open before waiters take over slots whose awake owners have not claimed them
// yet: taking them early only serializes the work on the taker. Long enough for a spinning owner to
// see the job and claim; parked owners' slots do not wait for it (see ForkJoinPolicy::mayTake).
constexpr int64_t kStealGraceNs = 4000;
// Workers stay warm (spin instead of parking) only for jobs that average at most this far apart
// and this long (see tryForkJoin).
constexpr int64_t kMaxWarmGapNs = 300000;
constexpr int64_t kMaxWarmLenNs = 300000;
// How long a region's caller spins on the region's last slots before it starts yielding its CPU
// (see ForkJoinPolicy::idle).
constexpr int64_t kRegionYieldAfterNs = 8000;

// The limits above in FastClock ticks, converted once.
struct ForkJoinClock {
  int64_t stealGrace;
  int64_t maxWarmGap;
  int64_t maxWarmLen;
  int64_t regionYieldAfter;
};

inline const ForkJoinClock& forkJoinClock() {
  static const ForkJoinClock clock{
      static_cast<int64_t>(FastClock::fromNs(kStealGraceNs)),
      static_cast<int64_t>(FastClock::fromNs(kMaxWarmGapNs)),
      static_cast<int64_t>(FastClock::fromNs(kMaxWarmLenNs)),
      static_cast<int64_t>(FastClock::fromNs(kRegionYieldAfterNs))};
  return clock;
}

// The pool's thread count for a request, capped by DISPENSO_MAX_THREADS_PER_POOL (thread_pool.cpp).
size_t getAdjustedThreadCount(size_t requested);

// NUMA placement of pool threads (pool_placement.cpp).
// The node sets in binding order, and each set's NUMA node number.
struct NodeSets {
  std::vector<dispenso::CpuSet> sets;
  std::vector<int32_t> nodes;
};
std::shared_ptr<const NodeSets> processNodeSets();
void bindToNode(const NodeSets& nodeSets, size_t ring, size_t n);
void setWakeNodes(PoolWakeState& ws, const NodeSets& nodeSets, size_t n);
void readTopologyOnFirstThread(int32_t ringIdx);

} // namespace detail

inline void ThreadPool::markWorkDone(bool& isWorking) {
  if (!isWorking) {
    numNotWorking_.fetch_sub(1, std::memory_order_relaxed);
    isWorking = true;
  }
}

} // namespace dispenso
