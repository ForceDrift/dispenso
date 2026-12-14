/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <dispenso/detail/private/thread_pool_internal.h>
#include <dispenso/detail/quanta.h>
#include <dispenso/detail/thread_state.h>
#include <dispenso/detail/ws_job.h>

#include <algorithm>
#include <thread>

namespace dispenso {

using detail::ForkJoinClock;
using detail::forkJoinClock;
using detail::forkJoinNow;

namespace {
// The producer's view of its job entry's pace: moving averages of the gap between jobs and of their
// length, which set the warm window (see tryForkJoin).
//
// An exponential moving average giving the new sample a quarter of the weight: avg' = (3 avg + x)
// / 4, in integer ticks. It follows a change of pace within a few jobs, while one odd gap or job
// moves it by only a quarter of the difference. Zero means no sample yet; the first one seeds it.
inline int64_t movingAverage(int64_t avg, int64_t sample) {
  return avg != 0 ? (3 * avg + sample) / 4 : sample;
}

// Whether a newly computed warm window should be published. Every worker reads it after every
// job, so a store invalidates that line in every worker's cache: it is stored only when it
// switches between off (zero) and on, or moves by more than an eighth of its current value, so a
// steady stream of similar jobs leaves the line shared.
inline bool warmWindowChanged(int64_t oldTicks, int64_t newTicks) {
  if ((oldTicks == 0) != (newTicks == 0)) {
    return true;
  }
  int64_t diff = newTicks > oldTicks ? newTicks - oldTicks : oldTicks - newTicks;
  return diff > oldTicks / 8;
}
} // namespace

namespace {
// The fork-join job whose slot this thread is running, innermost (null and 0 outside any): its
// job entry and generation. A job opened meanwhile records it as its parent (JobEntry::parent).
struct RunningJob {
  const void* slot;
  uint64_t gen;
};
DISPENSO_THREAD_LOCAL RunningJob g_runningJob = {nullptr, 0};
} // namespace

void ThreadPool::forkJoinRun(
    JobEntry& js,
    detail::JobDescriptor& job,
    size_t slot,
    size_t numSlots) {
  // The job cannot close while one of its slots runs, so js.gen is the job's generation.
  const RunningJob outer = g_runningJob;
  g_runningJob = {&js, js.gen.load(std::memory_order_relaxed)};
#if defined(__cpp_exceptions)
  try {
    job.run(job, slot, numSlots);
  } catch (...) {
    if (!js.failed.exchange(true, std::memory_order_acq_rel)) {
      js.exception = std::current_exception();
    }
  }
#else
  job.run(job, slot, numSlots);
#endif // __cpp_exceptions
  g_runningJob = outer;
}

struct ThreadPool::ForkJoinPolicy {
  ThreadPool& pool;
  JobEntry& js;
  detail::JobDescriptor* job;
  bool shared;
  // A region's (kSharedNoHelpers job's) own work beyond its slots, which its caller runs while it
  // waits for them (see idle).
  void (*waitHelp)(detail::JobDescriptor&);
  // Whether the job is a region, whose caller yields its CPU once it has waited a while (see idle).
  bool region;
  // When the caller started waiting for slots other threads run (0: not yet).
  int64_t waitStart = 0;
  // The job's generation.
  uint64_t gen;
  size_t numSlots;
  size_t owners;
  detail::PoolWakeState* ws;
  size_t rings;
  // Whether the job is old enough that an owner that has not claimed its slot yet is late.
  bool late = false;
  // A pool worker's working flag (see startWork), for a worker taking part from its thread loop:
  // it counts as working from its first slot on, not once the job is over. Wake decisions count
  // the threads not working as searching for work, and a worker inside a job is not, so pushes
  // made meanwhile (from the job's slots, a region's tasks, or other threads) woke no sleeper
  // while every awake thread was in the job (the tasks waited for a thread to leave it).
  bool* isWorking = nullptr;

  // wakeState and numRings are the participant's own copies of the pool's (see
  // forkJoinParticipate and tryForkJoin), so a job does not read those lines again.
  ForkJoinPolicy(
      ThreadPool& p,
      JobEntry& slot,
      detail::JobDescriptor* jobDesc,
      detail::JobOwnership ownership,
      const detail::ForkJoinTree::View& view,
      size_t numOwners,
      detail::PoolWakeState* wakeState,
      size_t numRings,
      void (*help)(detail::JobDescriptor&))
      : pool(p),
        js(slot),
        job(jobDesc),
        shared(ownership != detail::JobOwnership::kOwned),
        waitHelp(ownership == detail::JobOwnership::kSharedNoHelpers ? help : nullptr),
        region(ownership == detail::JobOwnership::kSharedNoHelpers),
        gen(view.gen),
        numSlots(view.shape.numSlots),
        owners(numOwners),
        ws(wakeState),
        rings(numRings) {}

  // The grace is the job's age, not a waiter's: when a whole group is late, its slots are then
  // taken back to back, by several takers, instead of each costing another grace period.
  bool isLate() {
    if (!late) {
      late = forkJoinNow() - js.startTicks.load(std::memory_order_relaxed) >=
          forkJoinClock().stealGrace;
    }
    return late;
  }
  // Helping (as opposed to waiting) only pays once owners are late, or at once in a shared job.
  bool shouldHelp() {
    return shared || isLate();
  }
  // Take an unclaimed slot when its owner cannot claim it soon: no pool thread owns it, the
  // owner is parked, or the owner is late.
  bool mayTake(size_t slot) {
    if (shared || isLate()) {
      return true;
    }
    // Inverse of the owner ranges [r * n / owners, (r + 1) * n / owners).
    size_t owner = ((slot + 1) * owners - 1) / numSlots;
    return owner >= rings || ws->isSleeping(static_cast<int32_t>(owner));
  }
  void run(size_t slot) {
    if (isWorking != nullptr && !*isWorking) {
      pool.markWorkDone(*isWorking);
    }
    pool.forkJoinRun(js, *job, slot, numSlots);
  }
  // The caller waits for slots running on other threads. Meanwhile it runs only work its job
  // already depends on: work the caller's job does not wait for could keep it from returning for
  // as long as that work runs, and work that waits for something the caller does after this job
  // never returns at all (a background loop that a region's caller stopped after the region hung
  // in it, 2026-11). Work the job does depend on adds no wait the caller did not already have, so
  // it can deadlock only where waiting alone would (docs/blocking_and_deadlock.md). That is the
  // unclaimed slots of jobs opened from inside the job's own slots (a parallel_for nested in it:
  // its caller holds one of the job's slots until it is done), which a plain job's caller helps
  // with every kForkJoinHelpInterval spins, and a kSharedNoHelpers job's (a region's) own work
  // beyond its slots, which its caller runs through waitHelp. Every job can be finished by its
  // caller alone (it takes unclaimed slots in waitSlot), so no other work is needed for progress.
  void idle(size_t spins) {
    if (waitHelp) {
      // Work on the job itself (a region's tasks) until it has none left; once only, since what is
      // left then is slots finishing.
      auto* help = waitHelp;
      waitHelp = nullptr;
      help(*job);
      return;
    }
    if (!region && (spins & (kForkJoinHelpInterval - 1)) == kForkJoinHelpInterval - 1 &&
        pool.helpDependentJobs(js, gen, ws, rings)) {
      return;
    }
    // A region's last slots belong to participants leaving it, which may be preempted when the
    // machine is oversubscribed (callers outside the pool); spinning on, the caller would hold the
    // CPU one of them needs. So after spinning regionYieldAfter (8 us), timed rather than counted
    // since a cpuRelax() takes ~50 ns on a Xeon and ~1 ns on Apple silicon, it yields on every
    // check. Other jobs' callers only spin: yielding there, even after 28 us, made parallel_for
    // from 8 threads at once 1.85x slower on a 10-core Mac (the caller lost its CPU for long).
    if (region && (spins & (kForkJoinYieldCheckInterval - 1)) == kForkJoinYieldCheckInterval - 1) {
      int64_t now = forkJoinNow();
      if (waitStart == 0) {
        waitStart = now;
      } else if (now - waitStart >= forkJoinClock().regionYieldAfter) {
        std::this_thread::yield();
        return;
      }
    }
    detail::cpuRelax();
  }
};

namespace {
// Whether the job open in slot `job` at generation `gen` was opened, directly or through other
// open jobs, from inside a slot of the job open in `self` at `selfGen`. Each step reads a slot's
// parent fields between two reads of its generation, so fields of a later job in that slot are
// not taken for the open job's. Open jobs nest strictly (a job's parent stays open while it is),
// so the chain has no cycles; the bound only guards against reading a chain that is changing.
template <typename Slot>
bool opensUnder(const Slot& job, uint64_t gen, const Slot& self, uint64_t selfGen) {
  const Slot* s = &job;
  uint64_t sGen = gen;
  for (size_t depth = 0; depth < 64; ++depth) {
    const Slot* p = s->parent.load(std::memory_order_acquire);
    uint64_t pGen = s->parentGen.load(std::memory_order_acquire);
    if (s->gen.load(std::memory_order_acquire) != sGen || p == nullptr) {
      return false;
    }
    if (p == &self) {
      return pGen == selfGen;
    }
    if (p->gen.load(std::memory_order_acquire) != pGen) {
      return false;
    }
    s = p;
    sGen = pGen;
  }
  return false;
}
} // namespace

bool ThreadPool::helpDependentJobs(
    JobEntry& self,
    uint64_t gen,
    detail::PoolWakeState* ws,
    size_t rings) {
  bool helped = false;
  for (size_t k = 0; k < kJobEntries; ++k) {
    JobEntry& o = fj().jobs[k];
    if (&o == &self) {
      continue;
    }
    uint64_t oGen = o.gen.load(std::memory_order_acquire);
    if (!(oGen & 1) || !opensUnder(o, oGen, self, gen)) {
      continue;
    }
    detail::JobDescriptor* job = o.job.load(std::memory_order_acquire);
    size_t numSlots = o.numSlots.load(std::memory_order_acquire);
    size_t owners = o.numOwners.load(std::memory_order_acquire);
    detail::JobOwnership ownership = o.ownership.load(std::memory_order_acquire);
    // A region takes no helpers (its slots are its participants' entries).
    if (o.gen.load(std::memory_order_relaxed) != oGen ||
        ownership == detail::JobOwnership::kSharedNoHelpers) {
      continue;
    }
    auto view = o.tree.view(oGen, numSlots, o.gen);
    ForkJoinPolicy policy(*this, o, job, ownership, view, owners, ws, rings, nullptr);
    o.tree.helpAll(view, policy);
    helped = true;
  }
  return helped;
}

size_t ThreadPool::helpOpenJobs(size_t hint) {
  auto* ws = detail::consumeLoad(wakeState_);
  if (!ws) {
    return 0;
  }
  const size_t rings = static_cast<size_t>(ws->numThreads());
  // The shared jobs this thread found nothing to take in: their slots only go from unclaimed to
  // claimed, so a later look at the same job finds nothing either. Each job's scan reads a line
  // per slot, and every idle participant of a region scans, so this keeps them off those lines.
  detail::ThreadState& state = detail::threadState();
  static_assert(
      sizeof(state.openJobsSeen) / sizeof(state.openJobsSeen[0]) == kJobEntries,
      "one generation per fork-join job entry");
  uint64_t* seenGen = state.openJobsSeen;
  if (state.openJobsPool != this) {
    std::fill(seenGen, seenGen + kJobEntries, uint64_t{0});
    state.openJobsPool = this;
  }
  size_t ran = 0;
  for (size_t k = 0; k < kJobEntries; ++k) {
    JobEntry& o = fj().jobs[k];
    uint64_t gen = o.gen.load(std::memory_order_acquire);
    if (!(gen & 1) || seenGen[k] == gen) {
      continue;
    }
    detail::JobDescriptor* job = o.job.load(std::memory_order_acquire);
    size_t numSlots = o.numSlots.load(std::memory_order_acquire);
    size_t owners = o.numOwners.load(std::memory_order_acquire);
    detail::JobOwnership ownership = o.ownership.load(std::memory_order_acquire);
    // Never another region: a region participant inside another region's participation would
    // hold that region open until its own ends.
    if (o.gen.load(std::memory_order_relaxed) != gen ||
        ownership == detail::JobOwnership::kSharedNoHelpers) {
      continue;
    }
    auto view = o.tree.view(gen, numSlots, o.gen);
    ForkJoinPolicy policy(*this, o, job, ownership, view, owners, ws, rings, nullptr);
    // One group's worth of slots, at a place that depends on the helper (hint), so that many
    // helpers spread over the job rather than all reading every slot's line.
    const size_t took = o.tree.helpSome(
        view, policy, hint * detail::ForkJoinTree::kFanout, detail::ForkJoinTree::kFanout);
    if (took == 0 && ownership != detail::JobOwnership::kOwned) {
      // (In an owned job, slots refused before the owners were late may be taken later.)
      seenGen[k] = gen;
    }
    ran += took;
  }
  return ran;
}

bool ThreadPool::forkJoinParticipate(
    JobEntry& js,
    int32_t ringIndex,
    uint64_t& seenGen,
    detail::PoolWakeState* ws,
    size_t rings,
    bool& isWorking) {
  uint64_t gen = js.gen.load(std::memory_order_acquire);
  seenGen = gen;
  if (!(gen & 1)) {
    return false;
  }
  // Each description field publishes independently. Seeing a field from a later job makes
  // the older generation's close happen before the validation load below.
  detail::JobDescriptor* job = js.job.load(std::memory_order_acquire);
  size_t numSlots = js.numSlots.load(std::memory_order_acquire);
  size_t owners = js.numOwners.load(std::memory_order_acquire);
  detail::JobOwnership ownership = js.ownership.load(std::memory_order_acquire);
  bool cascade = js.cascade.load(std::memory_order_acquire);
  if (js.gen.load(std::memory_order_relaxed) != gen) {
    return false;
  }
  size_t owner = static_cast<size_t>(ringIndex);
  if (owner >= owners) {
    // Not a participant (e.g. the loop's maxThreads leaves us out).
    return false;
  }
  if (cascade) {
    // Wake our cascade target group before starting our own slots.
    int32_t wakeCount = static_cast<int32_t>(std::min(owners, rings));
    int32_t target = ws->cascadeTargetFor(ringIndex, wakeCount);
    if (target >= 0) {
      ws->cascadeWake(target);
    }
  }
  auto view = js.tree.view(gen, numSlots, js.gen);
  ForkJoinPolicy policy(*this, js, job, ownership, view, owners, ws, rings, nullptr);
  policy.isWorking = &isWorking;
  size_t ran =
      js.tree.participate(view, owner * numSlots / owners, (owner + 1) * numSlots / owners, policy);
  return ran > 0;
}

bool ThreadPool::tryForkJoin(
    detail::JobDescriptor& jobDesc,
    size_t numSlots,
    size_t numOwners,
    size_t callerOwner,
    detail::JobOwnership ownership,
    void (*waitHelp)(detail::JobDescriptor&)) {
  if (numSlots < 2 || numSlots > detail::ForkJoinTree::kMaxSlots || numOwners == 0 ||
      numOwners > numSlots || callerOwner >= numOwners) {
    return false;
  }
  auto* ws = detail::consumeLoad(wakeState_);
  if (!ws) {
    return false;
  }
  ForkJoinState& fjs = fj();
  // Take the first free job entry.
  size_t entryIndex = 0;
  for (;; ++entryIndex) {
    if (entryIndex == kJobEntries) {
      return false;
    }
    bool expected = false;
    std::atomic<bool>& busy = fjs.jobs[entryIndex].busy;
    if (!busy.load(std::memory_order_relaxed) &&
        busy.compare_exchange_strong(expected, true, std::memory_order_acquire)) {
      break;
    }
  }
  JobEntry& js = fjs.jobs[entryIndex];
  // The other entries open only while entry 0 is busy, so their owners may well be busy too: let
  // every participant take any unclaimed slot at once.
  if (entryIndex > 0 && ownership == detail::JobOwnership::kOwned) {
    ownership = detail::JobOwnership::kShared;
  }
  const ForkJoinClock& clock = forkJoinClock();
  int64_t start = forkJoinNow();
  // Clamp the gap so a long idle period is forgotten after a few close jobs.
  int64_t gap =
      js.endTicks != 0 ? std::min(start - js.endTicks, 4 * clock.maxWarmGap) : clock.maxWarmGap;
  js.gapAvgTicks = movingAverage(js.gapAvgTicks, gap);
  if (entryIndex == 0) {
    // Keep workers warm for about twice the recent gap between jobs plus a job's length (a worker
    // that finishes early also waits out the rest of the job), but only for jobs that come at
    // least as close together as they are long: then the spinning costs at most about three
    // times the job's own CPU, and a wake (tens of us) is a real part of each job. For long jobs
    // it is not, and workers spinning through the rest of the job slow their SMT siblings that
    // are still working. Entry 0's jobs set the pace; the others open only while it is busy.
    bool warm = js.gapAvgTicks <= clock.maxWarmGap && js.lenAvgTicks <= clock.maxWarmLen &&
        js.gapAvgTicks <= js.lenAvgTicks;
    int64_t warmTicks = warm ? 2 * js.gapAvgTicks + js.lenAvgTicks : 0;
    if (warmWindowChanged(fjs.warmTicks.load(std::memory_order_relaxed), warmTicks)) {
      fjs.warmTicks.store(warmTicks, std::memory_order_relaxed);
    }
  }
  uint64_t closed = js.gen.load(std::memory_order_relaxed);
#if defined(__cpp_exceptions)
  try {
    js.tree.reserve(numSlots, closed);
  } catch (...) {
    js.busy.store(false, std::memory_order_release);
    throw;
  }
#else
  js.tree.reserve(numSlots, closed);
#endif
  // Store each field only on change. Each store is a release so a reader that observes any
  // field from this generation also observes the previous generation closed. The descriptor
  // address may be reused and its pointer store may be skipped.
  if (js.numSlots.load(std::memory_order_relaxed) != numSlots) {
    js.numSlots.store(numSlots, std::memory_order_release);
  }
  if (js.numOwners.load(std::memory_order_relaxed) != numOwners) {
    js.numOwners.store(numOwners, std::memory_order_release);
  }
  if (js.ownership.load(std::memory_order_relaxed) != ownership) {
    js.ownership.store(ownership, std::memory_order_release);
  }
  if (js.job.load(std::memory_order_relaxed) != &jobDesc) {
    js.job.store(&jobDesc, std::memory_order_release);
  }
  const size_t rings = static_cast<size_t>(ws->numThreads());
  int32_t wakeCount = static_cast<int32_t>(std::min(numOwners, rings));
  bool cascade = enableEpochWaiter_.load(std::memory_order_acquire) && ws->totalSleeping() > 0;
  if (js.cascade.load(std::memory_order_relaxed) != cascade) {
    js.cascade.store(cascade, std::memory_order_release);
  }
  // The job whose slot this thread is running, if any: this job is part of that slot's work.
  const auto* parent = static_cast<const JobEntry*>(g_runningJob.slot);
  if (js.parent.load(std::memory_order_relaxed) != parent) {
    js.parent.store(parent, std::memory_order_release);
  }
  if (js.parentGen.load(std::memory_order_relaxed) != g_runningJob.gen) {
    js.parentGen.store(g_runningJob.gen, std::memory_order_release);
  }
  js.startTicks.store(start, std::memory_order_relaxed);
  // Release: a reader that sees the job sees its description and the tree storage.
  js.gen.store(closed + 1, std::memory_order_release);

  // Spinning owners see gen change. Parked ones are woken as a tree: the caller bumps every
  // owner group's epoch (so nobody parks on a stale one) and wakes group 0, and each cascade
  // host wakes its target group as it joins, so the futex wakes happen in parallel instead of
  // one after another here. A host that is busy elsewhere delays its target group, and the
  // slots of threads that stay parked are taken by the other participants.
  //
  // A job in another slot opens while slot 0's job runs (a loop started from a task, a graph
  // node or a region task), so its hosts are likely busy in other jobs and the cascade would
  // stall: five tasks each running a 10M-element parallel_for at once used 16-19 of 112 threads
  // when the pool was cold. Such a job wakes every group itself; it is large enough to be
  // worth a few futex wakes on the opening thread.
  int32_t lastGroup = (wakeCount - 1) / ws->groupSize();
  if (cascade && entryIndex > 0) {
    for (int32_t g = 0; g <= lastGroup; ++g) {
      ws->waiterFor(g * ws->groupSize()).bumpAndWakeAll();
    }
  } else if (cascade) {
    for (int32_t g = 1; g <= lastGroup; ++g) {
      ws->waiterFor(g * ws->groupSize()).bump();
    }
    ws->cascadeWake(0);
  } else if (enableEpochWaiter_.load(std::memory_order_relaxed)) {
    // Nobody was asleep when we looked, but a worker may have been about to park, having last
    // looked at this slot's gen before we stored it. Pairs with the fence after a worker's
    // enterSleep:
    // either it sees the job, or we see it asleep now and wake its group. That takes a narrow
    // window, so the groups are simply woken one after another.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (ws->totalSleeping() > 0) {
      for (int32_t g = 0; g <= lastGroup; ++g) {
        ws->waiterFor(g * ws->groupSize()).bumpAndWakeAll();
      }
    }
  }

  auto view = js.tree.view(closed + 1, numSlots, js.gen);
  ForkJoinPolicy policy(*this, js, &jobDesc, ownership, view, numOwners, ws, rings, waitHelp);
  js.tree.runOwned(
      view, callerOwner * numSlots / numOwners, (callerOwner + 1) * numSlots / numOwners, policy);
  js.tree.joinAll(view, policy);
  std::exception_ptr failure;
  if (js.failed.load(std::memory_order_acquire)) {
    failure = std::move(js.exception);
    js.exception = nullptr;
    js.failed.store(false, std::memory_order_relaxed);
  }
  js.endTicks = forkJoinNow();
  int64_t len = js.endTicks - start;
  js.lenAvgTicks = movingAverage(js.lenAvgTicks, len);
  // Every slot is claimed and finished, so no further claim can succeed; close the job.
  js.gen.store(closed + 2, std::memory_order_release);
  js.busy.store(false, std::memory_order_release);
#if defined(__cpp_exceptions)
  if (failure) {
    std::rethrow_exception(failure);
  }
#endif // __cpp_exceptions
  return true;
}

} // namespace dispenso
