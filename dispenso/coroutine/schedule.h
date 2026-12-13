/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

/**
 * @file schedule.h
 * @ingroup group_coroutine
 * Awaitables for scheduling coroutine continuations with a dispenso ThreadPool.
 **/

#pragma once

#include <dispenso/coroutine/detail/config.h>

#if defined(DISPENSO_HAS_COROUTINES) && DISPENSO_HAS_COROUTINES
#include <coroutine>

#include <dispenso/thread_pool.h>

namespace dispenso {
namespace detail {

struct ScheduleOnAwaitable {
  explicit ScheduleOnAwaitable(ThreadPool& pool) noexcept : pool_(&pool) {}

  // Both forms currently suspend even when already running on pool_.
  bool await_ready() const noexcept {
    return false;
  }

  // Queue the continuation rather than resuming inline when the pool has
  // workers. The lambda captures only the handle, so the awaiter is never
  // touched after scheduling.
  std::coroutine_handle<> await_suspend(std::coroutine_handle<> h) const {
    if (pool_->numThreads() == 0) {
      return h;
    }
    pool_->schedule([h] { h.resume(); }, ForceQueuingTag());
    return std::noop_coroutine();
  }

  void await_resume() const noexcept {}

 private:
  ThreadPool* pool_;
};

} // namespace detail

/**
 * Submit the continuation to `pool` to run as its work. As with
 * `ThreadPool::schedule`, the pool may run it inline, for example when busy.
 * The executing thread need not be a worker. A pool with no threads runs it
 * on the calling thread, and a thread draining the pool during resize or
 * destruction may run it. Keep the suspended coroutine alive until it resumes.
 */
inline auto schedule_on(ThreadPool& pool) noexcept {
  return detail::ScheduleOnAwaitable(pool);
}

/**
 * Submit the continuation as work of `pool`, forcing queuing when the pool
 * has workers. A thread draining the pool during resize or destruction may
 * run it. With no workers, it runs on the calling thread. Keep the suspended
 * coroutine alive until it resumes.
 */
inline auto schedule_on(ThreadPool& pool, ForceQueuingTag) noexcept {
  return detail::ScheduleOnAwaitable(pool);
}

/**
 * Equivalent to `schedule_on(globalThreadPool())`, with the same inline
 * execution and lifetime rules.
 */
inline auto schedule_on() noexcept {
  return schedule_on(globalThreadPool());
}

/**
 * Equivalent to `schedule_on(globalThreadPool(), tag)`, with the same
 * queuing and lifetime rules.
 */
inline auto schedule_on(ForceQueuingTag tag) noexcept {
  return schedule_on(globalThreadPool(), tag);
}

} // namespace dispenso

#endif // DISPENSO_HAS_COROUTINES
