/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

/**
 * @file schedule.h
 * @ingroup group_coroutine
 * Awaitable that moves a coroutine's continuation onto a dispenso ThreadPool.
 **/

#pragma once

#include <dispenso/coroutine/detail/config.h>

#if defined(__cpp_impl_coroutine) && __cpp_impl_coroutine >= 201902L
#include <coroutine>

#include <dispenso/thread_pool.h>

namespace dispenso {
namespace detail {

struct ScheduleOnAwaitable {
  explicit ScheduleOnAwaitable(ThreadPool& pool) noexcept : pool_(&pool) {}

  // An explicit redistribution point: always yield, even if already on pool_.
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
 * Queue the coroutine's continuation on `pool`, even when called from a
 * thread already running on `pool`. If `pool` has no threads, resume inline.
 */
inline auto schedule_on(ThreadPool& pool) noexcept {
  return detail::ScheduleOnAwaitable(pool);
}

/**
 * Queue the coroutine's continuation on the global thread pool, even when
 * called from a thread already running on that pool. If the pool has no
 * threads, resume inline.
 */
inline auto schedule_on() noexcept {
  return schedule_on(globalThreadPool());
}

} // namespace dispenso

#endif // defined(__cpp_impl_coroutine) && __cpp_impl_coroutine >= 201902L
