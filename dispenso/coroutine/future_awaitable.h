/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

/**
 * @file future_awaitable.h
 * @ingroup group_coroutine
 * `operator co_await` for `dispenso::Future<T>`.
 **/

#pragma once

#include <dispenso/coroutine/detail/config.h>

#if defined(__cpp_impl_coroutine) && __cpp_impl_coroutine >= 201902L

#include <atomic>
#include <coroutine>
#include <type_traits>
#include <utility>

#include <dispenso/future.h>
#include <dispenso/platform.h>
#include <dispenso/schedulable.h>

namespace dispenso {
namespace detail {

/** Awaiter that resumes the coroutine when a Future becomes ready. */
template <typename T>
struct FutureAwaiter {
  explicit FutureAwaiter(Future<T> future) : future_(std::move(future)) {}

  bool await_ready() const {
    return future_.is_ready();
  }

  std::coroutine_handle<> await_suspend(std::coroutine_handle<> handle) {
    handle_ = handle;
    future_.then(
        [this](Future<T>&&) {
          auto previous = status_.exchange(kCallbackDone, std::memory_order_acq_rel);
          if (previous == kSuspended) {
            handle_.resume();
          }
        },
        kImmediateInvoker);

    if (status_.exchange(kSuspended, std::memory_order_acq_rel) == kCallbackDone) {
      return handle_;
    }
    return std::noop_coroutine();
  }

  T await_resume() {
    if constexpr (std::is_void_v<T>) {
      future_.get();
    } else if constexpr (std::is_reference_v<T> || std::is_copy_constructible_v<T>) {
      return future_.get();
    } else {
      return future_.take();
    }
  }

 private:
  enum Status : int { kSuspending, kSuspended, kCallbackDone };

  std::atomic<int> status_{kSuspending};
  std::coroutine_handle<> handle_{};
  Future<T> future_;
};

} // namespace detail

// Awaiting an lvalue shared Future must not move a move-only result out of the
// shared state and strand every other copy. Copyable results (and references)
// can be awaited through an lvalue; a move-only result requires explicitly
// consuming the future with co_await std::move(future).
/**
 * Make a shared `Future` awaitable. If the future is pending, the coroutine
 * resumes on the thread that completes it.
 */
template <typename T>
DISPENSO_REQUIRES(std::is_void_v<T> || std::is_reference_v<T> || std::is_copy_constructible_v<T>)
auto operator co_await(Future<T>& future) {
  return detail::FutureAwaiter<T>{future};
}

/**
 * Make a `Future` awaitable by consuming it. If the future is pending, the
 * coroutine resumes on the thread that completes it.
 */
template <typename T>
auto operator co_await(Future<T>&& future) {
  return detail::FutureAwaiter<T>{std::move(future)};
}

} // namespace dispenso

#endif // defined(__cpp_impl_coroutine) && __cpp_impl_coroutine >= 201902L
