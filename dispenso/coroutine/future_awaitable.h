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

#if defined(DISPENSO_HAS_COROUTINES) && DISPENSO_HAS_COROUTINES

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
template <typename T, typename Result>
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

  Result await_resume() {
    return future_.get();
  }

 private:
  enum Status : int { kSuspending, kSuspended, kCallbackDone };

  std::atomic<int> status_{kSuspending};
  std::coroutine_handle<> handle_{};
  Future<T> future_;
};

} // namespace detail

/**
 * Await a shared Future. As with `get()`, an lvalue Future<T> returns a
 * `const T&` into the shared result, even for move-only values. Keep the
 * future alive while using the reference. Future<T&> returns T& and
 * Future<void> returns void.
 *
 * The coroutine may resume on the completing thread or, for ready work, on
 * the awaiting thread. Do not rely on thread identity. Keep the suspended
 * coroutine alive until it resumes because the callback holds its handle.
 */
template <typename T>
auto operator co_await(Future<T>& future) {
  return detail::FutureAwaiter<T, decltype(future.get())>{future};
}

/**
 * Await a temporary or moved Future. Copy the shared value before the
 * awaiter releases its handle, so T must be copyable for value results.
 * Future<T&> and Future<void> retain their `get()` semantics. The same
 * resumption and coroutine lifetime rules apply as for lvalue futures.
 */
template <typename T>
DISPENSO_REQUIRES(std::is_void_v<T> || std::is_reference_v<T> || std::is_copy_constructible_v<T>)
auto operator co_await(Future<T>&& future) {
  return detail::FutureAwaiter<T, T>{std::move(future)};
}

} // namespace dispenso

#endif // DISPENSO_HAS_COROUTINES
