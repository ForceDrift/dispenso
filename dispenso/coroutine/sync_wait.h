/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

/**
 * @file sync_wait.h
 * @ingroup group_coroutine
 * Blocking bridge from non-coroutine code to `Task<T>`.
 **/

#pragma once

#include <dispenso/coroutine/detail/config.h>

#if defined(DISPENSO_HAS_COROUTINES) && DISPENSO_HAS_COROUTINES

#include <atomic>
#include <coroutine>
#include <exception>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include <dispenso/completion_event.h>
#include <dispenso/coroutine/schedule.h>
#include <dispenso/coroutine/task.h>
#include <dispenso/thread_pool.h>

namespace dispenso {
namespace detail {

/**
 * Handoff between the entry coroutine and the blocking caller. The coroutine
 * writes its result or exception here and notifies event_; the caller waits on
 * event_, then takes the stored result.
 */
template <typename T>
struct SyncWaitState {
  std::atomic<uint32_t> refCount_{2};

  void setValue(T value) noexcept(std::is_nothrow_move_constructible_v<T>) {
    value_.emplace(std::move(value));
  }

  void setException(std::exception_ptr exception) noexcept {
    exception_ = std::move(exception);
  }

  void rethrowIfFailed() {
    if (exception_) {
      std::rethrow_exception(exception_);
    }
  }

  T take() {
    rethrowIfFailed();
    return std::move(*value_);
  }

  CompletionEvent& event() noexcept {
    return event_;
  }

  void decRefCountMaybeDestroy() noexcept {
    if (refCount_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      delete this;
    }
  }

 private:
  CompletionEvent event_;
  std::optional<T> value_{};
  std::exception_ptr exception_{};
};

/** Void-result handoff; no value member is needed. */
template <>
struct SyncWaitState<void> {
  std::atomic<uint32_t> refCount_{2};

  void setException(std::exception_ptr exception) noexcept {
    exception_ = std::move(exception);
  }

  void rethrowIfFailed() {
    if (exception_) {
      std::rethrow_exception(exception_);
    }
  }

  void take() {
    rethrowIfFailed();
  }

  CompletionEvent& event() noexcept {
    return event_;
  }

  void decRefCountMaybeDestroy() noexcept {
    if (refCount_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      delete this;
    }
  }

 private:
  CompletionEvent event_;
  std::exception_ptr exception_{};
};

template <typename T>
struct SyncWaitStateDeleter {
  void operator()(SyncWaitState<T>* state) const noexcept {
    state->decRefCountMaybeDestroy();
  }
};

template <typename T>
struct SyncWaitEntry;
template <typename T>
struct SyncWaitPromise;

/** Leave the entry suspended for the blocking waiter to destroy. */
struct SyncWaitFinalAwaiter {
  bool await_ready() const noexcept {
    return false;
  }

  template <typename Promise>
  void await_suspend(std::coroutine_handle<Promise> handle) noexcept {
    auto* state = handle.promise().state();
    // The waiter may destroy the frame as soon as it sees the notification.
    // Only access the separately retained state from here on.
    state->event().notify();
    state->decRefCountMaybeDestroy();
  }

  void await_resume() const noexcept {}
};

/** Promise that forwards the awaited task result into SyncWaitState. */
template <typename T>
struct SyncWaitPromise {
  // Ignore the task parameter; the coroutine frame owns it until the awaiter moves it.
  SyncWaitPromise(Task<T>&, SyncWaitState<T>& state) noexcept : state_(&state) {}

  SyncWaitEntry<T> get_return_object() noexcept;

  std::suspend_never initial_suspend() noexcept {
    return {};
  }

  SyncWaitFinalAwaiter final_suspend() noexcept {
    return {};
  }

  void return_value(T value) noexcept(std::is_nothrow_move_constructible_v<T>) {
    state_->setValue(std::move(value));
  }

  void unhandled_exception() noexcept {
    state_->setException(std::current_exception());
  }

  SyncWaitState<T>* state() const noexcept {
    return state_;
  }

 private:
  SyncWaitState<T>* state_;
};

template <>
struct SyncWaitPromise<void> {
  // Ignore the task parameter; the coroutine frame owns it until the awaiter moves it.
  SyncWaitPromise(Task<void>&, SyncWaitState<void>& state) noexcept : state_(&state) {}

  SyncWaitEntry<void> get_return_object() noexcept;

  std::suspend_never initial_suspend() noexcept {
    return {};
  }

  SyncWaitFinalAwaiter final_suspend() noexcept {
    return {};
  }

  void return_void() noexcept {}

  void unhandled_exception() noexcept {
    state_->setException(std::current_exception());
  }

  SyncWaitState<void>* state() const noexcept {
    return state_;
  }

 private:
  SyncWaitState<void>* state_;
};

template <typename T>
struct SyncWaitEntry {
  using promise_type = SyncWaitPromise<T>;

  std::coroutine_handle<promise_type> handle;
};

template <typename T>
SyncWaitEntry<T> SyncWaitPromise<T>::get_return_object() noexcept {
  return {std::coroutine_handle<SyncWaitPromise>::from_promise(*this)};
}

inline SyncWaitEntry<void> SyncWaitPromise<void>::get_return_object() noexcept {
  return {std::coroutine_handle<SyncWaitPromise>::from_promise(*this)};
}

// The task stays in the coroutine parameter; TaskAwaiter takes ownership when awaited.
template <typename T>
SyncWaitEntry<T> syncWaitEntry(Task<T> task, SyncWaitState<T>& state) {
  (void)state;
  if constexpr (std::is_void_v<T>) {
    co_await std::move(task);
    co_return;
  } else {
    co_return co_await std::move(task);
  }
}

// Wrapper that moves the task to the pool before driving it to completion.
template <typename T>
Task<T> startOnPool(ThreadPool& pool, Task<T> task) {
  co_await schedule_on(pool, ForceQueuingTag());
  if constexpr (std::is_void_v<T>) {
    co_await std::move(task);
    co_return;
  } else {
    co_return co_await std::move(task);
  }
}

} // namespace detail

/**
 * Run `task` on the current thread and block until it completes. Exceptions
 * from the task are rethrown to the caller. This blocks without running other
 * work, so do not call it from a thread in a ThreadPool; doing so can deadlock
 * the pool.
 */
template <typename T>
T sync_wait(Task<T> task) {
  using State = detail::SyncWaitState<T>;
  std::unique_ptr<State, detail::SyncWaitStateDeleter<T>> state(new State());
  detail::SyncWaitEntry<T> entry;
#if defined(__cpp_exceptions)
  try {
    entry = detail::syncWaitEntry(std::move(task), *state);
  } catch (...) {
    // The entry coroutine did not take ownership of its reference.
    state->decRefCountMaybeDestroy();
    throw;
  }
#else
  entry = detail::syncWaitEntry(std::move(task), *state);
#endif
  state->event().wait();
  // Even synchronous completion must let syncWaitEntry return before destruction.
  entry.handle.destroy();
  return state->take();
}

/**
 * Submit `task` as work of `pool` using `schedule_on(pool, ForceQueuingTag())`
 * and block until it completes. This blocks without
 * running other work, so do not call it from a thread in a ThreadPool; doing
 * so can deadlock the pool.
 */
template <typename T>
T sync_wait(Task<T> task, ThreadPool& pool) {
  return sync_wait(detail::startOnPool(pool, std::move(task)));
}

} // namespace dispenso

#endif // DISPENSO_HAS_COROUTINES
