/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

/**
 * @file task.h
 * @ingroup group_coroutine
 * Minimal lazy C++20 coroutine task.
 **/

#pragma once

#include <dispenso/coroutine/detail/config.h>

#if defined(DISPENSO_HAS_COROUTINES) && DISPENSO_HAS_COROUTINES

#include <coroutine>
#include <cstdlib>
#include <exception>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace dispenso {

template <typename T = void>
class Task;

namespace detail {

struct DetachedTask;

struct DetachedPromise {
  DetachedTask get_return_object() noexcept;

  std::suspend_never initial_suspend() noexcept {
    return {};
  }
  std::suspend_never final_suspend() noexcept {
    return {};
  }
  void return_void() noexcept {}
  void unhandled_exception() noexcept {
    std::terminate();
  }
};

struct DetachedTask {
  using promise_type = DetachedPromise;
};

inline DetachedTask DetachedPromise::get_return_object() noexcept {
  return DetachedTask{};
}

template <typename T, bool IsVoid = std::is_void_v<T>>
struct TaskAwaiter;

struct TaskPromiseBase {
  std::coroutine_handle<> continuation_{};
  std::exception_ptr exception_{};

  void continuation(std::coroutine_handle<> handle) noexcept {
    continuation_ = handle;
  }

  void unhandled_exception() noexcept {
    exception_ = std::current_exception();
  }

  void rethrowIfFailed() {
    if (exception_) {
      std::rethrow_exception(exception_);
    }
  }

  std::suspend_always initial_suspend() noexcept {
    return {};
  }
};

struct FinalAwaitable {
  bool await_ready() const noexcept {
    return false;
  }

  template <typename Promise>
  std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> handle) noexcept {
    if (handle.promise().continuation_) {
      return handle.promise().continuation_;
    }
    return std::noop_coroutine();
  }

  void await_resume() const noexcept {}
};

template <typename T>
struct TaskPromise : TaskPromiseBase {
  static_assert(!std::is_reference_v<T>, "Task<T&> is not supported");

  Task<T> get_return_object() noexcept;

  void return_value(T value) noexcept(std::is_nothrow_move_constructible_v<T>) {
    value_.emplace(std::move(value));
  }

  T value() noexcept(std::is_nothrow_move_constructible_v<T>) {
    return std::move(*value_);
  }

  FinalAwaitable final_suspend() noexcept {
    return {};
  }

 private:
  std::optional<T> value_{};
};

template <>
struct TaskPromise<void> : TaskPromiseBase {
  Task<void> get_return_object() noexcept;

  void return_void() noexcept {}

  FinalAwaitable final_suspend() noexcept {
    return {};
  }
};

template <typename T>
detail::DetachedTask detachEntry(Task<T> task);

} // namespace detail

/**
 * A lazy, single-consumer coroutine task.
 *
 * The body starts when the task is awaited or detached. Tasks are move-only.
 * `T` must be move-constructible. Reference types are rejected.
 *
 * Awaiting requires an rvalue, as in `co_await std::move(task)` or
 * `co_await makeTask()`. The awaiter takes ownership, so the task can only
 * be awaited once and its frame is freed as soon as the await finishes.
 *
 * After awaiting a Task or Future, the coroutine may continue on the thread
 * that completed the work, or on the awaiting thread if the work was already
 * done. Do not depend on which thread resumes it. To choose a pool, use
 * `co_await schedule_on(pool)` afterwards. This selects the pool, not a thread.
 * The maximum safe depth of nested awaits depends on the compiler, build
 * settings and available stack space.
 *
 * A coroutine suspended in a Task, schedule_on or Future awaitable must not
 * be destroyed until it resumes. A continuation still points to its frame.
 * Task and sync_wait keep the frame alive automatically. Other coroutine
 * types must provide the same lifetime guarantee.
 */
template <typename T>
class [[nodiscard]] Task {
 public:
  /// @cond INTERNAL
  // The compiler needs this public alias to find the coroutine promise type.
  using promise_type = detail::TaskPromise<T>;
  /// @endcond

  using value_type = T;

  static_assert(!std::is_reference_v<T>, "Task<T&> is not supported");

  Task(const Task&) = delete;
  Task& operator=(const Task&) = delete;

  /// Take ownership from `other`, which becomes empty and must not be awaited.
  Task(Task&& other) noexcept : handle_(std::exchange(other.handle_, {})) {}

  /// Replace this task by moving from `other`, which becomes empty and must not be awaited.
  Task& operator=(Task&& other) noexcept {
    if (this != &other) {
      if (handle_) {
        handle_.destroy();
      }
      handle_ = std::exchange(other.handle_, {});
    }
    return *this;
  }

  ~Task() {
    if (handle_) {
      handle_.destroy();
    }
  }

  explicit operator bool() const noexcept {
    return static_cast<bool>(handle_);
  }

  /**
   * Start the task and abandon ownership. The body runs on the calling thread
   * until its first suspension. An uncaught exception calls `std::terminate()`.
   * Any pool the task uses and anything it borrows must outlive the task.
   */
  void detach() noexcept {
    if (handle_) {
      detail::detachEntry(std::move(*this));
    }
  }

  auto operator co_await() && noexcept;

 private:
  explicit Task(std::coroutine_handle<promise_type> handle) noexcept : handle_(handle) {}

  std::coroutine_handle<promise_type> handle_{};

  friend struct detail::TaskPromise<T>;
  friend struct detail::TaskAwaiter<T, false>;
  friend struct detail::TaskAwaiter<T, true>;
};

namespace detail {

template <typename T>
struct TaskAwaiter<T, false> {
  explicit TaskAwaiter(Task<T>&& task) noexcept : task_(std::move(task)) {}

  bool await_ready() const noexcept {
    return !task_ || task_.handle_.done();
  }

  std::coroutine_handle<> await_suspend(std::coroutine_handle<> continuation) noexcept {
    task_.handle_.promise().continuation(continuation);
    return task_.handle_;
  }

  T await_resume() {
    if (!task_) {
#if defined(__cpp_exceptions)
      throw std::logic_error("cannot await a moved-from Task");
#else
      std::abort();
#endif
    }
    task_.handle_.promise().rethrowIfFailed();
    return task_.handle_.promise().value();
  }

 private:
  Task<T> task_;
};

template <typename T>
struct TaskAwaiter<T, true> {
  explicit TaskAwaiter(Task<void>&& task) noexcept : task_(std::move(task)) {}

  bool await_ready() const noexcept {
    return !task_ || task_.handle_.done();
  }

  std::coroutine_handle<> await_suspend(std::coroutine_handle<> continuation) noexcept {
    task_.handle_.promise().continuation(continuation);
    return task_.handle_;
  }

  void await_resume() {
    if (!task_) {
#if defined(__cpp_exceptions)
      throw std::logic_error("cannot await a moved-from Task");
#else
      std::abort();
#endif
    }
    task_.handle_.promise().rethrowIfFailed();
  }

 private:
  Task<void> task_;
};

template <typename T>
DetachedTask detachEntry(Task<T> task) {
  co_await std::move(task);
}

} // namespace detail

template <typename T>
inline Task<T> detail::TaskPromise<T>::get_return_object() noexcept {
  return Task<T>{std::coroutine_handle<TaskPromise<T>>::from_promise(*this)};
}

inline Task<void> detail::TaskPromise<void>::get_return_object() noexcept {
  return Task<void>{std::coroutine_handle<TaskPromise<void>>::from_promise(*this)};
}

template <typename T>
auto Task<T>::operator co_await() && noexcept {
  return detail::TaskAwaiter<T>{std::move(*this)};
}

} // namespace dispenso

#endif // DISPENSO_HAS_COROUTINES
