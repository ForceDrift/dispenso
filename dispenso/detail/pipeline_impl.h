/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <dispenso/platform.h>

#if DISPENSO_CPLUSPLUS >= 201703L
#include <optional>
#endif // C++17

#include <exception>

#include <dispenso/detail/completion_event_impl.h>
#include <dispenso/detail/fault_injection.h>
#include <dispenso/detail/op_result.h>
#include <dispenso/detail/per_thread_info.h>
#include <dispenso/detail/result_of.h>
#include <dispenso/task_set.h>
#include <dispenso/tsan_annotations.h>

namespace dispenso {
namespace detail {

template <typename F>
struct Stage {
  // F is an lvalue reference for a stage passed by name: the stage then calls the caller's object
  // (pipeline() returns only once every stage is done), as a stage passed without stage() does.
  Stage(F&& fIn, ssize_t limitIn) : f(std::forward<F>(fIn)), limit(limitIn) {}

  template <typename T>
  auto operator()(T&& t) {
    return f(std::forward<T>(t));
  }

  auto operator()() {
    return f();
  }

  F f;
  ssize_t limit;
};

template <typename T>
struct StageLimits {
  constexpr static ssize_t limit(const T& /*t*/) {
    return 1;
  }
};

template <typename T>
struct StageLimits<Stage<T>> {
  static ssize_t limit(const Stage<T>& t) {
    return std::max(ssize_t{1}, t.limit);
  }
};

enum class StageClass { kSingleStage, kGenerator, kOpTransform, kTransform, kSink };

template <typename T>
struct TransformTraits {
  static constexpr StageClass kStageClass = StageClass::kTransform;
};

#if DISPENSO_CPLUSPLUS >= 201703L
template <typename T>
struct TransformTraits<std::optional<T>> {
  static constexpr StageClass kStageClass = StageClass::kOpTransform;
};
#endif // C++17

template <typename T>
struct TransformTraits<OpResult<T>> {
  static constexpr StageClass kStageClass = StageClass::kOpTransform;
};

template <typename T>
struct OptionalStrippedTraits {
  using Type = T;
};

#if DISPENSO_CPLUSPLUS >= 201703L
template <typename T>
struct OptionalStrippedTraits<std::optional<T>> {
  using Type = T;
};
#endif // C++17

template <typename T>
struct OptionalStrippedTraits<OpResult<T>> {
  using Type = T;
};

struct SinkPipe {};

template <StageClass stageClass, typename CurStage, typename PipeNext>
class Pipe;

template <typename CurStage>
class Pipe<StageClass::kSingleStage, CurStage, SinkPipe> {
 public:
  template <typename StageIn>
  Pipe(ConcurrentTaskSet& tasks, StageIn&& s) : tasks_(tasks), stage_(std::forward<StageIn>(s)) {}

  void execute() {
    // At least one task: on a pool with no threads the task set runs it on the caller, and min()
    // alone gave zero, so the stage never ran.
    ssize_t numThreads = std::max<ssize_t>(
        1, std::min(tasks_.numPoolThreads(), StageLimits<CurStage>::limit(stage_)));
#if defined(__cpp_exceptions)
    try {
#endif // __cpp_exceptions
      for (ssize_t i = 0; i < numThreads; ++i) {
        DISPENSO_FAULT_POINT("single_stage_start", static_cast<size_t>(i));
        tasks_.schedule([this]() {
          while (!tasks_.hasException() && stage_()) {
          }
        });
      }
#if defined(__cpp_exceptions)
    } catch (...) {
      // Tasks already queued use this pipe. Recording the failure stops them after their current
      // call; wait(), which the caller reaches next, waits for them and rethrows it.
      ForkJoinAccess::captureException(tasks_, std::current_exception());
    }
#endif // __cpp_exceptions
  }

  void wait() {
    tasks_.wait();
  }

 private:
  ConcurrentTaskSet& tasks_;
  CurStage stage_;
};

template <typename Stage0>
auto makePipes(ConcurrentTaskSet& tasks, Stage0&& sCur) {
  return Pipe<StageClass::kSingleStage, Stage0, SinkPipe>(tasks, std::forward<Stage0>(sCur));
}

} // namespace detail
} // namespace dispenso
