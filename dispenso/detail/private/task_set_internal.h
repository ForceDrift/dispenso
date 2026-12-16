/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

// Internal to the library (not installed): what the task-set sources share.

#pragma once

#include <dispenso/task_set.h>

namespace dispenso {

inline bool TaskSetBase::testAndResetException() {
  // Every task has finished: the set is reset for what is scheduled next, whether we return or
  // rethrow a task's exception (see takeCanceled).
  const bool wasCanceled = takeCanceled();
#if defined(__cpp_exceptions)
  if (guardException_.load(std::memory_order_acquire) == kSet) {
    auto exception = std::move(exception_);
    guardException_.store(kUnset, std::memory_order_release);
    // A null pointer here means a task threw but the exception could not be
    // captured. Rethrowing null is undefined behaviour -- in practice the MSVC
    // runtime turns it into a std::bad_exception, which is what an earlier
    // version of this code produced and which tells the caller nothing. The
    // set was cancelled, so report that instead of inventing an exception.
    if (exception) {
      std::rethrow_exception(exception);
    }
  }
#endif // __cpp_exceptions
  return wasCanceled;
}

} // namespace dispenso
