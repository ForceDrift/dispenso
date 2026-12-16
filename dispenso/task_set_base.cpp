/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <dispenso/task_set.h>

#include <algorithm>
#include <new>

#include <dispenso/detail/isolated_memory.h>
#include <dispenso/detail/thread_state.h>
#include <dispenso/detail/timestamp.h>
#include <dispenso/detail/weyl_probe.h>

namespace dispenso {

namespace detail {
namespace {
// Where the counters sit in their isolation block: mid-block rather than at its start, since the
// pool's other block-aligned data (job entries, region records) starts at offset 0, which maps to
// the same L1 set in every block.
constexpr size_t kCounterOffset = kIsolationBytes / 2;
static_assert(
    kCounterOffset + sizeof(TaskSetCounters) <= kIsolationBytes,
    "counters must fit in their block past the offset");

// Each thread reuses the blocks it released itself first: warm in its cache and on its NUMA node,
// as counters inline in a set on its stack would be. Other blocks come from and go to
// allocIsolated's central cache, as do the blocks a thread still holds when it exits.
} // namespace
struct ThreadCounterPages {
  static constexpr size_t kPages = 2;
  TaskSetCounters* pages[kPages] = {};
  ~ThreadCounterPages();
};
namespace {

// Once the thread's cache is destroyed (thread exit), later task sets on this thread go to
// allocIsolated directly.
ThreadCounterPages* threadCounterPages() {
  ThreadState& s = threadState();
  if (s.counterPages == nullptr && !s.counterPagesGone) {
    static thread_local ThreadCounterPages holder;
    s.counterPages = &holder;
  }
  return s.counterPages;
}

void freeCounterPage(TaskSetCounters* counters) {
  freeIsolated(IsolatedSpan{reinterpret_cast<char*>(counters) - kCounterOffset, 1});
}

} // namespace

ThreadCounterPages::~ThreadCounterPages() {
  for (TaskSetCounters*& c : pages) {
    if (c != nullptr) {
      freeCounterPage(c);
      c = nullptr;
    }
  }
  ThreadState& s = threadState();
  s.counterPages = nullptr;
  s.counterPagesGone = true;
}

TaskSetCounters* acquireTaskSetCounters() {
  if (ThreadCounterPages* mine = threadCounterPages()) {
    for (TaskSetCounters*& c : mine->pages) {
      if (c != nullptr) {
        TaskSetCounters* page = c;
        c = nullptr;
        return new (page) TaskSetCounters();
      }
    }
  }
  char* block = static_cast<char*>(allocIsolated(1).data);
  return new (block + kCounterOffset) TaskSetCounters();
}

void releaseTaskSetCounters(TaskSetCounters* counters) {
  counters->~TaskSetCounters();
  if (ThreadCounterPages* mine = threadCounterPages()) {
    for (TaskSetCounters*& c : mine->pages) {
      if (c == nullptr) {
        c = counters;
        return;
      }
    }
  }
  freeCounterPage(counters);
}

ThreadTaskStack& threadTaskStackImpl() {
  return threadState().taskStack;
}
} // namespace detail

TaskSetBase* parentTaskSet() {
  // Past kMaxSize the innermost set is not recorded. Report no parent rather than an older entry:
  // the stack records what this thread is running, which past a wait need not be an ancestor, so
  // an older entry could cascade cancellation from an unrelated set.
  return detail::threadState().taskStack.top();
}

void TaskSetBase::trySetCurrentException(std::exception_ptr e) {
#if defined(__cpp_exceptions)
  // `e` is captured by the caller, at its own catch site, rather than by
  // calling std::current_exception() here. This function is compiled into the
  // dispenso library; every caller's catch block is header code compiled into
  // the caller's module. Under clang on Windows, std::current_exception()
  // called from a DLL for an exception thrown in the executable returns null,
  // so capturing here silently dropped the exception and left a null
  // exception_ptr behind. Nothing reported it; the failure surfaced much later,
  // as a std::bad_exception out of wait().
  auto status = kUnset;
  if (guardException_.compare_exchange_strong(status, kSetting, std::memory_order_acq_rel)) {
    exception_ = std::move(e);
    guardException_.store(kSet, std::memory_order_release);
    canceled_.store(true, std::memory_order_release);
  }
#else
  // Nothing can throw, so nothing is ever captured. The parameter stays in the
  // signature so the header's call sites need no second spelling.
  (void)e;
#endif // __cpp_exceptions
}

} // namespace dispenso
