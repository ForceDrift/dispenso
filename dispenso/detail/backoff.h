/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

// INTERNAL ONLY. Waiting for a condition another thread will soon make true: spin for a time
// budget, then fall back to something that gives the CPU away.

#pragma once

#include <cstdint>
#include <thread>

#include <dispenso/detail/timestamp.h>
#include <dispenso/platform.h>

namespace dispenso {
namespace detail {

// One wait in a retry loop:
//
//   Backoff backoff(kSpinNs);
//   while (!ready()) {
//     backoff.pause();  // or backoff.pause(fallback)
//   }
//
// Each pause() spins (cpuRelax) until the budget has passed, then calls the fallback instead,
// std::this_thread::yield() by default. The budget is a time, not a count of pauses: a pause lasts
// ten times longer or more on recent Xeons than on Apple and other ARM cores, so a count gives
// spins that differ as much between them. The clock (FastClock) is read once every
// kCheckEvery pauses, first at the kCheckEvery-th, where the budget starts: a wait that ends
// sooner reads no clock at all, and the spin can last up to 2 * kCheckEvery pauses past the budget.
class Backoff {
 public:
  static constexpr uint32_t kCheckEvery = 8;

  explicit Backoff(uint64_t spinNs) : budgetTicks_(FastClock::fromNs(spinNs)) {}

  void pause() {
    pause([]() { std::this_thread::yield(); });
  }

  template <typename Fallback>
  void pause(Fallback&& fallback) {
    if (spinning_) {
      cpuRelax();
      if (++pauses_ % kCheckEvery == 0) {
        const uint64_t now = FastClock::now();
        if (start_ == 0) {
          start_ = now;
        } else if (now - start_ >= budgetTicks_) {
          spinning_ = false;
        }
      }
      return;
    }
    fallback();
  }

 private:
  uint64_t budgetTicks_;
  uint64_t start_ = 0;
  uint32_t pauses_ = 0;
  bool spinning_ = true;
};

} // namespace detail
} // namespace dispenso
