/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

// Mandelbrot escape-time benchmark: deliberately uneven per-pixel workload to
// highlight dynamic load balancing. Per-pixel iteration counts vary from 1
// (far outside the set) to maxIters (inside or on the boundary), and the
// expensive pixels cluster geometrically. Static partitioning will give some
// threads many cheap pixels and others many expensive pixels — perfect
// asymmetry. Work-stealing schedulers (dispenso kAuto, TBB auto_partitioner,
// OpenMP guided/dynamic) should rebalance and win.

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <thread>
#include <vector>

#include <dispenso/parallel_for.h>

#if defined(_OPENMP)
#include <omp.h>
#endif

#if !defined(BENCHMARK_WITHOUT_TBB)
#include "tbb/blocked_range.h"
#include "tbb/parallel_reduce.h"
#include "tbb_compat.h"
#endif

#include "mandelbrot_common.h"
#include "thread_benchmark_common.h"

struct DISPENSO_CACHELINE_ALIGNED AlignedSum {
  uint64_t value{0};
};

// Image dimensions.
static constexpr int kMediumDim = 1024;
static constexpr int kLargeDim = 4096;

template <Region region, int dim>
void BM_serial(benchmark::State& state) {
  const Viewport vp = viewportFor(region);
  const int numPixels = dim * dim;
  uint64_t sum = 0;
  for (auto UNUSED_VAR : state) {
    sum = 0;
    for (int i = 0; i < numPixels; ++i) {
      sum += pixelIters(i, dim, vp);
    }
    // Each iteration overwrites sum; keep every iteration's work live, not just the last.
    benchmark::DoNotOptimize(sum);
  }
}

template <Region region>
void BM_dispenso_auto(benchmark::State& state) {
  const int num_threads = static_cast<int>(state.range(0) - 1);
  const int dim = static_cast<int>(state.range(1));
  const int numPixels = dim * dim;
  const Viewport vp = viewportFor(region);

  dispenso::resizeGlobalThreadPool(static_cast<size_t>(num_threads));
  auto& pool = dispenso::globalThreadPool();
  dispenso::ParForOptions options;
  options.defaultChunking = dispenso::ParForChunking::kAdaptive;

  uint64_t sum = 0;
  for (auto UNUSED_VAR : state) {
    dispenso::TaskSet tasks(pool);
    std::vector<AlignedSum> sums;
    sums.reserve(num_threads + 1);
    dispenso::parallel_for(
        tasks,
        sums,
        []() { return AlignedSum{}; },
        0,
        numPixels,
        [dim, vp](AlignedSum& lsumStore, int i, int end) {
          uint64_t lsum = 0;
          for (; i != end; ++i) {
            lsum += pixelIters(i, dim, vp);
          }
          lsumStore.value += lsum;
        },
        options);
    sum = 0;
    for (auto& s : sums) {
      sum += s.value;
    }
  }
  benchmark::DoNotOptimize(sum);
}

#if !defined(BENCHMARK_WITHOUT_TBB)
template <Region region>
void BM_tbb(benchmark::State& state) {
  const int num_threads = static_cast<int>(state.range(0));
  const int dim = static_cast<int>(state.range(1));
  const int numPixels = dim * dim;
  const Viewport vp = viewportFor(region);

  uint64_t sum = 0;
  for (auto UNUSED_VAR : state) {
    tbb_compat::task_scheduler_init initsched(num_threads);
    sum = tbb::parallel_reduce(
        tbb::blocked_range<int>(0, numPixels),
        uint64_t{0},
        [dim, vp](const tbb::blocked_range<int>& r, uint64_t init) -> uint64_t {
          for (int i = r.begin(); i != r.end(); ++i) {
            init += pixelIters(i, dim, vp);
          }
          return init;
        },
        [](uint64_t x, uint64_t y) { return x + y; });
  }
  benchmark::DoNotOptimize(sum);
}

#endif // !BENCHMARK_WITHOUT_TBB

#if defined(_OPENMP)
template <Region region>
void BM_omp_guided(benchmark::State& state) {
  const int num_threads = static_cast<int>(state.range(0));
  const int dim = static_cast<int>(state.range(1));
  const int numPixels = dim * dim;
  const Viewport vp = viewportFor(region);

  omp_set_num_threads(num_threads);

  uint64_t sum = 0;
  for (auto UNUSED_VAR : state) {
    sum = 0;
#pragma omp parallel for schedule(guided) reduction(+ : sum)
    for (int i = 0; i < numPixels; ++i) {
      sum += pixelIters(i, dim, vp);
    }
  }
  benchmark::DoNotOptimize(sum);
}
#endif // _OPENMP

// benchmarkThreadCounts() without its 1- and 4-thread points, for two reasons specific to this
// benchmark:
//   1. BM_serial is registered separately below, so the parallel variants do not
//      need a 1-thread point to establish the serial reference (unlike the
//      parallel_for suites, where 1-thread-vs-serial shows framework overhead).
//   2. Runtime here is dominated by the low end -- time scales as work/threads,
//      so across 1,2,4,...,hw the 1- and 4-thread points alone are ~60% of the
//      sweep, and at kLargeDim (4096^2 = 16.7M pixels) they are simply serial
//      mandelbrot measured repeatedly.
// The rest follows the machine and any affinity mask (2, 8, 32, 56, 112 on 112 CPUs; 2, 8, 10 on
// 10), and always includes the fully parallel point.
inline std::vector<int> mandelbrotThreadCounts() {
  std::vector<int> counts;
  for (int n : benchmarkThreadCounts()) {
    if (n != 1 && n != 4) {
      counts.push_back(n);
    }
  }
  if (counts.empty()) {
    counts.push_back(1); // a 1-CPU mask: keep one parallel point
  }
  return counts;
}

// The large image starts at 32 threads: at 2 and 8 it takes 8-106 s per case (one iteration each;
// 8 of the suite's 10 minutes on the 112-thread Xeon in 1.7), and there the medium image gives the
// same ratios to TBB and OpenMP on every platform measured. Machines with fewer than 32 CPUs run
// it from 8 threads, and machines with fewer than 8 at every count they have.
static void CustomArguments(benchmark::internal::Benchmark* b) {
  const std::vector<int> counts = mandelbrotThreadCounts();
  const int largeFrom = counts.back() >= 32 ? 32 : (counts.back() >= 8 ? 8 : 0);
  for (int dim : {kMediumDim, kLargeDim}) {
    for (int i : counts) {
      if (dim == kLargeDim && i < largeFrom) {
        continue;
      }
      b->Args({i, dim});
    }
  }
}

// Serial baselines: FullSet (realistic mix) and Boundary (work-stealing stress test).
// kInterior omitted — uniformly cheap pixels, similar to trivial_compute_benchmark.
// kSmallDim (256) omitted — too few pixels to meaningfully parallelize at high thread counts.
BENCHMARK_TEMPLATE(BM_serial, Region::kFullSet, kMediumDim);
BENCHMARK_TEMPLATE(BM_serial, Region::kBoundary, kMediumDim);

#if defined(_OPENMP)
BENCHMARK_TEMPLATE(BM_omp_guided, Region::kFullSet)->Apply(CustomArguments)->UseRealTime();
BENCHMARK_TEMPLATE(BM_omp_guided, Region::kBoundary)->Apply(CustomArguments)->UseRealTime();
#endif

#if !defined(BENCHMARK_WITHOUT_TBB)
BENCHMARK_TEMPLATE(BM_tbb, Region::kFullSet)->Apply(CustomArguments)->UseRealTime();
BENCHMARK_TEMPLATE(BM_tbb, Region::kBoundary)->Apply(CustomArguments)->UseRealTime();
#endif

BENCHMARK_TEMPLATE(BM_dispenso_auto, Region::kFullSet)->Apply(CustomArguments)->UseRealTime();
BENCHMARK_TEMPLATE(BM_dispenso_auto, Region::kBoundary)->Apply(CustomArguments)->UseRealTime();

BENCHMARK_MAIN();
