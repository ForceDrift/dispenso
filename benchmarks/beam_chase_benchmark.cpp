/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

// Beam chasing: rendering each band of a frame just before the display scans it out, as a
// beam-chasing renderer (ray tracers for VR and low-latency displays) does. Each band is released
// a fixed lead before the beam reaches it and must be finished by then; between bands, and longer
// in the vertical blank, the workers have nothing to do. So every band starts with idle workers,
// and what decides a miss is how fast idle workers get back to work: the case that poll mode
// (signaling wake off, a 0 us sleep, so idle threads spin and never sleep) was made for.
//
// The work is the Mandelbrot kernel (mandelbrot_common.h) over the full set, so bands differ in
// cost and chunks within a band differ a lot. The image size is calibrated per thread count so
// the heaviest band, rendered back to back by threads that never sleep, takes kLoad of a band's
// budget: each thread count is equally hard, and a miss means waking, not too little hardware.
//
// Variants: dispenso's default wake mode, poll mode with a 0 us sleep (full spin) and with
// 200 us, and TBB. Counters: the share of bands and of frames that missed, band latency
// percentiles (release to finish, in us; the budget is budget_us, and hot_us is the heaviest
// band rendered hot), and process CPU as cores busy,
// since spinning buys latency with CPU.

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <memory>
#include <thread>
#include <vector>

#include <dispenso/parallel_for.h>
#include <dispenso/platform.h>
#include <dispenso/thread_pool.h>

#if !defined(BENCHMARK_WITHOUT_TBB)
#include "tbb/blocked_range.h"
#include "tbb/parallel_for.h"
#include "tbb/task_arena.h"
#endif

#include "mandelbrot_common.h"
#include "thread_benchmark_common.h"

namespace {

using Clock = std::chrono::steady_clock;

constexpr int kBands = 32;
// Share of the frame spent scanning out; the rest is the vertical blank.
constexpr double kActiveFraction = 0.9;
// The heaviest band's hot time (see calibrate) as a share of its budget.
constexpr double kLoad = 0.6;
constexpr double kWarmupSeconds = 0.5;
constexpr double kMeasuredSeconds = 10.0;
constexpr int kMinDim = 16;
constexpr int kMaxDim = 8192;

enum class Mode { kWake, kSpin, kPoll200, kTbb };

const Viewport& viewport() {
  static const Viewport vp = viewportFor(Region::kFullSet);
  return vp;
}

Clock::duration framePeriod(int hz) {
  return std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(1.0 / hz));
}

Clock::duration bandInterval(int hz) {
  return std::chrono::duration_cast<Clock::duration>(
      std::chrono::duration<double>(kActiveFraction / hz / kBands));
}

double seconds(Clock::duration d) {
  return std::chrono::duration<double>(d).count();
}

// The first pixel of `band` in a dim x dim image. Bands are pixel ranges in scan-out order, as the
// beam meets them, so any image size divides into kBands.
int bandBegin(int band, int dim) {
  return static_cast<int>(static_cast<int64_t>(band) * dim * dim / kBands);
}

void renderPixels(std::vector<uint16_t>& image, int dim, int begin, int end) {
  for (int i = begin; i < end; ++i) {
    image[static_cast<size_t>(i)] = static_cast<uint16_t>(pixelIters(i, dim, viewport()));
  }
}

void renderBandDispenso(
    dispenso::ThreadPool& pool,
    std::vector<uint16_t>& image,
    int dim,
    int band) {
  dispenso::TaskSet tasks(pool);
  dispenso::ParForOptions options;
  options.defaultChunking = dispenso::ParForChunking::kAdaptive;
  dispenso::parallel_for(
      tasks,
      bandBegin(band, dim),
      bandBegin(band + 1, dim),
      [&image, dim](int begin, int end) { renderPixels(image, dim, begin, end); },
      options);
}

// The heaviest band's time when rendered back to back (best of 3 per band) on a pool whose threads
// never sleep: what the machine can do with every thread already running.
double hotHeaviestBandSeconds(dispenso::ThreadPool& pool, int dim) {
  std::vector<uint16_t> image(static_cast<size_t>(dim) * static_cast<size_t>(dim));
  double heaviest = 0.0;
  for (int b = 0; b < kBands; ++b) {
    double best = 1e30;
    for (int rep = 0; rep < 3; ++rep) {
      auto start = Clock::now();
      renderBandDispenso(pool, image, dim, b);
      best = std::min(best, seconds(Clock::now() - start));
    }
    heaviest = std::max(heaviest, best);
  }
  return heaviest;
}

struct Calibration {
  int dim;
  double hotHeaviestUs;
};

// The largest image (in about 4% steps) whose heaviest band, rendered hot on `threads` threads,
// takes at most kLoad of the band budget. Calibrated once per thread count and refresh rate, the
// first time either is used, so every variant renders the same image.
Calibration calibrate(int threads, int hz) {
  static std::vector<std::pair<std::pair<int, int>, Calibration>> cache;
  for (auto& c : cache) {
    if (c.first == std::make_pair(threads, hz)) {
      return c.second;
    }
  }
  dispenso::ThreadPool pool(static_cast<size_t>(threads - 1));
  pool.setSignalingWake(false, std::chrono::microseconds(0));
  const double target = kLoad * seconds(bandInterval(hz));
  Calibration result{kMinDim, 1e6 * hotHeaviestBandSeconds(pool, kMinDim)};
  for (int dim = kMinDim + 1; dim <= kMaxDim; dim = std::max(dim + 1, dim * 26 / 25)) {
    const double t = hotHeaviestBandSeconds(pool, dim);
    if (t > target) {
      break;
    }
    result = {dim, 1e6 * t};
  }
  cache.emplace_back(std::make_pair(threads, hz), result);
  return result;
}

// Windows sleeps can overshoot by a scheduler tick, so it spins longer there.
void waitUntil(Clock::time_point when) {
#if defined(_WIN32)
  constexpr auto kSpinWindow = std::chrono::microseconds(2000);
#else
  constexpr auto kSpinWindow = std::chrono::microseconds(300);
#endif
  if (Clock::now() + kSpinWindow < when) {
    std::this_thread::sleep_until(when - kSpinWindow);
  }
  while (Clock::now() < when) {
    dispenso::detail::cpuRelax();
  }
}

double percentile(std::vector<double>& v, double p) {
  const size_t k = std::min(v.size() - 1, static_cast<size_t>(p * static_cast<double>(v.size())));
  std::nth_element(v.begin(), v.begin() + static_cast<std::ptrdiff_t>(k), v.end());
  return v[k];
}

template <Mode mode>
void BM_beam(benchmark::State& state) {
  const int threads = static_cast<int>(state.range(0));
  const int hz = static_cast<int>(state.range(1));
  const Calibration cal = calibrate(threads, hz);
  const int dim = cal.dim;
  std::vector<uint16_t> image(static_cast<size_t>(dim) * static_cast<size_t>(dim));

  std::unique_ptr<dispenso::ThreadPool> pool;
#if !defined(BENCHMARK_WITHOUT_TBB)
  std::unique_ptr<tbb::task_arena> arena;
#endif
  if (mode == Mode::kTbb) {
#if !defined(BENCHMARK_WITHOUT_TBB)
    arena = std::make_unique<tbb::task_arena>(threads);
#endif
  } else {
    // The calling thread renders too, so the pool has one thread fewer.
    pool = std::make_unique<dispenso::ThreadPool>(static_cast<size_t>(threads - 1));
    if (mode == Mode::kSpin) {
      pool->setSignalingWake(false, std::chrono::microseconds(0));
    } else if (mode == Mode::kPoll200) {
      pool->setSignalingWake(false, std::chrono::microseconds(200));
    }
  }

  auto renderBand = [&](int band) {
    if (mode == Mode::kTbb) {
#if !defined(BENCHMARK_WITHOUT_TBB)
      arena->execute([&]() {
        tbb::parallel_for(
            tbb::blocked_range<int>(bandBegin(band, dim), bandBegin(band + 1, dim)),
            [&](const tbb::blocked_range<int>& r) {
              renderPixels(image, dim, r.begin(), r.end());
            });
      });
#endif
    } else {
      renderBandDispenso(*pool, image, dim, band);
    }
  };

  const Clock::duration period = framePeriod(hz);
  const Clock::duration interval = bandInterval(hz);
  const int frames = static_cast<int>(kMeasuredSeconds * hz);
  const double budgetUs = 1e6 * seconds(interval);

  std::vector<double> latencies;
  latencies.reserve(static_cast<size_t>(frames) * kBands);
  int missedBands = 0;
  int missedFrames = 0;
  int resyncs = 0;
  double wall = 0.0;

  // A frame that ends late pushes the next frame's start, as a display would show the next frame
  // at the next refresh; within a frame, a late band delays the bands after it.
  auto runFrames = [&](int frames, bool record) {
    Clock::time_point frameStart = Clock::now() + period;
    for (int f = 0; f < frames; ++f, frameStart += period) {
      if (Clock::now() > frameStart) {
        ++resyncs;
        frameStart = Clock::now() + period;
      }
      bool frameMissed = false;
      for (int b = 0; b < kBands; ++b) {
        const Clock::time_point release = frameStart + b * interval;
        waitUntil(release);
        renderBand(b);
        const double us = 1e6 * seconds(Clock::now() - release);
        if (record) {
          latencies.push_back(us);
          if (us > budgetUs) {
            ++missedBands;
            frameMissed = true;
          }
        }
      }
      if (record && frameMissed) {
        ++missedFrames;
      }
    }
  };

  for (auto UNUSED_VAR : state) {
    runFrames(static_cast<int>(kWarmupSeconds * hz), false);
    resyncs = 0;
    startRusage();
    const auto start = Clock::now();
    runFrames(frames, true);
    wall = seconds(Clock::now() - start);
    endRusage(state);
  }
  benchmark::DoNotOptimize(image.data());

  const double bands = static_cast<double>(latencies.size());
  state.counters["miss_pct"] = 100.0 * missedBands / bands;
  state.counters["frame_miss_pct"] = 100.0 * missedFrames / frames;
  state.counters["p50_us"] = percentile(latencies, 0.5);
  state.counters["p99_us"] = percentile(latencies, 0.99);
  state.counters["p999_us"] = percentile(latencies, 0.999);
  state.counters["max_us"] = *std::max_element(latencies.begin(), latencies.end());
  state.counters["budget_us"] = budgetUs;
  state.counters["hot_us"] = cal.hotHeaviestUs;
  state.counters["dim"] = dim;
  state.counters["resyncs"] = resyncs;
#if defined(DISPENSO_BENCH_HAS_RUSAGE)
  state.counters["cpu_cores"] =
      (state.counters["\t0 User"].value + state.counters["\t1 System"].value) / wall;
#elif defined(_WIN32)
  state.counters["cpu_cores"] = state.counters["\t2 CPU"].value / wall;
#endif
}

// Two threads and up (with one there is no idle worker to wake), at 60, 120 and 240 Hz: a band
// budget of 469, 234 and 117 us, and a vertical blank of 1.7, 0.8 and 0.4 ms.
void beamArguments(benchmark::internal::Benchmark* b) {
  b->ArgNames({"threads", "hz"});
  for (int hz : {60, 120, 240}) {
    for (int n : benchmarkThreadCounts()) {
      if (n > 1) {
        b->Args({n, hz});
      }
    }
  }
}

} // namespace

BENCHMARK_TEMPLATE(BM_beam, Mode::kWake)->Apply(beamArguments)->Iterations(1)->UseRealTime();
BENCHMARK_TEMPLATE(BM_beam, Mode::kSpin)->Apply(beamArguments)->Iterations(1)->UseRealTime();
BENCHMARK_TEMPLATE(BM_beam, Mode::kPoll200)->Apply(beamArguments)->Iterations(1)->UseRealTime();
#if !defined(BENCHMARK_WITHOUT_TBB)
BENCHMARK_TEMPLATE(BM_beam, Mode::kTbb)->Apply(beamArguments)->Iterations(1)->UseRealTime();
#endif

BENCHMARK_MAIN();
