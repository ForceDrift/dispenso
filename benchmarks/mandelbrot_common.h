/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

// The Mandelbrot escape-time kernel shared by mandelbrot_benchmark and beam_chase_benchmark.

#pragma once

#include <cstdint>

// Iteration cap. High enough that per-pixel work dominates scheduling cost
// for interior/boundary pixels.
static constexpr int kMaxIters = 4000;

// Viewport variants. Each viewport picks a region of the complex plane that
// maps to {x in [0,width), y in [0,height)} -> {re in [reMin,reMax],
// im in [imMin,imMax]}. The asymmetry is deliberate: Seahorse Valley
// crops above-center so kStatic's top/bottom bands have very different cost.
struct Viewport {
  double reMin, reMax, imMin, imMax;
};

enum class Region {
  kFullSet, // Whole Mandelbrot set, moderate unevenness
  kBoundary, // Seahorse Valley zoom, extreme unevenness
  kInterior, // Deep interior, near-uniform high cost (control)
};

static Viewport viewportFor(Region r) {
  switch (r) {
    case Region::kFullSet:
      return {-2.5, 1.0, -1.15, 1.15};
    case Region::kBoundary:
      // Seahorse Valley, asymmetric crop above-center
      return {-0.78, -0.72, 0.08, 0.13};
    case Region::kInterior:
      // Deep in the main cardioid; almost every pixel hits maxIters
      return {-0.12, -0.08, 0.65, 0.69};
  }
  return {-2.5, 1.0, -1.15, 1.15};
}

// Escape-time iteration. Returns iter count where |z| > 2 escaped, or
// maxIters if it never escaped within the budget.
static inline uint32_t mandelbrotIters(double cr, double ci, int maxIters) {
  double zr = 0.0, zi = 0.0;
  double zr2 = 0.0, zi2 = 0.0;
  int n = 0;
  while (n < maxIters && (zr2 + zi2) <= 4.0) {
    zi = 2.0 * zr * zi + ci;
    zr = zr2 - zi2 + cr;
    zr2 = zr * zr;
    zi2 = zi * zi;
    ++n;
  }
  return static_cast<uint32_t>(n);
}

// Compute one pixel's iteration count given pixel coordinates.
static inline uint32_t pixelIters(int idx, int width, const Viewport& vp) {
  int x = idx % width;
  int y = idx / width;
  // Map pixel coordinates to complex plane.
  double dx = (vp.reMax - vp.reMin) / static_cast<double>(width);
  double dy = (vp.imMax - vp.imMin) / static_cast<double>(width); // square pixels
  double cr = vp.reMin + (x + 0.5) * dx;
  double ci = vp.imMin + (y + 0.5) * dy;
  return mandelbrotIters(cr, ci, kMaxIters);
}
