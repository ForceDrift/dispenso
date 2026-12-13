/*
 * Copyright (c) The dispenso Authors.
 *
 * SPDX-License-Identifier: MIT
 */

/**
 * @file coroutine.h
 * @ingroup group_coroutine
 * Umbrella header for C++20 coroutine support.
 **/

#pragma once

#if defined(__cpp_impl_coroutine) && __cpp_impl_coroutine >= 201902L

#include <dispenso/coroutine/future_awaitable.h>
#include <dispenso/coroutine/schedule.h>
#include <dispenso/coroutine/sync_wait.h>
#include <dispenso/coroutine/task.h>

#endif // defined(__cpp_impl_coroutine) && __cpp_impl_coroutine >= 201902L
