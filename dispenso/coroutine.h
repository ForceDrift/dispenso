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

#include <dispenso/coroutine/detail/config.h>

#if defined(DISPENSO_HAS_COROUTINES) && DISPENSO_HAS_COROUTINES

#include <dispenso/coroutine/future_awaitable.h>
#include <dispenso/coroutine/schedule.h>
#include <dispenso/coroutine/sync_wait.h>
#include <dispenso/coroutine/task.h>

#endif // DISPENSO_HAS_COROUTINES
