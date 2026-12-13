# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# This source code is licensed under the MIT license found in the
# LICENSE file in the root directory of this source tree.

cmake_minimum_required(VERSION 3.18)

# TODO: CI runs these tests in Release and Debug, and under TSAN and ASAN, but not yet with
# -fno-exceptions.

# Try system-installed GTest first, fall back to FetchContent from GitHub.
find_package(GTest QUIET)
if(GTest_FOUND)
  message(STATUS "Found system GoogleTest")
  # System GTest provides namespaced targets (GTest::gmock_main); create
  # non-namespaced aliases so existing target_link_libraries calls work.
  if(NOT TARGET gmock_main AND TARGET GTest::gmock_main)
    add_library(gmock_main ALIAS GTest::gmock_main)
  endif()
else()
  message(STATUS "System GoogleTest not found, fetching from GitHub...")
  include(FetchContent)
  FetchContent_Declare(
    GoogleTest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG        release-1.12.1
  )
  # For Windows, Prevent overriding the parent project's compiler/linker settings
  set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
  set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(GoogleTest)
endif()
include(GoogleTest)
include(CheckCXXSourceCompiles)

unset(DISPENSO_HAS_COROUTINES CACHE)
set(_dispenso_saved_cxx_standard "${CMAKE_CXX_STANDARD}")
set(CMAKE_CXX_STANDARD 20)
check_cxx_source_compiles("
#include <coroutine>
struct ProbeTask {
  struct promise_type {
    ProbeTask get_return_object() { return {}; }
    std::suspend_never initial_suspend() noexcept { return {}; }
    std::suspend_never final_suspend() noexcept { return {}; }
    void return_void() {}
    void unhandled_exception() {}
  };
};
ProbeTask probe() { co_return; }
int main() { probe(); }
" DISPENSO_HAS_COROUTINES)
set(CMAKE_CXX_STANDARD "${_dispenso_saved_cxx_standard}")
unset(_dispenso_saved_cxx_standard)

macro(package_add_test TEST_NAME LABEL TEST_FILE)
    add_executable(${TEST_NAME} ${TEST_FILE})
    target_compile_options(${TEST_NAME} PRIVATE
      # /wd4316: see dispenso/CMakeLists.txt — over-aligned OnceFunction in
      # make_shared/make_unique (incl. std::thread internals) is benign on MSVC.
      $<$<CXX_COMPILER_ID:MSVC>:/W3 /wd4316 /bigobj>
      # GCC false positives: stringop-overflow through deeply inlined atomics
      # (seen with GCC 13 on Linux, GCC 14 on macOS ARM64), and
      # maybe-uninitialized through inlined try_pop + gtest macros (GCC 13).
      $<$<CXX_COMPILER_ID:GNU>:-Wno-stringop-overflow -Wno-maybe-uninitialized>
      $<$<NOT:$<CXX_COMPILER_ID:MSVC>>:-Wall -Wextra -pedantic -Wconversion -Wno-sign-conversion>
      # Fatal only under DISPENSO_WERROR, as for the library itself.
      $<$<AND:$<BOOL:${DISPENSO_WERROR}>,$<CXX_COMPILER_ID:MSVC>>:/WX>
      $<$<AND:$<BOOL:${DISPENSO_WERROR}>,$<NOT:$<CXX_COMPILER_ID:MSVC>>>:-Werror>
      )
    target_link_libraries(${TEST_NAME} gmock_main dispenso)
    gtest_discover_tests(${TEST_NAME}
      WORKING_DIRECTORY ${PROJECT_SOURCE_DIR}
      PROPERTIES VS_DEBUGGER_WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}"
      LABELS "${LABEL}"
      DISCOVERY_MODE PRE_TEST)
    set_target_properties(${TEST_NAME} PROPERTIES FOLDER tests)
endmacro()

file(GLOB TEST_FILES CONFIGURE_DEPENDS "*test.cpp")

# Register separately below. The no-exceptions source scan cannot see that
# coroutine_test guards all throwing code with __cpp_exceptions.
list(REMOVE_ITEM TEST_FILES ${CMAKE_CURRENT_SOURCE_DIR}/coroutine_test.cpp)

# shared_pool_test checks that two separate shared libraries see the same globalThreadPool(),
# which only holds when dispenso itself is a shared library; dlopen_test must not link dispenso.
# Both are registered below.
LIST(REMOVE_ITEM TEST_FILES
  ${CMAKE_CURRENT_SOURCE_DIR}/shared_pool_test.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/dlopen_test.cpp)

# Filter out these tests specifically because they are inherently flaky because they rely on OS behaviors that are not
# guaranteed, and only really useful for manual runs when making changes to the related functionality.  Note that
# possibly an even better test for both priority and timed_task behavior is to use the timed_task_benchmark.
LIST(REMOVE_ITEM TEST_FILES
  ${CMAKE_CURRENT_SOURCE_DIR}/priority_test.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/timed_task_test.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/timing_test.cpp)

# Builds without exceptions (-fno-exceptions, or MSVC without /EHsc) skip the test files that
# throw or catch; the rest must build and pass, since the library supports such builds.
check_cxx_source_compiles("int main() { try { throw 1; } catch (...) {} return 0; }"
  DISPENSO_TESTS_HAVE_EXCEPTIONS)
if(NOT DISPENSO_TESTS_HAVE_EXCEPTIONS)
  set(_dispenso_noexc_skipped)
  foreach(TEST_FILE ${TEST_FILES})
    file(READ ${TEST_FILE} _dispenso_test_src)
    if(_dispenso_test_src MATCHES "(^|[^_A-Za-z0-9])(throw|try|catch)([^_A-Za-z0-9]|$)|_THROW")
      list(APPEND _dispenso_noexc_skipped ${TEST_FILE})
    endif()
  endforeach()
  if(_dispenso_noexc_skipped)
    list(REMOVE_ITEM TEST_FILES ${_dispenso_noexc_skipped})
    list(LENGTH _dispenso_noexc_skipped _dispenso_noexc_count)
    message(STATUS "Exceptions disabled: skipping ${_dispenso_noexc_count} test files that use them")
  endif()
endif()

foreach(TEST_FILE ${TEST_FILES})
  set(TEST_NAME)
  get_filename_component(TEST_NAME ${TEST_FILE} NAME_WE)
  package_add_test(${TEST_NAME} unittest ${TEST_FILE})
endforeach()

if(DISPENSO_HAS_COROUTINES)
  package_add_test(coroutine_test unittest ${CMAKE_CURRENT_SOURCE_DIR}/coroutine_test.cpp)
  target_compile_features(coroutine_test PRIVATE cxx_std_20)
else()
  message(STATUS "C++20 coroutines unavailable; skipping coroutine_test")
endif()

if(DISPENSO_SHARED_LIB)
  # forward_shared_pool.cpp is compiled twice, each copy exporting globalThreadPool()'s address
  # under its own name, so the test can compare what two independent libraries see.
  foreach(SUFFIX A B)
    set(LIB_NAME shared_pool_${SUFFIX})
    add_library(${LIB_NAME} SHARED forward_shared_pool.cpp)
    target_compile_definitions(${LIB_NAME} PRIVATE DISPENSO_EXPORT_NAME=sharedPool${SUFFIX})
    target_link_libraries(${LIB_NAME} PRIVATE dispenso)
    set_target_properties(${LIB_NAME} PROPERTIES FOLDER tests)
  endforeach()
  package_add_test(shared_pool_test unittest ${CMAKE_CURRENT_SOURCE_DIR}/shared_pool_test.cpp)
  target_link_libraries(shared_pool_test shared_pool_A shared_pool_B)

  if(NOT WIN32)
    # dlopen_test loads a module that uses dispenso from an executable that links neither, as a
    # plugin or a Python extension is loaded.
    add_library(dlopen_module MODULE dlopen_module.cpp)
    target_link_libraries(dlopen_module PRIVATE dispenso)
    set_target_properties(dlopen_module PROPERTIES FOLDER tests)
    add_executable(dlopen_test dlopen_test.cpp)
    target_compile_definitions(dlopen_test PRIVATE
      DISPENSO_DLOPEN_MODULE="$<TARGET_FILE:dlopen_module>")
    target_link_libraries(dlopen_test gmock_main ${CMAKE_DL_LIBS})
    add_dependencies(dlopen_test dlopen_module)
    gtest_discover_tests(dlopen_test LABELS unittest DISCOVERY_MODE PRE_TEST)
    set_target_properties(dlopen_test PROPERTIES FOLDER tests)
    # The warnings package_add_test gives the other tests (see there); fatal under DISPENSO_WERROR.
    foreach(TARGET_NAME dlopen_module dlopen_test)
      target_compile_options(${TARGET_NAME} PRIVATE
        $<$<CXX_COMPILER_ID:GNU>:-Wno-stringop-overflow -Wno-maybe-uninitialized>
        $<$<NOT:$<CXX_COMPILER_ID:MSVC>>:-Wall -Wextra -pedantic -Wconversion -Wno-sign-conversion>
        $<$<AND:$<BOOL:${DISPENSO_WERROR}>,$<NOT:$<CXX_COMPILER_ID:MSVC>>>:-Werror>
        )
    endforeach()
  endif()
endif()

SET(FLAKY_TEST_FILES ${CMAKE_CURRENT_SOURCE_DIR}/priority_test.cpp ${CMAKE_CURRENT_SOURCE_DIR}/timed_task_test.cpp ${CMAKE_CURRENT_SOURCE_DIR}/timing_test.cpp)

foreach(TEST_FILE ${FLAKY_TEST_FILES})
  set(TEST_NAME)
  get_filename_component(TEST_NAME ${TEST_FILE} NAME_WE)
  package_add_test(${TEST_NAME} flaky ${TEST_FILE})
endforeach()

# job_order_test checks only the median lag on every build; this copy adds the 90th-percentile and
# worst-case bounds, which a busy machine can exceed without any scheduler fault.
package_add_test(job_order_strict_test flaky ${CMAKE_CURRENT_SOURCE_DIR}/job_order_test.cpp)
target_compile_definitions(job_order_strict_test PRIVATE DISPENSO_JOB_ORDER_STRICT)

# nested_help_test checks that a waiting caller runs a nested job's free slot; this copy also
# checks that it ran it alongside the pool thread's slot, which macOS CI runners do not.
package_add_test(nested_help_strict_test flaky ${CMAKE_CURRENT_SOURCE_DIR}/nested_help_test.cpp)
target_compile_definitions(nested_help_strict_test PRIVATE DISPENSO_NESTED_HELP_STRICT)

if(DISPENSO_BUILD_FAST_MATH)
  add_subdirectory(fast_math)
endif()
