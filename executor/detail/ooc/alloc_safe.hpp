/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_ALLOC_SAFE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_ALLOC_SAFE_HPP

#include <exception>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <utility>

#include "common/status_or.hpp"

namespace tinylamb {

// Executes `fn` inside a boundary converting `std::length_error` and
// `std::bad_alloc` into `Status` / `StatusOr<T>`, invoking `on_alloc_fail`
// before returning on failure.
template <typename Fn, typename OnFail>
auto RunAllocSafeWithRollback(
    Fn&& fn, OnFail&& on_alloc_fail, const char* oom_msg = "out of memory",
    StatusCode length_code = StatusCode::kMemoryLimitExceeded,
    const char* length_msg = nullptr) noexcept {
  using RawRet = std::decay_t<decltype(fn())>;
  using Ret = std::conditional_t<
      std::is_void_v<RawRet>, Status,
      std::conditional_t<std::is_same_v<RawRet, StatusCode>, Status, RawRet>>;
  try {
    if constexpr (std::is_void_v<RawRet>) {
      std::forward<Fn>(fn)();
      return Status(Status::kSuccess);
    } else {
      return Ret(std::forward<Fn>(fn)());
    }
  } catch (const std::length_error&) {
    std::forward<OnFail>(on_alloc_fail)();
    return Ret(
        StatusError(length_code, length_msg != nullptr ? length_msg : oom_msg));
  } catch (const std::bad_alloc&) {
    std::forward<OnFail>(on_alloc_fail)();
    return Ret(StatusError(StatusCode::kMemoryLimitExceeded, oom_msg));
  }
}

template <typename Fn>
auto RunAllocSafe(Fn&& fn, const char* oom_msg = "out of memory",
                  StatusCode length_code = StatusCode::kMemoryLimitExceeded,
                  const char* length_msg = nullptr) noexcept {
  return RunAllocSafeWithRollback(
      std::forward<Fn>(fn), []() noexcept {}, oom_msg, length_code, length_msg);
}

// Executes `fn` while additionally translating any unexpected `std::exception`
// into `fallback_code`.
template <typename Fn>
auto RunExceptionSafe(
    Fn&& fn, const char* oom_msg = "out of memory",
    StatusCode fallback_code = StatusCode::kRuntimeError) noexcept {
  using RawRet = std::decay_t<decltype(fn())>;
  using Ret = std::conditional_t<
      std::is_void_v<RawRet>, Status,
      std::conditional_t<std::is_same_v<RawRet, StatusCode>, Status, RawRet>>;
  try {
    if constexpr (std::is_void_v<RawRet>) {
      std::forward<Fn>(fn)();
      return Status(Status::kSuccess);
    } else {
      return Ret(std::forward<Fn>(fn)());
    }
  } catch (const std::length_error&) {
    return Ret(StatusError(StatusCode::kTooBigData, oom_msg));
  } catch (const std::bad_alloc&) {
    return Ret(StatusError(StatusCode::kMemoryLimitExceeded, oom_msg));
  } catch (const std::exception& e) {
    return Ret(StatusError(fallback_code, e.what()));
  } catch (...) {
    return Ret(StatusError(fallback_code, "unexpected non-std exception"));
  }
}

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_ALLOC_SAFE_HPP
