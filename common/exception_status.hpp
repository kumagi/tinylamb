/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
//
// The single place that turns an in-flight exception into a Status.  Worker
// thread bodies and other no-throw boundaries call this from a catch block;
// nothing is rethrown to callers and no std::exception_ptr crosses threads.
#ifndef TINYLAMB_COMMON_EXCEPTION_STATUS_HPP
#define TINYLAMB_COMMON_EXCEPTION_STATUS_HPP

#include <exception>
#include <new>
#include <stdexcept>
#include <string>
#include <string_view>

#include "common/constants.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

// Builds a diagnostic Status without letting a secondary allocation failure
// (e.g., std::bad_alloc during true OOM) escape a catch boundary and
// std::terminate a worker thread.
[[nodiscard]] inline Status SafeStatusError(StatusCode code,
                                            std::string_view message) noexcept {
  try {
    return StatusError(code, std::string(message));
  } catch (...) {
    return Status(code);
  }
}

// Must be called from inside a catch handler.  std::bad_alloc (an out-of-memory
// condition) maps to kMemoryLimitExceeded, std::invalid_argument and
// std::out_of_range map to kInvalidArgument, std::length_error maps to
// kTooBigData, other std::exceptions keep their what() text as kRuntimeError,
// and anything else reports `fallback_message`.
// kNoSpace is reserved for genuine disk/page-space exhaustion (see ADR 0012).
[[nodiscard]] inline Status StatusFromCurrentException(
    std::string_view fallback_message) noexcept {
  try {
    throw;
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  } catch (const std::invalid_argument& error) {
    return SafeStatusError(StatusCode::kInvalidArgument, error.what());
  } catch (const std::out_of_range& error) {
    return SafeStatusError(StatusCode::kInvalidArgument, error.what());
  } catch (const std::length_error& error) {
    return SafeStatusError(StatusCode::kTooBigData, error.what());
  } catch (const std::exception& error) {
    return SafeStatusError(StatusCode::kRuntimeError, error.what());
  } catch (...) {
    return SafeStatusError(StatusCode::kRuntimeError, fallback_message);
  }
}

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_EXCEPTION_STATUS_HPP
