/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_STATEMENT_DEADLINE_HPP
#define TINYLAMB_COMMON_STATEMENT_DEADLINE_HPP

#include <algorithm>
#include <atomic>
#include <cstdint>

namespace tinylamb {

// Per-thread statement timeout deadline (steady_clock nanoseconds since epoch;
// 0 = no active deadline) and optional live query cancellation flag. Hosted in
// common/ so TaskScheduler helper threads inherit the coordinator's deadline
// and cancel signal without introducing an upward dependency from common/ to
// transaction/.
inline int64_t& ThreadStatementDeadlineSlot() noexcept {
  thread_local int64_t deadline_ns = 0;
  return deadline_ns;
}

[[nodiscard]] inline int64_t ThreadStatementDeadlineNs() noexcept {
  return ThreadStatementDeadlineSlot();
}

inline const std::atomic<bool>*& ThreadStatementCancelFlagSlot() noexcept {
  thread_local const std::atomic<bool>* cancel_flag = nullptr;
  return cancel_flag;
}

[[nodiscard]] inline const std::atomic<bool>*
ThreadStatementCancelFlag() noexcept {
  return ThreadStatementCancelFlagSlot();
}

// Scoped RAII guard enforcing min-deadline nesting semantics identical to
// Transaction::ScopedThreadStatementDeadline: a non-zero deadline tightens
// (never relaxes) an outer active deadline, while 0 preserves the outer one.
// A non-null cancel_flag replaces the slot for the scope (nullptr preserves
// any active outer cancel flag).
class ScopedStatementDeadline {
 public:
  explicit ScopedStatementDeadline(
      int64_t deadline_ns,
      const std::atomic<bool>* cancel_flag = nullptr) noexcept
      : prev_deadline_ns_(ThreadStatementDeadlineSlot()),
        prev_cancel_flag_(ThreadStatementCancelFlagSlot()) {
    if (deadline_ns != 0) {
      int64_t& slot = ThreadStatementDeadlineSlot();
      slot = prev_deadline_ns_ == 0 ? deadline_ns
                                    : std::min(prev_deadline_ns_, deadline_ns);
    }
    if (cancel_flag != nullptr) {
      ThreadStatementCancelFlagSlot() = cancel_flag;
    }
  }

  ScopedStatementDeadline(const ScopedStatementDeadline&) = delete;
  ScopedStatementDeadline& operator=(const ScopedStatementDeadline&) = delete;
  ScopedStatementDeadline(ScopedStatementDeadline&&) = delete;
  ScopedStatementDeadline& operator=(ScopedStatementDeadline&&) = delete;

  ~ScopedStatementDeadline() noexcept {
    ThreadStatementDeadlineSlot() = prev_deadline_ns_;
    ThreadStatementCancelFlagSlot() = prev_cancel_flag_;
  }

 private:
  int64_t prev_deadline_ns_;
  const std::atomic<bool>* prev_cancel_flag_;
};

// Optional per-thread counter incremented synchronously whenever a query
// submits an async background JIT tier-up task (M12). Hosted alongside the
// statement deadline so TaskScheduler helpers inherit the coordinator's
// owning PipelineContext counter without adding layer edges or changing
// RunStage/RunReduceStage signatures.
inline std::atomic<uint64_t>*& ThreadStatementAsyncTierSubmitsSlot() noexcept {
  thread_local std::atomic<uint64_t>* counter = nullptr;
  return counter;
}

[[nodiscard]] inline std::atomic<uint64_t>*
ThreadStatementAsyncTierSubmits() noexcept {
  return ThreadStatementAsyncTierSubmitsSlot();
}

class ScopedStatementAsyncTierSubmits {
 public:
  explicit ScopedStatementAsyncTierSubmits(
      std::atomic<uint64_t>* counter) noexcept
      : prev_(ThreadStatementAsyncTierSubmitsSlot()) {
    if (counter != nullptr) {
      ThreadStatementAsyncTierSubmitsSlot() = counter;
    }
  }

  ScopedStatementAsyncTierSubmits(const ScopedStatementAsyncTierSubmits&) =
      delete;
  ScopedStatementAsyncTierSubmits& operator=(
      const ScopedStatementAsyncTierSubmits&) = delete;
  ScopedStatementAsyncTierSubmits(ScopedStatementAsyncTierSubmits&&) = delete;
  ScopedStatementAsyncTierSubmits& operator=(
      ScopedStatementAsyncTierSubmits&&) = delete;

  ~ScopedStatementAsyncTierSubmits() noexcept {
    ThreadStatementAsyncTierSubmitsSlot() = prev_;
  }

 private:
  std::atomic<uint64_t>* prev_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_STATEMENT_DEADLINE_HPP
