/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_STATEMENT_DEADLINE_HPP
#define TINYLAMB_COMMON_STATEMENT_DEADLINE_HPP

#include <algorithm>
#include <cstdint>

namespace tinylamb {

// Per-thread statement timeout deadline (steady_clock nanoseconds since epoch;
// 0 = no active deadline). Hosted in common/ so TaskScheduler helper threads
// inherit the coordinator's statement deadline without introducing an upward
// dependency from common/ to transaction/.
inline int64_t& ThreadStatementDeadlineSlot() noexcept {
  thread_local int64_t deadline_ns = 0;
  return deadline_ns;
}

[[nodiscard]] inline int64_t ThreadStatementDeadlineNs() noexcept {
  return ThreadStatementDeadlineSlot();
}

// Scoped RAII guard enforcing min-deadline nesting semantics identical to
// Transaction::ScopedThreadStatementDeadline: a non-zero deadline tightens
// (never relaxes) an outer active deadline, while 0 preserves the outer one.
class ScopedStatementDeadline {
 public:
  explicit ScopedStatementDeadline(int64_t deadline_ns) noexcept
      : prev_deadline_ns_(ThreadStatementDeadlineSlot()) {
    if (deadline_ns != 0) {
      int64_t& slot = ThreadStatementDeadlineSlot();
      slot = prev_deadline_ns_ == 0 ? deadline_ns
                                    : std::min(prev_deadline_ns_, deadline_ns);
    }
  }

  ScopedStatementDeadline(const ScopedStatementDeadline&) = delete;
  ScopedStatementDeadline& operator=(const ScopedStatementDeadline&) = delete;
  ScopedStatementDeadline(ScopedStatementDeadline&&) = delete;
  ScopedStatementDeadline& operator=(ScopedStatementDeadline&&) = delete;

  ~ScopedStatementDeadline() noexcept {
    ThreadStatementDeadlineSlot() = prev_deadline_ns_;
  }

 private:
  int64_t prev_deadline_ns_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_STATEMENT_DEADLINE_HPP
