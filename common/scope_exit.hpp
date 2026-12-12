/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0. */
#ifndef TINYLAMB_COMMON_SCOPE_EXIT_HPP
#define TINYLAMB_COMMON_SCOPE_EXIT_HPP

#include <utility>

namespace tinylamb {

template <typename Callback>
class ScopeExit {
 public:
  explicit ScopeExit(Callback callback) : callback_(std::move(callback)) {}
  ScopeExit(const ScopeExit&) = delete;
  ScopeExit& operator=(const ScopeExit&) = delete;
  ScopeExit(ScopeExit&&) = delete;
  ScopeExit& operator=(ScopeExit&&) = delete;
  ~ScopeExit() {
    if (active_) {
      callback_();
    }
  }

  void Release() noexcept { active_ = false; }

 private:
  Callback callback_;
  bool active_{true};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_SCOPE_EXIT_HPP
