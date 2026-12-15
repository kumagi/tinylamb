/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_PLATFORM_CPU_AFFINITY_HPP
#define TINYLAMB_COMMON_PLATFORM_CPU_AFFINITY_HPP

#include <optional>

#ifdef __linux__
#include <sched.h>
#endif

namespace tinylamb::platform {

class CpuSet {
 public:
  static constexpr bool Supported() {
#ifdef __linux__
    return true;
#else
    return false;
#endif
  }
  static std::optional<CpuSet> CurrentThread();
  static CpuSet Single(int cpu);
  [[nodiscard]] bool ApplyToCurrentThread() const;
  [[nodiscard]] int Count() const;
  [[nodiscard]] int First() const;
  bool operator==(const CpuSet& other) const;

 private:
#ifdef __linux__
  cpu_set_t set_{};
#endif
};

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_CPU_AFFINITY_HPP
