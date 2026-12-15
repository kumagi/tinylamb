/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_SIMD_COMPARISON_HPP
#define TINYLAMB_EXECUTOR_SIMD_COMPARISON_HPP

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "expression/binary_expression.hpp"
#include "expression/selection_vector.hpp"

namespace tinylamb {

// Runtime-selectable SIMD instruction set tier for SimdComparisonKernel.
// Controlled by TINYLAMB_FORCE_SIMD_ISA={auto,scalar,sse2,avx2,avx512,neon}
// or per-thread via ScopedSimdIsaOverride.
enum class SimdIsa : uint8_t {
  kAuto = 0,
  kScalar,
  kSse2,
  kAvx2,
  kAvx512,
  kNeon,
};

// SIMD and autovectorization-optimized vectorized comparison kernels for
// primitive column vectors (int64_t, double, string).
class SimdComparisonKernel {
 public:
  // Effective ISA used for dispatch on this thread (never returns kAuto).
  [[nodiscard]] static SimdIsa ActiveIsa();
  // Returns true if the current build + CPU supports executing `isa`.
  [[nodiscard]] static bool IsIsaSupported(SimdIsa isa);
  // Parses a case-insensitive ISA name ("auto", "scalar", "sse2", "avx2",
  // "avx512", "neon"). Unknown names return SimdIsa::kAuto.
  [[nodiscard]] static SimdIsa ParseIsaName(std::string_view name);
  // Thread-local ISA override (kAuto restores environment/auto-detection).
  static void SetThreadLocalIsaOverride(SimdIsa isa);
  [[nodiscard]] static SimdIsa ThreadLocalIsaOverride();

  // Vector-constant comparisons
  static void CompareInt64(const int64_t* data, size_t count,
                           BinaryOperation op, int64_t target,
                           ValidityBitmap* out_mask);

  static void CompareDouble(const double* data, size_t count,
                            BinaryOperation op, double target,
                            ValidityBitmap* out_mask);

  static void CompareString(const std::string_view* data, size_t count,
                            BinaryOperation op, std::string_view target,
                            ValidityBitmap* out_mask);

  // Vector-vector comparisons
  static void CompareInt64Vectors(const int64_t* lhs, const int64_t* rhs,
                                  size_t count, BinaryOperation op,
                                  ValidityBitmap* out_mask);

  static void CompareDoubleVectors(const double* lhs, const double* rhs,
                                   size_t count, BinaryOperation op,
                                   ValidityBitmap* out_mask);

  static void CompareStringVectors(const std::string_view* lhs,
                                   const std::string_view* rhs, size_t count,
                                   BinaryOperation op,
                                   ValidityBitmap* out_mask);
};

// RAII guard for overriding the active SIMD ISA on the current thread.
class ScopedSimdIsaOverride {
 public:
  explicit ScopedSimdIsaOverride(SimdIsa isa)
      : prev_(SimdComparisonKernel::ThreadLocalIsaOverride()) {
    SimdComparisonKernel::SetThreadLocalIsaOverride(isa);
  }
  ScopedSimdIsaOverride(const ScopedSimdIsaOverride&) = delete;
  ScopedSimdIsaOverride& operator=(const ScopedSimdIsaOverride&) = delete;
  ScopedSimdIsaOverride(ScopedSimdIsaOverride&&) = delete;
  ScopedSimdIsaOverride& operator=(ScopedSimdIsaOverride&&) = delete;
  ~ScopedSimdIsaOverride() {
    SimdComparisonKernel::SetThreadLocalIsaOverride(prev_);
  }

 private:
  SimdIsa prev_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_SIMD_COMPARISON_HPP
