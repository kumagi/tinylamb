/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_EXACT_SUM_HPP
#define TINYLAMB_EXPRESSION_EXACT_SUM_HPP

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <new>
#include <span>
#include <string>
#include <string_view>
#include <utility>

namespace tinylamb {

// A signed integer in units of 2^-1074. Each limb carries 32 useful bits
// and has headroom for lazy carries. The top limb is signed. Keep the
// occupied window inline unless the inputs span distant exponents.
class ExactF64Sum {
 public:
  ExactF64Sum() noexcept;
  ExactF64Sum(const ExactF64Sum&);
  ExactF64Sum& operator=(const ExactF64Sum&);
  ExactF64Sum(ExactF64Sum&&) noexcept;
  ExactF64Sum& operator=(ExactF64Sum&&) noexcept;
  ~ExactF64Sum();

  // TwoSum requires separate binary64 operations, nearest rounding and
  // gradual underflow on the executing thread (LazyExactSum.lean).
  [[nodiscard]] static bool CanUseTwoSum() noexcept;
  [[nodiscard]] static bool TryInlineAdd(double a, double b,
                                         double* out) noexcept;

  struct Layout;
  static constexpr int kMinWindowBase = 1;
  static constexpr int kMaxWindowBase = 61;
  static constexpr uint32_t kWindowMaxRows = 1U << 10;
  static constexpr uint8_t kFlagNonNegativeZero = 8;
  static constexpr uint8_t kFlagSeen = 16;

  // Generated code and ordinary accumulators share one nonthrowing update.
  // A masked lane need not have a destination. Zero reports allocation failure.
  static uint64_t TryAddBits(ExactF64Sum* dst, uint64_t bits,
                             uint64_t valid) noexcept;
  // Commits a 3-limb fixed-exponent-window tile (K5b): w0 in [1, 61] and at
  // most kWindowMaxRows normal finite values with starting limb k in
  // {w0, w0 + 1} (biased exponent in [w0 * 32 + 1, w0 * 32 + 64]), so
  // |l0| <= 1024 * (2^32 - 1) and |l1|, |l2| <= 1024 * (2^52 - 1). `flags` is
  // a subset of {kFlagSeen, kFlagNonNegativeZero}; all-zero tiles skip Cover so
  // zero/cancelled tiles never trigger Wide allocation. Returns 1 on success
  // and 0 on Wide allocation failure without modifying `*dst` (callers map 0
  // to Status::kMemoryLimitExceeded, matching TryAddBits).
  [[nodiscard]] static uint64_t TryAddWindow3(ExactF64Sum* dst, int w0,
                                              int64_t l0, int64_t l1,
                                              int64_t l2,
                                              uint8_t flags) noexcept;
  void Add(double v) {
    if (!TryAddBits(this, std::bit_cast<uint64_t>(v), 1))
      throw std::bad_alloc();
  }
  void Merge(const ExactF64Sum& other);
  // Exact non-rounded addition of `weight * other` (never computes `double`
  // `x * w`). Returns false only on Wide allocation failure without modifying
  // `*this`. `weight == 0` is a no-op (does not propagate NaN/Inf/-0.0).
  // Any sum of <= INT64_MAX finite binary64 values fits within kLimbs = 72
  // (max limb 67). Repeated huge scalings past kLimbs (~2^1230) saturate into
  // finite-overflow flags (Round() returns ±Inf, or NaN if opposite finite
  // overflows occur, because cancellation past kLimbs cannot be recovered)
  // without setting InfiniteInput().
  [[nodiscard]] bool TryAddScaled(const ExactF64Sum& other,
                                  uint64_t weight) noexcept;
  [[nodiscard]] double Round() const noexcept;
  // Integer lanes are held separately until finalization. Include their
  // contribution before rounding without modifying a reusable window state.
  [[nodiscard]] double RoundWith(double extra) const {
    if (extra == 0.0) {
      constexpr uint8_t kSpecial =
          kNan | kPosInf | kNegInf | kFinitePosOverflow | kFiniteNegOverflow;
      if (base_ == kEmpty && (flags_ & kSpecial) == 0) {
        const bool extra_neg = (std::bit_cast<uint64_t>(extra) >> 63) != 0;
        const uint8_t merged_flags = static_cast<uint8_t>(
            flags_ | (extra_neg ? kSeen : (kSeen | kNonNegativeZero)));
        return merged_flags == kSeen ? -0.0 : 0.0;
      }
      return Round();
    }
    auto merged = *this;
    merged.Add(extra);
    return merged.Round();
  }
  [[nodiscard]] bool Seen() const noexcept { return (flags_ & kSeen) != 0; }
  // True once the full 72-limb Wide buffer is allocated; subsequent Add,
  // TryAddBits, TryAddWindow3, and Merge calls never allocate or fail.
  [[nodiscard]] bool IsWide() const noexcept { return wide_.buffer != nullptr; }
  // Grant reservation size (in bytes) of a single heap-allocated Wide buffer.
  [[nodiscard]] static size_t WideBufferBytes() noexcept;
  [[nodiscard]] bool InfiniteInput() const {
    return flags_ & (kPosInf | kNegInf);
  }
  void Append(std::string* dst) const;
  bool Read(std::string_view* src);

 private:
  // A 53-bit mantissa with a 31-bit shift, plus 63 bits of count, can
  // occupy 147 bits. Two adjacent starting limbs fit in 179 bits, below
  // 4 * 32 + 63. Limbs above the fifth are needed only for a wider span.
  static constexpr int kInline = 5, kLimbs = 72, kEmpty = -1;
  enum : uint8_t {
    kNan = 1,
    kPosInf = 2,
    kNegInf = 4,
    kNonNegativeZero = kFlagNonNegativeZero,
    kSeen = kFlagSeen,
    kFinitePosOverflow = 32,
    kFiniteNegOverflow = 64
  };
  static constexpr uint32_t kNormalizeEvery = kWindowMaxRows;
  struct Wide;
  // Keep a standard-layout owner. The generated code borrows the digits,
  // while allocation, moves and release stay with the C++ accumulator.
  struct Storage {
    Wide* buffer{};
    Storage() noexcept = default;
    ~Storage();
    Storage(Storage&& other) noexcept
        : buffer(std::exchange(other.buffer, nullptr)) {}
    Storage& operator=(Storage&& other) noexcept {
      std::swap(buffer, other.buffer);
      return *this;
    }
  };
  bool ExtendAndAdd(uint64_t bits, int k) noexcept;
  void Normalize() noexcept;
  void Cover(int first, int last);
  std::span<int64_t> Parts() noexcept;
  std::span<const int64_t> Parts() const noexcept;
  std::array<int64_t, kInline> local_{};
  Storage wide_;
  uint32_t pending_{};
  int8_t base_{kEmpty}, last_{kEmpty};
  uint8_t flags_{};
};

// Byte offsets for the aggregate JIT. Digit zero is the first field of
// both the inline and expanded representations.
struct ExactF64Sum::Layout {
  static constexpr size_t digits = offsetof(ExactF64Sum, local_);
  static constexpr size_t wide =
      offsetof(ExactF64Sum, wide_) + offsetof(Storage, buffer);
  static constexpr size_t base = offsetof(ExactF64Sum, base_);
  static constexpr size_t last = offsetof(ExactF64Sum, last_);
  static constexpr size_t flags = offsetof(ExactF64Sum, flags_);
  static constexpr size_t pending = offsetof(ExactF64Sum, pending_);
  static constexpr uint8_t finite = kSeen | kNonNegativeZero;
  static constexpr uint32_t carry = kNormalizeEvery;
};

}  // namespace tinylamb
#endif
