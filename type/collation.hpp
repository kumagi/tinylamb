/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TYPE_COLLATION_HPP
#define TINYLAMB_TYPE_COLLATION_HPP

#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "common/string_util.hpp"
#include "type/value.hpp"

namespace tinylamb {

// 0 = none (byte order), 1 = binary, 2 = case-insensitive (ASCII fold only).
enum class Collation : uint8_t {
  kNone = 0,
  kBinary = 1,
  kCaseInsensitive = 2,
};

[[nodiscard]] inline Collation CollationOf(const Value& value) {
  return value.Collation() <= static_cast<uint8_t>(Collation::kCaseInsensitive)
             ? static_cast<Collation>(value.Collation())
             : Collation::kNone;
}

[[nodiscard]] constexpr Collation CollationOf(uint8_t tag) {
  return tag <= static_cast<uint8_t>(Collation::kCaseInsensitive)
             ? static_cast<Collation>(tag)
             : Collation::kNone;
}

[[nodiscard]] inline bool HaveConflictingCollations(const Value& left,
                                                    const Value& right) {
  if (left.type != ValueType::kVarChar || right.type != ValueType::kVarChar) {
    return false;
  }
  const Collation lhs = CollationOf(left), rhs = CollationOf(right);
  return lhs != Collation::kNone && rhs != Collation::kNone && lhs != rhs;
}

[[nodiscard]] std::string_view CollationName(Collation collation);
// Lenient parser for stored physical-property names (unknown -> CI).
[[nodiscard]] Collation CollationFromName(std::string_view spec);
// Strict COLLATE(value, spec) parser: accepts only 'binary' and 'und:ci'.
[[nodiscard]] std::optional<Collation> CollationOfSpec(std::string_view spec);

[[nodiscard]] constexpr Collation ResolveCollation(Collation left,
                                                   Collation right) {
  return (left == Collation::kCaseInsensitive ||
          right == Collation::kCaseInsensitive)
             ? Collation::kCaseInsensitive
             : ((left == Collation::kBinary || right == Collation::kBinary)
                    ? Collation::kBinary
                    : Collation::kNone);
}

[[nodiscard]] Collation ResolveCollation(const Value& left, const Value& right);
[[nodiscard]] std::string FoldCaseForCollation(std::string_view s);

// 8-byte SWAR ASCII-folded hash matching FoldCaseForCollation.
[[nodiscard]] inline size_t HashFoldedForCollation(
    std::string_view s) noexcept {
  constexpr uint64_t kMul = 0xc6a4a7935bd1e995ULL;
  uint64_t hash = 14695981039346656037ULL ^ (s.size() * kMul);
  const char* p = s.data();
  size_t n = s.size();
  while (n >= 8) {
    uint64_t w = 0;
    std::memcpy(&w, p, sizeof(w));
    w = AsciiToLowerWord(w);
    w *= kMul;
    w ^= w >> 47;
    w *= kMul;
    hash ^= w;
    hash *= kMul;
    p += 8;
    n -= 8;
  }
  if (n > 0) {
    uint64_t tail = 0;
    for (size_t i = 0; i < n; ++i) {
      const auto uc = static_cast<unsigned char>(AsciiToLower(p[i]));
      tail |= static_cast<uint64_t>(uc) << (i * 8);
    }
    hash ^= tail;
    hash *= kMul;
  }
  hash ^= hash >> 47;
  hash *= kMul;
  hash ^= hash >> 47;
  return static_cast<size_t>(hash);
}

[[nodiscard]] Value ApplyCollation(const Value& value, Collation collation);
[[nodiscard]] Value ApplyKeyCollation(const Value& value,
                                      Collation key_collation);
[[nodiscard]] int CompareVarCharForOrderBy(std::string_view left,
                                           std::string_view right,
                                           bool case_insensitive) noexcept;

// Optional compliance ENUM rank registry (disabled in production by default).
[[nodiscard]] inline bool HasComplianceEnumRanks() noexcept {
  return Value::ComplianceEnumOrderingEnabled();
}
void RegisterComplianceEnumRanks(
    std::span<const std::pair<std::string_view, int>> ranked_members);
void ClearComplianceEnumRanks();

class ScopedComplianceEnumRanks {
 public:
  explicit ScopedComplianceEnumRanks(
      std::span<const std::pair<std::string_view, int>> ranked_members);
  ~ScopedComplianceEnumRanks();
  ScopedComplianceEnumRanks(const ScopedComplianceEnumRanks&) = delete;
  ScopedComplianceEnumRanks& operator=(const ScopedComplianceEnumRanks&) =
      delete;
  ScopedComplianceEnumRanks(ScopedComplianceEnumRanks&&) = delete;
  ScopedComplianceEnumRanks& operator=(ScopedComplianceEnumRanks&&) = delete;

 private:
  const void* previous_{nullptr};
};

[[nodiscard]] int EnumRank(std::string_view value);
[[nodiscard]] bool MayBeComplianceEnumSpelling(std::string_view value) noexcept;
[[nodiscard]] bool VarCharBandMayContainComplianceEnum(
    std::string_view lower_inclusive, bool has_lower,
    std::string_view upper_inclusive, bool has_upper) noexcept;
[[nodiscard]] bool AppendComplianceEnumSortKey(std::string_view value,
                                               std::string* out);

[[nodiscard]] int CompareWithCollation(const Value& left, const Value& right);
[[nodiscard]] int CompareUnderCollation(const Value& left, const Value& right,
                                        Collation collation);
[[nodiscard]] bool EqualUnderCollation(const Value& left, const Value& right);

// Full ORDER BY term contract: NULL placement, direction, and collation.
class SortKeyOrder {
 public:
  SortKeyOrder() = default;
  SortKeyOrder(bool ascending, std::optional<bool> nulls_first = std::nullopt,
               Collation collation = Collation::kNone)
      : ascending_(ascending),
        nulls_first_(nulls_first.value_or(ascending)),
        collation_(collation) {}

  [[nodiscard]] Status Observe(const Value& value);
  [[nodiscard]] int Compare(const Value& left, const Value& right) const;
  [[nodiscard]] bool Precedes(const Value& left, const Value& right) const {
    return Compare(left, right) < 0;
  }
  [[nodiscard]] bool Ascending() const { return ascending_; }
  [[nodiscard]] bool NullsFirst() const { return nulls_first_; }
  [[nodiscard]] Collation KeyCollation() const { return collation_; }

 private:
  bool ascending_{true};
  bool nulls_first_{true};
  Collation collation_{Collation::kNone};
  Collation observed_{Collation::kNone};
};

inline Status ObserveSortKeys(std::span<SortKeyOrder> orders,
                              std::span<const Value> values) {
  for (size_t i = 0; i < orders.size(); ++i) {
    RETURN_IF_FAIL(orders[i].Observe(values[i]));
  }
  return Status::kSuccess;
}

template <typename KeyLike>
[[nodiscard]] SortKeyOrder MakeSortKeyOrder(const KeyLike& key) {
  return SortKeyOrder{key.ascending, key.nulls_first, key.collation};
}

}  // namespace tinylamb

#endif  // TINYLAMB_TYPE_COLLATION_HPP
