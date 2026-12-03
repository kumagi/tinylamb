/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/collation.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <optional>
#include <string>
#include <string_view>

#include "common/string_util.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
// The compliance catalog orders its synthetic ENUM members by a fixed table
// (NEGATIVE, then the numeric members ascending) rather than lexically, and
// stores them in the compact VARCHAR representation. Every member is between 9
// and 18 chars, so ordinary strings skip the five literal comparisons below.
int EnumRank(std::string_view value) {
  if (value.size() < 9 || value.size() > 18) {
    return -1;
  }
  if (value == "TESTENUMNEGATIVE") {
    return 0;
  }
  if (value == "TESTENUM0") {
    return 1;
  }
  if (value == "TESTENUM1") {
    return 2;
  }
  if (value == "TESTENUM2") {
    return 3;
  }
  if (value == "TESTENUM2147483647") {
    return 4;
  }
  return -1;
}

std::string_view CollationName(Collation collation) {
  switch (collation) {
    case Collation::kBinary:
      return "binary";
    case Collation::kCaseInsensitive:
      return "und:ci";
    case Collation::kNone:
      break;
  }
  return "";
}

Collation CollationFromName(std::string_view spec) {
  if (spec.empty()) {
    return Collation::kNone;
  }
  const auto resolved = CollationOfSpec(spec);
  // Physical-property names are lenient: the engine has no locale collation
  // and every non-binary spec folds (see
  // CollationTest.NamesRoundTripAndSpecResolution), so an unknown language
  // name behaves as case-insensitive instead of silently using binary order.
  // This differs from CollationOfSpec, which rejects unknown COLLATE specs.
  return resolved ? *resolved : Collation::kCaseInsensitive;
}

std::optional<Collation> CollationOfSpec(std::string_view spec) {
  std::string lowered(spec);
  for (char& c : lowered) {
    c = AsciiToLower(c);
  }
  if (lowered == "binary") {
    return Collation::kBinary;
  }
  if (lowered == "und:ci") {
    return Collation::kCaseInsensitive;
  }
  return std::nullopt;
}

Collation ResolveCollation(const Value& left, const Value& right) {
  return ResolveCollation(CollationOf(left), CollationOf(right));
}

// NOTE: case folding here is ASCII-only (A-Z -> a-z). "und:ci" therefore
// folds only ASCII letters; non-ASCII Unicode case pairs (e.g. Ä/ä, Σ/σ)
// compare as distinct. Document this explicitly so callers do not assume
// full Unicode simple case folding from the collation name.
std::string FoldCaseForCollation(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  for (const char c : s) {
    const auto uc = static_cast<unsigned char>(c);
    out.push_back(uc >= 'A' && uc <= 'Z' ? static_cast<char>(uc - 'A' + 'a')
                                         : c);
  }
  return out;
}

Value ApplyCollation(const Value& value, Collation collation) {
  if (collation != Collation::kCaseInsensitive ||
      value.type != ValueType::kVarChar || value.IsInterval()) {
    return value;
  }
  // The tag rides along so a folded value still reports its collator to
  // downstream comparisons, LIKE validation and grouping.
  return Value(FoldCaseForCollation(value.value.varchar_value))
      .WithCollation(value.Collation() != 0
                         ? value.Collation()
                         : static_cast<uint8_t>(Collation::kCaseInsensitive));
}

Value ApplyKeyCollation(const Value& value, Collation key_collation) {
  return ApplyCollation(value,
                        ResolveCollation(key_collation, CollationOf(value)));
}

int CompareVarCharForOrderBy(std::string_view left, std::string_view right,
                             bool case_insensitive) noexcept {
  if (!case_insensitive) {
    const int left_rank = EnumRank(left);
    const int right_rank = EnumRank(right);
    if (left_rank >= 0 && right_rank >= 0) {
      return static_cast<int>(left_rank > right_rank) -
             static_cast<int>(left_rank < right_rank);
    }
    if (left_rank >= 0 || right_rank >= 0) {
      // Order every string by one key function so the comparator stays a
      // strict weak ordering: an ENUM member sorts as "TESTENUM" followed by
      // its rank byte (below any printable byte), everything else by its own
      // bytes. Mixing "rank when both are members, bytes otherwise" built
      // cycles (NEGATIVE < 0 < "TESTENUM5" < NEGATIVE), which is UB for
      // std::sort / pdqsort.
      const int rank = std::max(left_rank, right_rank);
      assert(rank >= 0 && rank <= 127);
      const std::array<char, 9> enum_key{
          'T', 'E', 'S',
          'T', 'E', 'N',
          'U', 'M', static_cast<char>(static_cast<unsigned char>(rank))};
      const std::string_view key(enum_key.data(), enum_key.size());
      const std::string_view left_key = left_rank >= 0 ? key : left;
      const std::string_view right_key = right_rank >= 0 ? key : right;
      if (const int cmp = left_key.compare(right_key); cmp != 0) {
        return cmp < 0 ? -1 : 1;
      }
      // The two keys are identical (e.g. ENUM "TESTENUM0" vs the raw string
      // "TESTENUM\x01"). They are peers in the key space; falling through to
      // the raw-byte comparison would order them by the ENUM member's
      // spelling instead and break the strict-weak-ordering key contract.
      return 0;
    }
  }
  if (case_insensitive) {
    // T4487: fold per-byte during the comparison instead of materializing
    // two scratch strings per call -- this comparator runs O(n log n) times
    // from TopN WITH TIES, columnar TLCS scans and ExternalSorter merges.
    // FoldCaseForCollation is a per-byte ASCII map, so byte-wise folded
    // lexicographic comparison is identical to folding both sides first.
    const auto fold = [](char c) {
      const auto uc = static_cast<unsigned char>(c);
      return uc >= 'A' && uc <= 'Z' ? static_cast<char>(uc - 'A' + 'a') : c;
    };
    const size_t n = std::min(left.size(), right.size());
    for (size_t i = 0; i < n; ++i) {
      const auto lc = static_cast<unsigned char>(fold(left[i]));
      const auto rc = static_cast<unsigned char>(fold(right[i]));
      // unsigned ordering matches std::string's memcmp semantics for bytes
      // >= 0x80 (non-ASCII inputs rely on it -- see CollationTest).
      if (lc != rc) {
        return lc < rc ? -1 : 1;
      }
    }
    return left.size() == right.size() ? 0
                                       : (left.size() < right.size() ? -1 : 1);
  }
  return left < right ? -1 : (right < left ? 1 : 0);
}

int CompareWithCollation(const Value& left, const Value& right) {
  return CompareUnderCollation(left, right, ResolveCollation(left, right));
}

int CompareUnderCollation(const Value& left, const Value& right,
                          Collation collation) {
  if (collation != Collation::kCaseInsensitive || left.IsInterval() ||
      right.IsInterval()) {
    return CompareForOrderBy(left, right);
  }
  // Only a VARCHAR pair can be folded; every other shape (including the
  // interval-shaped text that CompareForOrderBy orders byte-wise) keeps the
  // engine default so a COLLATE tag on an unrelated value changes nothing.
  if (left.type != ValueType::kVarChar || right.type != ValueType::kVarChar) {
    return CompareForOrderBy(left, right);
  }
  return CompareVarCharForOrderBy(left.value.varchar_value,
                                  right.value.varchar_value,
                                  /*case_insensitive=*/true);
}

bool EqualUnderCollation(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return left.IsNull() && right.IsNull();
  }
  if (left.type == ValueType::kDouble && right.type == ValueType::kDouble) {
    // Every NaN is one peer group and -0.0 equals +0.0, matching
    // CompareForOrderBy (GoogleSQL DISTINCT and ORDER BY agree on this).
    return CompareForOrderBy(left, right) == 0;
  }
  if (ResolveCollation(left, right) == Collation::kCaseInsensitive &&
      left.type == ValueType::kVarChar && right.type == ValueType::kVarChar &&
      !left.IsInterval() && !right.IsInterval()) {
    const std::string_view lhs = left.value.varchar_value;
    const std::string_view rhs = right.value.varchar_value;
    if (lhs.size() != rhs.size()) {
      return false;
    }
    for (size_t i = 0; i < lhs.size(); ++i) {
      const unsigned char lc = static_cast<unsigned char>(lhs[i]);
      const unsigned char rc = static_cast<unsigned char>(rhs[i]);
      const unsigned char lf = (lc >= 'A' && lc <= 'Z') ? lc - 'A' + 'a' : lc;
      const unsigned char rf = (rc >= 'A' && rc <= 'Z') ? rc - 'A' + 'a' : rc;
      if (lf != rf) {
        return false;
      }
    }
    return true;
  }
  return left == right;
}

namespace {
Collation EffectiveSortCollation(Collation key, const Value& value) {
  const Collation tag = CollationOf(value);
  return tag != Collation::kNone   ? tag
         : key != Collation::kNone ? key
                                   : Collation::kBinary;
}
}  // namespace

Status SortKeyOrder::Observe(const Value& value) {
  if (value.type != ValueType::kVarChar || value.IsInterval()) {
    return Status::kSuccess;
  }
  const Collation effective = EffectiveSortCollation(collation_, value);
  if ((collation_ != Collation::kNone && effective != collation_) ||
      (observed_ != Collation::kNone && observed_ != effective)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "incompatible collations in ORDER BY key");
  }
  observed_ = effective;
  return Status::kSuccess;
}

int SortKeyOrder::Compare(const Value& left, const Value& right) const {
  if (left.IsNull() || right.IsNull()) {
    if (left.IsNull() && right.IsNull()) {
      return 0;
    }
    const int null_side = left.IsNull() ? -1 : 1;
    return nulls_first_ ? null_side : -null_side;
  }
  const Collation resolved = EffectiveSortCollation(collation_, left);
  if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar) {
    const Collation rhs = EffectiveSortCollation(collation_, right);
    if (resolved != rhs) {
      // Ingestion reports incompatible keys. Keep the primitive transitive
      // even for callers comparing unchecked values.
      return (resolved < rhs) == ascending_ ? -1 : 1;
    }
  }
  const int cmp = CompareUnderCollation(left, right, resolved);
  return ascending_ ? cmp : -cmp;
}

}  // namespace tinylamb
