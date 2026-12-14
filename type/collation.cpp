/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/collation.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cctype>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/string_util.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

struct ComplianceEnumEntry {
  std::string spelling;
  int rank{0};
};

struct ComplianceEnumTable {
  std::vector<ComplianceEnumEntry> entries;
  std::string prefix;
  std::string band_upper;
  size_t min_len{0};
  size_t max_len{0};
};

std::mutex& ComplianceEnumMutex() {
  static auto* mu = new std::mutex();
  return *mu;
}

std::vector<std::unique_ptr<const ComplianceEnumTable>>&
ComplianceEnumHistory() {
  static auto* history =
      new std::vector<std::unique_ptr<const ComplianceEnumTable>>();
  return *history;
}

std::atomic<const ComplianceEnumTable*>& ActiveComplianceEnumSlot() noexcept {
  static std::atomic<const ComplianceEnumTable*> slot{nullptr};
  return slot;
}

const ComplianceEnumTable* BuildComplianceEnumTable(
    std::span<const std::pair<std::string_view, int>> ranked_members) {
  if (ranked_members.empty()) {
    return nullptr;
  }
  auto table = std::make_unique<ComplianceEnumTable>();
  table->entries.reserve(ranked_members.size());
  table->min_len = std::numeric_limits<size_t>::max();
  for (const auto& [spelling, rank] : ranked_members) {
    table->min_len = std::min(table->min_len, spelling.size());
    table->max_len = std::max(table->max_len, spelling.size());
    if (table->entries.empty()) {
      table->prefix = std::string(spelling);
    } else {
      const size_t limit = std::min(table->prefix.size(), spelling.size());
      size_t common = 0;
      while (common < limit && table->prefix[common] == spelling[common]) {
        ++common;
      }
      table->prefix.resize(common);
    }
    table->entries.push_back(ComplianceEnumEntry{std::string(spelling), rank});
  }
  if (!table->prefix.empty()) {
    table->band_upper = table->prefix;
    for (size_t i = table->band_upper.size(); i > 0; --i) {
      auto& ch = table->band_upper[i - 1];
      if (static_cast<unsigned char>(ch) < 0xFFU) {
        ch = static_cast<char>(static_cast<unsigned char>(ch) + 1U);
        table->band_upper.resize(i);
        break;
      }
      if (i == 1) {
        table->band_upper.clear();
      }
    }
  }
  const ComplianceEnumTable* ptr = table.get();
  ComplianceEnumHistory().push_back(std::move(table));
  return ptr;
}

void PublishComplianceEnumTableLocked(const ComplianceEnumTable* table) {
  ActiveComplianceEnumSlot().store(table, std::memory_order_release);
  Value::SetComplianceEnumOrderingEnabled(table != nullptr &&
                                          !table->entries.empty());
}

int LookupEnumRank(const ComplianceEnumTable& table,
                   std::string_view value) noexcept {
  if (value.size() < table.min_len || value.size() > table.max_len ||
      !value.starts_with(table.prefix)) [[likely]] {
    return -1;
  }
  for (const auto& entry : table.entries) {
    if (entry.spelling == value) {
      return entry.rank;
    }
  }
  return -1;
}

}  // namespace

void RegisterComplianceEnumRanks(
    std::span<const std::pair<std::string_view, int>> ranked_members) {
  const std::scoped_lock<std::mutex> lock(ComplianceEnumMutex());
  PublishComplianceEnumTableLocked(BuildComplianceEnumTable(ranked_members));
}

void ClearComplianceEnumRanks() {
  const std::scoped_lock<std::mutex> lock(ComplianceEnumMutex());
  PublishComplianceEnumTableLocked(nullptr);
}

ScopedComplianceEnumRanks::ScopedComplianceEnumRanks(
    std::span<const std::pair<std::string_view, int>> ranked_members) {
  const std::scoped_lock<std::mutex> lock(ComplianceEnumMutex());
  previous_ = ActiveComplianceEnumSlot().load(std::memory_order_relaxed);
  PublishComplianceEnumTableLocked(BuildComplianceEnumTable(ranked_members));
}

ScopedComplianceEnumRanks::~ScopedComplianceEnumRanks() {
  const std::scoped_lock<std::mutex> lock(ComplianceEnumMutex());
  PublishComplianceEnumTableLocked(
      static_cast<const ComplianceEnumTable*>(previous_));
}

int EnumRank(std::string_view value) {
  if (!HasComplianceEnumRanks()) [[likely]] {
    return -1;
  }
  const ComplianceEnumTable* table =
      ActiveComplianceEnumSlot().load(std::memory_order_acquire);
  return table == nullptr ? -1 : LookupEnumRank(*table, value);
}

bool MayBeComplianceEnumSpelling(std::string_view value) noexcept {
  if (!HasComplianceEnumRanks()) [[likely]] {
    return false;
  }
  const ComplianceEnumTable* table =
      ActiveComplianceEnumSlot().load(std::memory_order_acquire);
  if (table == nullptr) {
    return false;
  }
  return value.size() >= table->min_len && value.size() <= table->max_len &&
         value.starts_with(table->prefix);
}

bool VarCharBandMayContainComplianceEnum(std::string_view lower_inclusive,
                                         bool has_lower,
                                         std::string_view upper_inclusive,
                                         bool has_upper) noexcept {
  if (!HasComplianceEnumRanks()) [[likely]] {
    return false;
  }
  const ComplianceEnumTable* table =
      ActiveComplianceEnumSlot().load(std::memory_order_acquire);
  if (table == nullptr || table->entries.empty()) {
    return false;
  }
  if (table->prefix.empty()) {
    return true;
  }
  if (has_upper && upper_inclusive < table->prefix) {
    return false;
  }
  if (has_lower && !table->band_upper.empty() &&
      lower_inclusive >= table->band_upper) {
    return false;
  }
  return true;
}

bool AppendComplianceEnumSortKey(std::string_view value, std::string* out) {
  if (!HasComplianceEnumRanks()) [[likely]] {
    return false;
  }
  const ComplianceEnumTable* table =
      ActiveComplianceEnumSlot().load(std::memory_order_acquire);
  if (table == nullptr) {
    return false;
  }
  const int rank = LookupEnumRank(*table, value);
  if (rank < 0) {
    return false;
  }
  out->push_back(static_cast<char>(ValueType::kVarChar));
  out->append(table->prefix);
  out->push_back(static_cast<char>(static_cast<unsigned char>(rank)));
  return true;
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
std::string FoldCaseForCollation(std::string_view s) { return AsciiToLower(s); }

Value ApplyCollation(const Value& value, Collation collation) {
  if (collation != Collation::kCaseInsensitive ||
      value.type != ValueType::kVarChar || value.IsInterval() ||
      value.IsJson()) {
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
  if (!case_insensitive && HasComplianceEnumRanks()) [[unlikely]] {
    if (const ComplianceEnumTable* table =
            ActiveComplianceEnumSlot().load(std::memory_order_acquire)) {
      const bool left_maybe_enum = left.size() >= table->min_len &&
                                   left.size() <= table->max_len &&
                                   left.starts_with(table->prefix);
      const bool right_maybe_enum = right.size() >= table->min_len &&
                                    right.size() <= table->max_len &&
                                    right.starts_with(table->prefix);
      if (left_maybe_enum || right_maybe_enum) [[unlikely]] {
        const int left_rank =
            left_maybe_enum ? LookupEnumRank(*table, left) : -1;
        const int right_rank =
            right_maybe_enum ? LookupEnumRank(*table, right) : -1;
        if (left_rank >= 0 && right_rank >= 0) {
          return static_cast<int>(left_rank > right_rank) -
                 static_cast<int>(left_rank < right_rank);
        }
        if (left_rank >= 0 || right_rank >= 0) {
          // Order every string by one key function so the comparator stays a
          // strict weak ordering: a synthetic ENUM member sorts as its
          // prefix followed by its rank byte (below printable bytes), and
          // everything else compares by raw bytes.
          const int rank = std::max(left_rank, right_rank);
          assert(rank >= 0 && rank <= 127);
          std::array<char, 64> stack_key{};
          std::string heap_key;
          std::string_view key;
          if (table->prefix.size() + 1 <= stack_key.size()) {
            std::memcpy(stack_key.data(), table->prefix.data(),
                        table->prefix.size());
            stack_key[table->prefix.size()] =
                static_cast<char>(static_cast<unsigned char>(rank));
            key = std::string_view(stack_key.data(), table->prefix.size() + 1);
          } else {
            heap_key.reserve(table->prefix.size() + 1);
            heap_key.append(table->prefix);
            heap_key.push_back(
                static_cast<char>(static_cast<unsigned char>(rank)));
            key = heap_key;
          }
          const std::string_view left_key = left_rank >= 0 ? key : left;
          const std::string_view right_key = right_rank >= 0 ? key : right;
          if (const int cmp = left_key.compare(right_key); cmp != 0) {
            return cmp < 0 ? -1 : 1;
          }
          return 0;
        }
      }
    }
  }
  if (case_insensitive) {
    // T4487: fold 8 bytes at a time via SWAR during the comparison instead of
    // materializing scratch strings or comparing byte-by-byte.
    const size_t n = std::min(left.size(), right.size());
    size_t i = 0;
    const char* const lp = left.data();
    const char* const rp = right.data();
    for (; i + 8 <= n; i += 8) {
      uint64_t lw = 0;
      uint64_t rw = 0;
      std::memcpy(&lw, lp + i, sizeof(lw));
      std::memcpy(&rw, rp + i, sizeof(rw));
      lw = AsciiToLowerWord(lw);
      rw = AsciiToLowerWord(rw);
      if (lw != rw) {
        break;
      }
    }
    for (; i < n; ++i) {
      const auto lc = static_cast<unsigned char>(AsciiToLower(lp[i]));
      const auto rc = static_cast<unsigned char>(AsciiToLower(rp[i]));
      // unsigned ordering matches std::string's memcmp semantics for bytes
      // >= 0x80 (non-ASCII inputs rely on it -- see CollationTest).
      if (lc != rc) {
        return lc < rc ? -1 : 1;
      }
    }
    return left.size() == right.size() ? 0
                                       : (left.size() < right.size() ? -1 : 1);
  }
  const int cmp = left.compare(right);
  return static_cast<int>(cmp > 0) - static_cast<int>(cmp < 0);
}

int CompareWithCollation(const Value& left, const Value& right) {
  return CompareUnderCollation(left, right, ResolveCollation(left, right));
}

int CompareUnderCollation(const Value& left, const Value& right,
                          Collation collation) {
  if (collation != Collation::kCaseInsensitive || left.IsInterval() ||
      right.IsInterval() || left.IsJson() || right.IsJson()) {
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
      !left.IsInterval() && !right.IsInterval() && !left.IsJson() &&
      !right.IsJson()) {
    const std::string_view lhs = left.value.varchar_value;
    const std::string_view rhs = right.value.varchar_value;
    if (lhs.size() != rhs.size()) {
      return false;
    }
    const char* const lp = lhs.data();
    const char* const rp = rhs.data();
    size_t i = 0;
    for (; i + 8 <= lhs.size(); i += 8) {
      uint64_t lw = 0;
      uint64_t rw = 0;
      std::memcpy(&lw, lp + i, sizeof(lw));
      std::memcpy(&rw, rp + i, sizeof(rw));
      if (AsciiToLowerWord(lw) != AsciiToLowerWord(rw)) {
        return false;
      }
    }
    for (; i < lhs.size(); ++i) {
      if (AsciiToLower(lp[i]) != AsciiToLower(rp[i])) {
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
  if (value.type != ValueType::kVarChar || value.IsInterval() ||
      value.IsJson()) {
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
