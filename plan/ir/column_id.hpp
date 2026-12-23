/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_IR_COLUMN_ID_HPP
#define TINYLAMB_PLAN_IR_COLUMN_ID_HPP

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/string_util.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"

namespace tinylamb::plan_ir {

struct ColumnId {
  uint32_t value{std::numeric_limits<uint32_t>::max()};

  static constexpr ColumnId Invalid() noexcept { return {}; }
  [[nodiscard]] constexpr bool Valid() const noexcept {
    return value != std::numeric_limits<uint32_t>::max();
  }
  constexpr bool operator==(const ColumnId&) const noexcept = default;
  constexpr auto operator<=>(const ColumnId&) const noexcept = default;
};

struct TableOccId {
  uint32_t value{std::numeric_limits<uint32_t>::max()};

  static constexpr TableOccId Invalid() noexcept { return {}; }
  [[nodiscard]] constexpr bool Valid() const noexcept {
    return value != std::numeric_limits<uint32_t>::max();
  }
  constexpr bool operator==(const TableOccId&) const noexcept = default;
  constexpr auto operator<=>(const TableOccId&) const noexcept = default;
};

// Small-buffer-optimized relation bitset: zero heap allocations for <= 64
// relations, seamless overflow to heap words for > 64 relations.
class RelBitSet {
 public:
  RelBitSet() = default;

  static RelBitSet Single(size_t rel_idx) {
    RelBitSet bs;
    bs.Set(rel_idx);
    return bs;
  }

  void Set(size_t idx) {
    if (idx < 64 && extra_.empty()) {
      inline_ |= (uint64_t{1} << idx);
      return;
    }
    PromoteIfNeeded(idx);
    extra_[idx / 64] |= (uint64_t{1} << (idx % 64));
  }

  void Reset(size_t idx) noexcept {
    if (extra_.empty()) {
      if (idx < 64) inline_ &= ~(uint64_t{1} << idx);
      return;
    }
    if (idx / 64 < extra_.size()) {
      const size_t wi = idx / 64;
      extra_[wi] &= ~(uint64_t{1} << (idx % 64));
      if (wi + 1 == extra_.size() && extra_[wi] == 0) {
        ShrinkIfInline();
      }
    }
  }

  [[nodiscard]] bool Test(size_t idx) const noexcept {
    if (extra_.empty()) {
      return idx < 64 && ((inline_ & (uint64_t{1} << idx)) != 0);
    }
    return (idx / 64) < extra_.size() &&
           ((extra_[idx / 64] & (uint64_t{1} << (idx % 64))) != 0);
  }

  [[nodiscard]] bool Empty() const noexcept {
    if (extra_.empty()) return inline_ == 0;
    for (const uint64_t w : extra_) {
      if (w != 0) return false;
    }
    return true;
  }

  [[nodiscard]] size_t PopCount() const noexcept {
    if (extra_.empty()) return static_cast<size_t>(std::popcount(inline_));
    size_t c = 0;
    for (const uint64_t w : extra_) {
      c += static_cast<size_t>(std::popcount(w));
    }
    return c;
  }

  [[nodiscard]] bool Disjoint(const RelBitSet& other) const noexcept {
    if (extra_.empty() && other.extra_.empty()) {
      return (inline_ & other.inline_) == 0;
    }
    const size_t n = std::min(WordCount(), other.WordCount());
    for (size_t i = 0; i < n; ++i) {
      if ((WordAt(i) & other.WordAt(i)) != 0) return false;
    }
    return true;
  }

  [[nodiscard]] bool Intersects(const RelBitSet& other) const noexcept {
    return !Disjoint(other);
  }

  [[nodiscard]] bool IsInlineForTest() const noexcept { return extra_.empty(); }

  [[nodiscard]] bool IsSubsetOf(const RelBitSet& sup) const noexcept {
    if (extra_.empty() && sup.extra_.empty()) {
      return (inline_ & ~sup.inline_) == 0;
    }
    const size_t n = WordCount();
    for (size_t i = 0; i < n; ++i) {
      if ((WordAt(i) & ~sup.WordAt(i)) != 0) return false;
    }
    return true;
  }

  [[nodiscard]] RelBitSet Union(const RelBitSet& other) const {
    RelBitSet res;
    if (extra_.empty() && other.extra_.empty()) {
      res.inline_ = inline_ | other.inline_;
      return res;
    }
    const size_t n = std::max(WordCount(), other.WordCount());
    size_t last_nonzero = 0;
    for (size_t i = n; i > 0; --i) {
      if ((WordAt(i - 1) | other.WordAt(i - 1)) != 0) {
        last_nonzero = i;
        break;
      }
    }
    if (last_nonzero <= 1) {
      res.inline_ = last_nonzero == 0 ? 0 : (WordAt(0) | other.WordAt(0));
      return res;
    }
    res.extra_.resize(last_nonzero, 0);
    for (size_t i = 0; i < last_nonzero; ++i) {
      res.extra_[i] = WordAt(i) | other.WordAt(i);
    }
    return res;
  }

  [[nodiscard]] RelBitSet Intersect(const RelBitSet& other) const {
    RelBitSet res;
    if (extra_.empty() && other.extra_.empty()) {
      res.inline_ = inline_ & other.inline_;
      return res;
    }
    const size_t n = std::min(WordCount(), other.WordCount());
    size_t last_nonzero = 0;
    for (size_t i = n; i > 0; --i) {
      if ((WordAt(i - 1) & other.WordAt(i - 1)) != 0) {
        last_nonzero = i;
        break;
      }
    }
    if (last_nonzero <= 1) {
      res.inline_ = last_nonzero == 0 ? 0 : (WordAt(0) & other.WordAt(0));
      return res;
    }
    res.extra_.resize(last_nonzero, 0);
    for (size_t i = 0; i < last_nonzero; ++i) {
      res.extra_[i] = WordAt(i) & other.WordAt(i);
    }
    return res;
  }

  [[nodiscard]] RelBitSet Difference(const RelBitSet& other) const {
    RelBitSet res;
    if (extra_.empty()) {
      res.inline_ = inline_ & ~other.WordAt(0);
      return res;
    }
    size_t last_nonzero = 0;
    for (size_t i = extra_.size(); i > 0; --i) {
      if ((extra_[i - 1] & ~other.WordAt(i - 1)) != 0) {
        last_nonzero = i;
        break;
      }
    }
    if (last_nonzero <= 1) {
      res.inline_ = last_nonzero == 0 ? 0 : (extra_[0] & ~other.WordAt(0));
      return res;
    }
    res.extra_.resize(last_nonzero, 0);
    for (size_t i = 0; i < last_nonzero; ++i) {
      res.extra_[i] = extra_[i] & ~other.WordAt(i);
    }
    return res;
  }

  // Sets all bits present in `other`; returns true if any bit was newly set.
  bool OrWith(const RelBitSet& other) {
    if (extra_.empty() && other.extra_.empty()) {
      const uint64_t next = inline_ | other.inline_;
      if (next == inline_) return false;
      inline_ = next;
      return true;
    }
    size_t other_last = 0;
    for (size_t i = other.WordCount(); i > 0; --i) {
      if (other.WordAt(i - 1) != 0) {
        other_last = i;
        break;
      }
    }
    if (other_last == 0) return false;
    if (extra_.empty() && other_last == 1) {
      const uint64_t next = inline_ | other.WordAt(0);
      if (next == inline_) return false;
      inline_ = next;
      return true;
    }
    PromoteIfNeeded((other_last * 64U) - 1U);
    bool changed = false;
    for (size_t i = 0; i < other_last; ++i) {
      const uint64_t next = extra_[i] | other.WordAt(i);
      if (next != extra_[i]) {
        extra_[i] = next;
        changed = true;
      }
    }
    return changed;
  }

  RelBitSet& AndNot(const RelBitSet& other) noexcept {
    if (extra_.empty()) {
      inline_ &= ~other.WordAt(0);
      return *this;
    }
    const size_t n = std::min(extra_.size(), other.WordCount());
    for (size_t i = 0; i < n; ++i) {
      extra_[i] &= ~other.WordAt(i);
    }
    ShrinkIfInline();
    return *this;
  }

  [[nodiscard]] std::optional<size_t> MinBit() const noexcept {
    if (extra_.empty()) {
      return inline_ == 0 ? std::nullopt
                          : std::optional<size_t>(std::countr_zero(inline_));
    }
    for (size_t i = 0; i < extra_.size(); ++i) {
      if (extra_[i] != 0) {
        return (i * 64U) + static_cast<size_t>(std::countr_zero(extra_[i]));
      }
    }
    return std::nullopt;
  }

  [[nodiscard]] std::optional<size_t> MaxBit() const noexcept {
    if (extra_.empty()) {
      return inline_ == 0
                 ? std::nullopt
                 : std::optional<size_t>(63U - std::countl_zero(inline_));
    }
    for (size_t i = extra_.size(); i > 0; --i) {
      const uint64_t w = extra_[i - 1];
      if (w != 0) {
        return ((i - 1) * 64U) + static_cast<size_t>(63 - std::countl_zero(w));
      }
    }
    return std::nullopt;
  }

  template <typename Fn>
  void ForEachBit(Fn&& fn) const {
    if (extra_.empty()) {
      uint64_t w = inline_;
      while (w != 0) {
        const auto b = static_cast<size_t>(std::countr_zero(w));
        w &= (w - 1);
        fn(b);
      }
      return;
    }
    for (size_t i = 0; i < extra_.size(); ++i) {
      uint64_t w = extra_[i];
      const size_t base = i * 64U;
      while (w != 0) {
        const auto b = static_cast<size_t>(std::countr_zero(w));
        w &= (w - 1);
        fn(base + b);
      }
    }
  }

  // Releases heap storage when all set bits fit in the inline 64-bit word.
  void ShrinkIfInline() noexcept {
    if (extra_.empty()) {
      return;
    }
    while (!extra_.empty() && extra_.back() == 0) {
      extra_.pop_back();
    }
    if (extra_.size() <= 1) {
      inline_ = extra_.empty() ? 0 : extra_[0];
      std::vector<uint64_t>().swap(extra_);
    }
  }

  [[nodiscard]] bool operator==(const RelBitSet& other) const noexcept {
    if (extra_.empty() && other.extra_.empty()) {
      return inline_ == other.inline_;
    }
    const size_t n = std::max(WordCount(), other.WordCount());
    for (size_t i = 0; i < n; ++i) {
      if (WordAt(i) != other.WordAt(i)) return false;
    }
    return true;
  }

  [[nodiscard]] size_t Hash() const noexcept {
    if (extra_.empty()) {
      return static_cast<size_t>(SplitMix64(inline_));
    }
    size_t last_nonzero = 0;
    for (size_t i = extra_.size(); i > 0; --i) {
      if (extra_[i - 1] != 0) {
        last_nonzero = i;
        break;
      }
    }
    if (last_nonzero <= 1) {
      return static_cast<size_t>(SplitMix64(last_nonzero == 0 ? 0 : extra_[0]));
    }
    uint64_t h = SplitMix64(extra_[0]);
    for (size_t i = 1; i < last_nonzero; ++i) {
      h = HashCombine64(h, SplitMix64Finalizer(extra_[i]));
    }
    return static_cast<size_t>(h);
  }

 private:
  [[nodiscard]] size_t WordCount() const noexcept {
    return extra_.empty() ? 1U : extra_.size();
  }
  [[nodiscard]] uint64_t WordAt(size_t i) const noexcept {
    if (extra_.empty()) return i == 0 ? inline_ : 0;
    return i < extra_.size() ? extra_[i] : 0;
  }
  void PromoteIfNeeded(size_t idx) {
    const size_t need = (idx / 64) + 1;
    if (extra_.empty()) {
      extra_.assign(need, 0);
      extra_[0] = inline_;
      inline_ = 0;
    } else if (extra_.size() < need) {
      extra_.resize(need, 0);
    }
  }

  uint64_t inline_{0};
  std::vector<uint64_t> extra_;
};

// Dense ID bitset (shared SBO implementation with RelBitSet) for ColumnId sets.
using IdBitSet = RelBitSet;

// Domain metadata cached on ColumnRegistry::ColumnInfo preserving full
// Column fidelity (PGWire OIDs, INT/UINT widths, BOOL, FLOAT32, NUMERIC /
// BIGNUMERIC precision & scale, STRING/BYTES max_length, VECTOR, and
// ARRAY/STRUCT nested fields).
struct ColumnMeta {
  ValueType type{ValueType::kNull};
  uint8_t collation{0};
  uint8_t integer_bits{64};
  DeclaredNumericKind numeric_kind{DeclaredNumericKind::kNone};
  uint8_t numeric_precision{0};
  uint8_t numeric_scale{Column::kUnspecifiedNumericScale};
  bool is_unsigned{false};
  bool is_bool{false};
  bool is_vector{false};
  uint64_t max_length{0};
  std::shared_ptr<const std::vector<Column>> nested_columns{};

  [[nodiscard]] static ColumnMeta FromColumn(const Column& col) {
    ColumnMeta m;
    m.type = col.Type();
    m.collation = col.GetCollation();
    m.integer_bits = col.IntegerBits();
    m.numeric_kind = col.GetDeclaredNumericKind();
    m.numeric_precision = col.NumericPrecision();
    m.numeric_scale = col.NumericScale();
    m.is_unsigned = col.IsUnsigned();
    m.is_bool = col.IsBool();
    m.is_vector = col.IsVector();
    m.max_length = col.MaxLength();
    if (col.HasNestedType()) {
      m.nested_columns =
          std::make_shared<const std::vector<Column>>(col.NestedColumns());
    }
    return m;
  }

  [[nodiscard]] Column ToColumn(ColumnName name) const {
    Column c(std::move(name), type);
    c.SetCollation(collation);
    c.SetIntegerBits(integer_bits);
    c.SetUnsigned(is_unsigned);
    c.SetBool(is_bool);
    if (numeric_kind != DeclaredNumericKind::kNone) {
      c.SetDeclaredNumericKind(numeric_kind);
    }
    if (numeric_precision != 0 ||
        numeric_scale != Column::kUnspecifiedNumericScale) {
      c.SetNumericParameters(numeric_precision, numeric_scale);
    }
    if (is_vector && max_length > 0 &&
        max_length <= std::numeric_limits<uint16_t>::max()) {
      c.SetVectorDimension(static_cast<uint16_t>(max_length));
    } else if (max_length > 0) {
      c.SetMaxLength(max_length);
    }
    if (nested_columns != nullptr && !nested_columns->empty()) {
      (void)c.SetNestedColumns(*nested_columns);
    }
    return c;
  }

  [[nodiscard]] bool operator==(const ColumnMeta& o) const {
    if (type != o.type || collation != o.collation ||
        integer_bits != o.integer_bits || numeric_kind != o.numeric_kind ||
        numeric_precision != o.numeric_precision ||
        numeric_scale != o.numeric_scale || is_unsigned != o.is_unsigned ||
        is_bool != o.is_bool || is_vector != o.is_vector ||
        max_length != o.max_length) {
      return false;
    }
    const bool has_a = nested_columns != nullptr && !nested_columns->empty();
    const bool has_b =
        o.nested_columns != nullptr && !o.nested_columns->empty();
    if (has_a != has_b) {
      return false;
    }
    return !has_a || *nested_columns == *o.nested_columns;
  }
};

// Memo-scoped registry assigning dense, unambiguous TableOccId / ColumnId
// handles (preserving distinct occurrences for self-joins and avoiding
// dotted-alias collisions via length-prefixed canonical lookup keys).
class ColumnRegistry {
 public:
  struct TableOccInfo {
    TableOccId id{};
    std::string relation_name{};
    std::string alias{};
  };

  struct ColumnInfo {
    ColumnId id{};
    TableOccId table_occ{};
    std::string qualifier{};
    std::string name{};
    ColumnMeta meta{};

    [[nodiscard]] ColumnName ToColumnName() const {
      return ColumnName(qualifier, name);
    }
  };

  TableOccId RegisterTable(std::string relation_name, std::string alias = {}) {
    if (tables_.size() >= std::numeric_limits<uint32_t>::max()) {
      throw std::overflow_error("ColumnRegistry table occurrence overflow");
    }
    if (alias.empty()) {
      alias = relation_name;
    }
    const TableOccId id{static_cast<uint32_t>(tables_.size())};
    const std::string key = AsciiToLower(alias);
    auto [it, inserted] = alias_to_table_.emplace(key, id);
    if (!inserted) {
      it->second = TableOccId::Invalid();  // Mark duplicate alias ambiguous.
    }
    tables_.push_back(
        TableOccInfo{id, std::move(relation_name), std::move(alias)});
    return id;
  }

  // Registers a column on a specific table occurrence (deduplicating identical
  // case-folded names on the same occurrence). For synthetic columns not backed
  // by a table occurrence, call RegisterSynthetic().
  ColumnId RegisterColumn(TableOccId table_occ, std::string name,
                          std::string qualifier = {}, ColumnMeta meta = {}) {
    if (!table_occ.Valid() || table_occ.value >= tables_.size()) {
      throw std::out_of_range("ColumnRegistry invalid TableOccId");
    }
    const std::string low_name = AsciiToLower(name);
    const std::string occ_key = MakeOccColKey(table_occ, low_name);
    if (auto it = occ_col_to_id_.find(occ_key); it != occ_col_to_id_.end()) {
      if (meta.type != ValueType::kNull) {
        columns_[it->second.value].meta = meta;
      }
      return it->second;
    }
    if (qualifier.empty()) {
      qualifier = tables_[table_occ.value].alias;
    }
    const ColumnId id =
        AppendColumn(table_occ, std::move(qualifier), std::move(name), meta);
    occ_col_to_id_.emplace(occ_key, id);
    return id;
  }

  // Always allocates a fresh ColumnId for a computed/synthetic column
  // (e.g. $pre_agg_*, $sub_*).
  ColumnId RegisterSynthetic(std::string name, std::string qualifier = {},
                             ColumnMeta meta = {}) {
    return AppendColumn(TableOccId::Invalid(), std::move(qualifier),
                        std::move(name), meta);
  }

  [[nodiscard]] const TableOccInfo* LookupTable(TableOccId id) const noexcept {
    return id.Valid() && id.value < tables_.size() ? &tables_[id.value]
                                                   : nullptr;
  }

  [[nodiscard]] const ColumnInfo* LookupColumn(ColumnId id) const noexcept {
    return id.Valid() && id.value < columns_.size() ? &columns_[id.value]
                                                    : nullptr;
  }

  [[nodiscard]] ColumnName ToColumnName(ColumnId id) const {
    const ColumnInfo* info = LookupColumn(id);
    return info != nullptr ? info->ToColumnName() : ColumnName{};
  }

  // Returns nullopt if the alias is unknown or ambiguous across occurrences.
  [[nodiscard]] std::optional<TableOccId> FindTableByAlias(
      std::string_view alias) const {
    const auto it = alias_to_table_.find(AsciiToLower(alias));
    if (it == alias_to_table_.end() || !it->second.Valid()) {
      return std::nullopt;
    }
    return it->second;
  }

  [[nodiscard]] std::optional<ColumnId> FindColumn(
      TableOccId table_occ, std::string_view name) const {
    if (!table_occ.Valid()) {
      return std::nullopt;
    }
    const auto it =
        occ_col_to_id_.find(MakeOccColKey(table_occ, AsciiToLower(name)));
    return it == occ_col_to_id_.end() ? std::nullopt
                                      : std::optional<ColumnId>(it->second);
  }

  // Qualified lookup when !qualifier.empty(), otherwise unqualified lookup.
  // Returns nullopt when absent or ambiguous (fail-closed).
  [[nodiscard]] std::optional<ColumnId> FindColumn(
      std::string_view qualifier, std::string_view name) const {
    const std::string low_name = AsciiToLower(name);
    if (!qualifier.empty()) {
      const auto it = qual_col_to_id_.find(
          MakeQualColKey(AsciiToLower(qualifier), low_name));
      return (it == qual_col_to_id_.end() || !it->second.Valid())
                 ? std::nullopt
                 : std::optional<ColumnId>(it->second);
    }
    const auto it = bare_col_to_id_.find(low_name);
    return (it == bare_col_to_id_.end() || !it->second.Valid())
               ? std::nullopt
               : std::optional<ColumnId>(it->second);
  }

  [[nodiscard]] std::optional<ColumnId> FindColumn(const ColumnName& cn) const {
    return FindColumn(cn.schema, cn.name);
  }

  [[nodiscard]] size_t TableCount() const noexcept { return tables_.size(); }
  [[nodiscard]] size_t ColumnCount() const noexcept { return columns_.size(); }

  void Clear() noexcept {
    tables_.clear();
    columns_.clear();
    alias_to_table_.clear();
    occ_col_to_id_.clear();
    qual_col_to_id_.clear();
    bare_col_to_id_.clear();
  }

 private:
  static std::string MakeOccColKey(TableOccId occ, std::string_view low_name) {
    std::string k = std::to_string(occ.value);
    k.push_back(':');
    k.append(low_name);
    return k;
  }

  static std::string MakeQualColKey(std::string_view low_qual,
                                    std::string_view low_name) {
    std::string k = std::to_string(low_qual.size());
    k.push_back(':');
    k.append(low_qual);
    k.append(low_name);
    return k;
  }

  static void InsertOrMarkAmbiguous(
      std::unordered_map<std::string, ColumnId>& map, const std::string& key,
      ColumnId id) {
    auto [it, inserted] = map.emplace(key, id);
    if (!inserted && it->second != id) {
      it->second = ColumnId::Invalid();
    }
  }

  ColumnId AppendColumn(TableOccId table_occ, std::string qualifier,
                        std::string name, ColumnMeta meta) {
    if (columns_.size() >= std::numeric_limits<uint32_t>::max()) {
      throw std::overflow_error("ColumnRegistry column id overflow");
    }
    const ColumnId id{static_cast<uint32_t>(columns_.size())};
    const std::string low_name = AsciiToLower(name);
    if (!qualifier.empty()) {
      InsertOrMarkAmbiguous(qual_col_to_id_,
                            MakeQualColKey(AsciiToLower(qualifier), low_name),
                            id);
    }
    InsertOrMarkAmbiguous(bare_col_to_id_, low_name, id);
    columns_.push_back(
        ColumnInfo{id, table_occ, std::move(qualifier), std::move(name), meta});
    return id;
  }

  std::vector<TableOccInfo> tables_;
  std::vector<ColumnInfo> columns_;
  std::unordered_map<std::string, TableOccId> alias_to_table_;
  std::unordered_map<std::string, ColumnId> occ_col_to_id_;
  std::unordered_map<std::string, ColumnId> qual_col_to_id_;
  std::unordered_map<std::string, ColumnId> bare_col_to_id_;
};

}  // namespace tinylamb::plan_ir

namespace std {
template <>
struct hash<tinylamb::plan_ir::ColumnId> {
  size_t operator()(tinylamb::plan_ir::ColumnId id) const noexcept {
    return static_cast<size_t>(tinylamb::SplitMix64Finalizer(id.value));
  }
};
template <>
struct hash<tinylamb::plan_ir::TableOccId> {
  size_t operator()(tinylamb::plan_ir::TableOccId id) const noexcept {
    return static_cast<size_t>(tinylamb::SplitMix64Finalizer(id.value));
  }
};
template <>
struct hash<tinylamb::plan_ir::RelBitSet> {
  size_t operator()(const tinylamb::plan_ir::RelBitSet& bs) const noexcept {
    return bs.Hash();
  }
};
}  // namespace std

#endif  // TINYLAMB_PLAN_IR_COLUMN_ID_HPP
