/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/split_join.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/platform/process.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

thread_local SplitJoinStats g_last_split_join_stats;

constexpr uint32_t kEmptySlot = std::numeric_limits<uint32_t>::max();
constexpr size_t kSplitJoinBatchSize = 4096;

inline uint64_t Mix64(uint64_t x) noexcept { return SplitMix64Finalizer(x); }

inline uint64_t HashPair64(int64_t a, int64_t b) noexcept {
  const uint64_t ha = SplitMix64(static_cast<uint64_t>(a));
  const uint64_t hb = Mix64(static_cast<uint64_t>(b) + 0x517cc1b727220a95ULL);
  return Mix64(HashCombine64(ha, hb));
}

struct RowRef {
  uint32_t chunk_idx{0};
  uint32_t row_idx{0};
};

// Flat CSR hash index: maps int64_t key -> contiguous slice of (other_key,
// row).
class IntKeyCsrIndex {
 public:
  struct Entry {
    int64_t other_key{0};
    uint32_t row_id{0};
  };
  struct Range {
    const Entry* data{nullptr};
    uint32_t size{0};
  };

  void Build(const ColumnarTable& tbl, slot_t key_col, slot_t other_col) {
    // Pass 1: count distinct keys and per-key degree.
    const size_t est_cap =
        std::max<size_t>(64, NextPow2((tbl.total_rows * 2) + 16));
    keys_.assign(est_cap, 0);
    offsets_.assign(est_cap, kEmptySlot);
    counts_.assign(est_cap, 0);
    mask_ = est_cap - 1;

    std::vector<uint32_t> occupied_slots;
    occupied_slots.reserve(std::min<size_t>(tbl.total_rows, est_cap));
    size_t total_valid = 0;

    for (const ColumnarChunk& ch : tbl.chunks) {
      if (ch.rows == 0) {
        continue;
      }
      const ColumnarColumn& kc = ch.columns[key_col];
      const ColumnarColumn& oc = ch.columns[other_col];
      for (uint32_t r = 0; r < ch.rows; ++r) {
        if (kc.IsNull(r) || oc.IsNull(r)) {
          continue;
        }
        const int64_t k = kc.IntAt(r);
        const uint32_t slot = FindOrInsertSlot(k, &occupied_slots);
        ++counts_[slot];
        ++total_valid;
      }
    }

    // Prefix sum into offsets_ and allocate contiguous entries_.
    entries_.resize(total_valid);
    uint32_t cursor = 0;
    for (uint32_t slot : occupied_slots) {
      offsets_[slot] = cursor;
      cursor += counts_[slot];
    }

    // Pass 2: scatter entries into contiguous slices.
    std::vector<uint32_t> write_pos(occupied_slots.size(), 0);
    std::vector<uint32_t> cursors = offsets_;
    uint32_t global_row = 0;
    for (const ColumnarChunk& ch : tbl.chunks) {
      const ColumnarColumn& kc = ch.columns[key_col];
      const ColumnarColumn& oc = ch.columns[other_col];
      for (uint32_t r = 0; r < ch.rows; ++r, ++global_row) {
        if (kc.IsNull(r) || oc.IsNull(r)) {
          continue;
        }
        const int64_t k = kc.IntAt(r);
        const uint32_t slot = FindSlot(k);
        const uint32_t pos = cursors[slot]++;
        entries_[pos] = Entry{.other_key = oc.IntAt(r), .row_id = global_row};
      }
    }
  }

  [[nodiscard]] Range Find(int64_t key) const noexcept {
    if (mask_ == 0) {
      return {};
    }
    auto slot =
        static_cast<uint32_t>(Mix64(static_cast<uint64_t>(key)) & mask_);
    while (offsets_[slot] != kEmptySlot) {
      if (keys_[slot] == key) {
        return Range{.data = entries_.data() + offsets_[slot],
                     .size = counts_[slot]};
      }
      slot = static_cast<uint32_t>((slot + 1U) & mask_);
    }
    return {};
  }

 private:
  static size_t NextPow2(size_t v) noexcept {
    size_t p = 64;
    while (p < v) {
      p <<= 1U;
    }
    return p;
  }

  uint32_t FindOrInsertSlot(int64_t key, std::vector<uint32_t>* occupied) {
    auto slot =
        static_cast<uint32_t>(Mix64(static_cast<uint64_t>(key)) & mask_);
    while (offsets_[slot] != kEmptySlot) {
      if (keys_[slot] == key) {
        return slot;
      }
      slot = static_cast<uint32_t>((slot + 1U) & mask_);
    }
    keys_[slot] = key;
    offsets_[slot] = 0;  // mark occupied
    occupied->push_back(slot);
    return slot;
  }

  [[nodiscard]] uint32_t FindSlot(int64_t key) const noexcept {
    auto slot =
        static_cast<uint32_t>(Mix64(static_cast<uint64_t>(key)) & mask_);
    while (offsets_[slot] != kEmptySlot) {
      if (keys_[slot] == key) {
        return slot;
      }
      slot = static_cast<uint32_t>((slot + 1U) & mask_);
    }
    return kEmptySlot;
  }

  size_t mask_{0};
  std::vector<int64_t> keys_;
  std::vector<uint32_t> offsets_;
  std::vector<uint32_t> counts_;
  std::vector<Entry> entries_;
};

// Flat CSR hash index: maps (int64_t k0, int64_t k1) -> contiguous row_id
// slice.
class PairKeyCsrIndex {
 public:
  struct Range {
    const uint32_t* data{nullptr};
    uint32_t size{0};
  };

  void Build(const ColumnarTable& tbl, slot_t col0, slot_t col1) {
    const size_t est_cap =
        std::max<size_t>(64, NextPow2((tbl.total_rows * 2) + 16));
    k0_.assign(est_cap, 0);
    k1_.assign(est_cap, 0);
    offsets_.assign(est_cap, kEmptySlot);
    counts_.assign(est_cap, 0);
    mask_ = est_cap - 1;

    std::vector<uint32_t> occupied_slots;
    occupied_slots.reserve(std::min<size_t>(tbl.total_rows, est_cap));
    size_t total_valid = 0;

    for (const ColumnarChunk& ch : tbl.chunks) {
      if (ch.rows == 0) {
        continue;
      }
      const ColumnarColumn& c0 = ch.columns[col0];
      const ColumnarColumn& c1 = ch.columns[col1];
      for (uint32_t r = 0; r < ch.rows; ++r) {
        if (c0.IsNull(r) || c1.IsNull(r)) {
          continue;
        }
        const uint32_t slot =
            FindOrInsertSlot(c0.IntAt(r), c1.IntAt(r), &occupied_slots);
        ++counts_[slot];
        ++total_valid;
      }
    }

    row_ids_.resize(total_valid);
    uint32_t cursor = 0;
    for (uint32_t slot : occupied_slots) {
      offsets_[slot] = cursor;
      cursor += counts_[slot];
    }

    std::vector<uint32_t> cursors = offsets_;
    uint32_t global_row = 0;
    for (const ColumnarChunk& ch : tbl.chunks) {
      const ColumnarColumn& c0 = ch.columns[col0];
      const ColumnarColumn& c1 = ch.columns[col1];
      for (uint32_t r = 0; r < ch.rows; ++r, ++global_row) {
        if (c0.IsNull(r) || c1.IsNull(r)) {
          continue;
        }
        const uint32_t slot = FindSlot(c0.IntAt(r), c1.IntAt(r));
        row_ids_[cursors[slot]++] = global_row;
      }
    }
  }

  [[nodiscard]] Range Find(int64_t a, int64_t b) const noexcept {
    if (mask_ == 0) {
      return {};
    }
    auto slot = static_cast<uint32_t>(HashPair64(a, b) & mask_);
    while (offsets_[slot] != kEmptySlot) {
      if (k0_[slot] == a && k1_[slot] == b) {
        return Range{.data = row_ids_.data() + offsets_[slot],
                     .size = counts_[slot]};
      }
      slot = static_cast<uint32_t>((slot + 1U) & mask_);
    }
    return {};
  }

 private:
  static size_t NextPow2(size_t v) noexcept {
    size_t p = 64;
    while (p < v) {
      p <<= 1U;
    }
    return p;
  }

  uint32_t FindOrInsertSlot(int64_t a, int64_t b,
                            std::vector<uint32_t>* occupied) {
    auto slot = static_cast<uint32_t>(HashPair64(a, b) & mask_);
    while (offsets_[slot] != kEmptySlot) {
      if (k0_[slot] == a && k1_[slot] == b) {
        return slot;
      }
      slot = static_cast<uint32_t>((slot + 1U) & mask_);
    }
    k0_[slot] = a;
    k1_[slot] = b;
    offsets_[slot] = 0;
    occupied->push_back(slot);
    return slot;
  }

  [[nodiscard]] uint32_t FindSlot(int64_t a, int64_t b) const noexcept {
    auto slot = static_cast<uint32_t>(HashPair64(a, b) & mask_);
    while (offsets_[slot] != kEmptySlot) {
      if (k0_[slot] == a && k1_[slot] == b) {
        return slot;
      }
      slot = static_cast<uint32_t>((slot + 1U) & mask_);
    }
    return kEmptySlot;
  }

  size_t mask_{0};
  std::vector<int64_t> k0_;
  std::vector<int64_t> k1_;
  std::vector<uint32_t> offsets_;
  std::vector<uint32_t> counts_;
  std::vector<uint32_t> row_ids_;
};

// Lightweight flat CSR hash index: maps int64_t key -> contiguous row_id slice.
class SingleKeyCsrIndex {
 public:
  struct Range {
    const uint32_t* data{nullptr};
    uint32_t size{0};
  };

  void Build(const ColumnarTable& tbl, slot_t key_col) {
    const size_t est_cap =
        std::max<size_t>(64, NextPow2((tbl.total_rows * 2) + 16));
    keys_.assign(est_cap, 0);
    offsets_.assign(est_cap, kEmptySlot);
    counts_.assign(est_cap, 0);
    mask_ = est_cap - 1;

    std::vector<uint32_t> occupied_slots;
    occupied_slots.reserve(std::min<size_t>(tbl.total_rows, est_cap));
    size_t total_valid = 0;

    for (const ColumnarChunk& ch : tbl.chunks) {
      if (ch.rows == 0) {
        continue;
      }
      const ColumnarColumn& kc = ch.columns[key_col];
      for (uint32_t r = 0; r < ch.rows; ++r) {
        if (kc.IsNull(r)) {
          continue;
        }
        const uint32_t slot = FindOrInsertSlot(kc.IntAt(r), &occupied_slots);
        ++counts_[slot];
        ++total_valid;
      }
    }

    row_ids_.resize(total_valid);
    uint32_t cursor = 0;
    for (uint32_t slot : occupied_slots) {
      offsets_[slot] = cursor;
      cursor += counts_[slot];
    }

    std::vector<uint32_t> cursors = offsets_;
    uint32_t global_row = 0;
    for (const ColumnarChunk& ch : tbl.chunks) {
      const ColumnarColumn& kc = ch.columns[key_col];
      for (uint32_t r = 0; r < ch.rows; ++r, ++global_row) {
        if (kc.IsNull(r)) {
          continue;
        }
        const uint32_t slot = FindSlot(kc.IntAt(r));
        row_ids_[cursors[slot]++] = global_row;
      }
    }
  }

  [[nodiscard]] Range Find(int64_t key) const noexcept {
    if (mask_ == 0) {
      return {};
    }
    auto slot =
        static_cast<uint32_t>(Mix64(static_cast<uint64_t>(key)) & mask_);
    while (offsets_[slot] != kEmptySlot) {
      if (keys_[slot] == key) {
        return Range{.data = row_ids_.data() + offsets_[slot],
                     .size = counts_[slot]};
      }
      slot = static_cast<uint32_t>((slot + 1U) & mask_);
    }
    return {};
  }

 private:
  static size_t NextPow2(size_t v) noexcept {
    size_t p = 64;
    while (p < v) {
      p <<= 1U;
    }
    return p;
  }

  uint32_t FindOrInsertSlot(int64_t key, std::vector<uint32_t>* occupied) {
    auto slot =
        static_cast<uint32_t>(Mix64(static_cast<uint64_t>(key)) & mask_);
    while (offsets_[slot] != kEmptySlot) {
      if (keys_[slot] == key) {
        return slot;
      }
      slot = static_cast<uint32_t>((slot + 1U) & mask_);
    }
    keys_[slot] = key;
    offsets_[slot] = 0;
    occupied->push_back(slot);
    return slot;
  }

  [[nodiscard]] uint32_t FindSlot(int64_t key) const noexcept {
    auto slot =
        static_cast<uint32_t>(Mix64(static_cast<uint64_t>(key)) & mask_);
    while (offsets_[slot] != kEmptySlot) {
      if (keys_[slot] == key) {
        return slot;
      }
      slot = static_cast<uint32_t>((slot + 1U) & mask_);
    }
    return kEmptySlot;
  }

  size_t mask_{0};
  std::vector<int64_t> keys_;
  std::vector<uint32_t> offsets_;
  std::vector<uint32_t> counts_;
  std::vector<uint32_t> row_ids_;
};

bool IsSimpleColumnarTable(const ColumnarTable& tbl) {
  for (const ColumnarChunk& ch : tbl.chunks) {
    if (ch.rows == 0) {
      continue;
    }
    for (const ColumnarColumn& col : ch.columns) {
      if (!col.is_uniform) {
        return false;
      }
      if (col.type != ValueType::kInt64 && col.type != ValueType::kDate &&
          col.type != ValueType::kDouble && col.type != ValueType::kVarChar &&
          col.type != ValueType::kNull) {
        return false;
      }
    }
  }
  return true;
}

std::vector<RowRef> BuildRowRefTable(const ColumnarTable& tbl) {
  std::vector<RowRef> refs;
  refs.reserve(tbl.total_rows);
  for (uint32_t ci = 0; ci < tbl.chunks.size(); ++ci) {
    const auto nrows = static_cast<uint32_t>(tbl.chunks[ci].rows);
    for (uint32_t ri = 0; ri < nrows; ++ri) {
      refs.push_back(RowRef{.chunk_idx = ci, .row_idx = ri});
    }
  }
  return refs;
}

void AppendMaterializedCols(const ColumnarTable& src_tbl,
                            const Schema& src_schema,
                            const std::vector<RowRef>& refs,
                            const std::vector<uint32_t>& row_ids,
                            size_t dst_col_offset, ColumnarChunk* dst_chunk) {
  const size_t ncols = src_schema.ColumnCount();
  const size_t nrows = row_ids.size();
  for (size_t c = 0; c < ncols; ++c) {
    ColumnarColumn& dst = dst_chunk->columns[dst_col_offset + c];
    ValueType vt = src_schema.GetColumn(c).Type();
    bool is_unsigned = false;
    bool is_interval = false;
    for (const ColumnarChunk& ch : src_tbl.chunks) {
      if (ch.rows > 0 && ch.columns[c].type != ValueType::kNull) {
        vt = ch.columns[c].type;
        is_unsigned = ch.columns[c].is_unsigned;
        is_interval = ch.columns[c].is_interval;
        break;
      }
    }
    dst.type = vt;
    dst.is_uniform = true;
    dst.is_unsigned = is_unsigned;
    dst.is_interval = is_interval;
    dst.encoding = ColumnarColumn::Encoding::kFlat;
    dst.has_null = false;

    ChunkStringArena* arena =
        (vt == ValueType::kVarChar) ? dst.EnsureLocalArena() : nullptr;
    if (vt == ValueType::kInt64 || vt == ValueType::kDate) {
      dst.ints.reserve(nrows);
    } else if (vt == ValueType::kDouble) {
      dst.doubles.reserve(nrows);
    } else if (vt == ValueType::kVarChar) {
      dst.strings.reserve(nrows);
    }

    for (size_t out_r = 0; out_r < nrows; ++out_r) {
      const RowRef ref = refs[row_ids[out_r]];
      const ColumnarColumn& src = src_tbl.chunks[ref.chunk_idx].columns[c];
      if (src.IsNull(ref.row_idx)) {
        dst.AppendNull(out_r);
        continue;
      }
      if (vt == ValueType::kInt64 || vt == ValueType::kDate) {
        dst.AppendInt(src.IntAt(ref.row_idx));
      } else if (vt == ValueType::kDouble) {
        dst.AppendDouble(src.DoubleAt(ref.row_idx));
      } else if (vt == ValueType::kVarChar) {
        dst.AppendString(arena->Store(src.StringAt(ref.row_idx)));
      } else {
        dst.AppendNull(out_r);
      }
    }
  }
}

struct ExtraEqCheck {
  // 0 = R, 1 = S, 2 = T
  uint8_t left_rel{0};
  slot_t left_col{0};
  uint8_t right_rel{0};
  slot_t right_col{0};
};

struct PairHash {
  size_t operator()(const std::pair<int64_t, int64_t>& p) const noexcept {
    return static_cast<size_t>(HashPair64(p.first, p.second));
  }
};

}  // namespace

bool IsSplitJoinEnabled() {
  return ::tinylamb::platform::EnvTruthy("TINYLAMB_ENABLE_SPLIT_JOIN") &&
         !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_SPLIT_JOIN");
}

bool IsPerSplitPlanEnabled() {
  return ::tinylamb::platform::EnvTruthy("TINYLAMB_ENABLE_PER_SPLIT_PLAN") &&
         !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PER_SPLIT_PLAN");
}

bool HasCyclicTriangleInStatement(const SelectStatement& statement) {
  const auto& sources = statement.Sources();
  if (sources.size() < 3) {
    return false;
  }
  std::unordered_map<std::string, size_t> alias_to_idx;
  alias_to_idx.reserve(sources.size() * 2);
  for (size_t i = 0; i < sources.size(); ++i) {
    const SelectSource& src = sources[i];
    if ((src.join_type != JoinType::kInner &&
         src.join_type != JoinType::kCross) ||
        src.from_nested_join || src.unnest || !src.using_columns.empty() ||
        src.sample.has_value()) {
      return false;
    }
    const std::string key = src.alias.empty() ? src.table : src.alias;
    if (!key.empty()) {
      alias_to_idx.emplace(key, i);
    }
  }

  std::vector<std::vector<uint8_t>> adj(
      sources.size(), std::vector<uint8_t>(sources.size(), 0));
  auto collect_expr = [&](auto&& self, const Expression& expr) -> void {
    if (!expr) {
      return;
    }
    if (expr->Type() == TypeTag::kBinaryExp) {
      const auto& be = expr->AsBinaryExpression();
      if (be.Op() == BinaryOperation::kAnd) {
        self(self, be.Left());
        self(self, be.Right());
        return;
      }
      if (be.Op() == BinaryOperation::kEquals && be.Left() && be.Right() &&
          be.Left()->Type() == TypeTag::kColumnValue &&
          be.Right()->Type() == TypeTag::kColumnValue) {
        const auto& lc = be.Left()->AsColumnValue().GetColumnName();
        const auto& rc = be.Right()->AsColumnValue().GetColumnName();
        if (!lc.schema.empty() && !rc.schema.empty()) {
          auto lit = alias_to_idx.find(lc.schema);
          auto rit = alias_to_idx.find(rc.schema);
          if (lit != alias_to_idx.end() && rit != alias_to_idx.end() &&
              lit->second != rit->second) {
            adj[lit->second][rit->second] = 1;
            adj[rit->second][lit->second] = 1;
          }
        }
      }
    }
  };
  collect_expr(collect_expr, statement.WhereClause());
  for (const SelectSource& src : sources) {
    if (src.join_condition) {
      collect_expr(collect_expr, src.join_condition);
    }
  }
  const size_t n = sources.size();
  for (size_t i = 0; i < n; ++i) {
    for (size_t j = i + 1; j < n; ++j) {
      if (adj[i][j] == 0) {
        continue;
      }
      for (size_t k = j + 1; k < n; ++k) {
        if (adj[j][k] != 0 && adj[i][k] != 0) {
          return true;
        }
      }
    }
  }
  return false;
}

bool HasThreeWayChainInStatement(const SelectStatement& statement) {
  const auto& sources = statement.Sources();
  if (sources.size() != 3) {
    return false;
  }
  std::unordered_map<std::string, size_t> alias_to_idx;
  alias_to_idx.reserve(6);
  for (size_t i = 0; i < 3; ++i) {
    const SelectSource& src = sources[i];
    if ((src.join_type != JoinType::kInner &&
         src.join_type != JoinType::kCross) ||
        src.from_nested_join || src.unnest || src.is_lateral ||
        !src.using_columns.empty() || src.sample.has_value() ||
        src.query != nullptr) {
      return false;
    }
    const std::string key = src.alias.empty() ? src.table : src.alias;
    if (key.empty()) {
      return false;
    }
    alias_to_idx.emplace(key, i);
  }
  std::array<std::array<uint8_t, 3>, 3> adj{};
  auto collect_expr = [&](auto&& self, const Expression& expr) -> void {
    if (!expr) {
      return;
    }
    if (expr->Type() == TypeTag::kBinaryExp) {
      const auto& be = expr->AsBinaryExpression();
      if (be.Op() == BinaryOperation::kAnd) {
        self(self, be.Left());
        self(self, be.Right());
        return;
      }
      if (be.Op() == BinaryOperation::kEquals && be.Left() && be.Right() &&
          be.Left()->Type() == TypeTag::kColumnValue &&
          be.Right()->Type() == TypeTag::kColumnValue) {
        const auto& lc = be.Left()->AsColumnValue().GetColumnName();
        const auto& rc = be.Right()->AsColumnValue().GetColumnName();
        if (!lc.schema.empty() && !rc.schema.empty()) {
          auto lit = alias_to_idx.find(lc.schema);
          auto rit = alias_to_idx.find(rc.schema);
          if (lit != alias_to_idx.end() && rit != alias_to_idx.end() &&
              lit->second != rit->second) {
            adj[lit->second][rit->second] = 1;
            adj[rit->second][lit->second] = 1;
          }
        }
      }
    }
  };
  collect_expr(collect_expr, statement.WhereClause());
  for (const SelectSource& src : sources) {
    if (src.join_condition) {
      collect_expr(collect_expr, src.join_condition);
    }
  }
  const int edges = static_cast<int>(adj[0][1]) + static_cast<int>(adj[1][2]) +
                    static_cast<int>(adj[0][2]);
  return edges == 2;
}

const SplitJoinStats& LastSplitJoinStats() { return g_last_split_join_stats; }

void ResetLastSplitJoinStats() { g_last_split_join_stats = SplitJoinStats{}; }

StatusOr<std::optional<Relation>> TryCyclicSplitJoin(
    TransactionContext& context, std::vector<Relation>& relations,
    std::vector<uint8_t>& absorbed, std::vector<PredicateInfo>& predicates,
    std::vector<Expression>& join_residual, bool all_inner_equi_sources,
    size_t non_absorbed_count, SplitJoinStats* stats,
    const SplitJoinOptions& options) {
  if (!IsSplitJoinEnabled() || !all_inner_equi_sources ||
      non_absorbed_count < 3) {
    return std::optional<Relation>{std::nullopt};
  }

  // Extract binary int64/date column-equality edges between active, non-spilled
  // relations.
  struct EdgeCol {
    slot_t col_u{0};
    slot_t col_v{0};
    size_t pred_idx{0};
  };
  std::map<std::pair<size_t, size_t>, std::vector<EdgeCol>> edge_map;
  for (size_t pi = 0; pi < predicates.size(); ++pi) {
    const PredicateInfo& p = predicates[pi];
    if (!p.resolved || p.contains_query || p.sources.size() != 2 ||
        !IsColumnEqualityPredicate(p.expression) ||
        p.expression->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
      continue;
    }
    auto it = p.sources.begin();
    const size_t sa = *it++;
    const size_t sb = *it;
    if (sa >= relations.size() || sb >= relations.size() || sa == sb ||
        absorbed[sa] != 0U || absorbed[sb] != 0U || relations[sa].HasSpill() ||
        relations[sb].HasSpill()) {
      continue;
    }
    const auto& be = p.expression->AsBinaryExpression();
    const ColumnName& ln = be.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rn = be.Right()->AsColumnValue().GetColumnName();
    auto la = LocalColumnOffset(relations[sa].schema, ln);
    auto rb = LocalColumnOffset(relations[sb].schema, rn);
    if (!la || !rb) {
      la = LocalColumnOffset(relations[sa].schema, rn);
      rb = LocalColumnOffset(relations[sb].schema, ln);
    }
    if (!la || !rb) {
      continue;
    }
    const Column& ca = relations[sa].schema.GetColumn(*la);
    const Column& cb = relations[sb].schema.GetColumn(*rb);
    if ((ca.Type() != ValueType::kInt64 && ca.Type() != ValueType::kDate) ||
        ca.Type() != cb.Type() || ca.IsUnsigned() != cb.IsUnsigned() ||
        ca.IsInterval() != cb.IsInterval()) {
      continue;
    }
    const size_t u = std::min(sa, sb);
    const size_t v = std::max(sa, sb);
    const auto cu = static_cast<slot_t>(sa < sb ? *la : *rb);
    const auto cv = static_cast<slot_t>(sa < sb ? *rb : *la);
    edge_map[{u, v}].push_back(
        EdgeCol{.col_u = cu, .col_v = cv, .pred_idx = pi});
  }

  // Collect active relation indices and search for a 3-clique (triangle)
  // (u, v, w) where edges (u,v), (v,w), (u,w) all exist.
  std::vector<size_t> active;
  for (size_t i = 0; i < relations.size(); ++i) {
    if (i < absorbed.size() && absorbed[i] == 0U && !relations[i].HasSpill()) {
      active.push_back(i);
    }
  }
  if (active.size() < 3) {
    return std::optional<Relation>{std::nullopt};
  }

  bool found_tri = false;
  size_t tri_u = 0;
  size_t tri_v = 0;
  size_t tri_w = 0;
  for (size_t i = 0; i < active.size() && !found_tri; ++i) {
    for (size_t j = i + 1; j < active.size() && !found_tri; ++j) {
      if (!edge_map.contains({active[i], active[j]})) {
        continue;
      }
      for (size_t k = j + 1; k < active.size(); ++k) {
        if (edge_map.contains({active[j], active[k]}) &&
            edge_map.contains({active[i], active[k]})) {
          tri_u = active[i];
          tri_v = active[j];
          tri_w = active[k];
          found_tri = true;
          break;
        }
      }
    }
  }
  if (!found_tri) {
    return std::optional<Relation>{std::nullopt};
  }

  // Choose orientation (R, S, T) with smallest relation as driver R.
  std::array<size_t, 3> order{tri_u, tri_v, tri_w};
  std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    return relations[a].TotalRows() < relations[b].TotalRows();
  });
  const size_t r_idx = order[0];
  const size_t s_idx = order[1];
  const size_t t_idx = order[2];

  auto get_edge_cols = [&](size_t a, size_t b) {
    const auto& vec = edge_map.at({std::min(a, b), std::max(a, b)});
    std::vector<EdgeCol> out;
    out.reserve(vec.size());
    for (const EdgeCol& e : vec) {
      if (a < b) {
        out.push_back(e);
      } else {
        out.push_back(EdgeCol{
            .col_u = e.col_v, .col_v = e.col_u, .pred_idx = e.pred_idx});
      }
    }
    return out;
  };

  const std::vector<EdgeCol> edges_rs = get_edge_cols(r_idx, s_idx);
  const std::vector<EdgeCol> edges_st = get_edge_cols(s_idx, t_idx);
  const std::vector<EdgeCol> edges_tr = get_edge_cols(t_idx, r_idx);

  // Primary triangle join keys:
  //   R.col_rb = S.col_sb  (attribute b)
  //   S.col_sc = T.col_tc  (attribute c)
  //   T.col_ta = R.col_ra  (attribute a)
  const slot_t col_rb = edges_rs[0].col_u;
  const slot_t col_sb = edges_rs[0].col_v;
  const slot_t col_sc = edges_st[0].col_u;
  const slot_t col_tc = edges_st[0].col_v;
  const slot_t col_ta = edges_tr[0].col_u;
  const slot_t col_ra = edges_tr[0].col_v;

  // Any extra equality predicates on the same 3 pairs are verified inline.
  std::vector<ExtraEqCheck> extra_checks;
  std::vector<size_t> consumed_preds;
  consumed_preds.push_back(edges_rs[0].pred_idx);
  consumed_preds.push_back(edges_st[0].pred_idx);
  consumed_preds.push_back(edges_tr[0].pred_idx);
  for (size_t i = 1; i < edges_rs.size(); ++i) {
    extra_checks.push_back(ExtraEqCheck{.left_rel = 0,
                                        .left_col = edges_rs[i].col_u,
                                        .right_rel = 1,
                                        .right_col = edges_rs[i].col_v});
    consumed_preds.push_back(edges_rs[i].pred_idx);
  }
  for (size_t i = 1; i < edges_st.size(); ++i) {
    extra_checks.push_back(ExtraEqCheck{.left_rel = 1,
                                        .left_col = edges_st[i].col_u,
                                        .right_rel = 2,
                                        .right_col = edges_st[i].col_v});
    consumed_preds.push_back(edges_st[i].pred_idx);
  }
  for (size_t i = 1; i < edges_tr.size(); ++i) {
    extra_checks.push_back(ExtraEqCheck{.left_rel = 2,
                                        .left_col = edges_tr[i].col_u,
                                        .right_rel = 0,
                                        .right_col = edges_tr[i].col_v});
    consumed_preds.push_back(edges_tr[i].pred_idx);
  }

  // Convert R, S, T to ColumnarTable (non-destructive if we bail out early).
  auto to_col = [](const Relation& rel)
      -> StatusOr<std::shared_ptr<const ColumnarTable>> {
    if (rel.HasColumnarOnly()) {
      return rel.columnar;
    }
    ASSIGN_OR_RETURN(
        std::shared_ptr<ColumnarTable>, built,
        BuildColumnarTableFromRows(rel.schema, rel.InMemoryRows()));
    return std::shared_ptr<const ColumnarTable>(std::move(built));
  };
  ASSIGN_OR_RETURN(std::shared_ptr<const ColumnarTable>, r_tbl,
                   to_col(relations[r_idx]));
  ASSIGN_OR_RETURN(std::shared_ptr<const ColumnarTable>, s_tbl,
                   to_col(relations[s_idx]));
  ASSIGN_OR_RETURN(std::shared_ptr<const ColumnarTable>, t_tbl,
                   to_col(relations[t_idx]));

  if (!IsSimpleColumnarTable(*r_tbl) || !IsSimpleColumnarTable(*s_tbl) ||
      !IsSimpleColumnarTable(*t_tbl)) {
    return std::optional<Relation>{std::nullopt};
  }

  // Build combined output schema: R + S + T.
  std::vector<Column> out_cols;
  out_cols.reserve(relations[r_idx].schema.ColumnCount() +
                   relations[s_idx].schema.ColumnCount() +
                   relations[t_idx].schema.ColumnCount());
  for (size_t c = 0; c < relations[r_idx].schema.ColumnCount(); ++c) {
    out_cols.push_back(relations[r_idx].schema.GetColumn(c));
  }
  for (size_t c = 0; c < relations[s_idx].schema.ColumnCount(); ++c) {
    out_cols.push_back(relations[s_idx].schema.GetColumn(c));
  }
  for (size_t c = 0; c < relations[t_idx].schema.ColumnCount(); ++c) {
    out_cols.push_back(relations[t_idx].schema.GetColumn(c));
  }
  Schema combined_schema("", std::move(out_cols));

  SplitJoinStats local_stats;
  local_stats.triangles_executed = 1;
  const size_t max_rows =
      std::max({r_tbl->total_rows, s_tbl->total_rows, t_tbl->total_rows});
  const size_t delta =
      options.degree_threshold > 0
          ? options.degree_threshold
          : std::max<size_t>(16, static_cast<size_t>(std::ceil(std::sqrt(
                                     static_cast<double>(max_rows)))));
  local_stats.degree_threshold_used = delta;

  auto out_tbl = std::make_shared<ColumnarTable>();

  if (r_tbl->total_rows > 0 && s_tbl->total_rows > 0 && t_tbl->total_rows > 0) {
    auto next_pow2 = [](size_t v) noexcept {
      size_t p = 64;
      while (p < v && p < (std::numeric_limits<size_t>::max() >> 1U)) {
        p <<= 1U;
      }
      return p;
    };
    const size_t s_cap = next_pow2((s_tbl->total_rows * 2) + 16);
    const size_t t_cap = next_pow2((t_tbl->total_rows * 2) + 16);
    const size_t est_index_bytes =
        (s_cap * 48) + (s_tbl->total_rows * 32) + (t_cap * 48) +
        (t_tbl->total_rows * 32) +
        ((r_tbl->total_rows + s_tbl->total_rows + t_tbl->total_rows) *
         sizeof(RowRef)) +
        (r_tbl->total_rows * 32);
    QueryMemoryCharge split_charge;
    if (!split_charge.TryAdd(est_index_bytes)) {
      return std::optional<Relation>{std::nullopt};
    }

    // Build flat CSR indexes on S and T.
    IntKeyCsrIndex s_by_b;
    PairKeyCsrIndex s_by_bc;
    s_by_b.Build(*s_tbl, col_sb, col_sc);
    s_by_bc.Build(*s_tbl, col_sb, col_sc);

    IntKeyCsrIndex t_by_a;
    PairKeyCsrIndex t_by_ac;
    t_by_a.Build(*t_tbl, col_ta, col_tc);
    t_by_ac.Build(*t_tbl, col_ta, col_tc);

    const std::vector<RowRef> r_refs = BuildRowRefTable(*r_tbl);
    const std::vector<RowRef> s_refs = BuildRowRefTable(*s_tbl);
    const std::vector<RowRef> t_refs = BuildRowRefTable(*t_tbl);

    const size_t r_ncols = relations[r_idx].schema.ColumnCount();
    const size_t s_ncols = relations[s_idx].schema.ColumnCount();
    const size_t total_ncols = combined_schema.ColumnCount();
    const size_t out_row_bytes = std::max<size_t>(16, total_ncols * 16);
    QueryMemoryCharge output_charge;
    bool budget_exceeded = false;

    std::vector<uint32_t> batch_r;
    std::vector<uint32_t> batch_s;
    std::vector<uint32_t> batch_t;
    batch_r.reserve(kSplitJoinBatchSize);
    batch_s.reserve(kSplitJoinBatchSize);
    batch_t.reserve(kSplitJoinBatchSize);

    auto flush_batch = [&]() {
      if (budget_exceeded || batch_r.empty()) {
        batch_r.clear();
        batch_s.clear();
        batch_t.clear();
        return;
      }
      if (!output_charge.TryAdd(batch_r.size() * out_row_bytes)) {
        budget_exceeded = true;
        batch_r.clear();
        batch_s.clear();
        batch_t.clear();
        return;
      }
      ColumnarChunk ch;
      ch.rows = batch_r.size();
      ch.columns.resize(total_ncols);
      AppendMaterializedCols(*r_tbl, relations[r_idx].schema, r_refs, batch_r,
                             0, &ch);
      AppendMaterializedCols(*s_tbl, relations[s_idx].schema, s_refs, batch_s,
                             r_ncols, &ch);
      AppendMaterializedCols(*t_tbl, relations[t_idx].schema, t_refs, batch_t,
                             r_ncols + s_ncols, &ch);
      if (!out_tbl->TryAppendChunk(std::move(ch))) {
        budget_exceeded = true;
        batch_r.clear();
        batch_s.clear();
        batch_t.clear();
        return;
      }
      local_stats.output_rows += batch_r.size();
      batch_r.clear();
      batch_s.clear();
      batch_t.clear();
    };

    auto passes_extra = [&](uint32_t rr, uint32_t sr, uint32_t tr) -> bool {
      if (extra_checks.empty()) {
        return true;
      }
      auto read_int = [&](uint8_t which, slot_t col, int64_t* out) -> bool {
        const ColumnarTable* tbl =
            which == 0 ? r_tbl.get() : (which == 1 ? s_tbl.get() : t_tbl.get());
        const RowRef ref =
            which == 0 ? r_refs[rr] : (which == 1 ? s_refs[sr] : t_refs[tr]);
        const ColumnarColumn& c = tbl->chunks[ref.chunk_idx].columns[col];
        if (c.IsNull(ref.row_idx)) {
          return false;
        }
        *out = c.IntAt(ref.row_idx);
        return true;
      };
      for (const ExtraEqCheck& chk : extra_checks) {
        int64_t lv = 0;
        int64_t rv = 0;
        if (!read_int(chk.left_rel, chk.left_col, &lv) ||
            !read_int(chk.right_rel, chk.right_col, &rv) || lv != rv) {
          return false;
        }
      }
      return true;
    };

    auto emit_triple = [&](uint32_t rr, uint32_t sr, uint32_t tr) {
      if (budget_exceeded || !passes_extra(rr, sr, tr)) {
        return;
      }
      batch_r.push_back(rr);
      batch_s.push_back(sr);
      batch_t.push_back(tr);
      if (batch_r.size() >= kSplitJoinBatchSize) {
        flush_batch();
      }
    };

    if (IsPerSplitPlanEnabled()) {
      // VLDB'26 Per-Split Query Plans: partition R into disjoint degree-based
      // splits first, then execute a specialized branch-free physical plan per
      // split (Light-S plan, Light-T plan, and Grouped Heavy-Heavy plan).
      struct LightSplitEntry {
        uint32_t r_row{0};
        int64_t probe_key{0};
        IntKeyCsrIndex::Range scan_range;
      };
      struct HeavySplitEntry {
        int64_t a{0};
        int64_t b{0};
        uint32_t r_row{0};
        IntKeyCsrIndex::Range s_range;
        IntKeyCsrIndex::Range t_range;
      };

      std::vector<LightSplitEntry> split_light_s;
      std::vector<LightSplitEntry> split_light_t;
      std::vector<HeavySplitEntry> split_heavy;
      split_light_s.reserve(r_tbl->total_rows);

      uint32_t global_r = 0;
      for (const ColumnarChunk& rch : r_tbl->chunks) {
        const ColumnarColumn& col_a = rch.columns[col_ra];
        const ColumnarColumn& col_b = rch.columns[col_rb];
        for (uint32_t r = 0; r < rch.rows; ++r, ++global_r) {
          if (col_a.IsNull(r) || col_b.IsNull(r)) {
            continue;
          }
          const int64_t a = col_a.IntAt(r);
          const int64_t b = col_b.IntAt(r);
          const IntKeyCsrIndex::Range s_range = s_by_b.Find(b);
          if (s_range.size == 0) {
            continue;
          }
          const IntKeyCsrIndex::Range t_range = t_by_a.Find(a);
          if (t_range.size == 0) {
            continue;
          }
          if (s_range.size <= delta && s_range.size <= t_range.size) {
            split_light_s.push_back(LightSplitEntry{
                .r_row = global_r, .probe_key = a, .scan_range = s_range});
          } else if (t_range.size <= delta && t_range.size < s_range.size) {
            split_light_t.push_back(LightSplitEntry{
                .r_row = global_r, .probe_key = b, .scan_range = t_range});
          } else {
            split_heavy.push_back(HeavySplitEntry{.a = a,
                                                  .b = b,
                                                  .r_row = global_r,
                                                  .s_range = s_range,
                                                  .t_range = t_range});
          }
        }
      }

      // Split Plan 1: Light-S — iterate S[b], probe T[(a, c)] (branch-free).
      if (!split_light_s.empty()) {
        ++local_stats.per_split_plans_executed;
        local_stats.light_s_probes += split_light_s.size();
        for (const LightSplitEntry& e : split_light_s) {
          for (uint32_t si = 0; si < e.scan_range.size; ++si) {
            const IntKeyCsrIndex::Entry& se = e.scan_range.data[si];
            const PairKeyCsrIndex::Range t_hits =
                t_by_ac.Find(e.probe_key, se.other_key);
            for (uint32_t ti = 0; ti < t_hits.size; ++ti) {
              emit_triple(e.r_row, se.row_id, t_hits.data[ti]);
            }
          }
        }
      }

      // Split Plan 2: Light-T — iterate T[a], probe S[(b, c)] (branch-free).
      if (!split_light_t.empty()) {
        ++local_stats.per_split_plans_executed;
        local_stats.light_t_probes += split_light_t.size();
        for (const LightSplitEntry& e : split_light_t) {
          for (uint32_t ti = 0; ti < e.scan_range.size; ++ti) {
            const IntKeyCsrIndex::Entry& te = e.scan_range.data[ti];
            const PairKeyCsrIndex::Range s_hits =
                s_by_bc.Find(e.probe_key, te.other_key);
            for (uint32_t si = 0; si < s_hits.size; ++si) {
              emit_triple(e.r_row, s_hits.data[si], te.row_id);
            }
          }
        }
      }

      // Split Plan 3: Heavy-Heavy — group by (a, b) via sort so each distinct
      // heavy hub intersects S[b] and T[a] once with zero hash-map overhead.
      if (!split_heavy.empty()) {
        ++local_stats.per_split_plans_executed;
        local_stats.heavy_heavy_probes += split_heavy.size();
        std::sort(split_heavy.begin(), split_heavy.end(),
                  [](const HeavySplitEntry& lhs, const HeavySplitEntry& rhs) {
                    if (lhs.a != rhs.a) {
                      return lhs.a < rhs.a;
                    }
                    return lhs.b < rhs.b;
                  });
        std::vector<std::pair<uint32_t, uint32_t>> matched_pairs;
        size_t i = 0;
        while (i < split_heavy.size()) {
          const int64_t a = split_heavy[i].a;
          const int64_t b = split_heavy[i].b;
          const IntKeyCsrIndex::Range s_range = split_heavy[i].s_range;
          const IntKeyCsrIndex::Range t_range = split_heavy[i].t_range;
          size_t j = i + 1;
          while (j < split_heavy.size() && split_heavy[j].a == a &&
                 split_heavy[j].b == b) {
            ++j;
          }
          const size_t group_count = j - i;
          if (group_count > 1) {
            local_stats.heavy_cache_hits += (group_count - 1);
          }
          matched_pairs.clear();
          if (s_range.size <= t_range.size) {
            for (uint32_t si = 0; si < s_range.size; ++si) {
              const IntKeyCsrIndex::Entry& se = s_range.data[si];
              const PairKeyCsrIndex::Range t_hits =
                  t_by_ac.Find(a, se.other_key);
              for (uint32_t ti = 0; ti < t_hits.size; ++ti) {
                matched_pairs.emplace_back(se.row_id, t_hits.data[ti]);
              }
            }
          } else {
            for (uint32_t ti = 0; ti < t_range.size; ++ti) {
              const IntKeyCsrIndex::Entry& te = t_range.data[ti];
              const PairKeyCsrIndex::Range s_hits =
                  s_by_bc.Find(b, te.other_key);
              for (uint32_t si = 0; si < s_hits.size; ++si) {
                matched_pairs.emplace_back(s_hits.data[si], te.row_id);
              }
            }
          }
          for (size_t g = i; g < j; ++g) {
            const uint32_t rr = split_heavy[g].r_row;
            for (const auto& [sr, tr] : matched_pairs) {
              emit_triple(rr, sr, tr);
            }
          }
          i = j;
        }
      }
    } else {
      // Legacy monolithic per-row branching loop with hash-map memoization.
      std::unordered_map<std::pair<int64_t, int64_t>,
                         std::vector<std::pair<uint32_t, uint32_t>>, PairHash>
          heavy_pair_cache;
      constexpr size_t kMaxHeavyCachePairs = 16384;

      uint32_t global_r = 0;
      for (const ColumnarChunk& rch : r_tbl->chunks) {
        const ColumnarColumn& col_a = rch.columns[col_ra];
        const ColumnarColumn& col_b = rch.columns[col_rb];
        for (uint32_t r = 0; r < rch.rows; ++r, ++global_r) {
          if (col_a.IsNull(r) || col_b.IsNull(r)) {
            continue;
          }
          const int64_t a = col_a.IntAt(r);
          const int64_t b = col_b.IntAt(r);
          const IntKeyCsrIndex::Range s_range = s_by_b.Find(b);
          if (s_range.size == 0) {
            continue;
          }
          const IntKeyCsrIndex::Range t_range = t_by_a.Find(a);
          if (t_range.size == 0) {
            continue;
          }

          if (s_range.size <= delta && s_range.size <= t_range.size) {
            ++local_stats.light_s_probes;
            for (uint32_t si = 0; si < s_range.size; ++si) {
              const IntKeyCsrIndex::Entry& se = s_range.data[si];
              const PairKeyCsrIndex::Range t_hits =
                  t_by_ac.Find(a, se.other_key);
              for (uint32_t ti = 0; ti < t_hits.size; ++ti) {
                emit_triple(global_r, se.row_id, t_hits.data[ti]);
              }
            }
          } else if (t_range.size <= delta && t_range.size < s_range.size) {
            ++local_stats.light_t_probes;
            for (uint32_t ti = 0; ti < t_range.size; ++ti) {
              const IntKeyCsrIndex::Entry& te = t_range.data[ti];
              const PairKeyCsrIndex::Range s_hits =
                  s_by_bc.Find(b, te.other_key);
              for (uint32_t si = 0; si < s_hits.size; ++si) {
                emit_triple(global_r, s_hits.data[si], te.row_id);
              }
            }
          } else {
            ++local_stats.heavy_heavy_probes;
            const auto cache_key = std::pair{a, b};
            auto cit = heavy_pair_cache.find(cache_key);
            if (cit != heavy_pair_cache.end()) {
              ++local_stats.heavy_cache_hits;
              for (const auto& [sr, tr] : cit->second) {
                emit_triple(global_r, sr, tr);
              }
            } else {
              const bool cache_this =
                  heavy_pair_cache.size() < kMaxHeavyCachePairs;
              std::vector<std::pair<uint32_t, uint32_t>> matched_pairs;
              if (s_range.size <= t_range.size) {
                for (uint32_t si = 0; si < s_range.size; ++si) {
                  const IntKeyCsrIndex::Entry& se = s_range.data[si];
                  const PairKeyCsrIndex::Range t_hits =
                      t_by_ac.Find(a, se.other_key);
                  for (uint32_t ti = 0; ti < t_hits.size; ++ti) {
                    if (cache_this) {
                      matched_pairs.emplace_back(se.row_id, t_hits.data[ti]);
                    }
                    emit_triple(global_r, se.row_id, t_hits.data[ti]);
                  }
                }
              } else {
                for (uint32_t ti = 0; ti < t_range.size; ++ti) {
                  const IntKeyCsrIndex::Entry& te = t_range.data[ti];
                  const PairKeyCsrIndex::Range s_hits =
                      s_by_bc.Find(b, te.other_key);
                  for (uint32_t si = 0; si < s_hits.size; ++si) {
                    if (cache_this) {
                      matched_pairs.emplace_back(s_hits.data[si], te.row_id);
                    }
                    emit_triple(global_r, s_hits.data[si], te.row_id);
                  }
                }
              }
              if (cache_this) {
                heavy_pair_cache.emplace(cache_key, std::move(matched_pairs));
              }
            }
          }
        }
      }
    }
    flush_batch();
    if (budget_exceeded) {
      return std::optional<Relation>{std::nullopt};
    }
  }

  g_last_split_join_stats = local_stats;
  if (stats != nullptr) {
    *stats = local_stats;
  }

  // Remove consumed equality predicates from join_residual, and ensure any
  // remaining multi-source predicates wholly within {r_idx, s_idx, t_idx}
  // (such as non-equality residuals like `r.v + s.v > 20`) are queued in
  // join_residual so build_input.cpp evaluates them via FilterRelation.
  std::unordered_set<size_t> consumed_set(consumed_preds.begin(),
                                          consumed_preds.end());
  for (size_t pidx : consumed_preds) {
    const Expression& expr = predicates[pidx].expression;
    std::erase(join_residual, expr);
  }
  for (size_t pi = 0; pi < predicates.size(); ++pi) {
    if (consumed_set.contains(pi)) {
      continue;
    }
    const PredicateInfo& p = predicates[pi];
    if (!p.resolved || p.sources.size() < 2) {
      continue;
    }
    const bool in_tri = std::ranges::all_of(p.sources, [&](size_t s) {
      return s == r_idx || s == s_idx || s == t_idx;
    });
    if (in_tri &&
        std::ranges::find(join_residual, p.expression) == join_residual.end()) {
      join_residual.push_back(p.expression);
    }
  }

  Relation joined(context.execution_runtime());
  joined.schema = std::move(combined_schema);
  joined.SetColumnarTable(std::move(out_tbl), false);

  if (non_absorbed_count == 3) {
    return std::optional<Relation>{std::move(joined)};
  }

  // Fold the triangle into relations[r_idx], mark s_idx & t_idx absorbed,
  // and remap predicates referencing s_idx or t_idx to r_idx.
  relations[r_idx] = std::move(joined);
  absorbed[s_idx] = 1;
  absorbed[t_idx] = 1;
  for (PredicateInfo& p : predicates) {
    if (!p.resolved) {
      continue;
    }
    const bool had_s = p.sources.erase(s_idx) > 0;
    const bool had_t = p.sources.erase(t_idx) > 0;
    if (had_s || had_t) {
      p.sources.insert(r_idx);
    }
  }
  return std::optional<Relation>{std::nullopt};
}

StatusOr<std::optional<Relation>> TryPerSplitChainJoin(
    TransactionContext& context, std::vector<Relation>& relations,
    std::vector<uint8_t>& absorbed, std::vector<PredicateInfo>& predicates,
    std::vector<Expression>& join_residual, bool all_inner_equi_sources,
    size_t non_absorbed_count, SplitJoinStats* stats) {
  if (!IsSplitJoinEnabled() || !IsPerSplitPlanEnabled() ||
      !all_inner_equi_sources || non_absorbed_count != 3) {
    return std::optional<Relation>{std::nullopt};
  }

  std::vector<size_t> active;
  active.reserve(3);
  for (size_t i = 0; i < relations.size(); ++i) {
    if (i < absorbed.size() && absorbed[i] == 0U && !relations[i].HasSpill()) {
      active.push_back(i);
    }
  }
  if (active.size() != 3) {
    return std::optional<Relation>{std::nullopt};
  }

  const size_t max_in_rows = std::max({relations[active[0]].TotalRows(),
                                       relations[active[1]].TotalRows(),
                                       relations[active[2]].TotalRows()});
  if (max_in_rows < 32) {
    return std::optional<Relation>{std::nullopt};
  }

  struct EdgeCol {
    slot_t col_u{0};
    slot_t col_v{0};
    size_t pred_idx{0};
  };
  std::map<std::pair<size_t, size_t>, std::vector<EdgeCol>> edge_map;
  for (size_t pi = 0; pi < predicates.size(); ++pi) {
    const PredicateInfo& p = predicates[pi];
    if (!p.resolved || p.contains_query || p.sources.size() != 2 ||
        !IsColumnEqualityPredicate(p.expression) ||
        p.expression->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
      continue;
    }
    auto it = p.sources.begin();
    const size_t sa = *it++;
    const size_t sb = *it;
    if (sa >= relations.size() || sb >= relations.size() || sa == sb ||
        absorbed[sa] != 0U || absorbed[sb] != 0U || relations[sa].HasSpill() ||
        relations[sb].HasSpill()) {
      continue;
    }
    const auto& be = p.expression->AsBinaryExpression();
    const ColumnName& ln = be.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rn = be.Right()->AsColumnValue().GetColumnName();
    auto la = LocalColumnOffset(relations[sa].schema, ln);
    auto rb = LocalColumnOffset(relations[sb].schema, rn);
    if (!la || !rb) {
      la = LocalColumnOffset(relations[sa].schema, rn);
      rb = LocalColumnOffset(relations[sb].schema, ln);
    }
    if (!la || !rb) {
      continue;
    }
    const Column& ca = relations[sa].schema.GetColumn(*la);
    const Column& cb = relations[sb].schema.GetColumn(*rb);
    if ((ca.Type() != ValueType::kInt64 && ca.Type() != ValueType::kDate) ||
        ca.Type() != cb.Type() || ca.IsUnsigned() != cb.IsUnsigned() ||
        ca.IsInterval() != cb.IsInterval()) {
      continue;
    }
    const size_t u = std::min(sa, sb);
    const size_t v = std::max(sa, sb);
    const auto cu = static_cast<slot_t>(sa < sb ? *la : *rb);
    const auto cv = static_cast<slot_t>(sa < sb ? *rb : *la);
    edge_map[{u, v}].push_back(
        EdgeCol{.col_u = cu, .col_v = cv, .pred_idx = pi});
  }

  // Identify a 2-edge chain R - S - T (bridge S connected to both R and T,
  // no direct edge between R and T).
  const size_t u0 = active[0];
  const size_t u1 = active[1];
  const size_t u2 = active[2];
  const bool e01 = edge_map.contains({std::min(u0, u1), std::max(u0, u1)});
  const bool e12 = edge_map.contains({std::min(u1, u2), std::max(u1, u2)});
  const bool e02 = edge_map.contains({std::min(u0, u2), std::max(u0, u2)});
  const int edge_count =
      static_cast<int>(e01) + static_cast<int>(e12) + static_cast<int>(e02);
  if (edge_count != 2) {
    return std::optional<Relation>{std::nullopt};
  }

  size_t r_idx = 0;
  size_t s_idx = 0;
  size_t t_idx = 0;
  if (e01 && e12) {
    r_idx = u0;
    s_idx = u1;
    t_idx = u2;
  } else if (e01 && e02) {
    r_idx = u1;
    s_idx = u0;
    t_idx = u2;
  } else {
    r_idx = u0;
    s_idx = u2;
    t_idx = u1;
  }

  auto get_edge_cols = [&](size_t a, size_t b) {
    const auto& vec = edge_map.at({std::min(a, b), std::max(a, b)});
    std::vector<EdgeCol> out;
    out.reserve(vec.size());
    for (const EdgeCol& e : vec) {
      if (a < b) {
        out.push_back(e);
      } else {
        out.push_back(EdgeCol{
            .col_u = e.col_v, .col_v = e.col_u, .pred_idx = e.pred_idx});
      }
    }
    return out;
  };

  const std::vector<EdgeCol> edges_rs = get_edge_cols(r_idx, s_idx);
  const std::vector<EdgeCol> edges_st = get_edge_cols(s_idx, t_idx);
  const slot_t col_ra = edges_rs[0].col_u;
  const slot_t col_sa = edges_rs[0].col_v;
  const slot_t col_sb = edges_st[0].col_u;
  const slot_t col_tb = edges_st[0].col_v;

  std::vector<ExtraEqCheck> extra_checks;
  std::vector<size_t> consumed_preds;
  consumed_preds.push_back(edges_rs[0].pred_idx);
  consumed_preds.push_back(edges_st[0].pred_idx);
  for (size_t i = 1; i < edges_rs.size(); ++i) {
    extra_checks.push_back(ExtraEqCheck{.left_rel = 0,
                                        .left_col = edges_rs[i].col_u,
                                        .right_rel = 1,
                                        .right_col = edges_rs[i].col_v});
    consumed_preds.push_back(edges_rs[i].pred_idx);
  }
  for (size_t i = 1; i < edges_st.size(); ++i) {
    extra_checks.push_back(ExtraEqCheck{.left_rel = 1,
                                        .left_col = edges_st[i].col_u,
                                        .right_rel = 2,
                                        .right_col = edges_st[i].col_v});
    consumed_preds.push_back(edges_st[i].pred_idx);
  }

  auto to_col = [](const Relation& rel)
      -> StatusOr<std::shared_ptr<const ColumnarTable>> {
    if (rel.HasColumnarOnly()) {
      return rel.columnar;
    }
    ASSIGN_OR_RETURN(
        std::shared_ptr<ColumnarTable>, built,
        BuildColumnarTableFromRows(rel.schema, rel.InMemoryRows()));
    return std::shared_ptr<const ColumnarTable>(std::move(built));
  };
  ASSIGN_OR_RETURN(std::shared_ptr<const ColumnarTable>, r_tbl,
                   to_col(relations[r_idx]));
  ASSIGN_OR_RETURN(std::shared_ptr<const ColumnarTable>, s_tbl,
                   to_col(relations[s_idx]));
  ASSIGN_OR_RETURN(std::shared_ptr<const ColumnarTable>, t_tbl,
                   to_col(relations[t_idx]));

  if (!IsSimpleColumnarTable(*r_tbl) || !IsSimpleColumnarTable(*s_tbl) ||
      !IsSimpleColumnarTable(*t_tbl)) {
    return std::optional<Relation>{std::nullopt};
  }

  std::vector<Column> out_cols;
  out_cols.reserve(relations[r_idx].schema.ColumnCount() +
                   relations[s_idx].schema.ColumnCount() +
                   relations[t_idx].schema.ColumnCount());
  for (size_t c = 0; c < relations[r_idx].schema.ColumnCount(); ++c) {
    out_cols.push_back(relations[r_idx].schema.GetColumn(c));
  }
  for (size_t c = 0; c < relations[s_idx].schema.ColumnCount(); ++c) {
    out_cols.push_back(relations[s_idx].schema.GetColumn(c));
  }
  for (size_t c = 0; c < relations[t_idx].schema.ColumnCount(); ++c) {
    out_cols.push_back(relations[t_idx].schema.GetColumn(c));
  }
  Schema combined_schema("", std::move(out_cols));

  SplitJoinStats local_stats;
  local_stats.chain_joins_executed = 1;
  auto out_tbl = std::make_shared<ColumnarTable>();

  if (r_tbl->total_rows > 0 && s_tbl->total_rows > 0 && t_tbl->total_rows > 0) {
    auto next_pow2 = [](size_t v) noexcept {
      size_t p = 64;
      while (p < v && p < (std::numeric_limits<size_t>::max() >> 1U)) {
        p <<= 1U;
      }
      return p;
    };
    if (r_tbl->total_rows > std::numeric_limits<uint32_t>::max() ||
        s_tbl->total_rows > std::numeric_limits<uint32_t>::max() ||
        t_tbl->total_rows > std::numeric_limits<uint32_t>::max()) {
      return std::optional<Relation>{std::nullopt};
    }
    const size_t r_cap = next_pow2((r_tbl->total_rows * 2) + 16);
    const size_t t_cap = next_pow2((t_tbl->total_rows * 2) + 16);
    const size_t est_chain_bytes =
        (r_cap * 16) + (r_tbl->total_rows * 8) + (t_cap * 16) +
        (t_tbl->total_rows * 8) + (s_tbl->total_rows * 40) +
        ((r_tbl->total_rows + s_tbl->total_rows + t_tbl->total_rows) *
         sizeof(RowRef));
    QueryMemoryCharge split_charge;
    if (!split_charge.TryAdd(est_chain_bytes)) {
      return std::optional<Relation>{std::nullopt};
    }

    SingleKeyCsrIndex r_by_a;
    SingleKeyCsrIndex t_by_b;
    r_by_a.Build(*r_tbl, col_ra);
    t_by_b.Build(*t_tbl, col_tb);

    struct ChainSplitEntry {
      uint32_t s_row{0};
      SingleKeyCsrIndex::Range outer_range;
      SingleKeyCsrIndex::Range inner_range;
    };
    std::vector<ChainSplitEntry> split_left_first;
    std::vector<ChainSplitEntry> split_right_first;
    split_left_first.reserve((s_tbl->total_rows / 2) + 1);
    split_right_first.reserve((s_tbl->total_rows / 2) + 1);

    // Phase 1: Partition bridge relation S into disjoint skew splits and
    // discard non-matching tuples before any intermediate materialization.
    uint32_t global_s = 0;
    for (const ColumnarChunk& sch : s_tbl->chunks) {
      const ColumnarColumn& ca = sch.columns[col_sa];
      const ColumnarColumn& cb = sch.columns[col_sb];
      for (uint32_t r = 0; r < sch.rows; ++r, ++global_s) {
        if (ca.IsNull(r) || cb.IsNull(r)) {
          continue;
        }
        const SingleKeyCsrIndex::Range rr = r_by_a.Find(ca.IntAt(r));
        if (rr.size == 0) {
          continue;
        }
        const SingleKeyCsrIndex::Range tr = t_by_b.Find(cb.IntAt(r));
        if (tr.size == 0) {
          continue;
        }
        if (rr.size <= tr.size) {
          split_left_first.push_back(ChainSplitEntry{
              .s_row = global_s, .outer_range = rr, .inner_range = tr});
        } else {
          split_right_first.push_back(ChainSplitEntry{
              .s_row = global_s, .outer_range = tr, .inner_range = rr});
        }
      }
    }

    if (!split_left_first.empty() || !split_right_first.empty()) {
      const std::vector<RowRef> r_refs = BuildRowRefTable(*r_tbl);
      const std::vector<RowRef> s_refs = BuildRowRefTable(*s_tbl);
      const std::vector<RowRef> t_refs = BuildRowRefTable(*t_tbl);

      const size_t r_ncols = relations[r_idx].schema.ColumnCount();
      const size_t s_ncols = relations[s_idx].schema.ColumnCount();
      const size_t total_ncols = combined_schema.ColumnCount();
      const size_t out_row_bytes = std::max<size_t>(16, total_ncols * 16);
      QueryMemoryCharge output_charge;
      bool budget_exceeded = false;

      std::vector<uint32_t> batch_r;
      std::vector<uint32_t> batch_s;
      std::vector<uint32_t> batch_t;
      batch_r.reserve(kSplitJoinBatchSize);
      batch_s.reserve(kSplitJoinBatchSize);
      batch_t.reserve(kSplitJoinBatchSize);

      auto flush_batch = [&]() {
        if (budget_exceeded || batch_r.empty()) {
          batch_r.clear();
          batch_s.clear();
          batch_t.clear();
          return;
        }
        if (!output_charge.TryAdd(batch_r.size() * out_row_bytes)) {
          budget_exceeded = true;
          batch_r.clear();
          batch_s.clear();
          batch_t.clear();
          return;
        }
        ColumnarChunk ch;
        ch.rows = batch_r.size();
        ch.columns.resize(total_ncols);
        AppendMaterializedCols(*r_tbl, relations[r_idx].schema, r_refs, batch_r,
                               0, &ch);
        AppendMaterializedCols(*s_tbl, relations[s_idx].schema, s_refs, batch_s,
                               r_ncols, &ch);
        AppendMaterializedCols(*t_tbl, relations[t_idx].schema, t_refs, batch_t,
                               r_ncols + s_ncols, &ch);
        if (!out_tbl->TryAppendChunk(std::move(ch))) {
          budget_exceeded = true;
          batch_r.clear();
          batch_s.clear();
          batch_t.clear();
          return;
        }
        local_stats.output_rows += batch_r.size();
        batch_r.clear();
        batch_s.clear();
        batch_t.clear();
      };

      auto passes_extra = [&](uint32_t rr, uint32_t sr, uint32_t tr) -> bool {
        if (extra_checks.empty()) {
          return true;
        }
        auto read_int = [&](uint8_t which, slot_t col, int64_t* out) -> bool {
          const ColumnarTable* tbl =
              which == 0 ? r_tbl.get()
                         : (which == 1 ? s_tbl.get() : t_tbl.get());
          const RowRef ref =
              which == 0 ? r_refs[rr] : (which == 1 ? s_refs[sr] : t_refs[tr]);
          const ColumnarColumn& c = tbl->chunks[ref.chunk_idx].columns[col];
          if (c.IsNull(ref.row_idx)) {
            return false;
          }
          *out = c.IntAt(ref.row_idx);
          return true;
        };
        for (const ExtraEqCheck& chk : extra_checks) {
          int64_t lv = 0;
          int64_t rv = 0;
          if (!read_int(chk.left_rel, chk.left_col, &lv) ||
              !read_int(chk.right_rel, chk.right_col, &rv) || lv != rv) {
            return false;
          }
        }
        return true;
      };

      auto emit_triple = [&](uint32_t rr, uint32_t sr, uint32_t tr) {
        if (budget_exceeded || !passes_extra(rr, sr, tr)) {
          return;
        }
        batch_r.push_back(rr);
        batch_s.push_back(sr);
        batch_t.push_back(tr);
        if (batch_r.size() >= kSplitJoinBatchSize) {
          flush_batch();
        }
      };

      // Phase 2A: Split Plan Left-First — (S_A ⋈ R) ⋈ T.
      if (!split_left_first.empty()) {
        ++local_stats.per_split_plans_executed;
        local_stats.split_plan_left_first_rows += split_left_first.size();
        for (const ChainSplitEntry& e : split_left_first) {
          for (uint32_t ri = 0; ri < e.outer_range.size; ++ri) {
            const uint32_t rr = e.outer_range.data[ri];
            for (uint32_t ti = 0; ti < e.inner_range.size; ++ti) {
              emit_triple(rr, e.s_row, e.inner_range.data[ti]);
            }
          }
        }
      }

      // Phase 2B: Split Plan Right-First — (S_B ⋈ T) ⋈ R.
      if (!split_right_first.empty()) {
        ++local_stats.per_split_plans_executed;
        local_stats.split_plan_right_first_rows += split_right_first.size();
        for (const ChainSplitEntry& e : split_right_first) {
          for (uint32_t ti = 0; ti < e.outer_range.size; ++ti) {
            const uint32_t tr = e.outer_range.data[ti];
            for (uint32_t ri = 0; ri < e.inner_range.size; ++ri) {
              emit_triple(e.inner_range.data[ri], e.s_row, tr);
            }
          }
        }
      }
      flush_batch();
      if (budget_exceeded) {
        return std::optional<Relation>{std::nullopt};
      }
    }
  }

  g_last_split_join_stats = local_stats;
  if (stats != nullptr) {
    *stats = local_stats;
  }

  std::unordered_set<size_t> consumed_set(consumed_preds.begin(),
                                          consumed_preds.end());
  for (size_t pidx : consumed_preds) {
    const Expression& expr = predicates[pidx].expression;
    std::erase(join_residual, expr);
  }
  for (size_t pi = 0; pi < predicates.size(); ++pi) {
    if (consumed_set.contains(pi)) {
      continue;
    }
    const PredicateInfo& p = predicates[pi];
    if (!p.resolved || p.sources.size() < 2) {
      continue;
    }
    const bool in_chain = std::ranges::all_of(p.sources, [&](size_t s) {
      return s == r_idx || s == s_idx || s == t_idx;
    });
    if (in_chain &&
        std::ranges::find(join_residual, p.expression) == join_residual.end()) {
      join_residual.push_back(p.expression);
    }
  }

  Relation joined(context.execution_runtime());
  joined.schema = std::move(combined_schema);
  joined.SetColumnarTable(std::move(out_tbl), false);
  return std::optional<Relation>{std::move(joined)};
}

}  // namespace tinylamb::relational_detail
