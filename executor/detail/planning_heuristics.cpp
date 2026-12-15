/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/planning_heuristics.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/hash.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/hash_join_mode.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/rewrite.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

namespace rg = std::ranges;
using TT = TypeTag;
using VT = ValueType;
using BO = BinaryOperation;
using Expr = Expression;
using CN = ColumnName;
template <typename T>
using Opt = std::optional<T>;
using FreqMaps = JoinKeyFrequencyMaps;
constexpr size_t kMaxSz = std::numeric_limits<size_t>::max();

template <typename T>
double Dbl(T v) noexcept {
  return static_cast<double>(v);
}

Opt<std::pair<CN, CN>> StrictEqCols(const Expr& p) {
  if (!p || p->Type() != TT::kBinaryExp) {
    return std::nullopt;
  }
  const auto& b = p->AsBinaryExpression();
  if (b.Op() != BO::kEquals || b.Left()->Type() != TT::kColumnValue ||
      b.Right()->Type() != TT::kColumnValue) {
    return std::nullopt;
  }
  return std::pair{b.Left()->AsColumnValue().GetColumnName(),
                   b.Right()->AsColumnValue().GetColumnName()};
}

bool IsVirtualValueTableField(const Schema& schema, const CN& name) {
  if (schema.ColumnCount() != 1 || name.schema.empty()) {
    return false;
  }
  const CN& only = schema.GetColumn(0).Name();
  return !only.name.empty() &&
         !(name.name == only.name &&
           (name.schema.empty() || name.schema == only.schema)) &&
         IdentifierEquals(only.schema, name.schema);
}

bool ColInRelation(const Schema& schema, const CN& col) {
  return LocalColumnOffset(schema, col).has_value() ||
         IsVirtualValueTableField(schema, col);
}

bool IsIntOrDateCol(const Column& c) noexcept {
  return !c.IsUnsigned() && (c.Type() == VT::kInt64 || c.Type() == VT::kDate);
}

bool IsSignedInt64Col(const Column& c) noexcept {
  return c.Type() == VT::kInt64 && !c.IsUnsigned();
}

bool ExactJoinKeyTypesMatch(const Column& lc, const Column& rc,
                            bool allow_bv) noexcept {
  return lc.Type() == rc.Type() && !lc.IsUnsigned() && !rc.IsUnsigned() &&
         (lc.Type() == VT::kInt64 || lc.Type() == VT::kDate ||
          (allow_bv && lc.Type() == VT::kVarChar && !lc.IsInterval() &&
           !rc.IsInterval() && lc.GetTextDomain() == rc.GetTextDomain()));
}

Opt<std::pair<size_t, size_t>> ResolveSideCols(const Schema& l, const Schema& r,
                                               const CN& a, const CN& b,
                                               bool unique) {
  const auto la = LocalColumnOffset(l, a), ra = LocalColumnOffset(r, a);
  const auto lb = LocalColumnOffset(l, b), rb = LocalColumnOffset(r, b);
  if (la && rb && (!unique || (!ra && !lb))) {
    return std::pair{*la, *rb};
  }
  if (lb && ra && (!unique || (!rb && !la))) {
    return std::pair{*lb, *ra};
  }
  return std::nullopt;
}

bool IsCollatedOrTimestampCell(const Value& c) {
  return !c.IsNull() && (c.IsCaseInsensitive() || c.IsInterval() ||
                         (c.type == VT::kVarChar &&
                          tinylamb::LooksLikeTimestampText(c.AsStringView())));
}

bool CellMismatchesColumn(const Value& v, const Column& exp) noexcept {
  return !v.IsNull() &&
         (v.type != exp.Type() || v.IsUnsigned() != exp.IsUnsigned());
}

}  // namespace

bool IsNullRejectingPredicate(const Expr& e) {
  if (!e) {
    return false;
  }
  std::unordered_set<std::string> rels;
  rels.reserve(e->TouchedColumns().size());
  for (const CN& c : e->TouchedColumns()) {
    rels.insert(c.schema);
  }
  return !rels.empty() &&
         ExpressionRejectsNullsWhere(
             e, [&](const CN& c) { return rels.contains(c.schema); }, true);
}

std::vector<PredicateInfo> AnalyzePredicates(
    const Expr& where, const std::vector<Relation>& relations) {
  std::vector<PredicateInfo> out;
  for (const Expr& e : SplitConjuncts(where)) {
    PredicateInfo p{.expression = e,
                    .sources = {},
                    .resolved = true,
                    .contains_query = ContainsQuery(e)};
    for (const CN& col : e->TouchedColumns()) {
      Opt<size_t> owner;
      for (size_t i = 0; i < relations.size(); ++i) {
        if (ColInRelation(relations[i].schema, col)) {
          if (owner) {
            p.resolved = false;
            break;
          }
          owner = i;
        }
      }
      if (!owner) {
        p.resolved = false;
      } else {
        p.sources.insert(*owner);
      }
    }
    out.push_back(std::move(p));
  }
  return out;
}

Expr NecessaryLocalDisjunction(const Expr& expr, size_t source,
                               const std::vector<Relation>& relations) {
  const auto branches = SplitDisjuncts(expr);
  if (branches.size() < 2) {
    return nullptr;
  }
  std::unordered_map<CN, bool> lmap;
  auto is_loc = [&](const CN& col) {
    auto [it, ins] = lmap.emplace(col, false);
    if (!ins) {
      return it->second;
    }
    bool owned = false;
    for (size_t i = 0; i < relations.size(); ++i) {
      if (ColInRelation(relations[i].schema, col)) {
        if (i != source) {
          return false;
        }
        owned = true;
      }
    }
    return it->second = owned;
  };
  std::vector<Expr> kept;
  kept.reserve(branches.size());
  for (const Expr& br : branches) {
    std::vector<Expr> loc;
    for (const Expr& c : SplitConjuncts(br)) {
      if (c && !ContainsQuery(c) && !c->TouchedColumns().empty() &&
          rg::all_of(c->TouchedColumns(), is_loc)) {
        loc.push_back(c);
      }
    }
    if (loc.empty()) {
      return nullptr;
    }
    kept.push_back(CombineConjuncts(loc));
  }
  return CombineDisjuncts(kept);
}

bool IsColumnEqualityPredicate(const Expr& p) {
  if (!p || p->Type() != TT::kBinaryExp) {
    return false;
  }
  const auto& b = p->AsBinaryExpression();
  return (b.Op() == BO::kEquals || b.Op() == BO::kIsNotDistinctFrom) &&
         b.Left()->Type() == TT::kColumnValue &&
         b.Right()->Type() == TT::kColumnValue;
}

bool ColumnWithConstantBias(const Expr& e, CN* col, int64_t* bias) {
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kColumnValue) {
    *col = e->AsColumnValue().GetColumnName();
    *bias = 0;
    return true;
  }
  if (e->Type() != TT::kBinaryExp) {
    return false;
  }
  const auto& b = e->AsBinaryExpression();
  if (b.Op() != BO::kAdd && b.Op() != BO::kSubtract) {
    return false;
  }
  const Expr &l = b.Left(), &r = b.Right();
  const bool cl =
      l->Type() == TT::kColumnValue && r->Type() == TT::kConstantValue;
  const bool cr = b.Op() == BO::kAdd && l->Type() == TT::kConstantValue &&
                  r->Type() == TT::kColumnValue;
  if (!cl && !cr) {
    return false;
  }
  const Value& cv = (cl ? r : l)->AsConstantValue().GetValue();
  const int64_t m = cv.value.int_value;
  if (cv.type != VT::kInt64 || cv.IsUnsigned() || m > (int64_t{1} << 40) ||
      m < -(int64_t{1} << 40)) {
    return false;
  }
  *col = (cl ? l : r)->AsColumnValue().GetColumnName();
  *bias = b.Op() == BO::kSubtract ? -m : m;
  return true;
}

std::string EqualityPairKey(const CN& lhs, const CN& rhs) {
  const std::string l = lhs.ToString(), r = rhs.ToString();
  return l < r ? l + '\x1f' + r : r + '\x1f' + l;
}

namespace {

std::vector<std::pair<CN, CN>> DisjunctCommonEqualities(const Expr& pred) {
  std::vector<std::pair<CN, CN>> common;
  if (!pred || pred->Type() != TT::kBinaryExp ||
      pred->AsBinaryExpression().Op() != BO::kOr) {
    return common;
  }
  const auto brs = SplitDisjuncts(pred);
  if (brs.size() < 2 || brs.size() > 8) {
    return common;
  }
  std::unordered_map<std::string, std::pair<CN, CN>> kept;
  for (size_t bi = 0; bi < brs.size(); ++bi) {
    std::unordered_set<std::string> cur;
    for (const Expr& c : SplitConjuncts(brs[bi])) {
      if (const auto eq = StrictEqCols(c);
          eq && eq->first.ToString() != eq->second.ToString()) {
        std::string k = EqualityPairKey(eq->first, eq->second);
        if (bi == 0) {
          kept.insert_or_assign(std::move(k), *eq);
        } else {
          cur.insert(std::move(k));
        }
      }
    }
    if (bi > 0) {
      std::erase_if(kept,
                    [&](const auto& kv) { return !cur.contains(kv.first); });
    }
    if (kept.empty()) {
      return common;
    }
  }
  common.reserve(kept.size());
  for (auto& [_, pair] : kept) {
    common.push_back(std::move(pair));
  }
  return common;
}

}  // namespace

std::vector<std::pair<CN, CN>> NecessaryDisjunctEqualities(const Expr& pred) {
  return SafeToReduceEvaluationCount(pred) ? DisjunctCommonEqualities(pred)
                                           : std::vector<std::pair<CN, CN>>{};
}

std::vector<PredicateInfo> SynthesizeDisjunctEqualityPredicates(
    const std::vector<PredicateInfo>& analyzed,
    const std::vector<Relation>& relations) {
  std::vector<PredicateInfo> out;
  std::unordered_set<std::string> known;
  for (const PredicateInfo& p : analyzed) {
    if (p.resolved && !p.contains_query && p.sources.size() == 2) {
      if (const auto eq = StrictEqCols(p.expression)) {
        known.insert(EqualityPairKey(eq->first, eq->second));
      }
    }
  }
  Schema all;
  for (const Relation& r : relations) {
    all = all + r.schema;
  }
  for (const PredicateInfo& p : analyzed) {
    if (!p.resolved || p.contains_query || p.sources.size() < 2 ||
        !SafeToReduceEvaluationCountWithSchema(p.expression, all)) {
      continue;
    }
    for (const auto& [l, r] : DisjunctCommonEqualities(p.expression)) {
      if (!known.insert(EqualityPairKey(l, r)).second) {
        continue;
      }
      const auto eq =
          AnalyzePredicates(BinaryExpressionExp(ColumnValueExp(l), BO::kEquals,
                                                ColumnValueExp(r)),
                            relations);
      if (eq.size() == 1 && eq[0].resolved && eq[0].sources.size() == 2) {
        out.push_back(eq[0]);
      }
    }
  }
  return out;
}

namespace {

bool MapsToExactEqualityKey(const Schema& l, const Schema& r, const Expr& p,
                            bool allow_bv = false) {
  const auto eq = StrictEqCols(p);
  if (!eq || IsVirtualValueTableField(l, eq->first) ||
      IsVirtualValueTableField(r, eq->first) ||
      IsVirtualValueTableField(l, eq->second) ||
      IsVirtualValueTableField(r, eq->second)) {
    return false;
  }
  const auto cols = ResolveSideCols(l, r, eq->first, eq->second, true);
  return cols && ExactJoinKeyTypesMatch(l.GetColumn(cols->first),
                                        r.GetColumn(cols->second), allow_bv);
}

StatusOr<bool> HasCollatedJoinColumn(const Relation& rel, size_t col) {
  if (rel.schema.GetColumn(col).Type() != VT::kVarChar ||
      rel.HasVirtualNullRowsOnly()) {
    return false;
  }
  auto hit = [col](const Row& r) {
    return col < r.Count() && IsCollatedOrTimestampCell(r[col]);
  };
  if (!rel.HasSpill()) {
    return rg::any_of(rel.InMemoryRows(), hit);
  }
  bool found = false;
  RETURN_IF_FAIL(rel.ForEachRow([&](const Row& r) { found |= hit(r); }));
  return found;
}

}  // namespace

StatusOr<bool> RequiresCollatedJoinComparison(const Relation& left,
                                              const Relation& right,
                                              const EqualityKey& key) {
  ASSIGN_OR_RETURN(bool, lc, HasCollatedJoinColumn(left, key.left));
  return lc ? StatusOr<bool>(true) : HasCollatedJoinColumn(right, key.right);
}

Status DisableRawCollatedKeys(const Relation& left, const Relation& right,
                              std::vector<EqualityKey>* keys) {
  size_t keep = 0;
  for (const auto& k : *keys) {
    ASSIGN_OR_RETURN(bool, col, RequiresCollatedJoinComparison(left, right, k));
    if (!col) {
      (*keys)[keep++] = k;
    }
  }
  keys->resize(keep);
  return Status::kSuccess;
}

namespace {

bool SideHasMixedKeyType(const Relation& rel, bool is_l,
                         const std::vector<EqualityKey>& keys) {
  if (rel.HasSpill() || rel.HasVirtualNullRowsOnly()) {
    return false;
  }
  const auto rows = rel.InMemoryRows();
  if (rows.empty() ||
      (rows.size() > 4096 && rg::none_of(keys, [&](const EqualityKey& k) {
         const size_t c = is_l ? k.left : k.right;
         return c < rel.schema.ColumnCount() &&
                rel.schema.GetColumn(c).Name().schema.empty();
       }))) {
    return false;
  }
  for (const EqualityKey& k : keys) {
    const size_t c = is_l ? k.left : k.right;
    if (c >= rel.schema.ColumnCount()) {
      return true;
    }
    const Column& exp = rel.schema.GetColumn(c);
    if (rg::any_of(rows, [&](const Row& r) {
          return c >= r.values_.size() ||
                 CellMismatchesColumn(r.values_[c], exp);
        })) {
      return true;
    }
  }
  return false;
}

}  // namespace

bool HasMixedKeySignednessOrType(const Relation& left, const Relation& right,
                                 const std::vector<EqualityKey>& keys) {
  return !(left.uniform_cell_types && right.uniform_cell_types) &&
         (SideHasMixedKeyType(left, true, keys) ||
          SideHasMixedKeyType(right, false, keys));
}

std::vector<Expr> ResidualJoinPredicates(const Schema& left,
                                         const Schema& right,
                                         const std::vector<Expr>& predicates,
                                         bool allow_binary_varchar) {
  const bool elide_bv =
      allow_binary_varchar &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_VARCHAR_KEY_ELISION");
  const auto keys = EqualityKeys(left, right, predicates);
  const bool can_elide =
      !keys.empty() && keys.size() <= 4 &&
      rg::all_of(keys, [&](const EqualityKey& k) {
        return !k.null_safe && k.left_offset == 0 && k.right_offset == 0 &&
               k.left < left.ColumnCount() && k.right < right.ColumnCount() &&
               ExactJoinKeyTypesMatch(left.GetColumn(k.left),
                                      right.GetColumn(k.right), elide_bv);
      });
  std::vector<Expr> out;
  out.reserve(predicates.size());
  for (const Expr& p : predicates) {
    if (!can_elide || !MapsToExactEqualityKey(left, right, p, elide_bv)) {
      out.push_back(p);
    }
  }
  return out;
}

std::vector<EqualityKey> EqualityKeys(const Schema& left, const Schema& right,
                                      const std::vector<Expr>& predicates) {
  std::vector<EqualityKey> keys;
  keys.reserve(predicates.size());
  for (const Expr& p : predicates) {
    if (!p || p->Type() != TT::kBinaryExp) {
      continue;
    }
    const auto& b = p->AsBinaryExpression();
    const bool ns = b.Op() == BO::kIsNotDistinctFrom;
    if (IsColumnEqualityPredicate(p)) {
      if (const auto cols = ResolveSideCols(
              left, right, b.Left()->AsColumnValue().GetColumnName(),
              b.Right()->AsColumnValue().GetColumnName(), false)) {
        const Column &lc = left.GetColumn(cols->first),
                     &rc = right.GetColumn(cols->second);
        if (lc.Type() == rc.Type() && !lc.IsUnsigned() && !rc.IsUnsigned()) {
          keys.push_back({cols->first, cols->second, ns});
        }
      }
      continue;
    }
    if (ns || b.Op() != BO::kEquals) {
      continue;
    }
    auto try_extract = [&](const Expr& biased, const Expr& bare) -> bool {
      CN bcol;
      int64_t bias = 0;
      if (!ColumnWithConstantBias(biased, &bcol, &bias) || bias == 0 || !bare ||
          bare->Type() != TT::kColumnValue) {
        return false;
      }
      const CN& ocol = bare->AsColumnValue().GetColumnName();
      auto try_side = [&](const Schema& bs, const Schema& os, bool on_left) {
        auto bc = LocalColumnOffset(bs, bcol), oc = LocalColumnOffset(os, ocol);
        if (!bc || !oc || !IsSignedInt64Col(bs.GetColumn(*bc)) ||
            !IsSignedInt64Col(os.GetColumn(*oc))) {
          return false;
        }
        keys.push_back({on_left ? *bc : *oc, on_left ? *oc : *bc, false,
                        on_left ? bias : 0, on_left ? 0 : bias});
        return true;
      };
      return try_side(left, right, true) || try_side(right, left, false);
    };
    try_extract(b.Left(), b.Right()) || try_extract(b.Right(), b.Left());
  }
  return keys;
}

bool SingleIntegerJoinKey(const Schema& schema,
                          const std::vector<slot_t>& columns) {
  return columns.size() == 1 && IsIntOrDateCol(schema.GetColumn(columns[0]));
}

bool HasNullKey(const Row& row, const std::vector<slot_t>& columns) {
  return rg::any_of(columns, [&](slot_t col) {
    const Value& v = row[col];
    return v.IsNull() ||
           (v.type == VT::kDouble && std::isnan(v.value.double_value));
  });
}

int64_t IntegerJoinKey(const Row& row, slot_t column) {
  return row[column].value.int_value;
}

bool CompositeIntJoinKey(const Schema& left_schema,
                         const std::vector<slot_t>& left_columns,
                         const Schema& right_schema,
                         const std::vector<slot_t>& right_columns) {
  if (left_columns.size() != right_columns.size() || left_columns.size() < 2 ||
      left_columns.size() > CompositeIntKey::kMaxParts) {
    return false;
  }
  for (size_t i = 0; i < left_columns.size(); ++i) {
    const Column &lc = left_schema.GetColumn(left_columns[i]),
                 &rc = right_schema.GetColumn(right_columns[i]);
    if (lc.Type() != rc.Type() || !IsIntOrDateCol(lc) || !IsIntOrDateCol(rc)) {
      return false;
    }
  }
  return true;
}

CompositeIntKey EncodeCompositeIntKey(const Row& row,
                                      const std::vector<slot_t>& columns,
                                      const std::vector<int64_t>* offsets) {
  CompositeIntKey key;
  for (size_t i = 0; i < columns.size(); ++i) {
    key.parts[key.count++] =
        AddJoinKeyBias(row[columns[i]].value.int_value,
                       offsets != nullptr ? (*offsets)[i] : 0);
  }
  return key;
}

int64_t PackedJoinRanges::Encode(const Row& row,
                                 const std::vector<slot_t>& columns,
                                 const std::vector<int64_t>& offsets) const {
  uint64_t packed = 0;
  bool valid = true;
  for (size_t k = 0; k < columns.size(); ++k) {
    const int64_t value =
        AddJoinKeyBias(row[columns[k]].value.int_value, offsets[k]);
    const uint64_t relative =
        static_cast<uint64_t>(value) - static_cast<uint64_t>(minima[k]);
    valid &= value >= minima[k] && relative <= spans[k];
    packed |= relative << shifts[k];
  }
  return valid ? static_cast<int64_t>(packed)
               : std::numeric_limits<int64_t>::min();
}

namespace {
template <typename Fn>
bool RunRangeWorkers(size_t n, size_t workers, Fn&& fn) {
  if (workers <= 1) {
    fn(size_t{0}, n, size_t{0});
    return true;
  }
  return RunParallelTasks(workers,
                          [&](size_t w) {
                            fn((n * w) / workers, (n * (w + 1)) / workers, w);
                          })
      .ok();
}
}  // namespace

Opt<PackedJoinRanges> BuildPackedJoinRanges(const Relation& build,
                                            const std::vector<slot_t>& columns,
                                            const std::vector<int64_t>& offs) {
  const auto rows = build.InMemoryRows();
  const size_t n = rows.size();
  if (n < 1024) {
    return std::nullopt;
  }
  struct Acc {
    std::array<int64_t, CompositeIntKey::kMaxParts> mn{}, mx{};
    bool any{false}, ok{true};
    Acc() {
      mn.fill(std::numeric_limits<int64_t>::max());
      mx.fill(std::numeric_limits<int64_t>::min());
    }
  };
  const size_t nw = n >= 16384 ? ParallelWorkerCount(n / 8192) : 1;
  std::vector<Acc> acc(nw);
  if (!RunRangeWorkers(n, nw, [&](size_t bg, size_t ed, size_t w) {
        Acc& s = acc[w];
        for (size_t i = bg; i < ed; ++i) {
          const Row& r = rows[i];
          if (HasNullKey(r, columns)) {
            continue;
          }
          s.any = true;
          for (size_t k = 0; k < columns.size(); ++k) {
            const Value& c = r[columns[k]];
            if ((c.type != VT::kInt64 && c.type != VT::kDate) ||
                c.IsUnsigned()) {
              s.ok = false;
              return;
            }
            const int64_t v = AddJoinKeyBias(c.value.int_value, offs[k]);
            s.mn[k] = std::min(s.mn[k], v);
            s.mx[k] = std::max(s.mx[k], v);
          }
        }
      })) {
    return std::nullopt;
  }
  Acc tot;
  for (const Acc& s : acc) {
    if (!s.ok) {
      return std::nullopt;
    }
    if (s.any) {
      tot.any = true;
      for (size_t k = 0; k < columns.size(); ++k) {
        tot.mn[k] = std::min(tot.mn[k], s.mn[k]);
        tot.mx[k] = std::max(tot.mx[k], s.mx[k]);
      }
    }
  }
  if (!tot.any) {
    return std::nullopt;
  }
  PackedJoinRanges out{.minima = tot.mn};
  unsigned bits = 0;
  for (size_t k = 0; k < columns.size(); ++k) {
    out.spans[k] =
        static_cast<uint64_t>(tot.mx[k]) - static_cast<uint64_t>(tot.mn[k]);
    out.shifts[k] = static_cast<uint8_t>(bits);
    bits += static_cast<unsigned>(std::bit_width(out.spans[k]));
    if (bits > 63) {
      return std::nullopt;
    }
  }
  return out;
}

void AppendBigEndian(std::string* out, uint64_t v, size_t width) {
  const size_t off = out->size();
  out->resize(off + width);
  for (size_t i = 0; i < width; ++i) {
    (*out)[off + i] = static_cast<char>(v >> ((width - i - 1) * 8));
  }
}

void AppendMemcomparableInteger(int64_t in, uint8_t prefix, bool flip,
                                std::string* out) {
  out->push_back(static_cast<char>(prefix));
  const size_t off = out->size();
  AppendBigEndian(out, static_cast<uint64_t>(in), sizeof(uint64_t));
  if (flip) {
    (*out)[off] ^= static_cast<char>(0x80);
  }
}

bool BorrowedJoinKey::operator==(const BorrowedJoinKey& o) const {
  if (columns->size() != o.columns->size()) {
    return false;
  }
  for (size_t k = 0; k < columns->size(); ++k) {
    const Value &a = (*row)[(*columns)[k]], &b = (*o.row)[(*o.columns)[k]];
    if (a.type != b.type) {
      return false;
    }
    if (a.IsNull()) {
      continue;
    }
    if (a.type == VT::kVarChar
            ? a.value.varchar_value != b.value.varchar_value
            : AddJoinKeyBias(a.value.int_value, (*biases)[k]) !=
                  AddJoinKeyBias(b.value.int_value, (*o.biases)[k])) {
      return false;
    }
  }
  return true;
}

size_t BorrowedJoinKeyHash::operator()(const BorrowedJoinKey& key) const {
  size_t h = key.columns->size();
  for (size_t k = 0; k < key.columns->size(); ++k) {
    const Value& v = (*key.row)[(*key.columns)[k]];
    const size_t p =
        v.IsNull() ? 0
        : v.type == VT::kVarChar
            ? (!v.IsInterval() && !v.IsCaseInsensitive()
                   ? std::hash<std::string_view>{}(v.value.varchar_value)
                   : std::hash<Value>{}(v))
            : static_cast<size_t>(MixEstimateHash64(static_cast<uint64_t>(
                  AddJoinKeyBias(v.value.int_value, (*key.biases)[k]))));
    h ^= p + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
  }
  return h;
}

bool CanBorrowJoinKeys(const Relation& a, const Relation& b,
                       const std::vector<slot_t>& a_columns,
                       const std::vector<slot_t>& b_columns,
                       const std::vector<int64_t>& a_biases,
                       const std::vector<int64_t>& b_biases) {
  if (a.HasSpill() || b.HasSpill() || a.HasVirtualNullRowsOnly() ||
      b.HasVirtualNullRowsOnly() || a_columns.empty() ||
      a_columns.size() != b_columns.size()) {
    return false;
  }
  for (size_t k = 0; k < a_columns.size(); ++k) {
    const auto &x = a.schema.GetColumn(a_columns[k]),
               &y = b.schema.GetColumn(b_columns[k]);
    const VT t = x.Type();
    if (t != y.Type() || x.IsUnsigned() || y.IsUnsigned() ||
        (t != VT::kInt64 && t != VT::kDate && t != VT::kVarChar) ||
        (t != VT::kInt64 && (a_biases[k] != 0 || b_biases[k] != 0))) {
      return false;
    }
  }
  auto uniform = [](const Relation& in, const std::vector<slot_t>& cols,
                    const std::vector<int64_t>& biases) {
    std::vector<size_t> chk;
    for (size_t k = 0; k < cols.size(); ++k) {
      const VT t = in.schema.GetColumn(cols[k]).Type();
      if (!in.uniform_cell_types || t == VT::kInt64 || t == VT::kVarChar) {
        chk.push_back(k);
      }
    }
    if (chk.empty()) {
      return true;
    }
    const auto rows = in.InMemoryRows();
    const size_t n = rows.size();
    const size_t nw = n >= 16384 ? ParallelWorkerCount(n / 8192) : 1;
    std::atomic<bool> ok{true};
    const bool ran = RunRangeWorkers(n, nw, [&](size_t bg, size_t ed, size_t) {
      for (size_t i = bg; i < ed; ++i) {
        if ((i & 63U) == 0U && !ok.load(std::memory_order_relaxed)) {
          return;
        }
        for (size_t k : chk) {
          const auto& v = rows[i][cols[k]];
          if (v.IsNull()) {
            continue;
          }
          int64_t unused = 0;
          if (v.type != in.schema.GetColumn(cols[k]).Type() || v.IsUnsigned() ||
              v.IsCaseInsensitive() || v.IsInterval() ||
              (biases[k] != 0 &&
               __builtin_add_overflow(v.value.int_value, biases[k], &unused))) {
            ok.store(false, std::memory_order_relaxed);
            return;
          }
        }
      }
    });
    return ran && ok.load(std::memory_order_relaxed);
  };
  return uniform(a, a_columns, a_biases) && uniform(b, b_columns, b_biases);
}

void AppendMemcomparableVarChar(std::string_view in, std::string* out) {
  out->push_back(static_cast<char>(VT::kVarChar));
  if (in.empty()) {
    out->append(9, '\0');
    return;
  }
  for (size_t pos = 0; pos < in.size();) {
    const size_t n = std::min<size_t>(8, in.size() - pos), off = out->size();
    out->resize(off + 9, '\0');
    std::memcpy(out->data() + off, in.data() + pos, n);
    pos += n;
    (*out)[off + 8] = static_cast<char>(pos == in.size() ? n : 9);
  }
}

void AppendMemcomparableDouble(double d, std::string* out) {
  const size_t off = out->size();
  out->resize(off + 9);
  EncodeMemcomparableFormatDoubleTo(out->data() + off, d);
}

void AppendMemcomparableValue(const Value& v, std::string* out) {
  switch (v.type) {
    case VT::kNull:
      out->push_back(static_cast<char>(VT::kNull));
      return;
    case VT::kInt64:
      AppendMemcomparableInteger(
          v.value.int_value,
          v.IsUnsigned() ? uint8_t{6} : static_cast<uint8_t>(VT::kInt64),
          !v.IsUnsigned(), out);
      return;
    case VT::kDate:
      AppendMemcomparableInteger(v.value.int_value,
                                 static_cast<uint8_t>(VT::kDate), true, out);
      return;
    case VT::kVarChar:
      AppendMemcomparableVarChar(v.value.varchar_value, out);
      return;
    case VT::kBytes: {
      const size_t pos = out->size();
      AppendMemcomparableVarChar(v.value.varchar_value, out);
      (*out)[pos] = static_cast<char>(8);
      return;
    }
    case VT::kDouble:
      AppendMemcomparableDouble(
          v.value.double_value == 0.0 ? 0.0 : v.value.double_value, out);
      return;
    case VT::kArray: {
      out->push_back(static_cast<char>(VT::kArray));
      const auto& els = v.ArrayElements();
      AppendBigEndian(out, static_cast<uint32_t>(els.size()), sizeof(uint32_t));
      out->append(v.ArrayElementSqlType());
      out->push_back('\0');
      for (const Value& el : els) {
        out->push_back(el.IsNull() ? '\0' : '\1');
        if (!el.IsNull()) {
          AppendMemcomparableValue(el, out);
        }
      }
      return;
    }
    case VT::kStruct:
    case VT::kNumeric:
      out->append(v.EncodeMemcomparableFormat());
      return;
  }
}

namespace {
void EncodeJoinKeyIntoBuffer(const Row& row, const std::vector<slot_t>& cols,
                             bool ns, bool fold0,
                             const std::vector<int64_t>* offs,
                             std::string* out) {
  out->clear();
  out->reserve(cols.size() * (ns ? 10 : 9));
  for (size_t i = 0; i < cols.size(); ++i) {
    const Value& v = row[cols[i]];
    if (v.IsNull()) {
      out->push_back(ns ? '\0' : static_cast<char>(VT::kNull));
      continue;
    }
    if (ns) {
      out->push_back('\1');
    }
    const int64_t bias = offs != nullptr ? (*offs)[i] : 0;
    if (bias != 0 && (v.type == VT::kInt64 || v.type == VT::kDate)) {
      Value bv = v;
      bv.value.int_value = AddJoinKeyBias(bv.value.int_value, bias);
      AppendMemcomparableValue(bv, out);
    } else if (fold0 && v.type == VT::kDouble && v.value.double_value == 0.0) {
      AppendMemcomparableDouble(0.0, out);
    } else {
      AppendMemcomparableValue(v, out);
    }
  }
}
}  // namespace

std::string EncodeJoinKeyInternal(const Row& row,
                                  const std::vector<slot_t>& columns,
                                  bool null_safe, bool fold_zero,
                                  const std::vector<int64_t>* offs) {
  std::string key;
  EncodeJoinKeyIntoBuffer(row, columns, null_safe, fold_zero, offs, &key);
  return key;
}

std::string EncodeJoinKey(const Row& row, const std::vector<slot_t>& columns,
                          const std::vector<int64_t>* offs) {
  return EncodeJoinKeyInternal(row, columns, false, true, offs);
}

std::string EncodeNullSafeJoinKey(const Row& row,
                                  const std::vector<slot_t>& columns) {
  return EncodeJoinKeyInternal(row, columns, true, true, nullptr);
}

void EncodeNullSafeJoinKeyInto(const Row& row,
                               const std::vector<slot_t>& columns,
                               std::string* out) {
  EncodeJoinKeyIntoBuffer(row, columns, true, true, nullptr, out);
}

bool SameSingleIntegerJoinKey(const Schema& left_schema,
                              const std::vector<slot_t>& left_columns,
                              const Schema& right_schema,
                              const std::vector<slot_t>& right_columns) {
  if (left_columns.size() != 1 || right_columns.size() != 1) {
    return false;
  }
  const Column &a = left_schema.GetColumn(left_columns[0]),
               &b = right_schema.GetColumn(right_columns[0]);
  return a.Type() == b.Type() && a.IsUnsigned() == b.IsUnsigned() &&
         (a.Type() == VT::kInt64 || a.Type() == VT::kDate);
}

bool EligibleHashedEstimateSchema(const Schema& left_schema,
                                  const std::vector<slot_t>& left_columns,
                                  const Schema& right_schema,
                                  const std::vector<slot_t>& right_columns) {
  if (left_columns.empty() || left_columns.size() != right_columns.size()) {
    return false;
  }
  for (size_t k = 0; k < right_columns.size(); ++k) {
    const auto &a = left_schema.GetColumn(left_columns[k]),
               &b = right_schema.GetColumn(right_columns[k]);
    const VT t = b.Type();
    if (a.Type() != t || a.IsUnsigned() || b.IsUnsigned() ||
        (t != VT::kInt64 && t != VT::kDate && t != VT::kVarChar)) {
      return false;
    }
  }
  return true;
}

namespace {

uint64_t MixHashTupleCell(const Value& v, bool* ok) noexcept {
  if (v.type == VT::kInt64 && !v.IsUnsigned()) {
    return MixEstimateHash64(static_cast<uint64_t>(v.value.int_value));
  }
  if (v.type == VT::kDate) {
    return MixEstimateHash64(static_cast<uint64_t>(v.value.int_value) ^
                             0x517cc1b727220a95ULL);
  }
  if (v.type == VT::kVarChar && !v.IsInterval() && !v.IsCaseInsensitive()) {
    const std::string_view sv = v.value.varchar_value;
    return MixEstimateHash64(
        static_cast<uint64_t>(std::hash<std::string_view>{}(sv)) ^
        static_cast<uint64_t>(sv.size()));
  }
  *ok = false;
  return 0;
}

}  // namespace

Opt<int64_t> HashEstimateKeyTuple(const Row& row,
                                  const std::vector<slot_t>& columns) noexcept {
  uint64_t h = 0x9e3779b97f4a7c15ULL ^ columns.size();
  for (const slot_t c : columns) {
    bool ok = true;
    const uint64_t p = MixHashTupleCell(row[c], &ok);
    if (!ok) {
      return std::nullopt;
    }
    h = (std::rotl(h, 13) ^ p) * 0xbf58476d1ce4e5b9ULL;
  }
  return static_cast<int64_t>(h ^ (h >> 31));
}

namespace {

constexpr size_t kCorrelatedHashScanCap = 524'288;
constexpr size_t kCorrelatedHashMapTarget = 4'096;
constexpr size_t kLargeStrideSampleTarget = 32'768;
constexpr size_t kSpillSampleTarget = 2'048;

bool LegacyJoinEstimateEnabled() {
  return platform::EnvTruthy("TINYLAMB_LEGACY_ESTIMATE");
}
bool LegacyPlannerEnabled() {
  return platform::EnvTruthy("TINYLAMB_LEGACY_PLANNER");
}
size_t JoinEstimateExactLimit(bool spilled) {
  return LegacyJoinEstimateEnabled() ? 2'000'000 : (spilled ? 2'048 : 4'096);
}
size_t MakeOddStride(size_t tot, size_t tgt) noexcept {
  if (tgt == 0 || tot <= tgt) {
    return 1;
  }
  const size_t s = (tot + tgt - 1) / tgt;
  return (s > 1 && (s & 1U) == 0U) ? s + 1 : s;
}
size_t SaturatingRoundToSize(double v, size_t mx) noexcept {
  return !(v > 0.0) || mx == 0 ? 0
         : v >= static_cast<double>(mx)
             ? mx
             : std::min(static_cast<size_t>(std::round(v)), mx);
}
uint64_t EstIntH(int64_t k) noexcept {
  return MixEstimateHash64(static_cast<uint64_t>(k));
}
uint64_t EstCompH(const CompositeIntKey& k) noexcept {
  uint64_t h = MixEstimateHash64(k.count);
  for (uint8_t i = 0; i < k.count; ++i) {
    h = MixEstimateHash64(h ^
                          MixEstimateHash64(static_cast<uint64_t>(k.parts[i])));
  }
  return h;
}
uint64_t EstStrH(std::string_view k) noexcept {
  return MixEstimateHash64(platform::StableHashBytes(k));
}

struct EstHll {
  std::array<uint8_t, 128> regs{};
  void Add(uint64_t h) noexcept {
    const size_t idx = h & 127U;
    const auto rho = static_cast<uint8_t>(
        std::countl_zero((h << 7U) | (uint64_t{1} << 6U)) + 1);
    regs[idx] = std::max(regs[idx], rho);
  }
  [[nodiscard]] double Est(size_t obs) const noexcept {
    if (obs == 0) {
      return 0.0;
    }
    double inv = 0.0;
    size_t zeros = 0;
    for (uint8_t r : regs) {
      inv += std::ldexp(1.0, -static_cast<int>(r));
      zeros += r == 0 ? 1U : 0U;
    }
    constexpr double kM = 128.0, kA = 0.7213 / (1.0 + 1.079 / kM);
    double est = kA * kM * kM / inv;
    if (est <= 2.5 * kM && zeros > 0) {
      est = kM * std::log(kM / static_cast<double>(zeros));
    }
    return std::clamp(est, 1.0, static_cast<double>(obs));
  }
};

size_t CeilDiv(size_t n, size_t d) noexcept { return (n + d - 1) / d; }

template <typename KeyFn>
Status SampleEstimateKeys(const Relation& rel, const std::vector<slot_t>& cols,
                          size_t stride, size_t spill_lim, size_t* sampled,
                          size_t* nn, const bool* stop, KeyFn&& on_key) {
  if (rel.HasVirtualNullRowsOnly()) {
    *sampled += CeilDiv(rel.virtual_null_rows, std::max<size_t>(1, stride));
    return Status::kSuccess;
  }
  std::string buf;
  auto on_row = [&](const Row& r) {
    if (stop != nullptr && *stop) {
      return;
    }
    ++(*sampled);
    if (!HasNullKey(r, cols)) {
      ++(*nn);
      on_key(r, &buf);
    }
  };
  if (rel.HasSpill()) {
    return rel.ForEachRowBounded(spill_lim, on_row);
  }
  const auto in = rel.InMemoryRows();
  for (size_t i = 0; i < in.size(); i += std::max<size_t>(1, stride)) {
    on_row(in[i]);
  }
  return Status::kSuccess;
}

void VisitEstimateKey(const Row& r, const std::vector<slot_t>& cols,
                      std::string* buf, const FreqMaps& cfg, FreqMaps* mut,
                      EstHll* hll, uint64_t thr, bool* hfail, size_t* raw,
                      size_t* mp) {
  auto pass = [&](uint64_t h) {
    if (hll != nullptr) {
      hll->Add(h);
      return h <= thr;
    }
    return true;
  };
  auto rec_match = [&](size_t f) {
    *raw = SaturatingAdd(*raw, f);
    ++(*mp);
  };
  auto add_int = [&](int64_t k) {
    if (mut != nullptr) {
      bool ins = false;
      size_t* slot = mut->single_int_frequencies.TryEmplace(k, &ins);
      *slot = ins ? 1 : *slot + 1;
    } else if (const size_t* f = cfg.single_int_frequencies.Find(k)) {
      rec_match(*f);
    }
  };
  auto add_map = [&](auto* bm, const auto& pm, const auto& k) {
    if (bm != nullptr) {
      ++(*bm)[k];
    } else if (const auto it = pm.find(k); it != pm.end()) {
      rec_match(it->second);
    }
  };
  if (cfg.single_int) {
    if (const int64_t k = IntegerJoinKey(r, cols[0]); pass(EstIntH(k))) {
      add_int(k);
    }
  } else if (cfg.hashed_key) {
    const auto hk = HashEstimateKeyTuple(r, cols);
    if (!hk) {
      if (hfail != nullptr) {
        *hfail = true;
      }
      return;
    }
    if (pass(EstIntH(*hk))) {
      add_int(*hk);
    }
  } else if (cfg.composite_int) {
    if (const auto ck = EncodeCompositeIntKey(r, cols); pass(EstCompH(ck))) {
      add_map(mut != nullptr ? &mut->int_frequencies : nullptr,
              cfg.int_frequencies, ck);
    }
  } else {
    *buf = EncodeJoinKeyInternal(r, cols, false, false, nullptr);
    if (pass(EstStrH(*buf))) {
      add_map(mut != nullptr ? &mut->frequencies : nullptr, cfg.frequencies,
              *buf);
    }
  }
}

void BuildJoinKeyFrequencyMaps(const Relation& right,
                               const std::vector<slot_t>& rcols,
                               bool single_int, bool composite_int,
                               bool allow_hashed, FreqMaps* m) {
  *m = {};
  m->single_int = single_int;
  m->hashed_key = !single_int && allow_hashed && !LegacyJoinEstimateEnabled();
  m->composite_int = composite_int && !m->hashed_key;
  m->right_columns = rcols;
  m->total_rows = right.TotalRows();
  const bool sp = right.HasSpill();
  const size_t tot = m->total_rows;
  size_t cap = tot;
  if (!LegacyPlannerEnabled() && tot > JoinEstimateExactLimit(sp)) {
    if (!sp && tot <= kCorrelatedHashScanCap) {
      const double rate = std::clamp(Dbl(kCorrelatedHashMapTarget) / Dbl(tot),
                                     1.0 / 256.0, 1.0);
      constexpr uint64_t kMaxSafe = std::numeric_limits<uint64_t>::max() - 1024;
      m->correlated_hash = true;
      m->hash_threshold = rate >= 1.0
                              ? std::numeric_limits<uint64_t>::max()
                              : static_cast<uint64_t>(rate * Dbl(kMaxSafe));
      m->hash_sample_rate =
          Dbl(m->hash_threshold) / Dbl(std::numeric_limits<uint64_t>::max());
      cap = kCorrelatedHashMapTarget + kCorrelatedHashMapTarget / 4;
    } else {
      m->build_stride = sp ? CeilDiv(tot, kSpillSampleTarget)
                           : MakeOddStride(tot, kLargeStrideSampleTarget);
      cap = CeilDiv(tot, m->build_stride);
    }
  }
  if (m->single_int || m->hashed_key) {
    m->single_int_frequencies.Reserve(cap);
  } else if (m->composite_int) {
    m->int_frequencies.reserve(cap);
  } else {
    m->frequencies.reserve(cap);
  }
  EstHll hll;
  bool hfail = false;
  if (!SampleEstimateKeys(right, rcols, m->build_stride, cap, &m->sampled_rows,
                          &m->sampled_non_null_rows, &hfail,
                          [&](const Row& r, std::string* buf) {
                            VisitEstimateKey(
                                r, rcols, buf, *m, m,
                                m->correlated_hash ? &hll : nullptr,
                                m->hash_threshold, &hfail, nullptr, nullptr);
                          })
           .ok()) {
    m->sampling_failed = true;
    return;
  }
  if (hfail) {
    BuildJoinKeyFrequencyMaps(right, rcols, single_int, composite_int, false,
                              m);
    m->hashed_fallback = true;
    return;
  }
  size_t distinct = 0, singletons = 0;
  const bool cs = !m->correlated_hash && m->build_stride > 1;
  auto cmap = [&](const auto& mp) {
    distinct = mp.size();
    if (cs) {
      singletons = static_cast<size_t>(
          rg::count_if(mp, [](const auto& kv) { return kv.second == 1; }));
    }
  };
  if (m->single_int || m->hashed_key) {
    distinct = m->single_int_frequencies.Size();
    if (cs) {
      m->single_int_frequencies.ForEach(
          [&](int64_t, const size_t& c) { singletons += c == 1 ? 1U : 0U; });
    }
  } else if (m->composite_int) {
    cmap(m->int_frequencies);
  } else {
    cmap(m->frequencies);
  }
  if (m->correlated_hash) {
    m->distinct_keys_est = SaturatingRoundToSize(
        hll.Est(m->sampled_non_null_rows), m->sampled_non_null_rows);
  } else if (m->build_stride == 1 || m->sampled_non_null_rows == 0) {
    m->distinct_keys_est = distinct;
  } else {
    const double sc = Dbl(tot) / Dbl(std::max<size_t>(1, m->sampled_rows));
    const double sr = Dbl(singletons) / Dbl(m->sampled_non_null_rows);
    const double ndv = Dbl(distinct) * (1.0 + std::max(0.0, sc - 1.0) * sr);
    m->distinct_keys_est = std::max(
        distinct, SaturatingRoundToSize(
                      ndv, SaturatingRoundToSize(
                               Dbl(m->sampled_non_null_rows) * sc, tot)));
  }
}

size_t ProbeJoinEstimate(const Relation& left, const std::vector<slot_t>& lcols,
                         const FreqMaps& m) {
  if (m.sampling_failed) {
    return kMaxSz;
  }
  const size_t lrows = left.TotalRows();
  if (lrows == 0 || m.total_rows == 0 || m.sampled_non_null_rows == 0) {
    return 0;
  }
  const size_t mx = SaturatingMul(lrows, m.total_rows);
  const bool sp = left.HasSpill();
  size_t ps = 1;
  if (!LegacyPlannerEnabled() &&
      (m.correlated_hash || lrows > JoinEstimateExactLimit(sp))) {
    if (sp && lrows > kSpillSampleTarget) {
      ps = CeilDiv(lrows, kSpillSampleTarget);
    } else if (!sp && (!m.correlated_hash || lrows > kCorrelatedHashScanCap)) {
      ps = MakeOddStride(lrows, kLargeStrideSampleTarget);
    }
  }
  const uint64_t thr = m.correlated_hash ? m.hash_threshold
                                         : std::numeric_limits<uint64_t>::max();
  EstHll lhll;
  size_t raw = 0, mp = 0, sampled = 0, nn = 0;
  if (!SampleEstimateKeys(
           left, lcols, ps, std::min(lrows, CeilDiv(lrows, ps)), &sampled, &nn,
           nullptr,
           [&](const Row& r, std::string* buf) {
             VisitEstimateKey(
                 r, lcols, buf, m, nullptr,
                 (m.correlated_hash || m.build_stride > 1) ? &lhll : nullptr,
                 thr, nullptr, &raw, &mp);
           })
           .ok()) {
    return kMaxSz;
  }
  if (nn == 0) {
    return 0;
  }
  if (!m.correlated_hash && m.build_stride == 1 && ps == 1) {
    return std::min(raw, mx);
  }
  const double bs = m.correlated_hash
                        ? (1.0 / std::max(m.hash_sample_rate, 1e-9))
                        : (m.build_stride == 1
                               ? 1.0
                               : Dbl(m.total_rows) /
                                     Dbl(std::max<size_t>(1, m.sampled_rows)));
  const double p_sc =
      ps == 1 ? 1.0 : Dbl(lrows) / Dbl(std::max<size_t>(1, sampled));
  if (!m.correlated_hash && m.build_stride == 1) {
    return SaturatingRoundToSize(Dbl(raw) * p_sc, mx);
  }
  const double tot_sc = bs * p_sc;
  const double r_nn =
      Dbl(m.sampled_non_null_rows) * (m.correlated_hash ? 1.0 : bs);
  const double l_nn = Dbl(nn) * p_sc, l_ndv_s = lhll.Est(nn);
  double l_ndv = l_ndv_s;
  if (ps > 1) {
    const double ur =
        std::clamp((l_ndv_s / std::max(1.0, Dbl(nn)) - 0.5) * 2.0, 0.0, 1.0);
    l_ndv = std::min(l_nn, l_ndv_s * (1.0 + std::max(0.0, p_sc - 1.0) * ur));
  }
  const double cont =
      (l_nn * r_nn) / std::max({1.0, Dbl(m.distinct_keys_est), l_ndv});
  const double sig =
      m.correlated_hash
          ? (m.hash_sample_rate / std::max(1.0, p_sc)) * std::min(l_nn, r_nn)
          : cont / std::max(1.0, tot_sc);
  if (raw == 0) {
    return sig < (m.correlated_hash ? 16.0 : 10.0)
               ? std::max<size_t>(1, SaturatingRoundToSize(cont, mx))
               : 0;
  }
  return std::max<size_t>(
      1, SaturatingRoundToSize(
             (mp <= 2 && sig < 4.0) ? cont : Dbl(raw) * tot_sc, mx));
}

struct JoinEstimatePrep {
  Opt<size_t> trivial;
  std::vector<slot_t> lcols, rcols;
  bool single_int{false}, composite_int{false}, allow_hashed{false};
};

JoinEstimatePrep PrepareJoinEstimate(const Relation& l, const Relation& r,
                                     const std::vector<Expr>& preds) {
  JoinEstimatePrep p;
  auto keys = EqualityKeys(l.schema, r.schema, preds);
  const bool had = !keys.empty();
  std::erase_if(keys, [](const EqualityKey& k) {
    return k.left_offset != 0 || k.right_offset != 0;
  });
  if (keys.empty()) {
    p.trivial = had ? std::max(l.TotalRows(), r.TotalRows())
                    : SaturatingMul(l.TotalRows(), r.TotalRows());
    return p;
  }
  std::vector<std::pair<slot_t, slot_t>> pairs;
  pairs.reserve(keys.size());
  for (const EqualityKey& k : keys) {
    pairs.emplace_back(k.right, k.left);
  }
  rg::sort(pairs);
  for (const auto& [rc, lc] : pairs) {
    p.rcols.push_back(rc);
    p.lcols.push_back(lc);
  }
  p.single_int = SameSingleIntegerJoinKey(l.schema, p.lcols, r.schema, p.rcols);
  p.composite_int = CompositeIntJoinKey(l.schema, p.lcols, r.schema, p.rcols);
  p.allow_hashed = !p.single_int && EligibleHashedEstimateSchema(
                                        l.schema, p.lcols, r.schema, p.rcols);
  return p;
}

size_t PartitionBucket(uint64_t h, size_t parts, uint64_t salt) {
  return static_cast<size_t>((salt == 0 ? h : SplitMix64Finalizer(h ^ salt)) %
                             parts);
}

}  // namespace

size_t EstimateJoinRows(const Relation& left, const Relation& right,
                        const std::vector<Expr>& predicates) {
  const auto p = PrepareJoinEstimate(left, right, predicates);
  if (p.trivial) {
    return *p.trivial;
  }
  FreqMaps m;
  BuildJoinKeyFrequencyMaps(right, p.rcols, p.single_int, p.composite_int,
                            p.allow_hashed, &m);
  return ProbeJoinEstimate(left, p.lcols, m);
}

size_t EstimateJoinRowsCached(
    const Relation& left, const Relation& cand,
    const std::vector<Expr>& predicates,
    std::unordered_map<const Relation*, std::vector<FreqMaps>>* cache) {
  const auto p = PrepareJoinEstimate(left, cand, predicates);
  if (p.trivial) {
    return *p.trivial;
  }
  auto& entries = (*cache)[&cand];
  for (const FreqMaps& e : entries) {
    if (e.single_int == p.single_int && e.right_columns == p.rcols &&
        (!e.hashed_key ? (e.composite_int == p.composite_int &&
                          (!p.allow_hashed || e.hashed_fallback))
                       : p.allow_hashed)) {
      return ProbeJoinEstimate(left, p.lcols, e);
    }
  }
  entries.emplace_back();
  BuildJoinKeyFrequencyMaps(cand, p.rcols, p.single_int, p.composite_int,
                            p.allow_hashed, &entries.back());
  return ProbeJoinEstimate(left, p.lcols, entries.back());
}

size_t SpillPartitionOfSalted(const std::string& key, size_t partitions,
                              uint64_t salt) {
  return partitions == 0 ? 0
                         : PartitionBucket(platform::StableHashBytes(key),
                                           partitions, salt);
}

size_t SpillPartitionOfSalted(int64_t key, size_t partitions, uint64_t salt) {
  if (partitions == 0) {
    return 0;
  }
  const uint64_t be = htobe64(static_cast<uint64_t>(key));
  return PartitionBucket(platform::StableHashBytes(std::string_view(
                             reinterpret_cast<const char*>(&be), sizeof(be))),
                         partitions, salt);
}

size_t SpillPartitionOf(const std::string& key, size_t partitions) {
  return SpillPartitionOfSalted(key, partitions, 0);
}
size_t SpillPartitionOf(int64_t key, size_t partitions) {
  return SpillPartitionOfSalted(key, partitions, 0);
}

namespace {

struct HybridJoinBuckets {
  bool is_int{false};
  slot_t int_col{0};
  const std::vector<slot_t>* str_cols{nullptr};
  std::string* scratch{nullptr};
  std::unordered_multimap<int64_t, const Row*> ints{};
  std::unordered_multimap<std::string, const Row*> strs{};
  void Build(const std::vector<Row>& rows) {
    if (is_int) {
      ints.reserve(rows.size());
      for (const Row& r : rows) {
        ints.emplace(IntegerJoinKey(r, int_col), &r);
      }
    } else {
      strs.reserve(rows.size());
      for (const Row& r : rows) {
        EncodeNullSafeJoinKeyInto(r, *str_cols, scratch);
        strs.emplace(*scratch, &r);
      }
    }
  }
  template <typename HitFn>
  bool Probe(const Row& probe_row, slot_t p_int_col,
             const std::vector<slot_t>& p_str_cols, std::string* p_scratch,
             HitFn&& on_hit) {
    auto walk = [&](const auto& map, const auto& key) {
      bool any = false;
      const auto [b, e] = map.equal_range(key);
      for (auto it = b; it != e; ++it) {
        any |= on_hit(*it->second);
      }
      return any;
    };
    if (is_int) {
      return walk(ints, IntegerJoinKey(probe_row, p_int_col));
    }
    EncodeNullSafeJoinKeyInto(probe_row, p_str_cols, p_scratch);
    return walk(strs, *p_scratch);
  }
  void Clear() {
    ints.clear();
    strs.clear();
  }
};

void AppendSpillChecked(SpillFile& file, const Row& row, Status* err) {
  if (const Status st = file.Append(row); !st.ok() && err->ok()) {
    *err = st;
  }
}

StatusOr<bool> LoadSpillRows(SpillFile::RowReader& reader, Row* pending,
                             bool* has_pending, size_t max_bytes,
                             bool allow_partial, std::vector<Row>* out,
                             QueryMemoryCharge* chg) {
  while (*has_pending) {
    const size_t rb = EstimateRowBytes(*pending) + 64;
    if (!out->empty() && chg->Bytes() + rb > max_bytes) {
      return allow_partial;
    }
    const bool take = chg->TryAdd(rb);
    if (!take && (!allow_partial || !out->empty())) {
      return false;
    }
    out->push_back(std::move(*pending));
    RETURN_IF_FAIL(reader.Next(pending, has_pending));
    if (!take) {
      return true;
    }
  }
  return true;
}

StatusOr<bool> LoadAllSpillRows(SpillFile& file, size_t max_bytes,
                                std::vector<Row>* out, QueryMemoryCharge* chg) {
  ASSIGN_OR_RETURN(SpillFile::RowReader, reader, file.OpenRowReader());
  Row pending;
  bool has_pending = false;
  RETURN_IF_FAIL(reader.Next(&pending, &has_pending));
  return LoadSpillRows(reader, &pending, &has_pending, max_bytes, false, out,
                       chg);
}

size_t HybridPartBudgetBytes(QueryMemoryBudget& b) {
  if (b.Unlimited()) {
    return size_t{1} << 30;
  }
  const size_t floor = std::min<size_t>(
      size_t{16} << 20, std::max<size_t>(size_t{4096}, b.Limit() / 4));
  return std::max<size_t>(floor, std::min(b.Remaining() / 2, b.Limit() / 4));
}

struct HybridJoinCtx {
  const std::vector<slot_t>& lcols;
  const std::vector<slot_t>& rcols;
  const std::function<bool(const Row&)>& matches;
  bool ljoin, rjoin, int_key;
  slot_t lcol, rcol;
  size_t* comparisons;
  QueryMemoryBudget& budget;
  Relation result;
  Row lnull, rnull;
  std::string lbuf, rbuf;

  size_t PartOf(const Row& row, bool is_l, size_t nparts, uint64_t salt) {
    if (int_key) {
      return SpillPartitionOfSalted(IntegerJoinKey(row, is_l ? lcol : rcol),
                                    nparts, salt);
    }
    std::string* buf = is_l ? &lbuf : &rbuf;
    EncodeNullSafeJoinKeyInto(row, is_l ? lcols : rcols, buf);
    return SpillPartitionOfSalted(*buf, nparts, salt);
  }
  HybridJoinBuckets MakeBuckets(bool right_build) {
    return {.is_int = int_key,
            .int_col = right_build ? rcol : lcol,
            .str_cols = right_build ? &rcols : &lcols,
            .scratch = right_build ? &rbuf : &lbuf,
            .ints = {},
            .strs = {}};
  }
  void EmitPad(const Row& row, bool pad_right) {
    result.AddRow(pad_right ? ConcatRows(row, rnull) : ConcatRows(lnull, row));
  }
  bool TryEmitPair(const Row& lr, const Row& rr, const std::vector<Row>& bvec,
                   std::vector<char>* matched) {
    ++(*comparisons);
    Row combined = ConcatRows(lr, rr);
    if (!matches(combined)) {
      return false;
    }
    if (matched != nullptr && !bvec.empty()) {
      if (const auto idx = static_cast<size_t>(&rr - bvec.data());
          idx < matched->size()) {
        (*matched)[idx] = 1;
      }
    }
    result.AddRow(std::move(combined));
    return true;
  }
  void EmitUnmatchedRight(const std::vector<Row>& rrows,
                          const std::vector<char>& flags) {
    if (!rjoin) {
      return;
    }
    for (size_t i = 0; i < rrows.size(); ++i) {
      if (i >= flags.size() || flags[i] == 0) {
        EmitPad(rrows[i], false);
      }
    }
  }
  Status ProbeRightSlice(const std::vector<Row>& rrows, SpillFile& lp,
                         std::vector<char>* lmatched, bool emit_l_unmatched) {
    std::vector<char> pmatched(rjoin ? rrows.size() : 0, 0);
    HybridJoinBuckets b = MakeBuckets(true);
    b.Build(rrows);
    size_t lidx = 0;
    RETURN_IF_FAIL(lp.ForEachRow([&](const Row& lr) {
      const bool hit = b.Probe(lr, lcol, lcols, &lbuf, [&](const Row& rr) {
        return TryEmitPair(lr, rr, rrows, rjoin ? &pmatched : nullptr);
      });
      if (hit && lmatched != nullptr && lidx < lmatched->size()) {
        (*lmatched)[lidx] = 1;
      } else if (!hit && emit_l_unmatched) {
        EmitPad(lr, true);
      }
      ++lidx;
    }));
    EmitUnmatchedRight(rrows, pmatched);
    return Status::kSuccess;
  }
  StatusOr<bool> TryInnerLeftBuild(SpillFile& lp, SpillFile& rp,
                                   size_t b_bytes) {
    if (ljoin || rjoin || lp.Count() * 4 >= rp.Count()) {
      return false;
    }
    std::vector<Row> lrows;
    QueryMemoryCharge chg;
    ASSIGN_OR_RETURN(bool, loaded, LoadAllSpillRows(lp, b_bytes, &lrows, &chg));
    if (!loaded) {
      return false;
    }
    lp = SpillFile{};
    HybridJoinBuckets b = MakeBuckets(false);
    b.Build(lrows);
    RETURN_IF_FAIL(rp.ForEachRow([&](const Row& rr) {
      b.Probe(rr, rcol, rcols, &rbuf, [&](const Row& lr) {
        return TryEmitPair(lr, rr, lrows, nullptr);
      });
    }));
    rp = SpillFile{};
    return true;
  }
  Status ProbeChunkedSkew(SpillFile& lp, SpillFile& rp) {
    const size_t b_bytes = HybridPartBudgetBytes(budget);
    ASSIGN_OR_RETURN(bool, swapped, TryInnerLeftBuild(lp, rp, b_bytes));
    if (swapped) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(SpillFile::RowReader, reader, rp.OpenRowReader());
    Row pending;
    bool has_pending = false;
    RETURN_IF_FAIL(reader.Next(&pending, &has_pending));
    std::vector<char> lmatched;
    bool need_lm = false;
    for (size_t ci = 0; has_pending; ++ci) {
      std::vector<Row> chunk;
      QueryMemoryCharge chg;
      ASSIGN_OR_RETURN(bool, ok,
                       LoadSpillRows(reader, &pending, &has_pending, b_bytes,
                                     true, &chunk, &chg));
      (void)ok;
      if (ci == 0 && ljoin && has_pending) {
        need_lm = true;
        lmatched.assign(lp.Count(), 0);
      }
      RETURN_IF_FAIL(ProbeRightSlice(chunk, lp, need_lm ? &lmatched : nullptr,
                                     ljoin && !need_lm));
    }
    if (need_lm) {
      size_t idx = 0;
      RETURN_IF_FAIL(lp.ForEachRow([&](const Row& lr) {
        if (idx < lmatched.size() && lmatched[idx] == 0) {
          EmitPad(lr, true);
        }
        ++idx;
      }));
    }
    lp = SpillFile{};
    rp = SpillFile{};
    return Status::kSuccess;
  }
  Status SplitSide(SpillFile& src, bool is_l, uint64_t salt,
                   std::vector<SpillFile>& dst) {
    Status err = Status::kSuccess;
    RETURN_IF_FAIL(src.ForEachRow([&](const Row& row) {
      AppendSpillChecked(dst[PartOf(row, is_l, dst.size(), salt)], row, &err);
    }));
    RETURN_IF_FAIL(err);
    src = SpillFile{};
    return Status::kSuccess;
  }
  Status ProbePartition(SpillFile& lp, SpillFile& rp, size_t depth) {
    if (rp.Empty() || lp.Empty()) {
      auto pad = [&](SpillFile& f, bool pad_r, bool want) {
        return want && !f.Empty()
                   ? f.ForEachRow([&](const Row& r) { EmitPad(r, pad_r); })
                   : Status::kSuccess;
      };
      RETURN_IF_FAIL(pad(lp, true, ljoin && rp.Empty()));
      RETURN_IF_FAIL(pad(rp, false, rjoin && lp.Empty()));
      lp = {};
      rp = {};
      return Status::kSuccess;
    }
    const size_t pb = HybridPartBudgetBytes(budget);
    ASSIGN_OR_RETURN(bool, swapped, TryInnerLeftBuild(lp, rp, pb));
    if (swapped) {
      return Status::kSuccess;
    }
    std::vector<Row> rrows;
    QueryMemoryCharge chg;
    ASSIGN_OR_RETURN(bool, loaded, LoadAllSpillRows(rp, pb, &rrows, &chg));
    if (loaded) {
      rp = {};
      RETURN_IF_FAIL(ProbeRightSlice(rrows, lp, nullptr, ljoin));
      lp = {};
      return Status::kSuccess;
    }
    std::vector<Row>().swap(rrows);
    chg.ReleaseAll();
    if (depth >= 4 || rp.Count() < 256) {
      return ProbeChunkedSkew(lp, rp);
    }
    const size_t est = std::max<size_t>(rp.FileBytes(), rp.Count() * 128);
    const size_t ts = std::max<size_t>(pb / 2, size_t{4} << 20);
    const size_t nsub = std::clamp<size_t>((est + ts - 1) / ts, 4, 16);
    const uint64_t salt = (depth + 1) * 0x9e3779b97f4a7c15ULL;
    std::vector<SpillFile> sub_l(nsub), sub_r(nsub);
    RETURN_IF_FAIL(SplitSide(rp, false, salt, sub_r));
    RETURN_IF_FAIL(SplitSide(lp, true, salt, sub_l));
    size_t ner = 0;
    for (size_t p = 0; p < nsub; ++p) {
      RETURN_IF_FAIL(sub_l[p].FinishWriting());
      RETURN_IF_FAIL(sub_r[p].FinishWriting());
      ner += !sub_r[p].Empty() ? 1U : 0U;
    }
    for (size_t p = 0; p < nsub; ++p) {
      if (sub_l[p].Empty() && sub_r[p].Empty()) {
        sub_l[p] = {};
        sub_r[p] = {};
      } else if (ner <= 1 && !sub_l[p].Empty() && !sub_r[p].Empty()) {
        RETURN_IF_FAIL(ProbeChunkedSkew(sub_l[p], sub_r[p]));
      } else {
        RETURN_IF_FAIL(ProbePartition(sub_l[p], sub_r[p], depth + 1));
      }
    }
    return Status::kSuccess;
  }
};

}  // namespace

StatusOr<Relation> HybridHashJoin(
    Relation left, Relation right, const std::vector<slot_t>& left_columns,
    const std::vector<slot_t>& right_columns,
    const std::function<bool(const Row&)>& matches, bool left_join,
    size_t* join_comparisons, bool null_safe, bool right_join) {
  size_t build_est = 0;
  if (right.HasSpill() || right.HasVirtualNullRowsOnly()) {
    build_est = SaturatingMul(right.TotalRows(), 128);
  } else {
    for (const Row& r : right.InMemoryRows()) {
      build_est += EstimateRowBytes(r) + 64;
    }
  }
  const size_t nparts = HybridPartitionCount(build_est);
  QueryMemoryBudget& budget = QueryMemoryBudget::Global();
  const bool ik = !null_safe && !right_join &&
                  SingleIntegerJoinKey(left.schema, left_columns) &&
                  SingleIntegerJoinKey(right.schema, right_columns);
  HybridJoinCtx ctx{
      .lcols = left_columns,
      .rcols = right_columns,
      .matches = matches,
      .ljoin = left_join,
      .rjoin = right_join,
      .int_key = ik,
      .lcol = ik ? left_columns[0] : slot_t{0},
      .rcol = ik ? right_columns[0] : slot_t{0},
      .comparisons = join_comparisons,
      .budget = budget,
      .result = Relation(left.runtime()),
      .lnull = Row{std::vector<Value>(left.schema.ColumnCount())},
      .rnull = Row{std::vector<Value>(right.schema.ColumnCount())},
      .lbuf = {},
      .rbuf = {}};
  ctx.result.schema = left.schema + right.schema;
  std::vector<Row> res_r;
  QueryMemoryCharge res_chg;
  std::vector<char> res_m;
  std::vector<SpillFile> lparts(nparts), rparts(nparts);
  RETURN_IF_FAIL(left.FinishSpill());
  RETURN_IF_FAIL(right.FinishSpill());
  const size_t rcap =
      budget.Unlimited()
          ? kMaxSz
          : std::max<size_t>(size_t{8} << 20, std::min(budget.Limit() / 4,
                                                       budget.Remaining() / 2));
  Status serr = Status::kSuccess;
  RETURN_IF_FAIL(right.ForEachRow([&](const Row& r) {
    if (!null_safe && !right_join && HasNullKey(r, right_columns)) {
      return;
    }
    const size_t p = ctx.PartOf(r, false, nparts, 0), nb = EstimateRowBytes(r);
    if (p == 0 && res_chg.Bytes() + nb <= rcap && res_chg.TryAdd(nb)) {
      res_r.push_back(r);
      if (right_join) {
        res_m.push_back(0);
      }
    } else {
      AppendSpillChecked(rparts[p], r, &serr);
    }
  }));
  RETURN_IF_FAIL(serr);
  right.ResetContents();
  HybridJoinBuckets rb = ctx.MakeBuckets(true);
  rb.Build(res_r);
  RETURN_IF_FAIL(left.ForEachRow([&](const Row& lr) {
    if (!null_safe && HasNullKey(lr, left_columns)) {
      if (left_join) {
        ctx.EmitPad(lr, true);
      }
      return;
    }
    const size_t p = ctx.PartOf(lr, true, nparts, 0);
    if (p == 0 && rparts[0].Empty()) {
      const bool hit =
          rb.Probe(lr, ctx.lcol, left_columns, &ctx.lbuf, [&](const Row& rr) {
            return ctx.TryEmitPair(lr, rr, res_r,
                                   right_join ? &res_m : nullptr);
          });
      if (!hit && left_join) {
        ctx.EmitPad(lr, true);
      }
    } else {
      AppendSpillChecked(lparts[p], lr, &serr);
    }
  }));
  RETURN_IF_FAIL(serr);
  left.ResetContents();
  rb.Clear();
  if (!rparts[0].Empty()) {
    for (const Row& r : res_r) {
      RETURN_IF_FAIL(rparts[0].Append(r));
    }
  } else {
    ctx.EmitUnmatchedRight(res_r, res_m);
  }
  std::vector<Row>().swap(res_r);
  res_chg.ReleaseAll();
  for (size_t p = 0; p < nparts; ++p) {
    RETURN_IF_FAIL(lparts[p].FinishWriting());
    RETURN_IF_FAIL(rparts[p].FinishWriting());
    RETURN_IF_FAIL(ctx.ProbePartition(lparts[p], rparts[p], 0));
  }
  RETURN_IF_FAIL(ctx.result.FinishSpill());
  RETURN_IF_FAIL(ctx.result.GetStatus());
  return std::move(ctx.result);
}

bool ShouldHybridJoin(const Relation& left, const Relation& right) {
  if (left.HasSpill() || right.HasSpill()) {
    return true;
  }
  auto bytes = [](const Relation& rel) -> size_t {
    const auto rows = rel.InMemoryRows();
    const size_t chg = rel.HasSharedRowsOnly() ? rel.shared_rows->reserved_bytes
                                               : rel.ChargedBytes();
    if (chg >= rows.size() * 16) {
      return chg;
    }
    size_t tot = 0;
    for (const Row& r : rows) {
      tot += EstimateRowBytes(r);
    }
    return tot;
  };
  return PreferHybridHashJoin(SaturatingAdd(
      bytes(left), SaturatingAdd(bytes(right), right.TotalRows() * 64)));
}

}  // namespace tinylamb::relational_detail
