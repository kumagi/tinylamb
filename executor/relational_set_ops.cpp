/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/relational_set_ops.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <optional>
#include <unordered_map>

#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "executor/detail/columnar_table.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/interval.hpp"

namespace tinylamb::relational_detail {
namespace {
namespace R = std::ranges;
using VT = ValueType;
using Enc = ColumnarColumn::Encoding;
using SOK = SetOperationKind;
using RowPair = std::pair<uint32_t, uint32_t>;
using std::optional;
using std::span;
using std::vector;

constexpr size_t kMaxSetValueDepth = 64;
constexpr uint64_t kNullCellHash = 0x9e3779b97f4a7c15ULL;

inline uint64_t MixSetHash(uint64_t h) noexcept {
  h = SplitMix64Finalizer(h);
  return h == 0 ? 1 : h;
}
size_t SetValueHash(const Value& v,
                    size_t d = 0) {  // NOLINT(misc-no-recursion)
  if (v.IsNull() || d >= kMaxSetValueDepth) {
    return v.IsNull() ? kNullCellHash : std::hash<Value>{}(v);
  }
  if (v.type == VT::kVarChar) {
    if (!v.IsInterval()) {
      return HashFoldedForCollation(v.value.varchar_value);
    }
    if (const auto p = IntervalValue::TryParse(v.value.varchar_value);
        p.HasValue()) {
      size_t s = 0;
      for (int64_t x : {p.Value().months, p.Value().days, p.Value().nanos}) {
        s = HashCombine64(s, std::hash<int64_t>{}(x));
      }
      return s;
    }
    return std::hash<Value>{}(v);
  }
  if (v.type == VT::kArray) {
    size_t s = std::hash<Value>{}(Value::Array({}, v.ArrayElementSqlType()));
    for (const Value& el : v.ArrayElements()) {
      s = HashCombine64(s, SetValueHash(el, d + 1));
    }
    return s;
  }
  if (v.type == VT::kStruct) {
    size_t s = 0x517cc1b727220a95ULL ^ v.StructFields().size();
    for (const auto& f : v.StructFields()) {
      s = HashCombine64(s, SetValueHash(f.second, d + 1));
    }
    return s;
  }
  return std::hash<Value>{}(v);
}
bool SetValueEqual(const Value& a, const Value& b,  // NOLINT(misc-no-recursion)
                   size_t d = 0) {
  if (a.IsNull() || b.IsNull() || d >= kMaxSetValueDepth) {
    return (a.IsNull() || b.IsNull()) ? (a.IsNull() && b.IsNull())
                                      : (CompareForOrderBy(a, b) == 0);
  }
  if (a.type == VT::kStruct && b.type == VT::kStruct) {
    return R::equal(a.StructFields(), b.StructFields(),
                    [&](const auto& x, const auto& y) {
                      return SetValueEqual(x.second, y.second, d + 1);
                    });
  }
  if (a.type == VT::kArray && b.type == VT::kArray) {
    return Value::Array({}, a.ArrayElementSqlType()) ==
               Value::Array({}, b.ArrayElementSqlType()) &&
           R::equal(a.ArrayElements(), b.ArrayElements(),
                    [&](const Value& x, const Value& y) {
                      return SetValueEqual(x, y, d + 1);
                    });
  }
  return EqualUnderCollation(a, b);
}
uint64_t HashSetRow(const Row& row) {
  size_t s = row.values_.size();
  for (const Value& v : row.values_) {
    s = HashCombine64(s, SetValueHash(v));
  }
  return MixSetHash(s);
}
bool SetRowsEqual(const Row& a, const Row& b) {
  return R::equal(a.values_, b.values_, [](const Value& x, const Value& y) {
    return x.type == y.type && SetValueEqual(x, y);
  });
}
optional<size_t> SetChargeBytes(size_t rows) {
  return rows > (SIZE_MAX - 1024) / 64 ? std::nullopt
                                       : optional<size_t>((rows * 64) + 1024);
}
bool IsUnsafeSetCell(const Value& v) {
  return v.type == VT::kArray || v.type == VT::kStruct ||
         v.type == VT::kNumeric || v.IsCaseInsensitive();
}
Status RunTasks(size_t n, auto&& fn) {
  if (n <= 1) {
    fn(size_t{0});
    return Status::kSuccess;
  }
  return RunParallelTasks(n, fn);
}
bool RunPartitionTasks(size_t n, auto&& fn) {
  return RunTasks(n, fn) == Status::kSuccess;
}
Status FilterResidentRows(Relation& left, span<const Row> right_rows,
                          bool inter, bool all, bool check_timeout) {
  using Ref = std::pair<size_t, uint64_t>;
  struct Slot {
    size_t row{SIZE_MAX}, count{0};
    uint64_t hash{0};
    uint8_t emitted{0};
  };
  const size_t nl = left.rows.size(), total_in = nl + right_rows.size();
  const size_t workers =
      total_in >= 16384 ? ParallelWorkerCount(total_in / 16384) : 1;
  const size_t parts =
      workers > 1 ? std::min<size_t>(
                        64, std::bit_ceil(std::max<size_t>(2, workers * 4)))
                  : 1;
  vector<vector<Ref>> lb(workers * parts), rb(workers * parts);
  for (auto& b : lb) {
    b.reserve(std::max<size_t>(8, nl / lb.size()));
  }
  std::atomic<bool> timed{false};
  auto check_to = [&]() {
    const bool bad =
        check_timeout &&
        Transaction::CheckThreadStatementTimeout() != Status::kSuccess;
    if (bad) {
      timed.store(true, std::memory_order_relaxed);
    }
    return bad;
  };
  auto run_checked = [&](auto&& fn) -> Status {
    RETURN_IF_FAIL(RunTasks(workers, fn));
    return timed.load(std::memory_order_relaxed)
               ? Transaction::CheckThreadStatementTimeout()
               : Status::kSuccess;
  };
  auto scatter = [&](span<const Row> rows, size_t w, vector<vector<Ref>>& b) {
    const size_t beg = rows.size() * w / workers;
    const size_t end = rows.size() * (w + 1) / workers;
    for (size_t i = beg; i < end && (((i - beg) & 4095U) != 0U || !check_to());
         ++i) {
      const uint64_t h = HashSetRow(rows[i]);
      b[(w * parts) + ((h >> 32) & (parts - 1))].emplace_back(i, h);
    }
  };
  RETURN_IF_FAIL(run_checked([&](size_t w) {
    scatter(right_rows, w, rb);
    scatter(left.rows, w, lb);
  }));
  vector<uint8_t> keep(nl, 0);
  std::atomic<size_t> next_p{0};
  RETURN_IF_FAIL(run_checked([&](size_t) {
    vector<Slot> slots;
    for (size_t p = next_p.fetch_add(1, std::memory_order_relaxed);
         p < parts && !check_to();
         p = next_p.fetch_add(1, std::memory_order_relaxed)) {
      size_t tl = 0, tr = 0;
      for (size_t w = 0; w < workers; ++w) {
        tl += lb[(w * parts) + p].size();
        tr += rb[(w * parts) + p].size();
      }
      auto each = [&](const auto& bs, auto fn) {
        for (size_t w = 0; w < workers; ++w) {
          for (const Ref& it : bs[(w * parts) + p]) {
            fn(it);
          }
        }
      };
      if (tl == 0 || (tr == 0 && inter)) {
        continue;
      }
      if (tr == 0 && all) {
        each(lb, [&](const Ref& it) { keep[it.first] = 1; });
        continue;
      }
      const size_t cap = std::bit_ceil(
          std::max<size_t>(8, (tr + ((!all && !inter) ? tl : 0)) * 2));
      slots.assign(cap, Slot{});
      auto probe = [&](uint64_t h, auto eq) -> Slot& {
        size_t pos = h & (cap - 1);
        while (slots[pos].row != SIZE_MAX &&
               !(slots[pos].hash == h && eq(slots[pos]))) {
          pos = (pos + 1) & (cap - 1);
        }
        return slots[pos];
      };
      each(rb, [&](const Ref& it) {
        Slot& s = probe(it.second, [&](const Slot& x) {
          return SetRowsEqual(right_rows[x.row], right_rows[it.first]);
        });
        s = (s.row == SIZE_MAX) ? Slot{it.first, 1, it.second, 0}
                                : Slot{s.row, s.count + 1, s.hash, 0};
      });
      each(lb, [&](const Ref& it) {
        Slot& s = probe(it.second, [&](const Slot& x) {
          const Row& ex = (x.emitted && x.count == 0) ? left.rows[x.row]
                                                      : right_rows[x.row];
          return SetRowsEqual(ex, left.rows[it.first]);
        });
        if (inter) {
          if (s.row != SIZE_MAX && s.count != 0 && (all || !s.emitted)) {
            all ? --s.count : (s.emitted = 1);
            keep[it.first] = 1;
          }
        } else if (s.row == SIZE_MAX) {
          s = all ? s : Slot{it.first, 0, it.second, 1};
          keep[it.first] = 1;
        } else if (all) {
          s.count == 0 ? (keep[it.first] = 1) : --s.count;
        }
      });
    }
  }));
  size_t out = 0;
  for (size_t i = 0; i < nl; ++i) {
    if (keep[i] != 0U && out++ != i) {
      left.rows[out - 1] = std::move(left.rows[i]);
    }
  }
  left.rows.resize(out);
  return Status::kSuccess;
}
void NormalizeSetSchemaTypes(Relation* target, span<const VT> ct,
                             span<const uint8_t> cu = {},
                             span<const uint8_t> ci = {}, bool keep_meta = true,
                             bool promote_double = false) {
  const size_t n = target->schema.ColumnCount();
  vector<Column> updated;
  updated.reserve(n);
  bool changed = false;
  for (size_t c = 0; c < n; ++c) {
    Column col = target->schema.GetColumn(c);
    const bool upd =
        c < ct.size() &&
        (promote_double ? ct[c] == VT::kDouble
                        : (col.Type() == VT::kNull && ct[c] != VT::kNull));
    if (upd) {
      keep_meta ? col.SetType(ct[c])
                : static_cast<void>(
                      col = Column(col.Name(), ct[c], col.GetConstraint()));
      col.SetUnsigned(!cu.empty() && cu[c] != 0);
      if (!ci.empty()) {
        col.SetInterval(ci[c] != 0);
      }
      changed = true;
    }
    updated.push_back(std::move(col));
  }
  if (changed) {
    target->schema = keep_meta
                         ? Schema(target->schema.Name(), std::move(updated),
                                  target->schema.KeyColumnIndex(),
                                  target->schema.SchemaVersion())
                         : Schema(target->schema.Name(), std::move(updated));
  }
}
bool InspectSetTable(const ColumnarTable* tbl, size_t ncols, span<VT> ct,
                     span<uint8_t> cu, span<uint8_t> ci, span<uint8_t> seen,
                     span<uint8_t> all_null, size_t* out_rows, bool all_types) {
  for (size_t k = 0; tbl != nullptr && k < tbl->chunks.size(); ++k) {
    const ColumnarChunk& ch = tbl->chunks[k];
    if (ch.rows == 0) {
      continue;
    }
    if (ch.columns.size() != ncols) {
      return false;
    }
    if (out_rows != nullptr) {
      *out_rows += ch.rows;
    }
    for (size_t c = 0; c < ncols; ++c) {
      const ColumnarColumn& col = ch.columns[c];
      if (!col.is_uniform ||
          (!all_types && (col.is_interval ||
                          (col.type != VT::kNull && col.type != VT::kInt64 &&
                           col.type != VT::kDate && col.type != VT::kDouble &&
                           col.type != VT::kVarChar)))) {
        return false;
      }
      if ((col.encoding == Enc::kConstant && col.const_is_null) ||
          (!all_types && col.type == VT::kNull)) {
        continue;
      }
      if (!all_null.empty()) {
        all_null[c] = 0;
      }
      if (!(all_types ? (seen[c] != 0) : (ct[c] != VT::kNull))) {
        ct[c] = col.type;
        cu[c] = col.is_unsigned ? 1 : 0;
        if (all_types) {
          seen[c] = 1;
          ci[c] = col.is_interval ? 1 : 0;
        }
      } else if (ct[c] != col.type || (cu[c] != 0) != col.is_unsigned ||
                 (all_types && (ci[c] != 0) != col.is_interval)) {
        return false;
      }
    }
  }
  return true;
}
}  // namespace

bool NormalizeMovableSetRelations(span<Relation*> inputs) {
  if (R::any_of(inputs,
                [](const Relation* in) {
                  return in->HasColumnarOnly() &&
                         !QueryMemoryBudget::Global().CanReserve(
                             in->TotalRows() * 128);
                }) ||
      R::any_of(inputs, [](Relation* in) {
        return !in->EnsureRowsMaterialized().ok() || in->HasSpill();
      })) {
    return false;
  }
  size_t rows = 0, width = 0;
  for (const Relation* in : inputs) {
    width = (rows == 0 && !in->rows.empty()) ? in->rows.front().Count() : width;
    rows += in->rows.size();
  }
  bool uniform =
      width > 0 && R::all_of(inputs, [width](const Relation* in) {
        return in->uniform_cell_types && in->schema.ColumnCount() == width;
      });
  for (size_t i = 0; uniform && i < width; ++i) {
    const VT t = inputs[0]->schema.GetColumn(i).Type();
    uniform = t != VT::kNull && R::all_of(inputs, [i, t](const Relation* in) {
                const Column& c = in->schema.GetColumn(i);
                return c.Type() == t && (t != VT::kDouble || !c.IsUnsigned());
              });
  }
  if (rows == 0 || uniform) {
    return true;
  }
  struct Summary {
    vector<VT> types;
    bool promote{false}, valid{true};
  };
  auto merge = [](Summary& s, size_t i, VT t) {
    VT& cm = s.types[i];
    if (t == VT::kNull || t == cm) {
      return;
    }
    if (cm == VT::kNull) {
      cm = t;
    } else if ((cm == VT::kInt64 && t == VT::kDouble) ||
               (cm == VT::kDouble && t == VT::kInt64)) {
      cm = VT::kDouble;
      s.promote = true;
    } else {
      s.valid = false;
    }
  };
  const size_t workers = ParallelWorkerCount(rows / 32768);
  vector<Summary> sums(workers, {.types = vector<VT>(width, VT::kNull)});
  auto for_slice = [&](size_t w, auto fn) {
    for (Relation* in : inputs) {
      const size_t end = in->rows.size() * (w + 1) / workers;
      for (size_t r = in->rows.size() * w / workers; r < end; ++r) {
        if (!fn(in->rows[r])) {
          return;
        }
      }
    }
  };
  if (!RunParallelTasks(workers, [&](size_t w) {
         auto& s = sums[w];
         for_slice(w, [&](const Row& row) {
           s.valid = s.valid && row.Count() == width;
           for (size_t i = 0; s.valid && i < width; ++i) {
             merge(s, i, row[i].type);
           }
           return s.valid;
         });
       }).ok()) {
    return false;
  }
  Summary comb{.types = vector<VT>(width, VT::kNull)};
  for (const auto& s : sums) {
    comb.valid = comb.valid && s.valid;
    comb.promote |= s.promote;
    for (size_t i = 0; comb.valid && i < width; ++i) {
      merge(comb, i, s.types[i]);
    }
  }
  if (!comb.valid) {
    return false;
  }
  const auto& types = comb.types;
  if (comb.promote) {
    if (!RunParallelTasks(workers, [&](size_t w) {
           for_slice(w, [&](Row& row) {
             for (size_t i = 0; i < width; ++i) {
               if (types[i] == VT::kDouble && row[i].type == VT::kInt64 &&
                   !row[i].IsNull()) {
                 const int64_t iv = row[i].value.int_value;
                 row[i] =
                     Value(row[i].IsUnsigned()
                               ? static_cast<double>(static_cast<uint64_t>(iv))
                               : static_cast<double>(iv));
               }
             }
             return true;
           });
         }).ok()) {
      return false;
    }
    for (Relation* in : inputs) {
      NormalizeSetSchemaTypes(in, types, {}, {}, true, true);
    }
  }
  if (R::all_of(types, [](VT t) { return t != VT::kNull; })) {
    for (Relation* in : inputs) {
      bool ok = !in->HasSpill() && in->schema.ColumnCount() == width;
      for (size_t i = 0; ok && i < width; ++i) {
        ok = in->schema.GetColumn(i).Type() == types[i];
      }
      in->uniform_cell_types = in->uniform_cell_types || ok;
    }
  }
  return true;
}

bool NormalizeMovableSetInputs(Relation& left, Relation& right) {
  std::array<Relation*, 2> inputs{&left, &right};
  return NormalizeMovableSetRelations(inputs);
}

optional<QueryMemoryCharge> ResidentSetCharge(const Relation& left,
                                              const Relation& right) {
  const auto bytes = left.TotalRows() <= SIZE_MAX - right.TotalRows()
                         ? SetChargeBytes(left.TotalRows() + right.TotalRows())
                         : std::nullopt;
  if (!bytes || !QueryMemoryBudget::Global().CanReserve(*bytes)) {
    return std::nullopt;
  }
  for (const Relation* rel : {&left, &right}) {
    vector<size_t> cols;
    for (size_t c = 0; rel->uniform_cell_types && c < rel->schema.ColumnCount();
         ++c) {
      const VT t = rel->schema.GetColumn(c).Type();
      if (t == VT::kVarChar || t == VT::kArray || t == VT::kStruct ||
          t == VT::kNumeric || t == VT::kNull) {
        cols.push_back(c);
      }
    }
    if (rel->rows.empty() || (rel->uniform_cell_types && cols.empty())) {
      continue;
    }
    const size_t workers =
        (left.rows.size() + right.rows.size() >= 16384)
            ? ParallelWorkerCount(std::max<size_t>(1, rel->rows.size() / 16384))
            : 1;
    std::atomic<bool> unsafe{false};
    const bool ok = RunPartitionTasks(workers, [&](size_t w) {
      const size_t end = rel->rows.size() * (w + 1) / workers;
      for (size_t r = rel->rows.size() * w / workers;
           r < end && !unsafe.load(std::memory_order_relaxed); ++r) {
        const auto& vs = rel->rows[r].values_;
        auto col_bad = [&](size_t c) {
          return c < vs.size() && IsUnsafeSetCell(vs[c]);
        };
        if (rel->uniform_cell_types ? R::any_of(cols, col_bad)
                                    : R::any_of(vs, IsUnsafeSetCell)) {
          unsafe.store(true, std::memory_order_relaxed);
        }
      }
    });
    if (!ok || unsafe.load(std::memory_order_relaxed)) {
      return std::nullopt;
    }
  }
  return optional<QueryMemoryCharge>(std::in_place, *bytes);
}

Status DistinctResidentRows(Relation& relation) {
  return relation.rows.size() <= 1
             ? Status::kSuccess
             : FilterResidentRows(relation, {}, false, false, true);
}

Status ReduceResidentRows(Relation& left, const Relation& right,
                          SetOperationKind operation) {
  const bool all =
      operation == SOK::kIntersectAll || operation == SOK::kExceptAll;
  const bool inter =
      operation == SOK::kIntersect || operation == SOK::kIntersectAll;
  if (left.rows.empty() || (right.rows.empty() && !inter && all)) {
    return Status::kSuccess;
  }
  if (right.rows.empty() && inter) {
    left.rows.clear();
    return Status::kSuccess;
  }
  return FilterResidentRows(left, right.rows, inter, all, right.rows.empty());
}

bool TryConcatenateColumnarUnionAll(Relation& left, Relation& right) {
  const size_t ncols = left.schema.ColumnCount();
  if (left.HasSpill() || right.HasSpill() ||
      right.schema.ColumnCount() != ncols ||
      (!left.HasColumnarOnly() && !right.HasColumnarOnly())) {
    return false;
  }
  auto merge_counters = [&]() {
    left.hash_joins += right.hash_joins;
    left.hybrid_hash_joins += right.hybrid_hash_joins;
    left.in_memory_hash_joins += right.in_memory_hash_joins;
    left.nested_loop_joins += right.nested_loop_joins;
    left.join_comparisons += right.join_comparisons;
    left.peak_intermediate_rows =
        std::max(left.peak_intermediate_rows, right.peak_intermediate_rows);
    return true;
  };
  if (right.TotalRows() == 0) {
    return left.HasColumnarOnly() && merge_counters();
  }
  if (left.TotalRows() == 0 && right.HasColumnarOnly()) {
    vector<VT> ct(ncols);
    vector<uint8_t> cu(ncols), ci(ncols);
    for (size_t c = 0; c < ncols; ++c) {
      const Column& lc = left.schema.GetColumn(c);
      const Column& rc = right.schema.GetColumn(c);
      if (rc.Type() != VT::kNull && lc.Type() != VT::kNull &&
          (lc.Type() != rc.Type() || lc.IsUnsigned() != rc.IsUnsigned() ||
           lc.IsInterval() != rc.IsInterval())) {
        return false;
      }
      ct[c] = rc.Type();
      cu[c] = rc.IsUnsigned() ? 1 : 0;
      ci[c] = rc.IsInterval() ? 1 : 0;
    }
    NormalizeSetSchemaTypes(&left, ct, cu, ci, false);
    left.SetColumnarTable(std::move(right.columnar), right.uniform_cell_types);
    return merge_counters();
  }
  if (!left.HasColumnarOnly() || !right.HasColumnarOnly()) {
    return false;
  }
  vector<VT> ct(ncols, VT::kNull);
  vector<uint8_t> cu(ncols, 0), ci(ncols, 0), seen(ncols, 0);
  if (!InspectSetTable(left.columnar.get(), ncols, ct, cu, ci, seen, {},
                       nullptr, true) ||
      !InspectSetTable(right.columnar.get(), ncols, ct, cu, ci, seen, {},
                       nullptr, true)) {
    return false;
  }
  auto merged = std::make_shared<ColumnarTable>();
  merged->chunks.reserve(left.columnar->chunks.size() +
                         right.columnar->chunks.size());
  merged->keepalives.reserve(left.columnar->keepalives.size() +
                             right.columnar->keepalives.size());
  for (const ColumnarTable* src : {left.columnar.get(), right.columnar.get()}) {
    for (const auto& owner : src->keepalives) {
      if (owner != nullptr) {
        merged->keepalives.push_back(owner);
      }
    }
    for (const auto& ch : src->chunks) {
      if (ch.rows == 0) {
        continue;
      }
      ColumnarChunk dst = ch;
      for (size_t c = 0; c < ncols; ++c) {
        auto& col = dst.columns[c];
        if (seen[c] != 0U && col.encoding == Enc::kConstant &&
            col.const_is_null &&
            (col.type != ct[c] || col.is_unsigned != (cu[c] != 0) ||
             col.is_interval != (ci[c] != 0))) {
          col.type = ct[c];
          col.is_unsigned = cu[c] != 0;
          col.is_interval = ci[c] != 0;
          col.has_null = (ct[c] != VT::kNull);
        }
      }
      if (!merged->TryAppendChunk(std::move(dst))) {
        return false;
      }
    }
  }
  NormalizeSetSchemaTypes(&left, ct, cu, ci, false);
  left.SetColumnarTable(std::move(merged), true);
  return merge_counters();
}

namespace {
inline uint64_t HashInt(int64_t v) noexcept {
  return MixSetHash(static_cast<uint64_t>(v) ^ 0x243f6a8885a308d3ULL);
}
inline uint64_t HashDouble(double d) noexcept {
  return MixSetHash((std::isnan(d)
                         ? 0x7ff8000000000000ULL
                         : (d == 0.0 ? 0ULL : std::bit_cast<uint64_t>(d))) ^
                    0x13198a2e03707344ULL);
}
inline uint64_t HashStr(std::string_view sv) noexcept {
  return MixSetHash(std::hash<std::string_view>{}(sv) ^ 0x517cc1b727220a95ULL);
}
inline uint64_t MixCellHash(uint64_t h, uint64_t ch) noexcept {
  return MixSetHash(h ^ (ch + kNullCellHash + (h << 6U) + (h >> 2U)));
}
inline bool IsConstNullCol(const ColumnarColumn& c) noexcept {
  return c.type == VT::kNull ||
         (c.encoding == Enc::kConstant && c.const_is_null);
}
inline bool ResolveNonNull(const ColumnarColumn& col, size_t r,
                           const ColumnarColumn** leaf, size_t* lr) noexcept {
  if (col.encoding == Enc::kGathered) {
    return col.ResolveLeaf(r, leaf, lr) && (*leaf)->type != VT::kNull;
  }
  *leaf = &col;
  *lr = r;
  return col.type != VT::kNull && !col.NonGatheredIsNull(r);
}
struct DictHashCache {
  struct Key {
    const LSTableColumnDictionary* d{nullptr};
    VT vt{VT::kNull};
    bool operator==(const Key&) const noexcept = default;
  };
  struct Hash {
    size_t operator()(const Key& k) const noexcept {
      return reinterpret_cast<uintptr_t>(k.d) ^
             (static_cast<size_t>(k.vt) * kNullCellHash);
    }
  };
  std::unordered_map<Key, vector<uint64_t>, Hash> map;
  Key last_k{};
  const vector<uint64_t>* last{nullptr};
  const vector<uint64_t>& Get(const LSTableColumnDictionary* d, VT vt) {
    const Key k{.d = d, .vt = vt};
    if (k == last_k && last != nullptr) [[likely]] {
      return *last;
    }
    auto it = map.find(k);
    if (it == map.end()) {
      vector<uint64_t> hs;
      auto fill = [&](size_t n, auto fn) {
        hs.resize(n);
        for (size_t i = 0; i < n; ++i) {
          hs[i] = fn(i);
        }
      };
      if (vt == VT::kVarChar) {
        fill(d->StringEntryCount(),
             [&](size_t i) { return HashStr(d->StringEntryAt(i)); });
      } else if (vt == VT::kDouble) {
        const auto es = d->DoubleEntries();
        fill(es.size(), [&](size_t i) { return HashDouble(es[i]); });
      } else {
        const auto es = d->IntEntries();
        fill(es.size(), [&](size_t i) { return HashInt(es[i]); });
      }
      it = map.emplace(k, std::move(hs)).first;
    }
    last_k = k;
    return *(last = &it->second);
  }
};
inline bool EqualCell(const ColumnarColumn* a, size_t ra,
                      const ColumnarColumn* b, size_t rb, VT vt) noexcept {
  if (a->encoding == Enc::kDictionary && b->encoding == Enc::kDictionary &&
      a->dict != nullptr && a->dict == b->dict) {
    if (a->DictCodeAt(ra) == b->DictCodeAt(rb)) {
      return true;
    }
    if (vt == VT::kVarChar && a->dict->bytewise_equality) {
      return false;
    }
  }
  if (vt == VT::kInt64 || vt == VT::kDate) {
    return a->IntAt(ra) == b->IntAt(rb);
  }
  if (vt == VT::kDouble) {
    const double da = a->DoubleAt(ra), db = b->DoubleAt(rb);
    return da == db || (std::isnan(da) && std::isnan(db));
  }
  return vt != VT::kVarChar || a->StringAt(ra) == b->StringAt(rb);
}
struct ColumnarSetMeta {
  size_t ncols{0}, total_chunks{0}, total_rows{0};
  vector<VT> ct;
  vector<uint8_t> cu, all_null;
  vector<size_t> rows;
};
bool InspectColumnarInputs(span<Relation*> inputs, ColumnarSetMeta* m) {
  m->ncols = inputs.empty() ? 0 : inputs[0]->schema.ColumnCount();
  m->ct.assign(m->ncols, VT::kNull);
  m->cu.assign(m->ncols, 0);
  m->all_null.assign(inputs.size() * m->ncols, 1);
  m->rows.assign(inputs.size(), 0);
  for (size_t i = 0; m->ncols > 0 && i < inputs.size(); ++i) {
    const Relation* rel = inputs[i];
    const size_t nc = rel->columnar ? rel->columnar->chunks.size() : 0;
    if (rel->HasSpill() || !rel->rows.empty() || rel->HasSharedRowsOnly() ||
        rel->schema.ColumnCount() != m->ncols ||
        m->total_chunks > (1U << 31) - 1 - nc ||
        !InspectSetTable(rel->columnar.get(), m->ncols, m->ct, m->cu, {}, {},
                         {m->all_null.data() + (i * m->ncols), m->ncols},
                         &m->rows[i], false) ||
        m->total_rows > SIZE_MAX - m->rows[i]) {
      return false;
    }
    m->total_chunks += nc;
    m->total_rows += m->rows[i];
  }
  return m->ncols > 0;
}
class ColumnarSetHashTable {
 public:
  struct Ref {
    uint64_t hash;
    uint32_t ci, ri;
  };
  struct Entry {
    uint64_t hash;
    uint32_t ci, ri, count;
  };
  struct Slot {
    uint32_t hi{0}, ep1{0};
  };
  ColumnarSetHashTable(span<const ColumnarChunk* const> chunks,
                       span<const VT> ct, size_t expected)
      : chunks_(chunks), ct_(ct) {
    slots_.resize(std::bit_ceil(std::max<size_t>(16, (expected * 2) + 8)));
    entries_.reserve(expected);
  }
  std::pair<Entry*, bool> Insert(const Ref& ref) {
    if (entries_.size() * 2 >= slots_.size()) {
      vector<Slot> next(slots_.size() * 2);
      const size_t mask = next.size() - 1;
      for (const Slot& s : slots_) {
        if (s.ep1 != 0) {
          size_t idx = Probe(entries_[s.ep1 - 1].hash, mask);
          while (next[idx].ep1 != 0) {
            idx = (idx + 1) & mask;
          }
          next[idx] = s;
        }
      }
      slots_ = std::move(next);
    }
    const size_t idx = FindSlot(ref);
    if (slots_[idx].ep1 != 0) {
      return {&entries_[slots_[idx].ep1 - 1], false};
    }
    const auto ei = static_cast<uint32_t>(entries_.size());
    entries_.push_back({ref.hash, ref.ci, ref.ri, 1});
    slots_[idx] = {.hi = static_cast<uint32_t>(ref.hash >> 32U), .ep1 = ei + 1};
    return {&entries_[ei], true};
  }
  Entry* Find(const Ref& ref) {
    const uint32_t ep1 = slots_[FindSlot(ref)].ep1;
    return ep1 == 0 ? nullptr : &entries_[ep1 - 1];
  }

 private:
  static size_t Probe(uint64_t h, size_t mask) noexcept {
    return static_cast<size_t>((h >> 6U) ^ (h >> 32U) ^ h) & mask;
  }
  [[nodiscard]] size_t FindSlot(const Ref& ref) const noexcept {
    const size_t mask = slots_.size() - 1;
    const auto tag = static_cast<uint32_t>(ref.hash >> 32U);
    size_t idx = Probe(ref.hash, mask);
    while (slots_[idx].ep1 != 0) {
      const Entry& e = entries_[slots_[idx].ep1 - 1];
      if (slots_[idx].hi == tag && e.hash == ref.hash &&
          RowsEqual(ref.ci, ref.ri, e.ci, e.ri)) {
        break;
      }
      idx = (idx + 1) & mask;
    }
    return idx;
  }
  [[nodiscard]] bool RowsEqual(uint32_t ca, uint32_t ra, uint32_t cb,
                               uint32_t rb) const noexcept {
    for (size_t c = 0; c < ct_.size(); ++c) {
      if (ct_[c] == VT::kNull) {
        continue;
      }
      const ColumnarColumn *la = nullptr, *lb = nullptr;
      size_t lra = 0, lrb = 0;
      const bool na = !ResolveNonNull(chunks_[ca]->columns[c], ra, &la, &lra);
      const bool nb = !ResolveNonNull(chunks_[cb]->columns[c], rb, &lb, &lrb);
      if (na != nb || (!na && !EqualCell(la, lra, lb, lrb, ct_[c]))) {
        return false;
      }
    }
    return true;
  }
  span<const ColumnarChunk* const> chunks_;
  span<const VT> ct_;
  vector<Slot> slots_;
  vector<Entry> entries_;
};
inline uint64_t HashCell(const ColumnarColumn* leaf, size_t lr, VT vt,
                         DictHashCache* dc) {
  if (leaf->encoding == Enc::kDictionary && leaf->dict != nullptr &&
      (vt == VT::kInt64 || vt == VT::kDate || vt == VT::kDouble ||
       vt == VT::kVarChar)) {
    const uint32_t code = leaf->DictCodeAt(lr);
    const auto& hs = dc->Get(leaf->dict, vt);
    if (code < hs.size()) [[likely]] {
      return hs[code];
    }
  }
  return (vt == VT::kInt64 || vt == VT::kDate)
             ? HashInt(leaf->IntAt(lr))
             : (vt == VT::kDouble
                    ? HashDouble(leaf->DoubleAt(lr))
                    : (vt == VT::kVarChar ? HashStr(leaf->StringAt(lr))
                                          : kNullCellHash));
}
void HashColumnarSlice(const ColumnarChunk& chunk, uint32_t begin, uint32_t end,
                       span<const VT> ct, DictHashCache* dc,
                       vector<uint64_t>* row_hashes) {
  const size_t n = end - begin;
  row_hashes->assign(n, kNullCellHash);
  uint64_t* hr = row_hashes->data();
  for (size_t c = 0; c < ct.size(); ++c) {
    const VT vt = ct[c];
    if (vt == VT::kNull) {
      for (size_t i = 0; i < n; ++i) {
        hr[i] = MixSetHash(hr[i] ^ kNullCellHash);
      }
      continue;
    }
    const ColumnarColumn& col = chunk.columns[c];
    const uint8_t* nulls = (col.has_null && !col.nulls.empty())
                               ? col.nulls.data() + begin
                               : nullptr;
    auto mix = [&](auto fn) {
      for (size_t i = 0; i < n; ++i) {
        hr[i] = MixCellHash(hr[i], fn(i));
      }
    };
    auto mix_n = [&](auto fn) {
      if (nulls == nullptr) {
        mix(fn);
      } else {
        mix([&](size_t i) { return nulls[i] ? kNullCellHash : fn(i); });
      }
    };
    if (IsConstNullCol(col) || col.encoding == Enc::kConstant) {
      const uint64_t ch =
          IsConstNullCol(col) ? kNullCellHash : HashCell(&col, 0, vt, dc);
      mix([ch](size_t) { return ch; });
    } else if (col.encoding == Enc::kFlat &&
               (vt == VT::kInt64 || vt == VT::kDate)) {
      const int64_t* v = col.ints.data() + begin;
      mix_n([v](size_t i) { return HashInt(v[i]); });
    } else if (col.encoding == Enc::kFlat && vt == VT::kDouble) {
      const double* v = col.doubles.data() + begin;
      mix_n([v](size_t i) { return HashDouble(v[i]); });
    } else if (col.encoding == Enc::kFlat && vt == VT::kVarChar) {
      const std::string_view* v = col.strings.data() + begin;
      mix_n([v](size_t i) { return HashStr(v[i]); });
    } else if (col.encoding == Enc::kDictionary && col.dict != nullptr) {
      const auto& hs = dc->Get(col.dict, vt);
      mix_n([&](size_t i) {
        const uint32_t code = col.DictCodeAt(begin + i);
        return (code != ColumnarColumn::kNullDictCode && code < hs.size())
                   ? hs[code]
                   : kNullCellHash;
      });
    } else {
      mix([&](size_t i) {
        const ColumnarColumn* leaf = nullptr;
        size_t lr = 0;
        return ResolveNonNull(col, begin + i, &leaf, &lr)
                   ? HashCell(leaf, lr, vt, dc)
                   : kNullCellHash;
      });
    }
  }
}

template <auto Vec, auto At>
void FillMaterializedColumn(const vector<ColumnarChunk>& chunks, size_t c,
                            span<const RowPair> refs, uint8_t mode,
                            ColumnarColumn& dst) {
  auto& vec = dst.*Vec;
  using T = typename std::remove_reference_t<decltype(vec)>::value_type;
  vec.resize(refs.size());
  T* __restrict__ out = vec.data();
  if (mode == 1) {
    for (size_t i = 0; i < refs.size(); ++i) {
      out[i] = (chunks[refs[i].first].columns[c].*Vec)[refs[i].second];
    }
    return;
  }
  auto mark_null = [&](size_t i) {
    if (!dst.has_null) {
      dst.has_null = true;
      dst.nulls.assign(refs.size(), 0);
    }
    dst.nulls[i] = 1;
    out[i] = T{};
  };
  for (size_t i = 0; i < refs.size(); ++i) {
    const auto [ci, ri] = refs[i];
    const ColumnarColumn& sc = chunks[ci].columns[c];
    if (mode == 2) {
      if (sc.has_null && !sc.nulls.empty() && sc.nulls[ri] != 0) [[unlikely]] {
        mark_null(i);
      } else {
        out[i] = (sc.*Vec)[ri];
      }
    } else {
      const ColumnarColumn* leaf = nullptr;
      size_t lr = 0;
      if (ResolveNonNull(sc, ri, &leaf, &lr)) [[likely]] {
        out[i] = (leaf->*At)(lr);
      } else {
        mark_null(i);
      }
    }
  }
}
bool AppendMaterializedSide(const std::shared_ptr<const ColumnarTable>& src_tbl,
                            vector<vector<RowPair>>& part_refs,
                            span<const uint8_t> all_null, span<const VT> ct,
                            span<const uint8_t> cu, ColumnarTable* out_table) {
  size_t total = 0;
  for (const auto& r : part_refs) {
    total += r.size();
  }
  if (total == 0) {
    return true;
  }
  vector<RowPair> flat;
  flat.reserve(total);
  for (auto& r : part_refs) {
    flat.insert(flat.end(), r.begin(), r.end());
    vector<RowPair>{}.swap(r);
  }
  // 0 = ResolveNonNull + *At, 1 = flat non-null, 2 = flat nullable.
  vector<uint8_t> modes(ct.size(), 0);
  for (size_t c = 0; !src_tbl->chunks.empty() && c < ct.size(); ++c) {
    const VT vt = ct[c];
    if (all_null[c] != 0U || vt == VT::kNull) {
      continue;
    }
    bool ok = true, nulls = false;
    for (const ColumnarChunk& ch : src_tbl->chunks) {
      if (ch.rows == 0) {
        continue;
      }
      const ColumnarColumn& sc = ch.columns[c];
      if (!sc.IsFlat() || !sc.is_uniform || sc.type != vt) {
        ok = false;
        break;
      }
      nulls |= sc.has_null;
    }
    modes[c] = ok ? (nulls ? 2 : 1) : 0;
  }
  const size_t nchunks =
      (flat.size() + kColumnarChunkRows - 1) / kColumnarChunkRows;
  vector<ColumnarChunk> out_chunks(nchunks);
  std::atomic<bool> any_vc{false};
  auto fill = [&](size_t bi) {
    const size_t off = bi * kColumnarChunkRows;
    const span<const RowPair> refs(
        flat.data() + off, std::min(kColumnarChunkRows, flat.size() - off));
    ColumnarChunk out;
    out.rows = refs.size();
    out.columns.resize(ct.size());
    bool vc = false;
    for (size_t c = 0; c < ct.size(); ++c) {
      const VT vt = ct[c];
      ColumnarColumn& dst = out.columns[c];
      if (all_null[c] != 0U || vt == VT::kNull) {
        dst.SetConstantNull(vt, cu[c] != 0, false, refs.size());
        continue;
      }
      dst.Init(vt, cu[c] != 0, false, 0);
      if (vt == VT::kInt64 || vt == VT::kDate) {
        FillMaterializedColumn<&ColumnarColumn::ints, &ColumnarColumn::IntAt>(
            src_tbl->chunks, c, refs, modes[c], dst);
      } else if (vt == VT::kDouble) {
        FillMaterializedColumn<&ColumnarColumn::doubles,
                               &ColumnarColumn::DoubleAt>(src_tbl->chunks, c,
                                                          refs, modes[c], dst);
      } else if (vt == VT::kVarChar) {
        vc = true;
        FillMaterializedColumn<&ColumnarColumn::strings,
                               &ColumnarColumn::StringAt>(src_tbl->chunks, c,
                                                          refs, modes[c], dst);
      }
    }
    if (vc) {
      out.keepalives.push_back(src_tbl);
      any_vc.store(true, std::memory_order_relaxed);
    }
    out_chunks[bi] = std::move(out);
  };
  if (total < 4096 || nchunks <= 1 || !RunParallelTasks(nchunks, fill).ok()) {
    any_vc.store(false, std::memory_order_relaxed);
    for (size_t bi = 0; bi < nchunks; ++bi) {
      fill(bi);
    }
  }
  if (any_vc.load(std::memory_order_relaxed)) {
    out_table->AppendKeepalive(src_tbl);
  }
  for (ColumnarChunk& ch : out_chunks) {
    if (!out_table->TryAppendChunk(std::move(ch))) {
      return false;
    }
  }
  return true;
}
struct WorkerBuckets {
  vector<vector<ColumnarSetHashTable::Ref>> g0, g1;
};
bool HashIntoPartitions(span<const ColumnarChunk* const> chunks,
                        size_t split_idx, span<const VT> ct, size_t num_parts,
                        vector<WorkerBuckets>* workers,
                        bool union_distinct = false) {
  struct Slice {
    uint32_t ci, begin, end;
  };
  constexpr uint32_t kMaxSlice = 4096;
  vector<Slice> slices;
  slices.reserve(chunks.size());
  for (uint32_t ci = 0; ci < chunks.size(); ++ci) {
    const auto n = static_cast<uint32_t>(chunks[ci]->rows);
    for (uint32_t b = 0; b < n; b += kMaxSlice) {
      slices.push_back({ci, b, std::min(b + kMaxSlice, n)});
    }
  }
  const size_t mask = num_parts - 1;
  const size_t nw =
      num_parts == 1 ? 1
                     : std::max<size_t>(1, ParallelWorkerCount(slices.size()));
  workers->assign(nw, {});
  // Size both groups unconditionally (empty right relation still reads g1[p]).
  for (auto& wb : *workers) {
    wb.g0.resize(num_parts);
    wb.g1.resize(num_parts);
  }
  return RunPartitionTasks(nw, [&](size_t wid) {
    DictHashCache dc;
    auto& wb = (*workers)[wid];
    vector<uint64_t> hs;
    hs.reserve(kMaxSlice);
    for (size_t s = wid; s < slices.size(); s += nw) {
      const Slice& sl = slices[s];
      HashColumnarSlice(*chunks[sl.ci], sl.begin, sl.end, ct, &dc, &hs);
      auto& dst = sl.ci < split_idx ? wb.g0 : wb.g1;
      const uint32_t cnt = sl.end - sl.begin;
      optional<ColumnarSetHashTable> local;
      if (union_distinct && cnt >= 256) {
        uint64_t occ = 0;
        for (size_t i = 0; i < 64; ++i) {
          occ |= uint64_t{1} << (hs[i * cnt / 64] & 63);
        }
        if (std::popcount(occ) <= 24) {
          local.emplace(chunks, ct, 64);
        }
      }
      for (uint32_t i = 0; i < cnt; ++i) {
        const ColumnarSetHashTable::Ref ref{
            .hash = hs[i], .ci = sl.ci, .ri = sl.begin + i};
        if (!local || local->Insert(ref).second) {
          dst[ref.hash & mask].push_back(ref);
        }
      }
    }
  });
}
bool AcquireSetCharge(size_t total_rows, optional<QueryMemoryCharge>* out) {
  if (total_rows == 0) {
    return true;
  }
  const auto bytes = SetChargeBytes(total_rows);
  if (!bytes) {
    return false;
  }
  if (QueryMemoryBudget::Global().CanReserve(*bytes)) {
    out->emplace(*bytes);
    return true;
  }
  return Relation::HasAmpleMemoryBudget();
}
bool FinishColumnarSet(span<Relation*> inputs, const ColumnarSetMeta& m,
                       std::shared_ptr<ColumnarTable> out,
                       bool replace = true) {
  Relation* head = inputs[0];
  for (size_t i = 1; i < inputs.size(); ++i) {
    CopyExecutionStats(head, *inputs[i]);
  }
  NormalizeSetSchemaTypes(head, m.ct, m.cu);
  head->using_columns.reset();
  if (replace) {
    head->SetColumnarTable(std::move(out), true);
  } else {
    head->uniform_cell_types = true;
  }
  for (size_t i = 1; i < inputs.size(); ++i) {
    inputs[i]->ReleaseCharge();
  }
  return true;
}
bool MaterializeAndFinish(span<Relation*> inputs, const ColumnarSetMeta& m,
                          vector<vector<vector<RowPair>>>& by_in) {
  auto out = std::make_shared<ColumnarTable>();
  for (size_t i = 0; i < inputs.size(); ++i) {
    if (inputs[i]->columnar &&
        !AppendMaterializedSide(inputs[i]->columnar, by_in[i],
                                {m.all_null.data() + (i * m.ncols), m.ncols},
                                m.ct, m.cu, out.get())) {
      return false;
    }
  }
  return FinishColumnarSet(inputs, m, std::move(out));
}
}  // namespace

bool TryColumnarSetOperation(Relation& left, Relation& right,
                             SetOperationKind operation) {
  std::array<Relation*, 2> pair{&left, &right};
  if (operation == SOK::kUnion) {
    return TryColumnarMultiUnion(pair);
  }
  ColumnarSetMeta m;
  optional<QueryMemoryCharge> charge;
  if (!InspectColumnarInputs(pair, &m) ||
      !AcquireSetCharge(m.total_rows, &charge)) {
    return false;
  }
  const bool inter =
      operation == SOK::kIntersect || operation == SOK::kIntersectAll;
  const bool exc = operation == SOK::kExcept || operation == SOK::kExceptAll;
  const bool all =
      operation == SOK::kIntersectAll || operation == SOK::kExceptAll;
  if ((inter && (m.rows[0] == 0 || m.rows[1] == 0)) ||
      (exc && m.rows[0] == 0)) {
    return FinishColumnarSet(pair, m, std::make_shared<ColumnarTable>());
  }
  if (exc && all && m.rows[1] == 0) {
    return FinishColumnarSet(pair, m, nullptr, false);
  }
  const uint32_t lcn =
      left.columnar ? static_cast<uint32_t>(left.columnar->chunks.size()) : 0U;
  vector<const ColumnarChunk*> chunks;
  chunks.reserve(m.total_chunks);
  for (Relation* rel : pair) {
    if (rel->columnar) {
      for (const ColumnarChunk& ch : rel->columnar->chunks) {
        chunks.push_back(&ch);
      }
    }
  }
  const size_t np = m.total_rows >= 8192 ? 64 : 1;
  vector<WorkerBuckets> workers;
  if (!HashIntoPartitions(chunks, lcn, m.ct, np, &workers)) {
    return false;
  }
  using Ref = ColumnarSetHashTable::Ref;
  vector<vector<vector<RowPair>>> by_in(2, vector<vector<RowPair>>(np));
  if (!RunPartitionTasks(np, [&](size_t p) {
        size_t pl = 0, pr = 0;
        for (const auto& wb : workers) {
          pl += wb.g0[p].size();
          pr += wb.g1[p].size();
        }
        auto each = [&](bool rs, auto&& fn) {
          for (const auto& wb : workers) {
            for (const Ref& ref : (rs ? wb.g1[p] : wb.g0[p])) {
              fn(ref);
            }
          }
        };
        auto& ol = by_in[0][p];
        if (!inter && !exc) {
          LOG(ERROR) << "TryColumnarSetOperation called with kUnionAll";
          return;
        }
        if (pl == 0 || (inter && pr == 0)) {
          return;
        }
        if (exc && all && pr == 0) {
          ol.reserve(pl);
          each(false, [&](const Ref& r) { ol.emplace_back(r.ci, r.ri); });
          return;
        }
        const bool br = inter ? (pr < pl) : true;
        ColumnarSetHashTable ht(chunks, m.ct,
                                inter ? (br ? pr : pl) : (all ? pr : pr + pl));
        each(br, [&](const Ref& ref) {
          if (const auto [e, ins] = ht.Insert(ref); !ins && all) {
            ++e->count;
          }
        });
        auto& dst = (inter && !br) ? by_in[1][p] : ol;
        const uint32_t sub = (inter && !br) ? lcn : 0U;
        each(!br, [&](const Ref& ref) {
          if (exc && !all) {
            if (ht.Insert(ref).second) {
              dst.emplace_back(ref.ci, ref.ri);
            }
          } else if (auto* e = ht.Find(ref); e != nullptr && e->count > 0) {
            --e->count;
            if (inter) {
              dst.emplace_back(ref.ci - sub, ref.ri);
            }
          } else if (exc) {
            dst.emplace_back(ref.ci, ref.ri);
          }
        });
      })) {
    return false;
  }
  vector<WorkerBuckets>{}.swap(workers);
  return MaterializeAndFinish(pair, m, by_in);
}

bool TryColumnarMultiUnion(span<Relation*> inputs) {
  ColumnarSetMeta m;
  optional<QueryMemoryCharge> charge;
  if (inputs.size() < 2 || !InspectColumnarInputs(inputs, &m) ||
      !AcquireSetCharge(m.total_rows, &charge)) {
    return false;
  }
  if (m.total_rows == 0) {
    return FinishColumnarSet(inputs, m, std::make_shared<ColumnarTable>());
  }
  vector<const ColumnarChunk*> chunks;
  vector<uint32_t> owner, local;
  chunks.reserve(m.total_chunks);
  owner.reserve(m.total_chunks);
  local.reserve(m.total_chunks);
  for (size_t i = 0; i < inputs.size(); ++i) {
    const ColumnarTable* tbl = inputs[i]->columnar.get();
    for (uint32_t ci = 0; tbl != nullptr && ci < tbl->chunks.size(); ++ci) {
      if (tbl->chunks[ci].rows != 0) {
        chunks.push_back(&tbl->chunks[ci]);
        owner.push_back(static_cast<uint32_t>(i));
        local.push_back(ci);
      }
    }
  }
  const size_t np = m.total_rows >= 8192 ? 64 : 1;
  vector<WorkerBuckets> workers;
  if (!HashIntoPartitions(chunks, chunks.size(), m.ct, np, &workers, true)) {
    return false;
  }
  vector<vector<vector<RowPair>>> by_in(inputs.size(),
                                        vector<vector<RowPair>>(np));
  if (!RunPartitionTasks(np, [&](size_t p) {
        size_t cnt = 0;
        for (const auto& wb : workers) {
          cnt += wb.g0[p].size();
        }
        if (cnt == 0) {
          return;
        }
        ColumnarSetHashTable ht(chunks, m.ct, cnt);
        for (const auto& wb : workers) {
          for (const auto& ref : wb.g0[p]) {
            if (ht.Insert(ref).second) {
              by_in[owner[ref.ci]][p].emplace_back(local[ref.ci], ref.ri);
            }
          }
        }
      })) {
    return false;
  }
  vector<WorkerBuckets>{}.swap(workers);
  return MaterializeAndFinish(inputs, m, by_in);
}

}  // namespace tinylamb::relational_detail
