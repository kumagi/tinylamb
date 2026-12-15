/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/relational_set_ops.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <optional>
#include <vector>

#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/interval.hpp"

namespace tinylamb::relational_detail {
namespace {
namespace R = std::ranges;
using VT = ValueType;
using SOK = SetOperationKind;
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

void PromoteDoubleColumns(Relation* target, span<const VT> ct) {
  const size_t n = target->schema.ColumnCount();
  vector<Column> updated;
  updated.reserve(n);
  bool changed = false;
  for (size_t c = 0; c < n; ++c) {
    Column col = target->schema.GetColumn(c);
    if (c < ct.size() && ct[c] == VT::kDouble) {
      col.SetType(VT::kDouble);
      col.SetUnsigned(false);
      changed = true;
    }
    updated.push_back(std::move(col));
  }
  if (changed) {
    target->schema =
        Schema(target->schema.Name(), std::move(updated),
               target->schema.KeyColumnIndex(), target->schema.SchemaVersion());
  }
}
}  // namespace

bool NormalizeMovableSetRelations(span<Relation*> inputs) {
  if (R::any_of(inputs,
                [](const Relation* in) {
                  return !in->HasSpill() && in->rows.empty() &&
                         in->TotalRows() > 0 &&
                         (in->TotalRows() > SIZE_MAX / 128 ||
                          !QueryMemoryBudget::Global().CanReserve(
                              in->TotalRows() * 128));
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
      PromoteDoubleColumns(in, types);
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
    const bool ok =
        RunTasks(workers, [&](size_t w) {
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
        }).ok();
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

bool TryConcatenateColumnarUnionAll(Relation& /*left*/, Relation& /*right*/) {
  return false;
}

bool TryColumnarSetOperation(Relation& /*left*/, Relation& /*right*/,
                             SetOperationKind /*op*/) {
  return false;
}

bool TryColumnarMultiUnion(span<Relation*> /*inputs*/) { return false; }

}  // namespace tinylamb::relational_detail
