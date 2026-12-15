/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/row_join_internal.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/unary_expression.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {
using namespace row_join_detail;

namespace {

struct ShiftedColumnTerm {
  ColumnName col;
  bool has_arith{false};
  bool is_sub{false};
  int64_t rhs_const{0};
};

struct ExtractedPredicateKey {
  size_t left_col{0};
  size_t right_col{0};
  bool null_safe{false};
  int64_t left_offset{0};
  int64_t right_offset{0};
  size_t pred_index{0};
  ValueType col_type{ValueType::kNull};
  bool has_arith{false};
  bool lhs_is_left{true};
  bool left_has_arith{false};
  bool left_is_sub{false};
  int64_t left_rhs_const{0};
  bool right_has_arith{false};
  bool right_is_sub{false};
  int64_t right_rhs_const{0};
  bool overflow_validated_clean{false};

  [[nodiscard]] EqualityKey ToEqualityKey() const {
    return EqualityKey{.left = left_col,
                       .right = right_col,
                       .null_safe = null_safe,
                       .left_offset = left_offset,
                       .right_offset = right_offset};
  }
};

bool ParseSignedInt64Constant(const Expression& expr, int64_t* out) {
  if (!expr) {
    return false;
  }
  const Value* vp = nullptr;
  bool neg = false;
  if (expr->Type() == TypeTag::kConstantValue) {
    vp = &expr->AsConstantValue().GetValue();
  } else if (expr->Type() == TypeTag::kUnaryExp) {
    const auto& u = expr->AsUnaryExpression();
    if (u.Op() == UnaryOperation::kMinus && u.Child() &&
        u.Child()->Type() == TypeTag::kConstantValue) {
      vp = &u.Child()->AsConstantValue().GetValue();
      neg = true;
    }
  }
  if (vp == nullptr || vp->IsNull() || vp->type != ValueType::kInt64 ||
      vp->IsUnsigned()) {
    return false;
  }
  if (neg && vp->value.int_value == std::numeric_limits<int64_t>::min()) {
    return false;
  }
  *out = neg ? -vp->value.int_value : vp->value.int_value;
  return true;
}

bool ParseShiftedColumnTerm(const Expression& expr, ShiftedColumnTerm* out) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    *out = ShiftedColumnTerm{.col = expr->AsColumnValue().GetColumnName(),
                             .has_arith = false,
                             .is_sub = false,
                             .rhs_const = 0};
    return true;
  }
  if (expr->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const BinaryExpression& b = expr->AsBinaryExpression();
  if (b.Op() == BinaryOperation::kAdd) {
    if (b.Left() && b.Left()->Type() == TypeTag::kColumnValue &&
        ParseSignedInt64Constant(b.Right(), &out->rhs_const)) {
      out->col = b.Left()->AsColumnValue().GetColumnName();
      out->has_arith = true;
      out->is_sub = false;
      return true;
    }
    if (b.Right() && b.Right()->Type() == TypeTag::kColumnValue &&
        ParseSignedInt64Constant(b.Left(), &out->rhs_const)) {
      out->col = b.Right()->AsColumnValue().GetColumnName();
      out->has_arith = true;
      out->is_sub = false;
      return true;
    }
    return false;
  }
  if (b.Op() == BinaryOperation::kSubtract && b.Left() &&
      b.Left()->Type() == TypeTag::kColumnValue &&
      ParseSignedInt64Constant(b.Right(), &out->rhs_const)) {
    out->col = b.Left()->AsColumnValue().GetColumnName();
    out->has_arith = true;
    out->is_sub = true;
    return true;
  }
  return false;
}

std::optional<ExtractedPredicateKey> TryExtractEqualityPredicate(
    const Schema& left, const Schema& right, const Expression& predicate,
    size_t pred_index) {
  if (!predicate || predicate->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const BinaryExpression& binary = predicate->AsBinaryExpression();
  const bool null_safe = binary.Op() == BinaryOperation::kIsNotDistinctFrom;
  if (!null_safe && binary.Op() != BinaryOperation::kEquals) {
    return std::nullopt;
  }
  ShiftedColumnTerm lhs_term, rhs_term;
  if (!ParseShiftedColumnTerm(binary.Left(), &lhs_term) ||
      !ParseShiftedColumnTerm(binary.Right(), &rhs_term)) {
    return std::nullopt;
  }
  const bool has_arith = lhs_term.has_arith || rhs_term.has_arith;
  if (null_safe && has_arith) {
    return std::nullopt;
  }
  const auto lhs_left = LocalColumnOffset(left, lhs_term.col);
  const auto lhs_right = LocalColumnOffset(right, lhs_term.col);
  const auto rhs_left = LocalColumnOffset(left, rhs_term.col);
  const auto rhs_right = LocalColumnOffset(right, rhs_term.col);
  const bool can_l_to_r = lhs_left.has_value() && rhs_right.has_value();
  const bool can_r_to_l = lhs_right.has_value() && rhs_left.has_value();
  if (can_l_to_r == can_r_to_l) {
    return std::nullopt;
  }
  const size_t left_col = can_l_to_r ? *lhs_left : *rhs_left;
  const size_t right_col = can_l_to_r ? *rhs_right : *lhs_right;
  const Column& lc = left.GetColumn(left_col);
  const Column& rc = right.GetColumn(right_col);
  if (lc.Type() != rc.Type() || lc.IsUnsigned() || rc.IsUnsigned()) {
    return std::nullopt;
  }
  if (has_arith && lc.Type() != ValueType::kInt64 &&
      lc.Type() != ValueType::kDate) {
    return std::nullopt;
  }
  const ShiftedColumnTerm& lside = can_l_to_r ? lhs_term : rhs_term;
  const ShiftedColumnTerm& rside = can_l_to_r ? rhs_term : lhs_term;
  if ((lside.is_sub &&
       lside.rhs_const == std::numeric_limits<int64_t>::min()) ||
      (rside.is_sub &&
       rside.rhs_const == std::numeric_limits<int64_t>::min())) {
    return std::nullopt;
  }
  return ExtractedPredicateKey{
      .left_col = left_col,
      .right_col = right_col,
      .null_safe = null_safe,
      .left_offset = lside.is_sub ? -lside.rhs_const : lside.rhs_const,
      .right_offset = rside.is_sub ? -rside.rhs_const : rside.rhs_const,
      .pred_index = pred_index,
      .col_type = lc.Type(),
      .has_arith = has_arith,
      .lhs_is_left = can_l_to_r,
      .left_has_arith = lside.has_arith,
      .left_is_sub = lside.is_sub,
      .left_rhs_const = lside.rhs_const,
      .right_has_arith = rside.has_arith,
      .right_is_sub = rside.is_sub,
      .right_rhs_const = rside.rhs_const,
      .overflow_validated_clean = false};
}

bool CheckScalarShift(int64_t val, ValueType col_type, bool is_sub,
                      int64_t rhs_const, Status* arithmetic_error) {
  if (col_type == ValueType::kInt64) {
    int64_t shifted = 0;
    const bool ov = is_sub ? __builtin_sub_overflow(val, rhs_const, &shifted)
                           : __builtin_add_overflow(val, rhs_const, &shifted);
    if (ov) {
      *arithmetic_error = StatusError(
          StatusCode::kIsInfinity,
          is_sub ? "integer overflow on '-'" : "integer overflow on '+'");
      return false;
    }
    return true;
  }
  if (col_type == ValueType::kDate) {
    const int64_t delta = is_sub ? -rhs_const : rhs_const;
    if (delta != 0) {
      auto shifted = TryAddDateIntervalDays(val, delta, "day");
      if (!shifted.HasValue()) {
        *arithmetic_error = shifted.GetStatus();
        return false;
      }
    }
    return true;
  }
  return false;
}

bool ValidateShiftedColumnDomain(const Relation& rel, size_t col,
                                 ValueType schema_type, bool has_arith,
                                 bool is_sub, int64_t rhs_const,
                                 Status* arithmetic_error) {
  if (rel.HasSpill()) {
    return false;
  }
  if (!has_arith && rel.uniform_cell_types && !rel.HasColumnarOnly()) {
    return true;
  }
  if (rel.HasColumnarOnly()) {
    if (!has_arith) {
      return rel.uniform_cell_types;
    }
    Value cell;
    for (const ColumnarChunk& ch : rel.columnar->chunks) {
      if (ch.rows == 0) {
        continue;
      }
      if (col >= ch.columns.size()) {
        return false;
      }
      const ColumnarColumn& cc = ch.columns[col];
      if (cc.is_uniform && cc.type == ValueType::kNull) {
        continue;
      }
      if (cc.is_uniform && cc.type == schema_type && !cc.is_unsigned) {
        if (cc.encoding == ColumnarColumn::Encoding::kConstant) {
          if (!cc.const_is_null &&
              !CheckScalarShift(cc.const_int, schema_type, is_sub, rhs_const,
                                arithmetic_error)) {
            return false;
          }
          continue;
        }
        if (cc.IsFlat() && cc.ints.size() >= ch.rows) {
          const bool has_nulls = cc.has_null && cc.nulls.size() >= ch.rows;
          for (size_t r = 0; r < ch.rows; ++r) {
            if ((!has_nulls || cc.nulls[r] == 0) &&
                !CheckScalarShift(cc.ints[r], schema_type, is_sub, rhs_const,
                                  arithmetic_error)) {
              return false;
            }
          }
          continue;
        }
      }
      for (size_t r = 0; r < ch.rows; ++r) {
        cc.WriteValueInto(r, &cell);
        if (!cell.IsNull() &&
            (cell.type != schema_type || cell.IsUnsigned() ||
             !CheckScalarShift(cell.value.int_value, schema_type, is_sub,
                               rhs_const, arithmetic_error))) {
          return false;
        }
      }
    }
    return true;
  }
  return std::ranges::all_of(rel.InMemoryRows(), [&](const Row& row) {
    if (col >= row.values_.size()) {
      return false;
    }
    const Value& v = row.values_[col];
    return v.IsNull() ||
           (v.type == schema_type && !v.IsUnsigned() &&
            (!has_arith ||
             CheckScalarShift(v.value.int_value, schema_type, is_sub, rhs_const,
                              arithmetic_error)));
  });
}

bool IsNonBiasedKeyElidable(const Schema& left, const Schema& right,
                            const EqualityKey& key, bool allow_binary_varchar) {
  if (key.null_safe || key.left_offset != 0 || key.right_offset != 0 ||
      key.left >= left.ColumnCount() || key.right >= right.ColumnCount()) {
    return false;
  }
  const Column& lc = left.GetColumn(key.left);
  const Column& rc = right.GetColumn(key.right);
  if (lc.Type() != rc.Type() || lc.IsUnsigned() || rc.IsUnsigned()) {
    return false;
  }
  if (lc.Type() == ValueType::kInt64 || lc.Type() == ValueType::kDate) {
    return true;
  }
  return allow_binary_varchar &&
         !::tinylamb::platform::EnvTruthy(
             "TINYLAMB_DISABLE_VARCHAR_KEY_ELISION") &&
         lc.Type() == ValueType::kVarChar && !lc.IsInterval() &&
         !rc.IsInterval() && lc.GetTextDomain() == rc.GetTextDomain();
}

}  // namespace

StatusOr<Relation> InnerJoin(TransactionContext& context, Relation left,
                             Relation right,
                             const std::vector<Expression>& predicates,
                             const Scope* outer, const CteMap& ctes) {
  const auto join_begin = std::chrono::steady_clock::now();
  Relation result(context.execution_runtime());
  result.schema = left.schema + right.schema;
  result.hash_joins = left.hash_joins + right.hash_joins;
  result.hybrid_hash_joins = left.hybrid_hash_joins + right.hybrid_hash_joins;
  result.in_memory_hash_joins =
      left.in_memory_hash_joins + right.in_memory_hash_joins;
  result.nested_loop_joins = left.nested_loop_joins + right.nested_loop_joins;
  result.join_comparisons = left.join_comparisons + right.join_comparisons;
  const size_t initial_join_comparisons = result.join_comparisons;
  result.peak_intermediate_rows =
      std::max(left.peak_intermediate_rows, right.peak_intermediate_rows);

  std::vector<ExtractedPredicateKey> extracted;
  extracted.reserve(predicates.size());
  for (size_t i = 0; i < predicates.size(); ++i) {
    if (auto item = TryExtractEqualityPredicate(left.schema, right.schema,
                                                predicates[i], i)) {
      extracted.push_back(*item);
    }
  }
  const size_t raw_key_count = extracted.size();
  {
    size_t keep = 0;
    for (const auto& item : extracted) {
      ASSIGN_OR_RETURN(
          bool, collated,
          RequiresCollatedJoinComparison(left, right, item.ToEqualityKey()));
      if (!collated) {
        extracted[keep++] = item;
      }
    }
    extracted.resize(keep);
  }
  const bool allow_varchar_elision = extracted.size() == raw_key_count;
  bool had_dropped_overflow_key = false;
  if (!left.HasSpill() && !right.HasSpill()) {
    size_t keep = 0;
    for (ExtractedPredicateKey& item : extracted) {
      if (!item.has_arith) {
        extracted[keep++] = item;
        continue;
      }
      Status arith_err{Status::kSuccess};
      auto chk = [&](const Relation& r, size_t c, bool ha, bool sub,
                     int64_t rv) {
        return ValidateShiftedColumnDomain(r, c, item.col_type, ha, sub, rv,
                                           &arith_err);
      };
      const bool ok = item.lhs_is_left
                          ? (chk(left, item.left_col, item.left_has_arith,
                                 item.left_is_sub, item.left_rhs_const) &&
                             chk(right, item.right_col, item.right_has_arith,
                                 item.right_is_sub, item.right_rhs_const))
                          : (chk(right, item.right_col, item.right_has_arith,
                                 item.right_is_sub, item.right_rhs_const) &&
                             chk(left, item.left_col, item.left_has_arith,
                                 item.left_is_sub, item.left_rhs_const));
      if (!arith_err.ok()) {
        if (predicates.size() == 1 && left.TotalRows() > 0 &&
            right.TotalRows() > 0) {
          return arith_err;
        }
        had_dropped_overflow_key = true;
        continue;
      }
      if (!ok) {
        continue;
      }
      item.overflow_validated_clean = true;
      extracted[keep++] = item;
    }
    extracted.resize(keep);
  }

  std::vector<EqualityKey> equality_keys;
  equality_keys.reserve(extracted.size());
  for (const auto& item : extracted) {
    equality_keys.push_back(item.ToEqualityKey());
  }
  const bool mixed_key_types =
      HasMixedKeySignednessOrType(left, right, equality_keys);
  const bool all_row_keys_exact =
      !equality_keys.empty() && !mixed_key_types &&
      extracted.size() == predicates.size() &&
      std::ranges::all_of(extracted, [&](const ExtractedPredicateKey& item) {
        return item.has_arith
                   ? item.overflow_validated_clean
                   : IsNonBiasedKeyElidable(left.schema, right.schema,
                                            item.ToEqualityKey(),
                                            allow_varchar_elision);
      });
  const std::vector<Expression> residual =
      mixed_key_types
          ? predicates
          : ResidualJoinPredicates(left.schema, right.schema, predicates,
                                   allow_varchar_elision);

  const bool skip_upfront_residual_compile =
      !left.HasColumnarOnly() && !right.HasColumnarOnly() && !left.HasSpill() &&
      !right.HasSpill() && all_row_keys_exact;
  std::optional<std::vector<BytecodeProgram>> compiled_residuals;
  const std::vector<BytecodeProgram>* probe_residuals = nullptr;
  CompiledScanFilter residual_filter;
  bool residuals_compiled = false;
  const auto ensure_residuals_compiled = [&]() {
    if (residuals_compiled) {
      return;
    }
    residuals_compiled = true;
    compiled_residuals = outer == nullptr
                             ? CompileProbeResiduals(residual, result.schema)
                             : std::nullopt;
    probe_residuals = compiled_residuals && !compiled_residuals->empty()
                          ? &*compiled_residuals
                          : nullptr;
    residual_filter = CompileScanFilter(residual, result.schema);
  };
  if (!skip_upfront_residual_compile) {
    ensure_residuals_compiled();
  }
  Status residual_error{Status::kSuccess};
  auto matches = [&](const Row& combined) {
    if (residual.empty()) {
      return true;
    }
    ensure_residuals_compiled();
    return residual_error == Status::kSuccess &&
           MatchScanFilter(combined, result.schema, residual_filter, outer,
                           context, ctes, &residual_error);
  };

  if (equality_keys.empty()) {
    ensure_residuals_compiled();
    ++result.nested_loop_joins;
    RETURN_IF_FAIL(left.FinishSpill());
    RETURN_IF_FAIL(right.FinishSpill());
    if (right.HasColumnarOnly() &&
        QueryMemoryBudget::Global().CanReserve(right.TotalRows() * 128)) {
      RETURN_IF_FAIL(right.EnsureRowsMaterialized());
    }
    const bool can_parallel_nlj =
        !left.HasSpill() && !right.HasSpill() &&
        compiled_residuals.has_value() && !compiled_residuals->empty() &&
        left.TotalRows() >= 64 &&
        left.TotalRows() * right.TotalRows() >= 65536 &&
        QueryMemoryBudget::Global().CanReserve(left.TotalRows() * 128);
    if (can_parallel_nlj) {
      if (left.HasColumnarOnly()) {
        RETURN_IF_FAIL(left.EnsureRowsMaterialized());
      }
      if (right.HasColumnarOnly()) {
        RETURN_IF_FAIL(right.EnsureRowsMaterialized());
      }
      const std::span<const Row> lrows = left.InMemoryRows();
      const std::span<const Row> rrows = right.InMemoryRows();
      const size_t nleft = lrows.size();
      const auto nw =
          ParallelWorkerCount(std::max<size_t>(size_t{1}, nleft / 32));
      if (nw > 1) {
        std::vector<Relation> worker_rels;
        worker_rels.reserve(nw);
        for (size_t w = 0; w < nw; ++w) {
          worker_rels.emplace_back(result.runtime());
          worker_rels.back().schema = result.schema;
        }
        std::vector<size_t> worker_cmp(nw, 0);
        std::vector<Status> worker_err(nw, Status::kSuccess);
        const auto& programs = *compiled_residuals;
        RETURN_IF_FAIL(RunParallelTasks(nw, [&](size_t w) -> Status {
          Relation& wrel = worker_rels[w];
          size_t comparisons = 0;
          const size_t hi = (nleft * (w + 1)) / nw;
          Row scratch{std::vector<Value>{}};
          for (size_t li = (nleft * w) / nw; li < hi; ++li) {
            for (const Row& rrow : rrows) {
              ++comparisons;
              ConcatRowsInto(&scratch, lrows[li], rrow);
              bool ok = true;
              for (const BytecodeProgram& prog : programs) {
                auto v = prog.TryEvaluateRow(scratch);
                if (!v.HasValue()) {
                  worker_cmp[w] = comparisons;
                  worker_err[w] = v.GetStatus();
                  return Status::kSuccess;
                }
                if (!v.Value().Truthy()) {
                  ok = false;
                  break;
                }
              }
              if (ok) {
                wrel.AddRow(Row(scratch));
              }
            }
          }
          worker_cmp[w] = comparisons;
          worker_err[w] = wrel.GetStatus();
          return Status::kSuccess;
        }));
        for (size_t w = 0; w < nw; ++w) {
          result.join_comparisons += worker_cmp[w];
          if (worker_err[w] != Status::kSuccess &&
              residual_error == Status::kSuccess) {
            residual_error = worker_err[w];
          }
        }
        RETURN_IF_FAIL(Relation::MergeShardsInto(worker_rels, &result));
        goto finish_nlj;
      }
    }
    if (!right.HasSpill()) {
      Row scratch{std::vector<Value>{}};
      RETURN_IF_FAIL(left.ForEachRow([&](const Row& lrow) {
        const Status st = right.ForEachRow([&](const Row& rrow) {
          ++result.join_comparisons;
          ConcatRowsInto(&scratch, lrow, rrow);
          if (matches(scratch)) {
            result.AddRow(Row(scratch));
          }
        });
        if (st != Status::kSuccess && residual_error == Status::kSuccess) {
          residual_error = st;
        }
      }));
    } else {
      Row scratch{std::vector<Value>{}};
      const Status chunked = ForEachRowChunk(
          right, NestedLoopInnerChunkBytes(),
          [&](const std::vector<Row>& inner_rows, size_t) -> Status {
            return left.ForEachRow([&](const Row& lrow) {
              for (const Row& rrow : inner_rows) {
                ++result.join_comparisons;
                ConcatRowsInto(&scratch, lrow, rrow);
                if (matches(scratch)) {
                  result.AddRow(Row(scratch));
                }
              }
            });
          });
      if (chunked != Status::kSuccess && residual_error == Status::kSuccess) {
        residual_error = chunked;
      }
    }
  finish_nlj:;
  } else {
    ++result.hash_joins;
    const bool has_null_safe_key = std::ranges::any_of(
        equality_keys, [](const EqualityKey& k) { return k.null_safe; });
    const bool flip =
        !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_JOIN_FLIP") &&
        !has_null_safe_key && right.TotalRows() >= kFlipMinBuildRows &&
        right.TotalRows() > left.TotalRows() * kFlipRatio && !left.HasSpill();
    Relation* build_side_mut = flip ? &left : &right;
    const Relation& build_side = *build_side_mut;
    Relation& probe_side = flip ? right : left;
    const size_t index_bytes =
        build_side.TotalRows() *
        (build_side.HasColumnarOnly()
             ? ((build_side.schema.ColumnCount() * 24) + 64)
             : 64);
    const bool hybrid = build_side.HasSpill() ||
                        !QueryMemoryBudget::Global().CanReserve(index_bytes);
    if (std::ranges::any_of(equality_keys,
                            [](const EqualityKey& k) {
                              return k.left_offset != 0 || k.right_offset != 0;
                            }) &&
        (has_null_safe_key || hybrid)) {
      std::erase_if(equality_keys, [](const EqualityKey& k) {
        return k.left_offset != 0 || k.right_offset != 0;
      });
    }
    std::vector<slot_t> left_columns, right_columns;
    std::vector<int64_t> left_key_offsets, right_key_offsets;
    for (const EqualityKey& key : equality_keys) {
      left_columns.push_back(static_cast<slot_t>(key.left));
      right_columns.push_back(static_cast<slot_t>(key.right));
      left_key_offsets.push_back(key.left_offset);
      right_key_offsets.push_back(key.right_offset);
    }
    auto run_hybrid =
        [&](const std::vector<slot_t>& lcols,
            const std::vector<slot_t>& rcols) -> StatusOr<Relation> {
      ensure_residuals_compiled();
      ++result.hybrid_hash_joins;
      ASSIGN_OR_RETURN(
          Relation, joined,
          (HybridHashJoin(std::move(left), std::move(right), lcols, rcols,
                          matches, false, &result.join_comparisons,
                          has_null_safe_key, false)));
      RecordJoinStatsAndTime(result, joined, context, join_begin);
      RETURN_IF_FAIL(ValidateResidualIfUnevaluated(
          joined, initial_join_comparisons, residual, residual_error, outer));
      return joined;
    };
    if (hybrid) {
      return run_hybrid(left_columns, right_columns);
    }
    if (left.HasColumnarOnly() || right.HasColumnarOnly()) {
      ensure_residuals_compiled();
    }
    ++result.in_memory_hash_joins;
    QueryMemoryCharge index_charge(index_bytes);
    if (auto* rt = context.execution_runtime()) {
      rt->inner_hash_build_rows += build_side.TotalRows();
      rt->inner_hash_index_estimate_bytes += index_bytes;
      rt->inner_hash_left_builds += flip ? 1 : 0;
      rt->inner_hash_spilled_probe_rows +=
          probe_side.HasSpill() ? probe_side.TotalRows() : 0;
    }
    if (build_side_mut->HasColumnarOnly()) {
      RETURN_IF_FAIL(build_side_mut->EnsureRowsMaterialized());
      if (build_side_mut->HasSpill()) {
        if (result.in_memory_hash_joins > 0) {
          --result.in_memory_hash_joins;
        }
        std::vector<slot_t> hl, hr;
        for (size_t i = 0; i < left_columns.size(); ++i) {
          if (left_key_offsets[i] == 0 && right_key_offsets[i] == 0) {
            hl.push_back(left_columns[i]);
            hr.push_back(right_columns[i]);
          }
        }
        return run_hybrid(hl, hr);
      }
    }
    if (probe_side.HasColumnarOnly() &&
        QueryMemoryBudget::Global().CanReserve(probe_side.TotalRows() * 128)) {
      RETURN_IF_FAIL(probe_side.EnsureRowsMaterialized());
    }
    const auto& build_columns = flip ? left_columns : right_columns;
    const auto& probe_columns = flip ? right_columns : left_columns;
    const auto& build_key_offsets = flip ? left_key_offsets : right_key_offsets;
    const auto& probe_key_offsets = flip ? right_key_offsets : left_key_offsets;
    const bool exact_row_keys = !has_null_safe_key && all_row_keys_exact;
    if (!exact_row_keys) {
      ensure_residuals_compiled();
    }
    const auto* row_probe_residuals =
        exact_row_keys ? nullptr : probe_residuals;
    const auto row_matches = [&](const Row& c) {
      return exact_row_keys || matches(c);
    };
    const size_t probe_rows = probe_side.InMemoryRows().size();
    const size_t build_rows = build_side.InMemoryRows().size();
    const bool parallel_eligible =
        (exact_row_keys || residual.empty() ||
         compiled_residuals.has_value()) &&
        !has_null_safe_key &&
        (!had_dropped_overflow_key || residual.size() <= 1) &&
        !probe_side.HasSpill() &&
        (probe_rows >= kParallelProbeMinLeftRows ||
         (probe_rows >= 4096 && build_rows >= 1024));
    const size_t probe_workers =
        parallel_eligible
            ? ParallelWorkerCount(std::numeric_limits<size_t>::max())
            : 1;
    RETURN_IF_FAIL(DispatchInMemoryHashJoin(
        left, right, build_side, probe_side, left_columns, right_columns,
        build_columns, probe_columns, build_key_offsets, probe_key_offsets,
        has_null_safe_key, false, !flip, nullptr, nullptr, nullptr,
        FixedJoinRowBytes(left, right, result.schema), parallel_eligible,
        probe_workers, row_probe_residuals, &result, &residual_error, false,
        row_matches, [](const Row&) noexcept {}, [](const Row&) noexcept {}));
  }
  RETURN_IF_FAIL(result.FinishSpill());
  RETURN_IF_FAIL(result.GetStatus());
  if (left.uniform_cell_types && right.uniform_cell_types &&
      !result.HasSpill()) {
    result.uniform_cell_types = true;
  }
  result.peak_intermediate_rows =
      std::max(result.peak_intermediate_rows, result.TotalRows());
  if (context.execution_runtime() != nullptr) {
    context.execution_runtime()->join_ms += ElapsedMs(join_begin);
  }
  RETURN_IF_FAIL(ValidateResidualIfUnevaluated(result, initial_join_comparisons,
                                               residual, residual_error, outer,
                                               all_row_keys_exact));
  return result;
}

}  // namespace tinylamb::relational_detail
