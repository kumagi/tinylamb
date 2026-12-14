/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_join.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/planning_columnar_keys.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/row_join_internal.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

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
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& val = expr->AsConstantValue().GetValue();
    if (val.IsNull() || val.type != ValueType::kInt64 || val.IsUnsigned()) {
      return false;
    }
    *out = val.value.int_value;
    return true;
  }
  if (expr->Type() == TypeTag::kUnaryExp) {
    const UnaryExpression& unary = expr->AsUnaryExpression();
    if (unary.Op() == UnaryOperation::kMinus && unary.Child() &&
        unary.Child()->Type() == TypeTag::kConstantValue) {
      const Value& val = unary.Child()->AsConstantValue().GetValue();
      if (val.IsNull() || val.type != ValueType::kInt64 || val.IsUnsigned() ||
          val.value.int_value == std::numeric_limits<int64_t>::min()) {
        return false;
      }
      *out = -val.value.int_value;
      return true;
    }
  }
  return false;
}

bool ParseShiftedColumnTerm(const Expression& expr, ShiftedColumnTerm* out) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    out->col = expr->AsColumnValue().GetColumnName();
    out->has_arith = false;
    out->is_sub = false;
    out->rhs_const = 0;
    return true;
  }
  if (expr->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const BinaryExpression& binary = expr->AsBinaryExpression();
  if (binary.Op() == BinaryOperation::kAdd) {
    if (binary.Left() && binary.Left()->Type() == TypeTag::kColumnValue &&
        ParseSignedInt64Constant(binary.Right(), &out->rhs_const)) {
      out->col = binary.Left()->AsColumnValue().GetColumnName();
      out->has_arith = true;
      out->is_sub = false;
      return true;
    }
    if (binary.Right() && binary.Right()->Type() == TypeTag::kColumnValue &&
        ParseSignedInt64Constant(binary.Left(), &out->rhs_const)) {
      out->col = binary.Right()->AsColumnValue().GetColumnName();
      out->has_arith = true;
      out->is_sub = false;
      return true;
    }
    return false;
  }
  if (binary.Op() == BinaryOperation::kSubtract && binary.Left() &&
      binary.Left()->Type() == TypeTag::kColumnValue &&
      ParseSignedInt64Constant(binary.Right(), &out->rhs_const)) {
    out->col = binary.Left()->AsColumnValue().GetColumnName();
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
  ShiftedColumnTerm lhs_term;
  ShiftedColumnTerm rhs_term;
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
  const ShiftedColumnTerm& left_side_term = can_l_to_r ? lhs_term : rhs_term;
  const ShiftedColumnTerm& right_side_term = can_l_to_r ? rhs_term : lhs_term;
  if ((left_side_term.is_sub &&
       left_side_term.rhs_const == std::numeric_limits<int64_t>::min()) ||
      (right_side_term.is_sub &&
       right_side_term.rhs_const == std::numeric_limits<int64_t>::min())) {
    return std::nullopt;
  }
  const int64_t left_offset = left_side_term.is_sub ? -left_side_term.rhs_const
                                                    : left_side_term.rhs_const;
  const int64_t right_offset = right_side_term.is_sub
                                   ? -right_side_term.rhs_const
                                   : right_side_term.rhs_const;
  return ExtractedPredicateKey{.left_col = left_col,
                               .right_col = right_col,
                               .null_safe = null_safe,
                               .left_offset = left_offset,
                               .right_offset = right_offset,
                               .pred_index = pred_index,
                               .col_type = lc.Type(),
                               .has_arith = has_arith,
                               .lhs_is_left = can_l_to_r,
                               .left_has_arith = left_side_term.has_arith,
                               .left_is_sub = left_side_term.is_sub,
                               .left_rhs_const = left_side_term.rhs_const,
                               .right_has_arith = right_side_term.has_arith,
                               .right_is_sub = right_side_term.is_sub,
                               .right_rhs_const = right_side_term.rhs_const,
                               .overflow_validated_clean = false};
}

bool CheckScalarShift(int64_t val, ValueType col_type, bool is_sub,
                      int64_t rhs_const, Status* arithmetic_error) {
  if (col_type == ValueType::kInt64) {
    int64_t shifted = 0;
    const bool overflow =
        is_sub ? __builtin_sub_overflow(val, rhs_const, &shifted)
               : __builtin_add_overflow(val, rhs_const, &shifted);
    if (overflow) {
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
      StatusOr<int64_t> shifted = TryAddDateIntervalDays(val, delta, "day");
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
            if (has_nulls && cc.nulls[r] != 0) {
              continue;
            }
            if (!CheckScalarShift(cc.ints[r], schema_type, is_sub, rhs_const,
                                  arithmetic_error)) {
              return false;
            }
          }
          continue;
        }
      }
      for (size_t r = 0; r < ch.rows; ++r) {
        cc.WriteValueInto(r, &cell);
        if (cell.IsNull()) {
          continue;
        }
        if (cell.type != schema_type || cell.IsUnsigned()) {
          return false;
        }
        if (!CheckScalarShift(cell.value.int_value, schema_type, is_sub,
                              rhs_const, arithmetic_error)) {
          return false;
        }
      }
    }
    return true;
  }
  if (!has_arith && rel.uniform_cell_types) {
    return true;
  }
  for (const Row& row : rel.InMemoryRows()) {
    if (col >= row.values_.size()) {
      return false;
    }
    const Value& v = row.values_[col];
    if (v.IsNull()) {
      continue;
    }
    if (v.type != schema_type || v.IsUnsigned()) {
      return false;
    }
    if (has_arith && !CheckScalarShift(v.value.int_value, schema_type, is_sub,
                                       rhs_const, arithmetic_error)) {
      return false;
    }
  }
  return true;
}

bool IsNonBiasedKeyElidable(const Schema& left, const Schema& right,
                            const EqualityKey& key, bool allow_binary_varchar) {
  const bool varchar_elision_disabled =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_VARCHAR_KEY_ELISION");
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
  return allow_binary_varchar && !varchar_elision_disabled &&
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
    if (std::optional<ExtractedPredicateKey> item = TryExtractEqualityPredicate(
            left.schema, right.schema, predicates[i], i)) {
      extracted.push_back(*item);
    }
  }
  const size_t raw_key_count = extracted.size();
  {
    size_t keep = 0;
    for (size_t i = 0; i < extracted.size(); ++i) {
      ASSIGN_OR_RETURN(bool, collated,
                       RequiresCollatedJoinComparison(
                           left, right, extracted[i].ToEqualityKey()));
      if (!collated) {
        extracted[keep++] = extracted[i];
      }
    }
    extracted.resize(keep);
  }
  const bool allow_varchar_elision = extracted.size() == raw_key_count;
  bool had_dropped_overflow_key = false;
  if (!left.HasSpill() && !right.HasSpill()) {
    size_t keep = 0;
    for (size_t i = 0; i < extracted.size(); ++i) {
      ExtractedPredicateKey& item = extracted[i];
      if (!item.has_arith) {
        extracted[keep++] = item;
        continue;
      }
      Status arith_err{Status::kSuccess};
      const bool check_left_first = item.lhs_is_left;
      const auto check_left = [&]() {
        return ValidateShiftedColumnDomain(
            left, item.left_col, item.col_type, item.left_has_arith,
            item.left_is_sub, item.left_rhs_const, &arith_err);
      };
      const auto check_right = [&]() {
        return ValidateShiftedColumnDomain(
            right, item.right_col, item.col_type, item.right_has_arith,
            item.right_is_sub, item.right_rhs_const, &arith_err);
      };
      const bool first_ok = check_left_first ? check_left() : check_right();
      const bool second_ok =
          first_ok && (check_left_first ? check_right() : check_left());
      if (!arith_err.ok()) {
        if (predicates.size() == 1 && left.TotalRows() > 0 &&
            right.TotalRows() > 0) {
          return arith_err;
        }
        had_dropped_overflow_key = true;
        continue;
      }
      if (!second_ok) {
        // Heterogeneous cell types on a biased column fall back to residual
        // evaluation rather than risking a false bucket miss or mismatch.
        continue;
      }
      item.overflow_validated_clean = true;
      extracted[keep++] = item;
    }
    extracted.resize(keep);
  }

  std::vector<EqualityKey> equality_keys;
  equality_keys.reserve(extracted.size());
  for (const ExtractedPredicateKey& item : extracted) {
    equality_keys.push_back(item.ToEqualityKey());
  }
  const bool mixed_key_types =
      HasMixedKeySignednessOrType(left, right, equality_keys);
  const bool all_row_keys_exact =
      !equality_keys.empty() && !mixed_key_types &&
      extracted.size() == predicates.size() &&
      std::ranges::all_of(extracted, [&](const ExtractedPredicateKey& item) {
        if (item.has_arith) {
          return item.overflow_validated_clean;
        }
        return IsNonBiasedKeyElidable(left.schema, right.schema,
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
    if (residual_error != Status::kSuccess) {
      return false;
    }
    // Join residuals share WHERE's scalar/three-valued semantics. Compile
    // once instead of walking the expression tree for every matching pair.
    return MatchScanFilter(combined, result.schema, residual_filter, outer,
                           context, ctes, &residual_error);
  };
  const auto validate_residual_if_unevaluated =
      [&](const Relation& target, bool keys_exact_for_path) -> Status {
    if (residual_error != Status::kSuccess) {
      return residual_error;
    }
    if (target.join_comparisons != initial_join_comparisons ||
        residual.empty() || keys_exact_for_path) {
      return Status::kSuccess;
    }
    Row dummy_row(std::vector<Value>(target.schema.ColumnCount()));
    Scope scope{.row = &dummy_row, .schema = &target.schema, .outer = outer};
    scope.using_columns = target.using_columns.get();
    const auto validate_columns = [&](const auto& self,
                                      const Expression& expr) -> Status {
      if (!expr || expr->Type() == TypeTag::kQueryExp) {
        return Status::kSuccess;
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        const ColumnName& col = expr->AsColumnValue().GetColumnName();
        if (col.name != "*") {
          StatusOr<Value> val = TryLookup(col, scope);
          if (!val.HasValue()) {
            return val.GetStatus();
          }
        }
        return Status::kSuccess;
      }
      for (const Expression& child : ExpressionChildren(expr)) {
        RETURN_IF_FAIL(self(self, child));
      }
      return Status::kSuccess;
    };
    for (const Expression& predicate : residual) {
      RETURN_IF_FAIL(validate_columns(validate_columns, predicate));
    }
    return Status::kSuccess;
  };

  if (equality_keys.empty()) {
    ensure_residuals_compiled();
    ++result.nested_loop_joins;
    RETURN_IF_FAIL(left.FinishSpill());
    RETURN_IF_FAIL(right.FinishSpill());
    ASSIGN_OR_RETURN(
        std::optional<Relation>, cross_col,
        TryColumnarCrossOrNullJoin(context, left, right, false, false,
                                   result.schema, residual, nullptr, result));
    if (cross_col.has_value()) {
      if (context.execution_runtime() != nullptr) {
        context.execution_runtime()->join_ms += ElapsedMs(join_begin);
      }
      return *std::move(cross_col);
    }
    if (right.HasColumnarOnly() &&
        QueryMemoryBudget::Global().CanReserve(right.TotalRows() * 128)) {
      RETURN_IF_FAIL(right.EnsureRowsMaterialized());
    }
    if (!left.HasSpill() && !right.HasSpill() &&
        compiled_residuals.has_value() && !compiled_residuals->empty() &&
        left.TotalRows() >= 64 &&
        left.TotalRows() * right.TotalRows() >= 65536 &&
        QueryMemoryBudget::Global().CanReserve(left.TotalRows() * 128)) {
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
          const size_t lo = (nleft * w) / nw;
          const size_t hi = (nleft * (w + 1)) / nw;
          Row scratch{std::vector<Value>{}};
          for (size_t li = lo; li < hi; ++li) {
            const Row& lrow = lrows[li];
            for (const Row& rrow : rrows) {
              ++comparisons;
              ConcatRowsInto(&scratch, lrow, rrow);
              bool ok = true;
              for (const BytecodeProgram& prog : programs) {
                auto val_or = prog.TryEvaluateRow(scratch);
                if (!val_or.HasValue()) {
                  worker_cmp[w] = comparisons;
                  worker_err[w] = val_or.GetStatus();
                  return Status::kSuccess;
                }
                if (!val_or.Value().Truthy()) {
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
      } else {
        Row combined_scratch{std::vector<Value>{}};
        RETURN_IF_FAIL(left.ForEachRow([&](const Row& left_row) {
          const Status st = right.ForEachRow([&](const Row& right_row) {
            ++result.join_comparisons;
            ConcatRowsInto(&combined_scratch, left_row, right_row);
            if (matches(combined_scratch)) {
              result.AddRow(Row(combined_scratch));
            }
          });
          if (st != Status::kSuccess && residual_error == Status::kSuccess) {
            residual_error = st;
          }
        }));
      }
    } else if (!right.HasSpill()) {
      Row combined_scratch{std::vector<Value>{}};
      RETURN_IF_FAIL(left.ForEachRow([&](const Row& left_row) {
        const Status st = right.ForEachRow([&](const Row& right_row) {
          ++result.join_comparisons;
          ConcatRowsInto(&combined_scratch, left_row, right_row);
          if (matches(combined_scratch)) {
            result.AddRow(Row(combined_scratch));
          }
        });
        if (st != Status::kSuccess && residual_error == Status::kSuccess) {
          residual_error = st;
        }
      }));
    } else {
      Row combined_scratch{std::vector<Value>{}};
      // A spilled inner would otherwise be re-read from disk once per
      // outer row.  Stream it once in budget-bounded chunks and re-scan
      // the outer per chunk (block nested loop).
      const Status chunked = ForEachRowChunk(
          right, NestedLoopInnerChunkBytes(),
          [&](const std::vector<Row>& inner_rows, size_t) -> Status {
            return left.ForEachRow([&](const Row& left_row) {
              for (const Row& right_row : inner_rows) {
                ++result.join_comparisons;
                ConcatRowsInto(&combined_scratch, left_row, right_row);
                if (matches(combined_scratch)) {
                  result.AddRow(Row(combined_scratch));
                }
              }
            });
          });
      if (chunked != Status::kSuccess && residual_error == Status::kSuccess) {
        residual_error = chunked;
      }
    }
  } else {
    ++result.hash_joins;
    const bool has_null_safe_key = std::ranges::any_of(
        equality_keys, [](const EqualityKey& key) { return key.null_safe; });
    // Choose the build before deciding whether to partition. A spilled
    // probe does not require repartitioning when the smaller build still fits:
    // ForEachRow streams its resident prefix and spill files exactly once.
    const bool flip_disabled =
        ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_JOIN_FLIP");
    const bool flip = !flip_disabled && !has_null_safe_key &&
                      right.TotalRows() >= kFlipMinBuildRows &&
                      right.TotalRows() > left.TotalRows() * kFlipRatio &&
                      !left.HasSpill();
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
    // D8 (docs/design.md): null-safe keys use the hybrid operator too, so a
    // spilled input is never silently reduced to its resident prefix.
    // Biased keys degrade to residuals here: the hybrid operator cannot
    // bias, and the residual verifier keeps results exact.
    if (std::ranges::any_of(equality_keys,
                            [](const EqualityKey& key) {
                              return key.left_offset != 0 ||
                                     key.right_offset != 0;
                            }) &&
        (has_null_safe_key || hybrid)) {
      std::vector<EqualityKey> plain_keys;
      plain_keys.reserve(equality_keys.size());
      for (const EqualityKey& key : equality_keys) {
        if (key.left_offset == 0 && key.right_offset == 0) {
          plain_keys.push_back(key);
        }
      }
      equality_keys = std::move(plain_keys);
    }
    std::vector<slot_t> left_columns;
    std::vector<slot_t> right_columns;
    std::vector<int64_t> left_key_offsets;
    left_key_offsets.reserve(equality_keys.size());
    std::vector<int64_t> right_key_offsets;
    right_key_offsets.reserve(equality_keys.size());
    left_columns.reserve(equality_keys.size());
    right_columns.reserve(equality_keys.size());
    for (const EqualityKey& key : equality_keys) {
      left_columns.push_back(static_cast<slot_t>(key.left));
      right_columns.push_back(static_cast<slot_t>(key.right));
      left_key_offsets.push_back(key.left_offset);
      right_key_offsets.push_back(key.right_offset);
    }
    if (hybrid) {
      ensure_residuals_compiled();
      ++result.hybrid_hash_joins;
      ASSIGN_OR_RETURN(
          Relation, joined,
          (HybridHashJoin(std::move(left), std::move(right), left_columns,
                          right_columns, matches, false,
                          &result.join_comparisons, has_null_safe_key, false)));
      joined.hash_joins = result.hash_joins;
      joined.hybrid_hash_joins = result.hybrid_hash_joins;
      joined.in_memory_hash_joins = result.in_memory_hash_joins;
      joined.nested_loop_joins = result.nested_loop_joins;
      joined.join_comparisons = result.join_comparisons;
      if (context.execution_runtime() != nullptr) {
        context.execution_runtime()->join_ms += ElapsedMs(join_begin);
      }
      RETURN_IF_FAIL(validate_residual_if_unevaluated(joined, false));
      return joined;
    }
    if (left.HasColumnarOnly() || right.HasColumnarOnly()) {
      ensure_residuals_compiled();
    }
    ++result.in_memory_hash_joins;
    QueryMemoryCharge index_charge(index_bytes);
    if (auto* runtime = context.execution_runtime()) {
      runtime->inner_hash_build_rows += build_side.TotalRows();
      runtime->inner_hash_index_estimate_bytes += index_bytes;
      runtime->inner_hash_left_builds += flip ? 1 : 0;
      runtime->inner_hash_spilled_probe_rows +=
          probe_side.HasSpill() ? probe_side.TotalRows() : 0;
    }
    ASSIGN_OR_RETURN(
        std::optional<Relation>, joined_col,
        (TryColumnarHashJoin(context, left, right, flip, false, false,
                             has_null_safe_key, false, left_columns,
                             right_columns, left_key_offsets, right_key_offsets,
                             residual, compiled_residuals, nullptr, result)));
    if (joined_col.has_value()) {
      if (context.execution_runtime() != nullptr) {
        context.execution_runtime()->join_ms += ElapsedMs(join_begin);
      }
      return *std::move(joined_col);
    }
    if (build_side_mut->HasColumnarOnly()) {
      RETURN_IF_FAIL(build_side_mut->EnsureRowsMaterialized());
      if (build_side_mut->HasSpill()) {
        ensure_residuals_compiled();
        if (result.in_memory_hash_joins > 0) {
          --result.in_memory_hash_joins;
        }
        ++result.hybrid_hash_joins;
        std::vector<slot_t> hybrid_left_cols;
        std::vector<slot_t> hybrid_right_cols;
        hybrid_left_cols.reserve(left_columns.size());
        hybrid_right_cols.reserve(right_columns.size());
        for (size_t i = 0; i < left_columns.size(); ++i) {
          if (left_key_offsets[i] == 0 && right_key_offsets[i] == 0) {
            hybrid_left_cols.push_back(left_columns[i]);
            hybrid_right_cols.push_back(right_columns[i]);
          }
        }
        ASSIGN_OR_RETURN(
            Relation, joined,
            (HybridHashJoin(std::move(left), std::move(right), hybrid_left_cols,
                            hybrid_right_cols, matches, false,
                            &result.join_comparisons, has_null_safe_key,
                            false)));
        joined.hash_joins = result.hash_joins;
        joined.hybrid_hash_joins = result.hybrid_hash_joins;
        joined.in_memory_hash_joins = result.in_memory_hash_joins;
        joined.nested_loop_joins = result.nested_loop_joins;
        joined.join_comparisons = result.join_comparisons;
        if (context.execution_runtime() != nullptr) {
          context.execution_runtime()->join_ms += ElapsedMs(join_begin);
        }
        RETURN_IF_FAIL(validate_residual_if_unevaluated(joined, false));
        return joined;
      }
    }
    if (probe_side.HasColumnarOnly() &&
        QueryMemoryBudget::Global().CanReserve(probe_side.TotalRows() * 128)) {
      RETURN_IF_FAIL(probe_side.EnsureRowsMaterialized());
    }
    // Build the hash on the smaller side and stream the bigger side: the
    // build's random bucket writes scale with the build row count while a
    // streamed probe walks its rows once.  Emitted rows keep the
    // original-left ++ original-right column order; only the walk direction
    // flips, so the output row order may differ from the unflipped join
    // (inner-join consumers are order-insensitive; ORDER BY applies later).
    // Inner joins only: outer emissions and shared matched flags assume the
    // unflipped roles.
    const std::vector<slot_t>& build_columns =
        flip ? left_columns : right_columns;
    const std::vector<slot_t>& probe_columns =
        flip ? right_columns : left_columns;
    const std::vector<int64_t>& build_key_offsets =
        flip ? left_key_offsets : right_key_offsets;
    const std::vector<int64_t>& probe_key_offsets =
        flip ? right_key_offsets : left_key_offsets;
    const bool exact_row_keys = !has_null_safe_key && all_row_keys_exact;
    if (!exact_row_keys) {
      ensure_residuals_compiled();
    }
    const std::vector<BytecodeProgram>* row_probe_residuals =
        exact_row_keys ? nullptr : probe_residuals;
    const auto row_matches = [&](const Row& combined) {
      return exact_row_keys || matches(combined);
    };
    const size_t probe_rows = probe_side.InMemoryRows().size();
    const size_t build_rows = build_side.InMemoryRows().size();
    const bool parallel_eligible =
        (exact_row_keys || residual.empty() ||
         compiled_residuals.has_value()) &&
        !has_null_safe_key &&
        !(had_dropped_overflow_key && residual.size() > 1) &&
        !probe_side.HasSpill() &&
        (probe_rows >= kParallelProbeMinLeftRows ||
         (probe_rows >= 4096 && build_rows >= 1024));
    const size_t probe_workers =
        parallel_eligible
            ? ParallelWorkerCount(std::numeric_limits<size_t>::max())
            : 1;
    const bool integer_key = !has_null_safe_key &&
                             SingleIntegerJoinKey(left.schema, left_columns) &&
                             SingleIntegerJoinKey(right.schema, right_columns);
    const auto no_mark = [](const Row&) noexcept {};
    const auto no_unmatched = [](const Row&) noexcept {};
    const bool stream_is_left = !flip;
    const size_t fixed_row_bytes =
        FixedJoinRowBytes(left, right, result.schema);
    if (integer_key) {
      RETURN_IF_FAIL(ExecuteFlatBucketJoin<int64_t>(
          build_side, probe_side, probe_columns, false, stream_is_left, nullptr,
          nullptr, nullptr, fixed_row_bytes, parallel_eligible, probe_workers,
          row_probe_residuals, &result, &residual_error,
          [&](const Row& row) { return HasNullKey(row, build_columns); },
          [&](const Row& row) {
            return AddJoinKeyBias(IntegerJoinKey(row, build_columns[0]),
                                  build_key_offsets[0]);
          },
          [&](const Row& row) { return HasNullKey(row, probe_columns); },
          [&](const Row& row) {
            return AddJoinKeyBias(IntegerJoinKey(row, probe_columns[0]),
                                  probe_key_offsets[0]);
          },
          row_matches, no_mark, no_unmatched));
    } else if (!has_null_safe_key &&
               CompositeIntJoinKey(left.schema, left_columns, right.schema,
                                   right_columns)) {
      constexpr auto kInvalidPacked2x32 = static_cast<int64_t>(
          (static_cast<uint64_t>(0x80000000ULL) << 32) | 0x80000000ULL);
      auto fits_i32 = [](int64_t v) noexcept {
        return v >= static_cast<int64_t>(std::numeric_limits<int32_t>::min()) &&
               v <= static_cast<int64_t>(std::numeric_limits<int32_t>::max());
      };
      auto pack_2x32 = [](int64_t k0, int64_t k1) noexcept -> int64_t {
        return static_cast<int64_t>(
            (static_cast<uint64_t>(
                 static_cast<uint32_t>(static_cast<int32_t>(k0)))
             << 32) |
            static_cast<uint64_t>(
                static_cast<uint32_t>(static_cast<int32_t>(k1))));
      };
      bool can_pack_2x32 = (build_columns.size() == 2);
      if (can_pack_2x32) {
        for (const Row& row : build_side.InMemoryRows()) {
          if (HasNullKey(row, build_columns)) {
            continue;
          }
          const int64_t k0 = AddJoinKeyBias(
              IntegerJoinKey(row, build_columns[0]), build_key_offsets[0]);
          const int64_t k1 = AddJoinKeyBias(
              IntegerJoinKey(row, build_columns[1]), build_key_offsets[1]);
          if (!fits_i32(k0) || !fits_i32(k1) ||
              pack_2x32(k0, k1) == kInvalidPacked2x32) {
            can_pack_2x32 = false;
            break;
          }
        }
      }
      if (can_pack_2x32) {
        RETURN_IF_FAIL(ExecuteFlatBucketJoin<int64_t>(
            build_side, probe_side, probe_columns, false, stream_is_left,
            nullptr, nullptr, nullptr, fixed_row_bytes, parallel_eligible,
            probe_workers, row_probe_residuals, &result, &residual_error,
            [&](const Row& row) { return HasNullKey(row, build_columns); },
            [&](const Row& row) {
              const int64_t k0 = AddJoinKeyBias(
                  IntegerJoinKey(row, build_columns[0]), build_key_offsets[0]);
              const int64_t k1 = AddJoinKeyBias(
                  IntegerJoinKey(row, build_columns[1]), build_key_offsets[1]);
              return pack_2x32(k0, k1);
            },
            [&](const Row& row) { return HasNullKey(row, probe_columns); },
            [&](const Row& row) noexcept -> int64_t {
              const int64_t k0 = AddJoinKeyBias(
                  IntegerJoinKey(row, probe_columns[0]), probe_key_offsets[0]);
              const int64_t k1 = AddJoinKeyBias(
                  IntegerJoinKey(row, probe_columns[1]), probe_key_offsets[1]);
              if (!fits_i32(k0) || !fits_i32(k1)) {
                return kInvalidPacked2x32;
              }
              return pack_2x32(k0, k1);
            },
            row_matches, no_mark, no_unmatched));
      } else {
        RETURN_IF_FAIL(
            (ExecuteFlatBucketJoin<CompositeIntKey, CompositeIntKeyHash>(
                build_side, probe_side, probe_columns, false, stream_is_left,
                nullptr, nullptr, nullptr, fixed_row_bytes, parallel_eligible,
                probe_workers, row_probe_residuals, &result, &residual_error,
                [&](const Row& row) { return HasNullKey(row, build_columns); },
                [&](const Row& row) {
                  return EncodeCompositeIntKey(row, build_columns,
                                               &build_key_offsets);
                },
                [&](const Row& row) { return HasNullKey(row, probe_columns); },
                [&](const Row& row) {
                  return EncodeCompositeIntKey(row, probe_columns,
                                               &probe_key_offsets);
                },
                row_matches, no_mark, no_unmatched)));
      }
    } else if (!has_null_safe_key &&
               CanBorrowJoinKeys(build_side, probe_side, build_columns,
                                 probe_columns, build_key_offsets,
                                 probe_key_offsets)) {
      // Every predicate contributed exactly one equality key. Validated
      // domains and overflow-free biases make a bucket hit the final verdict.
      RETURN_IF_FAIL(
          (ExecuteFlatBucketJoin<BorrowedJoinKey, BorrowedJoinKeyHash>(
              build_side, probe_side, probe_columns, false, stream_is_left,
              nullptr, nullptr, nullptr, fixed_row_bytes, parallel_eligible,
              probe_workers, row_probe_residuals, &result, &residual_error,
              [&](const Row& row) { return HasNullKey(row, build_columns); },
              [&](const Row& row) {
                return BorrowedJoinKey{.row = &row,
                                       .columns = &build_columns,
                                       .biases = &build_key_offsets};
              },
              [&](const Row& row) { return HasNullKey(row, probe_columns); },
              [&](const Row& row) {
                return BorrowedJoinKey{.row = &row,
                                       .columns = &probe_columns,
                                       .biases = &probe_key_offsets};
              },
              row_matches, no_mark, no_unmatched)));
    } else {
      RETURN_IF_FAIL(ExecuteFlatBucketJoin<std::string>(
          build_side, probe_side, probe_columns, false, stream_is_left, nullptr,
          nullptr, nullptr, fixed_row_bytes, parallel_eligible, probe_workers,
          row_probe_residuals, &result, &residual_error,
          [&](const Row& row) {
            return !has_null_safe_key && HasNullKey(row, build_columns);
          },
          [&](const Row& row) {
            return has_null_safe_key
                       ? EncodeNullSafeJoinKey(row, build_columns)
                       : EncodeJoinKey(row, build_columns, &build_key_offsets);
          },
          [&](const Row& row) {
            return !has_null_safe_key && HasNullKey(row, probe_columns);
          },
          [&](const Row& row) {
            return has_null_safe_key
                       ? EncodeNullSafeJoinKey(row, probe_columns)
                       : EncodeJoinKey(row, probe_columns, &probe_key_offsets);
          },
          row_matches, no_mark, no_unmatched));
    }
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
  RETURN_IF_FAIL(validate_residual_if_unevaluated(result, all_row_keys_exact));
  return result;
}

}  // namespace tinylamb::relational_detail
