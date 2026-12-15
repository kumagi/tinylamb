/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/row_join_internal.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/expression.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {
using namespace row_join_detail;

StatusOr<Relation> Join(TransactionContext& context, Relation left,
                        Relation right, const SelectSource& source,
                        const Scope* outer, const CteMap& ctes) {
  if (source.join_type == JoinType::kInner && source.using_columns.empty() &&
      left.using_columns == nullptr && right.using_columns == nullptr &&
      right.TotalRows() >= kFlipMinBuildRows &&
      right.TotalRows() > left.TotalRows() * kFlipRatio && !left.HasSpill() &&
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_ORDERED_INNER_FLIP")) {
    const auto predicates = SplitConjuncts(source.join_condition);
    const Schema flip_schema = left.schema + right.schema;
    if (std::ranges::all_of(predicates, [&](const Expression& pred) {
          return SafeToReduceEvaluationCountWithSchema(pred, flip_schema);
        })) {
      return InnerJoin(context, std::move(left), std::move(right), predicates,
                       outer, ctes);
    }
  }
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
  std::vector<std::string> merged_using;
  auto append_using = [&](const std::vector<std::string>& names) {
    for (const std::string& name : names) {
      const std::string lowered = AsciiToLower(name);
      if (!ContainsIdentifier(merged_using, lowered)) {
        merged_using.push_back(lowered);
      }
    }
  };
  if (left.using_columns != nullptr) {
    append_using(*left.using_columns);
  }
  if (right.using_columns != nullptr) {
    append_using(*right.using_columns);
  }
  append_using(source.using_columns);
  std::vector<std::string> retained_using;
  retained_using.reserve(merged_using.size());
  for (const std::string& name : merged_using) {
    if (ContainsIdentifier(source.using_columns, name) ||
        MatchingColumnOffsets(right.schema, name).empty()) {
      retained_using.push_back(name);
    }
  }
  if (!retained_using.empty()) {
    result.using_columns = std::make_shared<const std::vector<std::string>>(
        std::move(retained_using));
  }
  const bool want_left_nulls = source.join_type == JoinType::kLeft ||
                               source.join_type == JoinType::kFull;
  const bool want_right_nulls = source.join_type == JoinType::kRight ||
                                source.join_type == JoinType::kFull;
  RETURN_IF_FAIL(left.FinishSpill());
  RETURN_IF_FAIL(right.FinishSpill());
  RETURN_IF_FAIL(left.GetStatus());
  RETURN_IF_FAIL(right.GetStatus());
  const auto predicates = SplitConjuncts(source.join_condition);
  std::vector<Expression> ordinary_predicates;
  for (const Expression& predicate : predicates) {
    if (!IsDeclaredUsingEquality(predicate, source.using_columns)) {
      ordinary_predicates.push_back(predicate);
    }
  }
  std::vector<EqualityKey> equality_keys =
      EqualityKeys(left.schema, right.schema, ordinary_predicates);
  const size_t raw_key_count = equality_keys.size();
  RETURN_IF_FAIL(DisableRawCollatedKeys(left, right, &equality_keys));
  const bool allow_varchar_elision = equality_keys.size() == raw_key_count;
  struct UsingJoinKey {
    std::vector<size_t> left_columns;
    std::vector<size_t> right_columns;
  };
  std::vector<UsingJoinKey> using_residuals;
  for (const std::string& name : source.using_columns) {
    auto left_columns = MatchingColumnOffsets(left.schema, name);
    auto right_columns = MatchingColumnOffsets(right.schema, name);
    if (left_columns.empty() || right_columns.empty()) {
      continue;
    }
    if ((left_columns.size() > 1 &&
         (left.using_columns == nullptr ||
          !ContainsIdentifier(*left.using_columns, name))) ||
        (right_columns.size() > 1 &&
         (right.using_columns == nullptr ||
          !ContainsIdentifier(*right.using_columns, name)))) {
      return StatusError(StatusCode::kAmbiguousQuery,
                         "ambiguous USING column: " + name);
    }
    if (left_columns.size() == 1 && right_columns.size() == 1 &&
        left.schema.GetColumn(left_columns.front()).Type() ==
            right.schema.GetColumn(right_columns.front()).Type() &&
        left.schema.GetColumn(left_columns.front()).IsUnsigned() ==
            right.schema.GetColumn(right_columns.front()).IsUnsigned()) {
      const EqualityKey key{.left = left_columns.front(),
                            .right = right_columns.front(),
                            .null_safe = false};
      ASSIGN_OR_RETURN(bool, collated,
                       RequiresCollatedJoinComparison(left, right, key));
      if (!collated) {
        equality_keys.push_back(key);
        continue;
      }
    }
    using_residuals.push_back(
        {std::move(left_columns), std::move(right_columns)});
  }
  const std::vector<Expression> residual =
      HasMixedKeySignednessOrType(left, right, equality_keys)
          ? ordinary_predicates
          : ResidualJoinPredicates(left.schema, right.schema,
                                   ordinary_predicates, allow_varchar_elision);
  const auto compiled_residuals =
      outer == nullptr && using_residuals.empty()
          ? CompileProbeResiduals(residual, result.schema)
          : std::nullopt;
  const auto* probe_residuals =
      compiled_residuals && !compiled_residuals->empty() ? &*compiled_residuals
                                                         : nullptr;
  Status residual_error{Status::kSuccess};
  auto matches = [&](const Row& combined) {
    auto merged_val = [&](const std::vector<size_t>& cols,
                          size_t off) -> const Value* {
      for (size_t c : cols) {
        if (!combined[c + off].IsNull()) {
          return &combined[c + off];
        }
      }
      return nullptr;
    };
    for (const UsingJoinKey& key : using_residuals) {
      const Value* lv = merged_val(key.left_columns, 0);
      const Value* rv =
          merged_val(key.right_columns, left.schema.ColumnCount());
      if (lv == nullptr || rv == nullptr ||
          (lv->type == ValueType::kDouble &&
           std::isnan(lv->value.double_value)) ||
          (rv->type == ValueType::kDouble &&
           std::isnan(rv->value.double_value))) {
        return false;
      }
      StatusOr<Value> eq = TryBinary(BinaryOperation::kEquals, *lv, *rv);
      if (!eq.HasValue()) {
        residual_error = eq.GetStatus();
        return false;
      }
      if (!Truthy(eq.Value())) {
        return false;
      }
    }
    if (residual.empty()) {
      return true;
    }
    Scope scope{.row = &combined, .schema = &result.schema, .outer = outer};
    scope.using_columns = result.using_columns.get();
    return std::ranges::all_of(residual, [&](const Expression& pred) {
      if (residual_error != Status::kSuccess) {
        return false;
      }
      auto val = TryEvaluate(pred, scope, nullptr, context, ctes);
      if (!val.HasValue()) {
        residual_error = val.GetStatus();
        return false;
      }
      return Truthy(val.Value());
    });
  };
  auto emit_unmatched = [&](const Row& left_row) {
    if (!want_left_nulls) {
      return;
    }
    result.AddRow(ConcatRows(
        left_row, Row(std::vector<Value>(right.schema.ColumnCount()))));
  };

  if (equality_keys.empty()) {
    ++result.nested_loop_joins;
    if (right.HasColumnarOnly() &&
        QueryMemoryBudget::Global().CanReserve(right.TotalRows() * 128)) {
      RETURN_IF_FAIL(right.EnsureRowsMaterialized());
    }
    std::vector<char> right_matched(want_right_nulls ? right.TotalRows() : 0,
                                    0);
    Row scratch{std::vector<Value>{}};
    auto probe_row = [&](const Row& lrow, const Row& rrow, size_t ridx,
                         bool* matched) {
      ++result.join_comparisons;
      ConcatRowsInto(&scratch, lrow, rrow);
      if (matches(scratch)) {
        if (want_right_nulls && ridx < right_matched.size()) {
          right_matched[ridx] = 1;
        }
        result.AddRow(Row(scratch));
        *matched = true;
      }
    };
    if (!right.HasSpill()) {
      RETURN_IF_FAIL(left.ForEachRow([&](const Row& lrow) {
        bool matched = false;
        size_t ridx = 0;
        const Status st = right.ForEachRow(
            [&](const Row& rrow) { probe_row(lrow, rrow, ridx++, &matched); });
        if (st != Status::kSuccess && residual_error == Status::kSuccess) {
          residual_error = st;
        }
        if (!matched) {
          emit_unmatched(lrow);
        }
      }));
    } else {
      std::vector<char> left_matched(want_left_nulls ? left.TotalRows() : 0, 0);
      const Status chunked = ForEachRowChunk(
          right, NestedLoopInnerChunkBytes(),
          [&](const std::vector<Row>& inner_rows, size_t inner_base) -> Status {
            size_t lidx = 0;
            return left.ForEachRow([&](const Row& lrow) {
              bool matched = false;
              size_t ridx = inner_base;
              for (const Row& rrow : inner_rows) {
                probe_row(lrow, rrow, ridx++, &matched);
              }
              if (matched && lidx < left_matched.size()) {
                left_matched[lidx] = 1;
              }
              ++lidx;
            });
          });
      if (chunked != Status::kSuccess && residual_error == Status::kSuccess) {
        residual_error = chunked;
      }
      if (want_left_nulls) {
        size_t lidx = 0;
        RETURN_IF_FAIL(left.ForEachRow([&](const Row& lrow) {
          if (lidx >= left_matched.size() || left_matched[lidx] == 0) {
            emit_unmatched(lrow);
          }
          ++lidx;
        }));
      }
    }
    if (want_right_nulls) {
      size_t index = 0;
      RETURN_IF_FAIL(right.ForEachRow([&](const Row& rrow) {
        if (index < right_matched.size() && right_matched[index] == 0) {
          result.AddRow(ConcatRows(
              Row(std::vector<Value>(left.schema.ColumnCount())), rrow));
        }
        ++index;
      }));
    }
  } else {
    ++result.hash_joins;
    if (!left.HasSpill() && !right.HasSpill()) {
      const size_t hint = left.InMemoryRows().size() +
                          (want_right_nulls ? right.InMemoryRows().size() : 0);
      if (hint > result.rows.capacity() && hint <= (size_t{1} << 20)) {
        result.rows.reserve(hint);
      }
    }
    const bool has_null_safe_key = std::ranges::any_of(
        equality_keys, [](const EqualityKey& k) { return k.null_safe; });
    const bool flip =
        !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_JOIN_FLIP") &&
        !has_null_safe_key && using_residuals.empty() &&
        source.using_columns.empty() &&
        (source.join_type == JoinType::kFull ||
         source.join_type == JoinType::kRight ||
         source.join_type == JoinType::kLeft ||
         source.join_type == JoinType::kInner) &&
        right.TotalRows() >= kFlipMinBuildRows &&
        right.TotalRows() > left.TotalRows() * kFlipRatio && !left.HasSpill();
    Relation* build_side_mut = flip ? &left : &right;
    const Relation& build_side = *build_side_mut;
    Relation& probe_side = flip ? right : left;
    const bool hybrid = ShouldHybridJoin(probe_side, build_side);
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
    auto run_hybrid = [&]() -> StatusOr<Relation> {
      ++result.hybrid_hash_joins;
      ASSIGN_OR_RETURN(
          Relation, joined,
          (HybridHashJoin(std::move(left), std::move(right), left_columns,
                          right_columns, matches, want_left_nulls,
                          &result.join_comparisons, has_null_safe_key,
                          want_right_nulls)));
      joined.using_columns = result.using_columns;
      RecordJoinStatsAndTime(result, joined, context, join_begin);
      RETURN_IF_FAIL(ValidateResidualIfUnevaluated(
          joined, initial_join_comparisons, residual, residual_error, outer));
      return joined;
    };
    if (hybrid) {
      return run_hybrid();
    }
    ++result.in_memory_hash_joins;
    if (build_side_mut->HasColumnarOnly()) {
      RETURN_IF_FAIL(build_side_mut->EnsureRowsMaterialized());
      if (build_side_mut->HasSpill()) {
        if (result.in_memory_hash_joins > 0) {
          --result.in_memory_hash_joins;
        }
        return run_hybrid();
      }
    }
    if (probe_side.HasColumnarOnly() &&
        QueryMemoryBudget::Global().CanReserve(probe_side.TotalRows() * 128)) {
      RETURN_IF_FAIL(probe_side.EnsureRowsMaterialized());
    }
    const bool stream_is_left = !flip;
    const bool probe_outer_emit = flip ? want_right_nulls : want_left_nulls;
    const bool want_build_nulls = flip ? want_left_nulls : want_right_nulls;
    const auto& build_columns = flip ? left_columns : right_columns;
    const auto& probe_columns = flip ? right_columns : left_columns;
    const auto& build_key_offsets = flip ? left_key_offsets : right_key_offsets;
    const auto& probe_key_offsets = flip ? right_key_offsets : left_key_offsets;
    const std::span<const Row> build_rows = build_side.InMemoryRows();
    const Row* build_base = build_rows.empty() ? nullptr : build_rows.data();
    std::vector<char> build_matched(
        want_build_nulls ? build_side.TotalRows() : 0, 0);
    auto mark_build = [&](const Row& build_row) {
      if (!want_build_nulls || build_base == nullptr) {
        return;
      }
      const auto idx = static_cast<size_t>(&build_row - build_base);
      if (idx < build_matched.size()) {
        build_matched[idx] = 1;
      }
    };
    auto emit_unmatched_probe = [&](const Row& probe_row) {
      if (!probe_outer_emit) {
        return;
      }
      if (stream_is_left) {
        result.AddRow(ConcatRows(
            probe_row, Row(std::vector<Value>(right.schema.ColumnCount()))));
      } else {
        result.AddRow(ConcatRows(
            Row(std::vector<Value>(left.schema.ColumnCount())), probe_row));
      }
    };
    bool can_parallelize =
        !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_PROBE") &&
        (residual.empty() || compiled_residuals.has_value()) &&
        using_residuals.empty() && !has_null_safe_key &&
        !probe_side.HasSpill() &&
        probe_side.InMemoryRows().size() >= kParallelProbeMinLeftRows;
    const size_t probe_workers =
        can_parallelize
            ? ParallelWorkerCount(std::numeric_limits<size_t>::max())
            : 1;
    std::shared_ptr<QueryMemoryCharge> matched_charge;
    if (can_parallelize && want_build_nulls) {
      matched_charge = TryReserveQueryMemory(build_rows.size());
      can_parallelize = matched_charge != nullptr;
    }
    auto* matched_ptr = want_build_nulls ? &build_matched : nullptr;
    std::vector<uint64_t> build_matched_bits;
    auto* matched_bits_ptr = want_build_nulls ? &build_matched_bits : nullptr;
    const size_t fixed_row_bytes =
        FixedJoinRowBytes(left, right, result.schema);
    RETURN_IF_FAIL(DispatchInMemoryHashJoin(
        left, right, build_side, probe_side, left_columns, right_columns,
        build_columns, probe_columns, build_key_offsets, probe_key_offsets,
        has_null_safe_key, probe_outer_emit, stream_is_left, build_base,
        matched_ptr, matched_bits_ptr, fixed_row_bytes, can_parallelize,
        probe_workers, probe_residuals, &result, &residual_error, true, matches,
        mark_build, emit_unmatched_probe));

    if (want_build_nulls) {
      const size_t pad_cols =
          flip ? right.schema.ColumnCount() : left.schema.ColumnCount();
      if (!build_side.HasSpill() && !build_side.HasSharedRowsOnly() &&
          build_side.rows.size() >= 8192) {
        const size_t total_build = build_side.rows.size();
        const size_t workers = std::min<size_t>(
            ParallelWorkerCount(total_build / 4096), total_build);
        std::vector<Relation> shards(workers);
        std::vector<ExecutionRuntime> shard_runtimes(workers);
        for (size_t w = 0; w < workers; ++w) {
          shards[w].set_runtime(&shard_runtimes[w]);
          shards[w].schema = result.schema;
        }
        const size_t flush_granularity = Relation::ChargeFlushGranularity();
        RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
          Relation& local = shards[w];
          auto emit_row = [&](size_t i) {
            AppendRowWithFixedHint(
                local,
                PadMutableRowNulls(build_side_mut->rows[i], pad_cols, flip),
                fixed_row_bytes, flush_granularity);
          };
          if (!build_matched_bits.empty()) {
            const size_t total_words = build_matched_bits.size();
            const size_t w_beg = (total_words * w) / workers;
            const size_t w_end = (total_words * (w + 1)) / workers;
            size_t unmatched = 0;
            auto mask_for = [&](size_t k) {
              uint64_t inv = ~build_matched_bits[k];
              if (k + 1 == total_words && (total_build & 63) != 0) {
                inv &= (uint64_t{1} << (total_build & 63)) - 1;
              }
              return inv;
            };
            for (size_t k = w_beg; k < w_end; ++k) {
              unmatched += static_cast<size_t>(std::popcount(mask_for(k)));
            }
            if (unmatched > 0 && Relation::HasAmpleMemoryBudget()) {
              local.rows.reserve(std::min<size_t>(unmatched, 65536));
            }
            for (size_t k = w_beg; k < w_end; ++k) {
              uint64_t inv = mask_for(k);
              const size_t base_i = k * 64;
              while (inv != 0) {
                emit_row(base_i + static_cast<size_t>(std::countr_zero(inv)));
                inv &= (inv - 1);
              }
            }
            return;
          }
          const size_t begin = (total_build * w) / workers;
          const size_t end = (total_build * (w + 1)) / workers;
          size_t unmatched = 0;
          for (size_t i = begin; i < end; ++i) {
            if (i >= build_matched.size() || build_matched[i] == 0) {
              ++unmatched;
            }
          }
          if (unmatched > 0 && Relation::HasAmpleMemoryBudget()) {
            local.rows.reserve(std::min<size_t>(unmatched, 65536));
          }
          for (size_t i = begin; i < end; ++i) {
            if (i >= build_matched.size() || build_matched[i] == 0) {
              emit_row(i);
            }
          }
        }));
        if (result.runtime() != nullptr) {
          for (const auto& rt : shard_runtimes) {
            result.runtime()->relation_spills += rt.relation_spills;
          }
        }
        RETURN_IF_FAIL(Relation::MergeShardsInto(shards, &result));
      } else {
        size_t index = 0;
        RETURN_IF_FAIL(build_side.ForEachRow([&](const Row& build_row) {
          const bool matched =
              !build_matched_bits.empty()
                  ? ((build_matched_bits[index >> 6] >> (index & 63)) & 1ULL) !=
                        0
                  : (index < build_matched.size() && build_matched[index] != 0);
          if (!matched) {
            std::vector<Value> nulls(pad_cols);
            result.AddRow(flip ? ConcatRows(build_row, Row(std::move(nulls)))
                               : ConcatRows(Row(std::move(nulls)), build_row));
          }
          ++index;
        }));
      }
    }
    RETURN_IF_FAIL(result.FinishSpill());
    RETURN_IF_FAIL(result.GetStatus());
    if (left.uniform_cell_types && right.uniform_cell_types &&
        !result.HasSpill()) {
      result.uniform_cell_types = true;
    }
  }
  RETURN_IF_FAIL(result.FinishSpill());
  RETURN_IF_FAIL(result.GetStatus());
  result.peak_intermediate_rows =
      std::max(result.peak_intermediate_rows, result.TotalRows());
  if (context.execution_runtime() != nullptr) {
    context.execution_runtime()->join_ms += ElapsedMs(join_begin);
  }
  RETURN_IF_FAIL(ValidateResidualIfUnevaluated(
      result, initial_join_comparisons, residual, residual_error, outer));
  return result;
}

bool IsSubset(const std::unordered_set<size_t>& values,
              const std::unordered_set<size_t>& superset) {
  return std::ranges::all_of(values,
                             [&](size_t v) { return superset.contains(v); });
}

std::vector<SelectSource> ReduceOuterJoinsToInner(
    const SelectStatement& statement, const std::vector<Relation>& schemas,
    bool* reduced_all) {
  std::vector<SelectSource> reduced = statement.Sources();
  *reduced_all = false;
  if (reduced.size() != schemas.size()) {
    return reduced;
  }
  const Expression& where = statement.WhereClause();
  if (!where) {
    return reduced;
  }
  const auto predicates = AnalyzePredicates(where, schemas);
  if (!std::ranges::all_of(predicates, [](const PredicateInfo& p) {
        return p.resolved && !p.contains_query;
      })) {
    return reduced;
  }
  std::unordered_map<ColumnName, std::vector<size_t>> where_column_sources;
  for (const ColumnName& column : where->TouchedColumns()) {
    auto& sources = where_column_sources[column];
    for (size_t s = 0; s < schemas.size(); ++s) {
      if (LocalColumnOffset(schemas[s].schema, column)) {
        sources.push_back(s);
      }
    }
  }
  const auto rejects_side = [&](size_t begin, size_t end) {
    return ExpressionRejectsNullsWhere(
        where,
        [&](const ColumnName& column) {
          const auto found = where_column_sources.find(column);
          return found != where_column_sources.end() &&
                 std::ranges::any_of(found->second, [&](size_t s) {
                   return s >= begin && s < end;
                 });
        },
        true);
  };
  bool any_outer = false, all_reducible = true;
  for (size_t i = 1; i < reduced.size(); ++i) {
    const JoinType type = reduced[i].join_type;
    if (type != JoinType::kLeft && type != JoinType::kRight &&
        type != JoinType::kFull) {
      continue;
    }
    any_outer = true;
    if (reduced[i].query || reduced[i].unnest || reduced[i].from_nested_join) {
      all_reducible = false;
      continue;
    }
    const bool rejects = type == JoinType::kLeft ? rejects_side(i, i + 1)
                         : type == JoinType::kRight
                             ? rejects_side(0, i)
                             : (rejects_side(0, i) && rejects_side(i, i + 1));
    if (rejects) {
      reduced[i].join_type = JoinType::kInner;
    } else {
      all_reducible = false;
    }
  }
  *reduced_all = any_outer && all_reducible;
  return reduced;
}

}  // namespace tinylamb::relational_detail
