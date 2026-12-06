/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_fast_paths.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

// Lean proof: lean/TinylambOpt/PredicateAndRelationalLowering.lean
//   (partitioned_order_by_limit_band_pruning_sound)
StatusOr<std::optional<Relation>> TryExecutePartitionBandedOrderByLimit(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& inherited_ctes, bool columnar_output) {
  thread_local int band_depth = 0;
  if (band_depth > 0) {
    return std::optional<Relation>{};
  }
  if (!statement.WithQueries().empty() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr ||
      !statement.GroupBy().empty() || statement.IsGroupAll() ||
      statement.Having() || statement.Distinct() || statement.HasDistinctOn() ||
      statement.WithTies() || statement.AsStruct() || statement.ForUpdate() ||
      !statement.HasLimit() || statement.Limit() == 0 ||
      statement.Limit() > 4096 || statement.Offset() > 1024 ||
      statement.OrderBy().empty() || !statement.OrderBy()[0].ascending ||
      StatementContainsVolatileFunction(statement)) {
    return std::optional<Relation>{};
  }
  const Expression& ord0 = statement.OrderBy()[0].expression;
  if (!ord0 || ord0->Type() != TypeTag::kColumnValue) {
    return std::optional<Relation>{};
  }

  auto check_windows_partitioned_by =
      [](const Expression& root, std::string_view key_name,
         std::string_view src_alias, bool allow_agg_outside_win) -> bool {
    if (!root || ContainsParameterSlot(root)) {
      return !root;
    }
    auto walk = [&](auto& self, const Expression& e, bool inside_win) -> bool {
      if (!e) {
        return true;
      }
      if (e->Type() == TypeTag::kQueryExp) {
        return false;
      }
      if (e->Type() == TypeTag::kAggregateExp && !inside_win &&
          !allow_agg_outside_win) {
        return false;
      }
      if (e->Type() == TypeTag::kWindowFunctionExp) {
        const auto& wf = e->AsWindowFunctionCallExpression();
        const bool has_part =
            std::ranges::any_of(wf.partition_by, [&](const Expression& pe) {
              if (!pe || pe->Type() != TypeTag::kColumnValue) {
                return false;
              }
              const ColumnName& cn = pe->AsColumnValue().GetColumnName();
              return IdentifierEquals(cn.name, key_name) &&
                     (cn.schema.empty() || src_alias.empty() ||
                      IdentifierEquals(cn.schema, src_alias));
            });
        if (!has_part) {
          return false;
        }
        for (const Expression& ch : ExpressionChildren(e)) {
          if (!self(self, ch, true)) {
            return false;
          }
        }
        return true;
      }
      for (const Expression& ch : ExpressionChildren(e)) {
        if (!self(self, ch, inside_win)) {
          return false;
        }
      }
      return true;
    };
    return walk(walk, root, false);
  };

  // Walk down single-source derived wrappers (0..3 hops) to the 2-source join.
  std::string cur_key = ord0->AsColumnValue().GetColumnName().name;
  if (cur_key.empty() || cur_key == "*") {
    return std::optional<Relation>{};
  }
  const SelectStatement* cur = &statement;
  size_t spine_hops = 0;
  while (cur != nullptr && cur->Sources().size() == 1 && spine_hops < 4) {
    if (!cur->WithQueries().empty() || !cur->UnionAll().empty() ||
        cur->GetSetOperationTree() != nullptr || !cur->GroupBy().empty() ||
        cur->IsGroupAll() || cur->Having() || cur->Distinct() ||
        cur->HasDistinctOn() ||
        (cur != &statement &&
         (cur->HasLimit() || cur->Offset() != 0 || cur->WithTies())) ||
        ContainsQuery(cur->WhereClause()) ||
        ContainsAggregate(cur->WhereClause()) ||
        ContainsParameterSlot(cur->WhereClause()) ||
        StatementContainsVolatileFunction(*cur)) {
      return std::optional<Relation>{};
    }
    const SelectSource& s0 = cur->Sources()[0];
    if (!s0.query || s0.unnest || s0.is_lateral || s0.sample ||
        !s0.using_columns.empty() || s0.from_nested_join || s0.join_condition) {
      return std::optional<Relation>{};
    }
    const std::string sub_alias = s0.alias;
    bool is_star =
        cur->SelectList().size() == 1 && cur->SelectList()[0].expression &&
        cur->SelectList()[0].expression->Type() == TypeTag::kColumnValue &&
        cur->SelectList()[0].expression->AsColumnValue().GetColumnName().name ==
            "*" &&
        cur->SelectList()[0].star_modifiers == nullptr;
    std::string next_key;
    if (is_star) {
      next_key = cur_key;
    } else {
      for (size_t idx = 0; idx < cur->SelectList().size(); ++idx) {
        const NamedExpression& it = cur->SelectList()[idx];
        if (!it.expression || it.star_modifiers != nullptr) {
          return std::optional<Relation>{};
        }
        if (IdentifierEquals(ProjectionName(it, idx), cur_key)) {
          if (it.expression->Type() != TypeTag::kColumnValue) {
            return std::optional<Relation>{};
          }
          const ColumnName& cn = it.expression->AsColumnValue().GetColumnName();
          if (!cn.schema.empty() && !sub_alias.empty() &&
              !IdentifierEquals(cn.schema, sub_alias)) {
            return std::optional<Relation>{};
          }
          next_key = cn.name;
        }
      }
      if (next_key.empty()) {
        return std::optional<Relation>{};
      }
    }
    for (const NamedExpression& it : cur->SelectList()) {
      if (!check_windows_partitioned_by(it.expression, next_key, sub_alias,
                                        false)) {
        return std::optional<Relation>{};
      }
    }
    if (!check_windows_partitioned_by(cur->Qualify(), next_key, sub_alias,
                                      false) ||
        !check_windows_partitioned_by(cur->WhereClause(), next_key, sub_alias,
                                      false)) {
      return std::optional<Relation>{};
    }
    cur_key = std::move(next_key);
    cur = s0.query.get();
    ++spine_hops;
  }

  if (cur == nullptr || cur->Sources().size() != 2 ||
      !cur->WithQueries().empty() || !cur->UnionAll().empty() ||
      cur->GetSetOperationTree() != nullptr || !cur->GroupBy().empty() ||
      cur->IsGroupAll() || cur->Having() || cur->Distinct() ||
      cur->HasDistinctOn() || cur->HasLimit() || cur->Offset() != 0 ||
      cur->Qualify() || HasWindowFunctions(*cur) ||
      ContainsQuery(cur->WhereClause()) ||
      ContainsParameterSlot(cur->WhereClause()) ||
      StatementContainsVolatileFunction(*cur)) {
    return std::optional<Relation>{};
  }
  const SelectSource& js0 = cur->Sources()[0];
  const SelectSource& js1 = cur->Sources()[1];
  if (!js0.query || !js1.query || js0.unnest || js1.unnest || js0.is_lateral ||
      js1.is_lateral || js0.sample || js1.sample ||
      !js0.using_columns.empty() || !js1.using_columns.empty() ||
      js0.from_nested_join || js1.from_nested_join || js0.alias.empty() ||
      js1.alias.empty() || js0.join_condition ||
      (js1.join_type != JoinType::kFull && js1.join_type != JoinType::kInner &&
       js1.join_type != JoinType::kLeft && js1.join_type != JoinType::kRight)) {
    return std::optional<Relation>{};
  }
  for (const NamedExpression& it : cur->SelectList()) {
    if (!it.expression || it.star_modifiers != nullptr ||
        ContainsQuery(it.expression) || ContainsAggregate(it.expression) ||
        ContainsParameterSlot(it.expression)) {
      return std::optional<Relation>{};
    }
  }

  // Extract `(k0_out, k1_out)` from the join's projected partition key
  // `cur_key` (e.g. `CASE WHEN NOT web.item_sk IS NULL THEN web.item_sk ELSE
  // store.item_sk END` or `COALESCE(web.item_sk, store.item_sk)`).
  Expression key_proj;
  for (size_t idx = 0; idx < cur->SelectList().size(); ++idx) {
    if (IdentifierEquals(ProjectionName(cur->SelectList()[idx], idx),
                         cur_key)) {
      key_proj = cur->SelectList()[idx].expression;
      break;
    }
  }
  if (!key_proj) {
    return std::optional<Relation>{};
  }
  auto match_side_col = [&](const Expression& e, std::string_view want_alias,
                            std::string* col_out) -> bool {
    if (!e || e->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& cn = e->AsColumnValue().GetColumnName();
    if (!IdentifierEquals(cn.schema, want_alias) || cn.name.empty() ||
        cn.name == "*") {
      return false;
    }
    *col_out = cn.name;
    return true;
  };
  std::string k0_out;
  std::string k1_out;
  if (key_proj->Type() == TypeTag::kCaseExp) {
    const auto& ce = key_proj->AsCaseExpression();
    if (ce.when_clauses_.size() == 1 && ce.else_clause_ &&
        ce.when_clauses_[0].first &&
        ce.when_clauses_[0].first->Type() == TypeTag::kUnaryExp) {
      const auto& ue = ce.when_clauses_[0].first->AsUnaryExpression();
      std::string cond_c;
      std::string then_c0;
      std::string then_c1;
      std::string else_c0;
      std::string else_c1;
      if (ue.Op() == UnaryOperation::kIsNotNull) {
        if (match_side_col(ue.Child(), js0.alias, &cond_c) &&
            match_side_col(ce.when_clauses_[0].second, js0.alias, &then_c0) &&
            IdentifierEquals(cond_c, then_c0) &&
            match_side_col(ce.else_clause_, js1.alias, &else_c1)) {
          k0_out = then_c0;
          k1_out = else_c1;
        } else if (match_side_col(ue.Child(), js1.alias, &cond_c) &&
                   match_side_col(ce.when_clauses_[0].second, js1.alias,
                                  &then_c1) &&
                   IdentifierEquals(cond_c, then_c1) &&
                   match_side_col(ce.else_clause_, js0.alias, &else_c0)) {
          k0_out = else_c0;
          k1_out = then_c1;
        }
      } else if (ue.Op() == UnaryOperation::kIsNull) {
        if (match_side_col(ue.Child(), js0.alias, &cond_c) &&
            match_side_col(ce.when_clauses_[0].second, js1.alias, &then_c1) &&
            match_side_col(ce.else_clause_, js0.alias, &else_c0) &&
            IdentifierEquals(cond_c, else_c0)) {
          k0_out = else_c0;
          k1_out = then_c1;
        }
      }
    }
  } else if (key_proj->Type() == TypeTag::kFunctionCallExp &&
             IdentifierEquals(key_proj->AsFunctionCallExpression().FuncName(),
                              "coalesce") &&
             key_proj->AsFunctionCallExpression().Args().size() == 2) {
    const auto& args = key_proj->AsFunctionCallExpression().Args();
    if (!match_side_col(args[0], js0.alias, &k0_out) ||
        !match_side_col(args[1], js1.alias, &k1_out)) {
      k0_out.clear();
      k1_out.clear();
    }
  } else if ((js1.join_type == JoinType::kInner ||
              js1.join_type == JoinType::kLeft) &&
             match_side_col(key_proj, js0.alias, &k0_out)) {
    // k1_out inferred from ON equality below.
  }
  if (k0_out.empty()) {
    return std::optional<Relation>{};
  }

  // Verify ON condition contains `js0.k0_out = js1.k1_out`.
  bool found_key_eq = false;
  for (const Expression& jc : SplitConjuncts(js1.join_condition)) {
    if (!jc || jc->Type() != TypeTag::kBinaryExp ||
        jc->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
      continue;
    }
    const auto& bin = jc->AsBinaryExpression();
    std::string c0;
    std::string c1;
    if ((match_side_col(bin.Left(), js0.alias, &c0) &&
         match_side_col(bin.Right(), js1.alias, &c1)) ||
        (match_side_col(bin.Right(), js0.alias, &c0) &&
         match_side_col(bin.Left(), js1.alias, &c1))) {
      if (IdentifierEquals(c0, k0_out) &&
          (k1_out.empty() || IdentifierEquals(c1, k1_out))) {
        k1_out = c1;
        found_key_eq = true;
        break;
      }
    }
  }
  if (!found_key_eq || k1_out.empty()) {
    return std::optional<Relation>{};
  }

  struct BranchBandTarget {
    ColumnName base_col;
    bool guaranteed_non_null{false};
    int64_t min_int{1};
    uint64_t est_rows{0};
  };
  auto inspect_grouped_branch =
      [&](const SelectStatement& qb,
          std::string_view want_out) -> std::optional<BranchBandTarget> {
    if (!qb.WithQueries().empty() || !qb.UnionAll().empty() ||
        qb.GetSetOperationTree() != nullptr || qb.GroupBy().empty() ||
        qb.IsGroupAll() || qb.Distinct() || qb.HasDistinctOn() ||
        qb.HasLimit() || qb.Offset() != 0 || qb.Qualify() || qb.Having() ||
        ContainsQuery(qb.WhereClause()) ||
        ContainsParameterSlot(qb.WhereClause()) ||
        StatementContainsVolatileFunction(qb)) {
      return std::nullopt;
    }
    ColumnName raw_col;
    bool found_out = false;
    for (size_t idx = 0; idx < qb.SelectList().size(); ++idx) {
      const NamedExpression& it = qb.SelectList()[idx];
      if (!it.expression || it.star_modifiers != nullptr) {
        return std::nullopt;
      }
      if (IdentifierEquals(ProjectionName(it, idx), want_out)) {
        if (it.expression->Type() != TypeTag::kColumnValue) {
          return std::nullopt;
        }
        raw_col = it.expression->AsColumnValue().GetColumnName();
        found_out = true;
      }
    }
    if (!found_out || raw_col.name.empty() || raw_col.name == "*") {
      return std::nullopt;
    }
    const bool in_gby =
        std::ranges::any_of(qb.GroupBy(), [&](const Expression& gk) {
          if (!gk || gk->Type() != TypeTag::kColumnValue) {
            return false;
          }
          const ColumnName& gc = gk->AsColumnValue().GetColumnName();
          return IdentifierEquals(gc.name, raw_col.name) &&
                 (gc.schema.empty() || raw_col.schema.empty() ||
                  IdentifierEquals(gc.schema, raw_col.schema));
        });
    if (!in_gby) {
      return std::nullopt;
    }
    size_t hits = 0;
    BranchBandTarget target;
    for (const SelectSource& bs : qb.Sources()) {
      if (bs.table.empty() || bs.query != nullptr || bs.unnest ||
          bs.is_lateral || bs.sample || !bs.using_columns.empty() ||
          bs.from_nested_join || inherited_ctes.contains(bs.table)) {
        return std::nullopt;
      }
      auto tbl_or = context.GetTable(bs.table);
      if (!tbl_or.HasValue() || tbl_or.Value() == nullptr) {
        return std::nullopt;
      }
      const std::shared_ptr<Table>& tbl = tbl_or.Value();
      const std::string balias = bs.alias.empty() ? bs.table : bs.alias;
      if (!raw_col.schema.empty() &&
          !IdentifierEquals(raw_col.schema, balias) &&
          !IdentifierEquals(raw_col.schema, bs.table)) {
        continue;
      }
      if (bs.join_type != JoinType::kCross &&
          bs.join_type != JoinType::kInner) {
        return std::nullopt;
      }
      const Schema& bschema = tbl->GetSchema();
      const int off = bschema.Offset(ColumnName("", raw_col.name));
      if (off < 0) {
        continue;
      }
      const auto slot = static_cast<slot_t>(off);
      const Column& cm = bschema.GetColumn(slot);
      if (cm.Type() != ValueType::kInt64 || cm.IsUnsigned()) {
        return std::nullopt;
      }
      ++hits;
      target.base_col = ColumnName(balias, cm.Name().name);
      target.est_rows = tbl->BackingColumnarRowCount();
      if (auto st = context.GetStats(bs.table); st.HasValue()) {
        target.est_rows =
            std::max<uint64_t>(target.est_rows, st.Value()->Rows());
      }
      const uint64_t gen = tbl->LayoutGeneration();
      const page_id_t first_pid = tbl->FirstPageId();
      if (const auto lst = tbl->GetLSTableStore();
          lst != nullptr && lst->uncommitted_owner_txn == 0 &&
          lst->layout_generation == gen && lst->first_pid == first_pid) {
        if (slot < lst->column_min_int.size() && lst->total_rows > 0) {
          target.min_int = lst->column_min_int[slot];
        }
        if (slot < lst->column_has_null.size() &&
            lst->column_has_null[slot] == 0 &&
            !context.txn_.HasAnyPageVersionChains() &&
            (context.txn_.IsReadOnly() || context.txn_.WriteSetEmpty())) {
          target.guaranteed_non_null = true;
        }
      } else if (const auto tlcs = tbl->GetBackingTlcsStore();
                 gen != 0 && !tbl->RowsRewrittenInPlace() && tlcs != nullptr &&
                 tlcs->LayoutGeneration() == gen &&
                 tlcs->FirstPageId() == first_pid && tlcs->TotalRows() > 0 &&
                 tlcs->HasColumnSynopses() &&
                 slot < tlcs->ColumnSynopses().size()) {
        const auto& syn = tlcs->ColumnSynopses()[slot];
        if (syn.min_int <= syn.max_int) {
          target.min_int = syn.min_int;
        }
        if (!syn.has_null && !context.txn_.HasAnyPageVersionChains() &&
            (context.txn_.IsReadOnly() || context.txn_.WriteSetEmpty())) {
          target.guaranteed_non_null = true;
        }
      }
    }
    if (hits != 1) {
      return std::nullopt;
    }
    for (const Expression& wconj : SplitConjuncts(qb.WhereClause())) {
      if (wconj && wconj->Type() == TypeTag::kUnaryExp &&
          wconj->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull &&
          wconj->AsUnaryExpression().Child() &&
          wconj->AsUnaryExpression().Child()->Type() == TypeTag::kColumnValue) {
        const ColumnName& wc =
            wconj->AsUnaryExpression().Child()->AsColumnValue().GetColumnName();
        if (IdentifierEquals(wc.name, target.base_col.name) &&
            (wc.schema.empty() ||
             IdentifierEquals(wc.schema, target.base_col.schema))) {
          target.guaranteed_non_null = true;
        }
      }
    }
    for (const NamedExpression& it : qb.SelectList()) {
      if (!check_windows_partitioned_by(it.expression, target.base_col.name,
                                        target.base_col.schema, true)) {
        return std::nullopt;
      }
    }
    return target;
  };

  const auto t0 = inspect_grouped_branch(*js0.query, k0_out);
  const auto t1 = inspect_grouped_branch(*js1.query, k1_out);
  if (!t0.has_value() || !t1.has_value() ||
      (t0->est_rows + t1->est_rows) < 100000) {
    return std::optional<Relation>{};
  }

  const int64_t lo_bound = std::min(t0->min_int, t1->min_int);
  const int64_t need_rows =  // NOLINT(modernize-use-auto)
      static_cast<int64_t>(statement.Limit() + statement.Offset());
  const std::array<int64_t, 2> band_widths{
      std::max<int64_t>(384, need_rows * 4),
      std::max<int64_t>(4096, need_rows * 32)};
  const bool nulls_in_prefix =
      statement.OrderBy()[0].nulls_first.value_or(true);

  struct BandDepthGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    int* depth;
    explicit BandDepthGuard(int* d) : depth(d) { ++(*depth); }
    ~BandDepthGuard() { --(*depth); }
  } depth_guard(&band_depth);

  auto make_band_pred = [&](const BranchBandTarget& tgt, int64_t hi) {
    Expression le =
        BinaryExpressionExp(std::make_shared<ColumnValue>(tgt.base_col),
                            BinaryOperation::kLessThanEquals,
                            std::make_shared<ConstantValue>(Value(hi)));
    if (!nulls_in_prefix || tgt.guaranteed_non_null) {
      return le;
    }
    return BinaryExpressionExp(std::make_shared<UnaryExpression>(
                                   std::make_shared<ColumnValue>(tgt.base_col),
                                   UnaryOperation::kIsNull),
                               BinaryOperation::kOr, std::move(le));
  };

  for (int64_t width : band_widths) {
    int64_t hi_bound = 0;
    if (__builtin_add_overflow(lo_bound, width, &hi_bound)) {
      break;
    }
    SelectStatement banded_root(statement);
    SelectStatement* edit = &banded_root;
    for (size_t h = 0; h < spine_hops; ++h) {
      std::vector<SelectSource> srcs = edit->Sources();
      srcs[0].query = std::make_shared<SelectStatement>(*srcs[0].query);
      SelectStatement* next_edit = srcs[0].query.get();
      edit->SetSources(std::move(srcs));
      edit = next_edit;
    }
    std::vector<SelectSource> jsrcs = edit->Sources();
    auto q0_copy = std::make_shared<SelectStatement>(*jsrcs[0].query);
    auto q1_copy = std::make_shared<SelectStatement>(*jsrcs[1].query);
    Expression p0 = make_band_pred(*t0, hi_bound);
    Expression p1 = make_band_pred(*t1, hi_bound);
    q0_copy->SetWhereClause(q0_copy->WhereClause()
                                ? BinaryExpressionExp(q0_copy->WhereClause(),
                                                      BinaryOperation::kAnd,
                                                      std::move(p0))
                                : std::move(p0));
    q1_copy->SetWhereClause(q1_copy->WhereClause()
                                ? BinaryExpressionExp(q1_copy->WhereClause(),
                                                      BinaryOperation::kAnd,
                                                      std::move(p1))
                                : std::move(p1));
    jsrcs[0].query = std::move(q0_copy);
    jsrcs[1].query = std::move(q1_copy);
    edit->SetSources(std::move(jsrcs));

    ASSIGN_OR_RETURN(Relation, cand_rel,
                     ExecuteQuery(context, banded_root, nullptr, inherited_ctes,
                                  nullptr, columnar_output));
    RETURN_IF_FAIL(cand_rel.GetStatus());
    if (!cand_rel.HasSpill() && cand_rel.TotalRows() >= statement.Limit()) {
      if (!columnar_output && cand_rel.HasColumnarOnly()) {
        RETURN_IF_FAIL(cand_rel.EnsureRowsMaterialized());
      }
      return std::optional<Relation>(std::move(cand_rel));
    }
  }
  return std::optional<Relation>{};
}

// Lean proof:
// lean/TinylambOpt/ResearchProofs/SemijoinFiltersAndGroupThresholds.lean
//   (LexicographicDimPrefixTopK_sound)
// When a top-level ORDER BY <dim_col>, ... LIMIT K joins a small base
// dimension table D (e.g. `store`, <= 50k rows) against a derived-table
// pipeline whose windows/aggregates are partitioned/grouped by the equijoin
// key (e.g. TPC-DS Q65 `s_store_sk = sc.ss_store_sk` with `ORDER BY
// s_store_name, i_item_desc LIMIT 100`), scan D first, group its non-NULL
// INT64 join keys by distinct <dim_col> in exact ORDER BY order, and evaluate
// only a leading prefix of groups by pushing `IN (prefix_pks)` into both D and
// the derived pipeline.  Once the prefix yields >= LIMIT + OFFSET rows, the
// remaining dimension groups cannot affect the Top-K output.
StatusOr<std::optional<Relation>> TryExecuteLexicographicDimPrefixTopK(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& inherited_ctes, bool columnar_output) {
  static const bool disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_LEX_DIM_PREFIX_TOPK") !=
      nullptr;
  thread_local int lex_prefix_depth = 0;
  if (disabled || lex_prefix_depth > 0) {
    return std::optional<Relation>{};
  }
  if (!statement.WithQueries().empty() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr ||
      !statement.GroupBy().empty() || statement.IsGroupAll() ||
      statement.Having() || statement.Qualify() || statement.Distinct() ||
      statement.HasDistinctOn() || statement.WithTies() ||
      statement.AsStruct() || statement.ForUpdate() || !statement.HasLimit() ||
      statement.Limit() == 0 || statement.Limit() > 4096 ||
      statement.Offset() > 1024 || statement.OrderBy().empty() ||
      statement.Sources().size() < 2 || HasWindowFunctions(statement) ||
      StatementContainsVolatileFunction(statement) ||
      ContainsQuery(statement.WhereClause()) ||
      ContainsParameterSlot(statement.WhereClause())) {
    return std::optional<Relation>{};
  }
  const auto& ord0_term = statement.OrderBy()[0];
  if (!ord0_term.expression ||
      ord0_term.expression->Type() != TypeTag::kColumnValue) {
    return std::optional<Relation>{};
  }
  const ColumnName& ord0_cn =
      ord0_term.expression->AsColumnValue().GetColumnName();
  if (ord0_cn.name.empty() || ord0_cn.name == "*") {
    return std::optional<Relation>{};
  }

  // Validate outer sources: all inner/cross, no lateral/unnest/sample/USING.
  const auto& sources = statement.Sources();
  for (size_t i = 0; i < sources.size(); ++i) {
    const SelectSource& src = sources[i];
    if (src.unnest != nullptr || src.is_lateral || src.sample.has_value() ||
        !src.using_columns.empty() || src.from_nested_join ||
        (i > 0 && src.join_type != JoinType::kInner &&
         src.join_type != JoinType::kCross)) {
      return std::optional<Relation>{};
    }
  }

  // Locate the base dimension source owning `ord0_cn`.
  if (ord0_cn.schema.empty()) {
    for (size_t i = 0; i < statement.SelectList().size(); ++i) {
      const auto& ne = statement.SelectList()[i];
      if (!IdentifierEquals(ProjectionName(ne, i), ord0_cn.name)) {
        continue;
      }
      if (!ne.expression || ne.expression->Type() != TypeTag::kColumnValue) {
        return std::optional<Relation>{};
      }
      const ColumnName& mapped = ne.expression->AsColumnValue().GetColumnName();
      if (!IdentifierEquals(mapped.name, ord0_cn.name)) {
        return std::optional<Relation>{};
      }
    }
  }
  std::optional<size_t> dim_idx;
  std::shared_ptr<Table> dim_table;
  slot_t ord0_slot = 0;
  for (size_t i = 0; i < sources.size(); ++i) {
    const SelectSource& src = sources[i];
    if (src.table.empty() || src.query != nullptr ||
        inherited_ctes.contains(AsciiToLower(src.table))) {
      continue;
    }
    const std::string alias = src.alias.empty() ? src.table : src.alias;
    if (!ord0_cn.schema.empty() && !IdentifierEquals(ord0_cn.schema, alias) &&
        !IdentifierEquals(ord0_cn.schema, src.table)) {
      continue;
    }
    auto tbl_or = context.GetTable(src.table);
    if (!tbl_or.HasValue() || !tbl_or.Value()) {
      continue;
    }
    const Schema& sch = tbl_or.Value()->GetSchema();
    const int off = sch.Offset(ColumnName("", ord0_cn.name));
    if (off < 0) {
      continue;
    }
    if (dim_idx.has_value()) {
      // Ambiguous column name across multiple base tables.
      return std::optional<Relation>{};
    }
    dim_idx = i;
    dim_table = tbl_or.Value();
    ord0_slot = static_cast<slot_t>(off);
  }
  if (!dim_idx || !dim_table) {
    return std::optional<Relation>{};
  }
  constexpr uint64_t kMaxSmallDimRows = 50000;
  if (dim_table->BackingColumnarRowCount() > kMaxSmallDimRows) {
    return std::optional<Relation>{};
  }
  const Schema& dim_schema = dim_table->GetSchema();
  const Column& ord0_col = dim_schema.GetColumn(ord0_slot);
  if ((ord0_col.Type() != ValueType::kVarChar &&
       ord0_col.Type() != ValueType::kInt64 &&
       ord0_col.Type() != ValueType::kDate) ||
      ord0_col.IsUnsigned()) {
    return std::optional<Relation>{};
  }

  // Collect all outer conjuncts (WHERE + INNER JOIN ON) and find an equijoin
  // `dim_pk = drv_key` linking `dim_idx` to a derived-table source `drv_idx`.
  std::vector<Expression> all_conjuncts;
  if (statement.WhereClause()) {
    auto wc = SplitConjuncts(statement.WhereClause());
    all_conjuncts.insert(all_conjuncts.end(), wc.begin(), wc.end());
  }
  for (const SelectSource& src : sources) {
    if (src.join_condition) {
      auto jc = SplitConjuncts(src.join_condition);
      all_conjuncts.insert(all_conjuncts.end(), jc.begin(), jc.end());
    }
  }

  const std::string dim_alias = sources[*dim_idx].alias.empty()
                                    ? sources[*dim_idx].table
                                    : sources[*dim_idx].alias;
  auto is_dim_col = [&](const ColumnName& cn) -> std::optional<slot_t> {
    if (!cn.schema.empty() && !IdentifierEquals(cn.schema, dim_alias) &&
        !IdentifierEquals(cn.schema, sources[*dim_idx].table)) {
      return std::nullopt;
    }
    const int off = dim_schema.Offset(ColumnName("", cn.name));
    if (off < 0) {
      return std::nullopt;
    }
    return static_cast<slot_t>(off);
  };

  auto find_derived_col = [&](const ColumnName& cn)
      -> std::optional<std::pair<size_t, std::string>> {
    std::optional<std::pair<size_t, std::string>> found;
    for (size_t i = 0; i < sources.size(); ++i) {
      if (i == *dim_idx || !sources[i].query) {
        continue;
      }
      if (!cn.schema.empty() &&
          !IdentifierEquals(cn.schema, sources[i].alias)) {
        continue;
      }
      const SelectStatement& q = *sources[i].query;
      for (size_t oi = 0; oi < q.SelectList().size(); ++oi) {
        const std::string out_nm = ProjectionName(q.SelectList()[oi], oi);
        if (IdentifierEquals(out_nm, cn.name)) {
          if (found.has_value()) {
            return std::nullopt;
          }
          found = {i, out_nm};
          break;
        }
      }
    }
    return found;
  };

  std::optional<size_t> drv_idx;
  Expression dim_pk_expr;
  std::string drv_key_out_name;
  for (const Expression& conj : all_conjuncts) {
    if (!conj || conj->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& bin = conj->AsBinaryExpression();
    if (bin.Op() != BinaryOperation::kEquals || !bin.Left() || !bin.Right() ||
        bin.Left()->Type() != TypeTag::kColumnValue ||
        bin.Right()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& lcn = bin.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rcn = bin.Right()->AsColumnValue().GetColumnName();
    auto ldim = is_dim_col(lcn);
    auto rdim = is_dim_col(rcn);
    if (ldim && !rdim) {
      if (auto rdrv = find_derived_col(rcn)) {
        const Column& pk_col = dim_schema.GetColumn(*ldim);
        if (pk_col.Type() == ValueType::kInt64 && !pk_col.IsUnsigned()) {
          dim_pk_expr = bin.Left();
          drv_idx = rdrv->first;
          drv_key_out_name = rdrv->second;
          break;
        }
      }
    } else if (rdim && !ldim) {
      if (auto ldrv = find_derived_col(lcn)) {
        const Column& pk_col = dim_schema.GetColumn(*rdim);
        if (pk_col.Type() == ValueType::kInt64 && !pk_col.IsUnsigned()) {
          dim_pk_expr = bin.Right();
          drv_idx = ldrv->first;
          drv_key_out_name = ldrv->second;
          break;
        }
      }
    }
  }
  if (!drv_idx || !dim_pk_expr) {
    return std::optional<Relation>{};
  }

  // Walk down `sources[*drv_idx].query` (0..3 single-source wrapper hops) to
  // the deepest grouped/base query, verifying every window is partitioned by
  // the tracked key and every GROUP BY contains the tracked key.
  auto col_matches_tracked = [](const ColumnName& cn, const ColumnName& tracked,
                                bool multi_source) -> bool {
    if (!IdentifierEquals(cn.name, tracked.name)) {
      return false;
    }
    if (multi_source) {
      return IdentifierEquals(cn.schema, tracked.schema);
    }
    return cn.schema.empty() || tracked.schema.empty() ||
           IdentifierEquals(cn.schema, tracked.schema);
  };
  auto check_windows_partitioned = [&](const Expression& root,
                                       const ColumnName& key_cn,
                                       bool multi_source) -> bool {
    if (!root) {
      return true;
    }
    auto walk = [&](auto& self, const Expression& e) -> bool {
      if (!e) {
        return true;
      }
      if (e->Type() == TypeTag::kQueryExp) {
        return false;
      }
      if (e->Type() == TypeTag::kWindowFunctionExp) {
        const auto& wf = e->AsWindowFunctionCallExpression();
        const bool has_part =
            std::ranges::any_of(wf.partition_by, [&](const Expression& pe) {
              return pe && pe->Type() == TypeTag::kColumnValue &&
                     col_matches_tracked(pe->AsColumnValue().GetColumnName(),
                                         key_cn, multi_source);
            });
        if (!has_part) {
          return false;
        }
      }
      for (const Expression& ch : ExpressionChildren(e)) {
        if (!self(self, ch)) {
          return false;
        }
      }
      return true;
    };
    return walk(walk, root);
  };

  size_t drv_hops = 0;
  std::string tracked_key = drv_key_out_name;
  const SelectStatement* cur = sources[*drv_idx].query.get();
  ColumnName deepest_key_col;
  while (cur != nullptr && drv_hops <= 3) {
    if (!cur->WithQueries().empty() || !cur->UnionAll().empty() ||
        cur->GetSetOperationTree() != nullptr || cur->IsGroupAll() ||
        cur->Having() || cur->HasLimit() || cur->Offset() != 0 ||
        cur->WithTies() || cur->Distinct() || cur->HasDistinctOn() ||
        StatementContainsVolatileFunction(*cur) ||
        ContainsQuery(cur->WhereClause()) ||
        ContainsParameterSlot(cur->WhereClause())) {
      return std::optional<Relation>{};
    }
    // Map `tracked_key` through `cur->SelectList()`.
    std::optional<ColumnName> mapped_cn;
    for (size_t oi = 0; oi < cur->SelectList().size(); ++oi) {
      if (IdentifierEquals(ProjectionName(cur->SelectList()[oi], oi),
                           tracked_key)) {
        const Expression& e = cur->SelectList()[oi].expression;
        if (!e || e->Type() != TypeTag::kColumnValue) {
          return std::optional<Relation>{};
        }
        mapped_cn = e->AsColumnValue().GetColumnName();
        break;
      }
    }
    if (!mapped_cn || mapped_cn->name.empty() || mapped_cn->name == "*") {
      return std::optional<Relation>{};
    }
    const bool multi_source = cur->Sources().size() > 1;
    // All windows on this level must be partitioned by `*mapped_cn`.
    for (const NamedExpression& it : cur->SelectList()) {
      if (!check_windows_partitioned(it.expression, *mapped_cn, multi_source)) {
        return std::optional<Relation>{};
      }
    }
    if (!check_windows_partitioned(cur->Qualify(), *mapped_cn, multi_source)) {
      return std::optional<Relation>{};
    }
    // If this level has GROUP BY, `*mapped_cn` must be a GROUP BY key.
    if (!cur->GroupBy().empty()) {
      const bool in_gby =
          std::ranges::any_of(cur->GroupBy(), [&](const Expression& gk) {
            return gk && gk->Type() == TypeTag::kColumnValue &&
                   col_matches_tracked(gk->AsColumnValue().GetColumnName(),
                                       *mapped_cn, multi_source);
          });
      if (!in_gby) {
        return std::optional<Relation>{};
      }
    }
    // If this level wraps a single derived table, descend; otherwise stop here.
    if (cur->Sources().size() == 1 && cur->Sources()[0].query != nullptr &&
        cur->Sources()[0].unnest == nullptr && !cur->Sources()[0].is_lateral &&
        !cur->Sources()[0].sample.has_value()) {
      tracked_key = mapped_cn->name;
      cur = cur->Sources()[0].query.get();
      ++drv_hops;
      continue;
    }
    // Deepest level: must be base tables (all inner/cross) and not a tiny scan.
    if (cur->Sources().empty()) {
      return std::optional<Relation>{};
    }
    bool all_base_ok = true;
    for (size_t bi = 0; bi < cur->Sources().size(); ++bi) {
      const SelectSource& bs = cur->Sources()[bi];
      if (bs.table.empty() || bs.query != nullptr || bs.unnest != nullptr ||
          bs.is_lateral || bs.sample.has_value() || !bs.using_columns.empty() ||
          inherited_ctes.contains(AsciiToLower(bs.table)) ||
          (bi > 0 && bs.join_type != JoinType::kInner &&
           bs.join_type != JoinType::kCross)) {
        all_base_ok = false;
        break;
      }
    }
    if (!all_base_ok) {
      return std::optional<Relation>{};
    }
    deepest_key_col = *mapped_cn;
    break;
  }
  if (deepest_key_col.name.empty()) {
    return std::optional<Relation>{};
  }

  // Scan the small dimension table `dim_idx` once to order and group its PKs
  // by distinct `ord0` values in exact ORDER BY order.
  SelectStatement dim_scan;
  SelectSource dim_src = sources[*dim_idx];
  dim_src.join_type = JoinType::kInner;
  dim_src.join_condition = Expression{};
  dim_scan.SetSources({std::move(dim_src)});
  dim_scan.SetSelectList({NamedExpression("__ord0", ord0_term.expression),
                          NamedExpression("__dpk", dim_pk_expr)});
  bool dim_where_applied = false;
  ASSIGN_OR_RETURN(
      Relation, dim_rel,
      (BuildInput(context, dim_scan, nullptr, inherited_ctes,
                  &dim_where_applied, nullptr, /*ignore_projection_star=*/false,
                  /*columnar_output=*/false)));
  RETURN_IF_FAIL(dim_rel.EnsureRowsMaterialized());
  if (dim_rel.HasSpill() || dim_rel.rows.empty() ||
      dim_rel.rows.size() > kMaxSmallDimRows) {
    return std::optional<Relation>{};
  }
  const auto dim_ord_off = LocalColumnOffset(dim_rel.schema, ord0_cn);
  const auto dim_pk_off = LocalColumnOffset(
      dim_rel.schema, dim_pk_expr->AsColumnValue().GetColumnName());
  if (!dim_ord_off || !dim_pk_off) {
    return std::optional<Relation>{};
  }

  struct DimEntry {
    Value ord_val;
    int64_t pk{0};
  };
  std::vector<DimEntry> entries;
  entries.reserve(dim_rel.rows.size());
  for (const Row& r : dim_rel.rows) {
    const Value& pkv = r[*dim_pk_off];
    if (pkv.IsNull() || pkv.type != ValueType::kInt64 || pkv.IsUnsigned()) {
      continue;
    }
    entries.push_back(
        DimEntry{.ord_val = r[*dim_ord_off], .pk = pkv.value.int_value});
  }
  if (entries.empty()) {
    return std::optional<Relation>{};
  }

  const bool asc = ord0_term.ascending;
  const bool nulls_first = ord0_term.nulls_first.value_or(asc);
  auto ord_less = [&](const Value& a, const Value& b) -> bool {
    if (a.IsNull() && b.IsNull()) {
      return false;
    }
    if (a.IsNull()) {
      return nulls_first;
    }
    if (b.IsNull()) {
      return !nulls_first;
    }
    if (a.type == ValueType::kVarChar && b.type == ValueType::kVarChar) {
      const int cmp = CompareForOrderBy(a, b);
      return asc ? (cmp < 0) : (cmp > 0);
    }
    return asc ? (a.value.int_value < b.value.int_value)
               : (a.value.int_value > b.value.int_value);
  };
  auto ord_eq = [](const Value& a, const Value& b) -> bool {
    if (a.IsNull() && b.IsNull()) {
      return true;
    }
    if (a.IsNull() || b.IsNull()) {
      return false;
    }
    if (a.type == ValueType::kVarChar && b.type == ValueType::kVarChar) {
      return CompareForOrderBy(a, b) == 0;
    }
    return a.value.int_value == b.value.int_value;
  };

  std::ranges::sort(entries, [&](const DimEntry& a, const DimEntry& b) {
    if (ord_less(a.ord_val, b.ord_val)) {
      return true;
    }
    if (ord_less(b.ord_val, a.ord_val)) {
      return false;
    }
    return a.pk < b.pk;
  });

  // Group PKs by distinct `ord_val` (all ties on `ord0` stay in one group).
  // Require each PK to belong to a single distinct `ord0` group so probing one
  // prefix group cannot accidentally match rows belonging to later groups.
  std::vector<std::vector<int64_t>> pk_groups;
  std::vector<Value> group_reps;
  std::unordered_set<int64_t> seen_pks_across_groups;
  for (const DimEntry& e : entries) {
    if (pk_groups.empty() || !ord_eq(e.ord_val, group_reps.back())) {
      pk_groups.emplace_back();
      group_reps.push_back(e.ord_val);
    }
    if (pk_groups.back().empty() || pk_groups.back().back() != e.pk) {
      if (!seen_pks_across_groups.insert(e.pk).second) {
        return std::optional<Relation>{};
      }
      pk_groups.back().push_back(e.pk);
    }
  }
  if (pk_groups.size() <= 1) {
    return std::optional<Relation>{};
  }
  // Cost gate: only attempt speculative prefix execution when the expected
  // prefix group selectivity is small enough relative to LIMIT that the first
  // group can saturate LIMIT without paying full scan + fallback overhead.
  const bool force_lex_prefix =
      ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_LEX_DIM_PREFIX_TOPK") !=
      nullptr;
  if (!force_lex_prefix &&
      (pk_groups.size() < 2 || entries.size() <= statement.Limit())) {
    return std::optional<Relation>{};
  }

  struct LexDepthGuard {
    int* depth;
    explicit LexDepthGuard(int* d) : depth(d) { ++(*depth); }
    LexDepthGuard(const LexDepthGuard&) = delete;
    LexDepthGuard& operator=(const LexDepthGuard&) = delete;
    LexDepthGuard(LexDepthGuard&&) = delete;
    LexDepthGuard& operator=(LexDepthGuard&&) = delete;
    ~LexDepthGuard() { --(*depth); }
  } depth_guard(&lex_prefix_depth);

  const size_t want_rows = statement.Limit() + statement.Offset();
  // Try only the leading primary-key group once; if it yields < want_rows,
  // fall back immediately to the full-table execution path.
  const std::array<size_t, 1> try_group_counts{1};
  size_t prev_tried = 0;
  for (size_t ng : try_group_counts) {
    if (ng >= pk_groups.size() || ng <= prev_tried) {
      break;
    }
    prev_tried = ng;
    std::vector<int64_t> prefix_pks;
    for (size_t g = 0; g < ng; ++g) {
      prefix_pks.insert(prefix_pks.end(), pk_groups[g].begin(),
                        pk_groups[g].end());
    }
    if (prefix_pks.empty() || prefix_pks.size() * 2 >= entries.size()) {
      break;
    }

    auto make_in_pred = [&](const Expression& col_expr) -> Expression {
      if (prefix_pks.size() == 1) {
        return BinaryExpressionExp(col_expr, BinaryOperation::kEquals,
                                   ConstantValueExp(Value(prefix_pks[0])));
      }
      std::vector<Expression> in_items;
      in_items.reserve(prefix_pks.size());
      for (int64_t pk : prefix_pks) {
        in_items.push_back(ConstantValueExp(Value(pk)));
      }
      return std::make_shared<InExpression>(col_expr, std::move(in_items));
    };

    // Clone statement and push `IN (prefix_pks)` to outer WHERE (on dim_pk)
    // and to the deepest query inside `sources[*drv_idx].query`.
    SelectStatement narrowed(statement);
    narrowed.SetLimit(want_rows);
    narrowed.SetOffset(0);
    {
      std::vector<Expression> outer_wc;
      if (narrowed.WhereClause()) {
        outer_wc = SplitConjuncts(narrowed.WhereClause());
      }
      outer_wc.push_back(make_in_pred(dim_pk_expr));
      narrowed.SetWhereClause(CombineConjuncts(outer_wc));
    }
    std::vector<SelectSource> new_outer_sources = narrowed.Sources();
    auto cloned_root =
        std::make_shared<SelectStatement>(*new_outer_sources[*drv_idx].query);
    SelectStatement* edit = cloned_root.get();
    for (size_t h = 0; h < drv_hops; ++h) {
      std::vector<SelectSource> sub_srcs = edit->Sources();
      auto cloned_child = std::make_shared<SelectStatement>(*sub_srcs[0].query);
      sub_srcs[0].query = cloned_child;
      edit->SetSources(std::move(sub_srcs));
      edit = cloned_child.get();
    }
    {
      std::vector<Expression> inner_wc;
      if (edit->WhereClause()) {
        inner_wc = SplitConjuncts(edit->WhereClause());
      }
      inner_wc.push_back(make_in_pred(ColumnValueExp(deepest_key_col)));
      edit->SetWhereClause(CombineConjuncts(inner_wc));
    }
    new_outer_sources[*drv_idx].query = std::move(cloned_root);
    narrowed.SetSources(std::move(new_outer_sources));

    ASSIGN_OR_RETURN(Relation, cand_rel,
                     ExecuteQuery(context, narrowed, nullptr, inherited_ctes,
                                  nullptr, columnar_output));
    RETURN_IF_FAIL(cand_rel.GetStatus());
    if (!cand_rel.HasSpill() && cand_rel.TotalRows() >= want_rows) {
      if (statement.Offset() > 0) {
        RETURN_IF_FAIL(cand_rel.EnsureRowsMaterialized());
        if (cand_rel.rows.size() > statement.Offset()) {
          cand_rel.rows.erase(
              cand_rel.rows.begin(),
              cand_rel.rows.begin() +
                  static_cast<std::ptrdiff_t>(statement.Offset()));
          if (cand_rel.rows.size() > statement.Limit()) {
            cand_rel.rows.resize(statement.Limit());
          }
        } else {
          cand_rel.rows.clear();
        }
      } else if (!columnar_output && cand_rel.HasColumnarOnly()) {
        RETURN_IF_FAIL(cand_rel.EnsureRowsMaterialized());
      }
      return std::optional<Relation>(std::move(cand_rel));
    }
  }
  return std::optional<Relation>{};
}

// Partition-banded prefix evaluation for top-level ORDER BY <P>, ... LIMIT K
// over a window-partitioned-by-<P> derived table over a ROLLUP (UNION ALL of
// grouping sets) where <P> is a low-cardinality column (<= 256 distinct values)
// of a small base dimension table D (e.g. TPC-DS Q67: ORDER BY i_category ...
// LIMIT 100 over RANK() OVER (PARTITION BY i_category ...) over
// GROUP BY ROLLUP(i_category, ...)).
//
// Soundness: every window in dw2 is partitioned by <P>, so bands with distinct
// values of <P> are completely independent; the NULL band includes both
// `<P> IS NULL` rows from keyed branches and the grand-total branch `GROUP BY
// ()` (which projects NULL for <P>). Evaluating bands in exact ORDER BY <P>
// order and stopping once `collected >= LIMIT + OFFSET` avoids materializing
// all ROLLUP partitions in RAM at once.
StatusOr<std::optional<Relation>> TryExecuteRollupPartitionPrefixTopK(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& inherited_ctes, bool /*columnar_output*/) {
  static const bool disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_ROLLUP_PREFIX_TOPK") !=
      nullptr;
  thread_local int rollup_prefix_depth = 0;
  const bool debug_rp =
      ::tinylamb::platform::GetEnv("TINYLAMB_DEBUG_ROLLUP_PREFIX") != nullptr;
  auto bail = [&](const char* tag) -> std::optional<Relation> {
    if (debug_rp) {
      (void)std::fprintf(stderr, "[rollup-prefix] bail=%s\n", tag);
    }
    return std::optional<Relation>{};
  };
  if (disabled || rollup_prefix_depth > 0) {
    return std::optional<Relation>{};
  }
  if (!statement.WithQueries().empty() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr ||
      !statement.GroupBy().empty() || statement.IsGroupAll() ||
      statement.Having() || statement.Distinct() || statement.HasDistinctOn() ||
      statement.WithTies() || statement.AsStruct() || statement.ForUpdate() ||
      statement.Sources().size() != 1 ||
      StatementContainsVolatileFunction(statement) ||
      ContainsQuery(statement.WhereClause()) ||
      ContainsParameterSlot(statement.WhereClause())) {
    return bail("outer_shape");
  }
  const bool has_prefix_limit =
      statement.HasLimit() && statement.Limit() > 0 &&
      statement.Limit() <= 4096 && statement.Offset() <= 1024 &&
      !statement.OrderBy().empty() && statement.OrderBy()[0].expression &&
      statement.OrderBy()[0].expression->Type() == TypeTag::kColumnValue;
  if (statement.HasLimit() && !has_prefix_limit) {
    return bail("limit_shape");
  }
  // Support both 1-hop (flattened `statement` holds windows + Qualify directly
  // over `dw1`) and 2-hop (`statement -> dw2 (windows) -> dw1`).
  const bool one_hop = HasWindowFunctions(statement);
  const SelectStatement* win_stmt = nullptr;
  const SelectStatement* dw1_ptr = nullptr;
  if (one_hop) {
    win_stmt = &statement;
    const SelectSource& s0 = statement.Sources()[0];
    if (!s0.query || s0.unnest || s0.is_lateral || s0.sample ||
        !s0.using_columns.empty() || s0.from_nested_join || s0.join_condition) {
      return bail("1hop_s0");
    }
    dw1_ptr = s0.query.get();
  } else {
    if (statement.Qualify()) {
      return bail("2hop_qualify");
    }
    const SelectSource& dw2_src = statement.Sources()[0];
    if (!dw2_src.query || dw2_src.unnest || dw2_src.is_lateral ||
        dw2_src.sample || !dw2_src.using_columns.empty() ||
        dw2_src.from_nested_join || dw2_src.join_condition) {
      return bail("2hop_dw2_src");
    }
    const SelectStatement& dw2_ref = *dw2_src.query;
    if (!dw2_ref.WithQueries().empty() || !dw2_ref.UnionAll().empty() ||
        dw2_ref.GetSetOperationTree() != nullptr ||
        !dw2_ref.GroupBy().empty() || dw2_ref.IsGroupAll() ||
        dw2_ref.Having() || dw2_ref.Distinct() || dw2_ref.HasDistinctOn() ||
        dw2_ref.HasLimit() || dw2_ref.Offset() != 0 || dw2_ref.WithTies() ||
        dw2_ref.Sources().size() != 1 || !HasWindowFunctions(dw2_ref) ||
        StatementContainsVolatileFunction(dw2_ref) ||
        ContainsQuery(dw2_ref.WhereClause()) ||
        ContainsParameterSlot(dw2_ref.WhereClause())) {
      return bail("2hop_dw2_shape");
    }
    const SelectSource& dw1_src = dw2_ref.Sources()[0];
    if (!dw1_src.query || dw1_src.unnest || dw1_src.is_lateral ||
        dw1_src.sample || !dw1_src.using_columns.empty() ||
        dw1_src.from_nested_join || dw1_src.join_condition) {
      return bail("2hop_dw1_src");
    }
    win_stmt = &dw2_ref;
    dw1_ptr = dw1_src.query.get();
  }
  const SelectStatement& dw2 = *win_stmt;
  // Determine the partition column name in `dw1`:
  // - If `has_prefix_limit`, map `OrderBy()[0]` through `dw2`'s SELECT list.
  // - Otherwise (e.g. TopN sits above RelationalExecutor), require a WHERE or
  //   QUALIFY filter (like `rk <= 100`) and take the first PARTITION BY column
  //   from the window function in `dw2`.
  std::string dw1_key_name;
  if (has_prefix_limit) {
    const std::string ord0_name =
        statement.OrderBy()[0].expression->AsColumnValue().GetColumnName().name;
    if (ord0_name.empty() || ord0_name == "*") {
      return bail("ord0_name");
    }
    std::string target_dw2_name = ord0_name;
    for (size_t i = 0; i < statement.SelectList().size(); ++i) {
      if (IdentifierEquals(ProjectionName(statement.SelectList()[i], i),
                           ord0_name)) {
        const Expression& outer_e = statement.SelectList()[i].expression;
        if (!outer_e || outer_e->Type() != TypeTag::kColumnValue) {
          return bail("outer_key_expr");
        }
        target_dw2_name = outer_e->AsColumnValue().GetColumnName().name;
        break;
      }
    }
    for (size_t i = 0; i < dw2.SelectList().size(); ++i) {
      if (IdentifierEquals(ProjectionName(dw2.SelectList()[i], i),
                           target_dw2_name)) {
        const Expression& e = dw2.SelectList()[i].expression;
        if (!e || e->Type() != TypeTag::kColumnValue) {
          return bail("dw2_key_expr");
        }
        dw1_key_name = e->AsColumnValue().GetColumnName().name;
        break;
      }
    }
  } else {
    if (!statement.WhereClause() && !dw2.Qualify()) {
      return bail("no_filter_no_limit");
    }
    auto find_first_part_col = [&](const Expression& root) -> std::string {
      std::string found;
      auto walk = [&](auto& self, const Expression& e) -> void {
        if (!e || !found.empty()) {
          return;
        }
        if (e->Type() == TypeTag::kWindowFunctionExp) {
          const auto& wf = e->AsWindowFunctionCallExpression();
          if (!wf.partition_by.empty() && wf.partition_by[0] &&
              wf.partition_by[0]->Type() == TypeTag::kColumnValue) {
            found = wf.partition_by[0]->AsColumnValue().GetColumnName().name;
            return;
          }
        }
        for (const Expression& ch : ExpressionChildren(e)) {
          self(self, ch);
        }
      };
      walk(walk, root);
      return found;
    };
    for (const NamedExpression& it : dw2.SelectList()) {
      dw1_key_name = find_first_part_col(it.expression);
      if (!dw1_key_name.empty()) {
        break;
      }
    }
  }
  if (dw1_key_name.empty() || dw1_key_name == "*") {
    return bail("dw1_key_name");
  }
  // Verify every window in win_stmt is partitioned by dw1_key_name.
  auto check_win_part = [&](const Expression& root) -> bool {
    if (!root) {
      return true;
    }
    auto walk = [&](auto& self, const Expression& e) -> bool {
      if (!e) {
        return true;
      }
      if (e->Type() == TypeTag::kQueryExp) {
        return false;
      }
      if (e->Type() == TypeTag::kWindowFunctionExp) {
        const auto& wf = e->AsWindowFunctionCallExpression();
        const bool ok =
            std::ranges::any_of(wf.partition_by, [&](const Expression& pe) {
              return pe && pe->Type() == TypeTag::kColumnValue &&
                     IdentifierEquals(pe->AsColumnValue().GetColumnName().name,
                                      dw1_key_name);
            });
        if (!ok) {
          return false;
        }
      }
      for (const Expression& ch : ExpressionChildren(e)) {
        if (!self(self, ch)) {
          return false;
        }
      }
      return true;
    };
    return walk(walk, root);
  };
  for (const NamedExpression& it : dw2.SelectList()) {
    if (!check_win_part(it.expression)) {
      return bail("L1302");
    }
  }
  if (!check_win_part(dw2.Qualify()) || !check_win_part(dw2.WhereClause())) {
    return bail("L1306");
  }

  const SelectStatement& dw1 = *dw1_ptr;
  if (!dw1.WithQueries().empty() || dw1.UnionAll().size() < 2 ||
      dw1.GetSetOperationTree() != nullptr || dw1.HasLimit() ||
      dw1.UnionByName() ||
      std::ranges::any_of(dw1.Matches(),
                          [](const SetOperationMatch& m) {
                            return m.by_name || m.corresponding ||
                                   !m.columns.empty();
                          }) ||
      dw1.Offset() != 0 || !dw1.OrderBy().empty() || dw1.Distinct() ||
      dw1.HasDistinctOn() || dw1.Having() || dw1.Qualify() ||
      HasWindowFunctions(dw1) || StatementContainsVolatileFunction(dw1)) {
    return bail("dw1_shape");
  }
  if (dw1.SetOperationKinds().size() != dw1.UnionAll().size() ||
      !std::ranges::all_of(dw1.SetOperationKinds(), [](SetOperationKind k) {
        return k == SetOperationKind::kUnionAll;
      })) {
    return bail("L1321");
  }

  // Collect all branches of dw1: head + UnionAll().
  std::vector<const SelectStatement*> branches;
  branches.reserve(1 + dw1.UnionAll().size());
  branches.push_back(&dw1);
  for (const auto& b : dw1.UnionAll()) {
    if (!b || !b->WithQueries().empty() || b->Having() || b->Qualify() ||
        b->HasLimit() || b->Offset() != 0 || !b->OrderBy().empty() ||
        b->Distinct() || b->HasDistinctOn() || HasWindowFunctions(*b) ||
        StatementContainsVolatileFunction(*b)) {
      return bail("L1333");
    }
    branches.push_back(b.get());
  }

  // Locate output column index of dw1_key_name in branch 0 and verify it is a
  // simple column reference to a base dimension table D.
  std::optional<size_t> key_out_idx;
  ColumnName base_key_col;
  for (size_t i = 0; i < dw1.SelectList().size(); ++i) {
    if (IdentifierEquals(ProjectionName(dw1.SelectList()[i], i),
                         dw1_key_name)) {
      const Expression& e = dw1.SelectList()[i].expression;
      if (!e || e->Type() != TypeTag::kColumnValue) {
        return bail("L1347");
      }
      key_out_idx = i;
      base_key_col = e->AsColumnValue().GetColumnName();
      break;
    }
  }
  if (!key_out_idx || base_key_col.name.empty()) {
    return bail("L1355");
  }

  // Sources in branch 0 must be inner/cross joins; the dimension table owning
  // `base_key_col` must be a base table, while other sources may be base
  // tables or pre-aggregated derived subqueries (e.g. from
  // PreAggregateSurrogateKeyBeforeRollup).
  const auto& b0_sources = dw1.Sources();
  if (b0_sources.size() < 2) {
    return bail("L1364");
  }
  std::optional<size_t> dim_src_idx;
  std::shared_ptr<Table> dim_table;
  slot_t dim_col_slot = 0;
  for (size_t i = 0; i < b0_sources.size(); ++i) {
    const SelectSource& s = b0_sources[i];
    if (s.unnest || s.is_lateral || s.sample || !s.using_columns.empty() ||
        s.from_nested_join ||
        (i > 0 && s.join_type != JoinType::kInner &&
         s.join_type != JoinType::kCross)) {
      return bail("L1375");
    }
    if (s.query != nullptr) {
      // Ensure derived source does not also expose `base_key_col` ambiguously.
      for (size_t c = 0; c < s.query->SelectList().size(); ++c) {
        if (IdentifierEquals(ProjectionName(s.query->SelectList()[c], c),
                             base_key_col.name)) {
          return bail("L1382");
        }
      }
      continue;
    }
    if (s.table.empty() || inherited_ctes.contains(AsciiToLower(s.table))) {
      return bail("L1388");
    }
    auto tbl_or = context.GetTable(s.table);
    if (!tbl_or.HasValue() || !tbl_or.Value()) {
      return bail("L1392");
    }
    const Schema& sc = tbl_or.Value()->GetSchema();
    for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
      if (IdentifierEquals(sc.GetColumn(c).Name().name, base_key_col.name)) {
        if (dim_src_idx.has_value()) {
          return bail("L1398");  // Ambiguous column name.
        }
        dim_src_idx = i;
        dim_table = tbl_or.Value();
        dim_col_slot = c;
      }
    }
  }
  if (!dim_src_idx || !dim_table) {
    return bail("dim_src");
  }
  const ValueType dim_col_type =
      dim_table->GetSchema().GetColumn(dim_col_slot).Type();
  if (dim_col_type != ValueType::kVarChar &&
      dim_col_type != ValueType::kInt64) {
    return bail("L1413");
  }
  if (dim_table->GetSchema().GetColumn(dim_col_slot).IsUnsigned()) {
    return bail("L1416");
  }
  // Only activate when the underlying fact table is large (>= 5M rows) so
  // small queries stay on the fast in-memory path without extra round-trips.
  auto est_table_rows = [&](const std::string& tname) -> size_t {
    auto st = context.GetStats(tname);
    if (st.HasValue() && st.Value() && st.Value()->Rows() > 0) {
      return st.Value()->Rows();
    }
    auto tbl = context.GetTable(tname);
    if (tbl.HasValue() && tbl.Value()) {
      return tbl.Value()->BackingColumnarRowCount();
    }
    return 0;
  };
  size_t max_table_rows = 0;
  std::function<void(const SelectStatement&)> scan_max_rows =
      [&](const SelectStatement& q) {
        for (const SelectSource& s : q.Sources()) {
          if (s.query != nullptr) {
            scan_max_rows(*s.query);
          } else if (!s.table.empty()) {
            max_table_rows = std::max(max_table_rows, est_table_rows(s.table));
          }
        }
      };
  scan_max_rows(dw1);
  if (max_table_rows < 5000000) {
    return bail("max_rows");
  }
  if (est_table_rows(b0_sources[*dim_src_idx].table) > 2000000) {
    return bail("dim_rows");
  }

  // Classify every branch as either:
  //  - keyed: groups by base_key_col and projects base_key_col at *key_out_idx
  //  - grand_total: empty GroupBy() and projects NULL (or CAST(NULL AS T)) at
  //    *key_out_idx
  auto is_null_const = [](Expression e) -> bool {
    while (e && e->Type() == TypeTag::kCastExp) {
      e = e->AsCastExpression().Child();
    }
    return e && e->Type() == TypeTag::kConstantValue &&
           e->AsConstantValue().GetValue().IsNull();
  };
  std::vector<size_t> keyed_branches;
  std::vector<size_t> grand_total_branches;
  for (size_t bi = 0; bi < branches.size(); ++bi) {
    const SelectStatement& br = *branches[bi];
    if (*key_out_idx >= br.SelectList().size()) {
      return bail("L1466");
    }
    const Expression& ke = br.SelectList()[*key_out_idx].expression;
    if (!ke) {
      return bail("L1470");
    }
    if (is_null_const(ke)) {
      grand_total_branches.push_back(bi);
    } else if (ke->Type() == TypeTag::kColumnValue &&
               IdentifierEquals(ke->AsColumnValue().GetColumnName().name,
                                base_key_col.name)) {
      if (bi > 0) {
        const auto& b_sources = br.Sources();
        if (b_sources.size() < 2) {
          return bail("L1475");
        }
        bool found_same_dim = false;
        for (size_t si = 0; si < b_sources.size(); ++si) {
          const SelectSource& s = b_sources[si];
          if (s.unnest || s.is_lateral || s.sample ||
              !s.using_columns.empty() || s.from_nested_join ||
              (si > 0 && s.join_type != JoinType::kInner &&
               s.join_type != JoinType::kCross)) {
            return bail("L1476");
          }
          if (s.query != nullptr) {
            for (size_t c = 0; c < s.query->SelectList().size(); ++c) {
              if (IdentifierEquals(ProjectionName(s.query->SelectList()[c], c),
                                   base_key_col.name)) {
                return bail("L1477");
              }
            }
            continue;
          }
          if (s.table.empty() ||
              inherited_ctes.contains(AsciiToLower(s.table))) {
            return bail("L1478");
          }
          auto tbl_or = context.GetTable(s.table);
          if (!tbl_or.HasValue() || !tbl_or.Value()) {
            return bail("L1479");
          }
          const Schema& sc = tbl_or.Value()->GetSchema();
          for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
            if (IdentifierEquals(sc.GetColumn(c).Name().name,
                                 base_key_col.name)) {
              if (found_same_dim ||
                  !IdentifierEquals(s.table, b0_sources[*dim_src_idx].table)) {
                return bail("L1480");
              }
              found_same_dim = true;
            }
          }
        }
        if (!found_same_dim) {
          return bail("L1481");
        }
      }
      const bool in_gby =
          std::ranges::any_of(br.GroupBy(), [&](const Expression& g) {
            return g && g->Type() == TypeTag::kColumnValue &&
                   IdentifierEquals(g->AsColumnValue().GetColumnName().name,
                                    base_key_col.name);
          });
      if (!in_gby) {
        return bail("L1484");
      }
      keyed_branches.push_back(bi);
    } else {
      if (debug_rp) {
        (void)std::fprintf(stderr,
                           "[rollup-prefix] L1488 bi=%zu ke=%s gby=%zu\n", bi,
                           ke->ToString().c_str(), br.GroupBy().size());
      }
      return bail("L1488");
    }
  }
  if (keyed_branches.empty()) {
    return bail("L1492");
  }

  // Scan the single column `dim_col_slot` of D to collect distinct non-NULL
  // values (require <= 256 distinct values).
  std::vector<slot_t> dim_proj{dim_col_slot};
  ASSIGN_OR_RETURN(Relation, dim_rel,
                   (LoadSource(context, b0_sources[*dim_src_idx], nullptr,
                               inherited_ctes, &dim_proj)));
  std::vector<Value> distinct_vals;
  std::unordered_set<std::string> seen_str;
  std::unordered_set<int64_t> seen_int;
  bool dim_has_null = false;
  bool too_many_distinct = false;
  auto observe_dim_val = [&](const Value& v) {
    if (too_many_distinct) {
      return;
    }
    if (v.IsNull()) {
      dim_has_null = true;
      return;
    }
    if (dim_col_type == ValueType::kVarChar && v.type == ValueType::kVarChar) {
      if (v.IsInterval() || v.Collation() != 0) {
        too_many_distinct = true;
        return;
      }
      if (seen_str.emplace(v.value.varchar_value).second) {
        if (seen_str.size() > 256) {
          too_many_distinct = true;
          return;
        }
        distinct_vals.push_back(v);
      }
    } else if (dim_col_type == ValueType::kInt64 &&
               v.type == ValueType::kInt64) {
      if (seen_int.insert(v.value.int_value).second) {
        if (seen_int.size() > 256) {
          too_many_distinct = true;
          return;
        }
        distinct_vals.push_back(v);
      }
    }
  };
  RETURN_IF_FAIL(dim_rel.ForEachRow([&](const Row& row) {
    if (row.Count() > 0) {
      observe_dim_val(row[0]);
    }
  }));
  if (too_many_distinct || distinct_vals.size() < 2) {
    return bail("distinct");
  }

  // Sort distinct non-NULL values in exact ORDER BY <P> direction (or ASC when
  // no top-level ORDER BY / LIMIT is present).
  const bool asc = has_prefix_limit ? statement.OrderBy()[0].ascending : true;
  std::ranges::sort(distinct_vals, [&](const Value& a, const Value& b) {
    if (dim_col_type == ValueType::kVarChar) {
      return asc ? (a.value.varchar_value < b.value.varchar_value)
                 : (a.value.varchar_value > b.value.varchar_value);
    }
    return asc ? (a.value.int_value < b.value.int_value)
               : (a.value.int_value > b.value.int_value);
  });

  const bool nulls_first =
      has_prefix_limit ? statement.OrderBy()[0].nulls_first.value_or(asc)
                       : true;
  const bool need_null_band = dim_has_null || !grand_total_branches.empty();
  struct Band {
    bool is_null{false};
    Value val;
  };
  std::vector<Band> bands;
  bands.reserve(distinct_vals.size() + 1);
  if (need_null_band && nulls_first) {
    bands.push_back(Band{.is_null = true, .val = Value()});
  }
  for (Value& v : distinct_vals) {
    bands.push_back(Band{.is_null = false, .val = std::move(v)});
  }
  if (need_null_band && !nulls_first) {
    bands.push_back(Band{.is_null = true, .val = Value()});
  }

  const size_t want_rows = has_prefix_limit
                               ? (statement.Limit() + statement.Offset())
                               : std::numeric_limits<size_t>::max();
  if (debug_rp) {
    (void)std::fprintf(stderr,
                       "[rollup-prefix] fired bands=%zu want=%zu one_hop=%d "
                       "keyed=%zu grand=%zu\n",
                       bands.size(), want_rows, one_hop ? 1 : 0,
                       keyed_branches.size(), grand_total_branches.size());
  }
  ++rollup_prefix_depth;
  struct DepthReset {
    int* p{nullptr};
    explicit DepthReset(int* ptr) : p(ptr) {}
    DepthReset(const DepthReset&) = delete;
    DepthReset& operator=(const DepthReset&) = delete;
    DepthReset(DepthReset&&) = delete;
    DepthReset& operator=(DepthReset&&) = delete;
    ~DepthReset() { --(*p); }
  } reset(&rollup_prefix_depth);

  Relation combined(context.execution_runtime());
  bool have_schema = false;
  for (const Band& band : bands) {
    if (combined.rows.size() >= want_rows) {
      break;
    }
    auto make_band_pred = [&]() -> Expression {
      Expression col_e = ColumnValueExp(base_key_col);
      if (band.is_null) {
        return std::make_shared<UnaryExpression>(std::move(col_e),
                                                 UnaryOperation::kIsNull);
      }
      return BinaryExpressionExp(std::move(col_e), BinaryOperation::kEquals,
                                 ConstantValueExp(band.val));
    };

    // Build narrowed dw1 containing only branches relevant to this band.
    // For the NULL band, keyed branches (0..N-2) carry `AND <P> IS NULL` while
    // grand-total branches (GROUP BY ()) must NOT be filtered by `<P> IS NULL`.
    // Keep all keyed branches in their own uniform-WHERE UNION ALL subquery
    // when combined with grand-total branches so `TryCompactGroupingSets` still
    // shares a single scan across all keyed ROLLUP levels!
    std::vector<std::shared_ptr<SelectStatement>> keyed_band_branches;
    for (size_t bi : keyed_branches) {
      auto copy = std::make_shared<SelectStatement>(*branches[bi]);
      copy->ClearUnionAll();
      std::vector<Expression> wc;
      if (copy->WhereClause()) {
        wc = SplitConjuncts(copy->WhereClause());
      }
      wc.push_back(make_band_pred());
      copy->SetWhereClause(CombineConjuncts(wc));
      keyed_band_branches.push_back(std::move(copy));
    }
    if (keyed_band_branches.empty() &&
        (!band.is_null || grand_total_branches.empty())) {
      continue;
    }
    std::shared_ptr<SelectStatement> new_dw1;
    if (band.is_null && !grand_total_branches.empty()) {
      auto keyed_union = keyed_band_branches[0];
      for (size_t i = 1; i < keyed_band_branches.size(); ++i) {
        keyed_union->AddUnionAll(std::move(keyed_band_branches[i]));
      }
      auto wrap = std::make_shared<SelectStatement>();
      SelectSource wsrc;
      wsrc.query = std::move(keyed_union);
      wsrc.alias = "__rp_null_keyed";
      wrap->SetSources({std::move(wsrc)});
      wrap->SetSelectList(
          {NamedExpression{"*", ColumnValueExp(ColumnName("", "*"))}});
      for (size_t bi : grand_total_branches) {
        auto copy = std::make_shared<SelectStatement>(*branches[bi]);
        copy->ClearUnionAll();
        wrap->AddUnionAll(std::move(copy));
      }
      new_dw1 = std::move(wrap);
    } else {
      new_dw1 = keyed_band_branches[0];
      for (size_t i = 1; i < keyed_band_branches.size(); ++i) {
        new_dw1->AddUnionAll(std::move(keyed_band_branches[i]));
      }
    }

    SelectStatement narrowed(statement);
    if (has_prefix_limit) {
      narrowed.SetLimit(want_rows - combined.rows.size());
      narrowed.SetOffset(0);
    }
    if (one_hop) {
      std::vector<SelectSource> s1 = narrowed.Sources();
      s1[0].query = std::move(new_dw1);
      narrowed.SetSources(std::move(s1));
    } else {
      auto new_dw2 = std::make_shared<SelectStatement>(dw2);
      {
        std::vector<SelectSource> s2 = new_dw2->Sources();
        s2[0].query = std::move(new_dw1);
        new_dw2->SetSources(std::move(s2));
      }
      std::vector<SelectSource> s1 = narrowed.Sources();
      s1[0].query = std::move(new_dw2);
      narrowed.SetSources(std::move(s1));
    }

    ASSIGN_OR_RETURN(Relation, part_rel,
                     ExecuteQuery(context, narrowed, nullptr, inherited_ctes,
                                  nullptr, /*columnar_output=*/false));
    RETURN_IF_FAIL(part_rel.GetStatus());
    RETURN_IF_FAIL(part_rel.EnsureRowsMaterialized());
    if (!have_schema) {
      combined.schema = part_rel.schema;
      have_schema = true;
    }
    for (Row& r : part_rel.rows) {
      combined.AddRow(std::move(r));
      if (has_prefix_limit && combined.TotalRows() >= want_rows) {
        break;
      }
    }
    RETURN_IF_FAIL(combined.GetStatus());
  }

  if (!have_schema) {
    return bail("no_schema");
  }
  if (!has_prefix_limit && !statement.OrderBy().empty()) {
    RETURN_IF_FAIL(
        ApplyOrderBy(context, statement, &combined, nullptr, inherited_ctes));
  }
  if (has_prefix_limit) {
    if (statement.Offset() > 0 || combined.TotalRows() > statement.Limit()) {
      ASSIGN_OR_RETURN(Relation, trimmed,
                       LimitedRows(statement, std::move(combined), &context,
                                   nullptr, &inherited_ctes));
      combined = std::move(trimmed);
    }
  }
  return std::optional<Relation>(std::move(combined));
}

}  // namespace tinylamb::relational_detail
