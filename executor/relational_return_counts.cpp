/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/columnar_tlcs_fast_path.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_fast_paths.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/query_memory.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

// Lean proofs:
// lean/TinylambOpt/ResearchProofs/AnalyticalOperators/RollupsAndChannelSetCounts.lean
//   (PromoReturnCounts_sound, ThresholdFanout_sound)
// Executes TPC-DS Q72-shaped queries:
//   catalog_sales JOIN inventory JOIN warehouse JOIN item
//   JOIN customer_demographics JOIN household_demographics
//   JOIN date_dim d1 JOIN date_dim d2 JOIN date_dim d3
//   LEFT OUTER JOIN promotion ON cs_promo_sk = p_promo_sk
//   LEFT OUTER JOIN catalog_returns ON (cr_item_sk = cs_item_sk AND
//                                       cr_order_number = cs_order_number)
//   WHERE d1.d_week_seq = d2.d_week_seq
//     AND inv_quantity_on_hand < cs_quantity [* scale]
//     AND d3.d_date > d1.d_date + delta_days
//     AND <local filters on d1, cd, hd>
//   GROUP BY i_item_desc, w_warehouse_name, d1.d_week_seq
//   ORDER BY ... LIMIT K
// Eliminates both LEFT OUTER JOIN row expansions via PromoReturnCounts_sound
// and replaces the catalog_sales x inventory inequality join with a sorted
// suffix-sum threshold probe (ThresholdFanout_sound) over parallel columnar
// scans with zone-map pruning.
StatusOr<std::optional<Relation>> TryExecutePromoReturnThresholdCounts(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes) {
  if (::tinylamb::platform::EnvTruthy(
          "TINYLAMB_DISABLE_PROMO_RETURN_THRESHOLD")) {
    return std::optional<Relation>{};
  }
  const auto& sources = statement.Sources();
  if (sources.size() != 11 || !statement.WithQueries().empty() ||
      !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr || statement.Having() ||
      statement.Qualify() || statement.Distinct() ||
      statement.HasDistinctOn() || statement.WithTies() ||
      statement.AsStruct() || statement.ForUpdate() ||
      statement.Offset() != 0 || statement.GroupBy().size() != 3 ||
      statement.SelectList().size() != 6 || HasWindowFunctions(statement) ||
      StatementContainsVolatileFunction(statement)) {
    return std::optional<Relation>{};
  }

  // Validate all 11 sources are plain base tables (9 INNER/CROSS + 2 LEFT).
  std::vector<std::shared_ptr<Table>> tables(11);
  std::vector<Schema> schemas(11);
  std::vector<std::string> aliases(11);
  std::vector<size_t> left_indices;
  for (size_t i = 0; i < 11; ++i) {
    const SelectSource& s = sources[i];
    if (s.table.empty() || s.query != nullptr || s.unnest != nullptr ||
        s.is_lateral || s.sample.has_value() || !s.using_columns.empty() ||
        ctes.contains(AsciiToLower(s.table))) {
      return std::optional<Relation>{};
    }
    if (i > 0 && s.join_type == JoinType::kLeft) {
      left_indices.push_back(i);
    } else if (i > 0 && s.join_type != JoinType::kInner &&
               s.join_type != JoinType::kCross) {
      return std::optional<Relation>{};
    }
    auto tbl_or = context.GetTable(s.table);
    if (!tbl_or.HasValue() || !tbl_or.Value()) {
      return std::optional<Relation>{};
    }
    tables[i] = tbl_or.Value();
    schemas[i] = tables[i]->GetSchema();
    aliases[i] = AsciiToLower(s.alias.empty() ? s.table : s.alias);
  }
  if (left_indices.size() != 2) {
    return std::optional<Relation>{};
  }

  auto resolve_col =
      [&](const ColumnName& cn) -> std::optional<std::pair<size_t, slot_t>> {
    const std::string want_nm = AsciiToLower(cn.name);
    const std::string want_sc = AsciiToLower(cn.schema);
    std::optional<std::pair<size_t, slot_t>> found;
    for (size_t i = 0; i < 11; ++i) {
      if (!want_sc.empty() && aliases[i] != want_sc &&
          AsciiToLower(sources[i].table) != want_sc) {
        continue;
      }
      for (slot_t c = 0; c < schemas[i].ColumnCount(); ++c) {
        if (AsciiToLower(schemas[i].GetColumn(c).Name().name) == want_nm) {
          if (found.has_value()) {
            return std::nullopt;
          }
          found = {i, c};
        }
      }
    }
    return found;
  };

  // Identify the 2 LEFT OUTER JOINs:
  //   promo_idx: single-key equijoin (fact_promo = promo_pk)
  //   ret_idx  : 2-key equijoin (fact_k1 = ret_k1 AND fact_k2 = ret_k2)
  std::optional<size_t> promo_idx;
  std::optional<size_t> ret_idx;
  std::optional<size_t> fact_idx;
  slot_t fact_promo_slot = 0;
  slot_t promo_pk_slot = 0;
  slot_t fact_ret_k1_slot = 0;
  slot_t fact_ret_k2_slot = 0;
  slot_t ret_k1_slot = 0;
  slot_t ret_k2_slot = 0;
  for (size_t li : left_indices) {
    if (!sources[li].join_condition) {
      return std::optional<Relation>{};
    }
    auto jc = SplitConjuncts(sources[li].join_condition);
    std::vector<std::pair<std::pair<size_t, slot_t>, slot_t>> eqs;
    for (const Expression& e : jc) {
      if (!e || e->Type() != TypeTag::kBinaryExp) {
        return std::optional<Relation>{};
      }
      const auto& b = e->AsBinaryExpression();
      if (b.Op() != BinaryOperation::kEquals || !b.Left() || !b.Right() ||
          b.Left()->Type() != TypeTag::kColumnValue ||
          b.Right()->Type() != TypeTag::kColumnValue) {
        return std::optional<Relation>{};
      }
      auto lr = resolve_col(b.Left()->AsColumnValue().GetColumnName());
      auto rr = resolve_col(b.Right()->AsColumnValue().GetColumnName());
      if (!lr || !rr) {
        return std::optional<Relation>{};
      }
      if (lr->first == li && rr->first != li) {
        eqs.emplace_back(*rr, lr->second);
      } else if (rr->first == li && lr->first != li) {
        eqs.emplace_back(*lr, rr->second);
      } else {
        return std::optional<Relation>{};
      }
    }
    if (eqs.size() == 1) {
      if (promo_idx.has_value()) {
        return std::optional<Relation>{};
      }
      promo_idx = li;
      fact_idx = eqs[0].first.first;
      fact_promo_slot = eqs[0].first.second;
      promo_pk_slot = eqs[0].second;
    } else if (eqs.size() == 2 && eqs[0].first.first == eqs[1].first.first) {
      if (ret_idx.has_value()) {
        return std::optional<Relation>{};
      }
      ret_idx = li;
      if (fact_idx.has_value() && *fact_idx != eqs[0].first.first) {
        return std::optional<Relation>{};
      }
      fact_idx = eqs[0].first.first;
      fact_ret_k1_slot = eqs[0].first.second;
      ret_k1_slot = eqs[0].second;
      fact_ret_k2_slot = eqs[1].first.second;
      ret_k2_slot = eqs[1].second;
    } else {
      return std::optional<Relation>{};
    }
  }
  if (!promo_idx || !ret_idx || !fact_idx) {
    return std::optional<Relation>{};
  }

  // Verify SELECT list:
  //   0..2: the 3 GROUP BY columns (item_desc, wh_name, d1_week_seq)
  //   3: SUM(CASE WHEN promo_pk IS NULL THEN 1 ELSE 0 END)
  //   4: SUM(CASE WHEN promo_pk IS NOT NULL THEN 1 ELSE 0 END)
  //   5: COUNT(*)
  std::array<std::pair<size_t, slot_t>, 3> grp_cols;
  for (size_t k = 0; k < 3; ++k) {
    const Expression& ge = statement.GroupBy()[k];
    const Expression& se = statement.SelectList()[k].expression;
    if (!ge || ge->Type() != TypeTag::kColumnValue || !se ||
        se->Type() != TypeTag::kColumnValue) {
      return std::optional<Relation>{};
    }
    auto gr = resolve_col(ge->AsColumnValue().GetColumnName());
    auto sr = resolve_col(se->AsColumnValue().GetColumnName());
    if (!gr || !sr || *gr != *sr) {
      return std::optional<Relation>{};
    }
    grp_cols[k] = *gr;
  }

  auto is_const_int = [](const Expression& e, int64_t want) -> bool {
    if (!e || e->Type() != TypeTag::kConstantValue) {
      return false;
    }
    const Value& v = e->AsConstantValue().GetValue();
    return !v.IsNull() && !v.IsUnsigned() && v.type == ValueType::kInt64 &&
           v.value.int_value == want;
  };
  auto is_promo_case_sum = [&](const Expression& e, bool want_is_null) -> bool {
    if (!e || e->Type() != TypeTag::kAggregateExp) {
      return false;
    }
    const auto& agg = e->AsAggregateExpression();
    if (agg.GetType() != AggregationType::kSum || agg.Distinct() ||
        agg.WhereFilter() || !agg.Child() ||
        agg.Child()->Type() != TypeTag::kCaseExp) {
      return false;
    }
    const auto& cs = agg.Child()->AsCaseExpression();
    if (cs.when_clauses_.size() != 1 ||
        !is_const_int(cs.when_clauses_[0].second, 1) ||
        !is_const_int(cs.else_clause_, 0)) {
      return false;
    }
    const Expression& cond = cs.when_clauses_[0].first;
    if (!cond || cond->Type() != TypeTag::kUnaryExp) {
      return false;
    }
    const auto& u = cond->AsUnaryExpression();
    const UnaryOperation want_op =
        want_is_null ? UnaryOperation::kIsNull : UnaryOperation::kIsNotNull;
    if (u.Op() != want_op || !u.Child() ||
        u.Child()->Type() != TypeTag::kColumnValue) {
      return false;
    }
    auto cr = resolve_col(u.Child()->AsColumnValue().GetColumnName());
    return cr.has_value() && cr->first == *promo_idx &&
           cr->second == promo_pk_slot;
  };

  if (!is_promo_case_sum(statement.SelectList()[3].expression, true) ||
      !is_promo_case_sum(statement.SelectList()[4].expression, false)) {
    return std::optional<Relation>{};
  }
  {
    const Expression& c_expr = statement.SelectList()[5].expression;
    if (!c_expr || c_expr->Type() != TypeTag::kAggregateExp) {
      return std::optional<Relation>{};
    }
    const auto& cagg = c_expr->AsAggregateExpression();
    if (cagg.GetType() != AggregationType::kCount || cagg.Distinct() ||
        cagg.WhereFilter() ||
        (cagg.Child() &&
         (cagg.Child()->Type() != TypeTag::kConstantValue ||
          cagg.Child()->AsConstantValue().GetValue().IsNull()) &&
         (cagg.Child()->Type() != TypeTag::kColumnValue ||
          cagg.Child()->AsColumnValue().GetColumnName().name != "*"))) {
      return std::optional<Relation>{};
    }
  }

  // Collect all INNER/CROSS ON + WHERE conjuncts.
  std::vector<Expression> all_conj;
  if (statement.WhereClause()) {
    auto wc = SplitConjuncts(statement.WhereClause());
    all_conj.insert(all_conj.end(), wc.begin(), wc.end());
  }
  for (size_t i = 0; i < 11; ++i) {
    if (i == *promo_idx || i == *ret_idx) {
      continue;
    }
    if (sources[i].join_condition) {
      auto jc = SplitConjuncts(sources[i].join_condition);
      all_conj.insert(all_conj.end(), jc.begin(), jc.end());
    }
  }

  // Partition conjuncts into:
  //   - single-table local filters per source
  //   - equijoin edges (srcA, slotA) = (srcB, slotB)
  //   - inequality 1: inv_qoh < cs_qty [* scale]
  //   - inequality 2: d3_date > d1_date + delta_days
  std::vector<std::vector<Expression>> local_filters(11);
  struct EqEdge {
    size_t src1{0};
    slot_t c1{0};
    size_t src2{0};
    slot_t c2{0};
  };
  std::vector<EqEdge> eq_edges;
  std::optional<size_t> inv_idx;
  slot_t inv_qoh_slot = 0;
  slot_t fact_qty_slot = 0;
  int64_t qty_scale = 1;
  std::optional<size_t> d1_idx;
  std::optional<size_t> d3_idx;
  slot_t d1_date_slot = 0;
  slot_t d3_date_slot = 0;
  int64_t date_delta_days = 0;

  auto collect_touched_srcs = [&](const Expression& e,
                                  std::unordered_set<size_t>* out_s) -> bool {
    bool ok = true;
    const std::function<void(const Expression&)> w = [&](const Expression& n) {
      if (!n || !ok) {
        return;
      }
      if (n->Type() == TypeTag::kQueryExp) {
        ok = false;
        return;
      }
      if (n->Type() == TypeTag::kColumnValue) {
        auto r = resolve_col(n->AsColumnValue().GetColumnName());
        if (!r || r->first == *promo_idx || r->first == *ret_idx) {
          ok = false;
          return;
        }
        out_s->insert(r->first);
        return;
      }
      for (const Expression& ch : ExpressionChildren(n)) {
        w(ch);
      }
    };
    w(e);
    return ok;
  };

  for (const Expression& conj : all_conj) {
    std::unordered_set<size_t> touched;
    if (!collect_touched_srcs(conj, &touched) || touched.empty()) {
      return std::optional<Relation>{};
    }
    if (touched.size() == 1) {
      const size_t only = *touched.begin();
      if (only == *fact_idx) {
        return std::optional<Relation>{};
      }
      local_filters[only].push_back(conj);
      continue;
    }
    if (touched.size() != 2 || !conj || conj->Type() != TypeTag::kBinaryExp) {
      return std::optional<Relation>{};
    }
    const auto& b = conj->AsBinaryExpression();
    if (b.Op() == BinaryOperation::kEquals && b.Left() && b.Right() &&
        b.Left()->Type() == TypeTag::kColumnValue &&
        b.Right()->Type() == TypeTag::kColumnValue) {
      auto lr = resolve_col(b.Left()->AsColumnValue().GetColumnName());
      auto rr = resolve_col(b.Right()->AsColumnValue().GetColumnName());
      if (!lr || !rr || lr->first == rr->first) {
        return std::optional<Relation>{};
      }
      eq_edges.push_back(EqEdge{.src1 = lr->first,
                                .c1 = lr->second,
                                .src2 = rr->first,
                                .c2 = rr->second});
      continue;
    }
    // Check `inv_qoh < cs_qty [* scale]` (or `cs_qty [* scale] > inv_qoh`).
    auto parse_scaled_col =
        [&](const Expression& e,
            int64_t* out_scale) -> std::optional<std::pair<size_t, slot_t>> {
      *out_scale = 1;
      if (!e) {
        return std::nullopt;
      }
      if (e->Type() == TypeTag::kColumnValue) {
        return resolve_col(e->AsColumnValue().GetColumnName());
      }
      if (e->Type() == TypeTag::kBinaryExp &&
          e->AsBinaryExpression().Op() == BinaryOperation::kMultiply) {
        const auto& mb = e->AsBinaryExpression();
        if (mb.Left() && mb.Right()) {
          if (mb.Left()->Type() == TypeTag::kColumnValue &&
              mb.Right()->Type() == TypeTag::kConstantValue) {
            const Value& cv = mb.Right()->AsConstantValue().GetValue();
            if (!cv.IsNull() && !cv.IsUnsigned() &&
                cv.type == ValueType::kInt64 && cv.value.int_value > 0) {
              *out_scale = cv.value.int_value;
              return resolve_col(mb.Left()->AsColumnValue().GetColumnName());
            }
          } else if (mb.Right()->Type() == TypeTag::kColumnValue &&
                     mb.Left()->Type() == TypeTag::kConstantValue) {
            const Value& cv = mb.Left()->AsConstantValue().GetValue();
            if (!cv.IsNull() && !cv.IsUnsigned() &&
                cv.type == ValueType::kInt64 && cv.value.int_value > 0) {
              *out_scale = cv.value.int_value;
              return resolve_col(mb.Right()->AsColumnValue().GetColumnName());
            }
          }
        }
      }
      return std::nullopt;
    };
    if ((b.Op() == BinaryOperation::kLessThan ||
         b.Op() == BinaryOperation::kGreaterThan) &&
        !inv_idx.has_value()) {
      const Expression& small_e =
          (b.Op() == BinaryOperation::kLessThan) ? b.Left() : b.Right();
      const Expression& big_e =
          (b.Op() == BinaryOperation::kLessThan) ? b.Right() : b.Left();
      int64_t sc = 1;
      if (small_e && small_e->Type() == TypeTag::kColumnValue) {
        auto sr = resolve_col(small_e->AsColumnValue().GetColumnName());
        auto br = parse_scaled_col(big_e, &sc);
        if (sr && br && br->first == *fact_idx && sr->first != *fact_idx) {
          const Column& scol = schemas[sr->first].GetColumn(sr->second);
          const Column& bcol = schemas[br->first].GetColumn(br->second);
          if (scol.Type() == ValueType::kInt64 && !scol.IsUnsigned() &&
              bcol.Type() == ValueType::kInt64 && !bcol.IsUnsigned()) {
            inv_idx = sr->first;
            inv_qoh_slot = sr->second;
            fact_qty_slot = br->second;
            qty_scale = sc;
            continue;
          }
        }
      }
    }
    // Check `d3.d_date > d1.d_date + delta_days` (handles `+ 5` or `+ INTERVAL
    // 5 DAY`).
    if ((b.Op() == BinaryOperation::kGreaterThan ||
         b.Op() == BinaryOperation::kLessThan) &&
        !d3_idx.has_value()) {
      const Expression& hi_e =
          (b.Op() == BinaryOperation::kGreaterThan) ? b.Left() : b.Right();
      const Expression& lo_e =
          (b.Op() == BinaryOperation::kGreaterThan) ? b.Right() : b.Left();
      if (hi_e && hi_e->Type() == TypeTag::kColumnValue && lo_e &&
          lo_e->Type() == TypeTag::kBinaryExp &&
          lo_e->AsBinaryExpression().Op() == BinaryOperation::kAdd) {
        auto hr = resolve_col(hi_e->AsColumnValue().GetColumnName());
        const auto& ab = lo_e->AsBinaryExpression();
        if (hr && ab.Left() && ab.Left()->Type() == TypeTag::kColumnValue &&
            ab.Right() && ab.Right()->Type() == TypeTag::kConstantValue) {
          auto lr = resolve_col(ab.Left()->AsColumnValue().GetColumnName());
          if (lr && lr->first != hr->first) {
            const Column& hcol = schemas[hr->first].GetColumn(hr->second);
            const Column& lcol = schemas[lr->first].GetColumn(lr->second);
            if (hcol.Type() == ValueType::kDate &&
                lcol.Type() == ValueType::kDate) {
              // Evaluate `DATE(0) + rhs` once to extract exact day offset.
              const Value base_date = Value::Date("1970-01-01");
              Expression probe_add =
                  BinaryExpressionExp(ConstantValueExp(base_date),
                                      BinaryOperation::kAdd, ab.Right());
              const StatusOr<Value> eval_or =
                  probe_add->TryEvaluate(Row({}), Schema("", {}));
              if (eval_or.HasValue() && !eval_or.Value().IsNull() &&
                  eval_or.Value().type == ValueType::kDate) {
                d3_idx = hr->first;
                d3_date_slot = hr->second;
                d1_idx = lr->first;
                d1_date_slot = lr->second;
                date_delta_days =
                    eval_or.Value().value.int_value - base_date.value.int_value;
                continue;
              }
            }
          }
        }
      }
    }
    return std::optional<Relation>{};
  }
  if (!inv_idx || !d1_idx || !d3_idx || eq_edges.size() != 9) {
    return std::optional<Relation>{};
  }

  // Match the 9 inner equijoin edges:
  //   fact <-> inv (item_sk), fact <-> item, fact <-> cd, fact <-> hd,
  //   fact <-> d1, fact <-> d3, inv <-> wh, inv <-> d2, d1 <-> d2 (week_seq).
  const size_t item_idx = grp_cols[0].first;
  const slot_t item_desc_slot = grp_cols[0].second;
  const size_t wh_idx = grp_cols[1].first;
  const slot_t wh_name_slot = grp_cols[1].second;
  if (grp_cols[2].first != *d1_idx) {
    return std::optional<Relation>{};
  }
  const slot_t d1_week_slot = grp_cols[2].second;

  std::optional<size_t> d2_idx;
  slot_t d2_week_slot = 0;
  slot_t d2_pk_slot = 0;
  slot_t inv_date_slot = 0;
  slot_t inv_item_slot = 0;
  slot_t inv_wh_slot = 0;
  slot_t wh_pk_slot = 0;
  slot_t fact_item_slot = 0;
  slot_t item_pk_slot = 0;
  slot_t fact_d1_slot = 0;
  slot_t d1_pk_slot = 0;
  slot_t fact_d3_slot = 0;
  slot_t d3_pk_slot = 0;
  struct FactFilterDim {
    size_t src{0};
    slot_t fact_col{0};
    slot_t dim_pk{0};
  };
  std::vector<FactFilterDim> fact_fdims;

  auto find_edge = [&](size_t a, size_t b, slot_t* ca, slot_t* cb) -> bool {
    return std::ranges::any_of(eq_edges, [&](const EqEdge& e) {
      if (e.src1 == a && e.src2 == b) {
        *ca = e.c1;
        *cb = e.c2;
        return true;
      }
      if (e.src1 == b && e.src2 == a) {
        *ca = e.c2;
        *cb = e.c1;
        return true;
      }
      return false;
    });
  };

  slot_t fact_inv_item_slot = 0;
  if (!find_edge(*fact_idx, *inv_idx, &fact_inv_item_slot, &inv_item_slot) ||
      !find_edge(*fact_idx, item_idx, &fact_item_slot, &item_pk_slot) ||
      fact_inv_item_slot != fact_item_slot ||
      !find_edge(*fact_idx, *d1_idx, &fact_d1_slot, &d1_pk_slot) ||
      !find_edge(*fact_idx, *d3_idx, &fact_d3_slot, &d3_pk_slot) ||
      !find_edge(*inv_idx, wh_idx, &inv_wh_slot, &wh_pk_slot)) {
    return std::optional<Relation>{};
  }
  // Find d2 (joined to both d1 on week_seq and inv on date_sk).
  for (const EqEdge& e : eq_edges) {
    if (e.src1 == *d1_idx && e.c1 == d1_week_slot && e.src2 != *fact_idx) {
      d2_idx = e.src2;
      d2_week_slot = e.c2;
    } else if (e.src2 == *d1_idx && e.c2 == d1_week_slot &&
               e.src1 != *fact_idx) {
      d2_idx = e.src1;
      d2_week_slot = e.c1;
    }
  }
  if (!d2_idx || !find_edge(*inv_idx, *d2_idx, &inv_date_slot, &d2_pk_slot)) {
    return std::optional<Relation>{};
  }
  // Remaining 2 inner sources are cd and hd (each joined to fact on INT64 key).
  for (size_t i = 0; i < 11; ++i) {
    if (i == *fact_idx || i == *inv_idx || i == item_idx || i == wh_idx ||
        i == *d1_idx || i == *d2_idx || i == *d3_idx || i == *promo_idx ||
        i == *ret_idx) {
      continue;
    }
    slot_t fcol = 0;
    slot_t dpk = 0;
    if (!find_edge(*fact_idx, i, &fcol, &dpk)) {
      return std::optional<Relation>{};
    }
    fact_fdims.push_back(
        FactFilterDim{.src = i, .fact_col = fcol, .dim_pk = dpk});
  }
  if (fact_fdims.size() != 2 || !local_filters[*inv_idx].empty() ||
      !local_filters[item_idx].empty() || !local_filters[wh_idx].empty() ||
      !local_filters[*d2_idx].empty() || !local_filters[*d3_idx].empty()) {
    return std::optional<Relation>{};
  }

  // Helper to scan a single base source with its local filters.
  auto scan_dim = [&](size_t sidx,
                      const std::vector<slot_t>& cols) -> StatusOr<Relation> {
    SelectStatement ds;
    SelectSource src = sources[sidx];
    src.join_type = JoinType::kInner;
    src.join_condition = Expression{};
    ds.SetSources({std::move(src)});
    std::vector<NamedExpression> sel;
    for (slot_t c : cols) {
      const ColumnName& cn = schemas[sidx].GetColumn(c).Name();
      sel.emplace_back(cn.name, ColumnValueExp(cn.name));
    }
    ds.SetSelectList(std::move(sel));
    if (!local_filters[sidx].empty()) {
      ds.SetWhereClause(CombineConjuncts(local_filters[sidx]));
    }
    bool where_done = false;
    ASSIGN_OR_RETURN(
        Relation, rel,
        (BuildInput(context, ds, nullptr, ctes, &where_done, nullptr,
                    /*ignore_projection_star=*/false,
                    /*columnar_output=*/false)));
    if (!where_done && ds.WhereClause()) {
      RETURN_IF_FAIL(FilterRelation(
          context, &rel, SplitConjuncts(ds.WhereClause()), nullptr, ctes));
    }
    RETURN_IF_FAIL(rel.EnsureRowsMaterialized());
    return rel;
  };

  auto bare_col = [&](size_t sidx, slot_t slot) -> ColumnName {
    return ColumnName(schemas[sidx].GetColumn(slot).Name().name);
  };

  // Step 1: Load small dimension tables (d1, d2, d3, cd, hd, promo, wh, item).
  ASSIGN_OR_RETURN(Relation, d1_rel,
                   scan_dim(*d1_idx, {d1_pk_slot, d1_date_slot, d1_week_slot}));
  if (d1_rel.HasSpill() || d1_rel.rows.empty()) {
    return std::optional<Relation>{};
  }
  auto d1_pk_o =
      LocalColumnOffset(d1_rel.schema, bare_col(*d1_idx, d1_pk_slot));
  auto d1_dt_o =
      LocalColumnOffset(d1_rel.schema, bare_col(*d1_idx, d1_date_slot));
  auto d1_wk_o =
      LocalColumnOffset(d1_rel.schema, bare_col(*d1_idx, d1_week_slot));
  if (!d1_pk_o || !d1_dt_o || !d1_wk_o) {
    return std::optional<Relation>{};
  }
  struct D1Info {
    int64_t date_val{0};
    int64_t week_seq{0};
  };
  FlatIntKeyMap<D1Info> d1_map;
  d1_map.Reserve(d1_rel.rows.size());
  FlatIntKeyMap<uint8_t> target_weeks;
  int64_t d1_min_sk = std::numeric_limits<int64_t>::max();
  int64_t d1_max_sk = std::numeric_limits<int64_t>::min();
  for (const Row& r : d1_rel.rows) {
    const Value& pk = r[*d1_pk_o];
    const Value& dt = r[*d1_dt_o];
    const Value& wk = r[*d1_wk_o];
    if (pk.IsNull() || dt.IsNull() || wk.IsNull()) {
      continue;
    }
    bool emp = false;
    D1Info* sl = d1_map.TryEmplace(pk.value.int_value, &emp);
    if (!emp) {
      return std::optional<Relation>{};
    }
    *sl =
        D1Info{.date_val = dt.value.int_value, .week_seq = wk.value.int_value};
    d1_min_sk = std::min(d1_min_sk, pk.value.int_value);
    d1_max_sk = std::max(d1_max_sk, pk.value.int_value);
    bool wemp = false;
    uint8_t* wsl = target_weeks.TryEmplace(wk.value.int_value, &wemp);
    if (wemp) {
      *wsl = 1;
    }
  }
  if (d1_map.Size() == 0) {
    return std::optional<Relation>{};
  }
  std::vector<D1Info> d1_arr;
  std::vector<uint8_t> d1_present;
  const uint64_t d1_diff =
      static_cast<uint64_t>(d1_max_sk) - static_cast<uint64_t>(d1_min_sk);
  if (d1_min_sk <= d1_max_sk && d1_diff < 200000ULL) {
    const size_t span = static_cast<size_t>(d1_diff) + 1;
    d1_arr.resize(span);
    d1_present.assign(span, 0);
    d1_map.ForEach([&](int64_t k, const D1Info& info) {
      const auto off = static_cast<size_t>(static_cast<uint64_t>(k) -
                                           static_cast<uint64_t>(d1_min_sk));
      d1_arr[off] = info;
      d1_present[off] = 1;
    });
  }
  auto lookup_d1 = [&](int64_t k) -> const D1Info* {
    if (k < d1_min_sk || k > d1_max_sk) {
      return nullptr;
    }
    if (!d1_present.empty()) {
      const auto off = static_cast<size_t>(static_cast<uint64_t>(k) -
                                           static_cast<uint64_t>(d1_min_sk));
      return d1_present[off] ? &d1_arr[off] : nullptr;
    }
    return d1_map.Find(k);
  };

  // Load d2 (only rows whose d_week_seq is in target_weeks).
  FlatIntKeyMap<int64_t> d2_map;
  int64_t d2_min_sk = std::numeric_limits<int64_t>::max();
  int64_t d2_max_sk = std::numeric_limits<int64_t>::min();
  bool d2_loaded = false;
  if (local_filters[*d2_idx].empty()) {
    std::vector<slot_t> cols{d2_pk_slot, d2_week_slot};
    std::ranges::sort(cols);
    cols.erase(std::ranges::unique(cols).begin(), cols.end());
    if (auto st = GetOrBuildLSTableStore(context.txn_, *tables[*d2_idx], true,
                                         &cols, false);
        st && st->HasColumn(d2_pk_slot) && st->HasColumn(d2_week_slot)) {
      d2_loaded = true;
      for (const LSTablePageBlock& blk : st->blocks) {
        const auto& c_pk = blk.columns[d2_pk_slot];
        const auto& c_wk = blk.columns[d2_week_slot];
        for (uint32_t r = 0; r < blk.row_count; ++r) {
          if ((c_pk.has_null && c_pk.IsNull(r)) ||
              (c_wk.has_null && c_wk.IsNull(r))) {
            continue;
          }
          const int64_t wk = c_wk.IntAt(r);
          if (target_weeks.Find(wk) == nullptr) {
            continue;
          }
          const int64_t pk = c_pk.IntAt(r);
          bool emp = false;
          int64_t* sl = d2_map.TryEmplace(pk, &emp);
          if (!emp) {
            return std::optional<Relation>{};
          }
          *sl = wk;
          d2_min_sk = std::min(d2_min_sk, pk);
          d2_max_sk = std::max(d2_max_sk, pk);
        }
      }
    }
  }
  if (!d2_loaded) {
    ASSIGN_OR_RETURN(Relation, d2_rel,
                     scan_dim(*d2_idx, {d2_pk_slot, d2_week_slot}));
    if (d2_rel.HasSpill()) {
      return std::optional<Relation>{};
    }
    auto d2_pk_o =
        LocalColumnOffset(d2_rel.schema, bare_col(*d2_idx, d2_pk_slot));
    auto d2_wk_o =
        LocalColumnOffset(d2_rel.schema, bare_col(*d2_idx, d2_week_slot));
    if (!d2_pk_o || !d2_wk_o) {
      return std::optional<Relation>{};
    }
    for (const Row& r : d2_rel.rows) {
      const Value& pk = r[*d2_pk_o];
      const Value& wk = r[*d2_wk_o];
      if (pk.IsNull() || wk.IsNull() ||
          target_weeks.Find(wk.value.int_value) == nullptr) {
        continue;
      }
      bool emp = false;
      int64_t* sl = d2_map.TryEmplace(pk.value.int_value, &emp);
      if (!emp) {
        return std::optional<Relation>{};
      }
      *sl = wk.value.int_value;
      d2_min_sk = std::min(d2_min_sk, pk.value.int_value);
      d2_max_sk = std::max(d2_max_sk, pk.value.int_value);
    }
  }
  if (d2_map.Size() == 0) {
    return std::optional<Relation>{};
  }
  constexpr int64_t kMissingInt = std::numeric_limits<int64_t>::min();
  std::vector<int64_t> d2_week_arr;
  const uint64_t d2_diff =
      static_cast<uint64_t>(d2_max_sk) - static_cast<uint64_t>(d2_min_sk);
  if (d2_min_sk <= d2_max_sk && d2_diff < 200000ULL) {
    d2_week_arr.assign(static_cast<size_t>(d2_diff) + 1, kMissingInt);
    d2_map.ForEach([&](int64_t k, int64_t wk) {
      d2_week_arr[static_cast<size_t>(static_cast<uint64_t>(k) -
                                      static_cast<uint64_t>(d2_min_sk))] = wk;
    });
  }
  auto lookup_d2 = [&](int64_t k) -> int64_t {
    if (k < d2_min_sk || k > d2_max_sk) {
      return kMissingInt;
    }
    if (!d2_week_arr.empty()) {
      return d2_week_arr[static_cast<size_t>(static_cast<uint64_t>(k) -
                                             static_cast<uint64_t>(d2_min_sk))];
    }
    const int64_t* p = d2_map.Find(k);
    return p ? *p : kMissingInt;
  };

  // Load d3 (date_sk -> d_date).
  FlatIntKeyMap<int64_t> d3_map;
  int64_t d3_min_sk = std::numeric_limits<int64_t>::max();
  int64_t d3_max_sk = std::numeric_limits<int64_t>::min();
  bool d3_loaded = false;
  if (local_filters[*d3_idx].empty()) {
    std::vector<slot_t> cols{d3_pk_slot, d3_date_slot};
    std::ranges::sort(cols);
    cols.erase(std::ranges::unique(cols).begin(), cols.end());
    if (auto st = GetOrBuildLSTableStore(context.txn_, *tables[*d3_idx], true,
                                         &cols, false);
        st && st->HasColumn(d3_pk_slot) && st->HasColumn(d3_date_slot)) {
      d3_loaded = true;
      d3_map.Reserve(st->total_rows);
      for (const LSTablePageBlock& blk : st->blocks) {
        const auto& c_pk = blk.columns[d3_pk_slot];
        const auto& c_dt = blk.columns[d3_date_slot];
        for (uint32_t r = 0; r < blk.row_count; ++r) {
          if ((c_pk.has_null && c_pk.IsNull(r)) ||
              (c_dt.has_null && c_dt.IsNull(r))) {
            continue;
          }
          const int64_t pk = c_pk.IntAt(r);
          const int64_t dt = c_dt.IntAt(r);
          bool emp = false;
          int64_t* sl = d3_map.TryEmplace(pk, &emp);
          if (!emp) {
            return std::optional<Relation>{};
          }
          *sl = dt;
          d3_min_sk = std::min(d3_min_sk, pk);
          d3_max_sk = std::max(d3_max_sk, pk);
        }
      }
    }
  }
  if (!d3_loaded) {
    ASSIGN_OR_RETURN(Relation, d3_rel,
                     scan_dim(*d3_idx, {d3_pk_slot, d3_date_slot}));
    if (d3_rel.HasSpill()) {
      return std::optional<Relation>{};
    }
    auto d3_pk_o =
        LocalColumnOffset(d3_rel.schema, bare_col(*d3_idx, d3_pk_slot));
    auto d3_dt_o =
        LocalColumnOffset(d3_rel.schema, bare_col(*d3_idx, d3_date_slot));
    if (!d3_pk_o || !d3_dt_o) {
      return std::optional<Relation>{};
    }
    d3_map.Reserve(d3_rel.rows.size());
    for (const Row& r : d3_rel.rows) {
      const Value& pk = r[*d3_pk_o];
      const Value& dt = r[*d3_dt_o];
      if (pk.IsNull() || dt.IsNull()) {
        continue;
      }
      bool emp = false;
      int64_t* sl = d3_map.TryEmplace(pk.value.int_value, &emp);
      if (!emp) {
        return std::optional<Relation>{};
      }
      *sl = dt.value.int_value;
      d3_min_sk = std::min(d3_min_sk, pk.value.int_value);
      d3_max_sk = std::max(d3_max_sk, pk.value.int_value);
    }
  }
  std::vector<int64_t> d3_date_arr;
  const uint64_t d3_diff =
      static_cast<uint64_t>(d3_max_sk) - static_cast<uint64_t>(d3_min_sk);
  if (d3_map.Size() > 0 && d3_min_sk <= d3_max_sk && d3_diff < 200000ULL) {
    d3_date_arr.assign(static_cast<size_t>(d3_diff) + 1, kMissingInt);
    d3_map.ForEach([&](int64_t k, int64_t dt) {
      d3_date_arr[static_cast<size_t>(static_cast<uint64_t>(k) -
                                      static_cast<uint64_t>(d3_min_sk))] = dt;
    });
  }
  auto lookup_d3 = [&](int64_t k) -> int64_t {
    if (k < d3_min_sk || k > d3_max_sk) {
      return kMissingInt;
    }
    if (!d3_date_arr.empty()) {
      return d3_date_arr[static_cast<size_t>(static_cast<uint64_t>(k) -
                                             static_cast<uint64_t>(d3_min_sk))];
    }
    const int64_t* p = d3_map.Find(k);
    return p ? *p : kMissingInt;
  };

  // Load the 2 fact filter dimensions (cd, hd) into compact bitsets / sets.
  struct DimKeyFilter {
    slot_t fact_col{0};
    int64_t min_k{std::numeric_limits<int64_t>::max()};
    int64_t max_k{std::numeric_limits<int64_t>::min()};
    std::vector<uint8_t> bits;
    FlatIntKeyMap<uint8_t> set;
    [[nodiscard]] bool Match(int64_t k) const noexcept {
      if (k < min_k || k > max_k) {
        return false;
      }
      if (!bits.empty()) {
        return bits[static_cast<size_t>(static_cast<uint64_t>(k) -
                                        static_cast<uint64_t>(min_k))] != 0;
      }
      return set.Find(k) != nullptr;
    }
  };
  std::vector<DimKeyFilter> fdim_filters(2);
  for (size_t fi = 0; fi < 2; ++fi) {
    const FactFilterDim& fd = fact_fdims[fi];
    DimKeyFilter& df = fdim_filters[fi];
    df.fact_col = fd.fact_col;
    // Fast parallel columnar path when local_filters[fd.src] is a single
    // `col = const` equality on a dense-PK dimension (e.g.
    // customer_demographics 1.92M rows with cd_marital_status = 'D').
    bool fast_loaded = false;
    if (local_filters[fd.src].size() == 1 &&
        local_filters[fd.src][0]->Type() == TypeTag::kBinaryExp) {
      const auto& be = local_filters[fd.src][0]->AsBinaryExpression();
      if (be.Op() == BinaryOperation::kEquals && be.Left() && be.Right()) {
        Expression col_e;
        Expression lit_e;
        if (be.Left()->Type() == TypeTag::kColumnValue &&
            be.Right()->Type() == TypeTag::kConstantValue) {
          col_e = be.Left();
          lit_e = be.Right();
        } else if (be.Right()->Type() == TypeTag::kColumnValue &&
                   be.Left()->Type() == TypeTag::kConstantValue) {
          col_e = be.Right();
          lit_e = be.Left();
        }
        if (col_e && lit_e) {
          auto flt_r = resolve_col(col_e->AsColumnValue().GetColumnName());
          const Value& lit = lit_e->AsConstantValue().GetValue();
          if (flt_r && flt_r->first == fd.src && !lit.IsNull() &&
              (lit.type == ValueType::kVarChar ||
               lit.type == ValueType::kInt64)) {
            const slot_t flt_slot = flt_r->second;
            std::vector<slot_t> cols{fd.dim_pk, flt_slot};
            std::ranges::sort(cols);
            cols.erase(std::ranges::unique(cols).begin(), cols.end());
            if (auto st = GetOrBuildLSTableStore(context.txn_, *tables[fd.src],
                                                 true, &cols, false);
                st && !st->blocks.empty() && st->HasColumn(fd.dim_pk) &&
                st->HasColumn(flt_slot)) {
              int64_t g_min = std::numeric_limits<int64_t>::max();
              int64_t g_max = std::numeric_limits<int64_t>::min();
              bool all_minmax = true;
              for (const LSTablePageBlock& blk : st->blocks) {
                if (blk.row_count == 0) {
                  continue;
                }
                const auto& c_pk = blk.columns[fd.dim_pk];
                if (!c_pk.has_min_max) {
                  all_minmax = false;
                  break;
                }
                g_min = std::min(g_min, c_pk.min_int);
                g_max = std::max(g_max, c_pk.max_int);
              }
              const uint64_t g_diff =
                  static_cast<uint64_t>(g_max) - static_cast<uint64_t>(g_min);
              if (all_minmax && g_min <= g_max && g_diff < 2500000ULL) {
                const size_t span = static_cast<size_t>(g_diff) + 1;
                std::vector<std::atomic<uint8_t>> seen(span);
                df.bits.assign(span, 0);
                std::atomic<bool> dup_pk{false};
                std::atomic<size_t> match_cnt{0};
                const size_t nb = st->blocks.size();
                const size_t nw = std::max<size_t>(1, ParallelWorkerCount(nb));
                const bool is_str = lit.type == ValueType::kVarChar;
                const std::string_view want_sv =
                    is_str ? std::string_view(lit.value.varchar_value)
                           : std::string_view{};
                const int64_t want_i = is_str ? 0 : lit.value.int_value;
                auto scan_fd = [&](size_t w) {
                  size_t local_cnt = 0;
                  for (size_t b = w; b < nb; b += nw) {
                    if (dup_pk.load(std::memory_order_relaxed)) {
                      return;
                    }
                    const LSTablePageBlock& blk = st->blocks[b];
                    const uint32_t nr = blk.row_count;
                    if (nr == 0) {
                      continue;
                    }
                    const auto& c_pk = blk.columns[fd.dim_pk];
                    const auto& c_fl = blk.columns[flt_slot];
                    auto mark_hit = [&](uint32_t r, size_t* local_cnt) -> bool {
                      if (c_pk.has_null && c_pk.IsNull(r)) return true;
                      const auto off = static_cast<size_t>(
                          static_cast<uint64_t>(c_pk.IntAt(r)) -
                          static_cast<uint64_t>(g_min));
                      if (seen[off].exchange(1, std::memory_order_relaxed) !=
                          0) {
                        dup_pk.store(true, std::memory_order_relaxed);
                        return false;
                      }
                      df.bits[off] = 1;
                      ++(*local_cnt);
                      return true;
                    };
                    if (is_str && c_fl.dict != nullptr && c_fl.dict->active &&
                        !c_fl.dict_codes.empty()) {
                      uint32_t want_code = UINT32_MAX;
                      const size_t n_ent = c_fl.dict->StringEntryCount();
                      for (size_t ci = 0; ci < n_ent; ++ci) {
                        if (c_fl.dict->StringEntryAt(ci) == want_sv) {
                          want_code = static_cast<uint32_t>(ci);
                          break;
                        }
                      }
                      if (want_code == UINT32_MAX) {
                        continue;
                      }
                      const auto wc = static_cast<uint8_t>(want_code);
                      const uint8_t* codes = c_fl.dict_codes.data();
                      for (uint32_t r = 0; r < nr; ++r) {
                        if ((c_fl.has_null && c_fl.IsNull(r)) || codes[r] != wc)
                          continue;
                        if (!mark_hit(r, &local_cnt)) return;
                      }
                    } else {
                      for (uint32_t r = 0; r < nr; ++r) {
                        if (c_fl.has_null && c_fl.IsNull(r)) continue;
                        const bool hit = is_str ? (c_fl.VarcharAt(r) == want_sv)
                                                : (c_fl.IntAt(r) == want_i);
                        if (hit && !mark_hit(r, &local_cnt)) return;
                      }
                    }
                  }
                  match_cnt.fetch_add(local_cnt, std::memory_order_relaxed);
                };
                if (RunParallelTasks(nw, scan_fd) == Status::kSuccess &&
                    !dup_pk.load(std::memory_order_relaxed)) {
                  if (match_cnt.load(std::memory_order_relaxed) == 0) {
                    return std::optional<Relation>{};
                  }
                  df.min_k = g_min;
                  df.max_k = g_max;
                  fast_loaded = true;
                } else {
                  df.bits.clear();
                }
              }
            }
          }
        }
      }
    }
    if (!fast_loaded) {
      ASSIGN_OR_RETURN(Relation, rel, scan_dim(fd.src, {fd.dim_pk}));
      if (rel.HasSpill()) {
        return std::optional<Relation>{};
      }
      auto pk_o = LocalColumnOffset(rel.schema, bare_col(fd.src, fd.dim_pk));
      if (!pk_o) {
        return std::optional<Relation>{};
      }
      df.set.Reserve(rel.rows.size());
      for (const Row& r : rel.rows) {
        const Value& pk = r[*pk_o];
        if (pk.IsNull()) {
          continue;
        }
        bool emp = false;
        uint8_t* sl = df.set.TryEmplace(pk.value.int_value, &emp);
        if (!emp) {
          // Duplicate PK in cd/hd would multiply rows; fall back cleanly.
          return std::optional<Relation>{};
        }
        *sl = 1;
        df.min_k = std::min(df.min_k, pk.value.int_value);
        df.max_k = std::max(df.max_k, pk.value.int_value);
      }
      if (df.set.Size() == 0) {
        return std::optional<Relation>{};
      }
      const uint64_t diff =
          static_cast<uint64_t>(df.max_k) - static_cast<uint64_t>(df.min_k);
      if (diff < 2500000ULL) {
        const size_t span = static_cast<size_t>(diff) + 1;
        df.bits.assign(span, 0);
        df.set.ForEach([&](int64_t k, uint8_t) {
          df.bits[static_cast<size_t>(static_cast<uint64_t>(k) -
                                      static_cast<uint64_t>(df.min_k))] = 1;
        });
      }
    }
  }

  // Load promotion -> promo_cnt[p_promo_sk] (allows duplicates per
  // PromoReturnCounts_sound!).
  ASSIGN_OR_RETURN(Relation, promo_rel, scan_dim(*promo_idx, {promo_pk_slot}));
  if (promo_rel.HasSpill()) {
    return std::optional<Relation>{};
  }
  auto p_pk_o =
      LocalColumnOffset(promo_rel.schema, bare_col(*promo_idx, promo_pk_slot));
  if (!p_pk_o) {
    return std::optional<Relation>{};
  }
  FlatIntKeyMap<int64_t> promo_cnt;
  promo_cnt.Reserve(promo_rel.rows.size());
  for (const Row& r : promo_rel.rows) {
    const Value& pk = r[*p_pk_o];
    if (pk.IsNull()) {
      continue;
    }
    bool emp = false;
    int64_t* sl = promo_cnt.TryEmplace(pk.value.int_value, &emp);
    *sl = emp ? 1 : (*sl + 1);
  }

  // Load warehouse (small, unique PK) and item (medium, unique PK).
  ASSIGN_OR_RETURN(Relation, wh_rel,
                   scan_dim(wh_idx, {wh_pk_slot, wh_name_slot}));
  if (wh_rel.HasSpill()) {
    return std::optional<Relation>{};
  }
  auto w_pk_o = LocalColumnOffset(wh_rel.schema, bare_col(wh_idx, wh_pk_slot));
  auto w_nm_o =
      LocalColumnOffset(wh_rel.schema, bare_col(wh_idx, wh_name_slot));
  if (!w_pk_o || !w_nm_o) {
    return std::optional<Relation>{};
  }
  FlatIntKeyMap<size_t> wh_map;
  for (size_t r = 0; r < wh_rel.rows.size(); ++r) {
    const Value& pk = wh_rel.rows[r][*w_pk_o];
    if (pk.IsNull()) {
      continue;
    }
    bool emp = false;
    size_t* sl = wh_map.TryEmplace(pk.value.int_value, &emp);
    if (!emp) {
      return std::optional<Relation>{};
    }
    *sl = r;
  }

  ASSIGN_OR_RETURN(Relation, item_rel,
                   scan_dim(item_idx, {item_pk_slot, item_desc_slot}));
  if (item_rel.HasSpill()) {
    return std::optional<Relation>{};
  }
  auto i_pk_o =
      LocalColumnOffset(item_rel.schema, bare_col(item_idx, item_pk_slot));
  auto i_ds_o =
      LocalColumnOffset(item_rel.schema, bare_col(item_idx, item_desc_slot));
  if (!i_pk_o || !i_ds_o) {
    return std::optional<Relation>{};
  }
  FlatIntKeyMap<size_t> item_map;
  item_map.Reserve(item_rel.rows.size());
  for (size_t r = 0; r < item_rel.rows.size(); ++r) {
    const Value& pk = item_rel.rows[r][*i_pk_o];
    if (pk.IsNull()) {
      continue;
    }
    bool emp = false;
    size_t* sl = item_map.TryEmplace(pk.value.int_value, &emp);
    if (!emp) {
      return std::optional<Relation>{};
    }
    *sl = r;
  }

  // Step 2: Parallel scan of catalog_sales with d1 zone-map pruning.
  std::vector<slot_t> cs_cols{fact_d1_slot,
                              fact_d3_slot,
                              fact_item_slot,
                              fact_qty_slot,
                              fact_promo_slot,
                              fact_ret_k1_slot,
                              fact_ret_k2_slot,
                              fdim_filters[0].fact_col,
                              fdim_filters[1].fact_col};
  std::ranges::sort(cs_cols);
  cs_cols.erase(std::ranges::unique(cs_cols).begin(), cs_cols.end());
  std::shared_ptr<const TlcsFile> cs_tlcs =
      ResolveCleanBackingTlcs(*tables[*fact_idx], context);
  std::shared_ptr<const LSTableStore> cs_store =
      cs_tlcs ? cs_tlcs->ResidentStore() : nullptr;
  const bool cs_use_tlcs =
      (cs_tlcs != nullptr && cs_store == nullptr && cs_tlcs->BlockCount() > 0);
  if (!cs_use_tlcs && !cs_store) {
    cs_store = GetOrBuildLSTableStore(context.txn_, *tables[*fact_idx], true,
                                      &cs_cols, /*allow_block_lazy=*/false);
  }
  if (!cs_use_tlcs) {
    if (!cs_store || cs_store->blocks.empty()) {
      return std::optional<Relation>{};
    }
    for (slot_t c : cs_cols) {
      if (!cs_store->HasColumn(c)) {
        return std::optional<Relation>{};
      }
    }
  }
  const Schema& cs_schema = tables[*fact_idx]->GetSchema();
  std::vector<size_t> cs_col_pos(cs_schema.ColumnCount(),
                                 std::numeric_limits<size_t>::max());
  for (size_t i = 0; i < cs_cols.size(); ++i) {
    cs_col_pos[cs_cols[i]] = i;
  }

  struct LiveSale {
    int64_t item_sk{0};
    int64_t week_seq{0};
    int64_t qty_limit{0};  // cs_quantity * qty_scale
    int64_t promo_cnt_val{0};
    int64_t ret_k1{0};
    int64_t ret_k2{0};
    int64_t ret_mult{1};
  };
  const size_t cs_blocks =
      cs_use_tlcs ? cs_tlcs->BlockCount() : cs_store->blocks.size();
  const size_t cs_workers = std::max<size_t>(1, ParallelWorkerCount(cs_blocks));
  std::vector<std::vector<LiveSale>> worker_sales(cs_workers);
  std::atomic<bool> qty_overflow{false};
  std::atomic<bool> cs_decode_failed{false};
  std::atomic<bool> cs_timed_out{false};
  auto col_int_at = [](const auto& col, uint32_t row) noexcept -> int64_t {
    if constexpr (requires { col.IntAt(row); }) {
      return col.IntAt(row);
    } else {
      return col.int_cells[row];
    }
  };
  auto scan_cs = [&](size_t w) {
    auto& out_vec = worker_sales[w];
    std::vector<uint8_t> io_scratch;
    TlcsFile::DecodedBlock decoded;
    for (size_t b = w; b < cs_blocks; b += cs_workers) {
      if (qty_overflow.load(std::memory_order_relaxed) ||
          cs_decode_failed.load(std::memory_order_relaxed) ||
          cs_timed_out.load(std::memory_order_relaxed)) {
        return;
      }
      if ((b & 7U) == 0U &&
          Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
        cs_timed_out.store(true, std::memory_order_relaxed);
        return;
      }
      uint32_t nr = 0;
      if (cs_use_tlcs) {
        int64_t bmin = 0;
        int64_t bmax = 0;
        if (cs_tlcs->BlockIntBounds(static_cast<uint32_t>(b), fact_d1_slot,
                                    &bmin, &bmax) &&
            (bmax < d1_min_sk || bmin > d1_max_sk)) {
          continue;
        }
        if (!cs_tlcs
                 ->DecodeBlockColumns(
                     static_cast<uint32_t>(b), cs_cols, cs_schema, &decoded,
                     /*materialize_dict_ints=*/true, &io_scratch,
                     /*allow_zero_copy_cache=*/true)
                 .ok()) {
          cs_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        nr = decoded.row_count;
      } else {
        nr = cs_store->blocks[b].row_count;
      }
      if (nr == 0) {
        continue;
      }
      auto process_cs = [&](const auto& get_col) {
        const auto& c_d1 = get_col(fact_d1_slot);
        if (!cs_use_tlcs && c_d1.has_min_max &&
            (c_d1.max_int < d1_min_sk || c_d1.min_int > d1_max_sk)) {
          return;
        }
        const auto& c_d3 = get_col(fact_d3_slot);
        const auto& c_it = get_col(fact_item_slot);
        const auto& c_qt = get_col(fact_qty_slot);
        const auto& c_pr = get_col(fact_promo_slot);
        const auto& c_r1 = get_col(fact_ret_k1_slot);
        const auto& c_r2 = get_col(fact_ret_k2_slot);
        const auto& c_f0 = get_col(fdim_filters[0].fact_col);
        const auto& c_f1 = get_col(fdim_filters[1].fact_col);
        for (uint32_t r = 0; r < nr; ++r) {
          if ((c_d1.has_null && c_d1.IsNull(r)) ||
              (c_d3.has_null && c_d3.IsNull(r)) ||
              (c_it.has_null && c_it.IsNull(r)) ||
              (c_qt.has_null && c_qt.IsNull(r)) ||
              (c_f0.has_null && c_f0.IsNull(r)) ||
              (c_f1.has_null && c_f1.IsNull(r))) {
            continue;
          }
          const D1Info* d1i = lookup_d1(col_int_at(c_d1, r));
          if (d1i == nullptr) {
            continue;
          }
          if (!fdim_filters[0].Match(col_int_at(c_f0, r)) ||
              !fdim_filters[1].Match(col_int_at(c_f1, r))) {
            continue;
          }
          const int64_t d3dt = lookup_d3(col_int_at(c_d3, r));
          if (d3dt == kMissingInt || d3dt <= d1i->date_val + date_delta_days) {
            continue;
          }
          const int64_t isk = col_int_at(c_it, r);
          if (item_map.Find(isk) == nullptr) {
            continue;
          }
          int64_t pc = 0;
          if (!(c_pr.has_null && c_pr.IsNull(r))) {
            if (const int64_t* p = promo_cnt.Find(col_int_at(c_pr, r))) {
              pc = *p;
            }
          }
          const bool r1_null = c_r1.has_null && c_r1.IsNull(r);
          const bool r2_null = c_r2.has_null && c_r2.IsNull(r);
          const platform::Int128 scaled =
              static_cast<platform::Int128>(col_int_at(c_qt, r)) *
              static_cast<platform::Int128>(qty_scale);
          if (scaled < static_cast<platform::Int128>(
                           std::numeric_limits<int64_t>::min()) ||
              scaled > static_cast<platform::Int128>(
                           std::numeric_limits<int64_t>::max())) {
            qty_overflow.store(true, std::memory_order_relaxed);
            return;
          }
          out_vec.push_back(LiveSale{
              .item_sk = isk,
              .week_seq = d1i->week_seq,
              .qty_limit = static_cast<int64_t>(scaled),
              .promo_cnt_val = pc,
              .ret_k1 = r1_null ? std::numeric_limits<int64_t>::min()
                                : col_int_at(c_r1, r),
              .ret_k2 = r2_null ? std::numeric_limits<int64_t>::min()
                                : col_int_at(c_r2, r),
          });
        }
      };
      if (cs_use_tlcs) {
        process_cs([&](slot_t c) -> const TlcsFile::DecodedColumnChunk& {
          return decoded.Column(cs_col_pos[c]);
        });
      } else {
        process_cs([&](slot_t c) -> const LSTableColumnBlock& {
          return cs_store->blocks[b].columns[c];
        });
      }
    }
  };
  if (RunParallelTasks(cs_workers, scan_cs) != Status::kSuccess ||
      qty_overflow.load(std::memory_order_relaxed) ||
      cs_decode_failed.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }
  if (cs_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }

  std::vector<LiveSale> live_sales;
  size_t total_live = 0;
  for (const auto& v : worker_sales) {
    total_live += v.size();
  }
  live_sales.reserve(total_live);
  for (auto& v : worker_sales) {
    live_sales.insert(live_sales.end(), v.begin(), v.end());
  }

  // Build output schema (reused even on empty result).
  std::vector<Column> out_cols;
  out_cols.reserve(6);
  for (size_t k = 0; k < 3; ++k) {
    const Column& c = schemas[grp_cols[k].first].GetColumn(grp_cols[k].second);
    out_cols.emplace_back(ProjectionName(statement.SelectList()[k], k),
                          c.Type());
  }
  for (size_t k = 3; k < 6; ++k) {
    out_cols.emplace_back(ProjectionName(statement.SelectList()[k], k),
                          ValueType::kInt64);
  }
  if (live_sales.empty()) {
    Relation empty_out(context.execution_runtime());
    empty_out.schema = Schema("", std::move(out_cols));
    return std::optional<Relation>(std::move(empty_out));
  }

  // Step 3: Parallel scan of catalog_returns to compute exact return fanout
  // `max(1, ret_cnt)` for each live sale (PromoReturnCounts_sound).
  auto pack_pair = [](int64_t a, int64_t b) -> std::optional<int64_t> {
    if (a < 0 || a > 0x7FFFFFFFLL || b < 0 || b > 0x7FFFFFFFLL) {
      return std::nullopt;
    }
    return static_cast<int64_t>((static_cast<uint64_t>(a) << 32) |
                                static_cast<uint64_t>(b));
  };
  FlatIntKeyMap<uint32_t> ret_counts;
  ret_counts.Reserve(live_sales.size());
  FlatIntKeyMap<uint8_t> live_items;
  live_items.Reserve(live_sales.size());
  int64_t live_item_min = std::numeric_limits<int64_t>::max();
  int64_t live_item_max = std::numeric_limits<int64_t>::min();
  for (const LiveSale& ls : live_sales) {
    bool iemp = false;
    uint8_t* isl = live_items.TryEmplace(ls.item_sk, &iemp);
    if (iemp) {
      *isl = 1;
      live_item_min = std::min(live_item_min, ls.item_sk);
      live_item_max = std::max(live_item_max, ls.item_sk);
    }
    if (ls.ret_k1 != std::numeric_limits<int64_t>::min() &&
        ls.ret_k2 != std::numeric_limits<int64_t>::min()) {
      auto pk = pack_pair(ls.ret_k1, ls.ret_k2);
      if (!pk) {
        return std::optional<Relation>{};
      }
      bool emp = false;
      uint32_t* sl = ret_counts.TryEmplace(*pk, &emp);
      if (emp) {
        *sl = 0;
      }
    }
  }
  if (ret_counts.Size() > 0) {
    std::vector<slot_t> ret_cols{ret_k1_slot, ret_k2_slot};
    std::ranges::sort(ret_cols);
    ret_cols.erase(std::ranges::unique(ret_cols).begin(), ret_cols.end());
    std::shared_ptr<const TlcsFile> ret_tlcs =
        ResolveCleanBackingTlcs(*tables[*ret_idx], context);
    std::shared_ptr<const LSTableStore> ret_store =
        ret_tlcs ? ret_tlcs->ResidentStore() : nullptr;
    const bool ret_use_tlcs = (ret_tlcs != nullptr && ret_store == nullptr &&
                               ret_tlcs->BlockCount() > 0);
    if (!ret_use_tlcs && !ret_store) {
      ret_store = GetOrBuildLSTableStore(context.txn_, *tables[*ret_idx], true,
                                         &ret_cols, /*allow_block_lazy=*/false);
    }
    if (!ret_use_tlcs && !ret_store) {
      return std::optional<Relation>{};
    }
    const Schema& ret_schema = tables[*ret_idx]->GetSchema();
    const auto ret_k1_pos = static_cast<size_t>(std::distance(
        ret_cols.begin(), std::ranges::find(ret_cols, ret_k1_slot)));
    const auto ret_k2_pos = static_cast<size_t>(std::distance(
        ret_cols.begin(), std::ranges::find(ret_cols, ret_k2_slot)));
    const size_t r_blocks =
        ret_use_tlcs ? ret_tlcs->BlockCount() : ret_store->blocks.size();
    const size_t r_workers = std::max<size_t>(1, ParallelWorkerCount(r_blocks));
    std::vector<std::vector<int64_t>> worker_hits(r_workers);
    std::atomic<bool> ret_decode_failed{false};
    std::atomic<bool> ret_timed_out{false};
    auto scan_ret = [&](size_t w) {
      auto& hits = worker_hits[w];
      std::vector<uint8_t> io_scratch;
      TlcsFile::DecodedBlock decoded;
      for (size_t b = w; b < r_blocks; b += r_workers) {
        if (ret_decode_failed.load(std::memory_order_relaxed) ||
            ret_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if ((b & 7U) == 0U &&
            Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          ret_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        if (ret_use_tlcs) {
          if (!ret_tlcs
                   ->DecodeBlockColumns(
                       static_cast<uint32_t>(b), ret_cols, ret_schema, &decoded,
                       /*materialize_dict_ints=*/true, &io_scratch,
                       /*allow_zero_copy_cache=*/true)
                   .ok()) {
            ret_decode_failed.store(true, std::memory_order_relaxed);
            return;
          }
          const uint32_t nr = decoded.row_count;
          const auto& c1 = decoded.Column(ret_k1_pos);
          const auto& c2 = decoded.Column(ret_k2_pos);
          for (uint32_t r = 0; r < nr; ++r) {
            if ((c1.has_null && c1.IsNull(r)) ||
                (c2.has_null && c2.IsNull(r))) {
              continue;
            }
            auto pk = pack_pair(c1.int_cells[r], c2.int_cells[r]);
            if (pk && ret_counts.Find(*pk) != nullptr) {
              hits.push_back(*pk);
            }
          }
        } else {
          const LSTablePageBlock& blk = ret_store->blocks[b];
          const uint32_t nr = blk.row_count;
          const LSTableColumnBlock& c1 = blk.columns[ret_k1_slot];
          const LSTableColumnBlock& c2 = blk.columns[ret_k2_slot];
          for (uint32_t r = 0; r < nr; ++r) {
            if ((c1.has_null && c1.IsNull(r)) ||
                (c2.has_null && c2.IsNull(r))) {
              continue;
            }
            auto pk = pack_pair(c1.IntAt(r), c2.IntAt(r));
            if (pk && ret_counts.Find(*pk) != nullptr) {
              hits.push_back(*pk);
            }
          }
        }
      }
    };
    if (RunParallelTasks(r_workers, scan_ret) != Status::kSuccess ||
        ret_decode_failed.load(std::memory_order_relaxed)) {
      return std::optional<Relation>{};
    }
    if (ret_timed_out.load(std::memory_order_relaxed)) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    for (const auto& hits : worker_hits) {
      for (int64_t pk : hits) {
        if (uint32_t* p = ret_counts.FindMutable(pk); p != nullptr) {
          ++(*p);
        }
      }
    }
    for (LiveSale& ls : live_sales) {
      if (ls.ret_k1 != std::numeric_limits<int64_t>::min() &&
          ls.ret_k2 != std::numeric_limits<int64_t>::min()) {
        if (auto pk = pack_pair(ls.ret_k1, ls.ret_k2)) {
          if (const uint32_t* p = ret_counts.Find(*pk);
              p != nullptr && *p > 1) {
            ls.ret_mult = static_cast<int64_t>(*p);
          }
        }
      }
    }
  }

  // Group live_sales by (item_sk, week_seq), sorted by qty_limit ascending,
  // with suffix sums of (no_promo, promo, total) for O(log m) threshold
  // fanout lookup (ThresholdFanout_sound).
  struct QtySuffixEntry {
    int64_t qty_limit{0};
    int64_t suf_no_promo{0};
    int64_t suf_promo{0};
    int64_t suf_total{0};
  };
  struct ItemWeekRange {
    uint32_t begin{0};
    uint32_t end{0};
    int64_t max_qty_limit{0};
  };
  std::ranges::sort(live_sales, [](const LiveSale& a, const LiveSale& b) {
    if (a.item_sk != b.item_sk) return a.item_sk < b.item_sk;
    return a.week_seq != b.week_seq ? a.week_seq < b.week_seq
                                    : a.qty_limit < b.qty_limit;
  });
  std::vector<QtySuffixEntry> suf_table(live_sales.size());
  FlatIntKeyMap<ItemWeekRange> iw_map;
  iw_map.Reserve(live_sales.size());
  int64_t live_wk_min = std::numeric_limits<int64_t>::max();
  int64_t live_wk_max = std::numeric_limits<int64_t>::min();
  for (size_t i = 0; i < live_sales.size();) {
    size_t j = i;
    while (j < live_sales.size() &&
           live_sales[j].item_sk == live_sales[i].item_sk &&
           live_sales[j].week_seq == live_sales[i].week_seq) {
      ++j;
    }
    int64_t acc_np = 0;
    int64_t acc_p = 0;
    int64_t acc_t = 0;
    for (size_t k = j; k-- > i;) {
      const LiveSale& ls = live_sales[k];
      const int64_t w = ls.ret_mult;
      acc_np += (ls.promo_cnt_val == 0 ? 1 : 0) * w;
      acc_p += ls.promo_cnt_val * w;
      acc_t += std::max<int64_t>(1, ls.promo_cnt_val) * w;
      suf_table[k] = QtySuffixEntry{.qty_limit = ls.qty_limit,
                                    .suf_no_promo = acc_np,
                                    .suf_promo = acc_p,
                                    .suf_total = acc_t};
    }
    const int64_t cur_wk = live_sales[i].week_seq;
    live_wk_min = std::min(live_wk_min, cur_wk);
    live_wk_max = std::max(live_wk_max, cur_wk);
    auto iwk = pack_pair(live_sales[i].item_sk, cur_wk);
    if (!iwk) {
      return std::optional<Relation>{};
    }
    bool emp = false;
    ItemWeekRange* sl = iw_map.TryEmplace(*iwk, &emp);
    *sl = ItemWeekRange{.begin = static_cast<uint32_t>(i),
                        .end = static_cast<uint32_t>(j),
                        .max_qty_limit = live_sales[j - 1].qty_limit};
    i = j;
  }
  // Compact L2/L3-resident (week, item) membership bitset to filter ~96% of
  // inventory rows before probing the large iw_map hash table.
  std::vector<uint64_t> iw_bitset;
  uint64_t iw_item_span = 0;
  uint64_t iw_wk_span = 0;
  if (live_item_min <= live_item_max && live_wk_min <= live_wk_max) {
    const uint64_t ispan = static_cast<uint64_t>(live_item_max) -
                           static_cast<uint64_t>(live_item_min) + 1ULL;
    const uint64_t wspan = static_cast<uint64_t>(live_wk_max) -
                           static_cast<uint64_t>(live_wk_min) + 1ULL;
    if (ispan > 0 && wspan > 0 && wspan <= 33'554'432ULL / ispan) {
      iw_item_span = ispan;
      iw_wk_span = wspan;
      const uint64_t total_bits = ispan * wspan;
      iw_bitset.assign(static_cast<size_t>((total_bits + 63ULL) >> 6U), 0ULL);
      for (const LiveSale& ls : live_sales) {
        const uint64_t bit = ((static_cast<uint64_t>(ls.week_seq) -
                               static_cast<uint64_t>(live_wk_min)) *
                              iw_item_span) +
                             (static_cast<uint64_t>(ls.item_sk) -
                              static_cast<uint64_t>(live_item_min));
        iw_bitset[static_cast<size_t>(bit >> 6U)] |= uint64_t{1} << (bit & 63U);
      }
    }
  }

  // Step 4: Parallel scan of inventory with d2 zone-map pruning and
  // O(log m) threshold suffix-sum probe (ThresholdFanout_sound).
  // Prefer direct streaming over clean backing TLCS so SF=30+ inventory tables
  // (400M+ rows, >12 GiB uncompressed) never blow the ColumnarCache or bail out
  // to the generic join path.
  std::vector<slot_t> inv_cols{inv_date_slot, inv_item_slot, inv_wh_slot,
                               inv_qoh_slot};
  std::ranges::sort(inv_cols);
  inv_cols.erase(std::ranges::unique(inv_cols).begin(), inv_cols.end());
  auto inv_tlcs = ResolveCleanBackingTlcs(*tables[*inv_idx], context);
  std::shared_ptr<const LSTableStore> inv_store;
  if (!inv_tlcs) {
    inv_store =
        GetOrBuildLSTableStore(context.txn_, *tables[*inv_idx], true, &inv_cols,
                               /*allow_block_lazy=*/false);
    if (!inv_store) {
      return std::optional<Relation>{};
    }
    for (slot_t c : inv_cols) {
      if (!inv_store->HasColumn(c)) {
        return std::optional<Relation>{};
      }
    }
  }

  struct GroupCounts {
    int64_t no_promo{0};
    int64_t promo{0};
    int64_t total{0};
  };
  struct TriKey {
    int64_t item_sk{0};
    int64_t wh_sk{0};
    int64_t week_seq{0};
    bool operator==(const TriKey&) const = default;
  };
  struct TriKeyHash {
    size_t operator()(const TriKey& k) const noexcept {
      uint64_t h = static_cast<uint64_t>(k.item_sk) * 0x9e3779b97f4a7c15ULL;
      h ^= static_cast<uint64_t>(k.wh_sk) * 0xbf58476d1ce4e5b9ULL;
      h ^= static_cast<uint64_t>(k.week_seq) * 0x94d049bb133111ebULL;
      return static_cast<size_t>(h ^ (h >> 33));
    }
  };

  const size_t inv_blocks = inv_tlcs
                                ? static_cast<size_t>(inv_tlcs->BlockCount())
                                : inv_store->blocks.size();
  const size_t inv_workers =
      std::max<size_t>(1, ParallelWorkerCount(inv_blocks));
  struct WorkerTriGroups {
    FlatIntKeyMap<GroupCounts> packed;
    std::unordered_map<TriKey, GroupCounts, TriKeyHash> overflow;
  };
  std::vector<WorkerTriGroups> worker_groups(inv_workers);
  std::vector<QueryMemoryCharge> worker_charges(inv_workers);
  std::atomic<bool> budget_exceeded{false};
  constexpr size_t kTriGroupEntryBytes =
      sizeof(TriKey) + sizeof(GroupCounts) + 64;
  auto pack_tri = [](int64_t isk, int64_t wsk,
                     int64_t wk) noexcept -> std::optional<int64_t> {
    if (isk < 0 || isk >= (int64_t{1} << 24) || wsk < 0 ||
        wsk >= (int64_t{1} << 16) || wk < 0 || wk >= (int64_t{1} << 20)) {
      return std::nullopt;
    }
    return (isk << 36) | (wsk << 20) | wk;
  };

  std::vector<uint8_t> live_item_bits;
  const uint64_t live_item_diff = static_cast<uint64_t>(live_item_max) -
                                  static_cast<uint64_t>(live_item_min);
  if (iw_bitset.empty() && live_item_min <= live_item_max &&
      live_item_diff < 2000000ULL) {
    live_item_bits.assign(static_cast<size_t>(live_item_diff) + 1, 0);
    live_items.ForEach([&](int64_t k, uint8_t) {
      live_item_bits[static_cast<size_t>(
          static_cast<uint64_t>(k) - static_cast<uint64_t>(live_item_min))] = 1;
    });
  }
  auto is_live_item = [&](int64_t isk) noexcept -> bool {
    if (isk < live_item_min || isk > live_item_max) {
      return false;
    }
    if (!live_item_bits.empty()) {
      return live_item_bits[static_cast<size_t>(
                 static_cast<uint64_t>(isk) -
                 static_cast<uint64_t>(live_item_min))] != 0;
    }
    return live_items.Find(isk) != nullptr;
  };

  auto probe_inv_row = [&](int64_t wk, int64_t isk, int64_t wsk, int64_t qoh,
                           WorkerTriGroups& local_map,
                           QueryMemoryCharge& local_charge) {
    if (!iw_bitset.empty()) {
      const uint64_t ioff =
          static_cast<uint64_t>(isk) - static_cast<uint64_t>(live_item_min);
      const uint64_t woff =
          static_cast<uint64_t>(wk) - static_cast<uint64_t>(live_wk_min);
      if (ioff >= iw_item_span || woff >= iw_wk_span) {
        return;
      }
      const uint64_t bit = (woff * iw_item_span) + ioff;
      if (((iw_bitset[static_cast<size_t>(bit >> 6U)] >> (bit & 63U)) &
           uint64_t{1}) == 0) {
        return;
      }
    } else if (!is_live_item(isk)) {
      return;
    }
    auto iwk = pack_pair(isk, wk);
    if (!iwk) {
      return;
    }
    const ItemWeekRange* rng = iw_map.Find(*iwk);
    if (rng == nullptr || qoh >= rng->max_qty_limit) {
      return;
    }
    if (wh_map.Find(wsk) == nullptr) {
      return;
    }
    uint32_t lo = rng->begin;
    uint32_t hi = rng->end;
    while (lo < hi) {
      const uint32_t mid = lo + ((hi - lo) >> 1U);
      if (suf_table[mid].qty_limit <= qoh) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    if (lo < rng->end) {
      const QtySuffixEntry& se = suf_table[lo];
      if (auto pk = pack_tri(isk, wsk, wk); pk.has_value()) {
        bool inserted = false;
        GroupCounts* gc =
            local_map.packed.TryEmplaceCharged(*pk, local_charge, &inserted);
        if (gc == nullptr) {
          budget_exceeded.store(true, std::memory_order_relaxed);
          return;
        }
        if (inserted) {
          *gc = GroupCounts{};
        }
        gc->no_promo += se.suf_no_promo;
        gc->promo += se.suf_promo;
        gc->total += se.suf_total;
      } else {
        const TriKey key{.item_sk = isk, .wh_sk = wsk, .week_seq = wk};
        auto it = local_map.overflow.find(key);
        if (it == local_map.overflow.end()) {
          if (!local_charge.TryAdd(kTriGroupEntryBytes)) {
            budget_exceeded.store(true, std::memory_order_relaxed);
            return;
          }
          it = local_map.overflow.emplace(key, GroupCounts{}).first;
        }
        GroupCounts& gc = it->second;
        gc.no_promo += se.suf_no_promo;
        gc.promo += se.suf_promo;
        gc.total += se.suf_total;
      }
    }
  };

  std::atomic<bool> inv_decode_failed{false};
  std::atomic<bool> inv_timed_out{false};
  if (inv_tlcs) {
    const auto find_col_pos = [&](slot_t s) -> size_t {
      return static_cast<size_t>(
          std::distance(inv_cols.begin(), std::ranges::find(inv_cols, s)));
    };
    const size_t pos_dt = find_col_pos(inv_date_slot);
    const size_t pos_it = find_col_pos(inv_item_slot);
    const size_t pos_wh = find_col_pos(inv_wh_slot);
    const size_t pos_qh = find_col_pos(inv_qoh_slot);
    const Schema& inv_schema = schemas[*inv_idx];
    auto scan_inv_tlcs = [&](size_t w) {
      auto& local_map = worker_groups[w];
      auto& local_charge = worker_charges[w];
      TlcsFile::DecodedBlock decoded;
      std::vector<uint8_t> io_scratch;
      for (size_t b = w; b < inv_blocks; b += inv_workers) {
        if (inv_decode_failed.load(std::memory_order_relaxed) ||
            budget_exceeded.load(std::memory_order_relaxed) ||
            inv_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if ((b & 7U) == 0U &&
            Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          inv_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        const auto bi = static_cast<uint32_t>(b);
        int64_t dt_min = 0;
        int64_t dt_max = 0;
        if (inv_tlcs->BlockIntBounds(bi, inv_date_slot, &dt_min, &dt_max)) {
          if (dt_max < d2_min_sk || dt_min > d2_max_sk) {
            continue;
          }
          if (dt_min == dt_max && lookup_d2(dt_min) == kMissingInt) {
            continue;
          }
        }
        int64_t it_min = 0;
        int64_t it_max = 0;
        if (inv_tlcs->BlockIntBounds(bi, inv_item_slot, &it_min, &it_max)) {
          if (it_max < live_item_min || it_min > live_item_max) {
            continue;
          }
        }
        if (inv_tlcs->DecodeBlockColumns(bi, inv_cols, inv_schema, &decoded,
                                         /*materialize_dict_ints=*/true,
                                         &io_scratch) != Status::kSuccess) {
          inv_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const uint32_t nr = decoded.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_dt = decoded.Column(pos_dt);
        const auto& c_it = decoded.Column(pos_it);
        const auto& c_wh = decoded.Column(pos_wh);
        const auto& c_qh = decoded.Column(pos_qh);
        if (c_dt.int_cells.size() < nr || c_it.int_cells.size() < nr ||
            c_wh.int_cells.size() < nr || c_qh.int_cells.size() < nr) {
          inv_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const bool const_dt =
            c_dt.has_min_max && !c_dt.has_null && c_dt.min_int == c_dt.max_int;
        const int64_t const_wk =
            const_dt ? lookup_d2(c_dt.min_int) : kMissingInt;
        if (const_dt && const_wk == kMissingInt) {
          continue;
        }
        const int64_t* dt_p = c_dt.int_cells.data();
        const int64_t* it_p = c_it.int_cells.data();
        const int64_t* wh_p = c_wh.int_cells.data();
        const int64_t* qh_p = c_qh.int_cells.data();
        for (uint32_t r = 0; r < nr; ++r) {
          if ((!const_dt && c_dt.IsNull(r)) || c_it.IsNull(r) ||
              c_wh.IsNull(r) || c_qh.IsNull(r)) {
            continue;
          }
          const int64_t wk = const_dt ? const_wk : lookup_d2(dt_p[r]);
          if (wk == kMissingInt) {
            continue;
          }
          probe_inv_row(wk, it_p[r], wh_p[r], qh_p[r], local_map, local_charge);
          if (budget_exceeded.load(std::memory_order_relaxed)) {
            return;
          }
        }
      }
    };
    if (RunParallelTasks(inv_workers, scan_inv_tlcs) != Status::kSuccess ||
        inv_decode_failed.load(std::memory_order_relaxed) ||
        budget_exceeded.load(std::memory_order_relaxed)) {
      return std::optional<Relation>{};
    }
    if (inv_timed_out.load(std::memory_order_relaxed)) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
  } else {
    auto scan_inv = [&](size_t w) {
      auto& local_map = worker_groups[w];
      auto& local_charge = worker_charges[w];
      for (size_t b = w; b < inv_blocks; b += inv_workers) {
        if (budget_exceeded.load(std::memory_order_relaxed) ||
            inv_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if ((b & 7U) == 0U &&
            Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          inv_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        const LSTablePageBlock& blk = inv_store->blocks[b];
        const uint32_t nr = blk.row_count;
        if (nr == 0) {
          continue;
        }
        const LSTableColumnBlock& c_dt = blk.columns[inv_date_slot];
        if (c_dt.has_min_max &&
            (c_dt.max_int < d2_min_sk || c_dt.min_int > d2_max_sk)) {
          continue;
        }
        const bool const_dt =
            c_dt.has_min_max && !c_dt.has_null && c_dt.min_int == c_dt.max_int;
        const int64_t const_wk =
            const_dt ? lookup_d2(c_dt.min_int) : kMissingInt;
        if (const_dt && const_wk == kMissingInt) {
          continue;
        }
        const LSTableColumnBlock& c_it = blk.columns[inv_item_slot];
        if (c_it.has_min_max &&
            (c_it.max_int < live_item_min || c_it.min_int > live_item_max)) {
          continue;
        }
        const LSTableColumnBlock& c_wh = blk.columns[inv_wh_slot];
        const LSTableColumnBlock& c_qh = blk.columns[inv_qoh_slot];
        for (uint32_t r = 0; r < nr; ++r) {
          if ((!const_dt && c_dt.has_null && c_dt.IsNull(r)) ||
              (c_it.has_null && c_it.IsNull(r)) ||
              (c_wh.has_null && c_wh.IsNull(r)) ||
              (c_qh.has_null && c_qh.IsNull(r))) {
            continue;
          }
          const int64_t wk = const_dt ? const_wk : lookup_d2(c_dt.IntAt(r));
          if (wk == kMissingInt) {
            continue;
          }
          probe_inv_row(wk, c_it.IntAt(r), c_wh.IntAt(r), c_qh.IntAt(r),
                        local_map, local_charge);
          if (budget_exceeded.load(std::memory_order_relaxed)) {
            return;
          }
        }
      }
    };
    if (RunParallelTasks(inv_workers, scan_inv) != Status::kSuccess ||
        budget_exceeded.load(std::memory_order_relaxed)) {
      return std::optional<Relation>{};
    }
    if (inv_timed_out.load(std::memory_order_relaxed)) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
  }

  // Step 5: Merge across workers and finalize by (i_item_desc,
  // w_warehouse_name, d1_week_seq) to handle any duplicate item descriptions or
  // warehouse names.
  // Merge packed worker maps into worker 0 via parallel tree reduction so
  // item/warehouse lookups and OutGroupKey hashing happen once per distinct
  // (item_sk, wh_sk, week_seq).
  std::atomic<bool> merge_ok{true};
  for (size_t stride = 1; stride < worker_groups.size(); stride <<= 1U) {
    const size_t pairs =
        (worker_groups.size() + (stride << 1U) - 1) / (stride << 1U);
    auto merge_pair = [&](size_t p) {
      const size_t dst_w = p * (stride << 1U);
      const size_t src_w = dst_w + stride;
      if (src_w >= worker_groups.size() ||
          !merge_ok.load(std::memory_order_relaxed)) {
        return;
      }
      worker_groups[src_w].packed.ForEach(
          [&](int64_t pk, const GroupCounts& gc) {
            if (!merge_ok.load(std::memory_order_relaxed)) {
              return;
            }
            bool inserted = false;
            GroupCounts* dst = worker_groups[dst_w].packed.TryEmplaceCharged(
                pk, worker_charges[dst_w], &inserted);
            if (dst == nullptr) {
              merge_ok.store(false, std::memory_order_relaxed);
              return;
            }
            if (inserted) {
              *dst = gc;
            } else {
              dst->no_promo += gc.no_promo;
              dst->promo += gc.promo;
              dst->total += gc.total;
            }
          });
      const size_t freed_bytes = worker_groups[src_w].packed.AllocatedBytes();
      worker_groups[src_w].packed = FlatIntKeyMap<GroupCounts>{};
      worker_charges[src_w].Release(freed_bytes);
    };
    if (pairs > 1) {
      if (RunParallelTasks(pairs, merge_pair) != Status::kSuccess) {
        return std::optional<Relation>{};
      }
    } else {
      merge_pair(0);
    }
    if (!merge_ok.load(std::memory_order_relaxed)) {
      return std::optional<Relation>{};
    }
  }

  // Deduplicate item descriptions and warehouse names to dense integer IDs
  // upfront (O(|item| + |warehouse|)) so final grouping stays on packed integer
  // keys instead of copying & hashing millions of OutGroupKey Value strings.
  auto dedup_names = [](const std::vector<Row>& src, slot_t col,
                        std::vector<uint32_t>* row_to_id,
                        std::vector<size_t>* id_to_row) {
    row_to_id->assign(src.size(), 0);
    id_to_row->reserve(src.size());
    std::unordered_map<Value, uint32_t> id_map;
    id_map.reserve(src.size());
    for (size_t i = 0; i < src.size(); ++i) {
      auto [it, ins] =
          id_map.emplace(src[i][col], static_cast<uint32_t>(id_to_row->size()));
      if (ins) id_to_row->push_back(i);
      (*row_to_id)[i] = it->second;
    }
  };
  std::vector<uint32_t> item_row_to_desc;
  std::vector<size_t> desc_to_item_row;
  dedup_names(item_rel.rows, *i_ds_o, &item_row_to_desc, &desc_to_item_row);
  std::vector<uint32_t> wh_row_to_name;
  std::vector<size_t> name_to_wh_row;
  dedup_names(wh_rel.rows, *w_nm_o, &wh_row_to_name, &name_to_wh_row);

  bool any_overflow = false;
  for (const auto& wm : worker_groups) {
    if (!wm.overflow.empty()) {
      any_overflow = true;
      break;
    }
  }
  const bool can_pack_final = !any_overflow &&
                              desc_to_item_row.size() < (size_t{1} << 24) &&
                              name_to_wh_row.size() < (size_t{1} << 16);

  // Check if ORDER BY + LIMIT allows a Top-K threshold pre-filter on total_cnt
  // DESC (col 5 DESC) so we only materialize ~LIMIT rows instead of millions.
  bool topk_total_desc = false;
  size_t topk_limit = 0;
  if (can_pack_final && !statement.OrderBy().empty() && statement.HasLimit() &&
      statement.Limit() > 0 && statement.Limit() <= 4096) {
    const auto& term0 = statement.OrderBy()[0];
    if (term0.expression && term0.expression->Type() == TypeTag::kColumnValue &&
        !term0.ascending &&
        AsciiToLower(term0.expression->AsColumnValue().GetColumnName().name) ==
            AsciiToLower(out_cols[5].Name().name)) {
      topk_total_desc = true;
      topk_limit = statement.Limit();
    }
  }

  std::vector<Row> rows;
  if (can_pack_final && !worker_groups.empty()) {
    FlatIntKeyMap<GroupCounts> final_packed;
    QueryMemoryCharge final_packed_charge;
    bool final_ok = true;
    worker_groups[0].packed.ForEach([&](int64_t pk, const GroupCounts& gc) {
      if (!final_ok) {
        return;
      }
      const int64_t isk = pk >> 36;
      const int64_t wsk = (pk >> 20) & 0xFFFF;
      const int64_t wk = pk & 0xFFFFF;
      const size_t* ir = item_map.Find(isk);
      const size_t* wr = wh_map.Find(wsk);
      if (ir == nullptr || wr == nullptr) {
        return;
      }
      const int64_t fpk = (static_cast<int64_t>(item_row_to_desc[*ir]) << 36) |
                          (static_cast<int64_t>(wh_row_to_name[*wr]) << 20) |
                          wk;
      bool inserted = false;
      GroupCounts* dst =
          final_packed.TryEmplaceCharged(fpk, final_packed_charge, &inserted);
      if (dst == nullptr) {
        final_ok = false;
        return;
      }
      if (inserted) {
        *dst = gc;
      } else {
        dst->no_promo += gc.no_promo;
        dst->promo += gc.promo;
        dst->total += gc.total;
      }
    });
    if (!final_ok) {
      return std::optional<Relation>{};
    }
    worker_groups.clear();
    worker_charges.clear();

    int64_t total_threshold = std::numeric_limits<int64_t>::min();
    if (topk_total_desc && final_packed.Size() > topk_limit) {
      std::vector<int64_t> min_heap;
      min_heap.reserve(topk_limit + 1);
      final_packed.ForEach([&](int64_t, const GroupCounts& gc) {
        if (min_heap.size() < topk_limit) {
          min_heap.push_back(gc.total);
          if (min_heap.size() == topk_limit) {
            std::make_heap(min_heap.begin(), min_heap.end(),
                           std::greater<int64_t>{});
          }
        } else if (gc.total > min_heap.front()) {
          std::pop_heap(min_heap.begin(), min_heap.end(),
                        std::greater<int64_t>{});
          min_heap.back() = gc.total;
          std::push_heap(min_heap.begin(), min_heap.end(),
                         std::greater<int64_t>{});
        }
      });
      if (min_heap.size() == topk_limit) {
        total_threshold = min_heap.front();
      }
    }
    rows.reserve(topk_total_desc
                     ? std::min<size_t>(final_packed.Size(), topk_limit * 4)
                     : final_packed.Size());
    final_packed.ForEach([&](int64_t fpk, const GroupCounts& gc) {
      if (gc.total < total_threshold) {
        return;
      }
      const auto did = static_cast<size_t>(fpk >> 36);
      const auto wid = static_cast<size_t>((fpk >> 20) & 0xFFFF);
      const int64_t wk = fpk & 0xFFFFF;
      rows.emplace_back(std::vector<Value>{
          item_rel.rows[desc_to_item_row[did]][*i_ds_o],
          wh_rel.rows[name_to_wh_row[wid]][*w_nm_o], Value(wk),
          Value(gc.no_promo), Value(gc.promo), Value(gc.total)});
    });
  } else {
    struct OutGroupKey {
      Value item_desc;
      Value wh_name;
      int64_t week_seq{0};
      bool operator==(const OutGroupKey& o) const {
        return week_seq == o.week_seq && item_desc == o.item_desc &&
               wh_name == o.wh_name;
      }
    };
    struct OutGroupKeyHash {
      size_t operator()(const OutGroupKey& k) const noexcept {
        size_t h = std::hash<Value>{}(k.item_desc);
        h ^= std::hash<Value>{}(k.wh_name) + 0x9e3779b9 + (h << 6) + (h >> 2);
        h ^=
            std::hash<int64_t>{}(k.week_seq) + 0x9e3779b9 + (h << 6) + (h >> 2);
        return h;
      }
    };
    std::unordered_map<OutGroupKey, GroupCounts, OutGroupKeyHash> final_groups;
    QueryMemoryCharge final_groups_charge;
    size_t final_charge_slack = 0;
    constexpr size_t kFinalChargeBatchBytes = 2ULL << 20;
    auto emit_tri = [&](int64_t item_sk, int64_t wh_sk, int64_t week_seq,
                        const GroupCounts& gc) -> bool {
      const size_t* ir = item_map.Find(item_sk);
      const size_t* wr = wh_map.Find(wh_sk);
      if (ir == nullptr || wr == nullptr) {
        return true;
      }
      OutGroupKey ok{.item_desc = item_rel.rows[*ir][*i_ds_o],
                     .wh_name = wh_rel.rows[*wr][*w_nm_o],
                     .week_seq = week_seq};
      auto it = final_groups.find(ok);
      if (it == final_groups.end()) {
        const size_t entry_bytes = EstimateValueBytes(ok.item_desc) +
                                   EstimateValueBytes(ok.wh_name) +
                                   sizeof(int64_t) + sizeof(GroupCounts) + 64;
        if (entry_bytes > final_charge_slack) {
          const size_t batch = std::max(entry_bytes, kFinalChargeBatchBytes);
          if (final_groups_charge.TryAdd(batch)) {
            final_charge_slack += batch;
          } else if (final_groups_charge.TryAdd(entry_bytes)) {
            final_charge_slack += entry_bytes;
          } else {
            return false;
          }
        }
        final_charge_slack -= entry_bytes;
        it = final_groups.emplace(std::move(ok), GroupCounts{}).first;
      }
      GroupCounts& dst = it->second;
      dst.no_promo += gc.no_promo;
      dst.promo += gc.promo;
      dst.total += gc.total;
      return true;
    };
    bool final_ok = true;
    if (!worker_groups.empty()) {
      worker_groups[0].packed.ForEach([&](int64_t pk, const GroupCounts& gc) {
        if (!final_ok) {
          return;
        }
        const int64_t isk = pk >> 36;
        const int64_t wsk = (pk >> 20) & 0xFFFF;
        const int64_t wk = pk & 0xFFFFF;
        if (!emit_tri(isk, wsk, wk, gc)) {
          final_ok = false;
        }
      });
    }
    for (const auto& wm : worker_groups) {
      if (!final_ok) {
        break;
      }
      for (const auto& [tk, gc] : wm.overflow) {
        if (!emit_tri(tk.item_sk, tk.wh_sk, tk.week_seq, gc)) {
          final_ok = false;
          break;
        }
      }
    }
    if (!final_ok) {
      return std::optional<Relation>{};
    }
    worker_groups.clear();
    worker_charges.clear();

    rows.reserve(final_groups.size());
    for (const auto& [k, gc] : final_groups) {
      rows.emplace_back(std::vector<Value>{
          k.item_desc, k.wh_name, Value(k.week_seq), Value(gc.no_promo),
          Value(gc.promo), Value(gc.total)});
    }
  }

  // Apply ORDER BY (must reference output columns 0..5) + LIMIT.
  if (!statement.OrderBy().empty()) {
    struct OrdCol {
      size_t col{0};
      bool asc{true};
      bool nulls_first{true};
    };
    std::vector<OrdCol> ords;
    ords.reserve(statement.OrderBy().size());
    for (const auto& term : statement.OrderBy()) {
      if (!term.expression ||
          term.expression->Type() != TypeTag::kColumnValue) {
        return std::optional<Relation>{};
      }
      const std::string nm =
          AsciiToLower(term.expression->AsColumnValue().GetColumnName().name);
      std::optional<size_t> found_c;
      for (size_t c = 0; c < 6; ++c) {
        if (AsciiToLower(out_cols[c].Name().name) == nm) {
          found_c = c;
          break;
        }
      }
      if (!found_c) {
        return std::optional<Relation>{};
      }
      ords.push_back(
          OrdCol{.col = *found_c,
                 .asc = term.ascending,
                 .nulls_first = term.nulls_first.value_or(term.ascending)});
    }
    auto row_less = [&](const Row& a, const Row& b) -> bool {
      for (const OrdCol& o : ords) {
        const Value& va = a[o.col];
        const Value& vb = b[o.col];
        if (va.IsNull() != vb.IsNull())
          return va.IsNull() ? o.nulls_first : !o.nulls_first;
        if (va == vb) continue;
        if (va.type == ValueType::kVarChar && vb.type == ValueType::kVarChar) {
          return o.asc ? (va.value.varchar_value < vb.value.varchar_value)
                       : (va.value.varchar_value > vb.value.varchar_value);
        }
        return o.asc ? (va.value.int_value < vb.value.int_value)
                     : (va.value.int_value > vb.value.int_value);
      }
      return false;
    };
    if (statement.HasLimit() && statement.Limit() < rows.size()) {
      std::partial_sort(
          rows.begin(),
          rows.begin() + static_cast<std::ptrdiff_t>(statement.Limit()),
          rows.end(), row_less);
      rows.resize(statement.Limit());
    } else {
      std::ranges::sort(rows, row_less);
    }
  } else if (statement.HasLimit() && statement.Limit() < rows.size()) {
    rows.resize(statement.Limit());
  }

  Relation out(context.execution_runtime());
  out.schema = Schema("", std::move(out_cols));
  out.rows.reserve(rows.size());
  for (Row& r : rows) {
    out.AddRow(std::move(r));
  }
  RETURN_IF_FAIL(out.GetStatus());
  return std::optional<Relation>(std::move(out));
}

}  // namespace tinylamb::relational_detail
