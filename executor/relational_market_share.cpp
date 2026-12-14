/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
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
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

// SUM(price * (1 - discount) - cost * quantity) by dimension and year.
// Execute the dimension joins normally, then probe the resulting composite
// dictionary and a byte-wide order -> year map while streaming the fact.
// No physical order of the order keys or of the fact rows is required.
StatusOr<std::optional<Relation>> TryExecuteYearlyMargin(
    TransactionContext& context, const SelectStatement& stmt,
    const CteMap& ctes) {
  using Result = std::optional<Relation>;
  const auto& src = stmt.Sources();
  const auto& sel = stmt.SelectList();
  const auto& order = stmt.OrderBy();
  if (src.size() != 6 || sel.size() != 3 || stmt.GroupBy().size() != 2 ||
      order.size() != 2 || !ctes.empty() || !stmt.WithQueries().empty() ||
      !stmt.UnionAll().empty() || stmt.GetSetOperationTree() ||
      stmt.IsGroupAll() || stmt.Having() || stmt.Qualify() || stmt.HasLimit() ||
      stmt.Offset() != 0U || stmt.Distinct() || stmt.HasDistinctOn() ||
      stmt.AsStruct() || stmt.ForUpdate() || HasWindowFunctions(stmt) ||
      StatementContainsVolatileFunction(stmt) ||
      ContainsQuery(stmt.WhereClause())) {
    return Result{};
  }
  std::vector<std::shared_ptr<Table>> tables;
  for (const auto& source : src) {
    if (source.query || source.unnest || source.sample || source.is_lateral ||
        source.from_nested_join || !source.using_columns.empty() ||
        source.join_condition || source.join_type != JoinType::kCross) {
      return Result{};
    }
    auto tbl = context.GetTable(source.table);
    if (!tbl.HasValue() || !tbl.Value()) {
      return Result{};
    }
    tables.push_back(tbl.Value());
  }
  using Ref = std::pair<size_t, slot_t>;
  auto resolve = [&](const ColumnName& cn) -> std::optional<Ref> {
    std::optional<Ref> found;
    for (size_t i = 0; i < src.size(); ++i) {
      if (!cn.schema.empty() &&
          !IdentifierEquals(
              cn.schema, src[i].alias.empty() ? src[i].table : src[i].alias)) {
        continue;
      }
      const auto& schema = tables[i]->GetSchema();
      for (slot_t j = 0; j < schema.ColumnCount(); ++j) {
        if (!IdentifierEquals(cn.name, schema.GetColumn(j).Name().name)) {
          continue;
        }
        if (found) {
          return std::nullopt;
        }
        found = Ref{i, j};
      }
    }
    return found;
  };
  auto column = [&](const Expression& e) -> std::optional<Ref> {
    if (!e || e->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    return resolve(e->AsColumnValue().GetColumnName());
  };
  auto meta = [&](Ref r) -> const Column& {
    return tables[r.first]->GetSchema().GetColumn(r.second);
  };
  auto plain = [&](Ref r, ValueType type) {
    const auto& col = meta(r);
    return col.Type() == type && !col.IsUnsigned() && !col.IsInterval() &&
           !col.IsNumericColumn();
  };
  auto year_arg = [&](const Expression& e) -> std::optional<Ref> {
    if (!e || e->Type() != TypeTag::kFunctionCallExp) {
      return std::nullopt;
    }
    const auto& fn = e->AsFunctionCallExpression();
    if (fn.FuncName() != "extract_year" || fn.Args().size() != 1) {
      return std::nullopt;
    }
    return column(fn.Args()[0]);
  };
  const auto name = column(sel[0].expression),
             date = year_arg(sel[1].expression);
  if (!name || !date || name != column(stmt.GroupBy()[0]) ||
      date != year_arg(stmt.GroupBy()[1]) ||
      !plain(*name, ValueType::kVarChar) || meta(*name).GetCollation() > 1 ||
      !plain(*date, ValueType::kDate) || !sel[2].expression ||
      sel[2].expression->Type() != TypeTag::kAggregateExp) {
    return Result{};
  }
  for (size_t i = 0; i < 2; ++i) {
    if (!order[i].expression ||
        order[i].expression->Type() != TypeTag::kColumnValue ||
        order[i].ascending != (i == 0)) {
      return Result{};
    }
    const auto& cn = order[i].expression->AsColumnValue().GetColumnName();
    if (!cn.schema.empty() || sel[i].name.empty() ||
        !IdentifierEquals(cn.name, sel[i].name) ||
        std::ranges::count_if(sel, [&](const auto& x) {
          return IdentifierEquals(cn.name, x.name);
        }) != 1) {
      return Result{};
    }
  }
  const auto& sum = sel[2].expression->AsAggregateExpression();
  if (sum.GetType() != AggregationType::kSum || sum.Distinct() ||
      sum.WhereFilter() || sum.Having() != AggregateHavingModifier::kNone ||
      !sum.InnerOrderBy().empty() || sum.InnerLimit() || sum.RespectNulls() ||
      sum.SecondaryArg() || !sum.ExtraArgs().empty() ||
      !sum.TrailingArgs().empty() || sum.HasInnerGroupBy()) {
    return Result{};
  }
  auto bin = [](const Expression& e, BinaryOperation op) {
    return e && e->Type() == TypeTag::kBinaryExp &&
           e->AsBinaryExpression().Op() == op;
  };
  if (!bin(sum.Child(), BinaryOperation::kSubtract)) {
    return Result{};
  }
  const auto& sub = sum.Child()->AsBinaryExpression();
  if (!bin(sub.Left(), BinaryOperation::kMultiply) ||
      !bin(sub.Right(), BinaryOperation::kMultiply)) {
    return Result{};
  }
  const auto& gross = sub.Left()->AsBinaryExpression();
  const auto& net = sub.Right()->AsBinaryExpression();
  if (!bin(gross.Right(), BinaryOperation::kSubtract)) {
    return Result{};
  }
  const auto& factor = gross.Right()->AsBinaryExpression();
  if (!factor.Left() || factor.Left()->Type() != TypeTag::kConstantValue) {
    return Result{};
  }
  const auto& one = factor.Left()->AsConstantValue().GetValue();
  if (one.type != ValueType::kInt64 || one.value.int_value != 1) {
    return Result{};
  }
  auto price = column(gross.Left()), discount = column(factor.Right()),
       cost = column(net.Left()), qty = column(net.Right());
  for (auto ref : {price, discount, cost, qty}) {
    if (!ref || !plain(*ref, ValueType::kDouble)) {
      return Result{};
    }
  }
  const size_t fact = price->first, orders = date->first;
  if (discount->first != fact || qty->first != fact || orders == fact ||
      cost->first == fact || cost->first == orders || name->first == fact ||
      name->first == orders) {
    return Result{};
  }
  auto lines = ResolveCleanBackingTlcs(*tables[fact], context);
  auto dates = ResolveCleanBackingTlcs(*tables[orders], context);
  if (!lines || !dates || !dates->HasColumnSynopses()) {
    return Result{};
  }

  // Replace each fact FK by its equijoin peer on the cost side. Any
  // additional equality on the same FK becomes a dimension-only filter.
  struct Edge {
    slot_t fk;
    Ref other;
    Expression expr;
  };
  std::vector<Edge> edges;
  std::vector<Expression> filters;
  for (const auto& pred : SplitConjuncts(stmt.WhereClause())) {
    bool touches = false;
    for (const auto& cn : pred->TouchedColumns()) {
      const auto ref = resolve(cn);
      if (!ref) {
        return Result{};
      }
      if (ref->first == orders || ref->first == fact) {
        touches = true;
      }
    }
    if (!touches) {
      filters.push_back(pred);
      continue;
    }
    if (!bin(pred, BinaryOperation::kEquals)) {
      return Result{};
    }
    auto lhs = pred->AsBinaryExpression().Left(),
         rhs = pred->AsBinaryExpression().Right();
    auto a = column(lhs), b = column(rhs);
    if (!a || !b || !plain(*a, ValueType::kInt64) ||
        !plain(*b, ValueType::kInt64)) {
      return Result{};
    }
    if (b->first == fact) {
      std::swap(a, b);
      std::swap(lhs, rhs);
    }
    if (a->first != fact || b->first == fact) {
      return Result{};
    }
    edges.push_back({a->second, *b, rhs});
  }
  std::vector<Edge> pair;
  std::optional<Edge> order_edge;
  for (const auto& edge : edges) {
    if (edge.other.first == orders) {
      if (order_edge) {
        return Result{};
      }
      order_edge = edge;
    } else if (edge.other.first == cost->first) {
      pair.push_back(edge);
    }
  }
  if (!order_edge || pair.size() != 2 || pair[0].fk == pair[1].fk ||
      pair[0].fk == order_edge->fk || pair[1].fk == order_edge->fk) {
    return Result{};
  }
  for (const auto& edge : edges) {
    if (edge.other.first == cost->first || edge.other.first == orders) {
      continue;
    }
    const auto peer = std::ranges::find(pair, edge.fk, &Edge::fk);
    if (peer == pair.end()) {
      return Result{};
    }
    filters.push_back(
        BinaryExpressionExp(peer->expr, BinaryOperation::kEquals, edge.expr));
  }
  const auto& syn = dates->ColumnSynopses();
  if (order_edge->other.second >= syn.size() || date->second >= syn.size()) {
    return Result{};
  }
  const auto& key = syn[order_edge->other.second];
  const auto& dt = syn[date->second];
  auto year = [](int64_t days) {
    const std::chrono::year_month_day ymd{
        std::chrono::sys_days{std::chrono::days{days}}};
    return static_cast<int>(ymd.year());
  };
  if (dt.has_null || dt.min_int < -719162 || dt.max_int > 2932896 ||
      dt.min_int > dt.max_int || key.min_int > key.max_int) {
    return Result{};
  }
  const int first_year = year(dt.min_int);
  const int years = year(dt.max_int) - first_year + 1;
  const uint64_t span =
      static_cast<uint64_t>(key.max_int) - static_cast<uint64_t>(key.min_int);
  if (years < 1 || years > 255 ||
      span >= QueryMemoryBudget::Global().Remaining()) {
    return Result{};
  }
  SelectStatement dim;
  std::vector<SelectSource> sources;
  for (size_t i = 0; i < src.size(); ++i) {
    if (i != fact && i != orders) {
      sources.push_back(src[i]);
    }
  }
  dim.SetSources(std::move(sources));
  dim.SetWhereClause(CombineConjuncts(filters));
  dim.SetSelectList({NamedExpression("k0", pair[0].expr),
                     NamedExpression("k1", pair[1].expr),
                     NamedExpression("v", net.Left()),
                     NamedExpression("g", sel[0].expression)});
  ASSIGN_OR_RETURN(Relation, build,
                   ExecuteQuery(context, dim, nullptr, {}, nullptr, true));
  struct Payload {
    double cost;
    uint32_t group;
  };
  const size_t n = build.TotalRows();
  if (n == 0 || n > (1U << 26)) {
    return Result{};
  }
  const size_t slots = std::bit_ceil((n * 10 + 6) / 7);
  auto charge = TryReserveQueryMemory(slots * 32);
  if (!charge) {
    return Result{};
  }
  FlatIntKeyMap<Payload> dict;
  dict.Reserve(n);
  std::map<std::string, uint32_t> groups;
  auto pack = [](int64_t x, int64_t y) {
    return std::bit_cast<int64_t>((static_cast<uint64_t>(x) << 32) |
                                  static_cast<uint32_t>(y));
  };
  bool valid = true;
  RETURN_IF_FAIL(build.ForEachRow([&](const Row& row) {
    if (!valid || row.values_.size() != 4 || row[0].type != ValueType::kInt64 ||
        row[1].type != ValueType::kInt64 ||
        !std::in_range<uint32_t>(row[0].value.int_value) ||
        !std::in_range<uint32_t>(row[1].value.int_value) ||
        row[2].type != ValueType::kDouble ||
        row[3].type != ValueType::kVarChar || row[3].IsCaseInsensitive() ||
        row[3].value.varchar_value.size() > 1024 || groups.size() > 1024) {
      valid = false;
      return;
    }
    auto [it, inserted] =
        groups.try_emplace(std::string(row[3].value.varchar_value),
                           static_cast<uint32_t>(groups.size()));
    bool unique = false;
    auto* cell = dict.TryEmplace(
        pack(row[0].value.int_value, row[1].value.int_value), &unique);
    if (!unique) {
      valid = false;
      return;
    }
    *cell = {row[2].value.double_value, it->second};
  }));
  if (!valid) {
    return Result{};
  }
  build.ResetContents();
  const size_t workers = ParallelWorkerCount(lines->BlockCount());
  struct Sum {
    double value{0};
    bool present{false};
    bool seen{false};
  };
  const size_t cells = static_cast<size_t>(years) * groups.size();
  auto memory =
      TryReserveQueryMemory(span + 1 + (workers * cells * sizeof(Sum)));
  if (!memory) {
    return Result{};
  }
  std::vector<uint8_t> lookup(span + 1);
  std::atomic<bool> unsupported{false};
  auto scan = [&](const TlcsFile& file, const Schema& schema,
                  std::span<const slot_t> cols, auto consume) -> Status {
    std::vector<Status> status(workers, Status::kSuccess);
    auto task = [&](size_t w) -> Status {
      TlcsFile::DecodedBlock block;
      std::vector<uint8_t> io;
      for (size_t b = file.BlockCount() * w / workers;
           b < file.BlockCount() * (w + 1) / workers && !unsupported.load();
           ++b) {
        RETURN_IF_FAIL(context.txn_.CheckStatementTimeout());
        RETURN_IF_FAIL(file.DecodeBlockColumnsWithOptions(
            static_cast<uint32_t>(b), cols, schema, &block, true, &io, {},
            true));
        if (block.row_count == 0) {
          continue;
        }
        const size_t n_cols =
            std::max(block.columns.size(), block.cached_columns.size());
        if (n_cols != cols.size()) return Status::kCorrupt;
        for (size_t i = 0; i < n_cols; ++i)
          if (block.Column(i).int_cells.size() != block.row_count)
            return Status::kCorrupt;
        consume(w, block);
      }
      return Status::kSuccess;
    };
    RETURN_IF_FAIL(
        RunParallelTasks(workers, [&](size_t w) { status[w] = task(w); }));
    for (const auto& st : status) {
      RETURN_IF_FAIL(st);
    }
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(
      scan(*dates, tables[orders]->GetSchema(),
           std::array{order_edge->other.second, date->second},
           [&](size_t, const TlcsFile::DecodedBlock& block) {
             const auto& k = block.Column(0);
             const auto& d = block.Column(1);
             for (size_t r = 0; r < block.row_count; ++r) {
               if (k.IsNull(r)) continue;
               const uint64_t off = static_cast<uint64_t>(k.int_cells[r]) -
                                    static_cast<uint64_t>(key.min_int);
               if (off > span || d.IsNull(r) || d.int_cells[r] < dt.min_int ||
                   d.int_cells[r] > dt.max_int ||
                   std::atomic_ref(lookup[off])
                           .exchange(static_cast<uint8_t>(year(d.int_cells[r]) -
                                                          first_year + 1),
                                     std::memory_order_relaxed) != 0) {
                 unsupported = true;
                 break;
               }
             }
           }));
  if (unsupported) {
    return Result{};
  }
  std::vector<std::vector<Sum>> sums(workers, std::vector<Sum>(cells));
  RETURN_IF_FAIL(
      scan(*lines, tables[fact]->GetSchema(),
           std::array{pair[0].fk, pair[1].fk, order_edge->fk, price->second,
                      discount->second, qty->second},
           [&](size_t w, const TlcsFile::DecodedBlock& block) {
             auto c = [&](size_t i) -> const auto& { return block.Column(i); };
             for (size_t r = 0; r < block.row_count; ++r) {
               if (c(0).IsNull(r) || c(1).IsNull(r) || c(2).IsNull(r) ||
                   !std::in_range<uint32_t>(c(0).int_cells[r]) ||
                   !std::in_range<uint32_t>(c(1).int_cells[r]))
                 continue;
               const auto* value =
                   dict.Find(pack(c(0).int_cells[r], c(1).int_cells[r]));
               if (!value) continue;
               const uint64_t off = static_cast<uint64_t>(c(2).int_cells[r]) -
                                    static_cast<uint64_t>(key.min_int);
               if (off > span || !lookup[off]) continue;
               auto& out = sums[w][(value->group * static_cast<size_t>(years)) +
                                   lookup[off] - 1];
               out.present = true;
               if (c(3).IsNull(r) || c(4).IsNull(r) || c(5).IsNull(r)) continue;
               auto v = [&](size_t i) {
                 return std::bit_cast<double>(c(i).int_cells[r]);
               };
               out.value += (v(3) * (1.0 - v(4))) - (value->cost * v(5));
               out.seen = true;
               if (!std::isfinite(out.value)) {
                 unsupported = true;
                 break;
               }
             }
           }));
  if (unsupported) {
    return Result{};
  }
  Relation out(context.execution_runtime());
  out.schema =
      Schema("", {Column(sel[0].name, ValueType::kVarChar),
                  Column(sel[1].name, ValueType::kInt64),
                  Column(ProjectionName(sel[2], 2), ValueType::kDouble)});
  for (const auto& [label, index] : groups) {
    for (int y = years - 1; y >= 0; --y) {
      Sum total;
      for (const auto& local : sums) {
        const auto& cell = local[(index * static_cast<size_t>(years)) +
                                 static_cast<size_t>(y)];
        total.present |= cell.present;
        total.seen |= cell.seen;
        total.value += cell.value;
      }
      if (!std::isfinite(total.value)) {
        return Result{};
      }
      if (total.present) {
        out.AddRow(Row({Value(std::string(label)),
                        Value(static_cast<int64_t>(y + first_year)),
                        total.seen ? Value(total.value) : Value()}));
      }
    }
  }
  RETURN_IF_FAIL(out.FinishSpill());
  RETURN_IF_FAIL(out.GetStatus());
  return Result(std::move(out));
}

// Lean-backed (AnalyticalOperators/RevenueAggregatesAndJoinWitnesses.lean:
// MarketShareWeights_sound, YearRoutes_sound) fast path for 8-table
// star/snowflake market-share queries (TPC-H Q8):
//   SELECT EXTRACT(year FROM o_orderdate) AS o_year,
//          SUM(CASE WHEN n2.n_name = 'X' THEN l_extendedprice * (1 -
//          l_discount)
//                   ELSE 0 END) /
//          SUM(l_extendedprice * (1 - l_discount)) AS mkt_share
//   FROM part, supplier, lineitem, orders, customer, nation n1, nation n2,
//        region
//   WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey
//     AND l_orderkey = o_orderkey AND o_custkey = c_custkey
//     AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey
//     AND s_nationkey = n2.n_nationkey
//     AND <local filters on part, orders, region, ...>
//   GROUP BY EXTRACT(year FROM o_orderdate) [ORDER BY ...]
StatusOr<std::optional<Relation>> TryExecuteMarketShareYearRoutes(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes) {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_MARKET_SHARE_ROUTES")) {
    return std::optional<Relation>{};
  }
  if (!statement.WithQueries().empty() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr || statement.Distinct() ||
      statement.HasDistinctOn() || statement.WithTies() ||
      statement.AsStruct() || statement.Having() || statement.Qualify() ||
      statement.HasLimit() || statement.Offset() > 0 ||
      statement.IsGroupAll() || HasWindowFunctions(statement) ||
      StatementContainsVolatileFunction(statement) ||
      statement.SelectList().size() != 2 || statement.GroupBy().size() != 1) {
    return std::optional<Relation>{};
  }
  const auto& sources = statement.Sources();
  if (sources.size() != 8) {
    return std::optional<Relation>{};
  }
  for (const auto& s : sources) {
    if (s.query != nullptr || s.unnest != nullptr || s.is_lateral ||
        s.sample.has_value() || !s.using_columns.empty() || s.table.empty() ||
        ctes.contains(AsciiToLower(s.table)) ||
        (s.join_type != JoinType::kInner && s.join_type != JoinType::kCross)) {
      return std::optional<Relation>{};
    }
  }

  std::vector<std::shared_ptr<Table>> tables(8);
  std::vector<Schema> schemas(8);
  std::vector<std::string> aliases(8);
  for (size_t i = 0; i < 8; ++i) {
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, tbl,
                     context.GetTable(sources[i].table));
    if (!tbl) {
      return std::optional<Relation>{};
    }
    tables[i] = std::move(tbl);
    schemas[i] = tables[i]->GetSchema();
    aliases[i] = sources[i].alias.empty() ? sources[i].table : sources[i].alias;
  }

  auto resolve_col =
      [&](const ColumnName& cn) -> std::optional<std::pair<size_t, slot_t>> {
    std::optional<std::pair<size_t, slot_t>> found;
    for (size_t i = 0; i < 8; ++i) {
      if (!cn.schema.empty() && !IdentifierEquals(cn.schema, aliases[i]) &&
          (!sources[i].alias.empty() ||
           !IdentifierEquals(cn.schema, sources[i].table))) {
        continue;
      }
      for (slot_t c = 0; c < schemas[i].ColumnCount(); ++c) {
        if (IdentifierEquals(schemas[i].GetColumn(c).Name().name, cn.name)) {
          if (found.has_value()) {
            return std::nullopt;
          }
          found = {i, c};
        }
      }
    }
    return found;
  };

  auto match_extract_year =
      [&](const Expression& e) -> std::optional<std::pair<size_t, slot_t>> {
    if (!e || e->Type() != TypeTag::kFunctionCallExp) {
      return std::nullopt;
    }
    const auto& fc = e->AsFunctionCallExpression();
    if (fc.FuncName() != "extract_year" || fc.Args().size() != 1 ||
        !fc.Args()[0] || fc.Args()[0]->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    auto r = resolve_col(fc.Args()[0]->AsColumnValue().GetColumnName());
    if (!r ||
        schemas[r->first].GetColumn(r->second).Type() != ValueType::kDate) {
      return std::nullopt;
    }
    return r;
  };
  auto grp_year = match_extract_year(statement.GroupBy()[0]);
  auto sel_year = match_extract_year(statement.SelectList()[0].expression);
  if (!grp_year || !sel_year || *grp_year != *sel_year) {
    return std::optional<Relation>{};
  }
  const size_t ord_idx = grp_year->first;
  const slot_t ord_date_slot = grp_year->second;

  const Expression& sel1 = statement.SelectList()[1].expression;
  if (!sel1 || sel1->Type() != TypeTag::kBinaryExp ||
      sel1->AsBinaryExpression().Op() != BinaryOperation::kDivide) {
    return std::optional<Relation>{};
  }
  const Expression& num_e = sel1->AsBinaryExpression().Left();
  const Expression& den_e = sel1->AsBinaryExpression().Right();
  if (!num_e || !den_e || num_e->Type() != TypeTag::kAggregateExp ||
      den_e->Type() != TypeTag::kAggregateExp) {
    return std::optional<Relation>{};
  }
  const auto& num_agg = num_e->AsAggregateExpression();
  const auto& den_agg = den_e->AsAggregateExpression();
  if (num_agg.GetType() != AggregationType::kSum || num_agg.Distinct() ||
      num_agg.IgnoreNulls() ||
      num_agg.Having() != AggregateHavingModifier::kNone ||
      num_agg.HavingCondition() || !num_agg.InnerOrderBy().empty() ||
      num_agg.InnerLimit().has_value() || num_agg.SecondaryArg() ||
      num_agg.HasInnerGroupBy() || !num_agg.TrailingArgs().empty() ||
      num_agg.WhereFilter() || !num_agg.Child() ||
      den_agg.GetType() != AggregationType::kSum || den_agg.Distinct() ||
      den_agg.IgnoreNulls() ||
      den_agg.Having() != AggregateHavingModifier::kNone ||
      den_agg.HavingCondition() || !den_agg.InnerOrderBy().empty() ||
      den_agg.InnerLimit().has_value() || den_agg.SecondaryArg() ||
      den_agg.HasInnerGroupBy() || !den_agg.TrailingArgs().empty() ||
      den_agg.WhereFilter() || !den_agg.Child()) {
    return std::optional<Relation>{};
  }
  if (num_agg.Child()->Type() != TypeTag::kCaseExp) {
    return std::optional<Relation>{};
  }
  const auto& ce = num_agg.Child()->AsCaseExpression();
  if (ce.when_clauses_.size() != 1 || !ce.else_clause_) {
    return std::optional<Relation>{};
  }
  auto is_zero_const = [](const Expression& e) -> bool {
    if (!e || e->Type() != TypeTag::kConstantValue) {
      return false;
    }
    const Value& v = e->AsConstantValue().GetValue();
    return (v.type == ValueType::kInt64 && v.value.int_value == 0) ||
           (v.type == ValueType::kDouble && v.value.double_value == 0.0);
  };
  if (!is_zero_const(ce.else_clause_)) {
    return std::optional<Relation>{};
  }
  const Expression& wcond = ce.when_clauses_[0].first;
  if (!wcond || wcond->Type() != TypeTag::kBinaryExp ||
      wcond->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
    return std::optional<Relation>{};
  }
  Expression n2_col_e;
  Expression country_e;
  if (wcond->AsBinaryExpression().Left()->Type() == TypeTag::kColumnValue &&
      wcond->AsBinaryExpression().Right()->Type() == TypeTag::kConstantValue) {
    n2_col_e = wcond->AsBinaryExpression().Left();
    country_e = wcond->AsBinaryExpression().Right();
  } else if (wcond->AsBinaryExpression().Right()->Type() ==
                 TypeTag::kColumnValue &&
             wcond->AsBinaryExpression().Left()->Type() ==
                 TypeTag::kConstantValue) {
    n2_col_e = wcond->AsBinaryExpression().Right();
    country_e = wcond->AsBinaryExpression().Left();
  } else {
    return std::optional<Relation>{};
  }
  auto n2_name_r = resolve_col(n2_col_e->AsColumnValue().GetColumnName());
  const Value& country_val = country_e->AsConstantValue().GetValue();
  if (!n2_name_r || country_val.IsNull() ||
      country_val.type != ValueType::kVarChar) {
    return std::optional<Relation>{};
  }
  const size_t n2_idx = n2_name_r->first;
  const slot_t n2_name_slot = n2_name_r->second;
  const std::string target_country(country_val.value.varchar_value);

  auto match_volume = [&](const Expression& e)
      -> std::optional<std::tuple<size_t, slot_t, slot_t>> {
    if (!e || e->Type() != TypeTag::kBinaryExp ||
        e->AsBinaryExpression().Op() != BinaryOperation::kMultiply) {
      return std::nullopt;
    }
    auto match_one_minus =
        [&](const Expression& sub) -> std::optional<std::pair<size_t, slot_t>> {
      if (!sub || sub->Type() != TypeTag::kBinaryExp ||
          sub->AsBinaryExpression().Op() != BinaryOperation::kSubtract) {
        return std::nullopt;
      }
      const Expression& l = sub->AsBinaryExpression().Left();
      const Expression& r = sub->AsBinaryExpression().Right();
      if (!l || !r || l->Type() != TypeTag::kConstantValue ||
          r->Type() != TypeTag::kColumnValue) {
        return std::nullopt;
      }
      const Value& lv = l->AsConstantValue().GetValue();
      const bool is_one =
          (lv.type == ValueType::kInt64 && lv.value.int_value == 1) ||
          (lv.type == ValueType::kDouble && lv.value.double_value == 1.0);
      if (!is_one) {
        return std::nullopt;
      }
      return resolve_col(r->AsColumnValue().GetColumnName());
    };
    const Expression& l = e->AsBinaryExpression().Left();
    const Expression& r = e->AsBinaryExpression().Right();
    std::optional<std::pair<size_t, slot_t>> pr;
    std::optional<std::pair<size_t, slot_t>> dr;
    if (l && l->Type() == TypeTag::kColumnValue) {
      dr = match_one_minus(r);
      if (dr.has_value()) {
        pr = resolve_col(l->AsColumnValue().GetColumnName());
      }
    }
    if (!pr && r && r->Type() == TypeTag::kColumnValue) {
      dr = match_one_minus(l);
      if (dr.has_value()) {
        pr = resolve_col(r->AsColumnValue().GetColumnName());
      }
    }
    if (!pr || !dr || pr->first != dr->first) {
      return std::nullopt;
    }
    return std::make_tuple(pr->first, pr->second, dr->second);
  };
  auto vol_then = match_volume(ce.when_clauses_[0].second);
  auto vol_den = match_volume(den_agg.Child());
  if (!vol_then || !vol_den || *vol_then != *vol_den) {
    return std::optional<Relation>{};
  }
  const size_t fact_idx = std::get<0>(*vol_then);
  const slot_t fact_price_slot = std::get<1>(*vol_then);
  const slot_t fact_disc_slot = std::get<2>(*vol_then);
  if (fact_idx == ord_idx || fact_idx == n2_idx || ord_idx == n2_idx) {
    return std::optional<Relation>{};
  }

  std::vector<Expression> all_conj;
  if (statement.WhereClause()) {
    auto wc = SplitConjuncts(statement.WhereClause());
    all_conj.insert(all_conj.end(), wc.begin(), wc.end());
  }
  for (const auto& s : sources) {
    if (s.join_condition) {
      auto jc = SplitConjuncts(s.join_condition);
      all_conj.insert(all_conj.end(), jc.begin(), jc.end());
    }
  }

  std::vector<std::vector<Expression>> local_filters(8);
  struct EqEdge {
    size_t src1{0};
    slot_t c1{0};
    size_t src2{0};
    slot_t c2{0};
  };
  std::vector<EqEdge> eq_edges;
  auto collect_touched = [&](const Expression& e, std::set<size_t>* out,
                             auto& self) -> bool {
    if (!e) {
      return true;
    }
    switch (e->Type()) {
      case TypeTag::kColumnValue: {
        auto r = resolve_col(e->AsColumnValue().GetColumnName());
        if (!r) {
          return false;
        }
        out->insert(r->first);
        return true;
      }
      case TypeTag::kConstantValue:
        return true;
      case TypeTag::kBinaryExp:
        return self(e->AsBinaryExpression().Left(), out, self) &&
               self(e->AsBinaryExpression().Right(), out, self);
      case TypeTag::kUnaryExp:
        return self(e->AsUnaryExpression().Child(), out, self);
      case TypeTag::kFunctionCallExp:
        for (const auto& a : e->AsFunctionCallExpression().Args()) {
          if (!self(a, out, self)) {
            return false;
          }
        }
        return true;
      case TypeTag::kInExp:
        if (!self(e->AsInExpression().child_, out, self)) {
          return false;
        }
        for (const auto& item : e->AsInExpression().list_) {
          if (!self(item, out, self)) {
            return false;
          }
        }
        return true;
      case TypeTag::kCastExp:
        return self(e->AsCastExpression().Child(), out, self);
      default:
        return false;
    }
  };
  for (const Expression& conj : all_conj) {
    std::set<size_t> touched;
    if (!collect_touched(conj, &touched, collect_touched) || touched.empty()) {
      return std::optional<Relation>{};
    }
    if (touched.size() == 1) {
      local_filters[*touched.begin()].push_back(conj);
      continue;
    }
    if (touched.size() == 2 && conj->Type() == TypeTag::kBinaryExp &&
        conj->AsBinaryExpression().Op() == BinaryOperation::kEquals &&
        conj->AsBinaryExpression().Left()->Type() == TypeTag::kColumnValue &&
        conj->AsBinaryExpression().Right()->Type() == TypeTag::kColumnValue) {
      auto l = resolve_col(
          conj->AsBinaryExpression().Left()->AsColumnValue().GetColumnName());
      auto r = resolve_col(
          conj->AsBinaryExpression().Right()->AsColumnValue().GetColumnName());
      if (!l || !r || l->first == r->first) {
        return std::optional<Relation>{};
      }
      eq_edges.push_back(EqEdge{.src1 = l->first,
                                .c1 = l->second,
                                .src2 = r->first,
                                .c2 = r->second});
      continue;
    }
    return std::optional<Relation>{};
  }
  if (eq_edges.size() != 7 || !local_filters[fact_idx].empty()) {
    return std::optional<Relation>{};
  }

  std::vector<std::vector<std::tuple<size_t, slot_t, slot_t>>> adj(8);
  for (const EqEdge& e : eq_edges) {
    if (schemas[e.src1].GetColumn(e.c1).Type() != ValueType::kInt64 ||
        schemas[e.src1].GetColumn(e.c1).IsUnsigned() ||
        schemas[e.src2].GetColumn(e.c2).Type() != ValueType::kInt64 ||
        schemas[e.src2].GetColumn(e.c2).IsUnsigned()) {
      return std::optional<Relation>{};
    }
    adj[e.src1].emplace_back(e.src2, e.c1, e.c2);
    adj[e.src2].emplace_back(e.src1, e.c2, e.c1);
  }
  if (adj[fact_idx].size() != 3 || adj[n2_idx].size() != 1 ||
      adj[ord_idx].size() != 2) {
    return std::optional<Relation>{};
  }
  std::optional<size_t> part_idx;
  std::optional<size_t> sup_idx;
  slot_t fact_part_slot = 0;
  slot_t part_pk_slot = 0;
  slot_t fact_sup_slot = 0;
  slot_t sup_pk_slot = 0;
  slot_t fact_ord_slot = 0;
  slot_t ord_pk_slot = 0;
  for (const auto& [nb, fc, nc] : adj[fact_idx]) {
    if (nb == ord_idx) {
      fact_ord_slot = fc;
      ord_pk_slot = nc;
    } else if (adj[nb].size() == 1) {
      part_idx = nb;
      fact_part_slot = fc;
      part_pk_slot = nc;
    } else if (adj[nb].size() == 2) {
      sup_idx = nb;
      fact_sup_slot = fc;
      sup_pk_slot = nc;
    } else {
      return std::optional<Relation>{};
    }
  }
  if (!part_idx || !sup_idx) {
    return std::optional<Relation>{};
  }
  slot_t sup_n2_slot = 0;
  slot_t n2_pk_slot = 0;
  bool sup_to_n2 = false;
  for (const auto& [nb, sc, nc] : adj[*sup_idx]) {
    if (nb == n2_idx) {
      sup_n2_slot = sc;
      n2_pk_slot = nc;
      sup_to_n2 = true;
    }
  }
  if (!sup_to_n2) {
    return std::optional<Relation>{};
  }
  auto next_in_chain =
      [&](size_t cur,
          size_t prev) -> std::optional<std::tuple<size_t, slot_t, slot_t>> {
    std::optional<std::tuple<size_t, slot_t, slot_t>> res;
    for (const auto& t : adj[cur]) {
      if (std::get<0>(t) == prev) {
        continue;
      }
      if (res.has_value()) {
        return std::nullopt;
      }
      res = t;
    }
    return res;
  };
  auto ord_c = next_in_chain(ord_idx, fact_idx);
  if (!ord_c) {
    return std::optional<Relation>{};
  }
  const size_t cust_idx = std::get<0>(*ord_c);
  const slot_t ord_cust_slot = std::get<1>(*ord_c);
  const slot_t cust_pk_slot = std::get<2>(*ord_c);
  if (adj[cust_idx].size() != 2) {
    return std::optional<Relation>{};
  }
  auto c_n1 = next_in_chain(cust_idx, ord_idx);
  if (!c_n1) {
    return std::optional<Relation>{};
  }
  const size_t n1_idx = std::get<0>(*c_n1);
  const slot_t cust_n1_slot = std::get<1>(*c_n1);
  const slot_t n1_pk_slot = std::get<2>(*c_n1);
  if (adj[n1_idx].size() != 2) {
    return std::optional<Relation>{};
  }
  auto n1_reg = next_in_chain(n1_idx, cust_idx);
  if (!n1_reg) {
    return std::optional<Relation>{};
  }
  const size_t reg_idx = std::get<0>(*n1_reg);
  const slot_t n1_reg_slot = std::get<1>(*n1_reg);
  const slot_t reg_pk_slot = std::get<2>(*n1_reg);
  if (adj[reg_idx].size() != 1) {
    return std::optional<Relation>{};
  }
  std::set<size_t> all_idx{fact_idx, *part_idx, *sup_idx, n2_idx,
                           ord_idx,  cust_idx,  n1_idx,   reg_idx};
  if (all_idx.size() != 8) {
    return std::optional<Relation>{};
  }

  int64_t ord_date_lo = std::numeric_limits<int64_t>::min();
  int64_t ord_date_hi = std::numeric_limits<int64_t>::max();
  if (local_filters[ord_idx].empty()) {
    // Unfiltered o_orderdate could contain NULLs that produce a NULL year
    // group.
    return std::optional<Relation>{};
  }
  for (const Expression& lf : local_filters[ord_idx]) {
    if (!lf || lf->Type() != TypeTag::kBinaryExp) {
      return std::optional<Relation>{};
    }
    const auto& be = lf->AsBinaryExpression();
    auto parse_bound = [&](const Expression& c_e, const Expression& v_e,
                           BinaryOperation op) -> bool {
      if (!c_e || !v_e || c_e->Type() != TypeTag::kColumnValue ||
          v_e->Type() != TypeTag::kConstantValue) {
        return false;
      }
      auto cr = resolve_col(c_e->AsColumnValue().GetColumnName());
      const Value& v = v_e->AsConstantValue().GetValue();
      if (!cr || cr->first != ord_idx || cr->second != ord_date_slot ||
          v.IsNull() || v.type != ValueType::kDate) {
        return false;
      }
      const int64_t d = v.value.int_value;
      switch (op) {
        case BinaryOperation::kGreaterThanEquals:
          ord_date_lo = std::max(ord_date_lo, d);
          return true;
        case BinaryOperation::kGreaterThan: {
          int64_t next = 0;
          if (__builtin_add_overflow(d, 1, &next)) {
            return false;
          }
          ord_date_lo = std::max(ord_date_lo, next);
          return true;
        }
        case BinaryOperation::kLessThanEquals:
          ord_date_hi = std::min(ord_date_hi, d);
          return true;
        case BinaryOperation::kLessThan: {
          int64_t prev = 0;
          if (__builtin_sub_overflow(d, 1, &prev)) {
            return false;
          }
          ord_date_hi = std::min(ord_date_hi, prev);
          return true;
        }
        case BinaryOperation::kEquals:
          ord_date_lo = std::max(ord_date_lo, d);
          ord_date_hi = std::min(ord_date_hi, d);
          return true;
        default:
          return false;
      }
    };
    auto flip_op = [](BinaryOperation op) -> BinaryOperation {
      switch (op) {
        case BinaryOperation::kLessThan:
          return BinaryOperation::kGreaterThan;
        case BinaryOperation::kLessThanEquals:
          return BinaryOperation::kGreaterThanEquals;
        case BinaryOperation::kGreaterThan:
          return BinaryOperation::kLessThan;
        case BinaryOperation::kGreaterThanEquals:
          return BinaryOperation::kLessThanEquals;
        default:
          return op;
      }
    };
    if (!parse_bound(be.Left(), be.Right(), be.Op()) &&
        !parse_bound(be.Right(), be.Left(), flip_op(be.Op()))) {
      return std::optional<Relation>{};
    }
  }

  bool order_by_year = false;
  bool order_desc = false;
  const std::string out_year_name =
      ProjectionName(statement.SelectList()[0], 0);
  if (!statement.OrderBy().empty()) {
    if (statement.OrderBy().size() != 1) {
      return std::optional<Relation>{};
    }
    const auto& ob = statement.OrderBy()[0];
    const auto oy = match_extract_year(ob.expression);
    const bool matches_year =
        (oy && *oy == *grp_year) ||
        (ob.expression && ob.expression->Type() == TypeTag::kColumnValue &&
         ob.expression->AsColumnValue().GetColumnName().name == out_year_name);
    if (!matches_year) {
      return std::optional<Relation>{};
    }
    order_by_year = true;
    order_desc = !ob.ascending;
  }

  auto bare_col = [&](size_t sidx, slot_t slot) -> ColumnName {
    return ColumnName(schemas[sidx].GetColumn(slot).Name().name);
  };
  auto scan_dim = [&](size_t sidx,
                      std::vector<slot_t> cols) -> StatusOr<Relation> {
    std::ranges::sort(cols);
    cols.erase(std::ranges::unique(cols).begin(), cols.end());
    SelectStatement ds;
    SelectSource src;
    src.table = sources[sidx].table;
    src.alias = aliases[sidx];
    src.join_type = JoinType::kInner;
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

  auto make_empty_result = [&]() -> Relation {
    Relation out(context.execution_runtime());
    out.schema =
        Schema("", {Column(ProjectionName(statement.SelectList()[0], 0),
                           ValueType::kInt64),
                    Column(ProjectionName(statement.SelectList()[1], 1),
                           ValueType::kDouble)});
    return out;
  };

  // Step 1: Tiny chain region -> n1 (with multiplicity).
  ASSIGN_OR_RETURN(Relation, reg_rel, scan_dim(reg_idx, {reg_pk_slot}));
  if (reg_rel.HasSpill()) {
    return std::optional<Relation>{};
  }
  auto r_pk_o =
      LocalColumnOffset(reg_rel.schema, bare_col(reg_idx, reg_pk_slot));
  if (!r_pk_o) {
    return std::optional<Relation>{};
  }
  FlatIntKeyMap<uint32_t> reg_cnt;
  for (const Row& r : reg_rel.rows) {
    if (r[*r_pk_o].IsNull()) {
      continue;
    }
    bool emp = false;
    uint32_t* slot = reg_cnt.TryEmplace(r[*r_pk_o].value.int_value, &emp);
    *slot = emp ? 1U : (*slot + 1U);
  }
  if (reg_cnt.Size() == 0) {
    return std::optional<Relation>(make_empty_result());
  }

  ASSIGN_OR_RETURN(Relation, n1_rel,
                   scan_dim(n1_idx, {n1_pk_slot, n1_reg_slot}));
  if (n1_rel.HasSpill()) {
    return std::optional<Relation>{};
  }
  auto n1_pk_o = LocalColumnOffset(n1_rel.schema, bare_col(n1_idx, n1_pk_slot));
  auto n1_rg_o =
      LocalColumnOffset(n1_rel.schema, bare_col(n1_idx, n1_reg_slot));
  if (!n1_pk_o || !n1_rg_o) {
    return std::optional<Relation>{};
  }
  FlatIntKeyMap<uint32_t> n1_mult;
  for (const Row& r : n1_rel.rows) {
    if (r[*n1_pk_o].IsNull() || r[*n1_rg_o].IsNull()) {
      continue;
    }
    const uint32_t* rc = reg_cnt.Find(r[*n1_rg_o].value.int_value);
    if (rc == nullptr) {
      continue;
    }
    bool emp = false;
    uint32_t* sl = n1_mult.TryEmplace(r[*n1_pk_o].value.int_value, &emp);
    *sl = emp ? *rc : (*sl + *rc);
  }
  if (n1_mult.Size() == 0) {
    return std::optional<Relation>(make_empty_result());
  }

  // Step 2: n2 -> supplier (MarketShareWeights_sound: allRows & chosen counts).
  ASSIGN_OR_RETURN(Relation, n2_rel,
                   scan_dim(n2_idx, {n2_pk_slot, n2_name_slot}));
  if (n2_rel.HasSpill()) {
    return std::optional<Relation>{};
  }
  auto n2_pk_o = LocalColumnOffset(n2_rel.schema, bare_col(n2_idx, n2_pk_slot));
  auto n2_nm_o =
      LocalColumnOffset(n2_rel.schema, bare_col(n2_idx, n2_name_slot));
  if (!n2_pk_o || !n2_nm_o ||
      schemas[n2_idx].GetColumn(n2_name_slot).GetCollation() > 1 ||
      schemas[n2_idx].GetColumn(n2_name_slot).IsInterval()) {
    return std::optional<Relation>{};
  }
  struct N2Mult {
    uint32_t all{0};
    uint32_t chosen{0};
  };
  FlatIntKeyMap<N2Mult> n2_mult;
  for (const Row& r : n2_rel.rows) {
    if (r[*n2_pk_o].IsNull()) {
      continue;
    }
    const bool is_chosen = !r[*n2_nm_o].IsNull() &&
                           r[*n2_nm_o].type == ValueType::kVarChar &&
                           r[*n2_nm_o].value.varchar_value == target_country;
    bool emp = false;
    N2Mult* slot = n2_mult.TryEmplace(r[*n2_pk_o].value.int_value, &emp);
    if (emp) {
      *slot = N2Mult{.all = 1U, .chosen = is_chosen ? 1U : 0U};
    } else {
      slot->all += 1U;
      slot->chosen += is_chosen ? 1U : 0U;
    }
  }
  if (n2_mult.Size() == 0) {
    return std::optional<Relation>(make_empty_result());
  }

  struct SupWeights {
    int64_t min_k{std::numeric_limits<int64_t>::max()};
    int64_t max_k{std::numeric_limits<int64_t>::min()};
    std::vector<N2Mult> arr;
    FlatIntKeyMap<N2Mult> map;
    [[nodiscard]] N2Mult Get(int64_t sk) const noexcept {
      if (sk < min_k || sk > max_k) {
        return N2Mult{.all = 0, .chosen = 0};
      }
      if (!arr.empty()) {
        return arr[static_cast<size_t>(static_cast<uint64_t>(sk) -
                                       static_cast<uint64_t>(min_k))];
      }
      const N2Mult* p = map.Find(sk);
      return p != nullptr ? *p : N2Mult{.all = 0, .chosen = 0};
    }
  } sup_w;
  if (local_filters[*sup_idx].empty()) {
    std::vector<slot_t> scols{sup_pk_slot, sup_n2_slot};
    std::ranges::sort(scols);
    scols.erase(std::ranges::unique(scols).begin(), scols.end());
    if (auto st = GetOrBuildLSTableStore(context.txn_, *tables[*sup_idx], true,
                                         &scols, false);
        st && st->HasColumn(sup_pk_slot) && st->HasColumn(sup_n2_slot)) {
      sup_w.map.Reserve(st->total_rows);
      for (const LSTablePageBlock& blk : st->blocks) {
        const auto& c_pk = blk.columns[sup_pk_slot];
        const auto& c_nk = blk.columns[sup_n2_slot];
        for (uint32_t r = 0; r < blk.row_count; ++r) {
          if ((c_pk.has_null && c_pk.IsNull(r)) ||
              (c_nk.has_null && c_nk.IsNull(r))) {
            continue;
          }
          const N2Mult* nm = n2_mult.Find(c_nk.IntAt(r));
          if (nm == nullptr) {
            continue;
          }
          const int64_t sk = c_pk.IntAt(r);
          bool emp = false;
          N2Mult* sl = sup_w.map.TryEmplace(sk, &emp);
          if (emp) {
            *sl = *nm;
          } else {
            sl->all += nm->all;
            sl->chosen += nm->chosen;
          }
          sup_w.min_k = std::min(sup_w.min_k, sk);
          sup_w.max_k = std::max(sup_w.max_k, sk);
        }
      }
    } else {
      return std::optional<Relation>{};
    }
  } else {
    ASSIGN_OR_RETURN(Relation, sup_rel,
                     scan_dim(*sup_idx, {sup_pk_slot, sup_n2_slot}));
    if (sup_rel.HasSpill()) {
      return std::optional<Relation>{};
    }
    auto spk_o =
        LocalColumnOffset(sup_rel.schema, bare_col(*sup_idx, sup_pk_slot));
    auto snk_o =
        LocalColumnOffset(sup_rel.schema, bare_col(*sup_idx, sup_n2_slot));
    if (!spk_o || !snk_o) {
      return std::optional<Relation>{};
    }
    sup_w.map.Reserve(sup_rel.rows.size());
    for (const Row& r : sup_rel.rows) {
      if (r[*spk_o].IsNull() || r[*snk_o].IsNull()) {
        continue;
      }
      const N2Mult* nm = n2_mult.Find(r[*snk_o].value.int_value);
      if (nm == nullptr) {
        continue;
      }
      const int64_t sk = r[*spk_o].value.int_value;
      bool emp = false;
      N2Mult* sl = sup_w.map.TryEmplace(sk, &emp);
      if (emp) {
        *sl = *nm;
      } else {
        sl->all += nm->all;
        sl->chosen += nm->chosen;
      }
      sup_w.min_k = std::min(sup_w.min_k, sk);
      sup_w.max_k = std::max(sup_w.max_k, sk);
    }
  }
  if (sup_w.map.Size() == 0) {
    return std::optional<Relation>(make_empty_result());
  }
  const uint64_t sup_diff =
      static_cast<uint64_t>(sup_w.max_k) - static_cast<uint64_t>(sup_w.min_k);
  if (sup_diff < 2000000) {
    sup_w.arr.assign(static_cast<size_t>(sup_diff) + 1,
                     N2Mult{.all = 0, .chosen = 0});
    sup_w.map.ForEach([&](int64_t k, N2Mult m) {
      sup_w.arr[static_cast<size_t>(static_cast<uint64_t>(k) -
                                    static_cast<uint64_t>(sup_w.min_k))] = m;
    });
  }

  // Step 3: Load customer -> dense multiplicity array cust_mult[c_custkey].
  struct DenseMult {
    int64_t min_k{std::numeric_limits<int64_t>::max()};
    int64_t max_k{std::numeric_limits<int64_t>::min()};
    std::shared_ptr<QueryMemoryCharge> arr_charge;
    std::vector<uint32_t> arr;
    FlatIntKeyMap<uint32_t> map;
    [[nodiscard]] uint32_t Get(int64_t k) const noexcept {
      if (k < min_k || k > max_k) {
        return 0;
      }
      if (!arr.empty()) {
        return arr[static_cast<size_t>(static_cast<uint64_t>(k) -
                                       static_cast<uint64_t>(min_k))];
      }
      const uint32_t* p = map.Find(k);
      return p != nullptr ? *p : 0;
    }
  };
  auto pair_cols = [](slot_t a, slot_t b) {
    return a == b ? std::vector<slot_t>{a}
                  : std::vector<slot_t>{std::min(a, b), std::max(a, b)};
  };
  auto pk_bounds = [](const LSTableStore& st, slot_t pk, int64_t* gmin,
                      int64_t* gmax) -> size_t {
    *gmin = std::numeric_limits<int64_t>::max();
    *gmax = std::numeric_limits<int64_t>::min();
    for (const LSTablePageBlock& blk : st.blocks) {
      if (blk.row_count == 0) continue;
      const auto& c_pk = blk.columns[pk];
      if (!c_pk.has_min_max) return 0;
      *gmin = std::min(*gmin, c_pk.min_int);
      *gmax = std::max(*gmax, c_pk.max_int);
    }
    if (*gmin > *gmax) return 0;
    const uint64_t d =
        static_cast<uint64_t>(*gmax) - static_cast<uint64_t>(*gmin);
    return d < 20000000 ? static_cast<size_t>(d) + 1 : 0;
  };
  auto reserve_dense =
      [](size_t span, size_t* cnt_bytes) -> std::shared_ptr<QueryMemoryCharge> {
    constexpr size_t kElem = sizeof(std::atomic<uint32_t>) + sizeof(uint32_t);
    if (span == 0 || span > SIZE_MAX / kElem) {
      return nullptr;
    }
    *cnt_bytes = span * sizeof(std::atomic<uint32_t>);
    return TryReserveQueryMemory(span * kElem);
  };
  auto finish_dense =
      [](DenseMult& dst, std::vector<std::atomic<uint32_t>>& cnt,
         std::shared_ptr<QueryMemoryCharge>& charge, size_t cnt_bytes,
         size_t span, int64_t gmin, int64_t gmax) {
        dst.arr.resize(span);
        for (size_t i = 0; i < span; ++i) {
          dst.arr[i] = cnt[i].load(std::memory_order_relaxed);
        }
        std::vector<std::atomic<uint32_t>>().swap(cnt);
        charge->Release(cnt_bytes);
        dst.arr_charge = std::move(charge);
        dst.min_k = gmin;
        dst.max_k = gmax;
      };
  DenseMult cust_mult;
  bool cust_fast = false;
  if (local_filters[cust_idx].empty()) {
    std::vector<slot_t> ccols = pair_cols(cust_pk_slot, cust_n1_slot);
    if (auto st = GetOrBuildLSTableStore(context.txn_, *tables[cust_idx], true,
                                         &ccols, false);
        st && !st->blocks.empty() && st->HasColumn(cust_pk_slot) &&
        st->HasColumn(cust_n1_slot)) {
      int64_t gmin = 0;
      int64_t gmax = 0;
      if (const size_t span = pk_bounds(*st, cust_pk_slot, &gmin, &gmax)) {
        size_t cnt_bytes = 0;
        if (auto charge = reserve_dense(span, &cnt_bytes)) {
          std::vector<std::atomic<uint32_t>> cnt(span);
          std::atomic<size_t> matched{0};
          std::atomic<bool> c_timed_out{false};
          const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
          const size_t nb = st->blocks.size();
          const size_t nw = std::max<size_t>(1, ParallelWorkerCount(nb));
          auto scan_c = [&](size_t w) {
            Transaction::ScopedThreadStatementDeadline deadline_guard(
                deadline_ns);
            size_t lcnt = 0;
            for (size_t b = w; b < nb; b += nw) {
              if (c_timed_out.load(std::memory_order_relaxed)) {
                return;
              }
              if (Transaction::CheckThreadStatementTimeout() !=
                  Status::kSuccess) {
                c_timed_out.store(true, std::memory_order_relaxed);
                return;
              }
              const LSTablePageBlock& blk = st->blocks[b];
              const auto& c_pk = blk.columns[cust_pk_slot];
              const auto& c_nk = blk.columns[cust_n1_slot];
              for (uint32_t r = 0; r < blk.row_count; ++r) {
                if ((c_pk.has_null && c_pk.IsNull(r)) ||
                    (c_nk.has_null && c_nk.IsNull(r))) {
                  continue;
                }
                const uint32_t* nm = n1_mult.Find(c_nk.IntAt(r));
                if (nm == nullptr) {
                  continue;
                }
                cnt[static_cast<size_t>(static_cast<uint64_t>(c_pk.IntAt(r)) -
                                        static_cast<uint64_t>(gmin))]
                    .fetch_add(*nm, std::memory_order_relaxed);
                ++lcnt;
              }
            }
            matched.fetch_add(lcnt, std::memory_order_relaxed);
          };
          if (RunParallelTasks(nw, scan_c) == Status::kSuccess) {
            if (c_timed_out.load(std::memory_order_relaxed)) {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
            if (matched.load(std::memory_order_relaxed) == 0) {
              return std::optional<Relation>(make_empty_result());
            }
            finish_dense(cust_mult, cnt, charge, cnt_bytes, span, gmin, gmax);
            cust_fast = true;
          }
        }
      }
    }
  }
  if (!cust_fast) {
    ASSIGN_OR_RETURN(Relation, cust_rel,
                     scan_dim(cust_idx, {cust_pk_slot, cust_n1_slot}));
    if (cust_rel.HasSpill()) {
      return std::optional<Relation>{};
    }
    auto cpk_o =
        LocalColumnOffset(cust_rel.schema, bare_col(cust_idx, cust_pk_slot));
    auto cnk_o =
        LocalColumnOffset(cust_rel.schema, bare_col(cust_idx, cust_n1_slot));
    if (!cpk_o || !cnk_o) {
      return std::optional<Relation>{};
    }
    for (const Row& r : cust_rel.rows) {
      if (r[*cpk_o].IsNull() || r[*cnk_o].IsNull()) {
        continue;
      }
      const uint32_t* nm = n1_mult.Find(r[*cnk_o].value.int_value);
      if (nm == nullptr) {
        continue;
      }
      const int64_t ck = r[*cpk_o].value.int_value;
      bool emp = false;
      uint32_t* sl = cust_mult.map.TryEmplace(ck, &emp);
      *sl = emp ? *nm : (*sl + *nm);
      cust_mult.min_k = std::min(cust_mult.min_k, ck);
      cust_mult.max_k = std::max(cust_mult.max_k, ck);
    }
    if (cust_mult.map.Size() == 0) {
      return std::optional<Relation>(make_empty_result());
    }
  }

  // Step 4: Load part -> dense multiplicity array part_mult[p_partkey].
  DenseMult part_mult;
  bool part_fast = false;
  if (local_filters[*part_idx].size() == 1 &&
      local_filters[*part_idx][0]->Type() == TypeTag::kBinaryExp &&
      local_filters[*part_idx][0]->AsBinaryExpression().Op() ==
          BinaryOperation::kEquals) {
    const auto& be = local_filters[*part_idx][0]->AsBinaryExpression();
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
      if (flt_r && flt_r->first == *part_idx && !lit.IsNull() &&
          (lit.type == ValueType::kVarChar || lit.type == ValueType::kInt64)) {
        const slot_t flt_slot = flt_r->second;
        const Column& flt_col = schemas[*part_idx].GetColumn(flt_slot);
        if (flt_col.Type() != lit.type || flt_col.IsUnsigned() ||
            lit.IsUnsigned() || flt_col.IsInterval() || lit.IsInterval() ||
            flt_col.GetCollation() > 1 ||
            flt_col.GetTextDomain() == TextDomain::kTimestamp ||
            lit.Collation() != 0) {
          return std::optional<Relation>{};
        }
        std::vector<slot_t> pcols = pair_cols(part_pk_slot, flt_slot);
        if (auto st = GetOrBuildLSTableStore(context.txn_, *tables[*part_idx],
                                             true, &pcols, false);
            st && !st->blocks.empty() && st->HasColumn(part_pk_slot) &&
            st->HasColumn(flt_slot)) {
          int64_t gmin = 0;
          int64_t gmax = 0;
          if (const size_t span = pk_bounds(*st, part_pk_slot, &gmin, &gmax)) {
            size_t cnt_bytes = 0;
            if (auto charge = reserve_dense(span, &cnt_bytes)) {
              std::vector<std::atomic<uint32_t>> cnt(span);
              std::atomic<size_t> matched{0};
              const size_t nb = st->blocks.size();
              const size_t nw = std::max<size_t>(1, ParallelWorkerCount(nb));
              const bool is_str = lit.type == ValueType::kVarChar;
              const std::string_view want_sv =
                  is_str ? std::string_view(lit.value.varchar_value)
                         : std::string_view{};
              const int64_t want_i = is_str ? 0 : lit.value.int_value;
              std::atomic<bool> p_timed_out{false};
              const int64_t deadline_ns =
                  Transaction::ThreadStatementDeadlineNs();
              auto scan_p = [&](size_t w) {
                Transaction::ScopedThreadStatementDeadline deadline_guard(
                    deadline_ns);
                size_t lcnt = 0;
                for (size_t b = w; b < nb; b += nw) {
                  if (p_timed_out.load(std::memory_order_relaxed)) {
                    return;
                  }
                  if (Transaction::CheckThreadStatementTimeout() !=
                      Status::kSuccess) {
                    p_timed_out.store(true, std::memory_order_relaxed);
                    return;
                  }
                  const LSTablePageBlock& blk = st->blocks[b];
                  const uint32_t nr = blk.row_count;
                  if (nr == 0) {
                    continue;
                  }
                  const auto& c_pk = blk.columns[part_pk_slot];
                  const auto& c_fl = blk.columns[flt_slot];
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
                      if ((c_fl.has_null && c_fl.IsNull(r)) || codes[r] != wc ||
                          (c_pk.has_null && c_pk.IsNull(r))) {
                        continue;
                      }
                      cnt[static_cast<size_t>(
                              static_cast<uint64_t>(c_pk.IntAt(r)) -
                              static_cast<uint64_t>(gmin))]
                          .fetch_add(1U, std::memory_order_relaxed);
                      ++lcnt;
                    }
                  } else {
                    for (uint32_t r = 0; r < nr; ++r) {
                      if ((c_fl.has_null && c_fl.IsNull(r)) ||
                          (c_pk.has_null && c_pk.IsNull(r))) {
                        continue;
                      }
                      const bool hit = is_str ? (c_fl.VarcharAt(r) == want_sv)
                                              : (c_fl.IntAt(r) == want_i);
                      if (!hit) {
                        continue;
                      }
                      cnt[static_cast<size_t>(
                              static_cast<uint64_t>(c_pk.IntAt(r)) -
                              static_cast<uint64_t>(gmin))]
                          .fetch_add(1U, std::memory_order_relaxed);
                      ++lcnt;
                    }
                  }
                }
                matched.fetch_add(lcnt, std::memory_order_relaxed);
              };
              if (RunParallelTasks(nw, scan_p) == Status::kSuccess) {
                if (p_timed_out.load(std::memory_order_relaxed)) {
                  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
                }
                if (matched.load(std::memory_order_relaxed) == 0) {
                  return std::optional<Relation>(make_empty_result());
                }
                finish_dense(part_mult, cnt, charge, cnt_bytes, span, gmin,
                             gmax);
                part_fast = true;
              }
            }
          }
        }
      }
    }
  }
  if (!part_fast) {
    ASSIGN_OR_RETURN(Relation, part_rel, scan_dim(*part_idx, {part_pk_slot}));
    if (part_rel.HasSpill()) {
      return std::optional<Relation>{};
    }
    auto ppk_o =
        LocalColumnOffset(part_rel.schema, bare_col(*part_idx, part_pk_slot));
    if (!ppk_o) {
      return std::optional<Relation>{};
    }
    for (const Row& r : part_rel.rows) {
      if (r[*ppk_o].IsNull()) {
        continue;
      }
      const int64_t pk = r[*ppk_o].value.int_value;
      bool emp = false;
      uint32_t* sl = part_mult.map.TryEmplace(pk, &emp);
      *sl = emp ? 1U : (*sl + 1U);
      part_mult.min_k = std::min(part_mult.min_k, pk);
      part_mult.max_k = std::max(part_mult.max_k, pk);
    }
    if (part_mult.map.Size() == 0) {
      return std::optional<Relation>(make_empty_result());
    }
    const uint64_t part_diff = static_cast<uint64_t>(part_mult.max_k) -
                               static_cast<uint64_t>(part_mult.min_k);
    if (part_diff < 64000000) {
      part_mult.arr.assign(static_cast<size_t>(part_diff) + 1, 0);
      part_mult.map.ForEach([&](int64_t k, uint32_t m) {
        part_mult
            .arr[static_cast<size_t>(static_cast<uint64_t>(k) -
                                     static_cast<uint64_t>(part_mult.min_k))] =
            m;
      });
    }
  }

  // Step 5: Parallel scan of lineitem rejecting 99%+ rows on
  // part_mult[l_partkey] first, accumulating exact (num, den) weighted totals
  // per l_orderkey (MarketShareWeights_sound).
  // Prefer direct 2-stage TLCS streaming when lineitem is not already resident.
  std::vector<slot_t> lcols{fact_part_slot, fact_sup_slot, fact_ord_slot,
                            fact_price_slot, fact_disc_slot};
  std::ranges::sort(lcols);
  lcols.erase(std::ranges::unique(lcols).begin(), lcols.end());
  std::shared_ptr<const TlcsFile> l_tlcs =
      ResolveCleanBackingTlcs(*tables[fact_idx], context);
  std::shared_ptr<const LSTableStore> l_store =
      l_tlcs ? l_tlcs->ResidentStore() : nullptr;
  const bool l_use_tlcs =
      (l_tlcs != nullptr && l_store == nullptr && l_tlcs->BlockCount() > 0);
  if (!l_use_tlcs && !l_store) {
    l_store = GetOrBuildLSTableStore(context.txn_, *tables[fact_idx], true,
                                     &lcols, /*allow_block_lazy=*/false);
  }
  if (!l_use_tlcs) {
    if (!l_store || l_store->blocks.empty()) {
      return std::optional<Relation>{};
    }
    for (slot_t c : lcols) {
      if (!l_store->HasColumn(c)) {
        return std::optional<Relation>{};
      }
    }
  }
  const Column& price_col = schemas[fact_idx].GetColumn(fact_price_slot);
  const Column& disc_col = schemas[fact_idx].GetColumn(fact_disc_slot);
  // Require DOUBLE price and discount columns: signed INT64 volume arithmetic
  // and SUM(INT64) must raise integer overflow errors on the general path
  // rather than silently accumulating in double.
  if (price_col.Type() != ValueType::kDouble ||
      disc_col.Type() != ValueType::kDouble) {
    return std::optional<Relation>{};
  }
  const bool price_is_dbl = price_col.Type() == ValueType::kDouble;
  const bool disc_is_dbl = disc_col.Type() == ValueType::kDouble;
  auto double_at = [](const auto& col, uint32_t r,
                      bool is_dbl) noexcept -> double {
    int64_t bits = 0;
    if constexpr (requires { col.IntAt(r); }) {
      bits = col.IntAt(r);
    } else {
      bits = col.int_cells[r];
    }
    if (!is_dbl) {
      return static_cast<double>(bits);
    }
    double d = 0.0;
    std::memcpy(&d, &bits, sizeof(d));
    return d;
  };

  struct ShareTotals {
    double num_sum{0.0};
    double den_sum{0.0};
    uint64_t num_cnt{0};
    uint64_t den_cnt{0};
  };
  struct OrderContrib {
    int64_t orderkey{0};
    ShareTotals tot;
  };
  const size_t l_blocks =
      l_use_tlcs ? l_tlcs->BlockCount() : l_store->blocks.size();
  const size_t l_workers = std::max<size_t>(1, ParallelWorkerCount(l_blocks));
  std::vector<std::vector<OrderContrib>> worker_lines(l_workers);
  std::atomic<bool> l_decode_failed{false};
  std::vector<slot_t> l_stage2_cols{fact_sup_slot, fact_ord_slot,
                                    fact_price_slot, fact_disc_slot};
  std::ranges::sort(l_stage2_cols);
  l_stage2_cols.erase(std::ranges::unique(l_stage2_cols).begin(),
                      l_stage2_cols.end());
  const auto l_s2_pos = [&](slot_t c) -> size_t {
    return static_cast<size_t>(std::distance(
        l_stage2_cols.begin(), std::ranges::find(l_stage2_cols, c)));
  };
  const size_t l_sup_pos = l_s2_pos(fact_sup_slot);
  const size_t l_ord_pos = l_s2_pos(fact_ord_slot);
  const size_t l_prc_pos = l_s2_pos(fact_price_slot);
  const size_t l_dsc_pos = l_s2_pos(fact_disc_slot);
  std::atomic<bool> l_timed_out{false};
  const int64_t l_deadline_ns = Transaction::ThreadStatementDeadlineNs();
  auto scan_l = [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(l_deadline_ns);
    auto& out_vec = worker_lines[w];
    std::vector<uint8_t> io_scratch;
    TlcsFile::DecodedBlock blk_s1;
    TlcsFile::DecodedBlock blk_s2;
    std::vector<uint32_t> hit_rows;
    std::vector<uint32_t> hit_pm;
    for (size_t b = w; b < l_blocks; b += l_workers) {
      if (l_decode_failed.load(std::memory_order_relaxed) ||
          l_timed_out.load(std::memory_order_relaxed)) {
        return;
      }
      if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
        l_timed_out.store(true, std::memory_order_relaxed);
        return;
      }
      if (l_use_tlcs) {
        int64_t pmin = 0;
        int64_t pmax = 0;
        if (l_tlcs->BlockIntBounds(static_cast<uint32_t>(b), fact_part_slot,
                                   &pmin, &pmax) &&
            (pmax < part_mult.min_k || pmin > part_mult.max_k)) {
          continue;
        }
        const std::array<slot_t, 1> s1_cols{fact_part_slot};
        if (!l_tlcs
                 ->DecodeBlockColumns(static_cast<uint32_t>(b), s1_cols,
                                      schemas[fact_idx], &blk_s1,
                                      /*materialize_dict_ints=*/true,
                                      &io_scratch,
                                      /*allow_zero_copy_cache=*/true)
                 .ok()) {
          l_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const uint32_t nr = blk_s1.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_pk = blk_s1.Column(0);
        hit_rows.clear();
        hit_pm.clear();
        const int64_t* pk_p = c_pk.int_cells.data();
        for (uint32_t r = 0; r < nr; ++r) {
          if (c_pk.has_null && c_pk.IsNull(r)) {
            continue;
          }
          const uint32_t pm = part_mult.Get(pk_p[r]);
          if (pm != 0) {
            hit_rows.push_back(r);
            hit_pm.push_back(pm);
          }
        }
        if (hit_rows.empty()) {
          continue;
        }
        if (!l_tlcs
                 ->DecodeBlockColumns(static_cast<uint32_t>(b), l_stage2_cols,
                                      schemas[fact_idx], &blk_s2,
                                      /*materialize_dict_ints=*/true,
                                      &io_scratch,
                                      /*allow_zero_copy_cache=*/true)
                 .ok()) {
          l_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const auto& c_sk = blk_s2.Column(l_sup_pos);
        const auto& c_ok = blk_s2.Column(l_ord_pos);
        const auto& c_pr = blk_s2.Column(l_prc_pos);
        const auto& c_ds = blk_s2.Column(l_dsc_pos);
        for (size_t hi = 0; hi < hit_rows.size(); ++hi) {
          const uint32_t r = hit_rows[hi];
          const uint32_t pm = hit_pm[hi];
          if ((c_sk.has_null && c_sk.IsNull(r)) ||
              (c_ok.has_null && c_ok.IsNull(r))) {
            continue;
          }
          const N2Mult sw = sup_w.Get(c_sk.int_cells[r]);
          if (sw.all == 0) {
            continue;
          }
          const bool v_null = (c_pr.has_null && c_pr.IsNull(r)) ||
                              (c_ds.has_null && c_ds.IsNull(r));
          ShareTotals st;
          const uint64_t w_all = static_cast<uint64_t>(pm) * sw.all;
          const uint64_t w_ch = static_cast<uint64_t>(pm) * sw.chosen;
          if (v_null) {
            st.num_cnt = w_all - w_ch;
          } else {
            const double vol = double_at(c_pr, r, price_is_dbl) *
                               (1.0 - double_at(c_ds, r, disc_is_dbl));
            st.num_sum = static_cast<double>(w_ch) * vol;
            st.den_sum = static_cast<double>(w_all) * vol;
            st.num_cnt = w_all;
            st.den_cnt = w_all;
          }
          out_vec.push_back(
              OrderContrib{.orderkey = c_ok.int_cells[r], .tot = st});
        }
        continue;
      }
      const LSTablePageBlock& blk = l_store->blocks[b];
      const uint32_t nr = blk.row_count;
      if (nr == 0) {
        continue;
      }
      const auto& c_pk = blk.columns[fact_part_slot];
      if (c_pk.has_min_max &&
          (c_pk.max_int < part_mult.min_k || c_pk.min_int > part_mult.max_k)) {
        continue;
      }
      const auto& c_sk = blk.columns[fact_sup_slot];
      const auto& c_ok = blk.columns[fact_ord_slot];
      const auto& c_pr = blk.columns[fact_price_slot];
      const auto& c_ds = blk.columns[fact_disc_slot];
      for (uint32_t r = 0; r < nr; ++r) {
        if (c_pk.has_null && c_pk.IsNull(r)) {
          continue;
        }
        const uint32_t pm = part_mult.Get(c_pk.IntAt(r));
        if (pm == 0) {
          continue;
        }
        if ((c_sk.has_null && c_sk.IsNull(r)) ||
            (c_ok.has_null && c_ok.IsNull(r))) {
          continue;
        }
        const N2Mult sw = sup_w.Get(c_sk.IntAt(r));
        if (sw.all == 0) {
          continue;
        }
        const bool v_null = (c_pr.has_null && c_pr.IsNull(r)) ||
                            (c_ds.has_null && c_ds.IsNull(r));
        ShareTotals st;
        const uint64_t w_all = static_cast<uint64_t>(pm) * sw.all;
        const uint64_t w_ch = static_cast<uint64_t>(pm) * sw.chosen;
        if (v_null) {
          st.num_cnt = w_all - w_ch;
        } else {
          const double vol = double_at(c_pr, r, price_is_dbl) *
                             (1.0 - double_at(c_ds, r, disc_is_dbl));
          st.num_sum = static_cast<double>(w_ch) * vol;
          st.den_sum = static_cast<double>(w_all) * vol;
          st.num_cnt = w_all;
          st.den_cnt = w_all;
        }
        out_vec.push_back(OrderContrib{.orderkey = c_ok.IntAt(r), .tot = st});
      }
    }
  };
  if (RunParallelTasks(l_workers, scan_l) != Status::kSuccess ||
      l_decode_failed.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }
  if (l_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }

  size_t total_lc = 0;
  for (const auto& v : worker_lines) {
    total_lc += v.size();
  }
  if (total_lc == 0) {
    return std::optional<Relation>(make_empty_result());
  }
  FlatIntKeyMap<ShareTotals> order_agg;
  order_agg.Reserve(total_lc);
  int64_t ord_min_k = std::numeric_limits<int64_t>::max();
  int64_t ord_max_k = std::numeric_limits<int64_t>::min();
  for (const auto& v : worker_lines) {
    for (const OrderContrib& oc : v) {
      bool emp = false;
      ShareTotals* sl = order_agg.TryEmplace(oc.orderkey, &emp);
      if (emp) {
        *sl = oc.tot;
      } else {
        sl->num_sum += oc.tot.num_sum;
        sl->den_sum += oc.tot.den_sum;
        sl->num_cnt += oc.tot.num_cnt;
        sl->den_cnt += oc.tot.den_cnt;
      }
      ord_min_k = std::min(ord_min_k, oc.orderkey);
      ord_max_k = std::max(ord_max_k, oc.orderkey);
    }
  }

  // Step 6: Parallel scan of orders with o_orderdate zone-map pruning and
  // YearRoutes_sound routing into per-year totals.
  std::vector<slot_t> ocols{ord_pk_slot, ord_cust_slot, ord_date_slot};
  std::ranges::sort(ocols);
  ocols.erase(std::ranges::unique(ocols).begin(), ocols.end());
  std::shared_ptr<const TlcsFile> o_tlcs =
      ResolveCleanBackingTlcs(*tables[ord_idx], context);
  std::shared_ptr<const LSTableStore> o_store =
      o_tlcs ? o_tlcs->ResidentStore() : nullptr;
  const bool o_use_tlcs =
      (o_tlcs != nullptr && o_store == nullptr && o_tlcs->BlockCount() > 0);
  if (!o_use_tlcs && !o_store) {
    o_store = GetOrBuildLSTableStore(context.txn_, *tables[ord_idx], true,
                                     &ocols, /*allow_block_lazy=*/false);
  }
  if (!o_use_tlcs) {
    if (!o_store || o_store->blocks.empty()) {
      return std::optional<Relation>{};
    }
    for (slot_t c : ocols) {
      if (!o_store->HasColumn(c)) {
        return std::optional<Relation>{};
      }
    }
  }
  const auto o_pos = [&](slot_t c) -> size_t {
    return static_cast<size_t>(
        std::distance(ocols.begin(), std::ranges::find(ocols, c)));
  };
  const size_t o_pk_pos = o_pos(ord_pk_slot);
  const size_t o_ck_pos = o_pos(ord_cust_slot);
  const size_t o_dt_pos = o_pos(ord_date_slot);

  const size_t o_blocks =
      o_use_tlcs ? o_tlcs->BlockCount() : o_store->blocks.size();
  const size_t o_workers = std::max<size_t>(1, ParallelWorkerCount(o_blocks));
  std::vector<std::map<int64_t, ShareTotals>> worker_years(o_workers);
  std::atomic<bool> o_decode_failed{false};
  std::atomic<bool> o_timed_out{false};
  const int64_t o_deadline_ns = Transaction::ThreadStatementDeadlineNs();
  auto scan_o = [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(o_deadline_ns);
    auto& ym = worker_years[w];
    std::vector<uint8_t> io_scratch;
    TlcsFile::DecodedBlock decoded;
    for (size_t b = w; b < o_blocks; b += o_workers) {
      if (o_decode_failed.load(std::memory_order_relaxed) ||
          o_timed_out.load(std::memory_order_relaxed)) {
        return;
      }
      if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
        o_timed_out.store(true, std::memory_order_relaxed);
        return;
      }
      if (o_use_tlcs) {
        int64_t dmin = 0;
        int64_t dmax = 0;
        if (o_tlcs->BlockIntBounds(static_cast<uint32_t>(b), ord_date_slot,
                                   &dmin, &dmax) &&
            (dmax < ord_date_lo || dmin > ord_date_hi)) {
          continue;
        }
        int64_t omin = 0;
        int64_t omax = 0;
        if (o_tlcs->BlockIntBounds(static_cast<uint32_t>(b), ord_pk_slot, &omin,
                                   &omax) &&
            (omax < ord_min_k || omin > ord_max_k)) {
          continue;
        }
        if (!o_tlcs
                 ->DecodeBlockColumns(static_cast<uint32_t>(b), ocols,
                                      schemas[ord_idx], &decoded,
                                      /*materialize_dict_ints=*/true,
                                      &io_scratch,
                                      /*allow_zero_copy_cache=*/true)
                 .ok()) {
          o_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const uint32_t nr = decoded.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_ok = decoded.Column(o_pk_pos);
        const auto& c_ck = decoded.Column(o_ck_pos);
        const auto& c_dt = decoded.Column(o_dt_pos);
        for (uint32_t r = 0; r < nr; ++r) {
          if ((c_ok.has_null && c_ok.IsNull(r)) ||
              (c_ck.has_null && c_ck.IsNull(r)) ||
              (c_dt.has_null && c_dt.IsNull(r))) {
            continue;
          }
          const int64_t dt = c_dt.int_cells[r];
          if (dt < ord_date_lo || dt > ord_date_hi) {
            continue;
          }
          const uint32_t cm = cust_mult.Get(c_ck.int_cells[r]);
          if (cm == 0) {
            continue;
          }
          const ShareTotals* oa = order_agg.Find(c_ok.int_cells[r]);
          if (oa == nullptr) {
            continue;
          }
          const std::chrono::year_month_day ymd{
              std::chrono::sys_days{std::chrono::days{static_cast<int>(dt)}}};
          const auto yr = static_cast<int64_t>(static_cast<int>(ymd.year()));
          ShareTotals& dst = ym[yr];
          const auto cm_d = static_cast<double>(cm);
          dst.num_sum += cm_d * oa->num_sum;
          dst.den_sum += cm_d * oa->den_sum;
          dst.num_cnt += static_cast<uint64_t>(cm) * oa->num_cnt;
          dst.den_cnt += static_cast<uint64_t>(cm) * oa->den_cnt;
        }
        continue;
      }
      const LSTablePageBlock& blk = o_store->blocks[b];
      const uint32_t nr = blk.row_count;
      if (nr == 0) {
        continue;
      }
      const auto& c_dt = blk.columns[ord_date_slot];
      if (c_dt.has_min_max &&
          (c_dt.max_int < ord_date_lo || c_dt.min_int > ord_date_hi)) {
        continue;
      }
      const auto& c_ok = blk.columns[ord_pk_slot];
      if (c_ok.has_min_max &&
          (c_ok.max_int < ord_min_k || c_ok.min_int > ord_max_k)) {
        continue;
      }
      const auto& c_ck = blk.columns[ord_cust_slot];
      for (uint32_t r = 0; r < nr; ++r) {
        if ((c_ok.has_null && c_ok.IsNull(r)) ||
            (c_ck.has_null && c_ck.IsNull(r)) ||
            (c_dt.has_null && c_dt.IsNull(r))) {
          continue;
        }
        const int64_t dt = c_dt.IntAt(r);
        if (dt < ord_date_lo || dt > ord_date_hi) {
          continue;
        }
        const uint32_t cm = cust_mult.Get(c_ck.IntAt(r));
        if (cm == 0) {
          continue;
        }
        const ShareTotals* oa = order_agg.Find(c_ok.IntAt(r));
        if (oa == nullptr) {
          continue;
        }
        const std::chrono::year_month_day ymd{
            std::chrono::sys_days{std::chrono::days{static_cast<int>(dt)}}};
        const auto yr = static_cast<int64_t>(static_cast<int>(ymd.year()));
        ShareTotals& dst = ym[yr];
        const auto cm_d = static_cast<double>(cm);
        dst.num_sum += cm_d * oa->num_sum;
        dst.den_sum += cm_d * oa->den_sum;
        dst.num_cnt += static_cast<uint64_t>(cm) * oa->num_cnt;
        dst.den_cnt += static_cast<uint64_t>(cm) * oa->den_cnt;
      }
    }
  };
  if (RunParallelTasks(o_workers, scan_o) != Status::kSuccess ||
      o_decode_failed.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }
  if (o_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }

  std::map<int64_t, ShareTotals> merged_years;
  for (const auto& ym : worker_years) {
    for (const auto& [yr, st] : ym) {
      ShareTotals& dst = merged_years[yr];
      dst.num_sum += st.num_sum;
      dst.den_sum += st.den_sum;
      dst.num_cnt += st.num_cnt;
      dst.den_cnt += st.den_cnt;
    }
  }

  Relation out = make_empty_result();
  std::vector<std::pair<int64_t, ShareTotals>> ordered(merged_years.begin(),
                                                       merged_years.end());
  if (order_by_year && order_desc) {
    std::ranges::reverse(ordered);
  }
  out.rows.reserve(ordered.size());
  for (const auto& [yr, st] : ordered) {
    Value ratio;
    if (st.num_cnt > 0 && st.den_cnt > 0) {
      if (st.den_sum == 0.0) {
        return std::optional<Relation>{};
      }
      ratio = Value(st.num_sum / st.den_sum);
    }
    out.AddRow(Row({Value(yr), ratio}));
  }
  RETURN_IF_FAIL(out.GetStatus());
  return std::optional<Relation>(std::move(out));
}

}  // namespace tinylamb::relational_detail
