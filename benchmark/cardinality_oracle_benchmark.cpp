/**
 * Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
 */

// Offline 3-way optimizer error decomposition harness (CE error vs
// search-space error vs cost-model error) driven by
// OptimizerOptions::cardinality_oracle.
//
//   tinylamb_cardinality_oracle_benchmark <new-database-path>
//       [--scale N] [--runs N] [--warmup N] [--max-perms N] [--dop N]
//       [--timeout-ms N] [--query <name> ...] [--reopen] [--json <path>]
//       [--keep-db] [--force]
//
// For each SPJ query over a deterministic skewed/correlated 5-table schema,
// this harness computes exact induced-subgraph cardinalities for every
// non-empty relation subset (exact SQL COUNT(*) for connected subsets; exact
// product of connected components for disconnected subsets), then measures:
//   P_default     : estimated CE, default cost model, default search
//   P_oracle_ce   : exact cardinality_oracle, default cost, default search
//   P_oracle_wide : exact cardinality_oracle, default cost, expanded search
//                   (high step budget + FROM-order permutations, lowest
//                   oracle-estimated cumulative_cost)
//   P_best_in_space / P_best_all : fastest measured plan among deduplicated
//                   physical-rule and forced connected FROM-order candidates
//
// Telescoping execution-time decomposition:
//   ce_ratio     = T(P_default)     / T(P_oracle_ce)
//   search_ratio = T(P_oracle_ce)   / T(P_oracle_wide)
//   cost_ratio   = T(P_oracle_wide) / T(P_best_all)
//   total_ratio  = T(P_default)     / T(P_best_all)
//                = ce_ratio * search_ratio * cost_ratio
//
// Note: OptimizerOptions::cardinality_oracle is keyed solely by relation set
// (mg.relations), so singleton entries supply the filtered base-table
// cardinality (standard oracle-CE contract; see plan/cascades_search.cpp).

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/statement_deadline.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "executor/executor_base.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/optimizer.hpp"
#include "plan/plan.hpp"
#include "plan/query_data.hpp"
#include "query/sql_engine.hpp"
#include "recovery/logger.hpp"
#include "table/table.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace {

using Clock = std::chrono::steady_clock;
using tinylamb::BinaryOperation;
using tinylamb::ColumnName;
using tinylamb::Database;
using tinylamb::DataChunk;
using tinylamb::Executor;
using tinylamb::Expression;
using tinylamb::NamedExpression;
using tinylamb::Optimizer;
using tinylamb::OptimizerOptions;
using tinylamb::PipelineLowering;
using tinylamb::PipelineLoweringOptions;
using tinylamb::Plan;
using tinylamb::PlanBase;
using tinylamb::QueryData;
using tinylamb::QueryResult;
using tinylamb::Row;
using tinylamb::ScopedStatementDeadline;
using tinylamb::SqlEngine;
using tinylamb::Status;
using tinylamb::StatusCode;
using tinylamb::StatusOr;
using tinylamb::Table;
using tinylamb::TransactionContext;
using tinylamb::Value;
using tinylamb::ValueType;

struct Rng {
  uint64_t state{0};
  explicit Rng(uint64_t seed) : state(seed) {}
  uint64_t Next() noexcept {
    state += 0x9E3779B97F4A7C15ULL;
    uint64_t z = state;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  }
  int64_t Below(int64_t bound) noexcept {
    return static_cast<int64_t>(Next() % static_cast<uint64_t>(bound));
  }
  int64_t Int(int64_t lo, int64_t hi) noexcept {
    return lo + Below(hi - lo + 1);
  }
};

struct Options {
  std::string database_path;
  int64_t scale{1};
  int64_t runs{3};
  int64_t warmup{1};
  int64_t max_perms{24};
  int64_t dop{1};  // 0 = PipelineLoweringOptions::kAutoDop
  int64_t timeout_ms{10000};
  bool reopen{false};
  bool keep_db{false};
  bool force{false};
  std::string json_path;
  std::vector<std::string> only_queries;
};

struct PredSpec {
  std::vector<std::string> tables;
  std::string sql;
  std::function<Expression()> build;
};

struct QuerySpec {
  std::string name;
  std::vector<std::string> tables;
  std::vector<PredSpec> predicates;
  std::vector<std::string> select_cols;
};

PredSpec EqCol(std::string t1, std::string c1, std::string t2, std::string c2) {
  std::string q1 = t1 + "." + c1;
  std::string q2 = t2 + "." + c2;
  std::string sql = q1 + " = " + q2;
  return PredSpec{
      {std::move(t1), std::move(t2)},
      std::move(sql),
      [q1 = std::move(q1), q2 = std::move(q2)] {
        return tinylamb::BinaryExpressionExp(
            tinylamb::ColumnValueExp(ColumnName(q1)), BinaryOperation::kEquals,
            tinylamb::ColumnValueExp(ColumnName(q2)));
      },
  };
}

PredSpec CmpInt(std::string table, std::string col, BinaryOperation op,
                std::string_view sql_op, int64_t literal) {
  std::string q = table + "." + col;
  std::string sql =
      q + " " + std::string(sql_op) + " " + std::to_string(literal);
  return PredSpec{
      {std::move(table)},
      std::move(sql),
      [q = std::move(q), op, literal] {
        return tinylamb::BinaryExpressionExp(
            tinylamb::ColumnValueExp(ColumnName(q)), op,
            tinylamb::ConstantValueExp(Value(literal)));
      },
  };
}

std::vector<QuerySpec> BuildQueries() {
  return {
      // Positive correlation + skewed FK toward hot customers (c_seg=1) and
      // hot orders (o_status=1): independence CE underestimates.
      {
          "q1_chain3_corr_pos",
          {"line", "orders", "cust"},
          {
              EqCol("line", "l_order_id", "orders", "o_id"),
              EqCol("orders", "o_cust_id", "cust", "c_id"),
              CmpInt("cust", "c_seg", BinaryOperation::kEquals, "=", 1),
              CmpInt("cust", "c_tier", BinaryOperation::kEquals, "=", 1),
              CmpInt("orders", "o_status", BinaryOperation::kEquals, "=", 1),
              CmpInt("orders", "o_prio", BinaryOperation::kEquals, "=", 1),
          },
          {"line.l_id"},
      },
      // Anti-correlated customer filter (c_seg=1 AND c_tier=2 is rare) paired
      // with a broad order range: independence CE overestimates cust.
      {
          "q2_chain3_corr_neg",
          {"line", "orders", "cust"},
          {
              EqCol("line", "l_order_id", "orders", "o_id"),
              EqCol("orders", "o_cust_id", "cust", "c_id"),
              CmpInt("cust", "c_seg", BinaryOperation::kEquals, "=", 1),
              CmpInt("cust", "c_tier", BinaryOperation::kEquals, "=", 2),
              CmpInt("orders", "o_day", BinaryOperation::kGreaterThanEquals,
                     ">=", 10),
              CmpInt("orders", "o_day", BinaryOperation::kLessThanEquals,
                     "<=", 300),
          },
          {"line.l_id"},
      },
      // Star join comparing skewed hot-item filter against selective order day.
      {
          "q3_star3_skew_item",
          {"line", "orders", "item"},
          {
              EqCol("line", "l_order_id", "orders", "o_id"),
              EqCol("line", "l_item_id", "item", "i_id"),
              CmpInt("item", "i_cat", BinaryOperation::kEquals, "=", 0),
              CmpInt("item", "i_subcat", BinaryOperation::kEquals, "=", 0),
              CmpInt("orders", "o_day", BinaryOperation::kLessThanEquals,
                     "<=", 20),
          },
          {"line.l_id"},
      },
      // 4-table chain with a selective outer dimension and correlated cust.
      {
          "q4_chain4_selective_dim",
          {"line", "orders", "cust", "region"},
          {
              EqCol("line", "l_order_id", "orders", "o_id"),
              EqCol("orders", "o_cust_id", "cust", "c_id"),
              EqCol("cust", "c_region_id", "region", "r_id"),
              CmpInt("region", "r_tier", BinaryOperation::kEquals, "=", 0),
              CmpInt("cust", "c_seg", BinaryOperation::kEquals, "=", 1),
              CmpInt("cust", "c_tier", BinaryOperation::kEquals, "=", 1),
              CmpInt("line", "l_flag", BinaryOperation::kEquals, "=", 1),
          },
          {"line.l_id"},
      },
      // Cyclic triangle: l_cust_id always equals the parent order's o_cust_id,
      // so the closing edge has selectivity 1.0 rather than 1/|cust|.
      {
          "q5_cyclic3_triangle",
          {"line", "orders", "cust"},
          {
              EqCol("line", "l_order_id", "orders", "o_id"),
              EqCol("orders", "o_cust_id", "cust", "c_id"),
              EqCol("line", "l_cust_id", "cust", "c_id"),
              CmpInt("cust", "c_seg", BinaryOperation::kEquals, "=", 1),
              CmpInt("orders", "o_status", BinaryOperation::kEquals, "=", 1),
          },
          {"line.l_id"},
      },
      // 5-table snowflake combining correlated item, skewed order, and region.
      {
          "q6_star5_full",
          {"line", "orders", "cust", "region", "item"},
          {
              EqCol("line", "l_order_id", "orders", "o_id"),
              EqCol("line", "l_item_id", "item", "i_id"),
              EqCol("orders", "o_cust_id", "cust", "c_id"),
              EqCol("cust", "c_region_id", "region", "r_id"),
              CmpInt("region", "r_tier", BinaryOperation::kEquals, "=", 1),
              CmpInt("item", "i_cat", BinaryOperation::kEquals, "=", 2),
              CmpInt("item", "i_subcat", BinaryOperation::kEquals, "=", 20),
              CmpInt("orders", "o_status", BinaryOperation::kEquals, "=", 1),
              CmpInt("line", "l_qty", BinaryOperation::kLessThanEquals,
                     "<=", 5),
          },
          {"line.l_id"},
      },
  };
}

bool ParseInteger(std::string_view text, int64_t* value) {
  const char* begin = text.data();
  const char* end = begin + text.size();
  const auto [ptr, ec] = std::from_chars(begin, end, *value);
  return ec == std::errc() && ptr == end;
}

int Usage(std::ostream& out) {
  out << "usage: tinylamb_cardinality_oracle_benchmark <new-database-path> "
         "[--scale N] [--runs N] [--warmup N] [--max-perms N] [--dop N] "
         "[--timeout-ms N] [--query <name> ...] [--reopen] [--json <path>] "
         "[--keep-db] [--force]\n";
  return 2;
}

bool ParseOptions(int argc, char** argv, const std::vector<QuerySpec>& queries,
                  Options* options) {
  if (argc < 2) {
    return false;
  }
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (arg == "--help" || arg == "-h") {
      return false;
    }
  }
  const std::string_view first(argv[1]);
  if (first.empty() || first.starts_with('-')) {
    return false;
  }
  options->database_path = std::string(first);
  for (int i = 2; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    const auto next = [&]() -> std::string_view {
      return i + 1 < argc ? std::string_view(argv[++i]) : std::string_view();
    };
    if (arg == "--scale") {
      if (!ParseInteger(next(), &options->scale) || options->scale < 1 ||
          options->scale > 100) {
        return false;
      }
    } else if (arg == "--runs") {
      if (!ParseInteger(next(), &options->runs) || options->runs < 1 ||
          options->runs > 100) {
        return false;
      }
    } else if (arg == "--warmup") {
      if (!ParseInteger(next(), &options->warmup) || options->warmup < 0 ||
          options->warmup > 50) {
        return false;
      }
    } else if (arg == "--max-perms") {
      if (!ParseInteger(next(), &options->max_perms) ||
          options->max_perms < 1 || options->max_perms > 120) {
        return false;
      }
    } else if (arg == "--dop") {
      if (!ParseInteger(next(), &options->dop) || options->dop < 0 ||
          options->dop > 256) {
        return false;
      }
    } else if (arg == "--timeout-ms") {
      constexpr int64_t kMaxTimeoutMs = 86'400'000;  // 24 hours
      if (!ParseInteger(next(), &options->timeout_ms) ||
          options->timeout_ms < 0 || options->timeout_ms > kMaxTimeoutMs) {
        return false;
      }
    } else if (arg == "--reopen") {
      options->reopen = true;
    } else if (arg == "--keep-db") {
      options->keep_db = true;
    } else if (arg == "--force") {
      options->force = true;
    } else if (arg == "--json") {
      const std::string_view path = next();
      if (path.empty()) {
        return false;
      }
      options->json_path = std::string(path);
    } else if (arg == "--query") {
      const std::string_view name = next();
      if (name.empty()) {
        return false;
      }
      options->only_queries.emplace_back(name);
    } else {
      return false;
    }
  }
  std::unordered_set<std::string_view> seen;
  for (const std::string& requested : options->only_queries) {
    const bool known = std::ranges::any_of(
        queries, [&](const QuerySpec& q) { return q.name == requested; });
    if (!known || !seen.insert(requested).second) {
      return false;
    }
  }
  return true;
}

bool PrepareDatabasePath(const Options& options, std::string* error) {
  const std::filesystem::path db_path(options.database_path + ".db");
  const std::filesystem::path log_path(options.database_path + ".log");
  const std::filesystem::path ckpt_path(options.database_path +
                                        ".last_checkpoint");
  const std::filesystem::path meta_path(log_path.string() + ".meta");
  std::error_code ec;
  bool any_exists = false;
  for (const auto& p : {db_path, log_path, ckpt_path, meta_path}) {
    if (std::filesystem::exists(p, ec)) {
      any_exists = true;
    }
    if (ec) {
      *error = "cannot inspect " + p.string() + ": " + ec.message();
      return false;
    }
  }
  bool has_segment = false;
  const StatusOr<uint64_t> highest =
      tinylamb::Logger::FindHighestSegment(log_path, &has_segment);
  if (!highest.HasValue()) {
    *error = "cannot inspect WAL segments: " + highest.GetStatus().GetMessage();
    return false;
  }
  if (!options.force && (any_exists || has_segment)) {
    *error = "database path already exists; pass --force to replace it";
    return false;
  }
  const uint64_t last_segment = has_segment ? highest.Value() : 0;
  for (uint64_t idx = 0; idx <= last_segment; ++idx) {
    const std::filesystem::path seg =
        tinylamb::Logger::SegmentPath(log_path, idx);
    if (!std::filesystem::remove(seg, ec) && ec) {
      *error = "cannot remove " + seg.string() + ": " + ec.message();
      return false;
    }
  }
  for (const std::filesystem::path& p :
       {db_path, log_path, ckpt_path, meta_path,
        std::filesystem::path(meta_path.string() + ".tmp")}) {
    if (!std::filesystem::remove(p, ec) && ec) {
      *error = "cannot remove " + p.string() + ": " + ec.message();
      return false;
    }
  }
  const std::filesystem::path base(options.database_path);
  const std::filesystem::path dir =
      base.has_parent_path() ? base.parent_path() : std::filesystem::path(".");
  const std::string fname = base.filename().string();
  for (const char* suffix : {".db.tmp", ".db.lsm", ".db.blocks", ".db.tlcs"}) {
    if (!std::filesystem::remove(options.database_path + suffix, ec) && ec) {
      *error = "cannot remove companion file: " + ec.message();
      return false;
    }
  }
  std::vector<std::filesystem::path> companions;
  for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
    if (ec) {
      break;
    }
    const std::string name = entry.path().filename().string();
    if (name.starts_with(fname + ".db.lsm.") ||
        name.starts_with(fname + ".db.blocks.") ||
        name.starts_with(fname + ".db.tlcs.") ||
        name.starts_with(fname + ".lsm.") ||
        name.starts_with(fname + ".blocks.") ||
        name.starts_with(fname + ".tlcs.")) {
      companions.push_back(entry.path());
    }
  }
  for (const auto& comp : companions) {
    if (!std::filesystem::remove(comp, ec) && ec) {
      *error = "cannot remove " + comp.string() + ": " + ec.message();
      return false;
    }
  }
  return true;
}

bool ExecStmt(Database& db, std::string_view sql, std::string* error) {
  TransactionContext ctx = db.BeginContext();
  SqlEngine engine(db);
  StatusOr<QueryResult> res = engine.Execute(ctx, sql);
  if (!res.HasValue()) {
    *error = engine.LastError().empty() ? res.GetStatus().GetMessage()
                                        : engine.LastError();
    static_cast<void>(ctx.Abort());
    return false;
  }
  res.Value().Drain();
  if (!res.Value().GetStatus().ok()) {
    *error = res.Value().GetStatus().GetMessage();
    static_cast<void>(ctx.Abort());
    return false;
  }
  const Status commit = ctx.PreCommit();
  if (!commit.ok()) {
    *error = "commit failed: " + commit.GetMessage();
    return false;
  }
  return true;
}

bool LoadRows(Database& db, std::string_view table_name,
              const std::vector<Row>& rows, std::string* error) {
  constexpr int64_t kBatchRows = 10000;
  TransactionContext ctx = db.BeginContext();
  StatusOr<Table> found = db.GetTable(ctx, table_name);
  if (!found.HasValue()) {
    *error = "cannot open table " + std::string(table_name);
    static_cast<void>(ctx.Abort());
    return false;
  }
  Table dst = std::move(found.Value());
  int64_t in_txn = 0;
  for (const Row& row : rows) {
    const auto ins = dst.Insert(ctx.txn_, row);
    if (!ins.HasValue()) {
      *error = "insert failed for " + std::string(table_name) + ": " +
               ins.GetStatus().GetMessage();
      static_cast<void>(ctx.Abort());
      return false;
    }
    if (++in_txn == kBatchRows) {
      if (!ctx.PreCommit().ok()) {
        *error = "batch commit failed for " + std::string(table_name);
        return false;
      }
      ctx = db.BeginContext();
      StatusOr<Table> reopened = db.GetTable(ctx, table_name);
      if (!reopened.HasValue()) {
        *error = "cannot reopen table " + std::string(table_name);
        static_cast<void>(ctx.Abort());
        return false;
      }
      dst = std::move(reopened.Value());
      in_txn = 0;
    }
  }
  if (!ctx.PreCommit().ok()) {
    *error = "final commit failed for " + std::string(table_name);
    return false;
  }
  return true;
}

bool PopulateDatabase(Database& db, int64_t scale, std::string* error) {
  static constexpr std::string_view kDdl[] = {
      "CREATE TABLE region (r_id INT64 PRIMARY KEY, r_tier INT64, "
      "r_code INT64);",
      "CREATE TABLE cust (c_id INT64 PRIMARY KEY, c_region_id INT64, "
      "c_seg INT64, c_tier INT64, c_score INT64);",
      "CREATE TABLE item (i_id INT64 PRIMARY KEY, i_cat INT64, "
      "i_subcat INT64, i_price INT64);",
      "CREATE TABLE orders (o_id INT64 PRIMARY KEY, o_cust_id INT64, "
      "o_status INT64, o_prio INT64, o_day INT64);",
      "CREATE TABLE line (l_id INT64 PRIMARY KEY, l_order_id INT64, "
      "l_item_id INT64, l_cust_id INT64, l_qty INT64, l_flag INT64);",
  };
  for (const std::string_view sql : kDdl) {
    if (!ExecStmt(db, sql, error)) {
      return false;
    }
  }

  Rng rng(20261222ULL);
  constexpr int64_t kRegionRows = 20;
  const int64_t cust_rows = 2000 * scale;
  const int64_t hot_cust_rows = std::max<int64_t>(1, cust_rows / 50);  // 2%
  const int64_t item_rows = 1000 * scale;
  const int64_t hot_item_rows = std::max<int64_t>(1, item_rows / 20);  // 5%
  const int64_t order_rows = 10000 * scale;
  const int64_t line_rows = 30000 * scale;

  {
    std::vector<Row> rows;
    rows.reserve(static_cast<size_t>(kRegionRows));
    for (int64_t i = 1; i <= kRegionRows; ++i) {
      const int64_t tier = (i == 1) ? 0 : ((i - 1) % 4) + 1;
      rows.emplace_back(
          std::vector<Value>{Value(i), Value(tier), Value(rng.Int(100, 999))});
    }
    if (!LoadRows(db, "region", rows, error)) {
      return false;
    }
  }

  {
    std::vector<Row> rows;
    rows.reserve(static_cast<size_t>(cust_rows));
    for (int64_t i = 1; i <= cust_rows; ++i) {
      const int64_t region_id = rng.Int(1, kRegionRows);
      // Hot customers are concentrated in c_seg = 1; c_tier mirrors c_seg 95%
      // of the time so (c_seg=1, c_tier=1) is positively correlated and
      // (c_seg=1, c_tier=2) is strongly anti-correlated.
      const int64_t seg = (i <= hot_cust_rows) ? 1 : rng.Below(10);
      const bool correlated = rng.Below(20) != 0;
      const int64_t tier = correlated ? seg : ((seg + 1 + rng.Below(9)) % 10);
      const int64_t score = rng.Int(0, 1000);
      rows.emplace_back(std::vector<Value>{
          Value(i), Value(region_id), Value(seg), Value(tier), Value(score)});
    }
    if (!LoadRows(db, "cust", rows, error)) {
      return false;
    }
  }

  {
    std::vector<Row> rows;
    rows.reserve(static_cast<size_t>(item_rows));
    for (int64_t i = 1; i <= item_rows; ++i) {
      const int64_t cat = (i <= hot_item_rows) ? 0 : rng.Below(10);
      const int64_t subcat =
          (i <= hot_item_rows) ? 0 : (cat * 10 + rng.Below(3));
      const int64_t price = rng.Int(1, 500);
      rows.emplace_back(std::vector<Value>{Value(i), Value(cat), Value(subcat),
                                           Value(price)});
    }
    if (!LoadRows(db, "item", rows, error)) {
      return false;
    }
  }

  std::vector<int64_t> order_cust;
  order_cust.reserve(static_cast<size_t>(order_rows));
  std::vector<int64_t> hot_orders;
  hot_orders.reserve(static_cast<size_t>(order_rows / 2));
  {
    std::vector<Row> rows;
    rows.reserve(static_cast<size_t>(order_rows));
    for (int64_t i = 1; i <= order_rows; ++i) {
      // 50% of orders hit the 2% hot customer slice.
      const int64_t cust_id = (rng.Below(2) == 0) ? rng.Int(1, hot_cust_rows)
                                                  : rng.Int(1, cust_rows);
      const int64_t status =
          (cust_id <= hot_cust_rows && rng.Below(4) != 0) ? 1 : rng.Below(8);
      const int64_t prio = (rng.Below(10) != 0) ? status : ((status + 1) % 8);
      const int64_t day = rng.Int(1, 365);
      order_cust.push_back(cust_id);
      if (status == 1) {
        hot_orders.push_back(i);
      }
      rows.emplace_back(std::vector<Value>{
          Value(i), Value(cust_id), Value(status), Value(prio), Value(day)});
    }
    if (!LoadRows(db, "orders", rows, error)) {
      return false;
    }
  }

  {
    std::vector<Row> rows;
    rows.reserve(static_cast<size_t>(line_rows));
    for (int64_t i = 1; i <= line_rows; ++i) {
      const int64_t order_id =
          (!hot_orders.empty() && rng.Below(2) == 0)
              ? hot_orders[static_cast<size_t>(
                    rng.Below(static_cast<int64_t>(hot_orders.size())))]
              : rng.Int(1, order_rows);
      const int64_t item_id = (rng.Below(2) == 0) ? rng.Int(1, hot_item_rows)
                                                  : rng.Int(1, item_rows);
      const int64_t cust_id = order_cust[static_cast<size_t>(order_id - 1)];
      const int64_t qty = rng.Int(1, 20);
      const int64_t flag = rng.Below(4);
      rows.emplace_back(std::vector<Value>{Value(i), Value(order_id),
                                           Value(item_id), Value(cust_id),
                                           Value(qty), Value(flag)});
    }
    if (!LoadRows(db, "line", rows, error)) {
      return false;
    }
  }

  static constexpr std::string_view kIndexes[] = {
      "CREATE INDEX idx_cust_region ON cust (c_region_id);",
      "CREATE INDEX idx_cust_seg ON cust (c_seg);",
      "CREATE INDEX idx_item_cat ON item (i_cat);",
      "CREATE INDEX idx_orders_cust ON orders (o_cust_id);",
      "CREATE INDEX idx_orders_day ON orders (o_day);",
      "CREATE INDEX idx_line_order ON line (l_order_id);",
      "CREATE INDEX idx_line_item ON line (l_item_id);",
      "CREATE INDEX idx_line_cust ON line (l_cust_id);",
  };
  for (const std::string_view sql : kIndexes) {
    if (!ExecStmt(db, sql, error)) {
      return false;
    }
  }
  return ExecStmt(db, "ANALYZE;", error);
}

std::string RelationKey(std::vector<std::string> rels) {
  std::sort(rels.begin(), rels.end());
  rels.erase(std::unique(rels.begin(), rels.end()), rels.end());
  std::string key;
  for (size_t i = 0; i < rels.size(); ++i) {
    if (i > 0) {
      key.push_back(',');
    }
    key.append(rels[i]);
  }
  return key;
}

StatusOr<int64_t> RunCountQuery(Database& db, std::string_view sql) {
  TransactionContext ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  StatusOr<QueryResult> res = engine.Execute(ctx, sql);
  if (!res.HasValue()) {
    static_cast<void>(ctx.Abort());
    return Status(res.GetStatus().GetCode(), engine.LastError().empty()
                                                 ? res.GetStatus().GetMessage()
                                                 : engine.LastError());
  }
  Row row;
  const bool got = res.Value().Next(&row);
  const Status st = res.Value().GetStatus();
  if (!st.ok()) {
    static_cast<void>(ctx.Abort());
    return st;
  }
  if (!got || row.values_.empty() || row.values_[0].type != ValueType::kInt64) {
    static_cast<void>(ctx.Abort());
    return Status(StatusCode::kUnknown, "COUNT(*) did not return INT64");
  }
  const int64_t count = row.values_[0].value.int_value;
  res.Value().Drain();
  const Status commit = ctx.PreCommit();
  if (!commit.ok()) {
    return commit;
  }
  return count;
}

struct SubsetOracle {
  std::unordered_map<std::string, double> counts;
  uint64_t root_rows{0};
  size_t connected_subsets{0};
  size_t disconnected_subsets{0};
};

struct OracleStats {
  uint64_t hits{0};
  uint64_t misses{0};
  std::string first_miss;
};

std::vector<uint32_t> ConnectedComponents(uint32_t mask,
                                          const std::vector<uint32_t>& adj,
                                          size_t k) {
  std::vector<uint32_t> comps;
  uint32_t remaining = mask;
  while (remaining != 0) {
    size_t seed = 0;
    while (((remaining >> seed) & 1U) == 0) {
      ++seed;
    }
    uint32_t comp = 1U << seed;
    uint32_t frontier = comp;
    while (frontier != 0) {
      uint32_t next = 0;
      for (size_t u = 0; u < k; ++u) {
        if (((frontier >> u) & 1U) != 0) {
          next |= (adj[u] & remaining & ~comp);
        }
      }
      comp |= next;
      frontier = next;
    }
    comps.push_back(comp);
    remaining &= ~comp;
  }
  return comps;
}

std::vector<uint32_t> BuildAdjacency(const QuerySpec& spec) {
  const size_t k = spec.tables.size();
  std::unordered_map<std::string_view, size_t> index_of;
  for (size_t i = 0; i < k; ++i) {
    index_of.emplace(spec.tables[i], i);
  }
  std::vector<uint32_t> adj(k, 0);
  for (const PredSpec& p : spec.predicates) {
    if (p.tables.size() == 2) {
      const size_t u = index_of.at(p.tables[0]);
      const size_t v = index_of.at(p.tables[1]);
      adj[u] |= (1U << v);
      adj[v] |= (1U << u);
    }
  }
  return adj;
}

bool ComputeExactOracle(Database& db, const QuerySpec& spec,
                        SubsetOracle* oracle, std::string* error) {
  const size_t k = spec.tables.size();
  std::unordered_map<std::string_view, size_t> index_of;
  for (size_t i = 0; i < k; ++i) {
    index_of.emplace(spec.tables[i], i);
  }
  std::vector<uint32_t> pred_masks;
  pred_masks.reserve(spec.predicates.size());
  for (const PredSpec& p : spec.predicates) {
    uint32_t pm = 0;
    for (const std::string& t : p.tables) {
      pm |= (1U << index_of.at(t));
    }
    pred_masks.push_back(pm);
  }
  const std::vector<uint32_t> adj = BuildAdjacency(spec);
  const uint32_t full_mask = (1U << k) - 1U;
  std::vector<double> by_mask(static_cast<size_t>(full_mask) + 1U, -1.0);

  // Pass 1: exact SQL COUNT(*) for every connected non-empty subset.
  for (uint32_t mask = 1; mask <= full_mask; ++mask) {
    const std::vector<uint32_t> comps = ConnectedComponents(mask, adj, k);
    if (comps.size() != 1) {
      continue;
    }
    std::ostringstream sql;
    sql << "SELECT COUNT(*) FROM ";
    bool first_t = true;
    std::vector<std::string> rels;
    for (size_t i = 0; i < k; ++i) {
      if (((mask >> i) & 1U) != 0) {
        if (!first_t) {
          sql << ", ";
        }
        sql << spec.tables[i];
        rels.push_back(spec.tables[i]);
        first_t = false;
      }
    }
    bool first_p = true;
    for (size_t i = 0; i < spec.predicates.size(); ++i) {
      if ((pred_masks[i] & mask) == pred_masks[i]) {
        sql << (first_p ? " WHERE " : " AND ") << spec.predicates[i].sql;
        first_p = false;
      }
    }
    sql << ';';
    const StatusOr<int64_t> cnt = RunCountQuery(db, sql.str());
    if (!cnt.HasValue()) {
      *error = "oracle COUNT(*) failed for " + spec.name + " [" +
               RelationKey(rels) + "]: " + cnt.GetStatus().GetMessage();
      return false;
    }
    by_mask[mask] = static_cast<double>(cnt.Value());
    oracle->counts.emplace(RelationKey(std::move(rels)), by_mask[mask]);
    ++oracle->connected_subsets;
    if (mask == full_mask) {
      oracle->root_rows = static_cast<uint64_t>(cnt.Value());
    }
  }

  // Pass 2: disconnected subsets have no cross-component predicates, so their
  // exact cardinality is the product of their connected-component counts.
  for (uint32_t mask = 1; mask <= full_mask; ++mask) {
    if (by_mask[mask] >= 0.0) {
      continue;
    }
    const std::vector<uint32_t> comps = ConnectedComponents(mask, adj, k);
    double prod = 1.0;
    for (const uint32_t comp : comps) {
      prod *= by_mask[comp];
    }
    by_mask[mask] = prod;
    std::vector<std::string> rels;
    for (size_t i = 0; i < k; ++i) {
      if (((mask >> i) & 1U) != 0) {
        rels.push_back(spec.tables[i]);
      }
    }
    oracle->counts.emplace(RelationKey(std::move(rels)), prod);
    ++oracle->disconnected_subsets;
  }
  return true;
}

std::function<std::optional<double>(const std::vector<std::string>&)>
MakeOracleCallback(const SubsetOracle& oracle, OracleStats* stats) {
  return [&oracle, stats](
             const std::vector<std::string>& rels) -> std::optional<double> {
    if (rels.empty()) {
      return std::nullopt;
    }
    const std::string key = RelationKey(rels);
    const auto it = oracle.counts.find(key);
    if (it == oracle.counts.end()) {
      if (stats != nullptr) {
        ++stats->misses;
        if (stats->first_miss.empty()) {
          stats->first_miss = key;
        }
      }
      return std::nullopt;
    }
    if (stats != nullptr) {
      ++stats->hits;
    }
    return it->second;
  };
}

// Strips cost/cardinality estimate tokens from a single Dump() header line so
// structurally identical plans deduplicate even when CE estimates differ,
// while distinct index names, join keys, and join methods remain distinct.
std::string StripEstimateTokens(std::string_view line) {
  while (!line.empty() && (line.front() == ' ' || line.front() == '\t')) {
    line.remove_prefix(1);
  }
  // Normalize space-separated estimate phrases such as
  // "FullScan: t(estimated rows: 1234, ...)" before token filtering.
  std::string normalized(line);
  for (const std::string_view phrase :
       {"estimated rows: ", "estimated cost: ", "emit rows: ", "access rows: ",
        "estimated_rows: "}) {
    size_t pos = 0;
    while ((pos = normalized.find(phrase, pos)) != std::string::npos) {
      const size_t val_begin = pos + phrase.size();
      size_t val_end = val_begin;
      while (val_end < normalized.size() &&
             ((normalized[val_end] >= '0' && normalized[val_end] <= '9') ||
              normalized[val_end] == '.' || normalized[val_end] == 'e' ||
              normalized[val_end] == 'E' || normalized[val_end] == '+' ||
              normalized[val_end] == '-')) {
        ++val_end;
      }
      normalized.replace(val_begin, val_end - val_begin, "#");
      pos = val_begin + 1;
    }
  }
  line = normalized;
  static constexpr std::string_view kDropPrefixes[] = {
      "cost=",   "local_cost=", "cumulative_cost=", "rows=",
      "est=",    "est_rows=",   "estimated_rows=",  "emit=",
      "access=", "memo=",       "memo_groups=",     "steps=",
      "pruned=", "budget=",     "(cost=",           "(rows=",
      "(est=",   "q_error=",    "selectivity=",     "sel=",
  };
  std::string out;
  out.reserve(line.size());
  size_t i = 0;
  while (i < line.size()) {
    while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) {
      ++i;
    }
    size_t j = i;
    while (j < line.size() && line[j] != ' ' && line[j] != '\t') {
      ++j;
    }
    if (i == j) {
      break;
    }
    const std::string_view tok = line.substr(i, j - i);
    bool drop = false;
    for (const std::string_view prefix : kDropPrefixes) {
      if (tok.starts_with(prefix)) {
        drop = true;
        break;
      }
    }
    if (!drop) {
      if (!out.empty()) {
        out.push_back(' ');
      }
      out.append(tok);
    }
    i = j;
  }
  return out;
}

// Builds a structural signature from the full indented PlanBase::Dump() tree
// (note: ProjectionPlan/SelectionPlan/ProductPlan/MergeJoinPlan do not
// override PlanChildren(), so recursing on PlanChildren() alone would stop at
// the root projection).  Preserves indentation depth (tree shape / join order)
// while stripping cardinality and cost estimate tokens so identical physical
// plans deduplicate across different CE estimates.
std::string PlanSignature(const PlanBase& root) {
  std::ostringstream dump;
  root.Dump(dump, 0);
  const std::string dumped = dump.str();
  std::string sig;
  sig.reserve(dumped.size());
  size_t pos = 0;
  while (pos < dumped.size()) {
    const size_t nl = dumped.find('\n', pos);
    const std::string_view raw =
        nl == std::string::npos
            ? std::string_view(dumped).substr(pos)
            : std::string_view(dumped).substr(pos, nl - pos);
    pos = nl == std::string::npos ? dumped.size() : nl + 1;
    size_t indent = 0;
    while (indent < raw.size() && (raw[indent] == ' ' || raw[indent] == '\t')) {
      ++indent;
    }
    const std::string body = StripEstimateTokens(raw.substr(indent));
    if (body.empty()) {
      continue;
    }
    if (!sig.empty()) {
      sig.push_back('\n');
    }
    sig.append(indent, ' ');
    sig.append(body);
  }
  return sig;
}

std::vector<std::vector<std::string>> SampleFromPermutations(
    const QuerySpec& spec, size_t max_perms, bool connected_prefixes_only) {
  const size_t k = spec.tables.size();
  const std::vector<uint32_t> adj = BuildAdjacency(spec);
  std::vector<size_t> perm(k);
  std::iota(perm.begin(), perm.end(), 0);
  std::vector<std::vector<size_t>> all;
  do {
    if (connected_prefixes_only) {
      uint32_t seen = 1U << perm[0];
      bool ok = true;
      for (size_t i = 1; i < k; ++i) {
        if ((adj[perm[i]] & seen) == 0) {
          ok = false;
          break;
        }
        seen |= (1U << perm[i]);
      }
      if (!ok) {
        continue;
      }
    }
    all.push_back(perm);
  } while (std::next_permutation(perm.begin(), perm.end()));

  std::vector<std::vector<std::string>> chosen;
  if (all.empty()) {
    return chosen;
  }
  auto materialize = [&](const std::vector<size_t>& p) {
    std::vector<std::string> out;
    out.reserve(k);
    for (const size_t idx : p) {
      out.push_back(spec.tables[idx]);
    }
    return out;
  };
  if (all.size() <= max_perms) {
    chosen.reserve(all.size());
    for (const auto& p : all) {
      chosen.push_back(materialize(p));
    }
    return chosen;
  }
  chosen.reserve(max_perms);
  if (max_perms == 1) {
    chosen.push_back(materialize(all.front()));
    return chosen;
  }
  for (size_t i = 0; i < max_perms; ++i) {
    const size_t idx = (i * (all.size() - 1)) / (max_perms - 1);
    chosen.push_back(materialize(all[idx]));
  }
  return chosen;
}

int64_t ComputeDeadlineNs(int64_t timeout_ms) noexcept {
  if (timeout_ms <= 0) {
    return 0;
  }
  constexpr int64_t kNsPerMs = 1'000'000LL;
  constexpr int64_t kMaxNs = std::numeric_limits<int64_t>::max();
  const int64_t delta_ns =
      timeout_ms > kMaxNs / kNsPerMs ? kMaxNs : timeout_ms * kNsPerMs;
  const int64_t now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                             Clock::now().time_since_epoch())
                             .count();
  if (now_ns > 0 && delta_ns > kMaxNs - now_ns) {
    return kMaxNs;
  }
  return now_ns + delta_ns;
}

OptimizerOptions MakeBaseOptimizerOptions(const Options& options) {
  OptimizerOptions opts = OptimizerOptions::Default();
  // Match MeasurePlan's requested_dop so costing does not discount parallel
  // scans/joins when executing at a pinned DOP (0 stays auto == kAutoDop).
  opts.effective_dop = static_cast<size_t>(options.dop);
  return opts;
}

StatusOr<Plan> OptimizeQuery(TransactionContext& ctx, const QuerySpec& spec,
                             const std::vector<std::string>& from_order,
                             const OptimizerOptions& opts, int64_t timeout_ms) {
  Expression where = nullptr;
  for (const PredSpec& p : spec.predicates) {
    Expression expr = p.build();
    where = where
                ? tinylamb::BinaryExpressionExp(
                      std::move(where), BinaryOperation::kAnd, std::move(expr))
                : std::move(expr);
  }
  std::vector<NamedExpression> select;
  select.reserve(spec.select_cols.size());
  for (const std::string& col : spec.select_cols) {
    const ColumnName cn(col);
    select.emplace_back(cn.name, cn);
  }
  QueryData qd(from_order, std::move(where), std::move(select));
  ScopedStatementDeadline deadline(ComputeDeadlineNs(timeout_ms));
  const Status rw = qd.Rewrite(ctx);
  if (!rw.ok()) {
    return rw;
  }
  return Optimizer::Optimize(qd, ctx, opts);
}

struct MeasureResult {
  bool ok{false};
  bool timed_out{false};
  double median_ms{0.0};
  uint64_t rows{0};
  size_t row_diffs{0};
  std::string error;
};

MeasureResult MeasurePlan(Database& db, const Plan& plan,
                          uint64_t expected_rows, const Options& options) {
  MeasureResult out;
  PipelineLoweringOptions lower_opts;
  lower_opts.requested_dop = options.dop == 0
                                 ? PipelineLoweringOptions::kAutoDop
                                 : static_cast<size_t>(options.dop);
  const int64_t total_trials = options.warmup + options.runs;
  std::vector<double> samples;
  samples.reserve(static_cast<size_t>(options.runs));

  for (int64_t trial = 0; trial < total_trials; ++trial) {
    TransactionContext ctx = db.BeginReadOnlyContext();
    ScopedStatementDeadline deadline(ComputeDeadlineNs(options.timeout_ms));
    const Clock::time_point t0 = Clock::now();
    StatusOr<Executor> exec_or =
        PipelineLowering::LowerToExecutor(plan, ctx, lower_opts);
    if (!exec_or.HasValue()) {
      static_cast<void>(ctx.Abort());
      out.timed_out =
          exec_or.GetStatus().GetCode() == StatusCode::kQueryCanceled;
      out.error = "lower failed: " + exec_or.GetStatus().GetMessage();
      return out;
    }
    Executor exec = std::move(exec_or.Value());
    DataChunk chunk;
    uint64_t rows = 0;
    while (true) {
      const size_t n = exec->NextBatch(&chunk, tinylamb::kDefaultVectorSize);
      if (n == 0) {
        break;
      }
      rows += static_cast<uint64_t>(n);
    }
    const double elapsed_ms =
        std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
    const Status st = exec->GetStatus();
    if (!st.ok()) {
      static_cast<void>(ctx.Abort());
      out.timed_out = st.GetCode() == StatusCode::kQueryCanceled;
      out.error = "exec failed: " + st.GetMessage();
      return out;
    }
    const Status commit = ctx.PreCommit();
    if (!commit.ok()) {
      out.error = "commit failed: " + commit.GetMessage();
      return out;
    }
    out.rows = rows;
    if (rows != expected_rows) {
      ++out.row_diffs;
    }
    if (trial >= options.warmup) {
      samples.push_back(elapsed_ms);
    }
  }

  std::sort(samples.begin(), samples.end());
  const size_t mid = samples.size() / 2;
  out.median_ms = (samples.size() % 2 == 1)
                      ? samples[mid]
                      : 0.5 * (samples[mid - 1] + samples[mid]);
  out.ok = true;
  return out;
}

double SafeRatio(double num, double den) noexcept {
  constexpr double kFloorMs = 1e-6;
  return std::max(num, kFloorMs) / std::max(den, kFloorMs);
}

double QError(double est, double actual) noexcept {
  const double e = (std::isfinite(est) && est > 1.0) ? est : 1.0;
  const double a = (std::isfinite(actual) && actual > 1.0) ? actual : 1.0;
  return std::max(e / a, a / e);
}

double GeoMean(const std::vector<double>& values) noexcept {
  if (values.empty()) {
    return 1.0;
  }
  double log_sum = 0.0;
  for (const double v : values) {
    log_sum += std::log(std::max(v, 1e-12));
  }
  return std::exp(log_sum / static_cast<double>(values.size()));
}

std::string JsonEscape(std::string_view s) {
  std::string out;
  out.reserve(s.size() + 8);
  for (const unsigned char c : s) {
    switch (c) {
      case '"':
        out.append("\\\"");
        break;
      case '\\':
        out.append("\\\\");
        break;
      case '\n':
        out.append("\\n");
        break;
      case '\r':
        out.append("\\r");
        break;
      case '\t':
        out.append("\\t");
        break;
      default:
        if (c < 0x20) {
          static constexpr char kHex[] = "0123456789abcdef";
          out.append("\\u00");
          out.push_back(kHex[(c >> 4) & 0xF]);
          out.push_back(kHex[c & 0xF]);
        } else {
          out.push_back(static_cast<char>(c));
        }
        break;
    }
  }
  return out;
}

struct Candidate {
  std::string label;
  Plan plan;
  bool in_space{false};
  MeasureResult measured;
};

struct QueryReport {
  std::string name;
  bool ok{false};
  std::string error;
  uint64_t root_true_rows{0};
  double root_est_rows{0.0};
  double root_q_error{1.0};
  size_t connected_subsets{0};
  size_t disconnected_subsets{0};
  uint64_t oracle_hits{0};
  uint64_t oracle_misses{0};
  std::string oracle_first_miss;
  bool plan_changed_by_oracle{false};
  bool plan_changed_by_wide{false};
  bool default_search_incomplete{false};
  bool oracle_search_incomplete{false};
  size_t unique_candidates{0};
  size_t measured_candidates{0};
  size_t skipped_candidates{0};
  size_t timed_out_candidates{0};
  size_t row_diffs{0};
  double default_ms{0.0};
  double oracle_ce_ms{0.0};
  double oracle_wide_ms{0.0};
  double best_in_space_ms{0.0};
  double best_all_ms{0.0};
  std::string best_in_space_label;
  std::string best_all_label;
  std::string wide_label;
  std::optional<double> oracle_ce_cost;
  std::optional<double> oracle_wide_cost;
  double search_cost_ratio{1.0};
  double ce_ratio{1.0};
  double search_ratio{1.0};
  double cost_ratio{1.0};
  double in_space_cost_ratio{1.0};
  double total_ratio{1.0};
};

QueryReport EvaluateQuery(Database& db, const QuerySpec& spec,
                          const Options& options) {
  QueryReport rep;
  rep.name = spec.name;

  SubsetOracle oracle;
  if (!ComputeExactOracle(db, spec, &oracle, &rep.error)) {
    return rep;
  }
  rep.root_true_rows = oracle.root_rows;
  rep.connected_subsets = oracle.connected_subsets;
  rep.disconnected_subsets = oracle.disconnected_subsets;

  // Scan Plan nodes (e.g. FullScanPlan) borrow Table/TableStatistics objects
  // cached inside the planning TransactionContext, so keep `plan_ctx` alive
  // until after `candidates` (and all Plan handles) are destroyed.
  TransactionContext plan_ctx = db.BeginReadOnlyContext();
  struct PlanCtxGuard {
    TransactionContext& ctx;
    ~PlanCtxGuard() { static_cast<void>(ctx.PreCommit()); }
  } plan_ctx_guard{plan_ctx};

  std::vector<Candidate> candidates;
  std::unordered_map<std::string, size_t> sig_to_idx;
  auto register_candidate = [&](std::string label, Plan plan,
                                bool in_space) -> size_t {
    std::string sig = PlanSignature(*plan);
    const auto it = sig_to_idx.find(sig);
    if (it != sig_to_idx.end()) {
      Candidate& existing = candidates[it->second];
      existing.in_space = existing.in_space || in_space;
      return it->second;
    }
    const size_t idx = candidates.size();
    sig_to_idx.emplace(std::move(sig), idx);
    candidates.push_back(
        Candidate{std::move(label), std::move(plan), in_space, {}});
    return idx;
  };

  // 1. P_default: estimated CE, default cost, default search.
  const OptimizerOptions def_opts = MakeBaseOptimizerOptions(options);
  StatusOr<Plan> p_def =
      OptimizeQuery(plan_ctx, spec, spec.tables, def_opts, options.timeout_ms);
  if (!p_def.HasValue()) {
    rep.error = "P_default optimize failed: " + p_def.GetStatus().GetMessage();
    return rep;
  }
  rep.default_search_incomplete = p_def.Value()->SearchIncomplete();
  rep.root_est_rows = p_def.Value()->ExplainInfo().estimated_rows.value_or(
      static_cast<double>(p_def.Value()->EmitRowCount()));
  if (!std::isfinite(rep.root_est_rows) || rep.root_est_rows < 0.0) {
    rep.root_est_rows = 0.0;
  }
  rep.root_q_error =
      QError(rep.root_est_rows, static_cast<double>(rep.root_true_rows));
  const size_t def_idx =
      register_candidate("default", p_def.Value(), /*in_space=*/true);

  // 2. P_oracle_ce: exact cardinality_oracle, default cost, default search.
  OracleStats oce_stats;
  OptimizerOptions oce_opts = MakeBaseOptimizerOptions(options);
  oce_opts.cardinality_oracle = MakeOracleCallback(oracle, &oce_stats);
  StatusOr<Plan> p_oce =
      OptimizeQuery(plan_ctx, spec, spec.tables, oce_opts, options.timeout_ms);
  if (!p_oce.HasValue()) {
    rep.error =
        "P_oracle_ce optimize failed: " + p_oce.GetStatus().GetMessage();
    return rep;
  }
  rep.oracle_hits = oce_stats.hits;
  rep.oracle_misses = oce_stats.misses;
  rep.oracle_first_miss = oce_stats.first_miss;
  rep.oracle_search_incomplete = p_oce.Value()->SearchIncomplete();
  rep.oracle_ce_cost = p_oce.Value()->ExplainInfo().cumulative_cost;
  const size_t oce_idx =
      register_candidate("oracle_ce", p_oce.Value(), /*in_space=*/true);
  rep.plan_changed_by_oracle = (oce_idx != def_idx);

  // 3. P_oracle_wide: exact cardinality_oracle, expanded step budget across
  // FROM-order permutations, choosing the lowest oracle-estimated cost.
  // Note: cascades_search.cpp still caps Explore at kMaxExploreRuleSteps
  // (50000), so 200000 raises optimize_step_limit_ to kDefaultMaxOptSteps.
  size_t wide_idx = oce_idx;
  rep.oracle_wide_cost = rep.oracle_ce_cost;
  rep.wide_label = "oracle_ce";
  const auto wide_perms =
      SampleFromPermutations(spec, static_cast<size_t>(options.max_perms),
                             /*connected_prefixes_only=*/false);
  OptimizerOptions wide_opts = MakeBaseOptimizerOptions(options);
  wide_opts.cardinality_oracle = MakeOracleCallback(oracle, nullptr);
  wide_opts.search_step_budget = 200000;
  for (size_t i = 0; i < wide_perms.size(); ++i) {
    StatusOr<Plan> pw = OptimizeQuery(plan_ctx, spec, wide_perms[i], wide_opts,
                                      options.timeout_ms);
    if (!pw.HasValue()) {
      ++rep.skipped_candidates;
      continue;
    }
    const std::optional<double> cost =
        pw.Value()->ExplainInfo().cumulative_cost;
    const std::string label = "wide_perm_" + std::to_string(i);
    const size_t idx =
        register_candidate(label, pw.Value(), /*in_space=*/false);
    if (cost.has_value() && std::isfinite(*cost)) {
      if (!rep.oracle_wide_cost.has_value() ||
          !std::isfinite(*rep.oracle_wide_cost) ||
          *cost + 1e-9 * std::max(1.0, *rep.oracle_wide_cost) <
              *rep.oracle_wide_cost) {
        rep.oracle_wide_cost = cost;
        wide_idx = idx;
        rep.wide_label = label;
      }
    }
  }
  rep.plan_changed_by_wide = (wide_idx != oce_idx);
  if (rep.oracle_ce_cost.has_value() && rep.oracle_wide_cost.has_value() &&
      std::isfinite(*rep.oracle_ce_cost) &&
      std::isfinite(*rep.oracle_wide_cost) && *rep.oracle_wide_cost > 0.0) {
    const double ratio = *rep.oracle_ce_cost / *rep.oracle_wide_cost;
    if (std::isfinite(ratio)) {
      rep.search_cost_ratio = ratio;
    }
  }

  // 4a. In-space physical-implementation probes under oracle CE.
  struct ImplProbe {
    const char* label;
    bool prefer_index;
    std::vector<const char*> disabled_impl;
  };
  const ImplProbe kImplProbes[] = {
      {"prefer_index", true, {}},
      {"no_hash", false, {"hash_join", "nested_loop_join"}},
      {"no_merge", false, {"merge_join"}},
      {"no_index_join", false, {"index_join"}},
      {"no_late_mat", false, {"late_materialization_join"}},
      {"no_hash_merge", false, {"hash_join", "merge_join", "nested_loop_join"}},
      {"no_index_late", false, {"index_join", "late_materialization_join"}},
  };
  const auto& default_impl_rules = tinylamb::DefaultImplementationRules();
  for (const ImplProbe& probe : kImplProbes) {
    OptimizerOptions opts = MakeBaseOptimizerOptions(options);
    opts.cardinality_oracle = MakeOracleCallback(oracle, nullptr);
    if (probe.prefer_index) {
      opts.access_method = tinylamb::cascades::AccessMethod::kPreferIndex;
    }
    for (const char* rule : probe.disabled_impl) {
      if (!default_impl_rules.Contains(rule)) {
        rep.error = std::string("unknown implementation rule in probe ") +
                    probe.label + ": " + rule;
        return rep;
      }
      opts.disabled_implementation_rules.emplace(rule);
    }
    StatusOr<Plan> pc =
        OptimizeQuery(plan_ctx, spec, spec.tables, opts, options.timeout_ms);
    if (!pc.HasValue()) {
      ++rep.skipped_candidates;
      continue;
    }
    register_candidate(probe.label, pc.Value(), /*in_space=*/true);
  }

  // 4b. Forced connected left-deep FROM-order permutations (join-order rules
  // disabled) to probe plans outside the default search winner.  Note:
  // optimizer.cpp wraps a root Selection when custom_rel_rules is true.
  const auto forced_perms =
      SampleFromPermutations(spec, static_cast<size_t>(options.max_perms),
                             /*connected_prefixes_only=*/true);
  OptimizerOptions forced_opts = MakeBaseOptimizerOptions(options);
  forced_opts.cardinality_oracle = MakeOracleCallback(oracle, nullptr);
  for (const std::string_view rule :
       {"join_enumeration", "join_commutativity", "join_associativity_left",
        "join_associativity_right"}) {
    if (!forced_opts.relational_rules.Remove(rule)) {
      rep.error = "unknown relational rule (cannot disable for forced_perm): " +
                  std::string(rule);
      return rep;
    }
  }
  for (size_t i = 0; i < forced_perms.size(); ++i) {
    StatusOr<Plan> pf = OptimizeQuery(plan_ctx, spec, forced_perms[i],
                                      forced_opts, options.timeout_ms);
    if (!pf.HasValue()) {
      ++rep.skipped_candidates;
      continue;
    }
    register_candidate("forced_perm_" + std::to_string(i), pf.Value(),
                       /*in_space=*/false);
  }

  // 5. Measure every unique candidate once (shared signatures give exact 1.0
  // ratios without timing noise) and verify 0 row-count diffs.
  rep.unique_candidates = candidates.size();
  double best_in_space = std::numeric_limits<double>::infinity();
  double best_all = std::numeric_limits<double>::infinity();
  for (size_t i = 0; i < candidates.size(); ++i) {
    Candidate& cand = candidates[i];
    cand.measured = MeasurePlan(db, cand.plan, rep.root_true_rows, options);
    const bool is_anchor = (i == def_idx || i == oce_idx || i == wide_idx);
    if (!cand.measured.ok) {
      if (cand.measured.timed_out) {
        ++rep.timed_out_candidates;
      }
      if (is_anchor) {
        rep.error = "anchor candidate " + cand.label +
                    " failed: " + cand.measured.error;
        return rep;
      }
      ++rep.skipped_candidates;
      continue;
    }
    ++rep.measured_candidates;
    rep.row_diffs += cand.measured.row_diffs;
    if (cand.measured.row_diffs > 0) {
      std::cerr << "ROW_DIFF " << spec.name << " candidate=" << cand.label
                << " got=" << cand.measured.rows
                << " expected=" << rep.root_true_rows << '\n';
      continue;
    }
    if (cand.measured.median_ms < best_all) {
      best_all = cand.measured.median_ms;
      rep.best_all_label = cand.label;
    }
    if (cand.in_space && cand.measured.median_ms < best_in_space) {
      best_in_space = cand.measured.median_ms;
      rep.best_in_space_label = cand.label;
    }
  }

  if (!std::isfinite(best_all) || !std::isfinite(best_in_space)) {
    rep.error = "no valid candidate matched exact row count";
    return rep;
  }

  rep.default_ms = candidates[def_idx].measured.median_ms;
  rep.oracle_ce_ms = candidates[oce_idx].measured.median_ms;
  rep.oracle_wide_ms = candidates[wide_idx].measured.median_ms;
  rep.best_in_space_ms = best_in_space;
  rep.best_all_ms = best_all;
  rep.ce_ratio = SafeRatio(rep.default_ms, rep.oracle_ce_ms);
  rep.search_ratio = SafeRatio(rep.oracle_ce_ms, rep.oracle_wide_ms);
  rep.cost_ratio = SafeRatio(rep.oracle_wide_ms, rep.best_all_ms);
  rep.in_space_cost_ratio = SafeRatio(rep.oracle_ce_ms, rep.best_in_space_ms);
  rep.total_ratio = SafeRatio(rep.default_ms, rep.best_all_ms);
  rep.ok = true;
  return rep;
}

bool WriteJson(const std::string& path, const Options& options,
               const std::vector<QueryReport>& reports, double gm_ce,
               double gm_search, double gm_cost, double gm_total,
               double gm_qerr, uint64_t total_hits, uint64_t total_misses,
               size_t total_row_diffs, size_t failed, std::string* error) {
  std::ofstream out(path, std::ios::trunc);
  if (!out.is_open()) {
    *error = "cannot open JSON output path: " + path;
    return false;
  }
  out << std::fixed << std::setprecision(6);
  out << "{\n"
      << "  \"schema\": 1,\n"
      << "  \"benchmark\": \"tinylamb_cardinality_oracle\",\n"
      << "  \"config\": {\n"
      << "    \"scale\": " << options.scale << ",\n"
      << "    \"runs\": " << options.runs << ",\n"
      << "    \"warmup\": " << options.warmup << ",\n"
      << "    \"max_perms\": " << options.max_perms << ",\n"
      << "    \"dop\": " << options.dop << ",\n"
      << "    \"timeout_ms\": " << options.timeout_ms << ",\n"
      << "    \"reopen\": " << (options.reopen ? "true" : "false") << "\n"
      << "  },\n"
      << "  \"summary\": {\n"
      << "    \"queries\": " << reports.size() << ",\n"
      << "    \"failed\": " << failed << ",\n"
      << "    \"row_diffs\": " << total_row_diffs << ",\n"
      << "    \"oracle_hits\": " << total_hits << ",\n"
      << "    \"oracle_misses\": " << total_misses << ",\n"
      << "    \"geomean_ce_ratio\": " << gm_ce << ",\n"
      << "    \"geomean_search_ratio\": " << gm_search << ",\n"
      << "    \"geomean_cost_ratio\": " << gm_cost << ",\n"
      << "    \"geomean_total_ratio\": " << gm_total << ",\n"
      << "    \"geomean_root_q_error\": " << gm_qerr << "\n"
      << "  },\n"
      << "  \"queries\": [\n";
  for (size_t i = 0; i < reports.size(); ++i) {
    const QueryReport& r = reports[i];
    out << "    {\n"
        << "      \"name\": \"" << JsonEscape(r.name) << "\",\n"
        << "      \"ok\": " << (r.ok ? "true" : "false") << ",\n"
        << "      \"error\": \"" << JsonEscape(r.error) << "\",\n"
        << "      \"root_true_rows\": " << r.root_true_rows << ",\n"
        << "      \"root_est_rows\": " << r.root_est_rows << ",\n"
        << "      \"root_q_error\": " << r.root_q_error << ",\n"
        << "      \"connected_subsets\": " << r.connected_subsets << ",\n"
        << "      \"disconnected_subsets\": " << r.disconnected_subsets << ",\n"
        << "      \"oracle_hits\": " << r.oracle_hits << ",\n"
        << "      \"oracle_misses\": " << r.oracle_misses << ",\n"
        << "      \"oracle_first_miss\": \"" << JsonEscape(r.oracle_first_miss)
        << "\",\n"
        << "      \"plan_changed_by_oracle\": "
        << (r.plan_changed_by_oracle ? "true" : "false") << ",\n"
        << "      \"plan_changed_by_wide\": "
        << (r.plan_changed_by_wide ? "true" : "false") << ",\n"
        << "      \"default_search_incomplete\": "
        << (r.default_search_incomplete ? "true" : "false") << ",\n"
        << "      \"oracle_search_incomplete\": "
        << (r.oracle_search_incomplete ? "true" : "false") << ",\n"
        << "      \"unique_candidates\": " << r.unique_candidates << ",\n"
        << "      \"measured_candidates\": " << r.measured_candidates << ",\n"
        << "      \"skipped_candidates\": " << r.skipped_candidates << ",\n"
        << "      \"timed_out_candidates\": " << r.timed_out_candidates << ",\n"
        << "      \"row_diffs\": " << r.row_diffs << ",\n"
        << "      \"default_ms\": " << r.default_ms << ",\n"
        << "      \"oracle_ce_ms\": " << r.oracle_ce_ms << ",\n"
        << "      \"oracle_wide_ms\": " << r.oracle_wide_ms << ",\n"
        << "      \"best_in_space_ms\": " << r.best_in_space_ms << ",\n"
        << "      \"best_all_ms\": " << r.best_all_ms << ",\n"
        << "      \"wide_label\": \"" << JsonEscape(r.wide_label) << "\",\n"
        << "      \"best_in_space_label\": \""
        << JsonEscape(r.best_in_space_label) << "\",\n"
        << "      \"best_all_label\": \"" << JsonEscape(r.best_all_label)
        << "\",\n"
        << "      \"oracle_ce_cost\": ";
    if (r.oracle_ce_cost.has_value() && std::isfinite(*r.oracle_ce_cost)) {
      out << *r.oracle_ce_cost;
    } else {
      out << "null";
    }
    out << ",\n      \"oracle_wide_cost\": ";
    if (r.oracle_wide_cost.has_value() && std::isfinite(*r.oracle_wide_cost)) {
      out << *r.oracle_wide_cost;
    } else {
      out << "null";
    }
    out << ",\n"
        << "      \"search_cost_ratio\": " << r.search_cost_ratio << ",\n"
        << "      \"ce_ratio\": " << r.ce_ratio << ",\n"
        << "      \"search_ratio\": " << r.search_ratio << ",\n"
        << "      \"cost_ratio\": " << r.cost_ratio << ",\n"
        << "      \"in_space_cost_ratio\": " << r.in_space_cost_ratio << ",\n"
        << "      \"total_ratio\": " << r.total_ratio << "\n"
        << "    }" << (i + 1 < reports.size() ? "," : "") << '\n';
  }
  out << "  ]\n}\n";
  out.close();
  if (!out) {
    *error = "failed while writing JSON output: " + path;
    return false;
  }
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  const std::vector<QuerySpec> queries = BuildQueries();
  Options options;
  if (!ParseOptions(argc, argv, queries, &options)) {
    return Usage(std::cerr);
  }

  std::string error;
  if (!PrepareDatabasePath(options, &error)) {
    std::cerr << error << '\n';
    return 1;
  }

  std::cout << "benchmark=tinylamb_cardinality_oracle\n"
            << "scale=" << options.scale << " runs=" << options.runs
            << " warmup=" << options.warmup
            << " max_perms=" << options.max_perms << " dop=" << options.dop
            << " reopen=" << options.reopen << '\n';

  StatusOr<std::unique_ptr<Database>> db_or =
      Database::Create(options.database_path);
  if (!db_or.HasValue()) {
    std::cerr << "cannot create database: " << db_or.GetStatus() << '\n';
    return 1;
  }
  auto cleanup = [&] {
    if (db_or.HasValue()) {
      db_or.Value().reset();
    }
    if (!options.keep_db) {
      Database::RemoveCreatedDatabaseFiles();
    }
  };

  const Clock::time_point load_t0 = Clock::now();
  if (!PopulateDatabase(*db_or.Value(), options.scale, &error)) {
    std::cerr << "populate failed: " << error << '\n';
    cleanup();
    return 1;
  }
  const double load_s =
      std::chrono::duration<double>(Clock::now() - load_t0).count();
  std::cout << std::fixed << std::setprecision(3) << "load_seconds=" << load_s
            << '\n';

  if (options.reopen) {
    db_or.Value().reset();
    db_or = Database::Create(options.database_path);
    if (!db_or.HasValue()) {
      std::cerr << "cannot reopen database: " << db_or.GetStatus() << '\n';
      if (!options.keep_db) {
        Database::RemoveCreatedDatabaseFiles();
      }
      return 1;
    }
  }

  std::vector<QueryReport> reports;
  std::vector<double> ce_ratios;
  std::vector<double> search_ratios;
  std::vector<double> cost_ratios;
  std::vector<double> total_ratios;
  std::vector<double> q_errors;
  uint64_t total_hits = 0;
  uint64_t total_misses = 0;
  size_t total_row_diffs = 0;
  size_t failed = 0;

  for (const QuerySpec& spec : queries) {
    if (!options.only_queries.empty() &&
        std::find(options.only_queries.begin(), options.only_queries.end(),
                  spec.name) == options.only_queries.end()) {
      continue;
    }
    QueryReport rep = EvaluateQuery(*db_or.Value(), spec, options);
    total_hits += rep.oracle_hits;
    total_misses += rep.oracle_misses;
    total_row_diffs += rep.row_diffs;
    if (!rep.ok) {
      ++failed;
      std::cout << "ORACLE_QUERY " << rep.name << " ERROR " << rep.error
                << '\n';
    } else {
      ce_ratios.push_back(rep.ce_ratio);
      search_ratios.push_back(rep.search_ratio);
      cost_ratios.push_back(rep.cost_ratio);
      total_ratios.push_back(rep.total_ratio);
      q_errors.push_back(rep.root_q_error);
      std::cout << "ORACLE_QUERY " << rep.name << " rows=" << rep.root_true_rows
                << " est=" << std::setprecision(1) << rep.root_est_rows
                << " qerr=" << std::setprecision(2) << rep.root_q_error
                << " def_ms=" << std::setprecision(3) << rep.default_ms
                << " oce_ms=" << rep.oracle_ce_ms
                << " wide_ms=" << rep.oracle_wide_ms
                << " best_in_ms=" << rep.best_in_space_ms
                << " best_ms=" << rep.best_all_ms << " ce=" << rep.ce_ratio
                << " search=" << rep.search_ratio << " cost=" << rep.cost_ratio
                << " total=" << rep.total_ratio
                << " search_cost=" << rep.search_cost_ratio
                << " hits=" << rep.oracle_hits
                << " misses=" << rep.oracle_misses
                << " cands=" << rep.measured_candidates << '/'
                << rep.unique_candidates
                << " changed_oce=" << rep.plan_changed_by_oracle
                << " changed_wide=" << rep.plan_changed_by_wide
                << " best=" << rep.best_all_label
                << " row_diffs=" << rep.row_diffs << '\n';
    }
    reports.push_back(std::move(rep));
  }

  const double gm_ce = GeoMean(ce_ratios);
  const double gm_search = GeoMean(search_ratios);
  const double gm_cost = GeoMean(cost_ratios);
  const double gm_total = GeoMean(total_ratios);
  const double gm_qerr = GeoMean(q_errors);
  std::cout << std::fixed << std::setprecision(3)
            << "ORACLE_SUMMARY queries=" << reports.size()
            << " failed=" << failed << " row_diffs=" << total_row_diffs
            << " oracle_hits=" << total_hits
            << " oracle_misses=" << total_misses << " gm_ce=" << gm_ce
            << " gm_search=" << gm_search << " gm_cost=" << gm_cost
            << " gm_total=" << gm_total << " gm_qerr=" << std::setprecision(2)
            << gm_qerr << '\n';

  if (!options.json_path.empty() &&
      !WriteJson(options.json_path, options, reports, gm_ce, gm_search, gm_cost,
                 gm_total, gm_qerr, total_hits, total_misses, total_row_diffs,
                 failed, &error)) {
    std::cerr << error << '\n';
    cleanup();
    return 1;
  }

  cleanup();
  if (failed > 0 || total_row_diffs > 0 || total_hits == 0) {
    if (total_hits == 0 && failed == 0) {
      std::cerr << "error: cardinality_oracle recorded 0 hits\n";
    }
    return 1;
  }
  return 0;
}
