/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_join_fuzzer.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <iostream>
#include <iterator>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/platform/process.hpp"
#include "common/platform/random.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "executor/detail/query_memory.hpp"
#include "query/scoped_db_fuzzer_util.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"

namespace tinylamb {
namespace {

constexpr const char* kTestHeader = "-- tinylamb-join-test v1";
constexpr int64_t kNullRepr = INT64_MIN;

class Gen {
 public:
  explicit Gen(std::mt19937& rng) : rng_(rng) {}
  int Pick(int lo, int hi) { return platform::UniformInt<int>(rng_, lo, hi); }
  bool Chance(int percent) { return Pick(1, 100) <= percent; }

 private:
  std::mt19937& rng_;
};

// A mirror row of fact(u, k, a) or dim(k, tag).
struct FactRow {
  int64_t u{0};
  int64_t k{kNullRepr};
  int64_t a{kNullRepr};
};
struct DimRow {
  int64_t k{kNullRepr};
  int64_t tag{kNullRepr};  // 0 = 'x', 1 = 'yy'
};

std::string Fmt(int64_t v) {
  return v == kNullRepr ? "NULL" : std::string("|") + std::to_string(v) + "|";
}
std::string SqlInt(int64_t v) {
  return v == kNullRepr ? "NULL" : std::to_string(v);
}
std::string FmtStr(int64_t v) {
  if (v == kNullRepr) {
    return "NULL";
  }
  // Value::AsString keeps the quotes for VARCHAR cells.
  return v == 0 ? "|\"x\"|" : "|\"yy\"|";
}

struct EngineRow {
  std::vector<Value> cells;
  [[nodiscard]] const Value& At(size_t i) const { return cells[i]; }
};

std::string FormatEngineValue(const Value& v) {
  if (v.IsNull()) {
    return "NULL";
  }
  // INT64 columns render as |n|; VARCHAR as |text|.  The delimiters make
  // string/number confusions visible in the diff.
  const std::string text = v.AsString();
  return "|" + text + "|";
}

std::optional<std::vector<EngineRow>> RunQuery(Database& db,
                                               TransactionContext& ctx,
                                               const std::string& sql,
                                               std::string* error,
                                               bool force_relational = false) {
  SqlEngine engine(db);
  engine.SetForceRelationalFallback(force_relational);
  StatusOr<QueryResult> result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    *error = engine.LastError();
    return std::nullopt;
  }
  std::vector<EngineRow> rows;
  Row row;
  // Next()/Drain() can still escape an exception through the transitional
  // EXC-SHIM boundary. These queries are always valid, so an exception is a
  // finding: record it as an error for the caller instead of letting the
  // libFuzzer process terminate before the mismatch is reported (cf. the
  // equivalent guard in griffin_fuzzer.cpp).
  try {
    while (result.Value().Next(&row)) {
      EngineRow er;
      for (size_t i = 0; i < row.values_.size(); ++i) {
        er.cells.push_back(row[i]);
      }
      rows.push_back(std::move(er));
    }
    // QueryResult is lazy: a mid-stream error truncates the result, which is
    // an engine bug for these always-valid generated queries — mark it so
    // the caller reports rather than skipping.
    if (Status st = result.Value().GetStatus(); st != Status::kSuccess) {
      *error = "stream-error: " + (st.GetMessage().empty()
                                       ? std::string(ToString(st.GetCode()))
                                       : std::string(st.GetMessage()));
      return std::nullopt;
    }
  } catch (const std::exception& e) {
    *error = "stream exception: " + std::string(e.what());
    return std::nullopt;
  } catch (...) {
    *error = "stream exception: unknown";
    return std::nullopt;
  }
  return rows;
}

// Columns of the joined row in output order.
struct ProjCol {
  enum Kind {
    kFactU,
    kFactA,
    kFactK,
    kMergedK,
    kDimK,
    kDimTag,
    kDim2K,
    kDim2Tag
  } kind{kFactU};
};

std::string FormatJoined(const ProjCol& col, const FactRow* f, const DimRow* d,
                         const DimRow* d2 = nullptr) {
  // On the null-extended side the pointer is null and every column of that
  // side renders as NULL - including the join key columns.
  switch (col.kind) {
    case ProjCol::kFactU:
      return f == nullptr ? std::string("NULL") : Fmt(f->u);
    case ProjCol::kFactA:
      return f == nullptr ? std::string("NULL") : Fmt(f->a);
    case ProjCol::kFactK:
      return f == nullptr ? std::string("NULL") : Fmt(f->k);
    case ProjCol::kMergedK:
      // The USING column is COALESCE(f.k, d.k): it survives on either
      // null-extended side, unlike the raw f.k/d.k projections.
      return f != nullptr ? Fmt(f->k)
                          : (d != nullptr ? Fmt(d->k) : std::string("NULL"));
    case ProjCol::kDimK:
      return d == nullptr ? std::string("NULL") : Fmt(d->k);
    case ProjCol::kDimTag:
      return d == nullptr ? std::string("NULL") : FmtStr(d->tag);
    case ProjCol::kDim2K:
      return d2 == nullptr ? std::string("NULL") : Fmt(d2->k);
    case ProjCol::kDim2Tag:
      return d2 == nullptr ? std::string("NULL") : FmtStr(d2->tag);
  }
  return "NULL";
}

struct ScopedQueryMemory {
  explicit ScopedQueryMemory(uint64_t budget_bytes)
      : previous_limit_(QueryMemoryBudget::Global().Limit()) {
    QueryMemoryBudget::Global().ResetForTest(budget_bytes);
  }
  ~ScopedQueryMemory() {
    QueryMemoryBudget::Global().ResetForTest(previous_limit_);
  }
  ScopedQueryMemory(const ScopedQueryMemory&) = delete;
  ScopedQueryMemory& operator=(const ScopedQueryMemory&) = delete;
  ScopedQueryMemory(ScopedQueryMemory&&) = delete;
  ScopedQueryMemory& operator=(ScopedQueryMemory&&) = delete;
  size_t previous_limit_{0};
};

constexpr const char* kFactDdl =
    "CREATE TABLE fact (u INT64, k INT64, a INT64);";
constexpr const char* kDimDdl = "CREATE TABLE dim (k INT64, tag VARCHAR(8));";

}  // namespace

// Setup failures must be findings in both generation and replay.
// NOLINTNEXTLINE(misc-use-anonymous-namespace): fuzz helper is file-local.
static std::string RunJoinSetup(SqlEngine& engine, TransactionContext& ctx,
                                const std::vector<std::string>& setup) {
  for (const std::string& sql : setup) {
    auto result = engine.Execute(ctx, sql);
    if (!result.HasValue()) {
      return "[JOIN FUZZ SETUP ERROR] " + sql + ": " +
             result.GetStatus().GetMessage();
    }
    try {
      result.Value().Drain();
    } catch (const std::exception& e) {
      return "[JOIN FUZZ SETUP ERROR] " + sql +
             ": stream exception: " + std::string(e.what());
    } catch (...) {
      return "[JOIN FUZZ SETUP ERROR] " + sql + ": stream exception: unknown";
    }
    if (result.Value().GetStatus() != Status::kSuccess) {
      return "[JOIN FUZZ SETUP ERROR] " + sql + ": " +
             result.Value().GetStatus().GetMessage();
    }
  }
  const Status status = ctx.txn_.PreCommit();
  if (status != Status::kSuccess) {
    return "[JOIN FUZZ SETUP ERROR] PreCommit: " +
           std::string(status.GetMessage());
  }
  return "";
}

std::string RunJoinIteration(std::mt19937& rng, bool verbose, JoinStats* stats,
                             JoinTrace* trace) {
  Gen g(rng);
  JoinTrace local;
  JoinTrace& t = (trace != nullptr) ? *trace : local;

  t.setup.emplace_back(kFactDdl);
  t.setup.emplace_back(kDimDdl);
  std::vector<FactRow> facts;
  std::vector<DimRow> dims;
  // ~10% of iterations run a large round: 9000..17000 fact rows push the
  // planner past the parallel-join and parallel-probe thresholds (~8192 and
  // ~16384) that tiny tables never reach.
  const int large_roll = g.Pick(1, 100);
  const bool large = large_roll <= 10;
  const int64_t large_fn = (large_roll <= 3) ? 17000 : 9000;
  if (large) {
    const int64_t fn = large_fn;
    const int64_t dn = 12;
    t.setup.push_back(
        "INSERT INTO fact SELECT n, CASE WHEN MOD(n, 11) = 0 THEN NULL ELSE "
        "MOD(n, 7) END, MOD(n, 5) - 2 FROM UNNEST(GENERATE_SERIES(0, " +
        std::to_string(fn - 1) + ")) AS n;");
    t.setup.push_back(
        "INSERT INTO dim SELECT MOD(n, 6), CASE WHEN MOD(n, 2) = 0 THEN 'x' "
        "ELSE 'yy' END FROM UNNEST(GENERATE_SERIES(0, " +
        std::to_string(dn - 1) + ")) AS n;");
    facts.reserve(static_cast<size_t>(fn));
    for (int64_t i = 0; i < fn; ++i) {
      facts.push_back({i, i % 11 == 0 ? kNullRepr : i % 7, (i % 5) - 2});
    }
    dims.reserve(static_cast<size_t>(dn));
    for (int64_t i = 0; i < dn; ++i) {
      dims.push_back({i % 6, i % 2});
    }
  } else {
    const int fact_count = g.Pick(3, 8);
    for (int i = 0; i < fact_count; ++i) {
      FactRow r;
      r.u = i;
      r.k = g.Chance(20) ? kNullRepr : g.Pick(0, 3);
      r.a = g.Chance(25) ? kNullRepr : g.Pick(-3, 3);
      facts.push_back(r);
      t.setup.push_back("INSERT INTO fact VALUES (" + std::to_string(r.u) +
                        ", " + SqlInt(r.k) + ", " + SqlInt(r.a) + ");");
    }
    const int dim_count = g.Pick(2, 5);
    for (int i = 0; i < dim_count; ++i) {
      DimRow r;
      r.k = g.Chance(15) ? kNullRepr : g.Pick(0, 4);
      r.tag = g.Pick(0, 1);
      dims.push_back(r);
      t.setup.push_back("INSERT INTO dim VALUES (" + SqlInt(r.k) + ", " +
                        (r.tag == 0 ? "'x'" : "'yy'") + ");");
    }
  }
  // Hash map over dim for O(n+m) mirror evaluation on large rounds.
  std::multimap<int64_t, const DimRow*> dims_by_k;
  for (const DimRow& d : dims) {
    dims_by_k.emplace(d.k, &d);
  }

  // ScopedDb deletes the throwaway .db/.log pair when the iteration ends.
  ScopedDb db_owner("sql_join_fuzz");
  if (!db_owner) {
    return "";  // resource pressure: iteration skipped
  }
  Database& db = *db_owner;
  TransactionContext ctx = db.BeginContext();
  SqlEngine engine(db);
  std::string setup_error = RunJoinSetup(engine, ctx, t.setup);
  if (!setup_error.empty()) {
    return setup_error;
  }
  ctx = db.BeginContext();

  const int query_count = large ? g.Pick(1, 2) : g.Pick(2, 5);
  std::string report;
  for (int q = 0; q < query_count; ++q) {
    // Three-table chain: (fact <j1> dim d) <j2> dim d2.  Exercises join
    // ordering plus NULL-extended rows flowing into a second ON clause.
    if (!large && g.Chance(35)) {
      auto kw = [](int kind) {
        return kind == 0   ? "JOIN"
               : kind == 1 ? "LEFT JOIN"
               : kind == 2 ? "RIGHT JOIN"
                           : "FULL JOIN";
      };
      const int j1 = g.Pick(0, 3);
      const int j2 = g.Pick(0, 3);
      // on1 over (f,d); on2 can reference f, d, or d2.
      const int on1_kind = g.Chance(60) ? 0 : g.Pick(1, 2);
      static constexpr std::array<std::string_view, 6> kOps = {
          "=", "<>", "<", "<=", ">", ">="};
      const std::string on1_op =
          std::string(kOps[static_cast<size_t>(g.Pick(0, 5))]);
      std::string on1 = on1_kind == 0   ? "f.k = d.k"
                        : on1_kind == 1 ? "f.k " + on1_op + " d.k"
                                        : "f.a " + on1_op + " d.k";
      const int on2_kind = g.Pick(0, 3);  // 0 f.k=d2.k, 1 d.k=d2.k,
                                          // 2 f.a<cmp>d2.k, 3 d.k<cmp>d2.k
      const std::string on2_op =
          std::string(kOps[static_cast<size_t>(g.Pick(0, 5))]);
      std::string on2 = on2_kind == 0   ? "f.k = d2.k"
                        : on2_kind == 1 ? "d.k = d2.k"
                        : on2_kind == 2 ? "f.a " + on2_op + " d2.k"
                                        : "d.k " + on2_op + " d2.k";
      const int res2 =
          g.Chance(30) ? g.Pick(1, 2) : 0;  // d2.tag='x' / f.a<cmp>
      std::string res2_op;
      int64_t res2_const = 0;
      if (res2 == 1) {
        on2 += " AND d2.tag = 'x'";
      } else if (res2 == 2) {
        res2_op = std::string(kOps[static_cast<size_t>(g.Pick(0, 5))]);
        res2_const = g.Pick(-3, 3);
        on2 += " AND f.a " + res2_op + " " + std::to_string(res2_const);
      }
      std::vector<ProjCol> proj{{ProjCol::kFactU}};
      std::string proj_sql = "f.u";
      if (g.Chance(70)) {
        proj.push_back({ProjCol::kFactA});
        proj_sql += ", f.a";
      }
      if (g.Chance(60)) {
        proj.push_back({ProjCol::kDimTag});
        proj_sql += ", d.tag";
      }
      if (g.Chance(60)) {
        proj.push_back({ProjCol::kDim2Tag});
        proj_sql += ", d2.tag";
      }
      if (g.Chance(30)) {
        proj.push_back({ProjCol::kDim2K});
        proj_sql += ", d2.k";
      }
      std::string sql = "SELECT ";
      sql += proj_sql;
      sql += " FROM fact f ";
      sql += kw(j1);
      sql += " dim d ON ";
      sql += on1;
      sql += " ";
      sql += kw(j2);
      sql += " dim d2 ON ";
      sql += on2;
      sql += ";";

      auto num_cmp = [](int64_t l, const std::string& o, int64_t r) {
        if (l == kNullRepr || r == kNullRepr) {
          return false;
        }
        if (o == "=") {
          return l == r;
        }
        if (o == "<>") {
          return l != r;
        }
        if (o == "<") {
          return l < r;
        }
        if (o == "<=") {
          return l <= r;
        }
        if (o == ">") {
          return l > r;
        }
        return l >= r;
      };
      auto match1 = [&](const FactRow& f, const DimRow& d) {
        if (on1_kind == 0) {
          return num_cmp(f.k, "=", d.k);
        }
        return num_cmp(on1_kind == 1 ? f.k : f.a, on1_op, d.k);
      };
      struct StageRow {
        const FactRow* f;
        const DimRow* d;
      };
      auto match2 = [&](const StageRow& r, const DimRow& d2) {
        bool ok = false;
        switch (on2_kind) {
          case 0:
            ok = r.f != nullptr && num_cmp(r.f->k, "=", d2.k);
            break;
          case 1:
            ok = r.d != nullptr && num_cmp(r.d->k, "=", d2.k);
            break;
          case 2:
            ok = r.f != nullptr && num_cmp(r.f->a, on2_op, d2.k);
            break;
          default:
            ok = r.d != nullptr && num_cmp(r.d->k, on2_op, d2.k);
            break;
        }
        if (!ok) {
          return false;
        }
        if (res2 == 1) {
          return d2.tag == 0;
        }
        if (res2 == 2) {
          return r.f != nullptr && num_cmp(r.f->a, res2_op, res2_const);
        }
        return true;
      };
      const bool pl1 = j1 == 1 || j1 == 3;
      const bool pr1 = j1 == 2 || j1 == 3;
      const bool pl2 = j2 == 1 || j2 == 3;
      const bool pr2 = j2 == 2 || j2 == 3;
      std::vector<StageRow> s1;
      std::vector<bool> f_hit(facts.size(), false);
      std::vector<bool> d_hit(dims.size(), false);
      for (size_t i = 0; i < facts.size(); ++i) {
        for (size_t j = 0; j < dims.size(); ++j) {
          if (!match1(facts[i], dims[j])) {
            continue;
          }
          f_hit[i] = true;
          d_hit[j] = true;
          s1.push_back({&facts[i], &dims[j]});
        }
      }
      for (size_t i = 0; i < facts.size(); ++i) {
        if (!f_hit[i] && pl1) {
          s1.push_back({&facts[i], nullptr});
        }
      }
      for (size_t j = 0; j < dims.size(); ++j) {
        if (!d_hit[j] && pr1) {
          s1.push_back({nullptr, &dims[j]});
        }
      }
      std::vector<std::string> expected;
      std::vector<bool> d2_hit(dims.size(), false);
      auto emit = [&](const StageRow& r, const DimRow* d2) {
        std::string row;
        for (const ProjCol& c : proj) {
          row += FormatJoined(c, r.f, r.d, d2) + ",";
        }
        expected.push_back(row);
      };
      std::vector<bool> s1_hit(s1.size(), false);
      for (size_t i = 0; i < s1.size(); ++i) {
        for (size_t j = 0; j < dims.size(); ++j) {
          if (!match2(s1[i], dims[j])) {
            continue;
          }
          s1_hit[i] = true;
          d2_hit[j] = true;
          emit(s1[i], &dims[j]);
        }
      }
      for (size_t i = 0; i < s1.size(); ++i) {
        if (!s1_hit[i] && pl2) {
          emit(s1[i], nullptr);
        }
      }
      for (size_t j = 0; j < dims.size(); ++j) {
        if (!d2_hit[j] && pr2) {
          emit({.f = nullptr, .d = nullptr}, &dims[j]);
        }
      }
      std::sort(expected.begin(), expected.end());
      std::string error;
      auto got = RunQuery(db, ctx, sql, &error);
      if (!got.has_value()) {
        if (verbose) {
          std::cerr << "[join_fuzz][skip-chain] " << sql << " :: " << error
                    << "\n";
        }
        continue;
      }
      if (stats != nullptr) {
        ++stats->queries;
      }
      std::vector<std::string> actual;
      actual.reserve(got->size());
      for (const EngineRow& r : *got) {
        std::string row;
        // Compare every engine cell: truncating at proj.size() would hide a
        // regression that emits extra projection columns (the expected row
        // always has exactly proj.size() cells).
        for (size_t i = 0; i < r.cells.size(); ++i) {
          row += FormatEngineValue(r.At(i)) + ",";
        }
        actual.push_back(row);
      }
      std::sort(actual.begin(), actual.end());
      t.queries.push_back({sql, expected});
      if (actual != expected) {
        report += "[JOIN MISMATCH] " + sql + "\n";
        report += "  expected (" + std::to_string(expected.size()) + "):\n";
        for (const std::string& r : expected) {
          report += "    " + r + "\n";
        }
        report += "  actual (" + std::to_string(actual.size()) + "):\n";
        for (const std::string& r : actual) {
          report += "    " + r + "\n";
        }
      }
      continue;
    }
    // ---- join shape ----------------------------------------------------
    // kind: 0 INNER, 1 LEFT, 2 RIGHT, 3 FULL.  ON: equi on k, optionally
    // with an extra conjunct on either side, or a non-equi range predicate.
    const int join_kind = large ? g.Pick(0, 3) : g.Pick(0, 4);
    static const std::array<const char*, 5> kJoinKw = {
        "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "CROSS JOIN"};
    const char* join_kw = kJoinKw[static_cast<size_t>(join_kind)];
    int on_kind = join_kind == 4 ? 0 : (large ? g.Pick(0, 8) : g.Pick(0, 11));
    if (join_kind != 0 && on_kind >= 9) {
      on_kind = 0;  // keep OUTER-join ONs equi-based; non-equi outer ONs are
                    // rarer in the supported surface
    }
    // Extra conjunct parameters.
    static const std::array<const char*, 6> kOps = {"<",  "<=", ">",
                                                    ">=", "=",  "<>"};
    const char* fact_op = kOps[static_cast<size_t>(g.Pick(0, 5))];
    const int64_t fact_const = g.Pick(-3, 3);
    const int64_t dim_tag = g.Pick(0, 1);

    std::string on_sql;
    switch (on_kind) {
      case 6:
        on_sql = "f.k = d.k AND f.a " + std::string(fact_op) + " " +
                 std::to_string(fact_const);
        break;
      case 7:
        on_sql = std::string("f.k = d.k AND d.tag = '") +
                 (dim_tag == 0 ? "x" : "yy") + "'";
        break;
      case 8:
        on_sql = "f.k = d.k AND f.a " + std::string(fact_op) + " " +
                 std::to_string(fact_const) + " AND d.tag = '" +
                 (dim_tag == 0 ? "x" : "yy") + "'";
        break;
      case 9:
        on_sql = "f.a <= d.k";
        break;
      case 10:
        on_sql = "f.k " + std::string(fact_op) + " d.k";
        break;
      case 11:
        on_sql = "f.a " + std::string(fact_op) + " d.k";
        break;
      default:
        on_sql = "f.k = d.k";
        break;
    }

    auto cmp = [](int64_t l, const char* op, int64_t r) {
      if (op[0] == '<' && op[1] == '>') {
        return l != r;
      }
      switch (op[0]) {
        case '<':
          return op[1] == '=' ? l <= r : l < r;
        case '>':
          return op[1] == '=' ? l >= r : l > r;
        case '=':
          return l == r;
        default:
          return l != r;
      }
    };
    auto on_match = [&](const FactRow& f, const DimRow& d) {
      if (join_kind == 4) {
        return true;  // CROSS JOIN
      }
      if (on_kind == 9) {
        return f.a != kNullRepr && d.k != kNullRepr && f.a <= d.k;
      }
      if (on_kind >= 10) {
        const int64_t lhs = on_kind == 10 ? f.k : f.a;
        return lhs != kNullRepr && d.k != kNullRepr && cmp(lhs, fact_op, d.k);
      }
      if (f.k == kNullRepr || d.k == kNullRepr || f.k != d.k) {
        return false;
      }
      if ((on_kind == 6 || on_kind == 8) &&
          (f.a == kNullRepr || !cmp(f.a, fact_op, fact_const))) {
        return false;
      }
      if ((on_kind == 7 || on_kind == 8) && d.tag != dim_tag) {
        return false;
      }
      return true;
    };

    // Materialize the join result as (fact*, dim*) pairs, including the
    // null-extended rows of preserved sides.
    std::vector<std::pair<const FactRow*, const DimRow*>> joined;
    auto fact_matched = [&](const FactRow& f, std::vector<const DimRow*>* out) {
      out->clear();
      if (join_kind == 4 || on_kind >= 9) {
        for (const DimRow& d : dims) {
          if (on_match(f, d)) {
            out->push_back(&d);
          }
        }
      } else if (large) {
        auto range = dims_by_k.equal_range(f.k);
        for (auto it = range.first; it != range.second; ++it) {
          if (on_match(f, *it->second)) {
            out->push_back(it->second);
          }
        }
      } else {
        for (const DimRow& d : dims) {
          if (on_match(f, d)) {
            out->push_back(&d);
          }
        }
      }
      return !out->empty();
    };
    {
      std::vector<const DimRow*> hits;
      std::vector<bool> dim_hit(dims.size(), false);
      for (const FactRow& f : facts) {
        if (fact_matched(f, &hits)) {
          for (const DimRow* d : hits) {
            joined.emplace_back(&f, d);
            if (join_kind == 2 || join_kind == 3) {
              dim_hit[static_cast<size_t>(d - dims.data())] = true;
            }
          }
        } else if (join_kind == 1 || join_kind == 3) {
          joined.emplace_back(&f, nullptr);
        }
      }
      if (join_kind == 2 || join_kind == 3) {
        for (size_t i = 0; i < dims.size(); ++i) {
          if (!dim_hit[i]) {
            joined.emplace_back(nullptr, &dims[i]);
          }
        }
      }
    }
    // Plain equi-joins (on_kind <= 5 render as `f.k = d.k`) can equally be
    // spelled `USING (k)`: same join semantics, but the merged key column
    // coalesces and the key deduplicates out of `SELECT *`.  The raw
    // f.k/d.k projections stay valid either way.
    const bool use_using = join_kind != 4 && on_kind <= 5 && g.Chance(35);
    const std::string join_sql =
        join_kind == 4 ? "fact f CROSS JOIN dim d"
        : use_using ? "fact f " + std::string(join_kw) + " dim d USING (k)"
                    : "fact f " + std::string(join_kw) + " dim d ON " + on_sql;

    // ---- query shape ----------------------------------------------------
    // Large rounds stay on count-shaped probes to keep .test repros small.
    const int shape = large ? g.Pick(1, 6) : g.Pick(0, 9);
    std::string sql;
    std::vector<std::string> expected;
    switch (shape) {
      case 0: {  // plain projection + optional post-join WHERE
        std::vector<ProjCol> proj{{ProjCol::kFactU}};
        std::string proj_sql = "f.u";
        if (g.Chance(70)) {
          proj.push_back({ProjCol::kFactA});
          proj_sql += ", f.a";
        }
        if (g.Chance(60)) {
          proj.push_back({ProjCol::kDimTag});
          proj_sql += ", d.tag";
        }
        if (g.Chance(30)) {
          proj.push_back({ProjCol::kDimK});
          proj_sql += ", d.k";
        }
        if (use_using && g.Chance(50)) {
          // Bare `k` resolves to the merged (coalesced) USING column.
          proj.push_back({ProjCol::kMergedK});
          proj_sql += ", k";
        }
        const int filter = g.Pick(0, 2);
        sql = "SELECT ";
        sql += proj_sql;
        sql += " FROM ";
        sql += join_sql;
        if (filter == 1) {
          sql += " WHERE f.a IS NOT NULL";
        } else if (filter == 2) {
          sql += " WHERE f.k = 1";
        }
        sql += ";";
        for (const auto& [f, d] : joined) {
          if (filter == 1 && (f == nullptr || f->a == kNullRepr)) {
            continue;
          }
          if (filter == 2 && (f == nullptr || f->k != 1)) {
            continue;
          }
          std::string row;
          row.reserve(proj.size());
          for (const ProjCol& c : proj) {
            row += FormatJoined(c, f, d) + ",";
          }
          expected.push_back(row);
        }
        break;
      }
      case 1: {  // scalar aggregates over the joined multiset
        sql =
            "SELECT COUNT(*), COUNT(d.tag), COUNT(DISTINCT f.k), SUM(f.a),"
            " MIN(f.a), MAX(d.k) FROM " +
            join_sql + ";";
        int64_t cnt = 0, cnt_tag = 0;
        std::set<int64_t> distinct_k;
        int64_t sum = 0, mn = 0, mx = 0;
        bool any_a = false, any_dk = false;
        for (const auto& [f, d] : joined) {
          ++cnt;
          if (d != nullptr) {
            ++cnt_tag;
            if (d->k != kNullRepr) {
              mx = !any_dk || d->k > mx ? d->k : mx;
              any_dk = true;
            }
          }
          if (f != nullptr && f->a != kNullRepr) {
            sum += f->a;
            mn = !any_a || f->a < mn ? f->a : mn;
            any_a = true;
          }
          if (f != nullptr && f->k != kNullRepr) {
            distinct_k.insert(f->k);
          }
        }
        expected.push_back(Fmt(cnt) + "," + Fmt(cnt_tag) + "," +
                           Fmt(static_cast<int64_t>(distinct_k.size())) + "," +
                           (any_a ? Fmt(sum) : "NULL") + "," +
                           (any_a ? Fmt(mn) : "NULL") + "," +
                           (any_dk ? Fmt(mx) : "NULL") + ",");
        break;
      }
      case 2: {  // GROUP BY over a join column (+ HAVING)
        const bool by_tag = g.Chance(50);
        const int64_t having = g.Pick(1, 3);
        if (by_tag) {
          sql = "SELECT d.tag, COUNT(*) FROM " + join_sql +
                " GROUP BY d.tag HAVING COUNT(*) >= " + std::to_string(having) +
                ";";
          std::map<int64_t, int64_t> groups;
          for (const auto& [f, d] : joined) {
            ++groups[d == nullptr ? kNullRepr : d->tag];
          }
          for (const auto& [tag, c] : groups) {
            if (c >= having) {
              expected.push_back(FmtStr(tag) + "," + Fmt(c) + ",");
            }
          }
        } else {
          sql = "SELECT f.k, COUNT(*) FROM " + join_sql +
                " GROUP BY f.k HAVING COUNT(*) >= " + std::to_string(having) +
                ";";
          std::map<int64_t, int64_t> groups;
          for (const auto& [f, d] : joined) {
            ++groups[f == nullptr ? kNullRepr : f->k];
          }
          for (const auto& [k, c] : groups) {
            if (c >= having) {
              expected.push_back(Fmt(k) + "," + Fmt(c) + ",");
            }
          }
        }
        break;
      }
      case 3: {  // semi join via EXISTS, optionally with a dim-side conjunct
        const bool tag_conj = g.Chance(40);
        sql =
            "SELECT f.u FROM fact f WHERE EXISTS (SELECT 1 FROM dim d WHERE "
            "d.k = f.k" +
            (tag_conj ? std::string(" AND d.tag = '") +
                            (dim_tag == 0 ? "x" : "yy") + "'"
                      : "") +
            ") ORDER BY f.u;";
        for (const FactRow& f : facts) {
          bool found = false;
          auto range = dims_by_k.equal_range(f.k);
          for (auto it = range.first; it != range.second; ++it) {
            if (f.k != kNullRepr && (!tag_conj || it->second->tag == dim_tag)) {
              found = true;
              break;
            }
          }
          if (found) {
            expected.push_back(Fmt(f.u) + ",");
          }
        }
        break;
      }
      case 4: {  // anti join via NOT EXISTS
        const bool tag_conj = g.Chance(40);
        sql =
            "SELECT f.u FROM fact f WHERE NOT EXISTS (SELECT 1 FROM dim d "
            "WHERE d.k = f.k" +
            (tag_conj ? std::string(" AND d.tag = '") +
                            (dim_tag == 0 ? "x" : "yy") + "'"
                      : "") +
            ") ORDER BY f.u;";
        for (const FactRow& f : facts) {
          bool found = false;
          auto range = dims_by_k.equal_range(f.k);
          for (auto it = range.first; it != range.second; ++it) {
            if (f.k != kNullRepr && (!tag_conj || it->second->tag == dim_tag)) {
              found = true;
              break;
            }
          }
          if (!found) {
            expected.push_back(Fmt(f.u) + ",");
          }
        }
        break;
      }
      case 5: {  // IN subquery: NULL keys never emit (result is never TRUE)
        sql =
            "SELECT f.u FROM fact f WHERE f.k IN (SELECT k FROM dim) "
            "ORDER BY f.u;";
        for (const FactRow& f : facts) {
          if (f.k != kNullRepr && dims_by_k.contains(f.k)) {
            expected.push_back(Fmt(f.u) + ",");
          }
        }
        break;
      }
      case 6: {  // NOT IN: empty when the subquery can yield NULL
        sql =
            "SELECT f.u FROM fact f WHERE f.k NOT IN (SELECT k FROM dim) "
            "ORDER BY f.u;";
        bool dim_has_null = false;
        for (const DimRow& d : dims) {
          dim_has_null |= d.k == kNullRepr;
        }
        if (!dim_has_null) {
          for (const FactRow& f : facts) {
            if (f.k != kNullRepr && !dims_by_k.contains(f.k)) {
              expected.push_back(Fmt(f.u) + ",");
            }
          }
        }
        break;
      }
      case 7: {  // ORDER BY over all projected cols + LIMIT. The (u, k,
                 // tag) ordering is total on inner-equi output, so the
                 // boundary is deterministic.
        const int64_t lim = g.Pick(1, 6);
        const bool simple = join_kind == 0 && on_kind < 9;
        sql = "SELECT f.u, d.k, d.tag FROM " +
              (simple ? join_sql
                      : std::string("fact f JOIN dim d ON f.k = d.k")) +
              " ORDER BY f.u, d.k, d.tag LIMIT " + std::to_string(lim) + ";";
        std::vector<std::tuple<int64_t, int64_t, int64_t>> keyed;
        auto add_keyed = [&](const FactRow* f, const DimRow* d) {
          if (f != nullptr && d != nullptr) {
            keyed.emplace_back(f->u, d->k, d->tag);
          }
        };
        if (simple) {
          for (const auto& [f, d] : joined) {
            add_keyed(f, d);
          }
        } else {
          for (const FactRow& f : facts) {
            auto range = dims_by_k.equal_range(f.k);
            for (auto it = range.first; it != range.second; ++it) {
              if (f.k != kNullRepr) {
                add_keyed(&f, it->second);
              }
            }
          }
        }
        std::sort(keyed.begin(), keyed.end());
        for (size_t i = 0; i < keyed.size() && std::cmp_less(i, lim); ++i) {
          const auto& [u, k, tag] = keyed[i];
          expected.push_back(Fmt(u) + "," + Fmt(k) + "," + FmtStr(tag) + ",");
        }
        break;
      }
      case 8: {  // set operation over both base tables (NULL == NULL)
        static const std::array<const char*, 4> kSetOps = {
            "UNION ALL", "UNION DISTINCT", "INTERSECT DISTINCT",
            "EXCEPT DISTINCT"};
        const char* op = kSetOps[static_cast<size_t>(g.Pick(0, 3))];
        sql = "SELECT a FROM fact " + std::string(op) + " SELECT k FROM dim;";
        std::multiset<int64_t> left, right, out;
        for (const FactRow& f : facts) {
          left.insert(f.a);
        }
        for (const DimRow& d : dims) {
          right.insert(d.k);
        }
        if (std::string_view(op) == "UNION ALL") {  // UNION ALL
          out = left;
          out.insert(right.begin(), right.end());
        } else {
          std::set<int64_t> ls(left.begin(), left.end());
          std::set<int64_t> rs(right.begin(), right.end());
          std::set<int64_t> res;
          if (op[0] == 'U') {
            std::set_union(ls.begin(), ls.end(), rs.begin(), rs.end(),
                           std::inserter(res, res.begin()));
          } else if (op[0] == 'I') {
            std::set_intersection(ls.begin(), ls.end(), rs.begin(), rs.end(),
                                  std::inserter(res, res.begin()));
          } else {
            std::set_difference(ls.begin(), ls.end(), rs.begin(), rs.end(),
                                std::inserter(res, res.begin()));
          }
          out.insert(res.begin(), res.end());
        }
        for (int64_t v : out) {
          expected.push_back(Fmt(v) + ",");
        }
        break;
      }
      default: {  // CTE over a filtered dim, then a semi probe
        sql = "WITH xd AS (SELECT k FROM dim WHERE tag = '" +
              std::string(dim_tag == 0 ? "x" : "yy") +
              "') SELECT COUNT(*) FROM fact f WHERE f.k IN (SELECT k FROM "
              "xd);";
        int64_t cnt = 0;
        for (const FactRow& f : facts) {
          if (f.k == kNullRepr) {
            continue;
          }
          auto range = dims_by_k.equal_range(f.k);
          for (auto it = range.first; it != range.second; ++it) {
            if (it->second->tag == dim_tag) {
              ++cnt;
              break;
            }
          }
        }
        expected.push_back(Fmt(cnt) + ",");
        break;
      }
    }
    const bool ordered = sql.find(" ORDER BY ") != std::string::npos;
    if (!ordered) {
      std::sort(expected.begin(), expected.end());
    }

    std::string error;
    auto got = RunQuery(db, ctx, sql, &error);
    if (!got.has_value()) {
      if (error.starts_with("stream-error")) {
        report += "[JOIN MISMATCH] query aborted mid-stream: ";
        report += sql;
        report += "\n  ";
        report += error;
        report += "\n";
        return report;
      }
      if (verbose) {
        std::cerr << "[join_fuzz][skip-query] " << sql << " :: " << error
                  << "\n";
      }
      continue;
    }
    if (stats != nullptr) {
      ++stats->queries;
      stats->left_joins +=
          (join_kind == 1 || join_kind == 2 || join_kind == 3) ? 1 : 0;
      for (const FactRow& f : facts) {
        stats->null_key_rows += f.k == kNullRepr ? 1 : 0;
      }
    }
    std::vector<std::string> actual;
    actual.reserve(got->size());
    for (const EngineRow& r : *got) {
      std::string row;
      for (const Value& v : r.cells) {
        row += FormatEngineValue(v) + ",";
      }
      actual.push_back(row);
    }
    if (!ordered) {
      std::sort(actual.begin(), actual.end());
    }
    t.queries.push_back({sql, expected});
    if (actual == expected) {
      continue;
    }
    report += "[JOIN MISMATCH] " + sql + "\n";
    report += "  expected (" + std::to_string(expected.size()) + "):\n";
    for (const std::string& r : expected) {
      report += "    " + r + "\n";
    }
    report += "  actual (" + std::to_string(actual.size()) + "):\n";
    for (const std::string& r : actual) {
      report += "    " + r + "\n";
    }
    return report;  // first mismatch is enough; keep the session short
  }

  // On multi-super-block (`large`, 9,000-row) rounds, probe the 3 selectivity
  // patterns of the streaming grouped-join paths across 4,096-row LSTable
  // super-blocks:
  //   0: Pattern A (<5% sparse gather across block 0 & block 1 boundary)
  //   1: Pattern C (100% block 0) + Pattern B (~22% block 1) + 0% block 2
  //   2: Pattern B (>92% high-selectivity block 0) + Pattern C (100% block 1/2)
  if (large) {
    struct JoinSelProbe {
      std::string where_sql;
      int64_t u_lo;
      int64_t u_hi;
    };
    const std::array<JoinSelProbe, 3> kJoinSelProbes = {{
        {.where_sql = "f.u >= 4000 AND f.u < 4180", .u_lo = 4000, .u_hi = 4180},
        {.where_sql = "f.u < 5000", .u_lo = 0, .u_hi = 5000},
        {.where_sql = "f.u >= 300", .u_lo = 300, .u_hi = large_fn},
    }};
    for (const JoinSelProbe& sp : kJoinSelProbes) {
      const std::string sql =
          "SELECT d.tag, COUNT(*), SUM(f.a) FROM fact f JOIN dim d ON f.k = "
          "d.k WHERE " +
          sp.where_sql + " GROUP BY d.tag;";
      std::map<int64_t, std::pair<int64_t, int64_t>> groups;
      for (const FactRow& f : facts) {
        if (f.u < sp.u_lo || f.u >= sp.u_hi || f.k == kNullRepr) {
          continue;
        }
        auto range = dims_by_k.equal_range(f.k);
        for (auto it = range.first; it != range.second; ++it) {
          auto& [cnt, sum_a] = groups[it->second->tag];
          ++cnt;
          if (f.a != kNullRepr) {
            sum_a += f.a;
          }
        }
      }
      std::vector<std::string> expected;
      expected.reserve(groups.size());
      for (const auto& [tag, agg] : groups) {
        expected.push_back(FmtStr(tag) + "," + Fmt(agg.first) + "," +
                           Fmt(agg.second) + ",");
      }
      std::sort(expected.begin(), expected.end());
      std::string error;
      auto got = RunQuery(db, ctx, sql, &error);
      if (!got.has_value()) {
        report.append("[JOIN MISMATCH] selectivity probe failed: ")
            .append(sql)
            .append(" :: ")
            .append(error)
            .append("\n");
        return report;
      }
      std::vector<std::string> actual;
      actual.reserve(got->size());
      for (const EngineRow& r : *got) {
        std::string row;
        for (const Value& v : r.cells) {
          row += FormatEngineValue(v) + ",";
        }
        actual.push_back(row);
      }
      std::sort(actual.begin(), actual.end());
      t.queries.push_back({sql, expected});
      if (actual != expected) {
        report += "[JOIN MISMATCH] " + sql + "\n";
        report += "  expected (" + std::to_string(expected.size()) + "):\n";
        for (const std::string& r : expected) {
          report += "    " + r + "\n";
        }
        report += "  actual (" + std::to_string(actual.size()) + "):\n";
        for (const std::string& r : actual) {
          report += "    " + r + "\n";
        }
        return report;
      }
    }
  }

  // Also probe fused grouped-join + HAVING over MIN/MAX/SUM/COUNT and
  // IS NOT DISTINCT FROM NULL-safe equi-join + aggregation on every round.
  {
    const std::string h_sql =
        "SELECT d.tag, COUNT(*), MIN(f.a), MAX(f.u), SUM(f.a) FROM fact f "
        "JOIN dim d ON f.k = d.k GROUP BY d.tag HAVING MIN(f.a) >= -2 OR "
        "MAX(f.u) >= 0;";
    struct HAgg {
      int64_t cnt{0};
      int64_t min_a{0};
      bool any_a{false};
      int64_t max_u{0};
      bool any_u{false};
      int64_t sum_a{0};
    };
    std::map<int64_t, HAgg> h_groups;
    for (const FactRow& f : facts) {
      if (f.k == kNullRepr) {
        continue;
      }
      auto range = dims_by_k.equal_range(f.k);
      for (auto it = range.first; it != range.second; ++it) {
        HAgg& ag = h_groups[it->second->tag];
        ++ag.cnt;
        if (!ag.any_u || f.u > ag.max_u) {
          ag.max_u = f.u;
          ag.any_u = true;
        }
        if (f.a != kNullRepr) {
          ag.sum_a += f.a;
          if (!ag.any_a || f.a < ag.min_a) {
            ag.min_a = f.a;
            ag.any_a = true;
          }
        }
      }
    }
    std::vector<std::string> h_expected;
    h_expected.reserve(h_groups.size());
    for (const auto& [tag, ag] : h_groups) {
      const bool min_ok = ag.any_a && ag.min_a >= -2;
      const bool max_ok = ag.any_u && ag.max_u >= 0;
      if (min_ok || max_ok) {
        h_expected.push_back(FmtStr(tag) + "," + Fmt(ag.cnt) + "," +
                             (ag.any_a ? Fmt(ag.min_a) : "NULL") + "," +
                             (ag.any_u ? Fmt(ag.max_u) : "NULL") + "," +
                             (ag.any_a ? Fmt(ag.sum_a) : "NULL") + ",");
      }
    }
    std::sort(h_expected.begin(), h_expected.end());
    std::string error;
    if (auto got = RunQuery(db, ctx, h_sql, &error); got.has_value()) {
      std::vector<std::string> actual;
      for (const EngineRow& r : *got) {
        std::string row;
        row.reserve(r.cells.size());
        for (const Value& v : r.cells) {
          row += FormatEngineValue(v) + ",";
        }
        actual.push_back(row);
      }
      std::sort(actual.begin(), actual.end());
      t.queries.push_back({h_sql, h_expected});
      if (actual != h_expected) {
        report += "[JOIN MISMATCH] " + h_sql + "\n";
        report += "  expected (" + std::to_string(h_expected.size()) + "):\n";
        for (const std::string& r : h_expected) {
          report += "    " + r + "\n";
        }
        report += "  actual (" + std::to_string(actual.size()) + "):\n";
        for (const std::string& r : actual) {
          report += "    " + r + "\n";
        }
        return report;
      }
    }

    const std::string indf_sql =
        "SELECT f.k, COUNT(*), COUNT(d.tag), SUM(f.a) FROM fact f LEFT JOIN "
        "dim d ON f.k IS NOT DISTINCT FROM d.k GROUP BY f.k;";
    struct IndfAgg {
      int64_t cnt{0};
      int64_t cnt_tag{0};
      int64_t sum_a{0};
      bool any_a{false};
    };
    std::map<int64_t, IndfAgg> indf_groups;
    for (const FactRow& f : facts) {
      auto range = dims_by_k.equal_range(f.k);
      if (range.first == range.second) {
        IndfAgg& ag = indf_groups[f.k];
        ++ag.cnt;
        if (f.a != kNullRepr) {
          ag.sum_a += f.a;
          ag.any_a = true;
        }
      } else {
        for (auto it = range.first; it != range.second; ++it) {
          IndfAgg& ag = indf_groups[f.k];
          ++ag.cnt;
          ++ag.cnt_tag;
          if (f.a != kNullRepr) {
            ag.sum_a += f.a;
            ag.any_a = true;
          }
        }
      }
    }
    std::vector<std::string> indf_expected;
    indf_expected.reserve(indf_groups.size());
    for (const auto& [k, ag] : indf_groups) {
      indf_expected.push_back(Fmt(k) + "," + Fmt(ag.cnt) + "," +
                              Fmt(ag.cnt_tag) + "," +
                              (ag.any_a ? Fmt(ag.sum_a) : "NULL") + ",");
    }
    std::sort(indf_expected.begin(), indf_expected.end());
    if (auto got = RunQuery(db, ctx, indf_sql, &error); got.has_value()) {
      std::vector<std::string> actual;
      actual.reserve(got->size());
      for (const EngineRow& r : *got) {
        std::string row;
        for (const Value& v : r.cells) {
          row += FormatEngineValue(v) + ",";
        }
        actual.push_back(row);
      }
      std::sort(actual.begin(), actual.end());
      t.queries.push_back({indf_sql, indf_expected});
      if (actual != indf_expected) {
        report += "[JOIN MISMATCH] " + indf_sql + "\n";
        report +=
            "  expected (" + std::to_string(indf_expected.size()) + "):\n";
        for (const std::string& r : indf_expected) {
          report += "    " + r + "\n";
        }
        report += "  actual (" + std::to_string(actual.size()) + "):\n";
        for (const std::string& r : actual) {
          report += "    " + r + "\n";
        }
        return report;
      }
    }

    // Equi-LEFT JOIN with mixed COUNT(non-null left unique col) and
    // COUNT(nullable right col) (targeting 2026-11-10 audit High #3).
    const std::string left_cnt_sql =
        "SELECT f.k, COUNT(*), COUNT(f.u), COUNT(d.tag), SUM(f.a) FROM fact f "
        "LEFT JOIN dim d ON f.k = d.k GROUP BY f.k;";
    struct LeftCntAgg {
      int64_t cnt{0};
      int64_t cnt_u{0};
      int64_t cnt_tag{0};
      int64_t sum_a{0};
      bool any_a{false};
    };
    std::map<int64_t, LeftCntAgg> left_cnt_groups;
    for (const FactRow& f : facts) {
      auto range = (f.k == kNullRepr)
                       ? std::make_pair(dims_by_k.end(), dims_by_k.end())
                       : dims_by_k.equal_range(f.k);
      if (range.first == range.second) {
        LeftCntAgg& ag = left_cnt_groups[f.k];
        ++ag.cnt;
        ++ag.cnt_u;
        if (f.a != kNullRepr) {
          ag.sum_a += f.a;
          ag.any_a = true;
        }
      } else {
        for (auto it = range.first; it != range.second; ++it) {
          LeftCntAgg& ag = left_cnt_groups[f.k];
          ++ag.cnt;
          ++ag.cnt_u;
          ++ag.cnt_tag;
          if (f.a != kNullRepr) {
            ag.sum_a += f.a;
            ag.any_a = true;
          }
        }
      }
    }
    std::vector<std::string> left_cnt_expected;
    left_cnt_expected.reserve(left_cnt_groups.size());
    for (const auto& [k, ag] : left_cnt_groups) {
      left_cnt_expected.push_back(Fmt(k) + "," + Fmt(ag.cnt) + "," +
                                  Fmt(ag.cnt_u) + "," + Fmt(ag.cnt_tag) + "," +
                                  (ag.any_a ? Fmt(ag.sum_a) : "NULL") + ",");
    }
    std::sort(left_cnt_expected.begin(), left_cnt_expected.end());
    if (auto got = RunQuery(db, ctx, left_cnt_sql, &error); got.has_value()) {
      std::vector<std::string> actual;
      actual.reserve(got->size());
      for (const EngineRow& r : *got) {
        std::string row;
        for (const Value& v : r.cells) {
          row += FormatEngineValue(v) + ",";
        }
        actual.push_back(row);
      }
      std::sort(actual.begin(), actual.end());
      t.queries.push_back({left_cnt_sql, left_cnt_expected});
      if (actual != left_cnt_expected) {
        report += "[JOIN MISMATCH] " + left_cnt_sql + "\n";
        report +=
            "  expected (" + std::to_string(left_cnt_expected.size()) + "):\n";
        for (const std::string& r : left_cnt_expected) {
          report += "    " + r + "\n";
        }
        report += "  actual (" + std::to_string(actual.size()) + "):\n";
        for (const std::string& r : actual) {
          report += "    " + r + "\n";
        }
        return report;
      }
    }

    // Fused grouped-join 2^53 + 1 HAVING precision boundary, signed INT64
    // `uint64_val` alias, and case-insensitive HAVING alias probe
    // (targeting 2026-11-10 audit High #11, Medium #28, Medium #59).
    if (!large) {
      const std::string big_having_sql =
          "SELECT d.tag, SUM(f.a) AS uint64_val, "
          "SUM(CASE WHEN f.u >= 0 THEN 9007199254740993 ELSE 0 END) AS big_sum "
          "FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.tag "
          "HAVING Big_Sum > 9007199254740992;";
      struct BigAgg {
        int64_t cnt{0};
        int64_t sum_a{0};
        bool any_a{false};
      };
      std::map<int64_t, BigAgg> big_groups;
      for (const FactRow& f : facts) {
        if (f.k == kNullRepr) {
          continue;
        }
        auto range = dims_by_k.equal_range(f.k);
        for (auto it = range.first; it != range.second; ++it) {
          BigAgg& ag = big_groups[it->second->tag];
          ++ag.cnt;
          if (f.a != kNullRepr) {
            ag.sum_a += f.a;
            ag.any_a = true;
          }
        }
      }
      std::vector<std::string> big_expected;
      big_expected.reserve(big_groups.size());
      for (const auto& [tag, ag] : big_groups) {
        const int64_t big_sum =
            static_cast<int64_t>(ag.cnt) * 9007199254740993LL;
        if (big_sum > 9007199254740992LL) {
          big_expected.push_back(FmtStr(tag) + "," +
                                 (ag.any_a ? Fmt(ag.sum_a) : "NULL") + "," +
                                 Fmt(big_sum) + ",");
        }
      }
      std::sort(big_expected.begin(), big_expected.end());
      if (auto got = RunQuery(db, ctx, big_having_sql, &error);
          got.has_value()) {
        std::vector<std::string> actual;
        actual.reserve(got->size());
        for (const EngineRow& r : *got) {
          std::string row;
          for (const Value& v : r.cells) {
            row += FormatEngineValue(v) + ",";
          }
          actual.push_back(row);
        }
        std::sort(actual.begin(), actual.end());
        t.queries.push_back({big_having_sql, big_expected});
        if (actual != big_expected) {
          report += "[JOIN MISMATCH] " + big_having_sql + "\n";
          report +=
              "  expected (" + std::to_string(big_expected.size()) + "):\n";
          for (const std::string& r : big_expected) {
            report += "    " + r + "\n";
          }
          report += "  actual (" + std::to_string(actual.size()) + "):\n";
          for (const std::string& r : actual) {
            report += "    " + r + "\n";
          }
          return report;
        }
      }
    }
  }

  // Cross-mode / index-independence verification: build secondary covering
  // indexes on fact and dim, run ANALYZE, and re-verify every recorded query
  // under the default optimizer, relational fallback, Cascades grouped route,
  // and 512B disk-spill budget.
  // A silent index-creation failure would make the "indexed" modes run as
  // plain scans and mislabel the finding.  Fail loudly instead.
  if (!ApplyIndexSpec(db, ctx,
                      "CREATE INDEX idx_fact_k ON fact(k) INCLUDE(a);") ||
      (!large && !ApplyIndexSpec(
                     db, ctx, "CREATE UNIQUE INDEX idx_fact_u ON fact(u);")) ||
      !ApplyIndexSpec(db, ctx,
                      "CREATE INDEX idx_dim_k ON dim(k) INCLUDE(tag);")) {
    return {"[JOIN-INDEXED SETUP FAILED] could not create secondary indexes\n"};
  }
  for (const char* analyze_sql : {"ANALYZE fact;", "ANALYZE dim;"}) {
    // Statistics collection is part of the indexed-mode setup: a silent
    // failure would run the "indexed" verification with no statistics and
    // mislabel any resulting plan difference.
    auto analyze = engine.Execute(ctx, analyze_sql);
    if (!analyze.HasValue()) {
      return "[JOIN-INDEXED SETUP FAILED] ANALYZE failed: " +
             std::string(analyze.GetStatus().GetMessage()) + "\n";
    }
    try {
      analyze.Value().Drain();
    } catch (const std::exception& e) {
      return "[JOIN-INDEXED SETUP FAILED] ANALYZE stream exception: " +
             std::string(e.what()) + "\n";
    } catch (...) {
      return "[JOIN-INDEXED SETUP FAILED] ANALYZE stream exception\n";
    }
    if (analyze.Value().GetStatus() != Status::kSuccess) {
      return "[JOIN-INDEXED SETUP FAILED] ANALYZE stream failed: " +
             std::string(analyze.Value().GetStatus().GetMessage()) + "\n";
    }
  }
  if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
    return std::string("[JOIN-INDEXED SETUP FAILED] PreCommit: ") +
           pre.GetMessage() + "\n";
  }
  ctx = db.BeginContext();
  const char* prev_route =
      ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
  const std::string saved_route = (prev_route != nullptr) ? prev_route : "";
  const int num_modes = large ? 3 : 4;
  for (const QueryExpect& qe : t.queries) {
    for (int mode = 0; mode < num_modes; ++mode) {
      if (mode == 2) {
        platform::SetEnv("TINYLAMB_GROUPED_ROUTE", "cascades");
      } else if (prev_route != nullptr) {
        platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
      } else {
        platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
      }
      std::optional<ScopedQueryMemory> low_mem;
      if (mode == 3) {
        low_mem.emplace(512);
      }
      std::string error;
      auto got =
          RunQuery(db, ctx, qe.sql, &error, /*force_relational=*/mode == 1);
      if (!got.has_value()) {
        // An error that appears only in the indexed / relational / cascades /
        // spill mode is exactly what the index-independence oracle must catch;
        // silently skipping it hides the regression (and differs from replay).
        report += std::string("[JOIN-MODE ERROR] mode=") +
                  std::to_string(mode) + " " + qe.sql + "\n  " + error + "\n";
        continue;
      }
      std::vector<std::string> actual;
      actual.reserve(got->size());
      for (const EngineRow& r : *got) {
        std::string row;
        for (const Value& v : r.cells) {
          row += FormatEngineValue(v) + ",";
        }
        actual.push_back(row);
      }
      const bool ordered = qe.sql.find(" ORDER BY ") != std::string::npos;
      std::vector<std::string> expected = qe.expected;
      if (!ordered) {
        std::sort(actual.begin(), actual.end());
        std::sort(expected.begin(), expected.end());
      }
      if (actual != expected) {
        if (prev_route != nullptr) {
          platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
        } else {
          platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
        }
        static constexpr std::array<const char*, 4> kModeTags = {
            "[JOIN-INDEXED MISMATCH] ", "[JOIN-RELATIONAL MISMATCH] ",
            "[JOIN-CASCADES MISMATCH] ", "[JOIN-SPILL MISMATCH] "};
        report +=
            std::string(kModeTags[static_cast<size_t>(mode)]) + qe.sql + "\n";
        report += "  expected (" + std::to_string(expected.size()) + "):\n";
        for (const std::string& r : expected) {
          report += "    " + r + "\n";
        }
        report += "  actual (" + std::to_string(actual.size()) + "):\n";
        for (const std::string& r : actual) {
          report += "    " + r + "\n";
        }
        return report;
      }
    }
  }
  if (prev_route != nullptr) {
    platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
  } else {
    platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
  }
  if (report.empty() && ctx.txn_.PreCommit() == Status::kSuccess) {
    ctx = db.BeginContext();
    for (const char* tbl : {"fact", "dim"}) {
      if (const Status cmp =
              db.CompactTableToTlcs(ctx, tbl, /*write_checkpoint=*/false,
                                    /*refresh_statistics=*/false);
          cmp != Status::kSuccess) {
        return std::string("[JOIN-TLCS SETUP FAILED] CompactTableToTlcs(") +
               tbl + "): " + std::string(cmp.GetMessage()) + "\n";
      }
    }
    if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
      return "[JOIN-TLCS SETUP FAILED] PreCommit after TLCS compaction: " +
             std::string(pre.GetMessage()) + "\n";
    }
    ctx = db.BeginContext();
    for (const QueryExpect& qe : t.queries) {
      std::string error;
      auto got = RunQuery(db, ctx, qe.sql, &error, /*force_relational=*/false);
      if (!got.has_value()) {
        return "[JOIN-TLCS ERROR] " + qe.sql + "\n  " + error + "\n";
      }
      std::vector<std::string> actual;
      actual.reserve(got->size());
      for (const EngineRow& r : *got) {
        std::string row;
        for (const Value& v : r.cells) {
          row += FormatEngineValue(v) + ",";
        }
        actual.push_back(row);
      }
      const bool ordered = qe.sql.find(" ORDER BY ") != std::string::npos;
      std::vector<std::string> expected = qe.expected;
      if (!ordered) {
        std::sort(actual.begin(), actual.end());
        std::sort(expected.begin(), expected.end());
      }
      if (actual != expected) {
        report += "[JOIN-TLCS MISMATCH] " + qe.sql + "\n";
        report += "  expected (" + std::to_string(expected.size()) + "):\n";
        for (const std::string& r : expected) {
          report += "    " + r + "\n";
        }
        report += "  actual (" + std::to_string(actual.size()) + "):\n";
        for (const std::string& r : actual) {
          report += "    " + r + "\n";
        }
        return report;
      }
    }
  }
  return report;
}

std::string ReplayJoinTrace(const JoinTrace& trace, bool verbose) {
  if (trace.setup.empty()) {
    return "malformed trace: no setup";
  }
  ScopedDb db_owner("sql_join_replay");
  if (!db_owner) {
    // No query ran. Regression replay treats "" as "bug fixed", so returning
    // an empty report here made a quota-pressure skip a false green; surface
    // the skip as a diagnostic instead (generation uses its own ScopedDb and
    // is unaffected).
    return "replay skipped: could not create database (resource pressure)";
  }
  Database& db = *db_owner;
  TransactionContext ctx = db.BeginContext();
  SqlEngine engine(db);
  std::string setup_error = RunJoinSetup(engine, ctx, trace.setup);
  if (!setup_error.empty()) {
    return setup_error;
  }
  ctx = db.BeginContext();
  auto check_queries = [&](bool force_relational,
                           const char* tag) -> std::string {
    for (const QueryExpect& q : trace.queries) {
      std::string error;
      auto got = RunQuery(db, ctx, q.sql, &error, force_relational);
      if (!got.has_value()) {
        return "query failed: " + q.sql + " :: " + error;
      }
      std::vector<std::string> actual;
      actual.reserve(got->size());
      for (const EngineRow& r : *got) {
        std::string row;
        for (const Value& v : r.cells) {
          row += FormatEngineValue(v) + ",";
        }
        actual.push_back(row);
      }
      const bool ordered = q.sql.find(" ORDER BY ") != std::string::npos;
      if (!ordered) {
        std::sort(actual.begin(), actual.end());
      }
      std::vector<std::string> expected = q.expected;
      if (!ordered) {
        std::sort(expected.begin(), expected.end());
      }
      if (actual != expected) {
        std::string report = std::string(tag) + " " + q.sql + "\n";
        report.reserve(report.size() + expected.size() + actual.size());
        report += "  expected:\n";
        for (const std::string& r : expected) {
          report += "    " + r + "\n";
        }
        report += "  actual:\n";
        for (const std::string& r : actual) {
          report += "    " + r + "\n";
        }
        return report;
      }
      if (verbose) {
        std::cerr << "[join_fuzz][replay-ok] " << q.sql << "\n";
      }
    }
    return "";
  };
  if (std::string rep = check_queries(false, "[JOIN REPLAY MISMATCH]");
      !rep.empty()) {
    return rep;
  }
  if (!ApplyIndexSpec(db, ctx,
                      "CREATE INDEX idx_fact_k ON fact(k) INCLUDE(a);") ||
      (trace.setup.size() > 4 &&
       !ApplyIndexSpec(db, ctx,
                       "CREATE UNIQUE INDEX idx_fact_u ON fact(u);")) ||
      !ApplyIndexSpec(db, ctx,
                      "CREATE INDEX idx_dim_k ON dim(k) INCLUDE(tag);")) {
    return {"[JOIN-INDEXED SETUP FAILED] could not create secondary indexes\n"};
  }
  for (const char* analyze_sql : {"ANALYZE fact;", "ANALYZE dim;"}) {
    // Statistics collection is part of the indexed-mode setup: a silent
    // failure would run the "indexed" verification with no statistics and
    // mislabel any resulting plan difference.
    auto analyze = engine.Execute(ctx, analyze_sql);
    if (!analyze.HasValue()) {
      return "[JOIN-INDEXED SETUP FAILED] ANALYZE failed: " +
             std::string(analyze.GetStatus().GetMessage()) + "\n";
    }
    try {
      analyze.Value().Drain();
    } catch (const std::exception& e) {
      return "[JOIN-INDEXED SETUP FAILED] ANALYZE stream exception: " +
             std::string(e.what()) + "\n";
    } catch (...) {
      return "[JOIN-INDEXED SETUP FAILED] ANALYZE stream exception\n";
    }
    if (analyze.Value().GetStatus() != Status::kSuccess) {
      return "[JOIN-INDEXED SETUP FAILED] ANALYZE stream failed: " +
             std::string(analyze.Value().GetStatus().GetMessage()) + "\n";
    }
  }
  if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
    return "[JOIN-INDEXED SETUP FAILED] PreCommit: " +
           std::string(pre.GetMessage()) + "\n";
  }
  ctx = db.BeginContext();
  if (std::string rep = check_queries(false, "[JOIN-INDEXED REPLAY MISMATCH]");
      !rep.empty()) {
    return rep;
  }
  if (std::string rep =
          check_queries(true, "[JOIN-RELATIONAL REPLAY MISMATCH]");
      !rep.empty()) {
    return rep;
  }
  const char* prev_route =
      ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
  const std::string saved_route = (prev_route != nullptr) ? prev_route : "";
  platform::SetEnv("TINYLAMB_GROUPED_ROUTE", "cascades");
  std::string rep = check_queries(false, "[JOIN-CASCADES REPLAY MISMATCH]");
  if (prev_route != nullptr) {
    platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
  } else {
    platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
  }
  if (rep.empty() && trace.setup.size() > 4) {
    ScopedQueryMemory low_mem(512);
    rep = check_queries(false, "[JOIN-SPILL REPLAY MISMATCH]");
  }
  if (rep.empty() && ctx.txn_.PreCommit() == Status::kSuccess) {
    ctx = db.BeginContext();
    for (const char* tbl : {"fact", "dim"}) {
      if (const Status cmp =
              db.CompactTableToTlcs(ctx, tbl, /*write_checkpoint=*/false,
                                    /*refresh_statistics=*/false);
          cmp != Status::kSuccess) {
        return std::string("[JOIN-TLCS SETUP FAILED] CompactTableToTlcs(") +
               tbl + "): " + std::string(cmp.GetMessage()) + "\n";
      }
    }
    if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
      return "[JOIN-TLCS SETUP FAILED] PreCommit after TLCS compaction: " +
             std::string(pre.GetMessage()) + "\n";
    }
    ctx = db.BeginContext();
    rep = check_queries(false, "[JOIN-TLCS REPLAY MISMATCH]");
  }
  return rep;
}

std::string SerializeJoinTest(uint64_t seed, const JoinTrace& trace,
                              const std::string& failure_summary) {
  std::string out = std::string(kTestHeader) + "\n";
  out.reserve(out.size() + trace.setup.size() + trace.queries.size() +
              failure_summary.size());
  out += "-- seed: " + std::to_string(seed) + "\n";
  for (const std::string& sql : trace.setup) {
    out += "-- setup: " + sql + "\n";
  }
  for (const QueryExpect& q : trace.queries) {
    out += "-- query: " + q.sql + "\n";
    for (const std::string& row : q.expected) {
      out += "-- expect: " + row + "\n";
    }
  }
  if (!failure_summary.empty()) {
    out += "-- failure: " + failure_summary + "\n";
  }
  return out;
}

bool ParseJoinTest(std::string_view text, uint64_t* seed, JoinTrace* trace,
                   std::string* failure_summary) {
  *seed = 0;
  *trace = JoinTrace{};
  failure_summary->clear();
  bool saw_header = false;
  size_t pos = 0;
  while (pos <= text.size()) {
    const size_t eol = text.find('\n', pos);
    std::string line(text.substr(pos, eol == std::string_view::npos
                                          ? std::string_view::npos
                                          : eol - pos));
    pos = (eol == std::string_view::npos) ? text.size() + 1 : eol + 1;
    if (!line.empty() && line.back() == '\r') {
      line.pop_back();
    }
    if (line.empty()) {
      continue;
    }
    if (line.starts_with("-- tinylamb-join-test")) {
      saw_header = true;
      continue;
    }
    auto consume = [&](const std::string& tag, std::string* value) {
      if (!line.starts_with(tag)) {
        return false;
      }
      *value = line.substr(tag.size());
      return true;
    };
    std::string value;
    if (consume("-- seed: ", &value)) {
      try {
        size_t used = 0;
        *seed = std::stoull(value, &used);
        if (used != value.size()) {
          return false;
        }
      } catch (const std::exception&) {
        return false;
      }
    } else if (consume("-- setup: ", &value)) {
      trace->setup.push_back(value);
    } else if (consume("-- query: ", &value)) {
      trace->queries.push_back({value, {}});
    } else if (consume("-- expect: ", &value)) {
      if (trace->queries.empty()) {
        return false;
      }
      trace->queries.back().expected.push_back(value);
    } else if (consume("-- failure: ", &value)) {
      *failure_summary = value;
    } else {
      return false;
    }
  }
  return saw_header && !trace->setup.empty() && !trace->queries.empty();
}

void JoinFuzzTry(const uint8_t* data, size_t size, bool verbose) {
  uint64_t seed = 0x2b3e6af1c97d4b8bULL;
  for (size_t i = 0; i < size; ++i) {
    seed = (seed * 257) + data[i] + 1;
  }
  std::seed_seq seq{static_cast<uint32_t>(seed),
                    static_cast<uint32_t>(seed >> 32)};
  std::mt19937 rng(seq);
  JoinTrace trace;
  std::string report = RunJoinIteration(rng, verbose, nullptr, &trace);
  if (report.empty()) {
    return;
  }
  // Verify the serialized form reproduces, then persist and abort.
  const std::string text = SerializeJoinTest(
      seed, trace,
      FormatFuzzFailureSummary("auto-generated by sql_join_fuzzer", report));
  uint64_t parsed_seed = 0;
  JoinTrace parsed;
  std::string summary;
  std::string verify;
  if (!ParseJoinTest(text, &parsed_seed, &parsed, &summary)) {
    verify = "internal error: serialized join test does not parse";
  } else {
    verify = ReplayJoinTrace(parsed, false);
    if (verify.empty()) {
      verify = MakeFlakyVerify(
          "internal error: serialized join replay holds (flaky)");
    }
  }
  const std::string path =
      "sql_join_fuzz-repro-" + std::to_string(seed) + ".test";
  EmitFuzzFinding("sql_join_fuzz", seed, path, text, report, verify);
}

}  // namespace tinylamb
