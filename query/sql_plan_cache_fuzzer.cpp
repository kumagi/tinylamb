/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_plan_cache_fuzzer.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <optional>
#include <random>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/platform/random.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "query/plan_cache.hpp"
#include "query/scoped_db_fuzzer_util.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"

namespace tinylamb {
namespace {

constexpr const char* kTestHeader = "-- tinylamb-plancache-test v2";
constexpr int64_t kNullRepr = INT64_MIN;

class Gen {
 public:
  explicit Gen(std::mt19937& rng) : rng_(rng) {}
  int Pick(int lo, int hi) { return platform::UniformInt<int>(rng_, lo, hi); }
  bool Chance(int percent) { return Pick(1, 100) <= percent; }

 private:
  std::mt19937& rng_;
};

// Mirror row of t(u, k, a).
struct MRow {
  int64_t u{0};
  int64_t k{0};
  int64_t a{kNullRepr};
};

std::string Fmt(const Value& v) {
  if (v.IsNull()) {
    return "NULL";
  }
  return "|" + v.AsString() + "|";
}
std::string FmtInt(int64_t v) {
  return v == kNullRepr ? "NULL" : "|" + std::to_string(v) + "|";
}

std::optional<std::vector<std::vector<Value>>> RunQuery(Database& db,
                                                        TransactionContext& ctx,
                                                        const std::string& sql,
                                                        std::string* error) {
  SqlEngine engine(db);
  StatusOr<QueryResult> result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    *error = engine.LastError();
    return std::nullopt;
  }
  std::vector<std::vector<Value>> rows;
  Row row;
  // Next()/Drain() can escape an exception through the transitional
  // EXC-SHIM boundary; record it so a cache mismatch report is preserved.
  try {
    // Row::Size() is the serialized byte size and label counts can diverge
    // from row width on malformed inputs; iterate the row's own cells.
    while (result.Value().Next(&row)) {
      std::vector<Value> cells;
      cells.reserve(row.values_.size());
      for (size_t i = 0; i < row.values_.size(); ++i) {
        cells.push_back(row[i]);
      }
      rows.push_back(std::move(cells));
    }
    // Lazy result: a mid-stream error would silently truncate the rows that
    // the four-way plan-cache differential compares — surface it.
    if (result.Value().GetStatus() != Status::kSuccess) {
      *error = "stream-error: " + result.Value().GetStatus().GetMessage();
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

bool RunSql(Database& db, TransactionContext& ctx, const std::string& sql) {
  SqlEngine engine(db);
  StatusOr<QueryResult> result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    return false;
  }
  // QueryResults are lazy: drain or the DML never lands.
  result.Value().Drain();
  return result.Value().GetStatus() == Status::kSuccess;
}

std::vector<std::string> FormatQueryRows(
    const std::vector<std::vector<Value>>& rows) {
  std::vector<std::string> out;
  out.reserve(rows.size());
  for (const auto& cells : rows) {
    std::string row;
    for (const Value& v : cells) {
      row += Fmt(v) + ",";
    }
    out.push_back(std::move(row));
  }
  std::sort(out.begin(), out.end());
  return out;
}

std::vector<std::vector<std::string>> FormatRows(
    const std::vector<std::vector<std::vector<Value>>>& per_query_rows) {
  std::vector<std::vector<std::string>> out;
  out.reserve(per_query_rows.size());
  for (const auto& rows : per_query_rows) {
    out.push_back(FormatQueryRows(rows));
  }
  return out;
}

// The mirror's answer for each query over the given rows (parallel to queries).
std::vector<std::vector<std::string>> MirrorAnswers(
    const std::vector<MRow>& rows, const std::vector<std::string>& queries) {
  std::vector<std::vector<std::string>> out;
  out.reserve(queries.size());
  for (const std::string& q : queries) {
    std::vector<std::string> q_out;
    std::vector<MRow> selected;
    for (const MRow& r : rows) {
      bool keep = true;
      // The generated queries only use these predicate shapes.
      if (const size_t at = q.find("u < "); at != std::string::npos) {
        const std::string tail = q.substr(at + 4);
        size_t used = 0;
        try {
          const int64_t bound = std::stoll(tail, &used);
          keep = keep && used > 0 && r.u < bound;
        } catch (const std::exception&) {
          keep = false;
        }
      }
      if (const size_t at = q.find("k = "); at != std::string::npos) {
        const size_t pos = at + 4;
        const size_t last = q.find_first_not_of("-0123456789", pos);
        const std::string token = last == std::string::npos
                                      ? q.substr(pos)
                                      : q.substr(pos, last - pos);
        try {
          keep = keep && r.k == std::stoll(token);
        } catch (const std::exception&) {
          keep = false;
        }
      }
      if (q.find("a IS NULL") != std::string::npos) {
        keep = keep && r.a == kNullRepr;
      }
      if (const size_t at = q.find("a > "); at != std::string::npos) {
        const size_t pos = at + 4;
        const size_t last = q.find_first_not_of("-0123456789", pos);
        const std::string token = last == std::string::npos
                                      ? q.substr(pos)
                                      : q.substr(pos, last - pos);
        try {
          keep = keep && r.a != kNullRepr && r.a > std::stoll(token);
        } catch (const std::exception&) {
          keep = false;
        }
      }
      if (keep) {
        selected.push_back(r);
      }
    }
    if (q.find("COUNT(*)") != std::string::npos) {
      q_out.push_back(FmtInt(static_cast<int64_t>(selected.size())) + ",");
      out.push_back(std::move(q_out));
      continue;
    }
    for (const MRow& r : selected) {
      std::string row;
      if (q.find("SELECT u, a") != std::string::npos) {
        row = FmtInt(r.u) + "," + FmtInt(r.a) + ",";
      } else {
        row = FmtInt(r.u) + ",";
      }
      q_out.push_back(std::move(row));
    }
    std::sort(q_out.begin(), q_out.end());
    out.push_back(std::move(q_out));
  }
  return out;
}

constexpr const char* kDdl = "CREATE TABLE t (u INT64, k INT64, a INT64);";

// Executes the setup script on a throwaway ScopedDb database (the scope
// deletes the .db/.log files when the iteration ends).  Returns false if the
// engine rejected anything; `*disk_space_error` is set when host volume
// pressure (ENOSPC / NoSpace) caused the failure so callers skip instead of
// recording a bogus finding.
bool BuildDatabase(const std::vector<std::string>& setup, ScopedDb* out,
                   bool* disk_space_error = nullptr,
                   std::string* error_detail = nullptr) {
  if (disk_space_error != nullptr) {
    *disk_space_error = false;
  }
  if (out == nullptr || !*out) {
    if (out != nullptr) {
      const Status& st = out->last_reopen_status();
      const std::string text = ToString(st);
      if (st == Status::kNoSpace || IsHostDiskSpaceError(text)) {
        if (disk_space_error != nullptr) {
          *disk_space_error = true;
        }
      }
      if (error_detail != nullptr) {
        *error_detail = text;
      }
    }
    return false;
  }
  TransactionContext ctx = (*out)->BeginContext();
  for (const std::string& sql : setup) {
    if (!RunSql(**out, ctx, sql)) {
      return false;
    }
  }
  // A failed commit (e.g. WAL write error under disk pressure) leaves the
  // tables empty; reporting mirror mismatches against that state would be a
  // false positive, so skip the iteration instead.
  const Status commit_status = ctx.txn_.PreCommit();
  if (commit_status != Status::kSuccess) {
    const std::string text = ToString(commit_status);
    if (commit_status == Status::kNoSpace || IsHostDiskSpaceError(text)) {
      if (disk_space_error != nullptr) {
        *disk_space_error = true;
      }
    }
    if (error_detail != nullptr) {
      *error_detail = text;
    }
    return false;
  }
  return true;
}

std::vector<std::vector<std::vector<Value>>> ExecuteAll(
    Database& db, const std::vector<std::string>& queries, bool* ok) {
  TransactionContext ctx = db.BeginContext();
  std::vector<std::vector<std::vector<Value>>> per_query;
  per_query.reserve(queries.size());
  for (const std::string& q : queries) {
    std::string error;
    auto rows = RunQuery(db, ctx, q, &error);
    if (!rows.has_value()) {
      *ok = false;
      return per_query;
    }
    per_query.push_back(std::move(*rows));
  }
  *ok = true;
  return per_query;
}

std::string RunExtendedPspDifferential(Gen& g, Database& db, int* compared) {
  const auto clear_caches = [] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  };
  const ScopeExit cleanup(clear_caches);

  {
    TransactionContext ctx = db.BeginContext();
    if (!RunSql(db, ctx, "CREATE TABLE d (id INT64, k INT64, tag INT64);")) {
      return "";
    }
    std::string ins = "INSERT INTO d VALUES ";
    for (int i = 0; i < 40; ++i) {
      if (i > 0) ins += ", ";
      const int k = (i < 34) ? 0 : (1 + (i % 3));
      const int tag = g.Pick(0, 3);
      ins += "(" + std::to_string(i) + ", " + std::to_string(k) + ", " +
             std::to_string(tag) + ")";
    }
    ins += ";";
    if (!RunSql(db, ctx, ins) || !RunSql(db, ctx, "ANALYZE t;") ||
        !RunSql(db, ctx, "ANALYZE d;") ||
        ctx.txn_.PreCommit() != Status::kSuccess) {
      return "";
    }
  }

  const int lo = g.Pick(0, 12);
  const int hi = g.Pick(0, 12);
  const int k1 = g.Pick(1, 3);
  const int k2 = g.Pick(1, 3);
  const int tag1 = g.Pick(0, 3);
  const int tag2 = g.Pick(0, 3);
  const int hav1 = g.Pick(1, 4);
  const int hav2 = g.Pick(1, 6);
  const std::vector<std::string> queries = {
      "SELECT u FROM t WHERE u BETWEEN " + std::to_string(lo) + " AND " +
          std::to_string(hi) + ";",
      "SELECT u FROM t WHERE u BETWEEN " + std::to_string(hi) + " AND " +
          std::to_string(lo) + ";",
      "SELECT u FROM t WHERE u BETWEEN " + std::to_string(lo) + " AND NULL;",
      "SELECT t.u, d.id FROM t JOIN d ON t.k = d.k WHERE d.k = 0;",
      "SELECT t.u, d.id FROM t JOIN d ON t.k = d.k WHERE d.k = " +
          std::to_string(k1) + ";",
      "SELECT t.u, d.id FROM t JOIN d ON t.k = d.k WHERE d.k = " +
          std::to_string(k2) + ";",
      "SELECT t.u, d.tag FROM t LEFT JOIN d ON t.k = d.k AND d.tag = " +
          std::to_string(tag1) + " WHERE t.u >= " + std::to_string(lo) + ";",
      "SELECT t.u, d.tag FROM t LEFT JOIN d ON t.k = d.k AND d.tag = " +
          std::to_string(tag2) + " WHERE t.u >= " + std::to_string(hi) + ";",
      "SELECT d1.id FROM d d1 JOIN d d2 ON d1.id = d2.id WHERE d1.k = " +
          std::to_string(k1) + " AND d2.k = 0;",
      "SELECT d1.id FROM d d1 JOIN d d2 ON d1.id = d2.id WHERE d1.k = " +
          std::to_string(k1) + " AND d2.k = " + std::to_string(k2) + ";",
      "SELECT d.tag, COUNT(*) AS c FROM d WHERE d.k = 0 GROUP BY d.tag "
      "HAVING COUNT(*) >= " +
          std::to_string(hav1) + ";",
      "SELECT d.tag, COUNT(*) AS c FROM d WHERE d.k = " + std::to_string(k1) +
          " GROUP BY d.tag HAVING COUNT(*) >= " + std::to_string(hav1) + ";",
      "SELECT d.tag, COUNT(*) AS c FROM d WHERE d.k = " + std::to_string(k2) +
          " GROUP BY d.tag HAVING COUNT(*) >= " + std::to_string(hav2) + ";",
  };

  clear_caches();
  bool warm_ok = false;
  const auto warm = ExecuteAll(db, queries, &warm_ok);
  if (!warm_ok || warm.size() != queries.size()) {
    return "[PLANCACHE PSP FUZZ] warm execution failed\n";
  }
  for (size_t i = 0; i < queries.size(); ++i) {
    clear_caches();
    TransactionContext ctx = db.BeginReadOnlyContext();
    std::string err;
    const auto cold = RunQuery(db, ctx, queries[i], &err);
    if (!cold.has_value()) {
      return "[PLANCACHE PSP FUZZ] cold execution failed: " + queries[i] +
             " (" + err + ")\n";
    }
    if (FormatQueryRows(warm[i]) != FormatQueryRows(*cold)) {
      return "[PLANCACHE PSP FUZZ MISMATCH] warm vs cold diverged: " +
             queries[i] + "\n";
    }
  }
  if (compared != nullptr) {
    *compared += static_cast<int>(queries.size());
  }
  return "";
}

}  // namespace

std::string RunPlanCacheIteration(std::mt19937& rng, bool verbose,
                                  PlanCacheFuzzStats* stats,
                                  PlanCacheTrace* trace) {
  Gen g(rng);
  PlanCacheTrace local;
  PlanCacheTrace& t = (trace != nullptr) ? *trace : local;

  t.setup.emplace_back(kDdl);
  std::vector<MRow> mirror;
  const int row_count = g.Pick(6, 14);
  for (int i = 0; i < row_count; ++i) {
    MRow r;
    r.u = i;
    r.k = g.Pick(0, 3);
    r.a = g.Chance(25) ? kNullRepr : g.Pick(-3, 3);
    mirror.push_back(r);
    t.setup.push_back("INSERT INTO t VALUES (" + std::to_string(r.u) + ", " +
                      std::to_string(r.k) + ", " +
                      (r.a == kNullRepr ? "NULL" : std::to_string(r.a)) + ");");
  }

  // Query set: identical text in all phases so the cache hits.
  const int u_bound = g.Pick(3, 10);
  const int k_val = g.Pick(0, 3);
  const int a_bound = g.Pick(-2, 2);
  t.queries = {
      "SELECT u FROM t WHERE u < " + std::to_string(u_bound) + ";",
      "SELECT u, a FROM t WHERE k = " + std::to_string(k_val) + ";",
      "SELECT COUNT(*) FROM t WHERE a IS NULL;",
      "SELECT u FROM t WHERE k = " + std::to_string(k_val) + " AND a > " +
          std::to_string(a_bound) + ";",
  };

  // Mutations drift the data after the cache is warm.
  const int mut_count = g.Pick(1, 4);
  int subq_mutations = 0;
  for (int i = 0; i < mut_count; ++i) {
    switch (g.Pick(subq_mutations == 0 ? -2 : 0, 2)) {
      case -1: {
        // `SET a = a + (SELECT MIN(k) ...)` folded at prepare time on the
        // warm cache: a later replay must not reuse the old fold (Bug 57).
        const int pick = g.Pick(0, 3);
        std::optional<int64_t> scalar;
        for (const MRow& r : mirror) {
          if (r.k == pick) {
            scalar = r.k;
          }
        }
        for (MRow& r : mirror) {
          if (!scalar.has_value() || r.a == kNullRepr) {
            r.a = kNullRepr;
          } else {
            r.a += *scalar;
          }
        }
        t.mutations.push_back(
            "UPDATE t SET a = a + (SELECT MIN(k) FROM t "
            "WHERE k = " +
            std::to_string(pick) + ");");
        ++subq_mutations;
        break;
      }
      case -2: {
        // `WHERE k = ANY (SELECT u-100 FROM t WHERE u >= 100)` folds to a
        // constant membership set over the mutation-inserted rows.
        std::unordered_set<int64_t> hit;
        for (const MRow& r : mirror) {
          if (r.u >= 100) {
            hit.insert(r.u - 100);
          }
        }
        for (MRow& r : mirror) {
          if (hit.contains(r.u)) {
            r.a = kNullRepr;
          }
        }
        t.mutations.emplace_back(
            "UPDATE t SET a = NULL WHERE t.u = ANY (SELECT u - 100 FROM t "
            "WHERE u >= 100);");
        ++subq_mutations;
        break;
      }
      case 0: {
        MRow r;
        r.u = 100 + i;
        r.k = g.Pick(0, 3);
        r.a = g.Chance(30) ? kNullRepr : g.Pick(-3, 3);
        mirror.push_back(r);
        t.mutations.push_back(
            "INSERT INTO t VALUES (" + std::to_string(r.u) + ", " +
            std::to_string(r.k) + ", " +
            (r.a == kNullRepr ? "NULL" : std::to_string(r.a)) + ");");
        break;
      }
      case 1: {
        const int64_t u_target = g.Pick(0, row_count - 1);
        for (MRow& r : mirror) {
          if (r.u == u_target) {
            r.a = g.Chance(30) ? kNullRepr : g.Pick(-3, 3);
            t.mutations.push_back(
                "UPDATE t SET a = " +
                std::string(r.a == kNullRepr ? "NULL" : std::to_string(r.a)) +
                " WHERE u = " + std::to_string(u_target) + ";");
          }
        }
        break;
      }
      default: {
        const int64_t u_target = 100 + g.Pick(0, mut_count - 1);
        auto it =
            std::remove_if(mirror.begin(), mirror.end(),
                           [&](const MRow& r) { return r.u == u_target; });
        if (it != mirror.end()) {
          mirror.erase(it, mirror.end());
          t.mutations.push_back(
              "DELETE FROM t WHERE u = " + std::to_string(u_target) + ";");
        }
        break;
      }
    }
  }

  // ---- Phase 1+2: fresh DB, miss then hit. ----
  ScopedDb db_a("sql_plancache_fuzz");
  bool setup_disk_space = false;
  std::string setup_err;
  if (!BuildDatabase(t.setup, &db_a, &setup_disk_space, &setup_err)) {
    if (setup_disk_space) {
      return "";
    }
    if (verbose) {
      std::cerr << "[plancache_fuzz][skip-setup] " << setup_err << "\n";
    }
    return "[PLANCACHE FUZZ SETUP ERROR] db_a" +
           (setup_err.empty() ? "" : (": " + setup_err));
  }
  bool ok = false;
  const auto phase1_before = PlanCacheStats().fills.load();
  const auto r1 = ExecuteAll(*db_a, t.queries, &ok);
  if (!ok) {
    if (verbose) {
      std::cerr << "[plancache_fuzz][skip-query]\n";
    }
    return "[PLANCACHE FUZZ QUERY ERROR] phase1";
  }
  if (PlanCacheStats().fills.load() == phase1_before) {
    return "[PLANCACHE FUZZ COVERAGE ERROR] phase1 observed no fills";
  }
  const auto phase2_before = PlanCacheStats().replays.load();
  const auto r2 = ExecuteAll(*db_a, t.queries, &ok);
  if (!ok) {
    return "[PLANCACHE FUZZ QUERY ERROR] phase2";
  }
  if (PlanCacheStats().replays.load() == phase2_before) {
    return "[PLANCACHE FUZZ COVERAGE ERROR] phase2 observed no replays";
  }

  // ---- Mutate (cache stays warm). ----
  {
    TransactionContext ctx = db_a->BeginContext();
    for (const std::string& m : t.mutations) {
      if (!RunSql(*db_a, ctx, m)) {
        return "[PLANCACHE FUZZ MUTATION ERROR] rejected on db_a: " + m;
      }
    }
    if (ctx.txn_.PreCommit() != Status::kSuccess) {
      return "[PLANCACHE FUZZ SETUP ERROR] mutation PreCommit";
    }
  }
  const auto phase3_before = PlanCacheStats().replays.load();
  const auto r3 = ExecuteAll(*db_a, t.queries, &ok);
  if (!ok) {
    return "[PLANCACHE FUZZ QUERY ERROR] phase3";
  }
  if (PlanCacheStats().replays.load() == phase3_before) {
    return "[PLANCACHE FUZZ COVERAGE ERROR] phase3 observed no replays";
  }

  // ---- Phase 4: fresh database, replayed script (all misses). ----
  std::vector<std::string> setup_b = t.setup;
  setup_b.insert(setup_b.end(), t.mutations.begin(), t.mutations.end());
  ScopedDb db_b("sql_plancache_fuzz");
  bool setup_b_disk_space = false;
  std::string setup_b_err;
  if (!BuildDatabase(setup_b, &db_b, &setup_b_disk_space, &setup_b_err)) {
    if (setup_b_disk_space) {
      return "";
    }
    return "[PLANCACHE FUZZ SETUP ERROR] db_b" +
           (setup_b_err.empty() ? "" : (": " + setup_b_err));
  }
  const auto phase4_before = PlanCacheStats().fills.load();
  const auto r4 = ExecuteAll(*db_b, t.queries, &ok);
  if (!ok) {
    return "[PLANCACHE FUZZ QUERY ERROR] phase4";
  }
  if (PlanCacheStats().fills.load() == phase4_before) {
    return "[PLANCACHE FUZZ COVERAGE ERROR] phase4 observed no fills";
  }

  const auto m1 = FormatRows(r1);
  const auto m2 = FormatRows(r2);
  const auto m3 = FormatRows(r3);
  const auto m4 = FormatRows(r4);
  const auto expected = MirrorAnswers(mirror, t.queries);

  if (stats != nullptr) {
    stats->queries_compared = static_cast<int>(t.queries.size()) * 4;
  }

  auto diff = [&](const std::vector<std::string>& a,
                  const std::vector<std::string>& b) {
    for (size_t i = 0; i < std::max(a.size(), b.size()); ++i) {
      const std::string ea = i < a.size() ? a[i] : "<missing>";
      const std::string eb = i < b.size() ? b[i] : "<missing>";
      if (ea != eb) {
        std::string first_diff;
        first_diff += "\n    first diff: [";
        first_diff += ea;
        first_diff += "] vs [";
        first_diff += eb;
        first_diff += "]";
        return first_diff;
      }
    }
    return std::string();
  };

  std::string report;
  for (size_t qi = 0; qi < t.queries.size(); ++qi) {
    if (m1[qi] != m2[qi]) {
      report += "[PLANCACHE MISMATCH] query[" + std::to_string(qi) +
                "] miss-vs-hit diverged: " + t.queries[qi] +
                diff(m1[qi], m2[qi]) + "\n";
    }
    if (m3[qi] != m4[qi]) {
      report += "[PLANCACHE MISMATCH] query[" + std::to_string(qi) +
                "] drifted-hit vs fresh-miss diverged: " + t.queries[qi] +
                diff(m3[qi], m4[qi]) + "\n";
    }
    if (m3[qi] != expected[qi]) {
      report += "[PLANCACHE MISMATCH] query[" + std::to_string(qi) +
                "] drifted results differ from mirror: " + t.queries[qi] +
                diff(m3[qi], expected[qi]) + "\n";
    }
  }
  if (!report.empty()) {
    for (const auto& query : t.queries) {
      report += "  query: " + query + "\n";
    }
    t.expected = expected;
    return report;
  }
  if (trace == nullptr) {
    int psp_compared = 0;
    std::string psp_report =
        RunExtendedPspDifferential(g, *db_a, &psp_compared);
    if (stats != nullptr) {
      stats->queries_compared += psp_compared;
    }
    if (!psp_report.empty()) {
      return psp_report;
    }
  }
  t.expected = expected;
  return "";
}

std::string ReplayPlanCacheTrace(const PlanCacheTrace& trace, bool verbose) {
  ScopedDb db_a("sql_plancache_replay");
  if (!BuildDatabase(trace.setup, &db_a)) {
    return "replay setup failed";
  }
  bool ok = false;
  // Replayed traces may come from an older corpus or a different cache
  // capacity/configuration, so some SQL may not produce a cache fill here
  // (for example, non-templatable statements or plans evicted immediately).
  // When replay does observe a fill, check that the later phases exercise the
  // cache; otherwise keep the result oracle below authoritative instead of
  // rejecting the trace for environment-dependent coverage.
  const auto phase1_before = PlanCacheStats().fills.load();
  const auto r1 = ExecuteAll(*db_a, trace.queries, &ok);
  if (!ok) {
    return "replay query failed";
  }
  const bool phase1_filled = PlanCacheStats().fills.load() > phase1_before;
  const auto phase2_before = PlanCacheStats().replays.load();
  const auto r2 = ExecuteAll(*db_a, trace.queries, &ok);
  if (!ok) {
    return "replay query failed (hit phase)";
  }
  if (phase1_filled && PlanCacheStats().replays.load() == phase2_before) {
    return "[PLANCACHE REPLAY COVERAGE ERROR] phase2 observed no replays";
  }
  {
    TransactionContext ctx = db_a->BeginContext();
    for (const std::string& m : trace.mutations) {
      if (!RunSql(*db_a, ctx, m)) {
        return "replay mutation failed: " + m;
      }
    }
    if (ctx.txn_.PreCommit() != Status::kSuccess) {
      return "replay mutation commit failed";
    }
  }
  const auto phase3_fills_before = PlanCacheStats().fills.load();
  const auto phase3_before = PlanCacheStats().replays.load();
  const auto r3 = ExecuteAll(*db_a, trace.queries, &ok);
  if (!ok) {
    return "replay query failed (drift phase)";
  }
  // A mutation that changes the data can invalidate a specialized plan and
  // make it refill (fills up, replays flat). That is a legitimate replan, not
  // a silent cache bypass, so either signal satisfies the coverage check.
  if (phase1_filled && PlanCacheStats().replays.load() == phase3_before &&
      PlanCacheStats().fills.load() == phase3_fills_before) {
    return "[PLANCACHE REPLAY COVERAGE ERROR] phase3 observed no replays";
  }
  std::vector<std::string> setup_b = trace.setup;
  setup_b.insert(setup_b.end(), trace.mutations.begin(), trace.mutations.end());
  ScopedDb db_b("sql_plancache_replay");
  if (!BuildDatabase(setup_b, &db_b)) {
    return "replay db_b setup failed";
  }
  const auto phase4_before = PlanCacheStats().fills.load();
  const auto r4 = ExecuteAll(*db_b, trace.queries, &ok);
  if (!ok) {
    return "replay query failed (fresh phase)";
  }
  if (phase1_filled && PlanCacheStats().fills.load() == phase4_before) {
    return "[PLANCACHE REPLAY COVERAGE ERROR] phase4 observed no fills";
  }

  const auto m1 = FormatRows(r1);
  const auto m2 = FormatRows(r2);
  const auto m3 = FormatRows(r3);
  const auto m4 = FormatRows(r4);
  std::vector<std::vector<std::string>> expected = trace.expected;
  expected.resize(trace.queries.size());
  for (auto& rows : expected) {
    std::sort(rows.begin(), rows.end());
  }
  if (m1 != m2 || m3 != m4 || m3 != expected) {
    std::string report = "[PLANCACHE REPLAY MISMATCH]\n";
    report +=
        "  miss-vs-hit equal: " + std::string(m1 == m2 ? "yes" : "NO") + "\n";
    report +=
        "  drift-hit-vs-fresh equal: " + std::string(m3 == m4 ? "yes" : "NO") +
        "\n";
    report +=
        "  mirror match: " + std::string(m3 == expected ? "yes" : "NO") + "\n";
    for (size_t qi = 0; qi < trace.queries.size(); ++qi) {
      if (m1[qi] != m2[qi] || m3[qi] != m4[qi] || m3[qi] != expected[qi]) {
        report += "  diverged query[" + std::to_string(qi) +
                  "]: " + trace.queries[qi] + "\n";
      }
    }
    return report;
  }
  if (verbose) {
    std::cerr << "[plancache_fuzz][replay-ok]\n";
  }
  return "";
}

std::string SerializePlanCacheTest(uint64_t seed, const PlanCacheTrace& trace,
                                   const std::string& failure_summary) {
  std::string out = std::string(kTestHeader) + "\n";
  out += "-- seed: " + std::to_string(seed) + "\n";
  for (const std::string& sql : trace.setup) {
    out += "-- setup: " + sql + "\n";
  }
  for (const std::string& sql : trace.queries) {
    out += "-- query: " + sql + "\n";
  }
  for (const std::string& sql : trace.mutations) {
    out += "-- mutation: " + sql + "\n";
  }
  for (size_t qi = 0; qi < trace.expected.size(); ++qi) {
    for (const std::string& row : trace.expected[qi]) {
      out += "-- expect[" + std::to_string(qi) + "]: " + row + "\n";
    }
  }
  if (!failure_summary.empty()) {
    out += "-- failure: " + failure_summary + "\n";
  }
  return out;
}

bool ParsePlanCacheTest(std::string_view text, uint64_t* seed,
                        PlanCacheTrace* trace, std::string* failure_summary) {
  *seed = 0;
  *trace = PlanCacheTrace{};
  failure_summary->clear();
  bool saw_header = false;
  bool saw_expect = false;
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
    if (line.starts_with("-- tinylamb-plancache-test")) {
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
      trace->queries.push_back(value);
    } else if (consume("-- mutation: ", &value)) {
      trace->mutations.push_back(value);
    } else if (line.starts_with("-- expect[")) {
      const size_t close = line.find("]: ", 10);
      if (close == std::string::npos || close == 10) {
        return false;
      }
      const std::string idx_str = line.substr(10, close - 10);
      for (const char ch : idx_str) {
        if (ch < '0' || ch > '9') {
          return false;
        }
      }
      size_t query_idx = 0;
      try {
        size_t used = 0;
        const unsigned long long parsed_idx = std::stoull(idx_str, &used);
        if (used != idx_str.size()) {
          return false;
        }
        query_idx = static_cast<size_t>(parsed_idx);
      } catch (const std::exception&) {
        return false;
      }
      if (query_idx >= trace->queries.size()) {
        return false;
      }
      if (trace->expected.size() < trace->queries.size()) {
        trace->expected.resize(trace->queries.size());
      }
      trace->expected[query_idx].push_back(line.substr(close + 3));
      saw_expect = true;
    } else if (consume("-- failure: ", &value)) {
      *failure_summary = value;
    } else {
      return false;
    }
  }
  // An empty query/expect pair would make replay compare zero rows and call
  // a corrupted regression file "fixed". Require a real test body.
  if (!saw_header || trace->setup.empty() || trace->queries.empty() ||
      !saw_expect) {
    return false;
  }
  if (trace->expected.size() < trace->queries.size()) {
    trace->expected.resize(trace->queries.size());
  }
  return true;
}

void PlanCacheFuzzTry(const uint8_t* data, size_t size, bool verbose) {
  uint64_t seed = 0x5deece66d1101ULL;
  for (size_t i = 0; i < size; ++i) {
    seed = (seed * 257) + data[i] + 1;
  }
  // T4453: the old `seed ^ (seed >> 32)` fold collapsed distinct 64-bit
  // seeds (e.g. {a,b} and {b,a} wordings) onto one 32-bit stream; seed_seq
  // consumes both halves so each fuzz seed drives its own sequence.
  std::seed_seq seq{static_cast<uint32_t>(seed),
                    static_cast<uint32_t>(seed >> 32)};
  std::mt19937 rng(seq);
  PlanCacheTrace trace;
  std::string report = RunPlanCacheIteration(rng, verbose, nullptr, &trace);
  if (report.empty()) {
    return;
  }
  const std::string text = SerializePlanCacheTest(
      seed, trace,
      FormatFuzzFailureSummary("auto-generated by sql_plan_cache_fuzzer",
                               report));
  uint64_t parsed_seed = 0;
  PlanCacheTrace parsed;
  std::string summary;
  std::string verify;
  if (!ParsePlanCacheTest(text, &parsed_seed, &parsed, &summary)) {
    verify = "internal error: serialized plancache test does not parse";
  } else {
    verify = ReplayPlanCacheTrace(parsed, false);
    if (verify.empty()) {
      verify = MakeFlakyVerify(
          "internal error: serialized plancache replay holds (flaky)");
    }
  }
  const std::string path =
      "sql_plancache_fuzz-repro-" + std::to_string(seed) + ".test";
  EmitFuzzFinding("sql_plancache_fuzz", seed, path, text, report, verify);
}

}  // namespace tinylamb
