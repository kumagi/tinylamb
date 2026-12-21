/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_aggregate_fuzzer.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/platform/extended_float.hpp"
#include "common/platform/process.hpp"
#include "common/platform/random.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/unwind_guard.hpp"
#include "database/database.hpp"
#include "executor/detail/query_memory.hpp"
#include "query/scoped_db_fuzzer_util.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

constexpr const char* kTestHeader = "-- tinylamb-aggregate-test v1";
constexpr int64_t kNullRepr = INT64_MIN;
constexpr std::array<std::string_view, 6> kCmpOps = {"=",  "!=", "<",
                                                     "<=", ">",  ">="};
// __int128 in a typedef position would trip -Wpedantic under the strict
// warning tier; the extension marker silences it at the single definition.
__extension__ typedef __int128 int128_t;

class Gen {
 public:
  explicit Gen(std::mt19937& rng) : rng_(rng) {}
  int Pick(int lo, int hi) { return platform::UniformInt<int>(rng_, lo, hi); }
  bool Chance(int percent) { return Pick(1, 100) <= percent; }

 private:
  std::mt19937& rng_;
};

// Mirror row of t(u, a, b, s, f).
struct MRow {
  int64_t u{0};
  int64_t a{kNullRepr};
  int64_t b{kNullRepr};
  int64_t s{kNullRepr};  // 0 = 'x', 1 = 'yy'
  double f{0.0};
  bool f_null{true};
};

std::string FmtInt(int64_t v) {
  return v == kNullRepr ? "NULL" : "|I:" + std::to_string(v) + "|";
}
std::string FmtStr(int64_t v) {
  if (v == kNullRepr) {
    return "NULL";
  }
  // Value::AsString keeps the quotes for VARCHAR cells.
  return v == 0 ? "|S:\"x\"|" : "|S:\"yy\"|";
}
std::string TypedValueBody(const Value& v) {
  const uint8_t tag = v.Collation();
  std::string prefix;
  switch (v.type) {
    case ValueType::kInt64:
      prefix = (tag == 3) ? "U" : "I";
      if (tag != 0 && tag != 3) {
        prefix += "/" + std::to_string(tag);
      }
      break;
    case ValueType::kDouble:
      prefix = "D";
      if (tag != 0) {
        prefix += "/" + std::to_string(tag);
      }
      break;
    case ValueType::kVarChar:
      prefix = "S";
      if (tag != 0) {
        prefix += "/" + std::to_string(tag);
      }
      break;
    case ValueType::kDate:
      prefix = "DATE";
      if (tag != 0) {
        prefix += "/" + std::to_string(tag);
      }
      break;
    case ValueType::kTimestamp:
      prefix = "TS";
      break;
    case ValueType::kDatetime:
      prefix = "DT";
      break;
    case ValueType::kTime:
      prefix = "TIME";
      break;
    case ValueType::kInterval:
      prefix = "IV";
      break;
    case ValueType::kNumeric:
      prefix = "NUM";
      if (tag != 0) {
        prefix += "/" + std::to_string(tag);
      }
      break;
    case ValueType::kBytes:
      prefix = "B";
      if (tag != 0) {
        prefix += "/" + std::to_string(tag);
      }
      break;
    case ValueType::kArray:
      prefix = "ARR";
      if (tag != 0) {
        prefix += "/" + std::to_string(tag);
      }
      break;
    case ValueType::kStruct:
      prefix = "STRUCT";
      if (tag != 0) {
        prefix += "/" + std::to_string(tag);
      }
      break;
    case ValueType::kNull:
      return "NULL";
  }
  return prefix + ":" + v.AsString();
}
std::string FmtEngine(const Value& v, bool typed = true) {
  if (v.IsNull()) {
    return "NULL";
  }
  return "|" + (typed ? TypedValueBody(v) : v.AsString()) + "|";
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
  // Next()/Drain() can still escape an exception through the transitional
  // EXC-SHIM boundary. These queries are always valid, so an exception is a
  // finding: record it as an error for the caller instead of letting the
  // libFuzzer process terminate before the mismatch is reported (same guard
  // as sql_join_fuzzer.cpp).
  try {
    while (result.Value().Next(&row)) {
      std::vector<Value> cells;
      cells.reserve(row.values_.size());
      for (size_t i = 0; i < row.values_.size(); ++i) {
        cells.push_back(row[i]);
      }
      rows.push_back(std::move(cells));
    }
    // QueryResult is lazy: a mid-stream error is not a rejected query but a
    // truncated result.  Generated SELECTs cannot legitimately fail, so mark
    // it distinctly — the caller reports instead of skipping.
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

constexpr const char* kDdl =
    "CREATE TABLE t (u INT64, a INT64, b INT64, s VARCHAR(8), f DOUBLE);";

std::vector<std::string> FormatRows(const std::vector<std::vector<Value>>& rows,
                                    bool typed = true) {
  std::vector<std::string> out;
  out.reserve(rows.size());
  for (const auto& cells : rows) {
    std::string row;
    for (const Value& v : cells) {
      row += FmtEngine(v, typed) + ",";
    }
    out.push_back(row);
  }
  std::sort(out.begin(), out.end());
  return out;
}

bool HasTypedExpect(const std::vector<std::string>& rows) {
  for (const std::string& row : rows) {
    size_t i = 0;
    while (i < row.size()) {
      if (row[i] == '|') {
        const size_t j = row.find('|', i + 1);
        if (j == std::string::npos) {
          break;
        }
        const std::string_view cell(row.data() + i + 1, j - i - 1);
        if (cell.starts_with("ANY{")) {
          return cell.find(':') != std::string_view::npos;
        }
        if (cell.starts_with("I:") || cell.starts_with("U:") ||
            cell.starts_with("D:") || cell.starts_with("S:") ||
            cell.starts_with("DATE:") || cell.starts_with("NUM:") ||
            cell.starts_with("B:") || cell.starts_with("ARR:") ||
            cell.starts_with("STRUCT:") || cell.starts_with("I/") ||
            cell.starts_with("D/") || cell.starts_with("S/")) {
          return true;
        }
        return false;
      }
      if (row.compare(i, 4, "NULL") == 0) {
        i += 4;
      } else {
        break;
      }
      if (i < row.size() && row[i] == ',') {
        ++i;
      }
    }
  }
  return true;
}

// DOUBLE sums differ in their last ulps depending on accumulation order
// (mirror sums rows sequentially; the engine folds partial-aggregate
// trees). A string-equal comparison would flag those as wrong results,
// so mismatch candidates get a numeric second look: cells are split on
// the "|...|," format, finite doubles compare with a relative epsilon,
// and rows are matched as a multiset.
bool CellAlmostEqual(const std::string& lhs, const std::string& rhs,
                     double row_scale = 1.0) {
  if (lhs == rhs) {
    return true;
  }
  if (rhs.starts_with("|ANY{") && rhs.ends_with("}|")) {
    if (lhs.size() < 3 || lhs.front() != '|' || lhs.back() != '|') {
      return false;
    }
    std::string_view choices(rhs);
    choices.remove_prefix(5);
    choices.remove_suffix(2);
    const std::string_view actual(lhs.data() + 1, lhs.size() - 2);
    while (!choices.empty()) {
      const size_t end = choices.find(';');
      if (end == std::string_view::npos) {
        return false;
      }
      if (choices.substr(0, end) == actual) {
        return true;
      }
      choices.remove_prefix(end + 1);
    }
    return false;
  }
  const auto is_typed_cell = [](const std::string& cell) {
    return cell.size() >= 4 && cell.front() == '|' && cell.back() == '|' &&
           cell.find(':') != std::string::npos;
  };
  if (is_typed_cell(lhs) || is_typed_cell(rhs)) {
    // Typed cells only permit relative-epsilon comparison between two DOUBLEs
    // with the exact same tag (`|D:...|`), so INT64<->DOUBLE or collation-tag
    // swaps are always flagged as mismatches.
    const auto parse_typed_double =
        [](const std::string& cell) -> std::optional<double> {
      if (!cell.starts_with("|D:") || cell.back() != '|' || cell.size() < 5) {
        return std::nullopt;
      }
      const std::string body = cell.substr(3, cell.size() - 4);
      size_t pos = 0;
      try {
        const double v = std::stod(body, &pos);
        if (pos != body.size() || !std::isfinite(v)) {
          return std::nullopt;
        }
        return v;
      } catch (...) {
        return std::nullopt;
      }
    };
    const std::optional<double> a = parse_typed_double(lhs);
    const std::optional<double> b = parse_typed_double(rhs);
    if (!a.has_value() || !b.has_value()) {
      return false;
    }
    const double scale = std::max({1.0, std::abs(*a), std::abs(*b), row_scale});
    return std::abs(*a - *b) <= 1e-9 * scale;
  }
  const auto parse_any = [](const std::string& cell,
                            bool* float_shaped) -> std::optional<double> {
    *float_shaped = false;
    if (cell.size() < 3 || cell.front() != '|' || cell.back() != '|') {
      return std::nullopt;
    }
    const std::string body = cell.substr(1, cell.size() - 2);
    if (body.empty() || body.front() == '"' || body.front() == 'A') {
      return std::nullopt;
    }
    const bool has_dot_or_exp = body.find_first_of("eE.") != std::string::npos;
    size_t pos = 0;
    try {
      const double v = std::stod(body, &pos);
      if (pos != body.size() || !std::isfinite(v)) {
        return std::nullopt;
      }
      // FormatDoubleShortest renders whole-number doubles such as 0.0 or
      // k * 1e17 (e.g. "200000000000000288") without '.' or 'e'. INT64
      // cells in this fuzzer lie either in [-25350, 25350] or near
      // ±INT64_MAX (~9.22e18), never in [1e15, 5e18].
      const double av = std::abs(v);
      *float_shaped = has_dot_or_exp || (av >= 1e15 && av <= 5e18);
      return v;
    } catch (...) {
      return std::nullopt;
    }
  };
  bool a_float = false;
  bool b_float = false;
  const std::optional<double> a = parse_any(lhs, &a_float);
  const std::optional<double> b = parse_any(rhs, &b_float);
  if (!a.has_value() || !b.has_value() || (!a_float && !b_float)) {
    return false;
  }
  const double scale = std::max({1.0, std::abs(*a), std::abs(*b), row_scale});
  return std::abs(*a - *b) <= 1e-9 * scale;
}

bool RowAlmostEqual(const std::string& lhs, const std::string& rhs) {
  // A formatted row is a run of "NULL," or "|body|," cells.
  const auto cells = [](const std::string& row) {
    std::vector<std::string> out;
    out.reserve(row.size());
    size_t i = 0;
    while (i < row.size()) {
      if (row[i] == '|') {
        const size_t j = row.find('|', i + 1);
        if (j == std::string::npos) {
          out.push_back(row.substr(i));
          break;
        }
        out.push_back(row.substr(i, j - i + 1));
        i = j + 1;
      } else if (row.compare(i, 4, "NULL") == 0) {
        out.emplace_back("NULL");
        i += 4;
      } else {
        out.push_back(row.substr(i));
        break;
      }
      if (i < row.size() && row[i] == ',') {
        ++i;
      }
    }
    return out;
  };
  const std::vector<std::string> a = cells(lhs);
  const std::vector<std::string> b = cells(rhs);
  if (a.size() != b.size()) {
    return false;
  }
  double row_scale = 1.0;
  const auto update_row_scale = [&](const std::string& cell) {
    if (cell.size() < 3 || cell.front() != '|' || cell.back() != '|') {
      return;
    }
    std::string body = cell.substr(1, cell.size() - 2);
    bool tagged_double = false;
    if (body.starts_with("D:")) {
      body = body.substr(2);
      tagged_double = true;
    }
    if (!tagged_double && body.find_first_of("eE.") == std::string::npos) {
      return;
    }
    size_t pos = 0;
    try {
      const double v = std::stod(body, &pos);
      if (pos == body.size() && std::isfinite(v)) {
        row_scale = std::max(row_scale, std::abs(v));
      }
    } catch (...) {
      return;
    }
  };
  for (size_t i = 0; i < a.size(); ++i) {
    update_row_scale(a[i]);
    update_row_scale(b[i]);
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (!CellAlmostEqual(a[i], b[i], row_scale)) {
      return false;
    }
  }
  return true;
}

bool RowsAlmostEqual(const std::vector<std::string>& actual,
                     const std::vector<std::string>& expected) {
  if (actual.size() != expected.size()) {
    return false;
  }
  std::vector<bool> used(expected.size(), false);
  for (const std::string& row : actual) {
    bool matched = false;
    for (size_t j = 0; j < expected.size(); ++j) {
      if (!used[j] && RowAlmostEqual(row, expected[j])) {
        used[j] = true;
        matched = true;
        break;
      }
    }
    if (!matched) {
      return false;
    }
  }
  return true;
}

// ---------------------------------------------------------------------------
// Mirror computation.
// ---------------------------------------------------------------------------

// Column selectors: 0 = a, 1 = b, 2 = s.
int64_t CellOf(const MRow& r, int col) {
  return col == 0 ? r.a : (col == 1 ? r.b : r.s);
}
bool IsStrCol(int col) { return col == 2; }
std::string ColName(int col) { return col == 0 ? "a" : (col == 1 ? "b" : "s"); }
std::string CellSql(int col, int64_t v) {
  if (v == kNullRepr) {
    return "NULL";
  }
  return IsStrCol(col) ? (v == 0 ? "'x'" : "'yy'") : std::to_string(v);
}
std::string GroupKey(int col, const MRow& r) { return FmtInt(CellOf(r, col)); }

// Column 3 is the DOUBLE column `f` (aggregates only; never a group key or
// a WPred target).
bool IsDblCol(int col) { return col == 3; }
std::string FmtDbl(double v) { return "|D:" + FormatDoubleShortest(v) + "|"; }

// Simple WHERE: comparisons / IS NULL over a, b, s, AND/OR/NOT depth 2.
struct WPred {
  enum class Kind { kCmp, kIsNull, kNot, kBin };
  Kind kind{Kind::kCmp};
  bool negated{false};
  std::string op{"="};
  int col{0};
  int64_t const_val{0};
  std::unique_ptr<WPred> left, right;

  [[nodiscard]] char Eval(const MRow& r) const {
    auto cmp = [](int64_t l, const std::string& o, int64_t rr, bool str) {
      if (l == kNullRepr || rr == kNullRepr) {
        return 'N';
      }
      const bool eq = l == rr;
      const bool lt = l < rr;
      char res = 0;
      if (o == "=") {
        res = eq ? 'T' : 'F';
      } else if (o == "!=") {
        res = !eq ? 'T' : 'F';
      } else if (o == "<") {
        res = lt ? 'T' : 'F';
      } else if (o == "<=") {
        res = (lt || eq) ? 'T' : 'F';
      } else if (o == ">") {
        res = (!lt && !eq) ? 'T' : 'F';
      } else {
        res = (!lt || eq) ? 'T' : 'F';
      }
      (void)str;
      return res;
    };
    switch (kind) {
      case Kind::kCmp:
        return cmp(CellOf(r, col), op, const_val, IsStrCol(col));
      case Kind::kIsNull: {
        const bool is_null = CellOf(r, col) == kNullRepr;
        return (negated ? !is_null : is_null) ? 'T' : 'F';
      }
      case Kind::kNot: {
        const char value = left->Eval(r);
        return value == 'T' ? 'F' : (value == 'F' ? 'T' : 'N');
      }
      case Kind::kBin: {
        const char l = left->Eval(r);
        const char rr = right->Eval(r);
        if (op == "AND") {
          if (l == 'F' || rr == 'F') {
            return 'F';
          }
          if (l == 'N' || rr == 'N') {
            return 'N';
          }
          return 'T';
        }
        if (l == 'T' || rr == 'T') {
          return 'T';
        }
        if (l == 'N' || rr == 'N') {
          return 'N';
        }
        return 'F';
      }
    }
    return 'N';
  }

  [[nodiscard]] std::string Render() const {
    switch (kind) {
      case Kind::kCmp: {
        return "(" + ColName(col) + " " + op + " " + CellSql(col, const_val) +
               ")";
      }
      case Kind::kIsNull:
        return "(" + ColName(col) + " IS " + (negated ? "NOT " : "") + "NULL)";
      case Kind::kNot:
        return "(NOT " + left->Render() + ")";
      case Kind::kBin:
        return "(" + left->Render() + " " + op + " " + right->Render() + ")";
    }
    return "TRUE";
  }
};
using WPredPtr = std::unique_ptr<WPred>;

WPredPtr GenWhere(Gen& g, int depth) {
  if (depth <= 0 || g.Chance(45)) {
    auto p = std::make_unique<WPred>();
    p->col = g.Pick(0, 2);
    if (g.Chance(35)) {
      p->kind = WPred::Kind::kIsNull;
      p->negated = g.Chance(50);
      return p;
    }
    p->kind = WPred::Kind::kCmp;
    p->op = std::string(kCmpOps[static_cast<size_t>(g.Pick(0, 5))]);
    p->const_val = IsStrCol(p->col) ? g.Pick(0, 1) : g.Pick(-2, 2);
    return p;
  }
  auto p = std::make_unique<WPred>();
  if (g.Pick(0, 3) == 3) {
    p->kind = WPred::Kind::kNot;
    p->left = GenWhere(g, depth - 1);
    return p;
  }
  p->kind = WPred::Kind::kBin;
  p->op = g.Chance(60) ? "AND" : "OR";
  p->left = GenWhere(g, depth - 1);
  p->right = GenWhere(g, depth - 1);
  return p;
}

struct AggSpec {
  std::string sql;  // "COUNT(*)", "SUM(a)", ...
  int col{0};       // argument column (-1 for COUNT(*))
  enum Kind {
    kCountStar,
    kCount,
    kSum,
    kMin,
    kMax,
    kAnyValue,
    kCountDistinct,
    kSumDistinct,
    kAvg,
    kAvgDistinct,
    kCountIf,
    kBitAnd,
    kBitOr,
    kBitXor,
    kLogicalAnd,
    kLogicalOr,
    kStringAgg,
    kArrayAgg,
    kVarPop,
    kVarSamp,
    kStddevPop,
    kStddevSamp
  } kind{kCountStar};
  // Optional inline-WHERE predicate (GoogleSQL `AGG(arg WHERE cond)`);
  // only rows evaluating TRUE feed the aggregate.
  std::shared_ptr<const WPred> filter{nullptr};
  WPredPtr cond{nullptr};  // kCountIf / kLogicalAnd / kLogicalOr only
  size_t where_pos{0};     // sql index where " WHERE cond" is inserted
  bool distinct{false};    // kArrayAgg only
  bool order_desc{false};  // inner ORDER BY u direction
  int inner_limit{0};      // inner LIMIT (0 = none)
  std::string delim{","};  // kStringAgg only
  // Optional HAVING MIN/MAX modifier: gates the group to rows whose
  // condition column equals the group's extremum (NULL conditions drop out).
  int having_col{-1};  // -1 = no modifier; otherwise int column index
  bool having_min{false};
};

// Rows of `input` satisfying the spec's inline-WHERE clause (all of them
// when unset), then gated by the HAVING MIN/MAX extremum when present.
std::vector<MRow> FilteredRows(const AggSpec& spec,
                               const std::vector<MRow>& input) {
  std::vector<MRow> out;
  out.reserve(input.size());
  for (const MRow& r : input) {
    if (!spec.filter || spec.filter->Eval(r) == 'T') {
      out.push_back(r);
    }
  }
  if (spec.having_col >= 0) {
    bool any = false;
    int64_t extremum = 0;
    for (const MRow& r : out) {
      const int64_t c = CellOf(r, spec.having_col);
      if (c == kNullRepr) {
        continue;
      }
      if (!any || (spec.having_min ? c < extremum : extremum < c)) {
        extremum = c;
        any = true;
      }
    }
    std::vector<MRow> gated;
    gated.reserve(out.size());
    for (const MRow& r : out) {
      if (any && CellOf(r, spec.having_col) == extremum) {
        gated.push_back(r);
      }
    }
    out = std::move(gated);
  }
  return out;
}

// FilteredRows plus the inner ORDER BY u [DESC] / LIMIT n modifiers.  Rows
// arrive in ascending u order, so DESC is a reversal; LIMIT then counts
// ordered rows.  STRING_AGG ignores NULL inputs *before* LIMIT (reference
// GoogleSQL: STRING_AGG(s ORDER BY u DESC LIMIT 3) over d,c,NULL,a is
// "d,c,a"). ARRAY_AGG keeps NULL elements, and DISTINCT counts each value
// once before LIMIT.
std::vector<MRow> PreparedRows(const AggSpec& spec,
                               const std::vector<MRow>& input) {
  std::vector<MRow> rows = FilteredRows(spec, input);
  if (spec.kind == AggSpec::Kind::kStringAgg) {
    std::erase_if(rows, [](const MRow& r) { return r.s == kNullRepr; });
  }
  if (spec.order_desc) {
    std::reverse(rows.begin(), rows.end());
  }
  if (spec.kind == AggSpec::Kind::kArrayAgg && spec.distinct) {
    std::unordered_set<int64_t> seen;
    seen.reserve(rows.size());
    std::erase_if(rows, [&](const MRow& row) {
      return !seen.insert(CellOf(row, spec.col)).second;
    });
    // DISTINCT orders by the aggregated value (see generation): ASC puts
    // NULL first, DESC puts it last (GoogleSQL default null ordering).
    std::stable_sort(
        rows.begin(), rows.end(), [&](const MRow& x, const MRow& y) {
          const int64_t vx = CellOf(x, spec.col);
          const int64_t vy = CellOf(y, spec.col);
          if (vx == vy) {
            return false;
          }
          if (vx == kNullRepr || vy == kNullRepr) {
            return spec.order_desc ? vy == kNullRepr : vx == kNullRepr;
          }
          return spec.order_desc ? vx > vy : vx < vy;
        });
  }
  if (spec.inner_limit > 0 &&
      rows.size() > static_cast<size_t>(spec.inner_limit)) {
    rows.resize(static_cast<size_t>(spec.inner_limit));
  }
  return rows;
}

// Numeric value of an aggregate over a group, when it is one (COUNT/SUM);
// used by the HAVING mirror.
std::optional<int64_t> AggNum(const AggSpec& spec,
                              const std::vector<MRow>& input) {
  const std::vector<MRow> rows = PreparedRows(spec, input);
  switch (spec.kind) {
    case AggSpec::Kind::kCountStar:
      return static_cast<int64_t>(rows.size());
    case AggSpec::Kind::kCount: {
      int64_t n = 0;
      for (const MRow& r : rows) {
        if (IsDblCol(spec.col) ? !r.f_null : CellOf(r, spec.col) != kNullRepr) {
          ++n;
        }
      }
      return n;
    }
    case AggSpec::Kind::kSum:
    case AggSpec::Kind::kSumDistinct: {
      if (IsDblCol(spec.col)) {
        return std::nullopt;  // double sums never feed HAVING comparisons
      }
      bool any = false;
      int128_t sum = 0;  // extremes must not UB the mirror
      std::vector<int64_t> seen;
      seen.reserve(rows.size());
      for (const MRow& r : rows) {
        const int64_t v = CellOf(r, spec.col);
        if (v == kNullRepr ||
            (spec.kind == AggSpec::Kind::kSumDistinct &&
             std::find(seen.begin(), seen.end(), v) != seen.end())) {
          continue;
        }
        seen.push_back(v);
        any = true;
        sum += v;
      }
      if (!any) {
        return std::nullopt;
      }
      // Out-of-int64 results are modeled as NULL: an engine that errors
      // skips the query anyway, and a wrapped result mismatches loudly.
      if (sum > INT64_MAX || sum < INT64_MIN) {
        return std::nullopt;
      }
      return static_cast<int64_t>(sum);
    }
    case AggSpec::Kind::kCountIf: {
      int64_t n = 0;
      for (const MRow& r : rows) {
        if (spec.cond->Eval(r) == 'T') {
          ++n;
        }
      }
      return n;
    }
    default:
      return std::nullopt;
  }
}

std::string ComputeAgg(const AggSpec& spec, const std::vector<MRow>& input) {
  const std::vector<MRow> rows = PreparedRows(spec, input);
  switch (spec.kind) {
    case AggSpec::Kind::kCountStar:
      return FmtInt(static_cast<int64_t>(rows.size()));
    case AggSpec::Kind::kCount: {
      int64_t n = 0;
      for (const MRow& r : rows) {
        if (IsDblCol(spec.col) ? !r.f_null : CellOf(r, spec.col) != kNullRepr) {
          ++n;
        }
      }
      return FmtInt(n);
    }
    case AggSpec::Kind::kCountIf: {
      int64_t n = 0;
      for (const MRow& r : rows) {
        if (spec.cond->Eval(r) == 'T') {
          ++n;
        }
      }
      return FmtInt(n);
    }
    case AggSpec::Kind::kSum:
    case AggSpec::Kind::kSumDistinct: {
      if (IsDblCol(spec.col)) {
        bool any = false;
        double sum = 0.0;
        std::vector<double> seen;
        seen.reserve(rows.size());
        for (const MRow& r : rows) {
          const double v = r.f;
          if (r.f_null ||
              (spec.kind == AggSpec::Kind::kSumDistinct &&
               std::find(seen.begin(), seen.end(), v) != seen.end())) {
            continue;
          }
          seen.push_back(v);
          any = true;
          sum += v;
        }
        return any ? FmtDbl(sum) : std::string("NULL");
      }
      const std::optional<int64_t> sum = AggNum(spec, rows);
      // INT64_MIN is a legitimate sum but collides with the kNullRepr
      // sentinel inside FmtInt; format past the sentinel here.
      return sum.has_value() ? "|I:" + std::to_string(*sum) + "|"
                             : std::string("NULL");
    }
    case AggSpec::Kind::kCountDistinct: {
      std::vector<int64_t> seen;
      seen.reserve(rows.size());
      for (const MRow& r : rows) {
        const int64_t v = CellOf(r, spec.col);
        if (v != kNullRepr &&
            std::find(seen.begin(), seen.end(), v) == seen.end()) {
          seen.push_back(v);
        }
      }
      return FmtInt(static_cast<int64_t>(seen.size()));
    }
    case AggSpec::Kind::kAnyValue: {
      // The generator uses INT64 and the strings "x" and "yy" here.
      // Record the group's eligible values for both live and replay checks.
      std::set<int64_t> candidates;
      for (const MRow& row : rows) {
        const int64_t value = CellOf(row, spec.col);
        if (value != kNullRepr) {
          candidates.insert(value);
        }
      }
      if (candidates.empty()) {
        return "NULL";
      }
      std::string cell = "|ANY{";
      for (int64_t value : candidates) {
        const auto formatted =
            IsStrCol(spec.col) ? FmtStr(value) : FmtInt(value);
        cell += formatted.substr(1, formatted.size() - 2) + ";";
      }
      return cell + "}|";
    }
    case AggSpec::Kind::kMin:
    case AggSpec::Kind::kMax: {
      if (IsDblCol(spec.col)) {
        bool any = false;
        double best = 0.0;
        for (const MRow& r : rows) {
          if (r.f_null) {
            continue;
          }
          const double v = r.f;
          if (!any) {
            best = v;
            any = true;
          } else if (spec.kind == AggSpec::Kind::kMin ? v < best : v > best) {
            best = v;
          }
        }
        return any ? FmtDbl(best) : std::string("NULL");
      }
      bool any = false;
      int64_t best = 0;
      for (const MRow& r : rows) {
        const int64_t v = CellOf(r, spec.col);
        if (v == kNullRepr) {
          continue;
        }
        if (!any) {
          best = v;
          any = true;
        } else if (spec.kind == AggSpec::Kind::kMin ? v < best : v > best) {
          best = v;
        }
      }
      return any ? (IsStrCol(spec.col) ? FmtStr(best) : FmtInt(best))
                 : std::string("NULL");
    }
    case AggSpec::Kind::kAvg:
    case AggSpec::Kind::kAvgDistinct: {
      // AVG yields DOUBLE: the engine accumulates in double, so huge sums
      // round rather than overflow-error like SUM(int64) does.
      double sum = 0;
      int64_t cnt = 0;
      std::vector<int64_t> seen;
      std::vector<double> fseen;
      seen.reserve(rows.size());
      fseen.reserve(rows.size());
      for (const MRow& r : rows) {
        if (IsDblCol(spec.col)) {
          const double v = r.f;
          if (r.f_null ||
              (spec.kind == AggSpec::Kind::kAvgDistinct &&
               std::find(fseen.begin(), fseen.end(), v) != fseen.end())) {
            continue;
          }
          fseen.push_back(v);
          sum += v;
          ++cnt;
          continue;
        }
        const int64_t v = CellOf(r, spec.col);
        if (v == kNullRepr ||
            (spec.kind == AggSpec::Kind::kAvgDistinct &&
             std::find(seen.begin(), seen.end(), v) != seen.end())) {
          continue;
        }
        seen.push_back(v);
        sum += static_cast<double>(v);
        ++cnt;
      }
      if (cnt == 0) {
        return {"NULL"};
      }
      return FmtDbl(sum / static_cast<double>(cnt));
    }
    case AggSpec::Kind::kBitAnd:
    case AggSpec::Kind::kBitOr:
    case AggSpec::Kind::kBitXor: {
      // NULLs are skipped; an all-NULL or empty group yields NULL.
      bool any = false;
      int64_t acc = 0;
      for (const MRow& r : rows) {
        const int64_t v = CellOf(r, spec.col);
        if (v == kNullRepr) {
          continue;
        }
        if (!any) {
          acc = v;
          any = true;
        } else if (spec.kind == AggSpec::Kind::kBitAnd) {
          acc &= v;
        } else if (spec.kind == AggSpec::Kind::kBitOr) {
          acc |= v;
        } else {
          acc ^= v;
        }
      }
      // XOR can legitimately yield INT64_MIN (== kNullRepr); format past
      // the sentinel like SUM does.
      return any ? "|I:" + std::to_string(acc) + "|" : std::string("NULL");
    }
    case AggSpec::Kind::kLogicalAnd:
    case AggSpec::Kind::kLogicalOr: {
      // NULL operands are ignored; no non-NULL input yields NULL.
      bool any = false;
      bool acc = spec.kind == AggSpec::Kind::kLogicalAnd;
      for (const MRow& r : rows) {
        const char v = spec.cond->Eval(r);
        if (v == 'N') {
          continue;
        }
        const bool b = v == 'T';
        if (!any) {
          acc = b;
          any = true;
        } else {
          acc =
              spec.kind == AggSpec::Kind::kLogicalAnd ? (acc && b) : (acc || b);
        }
      }
      return any ? FmtInt(acc ? 1 : 0) : std::string("NULL");
    }
    case AggSpec::Kind::kStringAgg: {
      // PreparedRows dropped NULL elements, then applied ORDER BY u [DESC]
      // and LIMIT.  Empty input yields NULL.
      int emitted = 0;
      std::string out;
      for (const MRow& r : rows) {
        if (r.s == kNullRepr) {
          continue;
        }
        if (emitted++ != 0) {
          out += spec.delim;
        }
        out += (r.s == 0 ? "x" : "yy");
      }
      if (emitted == 0) {
        return {"NULL"};
      }
      return {"|S:\"" + out + "\"|"};
    }
    case AggSpec::Kind::kArrayAgg: {
      int emitted = 0;
      std::string out;
      for (const MRow& r : rows) {
        const int64_t v = CellOf(r, spec.col);
        out += (emitted++ == 0 ? "" : ", ");
        out += (v == kNullRepr ? "NULL" : std::to_string(v));
      }
      if (emitted == 0) {
        return {"NULL"};
      }
      return {"|ARR:ARRAY<INT64>[" + out + "]|"};
    }
    case AggSpec::Kind::kVarPop:
    case AggSpec::Kind::kVarSamp:
    case AggSpec::Kind::kStddevPop:
    case AggSpec::Kind::kStddevSamp: {
      // Bit-exact mirror of the engine accumulator: ExtendedFloat sx/sxx.
      // Generation restricts the column to the small int domain so the
      // sums are exact regardless of morsel ordering.
      const bool samp = spec.kind == AggSpec::Kind::kVarSamp ||
                        spec.kind == AggSpec::Kind::kStddevSamp;
      platform::ExtendedFloat sx = 0.0, sxx = 0.0;
      int64_t n = 0;
      for (const MRow& r : rows) {
        const int64_t v = CellOf(r, spec.col);
        if (v == kNullRepr) {
          continue;
        }
        const auto x = static_cast<platform::ExtendedFloat>(v);
        sx += x;
        sxx += x * x;
        ++n;
      }
      if (n < (samp ? 2 : 1)) {
        return {"NULL"};
      }
      const platform::ExtendedFloat mean =
          sx / static_cast<platform::ExtendedFloat>(n);
      const platform::ExtendedFloat ssd =
          sxx - (static_cast<platform::ExtendedFloat>(n) * mean * mean);
      platform::ExtendedFloat res =
          ssd / static_cast<platform::ExtendedFloat>(samp ? n - 1 : n);
      if (spec.kind == AggSpec::Kind::kStddevPop ||
          spec.kind == AggSpec::Kind::kStddevSamp) {
        res = platform::Sqrt(res);
      }
      return FmtDbl(static_cast<double>(res));
    }
  }
  return "NULL";
}

}  // namespace

std::string RunAggregateIteration(std::mt19937& rng, bool verbose,
                                  AggStats* stats, AggTrace* trace) {
  Gen g(rng);
  AggTrace local;
  AggTrace& t = (trace != nullptr) ? *trace : local;

  t.setup.emplace_back(kDdl);
  t.setup.emplace_back(
      "CREATE TABLE pk_group (id INT64 PRIMARY KEY, payload INT64);");
  t.setup.emplace_back(
      "INSERT INTO pk_group VALUES "
      "(1, NULL), (2, -7), (3, 9);");
  std::vector<MRow> mirror;
  // ~12% of rounds cross the morsel/parallel-aggregation threshold; the
  // small-table domain (-3..3) is kept so group counts stay meaningful.
  // A subset of `large` rounds scale to ~33,000 rows to cross the 16,384 and
  // 32,768 parallel aggregation/filter thresholds without extra RNG draws.
  const bool large = g.Chance(12);
  const int raw_count = large ? g.Pick(8300, 8450) : g.Pick(5, 12);
  const int row_count =
      (large && raw_count >= 8410) ? (33000 + (raw_count - 8410)) : raw_count;
  // Per-column flag for INT64 extremes: VAR_*/STDDEV_* accumulation order
  // is only bit-exact when every term stays inside the long-double
  // mantissa, so those aggregates are generated only for extreme-free
  // columns.
  std::array<bool, 2> col_extreme{false, false};
  if (large) {
    // Single-statement UNNEST(GENERATE_SERIES(...)) setup for multi-block
    // tables (>2 full 4,096-row LSTable super-blocks): avoids 42 separate
    // parser round-trips while producing FOR-encoded integers and
    // dictionary-compressible DOUBLEs that exercise all LSTable layouts.
    t.setup.push_back(
        "INSERT INTO t SELECT n, "
        "CASE WHEN MOD(n, 11) = 0 THEN NULL ELSE MOD(n, 7) - 3 END, "
        "CASE WHEN MOD(n, 13) = 0 THEN NULL ELSE MOD(n, 5) - 2 END, "
        "CASE WHEN MOD(n, 17) = 0 THEN NULL WHEN MOD(n, 2) = 0 THEN 'x' ELSE "
        "'yy' END, "
        "CASE WHEN MOD(n, 19) = 0 THEN NULL WHEN MOD(n, 3) = 0 THEN 0.5 WHEN "
        "MOD(n, 3) = 1 THEN -1.5 ELSE 2.25 END "
        "FROM UNNEST(GENERATE_SERIES(0, " +
        std::to_string(row_count - 1) + ")) AS n;");
    mirror.reserve(static_cast<size_t>(row_count));
    for (int i = 0; i < row_count; ++i) {
      MRow r;
      r.u = i;
      r.a = (i % 11 == 0) ? kNullRepr : (i % 7) - 3;
      r.b = (i % 13 == 0) ? kNullRepr : (i % 5) - 2;
      r.s = (i % 17 == 0) ? kNullRepr : ((i % 2 == 0) ? 0 : 1);
      r.f_null = (i % 19 == 0);
      if (!r.f_null) {
        r.f = (i % 3 == 0) ? 0.5 : ((i % 3 == 1) ? -1.5 : 2.25);
      }
      mirror.push_back(r);
    }
  } else {
    for (int i = 0; i < row_count; ++i) {
      MRow r;
      r.u = i;
      r.a = g.Chance(25) ? kNullRepr : g.Pick(-3, 3);
      r.b = g.Chance(25) ? kNullRepr : g.Pick(-2, 2);
      // INT64 extremes stress SUM/running aggregates (never kNullRepr).
      if (g.Chance(8)) {
        r.a = g.Chance(50) ? INT64_MAX : INT64_MIN + 1;
        col_extreme[0] = true;
      }
      if (g.Chance(8)) {
        r.b = g.Chance(50) ? INT64_MAX : INT64_MIN + 1;
        col_extreme[1] = true;
      }
      r.s = g.Chance(15) ? kNullRepr : g.Pick(0, 1);
      r.f_null = g.Chance(25);
      if (!r.f_null) {
        static constexpr std::array<double, 10> kFPool = {
            0.5, -1.5, 2.25, -3.0, 100.5, 1e-300, 1e17, 3.7, -0.25, 7.0};
        r.f = g.Chance(8) ? 1e300 : kFPool[static_cast<size_t>(g.Pick(0, 9))];
      }
      mirror.push_back(r);
      const std::string tuple =
          "(" + std::to_string(r.u) + ", " + CellSql(0, r.a) + ", " +
          CellSql(1, r.b) + ", " + CellSql(2, r.s) + ", " +
          (r.f_null ? std::string("NULL") : FormatDoubleShortest(r.f)) + ")";
      t.setup.push_back("INSERT INTO t VALUES " + tuple + ";");
    }
  }

  // ScopedDb deletes the throwaway .db/.log pair when the iteration ends.
  ScopedDb db_owner("sql_aggregate_fuzz");
  if (!db_owner) {
    if (stats != nullptr) {
      ++stats->skipped;
    }
    return "";  // resource pressure: iteration skipped
  }
  Database& db = *db_owner;
  TransactionContext ctx = db.BeginContext();
  SqlEngine engine(db);
  const auto execute_fixture_sql = [&](std::string_view sql) -> Status {
    ASSIGN_OR_RETURN(QueryResult, result, engine.Execute(ctx, sql));
    // QueryResults are lazy: draining can surface a separate execution error.
    result.Drain();
    return result.GetStatus();
  };
  for (const std::string& sql : t.setup) {
    if (const Status status = execute_fixture_sql(sql);
        status != Status::kSuccess) {
      return "[AGG FUZZ SETUP ERROR] " + sql + ": " + status.GetMessage();
    }
  }
  // Commit setup so read-only queries can trigger lazy LSTableStore creation
  // (`GetOrBuildLSTableStore` requires an empty uncommitted WriteSet).
  if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
    return "[AGG FUZZ SETUP ERROR] PreCommit: " + std::string(pre.GetMessage());
  }
  ctx = db.BeginContext();

  std::string report;
  const std::string pk_group_sql =
      "SELECT id, payload, COUNT(*) FROM pk_group GROUP BY id, payload;";
  const std::vector<std::string> pk_group_expected = {
      "|I:1|,NULL,|I:1|,", "|I:2|,|I:-7|,|I:1|,", "|I:3|,|I:9|,|I:1|,"};
  t.queries.push_back({pk_group_sql, pk_group_expected});
  std::string pk_group_error;
  auto pk_group_actual = RunQuery(db, ctx, pk_group_sql, &pk_group_error);
  if (!pk_group_actual.has_value()) {
    report += "[AGGREGATE MISMATCH] primary-key GROUP BY failed: ";
    report += pk_group_error;
    report += "\n";
    return report;
  }
  const std::vector<std::string> pk_group_rows = FormatRows(*pk_group_actual);
  if (pk_group_rows != pk_group_expected) {
    report += "[AGGREGATE MISMATCH] " + pk_group_sql + "\n";
    report += "  expected:\n";
    for (const std::string& row : pk_group_expected) {
      report += "    " + row + "\n";
    }
    report += "  actual:\n";
    for (const std::string& row : pk_group_rows) {
      report += "    " + row + "\n";
    }
    return report;
  }
  if (stats != nullptr) {
    ++stats->primary_key_group_queries;
  }

  const int query_count = g.Pick(2, 5);
  for (int q = 0; q < query_count; ++q) {
    const bool window = !large && g.Chance(45);
    std::string sql;
    std::vector<std::string> expected;

    if (!window) {
      // GROUP BY query over 1-2 key columns (nullable), optionally with
      // DISTINCT aggregates and a HAVING over numeric aggregates.
      // Sometimes expressed as GROUPING SETS over 2-3 distinct subsets.
      std::vector<int> gcols{g.Pick(0, 2)};
      if (g.Chance(35)) {
        const int second = g.Pick(0, 2);
        if (second != gcols[0]) {
          gcols.push_back(second);
        }
      }
      // Explicit grouping sets (each a distinct subset of the output cols);
      // the first entry is the empty grouping set when enabled and picked.
      std::vector<std::vector<int>> gsets;
      const bool grouping_sets = g.Chance(30);
      std::vector<AggSpec> aggs;
      aggs.push_back({"COUNT(*)", -1, AggSpec::Kind::kCountStar});
      const int gcol0 = gcols[0];
      if (g.Chance(70)) {
        aggs.push_back({IsStrCol(gcol0) ? "COUNT(s)" : "COUNT(a)",
                        IsStrCol(gcol0) ? 2 : 0, AggSpec::Kind::kCount});
      }
      if (g.Chance(60)) {
        aggs.push_back({"SUM(a)", 0, AggSpec::Kind::kSum});
      }
      if (g.Chance(40)) {
        aggs.push_back(
            {"MIN(" + ColName(gcol0) + ")", gcol0, AggSpec::Kind::kMin});
      }
      if (g.Chance(40)) {
        aggs.push_back(
            {"MAX(" + ColName(gcol0) + ")", gcol0, AggSpec::Kind::kMax});
      }
      if (g.Chance(35)) {
        const int dcol = g.Pick(0, 2);
        aggs.push_back({"COUNT(DISTINCT " + ColName(dcol) + ")", dcol,
                        AggSpec::Kind::kCountDistinct});
      }
      if (g.Chance(25)) {
        aggs.push_back({"SUM(DISTINCT a)", 0, AggSpec::Kind::kSumDistinct});
      }
      if (g.Chance(40)) {
        aggs.push_back({"AVG(a)", 0, AggSpec::Kind::kAvg});
      }
      if (g.Chance(20)) {
        aggs.push_back({"AVG(DISTINCT a)", 0, AggSpec::Kind::kAvgDistinct});
      }
      // DOUBLE-column aggregates: float SUM/AVG/MIN/MAX exercise the double
      // accumulator path incl. extreme magnitudes (1e300) and NULLs.
      if (g.Chance(35)) {
        aggs.push_back({"SUM(f)", 3, AggSpec::Kind::kSum});
      }
      if (g.Chance(35)) {
        aggs.push_back({"AVG(f)", 3, AggSpec::Kind::kAvg});
      }
      if (g.Chance(25)) {
        const bool is_min = g.Chance(50);
        aggs.push_back({is_min ? "MIN(f)" : "MAX(f)", 3,
                        is_min ? AggSpec::Kind::kMin : AggSpec::Kind::kMax});
      }
      if (g.Chance(30)) {
        aggs.push_back({"COUNT(f)", 3, AggSpec::Kind::kCount});
      }
      if (g.Chance(30)) {
        const int acol = g.Pick(0, 2);
        aggs.push_back({"ANY_VALUE(" + ColName(acol) + ")", acol,
                        AggSpec::Kind::kAnyValue});
      }
      if (g.Chance(15)) {
        aggs.push_back({"AVG(DISTINCT f)", 3, AggSpec::Kind::kAvgDistinct});
      }
      if (g.Chance(15)) {
        aggs.push_back({"SUM(DISTINCT f)", 3, AggSpec::Kind::kSumDistinct});
      }
      if (g.Chance(30)) {
        AggSpec ci;
        ci.cond = GenWhere(g, 1);
        ci.sql = "COUNTIF(" + ci.cond->Render() + ")";
        ci.kind = AggSpec::Kind::kCountIf;
        aggs.push_back(std::move(ci));
      }
      if (g.Chance(30)) {
        // Bitwise aggregates over a nullable int column; NULLs skipped.
        const int bcol = g.Pick(0, 1);
        static constexpr std::array<const char*, 3> kBitFn = {
            "BIT_AND", "BIT_OR", "BIT_XOR"};
        static constexpr std::array<AggSpec::Kind, 3> kBitKind = {
            AggSpec::Kind::kBitAnd, AggSpec::Kind::kBitOr,
            AggSpec::Kind::kBitXor};
        const int pick = g.Pick(0, 2);
        aggs.push_back({std::string(kBitFn[static_cast<size_t>(pick)]) + "(" +
                            ColName(bcol) + ")",
                        bcol, kBitKind[static_cast<size_t>(pick)]});
      }
      if (g.Chance(30)) {
        // LOGICAL_AND/OR take a boolean expression; NULL operands are
        // ignored and all-NULL groups yield NULL.
        AggSpec la;
        la.cond = GenWhere(g, 1);
        la.kind = g.Chance(50) ? AggSpec::Kind::kLogicalAnd
                               : AggSpec::Kind::kLogicalOr;
        la.sql = (la.kind == AggSpec::Kind::kLogicalAnd ? "LOGICAL_AND("
                                                        : "LOGICAL_OR(") +
                 la.cond->Render() + ")";
        la.where_pos = la.sql.size() - 1;
        aggs.push_back(std::move(la));
      }
      if (g.Chance(30)) {
        // STRING_AGG ordered by u for determinism, with optional explicit
        // delimiter and inner LIMIT (which counts non-NULL elements).
        AggSpec sa;
        sa.kind = AggSpec::Kind::kStringAgg;
        sa.col = 2;
        sa.order_desc = g.Chance(25);
        sa.inner_limit = g.Chance(25) ? g.Pick(1, 3) : 0;
        const bool with_delim = g.Chance(70);
        sa.delim = with_delim && g.Chance(40) ? "-" : ",";
        std::string base = "STRING_AGG(s";
        if (with_delim) {
          base += ", '" + sa.delim + "'";
        }
        sa.where_pos = base.size();
        sa.sql =
            base + (sa.order_desc ? " ORDER BY u DESC" : " ORDER BY u") +
            (sa.inner_limit != 0 ? " LIMIT " + std::to_string(sa.inner_limit)
                                 : "") +
            ")";
        aggs.push_back(std::move(sa));
      }
      if (g.Chance(30)) {
        // ARRAY_AGG keeps NULL elements; DISTINCT collapses them to one.
        AggSpec aa;
        aa.kind = AggSpec::Kind::kArrayAgg;
        aa.col = g.Pick(0, 1);
        aa.distinct = g.Chance(35);
        aa.order_desc = g.Chance(25);
        aa.inner_limit = g.Chance(25) ? g.Pick(1, 3) : 0;
        std::string base =
            "ARRAY_AGG(" +
            (aa.distinct ? std::string("DISTINCT ") : std::string()) +
            ColName(aa.col);
        aa.where_pos = base.size();
        // GoogleSQL: with DISTINCT the inner ORDER BY may only name the
        // aggregated argument, so DISTINCT orders by the value itself.
        const std::string order_key =
            aa.distinct ? ColName(aa.col) : std::string("u");
        aa.sql = base;
        aa.sql += " ORDER BY ";
        aa.sql += order_key;
        aa.sql += aa.order_desc ? " DESC" : "";
        if (aa.inner_limit != 0) {
          aa.sql += " LIMIT ";
          aa.sql += std::to_string(aa.inner_limit);
        }
        aa.sql += ")";
        aggs.push_back(std::move(aa));
      }
      if (g.Chance(30)) {
        // VAR_*/STDDEV_* only over extreme-free int columns: the mirror
        // reproduces the long-double sx/sxx accumulator bit-exactly only
        // when every term stays inside its mantissa.
        std::vector<int> ok_cols;
        for (int c = 0; c < 2; ++c) {
          if (!col_extreme[static_cast<size_t>(c)]) {
            ok_cols.push_back(c);
          }
        }
        if (!ok_cols.empty()) {
          const int vcol = ok_cols[static_cast<size_t>(
              g.Pick(0, static_cast<int>(ok_cols.size()) - 1))];
          static constexpr std::array<const char*, 4> kVarFn = {
              "VAR_POP", "VAR_SAMP", "STDDEV_POP", "STDDEV_SAMP"};
          static constexpr std::array<AggSpec::Kind, 4> kVarKind = {
              AggSpec::Kind::kVarPop, AggSpec::Kind::kVarSamp,
              AggSpec::Kind::kStddevPop, AggSpec::Kind::kStddevSamp};
          const int pick = g.Pick(0, 3);
          aggs.push_back({std::string(kVarFn[static_cast<size_t>(pick)]) + "(" +
                              ColName(vcol) + ")",
                          vcol, kVarKind[static_cast<size_t>(pick)]});
        }
      }
      // Inline WHERE (GoogleSQL `AGG(arg WHERE cond)`) and HAVING MIN/MAX.
      // STRING_AGG and ARRAY_AGG supply any ORDER BY and LIMIT. Grammar order
      // is `AGG(arg [WHERE c] [HAVING {MIN|MAX} e] [ORDER BY ...] [LIMIT n])`,
      // so all insert at the same anchor: before ORDER BY/LIMIT when
      // `where_pos` marks one, else before the closing paren.
      for (AggSpec& spec : aggs) {
        size_t pos = spec.where_pos != 0 ? spec.where_pos : spec.sql.size() - 1;
        if (spec.kind != AggSpec::Kind::kCountIf && g.Chance(25)) {
          // COUNTIF already carries its own condition.
          WPredPtr f = GenWhere(g, 1);
          const std::string text = " WHERE " + f->Render();
          spec.sql.insert(pos, text);
          pos += text.size();
          spec.filter = std::shared_ptr<const WPred>(std::move(f));
        }
        // COUNT(*) has no argument to gate on; COUNTIF and LOGICAL_AND/OR
        // carry a predicate expression rather than a plain column argument.
        if (spec.kind != AggSpec::Kind::kCountStar &&
            spec.kind != AggSpec::Kind::kCountIf &&
            spec.kind != AggSpec::Kind::kLogicalAnd &&
            spec.kind != AggSpec::Kind::kLogicalOr && g.Chance(20)) {
          spec.having_col = g.Pick(0, 2);
          spec.having_min = g.Chance(50);
          const std::string text = std::string(" HAVING ") +
                                   (spec.having_min ? "MIN " : "MAX ") +
                                   ColName(spec.having_col);
          spec.sql.insert(pos, text);
        }
      }
      // HAVING: 1-2 conditions over numeric aggregates (COUNT(*)/SUM(a),
      // incl. IS [NOT] NULL for SUM over all-NULL groups), AND/OR joined.
      struct HavingCond {
        AggSpec spec;
        std::string op;  // "=", "<", ... or "IS NULL"/"IS NOT NULL"
        int64_t rhs{0};
      };
      std::vector<HavingCond> having;
      std::string having_join;
      if (g.Chance(40)) {
        const int ncond = g.Chance(40) ? 2 : 1;
        for (int i = 0; i < ncond; ++i) {
          HavingCond c;
          if (g.Chance(30)) {
            c.spec = {.sql = "SUM(a)", .col = 0, .kind = AggSpec::Kind::kSum};
            c.op = g.Chance(50) ? "IS NULL" : "IS NOT NULL";
          } else if (g.Chance(50)) {
            c.spec = {.sql = "COUNT(*)",
                      .col = -1,
                      .kind = AggSpec::Kind::kCountStar};
            c.op = std::string(kCmpOps[static_cast<size_t>(g.Pick(0, 5))]);
            c.rhs = g.Pick(0, 4);
          } else {
            c.spec = {.sql = "SUM(a)", .col = 0, .kind = AggSpec::Kind::kSum};
            c.op = std::string(kCmpOps[static_cast<size_t>(g.Pick(0, 5))]);
            c.rhs = g.Pick(-4, 4);
          }
          if (!c.op.starts_with("IS") && g.Chance(20)) {
            WPredPtr f = GenWhere(g, 1);
            c.spec.sql.insert(c.spec.sql.size() - 1, " WHERE " + f->Render());
            c.spec.filter = std::shared_ptr<const WPred>(std::move(f));
          }
          having.push_back(std::move(c));
        }
        having_join = g.Chance(65) ? "AND" : "OR";
      }
      std::string agg_sql;
      for (size_t i = 0; i < aggs.size(); ++i) {
        agg_sql += (i == 0 ? "" : ", ") + aggs[i].sql;
      }
      sql = "SELECT ";
      std::string group_sql;
      for (size_t i = 0; i < gcols.size(); ++i) {
        sql += ColName(gcols[i]) + ", ";
        group_sql += (i == 0 ? "" : ", ") + ColName(gcols[i]);
      }
      sql += agg_sql + " FROM t";
      WPredPtr where;
      if (g.Chance(50)) {
        where = GenWhere(g, g.Pick(1, 2));
        sql += " WHERE " + where->Render();
      }
      if (grouping_sets) {
        // Choose 2-3 distinct subsets of the output key columns (incl.
        // the grand-total set).
        std::vector<std::vector<int>> all_subsets;
        all_subsets.reserve(gcols.size());
        for (int c : gcols) {
          all_subsets.push_back({c});
        }
        all_subsets.emplace_back();  // grand total
        if (gcols.size() == 2) {
          all_subsets.push_back(gcols);
        }
        std::vector<int> picked;
        picked.reserve(all_subsets.size());
        const int nsets = g.Pick(2, static_cast<int>(all_subsets.size()));
        for (int i = 0; i < nsets; ++i) {
          int idx = g.Pick(0, static_cast<int>(all_subsets.size()) - 1);
          while (std::find(picked.begin(), picked.end(), idx) != picked.end()) {
            idx = g.Pick(0, static_cast<int>(all_subsets.size()) - 1);
          }
          picked.push_back(idx);
          gsets.push_back(all_subsets[static_cast<size_t>(idx)]);
        }
        // Every selected key column must appear in at least one grouping
        // set: a column outside the union of sets has no defined value
        // (the engine leniently reports an arbitrary group member, which
        // is not deterministic across plans). Append its singleton set so
        // the oracle stays decidable.
        for (const int c : gcols) {
          const bool covered =
              std::ranges::any_of(gsets, [c](const std::vector<int>& gset) {
                return std::find(gset.begin(), gset.end(), c) != gset.end();
              });
          if (!covered) {
            gsets.push_back({c});
          }
        }
        sql += " GROUP BY GROUPING SETS (";
        for (size_t i = 0; i < gsets.size(); ++i) {
          if (i != 0) {
            sql += ", ";
          }
          sql += "(";
          for (size_t j = 0; j < gsets[i].size(); ++j) {
            if (j != 0) {
              sql += ", ";
            }
            sql += ColName(gsets[i][j]);
          }
          sql += ")";
        }
        sql += ")";
      } else {
        gsets.push_back(gcols);
        sql += " GROUP BY " + group_sql;
      }
      if (!having.empty()) {
        sql += " HAVING ";
        for (size_t i = 0; i < having.size(); ++i) {
          if (i != 0) {
            sql += " " + having_join + " ";
          }
          const HavingCond& c = having[i];
          if (c.op.starts_with("IS")) {
            sql += "(" + c.spec.sql + " " + c.op + ")";
          } else {
            sql += "(" + c.spec.sql + " " + c.op + " " + std::to_string(c.rhs) +
                   ")";
          }
        }
      }
      sql += ";";

      // Mirror: for each grouping set, group the surviving rows on that
      // set's columns and apply HAVING; columns outside the set emit NULL.
      // The `()` grouping set yields one row even when nothing survives.
      std::vector<MRow> survivors;
      survivors.reserve(mirror.size());
      for (const MRow& r : mirror) {
        if (where != nullptr && where->Eval(r) != 'T') {
          continue;
        }
        survivors.push_back(r);
      }
      std::vector<std::pair<std::vector<int>, std::vector<MRow>>> keyed;
      for (const std::vector<int>& gset : gsets) {
        std::map<std::string, std::vector<MRow>> groups;
        if (gset.empty()) {
          groups[""] = survivors;
        } else {
          for (const MRow& r : survivors) {
            std::string key;
            for (const int c : gset) {
              key += GroupKey(c, r) + "#";
            }
            groups[key].push_back(r);
          }
        }
        for (auto& [key, rows] : groups) {
          keyed.emplace_back(gset, std::move(rows));
        }
      }
      auto having_holds = [&](const std::vector<MRow>& rows) {
        std::vector<bool> flags;
        for (const HavingCond& c : having) {
          const std::optional<int64_t> v = AggNum(c.spec, rows);
          if (c.op == "IS NULL") {
            flags.push_back(!v.has_value());
          } else if (c.op == "IS NOT NULL") {
            flags.push_back(v.has_value());
          } else if (!v.has_value()) {
            flags.push_back(false);  // HAVING comparison with NULL is false
          } else {
            const int64_t l = *v;
            if (c.op == "=") {
              flags.push_back(l == c.rhs);
            } else if (c.op == "!=") {
              flags.push_back(l != c.rhs);
            } else if (c.op == "<") {
              flags.push_back(l < c.rhs);
            } else if (c.op == "<=") {
              flags.push_back(l <= c.rhs);
            } else if (c.op == ">") {
              flags.push_back(l > c.rhs);
            } else {
              flags.push_back(l >= c.rhs);
            }
          }
        }
        bool acc = flags.empty() ? true : flags[0];
        for (size_t i = 1; i < flags.size(); ++i) {
          acc = (having_join == "AND") ? (acc && flags[i]) : (acc || flags[i]);
        }
        return acc;
      };
      for (auto& [gset, rows] : keyed) {
        // Only the `()` grouping set emits a row over empty input; key
        // columns are then all NULL and aggregates are identity values.
        if (rows.empty() && !gset.empty()) {
          continue;
        }
        if (!having_holds(rows)) {
          continue;
        }
        std::string row;
        for (const int c : gcols) {
          const bool in_set =
              std::find(gset.begin(), gset.end(), c) != gset.end();
          row += (in_set ? (IsStrCol(c) ? FmtStr(CellOf(rows[0], c))
                                        : FmtInt(CellOf(rows[0], c)))
                         : "NULL") +
                 ",";
        }
        for (const AggSpec& spec : aggs) {
          row += ComputeAgg(spec, rows) + ",";
        }
        expected.push_back(row);
      }
      std::sort(expected.begin(), expected.end());
      if (stats != nullptr) {
        ++stats->group_queries;
      }
    } else {
      // Window query; ORDER BY u is unique so ties are impossible except for
      // rank functions over a, which the mirror handles with peers.
      const int mode = g.Pick(0, 12);
      const int pcol = g.Pick(0, 1);  // partition by a or b (nullable)
      WPredPtr where;
      std::string where_sql;
      if (g.Chance(40)) {
        where = GenWhere(g, 1);
        where_sql = " WHERE " + where->Render();
      }
      // ROWS BETWEEN frame params for mode 8; NTILE bucket count for mode 5;
      // direction flag for mode 6 (1 = LAG, -1 = LEAD).
      int frame_lo = 0, frame_hi = 0, ntile_n = 0, lag_lead = 0;
      // Frame-mode aggregate: 0=SUM, 1=COUNT, 2=MIN, 3=MAX over b.
      int wagg = 0;
      static constexpr std::array<const char*, 4> kWagg = {"SUM", "COUNT",
                                                           "MIN", "MAX"};
      // EXCLUDE clause for GROUPS/ROWS-frame modes:
      // 0 = NO OTHERS, 1 = CURRENT ROW, 2 = GROUP, 3 = TIES.
      int exclude = 0;
      switch (mode) {
        case 0:
          sql = "SELECT u, ROW_NUMBER() OVER (PARTITION BY " + ColName(pcol) +
                " ORDER BY u) FROM t" + where_sql + ";";
          break;
        case 1:
          sql = "SELECT u, RANK() OVER (ORDER BY a) FROM t" + where_sql + ";";
          break;
        case 2:
          sql = "SELECT u, COUNT(*) OVER (PARTITION BY " + ColName(pcol) +
                ") FROM t" + where_sql + ";";
          break;
        case 3:
          sql = "SELECT u, SUM(a) OVER (PARTITION BY " + ColName(pcol) +
                " ORDER BY u) FROM t" + where_sql + ";";
          break;
        case 4:
          sql = "SELECT u, DENSE_RANK() OVER (ORDER BY a) FROM t" + where_sql +
                ";";
          break;
        case 5: {
          const int buckets = g.Pick(2, 3);
          ntile_n = buckets;
          sql = "SELECT u, NTILE(" + std::to_string(buckets) +
                ") OVER (PARTITION BY " + ColName(pcol) +
                " ORDER BY u) FROM t" + where_sql + ";";
          break;
        }
        case 6:
          lag_lead = g.Chance(50) ? 1 : -1;  // 1 = LAG, -1 = LEAD
          sql = "SELECT u, " + std::string(lag_lead == 1 ? "LAG" : "LEAD") +
                "(a, 1) OVER (PARTITION BY " + ColName(pcol) +
                " ORDER BY u) FROM t" + where_sql + ";";
          break;
        case 7:
          sql = "SELECT u, FIRST_VALUE(a) OVER (PARTITION BY " + ColName(pcol) +
                " ORDER BY u) FROM t" + where_sql + ";";
          break;
        case 8: {
          frame_lo = g.Pick(0, 2);
          frame_hi = g.Pick(0, 2);
          wagg = g.Pick(0, 3);
          sql = "SELECT u, " + std::string(kWagg[static_cast<size_t>(wagg)]) +
                "(b) OVER (PARTITION BY " + ColName(pcol) +
                " ORDER BY u ROWS BETWEEN " + std::to_string(frame_lo) +
                " PRECEDING AND " + std::to_string(frame_hi) +
                " FOLLOWING) FROM t" + where_sql + ";";
          break;
        }
        case 9:
          sql = "SELECT u, NTH_VALUE(b, 2) OVER (PARTITION BY " +
                ColName(pcol) +
                " ORDER BY u ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED "
                "FOLLOWING) FROM t" +
                where_sql + ";";
          break;
        case 10: {
          // GROUPS frame over ORDER BY a (which has peers); optionally
          // EXCLUDE CURRENT ROW / GROUP / TIES.
          frame_lo = g.Pick(0, 2);
          frame_hi = g.Pick(0, 2);
          exclude = g.Pick(0, 3);
          wagg = g.Pick(0, 3);
          static constexpr std::array<const char*, 4> kExclude = {
              "", " EXCLUDE CURRENT ROW", " EXCLUDE GROUP", " EXCLUDE TIES"};
          sql = "SELECT u, " + std::string(kWagg[static_cast<size_t>(wagg)]) +
                "(b) OVER (PARTITION BY " + ColName(pcol) +
                " ORDER BY a GROUPS BETWEEN " + std::to_string(frame_lo) +
                " PRECEDING AND " + std::to_string(frame_hi) + " FOLLOWING" +
                kExclude[static_cast<size_t>(exclude)] + ") FROM t" +
                where_sql + ";";
          break;
        }
        case 11: {
          // RANGE frame over ORDER BY a with a numeric offset.
          frame_lo = g.Pick(0, 2);
          frame_hi = g.Pick(0, 2);
          wagg = g.Pick(0, 3);
          sql = "SELECT u, " + std::string(kWagg[static_cast<size_t>(wagg)]) +
                "(b) OVER (PARTITION BY " + ColName(pcol) +
                " ORDER BY a RANGE BETWEEN " + std::to_string(frame_lo) +
                " PRECEDING AND " + std::to_string(frame_hi) +
                " FOLLOWING) FROM t" + where_sql + ";";
          break;
        }
        default: {
          // ROWS frame over ORDER BY a (peers) with an EXCLUDE clause.
          frame_lo = g.Pick(0, 2);
          frame_hi = g.Pick(0, 2);
          exclude = g.Pick(1, 3);
          wagg = g.Pick(0, 3);
          static constexpr std::array<const char*, 4> kExclude = {
              "", " EXCLUDE CURRENT ROW", " EXCLUDE GROUP", " EXCLUDE TIES"};
          sql = "SELECT u, " + std::string(kWagg[static_cast<size_t>(wagg)]) +
                "(b) OVER (PARTITION BY " + ColName(pcol) +
                " ORDER BY a ROWS BETWEEN " + std::to_string(frame_lo) +
                " PRECEDING AND " + std::to_string(frame_hi) + " FOLLOWING" +
                kExclude[static_cast<size_t>(exclude)] + ") FROM t" +
                where_sql + ";";
          break;
        }
      }

      std::vector<const MRow*> selected;
      for (const MRow& r : mirror) {
        if (where == nullptr || where->Eval(r) == 'T') {
          selected.push_back(&r);
        }
      }
      // Frame-aggregate mirror for the SUM(b)-family modes (8, 10-12):
      // render the aggregate over a frame's non-NULL b values.
      auto frame_agg = [&](const std::vector<int64_t>& vals) -> std::string {
        if (vals.empty()) {
          // COUNT over an empty/NULL-only frame is 0, not NULL.
          return wagg == 1 ? "|I:0|" : "NULL";
        }
        switch (wagg) {
          case 1:
            return "|I:" + std::to_string(static_cast<int64_t>(vals.size())) +
                   "|";
          case 2:
            return "|I:" +
                   std::to_string(*std::min_element(vals.begin(), vals.end())) +
                   "|";
          case 3:
            return "|I:" +
                   std::to_string(*std::max_element(vals.begin(), vals.end())) +
                   "|";
          default: {
            int128_t sum = 0;
            for (const int64_t v : vals) {
              sum += v;
            }
            // An overflowing SUM errors the whole query in the engine; the
            // run skips it, so NULL here is only a "don't care" marker.
            if (sum > INT64_MAX || sum < INT64_MIN) {
              return "NULL";
            }
            return "|I:" + std::to_string(static_cast<int64_t>(sum)) + "|";
          }
        }
      };
      for (const MRow* r : selected) {
        std::string row = FmtInt(r->u) + ",";
        if (mode == 0) {
          int64_t rn = 0;
          for (const MRow* o : selected) {
            if (CellOf(*o, pcol) == CellOf(*r, pcol) && o->u <= r->u) {
              ++rn;
            }
          }
          row += FmtInt(rn) + ",";
        } else if (mode == 1) {
          int64_t rank = 1;
          for (const MRow* o : selected) {
            const int64_t va = o->a == kNullRepr ? kNullRepr : o->a;
            const int64_t vb = r->a == kNullRepr ? kNullRepr : r->a;
            const bool o_less = va == kNullRepr
                                    ? vb != kNullRepr
                                    : (vb == kNullRepr ? false : va < vb);
            if (o_less) {
              ++rank;
            }
          }
          row += FmtInt(rank) + ",";
        } else if (mode == 2) {
          int64_t n = 0;
          for (const MRow* o : selected) {
            if (CellOf(*o, pcol) == CellOf(*r, pcol)) {
              ++n;
            }
          }
          row += FmtInt(n) + ",";
        } else if (mode == 3) {
          int128_t sum = 0;
          bool any = false;
          bool overflow = false;
          for (const MRow* o : selected) {
            if (o->u <= r->u && CellOf(*o, pcol) == CellOf(*r, pcol) &&
                o->a != kNullRepr) {
              sum += o->a;
              overflow = overflow || sum > INT64_MAX || sum < INT64_MIN;
              any = true;
            }
          }
          row += (any && !overflow
                      ? "|I:" + std::to_string(static_cast<int64_t>(sum)) + "|"
                      : std::string("NULL")) +
                 ",";
        } else if (mode == 4) {
          // DENSE_RANK over a: 1 + distinct non-peer values below r->a;
          // NULL sorts first, so every non-NULL outranks it.
          std::vector<int64_t> below;
          for (const MRow* o : selected) {
            const int64_t va = o->a, vb = r->a;
            const bool o_less = va == kNullRepr
                                    ? vb != kNullRepr
                                    : (vb == kNullRepr ? false : va < vb);
            if (o_less &&
                std::find(below.begin(), below.end(), va) == below.end()) {
              below.push_back(va);
            }
          }
          row += FmtInt(static_cast<int64_t>(below.size()) + 1) + ",";
        } else if (mode == 5) {
          // NTILE(n) within partition ordered by u: first (m % n) buckets
          // hold one extra row.
          int64_t pos = 0, seen = 0;
          for (const MRow* o : selected) {
            if (CellOf(*o, pcol) != CellOf(*r, pcol)) {
              continue;
            }
            if (o->u < r->u) {
              ++pos;
            }
            ++seen;
          }
          const int64_t base = seen / ntile_n, rem = seen % ntile_n;
          const int64_t bucket =
              pos < rem * (base + 1)
                  ? (pos / (base + 1)) + 1
                  : rem + ((pos - rem * (base + 1)) / base) + 1;
          row += FmtInt(bucket) + ",";
        } else if (mode == 6) {
          // LAG(a,1)/LEAD(a,1) within partition ordered by u.
          const MRow* prev = nullptr;
          const MRow* next = nullptr;
          for (const MRow* o : selected) {
            if (CellOf(*o, pcol) != CellOf(*r, pcol)) {
              continue;
            }
            if (o->u < r->u && (prev == nullptr || o->u > prev->u)) {
              prev = o;
            }
            if (o->u > r->u && (next == nullptr || o->u < next->u)) {
              next = o;
            }
          }
          const MRow* src = lag_lead == 1 ? prev : next;
          row += (src == nullptr ? std::string("NULL") : FmtInt(src->a)) + ",";
        } else if (mode == 7) {
          // FIRST_VALUE(a): a of the partition's first row by u.
          const MRow* first = nullptr;
          for (const MRow* o : selected) {
            if (CellOf(*o, pcol) == CellOf(*r, pcol) &&
                (first == nullptr || o->u < first->u)) {
              first = o;
            }
          }
          row +=
              (first == nullptr ? std::string("NULL") : FmtInt(first->a)) + ",";
        } else if (mode == 8) {
          // SUM(b) over ROWS BETWEEN frame: positional within partition
          // ordered by u.
          int64_t pos = 0;
          std::vector<const MRow*> part;
          for (const MRow* o : selected) {
            if (CellOf(*o, pcol) == CellOf(*r, pcol)) {
              part.push_back(o);
            }
          }
          for (const MRow* o : part) {
            if (o->u < r->u) {
              ++pos;
            }
          }
          std::vector<int64_t> vals;
          for (size_t i = 0; i < part.size(); ++i) {
            const auto idx = static_cast<int64_t>(i);
            if (idx < pos - frame_lo || idx > pos + frame_hi ||
                part[i]->b == kNullRepr) {
              continue;
            }
            vals.push_back(part[i]->b);
          }
          row += frame_agg(vals) + ",";
        } else if (mode == 9) {
          // NTH_VALUE(b, 2) with UNBOUNDED frame: b of the partition's
          // second row by u.
          const MRow* first = nullptr;
          const MRow* second = nullptr;
          for (const MRow* o : selected) {
            if (CellOf(*o, pcol) != CellOf(*r, pcol)) {
              continue;
            }
            if (first == nullptr || o->u < first->u) {
              second = first;
              first = o;
            } else if (second == nullptr || o->u < second->u) {
              second = o;
            }
          }
          row += (second == nullptr ? std::string("NULL") : FmtInt(second->b)) +
                 ",";
        } else {
          // Modes 10-12: SUM(b) over GROUPS/RANGE/ROWS frames ordered by a.
          // Partition sorted by a with NULLs first (ASC default), u as the
          // deterministic tiebreak.
          std::vector<const MRow*> part;
          for (const MRow* o : selected) {
            if (CellOf(*o, pcol) == CellOf(*r, pcol)) {
              part.push_back(o);
            }
          }
          std::sort(part.begin(), part.end(), [](const MRow* x, const MRow* y) {
            const bool xn = x->a == kNullRepr;
            const bool yn = y->a == kNullRepr;
            if (xn != yn) {
              return xn;  // NULLs first
            }
            if (!xn && x->a != y->a) {
              return x->a < y->a;
            }
            return x->u < y->u;
          });
          size_t pos = 0;
          for (size_t i = 0; i < part.size(); ++i) {
            if (part[i]->u == r->u) {
              pos = i;
            }
          }
          // Peer-group id per position: groups of equal a (NULL == NULL).
          std::vector<int> gid(part.size(), 0);
          for (size_t i = 1; i < part.size(); ++i) {
            gid[i] = part[i]->a != part[i - 1]->a ? gid[i - 1] + 1 : gid[i - 1];
          }
          auto excluded_at = [&](size_t i) {
            if (exclude == 1) {
              return i == pos;
            }
            if (exclude == 2) {
              return gid[i] == gid[pos];
            }
            if (exclude == 3) {
              return i != pos && gid[i] == gid[pos];
            }
            return false;
          };
          std::vector<int64_t> vals;
          for (size_t i = 0; i < part.size(); ++i) {
            bool in_frame = false;
            if (mode == 10) {
              // GROUPS BETWEEN lo PRECEDING AND hi FOLLOWING (group units).
              in_frame = gid[i] >= gid[pos] - frame_lo &&
                         gid[i] <= gid[pos] + frame_hi;
            } else if (mode == 11) {
              // RANGE n PRECEDING/FOLLOWING: value distance from a_r.
              if (r->a == kNullRepr) {
                in_frame = part[i]->a == kNullRepr;
              } else {
                in_frame = part[i]->a != kNullRepr &&
                           static_cast<int128_t>(part[i]->a) >=
                               static_cast<int128_t>(r->a) - frame_lo &&
                           static_cast<int128_t>(part[i]->a) <=
                               static_cast<int128_t>(r->a) + frame_hi;
              }
            } else {
              in_frame =
                  i >= pos - std::min<size_t>(pos,
                                              static_cast<size_t>(frame_lo)) &&
                  i <= pos + std::min<size_t>(part.size() - 1 - pos,
                                              static_cast<size_t>(frame_hi));
            }
            if (!in_frame || excluded_at(i) || part[i]->b == kNullRepr) {
              continue;
            }
            vals.push_back(part[i]->b);
          }
          row += frame_agg(vals) + ",";
        }
        expected.push_back(row);
      }
      std::sort(expected.begin(), expected.end());
      if (stats != nullptr) {
        ++stats->window_queries;
      }
    }

    std::string error;
    auto got = RunQuery(db, ctx, sql, &error);
    if (!got.has_value()) {
      if (error.starts_with("stream-error")) {
        if (error.find("overflow") != std::string::npos) {
          // INT64 extremes legitimately abort SUM mid-stream; the mirror
          // models the overflow as NULL so a wrapped result still trips.
          continue;
        }
        report += "[AGGREGATE MISMATCH] query aborted mid-stream: ";
        report += sql;
        report += "\n  ";
        report += error;
        report += "\n";
        return report;
      }
      if (verbose) {
        std::cerr << "[agg_fuzz][skip-query] " << sql << " :: " << error
                  << "\n";
      }
      continue;
    }
    const std::vector<std::string> actual = FormatRows(*got);
    t.queries.push_back({sql, expected});
    if (actual == expected || RowsAlmostEqual(actual, expected)) {
      continue;
    }
    report += "[AGGREGATE MISMATCH] " + sql + "\n";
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

  // On multi-super-block (`large`) rounds, explicitly probe the 3 selectivity
  // regimes of the selectivity-adaptive LSTable kernels across the 4,096-row
  // super-block boundaries, plus one ungrouped scalar-SUM probe:
  //   0: Pattern A (<5% sparse gather across block 0 & block 1 boundary)
  //   1: Pattern C (100% block 0) + Pattern B (~22% block 1) + 0% block 2
  //   2: Pattern B (>90% high-selectivity block 0) + Pattern C (100% block 1/2)
  //   3: Ungrouped Q6-style scalar SUM(f), COUNT(*), SUM(a) under sparse gather
  if (large) {
    struct SelProbe {
      std::string where_sql;
      int64_t u_lo;
      int64_t u_hi;
      bool ungrouped;
    };
    const std::array<SelProbe, 4> kSelProbes = {{
        {.where_sql = "u >= 4000 AND u < 4180",
         .u_lo = 4000,
         .u_hi = 4180,
         .ungrouped = false},
        {.where_sql = "u < 5000", .u_lo = 0, .u_hi = 5000, .ungrouped = false},
        {.where_sql = "u >= 400",
         .u_lo = 400,
         .u_hi = row_count,
         .ungrouped = false},
        {.where_sql = "u >= 4000 AND u < 4200 AND a BETWEEN -2 AND 2",
         .u_lo = 4000,
         .u_hi = 4200,
         .ungrouped = true},
    }};
    for (const SelProbe& sp : kSelProbes) {
      std::string sql;
      std::vector<std::string> expected;
      if (sp.ungrouped) {
        sql =
            "SELECT COUNT(*), COUNT(a), SUM(a), SUM(f), MIN(b), MAX(b) "
            "FROM t WHERE " +
            sp.where_sql + ";";
        std::vector<MRow> surv;
        for (const MRow& r : mirror) {
          if (r.u >= sp.u_lo && r.u < sp.u_hi && r.a != kNullRepr &&
              r.a >= -2 && r.a <= 2) {
            surv.push_back(r);
          }
        }
        std::string row;
        row += ComputeAgg({.sql = "COUNT(*)",
                           .col = -1,
                           .kind = AggSpec::Kind::kCountStar},
                          surv) +
               ",";
        row += ComputeAgg(
                   {.sql = "COUNT(a)", .col = 0, .kind = AggSpec::Kind::kCount},
                   surv) +
               ",";
        row +=
            ComputeAgg({.sql = "SUM(a)", .col = 0, .kind = AggSpec::Kind::kSum},
                       surv) +
            ",";
        row +=
            ComputeAgg({.sql = "SUM(f)", .col = 3, .kind = AggSpec::Kind::kSum},
                       surv) +
            ",";
        row +=
            ComputeAgg({.sql = "MIN(b)", .col = 1, .kind = AggSpec::Kind::kMin},
                       surv) +
            ",";
        row +=
            ComputeAgg({.sql = "MAX(b)", .col = 1, .kind = AggSpec::Kind::kMax},
                       surv) +
            ",";
        expected.push_back(row);
      } else {
        sql =
            "SELECT a, s, COUNT(*), COUNT(a), SUM(a), SUM(f), AVG(f) "
            "FROM t WHERE " +
            sp.where_sql + " GROUP BY a, s;";
        std::map<std::string, std::vector<MRow>> groups;
        for (const MRow& r : mirror) {
          if (r.u >= sp.u_lo && r.u < sp.u_hi) {
            const std::string key = GroupKey(0, r) + "#" + GroupKey(2, r);
            groups[key].push_back(r);
          }
        }
        for (const auto& [k, rows] : groups) {
          std::string row = FmtInt(rows[0].a) + "," + FmtStr(rows[0].s) + ",";
          row += ComputeAgg({.sql = "COUNT(*)",
                             .col = -1,
                             .kind = AggSpec::Kind::kCountStar},
                            rows) +
                 ",";
          row +=
              ComputeAgg(
                  {.sql = "COUNT(a)", .col = 0, .kind = AggSpec::Kind::kCount},
                  rows) +
              ",";
          row += ComputeAgg(
                     {.sql = "SUM(a)", .col = 0, .kind = AggSpec::Kind::kSum},
                     rows) +
                 ",";
          row += ComputeAgg(
                     {.sql = "SUM(f)", .col = 3, .kind = AggSpec::Kind::kSum},
                     rows) +
                 ",";
          row += ComputeAgg(
                     {.sql = "AVG(f)", .col = 3, .kind = AggSpec::Kind::kAvg},
                     rows) +
                 ",";
          expected.push_back(row);
        }
        std::sort(expected.begin(), expected.end());
      }
      std::string error;
      auto got = RunQuery(db, ctx, sql, &error);
      if (!got.has_value()) {
        report.append("[AGGREGATE MISMATCH] selectivity probe failed: ")
            .append(sql)
            .append(" :: ")
            .append(error)
            .append("\n");
        return report;
      }
      const std::vector<std::string> actual = FormatRows(*got);
      t.queries.push_back({sql, expected});
      if (actual != expected && !RowsAlmostEqual(actual, expected)) {
        report += "[AGGREGATE MISMATCH] " + sql + "\n";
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

  // Cross-mode / index-independence verification: re-verify every recorded
  // aggregate/window query after building secondary indexes + ANALYZE, and
  // under the Cascades grouped route (TINYLAMB_GROUPED_ROUTE=cascades).
  ApplyIndexSpec(db, ctx, "CREATE INDEX idx_t_a ON t(a) INCLUDE(b);");
  ApplyIndexSpec(db, ctx, "CREATE INDEX idx_t_b ON t(b);");
  {
    auto analyze = engine.Execute(ctx, "ANALYZE t;");
    if (!analyze.HasValue()) {
      return "[AGG FUZZ SETUP ERROR] ANALYZE failed: " +
             std::string(analyze.GetStatus().GetMessage()) + "\n";
    }
    analyze.Value().Drain();
    if (analyze.Value().GetStatus() != Status::kSuccess) {
      return "[AGG FUZZ SETUP ERROR] ANALYZE stream failed: " +
             std::string(analyze.Value().GetStatus().GetMessage()) + "\n";
    }
  }
  if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
    return "[AGG FUZZ SETUP ERROR] PreCommit after index setup: " +
           std::string(pre.GetMessage()) + "\n";
  }
  ctx = db.BeginContext();
  const char* prev_route =
      ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
  const std::string saved_route = (prev_route != nullptr) ? prev_route : "";
  const int num_passes = large ? 2 : 4;
  for (int pass = 0; pass < num_passes; ++pass) {
    if (pass == 1 || pass == 3) {
      platform::SetEnv("TINYLAMB_GROUPED_ROUTE", "cascades");
    } else if (prev_route != nullptr) {
      platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
    } else {
      platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
    }
    std::optional<ScopedQueryMemory> low_mem;
    if (pass >= 2) {
      low_mem.emplace(512);
    }
    for (const AggQueryExpect& qe : t.queries) {
      std::string error;
      auto got = RunQuery(db, ctx, qe.sql, &error);
      if (!got.has_value()) {
        // The first evaluation succeeded for this query, so a failure in a
        // re-verification pass (INDEXED/CASCADES/SPILL) is a real divergence,
        // not an expected rejection. Report it like any other mismatch.
        static constexpr std::array<const char*, 4> kPassTags = {
            "[AGGREGATE-INDEXED MISMATCH] ", "[AGGREGATE-CASCADES MISMATCH] ",
            "[AGGREGATE-SPILL MISMATCH] ",
            "[AGGREGATE-CASCADES-SPILL MISMATCH] "};
        report = std::string(kPassTags[static_cast<size_t>(pass)]) + qe.sql +
                 "\n  re-verification query failed: " + error + "\n";
        if (prev_route != nullptr) {
          platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
        } else {
          platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
        }
        return report;
      }
      const std::vector<std::string> actual = FormatRows(*got);
      std::vector<std::string> expected = qe.expected;
      std::sort(expected.begin(), expected.end());
      if (actual != expected && !RowsAlmostEqual(actual, expected)) {
        if (prev_route != nullptr) {
          platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
        } else {
          platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
        }
        static constexpr std::array<const char*, 4> kPassTags = {
            "[AGGREGATE-INDEXED MISMATCH] ", "[AGGREGATE-CASCADES MISMATCH] ",
            "[AGGREGATE-SPILL MISMATCH] ",
            "[AGGREGATE-CASCADES-SPILL MISMATCH] "};
        report +=
            std::string(kPassTags[static_cast<size_t>(pass)]) + qe.sql + "\n";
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

  // TLCS-compacted storage cross-check: compact `t` into immutable `.tlcs`
  // columnar blocks and re-verify every recorded query against the mirror.
  if (report.empty() && ctx.txn_.PreCommit() == Status::kSuccess) {
    ctx = db.BeginContext();
    if (const Status cmp =
            db.CompactTableToTlcs(ctx, "t", /*write_checkpoint=*/false,
                                  /*refresh_statistics=*/false);
        cmp != Status::kSuccess) {
      return "[AGG FUZZ SETUP ERROR] CompactTableToTlcs failed: " +
             std::string(cmp.GetMessage()) + "\n";
    }
    if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
      return "[AGG FUZZ SETUP ERROR] PreCommit after TLCS compaction: " +
             std::string(pre.GetMessage()) + "\n";
    }
    ctx = db.BeginContext();
    for (const AggQueryExpect& qe : t.queries) {
      std::string error;
      auto got = RunQuery(db, ctx, qe.sql, &error);
      if (!got.has_value()) {
        return "[AGGREGATE-TLCS MISMATCH] " + qe.sql +
               "\n  re-verification query failed: " + error + "\n";
      }
      const std::vector<std::string> actual = FormatRows(*got);
      std::vector<std::string> expected = qe.expected;
      std::sort(expected.begin(), expected.end());
      if (actual != expected && !RowsAlmostEqual(actual, expected)) {
        report += "[AGGREGATE-TLCS MISMATCH] " + qe.sql + "\n";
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

  // IEEE-754 NaN + constant-value LSTable zone-map & window APPROX_QUANTILES
  // differential oracle (targeting 2026-11-10 audit High #4, #8, #9):
  // When all non-NaN values in a FLOAT64 column equal a single constant `c`,
  // `WHERE f <> c` must still retain the `NaN` rows (`NaN != c` is TRUE), and
  // `APPROX_QUANTILES(f, 2) OVER (PARTITION BY a)` must not violate strict
  // weak ordering or diverge between heap and LSTable.
  if (report.empty() && !large) {
    const auto c_val = static_cast<double>(g.Pick(-5, 5));
    // std::to_string(double) prints six fractional digits ("3.000000"), so
    // appending ".0" produced the invalid literal "3.000000.0" and the whole
    // NaN oracle silently never ran. c_val is integral: print it as such.
    const std::string c_lit =
        std::to_string(static_cast<int64_t>(c_val)) + ".0";
    const std::array<std::string, 6> nan_setup = {
        "CREATE TABLE t_nan_heap (u INT64 PRIMARY KEY, a INT64, f FLOAT64);",
        "CREATE TABLE t_nan_lst (u INT64 PRIMARY KEY, a INT64, f FLOAT64) "
        "USING lstable;",
        "INSERT INTO t_nan_heap VALUES "
        "(1, 10, " +
            c_lit +
            "), (2, 10, CAST('NaN' AS FLOAT64)), "
            "(3, 10, " +
            c_lit +
            "), (4, 20, CAST('NaN' AS FLOAT64)), "
            "(5, 20, CAST('NaN' AS FLOAT64)), (6, 20, NULL);",
        "INSERT INTO t_nan_lst VALUES "
        "(1, 10, " +
            c_lit +
            "), (2, 10, CAST('NaN' AS FLOAT64)), "
            "(3, 10, " +
            c_lit +
            "), (4, 20, CAST('NaN' AS FLOAT64)), "
            "(5, 20, CAST('NaN' AS FLOAT64)), (6, 20, NULL);",
        "ANALYZE t_nan_heap;",
        "ANALYZE t_nan_lst;"};
    for (const std::string& sql : nan_setup) {
      if (const Status status = execute_fixture_sql(sql);
          status != Status::kSuccess) {
        return "[NAN-ZONEMAP/WINDOW SETUP ERROR] " + sql + ": " +
               status.GetMessage();
      }
    }
    if (const Status status = ctx.txn_.PreCommit();
        status != Status::kSuccess) {
      return "[NAN-ZONEMAP/WINDOW SETUP ERROR] PreCommit: " +
             std::string(status.GetMessage());
    }
    ctx = db.BeginContext();
    const std::array<std::pair<std::string, std::string>, 6> nan_probes = {{
        {"SELECT COUNT(*), COUNT(f) FROM t_nan_heap WHERE f <> " + c_lit + ";",
         "SELECT COUNT(*), COUNT(f) FROM t_nan_lst WHERE f <> " + c_lit + ";"},
        {"SELECT a, COUNT(*), COUNT(f) FROM t_nan_heap WHERE f <> " + c_lit +
             " GROUP BY a ORDER BY a;",
         "SELECT a, COUNT(*), COUNT(f) FROM t_nan_lst WHERE f <> " + c_lit +
             " GROUP BY a ORDER BY a;"},
        {"SELECT COUNT(*), COUNT(f) FROM t_nan_heap WHERE f = " + c_lit + ";",
         "SELECT COUNT(*), COUNT(f) FROM t_nan_lst WHERE f = " + c_lit + ";"},
        {"SELECT u, a, APPROX_QUANTILES(f, 2) OVER (PARTITION BY a) FROM "
         "t_nan_heap ORDER BY u;",
         "SELECT u, a, APPROX_QUANTILES(f, 2) OVER (PARTITION BY a) FROM "
         "t_nan_lst ORDER BY u;"},
        {"SELECT u, a FROM t_nan_heap QUALIFY "
         "ROW_NUMBER() OVER (PARTITION BY a ORDER BY u) = 1 ORDER BY u;",
         "SELECT u, a FROM t_nan_lst QUALIFY "
         "ROW_NUMBER() OVER (PARTITION BY a ORDER BY u) = 1 ORDER BY u;"},
        {"SELECT h1.a, ARRAY_AGG(h2.u ORDER BY h2.u) FROM t_nan_heap h1 "
         "JOIN t_nan_heap h2 ON h1.a = h2.a GROUP BY h1.a ORDER BY h1.a;",
         "SELECT l1.a, ARRAY_AGG(l2.u ORDER BY l2.u) FROM t_nan_lst l1 "
         "JOIN t_nan_lst l2 ON l1.a = l2.a GROUP BY l1.a ORDER BY l1.a;"},
    }};
    for (const auto& [q_heap, q_lst] : nan_probes) {
      std::string err_h, err_l;
      auto got_h = RunQuery(db, ctx, q_heap, &err_h);
      auto got_l = RunQuery(db, ctx, q_lst, &err_l);
      if (got_h.has_value() != got_l.has_value()) {
        // One storage answered and the other raised: that divergence is
        // exactly what this oracle exists to catch.
        report += "[NAN-ZONEMAP/WINDOW ERROR MISMATCH]\n  heap: ";
        report.append(q_heap)
            .append(got_h.has_value() ? " -> ok" : " -> " + err_h)
            .append("\n  lst:  ")
            .append(q_lst)
            .append(got_l.has_value() ? " -> ok" : " -> " + err_l)
            .append("\n");
        return report;
      }
      if (!got_h.has_value()) {
        continue;  // Both rejected the probe alike.
      }
      const std::vector<std::string> rows_h = FormatRows(*got_h);
      const std::vector<std::string> rows_l = FormatRows(*got_l);
      if (rows_h != rows_l) {
        report += "[NAN-ZONEMAP/WINDOW MISMATCH]\n  heap: ";
        report.append(q_heap).append("\n  lst:  ").append(q_lst).append("\n");
        return report;
      }
    }
  }

  return report;
}

std::string ReplayAggregateTrace(const AggTrace& trace, bool verbose) {
  if (trace.setup.empty()) {
    return "malformed trace: no setup";
  }
  ScopedDb db_owner("sql_aggregate_replay");
  if (!db_owner) {
    // Empty means "regression fixed"; a skip must be visible to the caller.
    return "replay skipped: cannot create database (resource pressure)";
  }
  Database& db = *db_owner;
  TransactionContext ctx = db.BeginContext();
  SqlEngine engine(db);
  for (const std::string& sql : trace.setup) {
    StatusOr<QueryResult> result = engine.Execute(ctx, sql);
    // QueryResults are lazy: drain or the INSERT never happens.
    if (!result.HasValue()) {
      return "setup failed: " + sql;
    }
    result.Value().Drain();
    if (result.Value().GetStatus() != Status::kSuccess) {
      return "setup stream-error: " + sql;
    }
  }
  if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
    return "replay setup PreCommit failed: " + std::string(pre.GetMessage());
  }
  ctx = db.BeginContext();
  auto check_all = [&](const char* tag) -> std::string {
    for (const AggQueryExpect& q : trace.queries) {
      std::string error;
      auto got = RunQuery(db, ctx, q.sql, &error);
      if (!got.has_value()) {
        return "query failed: " + q.sql + " :: " + error;
      }
      const bool typed_expected = HasTypedExpect(q.expected);
      std::vector<std::string> actual = FormatRows(*got, typed_expected);
      std::vector<std::string> expected = q.expected;
      std::sort(expected.begin(), expected.end());
      if (actual != expected && !RowsAlmostEqual(actual, expected)) {
        std::string report = std::string(tag) + " " + q.sql + "\n";
        report.reserve(expected.size() + actual.size());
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
        std::cerr << "[agg_fuzz][replay-ok] " << q.sql << "\n";
      }
    }
    return "";
  };
  if (std::string rep = check_all("[AGGREGATE REPLAY MISMATCH]");
      !rep.empty()) {
    return rep;
  }
  ApplyIndexSpec(db, ctx, "CREATE INDEX idx_t_a ON t(a) INCLUDE(b);");
  ApplyIndexSpec(db, ctx, "CREATE INDEX idx_t_b ON t(b);");
  {
    auto analyze = engine.Execute(ctx, "ANALYZE t;");
    if (!analyze.HasValue()) {
      return "[AGG FUZZ SETUP ERROR] ANALYZE failed on replay: " +
             std::string(analyze.GetStatus().GetMessage()) + "\n";
    }
    analyze.Value().Drain();
    if (analyze.Value().GetStatus() != Status::kSuccess) {
      return "[AGG FUZZ SETUP ERROR] ANALYZE stream failed on replay: " +
             std::string(analyze.Value().GetStatus().GetMessage()) + "\n";
    }
  }
  if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
    return "[AGG FUZZ SETUP ERROR] PreCommit after replay index setup: " +
           std::string(pre.GetMessage()) + "\n";
  }
  ctx = db.BeginContext();
  if (std::string rep = check_all("[AGGREGATE-INDEXED REPLAY MISMATCH]");
      !rep.empty()) {
    return rep;
  }
  const char* prev_route =
      ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
  const std::string saved_route = (prev_route != nullptr) ? prev_route : "";
  platform::SetEnv("TINYLAMB_GROUPED_ROUTE", "cascades");
  // Restore on every exit path (including exceptions) so the override cannot
  // leak into later fuzz iterations or tests in the same process.
  UnwindGuard route_restore([&] {
    if (prev_route != nullptr) {
      platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
    } else {
      platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
    }
  });
  std::string rep = check_all("[AGGREGATE-CASCADES REPLAY MISMATCH]");
  if (rep.empty() && trace.setup.size() > 4) {
    ScopedQueryMemory low_mem(512);
    rep = check_all("[AGGREGATE-CASCADES-SPILL REPLAY MISMATCH]");
    if (rep.empty()) {
      if (prev_route != nullptr) {
        platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
      } else {
        platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
      }
      rep = check_all("[AGGREGATE-SPILL REPLAY MISMATCH]");
    }
  }
  if (prev_route != nullptr) {
    platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_route.c_str());
  } else {
    platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
  }

  // TLCS-compacted storage cross-check on replay.
  if (rep.empty() && ctx.txn_.PreCommit() == Status::kSuccess) {
    ctx = db.BeginContext();
    if (const Status cmp =
            db.CompactTableToTlcs(ctx, "t", /*write_checkpoint=*/false,
                                  /*refresh_statistics=*/false);
        cmp != Status::kSuccess) {
      return "[AGG FUZZ SETUP ERROR] CompactTableToTlcs on replay: " +
             std::string(cmp.GetMessage()) + "\n";
    }
    if (const Status pre = ctx.txn_.PreCommit(); pre != Status::kSuccess) {
      return "[AGG FUZZ SETUP ERROR] PreCommit after replay TLCS compaction: " +
             std::string(pre.GetMessage()) + "\n";
    }
    ctx = db.BeginContext();
    rep = check_all("[AGGREGATE-TLCS REPLAY MISMATCH]");
  }
  return rep;
}

std::string SerializeAggregateTest(uint64_t seed, const AggTrace& trace,
                                   const std::string& failure_summary) {
  std::string out = std::string(kTestHeader) + "\n";
  out += "-- seed: " + std::to_string(seed) + "\n";
  for (const std::string& sql : trace.setup) {
    out += "-- setup: " + sql + "\n";
  }
  for (const AggQueryExpect& q : trace.queries) {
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

bool ParseAggregateTest(std::string_view text, uint64_t* seed, AggTrace* trace,
                        std::string* failure_summary) {
  *seed = 0;
  *trace = AggTrace{};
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
    if (line.starts_with("-- tinylamb-aggregate-test")) {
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

void AggregateFuzzTry(const uint8_t* data, size_t size, bool verbose) {
  uint64_t seed = 0x77cfae3b91d2f60aULL;
  for (size_t i = 0; i < size; ++i) {
    seed = (seed * 257) + data[i] + 1;
  }
  std::seed_seq seed_words{static_cast<uint32_t>(seed),
                           static_cast<uint32_t>(seed >> 32)};
  std::mt19937 rng(seed_words);
  AggTrace trace;
  std::string report = RunAggregateIteration(rng, verbose, nullptr, &trace);
  if (report.empty()) {
    return;
  }
  const std::string text = SerializeAggregateTest(
      seed, trace,
      FormatFuzzFailureSummary("auto-generated by sql_aggregate_fuzzer",
                               report));
  uint64_t parsed_seed = 0;
  AggTrace parsed;
  std::string summary;
  std::string verify;
  if (!ParseAggregateTest(text, &parsed_seed, &parsed, &summary)) {
    verify = "internal error: serialized aggregate test does not parse";
  } else {
    verify = ReplayAggregateTrace(parsed, false);
    if (verify.empty()) {
      verify = MakeFlakyVerify(
          "internal error: serialized aggregate replay holds (flaky)");
    }
  }
  const std::string path =
      "sql_aggregate_fuzz-repro-" + std::to_string(seed) + ".test";
  EmitFuzzFinding("sql_aggregate_fuzz", seed, path, text, report, verify);
}

}  // namespace tinylamb
