/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_session_fuzzer.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/platform/process.hpp"
#include "common/platform/random.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "index/index_schema.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "query/scoped_db_fuzzer_util.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

constexpr const char* kTestHeader = "-- tinylamb-session-test v1";
constexpr int64_t kStrA = 0;  // 'a'
constexpr int64_t kStrB = 1;  // 'bb'

// ---------------------------------------------------------------------------
// Schema-driven predicate with mirror evaluation.
// ---------------------------------------------------------------------------

enum class ColType { kInt, kStr, kDbl };

// DOUBLE columns keep values in a fixed half-step domain: the mirror stores
// repr (value * 2) as int64 and renders `repr * 0.5` so every literal is
// exact and always carries a decimal point (parses as DOUBLE, not INT64).
std::string DblLit(int64_t repr) {
  if (repr % 2 == 0) {
    return std::to_string(repr / 2) + ".0";
  }
  return (repr < 0 ? "-" : "") + std::to_string(std::abs(repr) / 2) + ".5";
}

struct MirrorColumn {
  std::string name;
  ColType type{ColType::kInt};
};

struct MirrorTable {
  std::string name;
  std::vector<MirrorColumn> columns;  // slot 0 is always "u" (INT64)
  std::vector<Row> rows;              // ordered by ascending u
  int64_t next_u{0};
  // Key slot lists of the live UNIQUE indexes on this table.  DML that
  // would put two rows on the same non-NULL key image must be rejected by
  // the engine (NULL keys are exempt: SQL says NULL != NULL).
  std::vector<std::vector<int>> unique_keys;
  // Key slot lists of the live plain (non-unique) indexes, for the
  // index-independence read probes.
  std::vector<std::vector<int>> plain_keys;

  [[nodiscard]] static size_t Slot(size_t col_index) {
    return col_index;
  }  // slot == index
};

class Gen {
 public:
  explicit Gen(std::mt19937& rng) : rng_(rng) {}
  int Pick(int lo, int hi) { return platform::UniformInt<int>(rng_, lo, hi); }
  bool Chance(int percent) { return Pick(1, 100) <= percent; }
  int PickCol(const MirrorTable& t) {
    return Pick(0, static_cast<int>(t.columns.size()) - 1);
  }

 private:
  std::mt19937& rng_;
};

// Column 0 is the unique "u" column; the rest are c1, c2, ...
std::string ColName(int slot) {
  return slot == 0 ? "u" : "c" + std::to_string(slot);
}

// 3-valued result: 'T', 'F', 'N'.
struct SPred {
  enum class Kind {
    kIntCmp,      // int col op (const | other int col)
    kIntIsNull,   // int col IS [NOT] NULL
    kStrCmp,      // str col = / != const
    kStrIsNull,   // str col IS [NOT] NULL
    kDblCmp,      // dbl col op (const | other dbl col)
    kInSubquery,  // int col [NOT] IN (SELECT int_col FROM tbl)
    kQuantSub,    // int col op ANY|ALL (SELECT int_col FROM tbl)
    kExistsSub,   // [NOT] EXISTS (SELECT 1 FROM tbl s WHERE s.c = outer.c)
    kNot,
    kBin,
  };
  Kind kind{Kind::kIntCmp};
  bool negated{false};
  std::string op{"="};
  int col{0};
  bool rhs_is_col{false};
  int rhs_col{0};
  int64_t const_val{0};  // INT value, or kStrA/kStrB for strings
  std::unique_ptr<SPred> left, right;
  // kInSubquery: snapshot of the subquery column's values taken at generation
  // time (pre-statement state, which is what the engine's decorrelated
  // semi/anti join sees too).
  std::vector<Value> sub_vals;
  std::string sub_render;  // e.g. "tbl1.c2" parts pre-rendered below
  // kQuantSub: true for ALL, false for ANY (negated is the NOT wrapper).
  bool sub_is_all{false};
  // kExistsSub: inner relation and its qualified join column.
  std::string sub_table, sub_qual;
  // kQuantSub: kIntCmp-style operator against every snapshot value.
  // kExistsSub: the OUTER row's own column index (correlated equality).
  // kInSubquery: qualified LHS ("tbl0.u").  An unqualified name that also
  // exists in the subquery's table makes the engine treat the predicate as
  // correlated and reject it ; qualifying keeps it
  // decorrelatable.
  std::string lhs_qual;

  static char And(char l, char r) {
    if (l == 'F' || r == 'F') {
      return 'F';
    }
    if (l == 'N' || r == 'N') {
      return 'N';
    }
    return 'T';
  }
  static char Or(char l, char r) {
    if (l == 'T' || r == 'T') {
      return 'T';
    }
    if (l == 'N' || r == 'N') {
      return 'N';
    }
    return 'F';
  }
  static char Not(char v) { return v == 'T' ? 'F' : (v == 'F' ? 'T' : 'N'); }

  [[nodiscard]] char Eval(const Row& row) const {
    auto cmp = [](const Value& l, const std::string& o, const Value& r) {
      if (l.IsNull() || r.IsNull()) {
        return 'N';
      }
      if (o == "=") {
        return (l == r) ? 'T' : 'F';
      }
      if (o == "!=") {
        return (l != r) ? 'T' : 'F';
      }
      if (o == "<") {
        return (l < r) ? 'T' : 'F';
      }
      if (o == "<=") {
        return (l <= r) ? 'T' : 'F';
      }
      if (o == ">") {
        return (l > r) ? 'T' : 'F';
      }
      return (l >= r) ? 'T' : 'F';
    };
    switch (kind) {
      case Kind::kIntCmp:
        return cmp(
            row[static_cast<size_t>(col)], op,
            rhs_is_col ? row[static_cast<size_t>(rhs_col)] : Value(const_val));
      case Kind::kIntIsNull: {
        const bool is_null = row[static_cast<size_t>(col)].IsNull();
        return (negated ? !is_null : is_null) ? 'T' : 'F';
      }
      case Kind::kStrCmp: {
        const Value rhs = const_val == kStrA ? Value(std::string("a"))
                                             : Value(std::string("bb"));
        return cmp(row[static_cast<size_t>(col)], op, rhs);
      }
      case Kind::kDblCmp:
        return cmp(row[static_cast<size_t>(col)], op,
                   rhs_is_col ? row[static_cast<size_t>(rhs_col)]
                              : Value(static_cast<double>(const_val) * 0.5));
      case Kind::kStrIsNull: {
        const bool is_null = row[static_cast<size_t>(col)].IsNull();
        return (negated ? !is_null : is_null) ? 'T' : 'F';
      }
      case Kind::kInSubquery: {
        // x IN (S): NULL x or a NULL member with no match yields NULL;
        // negated form is the same under NOT (N stays N).  An empty S is
        // unconditional: x IN ∅ is FALSE and x NOT IN ∅ is TRUE, even for
        // NULL x.
        if (sub_vals.empty()) {
          return negated ? 'T' : 'F';
        }
        const Value& v = row[static_cast<size_t>(col)];
        bool saw_null = v.IsNull();
        bool matched = false;
        for (const Value& s : sub_vals) {
          if (s.IsNull()) {
            saw_null = true;
            continue;
          }
          if (!v.IsNull() && v == s) {
            matched = true;
          }
        }
        const char res = matched ? 'T' : (saw_null ? 'N' : 'F');
        return negated ? Not(res) : res;
      }
      case Kind::kQuantSub: {
        // op ANY folds to an OR-chain, op ALL to an AND-chain over the
        // snapshot (empty: ANY=FALSE, ALL=TRUE), matching both the
        // prepare-time fold and TryEvaluateQuantifiedComparison.
        if (::tinylamb::platform::GetEnv("TINYLAMB_SESSION_PRED_DEBUG") !=
            nullptr) {
          std::cerr << "[pred-debug] quant col=" << col << " op=" << op
                    << (sub_is_all ? " ALL" : " ANY") << " neg=" << negated
                    << " subn=" << sub_vals.size() << " render=" << Render()
                    << "\n";
        }
        auto cmp2 = [&cmp](const Value& l, const std::string& o,
                           const Value& r) { return cmp(l, o, r); };
        const Value& v = row[static_cast<size_t>(col)];
        char acc_all = 'T', acc_any = 'F';
        for (const Value& sv : sub_vals) {
          const char c = cmp2(v, op, sv);
          acc_all = And(acc_all, c);
          acc_any = Or(acc_any, c);
        }
        const char res = sub_is_all ? acc_all : acc_any;
        return negated ? Not(res) : res;
      }
      case Kind::kExistsSub: {
        const Value& v = row[static_cast<size_t>(col)];
        bool found = false;
        if (!v.IsNull()) {
          for (const Value& sv : sub_vals) {
            if (!sv.IsNull() && v == sv) {
              found = true;
            }
          }
        }
        return (found != negated) ? 'T' : 'F';
      }
      case Kind::kNot:
        return Not(left->Eval(row));
      case Kind::kBin:
        return op == "AND" ? And(left->Eval(row), right->Eval(row))
                           : Or(left->Eval(row), right->Eval(row));
    }
    return 'N';
  }

  [[nodiscard]] std::string Render() const {
    auto sql_const = [&]() { return const_val == kStrA ? "'a'" : "'bb'"; };
    switch (kind) {
      case Kind::kIntCmp: {
        const std::string rhs =
            rhs_is_col ? ColName(rhs_col) : std::to_string(const_val);
        return "(" + ColName(col) + " " + op + " " + rhs + ")";
      }
      case Kind::kIntIsNull:
      case Kind::kStrIsNull:
        return "(" + ColName(col) + " IS " + (negated ? "NOT " : "") + "NULL)";
      case Kind::kStrCmp:
        return "(" + ColName(col) + " " + op + " " + sql_const() + ")";
      case Kind::kDblCmp: {
        const std::string rhs =
            rhs_is_col ? ColName(rhs_col) : DblLit(const_val);
        return "(" + ColName(col) + " " + op + " " + rhs + ")";
      }
      case Kind::kInSubquery:
        return "(" + lhs_qual + (negated ? " NOT" : "") + " IN " + sub_render +
               ")";
      case Kind::kQuantSub:
        return std::string(negated ? "(NOT " : "(") + lhs_qual + " " + op +
               " " + (sub_is_all ? "ALL" : "ANY") + " " + sub_render + ")";
      case Kind::kExistsSub:
        return std::string(negated ? "(NOT " : "(") + "EXISTS (SELECT 1 FROM " +
               sub_table + " WHERE " + sub_qual + " = " + lhs_qual + "))";
      case Kind::kNot:
        return "(NOT " + left->Render() + ")";
      case Kind::kBin:
        return "(" + left->Render() + " " + op + " " + right->Render() + ")";
    }
    return "TRUE";
  }
};

using SPredPtr = std::unique_ptr<SPred>;

// Empty table list for predicate contexts that may never reference other
// relations (SET-expression CASE conditions).
const std::vector<MirrorTable> kNoTables;

// Where an IN-subquery may appear: kNone disables it; kConjunct allows it
// only at top-level WHERE conjuncts (under AND/NOT) where the QueryData path
// decorrelates it into a semi/anti join — under OR or inside a SET
// expression the engine keeps a per-row QueryExp which fails by design.
// kAnywhere additionally permits OR-nested positions, which only the
// relational SELECT path (e.g. INSERT ... SELECT) evaluates correctly.
enum class SubqMode { kNone, kConjunct, kAnywhere };

int PickTypedCol(Gen& g, const MirrorTable& t, ColType type);

SPredPtr GenPred(Gen& g, const MirrorTable& t,
                 const std::vector<MirrorTable>& all, int depth,
                 SubqMode subq) {
  if (depth <= 0 || g.Chance(40)) {
    const int col = g.PickCol(t);
    auto p = std::make_unique<SPred>();
    if (subq != SubqMode::kNone &&
        t.columns[static_cast<size_t>(col)].type == ColType::kInt &&
        g.Chance(28)) {
      // col [NOT] IN (SELECT int_col FROM tblN) — exercises the semi/anti
      // decorrelation path inside UPDATE/DELETE WHERE clauses.  The
      // subquery's relation must differ from the target: a self-referencing
      // subquery (t IN (SELECT ... FROM t)) cannot be decorrelated because
      // inner/outer scopes collide, so the engine rejects it by design.
      std::vector<const MirrorTable*> candidates;
      candidates.reserve(all.size() + 1);
      for (const MirrorTable& other : all) {
        if (other.name != t.name) {
          candidates.push_back(&other);
        }
      }
      if (subq == SubqMode::kAnywhere) {
        candidates.push_back(&t);  // relational path handles self-reference
      }
      if (!candidates.empty()) {
        const MirrorTable& sub_t = *candidates[static_cast<size_t>(
            g.Pick(0, static_cast<int>(candidates.size()) - 1))];
        std::vector<int> int_cols;
        int_cols.reserve(sub_t.columns.size());
        for (size_t i = 0; i < sub_t.columns.size(); ++i) {
          if (sub_t.columns[i].type == ColType::kInt) {
            int_cols.push_back(static_cast<int>(i));
          }
        }
        if (!int_cols.empty()) {
          const int sub_col = int_cols[static_cast<size_t>(
              g.Pick(0, static_cast<int>(int_cols.size()) - 1))];
          p->col = col;
          p->lhs_qual = t.name + "." + ColName(col);
          p->negated = g.Chance(35);
          p->sub_vals.reserve(sub_t.rows.size());
          for (const Row& r : sub_t.rows) {
            p->sub_vals.push_back(r[static_cast<size_t>(sub_col)]);
          }
          p->sub_render =
              "(SELECT " + ColName(sub_col) + " FROM " + sub_t.name + ")";
          const int flavor = g.Pick(0, 5);
          if (flavor == 0 || flavor == 1) {
            p->kind = SPred::Kind::kInSubquery;
            return p;
          }
          if (flavor == 2 || flavor == 3) {
            // `x op ANY/ALL (SELECT ...)`: the prepare-time fold rewrites it
            // to the AND/OR chain the mirror evaluates below.
            static constexpr std::array<const char*, 4> kQOps = {"=", "!=", "<",
                                                                 ">"};
            p->kind = SPred::Kind::kQuantSub;
            p->op = kQOps[static_cast<size_t>(g.Pick(0, 3))];
            p->sub_is_all = g.Chance(50);
            return p;
          }
          // Correlated EXISTS (per-row engine route; the mirror scans the
          // snapshot for the join-key equality).  A SELF-table subquery is
          // forbidden: the inner FROM shadows the outer qualifier, so
          // `EXISTS (SELECT 1 FROM t WHERE t.a = t.b)` reads fully
          // uncorrelated (a constant membership test) even though the
          // generator reads its own column as the outer key.  Fold back to
          // the IN flavor instead (Bug 58: mirror-vs-engine false positive).
          if (sub_t.name == t.name) {
            p->kind = SPred::Kind::kInSubquery;
            return p;
          }
          p->kind = SPred::Kind::kExistsSub;
          p->sub_table = sub_t.name;
          p->sub_qual = sub_t.name + "." + ColName(sub_col);
          return p;
        }
      }
    }
    if (t.columns[static_cast<size_t>(col)].type == ColType::kInt) {
      switch (g.Pick(0, 2)) {
        case 0: {
          static constexpr std::array<const char*, 6> kOps = {"=",  "!=", "<",
                                                              "<=", ">",  ">="};
          p->kind = SPred::Kind::kIntCmp;
          p->col = col;
          p->op = kOps[static_cast<size_t>(g.Pick(0, 5))];
          p->const_val = g.Pick(-3, 3);
          return p;
        }
        case 1: {
          p->kind = SPred::Kind::kIntCmp;
          p->col = col;
          static constexpr std::array<const char*, 4> kOps = {"=", "!=", "<",
                                                              ">="};
          p->op = kOps[static_cast<size_t>(g.Pick(0, 3))];
          int other = g.PickCol(t);
          while (static_cast<size_t>(other) >= t.columns.size() ||
                 t.columns[static_cast<size_t>(other)].type != ColType::kInt) {
            other = g.PickCol(t);
          }
          p->rhs_is_col = true;
          p->rhs_col = other;
          return p;
        }
        default:
          p->kind = SPred::Kind::kIntIsNull;
          p->col = col;
          p->negated = g.Chance(50);
          return p;
      }
    }
    if (t.columns[static_cast<size_t>(col)].type == ColType::kDbl) {
      if (g.Chance(70)) {
        static constexpr std::array<const char*, 6> kOps = {"=",  "!=", "<",
                                                            "<=", ">",  ">="};
        p->kind = SPred::Kind::kDblCmp;
        p->col = col;
        p->op = kOps[static_cast<size_t>(g.Pick(0, 5))];
        const int other = PickTypedCol(g, t, ColType::kDbl);
        if (other >= 0 && g.Chance(40)) {
          p->rhs_is_col = true;
          p->rhs_col = other;
        } else {
          p->const_val = g.Pick(-6, 6);
        }
      } else {
        p->kind = SPred::Kind::kIntIsNull;
        p->col = col;
        p->negated = g.Chance(50);
      }
      return p;
    }
    if (g.Chance(60)) {
      p->kind = SPred::Kind::kStrCmp;
      p->col = col;
      p->op = g.Chance(60) ? "=" : "!=";
      p->const_val = g.Pick(0, 1);
    } else {
      p->kind = SPred::Kind::kStrIsNull;
      p->col = col;
      p->negated = g.Chance(50);
    }
    return p;
  }
  auto p = std::make_unique<SPred>();
  if (g.Pick(0, 2) == 2) {
    p->kind = SPred::Kind::kNot;
    // NOT(...) is not a top-level conjunct: the decorrelator cannot see
    // through it, so only the relational path (kAnywhere) may carry a
    // subquery below a NOT.
    const SubqMode not_mode =
        subq == SubqMode::kAnywhere ? subq : SubqMode::kNone;
    p->left = GenPred(g, t, all, depth - 1, not_mode);
    return p;
  }
  p->kind = SPred::Kind::kBin;
  const bool is_and = g.Chance(55);
  p->op = is_and ? "AND" : "OR";
  // AND children stay top-level conjuncts (SplitConjuncts flattens them);
  // OR children do not, so kConjunct mode must disable subqueries there.
  const SubqMode child_mode =
      (subq == SubqMode::kConjunct && !is_and) ? SubqMode::kNone : subq;
  p->left = GenPred(g, t, all, depth - 1, child_mode);
  p->right = GenPred(g, t, all, depth - 1, child_mode);
  return p;
}

// ---------------------------------------------------------------------------
// SET-expression generator for UPDATE.  Renders SQL and mirrors the value
// against the PRE-update row (standard SQL: every SET expression sees the
// old row).  Exercises the expression engine in the DML write path.
// ---------------------------------------------------------------------------

struct SExpr {
  enum class Kind { kConst, kCol, kArith, kCoalesce, kConcat, kCase };
  Kind kind{Kind::kConst};
  bool is_str{false};
  bool is_dbl{false};
  bool const_null{false};
  int64_t const_val{0};  // INT literal, or kStrA/kStrB for strings
  int col{-1};
  std::string op;
  std::unique_ptr<SExpr> lhs, rhs;
  SPredPtr cond;                          // kCase only
  std::unique_ptr<SExpr> then_e, else_e;  // kCase only

  [[nodiscard]] StatusOr<Value> Eval(const Row& row) const {
    switch (kind) {
      case Kind::kConst:
        if (const_null) {
          return Value();
        }
        return is_str   ? Value(std::string(const_val == kStrA ? "a" : "bb"))
               : is_dbl ? Value(static_cast<double>(const_val) * 0.5)
                        : Value(const_val);
      case Kind::kCol:
        return row[static_cast<size_t>(col)];
      case Kind::kArith: {
        ASSIGN_OR_RETURN(Value, l, lhs->Eval(row));
        ASSIGN_OR_RETURN(Value, r, rhs->Eval(row));
        if (l.IsNull() || r.IsNull()) {
          return Value();
        }
        const int64_t lv = l.value.int_value;
        const int64_t rv = r.value.int_value;
        int64_t result = 0;
        bool overflow = false;
        if (op == "+") {
          overflow = __builtin_add_overflow(lv, rv, &result);
        } else if (op == "-") {
          overflow = __builtin_sub_overflow(lv, rv, &result);
        } else {
          overflow = __builtin_mul_overflow(lv, rv, &result);
        }
        if (overflow) {
          return Status::kIsInfinity;
        }
        return Value(result);
      }
      case Kind::kCoalesce: {
        ASSIGN_OR_RETURN(Value, l, lhs->Eval(row));
        if (l.IsNull()) {
          return rhs->Eval(row);
        }
        return l;
      }
      case Kind::kConcat: {
        ASSIGN_OR_RETURN(Value, l, lhs->Eval(row));
        if (l.IsNull()) {
          return Value();
        }
        return Value(std::string(l.value.varchar_value) + "!");
      }
      case Kind::kCase:
        return (cond->Eval(row) == 'T' ? then_e : else_e)->Eval(row);
    }
    return Value();
  }

  [[nodiscard]] std::string Render() const {
    switch (kind) {
      case Kind::kConst:
        if (const_null) {
          return "NULL";
        }
        return is_str   ? (const_val == kStrA ? "'a'" : "'bb'")
               : is_dbl ? DblLit(const_val)
                        : std::to_string(const_val);
      case Kind::kCol:
        return ColName(col);
      case Kind::kArith:
        return "(" + lhs->Render() + " " + op + " " + rhs->Render() + ")";
      case Kind::kCoalesce:
        return "COALESCE(" + lhs->Render() + ", " + rhs->Render() + ")";
      case Kind::kConcat:
        return "(" + lhs->Render() + " || '!')";
      case Kind::kCase:
        return "(CASE WHEN " + cond->Render() + " THEN " + then_e->Render() +
               " ELSE " + else_e->Render() + " END)";
    }
    return "NULL";
  }
};
using SExprPtr = std::unique_ptr<SExpr>;

int PickTypedCol(Gen& g, const MirrorTable& t, ColType type) {
  for (int tries = 0; tries < 8; ++tries) {
    const int c = g.PickCol(t);
    if (t.columns[static_cast<size_t>(c)].type == type) {
      return c;
    }
  }
  for (size_t i = 1; i < t.columns.size(); ++i) {
    if (t.columns[i].type == type) {
      return static_cast<int>(i);
    }
  }
  return -1;
}

SExprPtr GenLeafExpr(Gen& g, const MirrorTable& t, ColType type,
                     bool allow_null = true) {
  auto e = std::make_unique<SExpr>();
  e->is_str = type == ColType::kStr;
  e->is_dbl = type == ColType::kDbl;
  if (g.Chance(40)) {
    e->kind = SExpr::Kind::kConst;
    if (allow_null && g.Chance(15)) {
      e->const_null = true;
    } else {
      e->const_val = type == ColType::kInt   ? g.Pick(-3, 3)
                     : type == ColType::kDbl ? g.Pick(-6, 6)
                                             : g.Pick(0, 1);
    }
    return e;
  }
  e->kind = SExpr::Kind::kCol;
  e->col = PickTypedCol(g, t, type);
  if (e->col < 0) {  // no column of this type: fall back to a NULL constant
    e->kind = SExpr::Kind::kConst;
    e->const_null = true;
  }
  return e;
}

SExprPtr GenSetExpr(Gen& g, const MirrorTable& t, ColType type, int depth) {
  const int roll = g.Pick(0, 99);
  if (depth <= 0 || roll < 60) {
    return GenLeafExpr(g, t, type);
  }
  auto e = std::make_unique<SExpr>();
  e->is_str = type == ColType::kStr;
  e->is_dbl = type == ColType::kDbl;
  if (type == ColType::kDbl) {
    // No kArith: the mirror's arithmetic is INT64-only.  Leaves, COALESCE
    // and CASE still exercise the DOUBLE write path.
    if (roll < 80) {
      return GenLeafExpr(g, t, type);
    }
    if (roll < 90) {
      e->kind = SExpr::Kind::kCoalesce;
      e->lhs = GenLeafExpr(g, t, ColType::kDbl);
      e->rhs = GenLeafExpr(g, t, ColType::kDbl);
      return e;
    }
    e->kind = SExpr::Kind::kCase;
    e->cond = GenPred(g, t, kNoTables, 1, SubqMode::kNone);
    e->then_e = GenLeafExpr(g, t, type);
    e->else_e = GenLeafExpr(g, t, type);
    return e;
  }
  if (type == ColType::kInt) {
    if (roll < 80) {
      // The frontend rejects arithmetic on a literal NULL operand, so
      // arith children never render a bare NULL.
      e->kind = SExpr::Kind::kArith;
      e->op = g.Pick(0, 2) == 0 ? "+" : (g.Pick(0, 1) == 0 ? "-" : "*");
      e->lhs = GenLeafExpr(g, t, ColType::kInt, /*allow_null=*/false);
      e->rhs = GenLeafExpr(g, t, ColType::kInt, /*allow_null=*/false);
      return e;
    }
    if (roll < 90) {
      e->kind = SExpr::Kind::kCoalesce;
      e->lhs = GenLeafExpr(g, t, ColType::kInt);
      e->rhs = GenLeafExpr(g, t, ColType::kInt);
      return e;
    }
    e->kind = SExpr::Kind::kCase;
    e->cond = GenPred(g, t, kNoTables, 1, SubqMode::kNone);
    e->then_e = GenSetExpr(g, t, type, depth - 1);
    e->else_e = GenLeafExpr(g, t, type);
    return e;
  }
  if (roll < 80) {
    e->kind = SExpr::Kind::kConcat;
    e->lhs = GenLeafExpr(g, t, ColType::kStr);
    return e;
  }
  if (roll < 90) {
    e->kind = SExpr::Kind::kCoalesce;
    e->lhs = GenLeafExpr(g, t, ColType::kStr);
    e->rhs = GenLeafExpr(g, t, ColType::kStr);
    return e;
  }
  e->kind = SExpr::Kind::kCase;
  e->cond = GenPred(g, t, kNoTables, 1, SubqMode::kNone);
  e->then_e = GenLeafExpr(g, t, type);
  e->else_e = GenLeafExpr(g, t, type);
  return e;
}

// ---------------------------------------------------------------------------
// Value generation and mirror helpers.
// ---------------------------------------------------------------------------

constexpr int64_t kNullRepr = INT64_MIN;

// Returns {mirror int value (kNullRepr = NULL), SQL literal}.
std::pair<int64_t, std::string> GenIntValue(Gen& g) {
  if (g.Chance(20)) {
    return {kNullRepr, "NULL"};
  }
  const int64_t v = g.Pick(-3, 3);
  return {v, std::to_string(v)};
}

std::pair<int64_t, std::string> GenStrValue(Gen& g) {
  if (g.Chance(20)) {
    return {kNullRepr, "NULL"};
  }
  if (g.Chance(55)) {
    return {kStrA, "'a'"};
  }
  return {kStrB, "'bb'"};
}

std::pair<int64_t, std::string> GenDblValue(Gen& g) {
  if (g.Chance(20)) {
    return {kNullRepr, "NULL"};
  }
  const int64_t repr = g.Pick(-6, 6);
  return {repr, DblLit(repr)};
}

// {repr, literal} for any column type.
std::pair<int64_t, std::string> GenValue(Gen& g, ColType type) {
  switch (type) {
    case ColType::kInt:
      return GenIntValue(g);
    case ColType::kDbl:
      return GenDblValue(g);
    default:
      return GenStrValue(g);
  }
}

// Builds the mirror Row slot vector: u plus per-column values.
Row BuildRow(int64_t u,
             const std::vector<std::pair<int64_t, ColType>>& values) {
  std::vector<Value> cells;
  cells.reserve(values.size() + 1);
  cells.emplace_back(u);
  for (const auto& [repr, type] : values) {
    if (repr == kNullRepr) {
      cells.emplace_back();
    } else if (type == ColType::kInt) {
      cells.emplace_back(repr);
    } else if (type == ColType::kDbl) {
      cells.emplace_back(static_cast<double>(repr) * 0.5);
    } else {
      cells.emplace_back(repr == kStrA ? std::string("a") : std::string("bb"));
    }
  }
  return Row(cells);
}

bool KeyHasNull(const Row& row, const std::vector<int>& key) {
  return std::ranges::any_of(key, [&](const int slot) {
    return row[static_cast<size_t>(slot)] == Value();
  });
}

bool SameKey(const Row& a, const Row& b, const std::vector<int>& key) {
  return std::ranges::all_of(key, [&](const int slot) {
    return a[static_cast<size_t>(slot)] == b[static_cast<size_t>(slot)];
  });
}

// `rows` contains `candidate` at index `skip` (exempt: its own old entry);
// true if any other row owns the same non-NULL key image.
bool KeyCollides(const std::vector<Row>& rows, const Row& candidate,
                 const std::vector<int>& key, size_t skip) {
  if (KeyHasNull(candidate, key)) {
    return false;
  }
  for (size_t i = 0; i < rows.size(); ++i) {
    if (i == skip || KeyHasNull(rows[i], key)) {
      continue;
    }
    if (SameKey(rows[i], candidate, key)) {
      return true;
    }
  }
  return false;
}

// True if two distinct rows share the same non-NULL key image.
bool HasDuplicateKey(const std::vector<Row>& rows,
                     const std::vector<int>& key) {
  for (size_t i = 0; i < rows.size(); ++i) {
    if (KeyHasNull(rows[i], key)) {
      continue;
    }
    for (size_t j = i + 1; j < rows.size(); ++j) {
      if (!KeyHasNull(rows[j], key) && SameKey(rows[i], rows[j], key)) {
        return true;
      }
    }
  }
  return false;
}

std::string TypedValueString(const Value& v) {
  if (v.IsNull()) {
    return "NULL";
  }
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

std::string TypedRowString(const Row& r) {
  std::string out = "T[";
  for (size_t i = 0; i < r.Count(); ++i) {
    if (i > 0) {
      out += ", ";
    }
    out += TypedValueString(r[i]);
  }
  out += "]";
  return out;
}

std::vector<std::string> SortedDump(const std::vector<Row>& rows) {
  std::vector<std::string> out;
  out.reserve(rows.size());
  for (const Row& r : rows) {
    out.push_back(TypedRowString(r));
  }
  std::sort(out.begin(), out.end());
  return out;
}

// ---------------------------------------------------------------------------
// Engine helpers.
// ---------------------------------------------------------------------------

// Route differential: every third recorded statement runs through the
// relational interpreter instead of the optimizer, so the row mirror
// doubles as a plan-vs-interpreter oracle. The decision is keyed on the
// trace length (t.steps.size()), which replay rebuilds identically, so
// a flip trace stays route-aligned across .test replay. Gated by env so
// the long sweeps opt in explicitly.
bool RouteFlipFor(size_t ordinal) {
  static const bool force_relational =
      ::tinylamb::platform::GetEnv("TINYLAMB_SESSION_FORCE_RELATIONAL") !=
      nullptr;
  if (force_relational) {
    return true;
  }
  static const bool route_flip =
      ::tinylamb::platform::GetEnv("TINYLAMB_SESSION_ROUTE_FLIP") != nullptr;
  return route_flip && (ordinal % 3U) == 2U;
}

std::optional<std::vector<Row>> RunSelect(Database& db, TransactionContext& ctx,
                                          const std::string& sql,
                                          std::string* error) {
  SqlEngine engine(db);
  StatusOr<QueryResult> result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    *error = engine.LastError();
    return std::nullopt;
  }
  std::vector<Row> rows;
  Row row;
  // Next()/Drain() can escape an exception through the transitional
  // EXC-SHIM boundary; report it so the session diff is preserved.
  try {
    while (result.Value().Next(&row)) {
      rows.push_back(row);
    }
    // Lazy result: a mid-stream error would silently truncate the dump used
    // for state comparison — surface it as an error instead.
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

bool RunSql(Database& db, TransactionContext& ctx, const std::string& sql,
            bool /*force_relational*/ = false) {
  SqlEngine engine(db);
  StatusOr<QueryResult> result = engine.Execute(ctx, sql);
  // QueryResults are lazy: drain or the mutation never happens.
  if (!result.HasValue()) {
    return false;
  }
  static_cast<void>(result.Value().Drain());
  return result.Value().GetStatus() == Status::kSuccess;
}

// Same, but reports why the statement failed (prepare status vs the drain
// stream status) so an unexplained rejection names itself instead of
// surfacing as an empty LastError.
bool RunSqlWhy(Database& db, TransactionContext& ctx, const std::string& sql,
               bool /*force_relational*/, std::string* why,
               StatusCode* failure_code = nullptr) {
  if (failure_code != nullptr) {
    *failure_code = StatusCode::kSuccess;
  }
  SqlEngine engine(db);
  StatusOr<QueryResult> result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    if (failure_code != nullptr) {
      *failure_code = result.GetStatus().GetCode();
    }
    *why = "prepare: " + tinylamb::ToString(result.GetStatus()) + " " +
           engine.LastError();
    return false;
  }
  static_cast<void>(result.Value().Drain());
  if (result.Value().GetStatus() != Status::kSuccess) {
    if (failure_code != nullptr) {
      *failure_code = result.Value().GetStatus().GetCode();
    }
    *why = "stream: " + tinylamb::ToString(result.Value().GetStatus());
    return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
// Session driver shared by generation and replay.
// ---------------------------------------------------------------------------

// Executes one DDL pseudo-statement through the C++ index API.
bool ApplyDdl(Database& db, TransactionContext& ctx, const std::string& ddl,
              std::string* error, bool* rejected_as_duplicate = nullptr) {
  // "CREATE [UNIQUE] INDEX <name> ON <table> KEY(i,j) INCLUDE(k,l)"
  auto parse_slots =
      [](const std::string& text) -> std::optional<std::vector<slot_t>> {
    std::vector<slot_t> slots;
    size_t pos = 0;
    while (pos < text.size()) {
      const size_t comma = text.find(',', pos);
      const std::string part = text.substr(
          pos, comma == std::string::npos ? std::string::npos : comma - pos);
      // Replay inputs are arbitrary text: from_chars reports bad input
      // instead of throwing across the fuzzer's Status boundary.
      int parsed = 0;
      const char* begin = part.data();
      const char* end = begin + part.size();
      const auto result = std::from_chars(begin, end, parsed);
      if (result.ec != std::errc{} || result.ptr != end || parsed < 0 ||
          std::cmp_greater(parsed, std::numeric_limits<slot_t>::max())) {
        return std::nullopt;
      }
      slots.push_back(static_cast<slot_t>(parsed));
      if (comma == std::string::npos) {
        break;
      }
      pos = comma + 1;
    }
    return slots;
  };
  const bool is_unique = ddl.starts_with("CREATE UNIQUE INDEX ");
  const std::string prefix =
      is_unique ? "CREATE UNIQUE INDEX " : "CREATE INDEX ";
  const auto name_pos = ddl.find(prefix);
  if (name_pos == std::string::npos) {
    *error = "unknown ddl: " + ddl;
    return false;
  }
  // Replay inputs are arbitrary text: every delimiter must be present before
  // it is used as a substr length/offset (an npos value underflows into
  // std::out_of_range).
  const size_t name_end = ddl.find(" ON ", name_pos);
  const size_t key_pos = name_end == std::string::npos
                             ? std::string::npos
                             : ddl.find(" KEY(", name_end);
  const size_t key_end =
      key_pos == std::string::npos ? std::string::npos : ddl.find(')', key_pos);
  if (name_end == std::string::npos || key_pos == std::string::npos ||
      key_end == std::string::npos || name_end < name_pos + prefix.size() ||
      key_end < key_pos) {
    *error = "malformed ddl: " + ddl;
    return false;
  }
  const std::string name =
      ddl.substr(name_pos + prefix.size(), name_end - name_pos - prefix.size());
  const size_t inc_pos = ddl.find(" INCLUDE(", key_end);
  size_t inc_end = std::string::npos;
  if (inc_pos != std::string::npos) {
    inc_end = ddl.find(')', inc_pos);
    if (inc_end == std::string::npos) {
      *error = "malformed ddl (INCLUDE): " + ddl;
      return false;
    }
  }
  const std::string table = ddl.substr(name_end + strlen(" ON "),
                                       key_pos - name_end - strlen(" ON "));
  std::optional<std::vector<slot_t>> key = parse_slots(ddl.substr(
      key_pos + strlen(" KEY("), key_end - key_pos - strlen(" KEY(")));
  std::optional<std::vector<slot_t>> include;
  if (inc_pos != std::string::npos) {
    include = parse_slots(ddl.substr(inc_pos + strlen(" INCLUDE("),
                                     inc_end - inc_pos - strlen(" INCLUDE(")));
  }
  if (!key.has_value() ||
      (inc_pos != std::string::npos && !include.has_value())) {
    *error = "malformed ddl (slots): " + ddl;
    return false;
  }
  const IndexSchema schema(
      name, std::move(*key), include.value_or(std::vector<slot_t>{}),
      is_unique ? IndexMode::kUnique : IndexMode::kNonUnique);
  const Status status = db.CreateIndex(ctx, table, schema);
  if (status != Status::kSuccess) {
    if (rejected_as_duplicate != nullptr) {
      *rejected_as_duplicate = status == Status::kDuplicates;
    }
    *error = "CreateIndex failed: " + ddl;
    return false;
  }
  return true;
}

// Debug aid (TINYLAMB_SESSION_DEBUG_PAGES=1): dump a table's row-page
// chain so a mismatch report shows which page ids the scan walked and
// what type each page actually is.
std::string DebugDumpTableChain(TransactionContext& ctx,
                                const std::string& name) {
  if (::tinylamb::platform::GetEnv("TINYLAMB_SESSION_DEBUG_PAGES") == nullptr) {
    return "";
  }
  std::string report;
  StatusOr<std::shared_ptr<Table>> tbl = ctx.GetTable(name);
  if (!tbl.HasValue() || tbl.Value() == nullptr) {
    return "  page chain: <table " + name + " not found>\n";
  }
  PageManager* pm = ctx.txn_.GetPageManager();
  report +=
      "  page chain: first=" + std::to_string(tbl.Value()->FirstPageId()) +
      " last=" + std::to_string(tbl.Value()->LastPageId()) + "\n";
  page_id_t pid = tbl.Value()->FirstPageId();
  for (int hops = 0; pid != 0 && hops < 32; ++hops) {
    StatusOr<PageRef> ref = pm->GetPage(pid);
    if (!ref.HasValue()) {
      report += "    pid=" + std::to_string(pid) + " GetPage failed\n";
      break;
    }
    PageRef page = ref.MoveValue();
    report += "    pid=" + std::to_string(pid) +
              " type=" + std::to_string(static_cast<int>(page->Type()));
    if (page->Type() == PageType::kRowPage) {
      const RowPage& rp = page->body.row_page;
      report += " rows=" + std::to_string(rp.RowCount()) +
                " max=" + std::to_string(rp.RowMax()) +
                " page_lsn=" + std::to_string(page->PageLSN()) + " slots=[";
      for (slot_t s = 0; s < rp.RowMax(); ++s) {
        report += "{" + std::to_string(rp.IsSlotOccupied(s) ? 1 : 0) + "," +
                  std::to_string(rp.GetRow(s).size()) + "}";
      }
      report += "]";
      pid = rp.next_page_id_;
    } else {
      report += " <not a row page>\n";
      break;
    }
    report += "\n";
    report += ctx.txn_.DebugDumpVersionChains(page->PageID());
  }
  // Cross-check: a raw heap scan bypassing the SQL/plan layer.  If it
  // sees 0 rows while the engine returned phantom rows, the phantoms
  // came through a non-heap path (e.g. a stale secondary index).
  report +=
      "  indexes on table: " + std::to_string(tbl.Value()->IndexCount()) + "\n";
  Iterator scan = tbl.Value()->BeginFullScan(ctx.txn_);
  size_t raw_rows = 0;
  for (; scan.IsValid(); ++scan) {
    ++raw_rows;
  }
  report += "  raw BeginFullScan rows: " + std::to_string(raw_rows) + "\n";
  return report;
}

// Renders `rows` with a 4-space indent for mismatch reports.
std::string DumpLines(const std::vector<std::string>& rows) {
  std::string out;
  out.reserve(64);
  for (const std::string& r : rows) {
    out += "    " + r + "\n";
  }
  return out;
}

std::string CheckTable(Database& db, TransactionContext& ctx,
                       const MirrorTable& t, std::string* error) {
  const std::string sql = "SELECT * FROM " + t.name + " ORDER BY u;";
  auto got = RunSelect(db, ctx, sql, error);
  if (!got.has_value()) {
    return "engine error on check: " + sql + " :: " + *error + "\n";
  }
  const std::vector<std::string> expected = SortedDump(t.rows);
  const std::vector<std::string> actual = SortedDump(*got);
  if (expected == actual) {
    return "";
  }
  std::string report = "table " + t.name + ": mirror has " +
                       std::to_string(expected.size()) + " rows, engine has " +
                       std::to_string(actual.size()) + "\n";
  report += "  expected:\n" + DumpLines(expected);
  report += "  actual:\n" + DumpLines(actual);
  report += DebugDumpTableChain(ctx, t.name);
  // Show first differing row.
  for (size_t i = 0; i < std::max(expected.size(), actual.size()); ++i) {
    const std::string e = i < expected.size() ? expected[i] : "<missing>";
    const std::string a = i < actual.size() ? actual[i] : "<missing>";
    if (e != a) {
      report += "  first diff at " + std::to_string(i) + ": expected ";
      report += e;
      report += " vs actual ";
      report += a;
      report += "\n";
      break;
    }
  }
  return report;
}

// Index-independence probe: filter the first index key column by an
// equality or range predicate, compare the engine's answer (which may
// legitimately take the index, covering or skip-scan path) with the
// mirror's own 3-valued filter.  Returns "" on agreement.
std::string CheckIndexProbe(Database& db, TransactionContext& ctx, Gen& g,
                            const MirrorTable& t, const std::vector<int>& key,
                            std::string* sql,
                            std::vector<std::string>* expected,
                            std::string* error) {
  const int slot = key[0];
  const MirrorColumn& col = t.columns[static_cast<size_t>(slot)];
  const bool equality = g.Chance(60);
  // Half the probes key off an existing row (guaranteed hits), the rest
  // use arbitrary constants (mostly misses).
  Value probe;
  if (!t.rows.empty() && g.Chance(50)) {
    probe = t.rows[static_cast<size_t>(g.Pick(
        0, static_cast<int>(t.rows.size()) - 1))][static_cast<size_t>(slot)];
  } else if (col.type == ColType::kInt) {
    if (g.Chance(15)) {
      probe = Value();
    } else {
      probe = Value(static_cast<int64_t>(g.Pick(-4, 4)));
    }
  } else if (col.type == ColType::kStr) {
    if (g.Chance(15)) {
      probe = Value();
    } else {
      probe = Value(std::string(g.Chance(55) ? "a" : "bb"));
    }
  } else {
    if (g.Chance(15)) {
      probe = Value();
    } else {
      probe = Value(static_cast<double>(g.Pick(-6, 6)) * 0.5);
    }
  }
  const auto lit = [](const Value& v) {
    if (v.IsNull()) {
      return std::string("NULL");
    }
    if (v.type == ValueType::kVarChar) {
      return std::string("'") + std::string(v.value.varchar_value) + "'";
    }
    if (v.type == ValueType::kDouble) {
      return FormatDoubleShortest(v.value.double_value);
    }
    return std::to_string(v.value.int_value);
  };
  const char* op = "=";
  if (!equality) {
    static constexpr std::array<const char*, 4> kOps = {"<", "<=", ">", ">="};
    op = kOps[static_cast<size_t>(g.Pick(0, 3))];
  }
  *sql = "SELECT * FROM " + t.name + " WHERE " + ColName(slot) + " " + op +
         " " + lit(probe) + ";";
  auto got = RunSelect(db, ctx, *sql, error);
  if (!got.has_value()) {
    return "index probe engine error: " + *sql + " :: " + *error + "\n";
  }
  std::vector<Row> want;
  want.reserve(t.rows.size());
  for (const Row& r : t.rows) {
    const Value& v = r[static_cast<size_t>(slot)];
    if (v.IsNull() || probe.IsNull()) {
      continue;  // three-valued: any comparison with NULL is unknown
    }
    bool hit = false;
    switch (op[0]) {
      case '=':
        hit = (v == probe);
        break;
      case '<':
        hit = (op[1] == '=' ? v <= probe : v < probe);
        break;
      case '>':
        hit = (op[1] == '=' ? probe <= v : probe < v);
        break;
      default:
        hit = false;
    }
    if (hit) {
      want.push_back(r);
    }
  }
  *expected = SortedDump(want);
  const std::vector<std::string> actual = SortedDump(*got);
  if (*expected != actual) {
    std::string report = "index probe mismatch on " + t.name + " :: " + *sql +
                         "\n  mirror says " + std::to_string(expected->size()) +
                         " rows, engine says " + std::to_string(actual.size()) +
                         "\n";
    report += "  expected:\n" + DumpLines(*expected);
    report += "  actual:\n" + DumpLines(actual);
    return report;
  }

  // Also validate specialized index-only / skip-scan / min-max access paths
  // (IndexOnlyScan, SkipScanDistinct, MinMaxIndexPlan, 2nd-column SkipScan)
  // deterministically without perturbing `g`'s RNG stream.
  const size_t spec_kind = (t.rows.size() * 31 + static_cast<size_t>(slot) * 7 +
                            key.size() * 13 + static_cast<size_t>(op[0])) %
                           4;
  std::string spec_sql;
  std::vector<std::string> spec_expected;
  if (spec_kind == 0) {
    // Covering IndexOnlyScan: project only the leading index column.
    spec_sql = "SELECT " + ColName(slot) + " FROM " + t.name + " WHERE " +
               ColName(slot) + " " + op + " " + lit(probe) + ";";
    std::vector<Row> spec_want;
    spec_want.reserve(want.size());
    for (const Row& r : want) {
      spec_want.push_back(Row({r[static_cast<size_t>(slot)]}));
    }
    spec_expected = SortedDump(spec_want);
  } else if (spec_kind == 1) {
    // SkipScanDistinct: SELECT DISTINCT <leading_key_col> FROM t.
    spec_sql = "SELECT DISTINCT " + ColName(slot) + " FROM " + t.name + ";";
    std::vector<Row> spec_want;
    spec_want.reserve(t.rows.size());
    for (const Row& r : t.rows) {
      spec_want.push_back(Row({r[static_cast<size_t>(slot)]}));
    }
    spec_expected = SortedDump(spec_want);
    spec_expected.erase(std::unique(spec_expected.begin(), spec_expected.end()),
                        spec_expected.end());
  } else if (spec_kind == 2) {
    // MinMaxIndexPlan: SELECT MIN(col), MAX(col), COUNT(col) FROM t.
    spec_sql = "SELECT MIN(" + ColName(slot) + "), MAX(" + ColName(slot) +
               "), COUNT(" + ColName(slot) + ") FROM " + t.name + ";";
    Value min_v;
    Value max_v;
    int64_t cnt = 0;
    for (const Row& r : t.rows) {
      const Value& v = r[static_cast<size_t>(slot)];
      if (v.IsNull()) {
        continue;
      }
      ++cnt;
      if (min_v.IsNull() || v < min_v) {
        min_v = v;
      }
      if (max_v.IsNull() || max_v < v) {
        max_v = v;
      }
    }
    spec_expected = SortedDump({Row({min_v, max_v, Value(cnt)})});
  } else if (key.size() >= 2) {
    // Composite 2nd-key IndexSkipScan + IndexOnlyScan.
    const int slot1 = key[1];
    const MirrorColumn& col1 = t.columns[static_cast<size_t>(slot1)];
    Value probe1;
    if (!t.rows.empty()) {
      probe1 = t.rows[0][static_cast<size_t>(slot1)];
    } else if (col1.type == ColType::kInt) {
      probe1 = Value(int64_t{0});
    } else if (col1.type == ColType::kStr) {
      probe1 = Value(std::string("a"));
    } else {
      probe1 = Value(0.0);
    }
    spec_sql = "SELECT " + ColName(slot) + ", " + ColName(slot1) + " FROM " +
               t.name + " WHERE " + ColName(slot1) + " = " + lit(probe1) + ";";
    std::vector<Row> spec_want;
    spec_want.reserve(t.rows.size());
    for (const Row& r : t.rows) {
      const Value& v1 = r[static_cast<size_t>(slot1)];
      if (!v1.IsNull() && !probe1.IsNull() && v1 == probe1) {
        spec_want.push_back(
            Row({r[static_cast<size_t>(slot)], r[static_cast<size_t>(slot1)]}));
      }
    }
    spec_expected = SortedDump(spec_want);
  }

  if (!spec_sql.empty()) {
    auto spec_got = RunSelect(db, ctx, spec_sql, error);
    if (!spec_got.has_value()) {
      *sql = spec_sql;
      *expected = spec_expected;
      return "index specialized probe engine error: " + spec_sql +
             " :: " + *error + "\n";
    }
    const std::vector<std::string> spec_actual = SortedDump(*spec_got);
    *sql = spec_sql;
    *expected = spec_expected;
    if (spec_expected != spec_actual) {
      std::string report =
          "index specialized probe mismatch on " + t.name + " :: " + spec_sql +
          "\n  mirror says " + std::to_string(spec_expected.size()) +
          " rows, engine says " + std::to_string(spec_actual.size()) + "\n";
      report += "  expected:\n" + DumpLines(spec_expected);
      report += "  actual:\n" + DumpLines(spec_actual);
      return report;
    }
  }
  return "";
}

// ---------------------------------------------------------------------------
// Dual-transaction sessions: two contexts interleave point DML on one thread.
// Snapshot isolation means each context sees (committed at its own Begin) +
// its own writes, so the mirror keeps `committed`, a per-txn `view`, and an
// `owner` map tracking each txn's written keys.  A commit merges the txn's
// written keys from `view` into `committed` via ApplyDelta; an abort/crash
// drops them.  Write-write conflicts are deterministic under the default
// kLegacy deadlock policy: the would-be waiter's bounded intent wait can never
// be satisfied on a single thread, so the statement fails and nothing is
// applied.
// ---------------------------------------------------------------------------

int64_t RowU(const Row& r) { return r[0].value.int_value; }

MirrorTable* FindMirror(std::vector<MirrorTable>& v, const std::string& name) {
  for (MirrorTable& m : v) {
    if (m.name == name) {
      return &m;
    }
  }
  return nullptr;
}

const MirrorTable* FindMirror(const std::vector<MirrorTable>& v,
                              const std::string& name) {
  for (const MirrorTable& m : v) {
    if (m.name == name) {
      return &m;
    }
  }
  return nullptr;
}

void SortRowsByU(std::vector<Row>& rows) {
  std::sort(rows.begin(), rows.end(),
            [](const Row& a, const Row& b) { return RowU(a) < RowU(b); });
}

// Merges txn's writes — the exact key set it owns in |owner| — into
// committed.  Driving the merge by written keys (not by a value diff
// against the begin-time snapshot) matters: a txn can commit a write whose
// value equals its own snapshot image while the committed image differs —
// e.g. its base says 'a', another txn committed 'bb', and this txn writes
// 'a' back.  A value-diff merge would skip that key and lose the commit.
void ApplyDelta(std::vector<MirrorTable>& committed,
                const std::vector<MirrorTable>& view,
                const std::vector<std::pair<std::string, int64_t>>& written) {
  for (const auto& [name, u] : written) {
    MirrorTable* ct = FindMirror(committed, name);
    const MirrorTable* vt = FindMirror(view, name);
    if (ct == nullptr || vt == nullptr) {
      continue;  // dual sessions never DDL; defensive only
    }
    const Row* view_row = nullptr;
    for (const Row& r : vt->rows) {
      if (RowU(r) == u) {
        view_row = &r;
        break;
      }
    }
    auto it = std::find_if(ct->rows.begin(), ct->rows.end(),
                           [u](const Row& c) { return RowU(c) == u; });
    if (view_row == nullptr) {
      if (it != ct->rows.end()) {
        ct->rows.erase(it);
      }
    } else if (it != ct->rows.end()) {
      *it = *view_row;
    } else {
      ct->rows.push_back(*view_row);
    }
    SortRowsByU(ct->rows);
  }
}

// Uncommitted write/intent holder for one row in the dual-session mirror.
// vacant marks a pending delete: the slot is physically empty, so another
// transaction's DML scan skips it instead of conflicting on the intent.
// written marks an actual row modification — bare scan intents (a DML
// source scan write-intent-locks every occupied slot before resolving its
// head version) are NOT written and must never feed ApplyDelta at commit.
struct OwnerInfo {
  int txn;
  bool vacant;
  bool written;
};

// Keys txn |x| actually wrote (scan-held bare intents excluded), in (table, u)
// key order.
std::vector<std::pair<std::string, int64_t>> WrittenKeys(
    const std::map<std::pair<std::string, int64_t>, OwnerInfo>& owner, int x) {
  std::vector<std::pair<std::string, int64_t>> keys;
  keys.reserve(owner.size());
  for (const auto& [key, holder] : owner) {
    if (holder.txn == x && holder.written) {
      keys.push_back(key);
    }
  }
  return keys;
}

// Runs one dual-transaction session.  Shares the trace format with the
// single-txn driver; txn-1 steps serialize with a "2" suffix.
std::string RunDualTxnSession(Gen& g, bool verbose, SessionStats* stats,
                              SessionTrace* trace) {
  SessionTrace& t = *trace;
  ScopedDb sdb("sql_session_fuzz");
  if (!sdb) {
    if (stats != nullptr) {
      ++stats->skipped;
    }
    return "";
  }
  Database* db = sdb.get();
  // Both contexts execute on this single thread, so a conflicting writer's
  // holder cannot progress while the waiter parks; fail conflicts at once.
  db->SetDeadlockPolicy(Database::DeadlockPolicy::kNoWait);

  // ---- setup phase: schema + seed rows under one committed txn ----
  TransactionContext setup_ctx = db->BeginContext();
  std::vector<MirrorTable> committed;
  std::map<std::string, int64_t> next_u;
  const int table_count = g.Pick(1, 2);
  for (int i = 0; i < table_count; ++i) {
    MirrorTable m;
    m.name = "tbl" + std::to_string(i);
    m.columns.push_back({"u", ColType::kInt});
    std::string cols = "u INT64";
    const int col_count = g.Pick(2, 3);
    for (int c = 0; c < col_count; ++c) {
      const std::string cname = "c" + std::to_string(m.columns.size());
      const int roll = g.Pick(0, 99);
      if (roll < 50) {
        cols += ", " + cname + " INT64";
        m.columns.push_back({cname, ColType::kInt});
      } else if (roll < 80) {
        cols += ", " + cname + " VARCHAR(8)";
        m.columns.push_back({cname, ColType::kStr});
      } else {
        cols += ", " + cname + " DOUBLE";
        m.columns.push_back({cname, ColType::kDbl});
      }
    }
    const std::string sql = "CREATE TABLE " + m.name + " (" + cols + ");";
    std::string why;
    // Route-aligned with replay (contract at RouteFlipFor): the step's
    // generation route must equal RouteFlipFor(index it holds in the trace),
    // so generate through the same predicate instead of a hardcoded false.
    if (!RunSqlWhy(*db, setup_ctx, sql, RouteFlipFor(t.steps.size()), &why)) {
      t.steps.push_back({.sql = sql});
      std::string err = "dual setup CREATE TABLE rejected: ";
      err += sql;
      err += " :: ";
      err += why;
      err += "\n";
      return err;
    }
    t.steps.push_back({.sql = sql});
    next_u[m.name] = 0;
    const int seed_rows = g.Pick(2, 5);
    for (int r = 0; r < seed_rows; ++r) {
      std::vector<std::pair<int64_t, ColType>> values;
      values.reserve(m.columns.size() - 1);
      std::string tuple = "(" + std::to_string(next_u[m.name]++);
      for (size_t c = 1; c < m.columns.size(); ++c) {
        const auto [repr, lit] = GenValue(g, m.columns[c].type);
        values.emplace_back(repr, m.columns[c].type);
        tuple += ", " + lit;
      }
      tuple += ")";
      const std::string ins =
          "INSERT INTO " + m.name + " VALUES " + tuple + ";";
      if (!RunSqlWhy(*db, setup_ctx, ins, RouteFlipFor(t.steps.size()), &why)) {
        t.steps.push_back({.sql = ins});
        std::string err = "dual setup INSERT rejected: ";
        err += ins;
        err += " :: ";
        err += why;
        err += "\n";
        return err;
      }
      t.steps.push_back({.sql = ins});
      m.rows.push_back(BuildRow(next_u[m.name] - 1, values));
    }
    if (m.columns.size() > 1) {
      const std::string idx_sql =
          "CREATE INDEX idx_dual_" + m.name + " ON " + m.name + " KEY(1)";
      if (ApplyDdl(*db, setup_ctx, idx_sql, &why, nullptr)) {
        t.steps.push_back({.is_ddl = true, .sql = idx_sql});
        m.plain_keys.push_back({1});
      }
    }
    committed.push_back(std::move(m));
  }
  if (setup_ctx.txn_.PreCommit() != Status::kSuccess) {
    return "dual setup commit failed\n";
  }
  t.steps.push_back({.is_commit = true});
  if (stats != nullptr) {
    ++stats->commits;
  }

  // ---- dual phase ----
  // ctxs[static_cast<size_t>(0)] re-begins via the commit above's semantics;
  // begin both contexts.
  std::array<TransactionContext, 2> ctxs = {db->BeginContext(),
                                            db->BeginContext()};
  t.steps.push_back({.is_begin = true, .txn = 1});
  std::array<std::vector<MirrorTable>, 2> view = {committed, committed};
  // owner[(table,u)] = holder of an uncommitted write/intent on that row.
  std::map<std::pair<std::string, int64_t>, OwnerInfo> owner;

  auto check_txn = [&](int x) -> std::string {
    for (const MirrorTable& tab : view[static_cast<size_t>(x)]) {
      std::string error;
      const std::string mismatch =
          CheckTable(*db, ctxs[static_cast<size_t>(x)], tab, &error);
      if (verbose) {
        std::cerr << "[session][dual-check] txn" << x << " " << tab.name
                  << " rows=" << tab.rows.size()
                  << (mismatch.empty() ? " ok" : " MISMATCH") << "\n";
      }
      SessionCheck check;
      check.table = tab.name;
      check.after_step = t.steps.size() - 1;
      check.expected = SortedDump(tab.rows);
      check.txn = x;
      t.checks.push_back(std::move(check));
      if (stats != nullptr) {
        ++stats->checks;
      }
      if (!mismatch.empty()) {
        return "state mismatch on " + tab.name + " (txn " + std::to_string(x) +
               ") after step " + std::to_string(t.steps.size() - 1) + "\n" +
               mismatch;
      }
    }
    return "";
  };

  const int total_steps = g.Pick(15, 35);
  for (int step = 0; step < total_steps; ++step) {
    const int roll = g.Pick(1, 100);
    if (roll <= 9) {
      // Commit txn x: merge its delta into committed, re-begin fresh.
      const int x = g.Pick(0, 1);
      if (ctxs[static_cast<size_t>(x)].txn_.PreCommit() != Status::kSuccess) {
        return "dual commit failed for txn " + std::to_string(x) + " at step " +
               std::to_string(step) + "\n";
      }
      const auto written = WrittenKeys(owner, x);
      ApplyDelta(committed, view[static_cast<size_t>(x)], written);
      for (auto it = owner.begin(); it != owner.end();) {
        it = it->second.txn == x ? owner.erase(it) : std::next(it);
      }
      ctxs[static_cast<size_t>(x)] = db->BeginContext();
      view[static_cast<size_t>(x)] = committed;
      t.steps.push_back({.is_commit = true, .txn = x});
      if (stats != nullptr) {
        ++stats->commits;
      }
      if (std::string mismatch = check_txn(x); !mismatch.empty()) {
        return "post-commit " + mismatch;
      }
      continue;
    }
    if (roll <= 15) {
      const int x = g.Pick(0, 1);
      if (ctxs[static_cast<size_t>(x)].txn_.Abort() != Status::kSuccess) {
        return "dual abort failed for txn " + std::to_string(x) + " at step " +
               std::to_string(step) + "\n";
      }
      for (auto it = owner.begin(); it != owner.end();) {
        it = it->second.txn == x ? owner.erase(it) : std::next(it);
      }
      ctxs[static_cast<size_t>(x)] = db->BeginContext();
      view[static_cast<size_t>(x)] = committed;
      t.steps.push_back({.is_abort = true, .txn = x});
      if (stats != nullptr) {
        ++stats->aborts;
      }
      if (std::string mismatch = check_txn(x); !mismatch.empty()) {
        return "post-abort " + mismatch;
      }
      continue;
    }
    if (roll <= 19) {
      // Crash: BOTH in-flight transactions are loser-undone.
      if (!sdb.CrashAndReopen() || !sdb) {
        return "crash recovery failed to reopen database at step " +
               std::to_string(step) + "\n";
      }
      db = sdb.get();
      db->SetDeadlockPolicy(Database::DeadlockPolicy::kNoWait);
      ctxs[static_cast<size_t>(0)] = db->BeginContext();
      ctxs[static_cast<size_t>(1)] = db->BeginContext();
      owner.clear();
      view[static_cast<size_t>(0)] = committed;
      view[static_cast<size_t>(1)] = committed;
      t.steps.push_back({.is_crash = true});
      if (stats != nullptr) {
        ++stats->crashes;
      }
      if (std::string mismatch = check_txn(0); !mismatch.empty()) {
        return "post-crash " + mismatch;
      }
      if (std::string mismatch = check_txn(1); !mismatch.empty()) {
        return "post-crash " + mismatch;
      }
      continue;
    }
    if (roll <= 23) {
      const Status ckpt_st = db->WriteCheckpoint().GetStatus();
      if (ckpt_st != Status::kSuccess) {
        const std::string detail = ToString(ckpt_st);
        if (ckpt_st == Status::kNoSpace || IsHostDiskSpaceError(detail)) {
          return "";
        }
        return "dual checkpoint failed at step " + std::to_string(step) + ": " +
               detail + "\n";
      }
      t.steps.push_back({.is_checkpoint = true});
      if (stats != nullptr) {
        ++stats->checkpoints;
      }
      continue;
    }

    // Statement on a randomly chosen context.
    const int x = g.Pick(0, 1);
    MirrorTable* target = &view[static_cast<size_t>(x)][static_cast<size_t>(
        g.Pick(0, static_cast<int>(view[static_cast<size_t>(x)].size()) - 1))];
    const int oproll = g.Pick(1, 100);
    if (oproll <= 25) {
      // Check this txn's view of one table.
      std::string error;
      const std::string mismatch =
          CheckTable(*db, ctxs[static_cast<size_t>(x)], *target, &error);
      SessionCheck check;
      check.table = target->name;
      check.after_step = t.steps.size() - 1;
      check.expected = SortedDump(target->rows);
      check.txn = x;
      t.checks.push_back(std::move(check));
      if (stats != nullptr) {
        ++stats->checks;
      }
      if (!mismatch.empty()) {
        return "state mismatch on " + target->name + " (txn " +
               std::to_string(x) + ") after step " +
               std::to_string(t.steps.size() - 1) + "\n" + mismatch;
      }
      if (!target->plain_keys.empty()) {
        std::string probe_sql;
        std::vector<std::string> probe_expected;
        std::string probe_error;
        const std::string probe_report = CheckIndexProbe(
            *db, ctxs[static_cast<size_t>(x)], g, *target,
            target->plain_keys[0], &probe_sql, &probe_expected, &probe_error);
        SessionCheck probe;
        probe.table = target->name;
        probe.after_step = t.steps.size() - 1;
        probe.sql_override = probe_sql;
        probe.expected = probe_expected;
        probe.txn = x;
        t.checks.push_back(std::move(probe));
        if (stats != nullptr) {
          ++stats->index_probes;
        }
        if (!probe_report.empty()) {
          return probe_report;
        }
      }
      continue;
    }
    if (oproll <= 55 || target->rows.empty()) {
      // Single-row INSERT: fresh u, no predicted intent conflict (a failure
      // here means an insert slot race — record it and move on).
      const int64_t u = next_u[target->name]++;
      std::vector<std::pair<int64_t, ColType>> values;
      values.reserve(target->columns.size() - 1);
      std::string tuple = "(" + std::to_string(u);
      for (size_t c = 1; c < target->columns.size(); ++c) {
        const auto [repr, lit] = GenValue(g, target->columns[c].type);
        values.emplace_back(repr, target->columns[c].type);
        tuple += ", " + lit;
      }
      tuple += ")";
      const std::string sql =
          "INSERT INTO " + target->name + " VALUES " + tuple + ";";
      const bool flip = RouteFlipFor(t.steps.size());
      if (RunSql(*db, ctxs[static_cast<size_t>(x)], sql, flip)) {
        t.steps.push_back({.txn = x, .sql = sql});
        target->rows.push_back(BuildRow(u, values));
        owner[{target->name, u}] =
            OwnerInfo{.txn = x, .vacant = false, .written = true};
      } else {
        t.steps.push_back({.txn = x, .must_fail = true, .sql = sql});
        if (stats != nullptr) {
          ++stats->conflicts;
        }
      }
      continue;
    }

    // Single-row UPDATE or DELETE: WHERE t.u = <const>.  The DML source
    // scan takes a write intent on every physically occupied slot of the
    // table and resolves each row at its head version, so:
    //  - any uncommitted non-vacant write by the OTHER txn on this table
    //    makes the scan fail (write-intent conflict);
    //  - the predicate is evaluated on the committed head image, not this
    //    txn's snapshot — a row whose head moved is written at its NEW
    //    image, and a row whose head is gone is a vacuous no-op.
    const auto row_idx = static_cast<size_t>(
        g.Pick(0, static_cast<int>(target->rows.size()) - 1));
    const Row old_row = target->rows[row_idx];
    const int64_t u = RowU(old_row);
    const auto owner_it = owner.find({target->name, u});
    // The predicate peeks the target before retaining a write intent; intents
    // on other rows are released by the scan and cannot make this statement
    // conflict. Only a live write owned by the other transaction on this
    // exact row predicts a conflict.
    const bool predicted_conflict = owner_it != owner.end() &&
                                    owner_it->second.txn != x &&
                                    !owner_it->second.vacant;
    // The image the predicate sees for the target row: this txn's staged
    // image when it owns the row, else the committed head — and when the
    // committed table no longer has u (deleted or its slot reused), or the
    // other txn holds a pending delete on it, the position is dead/vacant
    // at head and the statement is a vacuous success.
    const MirrorTable* committed_tbl = FindMirror(committed, target->name);
    const Row* committed_row = nullptr;
    if (committed_tbl != nullptr) {
      for (const Row& r : committed_tbl->rows) {
        if (RowU(r) == u) {
          committed_row = &r;
          break;
        }
      }
    }
    const bool foreign_vacant = owner_it != owner.end() &&
                                owner_it->second.txn != x &&
                                owner_it->second.vacant;
    const Row* head_row = nullptr;
    if (!foreign_vacant) {
      // An own *written* intent means our staged image is the row's head;
      // a scan-only intent still resolves the committed head — the engine
      // re-reads through ReadVersion after taking the intent.
      head_row = (owner_it != owner.end() && owner_it->second.txn == x &&
                  owner_it->second.written)
                     ? &old_row
                     : committed_row;
    }
    std::string sql;
    std::vector<std::pair<int, SExprPtr>> sets;
    const bool is_update = g.Chance(55);
    if (is_update) {
      const int set_col =
          g.Pick(1, static_cast<int>(target->columns.size()) - 1);
      sets.emplace_back(
          set_col,
          GenSetExpr(g, *target,
                     target->columns[static_cast<size_t>(set_col)].type, 1));
      sql = "UPDATE " + target->name + " SET " + ColName(set_col) + " = " +
            sets[0].second->Render() + " WHERE " + target->name +
            ".u = " + std::to_string(u) + ";";
    } else {
      sql = "DELETE FROM " + target->name + " WHERE " + target->name +
            ".u = " + std::to_string(u) + ";";
    }
    const bool flip = RouteFlipFor(t.steps.size());
    const bool ok = RunSql(*db, ctxs[static_cast<size_t>(x)], sql, flip);
    if (predicted_conflict && ok) {
      return "concurrent write-intent violated: " + sql + " succeeded while" +
             " txn " +
             std::to_string(owner_it != owner.end() ? owner_it->second.txn
                                                    : 1 - x) +
             " holds uncommitted writes on " + target->name + "\n";
    }
    if (!ok) {
      t.steps.push_back({.txn = x, .must_fail = true, .sql = sql});
      if (stats != nullptr) {
        ++stats->conflicts;
      }
      continue;
    }
    t.steps.push_back({.txn = x, .sql = sql});
    // The scan's peek filter (`u = const`) releases the intent on every
    // slot it skips, and a vacuous scan releases all of them, so the only
    // intent the engine retains is the row actually written below.
    if (head_row == nullptr) {
      // Vacuous success: the predicate sees a dead/vacant position at head,
      // so nothing is written and our snapshot keeps showing the row.
      continue;
    }
    if (is_update) {
      // The written image is the head row with SET applied — columns the
      // statement does not touch take their head values, not the snapshot's.
      std::vector<std::pair<int, Value>> results;
      results.reserve(sets.size());
      for (const auto& [col, expr] : sets) {
        auto evaluated = expr->Eval(*head_row);
        if (!evaluated.HasValue()) {
          return "concurrent UPDATE accepted an overflowing expression: " +
                 sql + "\n";
        }
        results.emplace_back(col, evaluated.MoveValue());
      }
      target->rows[row_idx] = *head_row;
      for (const auto& [col, v] : results) {
        target->rows[row_idx][static_cast<size_t>(col)] = v;
      }
      owner[{target->name, u}] =
          OwnerInfo{.txn = x, .vacant = false, .written = true};
    } else {
      target->rows.erase(target->rows.begin() + static_cast<long>(row_idx));
      owner[{target->name, u}] =
          OwnerInfo{.txn = x, .vacant = true, .written = true};
    }
  }

  // ---- teardown: commit both, then check both views ----
  for (int x = 0; x < 2; ++x) {
    if (ctxs[static_cast<size_t>(x)].txn_.PreCommit() != Status::kSuccess) {
      return "dual teardown commit failed for txn " + std::to_string(x) + "\n";
    }
    const auto written = WrittenKeys(owner, x);
    ApplyDelta(committed, view[static_cast<size_t>(x)], written);
    ctxs[static_cast<size_t>(x)] = db->BeginContext();
    view[static_cast<size_t>(x)] = committed;
    t.steps.push_back({.is_commit = true, .txn = x});
    if (stats != nullptr) {
      ++stats->commits;
    }
    if (std::string mismatch = check_txn(x); !mismatch.empty()) {
      return "final " + mismatch;
    }
  }
  return "";
}

}  // namespace

std::string RunSessionIteration(std::mt19937& rng, bool verbose,
                                SessionStats* stats, SessionTrace* trace) {
  Gen g(rng);
  SessionTrace local;
  SessionTrace& t = (trace != nullptr) ? *trace : local;

  // ~30% of sessions run the dual-transaction interleaving driver: snapshot
  // isolation + write-intent conflicts are exercised that the single-txn
  // path cannot reach.
  if (g.Chance(30)) {
    return RunDualTxnSession(g, verbose, stats, &t);
  }

  ScopedDb sdb("sql_session_fuzz");
  if (!sdb) {
    if (stats != nullptr) {
      ++stats->skipped;
    }
    return "";
  }
  // Held as a pointer so a crash step can rebind to the reopened Database.
  Database* db = sdb.get();
  TransactionContext ctx = db->BeginContext();

  std::vector<MirrorTable> tables;
  // Committed mirror snapshot: an abort rolls the engine AND the mirror back
  // to this state (DDL is transactional — verified by catalog abort tests).
  std::vector<MirrorTable> committed_tables;
  int table_counter = 0;
  int index_counter = 0;
  std::string report;
  report.reserve(256);

  auto create_table = [&]() -> bool {
    const std::string name = "tbl" + std::to_string(table_counter++);
    std::string cols = "u INT64";
    MirrorTable m;
    m.name = name;
    m.columns.push_back({"u", ColType::kInt});
    const int col_count = g.Pick(2, 3);
    for (int i = 0; i < col_count; ++i) {
      const std::string cname = "c" + std::to_string(m.columns.size());
      const int roll = g.Pick(0, 99);
      if (roll < 50) {
        cols += ", " + cname + " INT64";
        m.columns.push_back({cname, ColType::kInt});
      } else if (roll < 80) {
        cols += ", " + cname + " VARCHAR(8)";
        m.columns.push_back({cname, ColType::kStr});
      } else {
        cols += ", " + cname + " DOUBLE";
        m.columns.push_back({cname, ColType::kDbl});
      }
    }
    const std::string sql = "CREATE TABLE " + name + " (" + cols + ");";
    if (verbose) {
      std::cerr << "[session][stmt] " << sql << "\n";
    }
    std::string why;
    if (!RunSqlWhy(*db, ctx, sql, RouteFlipFor(t.steps.size()), &why)) {
      t.steps.push_back({.sql = sql});
      report = "CREATE TABLE rejected: " + sql + " :: " + why + "\n";
      return false;
    }
    t.steps.push_back({.sql = sql});
    tables.push_back(std::move(m));
    return true;
  };

  // Two independent create_table() calls: the repetition is the point, not
  // a copy-paste error.
  if (!create_table() ||  // NOLINT(misc-redundant-expression)
      !create_table()) {
    return report;
  }

  // Checks every mirrored table against the engine right now; used after
  // commit/abort boundaries to pin the post-boundary state sharply.
  auto check_all_tables = [&]() -> std::string {
    for (const MirrorTable& tab : tables) {
      std::string error;
      const std::string mismatch = CheckTable(*db, ctx, tab, &error);
      SessionCheck check;
      check.table = tab.name;
      check.after_step = t.steps.size() - 1;
      check.expected = SortedDump(tab.rows);
      t.checks.push_back(std::move(check));
      if (stats != nullptr) {
        ++stats->checks;
      }
      if (!mismatch.empty()) {
        return "state mismatch on " + tab.name + " after step " +
               std::to_string(t.steps.size() - 1) + "\n" + mismatch;
      }
      if (!tab.plain_keys.empty()) {
        // Re-validate the index access path itself: after a crash this
        // exercises REDOne index pages; after a checkpoint, dirty-flushed
        // ones.
        const std::vector<int>& key = tab.plain_keys[0];
        std::string probe_sql;
        std::vector<std::string> probe_expected;
        std::string probe_error;
        const std::string probe_report = CheckIndexProbe(
            *db, ctx, g, tab, key, &probe_sql, &probe_expected, &probe_error);
        SessionCheck probe;
        probe.table = tab.name;
        probe.after_step = t.steps.size() - 1;
        probe.sql_override = probe_sql;
        probe.expected = probe_expected;
        t.checks.push_back(std::move(probe));
        if (stats != nullptr) {
          ++stats->index_probes;
        }
        if (!probe_report.empty()) {
          return probe_report;
        }
      }
    }
    return "";
  };

  const int total_steps = g.Pick(25, 60);
  for (int step = 0; step < total_steps; ++step) {
    // Commit boundary: periodic PreCommit exercises WAL + cross-txn reads.
    if (step > 0 && step % 8 == 0) {
      if (ctx.txn_.PreCommit() != Status::kSuccess) {
        return "PreCommit failed at step " + std::to_string(step) + "\n";
      }
      ctx = db->BeginContext();
      committed_tables = tables;
      if (verbose) {
        std::cerr << "[session][stmt] --COMMIT--\n";
      }
      t.steps.push_back({.is_ddl = false, .is_commit = true, .sql = {}});
      if (stats != nullptr) {
        ++stats->commits;
      }
    } else if (step > 0 && g.Chance(9)) {
      // Abort boundary: Transaction::Abort walks the undo chain (ARIES CLR),
      // rolling back DML, DDL, and index builds since the last commit.
      if (ctx.txn_.Abort() != Status::kSuccess) {
        return "Abort failed at step " + std::to_string(step) + "\n";
      }
      ctx = db->BeginContext();
      tables = committed_tables;
      if (verbose) {
        std::cerr << "[session][stmt] --ABORT--\n";
      }
      t.steps.push_back(
          {.is_ddl = false, .is_commit = false, .is_abort = true, .sql = {}});
      if (stats != nullptr) {
        ++stats->aborts;
      }
      if (std::string mismatch = check_all_tables(); !mismatch.empty()) {
        return "post-abort " + mismatch;
      }
    } else if (step > 0 && g.Chance(4)) {
      // Crash boundary: discard the buffer pool and reopen the same files.
      // ARIES recovery must restore exactly the committed mirror — REDO for
      // committed work, loser-UNDO for the in-flight transaction (which the
      // mirror treats as an abort), free-list rebuild, index/catalog redo.
      if (!sdb.CrashAndReopen() || !sdb) {
        return "crash recovery failed to reopen database at step " +
               std::to_string(step) + "\n";
      }
      db = sdb.get();
      ctx = db->BeginContext();
      tables = committed_tables;
      t.steps.push_back({.is_ddl = false,
                         .is_commit = false,
                         .is_abort = false,
                         .is_crash = true,
                         .sql = {}});
      if (stats != nullptr) {
        ++stats->crashes;
      }
      if (std::string mismatch = check_all_tables(); !mismatch.empty()) {
        return "post-crash " + mismatch;
      }
    } else if (step > 0 && g.Chance(6)) {
      // Checkpoint boundary: force a fuzzy checkpoint mid-transaction.  The
      // visible state must not change (the ATT snapshot may even carry this
      // still-open transaction), but a later crash now replays from the
      // DPT rather than LSN 0 — a materially different recovery path.
      const Status ckpt_st = db->WriteCheckpoint().GetStatus();
      if (ckpt_st != Status::kSuccess) {
        const std::string detail = ToString(ckpt_st);
        if (ckpt_st == Status::kNoSpace || IsHostDiskSpaceError(detail)) {
          return "";
        }
        return "checkpoint failed at step " + std::to_string(step) + ": " +
               detail + "\n";
      }
      if (verbose) {
        std::cerr << "[session][stmt] --CHECKPOINT--\n";
      }
      t.steps.push_back({.is_checkpoint = true});
      if (stats != nullptr) {
        ++stats->checkpoints;
      }
      if (std::string mismatch = check_all_tables(); !mismatch.empty()) {
        for (size_t si = 0; si < t.steps.size(); ++si) {
          std::cerr << "[session][trace] step" << si << " "
                    << (t.steps[si].is_commit
                            ? "--COMMIT--"
                            : (t.steps[si].is_abort
                                   ? "--ABORT--"
                                   : (t.steps[si].is_checkpoint
                                          ? "--CHECKPOINT--"
                                          : (t.steps[si].is_crash
                                                 ? "--CRASH--"
                                                 : t.steps[si].sql))))
                    << "\n";
        }
        return "post-checkpoint " + mismatch;
      }
    }

    MirrorTable* target = tables.empty()
                              ? nullptr
                              : &tables[static_cast<size_t>(g.Pick(
                                    0, static_cast<int>(tables.size()) - 1))];

    enum class Op {
      kInsert,
      kUpdate,
      kDelete,
      kCheck,
      kIndex,
      kDropTable,
      kCreateTable,
      kAnalyze,
      kMerge,
      kForUpdate
    };
    Op op = Op::kCheck;
    const int roll = g.Pick(1, 100);
    // The nullptr branch and the small-table branch share a body by design:
    // both refill the table list.
    if (target == nullptr) {  // NOLINT(bugprone-branch-clone)
      op = Op::kCreateTable;
    } else if (static_cast<int>(tables.size()) >= 3 && roll <= 8) {
      op = Op::kDropTable;
    } else if (roll <= 35 && target->rows.size() < 45) {
      op = Op::kInsert;
    } else if (roll <= 55) {
      op = Op::kUpdate;
    } else if (roll <= 65) {
      op = Op::kDelete;
    } else if (roll <= 75 && target->columns.size() >= 2) {
      op = Op::kIndex;
    } else if (roll <= 80 && static_cast<int>(tables.size()) < 3) {
      op = Op::kCreateTable;
    } else if (roll <= 86) {
      // ANALYZE refreshes persisted statistics + bumps the schema epoch —
      // invisible to the row mirror but it walks the stats LSM index inside
      // the open transaction, so abort/crash must roll it back cleanly.
      op = Op::kAnalyze;
    } else if (roll <= 90 && !target->rows.empty() &&
               target->unique_keys.empty()) {
      // MERGE INTO with WHEN MATCHED (UPDATE / DELETE) and WHEN NOT MATCHED
      // (INSERT) against a single-row inline source table on unique key `u`.
      op = Op::kMerge;
    } else if (roll <= 93 && !target->rows.empty()) {
      // SELECT ... FOR UPDATE acquires row write-intents without mutating
      // logical rows; must compose cleanly with later DML/ABORT/CHECKPOINT.
      op = Op::kForUpdate;
    } else {
      op = Op::kCheck;
    }

    switch (op) {
      case Op::kInsert: {
        if (g.Chance(30) && !target->rows.empty()) {
          // INSERT ... SELECT: projection inside the DML write path.  The
          // new u key is `u + next_u` so keys stay unique and ascending.
          const SPredPtr pred =
              GenPred(g, *target, tables, 1, SubqMode::kAnywhere);
          std::vector<SExprPtr> exprs;
          exprs.reserve(target->columns.size());
          auto bump_u = std::make_unique<SExpr>();
          bump_u->kind = SExpr::Kind::kArith;
          bump_u->op = "+";
          auto u_col = std::make_unique<SExpr>();
          u_col->kind = SExpr::Kind::kCol;
          u_col->col = 0;
          auto u_off = std::make_unique<SExpr>();
          u_off->kind = SExpr::Kind::kConst;
          u_off->const_val = target->next_u;
          bump_u->lhs = std::move(u_col);
          bump_u->rhs = std::move(u_off);
          exprs.push_back(std::move(bump_u));
          for (size_t i = 1; i < target->columns.size(); ++i) {
            exprs.push_back(GenSetExpr(g, *target, target->columns[i].type,
                                       /*depth=*/1));
          }
          std::string sql = "INSERT INTO " + target->name + " SELECT ";
          for (size_t i = 0; i < exprs.size(); ++i) {
            sql += (i == 0 ? "" : ", ") + exprs[i]->Render();
          }
          sql += " FROM " + target->name + " WHERE " + pred->Render() + ";";
          const int64_t next_u = target->next_u;
          const size_t existing = target->rows.size();
          std::vector<Row> added;
          added.reserve(existing);
          bool expect_overflow = false;
          for (size_t i = 0; i < existing; ++i) {
            const Row& row = target->rows[i];
            if (pred->Eval(row) != 'T') {
              continue;
            }
            std::vector<Value> cells;
            cells.reserve(exprs.size());
            for (const SExprPtr& e : exprs) {
              auto evaluated = e->Eval(row);
              if (!evaluated.HasValue()) {
                expect_overflow = true;
                break;
              }
              cells.push_back(evaluated.MoveValue());
            }
            if (expect_overflow) {
              break;
            }
            added.emplace_back(std::move(cells));
          }
          bool has_active_key = false;
          for (const std::vector<int>& key : target->unique_keys) {
            if (std::find(key.begin(), key.end(), 0) == key.end()) {
              has_active_key = true;
            }
          }
          if (!expect_overflow && has_active_key && added.size() != 1) {
            // Multi-row (or vacuous) projections against an active unique
            // index have order-dependent intermediate states; only a
            // single-row insert has a deterministic verdict, and a
            // vacuous one can collide mid-batch anyway.  Skip the step.
            break;
          }
          bool expect_dup = false;
          if (added.size() == 1) {
            for (const std::vector<int>& key : target->unique_keys) {
              if (KeyCollides(target->rows, added[0], key,
                              target->rows.size())) {
                expect_dup = true;
                break;
              }
            }
          }
          if (verbose) {
            std::cerr << "[session][stmt] " << sql << "\n";
          }
          std::string why;
          const bool ok =
              RunSqlWhy(*db, ctx, sql, RouteFlipFor(t.steps.size()), &why);
          if (expect_overflow) {
            t.steps.push_back({.must_fail = true, .sql = sql});
            if (ok || why.find("integer overflow") == std::string::npos) {
              std::string error =
                  "INSERT SELECT did not report the predicted integer "
                  "overflow: ";
              error += sql;
              error += " :: ";
              error += why;
              error += '\n';
              return error;
            }
            break;
          }
          if (expect_dup) {
            if (ok) {
              t.steps.push_back({.must_fail = true, .sql = sql});
              return "unique-violating INSERT SELECT unexpectedly accepted "
                     "at step " +
                     std::to_string(step) + ": " + sql + "\n";
            }
            t.steps.push_back({.must_fail = true, .sql = sql});
            break;
          }
          if (!ok) {
            t.steps.push_back({.sql = sql});
            std::string err = "INSERT SELECT rejected: ";
            err += sql;
            err += " :: ";
            err += why;
            err += "\n";
            return err;
          }
          t.steps.push_back({.sql = sql});
          for (Row& r : added) {
            target->rows.push_back(std::move(r));
          }
          // New u values are old_u + next_u; keep next_u above every key.
          target->next_u = (next_u * 2) + 1;
          break;
        }
        std::vector<std::pair<int64_t, ColType>> values;
        values.reserve(target->columns.size() - 1);
        std::string tuple = "(" + std::to_string(target->next_u++);
        for (size_t i = 1; i < target->columns.size(); ++i) {
          const auto [repr, lit] = GenValue(g, target->columns[i].type);
          values.emplace_back(repr, target->columns[i].type);
          tuple += ", " + lit;
        }
        tuple += ")";
        std::string sql;
        if (g.Chance(25)) {
          // Column-list insert with a shuffled order: the engine must map
          // values positionally onto the listed columns, not ordinal ones.
          std::vector<int> order;
          order.reserve(target->columns.size());
          for (size_t i = 0; i < target->columns.size(); ++i) {
            order.push_back(static_cast<int>(i));
          }
          for (size_t i = order.size() - 1; i > 0; --i) {
            std::swap(
                order[i],
                order[static_cast<size_t>(g.Pick(0, static_cast<int>(i)))]);
          }
          std::string col_list = "(u";
          std::string lit_list = "(" + std::to_string(target->next_u - 1);
          for (const int i : order) {
            if (i == 0) {
              continue;
            }
            col_list += ", c" + std::to_string(i);
            // values[j] holds the literal for column j + 1 (column 0 is u).
            const int64_t repr = values[static_cast<size_t>(i - 1)].first;
            const ColType ct = values[static_cast<size_t>(i - 1)].second;
            lit_list += ", " + (repr == kNullRepr     ? "NULL"
                                : ct == ColType::kInt ? std::to_string(repr)
                                : ct == ColType::kDbl
                                    ? DblLit(repr)
                                    : (repr == kStrA ? "'a'" : "'bb'"));
          }
          col_list += ")";
          lit_list += ")";
          sql = "INSERT INTO " + target->name;
          sql += " ";
          sql += col_list;
          sql += " VALUES ";
          sql += lit_list;
          sql += ";";
        } else {
          sql = "INSERT INTO " + target->name;
          sql += " VALUES ";
          sql += tuple;
          sql += ";";
        }
        // Unique-key prediction: u is fresh by construction, so a collision
        // can only come from a unique index over the other columns.
        const Row candidate = BuildRow(target->next_u - 1, values);
        bool expect_dup = false;
        for (const std::vector<int>& key : target->unique_keys) {
          if (KeyCollides(target->rows, candidate, key, target->rows.size())) {
            expect_dup = true;
            break;
          }
        }
        if (verbose) {
          std::cerr << "[session][stmt] " << sql << "\n";
        }
        std::string why;
        const bool ok =
            RunSqlWhy(*db, ctx, sql, RouteFlipFor(t.steps.size()), &why);
        if (expect_dup) {
          if (ok) {
            t.steps.push_back({.must_fail = true, .sql = sql});
            return "unique-violating INSERT unexpectedly accepted at step " +
                   std::to_string(step) + ": " + sql + "\n";
          }
          t.steps.push_back({.must_fail = true, .sql = sql});
          break;
        }
        if (!ok) {
          t.steps.push_back({.sql = sql});
          std::string message;
          message += "INSERT rejected: ";
          message += sql;
          message += " :: ";
          message += why;
          message += '\n';
          return message;
        }
        t.steps.push_back({.sql = sql});
        target->rows.push_back(candidate);
        break;
      }
      case Op::kUpdate: {
        // Debug aid: quantified/EXISTS predicates expose snapshot drift
        // instantly; check right after applying them (env-gated).
        const bool dbg_pred = ::tinylamb::platform::GetEnv(
                                  "TINYLAMB_SESSION_CHECK_QUANT") != nullptr;
        const SPredPtr pred =
            GenPred(g, *target, tables, g.Pick(1, 2), SubqMode::kConjunct);
        const int set_col =
            g.Pick(1, static_cast<int>(target->columns.size()) - 1);
        std::vector<std::pair<int, SExprPtr>> sets;
        if (g.Chance(45)) {
          // Expression SET: column refs, arithmetic, COALESCE, CASE, string
          // concat — every SET expression sees the pre-update row.
          sets.emplace_back(
              set_col,
              GenSetExpr(g, *target,
                         target->columns[static_cast<size_t>(set_col)].type,
                         1));
          if (g.Chance(20) && target->columns.size() >= 3) {
            int c2 = g.Pick(1, static_cast<int>(target->columns.size()) - 1);
            if (c2 != set_col) {
              if (g.Chance(40) &&
                  target->columns[static_cast<size_t>(c2)].type ==
                      target->columns[static_cast<size_t>(set_col)].type) {
                // Swap-style: SET cX = cY, cY = cX — both RHS must see the
                // pre-update row (a sequential-assign engine loses this).
                auto lhs_ref = std::make_unique<SExpr>();
                lhs_ref->kind = SExpr::Kind::kCol;
                lhs_ref->col = c2;
                auto rhs_ref = std::make_unique<SExpr>();
                rhs_ref->kind = SExpr::Kind::kCol;
                rhs_ref->col = set_col;
                sets.emplace_back(c2, std::move(rhs_ref));
                sets[0].second = std::move(lhs_ref);
              } else {
                sets.emplace_back(
                    c2, GenSetExpr(
                            g, *target,
                            target->columns[static_cast<size_t>(c2)].type, 0));
              }
            }
          }
        } else {
          auto lit = std::make_unique<SExpr>();
          lit->is_str = target->columns[static_cast<size_t>(set_col)].type ==
                        ColType::kStr;
          lit->is_dbl = target->columns[static_cast<size_t>(set_col)].type ==
                        ColType::kDbl;
          if (g.Chance(25)) {
            lit->const_null = true;
          } else {
            lit->const_val = lit->is_str   ? g.Pick(0, 1)
                             : lit->is_dbl ? g.Pick(-6, 6)
                                           : g.Pick(-3, 3);
          }
          sets.emplace_back(set_col, std::move(lit));
        }
        std::string sql = "UPDATE " + target->name + " SET ";
        for (size_t i = 0; i < sets.size(); ++i) {
          sql += (i == 0 ? "" : ", ") + ColName(sets[i].first) + " = " +
                 sets[i].second->Render();
        }
        sql += " WHERE " + pred->Render() + ";";
        // Unique-key oracle.  A SET that touches a column covered by a
        // UNIQUE index must not put two live rows on the same non-NULL key
        // image.  Multi-row statements that touch covered columns can
        // collide transiently depending on the engine's scan order, so
        // those degrade to a column no unique index covers.
        std::vector<size_t> match_idx;
        match_idx.reserve(target->rows.size());
        for (size_t i = 0; i < target->rows.size(); ++i) {
          if (pred->Eval(target->rows[i]) == 'T') {
            match_idx.push_back(i);
          }
        }
        auto key_covered = [&](int col) {
          return std::ranges::any_of(
              target->unique_keys, [&](const std::vector<int>& key) {
                return std::find(key.begin(), key.end(), 0) == key.end() &&
                       std::find(key.begin(), key.end(), col) != key.end();
              });
        };
        bool touches_key = false;
        for (const auto& [col, expr] : sets) {
          if (key_covered(col)) {
            touches_key = true;
          }
        }
        if (touches_key && match_idx.size() > 1) {
          int free_col = -1;
          for (int c = 1; std::cmp_less(c, target->columns.size()); ++c) {
            if (!key_covered(c)) {
              free_col = c;
              break;
            }
          }
          if (free_col < 0) {
            continue;  // every column is key-covered: skip the step
          }
          sets.clear();
          auto lit = std::make_unique<SExpr>();
          lit->kind = SExpr::Kind::kConst;
          lit->is_str = target->columns[static_cast<size_t>(free_col)].type ==
                        ColType::kStr;
          lit->is_dbl = target->columns[static_cast<size_t>(free_col)].type ==
                        ColType::kDbl;
          if (g.Chance(25)) {
            lit->const_null = true;
          } else {
            lit->const_val = lit->is_str   ? g.Pick(0, 1)
                             : lit->is_dbl ? g.Pick(-6, 6)
                                           : g.Pick(-3, 3);
          }
          sets.emplace_back(free_col, std::move(lit));
          sql = "UPDATE " + target->name + " SET " + ColName(free_col) + " = " +
                sets[0].second->Render() + " WHERE " + pred->Render() + ";";
          touches_key = false;
        }
        bool expect_overflow = false;
        std::vector<std::pair<size_t, Row>> updated;
        updated.reserve(match_idx.size());
        for (const size_t index : match_idx) {
          const Row& previous = target->rows[index];
          Row row = previous;
          for (const auto& [col, expr] : sets) {
            auto evaluated = expr->Eval(previous);
            if (!evaluated.HasValue()) {
              expect_overflow = true;
              break;
            }
            row[static_cast<size_t>(col)] = evaluated.MoveValue();
          }
          if (expect_overflow) {
            break;
          }
          updated.emplace_back(index, std::move(row));
        }
        bool expect_dup = false;
        if (!expect_overflow && touches_key && !updated.empty()) {
          const auto& [index, row] = updated.front();
          for (const auto& key : target->unique_keys) {
            if (KeyCollides(target->rows, row, key, index)) {
              expect_dup = true;
              break;
            }
          }
        }
        if (verbose) {
          std::cerr << "[session][stmt] " << sql << "\n";
        }
        std::string why;
        const bool ok =
            RunSqlWhy(*db, ctx, sql, RouteFlipFor(t.steps.size()), &why);
        if (expect_overflow) {
          t.steps.push_back({.must_fail = true, .sql = sql});
          if (ok || why.find("integer overflow") == std::string::npos) {
            std::string error =
                "UPDATE did not report the predicted integer overflow: ";
            error += sql;
            error += " :: ";
            error += why;
            error += '\n';
            return error;
          }
          break;
        }
        if (expect_dup) {
          if (ok) {
            t.steps.push_back({.must_fail = true, .sql = sql});
            return "unique-violating UPDATE unexpectedly accepted at step " +
                   std::to_string(step) + ": " + sql + "\n";
          }
          t.steps.push_back({.must_fail = true, .sql = sql});
          break;
        }
        if (!ok) {
          t.steps.push_back({.sql = sql});
          std::string err = "UPDATE rejected: ";
          err += sql;
          err += " :: ";
          err += why;
          err += "\n";
          return err;
        }
        t.steps.push_back({.sql = sql});
        for (auto& [index, row] : updated) {
          target->rows[index] = std::move(row);
        }
        if (dbg_pred) {
          if (std::string mismatch = check_all_tables(); !mismatch.empty()) {
            std::string quant_report = "post-UPDATE(quant) ";
            quant_report += mismatch;
            quant_report += " stmt: ";
            quant_report += sql;
            quant_report += "\n";
            return quant_report;
          }
        }
        break;
      }
      case Op::kDelete: {
        const SPredPtr pred = g.Chance(15)
                                  ? nullptr
                                  : GenPred(g, *target, tables, g.Pick(1, 2),
                                            SubqMode::kConjunct);
        const std::string sql = pred ? "DELETE FROM " + target->name +
                                           " WHERE " + pred->Render() + ";"
                                     : "DELETE FROM " + target->name + ";";
        std::string why;
        if (!RunSqlWhy(*db, ctx, sql, RouteFlipFor(t.steps.size()), &why)) {
          t.steps.push_back({.sql = sql});
          std::string err = "DELETE rejected: ";
          err += sql;
          err += " :: ";
          err += why;
          err += "\n";
          return err;
        }
        t.steps.push_back({.sql = sql});
        std::vector<Row> kept;
        kept.reserve(target->rows.size());
        for (Row& row : target->rows) {
          if (pred != nullptr && pred->Eval(row) != 'T') {
            kept.push_back(std::move(row));
          }
        }
        target->rows = std::move(kept);
        break;
      }
      case Op::kIndex: {
        const std::string idx_name = "idx" + std::to_string(index_counter++);
        const bool make_unique = g.Chance(35);
        std::vector<int> key_slots;
        std::string key_list;
        if (make_unique && g.Chance(50)) {
          // The u column is unique by construction: always creatable, and
          // every later INSERT/UPDATE collides only through the OTHER
          // unique specs or the engine-side bookkeeping.
          key_slots = {0};
          key_list = "0";
        } else {
          key_slots.push_back(g.PickCol(*target));
          key_list = std::to_string(key_slots[0]);
          if (g.Chance(30) && target->columns.size() >= 2) {
            int second = g.PickCol(*target);
            if (second != key_slots[0]) {
              key_slots.push_back(second);
              key_list += "," + std::to_string(second);
            }
          }
        }
        std::string ddl =
            make_unique ? "CREATE UNIQUE INDEX " : "CREATE INDEX ";
        ddl += idx_name;
        ddl += " ON ";
        ddl += target->name;
        ddl += " KEY(";
        ddl += key_list;
        ddl += ")";
        if (!make_unique && g.Chance(40)) {
          ddl += " INCLUDE(" + std::to_string(g.PickCol(*target));
          ddl += ")";
        }
        // NULL-exempt duplicate detection decides the engine's verdict
        // before we ask it.  Accepting a duplicating build or rejecting a
        // clean one is a uniqueness bug.
        bool dup = false;
        if (make_unique) {
          dup = HasDuplicateKey(target->rows, key_slots);
        }
        std::string error;
        error.reserve(64);
        bool rejected_dup = false;
        const bool ok = ApplyDdl(*db, ctx, ddl, &error, &rejected_dup);
        if (make_unique && dup) {
          if (ok) {
            t.steps.push_back({.is_ddl = true, .must_fail = true, .sql = ddl});
            std::string dup_report =
                "unique index on duplicate key unexpectedly created at step ";
            dup_report += std::to_string(step);
            dup_report += ": ";
            dup_report += ddl;
            dup_report += "\n";
            return dup_report;
          }
          if (!rejected_dup) {
            t.steps.push_back({.is_ddl = true, .must_fail = true, .sql = ddl});
            std::string message =
                "unique index creation failed for a non-duplicate reason "
                "at step ";
            message += std::to_string(step);
            message += ": ";
            message += ddl;
            message += " :: ";
            message += error;
            message += '\n';
            return message;
          }
          t.steps.push_back({.is_ddl = true, .must_fail = true, .sql = ddl});
          break;
        }
        if (!ok) {
          t.steps.push_back({.is_ddl = true, .sql = ddl});
          std::string msg = "index DDL failed at step ";
          msg += std::to_string(step);
          msg += ": ";
          msg += ddl;
          msg += " :: ";
          msg += error;
          msg += "\n";
          return msg;
        }
        if (make_unique) {
          target->unique_keys.push_back(key_slots);
        } else {
          target->plain_keys.push_back(key_slots);
        }
        t.steps.push_back({.is_ddl = true, .sql = ddl});
        if (stats != nullptr) {
          ++stats->indexes_created;
        }
        break;
      }
      case Op::kDropTable: {
        const std::string sql = "DROP TABLE " + target->name + ";";
        std::string why;
        if (!RunSqlWhy(*db, ctx, sql, RouteFlipFor(t.steps.size()), &why)) {
          t.steps.push_back({.sql = sql});
          std::string err = "DROP TABLE rejected: ";
          err += sql;
          err += " :: ";
          err += why;
          err += "\n";
          return err;
        }
        t.steps.push_back({.sql = sql});
        tables.erase(std::remove_if(tables.begin(), tables.end(),
                                    [&](const MirrorTable& tab) {
                                      return tab.name == target->name;
                                    }),
                     tables.end());
        if (stats != nullptr) {
          ++stats->tables_dropped;
        }
        break;
      }
      case Op::kCreateTable: {
        if (!create_table()) {
          return report;
        }
        break;
      }
      case Op::kAnalyze: {
        const std::string sql = "ANALYZE " + target->name + ";";
        std::string why;
        if (!RunSqlWhy(*db, ctx, sql, RouteFlipFor(t.steps.size()), &why)) {
          t.steps.push_back({.sql = sql});
          std::string err = "ANALYZE rejected: ";
          err += sql;
          err += " :: ";
          err += why;
          err += "\n";
          return err;
        }
        t.steps.push_back({.sql = sql});
        break;
      }
      case Op::kForUpdate: {
        const auto pos = static_cast<size_t>(
            g.Pick(0, static_cast<int>(target->rows.size()) - 1));
        const int64_t u = RowU(target->rows[pos]);
        const std::string sql = "SELECT u FROM " + target->name +
                                " WHERE u = " + std::to_string(u) +
                                " FOR UPDATE;";
        std::string why;
        // FOR UPDATE is rejected on the relational fallback route by design,
        // so always run on the normal route (force_relational = false).
        if (!RunSqlWhy(*db, ctx, sql, /*force_relational=*/false, &why)) {
          t.steps.push_back({.sql = sql});
          std::string err = "SELECT FOR UPDATE rejected: ";
          err += sql;
          err += " :: ";
          err += why;
          err += "\n";
          return err;
        }
        t.steps.push_back({.sql = sql});
        break;
      }
      case Op::kMerge: {
        // Choose whether the single-row source matches an existing `u` (65%)
        // or inserts a fresh `target->next_u` (35%).
        const bool match_existing = g.Chance(65) && !target->rows.empty();
        const size_t match_pos =
            match_existing ? static_cast<size_t>(g.Pick(
                                 0, static_cast<int>(target->rows.size()) - 1))
                           : target->rows.size();
        const int64_t su =
            match_existing ? RowU(target->rows[match_pos]) : target->next_u;
        std::vector<std::pair<int64_t, ColType>> src_values;
        src_values.reserve(target->columns.size() - 1);
        std::string src_select = "SELECT " + std::to_string(su) + " AS su";
        std::string ins_vals = "(src.su";
        for (size_t i = 1; i < target->columns.size(); ++i) {
          // Use non-NULL literals in the inline SELECT so GoogleSQL infers the
          // exact column type (INT64 / VARCHAR / DOUBLE) without CAST.
          const ColType ct = target->columns[i].type;
          int64_t repr = 0;
          std::string lit;
          if (ct == ColType::kInt) {
            repr = g.Pick(-3, 3);
            lit = std::to_string(repr);
          } else if (ct == ColType::kDbl) {
            repr = g.Pick(-6, 6);
            lit = DblLit(repr);
          } else {
            repr = g.Chance(55) ? kStrA : kStrB;
            lit = (repr == kStrA ? "'a'" : "'bb'");
          }
          src_values.emplace_back(repr, ct);
          const std::string alias = "sc" + std::to_string(i);
          src_select.append(", ").append(lit).append(" AS ").append(alias);
          ins_vals.append(", src.").append(alias);
        }
        ins_vals += ")";
        std::string sql = "MERGE INTO ";
        sql.append(target->name)
            .append(" USING (")
            .append(src_select)
            .append(") AS src ON ")
            .append(target->name)
            .append(".u = src.su WHEN MATCHED AND ")
            .append(target->name)
            .append(
                ".c1 IS NOT NULL THEN UPDATE SET c1 = src.sc1 "
                "WHEN MATCHED THEN DELETE "
                "WHEN NOT MATCHED THEN INSERT VALUES ")
            .append(ins_vals)
            .append(";");
        if (verbose) {
          std::cerr << "[session][stmt] " << sql << "\n";
        }
        std::string why;
        if (!RunSqlWhy(*db, ctx, sql, RouteFlipFor(t.steps.size()), &why)) {
          t.steps.push_back({.sql = sql});
          std::string err = "MERGE rejected: ";
          err += sql;
          err += " :: ";
          err += why;
          err += "\n";
          return err;
        }
        t.steps.push_back({.sql = sql});
        if (match_existing) {
          Row& r = target->rows[match_pos];
          if (!r[1].IsNull()) {
            const Row built = BuildRow(su, src_values);
            r[1] = built[1];
          } else {
            target->rows.erase(target->rows.begin() +
                               static_cast<ptrdiff_t>(match_pos));
          }
        } else {
          target->rows.push_back(BuildRow(su, src_values));
          ++target->next_u;
        }
        break;
      }
      case Op::kCheck: {
        std::string error;
        error.reserve(64);
        const std::string mismatch = CheckTable(*db, ctx, *target, &error);
        if (verbose) {
          std::cerr << "[session][check] " << target->name
                    << " rows=" << target->rows.size()
                    << (mismatch.empty() ? " ok" : " MISMATCH") << "\n";
        }
        SessionCheck check;
        check.table = target->name;
        check.after_step = t.steps.size() - 1;
        check.expected = SortedDump(target->rows);
        t.checks.push_back(std::move(check));
        if (stats != nullptr) {
          ++stats->checks;
        }
        if (!mismatch.empty()) {
          return "state mismatch after step " +
                 std::to_string(t.steps.size() - 1) + " (" +
                 t.steps.back().sql + ")\n" + mismatch;
        }
        if (!target->plain_keys.empty() && g.Chance(70)) {
          // Index-independence probe: same predicate through the engine's
          // index/covering/skip-scan paths must equal the mirror filter.
          const std::vector<int>& key = target->plain_keys[static_cast<size_t>(
              g.Pick(0, static_cast<int>(target->plain_keys.size()) - 1))];
          std::string probe_sql;
          std::vector<std::string> probe_expected;
          std::string probe_error;
          const std::string probe_report =
              CheckIndexProbe(*db, ctx, g, *target, key, &probe_sql,
                              &probe_expected, &probe_error);
          SessionCheck probe;
          probe.table = target->name;
          probe.after_step = t.steps.size() - 1;
          probe.sql_override = probe_sql;
          probe.expected = probe_expected;
          t.checks.push_back(std::move(probe));
          if (stats != nullptr) {
            ++stats->index_probes;
          }
          if (verbose) {
            std::cerr << "[session][probe] " << probe_sql
                      << (probe_report.empty() ? " ok" : " MISMATCH") << "\n";
          }
          if (!probe_report.empty()) {
            return probe_report;
          }
        }
        break;
      }
    }
  }

  // Failing-subquery DML guard (2026-11-10 audit High #21): when a table is
  // non-empty, `DELETE ... WHERE NOT EXISTS (SELECT 1 FROM tbl s WHERE 1 /
  // (s.u - s.u) > 0)` must fail with a division-by-zero error rather than
  // treating the aborted subquery stream as empty (`NOT EXISTS = TRUE`) and
  // wiping the table.
  for (const MirrorTable& tbl : tables) {
    if (tbl.rows.empty()) {
      continue;
    }
    const std::string fail_dml = "DELETE FROM " + tbl.name +
                                 " WHERE NOT EXISTS (SELECT 1 FROM " +
                                 tbl.name + " s WHERE 1 / (s.u - s.u) > 0);";
    std::string why;
    const bool ok =
        RunSqlWhy(*db, ctx, fail_dml, RouteFlipFor(t.steps.size()), &why);
    if (ok) {
      return "failing-subquery DELETE unexpectedly succeeded: " + fail_dml +
             "\n";
    }
    SessionStep fail_step;
    fail_step.sql = fail_dml;
    fail_step.must_fail = true;
    t.steps.push_back(std::move(fail_step));
    break;
  }

  // Final full check of every surviving table.
  if (std::string mismatch = check_all_tables(); !mismatch.empty()) {
    return "final " + mismatch;
  }

  if (stats != nullptr) {
    stats->statements = static_cast<int>(t.steps.size());
  }
  return "";
}

namespace {

std::string ExecuteSessionTrace(
    SessionTrace* trace,
    const std::vector<std::string>* refreshable_failure_sql, bool verbose) {
  if (trace == nullptr || trace->steps.empty()) {
    return "malformed trace: no steps";
  }
  // Replay consumes checks in step order. Out-of-order after_step values (a
  // hand edit or a bad Cut) would leave every later check unexecuted and the
  // partial trace would replay green. Require the recorded order to be sane.
  for (size_t i = 1; i < trace->checks.size(); ++i) {
    if (trace->checks[i].after_step < trace->checks[i - 1].after_step) {
      return "malformed trace: checks are not ordered by after_step";
    }
  }
  ScopedDb sdb("sql_session_replay");
  if (!sdb) {
    return "failed to create replay database\n";
  }
  Database* db = sdb.get();
  db->SetDeadlockPolicy(Database::DeadlockPolicy::kNoWait);
  // Context 0 begins implicitly; context 1 begins at "-- begin2" so its
  // snapshot timestamp matches generation exactly.
  std::array<std::optional<TransactionContext>, 2> ctxs;
  ctxs[static_cast<size_t>(0)].emplace(db->BeginContext());
  // Rebuild the mirror from the executed statements (CREATE TABLE shapes the
  // columns; INSERT/UPDATE/DELETE effects are re-derived by re-execution).
  // The expected dumps in the trace carry the ground truth, so the replay
  // only needs to compare against them.
  std::vector<std::string> report;
  size_t check_index = 0;
  for (size_t i = 0; i < trace->steps.size(); ++i) {
    const SessionStep& step = trace->steps[i];
    std::string error;
    error.reserve(64);
    if (!step.is_crash && !step.is_checkpoint && !step.is_begin &&
        !ctxs[static_cast<size_t>(step.txn)].has_value()) {
      return "malformed trace: step " + std::to_string(i) +
             " uses a context that was never begun\n";
    }
    if (step.is_begin) {
      ctxs[static_cast<size_t>(step.txn)].emplace(db->BeginContext());
    } else if (step.is_commit) {
      // Reproduce the original transaction boundary: everything committed so
      // far must become visible to a fresh context, exactly as during
      // generation.
      if (ctxs[static_cast<size_t>(step.txn)]->txn_.PreCommit() !=
          Status::kSuccess) {
        return "replay commit failed at step " + std::to_string(i) + "\n";
      }
      ctxs[static_cast<size_t>(step.txn)].emplace(db->BeginContext());
    } else if (step.is_abort) {
      if (ctxs[static_cast<size_t>(step.txn)]->txn_.Abort() !=
          Status::kSuccess) {
        return "replay abort failed at step " + std::to_string(i) + "\n";
      }
      ctxs[static_cast<size_t>(step.txn)].emplace(db->BeginContext());
    } else if (step.is_crash) {
      if (!sdb.CrashAndReopen() || !sdb) {
        return "replay crash reopen failed at step " + std::to_string(i) + "\n";
      }
      db = sdb.get();
      db->SetDeadlockPolicy(Database::DeadlockPolicy::kNoWait);
      ctxs[static_cast<size_t>(0)].emplace(db->BeginContext());
      if (ctxs[static_cast<size_t>(1)].has_value()) {
        ctxs[static_cast<size_t>(1)].emplace(db->BeginContext());
      }
    } else if (step.is_checkpoint) {
      // Same fuzzy checkpoint as generation: no transaction boundary, no
      // state change — it only moves where a later crash replays from.
      const Status ckpt_st =
          db->WriteCheckpoint(step.allow_checkpoint_compaction).GetStatus();
      if (ckpt_st != Status::kSuccess) {
        return "replay checkpoint failed at step " + std::to_string(i) + ": " +
               ToString(ckpt_st) + "\n";
      }
    } else if (step.is_ddl) {
      bool rejected_dup = false;
      const bool ddl_ok = ApplyDdl(*db, *ctxs[static_cast<size_t>(step.txn)],
                                   step.sql, &error, &rejected_dup);
      if (step.must_fail) {
        if (ddl_ok || !rejected_dup) {
          return "replay unique-index DDL did not reproduce the duplicate "
                 "rejection at step " +
                 std::to_string(i) + ": " + step.sql + "\n";
        }
      } else if (!ddl_ok) {
        return "replay ddl failed at step " + std::to_string(i) + ": " +
               step.sql + " :: " + error + "\n";
      }
    } else {
      std::string why;
      StatusCode failure_code = StatusCode::kSuccess;
      const bool ok = RunSqlWhy(*db, *ctxs[static_cast<size_t>(step.txn)],
                                step.sql, RouteFlipFor(i), &why, &failure_code);
      const bool refreshable =
          refreshable_failure_sql != nullptr &&
          std::find(refreshable_failure_sql->begin(),
                    refreshable_failure_sql->end(),
                    step.sql) != refreshable_failure_sql->end();
      if (step.must_fail) {
        if (ok) {
          if (refreshable) {
            trace->steps[i].must_fail = false;
          } else {
            return "replay statement unexpectedly succeeded at step " +
                   std::to_string(i) + ": " + step.sql +
                   " (generation observed a conflict)\n";
          }
        }
      } else if (!ok) {
        if (refreshable && failure_code == StatusCode::kConflicts) {
          trace->steps[i].must_fail = true;
        } else {
          return "replay statement failed at step " + std::to_string(i) + ": " +
                 step.sql + " :: " + why + "\n";
        }
      }
    }
    while (check_index < trace->checks.size() &&
           trace->checks[check_index].after_step == i) {
      SessionCheck& check = trace->checks[check_index];
      if (!ctxs[static_cast<size_t>(check.txn)].has_value()) {
        return "malformed trace: check on unbegun context\n";
      }
      const std::string check_sql =
          check.sql_override.empty()
              ? "SELECT * FROM " + check.table + " ORDER BY u;"
              : check.sql_override;
      auto got = RunSelect(*db, *ctxs[static_cast<size_t>(check.txn)],
                           check_sql, &error);
      if (!got.has_value()) {
        return "replay check failed on " + check.table + " :: " + error + "\n";
      }
      const bool typed_expected = refreshable_failure_sql != nullptr ||
                                  check.expected.empty() ||
                                  check.expected[0].starts_with("T[");
      std::vector<std::string> actual;
      actual.reserve(got->size());
      for (const Row& r : *got) {
        actual.push_back(typed_expected ? TypedRowString(r) : r.ToString());
      }
      std::sort(actual.begin(), actual.end());
      if (refreshable_failure_sql != nullptr) {
        check.expected = std::move(actual);
      } else {
        std::vector<std::string> expected = check.expected;
        std::sort(expected.begin(), expected.end());
        if (expected != actual) {
          std::string mismatch = "replay mismatch on " + check.table +
                                 " after step " + std::to_string(i) + "\n";
          mismatch += "  expected:\n" + DumpLines(expected);
          mismatch += "  actual:\n" + DumpLines(actual);
          mismatch += DebugDumpTableChain(*ctxs[static_cast<size_t>(check.txn)],
                                          check.table);
          return mismatch;
        }
      }
      if (verbose) {
        std::cerr << "[session][replay-check] " << check.table << " ok\n";
      }
      ++check_index;
    }
  }
  if (check_index != trace->checks.size()) {
    // A check with after_step >= steps.size() is never reached by the loop.
    // Confirm every recorded check actually ran; otherwise a trace whose
    // trailing steps were removed would still be reported as "fixed".
    return "malformed trace: " +
           std::to_string(trace->checks.size() - check_index) +
           " recorded check(s) were never reached (after_step >= steps.size())";
  }
  return "";
}

}  // namespace

std::string ReplaySessionTrace(const SessionTrace& trace, bool verbose) {
  SessionTrace copy = trace;
  return ExecuteSessionTrace(&copy, /*refreshable_failure_sql=*/nullptr,
                             verbose);
}

std::string RefreshSessionTrace(
    SessionTrace* trace,
    const std::vector<std::string>& refreshable_failure_sql, bool verbose) {
  return ExecuteSessionTrace(trace, &refreshable_failure_sql, verbose);
}

std::string SerializeSessionTest(uint64_t seed, const SessionTrace& trace,
                                 const std::string& failure_summary) {
  std::string out = std::string(kTestHeader) + "\n";
  out += "-- seed: " + std::to_string(seed) + "\n";
  size_t check_index = 0;
  for (size_t i = 0; i < trace.steps.size(); ++i) {
    const SessionStep& step = trace.steps[i];
    // Dual-transaction sessions tag context-1 directives with a "2" suffix;
    // context-0 lines stay identical to single-txn traces.
    const std::string sfx = step.txn == 1 ? "2" : "";
    if (step.is_begin) {
      out += "-- begin" + sfx + "\n";
    } else if (step.is_commit) {
      out += "-- commit" + sfx + "\n";
    } else if (step.is_abort) {
      out += "-- abort" + sfx + "\n";
    } else if (step.is_crash) {
      out += "-- crash\n";
    } else if (step.is_checkpoint) {
      out += step.allow_checkpoint_compaction ? "-- checkpoint\n"
                                              : "-- heap-checkpoint\n";
    } else if (step.must_fail && step.is_ddl) {
      out += "-- ddlfail" + sfx + ": " + step.sql + "\n";
    } else if (step.must_fail) {
      out += "-- fail" + sfx + ": " + step.sql + "\n";
    } else {
      out += std::string(step.is_ddl ? "-- ddl" : "-- stmt") + sfx + ": " +
             step.sql + "\n";
    }
    while (check_index < trace.checks.size() &&
           trace.checks[check_index].after_step == i) {
      out +=
          (trace.checks[check_index].txn == 1 ? "-- check2: " : "-- check: ") +
          trace.checks[check_index].table + "\n";
      out += "-- checkstep: " +
             std::to_string(trace.checks[check_index].after_step) + "\n";
      if (!trace.checks[check_index].sql_override.empty()) {
        out += (trace.checks[check_index].txn == 1 ? "-- checksql2: "
                                                   : "-- checksql: ") +
               trace.checks[check_index].sql_override + "\n";
      }
      for (const std::string& row : trace.checks[check_index].expected) {
        out += "-- expect: " + row + "\n";
      }
      ++check_index;
    }
  }
  while (check_index < trace.checks.size()) {
    out += (trace.checks[check_index].txn == 1 ? "-- check2: " : "-- check: ") +
           trace.checks[check_index].table + "\n";
    out += "-- checkstep: " +
           std::to_string(trace.checks[check_index].after_step) + "\n";
    if (!trace.checks[check_index].sql_override.empty()) {
      out += (trace.checks[check_index].txn == 1 ? "-- checksql2: "
                                                 : "-- checksql: ") +
             trace.checks[check_index].sql_override + "\n";
    }
    for (const std::string& row : trace.checks[check_index].expected) {
      out += "-- expect: " + row + "\n";
    }
    ++check_index;
  }
  if (!failure_summary.empty()) {
    // The line-based format cannot carry the multi-line report body; the
    // first line names the failure and the rest stays in the fuzzer log.
    const size_t first = failure_summary.find_first_not_of("\r\n");
    const std::string headline =
        first == std::string::npos
            ? "unspecified failure"
            : failure_summary.substr(
                  first, failure_summary.find_first_of("\r\n", first) - first);
    out += "-- failure: " + headline + "\n";
  }
  return out;
}

bool ParseSessionTest(std::string_view text, uint64_t* seed,
                      SessionTrace* trace, std::string* failure_summary) {
  *seed = 0;
  *trace = SessionTrace{};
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
    if (line.starts_with("-- tinylamb-session-test")) {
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
    value.reserve(64);
    if (line == "-- commit" || line == "-- commit2") {
      trace->steps.push_back(
          {.is_commit = true, .txn = line.back() == '2' ? 1 : 0});
    } else if (line == "-- abort" || line == "-- abort2") {
      trace->steps.push_back(
          {.is_abort = true, .txn = line.back() == '2' ? 1 : 0});
    } else if (line == "-- crash") {
      trace->steps.push_back({.is_crash = true});
    } else if (line == "-- checkpoint" || line == "-- heap-checkpoint") {
      trace->steps.push_back(
          {.is_checkpoint = true,
           .allow_checkpoint_compaction = line == "-- checkpoint"});
    } else if (line == "-- begin" || line == "-- begin2") {
      trace->steps.push_back(
          {.is_begin = true, .txn = line.back() == '2' ? 1 : 0});
    } else if (consume("-- seed: ", &value)) {
      size_t used = 0;
      try {
        *seed = std::stoull(value, &used);
      } catch (const std::exception&) {
        return false;
      }
      if (used != value.size()) {
        return false;
      }
    } else if (consume("-- stmt: ", &value)) {
      trace->steps.push_back({.sql = value});
    } else if (consume("-- stmt2: ", &value)) {
      trace->steps.push_back({.txn = 1, .sql = value});
    } else if (consume("-- ddl: ", &value)) {
      trace->steps.push_back({.is_ddl = true, .sql = value});
    } else if (consume("-- ddl2: ", &value)) {
      trace->steps.push_back({.is_ddl = true, .txn = 1, .sql = value});
    } else if (consume("-- ddlfail: ", &value)) {
      trace->steps.push_back({.is_ddl = true, .must_fail = true, .sql = value});
    } else if (consume("-- ddlfail2: ", &value)) {
      trace->steps.push_back(
          {.is_ddl = true, .txn = 1, .must_fail = true, .sql = value});
    } else if (consume("-- fail: ", &value)) {
      trace->steps.push_back({.must_fail = true, .sql = value});
    } else if (consume("-- fail2: ", &value)) {
      trace->steps.push_back({.txn = 1, .must_fail = true, .sql = value});
    } else if (consume("-- check: ", &value) ||
               consume("-- check2: ", &value)) {
      if (trace->steps.empty()) {
        return false;
      }
      SessionCheck check;
      check.table = value;
      check.txn = line.starts_with("-- check2:") ? 1 : 0;
      check.after_step = trace->steps.size() - 1;
      trace->checks.push_back(std::move(check));
    } else if (consume("-- checkstep: ", &value)) {
      if (trace->checks.empty() || value.empty() || value[0] == '-') {
        return false;
      }
      size_t used = 0;
      size_t parsed_step = 0;
      try {
        parsed_step = std::stoull(value, &used);
      } catch (const std::exception&) {
        return false;
      }
      if (used != value.size()) {
        return false;
      }
      trace->checks.back().after_step = parsed_step;
    } else if (consume("-- checksql: ", &value) ||
               consume("-- checksql2: ", &value)) {
      if (trace->checks.empty()) {
        return false;
      }
      trace->checks.back().sql_override = value;
    } else if (consume("-- expect: ", &value)) {
      if (trace->checks.empty()) {
        return false;
      }
      trace->checks.back().expected.push_back(value);
    } else if (consume("-- failure: ", &value)) {
      *failure_summary = value;
    } else if (!failure_summary->empty() && !line.starts_with("--")) {
      // Older repro files embedded the raw multi-line report after
      // "-- failure:"; those continuation lines carry no replay data, so
      // fold them into the summary instead of failing the parse.
      *failure_summary += "\n" + std::string(line);
    } else {
      return false;
    }
  }
  if (!saw_header || trace->steps.empty()) {
    return false;
  }
  for (size_t i = 0; i < trace->checks.size(); ++i) {
    if (trace->checks[i].after_step >= trace->steps.size()) {
      return false;
    }
    if (i > 0 &&
        trace->checks[i].after_step < trace->checks[i - 1].after_step) {
      return false;
    }
  }
  return true;
}

std::string RefreshSessionRegressionFile(
    const std::string& path,
    const std::vector<std::string>& refreshable_failure_sql) {
  std::ifstream input(path);
  if (!input) {
    return "could not open " + path;
  }
  std::string text((std::istreambuf_iterator<char>(input)),
                   std::istreambuf_iterator<char>());
  uint64_t seed = 0;
  SessionTrace trace;
  std::string failure_summary;
  if (!ParseSessionTest(text, &seed, &trace, &failure_summary)) {
    return "could not parse " + path;
  }
  if (std::string report = RefreshSessionTrace(&trace, refreshable_failure_sql);
      !report.empty()) {
    return path + ": refresh failed:\n" + report;
  }
  if (std::string report = ReplaySessionTrace(trace); !report.empty()) {
    return path + ": refreshed trace did not replay cleanly:\n" + report;
  }

  const std::string refreshed = SerializeSessionTest(seed, trace, "");
  const std::filesystem::path target(path);
  std::filesystem::path temporary = target;
  temporary += ".refresh-tmp";
  {
    std::ofstream output(temporary, std::ios::binary | std::ios::trunc);
    if (!output) {
      return "could not create " + temporary.string();
    }
    output.write(refreshed.data(),
                 static_cast<std::streamsize>(refreshed.size()));
    output.close();
    if (!output) {
      std::error_code ignored;
      std::filesystem::remove(temporary, ignored);
      return "could not write " + temporary.string();
    }
  }
  std::error_code error;
  std::filesystem::rename(temporary, target, error);
  if (error) {
    std::error_code ignored;
    std::filesystem::remove(temporary, ignored);
    return "could not replace " + path + ": " + error.message();
  }
  return "";
}

void SessionFuzzTry(const uint8_t* data, size_t size, bool verbose) {
  uint64_t seed = 0x51ed270b2f1f8d53ULL;
  for (size_t i = 0; i < size; ++i) {
    seed = (seed * 257) + data[i] + 1;
  }
  std::seed_seq seq{static_cast<uint32_t>(seed),
                    static_cast<uint32_t>(seed >> 32)};
  std::mt19937 rng(seq);
  SessionTrace trace;
  std::string report = RunSessionIteration(rng, verbose, nullptr, &trace);
  if (report.empty()) {
    return;
  }

  // Prove the emitted file reproduces before saving it.
  const std::string text = SerializeSessionTest(
      seed, trace,
      FormatFuzzFailureSummary("auto-generated by sql_session_fuzzer", report));
  uint64_t parsed_seed = 0;
  SessionTrace parsed;
  std::string summary;
  std::string verify;
  summary.reserve(128);
  verify.reserve(128);
  if (!ParseSessionTest(text, &parsed_seed, &parsed, &summary)) {
    verify = "internal error: serialized session does not parse";
  } else {
    verify = ReplaySessionTrace(parsed, false);
    if (verify.empty()) {
      verify = MakeFlakyVerify(
          "internal error: serialized session replay holds (flaky)");
    }
  }

  const std::string path =
      "sql_session_fuzz-repro-" + std::to_string(seed) + ".test";
  EmitFuzzFinding("sql_session_fuzz", seed, path, text, report, verify);
}

}  // namespace tinylamb
